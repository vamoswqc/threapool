#include "threadpool.h"

ThreadPool::ThreadPool()
    : corePoolSize_(0)
    , maxPoolSize_(0)
    , idleThreadSize_(0)
    , busyThreadSize_(0)
    , curThreadSize_(0)
    , isPoolRunning_(false)
{}

// 统计所有分片队列中的任务总数（无锁近似值）
int ThreadPool::totalPendingTasks() const
{
    int sum = 0;
    for (auto& s : shards_)
        sum += s->size.load(std::memory_order_relaxed);
    return sum;
}

ThreadPool::~ThreadPool()
{
    isPoolRunning_ = false;

    // 唤醒所有等待任务的工作线程
    for (auto& shard : shards_) {
        shard->cv.notify_all();
    }
    delayedCond_.notify_all();   // 唤醒定时器线程
    managerCond_.notify_one();   // 唤醒管理者线程

    // 等待所有后台线程退出
    if (timerThread_ && timerThread_->joinable()) {
        timerThread_->join();
    }

    if (managerThread_ && managerThread_->joinable()) {
        managerThread_->join();
    }

    for (auto& w : workers_) {
        w->join();
    }
}

void ThreadPool::setMaxPoolSize(int maxSize)
{
    if (checkRunningState()) return;  // 运行中不可修改
    maxPoolSize_ = maxSize;
}

void ThreadPool::setNonCoreIdleMs(int ms)
{
    if (checkRunningState()) return;
    nonCoreIdleMs_ = ms;
}

void ThreadPool::setTaskQueueMaxThreshHold(int threshhold)
{
    if (checkRunningState())
        return;
    pendingMaxSize_ = threshhold;
}

int ThreadPool::getBusyNum() const
{
    return busyThreadSize_.load();
}

int ThreadPool::getAliveNum() const
{
    return curThreadSize_.load();
}

void ThreadPool::start(int corePoolSize, int maxPoolSize,
                        int shardCount, int batchSize, int stealRange)
{
    isPoolRunning_ = true;

    corePoolSize_ = corePoolSize;
    if (maxPoolSize > 0) maxPoolSize_ = maxPoolSize;
    if (maxPoolSize_ < corePoolSize_) maxPoolSize_ = corePoolSize_;
    curThreadSize_ = corePoolSize;
    idleThreadSize_ = 0;

    // 自动计算分片数：至少 4，不少于核心线程数
    if (shardCount <= 0) {
        shardCount = std::max(4, corePoolSize);
    }
    shardCount_ = shardCount;
    for (int i = 0; i < shardCount_; i++) {
        shards_.push_back(std::make_unique<Shard>());
    }

    // 窃取范围：默认扫描邻近 10% 的分片
    if (stealRange <= 0) {
        stealRange = std::max(1, shardCount_ / 10);
    }

    savedStealRange_ = stealRange;
    savedBatchSize_ = batchSize;

    // 创建核心线程，每个线程绑定一个分片
    workers_.reserve(maxPoolSize_);
    for (int i = 0; i < corePoolSize; i++)
    {
        int shardId = i % shardCount_;
        auto worker = std::make_unique<WorkerThread>(
            i, this, shardId, stealRange, batchSize, true);
        worker->start();
        workers_.push_back(std::move(worker));
    }

    // 启动后台线程
    timerThread_ = std::make_unique<std::thread>(&ThreadPool::timerFunc, this);
    managerThread_ = std::make_unique<std::thread>(&ThreadPool::managerFunc, this);
}

// 从指定分片批量拉取任务到工作线程的本地队列
bool ThreadPool::tryPullTasks(
    WorkStealingQueue<std::function<void()>>& localQueue,
    int shardIndex, int batchSize)
{
    auto& shard = *shards_[shardIndex];

    std::vector<std::function<void()>> batch;
    {
        std::unique_lock<std::mutex> lock(shard.mutex);
        if (shard.queue.empty()) return false;
        int count = std::min(batchSize, static_cast<int>(shard.queue.size()));
        for (int i = 0; i < count; i++) {
            batch.push_back(std::move(shard.queue.front()));
            shard.queue.pop_front();
            shard.size--;
        }
    }

    // 批量移动到本地队列（无锁操作）
    for (auto& task : batch) {
        localQueue.push(std::move(task));
    }
    return true;
}

// 从指定分片窃取一个任务（LIFO：从队尾取，提升缓存局部性）
bool ThreadPool::tryStealFromShard(int shardIndex,
    std::function<void()>& task)
{
    if (shardIndex < 0 || shardIndex >= shardCount_) return false;
    auto& shard = *shards_[shardIndex];
    if (shard.size.load(std::memory_order_relaxed) == 0) return false;

    std::lock_guard<std::mutex> lock(shard.mutex);
    if (shard.queue.empty()) return false;
    task = std::move(shard.queue.back());
    shard.queue.pop_back();
    shard.size--;
    return true;
}

// 将本地队列中剩余的任务归还到所属分片
void ThreadPool::returnTasks(
    WorkStealingQueue<std::function<void()>>& localQueue, int workerId)
{
    int shardIndex = getWorkerShardId(workerId);
    auto& shard = *shards_[shardIndex];
    std::function<void()> task;
    while (localQueue.tryPop(task)) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        shard.queue.push_back(std::move(task));
        shard.size++;
    }
}

// 阻塞等待任务到来
// 返回 false 表示应该退出（线程池停止或非核心线程超时）
bool ThreadPool::blockUntilWork(int workerId, bool isCore)
{
    int shardIndex = getWorkerShardId(workerId);
    auto& shard = *shards_[shardIndex];

    idleThreadSize_++;

    if (!isCore) {
        // 非核心线程：带超时等待，超时后自动退出
        std::unique_lock<std::mutex> lock(shard.mutex);
        auto status = shard.cv.wait_for(lock,
            std::chrono::milliseconds(nonCoreIdleMs_),
            [this, &shard]() { return !shard.queue.empty() || !isPoolRunning_; });
        if (!status) {
            idleThreadSize_--;
            if (!isPoolRunning_) return false;
            curThreadSize_--;  // 自我销毁
            return false;
        }
    } else {
        // 核心线程：永久等待
        std::unique_lock<std::mutex> lock(shard.mutex);
        shard.cv.wait(lock, [this, &shard]() {
            return !shard.queue.empty() || !isPoolRunning_;
        });
    }

    if (!isPoolRunning_) { idleThreadSize_--; return false; }
    idleThreadSize_--;
    return true;
}

void ThreadPool::onTaskStart()
{
    busyThreadSize_++;
}

void ThreadPool::onTaskEnd()
{
    busyThreadSize_--;
}

WorkerThread* ThreadPool::getWorker(int id)
{
    if (id >= 0 && id < static_cast<int>(workers_.size())) {
        return workers_[id].get();
    }
    return nullptr;
}

int ThreadPool::getWorkerShardId(int workerId) const
{
    return workerId % shardCount_;
}

// 定时器线程：将到期的延迟任务转移到普通任务队列
void ThreadPool::timerFunc()
{
    while (isPoolRunning_)
    {
        std::unique_lock<std::mutex> lock(delayedMutex_);

        if (delayedQueue_.empty())
        {
            delayedCond_.wait(lock, [this]() { return !delayedQueue_.empty() || !isPoolRunning_; });
            continue;
        }

        auto now = std::chrono::steady_clock::now();
        if (delayedQueue_.begin()->first <= now)
        {
            // 任务到期，取出并转移到普通队列
            auto task = std::move(delayedQueue_.begin()->second);
            delayedQueue_.erase(delayedQueue_.begin());
            lock.unlock();

            // 轮询选择分片，均匀分布
            thread_local int tl_shard = std::hash<std::thread::id>{}(std::this_thread::get_id()) % shardCount_;
            int shardIndex = tl_shard % shardCount_;
            tl_shard = (tl_shard + 1) % shardCount_;
            auto& shard = *shards_[shardIndex];
            {
                std::lock_guard<std::mutex> slock(shard.mutex);
                shard.queue.emplace_back(std::move(task));
                shard.size++;
            }
            shard.cv.notify_one();
        }
        else
        {
            delayedCond_.wait_until(lock, delayedQueue_.begin()->first);
        }
    }
}

// 管理者线程：监控任务积压情况，动态创建非核心线程
void ThreadPool::managerFunc()
{
    while (isPoolRunning_)
    {
        {
            std::unique_lock<std::mutex> lock(managerMutex_);
            managerCond_.wait_for(lock,
                std::chrono::milliseconds(manageIntervalMs_),
                [this]() { return !isPoolRunning_; });
        }
        if (!isPoolRunning_) break;

        int totalTasks = totalPendingTasks();
        int curSize = curThreadSize_.load();
        int idleSize = idleThreadSize_.load();

        // 当任务堆积且无空闲线程且未达上限时，创建新线程
        if (totalTasks > idleSize && idleSize == 0 && curSize < maxPoolSize_)
        {
            std::cout << "[Manager] creating workers: tasks=" << totalTasks
                      << " cur=" << curSize << " max=" << maxPoolSize_ << std::endl;
            // 每次最多创建 2 个
            for (int i = 0; i < 2 && curSize + i < maxPoolSize_; i++)
            {
                int shardId = (curSize + i) % shardCount_;
                auto worker = std::make_unique<WorkerThread>(
                    curSize + i, this, shardId,
                    savedStealRange_, savedBatchSize_, false);
                worker->start();
                workers_.push_back(std::move(worker));
                curThreadSize_++;
                idleThreadSize_++;
            }
        }
    }
}

bool ThreadPool::checkRunningState() const
{
    return isPoolRunning_;
}
