#pragma once
#include <iostream>
#include <vector>
#include <queue>
#include <deque>
#include <map>
#include <memory>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <future>
#include <chrono> 
#include "worker_thread.h"

// 全局任务队列最大容量阈值
const int TASK_MAX_THRESHHOLD = 1024;

/**
 * @brief 分片任务队列
 *
 * 每个分片包含一个双端队列和对应的互斥锁、条件变量，
 * 用于在多生产者多消费者模式下减少锁竞争。
 */
struct Shard
{
    std::deque<std::function<void()>> queue;  // 任务队列（FIFO）
    std::mutex mutex;                          // 保护队列的互斥锁
    std::condition_variable cv;                // 等待任务的条件变量
    std::atomic_int size{0};                   // 队列中任务数量（无锁读取）
};

/**
 * @brief 高性能线程池
 *
 * 核心特性：
 * - 分片队列（Sharded Queue）：减少锁竞争
 * - 工作窃取（Work Stealing）：空闲线程从其他分片窃取任务
 * - 动态扩缩容：根据负载自动创建/销毁非核心线程
 * - 延迟任务：支持定时提交任务
 * - 批量拉取：每次从共享队列批量获取多个任务到本地缓存
 * - LIFO 窃取：窃取时从队尾取任务（更好的缓存局部性）
 */
class ThreadPool
{
public:
    ThreadPool();
    ~ThreadPool();

    // 以下 setter 必须在 start() 之前调用
    void setMaxPoolSize(int maxSize);
    void setNonCoreIdleMs(int ms);
    void setTaskQueueMaxThreshHold(int threshhold);

    int getBusyNum() const;    // 获取当前忙碌线程数
    int getAliveNum() const;   // 获取当前存活线程数
    int getShardCount() const { return shardCount_; }

    /**
     * @brief 提交普通任务到线程池
     *
     * 使用线程本地变量（thread_local）进行分片选择，
     * 将任务均匀分布到各个分片队列中。
     * 如果任务队列已满且线程数已达上限，直接在当前线程同步执行。
     */
    template<typename Func, typename... Args>
    auto submitTask(Func&& func, Args&&... args) -> std::future<decltype(func(args...))>
    {
        using RType = decltype(func(args...));
        // 将任务包装为 packaged_task 以便获取 future
        auto task = std::make_shared<std::packaged_task<RType()>>(
            std::bind(std::forward<Func>(func), std::forward<Args>(args)...));
        std::future<RType> result = task->get_future();

        // 队列满且线程数达上限时，直接在当前线程执行（背压）
        if (totalPendingTasks() >= pendingMaxSize_ && curThreadSize_ >= maxPoolSize_) {
            (*task)();
            return result;
        }

        // thread_local 轮询分片索引，实现负载均衡
        thread_local int tl_shard = std::hash<std::thread::id>{}(std::this_thread::get_id()) % shardCount_;
        int shardIndex = tl_shard % shardCount_;
        tl_shard = (tl_shard + 1) % shardCount_;
        auto& shard = *shards_[shardIndex];
        {
            std::lock_guard<std::mutex> slock(shard.mutex);
            shard.queue.emplace_back([task]() { (*task)(); });
            shard.size++;
        }
        shard.cv.notify_one();

        return result;
    }

    /**
     * @brief 提交延迟任务
     *
     * 将任务放入延迟队列，由定时线程在到期后转移到普通任务队列。
     */
    template<typename Func, typename... Args>
    auto submitDelayedTask(int delayMs, Func&& func, Args&&... args)
        -> std::future<decltype(func(args...))>
    {
        using RType = decltype(func(args...));
        auto task = std::make_shared<std::packaged_task<RType()>>(
            std::bind(std::forward<Func>(func), std::forward<Args>(args)...));
        std::future<RType> result = task->get_future();

        auto fireAt = std::chrono::steady_clock::now() + std::chrono::milliseconds(delayMs);
        {
            std::unique_lock<std::mutex> lock(delayedMutex_);
            delayedQueue_.emplace(fireAt, [task]() { (*task)(); });
        }
        delayedCond_.notify_one();

        return result;
    }

    /**
     * @brief 启动线程池
     * @param corePoolSize 核心线程数（默认 CPU 核数）
     * @param maxPoolSize  最大线程数（0 表示自动计算）
     * @param shardCount   分片数（0 表示自动计算）
     * @param batchSize   每次从共享队列批量拉取的任务数
     * @param stealRange  窃取时搜索的邻近分片范围
     */
    void start(int corePoolSize = std::thread::hardware_concurrency(),
               int maxPoolSize = 0,
               int shardCount = 0,
               int batchSize = 8,
               int stealRange = 0);

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    friend class WorkerThread;

private:
    // 从指定分片批量拉取任务到工作线程的本地队列
    bool tryPullTasks(WorkStealingQueue<std::function<void()>>& localQueue,
                      int shardIndex, int batchSize);
    // 从指定分片窃取一个任务（从队尾取，LIFO）
    bool tryStealFromShard(int shardIndex,
                           std::function<void()>& task);
    // 将本地队列中剩余的任务归还到所属分片
    void returnTasks(WorkStealingQueue<std::function<void()>>& localQueue,
                     int workerId);
    // 阻塞等待任务到来；非核心线程超时后自动退出
    bool blockUntilWork(int workerId, bool isCore);
    void onTaskStart();   // 任务开始回调：增加忙碌计数
    void onTaskEnd();     // 任务结束回调：减少忙碌计数
    WorkerThread* getWorker(int id);
    int getWorkerShardId(int workerId) const;
    void managerFunc();   // 管理者线程函数：监控负载并动态创建线程
    void timerFunc();     // 定时器线程函数：处理延迟任务
    bool checkRunningState() const;
    int totalPendingTasks() const;

    // 分片任务队列组
    std::vector<std::unique_ptr<Shard>> shards_;
    int shardCount_{0};

    // 管理者线程的控制条件变量
    std::mutex managerMutex_;
    std::condition_variable managerCond_;

    // 全局容量限制（软上限，无精确锁控制）
    int pendingMaxSize_{TASK_MAX_THRESHHOLD};

    // 延迟任务队列（按触发时间排序）
    std::multimap<std::chrono::steady_clock::time_point, std::function<void()>> delayedQueue_;
    std::mutex delayedMutex_;
    std::condition_variable delayedCond_;

    // 工作线程集合
    std::vector<std::unique_ptr<WorkerThread>> workers_;

    int corePoolSize_;      // 核心线程数（常驻）
    int maxPoolSize_;       // 最大线程数
    int nonCoreIdleMs_{2000};   // 非核心线程空闲超时（毫秒）
    int manageIntervalMs_{1000}; // 管理者线程检查间隔（毫秒）
    int savedStealRange_{1};
    int savedBatchSize_{8};
    std::atomic_int curThreadSize_;   // 当前线程总数
    std::atomic_int idleThreadSize_;  // 当前空闲线程数
    std::atomic_int busyThreadSize_;  // 当前忙碌线程数

    std::atomic_bool isPoolRunning_;  // 线程池运行状态

    std::unique_ptr<std::thread> managerThread_;  // 管理者线程
    std::unique_ptr<std::thread> timerThread_;     // 定时器线程
};
