#include "worker_thread.h"
#include "threadpool.h"

WorkerThread::WorkerThread(int id, ThreadPool* pool,
                           int shardId, int stealRange, int batchSize, bool isCore)
    : threadId_(id)
    , pool_(pool)
    , shardId_(shardId)
    , stealRange_(stealRange)
    , isCore_(isCore)
    , batchSize_(batchSize)
{}

WorkerThread::~WorkerThread() = default;

void WorkerThread::start()
{
    thread_ = std::thread(&WorkerThread::run, this);
}

void WorkerThread::join()
{
    if (thread_.joinable()) {
        thread_.join();
    }
}

/**
 * @brief 从邻近分片窃取任务
 *
 * 窃取策略分为两阶段：
 *   阶段1（局部性优先）：从相邻分片开始，逐步向远处搜索。
 *     每次同时检查右侧和左侧的对称分片，优先窃取邻近任务。
 *   阶段2（兜底）：扫描所有分片，确保不遗漏任何任务。
 */
bool WorkerThread::stealTask(Task& task)
{
    int shardCount = pool_->getShardCount();
    if (shardCount <= 1) return false;

    // 阶段1：从近到远搜索邻近分片
    for (int offset = 1; offset <= stealRange_; offset++)
    {
        int rightId = (shardId_ + offset) % shardCount;
        int leftId = (shardId_ - offset + shardCount) % shardCount;

        if (rightId != shardId_ &&
            pool_->tryStealFromShard(rightId, task)) {
            return true;
        }
        if (leftId != shardId_ &&
            pool_->tryStealFromShard(leftId, task)) {
            return true;
        }
    }

    // 阶段2：扫描所有剩余分片（保证公平性）
    for (int i = 0; i < shardCount; i++) {
        if (i == shardId_) continue;
        if (pool_->tryStealFromShard(i, task)) {
            return true;
        }
    }

    return false;
}

/**
 * @brief 工作线程主循环
 *
 * 任务获取优先级（从高到低）：
 *   1. 本地队列弹出（最快，无锁）
 *   2. 从绑定分片批量拉取到本地队列
 *   3. 从其他分片批量拉取到本地队列
 *   4. 从邻近分片窃取（LIFO，直接执行）
 *   5. 阻塞等待（核心线程永久等待，非核心带超时）
 */
void WorkerThread::run()
{
    while (true) {
        Task task;

        // 1. 优先从本地无锁队列弹出
        if (localQueue_.tryPop(task)) {
            pool_->onTaskStart();
            task();
            pool_->onTaskEnd();
            continue;
        }

        // 2. 从绑定的分片批量拉取任务到本地队列
        if (pool_->tryPullTasks(localQueue_, shardId_, batchSize_)) {
            continue;
        }

        // 3. 从其他所有分片批量拉取
        {
            int n = pool_->getShardCount();
            for (int i = 0; i < n; i++) {
                if (i == shardId_) continue;
                if (pool_->tryPullTasks(localQueue_, i, batchSize_)) {
                    break;
                }
            }
        }
        if (!localQueue_.empty()) continue;

        // 4. 从邻近分片窃取（LIFO 模式，直接执行不缓存）
        if (stealTask(task)) {
            pool_->onTaskStart();
            task();
            pool_->onTaskEnd();
            continue;
        }

        // 5. 无任务可做，阻塞等待
        if (!pool_->blockUntilWork(threadId_, isCore_)) {
            // 退出前归还本地队列中的任务
            pool_->returnTasks(localQueue_, threadId_);
            return;
        }
    }
}
