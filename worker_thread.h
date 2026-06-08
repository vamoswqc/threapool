#pragma once
#include <functional>
#include <thread>
#include <memory>
#include "work_stealing_queue.h"

class ThreadPool;

/**
 * @brief 工作线程
 *
 * 每个 WorkerThread 拥有一个本地任务队列（lock-free），
 * 按照以下优先级获取任务：
 *   1. 本地队列弹出
 *   2. 从绑定分片批量拉取
 *   3. 从其他分片批量拉取
 *   4. 从邻近分片窃取（LIFO）
 *   5. 阻塞等待
 */
class WorkerThread {
public:
    using Task = std::function<void()>;

    WorkerThread(int id, ThreadPool* pool,
                 int shardId, int stealRange, int batchSize, bool isCore);
    ~WorkerThread();

    int id() const { return threadId_; }
    int shardId() const { return shardId_; }
    WorkStealingQueue<Task>& localQueue() { return localQueue_; }

    void start();  // 启动线程
    void join();   // 等待线程结束

private:
    void run();               // 线程主循环
    bool stealTask(Task& task); // 窃取任务

    int threadId_;                             // 线程唯一 ID
    ThreadPool* pool_;                         // 所属线程池
    int shardId_;                              // 绑定的分片 ID
    int stealRange_;                           // 窃取搜索范围
    bool isCore_;                              // 是否为核心线程
    std::thread thread_;                       // 底层 std::thread
    WorkStealingQueue<Task> localQueue_;       // 本地无锁任务队列
    int batchSize_;                            // 批量拉取大小
};
