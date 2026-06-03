#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <iostream>
#include <vector>
#include <memory>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <unordered_map>
#include <thread>
#include <future>
#include <chrono>
#include "taskqueue.h"

const int THREAD_MAX_THRESHHOLD = 1024;
const int THREAD_MAX_IDLE_TIME = 60;

enum class PoolMode
{
    MODE_FIXED,
    MODE_CACHED,
};

class WorkerThread
{
public:
    using Func = std::function<void(int)>;

    WorkerThread(Func func)
        : func_(func)
        , threadId_(generateId_++)
    {}

    void start()
    {
        std::thread t(func_, threadId_);
        t.detach();
    }

    int getId() const
    {
        return threadId_;
    }

private:
    Func func_;
    static int generateId_;
    int threadId_;
};

inline int WorkerThread::generateId_ = 0;

class ThreadPool
{
public:
    ThreadPool()
        : initThreadSize_(0)
        , minThreadSize_(0)
        , idleThreadSize_(0)
        , busyThreadSize_(0)
        , curThreadSize_(0)
        , threadSizeThreshHold_(THREAD_MAX_THRESHHOLD)
        , poolMode_(PoolMode::MODE_FIXED)
        , isPoolRunning_(false)
        , exitThreadCount_(0)
    {}

    ~ThreadPool()
    {
        isPoolRunning_ = false;

        taskQueue_.notifyAll();

        if (managerThread_ && managerThread_->joinable())
        {
            managerThread_->join();
        }

        std::unique_lock<std::mutex> lock(threadsMtx_);
        exitCond_.wait(lock, [&]()->bool { return workers_.size() == 0; });
    }

    void setMode(PoolMode mode)
    {
        if (checkRunningState())
            return;
        poolMode_ = mode;
    }

    void setTaskQueMaxThreshHold(int threshhold)
    {
        if (checkRunningState())
            return;
        taskQueue_.setMaxThreshHold(threshhold);
    }

    void setThreadSizeThreshHold(int threshhold)
    {
        if (checkRunningState())
            return;
        if (poolMode_ == PoolMode::MODE_CACHED)
        {
            threadSizeThreshHold_ = threshhold;
        }
    }

    void setMinThreadSize(int minSize)
    {
        if (checkRunningState())
            return;
        if (poolMode_ == PoolMode::MODE_CACHED)
        {
            minThreadSize_ = minSize;
        }
    }

    int getBusyNum() const
    {
        return busyThreadSize_.load();
    }

    int getAliveNum() const
    {
        return curThreadSize_.load();
    }

    template<typename Func, typename... Args>
    auto submitTask(Func&& func, Args&&... args) -> std::future<decltype(func(args...))>
    {
        using RType = decltype(func(args...));
        auto task = std::make_shared<std::packaged_task<RType()>>(
            std::bind(std::forward<Func>(func), std::forward<Args>(args)...));
        std::future<RType> result = task->get_future();

        std::unique_lock<std::mutex> lock(taskQueue_.getMutex());
        if (!taskQueue_.waitForFull(lock, std::chrono::seconds(1)))
        {
            std::cerr << "task queue is full, submit task fail." << std::endl;
            auto task = std::make_shared<std::packaged_task<RType()>>(
                []()->RType { return RType(); });
            (*task)();
            return task->get_future();
        }

        taskQueue_.push([task]() { (*task)(); });

        return result;
    }

    // 管理者线程 (manager)：监控并动态调整工作线程数量
    void managerFunc()
    {
        while (isPoolRunning_)
        {
            std::this_thread::sleep_for(std::chrono::seconds(3));

            int queueSize = taskQueue_.size();
            int curSize = curThreadSize_.load();
            int idleSize = idleThreadSize_.load();
            int busySize = busyThreadSize_.load();

            std::cout << "[Manager] check status - tasks:" << queueSize
                << ", threads:" << curSize << ", idle:" << idleSize
                << ", busy:" << busySize << std::endl;

            if (poolMode_ == PoolMode::MODE_CACHED)
            {
                // 创建新工作线程
                if (queueSize > idleSize && curSize < threadSizeThreshHold_)
                {
                    int addCount = std::min(2, threadSizeThreshHold_ - curSize);
                    std::cout << "[Manager] creating " << addCount << " new workers" << std::endl;

                    std::unique_lock<std::mutex> threadLock(threadsMtx_);
                    for (int i = 0; i < addCount; i++)
                    {
                        auto ptr = std::make_unique<WorkerThread>(std::bind(&ThreadPool::workerFunc, this, std::placeholders::_1));
                        int threadId = ptr->getId();
                        workers_.emplace(threadId, std::move(ptr));
                        workers_[threadId]->start();
                        curThreadSize_++;
                        idleThreadSize_++;
                    }
                }
                // 回收空闲工作线程
                else if (busySize * 2 < curSize && curSize > minThreadSize_)
                {
                    int removeCount = std::min(2, curSize - minThreadSize_);
                    std::cout << "[Manager] removing " << removeCount << " idle workers" << std::endl;

                    exitThreadCount_.store(removeCount);
                    for (int i = 0; i < removeCount; i++)
                    {
                        taskQueue_.notifyOne();
                    }
                }
            }
        }
    }

    void start(int initThreadSize = std::thread::hardware_concurrency())
    {
        isPoolRunning_ = true;

        initThreadSize_ = initThreadSize;
        if (minThreadSize_ == 0)
            minThreadSize_ = initThreadSize;
        curThreadSize_ = initThreadSize;

        for (int i = 0; i < initThreadSize_; i++)
        {
            auto ptr = std::make_unique<WorkerThread>(std::bind(&ThreadPool::workerFunc, this, std::placeholders::_1));
            int threadId = ptr->getId();
            workers_.emplace(threadId, std::move(ptr));
        }

        for (int i = 0; i < initThreadSize_; i++)
        {
            workers_[i]->start();
            idleThreadSize_++;
        }

        managerThread_ = std::make_unique<std::thread>(std::bind(&ThreadPool::managerFunc, this));
    }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

private:
    // 工作线程 (worker)：从任务队列取任务并执行
    void workerFunc(int threadid)
    {
        for (;;)
        {
            TaskQueue::Task task;
            {
                std::unique_lock<std::mutex> lock(taskQueue_.getMutex());

                std::cout << "tid:" << std::this_thread::get_id()
                    << " waiting for task..." << std::endl;

                while (taskQueue_.empty())
                {
                    if (!isPoolRunning_)
                    {
                        std::unique_lock<std::mutex> threadLock(threadsMtx_);
                        workers_.erase(threadid);

                        std::cout << "threadid:" << std::this_thread::get_id() << " exit!"
                            << std::endl;
                        exitCond_.notify_all();//当队列为空且线程池停止时，通知管理者线程回收资源
                        return;
                    }

                    if (poolMode_ == PoolMode::MODE_CACHED)
                    {//队列为空，线程池处于运行状态，工作线程等待一段时间后可能会被管理者线程回收
                        if (std::cv_status::timeout ==
                            taskQueue_.waitForNotEmptyWithTimeout(lock, std::chrono::seconds(1)))
                        {
                            int expectExit = exitThreadCount_.load();
                            if (expectExit > 0 &&
                                exitThreadCount_.compare_exchange_weak(expectExit, expectExit - 1))
                            {
                                std::unique_lock<std::mutex> threadLock(threadsMtx_);
                                workers_.erase(threadid);
                                curThreadSize_--;
                                idleThreadSize_--;

                                std::cout << "threadid:" << std::this_thread::get_id() << " exit! (by manager)"
                                    << std::endl;
                                exitCond_.notify_all();
                                return;
                            }
                        }
                    }
                    else
                    {
                        taskQueue_.waitForNotEmpty(lock);
                    }
                }

                idleThreadSize_--;
                busyThreadSize_++;

                std::cout << "tid:" << std::this_thread::get_id()
                    << " get task success..." << std::endl;

                task = taskQueue_.pop();
            }

            if (task != nullptr)
            {
                task();
            }

            busyThreadSize_--;
            idleThreadSize_++;
        }
    }

    bool checkRunningState() const
    {
        return isPoolRunning_;
    }

private:
    std::unordered_map<int, std::unique_ptr<WorkerThread>> workers_;
    std::mutex threadsMtx_;

    int initThreadSize_;
    int minThreadSize_;
    int threadSizeThreshHold_;
    std::atomic_int curThreadSize_;
    std::atomic_int idleThreadSize_;
    std::atomic_int busyThreadSize_;

    TaskQueue taskQueue_;

    std::condition_variable exitCond_;

    PoolMode poolMode_;
    std::atomic_bool isPoolRunning_;
    std::atomic_int exitThreadCount_;

    std::unique_ptr<std::thread> managerThread_;
};

#endif
