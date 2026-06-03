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

class Thread
{
public:
    using ThreadFunc = std::function<void(int)>;

    Thread(ThreadFunc func)
        : func_(func)
        , threadId_(generateId_++)
    {}

    ~Thread() = default;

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
    ThreadFunc func_;
    static int generateId_;
    int threadId_;
};

int Thread::generateId_ = 0;

class ThreadPool
{
public:
    ThreadPool()
        : initThreadSize_(0)
        , idleThreadSize_(0)
        , curThreadSize_(0)
        , threadSizeThreshHold_(THREAD_MAX_THRESHHOLD)
        , poolMode_(PoolMode::MODE_FIXED)
        , isPoolRunning_(false)
    {}

    ~ThreadPool()
    {
        isPoolRunning_ = false;

        std::unique_lock<std::mutex> lock(taskQueue_.getMutex());
        taskQueue_.notifyAll();
        exitCond_.wait(lock, [&]()->bool { return threads_.size() == 0; });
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

        if (poolMode_ == PoolMode::MODE_CACHED
            && taskQueue_.size() > idleThreadSize_
            && curThreadSize_ < threadSizeThreshHold_)
        {
            std::cout << ">>> create new thread..." << std::endl;

            auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
            int threadId = ptr->getId();
            threads_.emplace(threadId, std::move(ptr));
            threads_[threadId]->start();
            curThreadSize_++;
            idleThreadSize_++;
        }

        return result;
    }

    void start(int initThreadSize = std::thread::hardware_concurrency())
    {
        isPoolRunning_ = true;

        initThreadSize_ = initThreadSize;
        curThreadSize_ = initThreadSize;

        for (int i = 0; i < initThreadSize_; i++)
        {
            auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
            int threadId = ptr->getId();
            threads_.emplace(threadId, std::move(ptr));
        }

        for (int i = 0; i < initThreadSize_; i++)
        {
            threads_[i]->start();
            idleThreadSize_++;
        }
    }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

private:
    void threadFunc(int threadid)
    {
        auto lastTime = std::chrono::high_resolution_clock().now();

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
                        threads_.erase(threadid);
                        std::cout << "threadid:" << std::this_thread::get_id() << " exit!"
                            << std::endl;
                        exitCond_.notify_all();
                        return;
                    }

                    if (poolMode_ == PoolMode::MODE_CACHED)
                    {
                        if (std::cv_status::timeout ==
                            taskQueue_.waitForNotEmptyWithTimeout(lock, std::chrono::seconds(1)))
                        {
                            auto now = std::chrono::high_resolution_clock().now();
                            auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
                            if (dur.count() >= THREAD_MAX_IDLE_TIME
                                && curThreadSize_ > initThreadSize_)
                            {
                                threads_.erase(threadid);
                                curThreadSize_--;
                                idleThreadSize_--;

                                std::cout << "threadid:" << std::this_thread::get_id() << " exit!"
                                    << std::endl;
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

                std::cout << "tid:" << std::this_thread::get_id()
                    << " get task success..." << std::endl;

                task = taskQueue_.pop();
            }

            if (task != nullptr)
            {
                task();
            }

            idleThreadSize_++;
            lastTime = std::chrono::high_resolution_clock().now();
        }
    }

    bool checkRunningState() const
    {
        return isPoolRunning_;
    }

private:
    std::unordered_map<int, std::unique_ptr<Thread>> threads_;

    int initThreadSize_;
    int threadSizeThreshHold_;
    std::atomic_int curThreadSize_;
    std::atomic_int idleThreadSize_;

    TaskQueue taskQueue_;

    std::condition_variable exitCond_;

    PoolMode poolMode_;
    std::atomic_bool isPoolRunning_;
};

#endif
