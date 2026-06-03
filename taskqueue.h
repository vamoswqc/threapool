#ifndef TASKQUEUE_H
#define TASKQUEUE_H

#include <queue>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <atomic>
#include <chrono>

const int TASK_MAX_THRESHHOLD = 2;

class TaskQueue
{
public:
    using Task = std::function<void()>;

    TaskQueue();
    ~TaskQueue();

    void setMaxThreshHold(int threshhold);
    int getMaxThreshHold() const;
    int size() const;
    bool empty() const;

    bool waitForFull(std::unique_lock<std::mutex>& lock, std::chrono::seconds timeout);
    void waitForNotEmpty(std::unique_lock<std::mutex>& lock);
    std::cv_status waitForNotEmptyWithTimeout(std::unique_lock<std::mutex>& lock, std::chrono::seconds timeout);

    void push(Task&& task);
    Task pop();
    void notifyOne();
    void notifyAll();
    std::mutex& getMutex();

private:
    std::queue<Task> taskQue_;
    std::atomic_int taskSize_;
    int taskQueMaxThreshHold_;

    std::mutex taskQueMtx_;
    std::condition_variable notFull_;
    std::condition_variable notEmpty_;
};

#endif
