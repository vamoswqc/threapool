#include "taskqueue.h"

TaskQueue::TaskQueue()
    : taskSize_(0)
    , taskQueMaxThreshHold_(TASK_MAX_THRESHHOLD)
{}

TaskQueue::~TaskQueue() = default;

void TaskQueue::setMaxThreshHold(int threshhold)
{
    taskQueMaxThreshHold_ = threshhold;
}

int TaskQueue::getMaxThreshHold() const
{
    return taskQueMaxThreshHold_;
}

int TaskQueue::size() const
{
    return taskSize_;
}

bool TaskQueue::empty() const
{
    return taskSize_ == 0;
}

bool TaskQueue::waitForFull(std::unique_lock<std::mutex>& lock, std::chrono::seconds timeout)
{
    return notFull_.wait_for(lock, timeout,
        [this]() { return taskQue_.size() < (size_t)taskQueMaxThreshHold_; });
}

void TaskQueue::waitForNotEmpty(std::unique_lock<std::mutex>& lock)
{
    notEmpty_.wait(lock, [this]() { return !taskQue_.empty(); });
}

std::cv_status TaskQueue::waitForNotEmptyWithTimeout(std::unique_lock<std::mutex>& lock, std::chrono::seconds timeout)
{
    return notEmpty_.wait_for(lock, timeout);
}

void TaskQueue::push(Task&& task)
{
    taskQue_.emplace(std::forward<Task>(task));
    taskSize_++;
    notEmpty_.notify_all();
}

TaskQueue::Task TaskQueue::pop()
{
    Task task = taskQue_.front();
    taskQue_.pop();
    taskSize_--;
    notFull_.notify_all();
    return task;
}

void TaskQueue::notifyOne()
{
    notEmpty_.notify_one();
}

void TaskQueue::notifyAll()
{
    notEmpty_.notify_all();
}

std::mutex& TaskQueue::getMutex()
{
    return taskQueMtx_;
}
