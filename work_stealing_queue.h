#pragma once
#include <deque>
#include <vector>
#include <functional>

/**
 * @brief 工作窃取队列（每个工作线程独有）
 *
 * 该队列只被所属的工作线程访问，因此不需要互斥锁。
 * 配合线程池的分片队列使用：
 *   - push / tryPop：工作线程从本地队列存取任务（FIFO）
 *   - tryPopBatch：批量取出一组任务用于处理
 *
 * 注意：这是 per-worker 的本地缓存队列，不是共享队列，
 * 因此是线程不安全的（不需要线程安全）。
 */
template<typename T>
class WorkStealingQueue {
public:
    WorkStealingQueue() = default;

    // 将任务推入队列尾部
    void push(T&& task) {
        deque_.push_back(std::move(task));
    }

    // 从队列头部取出一个任务（FIFO）
    bool tryPop(T& task) {
        if (deque_.empty()) return false;
        task = std::move(deque_.front());
        deque_.pop_front();
        return true;
    }

    bool empty() const {
        return deque_.empty();
    }

    size_t size() const {
        return deque_.size();
    }

    // 批量从头部取出最多 batchSize 个任务
    bool tryPopBatch(std::vector<T>& tasks, int batchSize) {
        int count = 0;
        while (!deque_.empty() && count < batchSize) {
            tasks.push_back(std::move(deque_.front()));
            deque_.pop_front();
            count++;
        }
        return count > 0;
    }

private:
    std::deque<T> deque_;
};
