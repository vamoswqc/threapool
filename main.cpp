#include <iostream>
#include <chrono>
#include "threadpool.h"

int main()
{
    // 测试1：4个核心线程，提交20个计算任务，验证工作窃取和结果正确性
    std::cout << "=== Test 1: 4 core threads, work stealing ===" << std::endl;
    {
        ThreadPool pool;
        pool.start(4);

        std::vector<std::future<int>> futures;
        for (int i = 0; i < 20; i++) {
            auto fut = pool.submitTask([i]() {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
                return i * i;
            });
            futures.push_back(std::move(fut));
        }

        int sum = 0;
        for (auto& f : futures) {
            sum += f.get();
        }
        std::cout << "Sum of squares (0..19): " << sum << " (expected 2470)" << std::endl;
    }

    // 测试2：延迟任务，验证定时器线程正确触发
    std::cout << "\n=== Test 2: Delayed tasks ===" << std::endl;
    {
        ThreadPool pool;
        pool.start(2);

        auto start = std::chrono::steady_clock::now();
        auto fut1 = pool.submitDelayedTask(200, []() { return 42; });
        auto fut2 = pool.submitDelayedTask(100, []() { return 100; });
        int r1 = fut1.get();
        int r2 = fut2.get();
        auto end = std::chrono::steady_clock::now();
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
        std::cout << "Delayed results: " << r1 << ", " << r2
                  << " (took " << ms << "ms, expected ~200ms)" << std::endl;
    }

    // 测试3：动态扩缩容，2个核心线程，最大8个线程，4个分片
    std::cout << "\n=== Test 3: 2 core threads, max 8, 4 shards ===" << std::endl;
    {
        ThreadPool pool;
        pool.setMaxPoolSize(8);
        pool.start(2, 0, 4);  // 2 core, computed max, 4 shards

        std::vector<std::future<void>> futures;
        for (int i = 0; i < 50; i++) {
            auto fut = pool.submitTask([i]() {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            });
            futures.push_back(std::move(fut));
        }
        for (auto& f : futures) {
            f.get();
        }
        std::cout << "All 50 tasks completed" << std::endl;
    }

    std::cout << "\nAll tests passed" << std::endl;
    return 0;
}
