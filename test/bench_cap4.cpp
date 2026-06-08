#include <cstdio>
#include <chrono>
#include <vector>
#include <thread>
#include <exception>
#include "threadpool.h"

int main() {
    printf("Test: 10000 empty tasks with huge pendingMaxSize_ (all queue, no inline)\n");

    // Set pendingMaxSize_ very high so all tasks go to the queue
    ThreadPool pool;
    pool.setTaskQueueMaxThreshHold(20000);
    pool.start(4);

    std::vector<std::future<void>> futs;
    futs.reserve(10000);
    for (int i = 0; i < 10000; i++) {
        futs.push_back(pool.submitTask([]() {}));
    }
    printf("  submitted\n");
    for (auto& f : futs) {
        try { f.get(); }
        catch (const std::exception& e) {
            printf("  EXCEPTION at get: %s\n", e.what());
            return 1;
        }
    }
    printf("  done\n");
    return 0;
}
