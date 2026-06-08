#include <cstdio>
#include <chrono>
#include <vector>
#include <exception>
#include "../threadpool.h"

int main() {
    printf("submitTask overhead test:\n");

    for (int n = 1000; n <= 50000; n *= 2) {
        printf("\n  %d int-return tasks:\n", n);
        try {
            ThreadPool pool;
            pool.start(4);
            auto start = std::chrono::steady_clock::now();
            std::vector<std::future<int>> futs;
            futs.reserve(n);
            for (int i = 0; i < n; i++) {
                futs.push_back(pool.submitTask([i]() { return i; }));
            }
            int sum = 0;
            for (auto& f : futs) sum += f.get();
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start).count();
            printf("    %4ld ms  %d tps  sum=%d\n", ms, (int)(n*1000.0/ms), sum);
        } catch (const std::exception& e) {
            printf("    EXCEPTION: %s\n", e.what());
            break;
        }
    }

    printf("\nDone.\n");
    return 0;
}