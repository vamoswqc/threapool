#include <cstdio>
#include <chrono>
#include <vector>
#include <exception>
#include "../threadpool.h"

int main() {
    printf("submitTask overhead test:\n");

    for (int n = 100; n <= 100000; n *= 10) {
        printf("\n  %d empty tasks:\n", n);
        try {
            ThreadPool pool;
            pool.start(4);
            auto start = std::chrono::steady_clock::now();
            std::vector<std::future<void>> futs;
            futs.reserve(n);
            for (int i = 0; i < n; i++) {
                futs.push_back(pool.submitTask([]() {}));
                if (i % 10000 == 0 && i > 0) printf("    submitted %d\n", i);
            }
            printf("    submitted all, waiting...\n");
            for (auto& f : futs) f.get();
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start).count();
            printf("    %4ld ms  %d tps\n", ms, (int)(n*1000.0/ms));
            printf("    destroying pool...\n");
        } catch (const std::exception& e) {
            printf("    EXCEPTION: %s\n", e.what());
            break;
        }
    }

    printf("\nDone.\n");
    return 0;
}