#include <cstdio>
#include <chrono>
#include <vector>
#include <thread>
#include <mutex>
#include "../threadpool.h"

struct Stats {
    long long ms;
    int tasks;
    double tps;
};

static void busyWaitUs(int us) {
    auto end = std::chrono::steady_clock::now() + std::chrono::microseconds(us);
    volatile int x = 0;
    while (std::chrono::steady_clock::now() < end) x++;
}

static Stats bench(int core, int max, int n, int us, int shard = 0) {
    ThreadPool pool;
    if (max > core) pool.setMaxPoolSize(max);
    pool.setNonCoreIdleMs(100);
    pool.start(core, 0, shard);
    auto start = std::chrono::steady_clock::now();
    std::vector<std::future<void>> futs;
    futs.reserve(n);
    for (int i = 0; i < n; i++)
        futs.push_back(pool.submitTask([us]() { busyWaitUs(us); }));
    for (auto& f : futs) f.get();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - start).count();
    return {ms, n, n * 1000.0 / ms};
}

static Stats benchIo(int core, int max, int n, int sleepMs, int shard = 0) {
    ThreadPool pool;
    if (max > core) pool.setMaxPoolSize(max);
    pool.setNonCoreIdleMs(500);
    pool.start(core, 0, shard);
    auto start = std::chrono::steady_clock::now();
    std::vector<std::future<void>> futs;
    futs.reserve(n);
    for (int i = 0; i < n; i++)
        futs.push_back(pool.submitTask([sleepMs]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(sleepMs));
        }));
    for (auto& f : futs) f.get();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - start).count();
    return {ms, n, n * 1000.0 / ms};
}

static Stats benchMulti(int submitters, int core, int max,
                        int perSubmitter, int us, int shard = 0) {
    ThreadPool pool;
    if (max > core) pool.setMaxPoolSize(max);
    pool.setNonCoreIdleMs(100);
    pool.start(core, 0, shard);
    auto start = std::chrono::steady_clock::now();
    std::vector<std::thread> threads;
    std::vector<std::future<void>> allFuts;
    std::mutex mtx;
    for (int t = 0; t < submitters; t++) {
        threads.emplace_back([&, t]() {
            std::vector<std::future<void>> local;
            local.reserve(perSubmitter);
            for (int i = 0; i < perSubmitter; i++)
                local.push_back(pool.submitTask([us]() { busyWaitUs(us); }));
            std::lock_guard<std::mutex> lk(mtx);
            for (auto& f : local) allFuts.push_back(std::move(f));
        });
    }
    for (auto& t : threads) t.join();
    for (auto& f : allFuts) f.get();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - start).count();
    return {ms, submitters * perSubmitter,
            submitters * perSubmitter * 1000.0 / ms};
}

void print(const char* label, const Stats& s) {
    printf("  %-30s %5d tasks  %4lld ms  %10.0f tps\n", label, s.tasks, s.ms, s.tps);
}

int main() {
    printf("CPU cores: %u\n\n", std::thread::hardware_concurrency());

    printf("── CPU 10us tasks ──\n");
    print("4 core (no expansion)",             bench(4, 4, 10000, 10));
    print("2 core max 8",                      bench(2, 8, 10000, 10));
    print("4 core 4 shards",                   bench(4, 4, 10000, 10, 4));
    print("4 core 2 shards",                   bench(4, 4, 10000, 10, 2));
    print("4 core 8 shards",                   bench(4, 4, 10000, 10, 8));
    print("4 core 16 shards",                  bench(4, 4, 10000, 10, 16));

    printf("\n── CPU 100us tasks ──\n");
    print("4 core (no expansion)",             bench(4, 4, 2000, 100));
    print("2 core max 8",                      bench(2, 8, 2000, 100));

    printf("\n── IO 1ms ──\n");
    print("4 core 200 tasks",                  benchIo(4, 4, 200, 1));
    print("2 core max 8",                      benchIo(2, 8, 200, 1));

    printf("\n── IO 10ms ──\n");
    print("4 core 100 tasks",                  benchIo(4, 4, 100, 10));
    print("2 core max 8",                      benchIo(2, 8, 100, 10));

    printf("\n── Multi-submit (8 threads, 10us) ──\n");
    print("4 core",                            benchMulti(8, 4, 4, 1250, 10));
    print("2 core max 8",                      benchMulti(8, 2, 8, 1250, 10));

    printf("\n── Heavy 10ms ──\n");
    print("4 core 500 tasks",                  bench(4, 4, 500, 10000));
    print("2 core max 8",                      bench(2, 8, 500, 10000));

    printf("\nDone.\n");
    return 0;
}
