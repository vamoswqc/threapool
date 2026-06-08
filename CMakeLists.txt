cmake_minimum_required(VERSION 3.10)
project(ThreadPool VERSION 1.0)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)

add_library(threadpool STATIC
    threadpool.cc
    worker_thread.cc
)
target_link_libraries(threadpool PUBLIC Threads::Threads)
target_include_directories(threadpool PUBLIC ${CMAKE_SOURCE_DIR})
target_compile_options(threadpool PRIVATE -Wall -Wextra -pthread)

add_executable(${PROJECT_NAME} main.cpp)
target_link_libraries(${PROJECT_NAME} PRIVATE threadpool)

add_executable(benchmark test/benchmark.cpp)
target_link_libraries(benchmark PRIVATE threadpool)

add_executable(bench_cap test/bench_cap.cpp)
target_link_libraries(bench_cap PRIVATE threadpool)

add_executable(bench_cap2 test/bench_cap2.cpp)
target_link_libraries(bench_cap2 PRIVATE threadpool)

add_executable(bench_cap3 test/bench_cap3.cpp)
target_link_libraries(bench_cap3 PRIVATE threadpool)

add_executable(bench_cap4 test/bench_cap4.cpp)
target_link_libraries(bench_cap4 PRIVATE threadpool)