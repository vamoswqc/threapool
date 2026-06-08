# 关于工作线程

## std::unordered*map<int, std::unique_ptr<WorkerThread>> workers*;

为什么用unordered_map是因为工作线程数量是动态变化的，用vector删除后工作线程索引改变，并且需要移动大量元素。并且用unordered_map可以快速根据线程ID定位线程。
初始: [线程0, 线程1, 线程2, 线程3] // vector
删除线程2:
[线程0, 线程1, 线程3, ???] // 需要移动元素，或标记为 nullptr

## 工作线程函数ThreadPool::workerFunc

1. 使用互斥锁保护任务队列，确保多线程安全访问，队列为空时且线程池没有运行工作线程会自行析构。
   如果线程池在运行但队列为空，线程会进入等待状态
2. 等待任务时的两种模式
   固定模式 (MODE_FIXED)：

```cpp
taskQueue_.waitForNotEmpty(lock);  // 永久阻塞等待
```

```cpp
缓存模式 (MODE_CACHED)：
taskQueue_.waitForNotEmptyWithTimeout(lock, std::chrono::seconds(1));
// 每秒唤醒一次检查是否需要退出空闲线程
```

这是为了避免在缓存模式下创建过多空闲线程。3. 关于工作线程退出：
主动退出：线程池停止时 (isPoolRunning\_ == false)

`if (taskQueue_.waitForNotEmptyWithTimeout(lock, std::chrono::seconds(1))== std::cv_status::timeout)` 等待1秒，若返回的是std::cv_status::timeout，说明等待时间内条件变量没有被唤醒，而只要没返回这个就说明任务队列有新任务。

```cpp
int expectExit = exitThreadCount_.load(); // ①读取当前值（快照A）
if (expectExit > 0 && exitThreadCount_.compare_exchange_weak(expectExit, expectExit - 1))
```

这一句是超时后来进行退出线程，expectExit = exitThreadCount*.load() 只是瞬间快照，CAS 要保证「从 load 到 CAS 中间没有别的线程抢先改了 exitThreadCount*」，所以必须再比对。如果expectExit 还等于现在的值，说明没有别的线程抢先抢了exitThreadCount*，所以代码逻辑让当前exitThreadCount*=expectExit - 1，相当于当前工作线程抢到了退出的这个名额，后续逻辑就是自己退出。

```cpp
workers_.erase(threadid);  // 从线程列表移除
exitCond_.notify_all();     // 通知等待退出的线程
```

其中exitCond*.notify_all() 用于通知等待线程池关闭的调用者：
关闭线程池时线程池会`exitCond*.wait(lock, [this] { return workers\_.empty(); });`（通常是 shutdown() 或 waitForExit()），等待直到所有工作线程退出。
当任意工作线程退出时，调用 notify_all() 唤醒所有等待者，等待线程被唤醒后，可以检查线程池状态或继续执行清理/收尾工作。

## 关于任务提交函数submitTask

1. 为什么要用 std::bind(std::forward<Func>(func), std::forward<Args>(args)...)
   ① 原始问题：func 参数不定
   用户传入：submitTask(fun, 10, "abc", obj)
   fun 可能是：int fun(int,string,Obj)，参数数量、类型完全不固定。
   但是：

```cpp
std::packaged_task<RType()>
```

() 代表：这个 packaged_task 只能包装【无参函数】。
队列里统一存的都是 std::function<void()> 无参任务，工作线程调用时直接 task()，不能传参。
bind 作用：参数提前绑定、固化，多参→无参

```cpp
// 原本：func(a,b,c) 需要三个实参
// bind之后：auto f = bind(func,a,b,c);
// 调用 f() 等价 func(a,b,c)
```

完美适配 packaged_task<RType()> 无参格式。

② 为什么套 std::forward（万能转发）
Func&& func、Args&&... args 是万能引用，既能接收左值又能接收右值：
传临时变量 submitTask(func, 1+2, std::string("xxx")) 是右值
传局部变量 int a=1; submitTask(func,a) 是左值
右值 → 移动构造，不拷贝
左值 → 引用绑定
不用 forward 直接传参：会强制变成左值，频繁发生不必要拷贝、性能暴跌。
一句话：forward + bind = 高效把所有入参打包封存，生成一个零入参的包装函数。2. 为什么外层套 std::packaged_task<RType()>
packaged_task = 可调用对象 + promise 绑定器，是实现 future 异步拿返回值的核心。
packaged_task<Ret()> 模板参数：返回值 + 无参，刚好接住上面 bind 出来的无参函数。
内部自带一个 std::promise<RType>：
后续 (\*task)() 执行函数 → 函数返回值自动存入内部 promise
task->get_future() 取出绑定的 future
用户外部 future.get() 阻塞等待结果
如果不用 packaged_task：
普通 lambda 丢进队列没法把返回值传回调用者，做不到异步返回结果。

# 关于任务队列
