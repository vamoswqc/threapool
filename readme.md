1. 为什么要用 std::bind(std::forward<Func>(func), std::forward<Args>(args)...)
① 原始问题：func 参数不定
用户传入：submitTask(fun, 10, "abc", obj)
fun 可能是：int fun(int,string,Obj)，参数数量、类型完全不固定。
但是：
~~~cpp
std::packaged_task<RType()>
~~~
() 代表：这个 packaged_task 只能包装【无参函数】。
队列里统一存的都是 std::function<void()> 无参任务，工作线程调用时直接 task()，不能传参。
bind 作用：参数提前绑定、固化，多参→无参
cpp
运行
// 原本：func(a,b,c) 需要三个实参
// bind之后：auto f = bind(func,a,b,c);
// 调用 f() 等价 func(a,b,c)
完美适配 packaged_task<RType()> 无参格式。
② 为什么套 std::forward（万能转发）
Func&& func、Args&&... args 是万能引用，既能接收左值又能接收右值：
传临时变量 submitTask(func, 1+2, std::string("xxx")) 是右值
传局部变量 int a=1; submitTask(func,a) 是左值
std::forward<Func>(func)：保留原值的左 / 右属性
右值 → 移动构造，不拷贝
左值 → 引用绑定
不用 forward 直接传参：会强制变成左值，频繁发生不必要拷贝、性能暴跌。
一句话：forward + bind = 高效把所有入参打包封存，生成一个零入参的包装函数。
2. 为什么外层套 std::packaged_task<RType()>
packaged_task = 可调用对象 + promise 绑定器，是实现 future 异步拿返回值的核心。
packaged_task<Ret()> 模板参数：返回值 + 无参，刚好接住上面 bind 出来的无参函数。
内部自带一个 std::promise<RType>：
后续 (*task)() 执行函数 → 函数返回值自动存入内部 promise
task->get_future() 取出绑定的 future
用户外部 future.get() 阻塞等待结果
如果不用 packaged_task：
普通 lambda 丢进队列没法把返回值传回调用者，做不到异步返回结果。