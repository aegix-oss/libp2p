# M1 的 base 扩展与源码接入

本文记录 libp2p 在 [base](../base/) 上游提交 `865d85074eda19c38caf10bac5bf79e01de384c0` 上维护的扩展。下文的源码路径均相对于 `base/`。
两个模块均可独立使用，支持 `BASE_ENABLE_COROUTINES=ON/OFF`。用法示例见 [base 中文说明](../base/README.zh-CN.md)。

## 安全随机字节

`base/random.h` 的 `Status FillSecureRandom(span<byte>)` 可在任意线程使用。
空缓冲成功，完整填充才返回 OK。Windows 使用 BCryptGenRandom，Linux/Android
使用 getrandom，macOS 使用 getentropy；不引入 SSL 或 PRNG 回退。
失败后不得使用部分内容。内部短读/失败注入只用于测试，不是应用随机源替换接口。

## 网络监控

`NetworkMonitor::Open(executor, options)` 在运行中的 Executor 所属线程创建。
`Start(callback)` 安装订阅并同步交付初始拥有型快照；初始采样/登记失败返回
Status，不调用 callback。随后相同快照不重复通知；采样错误通知 callback，
恢复后即使值相同也推进 generation，使依赖方能够失效可能过期的缓存。

默认每两秒采样，允许 10ms～1h。所有平台当前均使用定时采样，不提供原生通知
或完整事件日志。接口/路由读取是本地同步系统调用，不发网络探测；操作系统不
提供跨多次枚举的原子性，短暂变化可能被合并或遗漏。快照为尽力而为的观察结果。

| 平台 | 接口/地址 | 路由视图 |
|---|---|---|
| Windows | GetAdaptersAddresses | GetIpForwardTable2，IPv4/IPv6 |
| Linux/Android | getifaddrs | /proc/net/route、/proc/net/ipv6_route；Android 可能禁止访问 |
| macOS | getifaddrs | sysctl NET_RT_DUMP |

ipv4_routes_available/ipv6_routes_available 明确表示路由视图是否可读取，不将
权限失败伪装成“没有路由”。不监控策略路由规则、DNS 配置或 NAT/互联网可达性。
接口记录包含状态、MTU（0 表示未取得）、地址前缀和 IPv6 scope；Windows 同时
保留 IPv4/IPv6 接口索引。generation 从 1 开始，仅属于一个 monitor 生命周期。
`GetNetworkSnapshot()` 每次重新枚举系统，返回 generation=0。`snapshot()` 读取
当前监控快照，未启动或已关闭时返回 FailedPrecondition，采样出错后到恢复前返回 Unavailable。

`NetworkMonitor::Core` 的定义在 `network/network_monitor.h`，成员函数实现在
`network/network_monitor.cc`。`network/network_snapshot.cc` 负责系统枚举、规范化和
`SameNetwork` 比较。启动成功才从空闲切换到回调或协程模式，启动失败可以重试。

Close 停止后续采样；WaitClosed 等当前回调退出，允许在完成回调中销毁对象。
未在回调中时，关闭完成可内联发生。所有操作及析构在所属线程执行，Executor
必须活到清理完成。用户快照回调抛异常会停止监控，WaitClosed 返回 Internal。
回调不应阻塞，数据需要留存时可移动拥有型快照，无须复制借用 IO 缓冲。

### 协程 API（BASE_ENABLE_COROUTINES=ON）

包含 `base/network/network_monitor.h` 即可使用：

```cpp
base::StatusOr<base::NetworkSnapshot> sample =
    co_await monitor->async_wait_change();
base::Status closed = co_await monitor->async_close();
```

- 首次等待自动开始采样并返回初始 `NetworkSnapshot`；后续等待返回变化或采样错误。
- `Start(callback)` 与协程等待互斥；同一 monitor 只允许一个未完成的变化等待。
- 没有等待者时只保留最新结果，下一次等待取走它；这是有界的状态观察，不是事件队列。
- 取消等待会解除登记并取消已排队的交付，但保留采样和待取结果，可再次等待。
- `Close()` 使未完成的变化等待以 Cancelled 完成；关闭后新等待立即返回 Cancelled。
- `async_close()` 等待正在交付的变化和关闭完成，取消不能跳过清理；可用于 `coro::try_(...).finally(...)`。
- 所有调用都在所属 Executor 线程。monitor 和 Executor 必须活到等待及关闭完成，随后才能销毁。

采样与协程通知各自复用一个 `Timer`。通知设置当前单调时间为截止时间，
在等待登记结束后交付。`StopAcceptingTasks()` 会取消待执行的一次性任务，
已创建的 Timer 仍可调度，因此关闭期间也能唤醒挂起的等待者。
`EventLoop::Close()` 后定时器失效，必须事先完成清理。

`BASE_ENABLE_COROUTINES=OFF` 时不声明上述 API、不编译协程适配器；回调 API 与快照类型保持可用。类型统一为 `NetworkSnapshot`。

## 源码接入

独立 base 支持协程 ON/OFF。libp2p 需要启用协程，优先复用父工程的 `base::base` 或 `base`，否则通过 [base.cmake](../cmake/base.cmake) 获取源码。

## 本地补丁清单

- CMakeLists.txt 只增加模块源文件和 Windows 系统库。
- random.h/.cc、internal/random.h：安全随机源与内部测试接缝。
- network/network_monitor.h/.cc、network/network_snapshot.cc：快照、采样、代次及关闭。
- coroutine/network_monitor_awaiter.h/.cc：变化等待与关闭协程，仅在协程开关启用时使用。
- tests/coroutine_network_monitor_test.cc：协程等待、互斥、取消、恢复和关闭测试。
- tests/random_test.cc、tests/network_monitor_test.cc、tests/CMakeLists.txt：扩展契约和测试注册。

各平台的验证范围与结果见 [M1 实现与验收](m1_implementation.md)。
