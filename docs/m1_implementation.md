# M1 实现与验收：第三方 base 接入

**修订日期：2026-12-14**  
**设计依据：[设计方案 v3.1](libp2p_design.md)与[实施计划 P1～P3](libp2p_implementation_plan.md)。**<br>
**当前状态：M1 已同步到 base `865d850`。Windows Debug 全工程、独立 base 协程 ON/OFF、迁移安装消费和 6 项 AddressSanitizer 检查通过。Android 仅有旧版本记录，Linux/macOS 原生运行和真实网络切换仍待验证。**

旧 Asio、promise、自定义 Timer 的记录完整保留在[历史档案](m1_implementation_legacy_asio.md)。本轮结果来自当前代码，不继承旧测试结论。

## 1. 基线、完成范围与后续边界

上游 base 提交为 `865d85074eda19c38caf10bac5bf79e01de384c0`，corral 固定为 `e9ece78359266efa79fb83a4947cf648f4779fb8`。此次同步包含 `0b21323`（即时队列与协程分发）、`7d41351`（拆出延迟任务）和 `865d850`（独立调度器）。本地扩展与安装导出保留在工作区，未修改 corral 源码。

libp2p 现仅支持源码接入。下文安装相关的验收结果仅记录 M1 当时的构建情况。

| 工作 | 当前实现 |
|---|---|
| 根工程 | 链接 base::base；p2p_core 为包含 IDs/NetworkContext 的真实静态库 |
| 公开入口 | p2p.h 仅包含已实现 P2P 头文件，清除旧 Asio/失效 base include |
| 依赖 | 复用父工程的 base 目标，缺失时通过 FetchContent 获取 |
| 安全随机源 | **本地新增** base/random.h/.cc，系统安全随机及短读/失败处理 |
| 网络监控 | **本地新增** base/network/network_monitor.h/.cc、network_snapshot.cc |
| P2P 公共类型 | p2p/core/ids.h/.cc、error.h、network_context.h/.cc |
| 验证/示例 | base 扩展测试、独立头文件、P2P 契约/真实 IO、安装消费和网络示例 |
| 尚未实现 | TransportChannel、SharedUdpSocket、Pending、STUN/NAT、打洞、Agent；分别属于 P4～P6 及以后 |

原始第三方 base **没有 NetworkMonitor 和 random**，不能把本轮新增实现表述为上游原有能力。原有 Executor、EventLoop、Timer、UDP/DNS、base::coro 等直接复用。

![目标整体框架](figures/v3/01-overview-transport-channel.png)

图含后续模块。Agent 负责穿透编排，业务取得 unique_ptr<TransportChannel> 后直接通过通道收发；通道保活 SharedUdpSocket，后者持有 base::UdpSocket。该完整链路在 P4/P6 验收，M1 不宣称穿透成功。

## 2. P1 源码接入

- 优先链接 `base::base`，也支持父工程提供的 `base`。
- P2P 要求 BASE_ENABLE_COROUTINES=ON；配置 OFF 明确失败。独立 base 支持 ON/OFF。
- p2p_core 仅依赖 base，未添加 Agent 或算法空 target。
- 父工程通过 `add_subdirectory(libp2p)` 引入源码，按需链接 `P2P::core`。
- 构建时独立编译各个 P2P 公开头文件。
- 根目录中英文 README、CI 和示例改为当前运行时。旧 benchmark 保留为历史源码，不再进入当前默认构建。

### 2.1 公共类型

PeerId 为 32 字节、TransactionId 为 16 字节，使用不同标签防止混用；提供固定长度十六进制解析。SocketId/ChannelId/NetworkId 是不同的 64 位本地 ID 类型。GenerateTransactionId 使用安全随机源，错误直接传播，不降级。

FailureReason 只定义 P2P 诊断原因，不替代 base::Status，也不规定线协议编码。NetworkId 只在一个 NetworkContext 生命周期内比较；跨实例缓存不能仅用数值 ID 判断同一网络。

## 3. P2：运行时复用和安全随机源

### 3.1 运行时

当前代码使用 base::Executor 和 base::coro。TaskProcessor 协调三个调度器，即时任务单独排队，延迟任务和 Timer 共用截止时间堆。

Start() 创建工作线程，Run(callback) 在当前线程运行。启动后才能提交 Post/Invoke/Spawn；有值任务在根任务中等待。资源经 coro::try_(...).finally(...) 排空，再停止 Executor。测试覆盖两种模式、局部取消、finally 和真实 IO 清理。

`PostTask` 返回 `ScopedTask`，`PostDelayedTask` 返回 `ScopedDelayedTask`。`Yield` 使用即时队列，非正的 `WaitFor` 时长按 500 微秒处理。`EventLoop::CreateTimer` 仍创建可重设的单次定时器，`SetDeadline` 使用绝对时间，调度到当前时间可以延后交付。

### 3.2 random 实现

公开接口为 `base::Status FillSecureRandom(std::span<std::byte>)`，可独立于 Executor/协程使用。

| 平台 | 安全随机源 |
|---|---|
| Windows | BCryptGenRandom，bcrypt 系统库 |
| Linux/Android | getrandom；处理 EINTR 和短读 |
| macOS | getentropy，按 256 字节系统限制分段 |

完整填充才返回 OK，空缓冲成功，失败后调用方不得使用部分输出。内部注入测试覆盖短读、零进度、非法长度和系统失败；失败不继续读取或回退 PRNG。P2P Token/挑战语义不进入 base。

**升级检查。** `FillSecureRandom` 只依赖系统随机源与 base 状态类型，不持有任务句柄。调度拆分对它没有接口影响。

## 4. P3：网络监控与 NetworkContext

### 4.1 新增 NetworkMonitor 的实际能力

NetworkMonitor::Open 在运行中的 Executor 所属线程创建；Start(callback) 安装订阅并同步交付初始拥有型快照，随后使用 base Timer 定时采样。默认两秒，允许 10ms～1h。

`GetNetworkSnapshot()` 在 `network_snapshot.cc` 中同步枚举系统，独立调用返回零代次。`snapshot()` 仅查询监控缓存。`Core` 定义在 `network_monitor.h`，方法实现在 `network_monitor.cc`。模式包括空闲、回调、协程、关闭，启动失败时保留空闲模式，可重新启动。

| 平台 | 接口与地址 | 路由来源 / 限制 |
|---|---|---|
| Windows | GetAdaptersAddresses | GetIpForwardTable2；保留 IPv4/IPv6 接口索引 |
| Linux/Android | getifaddrs | /proc/net/route、/proc/net/ipv6_route；Android 可能禁止访问 |
| macOS | getifaddrs | sysctl NET_RT_DUMP |

ipv4_routes_available/ipv6_routes_available 说明路由视图是否可读取。读取失败不等于没有路由；接口枚举失败返回错误。记录接口状态、MTU、地址前缀与 IPv6 scope；快照拥有数据，独立于下一次采样和 monitor 寿命。

**本轮是定时采样实现，未接入平台原生变化通知。** 初始读取和订阅在同一 owner 操作内完成，避免调用方先读后订阅的空窗；操作系统多次枚举并不提供原子快照，采样间的短暂变化仍可能合并或遗漏。覆盖可见接口/地址/路由，不覆盖策略路由规则、DNS 配置、NAT 或互联网可达性。

相同快照不重复回调。变化或读取失败后的恢复推进 generation。读取失败通过回调报告，snapshot() 暂时返回 Unavailable；恢复后可再次查询，不把旧快照当成当前观察。

Close 取消后续采样；WaitClosed 等当前回调退出，可在完成回调中销毁对象。若没有活动回调，完成可内联。操作、回调和析构在同一 Executor 线程；回调异常停止监控并由 WaitClosed 报告 Internal。实现没有额外监控线程或永久强引用环。

### 4.2 NetworkMonitor 协程接口

在 `BASE_ENABLE_COROUTINES=ON` 时提供以下接口，包含 `base/network/network_monitor.h` 即可调用；OFF 时不声明接口、不编译适配器。

```cpp
base::StatusOr<base::NetworkSnapshot> next =
    co_await monitor->async_wait_change();
base::Status closed = co_await monitor->async_close();
```

首次等待自动开始采样并返回初始快照，不需要先调用 Start。后续等待返回变化或采样错误；等待之间只保留最新结果，不增长事件队列。回调/协程模式互斥，并发第二个等待返回 FailedPrecondition。初次读取失败直接返回错误，可重试。

等待被 corral 取消时解除登记和已排队交付，保留采样与尚未消费的结果，可再次等待。Close 使现有等待返回 Cancelled，关闭后新等待也返回 Cancelled。async_close 等当前交付退出，并且不会因任务取消而跳过清理，可放在 coro::try_(...).finally(...) 中。通知复用已有 Timer，停止普通任务接纳后仍能排空；monitor 和 Executor 必须活到所有等待与关闭完成。

**升级检查。** `poll_timer` 和 `notification_timer` 都是可重设的回调 Timer。`StopAcceptingTasks()` 取消待执行的一次性任务后，仍能通过已创建的通知 Timer 交付关闭结果。监控器没有将 `PostDelayedTask` 的返回值存入 `ScopedTask` 的旧用法，保留现有实现。

测试覆盖变化合并、错误恢复、首次失败后重试、回调中销毁、模式互斥、单等待者、取消重等、排队通知取消、停止任务接纳后的关闭、取消后的 finally 清理，以及当前线程/工作线程两种 Executor 模式。根工程的安装消费者实际调用协程 API，协程关闭配置由独立 base 源码构建验证。

### 4.3 NetworkContext

NetworkContext 接收监控快照并保存拥有型状态，不拥有 monitor 或 Agent：

- 首个非零 generation 分配 context 内 NetworkId。
- 重复同代快照返回未变化。
- 较新代次推进 ID，供后续 NAT 缓存失效。
- 过期代次、零代次或同代内容冲突拒绝，不覆盖已有状态。
- monitor 出错时应用先处理错误，不把失败当作空网络；恢复后的新代次会失效旧缓存。

## 5. P3：真实 IO 与存储契约

Socket 配置直接使用 base::SocketOptions。没有额外的 P2P IO 配置包装、通用队列、合批调度器或结果类型。

| 契约 | 本轮验证 |
|---|---|
| 接收 | 唯一接收者；同步适配直接使用原 payload 地址 |
| 按需复制 | 仅测试消费者需跨关闭保存时复制；保留方副本在 Socket 关闭后有效 |
| 发送 | 直接使用 base::Datagram/SendBatchResult；逐包结果不改写 |
| 背压 | 受理超过 max_pending_send_bytes 的批次返回 ResourceExhausted，不调用完成回调 |
| payload 寿命 | 发送存储保持到最终完成；不能异步借用即将失效的接收内容 |
| 关闭 | Socket/DNS 在 finally 中 await async_close，并检查最终状态，再在 owner 线程析构 |
| 网络路径 | IPv4/IPv6 回环、两种 Executor 模式、DNS 数字地址解析 |
| 上游回归 | UDP 部分发送、元数据、截断、取消、offload/回退等沿用当前 base 测试 |

base 回调视图到回调返回失效，协程视图到下一次接收被受理或 Close 前有效。BufferPool 保持所属线程归还和池寿命约束，不视作跨线程租约。

Pending 和真正的共享路由仍在 P4。其限制将直接列入 Agent Config，由组装层传值给 core；core 不依赖 Agent Config，服务总量跨 SharedUdpSocket 统一计数。当前没有实现或宣称完整通道预算。

## 6. 2026-12-14 本机验证结果

Windows 工具链为 MSVC 19.44.35222、Windows SDK 10.0.26100.0、CMake 3.30.1。
Android 为 NDK 26.1.10909125 / Clang 17、armeabi-v7a、API 28 构建，在 Android API 31 设备执行。Android 使用 fmt 11.2.0（提交 40626af88bd7df9a5fb80be7b25ac85b122d6c21）及静态 libc++。

| 配置 / 检查 | 结果 |
|---|---|
| Windows Debug 全工程 | 构建及 CTest 77/77 通过，含新协程测试和安装消费 |
| Windows Debug 独立 base、协程 ON | 构建及 CTest 73/73 通过 |
| Windows Debug 独立 base、协程 OFF | 构建及 CTest 66/66 通过 |
| 根工程安装消费 | 迁移前缀后分别构建并运行只链接 base 和链接 P2P 的消费者，检查 base 不导入 P2P |
| 全工程 OFF 负向配置 | 按预期拒绝，明确提示 P2P 需要协程 |
| MSVC AddressSanitizer | random、NetworkMonitor 回调/协程、coroutine finally、P2P 公共契约、真实 IO 共 6/6 通过 |
| Android Debug（此前版本） | 协程 API 新增前曾交叉编译并运行 11 个程序；此次未部署或执行设备测试 |
| Linux/macOS | 本轮未原生编译运行，不继承旧 Asio 记录 |
| 真实网络变化 | 未执行断网/换网/路由修改；变化、合并、错误及关闭通过注入测试覆盖 |
| Windows Release、其他 sanitizer、性能 | 本轮未测，不作通过或性能声明 |

此前 Android 11 个程序为 random、network_monitor、status、executor、coroutine_timer、coroutine_finally、dns_resolver、udp_socket、p2p_m1_contracts、p2p_m1_io 和 p2p_m1_network_example。按用户要求，后续验证仅在本机进行，不再部署或执行嵌入式设备测试。

各构建目录的 `Testing/Temporary/LastTest.log` 保存最近一次 CTest 结果，后续重跑会覆盖。本轮全工程使用 `build/m1-v3`，独立 base ON 使用全新目录 `build/base-865d850-on`，OFF 使用 `build/base-m1-v3-no-coro`，AddressSanitizer 使用 `build/m1-v3-asan`。`m1-v3-android` 仅保留此前产物。

### 6.1 复现入口

```powershell
cmake -S . -B build/m1-v3 -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON -DBASE_BUILD_EXAMPLES=ON -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=E:/path/to/corral
cmake --build build/m1-v3 --config Debug --parallel 2
ctest --test-dir build/m1-v3 -C Debug --output-on-failure

cmake -S base -B build/base-865d850-on -G "Visual Studio 17 2022" -A x64 -DBASE_ENABLE_COROUTINES=ON -DBASE_BUILD_TESTS=ON -DBASE_BUILD_EXAMPLES=ON -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=E:/path/to/corral
cmake --build build/base-865d850-on --config Debug --parallel 2
ctest --test-dir build/base-865d850-on -C Debug --output-on-failure

cmake -S base -B build/base-no-coro -DBASE_ENABLE_COROUTINES=OFF -DBASE_BUILD_TESTS=ON -DBASE_BUILD_EXAMPLES=ON
cmake --build build/base-no-coro --config Debug --parallel 2
ctest --test-dir build/base-no-coro -C Debug --output-on-failure
```

替换 corral 和工作目录为实际路径。安装验证脚本对每次检查生成独立前缀，验证迁移后的安装目录。CI 已更新 Windows/Linux/macOS、Debug/Release、P2P/base ON/base OFF 矩阵；修改工作流不代表远程 CI 已运行。

### 6.2 尚未关闭的验收项

- [x] P1：根 CMake、公开类型/头文件、安装导出及消费。
- [x] P2：运行时接入、random、取消和 finally 已在本轮 Windows 构建中验证。
- [x] P3 实现：UDP/DNS 接入、NetworkMonitor、NetworkContext、真实 IO 示例和测试。
- [ ] P3 跨平台验收：补 Linux/macOS 原生运行及源码接入验证。
- [ ] 真实网络切换：接口上下线、地址/路由改变、权限受限和长期运行。
- [ ] M1 整体验收：补齐上述缺口后关闭；不把部分平台通过改写为全平台完成。

## 7. 维护与后续交接

base 本地修改和 API 说明见[通用扩展清单](m1_extensions.md)。
源码入口：[random](../base/random.h)、[NetworkMonitor](../base/network/network_monitor.h)、
[NetworkContext](../p2p/core/network_context.h)、[M1 网络示例](../examples/m1_network.cc)、
[真实 IO 契约](../tests/m1_io.cc)。

P4 从已经验证的 base 数据报/关闭契约继续实现 TransportChannel 与共享路由，
P6 再验收路径确认、唯一成功终态和业务接走通道。P0 的完整 Agent 受理形式、
授权字段、最后句柄清理和协议常量仍需在对应实现前锁定。
