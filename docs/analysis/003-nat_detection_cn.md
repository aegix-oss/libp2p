# 003 UDP NAT 类型检测源码解析：从单轮证据到最终判定

上篇 [002 STUN Binding](002-stun_cn.md) · [源码学习目录](README.md) · 下篇 [004 候选配对与 Socket 管理](004-candidates_and_sockets_cn.md)

> **本篇先看什么**　先用第 4、5 节比较过滤和映射，再按第 6～8 节合并证据。第一次阅读可暂时跳过跨轮排序和端口预测。

同一台设备连续运行两次，为什么一次得到 `PortRestricted`，另一次只剩 `mapping=EIM filtering=Unknown`？先看过滤复检是否成功，再看本轮的回复来自哪个公网出口。最后读 `Selected round`，它标明程序采用了哪一轮的结论。

要读懂这份输出，先把两个判断分开。**映射是否随目的地变化**，要比较同一个 Socket 访问不同目标时得到的公网地址和端口。**端口是否有递增规律**，还要确认这些端口来自可比较的样本。前一个问题有了答案，后一个仍可能无法确定。

下面沿 [nat_detect](../../examples/nat_detect/main.cc#L281) 的调用顺序，从一份公网日志追到 `NatInfo::nat_type()`。日志里看不到的逐包过程，用回归测试中的固定输入演算。若需先了解映射和过滤的区别，可阅读 [STUN 地址探测与 UDP 打洞原理](000-stun_and_udp_hole_punching_cn.md)。

每段源码上方有两个链接。点击函数名可查看完整实现，点击文件名和行号可定位到本段重点讲解的语句。代码块保留函数签名与相关的外层控制结构，`// ...` 表示此处省略了源码，中文注释说明关键语句的作用。

| 阅读路线 | 关注的问题 |
|---|---|
| [1 公网实测](#output) → [2 探测调度](#entry) | 哪些节点会被访问？为什么同轮共用端口、重试却要换端口？ |
| [3 Binding 事务](#binding) → [4 过滤测试](#filtering) → [5 映射测试](#mapping) | 如何确认回复有效？改变回复来源和改变请求目的地分别能测出什么？ |
| [6 多目标汇总](#summary) → [7 端口补测](#extra) → [8 类型判定](#classification) | 哪些观测能合并？为什么相邻的两个端口不足以判定递增？ |
| [9 复现与排查](#debug) | 怎样区分换源超时、复检失败和多出口分流？业务应如何复用结果？ |

<a id="output"></a>

## 1. 公网实测：先看选中轮次，再追溯逐目标证据

在 Windows 工程根目录运行以下命令。

```powershell
cmake -S . -B build -DP2P_BUILD_EXAMPLES=ON
cmake --build build --config RelWithDebInfo --target nat_detect
.\build\examples\RelWithDebInfo\nat_detect.exe
```

### 1.1 当前默认模式的首轮输出

以下摘自 2026-12-16 的实测，省略了部分字段。L 代表本地 IPv4 地址，P1、P2 代表两个不同的公网 IP。单次结果只描述当时的网络路径。

```text
Round 1/3 STUN targets: 3 Primary socket: 0.0.0.0:52529
stun.miwifi.com    change-both=timeout change-port=timeout filter-check=ok final-check=ok
211.159.178.231:8489  change-both=no-other-address
stun.225284.xyz       change-both=no-other-address
Selecting network path L:52529 -> P2:43190 (IP match only)
Selected round 1 mapping=APDM filtering=APDF NAT=Symmetric
```

小米返回 P2:43190。两次换源都超时，原地址复检成功，探测器据此推断 APDF。映射测试另外得出 APDM。两台 EasyTier 服务分别看到 P1:3158 和 P1:11795，缺少换源所需的备用地址。默认模式按首个有效目标的本地 IP 和公网 IP 筛选，这次只保留小米的证据，故 `filtering_confidence=single-source`。过滤已有结论，程序没有访问海外备用节点。

**两次换源超时本身不足以判定 APDF。** 如果原地址复检也超时，即使之后映射测试确认了 EIM，过滤仍为 Unknown。此时命令行工具会在剩余轮次内换端口重测。单凭这些超时无法区分无线丢包、路径变化和服务器响应异常。

### 1.2 历史五目标样本与库的单轮汇总

第 6～8 节沿用 2026-12-15 的 Windows Release 日志，解释 `Summarize`、`ApplyExtra` 和 `nat_type()`。下面是旧版一次运行的原始观测，当前无参数运行不会同时访问这五个节点。要复现相同的目标组合，可将表中第一列的五个地址按顺序作为命令行参数传入。显式指定目标时不会自动筛选出口。

| 输入目标 | 本轮实际请求目标 | 本地端点 | 服务器看到的客户端 | mapping | filtering |
|---|---|---|---|---|---|
| 211.159.178.231:8489 | 211.159.178.231:8489 | L:63730 | P1:3142 | Unknown | Unknown |
| stun.225284.xyz | 43.228.79.100:3478 | L:63730 | P1:11764 | Unknown | Unknown |
| 47.115.208.211:11010 | 47.115.208.211:11010 | — | timeout | — | — |
| stun.miwifi.com | 111.206.174.3:3478 | L:63730 | P2:40308 | APDM | APDF |
| stun.chat.bilibili.com | 180.76.162.88:3478 | L:63730 | P1:48415 | Unknown | Unknown |

```text
Valid targets: 4/5 distinct response endpoints=7
Multiple public IPs; no shared port trend.
Extra socket -> 211.159.178.231:8489 local=L:52719 mapped=P1:3143
mapping=APDM filtering=APDF NAT=Symmetric allocation=Unknown stride=0 allocation_confidence=0
```

先区分三个字段。`mapped` 是服务器看到的公网地址和端口，`mapping` 描述更换目的地后这个地址和端口是否改变，`allocation` 描述端口分配规律。因此，第一行即使有 `P1:3142`，`mapping` 也可以是 `Unknown`。

[PrintRound](../../examples/nat_detect/main.cc#L203) 先打印本轮全部目标。即使某个出口稍后被排除，仍能在这里看到原始观测。

```cpp
void PrintRound(const NatDetectionResult& result,
                const std::vector<std::string>& labels) {
  // ...
  // 按请求目标的原始顺序显示，包括超时项。回包先后不会改变下标。
  for (size_t i = 0; i < result.probe_results.size(); i++) {
    // probe 引用第 i 个目标的整条记录，包含初次回复和复核状态。
    auto& probe = result.probe_results[i];
    // v 只描述这个目标。此处的 Unknown 不能代表整轮检测失败。
    auto& v = probe.nat_info;
    // labels[i] 是输入的名字，target 是此次 DNS 解析后实际访问的端点。
    std::cout << labels[i] << " (" << probe.target.ToString() << ") ";
    // ...
  }
  // ...
}
```

[计数输出](../../examples/nat_detect/main.cc#L232-L239) 读取筛选前的整轮结果。有效主目标数和实际回复端点数是两个不同的量。

```cpp
void PrintRound(const NatDetectionResult& result,
                const std::vector<std::string>& labels) {
  // ...
  // 跳出逐目标循环后，读取 Summarize 汇总并经补测修正的结果。
  auto& n = result.nat_info;
  // 分子只算仍有映射的主目标，分母包括已发起探测但超时的目标。
  std::cout << "Valid targets: " << result.valid_target_count << "/"
            << result.probe_results.size()
    // 备用端点也可能成功回包，所以 4 个有效目标可以对应 7 个不同来源。
            << " distinct response endpoints=" << result.distinct_source_count
            << '\n';
  // ...
}
```

| 表达式 | 保存什么 | 可能同时成立的情况 |
|---|---|---|
| `probe.initial_binding` | 初次 Binding 的原始结果 | 初次成功，稍后复核失败，仍能查到原始消息 |
| `probe.nat_info`，即上面的 `v` | 单个目标当前可用的证据 | `mapped` 有值，但该行无法单独判定 `mapping` |
| `result.nat_info`，即上面的 `n` | 整轮共同结论 | `mapping` 仍可为 Unknown，但已确认 `destination_dependent` |
| `n.allocation` | 端口分配模式、步长、置信值 | 能判为对称型，却无法预测下一次分配的方向 |

[PrintSummary](../../examples/nat_detect/main.cc#L266) 调用 `n.Type()` 计算类型。当前工具先打印每个可用轮次的摘要，关闭各轮主 Socket 后再输出 `Selected round`。

<a id="entry"></a>

## 2. 探测调度：一轮共用一个主 Socket，重试重新绑定

[Run](../../examples/nat_detect/main.cc#L92) 负责选择目标、创建 Socket 和决定是否继续。库函数 `DetectNatType` 每次只处理调用方传入的一个主 Socket，内部可以另外打开一个端口补测分配方向。

![单轮先过滤再映射，按需补测后筛选出口。过滤未确定时使用新端口进入下一轮。](figures/nat_detection_flow.svg)

### 2.1 默认节点、轮次与出口选择

[默认列表](../../examples/nat_detect/main.cc#L27-L31) 包含五个不同服务。小米、MixVoIP 和 SIP.US 用于尝试换源测试，两台 EasyTier 节点提供额外的公网映射观测。能否换源取决于当次回复中的 `OTHER-ADDRESS` 和后续事务。

| 轮次 | 本轮主目标（未注明端口时使用 3478） | 进入条件 |
|---|---|---|
| 1 | `stun.miwifi.com`、`211.159.178.231:8489`、`stun.225284.xyz` | 无参数启动 |
| 2 | `stun.miwifi.com`、`stun.mixvoip.com` | 首轮无可用结果或过滤未知 |
| 3 | `stun.mixvoip.com`、`stun.sip.us` | 前两轮仍未取得可用过滤结论 |

[目标解析](../../examples/nat_detect/main.cc#L113-L145) 只查询当前轮次需要的名字。每个名字的 IPv4 结果去重、打乱并缓存，按轮次轮换，只有一个地址时仍会复用它。同轮相同 IP 和端口只探测一次。解析失败的地址不计入分母，已发起但超时的目标会计入。

[命令行入口](../../examples/nat_detect/main.cc#L281) 还支持两种模式。`--easytier` 从 `stun.easytier.cn` 的 TXT 记录最多取 16 项，再追加小米、bilibili 和 hitv。显式传入地址时仅访问指定列表。这两种模式最多也尝试三轮，每轮沿用自己的服务列表，不套用默认的节点分组和出口筛选。

**为什么重试要换端口？** 映射阶段已经主动向备用地址发包。如果复用原端口，上一轮建立的放行状态可能让换源回复通过。[Run](../../examples/nat_detect/main.cc#L146-L195) 每轮绑定一个新主 Socket，保留先前的主 Socket 直到所有轮次结束，以免系统立刻复用端口。单笔 Binding 内的三次发送仍共用事务 ID 和 Socket，详见第 3 节。

**如何处理不同出口？** 默认模式先打印原始观测，再用已选轮次的本地 IP 和公网 IP 作为基准。尚无基准时，取本轮按输入顺序排列的首个有效映射。遇到多出口或与基准不符时，[SummarizeNatPath](../../p2p/nat/nat_detector.cc#L432) 只保留两个 IP 都匹配的主目标，重新统计来源、分类和置信度，不沿用额外 Socket 的补测。筛选后为空就跳过该轮。跨轮只比较 IP，不要求新端口与原端口相同。

**何时停止，采用哪轮？** 可用轮次的 `filtering` 已知就停止，即使 NAT 类型仍为 Unknown。反过来，目的相关映射即使已足以判为 Symmetric，只要过滤未知，仍会尝试剩余轮次。[轮次排序](../../examples/nat_detect/main.cc#L103-L108) 依次比较 NAT 类型是否已知、过滤是否已知、映射是否已知、有效主目标数。完全相同时保留较早的一轮。最终选用一整轮，不跨端口拼接证据。

[单轮调用](../../examples/nat_detect/main.cc#L159) 的核心语句如下。

```cpp
coro::Task<void> Run(base::Executor& e,
                     const std::vector<std::string>& names,
                     int& code) {
  // ...
  for (int round = 0; round < kRounds; ++round) {
    std::vector<Address> targets;
    std::vector<std::string> labels;
    // ...
    // 本轮所有目标共用一个主端口。轮次切换后再申请新端口。
    auto io = SharedUdpSocket::Open(e, {base::IpAddress::Any4(), 0}, {},
                                    std::make_shared<PendingBudget>());
    // ...
    // 打开成功后保留 Socket，避免后续轮次立即复用刚才的端口。
    sockets.push_back(*io);
    // ...
    auto current = co_await DetectNatType(*io, std::move(targets));
    PrintRound(current, labels);
    // ...
  }
  // ...
}
```

这里的 `*io` 是主 Socket 的共享指针，`targets` 的类型是 `std::vector<Address>`。C++ 在编译时根据第二个参数的类型选择重载，运行时的元素数量不参与选择。

| 调用路径 | 主探测之后做什么 | 调用方得到什么 |
|---|---|---|
| [单个 Address](../../p2p/nat/nat_detector.cc#L603) → [Measure](../../p2p/nat/nat_detector.cc#L494) | 把一个地址包装为向量，调用 `ProbeNatBehavior`，取 `result.nat_info` | `NatInfo` |
| [地址向量](../../p2p/nat/nat_detector.cc#L554) → `ProbeNatBehavior` | 保留逐行结果，按条件尝试第二个 Socket | `NatDetectionResult` |

因此即使执行 `nat_detect.exe stun.miwifi.com`，demo 仍能打印逐行证据。只有一个主目标时，后面的 `valid_target_count < 2` 会阻止额外 Socket 补测。单台服务若支持多个回复端点，仍可能完成映射与过滤分类。

### 2.2 `DetectNatType` 如何让每笔 Binding 复用主 Socket

多目标重载把主 Socket 捕获到 `ask` 中。下面先跟到 `ProbeNatBehavior` 返回为止。[第 7 节](#extra) 再看调用方在什么条件下另开一个 Socket。

[`DetectNatType`](../../p2p/nat/nat_detector.cc#L554) · [nat_detector.cc · L560–564](../../p2p/nat/nat_detector.cc#L560-L564)

```cpp
coro::Task<NatDetectionResult> DetectNatType(SharedUdpSocket::Ptr s,
                                             std::vector<Address> targets,
                                             NetworkId net,
                                             int ms) {
  // 按值捕获共享指针 s 和首轮超时 ms。每次 ask 都在同一个主 Socket 上执行。
  Probe ask = [s, ms](Address t, ChangeRequest change, Address expected) {
    // t 指定请求去向，expected 指定谁能回包。换源测试故意让二者不同。
    return Bind(s, t, change, expected, ms);
  };
  // 将地址列表和调用方法交给探测算法。此处返回的是补测前的整轮结果。
  auto result =
      co_await ProbeNatBehavior(std::move(targets), std::move(ask), net);
  // ...
}
```

`Probe` 是一个[可调用对象类型](../../p2p/nat/nat_detector.h#L35)。闭包按值保存同一个 `s` 和首轮等待时间 `ms`，每次调用 `ask` 都把它们传给 `Bind`。代码只移动了目标向量和可调用对象，没有为每台服务重新绑定端口。否则端口变化可能来自本机换了 Socket，无法归因于访问目标变化。

把 `ask(t, change, expected)` 读成一句话就容易理解后面的协议流程。**把请求发给 t，要求服务器按 change 换源，成功响应只接受 expected 发来的匹配报文。** 普通请求的第一个和第三个参数相同，过滤测试中它们可以不同。

### 2.3 `ProbeNatBehavior` 为什么先完成所有过滤测试，再测映射

[ProbeNatBehavior](../../p2p/nat/nat_detector.cc#L450) 用 `base::Clock::Get()->Now()` 记录开始时间，保存网络代次，再过滤没有端口或地址未初始化的输入。这里再次去重，保证直接调用库的业务代码也能得到一致结果。没有有效输入就返回空的 `NatDetectionResult`。

[`ProbeNatBehavior`](../../p2p/nat/nat_detector.cc#L450) · [nat_detector.cc · L471–489](../../p2p/nat/nat_detector.cc#L471-L489)

```cpp
coro::Task<NatDetectionResult> ProbeNatBehavior(std::vector<Address> input,
                                                Probe ask,
                                                NetworkId net) {
  // ...
  // 一次性分配槽位。后面协程持有元素引用，执行期间不再扩容。
  result.probe_results.resize(targets.size());
  std::vector<Task> filters, mappings;
  for (size_t i = 0; i < targets.size(); ++i) {
    // 每个目标只写自己的槽位，避免异步返回打乱目标和结果的对应关系。
    auto& probe = result.probe_results[i];
    probe.target = targets[i];
    // 复制开始时间与网络代次。之后该行的映射、过滤字段独立更新。
    probe.nat_info = result.nat_info;
    // 传入完整目标列表，Filter 才能发现备用地址是否被其他主请求提前访问。
    filters.push_back(Filter(probe, ask, targets));
  }
  // 第一道等待。任何一行还在试换源回复时，都不能主动访问备用端点。
  co_await coro::allOf(std::move(filters));
  // No active traffic to OTHER-ADDRESS until every filter has finished.
  for (auto& probe : result.probe_results) {
    // Map 读取本行初始回复中的 OTHER-ADDRESS，无备用地址的行会直接返回。
    mappings.push_back(Map(probe, ask));
  }
  // 第二道等待。每一行都完成映射探测或提前返回后，才知道哪些映射仍有效。
  co_await coro::allOf(std::move(mappings));
  // 汇总只执行一次，将有效行的证据写入 result.nat_info。
  Summarize(result);
  co_return result;
}
```

这里有两类顺序。结果按输入顺序保存，网络请求则分两个阶段并发执行。代码中的 `coro` 是 `base::coro` 的命名空间别名。

- `resize` 一次性分配所有 [StunProbeResult](../../p2p/nat/nat_detector.h#L39)。协程拿到的是对应槽位的引用。回包先后顺序不改变行号，超时的行也不会挤掉下一行。
- `probe.nat_info = result.nat_info` 是一次复制。各行继承相同的开始时间和网络代次，各自修改自己的 `NatInfo`。直到 `Summarize` 才把它们合到一起。
- 第一处 `allOf` 等所有过滤测试结束。假设要验证尚未联系过的 B:q 能否回包，若另一个协程先向 B:q 发包，NAT 可能已经放行它。此时收到回复就无法说明原来的过滤条件。
- 第二处 `allOf` 保证所有映射测试和必要的复核已经结束。若提前汇总，稍后被撤销的映射就可能进入分类。

两次等待只能约束本轮发包顺序。先前的业务流量也可能让 NAT 放行某个来源，因此调用方最好提供新 Socket。接下来跟进第一行的 `Filter`，看它发出的第一笔 `ask(a, ChangeRequest::None, a)` 如何填入本地端点和公网映射。

<a id="binding"></a>

## 3. Binding 事务：如何确认一条 STUN 回复属于当前请求

### 3.1 区分请求目标、回复来源、本地端点和公网映射

[Filter](../../p2p/nat/nat_detector.cc#L183) 先向主目标发送普通 Binding 请求。它需要同时知道服务器看到的公网映射，以及这份回复实际到达的本地地址。两者来自不同位置。

[`Filter`](../../p2p/nat/nat_detector.cc#L183) · [nat_detector.cc · L186–200](../../p2p/nat/nat_detector.cc#L186-L200)

```cpp
static Task Filter(StunProbeResult& probe,
                   const Probe& ask,
                   const std::vector<Address>& targets) {
  // a 是服务端主目标 A:p，后面的换源请求仍然发给它。
  auto a = probe.target;
  // n 是当前探测行的引用，修改 n 就会更新 probe.nat_info。
  auto& n = probe.nat_info;
  // ChangeRequest::None 请求普通 Binding，要求 A:p 自己回复，建立基准映射 M0。
  probe.initial_binding = co_await ask(a, ChangeRequest::None, a);
  // 没有 M0 就无法判断后续映射是否变化。保留原始失败信息供 demo 输出。
  if (!probe.initial_binding.message ||
      !probe.initial_binding.message->mapped) {
    co_return;
  }
  // local 来自本机收包元数据，mapped 来自服务器视角，两者要分开保存。
  n.local = probe.initial_binding.local;
  n.mapped = probe.initial_binding.message->mapped;
  // 只有收到并校验通过的来源才计入统计，单纯发出请求不计数。
  probe.response_sources.push_back(a);
  // ...
}
```

把第一轮第一行代入。`ask(a, ChangeRequest::None, a)` 发普通 Binding，请求和期望回复都使用 `211.159.178.231:8489`。

| 地址 | 第一行的值 | 何时读到 |
|---|---|---|
| 请求目标 `target` | 211.159.178.231:8489 | 发送前由 `probe.target` 给出 |
| 实际回复来源 `d.peer` | 211.159.178.231:8489 | 收包时与 `expected` 比较 |
| 本地端点 `*d.info.local_address` | L:63730 | 收包元数据，写入 `Reply::local` |
| 公网映射 `m->mapped` | P1:3142 | 从回复内容解码，表示服务器看到的客户端 |

这解释了两个容易混淆的打印值。`Primary socket: 0.0.0.0:63730` 是本机通配绑定，`local=L:63730` 是这一包实际到达的本地端点。`mapped=P1:3142` 则由服务器报告。判定端口是否保留时比较 63730 和 3142，服务器的 8489 不参加这个比较。

### 3.2 `Bind` 如何用回复来源和事务 ID 匹配并发请求

[Bind](../../p2p/stun/stun.cc#L20-L37) 为每笔事务生成一个随机 ID，编码一次请求。它先通过 [RegisterPacketHandler](../../p2p/core/shared_udp_socket.cc#L124-L152) 注册优先级为 100 的处理器，再开始发送。[DispatchPackets](../../p2p/core/shared_udp_socket.cc#L190-L239) 跳过截断或缺少本地目的地址的包，按优先级尝试匹配。某笔事务返回 `true` 后，本包分发结束。若没有订阅认领，优先级为 0 的业务通道还有机会通过 [DispatchChannel](../../p2p/core/shared_udp_socket.cc#L252-L277) 按地址对匹配。

[Bind 的接收回调](../../p2p/stun/stun.cc#L43-L76) 区分换源成功和协议错误。假设请求发往 A:p，要求 B:q 回复，A:p 返回的成功响应不能证明 B:q 能穿过 NAT，但 A:p 返回的 420 能说明服务端拒绝了换源请求。

```cpp
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       ChangeRequest change,
                       Address expected,
                       int ms) {
  // ... 生成事务 ID，构造发送报文
  auto result = std::make_shared<Result>();
  auto subscription = io->RegisterPacketHandler(
      100,
      [result, target, expected, id = req.id](auto& d) {
        // 已触发的事件会一直保持就绪，避免迟到的重复包改写结果。
        // 保留原地址 target，因为服务端可以从那里报告协议错误。
        if (result->ready.triggered() ||
            (d.peer != expected && d.peer != target)) {
          return false;
        }
        auto m = Decode(d.payload);
        if (!m || m->id != id) {
          // 允许同一 Socket 上的其他事务继续匹配这份报文。
          return false;
        }
        if (m->type == MessageType::BindingError) {
          // 保存错误详情。此时没有可用于比较的映射，也不应报告超时。
          result->reply.error = std::move(m->error);
        } else {
          // 成功必须来自期望地址，并核对可选的来源声明和映射地址族。
          if (m->type != MessageType::BindingSuccess || d.peer != expected ||
              (m->origin && m->origin != expected) ||
              m->mapped->host().family() != expected.host().family()) {
            return false;
          }
          // 保存服务端观测值和本机实际收包地址。
          result->reply = {std::move(m), *d.info.local_address};
        }
        // 结果写完后再触发本次事务的事件，唤醒等待中的 Bind。
        result->ready.trigger();
        return true;
      },
      [result](auto) {
        // Socket 接收错误也能结束等待。若已有结果，保留先到的响应。
        if (result->ready.triggered()) {
          return;
        }
        result->ready.trigger();
      });
  // ... 发送和重传期间始终持有 subscription
}
```

两笔事务同时发向 A:p 时，各自拥有独立的 `Result`。即使响应乱序到达，也只有 ID 匹配的事务会触发自己的 `ready`。可对照 [Reordered 测试](../../tests/m2.cc#L496-L533) 查看重复和乱序回复。

`m->mapped` 是可选值，为什么成功分支可以直接读取地址族？[Decode](../../p2p/stun/codec.cc#L341-L343) 调用 [Parse](../../p2p/stun/codec.cc#L206-L224) 校验报头、消息类型和事务 ID 的字节范围，再解析属性。[地址解码](../../p2p/stun/codec.cc#L273-L305) 只允许成功响应携带地址。

```cpp
static std::optional<Message> Parse(base::ConstBuffer b,
                                    std::optional<BindingError>* issue) {
  // ... 校验报头，确定消息类型，准备 plain 和 m
  for (size_t pos = 20; pos < b.size();) {
    auto t = Get(b, pos), n = Get(b, pos + 2);
    size_t p = pos + 4;
    // ...
    if (t == kChangeRequest) {
      // ... 省略换源、指纹、软件标识和错误相关分支
    } else if (t == kMappedAddress || t == kXorMappedAddress ||
               t == kResponseOrigin || t == kOtherAddress) {
      // ...
      const bool mask = t == kXorMappedAddress;
      // ...
      // out 绑定到将要写入的字段。普通地址先存 plain，XOR 地址直接写 m.mapped。
      // 0x802b 表示回复来源，0x802c 表示可用于后续探测的备用地址。
      auto& out = t == kMappedAddress      ? plain
                  : t == kXorMappedAddress ? m.mapped
                  : t == kResponseOrigin   ? m.origin
                                           : m.other;
      // 端口位于属性值偏移 2 处。只有 XOR 地址需要与 Cookie 高 16 位异或还原。
      auto port = Get(b, p + 2) ^ (mask ? 0x2112 : 0);
      // ...
    } else if (t < 0x8000) {
      // ... 处理其他必选属性
    }
  }
  // ... 检查错误响应及其属性
  m.include_mapped = plain.has_value();
  // 两种映射同时出现时，优先使用 XOR 地址，与出现顺序无关。
  if (!m.mapped) {
    m.mapped = plain;
  }
  // 只有成功响应必须有映射。错误响应通过独立的 error 字段传递。
  if (success && !m.mapped) {
    return {};
  }
  return m;
}
```

[WriteAddressAttribute](../../p2p/stun/codec.cc#L86-L100) 编码 XOR 映射时对端口使用 `0x2112`，对 IP 使用报头中的 Cookie 和 IPv6 所需的事务 ID 字节。[Parse 收尾](../../p2p/stun/codec.cc#L330-L338) 拒绝缺少映射的成功响应。自行给 `ProbeNatBehavior` 注入测试探针时，也要保证 `Reply::message` 有值就携带映射，因为后面的 `Map` 会直接解引用。

### 3.3 `Bind` 如何区分成功、协议错误、本地失败和超时

[发送与等待循环](../../p2p/stun/stun.cc#L77-L100) 使用同一事件完成两件事。`triggered()` 同步查询接收侧是否已有结果，`get()` 提供可等待对象。调用 `trigger()` 会记住触发状态并唤醒等待者。

```cpp
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       ChangeRequest change,
                       Address expected,
                       int ms) {
  // ...
  // 最多发送三次，包含首发。每次复用同一份编码报文和事务 ID。
  for (int i = 0; i < 3; i++) {
    // 等待本地发送完成。发送失败时没有可用于判断过滤行为的观测。
    auto sent = co_await io->async_send(packet);
    if (!sent.status.ok()) {
      co_return Reply{};
    }
    // 收包回调可能比发送完成更早执行。事件会保留触发状态。
    if (result->ready.triggered()) {
      co_return result->reply;
    }
    // 同时等待本笔事务的事件和本轮计时器。一项完成后请求取消另一项。
    co_await coro::anyOf(
        result->ready.get(),
        io->executor().WaitFor(base::TimeDelta::FromMilliseconds(ms << i)));
    // 只要接收侧已经触发事件，就返回成功消息、协议错误或接收失败。
    if (result->ready.triggered()) {
      co_return result->reply;
    }
    // 计时器到期且事件尚未触发。保留原订阅，仍能接收上一轮的迟到响应。
  }
  // 三轮等待全部耗尽，Filter 才能将这次观测记为超时。
  co_return Reply{{}, {}, true};
}
```

默认 `ms=300`，三次响应窗口分别为 300、600、1200 ms。2.1 秒是单笔事务的累计响应等待上限，不包括本地发送和调度时间。整轮可能有多笔串行事务。事件与协程之间的唤醒顺序见 [STUN Binding 源码解析第 5 节](002-stun_cn.md)。

| `Bind` 返回值 | 典型原因 | 对过滤测试的影响 |
|---|---|---|
| `message` 有值 | 收到匹配的成功响应 | 继续核对本地地址及映射是否与基准一致 |
| `error` 有值 | 如单 Socket 服务返回 420，拒绝换源 | 记为 `Error`，不能据此推断 NAT 拦截 |
| `timeout=true` | 三次响应窗口均耗尽 | 双换源超时后才试只换端口，后者也超时才复查原地址 |
| `message` 和 `error` 均为空且未超时 | 参数、随机数生成、发送或接收失败 | 记为 `Error`，缺少可用于分类的观测 |

例如第一次换源测试收到 420，[CompareBinding](../../p2p/nat/nat_detector.cc#L168-L180) 会返回 `Error`。[Filter](../../p2p/nat/nat_detector.cc#L221-L249) 不进入只换端口的超时分支，过滤行为保留 `Unknown`。可对照 [Transactions](../../tests/m2.cc#L572-L576) 中对错误码和 `timeout` 的断言。

回到 `Filter`。初次请求失败时，这个目标没有可用的基准映射。成功时，`Filter` 保存 `local`、`mapped` 和第一个回复来源。此时确认的只有主目标可以回包。要判断其他来源能否通过 NAT，下一笔请求必须让服务器改变回复来源，同时保持客户端的请求目标不变。

<a id="filtering"></a>

## 4. 过滤测试：固定请求目标，改变回复来源

公网日志没有逐笔记录换源请求。为看清 `Filter` 如何判定过滤行为，第 4、5 节使用 [Models](../../tests/m2.cc#L153) 中的 `Model{3, 3, 1}`，连续跟踪八笔事务。前四笔测试过滤，后四笔测试映射并复核基准。

**样本说明**　模型的本地端口是 5000，公网端口从 40000 开始。这些数值只用于演算。[第 6 节](#summary) 会回到实测的 `L:63730`，不会把模型端口计入公网结果。

### 4.1 `Alternate` 如何判断备用地址能否用于换源测试

[测试模型](../../tests/m2.cc#L112) 的主目标是 `192.0.2.1:3478`，记作 A:p。它在初次 Binding 响应的 `OTHER-ADDRESS` 属性里给出备用服务端地址 `192.0.2.2:3479`，记作 B:q。`mapped` 描述客户端的公网映射，`other` 则提供服务端可用于对照的另一个 IP 和端口。

[`Alternate`](../../p2p/nat/nat_detector.cc#L152) · [nat_detector.cc · L152–166](../../p2p/nat/nat_detector.cc#L152-L166)

```cpp
static bool Alternate(const StunProbeResult& probe) {
  // 没有初始响应，或响应中缺少 OTHER-ADDRESS，就无法构造对照组。
  if (!probe.initial_binding.message || !probe.initial_binding.message->other) {
    return false;
  }
  // b 来自响应中的备用地址。主目标 A:p 保存在 probe.target 中。
  auto b = *probe.initial_binding.message->other;

  // 同时要求 A 与 B 不同、p 与 q 不同，才能分别只换 IP 或只换端口。
  // 地址族也要一致，避免把 IPv4 和 IPv6 的两条路径放在一起比较。
  return b.host() != probe.target.host() && b.port() != probe.target.port() &&
         b.host().family() == probe.target.host().family();
}
```

把两个 IP 和两个端口交叉组合，就得到四个端点。若 `A == B`，表中两行会重合。若 `p == q`，两列会重合。任何一种情况都会丢掉一个独立的对照条件。

| 服务端地址 | p = 3478 | q = 3479 |
|---|---|---|
| A = 192.0.2.1 | `a` = A:p，初始目标 | `aq` = A:q，只换端口 |
| B = 192.0.2.2 | `bp` = B:p，只换 IP | `b` = B:q，IP 和端口都换 |

`Alternate` 只检查地址组合，备用端点能否按要求回包还要实际验证。回到 `Filter`，注意下面几行的执行顺序。

[`Filter`](../../p2p/nat/nat_detector.cc#L183) · [nat_detector.cc · L198–208](../../p2p/nat/nat_detector.cc#L198-L208)

```cpp
static Task Filter(StunProbeResult& probe,
                   const Probe& ask,
                   const std::vector<Address>& targets) {
  auto a = probe.target;
  auto& n = probe.nat_info;
  // ...
  // 先保存普通 Binding 已经取得的观测结果。
  n.local = probe.initial_binding.local;
  n.mapped = probe.initial_binding.message->mapped;
  probe.response_sources.push_back(a);
  // 只结束当前目标的过滤协程，其他目标仍继续执行。
  if (!Alternate(probe)) {
    co_return;
  }
  // ...
}
```

[`Map`](../../p2p/nat/nat_detector.cc#L258) 会再次调用 `Alternate`，同样跳过缺少有效备用地址的目标。[第 6 节的汇总](#summary) 仍能用它的初始映射做跨目标比较。

假设备用地址有效，能立即开始换源测试吗？还要看其他并发请求是否已经让 NAT 放行了这个来源。

### 4.2 `targets` 中的其他主目标如何干扰过滤测试

[`Filter`](../../p2p/nat/nat_detector.cc#L183) · [nat_detector.cc · L209–220](../../p2p/nat/nat_detector.cc#L209-L220)

```cpp
static Task Filter(StunProbeResult& probe,
                   const Probe& ask,
                   const std::vector<Address>& targets) {
  auto a = probe.target;
  auto& n = probe.nat_info;
  // ...
  // Alternate 已验证 b 与 a 的 IP 和端口都不同，而且地址族相同。
  auto b = *probe.initial_binding.message->other;
  // 用主 IP 和备用端口拼出 A:q，稍后用它单独测试端口限制。
  Address aq(a.host(), b.port());
  // Another primary can open the filter for this alternate even on timeout.
  // 另一个目标即便最终超时，它发出的请求也可能已经改变 NAT 的放行状态。
  for (auto endpoint : targets) {
    // 联系 B 的任意端口可能放行整个 B。联系 A:q 则可能专门放行这个端点。
    if (endpoint.host() == b.host() || endpoint == aq) {
      // 只跳过本行的换源判断。初始映射仍然保留，后面仍可执行 Map。
      co_return;
    }
  }
  // ...
}
```

第一次 `allOf` 只能阻止 `Map` 抢先发送。假如用户同时把 B:p 配成另一台主目标，它自己的 `Filter` 一上来就会向 B:p 发包。对于只按来源 IP 放行的设备，这可能已经允许 B:q 回包。哪怕 B:p 本身超时，出站动作也已发生。

所以代码对 B 比较整个主机地址，防止向 B 的任何端口发包干扰实验。对 A 只检查准确的 A:q，因为客户端本来就必须联系 A:p。命中条件后退出的是当前行的过滤测试，后面仍然可以单独执行 `Map`。[目标冲突测试](../../tests/m2.cc#L291) 验证此时过滤保持 Unknown。

### 4.3 `CHANGE-REQUEST` 的两个标志如何区分三种过滤行为

[`Filter`](../../p2p/nat/nat_detector.cc#L183) · [nat_detector.cc · L224–249](../../p2p/nat/nat_detector.cc#L224-L249)

```cpp
static Task Filter(StunProbeResult& probe,
                   const Probe& ask,
                   const std::vector<Address>& targets) {
  auto a = probe.target;
  auto& n = probe.nat_info;
  // ...
  // 目的地始终是 A:p。掩码 6 同时切换 IP 与端口，期望从 B:q 收到回复。
  auto both = co_await ask(a, ChangeRequest::IpAndPort, b);
  // 同时核对本地端点和公网映射。
  probe.change_both = CompareBinding(both, n);
  if (probe.change_both == ProbeStatus::Success) {
    probe.response_sources.push_back(b);
    // 未主动联系 B:q 也能收到其回复，记为来源无关过滤 EIF。
    n.filtering = FilteringBehavior::EndpointIndependent;
  } else if (probe.change_both == ProbeStatus::Timeout) {
    // 只有前一步超时才走到这里。掩码 2 只换端口，期望 A:q 回复。
    auto port = co_await ask(a, ChangeRequest::Port, aq);
    probe.change_port = CompareBinding(port, n);
    if (probe.change_port == ProbeStatus::Success) {
      probe.response_sources.push_back(aq);
      // 换 IP 超时，但同 IP 换端口成功，记为地址相关过滤 ADF。
      n.filtering = FilteringBehavior::AddressDependent;
    } else if (probe.change_port == ProbeStatus::Timeout) {
      // 两次换源超时也可能是路径中断。向原目标做一次不换源的对照请求。
      auto check = co_await ask(a, ChangeRequest::None, a);
      // 原目标仍能回复且 M0 未变，才推断 IP 和端口都受限。否则保持 Unknown。
      probe.filter_check = CompareBinding(check, n);
      if (probe.filter_check == ProbeStatus::Success) {
        // 这里记录的是过滤行为 APDF，尚未对映射是否依赖目标作出结论。
        n.filtering = FilteringBehavior::AddressPortDependent;
      }
    }
  }
  if (n.filtering != FilteringBehavior::Unknown) {
    n.filtering_confidence = FilteringConfidence::SingleSource;
  }
}
```

`ChangeRequest::IpAndPort` 和 `ChangeRequest::Port` 分别对应线上的 `0x06` 和 `0x02`。对照本项目的 [ServerRun::Handle](../../p2p/stun/stun_server.cc#L164-L174) 可以直接算出期望来源。服务端按 `[A:p, A:q, B:p, B:q]` 放置四个 Socket，用 `i ^ (static_cast<unsigned>(m->change) >> 1)` 选择回复 Socket。向 A:p 发包时 `i=0`。

| 调用 | 掩码右移一位 | 实际发往 | 期望来自 | 要回答的问题 |
|---|---:|---|---|---|
| `ask(a, ChangeRequest::None, a)` | 0 | A:p | A:p | 主路径和初始映射是否可用？ |
| `ask(a, ChangeRequest::IpAndPort, b)` | 3 | A:p | B:q | 从未主动联系过的 IP 能回包吗？ |
| `ask(a, ChangeRequest::Port, aq)` | 1 | A:p | A:q | 已联系的 IP 换端口能回包吗？ |

注意三次请求的第一项都是 `a`。此时客户端没有主动访问 B:q 或 A:q。再看两个 `else if`，它们明确要求 `timeout`。如果收到的消息携带了不同映射，当前比较不成立，同时也没有超时，代码会保留 Unknown，不会继续往更严格的类别推断。

```mermaid
sequenceDiagram
    participant L as 主 Socket
    participant A as A:p
    participant B as B:q
    participant Q as A:q
    L->>A: 普通 Binding
    A-->>L: M0 和 OTHER-ADDRESS B:q
    L->>A: CHANGE-REQUEST 6，换 IP 和端口
    alt B:q 回复且映射仍为 M0
        B-->>L: EIF
    else 第一项超时
        L->>A: CHANGE-REQUEST 2，只换端口
        alt A:q 回复且映射仍为 M0
            Q-->>L: ADF
        else 第二项也超时
            L->>A: 普通 Binding 复核
            A-->>L: 仍为 M0 才推断 APDF
        end
    end
```

| 过滤枚举 | 简写 | 本次探测实际看到了什么 |
|---|---|---|
| EndpointIndependent | EIF | 换 IP、换端口的回复成功，映射未变 |
| AddressDependent | ADF | 上一项超时，同 IP 换端口的回复成功，映射未变 |
| AddressPortDependent | APDF | 两次换源均超时，原目标仍能回复且映射未变 |

第三类依赖超时推断。再次请求 A:p 可以排除部分主路径中断的情况，却不能排除备用路径丢包或服务端没有按要求换源。这里的 APDF 是本轮观测结论。

### 4.4 模型第 1～4 笔：两次换源超时后如何判定 APDF

模型把目标匹配与回复来源匹配分开。先看决定匹配方式的代码。

[`Model::operator()`](../../tests/m2.cc#L121) · [m2.cc · L130–142](../../tests/m2.cc#L130-L142)

```cpp
struct Model {
  // ...
  coro::Task<Reply> operator()(Address target,
                               ChangeRequest change,
                               Address source) {
  // ...
    // 模型用同一套比较规则模拟映射和过滤，两者分别传入各自的 mode。
    auto matches = [](Address x, Address y, int mode) {
      // 1 接受任意端点，2 只比较 IP，3 比较完整的 IP 和端口。
      return mode == 1 || (mode == 2 ? x.host() == y.host() : x == y);
    };
    // 按映射规则找到可复用的旧目标。换源实验始终发往 a，因而仍命中原项。
    auto it = std::find_if(peers.begin(), peers.end(), [&](Address p) {
      return matches(p, target, mapping);
    });
    // 未命中时 it 等于 end，下标正好是下一项的位置。先算下标再扩容。
    auto index = it - peers.begin();
    if (it == peers.end()) {
      peers.push_back(target);
    }
    // 再按过滤规则比较请求目标和回复来源。即使回复被挡，出站记录也已建立。
    if (!matches(target, source, filter)) {
      // 模拟未收到匹配响应，让生产代码沿真实的 timeout 分支继续。
      co_return Reply{{}, {}, true};
    }
  // ...
}
};
```

`mapping=3` 要求访问的完整目标相同才复用映射；`filter=3` 要求回复来源与请求目标完全相同才交付。匹配失败时返回模拟超时。成功时，[端口计算式](../../tests/m2.cc#L146) 使用 `40000 + index * step`，这里 `step=1`、`expire=false`。本机固定为 `10.0.0.1:5000`，公网 IP 固定为 `203.0.113.2`。

| 第几笔 | 请求 → 期望来源 | 模型的处理 | 留给下一步的证据 |
|---:|---|---|---|
| 1 | A:p → A:p | A:p 首次入表，下标 0 | M0 = 40000，`response_sources=[A:p]` |
| 2 | A:p → B:q | 目标仍为 A:p，来源不匹配 | 超时，试只换端口 |
| 3 | A:p → A:q | 目标仍为 A:p，来源不匹配 | 超时，复核主目标 |
| 4 | A:p → A:p | 命中下标 0，仍为 40000 | `filtering=APDF` |

模型中的 `peers` 记录客户端主动访问过的目标，`probe.response_sources` 记录探测器采信的回复来源。前四笔结束时，两者都只有 A:p，模型在[换源请求入口](../../tests/m2.cc#L124)也检查了这一点。此时已得到 `filtering=APDF` 和初始映射 M0，但四笔请求都发给了 A:p，还无法判断更换目的地是否会改变映射。

<a id="mapping"></a>

## 5. 映射测试：改变请求目标，比较公网映射

所有 `Filter` 任务结束后，`Map` 可以主动访问备用地址。沿用第 4 节的模型，下面每一笔都发送普通 Binding，请求发给谁，就期望谁回复。现在要比较的是各台服务看到的客户端公网端点。

### 5.1 模型第 5～6 笔：先换目的 IP，再换目的端口

[Map](../../p2p/nat/nat_detector.cc#L258) 复用初始响应中的 M0。若从 A:p 直接跳到 B:q，IP 和端口同时改变，看到不同映射时无法分辨是哪一项起作用。因此先去 B:p，再去 B:q。

[`Map`](../../p2p/nat/nat_detector.cc#L258) · [nat_detector.cc · L271–295](../../p2p/nat/nat_detector.cc#L271-L295)

```cpp
static Task Map(StunProbeResult& probe, const Probe& ask) {
  // ...
  auto a = probe.target, b = *probe.initial_binding.message->other;
  Address aq(a.host(), b.port()), bp(b.host(), a.port());
  auto& n = probe.nat_info;
  // A:p 的基准 M0 已由 Filter 保存。现在访问 B:p，只改变目的 IP。
  auto second = co_await ask(bp, ChangeRequest::None, bp);
  // 即使复用同一 Socket，实际收包接口也可能变化。不能把不同本地端点混在一起比较。
  if (!second.message || second.local != n.local) {
    // 这里退出只会缺少映射子类，初始 M0 没有被清除。
    co_return;
  }
  // Add 会按完整端点去重，避免同一个来源在多个阶段重复计数。
  Add(probe.response_sources, bp);
  // 从 B:p 改为 B:q，只改变目的端口。把这一步与上一笔比较可隔离端口的影响。
  auto third = co_await ask(b, ChangeRequest::None, b);
  if (!third.message || third.local != n.local) {
    co_return;
  }
  Add(probe.response_sources, b);
  // x、y 都是服务器看见的客户端地址。比较时 IP 和端口缺一不可。
  auto x = *second.message->mapped, y = *third.message->mapped;
  // 三个目的端点看到同一映射，判定 EIM。
  if (n.mapped == x && x == y) {
    n.mapping = MappingBehavior::EndpointIndependent;
  } else if (n.mapped != x) {
    // 进入这里已知 M0 与 x 不同。若 x 等于 y，变化只随 IP 发生，判 ADM。
    // 若 B 上换端口又引起变化，判 APDM。M0 等于 x 但不等于 y 时两个分支都跳过。
    n.mapping = x == y ? MappingBehavior::AddressDependent
                       : MappingBehavior::AddressPortDependent;
  }
  // ...
}
```

`second.local != n.local` 检查的是实际本地 IP 和端口。即便共用一个通配绑定 Socket，不同目标也可能经不同本地接口收包。若本地端点不一样，就没有保持实验条件。前两次备用探测任何一次失败，都会在此提前返回，初始映射与已经得到的过滤结论仍然保留。

把 `n.mapped`、`x`、`y` 分别写成 M0、M1、M2。代码比较完整的 `Address`，下表为便于阅读假设公网 IP 相同。

| M0 / M1 / M2 端口 | 命中的表达式 | 结果 | 含义 |
|---|---|---|---|
| 40000 / 40000 / 40000 | `M0 == M1 && M1 == M2` | EIM | EndpointIndependent，更换目的端点后映射保持一致 |
| 40000 / 40001 / 40001 | `M0 != M1 && M1 == M2` | ADM | AddressDependent，换目标 IP 时变化，在 B 上换端口时不变 |
| 40000 / 40001 / 40002 | `M0 != M1 && M1 != M2` | APDM | AddressPortDependent，在 B 上只换端口也发生变化 |
| 40000 / 40000 / 40002 | 两个外层条件都不满足 | Unknown | 当前实现没有为这一组合赋值 |

最后一行中，前两次映射相同，第三次却不同。`Map` 的两个分支均未命中，这一行的 `mapping` 保持 `Unknown`。模型走的是上一行，三个端口依次为 40000、40001、40002，暂时得到 APDM。这个判断依赖一个前提，初始映射 M0 在测试期间一直有效。

### 5.2 模型第 7～8 笔：补齐端口样本，复核初始映射

[`Map`](../../p2p/nat/nat_detector.cc#L258) · [nat_detector.cc · L298–320](../../p2p/nat/nat_detector.cc#L298-L320)

```cpp
static Task Map(StunProbeResult& probe, const Probe& ask) {
  // ...
  auto a = probe.target, b = *probe.initial_binding.message->other;
  Address aq(a.host(), b.port()), bp(b.host(), a.port());
  auto& n = probe.nat_info;
  // ...
  // A:q 提供第四个端口样本。即便拿不到这份回复，仍要复核初始映射。
  auto fourth = co_await ask(aq, ChangeRequest::None, aq);
  // Revisit the original target. A mapping that expired during the tests
  // could otherwise look like a destination-dependent mapping.
  // 再次访问 A:p。与第 4 笔不同，这次复核的是换目的地前后的映射稳定性。
  auto final = co_await ask(a, ChangeRequest::None, a);
  // 无回复、本地端点变化或原映射变化，都使前面的对照失去基准。
  probe.final_check = CompareBinding(final, n);
  if (probe.final_check != ProbeStatus::Success) {
    // 标记复核失败，供日志区分初次超时与后续不稳定。
    probe.unstable_binding = true;
    n.mapping = MappingBehavior::Unknown;
    n.filtering = FilteringBehavior::Unknown;
    n.filtering_confidence = FilteringConfidence::None;
    // 汇总时以 mapped 是否存在筛选行。清空它会排除整行，但保留 initial_binding。
    n.mapped.reset();
    co_return;
  }
  // 第四笔样本缺失或本地端点不同，只跳过端口分配分析，已复核的分类仍有效。
  if (fourth.message && fourth.local == n.local) {
    Add(probe.response_sources, aq);
    // 按访问顺序取四个映射。末次复核复用了旧目标，不能当作一次新分配。
    std::array samples{*n.mapped, x, y, *fourth.message->mapped};
    n.allocation = Analyze(n.local.port(), samples);
  }
}
```

把第 5～8 笔连起来看。第 7 笔提供可选的第四个端口样本，第 8 笔即使在第 7 笔失败时也会执行。

| 第几笔 | 目标 | 模型下标与端口 | 本次操作的意义 |
|---:|---|---|---|
| 5 | B:p | 1 → 40001 | 只换目标 IP，得到 `x` |
| 6 | B:q | 2 → 40002 | 只换目标端口，得到 `y`，暂定 APDM |
| 7 | A:q | 3 → 40003 | 增加一个分配样本 |
| 8 | A:p | 0 → 40000 | 重访第一个目标，验证原映射仍然有效 |

第 4 笔与第 8 笔都是 `ask(a, ChangeRequest::None, a)`，却有不同后果。第 4 笔验证两次换源超时后主路径仍然可用，失败时不给出 APDF。第 8 笔要验证此前比较的基准仍然成立，失败时会撤销这行的映射和过滤结论。

[Models 的异常测试](../../tests/m2.cc#L173) 特意把这两种失败路径分开。

| 场景 | 代码在哪里停下 | 后续汇总能看到什么 |
|---|---|---|
| `loss=true`，发往 B:p 的请求超时 | 第 5 笔提前返回 | 初始 `mapped` 还在，但只有一个回复来源时，整轮仍会判 Unknown |
| 第 7 笔失败，第 8 笔成功（推演） | 跳过 `Analyze` | 仍可保留 APDM，缺少四样本步长 |
| `expire=true`，第 8 笔返回 40100 | `n.mapped.reset()` | `probe.initial_binding` 中仍有最初的 40000，`probe.unstable_binding=true`，整行不参加汇总 |

中间一行是按分支推导的情形。测试模型的 `expire` 只在已经访问多个目标后才给原映射加 100，因此能通过第 4 笔复核，在第 8 笔触发撤销。

### 5.3 `Analyze` 如何从四个端口算出步长和置信度

`Analyze` 的输入顺序是 `[M0, x, y, fourth]`，没有把第 8 笔复核端口放进去。若把回到旧目标时的 40000 也加入序列，最后一次差值就会变成 −3，破坏原本的增长规律。

[`Analyze`](../../p2p/nat/nat_detector.cc#L82) · [nat_detector.cc · L84–102](../../p2p/nat/nat_detector.cc#L84-L102)

```cpp
Allocation Analyze(uint16_t local, std::span<const Address> samples) {
  // 至少三个样本才能比较两个相邻差值。只有两个端口无法判断步长是否稳定。
  if (samples.size() < 3) {
    return {};
  }
  // 保留本地端口和保持固定步长是两个独立问题，分别累积判断。
  bool preserving = true, consistent = true;
  // 以第一个相邻差为基准，用有符号整数保留递减方向。
  int step = samples[1].port() - samples[0].port();
  for (size_t i = 0; i < samples.size(); i++) {
    auto a = samples[i];
    // 端口为零、IP 未初始化或跨公网 IP 时，样本不构成可比较的端口序列。
    if (!a.port() || !a.host().IsInitialized() ||
        a.host() != samples.front().host()) {
      return {};
    }
    // 每个公网端口都必须等于本地端口。只要有一次不等，后续就不能恢复为 true。
    preserving &= a.port() == local;
    // i 为 0 时没有前一个样本。之后只要一次差值不等，就否定固定步长。
    if (i && a.port() - samples[i - 1].port() != step) {
      consistent = false;
    }
  }
  // ...
}
```

进入循环前先从前两个端口计算 `step`，之后的每个相邻差都与它相比。`preserving` 从 true 开始，要求**每一个**公网端口都等于本地端口。所有公网端口相同但与本地端口不同，只能说明样本间保持不变，不满足 Preserving。

[`Analyze`](../../p2p/nat/nat_detector.cc#L82) · [nat_detector.cc · L105–122](../../p2p/nat/nat_detector.cc#L105-L122)

```cpp
Allocation Analyze(uint16_t local, std::span<const Address> samples) {
  // ...
  // 先识别端口保留，否则所有样本都等于本地端口时会落入后面的零步长分支。
  if (preserving) {
    return {P::Preserving, 0, 1};
  }
  // A single four-endpoint server gives too few samples to label random ports.
  // 不等步长不能直接说明随机。Map 只传四项，此时只能返回 Unknown。
  if (!consistent) {
    return samples.size() >= 8 ? Allocation{P::Random, 0, 0} : Allocation{};
  }
  // 零步长且不保留本地端口，或步长绝对值超过 1024，都不用于方向预测。
  if (!step || std::abs(step) > 1024) {
    return {};
  }
  // 只有正负 1 分别标记递增和递减。其他有效差值归入 FixedStride。
  // 四个样本提供三个相邻差，得到 3/5 的分数。分数上限为 1。
  return {step == 1    ? P::Incremental
          : step == -1 ? P::Decremental
                       : P::FixedStride,
          step, std::min(1., (samples.size() - 1) / 5.)};
}
```

模型得到 `[40000,40001,40002,40003]`，相邻差为 `[1,1,1]`。四个端口与本地 5000 都不同，跳过 Preserving。步长一致且为 +1，故得到 `{Incremental, 1, 0.6}`，其中 0.6 来自 `(4−1)/5`。它是端口规律的启发式分数，不能解释为打洞成功率。

- 步长 −1 对应 Decremental。其他绝对值不超过 1024 的非零固定差对应 FixedStride。+4 能给出精确步长，却不会命中后面的 EasyInc 分支。
- 差值不一致时要有至少八个样本才返回 Random。当前 `Map` 每次只传四项，这条路径得不到 Random。端口不规则时返回 Unknown。
- 四项中只要跨公网 IP，分析就提前结束。这里检查单个目标的四个端点。下一节还会检查不同主目标之间的公网 IP，两个检查的作用范围不同。

模型到这里得到一条完整记录，`mapping=APDM`、`filtering=APDF`、`allocation=Incremental`，回复来源有 A:p、B:p、B:q、A:q。**一个主目标就可以贡献四个回复来源。** 第二次 `allOf` 返回后，`Summarize` 要把每个目标的记录合并起来。接下来用这个区别解释实测中的两个计数。

<a id="summary"></a>

## 6. 多目标汇总：五个目标如何得出一份 NatInfo

回到[第 1 节的公网样本](#output)。主 Socket 仍为 `L:63730`，五个目标中有四个返回有效映射，日志却显示七个回复来源。`Summarize` 先统计哪些记录可用，再比较这些记录，最后决定哪些结论能保留到整轮结果中。

### 6.1 `Summarize` 为什么统计出 4 个有效目标和 7 个回复来源

[`Summarize`](../../p2p/nat/nat_detector.cc#L325) · [nat_detector.cc · L336–361](../../p2p/nat/nat_detector.cc#L336-L361)

```cpp
static void Summarize(NatDetectionResult& result) {
  auto& n = result.nat_info;
  // ...
  // 按目标顺序扫描，首个有效目标会成为所有后续比较的基准。
  for (const auto& probe : result.probe_results) {
    // v 只读当前目标的结果。外层的 n 引用整轮 result.nat_info。
    const auto& v = probe.nat_info;
    // 初次失败和最终复核失败都会到这里。整行跳过，回复来源也不纳入统计。
    if (!v.mapped) {
      continue;
    }
    // 一个有效主目标只计一次，哪怕它通过四个端点回过包。
    ++result.valid_target_count;
    // first_host 保存服务端目标 IP，后面用它判断是否真的访问过不同主机。
    if (!first_host) {
      first_host = probe.target.host();
    }
    different_hosts |= probe.target.host() != *first_host;
    // 各行可能共享同一个备用端点。合并时再次去重，得到跨目标的来源并集。
    for (auto source : probe.response_sources) {
      Add(response_sources, source);
    }
    // 只在第一次遇到有效映射时设置基准。后面的目标不能覆盖它。
    if (!n.mapped) {
      n.local = v.local;
      n.mapped = v.mapped;
    }
    // 本地 IP 或端口不同，整轮比较就失去了相同的本地起点。
    result.multiple_local_endpoints |= v.local != n.local;
    // 只比较公网 IP。不同出口会使统一的端口趋势失去依据。
    result.multiple_public_ips |= v.mapped->host() != n.mapped->host();
    // 比较完整映射。P1:3142 与 P1:11764 的 IP 相同，但已足以让 changed 为真。
    changed |= v.mapped != n.mapped;
    // ...
  }
  // ...
}
```

这里的 `v` 是单行信息，`n` 是整轮信息。循环按 `probe_results` 的下标访问。一次 `continue` 同时跳过映射比较、来源统计和有效行计数。因此 `probe.initial_binding` 曾经成功但 `probe.nat_info.mapped` 已被复核撤销的行，也不会贡献来源。

| 计数 | 本轮 | 怎样得到 |
|---|---:|---|
| `probe_results.size()` | 5 | 去重且合法的主目标数量，超时目标也占一行 |
| `valid_target_count` | 4 | 到达 `++result.valid_target_count` 的行数 |
| `distinct_source_count` | 7 | 将有效行的 `probe.response_sources` 按完整端点去重后计数 |

**是否需要三台 STUN 服务器？** 这里没有固定三台的要求。第 5 节的模型只配置一个主目标，单行就能给出四个回复来源。反过来，多台只能做普通 Binding 的服务即使都返回相同映射，也可能没有过滤证据。区分 EIM、ADM、APDM 的三组比较，指三个受控目的端点，不等于三个配置项。

本轮摘要能确认四行有效、来源并集有七项。`3 + 4 = 7` 是一种可能的分布。demo [打印每行时](../../examples/nat_detect/main.cc#L210) 没有输出 `probe.response_sources`，只靠这份日志无法确定每台服务分别贡献了多少项。要确认分布，在 [合并之前](../../p2p/nat/nat_detector.cc#L349) 查看每行的 `probe.target` 和 `probe.response_sources`。

### 6.2 第二行确认映射变化，第四行给出 APDM

第一条有效记录把 L:63730、P1:3142 写进 `n.local` 和 `n.mapped`。之后的记录始终与这条基准比较。注意三种比较粒度。

- `v.local != n.local` 比较本地完整端点。本地 IP 或端口不同都会将 `multiple_local_endpoints` 置为 true。
- `v.mapped->host() != n.mapped->host()` 只比较公网 IP。P1:11764 与 P1:3142 在这里相同。
- `v.mapped != n.mapped` 比较公网 IP 和端口。上面这两个端点在这里不同，因此第二行使 `changed` 成为 true。

再读同一轮循环的后半段。

[`Summarize`](../../p2p/nat/nat_detector.cc#L325) · [nat_detector.cc · L367–387](../../p2p/nat/nat_detector.cc#L367-L387)

```cpp
static void Summarize(NatDetectionResult& result) {
  auto& n = result.nat_info;
  // ...
  for (const auto& probe : result.probe_results) {
    const auto& v = probe.nat_info;
    // ...
    // 单行 Unknown 表示没有得到子类证据，跳过即可，不能覆盖已有的明确结论。
    if (v.mapping != MappingBehavior::Unknown) {
      // ADM 和 APDM 都能独立证明目的相关性，即使各主目标的初始映射恰好相同。
      n.destination_dependent |=
          v.mapping == MappingBehavior::AddressDependent ||
          v.mapping == MappingBehavior::AddressPortDependent;
      // 赋值之前比较旧值。只有两次已知结论互不一致才记录冲突。
      mapping_conflict |=
          n.mapping != MappingBehavior::Unknown && n.mapping != v.mapping;
      // 先保留最近一个已知映射及其分配结果，循环结束后再统一处理冲突。
      n.mapping = v.mapping;
      n.allocation = v.allocation;
    }
    // 过滤证据单独合并。一行即使映射子类未知，仍然可能提供过滤结论。
    if (v.filtering != FilteringBehavior::Unknown) {
      if (!filter_host) {
        filter_host = probe.target.host();
      }
      corroborated |= probe.target.host() != *filter_host;
      result.filtering_conflict |= n.filtering != FilteringBehavior::Unknown &&
                                   n.filtering != v.filtering;
      n.filtering = v.filtering;
    }
  }
  // ...
}
```

`mapping` 和 `filtering` 分别判断。Unknown 不会覆盖已知结论，两个已知值冲突时先记录冲突标志，循环结束再处理。每次遇到已知映射，`allocation` 也随该行一起赋值。因此多个目标即使映射类别相同，最后一个已知映射行的分配结果也可能覆盖前一行。代码没有对多行步长取平均，也不会自动选最高置信值。

把五行按顺序代入，下面是**每次循环结束时**的状态。

| 本次读到的映射 | `valid_target_count` | changed | 多公网 IP | `n.destination_dependent` | `n.mapping / n.filtering` |
|---|---:|---|---|---|---|
| P1:3142 | 1 | 否 | 否 | 否 | Unknown / Unknown |
| P1:11764 | 2 | 是 | 否 | 否 | Unknown / Unknown |
| 超时 | 2 | 是 | 否 | 否 | 跳过，保持原值 |
| P2:40308 | 3 | 是 | 是 | 是 | APDM / APDF |
| P1:48415 | 4 | 是 | 是 | 是 | APDM / APDF |

第二行结束时，`changed` 已经为真，但它还是局部变量。第四行的 APDM 直接令 `n.destination_dependent` 为真。如果第四行也只有普通映射，循环结束后仍有机会通过 `changed` 得出目的相关性。这个时间差在单步调试时很重要。

### 6.3 来源不足、分类冲突或多个公网 IP 会影响哪些结论

[`Summarize`](../../p2p/nat/nat_detector.cc#L325) · [nat_detector.cc · L389–412](../../p2p/nat/nat_detector.cc#L389-L412)

```cpp
static void Summarize(NatDetectionResult& result) {
  auto& n = result.nat_info;
  // ...
  // 统计去重后的服务端回复来源。它可以大于有效主目标数。
  result.distinct_source_count = response_sources.size();
  // Count actual response endpoints rather than configured server names.
  // One behavior-discovery server can supply several distinct sources.
  // 来源不足两个，或实际本地端点不同，都不足以支持整轮行为分类。
  if (response_sources.size() < 2 || result.multiple_local_endpoints) {
    // 撤销行为和趋势，但保留首个有效映射，调用方仍能显示这个公网端点。
    n.destination_dependent = false;
    n.mapping = MappingBehavior::Unknown;
    n.filtering = FilteringBehavior::Unknown;
    n.allocation = {};
    return;
  }
  // 过滤冲突只清除过滤结论。已确认的目的相关性仍然有用。
  if (result.filtering_conflict) {
    n.filtering = FilteringBehavior::Unknown;
  } else if (filter_host) {
    n.filtering_confidence = corroborated ? FilteringConfidence::Corroborated
                                         : FilteringConfidence::SingleSource;
  }
  // 不同主机看到同一映射，且没有更精细的结论时，可以补出 EIM。
  // 只换同一台主机的端口不满足 different_hosts，不能靠这里推出 EIM。
  if (!changed && different_hosts && n.mapping == MappingBehavior::Unknown) {
    n.mapping = MappingBehavior::EndpointIndependent;
  }
  // ...
}
```

第一道门槛检查来源数与本地端点。未通过时清空行为、分配和目的相关标志，直接返回。代码没有清空基准 `mapped`。所以“拿到一个公网地址”和“知道 NAT 类型”可以有不同答案。

接下来，过滤冲突只撤销过滤结论。若不同目标 IP 报告相同主映射，且当前没有已知映射类别，则补出 EIM。这里的 `different_hosts` 比较的是**请求目标的 IP**，仅同一 IP 上两个不同端口都回复，不能靠这一条推断 EIM。

[`Summarize`](../../p2p/nat/nat_detector.cc#L325) · [nat_detector.cc · L417–429](../../p2p/nat/nat_detector.cc#L417-L429)

```cpp
static void Summarize(NatDetectionResult& result) {
  auto& n = result.nat_info;
  // ...
  // 把主目标之间的差异并入已有证据。即使不能区分 ADM 和 APDM，也能确认目的相关。
  n.destination_dependent |= changed;
  // 不同目标给出矛盾子类，或单行 EIM 与跨目标变化冲突，都要撤销细分类。
  if (mapping_conflict ||
      (changed && n.mapping == MappingBehavior::EndpointIndependent)) {
    // 不清除 destination_dependent。子类未知时仍可能判为 Symmetric。
    n.mapping = MappingBehavior::Unknown;
    n.allocation = {};
  }
  // 公网 IP 不同的端口不可混成一条序列。此处只清空分配规律，保留映射和过滤行为。
  if (result.multiple_public_ips) {
    n.allocation = {};
  }
}
```

在这段代码中依次代入三个条件。

1. `changed=true`，所以保留目的相关证据。即使没有服务能做四端点探测，也可以走到这里。
2. 本轮只有一个已知映射类别 APDM，既没有已知类别冲突，也没有 EIM 与不同主映射相矛盾，故保留 APDM。若发生冲突，代码清空子类和端口规律，但保留已经确认的目的相关性。
3. P1 与 P2 同时出现，最后一个条件清空 `allocation`。到此整轮状态为 `APDM / APDF / destination_dependent=true / allocation=Unknown`，基准仍为 P1:3142。

`ProbeNatBehavior` 把以上结果返回给 `DetectNatType`。现在已经能回答开头的第一个问题，三行 `Unknown` 没有抹掉第四行给出的 APDM。剩下的是端口方向问题。既然同一轮出现了两个公网 IP，再开一个 Socket 测得的 3143 能否用来推断递增？

<a id="extra"></a>

## 7. 端口补测：为什么 3142 → 3143 不能证明递增

这里要区分两次判断。`DetectNatType` 根据主探测结果决定是否发送补测请求，`ApplyExtra` 收到回复后才判断能否用它修正端口规律。日志中出现补测地址，只能说明第一步已经执行。

### 7.1 `DetectNatType` 在什么条件下创建第二个 Socket

回到[第 2 节的多目标重载](#entry)。`co_await ProbeNatBehavior(...)` 返回后，程序先检查目的相关性、有效目标数和本地地址族。

[`DetectNatType`](../../p2p/nat/nat_detector.cc#L554) · [nat_detector.cc · L567–578](../../p2p/nat/nat_detector.cc#L567-L578)

```cpp
coro::Task<NatDetectionResult> DetectNatType(SharedUdpSocket::Ptr s,
                                             std::vector<Address> targets,
                                             NetworkId net,
                                             int ms) {
  // ...
  // 补测需要目的相关证据、至少两个有效主目标和 IPv4 本地地址。
  // 这里还没有排除多个公网 IP，是否采纳补测由 ApplyExtra 决定。
  if (!result.nat_info.destination_dependent || result.valid_target_count < 2 ||
      !result.nat_info.local.host().IsIPv4()) {
    // 跳过补测也会返回完整的主探测结果。
    co_return result;
  }
  // 沿用主 Socket 的执行器和实际本地 IP，端口传 0，让系统分配另一个端口。
  auto other =
      SharedUdpSocket::Open(s->executor(), {result.nat_info.local.host(), 0},
                            {}, std::make_shared<PendingBudget>());
  // 新 Socket 打开失败不影响主探测，不把已经取得的有效映射改成失败。
  if (!other.ok()) {
    co_return result;
  }
  // ...
}
```

本轮已经确认目的相关、有四行有效，本地地址为 IPv4，三个提前返回条件均不成立。`Open` 固定的是主检测实际使用的本地 IP，端口 0 让系统分配一个新端口。于是主 Socket 为 L:63730，额外 Socket 为 L:52719。创建失败就返回已有结果。

**这里还没有检查 `multiple_public_ips`。** 因此日志先打印多公网 IP 提示，随后又打印一条补测结果，完全符合当前流程。

[`DetectNatType`](../../p2p/nat/nat_detector.cc#L554) · [nat_detector.cc · L580–598](../../p2p/nat/nat_detector.cc#L580-L598)

```cpp
coro::Task<NatDetectionResult> DetectNatType(SharedUdpSocket::Ptr s,
                                             std::vector<Address> targets,
                                             NetworkId net,
                                             int ms) {
  // ...
  // 在释放第二个 Socket 之前取得排空事件，稍后用它等待关闭完成。
  auto closed_event = (*other)->closed_event();
  for (auto& probe : result.probe_results) {
    // 只向本轮有主映射的服务补测，否则缺少同目标的比较依据。
    if (!probe.nat_info.mapped) {
      continue;
    }
    // 每次尝试覆盖上一个目标。若全部失败，日志会显示最后尝试的地址。
    result.extra_target = probe.target;
    // 新 Socket 做普通 Binding，不重新执行整轮换源与换目的地测试。
    auto reply = co_await Bind(*other, probe.target, ChangeRequest::None, probe.target, ms);
    // 无论成功还是失败，先保存这笔补测，再决定是否需要更新端口方向。
    ApplyExtra(result, reply);
    // 拿到消息即停止。即使 ApplyExtra 拒绝采用这份样本，也不会改问下一台。
    if (reply.message) {
      break;
    }
  }
  // 释放额外 Socket 并等待排空，主 Socket 的所有权仍由调用方持有。
  other->reset();
  co_await *closed_event;
  co_return result;
}
```

循环按原顺序跳过无效行。每次尝试都会写入 `extra_target` 并调用 `ApplyExtra`。一旦拿到消息就停止，即使这份消息没有改变分类，也不会换下一台服务再问。全部失败时只保留最后一次尝试。最后释放额外 Socket 并等待排空；主结果的 `valid_target_count` 和 `distinct_source_count` 不会因此增加。

### 7.2 `ApplyExtra` 为什么记录了 3143，却保留 `allocation=Unknown`

[`ApplyExtra`](../../p2p/nat/nat_detector.cc#L503) · [nat_detector.cc · L503–516](../../p2p/nat/nat_detector.cc#L503-L516)

```cpp
void ApplyExtra(NatDetectionResult& s, const Reply& extra) {
  // 先记录补测回复。因此日志出现 P1:3143，并不代表算法采纳了它。
  s.extra_binding = extra;
  // n 直接引用整轮摘要。后面的分配结论会被 nat_type() 读取。
  auto& n = s.nat_info;
  // 主映射和补测映射都要存在，且主样本没有跨公网 IP 或本地端点。
  // 额外 Socket 必须与主 Socket 同本地 IP、不同端口，映射也要落在同一公网 IP。
  if (!n.destination_dependent || !extra.message || !extra.message->mapped ||
      !n.mapped || s.multiple_public_ips || s.multiple_local_endpoints ||
      s.valid_target_count < 2 || extra.local.host() != n.local.host() ||
      extra.local.port() == n.local.port() ||
      extra.message->mapped->host() != n.mapped->host()) {
    // 首轮实测在这里因 multiple_public_ips 返回，根本没有比较 3142 与 3143 的差值。
    return;
  }
  // ...
}
```

第一句先把回复放入 `s.extra_binding`，所以 demo 能打印 P1:3143。随后检查数据是否可比。本轮的 `s.multiple_public_ips` 已经为 true，函数在这里返回，**没有执行端口差值计算**。3143 只比首台服务的 3142 大 1，不能用它解释第二台的 11764、第四台的 P2:40308 和第五台的 48415。

这轮公网样本在检查公网 IP 时就已返回。即使所有样本都来自同一公网 IP，补测端口还要和整组主端口的范围比较。下面用另一组可控输入走完公网样本没有进入的分支。

### 7.3 单公网 IP 对照实验：如何推断方向而不指定步长

[NatDetectionModels](../../tests/m2.cc#L216) 把复杂的公网路径替换为可控返回值。看它如何构造两条普通映射。

[`NatDetectionModels`](../../tests/m2.cc#L216) · [m2.cc · L225–237](../../tests/m2.cc#L225-L237)

```cpp
Task NatDetectionModels() {
  // ...
  // 依次构造相同、递增、递减、跨度过大四种初始端口组合。
  for (int delta : {0, 1, -1, 30}) {
    // 故意把 a 放两次，验证重复目标不会抬高有效计数。
    std::vector<Address> targets{a, a, b, c};
    // 测试只替换底层收发。目标去重、证据汇总和后续分类仍走生产代码。
    Probe ask = [&](Address t, ChangeRequest change,
                    Address from) -> coro::Task<Reply> {
      // 模型只提供普通 Binding，没有备用地址，因此不应出现换源请求。
      CHECK(change == ChangeRequest::None && t == from);
      // c 模拟无响应。它要保留在 probe_results 中，但不能算作有效目标。
      if (t == c) {
        co_return Reply{{}, {}, true};
      }
      // a 固定看到 40000，b 的端口由 delta 控制，其他条件保持相同。
      co_return response(t == a ? 40000 : 40000 + delta);
    };
    // 先完成主探测，不自动创建额外 Socket，便于下一步单独注入补测结果。
    auto result = co_await ProbeNatBehavior(targets, ask, {7});
    // 四个输入去重后有三行，排除超时的 c 后剩两个有效目标和两个回复来源。
    CHECK(result.probe_results.size() == 3 && result.valid_target_count == 2 &&
          result.distinct_source_count == 2);
    // ...
  }
  // ...
}
```

向量里两个 a 合并成一项，c 超时。剩下 a、b，公网 IP 都是 `203.0.113.1`。`delta=1` 时原端口分别为 40000、40001。两行没有备用地址，无法区分 ADM 与 APDM，但 `changed=true`，因此主探测结束时 `mapping=Unknown`、`destination_dependent=true`。

[测试接着调用](../../tests/m2.cc#L246) `ApplyExtra(result, response(40000 + 2 * delta, 5001))`。这次本地端口从 5000 换到 5001，额外公网端口为 40002，且公网 IP 未变。越过前置检查后，先求主映射区间。

[`ApplyExtra`](../../p2p/nat/nat_detector.cc#L503) · [nat_detector.cc · L519–525](../../p2p/nat/nat_detector.cc#L519-L525)

```cpp
void ApplyExtra(NatDetectionResult& s, const Reply& extra) {
  // ...
  // 用端口上下界反向初始化。第一个有效样本会同时确定最小值和最大值。
  int lo = 65535, hi = 0;
  // 只遍历有效主目标的初始映射，不把备用端点和额外 Socket 的端口算进区间。
  for (auto& probe : s.probe_results) {
    // 被复核撤销的行没有 mapped，因此不会影响边界。
    if (auto m = probe.nat_info.mapped) {
      // 例如依次读到 40001 和 40000，最终区间仍为 [40000, 40001]，与遍历顺序无关。
      lo = std::min(lo, int(m->port()));
      hi = std::max(hi, int(m->port()));
    }
  }
  // ...
}
```

区间只取每行的初始映射。`Map` 阶段的 `x`、`y` 和 `fourth` 不会加入，补测端口自身也不会加入。否则它永远不可能落在区间之外。

[`ApplyExtra`](../../p2p/nat/nat_detector.cc#L503) · [nat_detector.cc · L529–549](../../p2p/nat/nat_detector.cc#L529-L549)

```cpp
void ApplyExtra(NatDetectionResult& s, const Reply& extra) {
  // ...
  auto& n = s.nat_info;
  // ...
  // 仅使用跨度 1 到 15 的区间。提前返回时保留主探测已有的分配结论。
  if (hi == lo || hi - lo > 15) {
    return;
  }
  // p 来自额外 Socket。比较对象是整组主端口的上下界，不能只看第一台服务。
  int p = extra.message->mapped->port();
  P trend = P::Unknown;
  // 高于上界 1 到 99 才支持递增。恰好高出 100 不算。
  if (p > hi && p - hi < 100) {
    trend = P::Incremental;
  }
  // 低于下界 1 到 99 才支持递减。落在区间内部或边界时方向保持 Unknown。
  if (p < lo && lo - p < 100) {
    trend = P::Decremental;
  }
  // 只有原先没有规律且补测给出方向时，才新增一条弱方向证据。
  if (n.allocation.kind == P::Unknown && trend != P::Unknown) {
    // 步长填 0 表示无法给出精确差值，0.25 是方向提示的置信分数。
    n.allocation = {trend, 0, 0.25};
  } else if (n.allocation.kind != trend) {
    // 方向冲突或补测方向未知时清空原结论。若两次方向一致，原分数和步长不变。
    n.allocation = {};
  }
}
```

对 `delta=1`，`lo=40000`、`hi=40001`，跨度为 1。`p=40002` 比上界高 1，方向是 Incremental。原先没有步长证据，于是写入 `{Incremental, 0, 0.25}`。这里 `stride=0` 表示没有测得精确步长。第 5 节用同一 Socket 连续观察四个分配结果，才得到 `stride=1`。

还要区分两种看起来相似的失败。区间跨度为 0 或大于 15 时直接返回，原分配结果不变。若区间合法却算不出方向，`trend` 为 Unknown，已有的非 Unknown 结果会被最后的 `else if` 清空。已有方向与新方向一致时保留原步长和分数。

| 样本来源 | 主端口区间 | 补测 | 执行结果 |
|---|---|---:|---|
| 测试 `delta=0` | 40000～40000 | 40000 | 无目的相关证据，提前返回 |
| 测试 `delta=1` | 40000～40001 | 40002 | Incremental |
| 测试 `delta=−1` | 39999～40000 | 39998 | Decremental |
| 测试 `delta=30` | 40000～40030 | 40060 | 跨度 30，提前返回 |
| 边界推演 | 42000～42015 | 42114 | 跨度 15 允许，超过上界 99，判递增 |
| 边界推演 | 42000～42015 | 42115 | 偏移恰好 100，不满足严格小于 100 |

现在有了三组可对照的结果。公网实测没有可靠方向，第 5 节的模型测得了精确步长，第 7.3 节的补测只推断出方向。接下来把它们代入同一个 `nat_type()`，看哪些字段真正影响最终分类。

<a id="classification"></a>

## 8. 类型判定：`NatInfo::nat_type()` 如何选择返回值

先在 [nat_types.h](../../p2p/nat/nat_types.h) 对照 `NatType`、映射行为和 `NatInfo` 的定义。[nat_detector.h](../../p2p/nat/nat_detector.h) 保留探测、结果和缓存接口。分类结果怎样用于选择打洞角色，见 [007](007-traversal_signaling_cn.md)。

[PrintSummary](../../examples/nat_detect/main.cc#L272) 打印 `n.Type()` 时，[Type()](../../p2p/nat/nat_detector.cc#L54) 先调用 `nat_type()`，再将枚举转换为字符串。`NatInfo` 没有保存一个需要手动刷新的分类字符串。若程序在 `ApplyExtra` 前后分别调用 `nat_type()`，两次结果可能不同。

### 8.1 目的相关映射：端口方向如何区分三种 Symmetric 类型

[`NatInfo::nat_type`](../../p2p/nat/nat_detector.cc#L13) · [nat_detector.cc · L13–29](../../p2p/nat/nat_detector.cc#L13-L29)

```cpp
// 每次调用都读取当前字段。ApplyExtra 更新 allocation 后无需额外刷新枚举。
NatType NatInfo::nat_type() const {
  // 两个条件必须同时满足。只缺映射子类，但已有目的相关证据时仍可继续。
  if (mapping == MappingBehavior::Unknown && !destination_dependent) {
    return NatType::Unknown;
  }
  // 这里接收 ADM、APDM，以及子类未知但已经确认目的相关的情况。
  if (mapping != MappingBehavior::EndpointIndependent) {
    // 递增与递减分别给出两个方向提示。这里检查 kind，不要求已经测出精确步长。
    if (allocation.kind == P::Incremental) {
      return NatType::SymmetricEasyInc;
    }
    if (allocation.kind == P::Decremental) {
      return NatType::SymmetricEasyDec;
    }
    // 普通对称型也在这里直接返回。即使已经测得 APDF，本分支也不会读取它。
    return NatType::Symmetric;
  }
  // ...
}
```

第一条判断使用 `&&`。只有映射子类未知、目的相关性也未确认时，才立即返回 Unknown。第二条判断因此同时接纳 ADM、APDM，以及 `mapping=Unknown` 但 `destination_dependent=true` 的情况。

| 沿用前文的样本 | 进入分支时的条件 | 返回值 |
|---|---|---|
| 第 1 节公网首轮 | APDM，多个公网 IP 使分配规律被清空 | **Symmetric** |
| 第 5 节 `Model{3,3,1}` | APDM，同一 Socket 的四个端口连续递增 | **SymmetricEasyInc** |
| 第 7 节 `delta=1` 补测前 | 子类未知，目的相关，分配规律未知 | **Symmetric** |
| 同一份结果补测后 | 子类仍未知，目的相关，方向变为 Incremental | **SymmetricEasyInc** |
| 第 7 节 `delta=−1` 补测后 | 子类未知，目的相关，方向为 Decremental | **SymmetricEasyDec** |

公网样本和第 5 节的模型都有 APDF，但这一分支在读取 `filtering` 之前就返回了。两者的区别在于 `allocation.kind`。只有 Incremental 或 Decremental 会细分对称型，FixedStride 和 Random 都会得到普通 Symmetric。那么，过滤结果在什么时候才会影响分类？

### 8.2 端点无关映射：过滤行为和端口保留如何影响分类

只有 EIM 能走到函数的后半段。

[`NatInfo::nat_type`](../../p2p/nat/nat_detector.cc#L13) · [nat_detector.cc · L31–50](../../p2p/nat/nat_detector.cc#L31-L50)

```cpp
NatType NatInfo::nat_type() const {
  // ...
  // 只有映射为 EIM 才执行到这里。无法确认过滤行为时，不能继续细分锥型。
  if (filtering == FilteringBehavior::Unknown) {
    return NatType::Unknown;
  }
  // EIF 表示未主动联系过的来源也能回包。再比较 NAT 内外端点。
  if (filtering == FilteringBehavior::EndpointIndependent) {
    // 先比较完整端点，避免把地址和端口均未改变的情况误判为仅保留端口。
    if (mapped == local) {
      return NatType::OpenInternet;
    }
    // 完整端点不同，但客户端源端口仍相同，对应 NoPat。
    if (mapped && mapped->port() == local.port()) {
      return NatType::NoPat;
    }
    // 已确认 EIM 和 EIF，且客户端端口发生了转换，归入 FullCone。
    return NatType::FullCone;
  }
  // 剩余情况只有 ADF 和 APDF。前者限制来源 IP，后者还限制来源端口。
  return filtering == FilteringBehavior::AddressDependent
             ? NatType::Restricted
             : NatType::PortRestricted;
}
```

假设本地端点为 L:5000，P 与 L 是不同 IP。沿着代码的返回顺序代入下列情况。

| 过滤 | 公网映射 | 返回值 | 原因 |
|---|---|---|---|
| Unknown | P:42000 | Unknown | 映射相同，但缺少入站证据 |
| EIF | L:5000 | OpenInternet | 完整端点一致，先于端口比较命中 |
| EIF | P:5000 | NoPat | 地址改变，源端口保留 |
| EIF | P:42000 | FullCone | 端口也改变 |
| ADF | P:42000 | Restricted | 按来源 IP 过滤 |
| APDF | P:42000 | PortRestricted | 按来源 IP 和端口过滤 |

所以相同的 APDF，配合 EIM 得到 PortRestricted，配合 APDM 且方向未知则得到 Symmetric。两个普通目标都映射到 P:42000 时，即使能推断 EIM，也不能跳过过滤证据直接返回 FullCone。`Type()` 虽保留 `SymUdpFirewall` 的名称，当前 `nat_type()` 没有返回它的分支。

```mermaid
flowchart TD
    A["汇总后的 NatInfo"] --> B{"映射 Unknown 且没有目的相关证据？"}
    B -->|是| U["Unknown"]
    B -->|否| C{"映射是 EIM？"}
    C -->|否| D{"端口分配方向"}
    D -->|Incremental| I["SymmetricEasyInc"]
    D -->|Decremental| J["SymmetricEasyDec"]
    D -->|其他| S["Symmetric"]
    C -->|是| F{"过滤行为"}
    F -->|Unknown| U
    F -->|ADF| R["Restricted"]
    F -->|APDF| T["PortRestricted"]
    F -->|EIF| G{"公网端点等于本地端点？"}
    G -->|是| O["OpenInternet"]
    G -->|否| H{"端口相同？"}
    H -->|是| N["NoPat"]
    H -->|否| K["FullCone"]
```

### 8.3 对照两轮公网日志，核验 Symmetric 判定

[PrintSummary](../../examples/nat_detect/main.cc#L266-L278) 分别打印端口预测置信值和过滤证据等级。

```cpp
void PrintSummary(const NatInfo& n) {
  // ...
  // 这里读取整轮 n。前两项打印独立行为，Type() 在此刻计算最终分类。
  // 分配规律、步长和置信值单独输出，便于区分完整步长证据与补测方向提示。
  std::cout << "mapping=" << map[int(n.mapping)]
            << " filtering=" << filter[int(n.filtering)] << " NAT=" << n.Type()
            << " allocation=" << kinds[int(n.allocation.kind)]
            << " stride=" << n.allocation.stride
            << " allocation_confidence=" << n.allocation.confidence
            << " filtering_confidence="
            << confidence[int(n.filtering_confidence)] << std::endl;
}
```

把第 1 节的输出与源码逐项对照，两个问题就有了各自的答案。

| 最终输出 | 决定它的观测和代码分支 |
|---|---|
| `mapping=APDM`、`filtering=APDF` | 第四个目标给出明确分类，其余有效行没有给出相冲突的分类。 |
| `allocation=Unknown`、`stride=0`、`allocation_confidence=0` | `Summarize` 发现多个公网 IP，清空分配规律。`ApplyExtra` 记录了 3143，但在比较端口之前返回。 |
| **`NAT=Symmetric`** | APDM 进入目的相关分支，没有可靠的递增或递减方向，因此返回普通对称型。 |

当前 `Run` 要求 DNS 解析器关闭成功且选中轮次至少有一个有效主目标，才返回退出码 0。成功退出时 NAT 类型仍可能为 Unknown。

再对照同一设备的第二轮记录。两轮独立开启主 Socket，不能把两次运行的端口拼成 `Analyze` 的输入。

| 观察项 | 第一轮 | 第二轮 |
|---|---|---|
| 主 Socket | L:63730 | L:51831 |
| 第一台服务看到的主映射 → 补测映射 | P1:3142 → P1:3143 | P1:3144 → P1:3145 |
| bilibili 实际目标 → 映射 | 180.76.162.88:3478 → P1:48415 | 106.12.251.31:3478 → P3:63114 |
| 有效目标 / 不同回复端点 | 4/5，7 个 | 4/5，7 个 |
| 公网 IP 数量 | 2 | 3 |
| 汇总 | APDM、APDF、Symmetric | APDM、APDF、Symmetric |

两轮均出现相邻端口，也都没有得到全局递增趋势。由于 DNS 选出的服务器有变化，两次结果一致只说明短时复测的分类相同，无法定位具体是哪一级设备做了地址转换。要区分代码分支和网络条件的影响，可以先用固定模型复现，再显式传入同一组数字地址进行公网对照。

<a id="debug"></a>

## 9. 复现与排查：从本地测试到业务接入

### 9.1 用模型验证分类分支，用回环测试验证 UDP 收发

在工程根目录使用现有 build 目录运行离线 M2 测试。需要单步调试时，在调试器中启动同一配置下的 `p2p_m2`。

```powershell
cmake -S . -B build -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON
cmake --build build --config RelWithDebInfo --target p2p_m2 nat_detect
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m2$' --output-on-failure
```

| 断点 | 建议观察 | 验证目的 |
|---|---|---|
| [Models](../../tests/m2.cc#L157) | `m == 3 && f == 3 && step == 1` | 固定第 4、5 节的目标模型 |
| [Filter 初始回复后](../../p2p/nat/nat_detector.cc#L203) | `probe.target`、`probe.initial_binding.message->other`、`n.mapped` | 找到 A:p、B:q 和 M0 |
| [Map 比较前](../../p2p/nat/nat_detector.cc#L288) | `n.mapped`、`x`、`y` | 核对 40000、40001、40002 |
| [复核后](../../p2p/nat/nat_detector.cc#L319) | `samples`、`probe.response_sources` | 核对分配顺序与回复来源 |
| [Summarize](../../p2p/nat/nat_detector.cc#L393) | `result.valid_target_count`、`response_sources`、`changed`、`n.destination_dependent` | 比较单个四端点目标与多台普通服务 |
| [NatDetectionModels](../../tests/m2.cc#L246) | 选 `delta == 1`，单步跨过 `ApplyExtra` | 观察 `result.nat_info.allocation` 改变，主映射不变 |

`Models` 和 `NatDetectionModels` 注入的是模拟探针，适合检查分类条件。要追踪真正的 UDP 收包、解码和超时，应改跑下表中的回环用例或启动 demo。模拟探针不会进入 `Bind` 的发送与等待循环。

| 要验证的问题 | 阅读入口 |
|---|---|
| 三种映射和三种过滤组合怎样判定 | [Models](../../tests/m2.cc#L153) |
| 普通服务、不同映射、额外端口怎样汇总 | [NatDetectionModels](../../tests/m2.cc#L216) |
| 多目标如何复用同一个 UDP Socket | [MultiSocket](../../tests/m2.cc#L359) |
| 乱序与重试如何处理 | [Reordered](../../tests/m2.cc#L496)、[Transactions](../../tests/m2.cc#L534) |
| 四端点服务如何参与检测 | [Rectangle](../../tests/m2.cc#L728) |
| 如何启动本地服务和执行更多验证 | [M2 共享 UDP、STUN 和 NAT 验收](../m2_implementation.md) |

### 9.2 根据日志区分请求失败、证据不足和分类冲突

先找 `Selected round`，再看对应轮次的逐目标日志。若没有选中轮次，先检查 DNS 和 Socket 创建是否成功。

| 阶段字段 | 检查内容 | 如何理解结果 |
|---|---|---|
| `change-both` | 要求更换回复 IP 和端口 | `ok` 支持 EIF。只有 `timeout` 才进入换端口测试 |
| `change-port` | 只更换回复端口 | `ok` 支持 ADF。再次超时才进行原地址复检 |
| `filter-check` | 两次换源超时后复检 A:p | `ok` 支持 APDF。复检失败，过滤保持 Unknown |
| `final-check` | 映射测试末尾回访 A:p | 失败会撤销该目标的映射、过滤和过滤置信度。成功也不能替代先前失败的过滤复检 |

`skipped` 表示未执行该步骤，例如换源成功后无需继续，或映射测试提前返回。`no-other-address` 表示初始回复没有备用地址，`invalid-other-address` 表示地址族、IP 或端口不满足要求，`target-overlap` 表示其他主目标的流量可能干扰换源测试。以上情况均不能据此推断过滤严格。

[CompareBinding](../../p2p/nat/nat_detector.cc#L168) 区分等待耗尽的 `timeout`、其他失败的 `error`、本地端点改变的 `local-changed` 和公网映射改变的 `mapping-changed`。超时表示在窗口内没有匹配回复，不能直接定位丢包位置。

**过滤置信度**按同一轮有效证据计算。`none` 表示证据不足或冲突，`single-source` 表示只有一个主目标 IP 提供结论，`corroborated` 表示至少两个不同主目标 IP 给出一致结论。同一 IP 的多个端口不能提高等级，观点冲突时会打印 `Conflicting filtering results.`。这些等级不代表概率，与端口预测的 `allocation_confidence` 分开使用。

可用 [分流测试](../../tests/m2.cc#L270)、[复检失败与冲突测试](../../tests/m2.cc#L312) 核验上述分支。其余日志可按下表定位。

| 输出 | 先看哪里 | 能确定什么 |
|---|---|---|
| `DNS failed`、`invalid endpoint` | [目标选择](../../examples/nat_detect/main.cc#L119) | 地址解析或格式有误。重复端点会静默去重 |
| `timeout` | [Bind 尾部](../../p2p/stun/stun.cc#L97-L99) | 初始事务没有在等待窗口内取得匹配回复，不能单凭这一行断言 UDP 被封锁 |
| `binding failed` | [初始检查](../../p2p/stun/stun.cc#L25-L32)、[协议错误](../../p2p/stun/stun.cc#L57-L58) 与 [发送](../../p2p/stun/stun.cc#L80-L83) | 无有效初始映射且没有超时标志，先检查 `initial_binding.error`，再排查本地收发 |
| `unstable binding` | [最终复核](../../p2p/nat/nat_detector.cc#L303) | 回访失败、本地端点变化或初始映射失效 |
| `Fewer than two distinct response endpoints` | [来源合并](../../p2p/nat/nat_detector.cc#L349) | 可用的实际来源不足，增加重复域名未必有效 |
| `Mappings differ; ADM versus APDM unresolved` | [跨目标比较](../../p2p/nat/nat_detector.cc#L417) | 已有目的相关证据，精细子类仍未知 |
| `Multiple public IPs` | [主结果清理](../../p2p/nat/nat_detector.cc#L427) 与 [补测检查](../../p2p/nat/nat_detector.cc#L510) | 不采用统一端口趋势 |

### 9.3 业务如何读取分类结果，何时需要重新探测

业务代码包含 [p2p/nat/nat_detector.h](../../p2p/nat/nat_detector.h)，链接 `P2P::nat`。调用方持有共享 Socket，`targets` 是地址向量，`monitor` 是已启动的 `base::NetworkMonitor`。先读整轮的 `nat_info`，需要定位异常时再遍历 `probe_results`。

**业务调用示例**（`InspectNat` 是本文示例协程）

```cpp
base::coro::Task<void> InspectNat(p2p::SharedUdpSocket::Ptr socket,
                                  std::vector<p2p::Address> targets,
                                  base::NetworkMonitor& monitor) {
  // 传入地址向量会保留逐目标记录。网络代次用于判断以后能否复用该结果。
  auto sample = monitor.snapshot();
  const p2p::NetworkId network{sample.ok() ? sample->generation : 0};
  p2p::NatDetectionResult result =
      co_await p2p::DetectNatType(socket, targets, network);
  // 业务分支读取枚举，日志使用名称。两者都来自同一份整轮摘要。
  const p2p::NatType type = result.nat_info.nat_type();
  const char* name = result.nat_info.Type();
  // ...

  // 需要解释整轮结论时，按输入顺序检查每台服务留下的证据。
  for (const p2p::StunProbeResult& probe : result.probe_results) {
    // 先判断可选映射是否存在。初次超时和复核失败时不能解引用 mapped。
    if (probe.nat_info.mapped) {
      // 左边是请求目标，右边是该目标看到的客户端公网映射。
      std::cout << probe.target.ToString() << " -> "
                << probe.nat_info.mapped->ToString() << '\n';
    }
  }
}
```

如需继续使用探测时的端口，保留业务 Socket。demo 在检测结束后释放自己的主 Socket 并等待排空，只留下可打印的值。另开同端口 Socket 并不能保证仍有原来的映射。

[NatCache::Store](../../p2p/nat/nat_detector.h#L20) 保存 `NatInfo` 的副本和 Socket 弱引用。[Lookup](../../p2p/nat/nat_detector.cc#L127) 要求同一个仍存活的对象、相同的非零网络代次、有效映射，以及 `detected_at ≤ now < detected_at + ttl`。时间从采样开始计算。demo 省略 `NetworkId` 使用默认零值，不会让这次结果命中业务缓存。

---

**读完自测**　固定请求目标与改变请求目标分别测到了什么？

上篇 [002 STUN Binding](002-stun_cn.md) · [源码学习目录](README.md) · 下篇 [004 候选配对与 Socket 管理](004-candidates_and_sockets_cn.md)
