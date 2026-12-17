# UDP STUN 服务端使用指南

[English](stun_server.md)

独立程序使用 [StunServer](../p2p/stun/stun_server.h) 提供 UDP Binding 和四端点行为发现。需要让客户端获得自己的映射地址时使用单端点。需要比较不同目标、改变回复来源时使用四端点。此服务不交换 PeerID，不转发业务流量。

## 1. 配置、编译和测试

从仓库根目录执行命令。准备 Git、CMake 3.24 或以上版本，以及支持 C++20 协程和 `std::format` 的编译器与标准库。首次配置需要联网拉取 [base](../cmake/base.cmake) 及其依赖。保留 `BASE_ENABLE_COROUTINES=ON`。如果标准库缺少 `std::format`，可安装提供 CMake 配置的 fmt 包并在配置时添加 `-DBASE_USE_FMT=ON`。

`P2P_BUILD_EXAMPLES=ON` 生成服务端和检测客户端目标，`BUILD_TESTING=ON` 生成测试目标。只构建服务端时可关闭测试，并将构建命令的目标列表缩减为 `--target stun_server`，跳过测试步骤。

**Windows PowerShell**（Visual Studio 2022，安装“使用 C++ 的桌面开发”）

```powershell
# 首次配置。已有 build 目录时沿用原生成器和架构
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DP2P_BUILD_EXAMPLES=ON -DBUILD_TESTING=ON
cmake --build build --config RelWithDebInfo --target stun_server nat_detect p2p_m2 --parallel 6
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m2$' --output-on-failure
.\build\examples\RelWithDebInfo\stun_server.exe --help
```

**Linux Bash**（安装 Ninja，使用支持上述特性的 C++ 工具链）

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DP2P_BUILD_EXAMPLES=ON -DBUILD_TESTING=ON
cmake --build build --target stun_server nat_detect p2p_m2 --parallel 6
ctest --test-dir build -R '^p2p_m2$' --output-on-failure
./build/examples/stun_server --help
```

两个可执行文件在 Windows 的 `build/examples/RelWithDebInfo/` 或 Linux Ninja 的 `build/examples/` 下。服务端只需部署 `stun_server` 及目标机器缺少的运行库，`nat_detect` 留在客户端验证使用。

## 2. 命令格式与本地试运行

```text
stun_server IP port [otherIP otherPort] [options]
stun_server --help
```

| 位置参数 | 含义 |
|---|---|
| `IP` | 本机已配置的具体 IPv4 或 IPv6 地址。不能用域名、`0.0.0.0` 或 `::`。IPv6 不加方括号 |
| `port` | 第一个 UDP 监听端口，范围为 1～65535 |
| `otherIP` | 第二个本机 IP，与第一个 IP 不同，地址族相同 |
| `otherPort` | 第二个 UDP 端口，与第一个端口不同，范围相同 |

IP 和端口用空格分开。后两个参数必须成对提供，程序会自动组合出四个监听地址。所有选项放在位置参数之后。`--help` 单独使用，打印用法后退出。

从仓库根目录执行下列命令。每次选择一条启动命令，在另一个终端运行客户端。按 Ctrl+C 停止监听并打印最终统计。

```powershell
$server = ".\build\examples\RelWithDebInfo\stun_server.exe"

# 单端点 IPv4
& $server 127.0.0.1 3478 --fingerprint --software=libp2p-test --stats-seconds=10

# 双 IP、双端口。要求本机支持绑定两个地址
& $server 127.0.0.1 3478 127.0.0.2 3479 --fingerprint

# 单端点 IPv6
& $server ::1 3478
```

IPv4 客户端可运行 `.\build\examples\RelWithDebInfo\nat_detect.exe 127.0.0.1:3478`。单端点只提供一条观测，NAT 类型可能为 Unknown。客户端示例仍按 IPv4 解析目标，IPv6 回环验证使用 `p2p_m2` 中的 `ServerOptions`。

## 3. 部署到服务器

1. **选择模式。** 只查询公网映射地址时使用一个 IP 和一个端口。检测 NAT 映射和过滤行为时准备两个公网 IP、两个 UDP 端口，以及同一台主机上两个可绑定的 IP。以下文档示例地址均需替换为实际地址。
2. **配置网络。** 在主机防火墙和云安全组中允许目标客户端向每个服务 IP 的对应 UDP 端口发包，并允许服务端从这些地址和端口回包。双 IP 模式要覆盖全部四种组合。先限制在测试客户端范围内验证。
3. **启动进程。** 在可执行文件所在目录运行以下命令之一。Windows PowerShell 将 `./stun_server` 换成 `.\stun_server.exe`。若公网 IP 直接配置在网卡上，可直接绑定。

```bash
# 单公网 IP
./stun_server 192.0.2.10 3478 --stats-seconds=30
# 双公网 IP
./stun_server 192.0.2.10 3478 192.0.2.11 3479 --fingerprint --stats-seconds=30
```

### 云主机使用固定公网映射

默认使用绑定地址填写 RESPONSE-ORIGIN 和 OTHER-ADDRESS。若云主机绑定私网 IP，公网映射固定，可单独配置通告地址。以下示例地址仅作演示。

```powershell
.\stun_server.exe 10.0.0.10 3478 10.0.0.11 3479 `
  --advertise 192.0.2.10 4478 192.0.2.11 4479 `
  --fingerprint --max-rps=1000 --per-ip-rps=50 --stats-seconds=30
```

| 下标 | 实际绑定 | 向客户端通告 |
|---|---|---|
| 0 | 10.0.0.10:3478 | 192.0.2.10:4478 |
| 1 | 10.0.0.10:3479 | 192.0.2.10:4479 |
| 2 | 10.0.0.11:3478 | 192.0.2.11:4478 |
| 3 | 10.0.0.11:3479 | 192.0.2.11:4479 |

`--advertise` 只改变响应中的地址字段。部署方须保证四个端点的实际公网收发地址与通告一致。服务端检查地址族、非零端口、具体绑定地址和排列关系，无法从本机验证外部端口转发。若实际来源和 RESPONSE-ORIGIN 不符，客户端会拒绝成功响应。

### 验证与持续运行

启动后应看到一行或四行 `Listening`。从外部 IPv4 网络运行 `nat_detect 192.0.2.10:4478`（上表的公网入口），直接绑定示例则使用 `192.0.2.10:3478`。客户端应收到映射地址，同时服务端的 `requests`、`sent` 应增长。双 IP 模式逐一验证四个入口，并检查换源响应的实际来源。若换源超时，先检查备用 IP、两个端口的放行规则和出站源地址转换，再检查 `rate_limited` 和 `send_failures`。

### Linux 使用 systemd 长期运行

在仓库根目录运行 `sudo install -m 0755 build/examples/stun_server /usr/local/bin/stun_server`。将下面的内容保存为 `/etc/systemd/system/stun-server.service`，把 `ExecStart` 的参数换成已验证的部署参数。示例使用动态用户和非特权端口。

```ini
[Unit]
Description=UDP STUN server
Wants=network-online.target
After=network-online.target

[Service]
DynamicUser=yes
ExecStart=/usr/local/bin/stun_server 192.0.2.10 3478 192.0.2.11 3479 --fingerprint --stats-seconds=30
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

加载配置、设置开机启动并检查日志。

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now stun-server
sudo systemctl status stun-server
sudo journalctl -u stun-server -n 50
```

修改服务文件后执行 `sudo systemctl daemon-reload` 和 `sudo systemctl restart stun-server`。使用 `sudo systemctl stop stun-server` 停止服务。

## 4. 选项和统计

| 命令行选项 | 程序默认值 | 含义 |
|---|---|---|
| `--advertise IP port [otherIP otherPort]` | 使用绑定地址 | 参数数量与监听地址一致，IP 与端口分开填写 |
| `--software=name` | 空 | 非空时发送 SOFTWARE，服务端配置上限 127 字节 |
| `--fingerprint` | 关闭 | 始终在响应末尾写入 FINGERPRINT。请求带有效指纹时也会回送指纹 |
| `--max-rps=N` | 1000 | 所有端点共用的每秒准入数，0 关闭 |
| `--per-ip-rps=N` | 50 | 每个来源 IP 共用的每秒准入数，0 关闭 |
| `--max-request-bytes=N` | 1200 | 请求长度上限，单位为 UDP Payload 字节 |
| `--max-response-bytes=N` | 1200 | 响应长度上限。两个大小选项均接受 20～65507，过小可能导致无法回复 |
| `--stats-seconds=N` | 0 | 定期打印累计计数的间隔。0 只在正常停止后打印 |

限流按固定一秒窗口计算。启用单 IP 限流时，最多记录 4096 个来源，满额后本窗口内拒绝新来源。限流和超长请求静默丢弃。公网部署前请按实际负载调节阈值，尤其要考虑多个客户端共用一个出口的情况。

- `requests` 统计以 Binding 请求类型和 Cookie 识别的候选包，包含随后被拒绝的包。`binding`、`change_ip`、`change_port`、`change_both` 按成功解析后的请求分类。
- `sent` 包含已完成发送的成功和错误响应。`error_responses` 是其中的错误响应数。`send_failures` 统计同步拒绝和异步发送失败。
- `malformed` 包含校验失败和不合法的换源标志。`unsupported` 统计需要回复 420 的请求。`rate_limited` 与 `oversized` 分别统计限流和超出大小限制的情况。这些计数有交集。

## 5. C++ 接入与迁移

服务端声明已从 `stun.h` 移到 [stun_server.h](../p2p/stun/stun_server.h)。仍链接 `P2P::stun`。旧调用 `server.Start(sockets)` 保留，库中两个限流参数默认均为 0。直接嵌入公网服务时请显式设置限流。

```cpp
#include "p2p/stun/stun_server.h"

// io 是在当前执行器上打开并绑定到具体地址的 SharedUdpSocket::Ptr。
p2p::StunServer server;
p2p::StunServerOptions options;
options.enable_fingerprint = true;
options.max_requests_per_second = 1000;
options.max_requests_per_ip = 50;
auto status = server.Start({{io, std::nullopt}}, options);
if (status.ok()) {
  // 保持 server 存活并在所属执行器上处理请求。
  // ...
  server.Stop();
  auto snapshot = server.stats();
}
```

同一服务的所有 Socket 必须属于同一个执行器。重复启动会失败。`Stop()` 释放本服务的订阅，其他持有者仍可使用 Socket。尚未完成的发送可以继续更新当次统计，重新启动会使用全新的计数器。

协议层用 `Message::type` 取代 `Message::response`。请求、成功和错误分别为 `MessageType::BindingRequest`、`BindingSuccess`、`BindingError`。调用 [Bind](../p2p/stun/stun.cc) 后先看 `Reply::message`，其次看 `Reply::error`，再检查 `timeout`。三者都为空或为假时，可能是本地参数或 I/O 错误。

| 响应 | 本实现中的触发条件 |
|---|---|
| 成功 | 返回 MAPPED-ADDRESS、XOR-MAPPED-ADDRESS 和 RESPONSE-ORIGIN，四端点模式同时返回 OTHER-ADDRESS |
| 400 | CHANGE-REQUEST 重复、长度或标志非法 |
| 420 | 单端点收到 CHANGE-REQUEST，或存在不支持的必选属性。UNKNOWN-ATTRIBUTES 列出属性编号 |
| 500 | 换源成功响应无法提交或超出长度限制时，尝试由原端点发送较小的错误响应。若异步发送阶段才失败，仅记录失败 |

错误响应必须匹配事务 ID，来源可以是原目标或期望的换源地址。成功响应仍要求来源等于期望地址。指纹损坏和不完整报文不会收到错误响应。FINGERPRINT 只做校验，当前不提供身份认证、MESSAGE-INTEGRITY、RESPONSE-PORT、PADDING、TCP/TLS 或 TURN。

## 6. 回归测试

```powershell
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m2$' --output-on-failure
```

[测试代码](../tests/m2.cc) 中的 `Codec` 检查固定 CRC 样本、错误属性和地址往返。`Transactions` 检查换源不支持时的错误语义。`ServerOptions` 覆盖通告地址、IPv6、限流、报文上限和发送队列拒绝。`Rectangle` 在 Windows 和 Linux 使用 127.0.0.1 与 127.0.0.2，遍历四个入口和四种换源掩码。
