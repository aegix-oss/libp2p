# 002 STUN Binding 源码解析：从 UDP 报文到协程返回

上篇 [001 共享 UDP](001-shared_udp_socket_cn.md) · [源码学习目录](README.md) · 下篇 [003 NAT 检测](003-nat_detection_cn.md)

> **本篇先看什么**　固定一个 Socket、一个目标和一个事务 ID，先跟一次普通 Binding。看懂请求编码和回复匹配后，再读换源与重传。

客户端把请求发给 `192.0.2.1:3478`，却只接受 `192.0.2.2:3479` 的回复。服务端为什么知道该用哪个端口发包？两个客户端事务共用一个 Socket 时，谁来取走这个回复？如果收到的包能成功解码，为什么 `Bind()` 仍会超时？

本文沿一笔 Binding 事务回答这些问题。文中的 IP 和端口用于演算。除专门标出的测试样本外，报文均按本仓库的实现构造。

| 源文件 | 阅读入口 | 关注的问题 |
|---|---|---|
| [stun.h](../../p2p/stun/stun.h) | `MessageType`、`Message`、`BindingError`、`Reply` | 哪些字段来自报文，哪些来自本地 Socket？ |
| [codec.cc](../../p2p/stun/codec.cc) | `Encode`、`Parse`、`Decode` | 如何编码地址、错误和指纹？ |
| [codec_internal.h](../../p2p/stun/codec_internal.h) | `detail::DecodeRequest` | 哪些请求可以回复错误，哪些只能丢弃？ |
| [stun.cc](../../p2p/stun/stun.cc) | `Bind`、`Result` | 共享端口上如何匹配响应、重传和结束事务？ |
| [stun_server.h](../../p2p/stun/stun_server.h) | `StunServerSocketConfig`、`StunServerOptions`、`StunServerStats` | 每个 Socket 的地址、全局配置和统计如何划分？ |
| [stun_server.cc](../../p2p/stun/stun_server.cc) | `Start`、`ServerRun::Handle`、`SendResponse`、`Stop` | 哪个 Socket 负责回复，谁保留发送缓冲区？ |

本文分析 UDP Binding 请求、成功和错误响应，以及 NAT 行为发现所用的换源机制。一次 `Bind()` 返回一次观测。多次观测如何形成 NAT 分类由 [nat_detector.cc](../../p2p/nat/nat_detector.cc) 决定。编译、命令行参数和部署见 [服务端使用指南](../stun_server_cn.md)。

## 1. 先跟踪一笔换源事务

假设已有一次普通 Binding 返回了可用的备用地址。令 A、B 表示服务器的两个 IP，p、q 表示两个端口。客户端希望验证未经主动联系的 B:q 能否向现有映射发回数据。

| 符号 | 示例值 | 在这笔事务中的角色 |
|---|---|---|
| L | `10.0.0.8:5000` | 客户端收到回复的实际本地端点 |
| M | `203.0.113.9:40000` | 服务端收到请求时看到的客户端地址 |
| A:p | `192.0.2.1:3478` | 请求目的地 `target` |
| B:q | `192.0.2.2:3479` | 期望的回复来源 `expected` |

```cpp
// 调用示例，ProbeBoth 为本文示例函数。
base::coro::Task<p2p::Reply> ProbeBoth(p2p::SharedUdpSocket::Ptr io,
                                      p2p::Address ap, p2p::Address bq) {
  // ap 是请求目的地。6 = 0x04 | 0x02，要求同时更换回复 IP 和端口。
  // bq 只用于本地匹配成功响应。这里没有向 bq 发包，以免提前改变 NAT 过滤状态。
  co_return co_await p2p::Bind(io, ap, p2p::ChangeRequest::IpAndPort, bq);
}
```

```mermaid
sequenceDiagram
    participant C as 客户端 Bind
    participant U as 客户端 SharedUdpSocket
    participant A as 服务端 A:p
    participant B as 服务端 B:q
    C->>U: 注册处理器，记录 A:p、B:q 和事务 ID
    C->>U: async_send，目标 A:p
    U->>A: Binding 请求，change=6
    A->>A: DecodeRequest，记录请求来源 M
    alt 四个 Socket 可用且换源发送成功
        A->>B: 选择第 3 号 Socket
        B-->>U: 成功响应，mapped=M，origin=B:q
        U->>C: 校验来源和 ID，保存 Message 与 L
    else 单 Socket 不支持 CHANGE-REQUEST
        A-->>U: 错误 420，未知属性列表包含 0x0003
        U->>C: 校验来源和 ID，保存 BindingError
    end
    C->>C: 返回 Reply，释放订阅
```

成功分支中 A:p 和 B:q 属于同一个服务实例，箭头表示进程内选择发送 Socket。错误分支演示只启用 A:p 的情况。图中省略了 NAT 转换、可能的重传和静默丢包。

### 1.1 区分配置、报文和事务结果

[stun.h](../../p2p/stun/stun.h) 从 [core/address.h](../../p2p/core/address.h) 引入 `Address`。`StunInfo` 保存尚未解析的主机名与端口，默认端口为 3478。`Bind` 接收的是已经解析的 `Address`。STUN 的 `Id` 是 12 字节数组，与项目另有的 128 位 P2P 事务 ID 分开使用。

| 成员 | 请求 | 本例成功响应 | 从哪里取得 |
|---|---|---|---|
| `Message::id` | 新生成的 96 位 ID | 原样回显 | 报头偏移 8～19 |
| `type` | `BindingRequest` | `BindingSuccess` | 报头中的消息类型，另有 `BindingError` |
| `change` / `has_change` | 解码后为 `IpAndPort / true` | `None / false` | 换源标志及该属性是否出现 |
| `include_mapped` | `false` | `true` | 是否同时写入明文映射地址 |
| `mapped` | 空 | M | 服务端读取请求的 `d.peer` |
| `origin` | 空 | B:q | 发送 Socket 的通告地址，默认使用绑定地址 |
| `other` | 空 | B:q | 相对于请求目的地，IP 和端口均相反的服务端地址 |
| `Reply::local` | 不上网传输 | L | 客户端接收回调的 `d.info.local_address` |

本例中 `origin` 与 `other` 恰好相同。若只换端口，`origin` 会变成 A:q，`other` 仍是 B:q。另一个容易混淆的字段是 `d.peer`。服务端收请求时它是 M，客户端收响应时它是 B:q。

### 1.2 调用方怎样读 Reply

[Reply 定义](../../p2p/stun/stun.h#L75-L86) 区分四种结果。只有成功时才读取 `local`。

```cpp
// 调用示例，InspectReply 为本文示例函数。
base::coro::Task<void> InspectReply(p2p::SharedUdpSocket::Ptr io,
                                    p2p::Address ap, p2p::Address bq) {
  // 一次 co_await 覆盖整笔事务，包括可能发生的两次重传。
  auto r = co_await p2p::Bind(io, ap, p2p::ChangeRequest::IpAndPort, bq);
  if (r.message) {
    // Decode 保证成功响应有 mapped。origin 和 other 仍然可选。
    const auto& mapped = *r.message->mapped;
    // mapped 是服务端看到的源地址，local 是本机收到这份回复的目的地址。
    const auto& local = r.local;
    // ...
  } else if (r.error) {
    // 已收到匹配的 STUN 错误，保留错误码、原因和未知属性列表。
    // 例如 420 且列表含 0x0003，表示服务端不支持换源，不能据此判定 NAT 拦截。
    const auto& error = *r.error;
  } else if (r.timeout) {
    // 三次发送后的响应窗口均已耗尽。
  } else {
    // 参数、随机数生成或 I/O 等环节失败。
  }
}
```

`Reply` 不携带底层 `Status`。只有 `message`、`error` 均为空且 `timeout == false` 时，才落入最后一个分支。

**这一区分会影响 NAT 分类。** [CompareBinding](../../p2p/nat/nat_detector.cc#L168-L180) 将没有成功消息且未超时的结果记作 `Error`。[Filter](../../p2p/nat/nat_detector.cc#L221-L249) 只在同时换 IP 和端口超时后才改测单独换端口。若收到 420，当前过滤行为保留 `Unknown`。若两次换源均超时，还要向原地址复查映射成功，才会推断地址和端口相关过滤（APDF）。

## 2. Encode 如何构造一份请求

### 2.1 先写固定报头，再回填长度

[Put 和 Get](../../p2p/stun/codec.cc#L73-L82) 以大端序写入和读取 16 位整数。例如 `Put(b, 0x2112)` 依次写入 `21 12`。解码时按字节组合，不要求输入指针按 16 位对齐。

[Encode](../../p2p/stun/codec.cc#L143-L202) 先写头，再按字段是否存在追加属性。以下偏移均以 UDP Payload 的第一个字节为 0。

```cpp
Bytes Encode(const Message& m) {
  Bytes b;
  // Put 每次以网络字节序写两个字节。消息类型占偏移 0～1。
  Put(b, static_cast<uint16_t>(m.type));
  Put(b, 0);                          // 为消息体长度预留两个字节
  // 偏移 4～7 是固定 Cookie，紧接着是 12 字节事务 ID。
  // 先写这 16 字节，后续编码 IPv6 映射地址时就能直接从报头取掩码。
  Put(b, 0x2112);
  Put(b, 0xa442);
  b.insert(b.end(), m.id.begin(), m.id.end());
  // ... 追加属性
  // 属性填充已写入 b，固定报头的 20 字节不计入长度。
  // 指纹还没写入，但 CRC 的输入必须包含最终长度，故先计入它的 8 字节。
  const auto length = b.size() - 20 + (m.fingerprint ? 8 : 0);
  if (length > 0xffff) {
    // 长度字段只有 16 位，超出时返回空向量，避免截断后生成错误报头。
    return {};
  }
  // 按大端序回填。例如 260 字节写成 01 04。
  b[2] = std::byte(length >> 8);
  b[3] = std::byte(length & 255);
  // ... 最后计算并追加可选的 FINGERPRINT
  return b;
}
```

| 偏移 | 字节数 | 字段 | 本例请求 |
|---|---:|---|---|
| 0～1 | 2 | 消息类型 | `00 01`，成功为 `01 01`，错误为 `01 11` |
| 2～3 | 2 | 消息体长度 | `00 08` |
| 4～7 | 4 | Magic Cookie | `21 12 A4 42` |
| 8～19 | 12 | 事务 ID | 同一笔请求、重传和响应使用相同值 |
| 20 起 | 可变 | 属性序列 | 本例只有 CHANGE-REQUEST |

`SOFTWARE`、错误原因和未知属性列表都可变长。以只带 256 字节 `SOFTWARE` 的请求为例，消息体长 260 字节，长度字段为 `01 04`。编码器写入完整的 16 位长度，属性头和对齐填充也计入消息体。

### 2.2 把 `ChangeRequest::IpAndPort` 展开为 28 字节

[换源属性编码](../../p2p/stun/codec.cc#L159-L164) 依次写入属性类型、值长度、标志高 16 位和低 16 位。为了便于对照，以下使用固定 ID，实际调用由 `Bind` 生成随机 ID。

```text
偏移   十六进制字节                            含义
00     00 01 00 08                           Binding 请求，消息体 8 字节
04     21 12 A4 42                           Magic Cookie
08     B7 E7 A7 01 BC 34 D6 86 FA 87 DF AE   事务 ID
20     00 03 00 04                           属性类型 3，属性值 4 字节
24     00 00 00 06                           换 IP (4) | 换端口 (2)
```

消息体的 8 字节包含属性头，属性值的 4 字节只包含标志。`Bind` 只设置 `req.change`，因此普通请求为 20 字节。手工构造 `Message` 时，即使 `change == ChangeRequest::None`，设置 `has_change = true` 仍会写入 8 字节属性。单 Socket 服务会对这个显式的零值属性返回 420。

### 2.3 指纹计算为什么要预留 8 字节

[编码末尾](../../p2p/stun/codec.cc#L177-L201) 先写入可选的 `SOFTWARE` 并补齐到 4 字节边界。启用指纹时，报头长度先计入最后 8 字节，随后对**不含指纹属性头和值**的前缀计算 [IEEE CRC-32](../../p2p/stun/codec.cc#L128-L139)，结果再异或 `0x5354554E`。

[固定测试样本](../../tests/m2.cc#L29-L44) 使用全零 ID，只带指纹。它与上面的换源请求同为 28 字节，但最后 8 字节不同。

```text
00 01 00 08 21 12 A4 42
00 00 00 00 00 00 00 00 00 00 00 00
80 28 00 04 B2 AA F9 F6
```

解码时要求指纹值长 4、属性位于末尾且计算结果一致。当前 `Bind` 不主动加指纹，但会验证收到的指纹。服务端可通过 `enable_fingerprint` 强制添加，也会对带有效指纹的请求返回带指纹的响应。CRC 不能认证对端。

## 3. 地址属性如何编码和还原

[属性常量](../../p2p/stun/codec.cc#L9-L17) 和 [WriteAddressAttribute](../../p2p/stun/codec.cc#L86-L100) 共同决定地址在报文中的表示。

| 属性 | 类型值 | 目标字段 | 处理方式 |
|---|---|---|---|
| MAPPED-ADDRESS | `0x0001` | `plain`，最后按需填入 `mapped` | `include_mapped` 为真且有映射时写入明文地址 |
| XOR-MAPPED-ADDRESS | `0x0020` | `mapped` | 对端口和 IP 逐项异或 |
| RESPONSE-ORIGIN | `0x802B` | `origin` | 明文地址 |
| OTHER-ADDRESS | `0x802C` | `other` | 明文地址 |

消息类型和属性类型有各自的编号空间。例如报头中的 `0x0001` 表示 Binding 请求，属性头中的 `0x0001` 才表示 MAPPED-ADDRESS。

### 3.1 为什么掩码从 b[4] 开始

```cpp
static void WriteAddressAttribute(Bytes& b, unsigned type, Address a) {
  // n 只计算 IP 本身的字节数。
  unsigned n = a.host().IsIPv4() ? 4 : 16;
  // 只有 XOR-MAPPED-ADDRESS 做异或，另外三个地址属性按明文发送。
  bool mask = type == kXorMappedAddress;
  Put(b, type);
  // 属性值还包含保留位、地址族和端口，共 4 字节。属性头本身不算在内。
  Put(b, n + 4);
  // 写入 00 01 或 00 02，高字节为保留位，低字节表示 IPv4 或 IPv6。
  Put(b, n == 4 ? 1 : 2);
  // 端口只有 16 位，取 Cookie 的高 16 位作为掩码。
  Put(b, a.port() ^ (mask ? 0x2112 : 0));
  // IPv4 读 b[4..7]，IPv6 继续读到 b[19]，恰好覆盖 Cookie 和事务 ID。
  for (unsigned i = 0; i < n; i++) {
    b.push_back(std::byte(a.host().data()[i]) ^
                (mask ? b[4 + i] : std::byte{}));
  }
}
```

`Put(b, n == 4 ? 1 : 2)` 一次写两个字节。高字节是保留位 0，低字节是地址族 1 或 2。再加上 2 字节端口，恰好解释了长度公式中的 `+ 4`。

| 地址族 | IP 长度 | 属性值长度 | 含属性头的总长度 | XOR 地址掩码 |
|---|---:|---:|---:|---|
| IPv4 | 4 | 8 | 12 | `b[4..7]`，即 Cookie |
| IPv6 | 16 | 20 | 24 | `b[4..19]`，即 Cookie 紧接 12 字节 ID |

端口始终使用 Cookie 的高 16 位 `0x2112`。先写报头，地址编码就可以直接复用其中的字节。异或可凭报头还原，不提供保密性或身份认证。

### 3.2 手算测试中的 32 字节成功响应

以下单独使用 [Codec 测试的固定样本](../../tests/m2.cc#L45-L54)。它只含一个 IPv4 XOR-MAPPED-ADDRESS，和第 1 节的四端点服务示例分开看。

```text
01 01 00 0C 21 12 A4 42
B7 E7 A7 01 BC 34 D6 86 FA 87 DF AE
00 20 00 08 00 01 A1 47 E1 12 A6 43
```

1. `00 0C` 表示消息体 12 字节，报文总长为 20 + 12 = 32。
2. `00 20 00 08` 表示 XOR 映射属性，值长 8。`00 01` 表示 IPv4。
3. 端口还原为 `0xA147 ^ 0x2112 = 0x8055 = 32853`。
4. 地址还原为 `E1 12 A6 43 ^ 21 12 A4 42 = C0 00 02 01`，即 `192.0.2.1`。

因此 `Decode` 应得到 `192.0.2.1:32853`。测试把解码结果重新编码并逐字节比较。实际服务端开启 `include_mapped`，还会返回 `origin`。忽略 `SOFTWARE` 和指纹时，长度如下。

| 成功响应包含的地址属性 | IPv4 | IPv6 |
|---|---:|---:|
| 仅 XOR 映射 | 32 | 44 |
| 明文和 XOR 映射 | 44 | 68 |
| 再加 `origin`（单 Socket） | 56 | 92 |
| 再加 `other`（四 Socket） | 68 | 116 |

单位为 UDP Payload 字节。指纹固定增加 8 字节，非空 `SOFTWARE` 增加 4 字节属性头及向上对齐到 4 字节的内容。

## 4. Decode 怎样决定接收还是丢弃

[两个解码入口](../../p2p/stun/codec.cc#L341-L350) 复用同一个 `Parse`。公开的 `Decode(b)` 传入空指针，可解析三种 Binding 消息。服务端内部的 `detail::DecodeRequest(b, issue)` 先清空 `issue`，只接受请求，并允许在保留事务 ID 的同时报告可回复的错误。

### 4.1 先验证报头，再推进属性游标

[报头检查](../../p2p/stun/codec.cc#L206-L220) 要求总长度至少 20 字节、按 4 字节对齐、声明长度加 20 等于实际长度、Cookie 正确，且消息类型为请求、成功响应或错误响应。长度检查排在读取字段之前，短包会直接返回空值。

[属性循环](../../p2p/stun/codec.cc#L224-L232) 中有三个容易混淆的量。

```cpp
static std::optional<Message> Parse(base::ConstBuffer b,
                                    std::optional<BindingError>* issue) {
  // ... 校验报头并初始化消息
  // 报头检查已保证总长度按 4 字节对齐。每次循环开始时 pos 指向属性头。
  for (size_t pos = 20; pos < b.size();) {
    // t 是属性类型，n 只含值的长度。p 跳过 4 字节属性头，指向值的开头。
    auto t = Get(b, pos), n = Get(b, pos + 2);
    size_t p = pos + 4;
    // 向上对齐后得到下一个属性头的位置。例如值长 5 时跨过 8 字节。
    // 保留 p 和 n，读取当前值时要排除末尾 3 字节填充。
    pos = p + ((n + 3) & ~3u);
    if (pos > b.size()) {
      // 声明的范围越过报文末尾，无法安全读取当前值，也无法定位后续属性。
      return {};
    }
    // ... 根据 t 解析属性值
  }
  // ... 检查必需字段
  return m;
}
```

- 进入循环时，`pos` 指向本属性头。上一轮总按 4 字节推进，总长度也已对齐，因此只要 `pos < b.size()`，就至少还有一个完整属性头。
- `p` 指向本属性值首字节，`n` 是属性值的实际长度，不含补齐字节。
- 更新后的 `pos` 指向下一属性头。先检查补齐后的末尾仍在报文内，再读取本属性的值。

例如某个可跳过的属性从偏移 20 开始，值长 5，则 `p = 24`。值占偏移 24～28，补齐字节占 29～31，下一属性从 32 开始。若直接从 29 读取，之后每个字段都会错位。

### 4.2 属性校验与实现边界

| 位置 | 实现检查 | 失败时的结果 |
|---|---|---|
| [CHANGE-REQUEST](../../p2p/stun/codec.cc#L233-L241) | 仅请求可带，最多一次，值长 4，只允许 `0x06` 中的位 | 通用解码失败。服务端在结构完整时记录 400 |
| [指纹和软件标识](../../p2p/stun/codec.cc#L242-L252) | 校验末尾指纹，软件标识不超过 508 字节 | 解码失败 |
| [错误属性](../../p2p/stun/codec.cc#L253-L272) | 只允许错误响应携带，错误类别 3～6，编号 0～99，未知属性列表非空且长度为偶数 | 解码失败 |
| [地址属性](../../p2p/stun/codec.cc#L273-L305) | 仅成功响应可带。检查地址族、长度、保留字节，拒绝同类重复、端口 0 和通配地址 | 解码失败 |
| [未知属性](../../p2p/stun/codec.cc#L306-L322) | 跳过未识别的高编号属性（≥ `0x8000`）。服务端收集未支持的低编号属性 | 服务端记录 420。通用解码只额外跳过 `0x0006`、`0x0008`、`0x0024`、`0x0025`、`0x0026` |
| [收尾检查](../../p2p/stun/codec.cc#L323-L338) | 成功必须有映射，错误必须有错误码，只有 420 必须且允许带未知属性列表 | 解码失败 |

普通映射和 XOR 映射写入不同的临时位置，二者同时出现时优先使用 XOR 值，无论顺序如何。`include_mapped` 记录是否看到了明文映射。对于 `other`，解码器只检查地址格式，调用方还需结合目标地址判断它能否作为备用地址。跳过 `MESSAGE-INTEGRITY` 等属性并不提供身份认证。

### 4.3 从请求解析到错误响应

```mermaid
flowchart TD
    A[DecodeRequest] --> B{返回 Message?}
    B -->|否| C[记录 malformed 并静默丢弃]
    B -->|是| D{issue 为 400?}
    D -->|是| E[从原 Socket 回复 400]
    D -->|否| F{有未知必选属性或单 Socket 收到换源属性?}
    F -->|是| G[从原 Socket 回复 420 和属性编号]
    F -->|否| H[选择成功响应的发送 Socket]
```

结构损坏、属性越界或指纹错误会直接返回空值。若报文结构完整，同时存在非法换源标志和未知必选属性，[解析收尾](../../p2p/stun/codec.cc#L314-L322) 优先选择 400。单 Socket 对有效换源属性的限制由 [Handle](../../p2p/stun/stun_server.cc#L121-L149) 补充，因为只有服务端知道实际配置了几个 Socket。

以一份单 Socket 的 420 响应为例，[WriteError](../../p2p/stun/codec.cc#L108-L126) 把错误类别和编号分别写入两个字节。`420 = 4 × 100 + 20`，故对应 `04 14`。下面省略固定报头，未启用软件标识和指纹。

```text
00 09 00 15 00 00 04 14    ERROR-CODE，值长 21 字节
55 6E 6B 6E 6F 77 6E 20    "Unknown "
41 74 74 72 69 62 75 74    "Attribut"
65 00 00 00                "e" 加 3 字节填充
00 0A 00 02 00 03 00 00    UNKNOWN-ATTRIBUTES，编号 0x0003 加 2 字节填充
```

两个属性共 36 字节，报头中的消息体长度为 `00 24`，整包 56 字节。客户端将错误码、原因字符串和属性列表放入 `Reply::error`，不要求提供映射地址。

## 5. Bind 怎样在共享端口上等待自己的回复

[Bind 的完整实现](../../p2p/stun/stun.cc#L20-L100) 有两条执行路径。协程负责发送和计时，订阅回调负责判断报文是否属于本次事务。两者通过 `Result` 交换结果。下面分三段阅读同一个函数，每段都保留函数签名，`// ...` 标记省略的上下文。

### 5.1 先确定请求发给谁，允许谁回复

[公开声明](../../p2p/stun/stun.h#L88-L96) 的五个参数分别决定 Socket、发送目的地、换源要求、成功响应来源和初始等待时间。[ChangeRequest](../../p2p/stun/stun.h#L24-L30) 用强类型枚举表示回复来源的变化。`None` 保持原地址，`Port` 仅换端口，`Ip` 仅换 IP，`IpAndPort` 同时更换两者。它们分别对应 `0x00`、`0x02`、`0x04`、`0x06`。普通调用无需拼接位掩码。[编解码测试](../../tests/m2.cc#L82-L98) 逐项核对线上字节，并区分省略属性和显式的零值属性。

以第 1 节的四个地址为例，下面四次调用都向 A:p 发包。

| 调用 | 发给谁 | 允许的成功来源 | 允许的错误来源 |
|---|---|---|---|
| `Bind(io, ap, ChangeRequest::None, ap)` | A:p | A:p | A:p |
| `Bind(io, ap, ChangeRequest::Port, aq)` | A:p | A:q | A:p 或 A:q |
| `Bind(io, ap, ChangeRequest::Ip, bp)` | A:p | B:p | A:p 或 B:p |
| `Bind(io, ap, ChangeRequest::IpAndPort, bq)` | A:p | B:q | A:p 或 B:q |

`change` 写入请求。`expected` 只留在本地回调中，既不写入报文，也不决定发送目的地。仅凭 A:p 和掩码 6 无法推导 B 和 q 的具体值，调用方通常从先前响应的 `other` 得到它们。若误写成 `Bind(io, ap, ChangeRequest::IpAndPort, ap)`，即使 B:q 正确回复，客户端也会在解码前过滤掉它。

### 5.2 创建一次事务，只编码一次

[Bind 的入口](../../p2p/stun/stun.cc#L20-L37) 按值接收 `SharedUdpSocket::Ptr`。它检查 Socket、初始等待时间 1～10000 ms、目标及期望来源的端口，并用 `FillSecureRandom` 填充事务 ID。任何一步失败都返回默认构造的 `Reply{}`。

```cpp
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       ChangeRequest change,
                       Address expected,
                       int ms) {
  // io 按值传入，协程挂起期间仍持有共享 Socket。req 默认是 Binding 请求。
  Message req;
  // 只把换源掩码写入报文。expected 留给接收回调，不发送给服务端。
  req.change = change;
  // 先检查本地参数，再生成 96 位事务 ID。生成动作在重传循环外，只执行一次。
  if (!io || ms < 1 || ms > 10000 || !target.port() || !expected.port() ||
      !base::FillSecureRandom(req.id).ok()) {
    // 此时还没有发包。返回默认 Reply，timeout 保持 false。
    co_return Reply{};
  }
  // bytes 拥有编码后的数据。buffer 仅引用这些字节，不能比 bytes 活得更久。
  auto bytes = Encode(req);
  base::ConstBuffer buffer = bytes;
  // {&buffer, 1} 表示一个缓冲区描述符，1 是描述符个数，不是字节数。
  // packet 借用 buffer，三者都随协程帧存活，每次发送都指向同一个 target。
  base::Datagram packet{{&buffer, 1}, target};
  // 每笔事务独享一个 Result。协程和两个回调共享它，重传不会重置接收状态。
  auto result = std::make_shared<Result>();
  // ... 注册处理器，再进入发送和等待循环
}
```

入口只检查两个地址的端口，不验证 `expected` 是否符合 `change`，也没有在这里限制换源标志。例如 [ServerOptions](../../tests/m2.cc#L637-L656) 通过 `static_cast<ChangeRequest>(1)` 显式构造非法标志，验证服务端返回 400。参数检查失败或随机数生成失败时，尚未注册处理器，也没有发包。

`bytes` 拥有编码后的字节，`buffer` 引用这些字节，`packet` 再引用缓冲区描述符。三个对象都在协程帧中，贯穿所有发送和等待。客户端在循环外只编码一次，迟到的有效回复仍能匹配同一笔事务。

[内部 Result](../../p2p/stun/stun.cc#L10-L16) 由协程和两个回调共享。每次调用 `Bind` 都有自己的 `ready`，同一笔事务的三次发送复用它。

```cpp
struct Result {
  Reply reply;        // 存放成功消息或协议错误。接收失败时保留默认值。
  coro::Event ready;  // 既记录接收侧是否结束，也负责唤醒等待者。
};
```

#### 5.2.1 一个事件如何同时记录状态和唤醒协程

`ready.trigger()` 先记录触发状态，再唤醒等待者。`ready.triggered()` 同步查询这个状态，调用它不会挂起协程，也不会清除状态。`ready.get()` 则提供给 `co_await` 一个可等待对象。事件一旦触发就保持就绪，因此每笔事务只需维护这一份完成状态。

| 位置 | 操作 | 这一行解决的问题 |
|---|---|---|
| [收包回调入口](../../p2p/stun/stun.cc#L47-L50) | `triggered()` | 已有结果时返回 `false`，避免重复响应覆盖结果，并允许其他订阅继续匹配 |
| [收包回调结束](../../p2p/stun/stun.cc#L57-L68) | `trigger()` | 先保存成功消息或协议错误，再通知等待者 |
| [接收错误回调入口](../../p2p/stun/stun.cc#L72-L74) | `triggered()` | 已有响应时直接返回，保留先到的结果 |
| [接收错误回调结束](../../p2p/stun/stun.cc#L75) | `trigger()` | 接收失败也要结束等待，`reply` 保持默认值 |
| [发送成功后](../../p2p/stun/stun.cc#L85-L87) | `triggered()` | 检查提前到达的响应或接收错误，已有结果就跳过等待 |
| [组合等待结束后](../../p2p/stun/stun.cc#L93-L95) | `triggered()` | 已触发就返回结果，否则进入下一轮或最终超时 |

事件触发只表示**接收侧已有最终结果**。判断是否拿到映射还需要检查 `reply.message`。参数非法、发送失败和三轮等待耗尽都能直接结束 `Bind`，这些退出路径本身不会触发 `ready`。

### 5.3 先订阅，后发送

[响应处理器](../../p2p/stun/stun.cc#L38-L76) 在第一次发送前以优先级 100 注册。若对端很快回复，等待发送完成的协程也已有接收入口。普通优先级 0 的业务通道稍后才有机会处理这个包。

```cpp
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       ChangeRequest change,
                       Address expected,
                       int ms) {
  // ... 构造请求、报文和共享状态
  // 先注册再提交发送，避免快速回包到达时还没有处理器。
  // 必须保留返回的句柄，Socket 只弱引用回调。协程退出时句柄随之释放。
  auto subscription = io->RegisterPacketHandler(
      // 优先级 100 先于普通通道的 0。同级处理器按注册顺序尝试认领报文。
      100,
      // 复制本次事务的两个地址和 ID。result 按值复制共享指针，仍指向同一份状态。
      [result, target, expected, id = req.id](auto& d) {
        // 完成后不再改写结果。先排除无关来源，避免为其他业务流量执行解码。
        // 这里暂时保留 target，因为服务端可能从原地址返回 420 或 500。
        if (result->ready.triggered() ||
            (d.peer != expected && d.peer != target)) {
          return false;
        }
        // d.payload 仅在同步回调期间有效。就地解码，后面只保存解码得到的值。
        auto m = Decode(d.payload);
        // 同一来源也可能对应另一笔并发请求。返回 false 让后面的订阅继续匹配。
        if (!m || m->id != id) {
          return false;
        }
        // 到这里来源和 ID 都已匹配。错误响应可以由原目标或预期换源地址发出。
        if (m->type == MessageType::BindingError) {
          // 只保留错误详情，message 仍为空，timeout 仍为 false。
          result->reply.error = std::move(m->error);
        } else {
          // 成功响应必须来自 expected。若原地址没有按要求换源，不能算检测成功。
          // 有 origin 时还要核对通告地址。Decode 已保证成功响应含 mapped，
          // 这里再检查其地址族是否与 expected 一致。
          if (m->type != MessageType::BindingSuccess || d.peer != expected ||
              (m->origin && m->origin != expected) ||
              m->mapped->host().family() != expected.host().family()) {
            return false;
          }
          // 移动解码结果并记下本地收包地址。共享 Socket 已过滤缺少该元数据的报文。
          result->reply = {std::move(m), *d.info.local_address};
        }
        // 先保存结果，再触发事件唤醒协程。这样等待者恢复时能看到完整结果。
        result->ready.trigger();
        // 当前报文已被认领，分发器可以停止遍历其余订阅。
        return true;
      },
      // 第二个回调处理整个 Socket 的接收错误。错误没有事务 ID，可能影响多笔请求。
      [result](auto) {
        // 如果之前已有匹配响应，保留它，避免后到的接收错误覆盖结果。
        if (result->ready.triggered()) {
          return;
        }
        // 没有可交给上层的协议响应。保留默认 Reply，唤醒协程，停止后续重传。
        result->ready.trigger();
      });
  // ... 发送和等待期间保留 subscription
}
```

[RegisterPacketHandler](../../p2p/core/shared_udp_socket.cc#L124-L152) 将处理器插到相同优先级的已有订阅之后。返回的 `subscription` 持有回调，Socket 的登记表只保存弱引用。若忽略返回值，临时句柄在该语句结束时就会释放，协程即使继续发送也无法靠这个订阅接收响应。

回调按值捕获 `target`、`expected` 和 `id = req.id`，每个事务因此有独立的匹配条件。`result` 按值捕获的是同一个共享指针，协程与两个回调看到同一份状态。数据回调按以下顺序筛选。

1. 先检查 `ready.triggered()` 和实际来源，排除已经结束的事务及无关流量。
2. 解码完整报文，再比对 12 字节事务 ID。同一服务器可以同时处理多个请求，仅凭来源不足以区分它们。
3. 对错误响应取出 `m->error`。对成功响应进一步核对实际来源、可选的 `origin` 和映射地址族。第 4 节的解码收尾检查已保证成功时 `mapped` 有值。
4. 先写结果，再调用 `ready.trigger()`。这样即使等待者马上恢复，也能读到已确定的结果。

以 `target = A:p`、`expected = B:q` 为例。

| 收到的包 | 当前订阅的动作 | 原因 |
|---|---|---|
| A:p 返回成功响应，ID 正确 | 返回 `false` | 成功只接受 B:q |
| A:p 或 B:q 返回合法错误响应，ID 正确 | 保存 `error` 并返回 `true` | 原目标可以报告无法换源 |
| A:q 发来错误响应 | 解码前返回 `false` | 本例只允许 A:p 或 B:q |
| B:q 回复，ID 属于另一笔事务 | 返回 `false` | 让同一 Socket 上的其他订阅继续匹配 |
| B:q 回复，ID 正确，但 `origin` 写成 A:p | 返回 `false` | 声明的回复来源与实际来源不一致 |
| B:q 回复，映射地址族与期望来源不同 | 返回 `false` | 当前实现要求两者地址族一致 |
| B:q 回复，ID 正确，未携带 `origin`，其余均合法 | 写入结果并返回 `true` | `origin` 是可选属性，存在时才比较 |

`false` 让分发器继续尝试其他消费者，并不会立即结束这笔事务。`true` 表示当前包已被认领。先写入 `reply` 再触发事件，确保恢复执行的协程能看到完整结果。

**接收缓冲区的有效期止于同步回调。** `Decode` 当场读取借用的 `d.payload`，把 ID、地址、标志以及可选的字符串和属性列表存入独立的值对象。回调没有将原始 Payload 复制到新的字节向量，也没有把指向接收缓冲区的视图交给恢复后的协程。本地地址来自实际收包元数据，不能用通配绑定地址代替。

### 5.4 两笔并发事务如何处理乱序、重复和接收错误

[DispatchPackets](../../p2p/core/shared_udp_socket.cc#L190-L239) 在分发前跳过数据截断、控制信息截断或缺少本地地址的报文。这解释了成功分支为何能直接解引用 `d.info.local_address`。每份报文按优先级和注册顺序分发，第一个返回 `true` 的处理器结束**当前报文**的分发，同一批次的下一份报文仍从头匹配。

假设事务 X 和 Y 在同一 Socket 上先后注册，目标和期望来源均相同，只有 ID 不同。[Reordered 测试](../../tests/m2.cc#L496-L533) 对应的到达顺序可以这样理解。

| 到达顺序 | 事务 X | 事务 Y | 结果 |
|---|---|---|---|
| Y 的响应 | ID 不匹配，返回 `false` | ID 匹配，写结果并返回 `true` | Y 完成，X 继续等待 |
| Y 的重复响应 | ID 仍不匹配 | 订阅已释放，或 `ready` 已触发 | 重复响应不能完成 X |
| X 的响应 | 写结果并返回 `true` | 无需再检查 | X 完成 |

同源并发还有一个成本。`Decode` 在 ID 比较之前执行，所以同一份报文可能被多个订阅分别解码。原始 UDP 数据无需深拷贝，但解析字符串和属性列表仍可能分配内存。

[DispatchError](../../p2p/core/shared_udp_socket.cc#L279-L302) 的处理不同。Socket 接收错误没有可匹配的事务 ID，它会通知仍有效且提供了错误回调的订阅。等待中的 X、Y 都可能因此结束。已触发 `ready` 的事务保留原结果，其余事务返回空 `Reply`，不会被标记成超时。

### 5.5 为什么发送完成后和等待结束后都要检查 `ready.triggered()`

[重试循环](../../p2p/stun/stun.cc#L79-L99) 把本地发送结果和远端响应分开处理。

```cpp
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       ChangeRequest change,
                       Address expected,
                       int ms) {
  // ... 构造请求并注册处理器
  // i = 0 是初发，1 和 2 是重传。三次共用同一个包、事务 ID 和订阅。
  for (int i = 0; i < 3; i++) {
    // 这里只等待本地发送完成。协程挂起期间，已注册的回调仍能收到响应。
    auto sent = co_await io->async_send(packet);
    // 先判断发送状态。若本地发送失败，立即返回空结果，不消耗剩余响应窗口。
    if (!sent.status.ok()) {
      co_return Reply{};
    }
    // 第一次检查处理早到的响应或接收错误，避免已经完成的事务再进入等待。
    if (result->ready.triggered()) {
      co_return result->reply;
    }
    // 从本次发送成功后开始计时。ready 由响应或接收错误触发。
    // ms 左移 i 位，默认依次等待 300、600、1200 毫秒。
    co_await coro::anyOf(
        result->ready.get(), // 等待1
        io->executor().WaitFor(base::TimeDelta::FromMilliseconds(ms << i)) // 等待2
    );
    // 即使计时器也已到期，只要接收侧已写入结果，就返回它。
    // 若事件仍未触发，才继续下一轮或在最后一轮后返回超时。
    if (result->ready.triggered()) {
      co_return result->reply;
    }
  }
  // 只有三次发送都成功且三个窗口均未得到结果，才把 Reply 的第三个字段 timeout 置为 true。
  co_return Reply{{}, {}, true};
}
```

[SharedUdpSocket::async_send](../../p2p/core/shared_udp_socket.h#L86-L88) 返回底层发送操作。`co_await` 等待的是本次本地发送完成，远端响应则由已经注册的回调接收。以下两种先后顺序都会出现。

```mermaid
sequenceDiagram
    participant B as Bind 协程
    participant S as 共享 Socket
    participant R as 接收回调与 Result
    B->>S: 注册处理器，再提交 async_send
    alt 响应回调先执行
        S->>R: 匹配到响应，保存 reply
        R->>R: 触发 ready
        S-->>B: 发送完成且状态成功
        B->>B: 第一次检查事件状态，直接返回
    else 发送完成先执行
        S-->>B: 发送完成且状态成功
        B->>B: 事件尚未触发，等待 ready 或计时器
        alt 收到匹配响应
            S->>R: 保存 reply
            R-->>B: 触发 ready
            B->>B: 第二次检查事件状态，返回结果
        else 计时器先到且 事件仍未触发
            B->>B: 进入下一轮或返回超时
        end
    end
```

#### 5.5.1 anyOf 同时在等什么

项目在 `base/coroutine/coroutine.h` 中引入 Corral 的 `anyOf` 和 `Event`。把 [第 90～92 行](../../p2p/stun/stun.cc#L90-L92) 从内向外读，可以分成三步。

1. `result->ready.get()` 从本次事务的事件取得一个可等待对象。调用 `get()` 本身不会挂起协程，也不会读取 UDP 数据。
2. `io->executor().WaitFor(...)` 提供本轮的定时等待。第一轮默认 300 ms。它从发送完成后开始，等待期间执行器仍可分发 UDP 报文。
3. `co_await coro::anyOf(...)` 让当前 `Bind` 同时等待两项操作。其中一项完成，Corral 就请求取消其余等待，等各分支结束后再返回。两个分支也可能几乎同时完成。这里没有解包返回值，[第 93 行](../../p2p/stun/stun.cc#L93) 直接查看恢复时的 `ready.triggered()`。

例如发送成功 50 ms 后收到匹配响应，事件分支就能完成，通常无需等满 300 ms。若 300 ms 内没有结果，定时器完成，取消的是**本轮对事件的等待**。注册在 Socket 上的 `subscription` 仍然有效，因此下一轮可以继续使用同一个事件和事务 ID。

#### 5.5.2 trigger 唤醒的是哪一次 Bind

假设上层协程正在 `co_await Bind(...)`。每次调用都单独创建一个 `Result`，回调捕获的 `result` 和本次协程帧中的 `result` 指向同一个对象。关联两者的是这份对象中的 `ready`，即使两个事务共用同一个 Socket，也各有自己的事件。

| 触发时机 | 此时谁在等待 | 接下来发生什么 |
|---|---|---|
| `Bind` 已挂起在第 90 行 | `anyOf` 的事件分支在等该 `ready` | `trigger()` 唤醒事件分支。组合等待结束后，这笔 `Bind` 从第 93 行继续执行 |
| `Bind` 还挂起在第 80 行 | 协程在等 `async_send`，尚未等待事件 | `trigger()` 记下已触发状态。发送成功后第 85 行发现 `ready` 已触发，直接返回 |
| 另一笔 `Bind` 在同一个 Socket 上等待 | 它等的是另一个 `Result::ready` | 本次触发不会唤醒它。若发生整个 Socket 的接收错误，各自的错误回调会分别触发自己的事件 |

上层调用者等的是 `Bind` 的返回值。只有当 `Bind` 执行 `co_return` 完成后，上层才会拿到 `Reply`。事件不会直接把结果传给上层，也不能提前结束仍在进行的 `async_send`。如果发送报告失败，[第 81 行](../../p2p/stun/stun.cc#L80-L87) 会先返回空结果。

#### 5.5.3 先触发后等待会丢通知吗

不会。下面摘自项目依赖的 `corral/Event.h`，省略了与本例无关的成员。注意 `trigger()` 先记录状态，再唤醒等待者。

```cpp
// corral::Event 的成员函数
void trigger() {
  triggered_ = true;  // 即使当前没有等待者，也会保存已经发生的事实。
  unparkAll();        // 唤醒等待这个 Event 的所有任务。
}

bool triggered() const noexcept {
  return triggered_;  // 查询当前状态，不会清除它。
}

// corral::Event::Awaiter 的成员函数
bool await_ready() const noexcept {
  // 若事件已触发，这个等待分支可以直接完成，无需再次挂起。
  return this->object().triggered();
}
```

这个事件一旦触发就保持就绪，不能重置。第 85 行的检查让协程直接跳过已经没有必要的组合等待。即便先触发后调用 `get()`，事件本身也会保留通知。

一次计时器到期只结束本轮等待，事件仍未触发。下一次重传可以继续等待它。若收到有效响应或接收错误，事件会保持就绪，后续回调通过 `triggered()` 跳过已经完成的事务。新事务创建新的 `Result`，不会继承前一笔的触发状态。

### 5.6 重传时哪些对象保持不变

| 发送序号 | 等待表达式 | 默认响应窗口 | 累计响应等待上限 |
|---|---|---:|---:|
| 1 | `ms << 0` | 300 ms | 300 ms |
| 2 | `ms << 1` | 600 ms | 900 ms |
| 3 | `ms << 2` | 1200 ms | 2100 ms |

这里共有 **一次初发和最多两次重传**。每个窗口从对应的发送完成后才开始计时，2100 ms 不含排队、发送和调度开销。发送状态失败会直接返回空结果，避免把本地发送失败当作换源无响应。

例如忽略发送耗时，第一次发送在 0 ms 完成，300 ms 时没有回复，第二次发送随即完成。若在 340 ms 收到第一次发送的迟到回复，ID 和来源仍能匹配，事务当场结束。客户端无法从相同 ID 区分这是哪一次发送的回复，也无需等到 900 ms。相反，不匹配的包只让回调返回 `false`，不会重置当前窗口。

局部 `subscription` 贯穿整段循环。协程退出时释放句柄，旧事务不再参与后续分发。若每次重传时重新注册并更换 ID，上一轮迟到的回复就无法完成这笔事务。

### 5.7 从返回值反查退出路径

| 退出条件 | `message` | `error` | `timeout` | 是否继续发送 |
|---|---|---|---|---|
| 入口参数或随机数生成失败 | 空 | 空 | `false` | 从未发送 |
| 本地发送失败，或接收错误先完成事务 | 空 | 空 | `false` | 否 |
| 匹配到成功响应且发送成功 | 有值 | 空 | `false` | 否 |
| 匹配到协议错误且发送成功 | 空 | 有值 | `false` | 否 |
| 三次发送成功，三个响应窗口均耗尽 | 空 | 空 | `true` | 否 |

只有最后一行能说明等待预算用完。它无法区分服务端静默、网络丢包和客户端拒收。排查时先确认有没有进入接收回调，再按第 7 节检查来源、ID 和响应内容。

## 6. StunServer 如何从另一个端口回复

### 6.1 启动前检查四个地址的排列

[两个 Start 重载](../../p2p/stun/stun_server.cc#L189-L239) 共用同一条启动路径。`Start(sockets)` 将每个 Socket 包装成 `StunServerSocketConfig`，默认用绑定地址通告。`Start(configs, options)` 允许按 Socket 配置 `advertised`。所有 Socket 必须非空、绑定具体地址且属于同一执行器。已有订阅时重复启动会失败。

[Rectangle](../../p2p/stun/stun_server.cc#L21-L27) 分别检查本地和通告地址列表。两者都只允许一个或四个地址，每个通告地址须与相应的绑定地址同族。四个地址按下面的顺序排列，A、B 是不同的同族 IP，p、q 是不同的端口。

| IP 与端口 | p = 3478 | q = 3479 |
|---|---|---|
| A = `192.0.2.1` | 0 / `00`，A:p | 1 / `01`，A:q |
| B = `192.0.2.2` | 2 / `10`，B:p | 3 / `11`，B:q |

例如本机绑定 `10.0.0.10:3478`，公网固定映射为 `192.0.2.1:4478`，对应配置就用前者的 Socket 和后者的 `advertised`。服务端仍通过本地 Socket 发送。若实际公网来源与通告不一致，客户端的成功响应匹配会失败。

### 6.2 请求如何通过共享 Socket 和限流检查

[Handle 的入口](../../p2p/stun/stun_server.cc#L100-L125) 先检查至少 20 字节、Binding 请求类型和 Cookie。不匹配时返回 `false`，其他订阅仍有机会处理。通过初筛后才递增 `received_requests`，依次检查请求大小、来源地址和限流，最后调用 `DecodeRequest`。因此这项计数包含后续被拒绝的请求。

[Allow](../../p2p/stun/stun_server.cc#L39-L67) 在所有 Socket 之间共享固定的一秒窗口。先查全局额度，再查来源 IP。单 IP 限流启用时每个窗口最多记录 4096 个来源，达到上限后拒绝新来源。解析排在限流后，已准入但解析失败的包也会消耗额度。

| 配置 | C++ 库默认值 | 独立程序默认值 |
|---|---:|---:|
| `max_requests_per_second` | 0（关闭） | 1000 |
| `max_requests_per_ip` | 0（关闭） | 50 |
| `max_request_bytes` / `max_response_bytes` | 各 1200 | 各 1200 |

[启动参数校验](../../p2p/stun/stun_server.cc#L202-L209) 限制报文上限为 20～65507 字节，服务端配置的 `software` 最多 127 字节。超长请求和被限流的请求都会被静默丢弃。

### 6.3 两个 XOR 表达式分别以什么为基准

[选取回复 Socket](../../p2p/stun/stun_server.cc#L164-L174) 的关键语句如下。

```cpp
// ServerRun 的成员函数，i 是接收请求的 Socket 下标。
bool Handle(size_t i, const base::ReceivedDatagram& d) {
  // ... 初筛、限流、解析请求并处理错误
  // 下标低位代表端口，高位代表 IP。右移一位把请求标志对齐到下标位。
  // 例如入口 2（B:p），change=2 时得到 2 ^ 1 = 3（B:q）。
  auto out = i ^ (static_cast<unsigned>(m->change) >> 1);
  reply.type = MessageType::BindingSuccess;
  // 同时返回明文和 XOR 映射，二者都来自下面的 d.peer。
  reply.include_mapped = true;
  // origin 描述实际选中的发送 Socket 对外通告的地址。
  reply.origin = configs[out].advertised;
  // 这里是服务端看到的客户端源地址，也是响应的目标地址。
  reply.mapped = d.peer;
  if (configs.size() == 4) {
    // 备用地址始终相对入口 i 翻转两位。上例得到 2 ^ 3 = 1（A:q）。
    reply.other = configs[i ^ 3].advertised;
  }
  // 先尝试发送。只有同步失败且选中了备用 Socket，才回到入口尝试报告错误。
  // 若提交成功后才异步失败，完成回调只更新统计并记录日志。
  if (!SendResponse(out, d.peer, reply) && out != i) {
    // ... 尝试通过原 Socket 发送 500
  }
  // true 表示已消费请求。响应是否成功发送要看发送完成回调。
  return true;
}
```

`i` 是收到请求的 Socket 下标。低位控制端口，高位控制 IP。把换源标志右移一位后，两个标志恰好落在这两个下标位上。以 A:p 收到请求为例，`i = 0`。

| change | 右移一位 | 回复下标 | 实际来源与 origin | other |
|---:|---:|---:|---|---|
| 0 | 0 | 0 | A:p | B:q |
| 2 | 1 | 1 | A:q | B:q |
| 4 | 2 | 2 | B:p | B:q |
| 6 | 3 | 3 | B:q | B:q |

再从 B:p 验算一次。此时 `i = 2`，只换端口得到 `2 ^ 1 = 3`，即 B:q。备用端点始终相对请求入口计算，`2 ^ 3 = 1`，即 A:q。若误用回复下标求备用端点，就会错误地得到 A:p。

### 6.4 提交成功和发送完成有何区别

[SendResponse](../../p2p/stun/stun_server.cc#L69-L98) 在同步报文回调中通过 `SendBatch` 提交响应。`Handle` 返回 `true` 仅说明请求已消费。判断是否发出，还要看下面两个阶段。

| 阶段 | 结果 | 计数与后续动作 |
|---|---|---|
| 编码和长度检查 | 编码为空或超过 `max_response_bytes` | 增加 `oversized_packets`，返回 `false` |
| 提交 | `SendBatch` 立即拒绝 | 增加 `send_failures`，返回 `false` |
| 发送完成 | 回调报告失败 | 增加 `send_failures`，不再补发错误 |
| 发送完成 | 回调报告成功 | 增加 `sent_responses`，错误响应还增加 `error_responses` |

[换源失败处理](../../p2p/stun/stun_server.cc#L174-L183) 只在 `out != i` 且 `SendResponse` 同步返回 `false` 时生效。原 Socket 会尝试发回 500，保留事务 ID 和指纹开关。若原 Socket 也无法发送，客户端仍可能超时。发送完成也不能证明对端收到了报文。

### 6.5 谁在 Stop 后保留数据

客户端通过挂起的协程帧持有请求。服务端的同步处理器很快就会返回，因此 `SendResponse` 用 `shared_ptr` 持有编码后的字节向量，并让完成回调捕获 `bytes`、统计对象和是否为错误响应的标志。接收侧借用原始报文，发送侧单独构造响应。

[Start](../../p2p/stun/stun_server.cc#L230-L238) 保存订阅句柄。处理器捕获共享的 `ServerRun`，其中的 `configs` 持有 Socket。Socket 对处理器只保存弱引用。服务对象应在所属执行器线程上销毁。

[Stop 和 stats](../../p2p/stun/stun_server.cc#L241-L247) 分别负责清空订阅和返回统计快照。停止后其他持有者仍可使用共享 Socket，未完成的发送还可能更新上一次运行的计数。重新启动会创建新的统计对象，旧回调不会把结果计入新一轮。

## 7. 如何用现有测试核对源码

在 Windows 工程根目录执行以下命令。测试使用编解码样本、网络模型与本机 UDP 回环，无需访问公网 STUN 节点。

```powershell
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build --config RelWithDebInfo --target p2p_m2
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m2$' -V
```

| 测试入口 | 输入或操作 | 建议观察 |
|---|---|---|
| [Codec](../../tests/m2.cc#L29-L109) | 指纹样本、截断包、IPv6 双映射、错误往返 | 检查 CRC、32 字节样本映射和 400、420、500 的错误字段 |
| [Reordered](../../tests/m2.cc#L496-L533) | 两笔并发请求，服务端重复、乱序回复 | 两笔事务按 ID 独立完成 |
| [Transactions](../../tests/m2.cc#L534-L578) | 首次响应改动 ID，随后测试单 Socket 换源和停止后重启 | 错误 ID 触发重传，420 返回 `error` 且 `timeout=false` |
| [超时与发送失败](../../tests/m2.cc#L601-L608) | 指定错误的成功来源，再用 IPv4 Socket 向 IPv6 地址发送 | 前者超时，后者不超时 |
| [ServerOptions](../../tests/m2.cc#L637-L727) | 通告地址、指纹、非法换源、限流、长度限制、队列拒绝和 IPv6 回环 | 区分收到 400、响应来源不符和服务端主动丢包 |
| [Rectangle](../../tests/m2.cc#L728-L784) | Windows 和 Linux 上用两个回环 IP、两个端口遍历 4 个入口和 4 个掩码 | 核对 16 种组合的来源与备用地址，检查换源失败返回 500 和非法通告配置 |

### 7.1 如何读统计行

```text
transactions=500 failed=0 retries=1
```

这是一次 Windows 回环运行的输出节选。[统计循环](../../tests/m2.cc#L609-L629) 将请求观察次数减去事务数得到 `retries`。本次有一笔额外发送，500 笔事务最终都得到了预期映射。故意篡改事务 ID 的用例在计数器清零之前执行，不能用它解释这一笔额外发送。重试数会随运行条件变化。

### 7.2 当抓包看到回复而 Bind 超时时

按下面的顺序设断点，能区分报文未到达、解码失败和事务不匹配。

1. 在 [初筛](../../p2p/stun/stun.cc#L45-L50) 比较 `d.peer` 与 `target`、`expected`。若 `ready` 已触发，后来的包不能改写结果。
2. 在 [Parse](../../p2p/stun/codec.cc#L206-L247) 核对完整长度、Cookie、消息类型、属性边界和末尾指纹。
3. 在 [响应匹配](../../p2p/stun/stun.cc#L51-L68) 核对 12 字节 ID。成功还要检查实际来源、可选的 `origin` 和映射地址族。若是错误响应，查看 `reply.error`。
4. 在 [发送和等待](../../p2p/stun/stun.cc#L79-L99) 检查 `sent.status` 和 `result->ready.triggered()`。若能同时查看服务端，结合 [请求准入](../../p2p/stun/stun_server.cc#L100-L126) 和 [发送状态](../../p2p/stun/stun_server.cc#L69-L98) 区分限流、长度超限与发送失败。

进一步阅读可按问题选择入口。共享端口如何按优先级分发见 [SharedUdpSocket 源码解析](001-shared_udp_socket_cn.md)，多次 Binding 如何形成 NAT 分类见 [UDP NAT 类型检测源码解析](003-nat_detection_cn.md)，映射与过滤的基础概念见 [STUN 地址探测与 UDP 打洞原理](000-stun_and_udp_hole_punching_cn.md)。

---

**读完自测**　这次观测得到哪个公网地址？为什么还不能据此判定 NAT 类型？

上篇 [001 共享 UDP](001-shared_udp_socket_cn.md) · [源码学习目录](README.md) · 下篇 [003 NAT 检测](003-nat_detection_cn.md)
