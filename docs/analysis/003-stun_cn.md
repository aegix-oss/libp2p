# STUN Binding 源码解析：从 UDP 报文到协程返回

客户端把请求发给 `192.0.2.1:3478`，却只接受 `192.0.2.2:3479` 的回复。服务端为什么知道该用哪个端口发包？两个客户端事务共用一个 Socket 时，谁来取走这个回复？如果收到的包能成功解码，为什么 `Bind()` 仍会超时？

本文沿一笔 Binding 事务回答这些问题。文中的 IP 和端口用于演算。除专门标出的测试样本外，报文均按本仓库的实现构造。

| 源文件 | 阅读入口 | 关注的问题 |
|---|---|---|
| [stun.h](../../p2p/stun/stun.h#L6-L81) | `Message`、`Reply`、`Bind`、`StunServer` | 哪些字段来自报文，哪些来自本地 Socket？ |
| [codec.cc](../../p2p/stun/codec.cc#L64-L201) | `Encode`、`WriteAddressAttribute`、`Decode` | 一个地址如何变成字节，又如何还原？ |
| [stun.cc](../../p2p/stun/stun.cc#L10-L184) | `Bind`、`SendResponse`、`StunServer::Start` | 谁发送、谁匹配、谁保留缓冲区，何时重试？ |

**实现范围**是 UDP 上的 Binding 请求、成功响应和换源测试。一次 `Bind()` 返回一次观测。比较多次观测、推断 EIM 或 APDF、选择检测轮次都在这一层之外。下文代码块摘录关键语句，省略部分用 `// ...` 标出。

## 1. 先跟踪一笔换源事务

假设已有一次普通 Binding 返回了可用的备用地址。令 A、B 表示服务器的两个 IP，p、q 表示两个端口。客户端希望验证未经主动联系的 B:q 能否向现有映射发回数据。

| 符号 | 示例值 | 在这笔事务中的角色 |
|---|---|---|
| L | `10.0.0.8:5000` | 客户端收到回复的实际本地端点 |
| M | `203.0.113.9:40000` | 服务端收到请求时看到的客户端地址 |
| A:p | `192.0.2.1:3478` | 请求目的地 `target` |
| B:q | `192.0.2.2:3479` | 期望的回复来源 `expected` |

```cpp
// 已解析好主地址 ap 和备用地址 bq，io 绑定在客户端。
auto reply = co_await p2p::Bind(io, ap, 6, bq);
```

```mermaid
sequenceDiagram
    participant C as 客户端 Bind
    participant U as 客户端 SharedUdpSocket
    participant A as 服务端 A:p
    participant B as 服务端 B:q
    C->>U: 注册处理器，匹配 B:q 和事务 ID
    C->>U: async_send，目标 A:p
    U->>A: Binding 请求，change=6
    A->>A: Decode，记录请求来源 M
    A->>B: 选中第 3 号 Socket，提交响应
    B-->>U: 回复到 M，携带原事务 ID
    U->>C: 校验来源和报文，保存 Message 与 L
    C->>C: 返回 Reply，释放订阅
```

图中 A:p 和 B:q 是同一个服务实例持有的两个 Socket。两者之间的箭头代表进程内选择发送 Socket。网络上只有一份请求和一份响应，图中省略了 NAT 转换与可能的重传。

### 1.1 区分配置、报文和事务结果

[stun.h 第 6～37 行](../../p2p/stun/stun.h#L6-L37) 定义了地址和报文。`StunInfo` 保存尚未解析的主机名与端口，默认端口为 3478。`Bind` 接收的是已经解析的 `Address`。STUN 的 `Id` 是 12 字节数组，与项目另有的 128 位 P2P 事务 ID 分开使用。

| 成员 | 请求 | 本例成功响应 | 从哪里取得 |
|---|---|---|---|
| `Message::id` | 新生成的 96 位 ID | 原样回显 | 报头偏移 8～19 |
| `response` | `false` | `true` | 报头中的消息类型 |
| `change` | `6` | 默认值 0 | 请求的 CHANGE-REQUEST |
| `mapped` | 空 | M | 服务端读取请求的 `d.peer` |
| `origin` | 空 | B:q | 服务端选中的发送 Socket |
| `other` | 空 | B:q | 相对于请求目的地，IP 和端口均相反的服务端地址 |
| `Reply::local` | 不上网传输 | L | 客户端接收回调的 `d.info.local_address` |

本例中 `origin` 与 `other` 恰好相同。若只换端口，`origin` 会变成 A:q，`other` 仍是 B:q。另一个容易混淆的字段是 `d.peer`。服务端收请求时它是 M，客户端收响应时它是 B:q。

### 1.2 调用方怎样读 Reply

[Reply 定义](../../p2p/stun/stun.h#L46-L65) 将成功、等待耗尽和其他失败区分开。读取 `local` 前先检查 `message`。

```cpp
auto r = co_await p2p::Bind(io, ap, 6, bq);
if (r.message) {
  // Decode 保证成功响应有 mapped。origin 和 other 仍然可选。
  const auto& mapped = *r.message->mapped;
  const auto& local = r.local;
  // ...
} else if (r.timeout) {
  // 三次发送后的响应窗口均已耗尽。
} else {
  // 参数、随机数生成或 I/O 等环节失败。
}
```

`Reply` 不携带底层 `Status`。空消息且 `timeout == false` 只能表明发生了非超时失败。排查具体原因需要查看发送状态或相关回调。

## 2. Encode 如何构造一份请求

### 2.1 先写固定报头，再回填长度

[Put 和 Get](../../p2p/stun/codec.cc#L64-L75) 以大端序写入和读取 16 位整数。例如 `Put(b, 0x2112)` 依次写入 `21 12`。解码时按字节组合，不要求输入指针按 16 位对齐。

[Encode](../../p2p/stun/codec.cc#L97-L123) 先写头，再按字段是否存在追加属性。以下偏移均以 UDP Payload 的第一个字节为 0。

```cpp
Bytes b;
Put(b, m.response ? 0x101 : 1);
Put(b, 0);                          // 为消息体长度预留两个字节
Put(b, 0x2112);
Put(b, 0xa442);
b.insert(b.end(), m.id.begin(), m.id.end());
// ... 追加属性
b[3] = std::byte(b.size() - 20);    // 消息体长度不含报头
```

| 偏移 | 字节数 | 字段 | 本例请求 |
|---|---:|---|---|
| 0～1 | 2 | 消息类型 | `00 01`，成功响应为 `01 01` |
| 2～3 | 2 | 消息体长度 | `00 08` |
| 4～7 | 4 | Magic Cookie | `21 12 A4 42` |
| 8～19 | 12 | 事务 ID | 同一笔请求、重传和响应使用相同值 |
| 20 起 | 可变 | 属性序列 | 本例只有 CHANGE-REQUEST |

**为什么只写 `b[3]`？** 当前编码器最多能追加一个 8 字节换源属性和三个各 24 字节的 IPv6 地址属性，合计 80 字节。即使按所有字段同时存在计算也放得下，长度高字节保持为零。扩展可变长度属性时需要重新检查这个假设，按完整的 16 位长度回填。

### 2.2 把 change=6 展开为 28 字节

[换源属性编码](../../p2p/stun/codec.cc#L104-L109) 依次写入属性类型、值长度、标志高 16 位和低 16 位。为了便于对照，以下使用固定 ID，实际调用由 `Bind` 生成随机 ID。

```text
偏移   十六进制字节                            含义
00     00 01 00 08                           Binding 请求，消息体 8 字节
04     21 12 A4 42                           Magic Cookie
08     B7 E7 A7 01 BC 34 D6 86 FA 87 DF AE   事务 ID
20     00 03 00 04                           属性类型 3，属性值 4 字节
24     00 00 00 06                           换 IP (4) | 换端口 (2)
```

这里有两个长度。消息体的 8 字节包含属性头，属性值的 4 字节只包含标志。普通请求的 `change == 0`，编码器直接省略该属性，报文只有 20 字节。

## 3. 地址属性如何编码和还原

[属性常量](../../p2p/stun/codec.cc#L7-L10) 和 [WriteAddressAttribute](../../p2p/stun/codec.cc#L79-L93) 共同决定地址在报文中的表示。

| 属性 | 类型值 | 目标字段 | 处理方式 |
|---|---|---|---|
| MAPPED-ADDRESS | `0x0001` | `plain`，最后按需填入 `mapped` | 只解码，明文地址 |
| XOR-MAPPED-ADDRESS | `0x0020` | `mapped` | 对端口和 IP 逐项异或 |
| RESPONSE-ORIGIN | `0x802B` | `origin` | 明文地址 |
| OTHER-ADDRESS | `0x802C` | `other` | 明文地址 |

消息类型和属性类型有各自的编号空间。例如报头中的 `0x0001` 表示 Binding 请求，属性头中的 `0x0001` 才表示 MAPPED-ADDRESS。

### 3.1 为什么掩码从 b[4] 开始

```cpp
unsigned n = a.host().IsIPv4() ? 4 : 16;
bool mask = type == kXorMappedAddress;
Put(b, type);
Put(b, n + 4);
Put(b, n == 4 ? 1 : 2);
Put(b, a.port() ^ (mask ? 0x2112 : 0));
for (unsigned i = 0; i < n; i++) {
  b.push_back(std::byte(a.host().data()[i]) ^
              (mask ? b[4 + i] : std::byte{}));
}
```

`Put(b, n == 4 ? 1 : 2)` 一次写两个字节。高字节是保留位 0，低字节是地址族 1 或 2。再加上 2 字节端口，恰好解释了长度公式中的 `+ 4`。

| 地址族 | IP 长度 | 属性值长度 | 含属性头的总长度 | XOR 地址掩码 |
|---|---:|---:|---:|---|
| IPv4 | 4 | 8 | 12 | `b[4..7]`，即 Cookie |
| IPv6 | 16 | 20 | 24 | `b[4..19]`，即 Cookie 紧接 12 字节 ID |

端口始终使用 Cookie 的高 16 位 `0x2112`。先写报头，地址编码就可以直接复用其中的字节。异或可凭报头还原，不提供保密性或身份认证。

### 3.2 手算测试中的 32 字节成功响应

以下单独使用 [Codec 测试的固定样本](../../tests/m2.cc#L26-L46)。它只含一个 IPv4 XOR-MAPPED-ADDRESS，和第 1 节的四端点服务示例分开看。

```text
01 01 00 0C 21 12 A4 42
B7 E7 A7 01 BC 34 D6 86 FA 87 DF AE
00 20 00 08 00 01 A1 47 E1 12 A6 43
```

1. `00 0C` 表示消息体 12 字节，报文总长为 20 + 12 = 32。
2. `00 20 00 08` 表示 XOR 映射属性，值长 8。`00 01` 表示 IPv4。
3. 端口还原为 `0xA147 ^ 0x2112 = 0x8055 = 32853`。
4. 地址还原为 `E1 12 A6 43 ^ 21 12 A4 42 = C0 00 02 01`，即 `192.0.2.1`。

因此 `Decode` 应得到 `192.0.2.1:32853`。测试还把解码结果重新编码并逐字节比较。若补上 IPv4 的 `origin` 和 `other`，总长度将增加 24 字节，变成 56 字节。

## 4. Decode 怎样决定接收还是丢弃

[Decode](../../p2p/stun/codec.cc#L127-L201) 接收完整的 UDP Payload。它只判断这段字节能否解释为实现支持的 Binding 消息。来源地址和事务归属由第 5 节的接收回调检查。

### 4.1 先验证报头，再推进属性游标

[报头检查](../../p2p/stun/codec.cc#L127-L135) 要求总长度至少 20 字节、按 4 字节对齐、声明长度加 20 等于实际长度、Cookie 正确，且消息类型为请求或成功响应。长度检查排在读取字段之前，短包会直接返回空值。

[属性循环](../../p2p/stun/codec.cc#L138-L146) 中有三个容易混淆的量。

```cpp
auto t = Get(b, pos), n = Get(b, pos + 2);
size_t p = pos + 4;
pos = p + ((n + 3) & ~3u);
if (pos > b.size()) {
  return {};
}
```

- 进入循环时，`pos` 指向本属性头。上一轮总按 4 字节推进，总长度也已对齐，因此只要 `pos < b.size()`，就至少还有一个完整属性头。
- `p` 指向本属性值首字节，`n` 是属性值的实际长度，不含补齐字节。
- 更新后的 `pos` 指向下一属性头。先检查补齐后的末尾仍在报文内，再读取本属性的值。

例如某个可跳过的属性从偏移 20 开始，值长 5，则 `p = 24`。值占偏移 24～28，补齐字节占 29～31，下一属性从 32 开始。若直接从 29 读取，之后每个字段都会错位。

### 4.2 属性校验与实现边界

| 位置 | 实现检查 | 失败时的结果 |
|---|---|---|
| [CHANGE-REQUEST](../../p2p/stun/codec.cc#L147-L154) | 仅请求可带、最多一次、值长 4、高 16 位为零、低 16 位只能使用掩码 `0x06` 中的位 | 整包解码失败 |
| [地址头](../../p2p/stun/codec.cc#L155-L159) | 仅响应可带。值长 8 对应 `00 01`，值长 20 对应 `00 02` | 长度、保留字节或地址族不符则失败 |
| [地址值](../../p2p/stun/codec.cc#L160-L187) | 还原 IP 和端口。拒绝同类型重复、端口 0、IPv4 或 IPv6 通配地址 | 整包解码失败 |
| [未专门处理的属性](../../p2p/stun/codec.cc#L188-L191) | 跳过类型大于等于 `0x8000` 的未知属性，也跳过 `0x0006`、`0x0008`、`0x0024`、`0x0025`、`0x0026` | 其余未知低编号属性导致失败 |
| [响应收尾](../../p2p/stun/codec.cc#L193-L200) | 优先使用 XOR 映射，缺失时以普通映射补齐 | 成功响应仍无映射则失败 |

普通映射和 XOR 映射写入不同的临时位置，因此两者可同时出现，前后顺序不影响优先级。同类属性重复则会命中 `if (out || ...)`。解码只验证备用地址自身的格式，它是否与主地址同时异 IP、异端口，还需要调用方结合目标地址检查。

**跳过某个属性只代表可以继续解析。** 例如当前代码不会验证 MESSAGE-INTEGRITY，也没有返回 STUN 错误响应的消息类型。若对端只回错误响应，`Decode` 会返回空值，客户端可能最终报告超时。仅凭超时无法断言网络上完全没有回包。

## 5. Bind 怎样在共享端口上等待自己的回复

### 5.1 创建一次事务，只编码一次

[Bind 的入口](../../p2p/stun/stun.cc#L23-L40) 按值接收 `SharedUdpSocket::Ptr`。它检查 Socket、初始等待时间 1～10000 ms、目标及期望来源的端口，并用 `FillSecureRandom` 填充事务 ID。任何一步失败都返回默认构造的 `Reply{}`。

```cpp
auto bytes = Encode(req);
base::ConstBuffer buffer = bytes;
base::Datagram packet{{&buffer, 1}, target};
auto result = std::make_shared<Result>();
```

`bytes` 拥有编码后的字节，`buffer` 引用这些字节，`packet` 再引用缓冲区描述符。三个对象都在协程帧中，贯穿所有发送和等待。客户端在循环外只编码一次，迟到的有效回复仍能匹配同一笔事务。

[内部 Result](../../p2p/stun/stun.cc#L10-L19) 与公开的 `Reply` 用途不同。`reply` 存观测值，`ready` 唤醒等待者，`failed` 标记接收错误。两个接收回调和协程共同持有这份状态，发送缓冲区则由协程自己持有。

### 5.2 先订阅，后发送

[响应处理器](../../p2p/stun/stun.cc#L41-L73) 在第一次发送前以优先级 100 注册。若对端很快回复，等待发送完成的协程也已有接收入口。普通优先级 0 的业务通道稍后才有机会处理这个包。

```cpp
if (d.peer != expected) {
  return false;
}
auto m = Decode(d.payload);
if (!m || !m->response || m->id != id ||
    (m->origin && m->origin != expected) ||
    m->mapped->host().family() != expected.host().family()) {
  return false;
}
result->reply = {m, *d.info.local_address};
result->ready.trigger();
return true;
```

按顺序检查这段代码，可以解释几种抓包现象。

| 收到的包 | 当前订阅的动作 | 原因 |
|---|---|---|
| 换源请求发给 A:p，仍由 A:p 回包 | 立即返回 `false` | 本例只接受 B:q，甚至无需解码 |
| B:q 回复，ID 属于另一笔事务 | 返回 `false` | 让同一 Socket 上的其他订阅继续匹配 |
| B:q 回复，ID 正确，但 `origin` 写成 A:p | 返回 `false` | 声明的回复来源与实际来源不一致 |
| B:q 回复，映射地址族与期望来源不同 | 返回 `false` | 当前实现要求两者地址族一致 |
| B:q 回复，ID 正确，未携带 `origin`，其余均合法 | 写入结果并返回 `true` | `origin` 是可选属性，存在时才比较 |

`false` 让分发器继续尝试其他消费者，并不会立即结束这笔事务。`true` 表示当前包已被认领。先写入 `reply` 再触发事件，确保恢复执行的协程能看到完整结果。

**接收缓冲区的有效期止于同步回调。** `Decode` 当场读取借用的 `d.payload`，把 ID、地址和标志存入独立的值对象。回调没有将原始 Payload 复制到新的字节向量，也没有把指向接收缓冲区的视图交给恢复后的协程。本地地址来自实际收包元数据，不能用通配绑定地址代替。

### 5.3 发送完成前后为什么检查两次结果

[重试循环](../../p2p/stun/stun.cc#L74-L96) 把本地发送结果和远端响应分开处理。

```cpp
for (int i = 0; i < 3; i++) {
  auto sent = co_await io->async_send(packet);
  if (!sent.status.ok()) {
    co_return Reply{};
  }
  if (result->failed || result->reply.message) {
    co_return result->reply;
  }
  co_await coro::anyOf(
      result->ready.get(),
      io->executor().WaitFor(base::TimeDelta::FromMilliseconds(ms << i)));
  if (result->failed || result->reply.message) {
    co_return result->reply;
  }
}
co_return Reply{{}, {}, true};
```

第一次检查覆盖发送尚未完成时已到达的回复或接收错误。第二次检查判断等待结束后有没有结果。事件和定时器都可能让 `anyOf` 返回，只有仍无结果、无接收错误时才进入下一次发送。

| 发送序号 | 等待表达式 | 默认响应窗口 | 累计响应等待上限 |
|---|---|---:|---:|
| 1 | `ms << 0` | 300 ms | 300 ms |
| 2 | `ms << 1` | 600 ms | 900 ms |
| 3 | `ms << 2` | 1200 ms | 2100 ms |

这里共有 **一次初发和最多两次重传**。每个窗口从对应的发送完成后才开始计时，2100 ms 不含排队、发送和调度开销。发送状态失败会直接返回空结果，避免把本地发送失败当作换源无响应。

局部 `subscription` 贯穿整段循环。协程退出时释放句柄，旧事务不再参与后续分发。若每次重传时重新注册并更换 ID，上一轮迟到的回复就无法完成这笔事务。

## 6. StunServer 如何从另一个端口回复

### 6.1 启动前检查四个地址的排列

[Start](../../p2p/stun/stun.cc#L112-L139) 只接受一个或四个 Socket。已经启动、指针为空、绑定通配地址都会被拒绝。四端点模式还要求 A 和 B 同族且不同，p 和 q 不同，中间两个位置必须与对角端点组成下表。

| IP 与端口 | p = 3478 | q = 3479 |
|---|---|---|
| A = `192.0.2.1` | 0 / `00`，A:p | 1 / `01`，A:q |
| B = `192.0.2.2` | 2 / `10`，B:p | 3 / `11`，B:q |

单端点模式能响应普通请求。若请求要求换源，[回调直接返回 true](../../p2p/stun/stun.cc#L142-L152)，消费请求但不回包。客户端不能仅凭这种静默区分服务器能力不足和 NAT 过滤。

### 6.2 两个 XOR 表达式分别以什么为基准

[选取回复 Socket](../../p2p/stun/stun.cc#L153-L176) 的关键语句如下。

```cpp
auto out = weak[i ^ (m->change >> 1)].lock();
// ...
reply.response = true;
reply.id = m->id;
reply.mapped = d.peer;
if (weak.size() == 4) {
  auto other = weak[i ^ 3].lock();
  // ... 检查 other 是否仍有效
  reply.other = other->local();
  reply.origin = out->local();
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

### 6.3 为什么服务端仍然用回调发送

[SendResponse](../../p2p/stun/stun.cc#L99-L108) 在同步的报文处理器内被调用。处理器必须返回一个布尔值，告诉分发器是否已经消费报文。

```cpp
auto bytes = std::make_shared<std::vector<std::byte>>(Encode(response));
base::ConstBuffer buffer = *bytes;
base::Datagram packet{{&buffer, 1}, to};
return io.SendBatch({&packet, 1}, [bytes](base::SendBatchResult) {});
```

这里的空回调捕获了 `bytes`，让队列借用的字节在函数返回后仍然有效。客户端可以靠挂起的协程帧保留请求，服务端则由完成回调保留响应。两条路径都通过共享 Socket 的公开发送接口提交。

[服务端调用处](../../p2p/stun/stun.cc#L177-L180) 忽略了提交状态，完成回调也没有上报发送结果。处理器返回 `true` 只表明请求已消费，不能证明响应发送成功。客户端重传时，服务端将它当作另一份请求独立处理。

[StunServer 的成员声明](../../p2p/stun/stun.h#L67-L81) 中，`sockets_` 保持各端点存活，`subscriptions_` 保持处理器有效。回调捕获弱引用数组，选中所需端点后才 `lock()`。析构时按成员声明的逆序先释放订阅，再释放 Socket 引用。服务对象应在 Socket 所属执行器线程上销毁。

## 7. 如何用现有测试核对源码

在 Windows 工程根目录执行以下命令。测试使用编解码样本、网络模型与本机 UDP 回环，无需访问公网 STUN 节点。

```powershell
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build --config RelWithDebInfo --target p2p_m2
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m2$' -V
```

| 测试入口 | 输入或操作 | 建议观察 |
|---|---|---|
| [Codec](../../tests/m2.cc#L26-L46) | 固定 32 字节响应、截断包、修改字段、IPv6 往返 | `mapped` 是否为 `192.0.2.1:32853`，重新编码是否逐字节一致 |
| [Reordered](../../tests/m2.cc#L432-L467) | 同一客户端并发发出两笔请求，服务端按 1、1、0 的下标顺序回复 | 两笔事务各自取得不同 ID 的回复，重复包不能完成另一笔事务 |
| [Transactions](../../tests/m2.cc#L469-L529) | 首次回包改动 ID 的首字节，重传时交给正常服务，再指定错误的期望来源 | 第一笔在第二次发送后成功，错误来源的请求得到 `timeout=true` |
| [发送失败分支](../../tests/m2.cc#L530-L534) | 让 IPv4 Socket 向 IPv6 回环地址发送 | `message` 为空且 `timeout=false` |
| [Rectangle](../../tests/m2.cc#L564-L596) | 用两个回环 IP 和两个端口启动四端点服务 | 仅 Linux 启用。验证普通请求和换源流程，断言 OpenInternet、EIM、EIF |

### 7.1 如何读统计行

```text
transactions=500 failed=0 retries=1
```

这是一次 Windows 回环运行的输出节选。[统计循环](../../tests/m2.cc#L535-L554) 将请求观察次数减去事务数得到 `retries`。本次有一笔额外发送，500 笔事务最终都得到了预期映射。故意篡改事务 ID 的用例在计数器清零之前执行，不能用它解释这一笔额外发送。重试数会随运行条件变化。

### 7.2 当抓包看到回复而 Bind 超时时

按下面的顺序设断点，能区分报文未到达、解码失败和事务不匹配。

1. 在 [来源检查](../../p2p/stun/stun.cc#L50) 比较 `d.peer` 和 `expected`。换源时尤其要检查端口，不能只看请求目的地。
2. 在 [Decode 入口](../../p2p/stun/codec.cc#L127) 查看完整长度、Cookie 和消息类型，再跟踪每个属性的 `pos`、`p`、`n`。
3. 在 [匹配条件](../../p2p/stun/stun.cc#L57-L61) 核对 12 字节 ID、可选的 `origin` 和映射地址族。其他事务的合法回复也会走到这里。
4. 在 [发送完成与等待分支](../../p2p/stun/stun.cc#L76-L96) 分别查看 `sent.status`、`result->failed` 和 `result->reply.message`。若服务端也由自己运行，可同时查看 [回复出口和提交状态](../../p2p/stun/stun.cc#L156-L179)。

进一步阅读可按问题选择入口。共享端口如何按优先级分发见 [SharedUdpSocket 源码解析](001-shared_udp_socket_cn.md)，多次 Binding 如何形成 NAT 分类见 [UDP NAT 类型检测源码解析](002-nat_detection_cn.md)，映射与过滤的基础概念见 [STUN 地址探测与 UDP 打洞原理](000-stun_and_udp_hole_punching_cn.md)。
