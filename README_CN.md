# libp2p

C++20 NAT 穿透库，使用第三方 [aegix-oss/base](https://github.com/aegix-oss/base)。
M1 已落地基础库接入、安全随机源、网络监控和 P2P ID。
[M2 使用与验收](docs/m2_implementation.md) 包含共享 UDP 通道、STUN 服务、NAT 检测与压测。Agent 和打洞流程属于 P6。

## 构建与验证

```powershell
cmake -S . -B build/m1-v3 -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON -DBASE_BUILD_EXAMPLES=ON
cmake --build build/m1-v3 --config Debug --parallel 2
ctest --test-dir build/m1-v3 -C Debug --output-on-failure
```

首次配置时，CMake FetchContent 通过 Git 将 base 下载到 `<构建目录>/_deps/base`，无需在工程根目录克隆 base。
版本在 [cmake/base.cmake](cmake/base.cmake) 中固定为 `8ecc05b00b697518af5296647bd56b1672217c4e`。
P2P 要求 `BASE_ENABLE_COROUTINES=ON`，base 会自动获取 corral 的 `e9ece78359266efa79fb83a4947cf648f4779fb8` 版本。

离线构建时可同时指定两份匹配的本地源码。上游通过 `base/...` 引用头文件，源码目录名需为 `base`。

```powershell
cmake -S . -B build/offline -DFETCHCONTENT_SOURCE_DIR_BASE=E:/path/to/base -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=E:/path/to/corral
```

基础库可独立关闭协程：
`cmake -S E:/path/to/base -B build/base-no-coro -DBASE_ENABLE_COROUTINES=OFF -DBASE_BUILD_TESTS=ON`。
缺少 std::format 的工具链使用 BASE_USE_FMT=ON，并提供已安装的 fmt。

## 源码接入

在父工程中引入 libp2p。若已有启用协程的 `base::base` 或 `base` 目标，libp2p 会直接复用。否则由 `cmake/base.cmake` 通过 FetchContent 获取固定版本。

```cmake
add_subdirectory(libp2p)
target_link_libraries(my_app PRIVATE
  P2P::core
)
```

NAT 检测可直接链接 `P2P::nat`。`p2p.h` 汇总公开类型。

## 运行与数据寿命

- Executor::Start() 使用工作线程，Run(callback) 使用当前线程；启动后才提交 Post/Invoke/Spawn。
- 协程使用 base::coro，清理使用结构化 finally。先停止生产者，排空 Socket、DNS 和监控，再 Stop/Join。
- Socket 配置直接使用 base::SocketOptions。接收回调内同步借用，跨回调保存时由实际保留方复制；发送方保活 payload 到最终完成。
- FillSecureRandom 使用系统安全随机源，失败上报，不回退可预测 PRNG。
- NetworkMonitor 初次交付拥有型快照，随后定时采样变化，默认两秒。快照包含接口、地址、可读取的路由及覆盖标记；采样之间的短暂变化可能被合并或遗漏，不承担连通性/NAT 检测。
- 使用 `p2p::NetworkId{snapshot.generation}` 标记当前网络代次。代次只在同一个 `base::NetworkMonitor` 实例内比较。零值禁用 NAT 缓存复用，更换监控器时需重置缓存。

参考：[M1 接入示例](examples/m1_network.cc)、[base 中文接口](https://github.com/aegix-oss/base/blob/8ecc05b00b697518af5296647bd56b1672217c4e/README.zh-CN.md)、
[通用扩展](docs/m1_extensions.md)、[M1 实现与验收](docs/m1_implementation.md)、
[设计](docs/libp2p_design.md)、[实施计划](docs/libp2p_implementation_plan.md)。
旧 Asio/Timer 报告保留为历史，平台验收以本轮实际记录为准。
