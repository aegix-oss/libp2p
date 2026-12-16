# libp2p

C++20 NAT traversal library using the third-party [aegix-oss/base](https://github.com/aegix-oss/base) foundation. [M2](docs/m2_implementation.md) adds shared UDP channels, STUN Binding, NAT behavior discovery and loopback stress tests. Agent integration and hole punching belong to P6.

## Build and test

```powershell
cmake -S . -B build/m1-v3 -G "Visual Studio 17 2022" -A x64 -DBUILD_TESTING=ON -DBASE_BUILD_EXAMPLES=ON
cmake --build build/m1-v3 --config Debug --parallel 2
ctest --test-dir build/m1-v3 -C Debug --output-on-failure
```

The first configure uses Git and CMake FetchContent to download base into
`<build>/_deps/base`. [cmake/base.cmake](cmake/base.cmake) pins base to
`8ecc05b00b697518af5296647bd56b1672217c4e`. No source-tree checkout is required.
P2P requires `BASE_ENABLE_COROUTINES=ON`. The pinned base fetches corral at
`e9ece78359266efa79fb83a4947cf648f4779fb8`.

For offline builds, point both overrides at matching checkouts. The base
directory must be named `base` for upstream's `base/...` include paths.

```sh
cmake -S . -B build/offline -DFETCHCONTENT_SOURCE_DIR_BASE=/path/to/base -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=/path/to/corral
```

Standalone base supports callback-only builds with
`cmake -S /path/to/base -B build/base-no-coro -DBASE_ENABLE_COROUTINES=OFF -DBASE_BUILD_TESTS=ON`.
Use `BASE_USE_FMT=ON` and an installed fmt package when the toolchain lacks std::format.

## Source integration

Add libp2p to the parent project. It reuses an existing `base::base` or `base` target with coroutine support. If neither exists, `cmake/base.cmake` fetches the pinned revision with FetchContent.

```cmake
add_subdirectory(libp2p)
target_link_libraries(my_app PRIVATE
  P2P::core
)
```

Link `P2P::nat` for NAT detection. Include `p2p.h` for public P2P types.

## Runtime and storage

- Executor owns the event loop. `Start()` starts a worker; `Run(callback)` drives the current thread. Submit Post/Invoke/Spawn only while running.
- Coroutines use `base::coro` and structured cleanup. Stop producers, drain Socket/DNS/monitor resources, then Stop/Join the Executor.
- Socket configuration directly uses `base::SocketOptions`. Receive callbacks borrow payload until return; only the consumer needing retention copies bytes. Send payload must survive final completion.
- `base::FillSecureRandom` uses the OS secure source without a PRNG fallback.
- `base::NetworkMonitor` delivers an initial owned snapshot and polls for changes (default two seconds). It reports route-view availability; transient changes between samples can be missed. It is not a connectivity or NAT detector.
- Use `p2p::NetworkId{snapshot.generation}` within a single `base::NetworkMonitor` lifetime. Zero disables NAT cache reuse. Reset the cache when replacing the monitor.

See the [M1 example](examples/m1_network.cc), [base APIs](https://github.com/aegix-oss/base/blob/8ecc05b00b697518af5296647bd56b1672217c4e/README.md),
[extensions](docs/m1_extensions.md), [M1 results](docs/m1_implementation.md),
[design](docs/libp2p_design.md), [plan](docs/libp2p_implementation_plan.md) and
[中文说明](README_CN.md). Historical Asio benchmarks and reports do not describe this runtime.
