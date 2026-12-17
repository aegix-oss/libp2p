# UDP STUN server guide

[中文](stun_server_cn.md)

The [STUN server](../p2p/stun/stun_server.h) answers UDP Binding requests. Use one IP and one port to discover a client's mapped address. Use two IPs and two ports to let clients compare mappings and test filtering by changing the response source. The server does not exchange peer IDs or relay application traffic.

## 1. Configure, build and test

Run the commands from the repository root. Install Git, CMake 3.24 or later, and a C++20 toolchain with coroutine and `std::format` support. The first configuration downloads [base](../cmake/base.cmake) and its dependencies. Keep `BASE_ENABLE_COROUTINES=ON`. If the standard library lacks `std::format`, install fmt with its CMake package and pass `-DBASE_USE_FMT=ON` when configuring.

`P2P_BUILD_EXAMPLES=ON` enables the server and client executables. `BUILD_TESTING=ON` enables the tests. For a server-only build, set `BUILD_TESTING=OFF`, build only `--target stun_server` and skip CTest.

### Windows PowerShell

Install Visual Studio 2022 with Desktop development with C++. For an existing build directory, keep its original generator and architecture.

```powershell
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DP2P_BUILD_EXAMPLES=ON -DBUILD_TESTING=ON
cmake --build build --config RelWithDebInfo --target stun_server nat_detect p2p_m2 --parallel 6
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m2$' --output-on-failure
.\build\examples\RelWithDebInfo\stun_server.exe --help
```

### Linux Bash

Install Ninja and a C++ toolchain that meets the requirements above.

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DP2P_BUILD_EXAMPLES=ON -DBUILD_TESTING=ON
cmake --build build --target stun_server nat_detect p2p_m2 --parallel 6
ctest --test-dir build -R '^p2p_m2$' --output-on-failure
./build/examples/stun_server --help
```

The binaries are in `build/examples/RelWithDebInfo/` on Windows or `build/examples/` with Ninja on Linux. Deploy `stun_server` and any required runtime libraries to the server host. Keep `nat_detect` on a client for verification.

## 2. Command syntax and local checks

```text
stun_server IP port [otherIP otherPort] [options]
stun_server --help
```

| Argument | Meaning |
|---|---|
| `IP` | A specific local IPv4 or IPv6 address. Hostnames, `0.0.0.0` and `::` are invalid. Omit brackets around IPv6 addresses |
| `port` | First UDP port, from 1 to 65535 |
| `otherIP` | A different local IP in the same address family |
| `otherPort` | A different UDP port in the same range |

Separate addresses and ports with spaces. Supply both optional arguments together to bind all four combinations. Place options after the positional arguments. Run `--help` alone to print usage and exit.

From the repository root, run one server command at a time. Press Ctrl+C to stop and print final counters.

```powershell
$server = ".\build\examples\RelWithDebInfo\stun_server.exe"
# IPv4
& $server 127.0.0.1 3478 --fingerprint --software=libp2p-test --stats-seconds=10
# Both loopback addresses must be available locally
& $server 127.0.0.1 3478 127.0.0.2 3479 --fingerprint
# IPv6
& $server ::1 3478
```

For IPv4, run `.\build\examples\RelWithDebInfo\nat_detect.exe 127.0.0.1:3478` in another terminal. A single socket can return a mapped address while the NAT classification remains `Unknown`. The example client resolves IPv4 targets only. The `ServerOptions` test in `p2p_m2` covers IPv6 loopback.

## 3. Deploy the server

1. **Select a mode.** Use one public IP and one port for address discovery. For mapping and filtering tests, prepare two public IPs, two UDP ports and two bindable addresses on the same host. Replace all documentation addresses below with real addresses.
2. **Configure the network.** Allow UDP from the intended clients through the cloud security group and host firewall on each service IP and port. Allow replies from each combination. Start with access restricted to test clients.
3. **Start in the foreground.** Run one command from the directory containing the executable. In Windows PowerShell, replace `./stun_server` with `.\stun_server.exe`. If the public IPs are assigned directly to the host, bind them directly.

```bash
# Single public IP
./stun_server 192.0.2.10 3478 --stats-seconds=30
# Two public IPs
./stun_server 192.0.2.10 3478 192.0.2.11 3479 --fingerprint --stats-seconds=30
```

### Cloud hosts with fixed public mappings

By default, the server reports its bound addresses in `RESPONSE-ORIGIN` and `OTHER-ADDRESS`. If the host binds private IPs, configure fixed public mappings and advertise the public addresses.

```powershell
.\stun_server.exe 10.0.0.10 3478 10.0.0.11 3479 `
  --advertise 192.0.2.10 4478 192.0.2.11 4479 `
  --fingerprint --max-rps=1000 --per-ip-rps=50 --stats-seconds=30
```

| Index | Local socket | Public address |
|---|---|---|
| 0 | 10.0.0.10:3478 | 192.0.2.10:4478 |
| 1 | 10.0.0.10:3479 | 192.0.2.10:4479 |
| 2 | 10.0.0.11:3478 | 192.0.2.11:4478 |
| 3 | 10.0.0.11:3479 | 192.0.2.11:4479 |

`--advertise` changes only the address fields in responses. Configure inbound forwarding and outbound source translation separately for each row. The server checks the local and advertised layouts but cannot verify external routing. The client rejects successful responses whose source disagrees with `RESPONSE-ORIGIN`.

### Verify the deployment

Expect one or four `Listening` lines. From an external IPv4 network, run `nat_detect 192.0.2.10:4478` for the cloud example or use `192.0.2.10:3478` for direct binding. Check that the client receives a mapped address and that `requests` and `sent` increase. With two IPs, test each of the four destinations and verify the actual reply sources. If alternate replies time out, check the second IP, both UDP ports, outbound translation, `rate_limited` and `send_failures`.

### Run continuously with systemd on Linux

From the repository root, run `sudo install -m 0755 build/examples/stun_server /usr/local/bin/stun_server`. Save the following as `/etc/systemd/system/stun-server.service`. Replace the arguments in `ExecStart` with the ones verified above. This unit uses a dynamic user and unprivileged ports.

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

Load the unit, start it now and at boot, then check status and logs.

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now stun-server
sudo systemctl status stun-server
sudo journalctl -u stun-server -n 50
```

After editing the unit, run `sudo systemctl daemon-reload` and `sudo systemctl restart stun-server`. Stop it with `sudo systemctl stop stun-server`.

## 4. Options and counters

| Option | CLI default | Meaning |
|---|---|---|
| `--advertise IP port [otherIP otherPort]` | Bound addresses | Public addresses reported to clients. Supply the same number of arguments as for binding |
| `--software=name` | Empty | Include a nonempty SOFTWARE value, up to 127 bytes |
| `--fingerprint` | Off | Always append FINGERPRINT. Requests with a valid fingerprint also receive one by default |
| `--max-rps=N` | 1000 | Requests admitted per second across all sockets. Zero disables this limit |
| `--per-ip-rps=N` | 50 | Requests admitted per source IP per second across all sockets. Zero disables this limit |
| `--max-request-bytes=N` | 1200 | Maximum request UDP payload in bytes, from 20 to 65507 |
| `--max-response-bytes=N` | 1200 | Maximum response UDP payload in the same range. A small cap can prevent replies |
| `--stats-seconds=N` | 0 | Print cumulative counters every N seconds. Zero prints only at normal shutdown |

Rate limits use fixed one-second windows. With per-IP limiting enabled, the server tracks at most 4096 sources per window and rejects new sources once full. Rate-limited and oversized requests are silently dropped. Allow for clients sharing a public IP when choosing limits.

- `requests` counts candidate Binding packets identified by type and cookie, including subsequent rejections. `binding`, `change_ip`, `change_port` and `change_both` classify accepted requests.
- `sent` includes completed success and error responses. `error_responses` counts the latter. `send_failures` includes submission and asynchronous failures.
- `malformed` includes failed validation and invalid change flags. `unsupported` counts requests requiring a 420 response. `rate_limited` and `oversized` count limit violations. Some counters overlap.

## 5. C++ integration and migration

Include [stun_server.h](../p2p/stun/stun_server.h) and link `P2P::stun`. The original `server.Start(sockets)` overload remains available. Both rate limits default to zero in the library. Set them explicitly for a public service.

```cpp
#include "p2p/stun/stun_server.h"

// io is a SharedUdpSocket::Ptr bound to a specific address on this executor.
p2p::StunServer server;
p2p::StunServerOptions options;
options.enable_fingerprint = true;
options.max_requests_per_second = 1000;
options.max_requests_per_ip = 50;
auto status = server.Start({{io, std::nullopt}}, options);
if (status.ok()) {
  // Keep the server alive while the executor handles requests.
  // ...
  server.Stop();
  auto snapshot = server.stats();
}
```

All sockets must share one executor. Starting an active server fails. `Stop()` removes subscriptions and leaves shared sockets available to other owners. Pending sends can still update the last run's counters. Restarting creates fresh counters.

`Message::type` replaces `Message::response` with `BindingRequest`, `BindingSuccess` and `BindingError`. After [Bind](../p2p/stun/stun.cc), check `Reply::message`, then `Reply::error`, then `timeout`. If none is set, check for local argument or I/O errors.

| Response | Condition |
|---|---|
| Success | Includes MAPPED-ADDRESS, XOR-MAPPED-ADDRESS and RESPONSE-ORIGIN. Four sockets also provide OTHER-ADDRESS |
| 400 | Duplicate CHANGE-REQUEST, invalid length or flags |
| 420 | CHANGE-REQUEST on a single socket or an unsupported mandatory attribute. UNKNOWN-ATTRIBUTES lists the attribute IDs |
| 500 | If an alternate response exceeds the cap or cannot be submitted, the original socket attempts a smaller error reply. Later asynchronous failures are only recorded |

Errors must match the transaction ID and come from the original or expected source. Success requires the expected source. Invalid fingerprints and incomplete packets receive no error reply. FINGERPRINT is a checksum. Authentication, MESSAGE-INTEGRITY, RESPONSE-PORT, PADDING, TCP/TLS and TURN are unsupported.

## 6. Regression coverage

In [tests/m2.cc](../tests/m2.cc), `Codec` checks a fixed CRC sample, error attributes and address round trips. `Transactions` checks unsupported source changes. `ServerOptions` covers advertised addresses, IPv6, limits and queue rejection. On Windows and Linux, `Rectangle` tests all four destinations and four change masks using 127.0.0.1 and 127.0.0.2. Run the CTest command in section 1 to repeat these checks.
