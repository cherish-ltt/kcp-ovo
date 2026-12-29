# v0.16.0 性能优化与验证记录

本版本基于 `v0.15.0`（`833a8f5`）连续完成 7 个 PR（#59–#65）的核心协议修复、内存复用、Tickless 异步事件循环、热路径提速与公开 API 易用性升级，严格保持与标准 C 版 KCP（`skywind3000/kcp`）24 字节小端序线协议 100% 互通及既有公开 API 向后兼容。本地实测环境为 macOS（`aarch64-apple-darwin`）、Rust `1.101.0`。

## 核心改动总览

1. **C-KCP 线协议兼容红线与 Golden Vector 锁定（PR #59）**：固化 24 字节小端序包头与 4 指令码契约至 `AGENTS.md` §10.17，新增 `tests/ckcp_wire_compat.rs` 覆盖 24B 头布局、`ACK.ts` 原样回显、多段合包、畸形包原子拒绝与 32 位回绕。
2. **核心协议正确性与重传调度闭环（PR #60、#65）**：`AckSet` 升级为 64 位环形滑动位图；接入 `fastlimit` 与 `cwnd < rmt_wnd` 门控；补齐 `fast_due` 快速重传调度与同轮突发防死链护栏；优化栈上 64 槽批量 `fastack`、`find_snd_buf` 旧 ACK 早退、`Kcp::recv()` 对齐 `recover` 门控消除稳态多余 `WINS`、单段快路径、64 槽单遍合包预解析与 `encode_into` 原地写头。
3. **有界内存复用与空闲归零缩容（PR #61）**：引入双上限 `PayloadPool`、二阶段时间驱动空闲归零缩容、`rcv_buf` 双切片二分插入与受控 `LISTENER_RECV_POOL`。
4. **Tickless 异步事件循环与锁消减（PR #62、#64）**：客户端/监听器切换为基于 `kcp.check()` / `next_wakeup_ms()` 的精准定时调度与最小堆定时队列，边沿去重 `CommandWake` / `SessionWake`；修复收包前同步时钟（BUG-48）、合并 `ListenerLoop` 单会话哈希查找并去 `Lifecycle` 只读锁。
5. **公开 API 易用性与零拷贝发送（PR #63）**：新增 `send_owned*` / `try_send_owned*`、`KcpConfig`/`StreamConfig` Builder、`max_message_size()`、根路径常用类型重导出与 `KcpError` 判定辅助。

## 性能实测对比

### 1. 核心协议 CPU 耗时（Criterion `kcp-transfer`）

| 场景 (`kcp_transfer_wall`) | 基线 (`v0.14.0` @ `ce5adde`) | `v0.16.0` (`df642ca`) 实测 | 耗时变化 | 吞吐（`v0.16.0`） |
| --- | ---: | ---: | ---: | ---: |
| `loss_0` (4 MiB) | `4.398 ms` | **`1.803 ms`** (`[1.730, 1.874] ms`) | **`-59.0%`** | `2.167 GiB/s` |
| `loss_20` (12 KiB) | `31.836 µs` | **`27.910 µs`** (`[27.775, 28.024] µs`) | **`-12.3%`** | `419.87 MiB/s` |
| `loss_40` (2 KiB) | `16.602 µs` | **`11.632 µs`** (`[11.348, 12.179] µs`) | **`-29.9%`** | `167.91 MiB/s` |
| `loss_60` (160 B) | `24.403 µs` | **`18.210 µs`** (`[18.118, 18.336] µs`) | **`-25.4%`** | `8.379 MiB/s` |
| `loss_80` (32 B) | `2.042 ms` | **`1.804 ms`** (`[1.779, 1.845] ms`) | **`-11.7%`** | `17.323 KiB/s` |

### 2. 真实 UDP 回环吞吐与带宽放大（Criterion `kcp-throughput`）

| 场景档位 | 载荷 | 基线 (`v0.14.0` @ `ce5adde`) | `v0.16.0` (`df642ca`) 实测 | 带宽放大 (`wire_amp`) |
| --- | ---: | ---: | ---: | ---: |
| `single_stream_50mb_loopback` (`0%`) | 50 MiB | `184.72 MiB/s` | **`245.37 MiB/s`** (`203.77 ms`) | `1.0174x` |
| `loss_0.1pct_10mib` (`0.1%`) | 10 MiB | — | **`196.94 MiB/s`** (`50.78 ms`) | `1.0181x` |
| `loss_1pct_10mib` (`1%`) | 10 MiB | `92.50 MiB/s` | **`153.72 MiB/s`** (`65.06 ms`) | `1.0407x` |
| `loss_5pct_10mib` (`5%`) | 10 MiB | — | **`119.59 MiB/s`** (`83.62 ms`) | `1.1530x` |
| `loss_10pct_10mib` (`10%`) | 10 MiB | `75.36 MiB/s` | **`76.96 MiB/s`** (`129.94 ms`) | `1.2572x` |
| `loss_30pct_10mib` (`30%`) | 10 MiB | — | **`17.20 MiB/s`** (`581.26 ms`) | `2.0032x` |
| `loss_50pct_5mib` (`50%`) | 5 MiB | — | **`2.08 MiB/s`** (`2.404 s`) | `3.5005x` |

> 注：以上数据在宿主机存在并发负载（`load average ~15`）下采集。极端档 `loss_70pct_64kib`（双向 70% 随机丢包）预热首轮通过（`up_pkts=365, wire_amp=7.7035x`），但后续采样阶段在当前宿主机负载下触发 180s 单轮超时，未计入有效吞吐。

### 3. 高层 UDP Stream 双向并发回环（`udp_chaos --release`）

| 客户端并发数 | 载荷总量 | 有效吞吐 (`bidirectional_mib_s`) | RTT `p50` | RTT `p95` | RTT `p99` | 错误数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `clients=1` | 128 KiB | **`47.270 MiB/s`** | `0.150 ms` | `0.293 ms` | `0.293 ms` | `0` |
| `clients=8` | 1 MiB | **`71.530 MiB/s`** | `0.807 ms` | `1.306 ms` | `1.603 ms` | `0` |
| `clients=20` | 2.5 MiB | **`95.843 MiB/s`** | `1.539 ms` | `2.120 ms` | `2.242 ms` | `0` |

## 验证范围与覆盖率

- `cargo fmt --all -- --check` 与 `cargo clippy --workspace --all-targets --all-features -- -D warnings` 全部 0 警告通过。
- `cargo test --workspace --all-features`：全量单元测试、集成黑盒测试套件与文档测试全部通过（0 failures）。
- `cargo test --locked --no-default-features --test api_contract`：通过，验证无默认 feature 下的分配器可组合性与公开 API 契约。
- 独立下游工程 `tests/downstream/core/` 与 `tests/downstream/stream/`（`--locked`）全部通过。
- `cargo llvm-cov --workspace --all-features --summary-only`：行覆盖率 **95.60%**（5572 行中 245 行未覆盖）、区域覆盖率 **95.26%**、函数覆盖率 **95.83%**（远超 80% 门槛）。
