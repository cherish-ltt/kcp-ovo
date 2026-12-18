# v0.11.0 性能优化与验证记录

本版本基于 `v0.10.0`（`ecc4d03`）在隔离分支完成热路径直出优化、代码精简与批处理边界缺陷修复，保持全部公开 API、Trait 实现及 28 字节 KCP 线格式 100% 兼容。本地实测环境为 macOS（`aarch64-apple-darwin`）、Rust `1.100.1`。

## 优化方向总览

1. **核心与帧输出零中转收敛（`opt/core-hotpath` → `opt/code-distill`）**：移除 `KcpDeque` 6 个冗余 `*_clean` 包装并直接开放 `pub(crate) inner`，通过受控转发宏将 `src/queue/deque.rs` 生产行数从 `174` 缩至 `91`；在 `src/core/kcp.rs` 以 `FrameOutput` + `DirectSender` + `(&mut Vec<u8>, &mut S)` 与 `Kcp::flush_or_update` 统一回调输出与直发刷新；同步化 `Kcp::input` 合法 `una` 判定与 `move_rcv_buf_to_queue` 调用。
2. **高层 Stream / Listener 零分配直发与锁消减（`opt/stream-zero-hop`）**：客户端 `KcpStream` 与服务端会话改用 `flush_or_update` 直接写入持久 `scratch` 或栈上 `[u8; 28]` 控制帧，绕过 `OutputInvoker` 与每包 `Vec<u8>` 分配；`Lifecycle` 新增 `AtomicBool` 实现无锁 `is_open()` 判定；`SessionOutput::send` 改为懒计算超时截止并兼容 macOS 回环突发 `ENOBUFS`（`errno 55`）；`KcpSender::enqueue` 新增 `try_reserve()` 快路径，并在 `recv_batch` 后置立即刷新前先排空可读消息。
3. **批处理边界修复与代码精简（`opt/code-distill` @ `e57d233`）**：统一 `send_with_retry`、将 `reserve_open`/`await_reply` 收口到 `Lifecycle`、消去 `DrainState` 枚举并让 `Drop` 复用 `close()`；同时修复了 `PacketSource::Socket`、`PacketSource::Channel`、`apply_send_commands` 与 `KcpListener` 批量 `recv_from` 在第 64 轮末额外 `try_recv`/`try_recv_from` 导致已出队消息/报文被丢弃的边界问题。

## 性能实测对比

### 1. Core 内存态基准（Criterion `kcp-transfer`）

| 场景 (`kcp_transfer_wall`) | 基线 (`v0.10.0` @ `ecc4d03`) | v0.11.0 (`e57d233`) | 耗时变化 | 吞吐变化 |
| --- | --- | --- | --- | --- |
| `loss_0` | `1.6270 ms` (`2.4008 GiB/s`) | `1.6331 ms` (`2.3919 GiB/s`) | `+0.28%` (`p=0.44`) | `-0.28%`（持平） |
| `loss_20` | `9.7318 µs` (`1.1760 GiB/s`) | `9.7523 µs` (`1.1735 GiB/s`) | `+0.04%` (`p=0.78`) | `-0.04%`（持平） |
| `loss_40` | `8.5815 µs` (`227.60 MiB/s`) | `8.5112 µs` (`229.48 MiB/s`) | `-1.02%` (`p=0.00`) | `+1.03%` |
| `loss_60` | `1.6431 µs` (`92.865 MiB/s`) | `1.6069 µs` (`94.959 MiB/s`) | `-2.19%` (`p=0.00`) | `+2.24%` |
| `loss_80` | `164.35 µs` (`190.14 KiB/s`) | `157.30 µs` (`198.67 KiB/s`) | `-4.04%` (`p=0.00`) | `+4.21%` |

### 2. 真实 UDP 单流 50 MiB 回环（Criterion `kcp-throughput`）

| 场景 (`kcp_loopback_throughput`) | 基线 (`v0.10.0` @ `ecc4d03`) | v0.11.0 (`e57d233`) | 对比 |
| --- | --- | --- | --- |
| `single_stream_50mb_loopback` | `313.12 ms` (`159.69 MiB/s`) | **`253.93 ms`** (**`196.90 MiB/s`**) | 耗时 **`-18.90%`** / 吞吐 **`+23.31%`** (`p=0.01`, `drop=0`, `wire_amp=1.0204x`) |

### 3. 高层 UDP Stream 双向并发回环（`udp_chaos`, `--release` 两次隔离稳态测量）

| 客户端并发数 | 基线 (`v0.10.0` @ `ecc4d03`) | v0.11.0 Run 1 | v0.11.0 Run 2 | 变化 |
| --- | --- | --- | --- | --- |
| `clients=1` (131 KiB) | `22.223 MiB/s` (`p50=0.311`, `p99=0.566 ms`) | `24.260 MiB/s` (`p50=0.299`, `p99=0.514 ms`) | **`37.305 MiB/s`** (`p50=0.209`, `p99=0.219 ms`) | 吞吐 **+9.2% ~ +67.9%**，`p99` **-9.2% ~ -61.3%** |
| `clients=8` (1 MiB) | `69.390 MiB/s` (`p50=0.794`, `p99=1.398 ms`) | `68.503 MiB/s` (`p50=0.826`, `p99=1.656 ms`) | **`74.844 MiB/s`** (`p50=0.827`, `p99=1.071 ms`) | Run 2 吞吐 **+7.9%**，`p99` **-23.4%** |
| `clients=20` (2.5 MiB) | `45.508 MiB/s` (`p50=1.574`, `p99=31.785 ms`) | **`88.294 MiB/s`** (`p50=1.716`, `p99=2.306 ms`) | **`83.577 MiB/s`** (`p50=1.823`, `p99=2.853 ms`) | 吞吐 **+83.7% ~ +94.0%**，`p99` **-91%** |

### 4. 代码规模统计（`src/**/*.rs` 17 个文件，顶层 `#[cfg(test)]` 之前）

- 基线 `v0.10.0`：`2,821` 生产行（有效非空代码 `2,366` 行，含单测总计 `4,461` 行）。
- 最终 `v0.11.0`：`2,833` 生产行（有效非空代码 `2,406` 行，含单测总计 `4,473` 行），净差异 `+12` 行（`+0.4%`）；其中 `src/queue/deque.rs` `-83`、`src/stream/handle.rs` `-19`、`src/error.rs` `-8`、`src/helper/packet.rs` `-4`，由直出输出通道与批处理边界修复带来的合理新增相抵。

## 验证范围与覆盖率

- `cargo fmt --all -- --check` 与 `cargo clippy --workspace --all-targets --all-features -- -D warnings` 全部 0 警告通过。
- `cargo test --workspace --all-features` 全量单元测试（77 passed、1 ignored 手动基准项）、全部 26 个集成测试套件与 4 个文档测试全部通过（0 failures）。
- `cargo test --locked --no-default-features --test api_contract`：**32 passed、0 failed**。
- 独立下游工程 `tests/downstream/core/` 与 `tests/downstream/stream/`（`--locked`）全部通过（**2/2**）。
- `cargo llvm-cov --workspace --all-features --summary-only`：行覆盖率 **96.59%**（3200 行中 109 行未覆盖）、区域覆盖率 **96.13%**、函数覆盖率 **96.12%**（较 `v0.10.0` 分别提升 `+0.53%`、`+0.46%`、`+1.43%`）。

## 客观边界说明

- 在严格保持全部公开 API（45 个公开字段/结构体与全部公开方法签名）、28 字节 KCP 线格式与 47 项协议不变式的前提下，`v0.10.0` 已消除了核心大多数动态分配，因此内存态 `kcp-transfer` 仅在高丢包分支仍有 `-1% ~ -4%` 收益，单流 UDP 吞吐与 20 客户端突发尾延迟改善主要来自消除中间分发包装与修复批处理循环丢包边界。
- 全部 Criterion 基准与 `--release` UDP 回环压测均为隔离单命令运行实测，未与并行重负载叠加；公开 API 签名、字段语义、线格式常量及外部依赖版本约束均零变更。
