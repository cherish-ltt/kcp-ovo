# v0.10.0 性能优化与验证记录

本版本基于 `284ff50` 完成核心数据路径、高层事件驱动 I/O 与统一会话驱动循环的系统优化，保持全部公开 API、Trait 实现及 28 字节 KCP 线格式 100% 兼容。本地实测环境为 macOS（`aarch64-apple-darwin`）、Rust 1.99.1。

## 优化方向总览

1. **核心零开销数据路径**：消除发包路径 `current_millis()` 系统调用与每包 `Box::pin` 堆分配（就地复用固定 Future 槽 `TypedOutput` + `PollSend`）；栈上 `[u8; 28]` 直接编解码报文头；1024-bit 内联位图 `AckSet` 替代 `HashSet<u32>`；`Vec<u32>` + `ack_head` 游标替代频繁头弹出的队列；为 `KcpDeque` 增加公开 `&mut self` 脏跟踪，使 `update()`、`check()`、`flush()` 与顺序 `Push` 走 O(1) 快路径。
2. **高层 Stream / Listener 事件驱动 I/O**：新增内部 `Kcp::has_immediate_output()` 与 `flush_now()`；UDP 输入或发送命令批量处理后立即 flush；`send_udp` 与 `SessionOutput::send` 优先使用非阻塞 `try_send` / `try_send_to`，并移除 `KcpListener` 内单一全局出站转发 channel 与 `oneshot` 漏斗，消除 10ms 定时轮询空转与跨任务排队延迟，同时保持 `drain` 确认屏障与接收背压语义不变。
3. **统一会话驱动与架构精简**：客户端 `KcpStream` 与服务端会话统一复用 `run_kcp_actor` + `PacketSource`；合并删除 `diagnostics.rs`、`drain.rs`、`lifecycle.rs`、`sender.rs`、`session.rs` 5 个子模块（`src/**/*.rs` 由 20 个文件降至 17 个，生产行数由 3116 降至 2821）。

## 性能实测对比

### 1. Core 内存态基准（Criterion `kcp-transfer`）

| 场景 (`kcp_transfer_wall`) | 基线 (`main`) | v0.10.0 (`5f7607a`) | 耗时变化 | 吞吐变化 |
| --- | --- | --- | --- | --- |
| `loss_0` | `2.1962 ms` (`1.7786 GiB/s`) | `1.6886 ms` (`2.3133 GiB/s`) | `-23.52%` | `+30.76%` |
| `loss_20` | `13.293 µs` (`881.56 MiB/s`) | `9.8619 µs` (`1.1604 GiB/s`) | `-27.91%` | `+38.72%` |
| `loss_40` | `9.6841 µs` (`201.68 MiB/s`) | `8.7036 µs` (`224.41 MiB/s`) | `-9.99%` | `+11.10%` |
| `loss_60` | `1.8759 µs` (`81.340 MiB/s`) | `1.6691 µs` (`91.418 MiB/s`) | `-11.17%` | `+12.58%` |
| `loss_80` | `170.83 µs` (`182.93 KiB/s`) | `165.45 µs` (`188.87 KiB/s`) | `-3.02%` | `+3.11%` |

### 2. 真实 UDP 裸核吞吐（Criterion `kcp-throughput`）

| 场景 (`kcp_loopback_throughput`) | 基线 (`main`) | v0.10.0 (`5f7607a`) | 说明 |
| --- | --- | --- | --- |
| `single_stream_50mb_loopback` | `301.87 ms` (`165.64 MiB/s`) | `305.83 ms` (`163.49 MiB/s`) | `+1.31%` (`p=0.09`，持平) |
| `loss_1pct_10mib` | `73.787 ms` (`135.52 MiB/s`) | `72.283 ms` (`138.35 MiB/s`) | `-2.28%`（噪声区间） |

### 3. 高层 UDP Stream 并发回环（`udp_chaos`, `--release`）

| 客户端并发数 | 基线 (`main`) | v0.10.0 最终实测 | 提升倍数 |
| --- | --- | --- | --- |
| `clients=1` (131 KiB) | `0.273 MiB/s` (`p50=20.684 ms`) | `15.263 MiB/s` (`p50=0.509 ms`) | **55.9x** 吞吐 / **40.6x** 延迟（无干扰复测峰值 `53.472 MiB/s` / `p50=0.142 ms`） |
| `clients=8` (1 MiB) | `1.937 MiB/s` (`p50=24.005 ms`) | `71.151 MiB/s` (`p50=0.829 ms`) | **36.7x** 吞吐 / **29.0x** 延迟 |
| `clients=20` (2.5 MiB) | `3.577 MiB/s` (`p50=29.366 ms`) | `44.811 MiB/s` (`p50=1.695 ms`) | **12.5x** 吞吐 / **17.3x** 延迟 |

## 验证范围与覆盖率

- `cargo fmt --all -- --check` 与 `cargo clippy --workspace --all-targets --all-features -- -D warnings` 全部通过。
- `cargo test --workspace --all-features`：**405 passed、0 failed、6 ignored**（78 个单元测试 `77 pass / 1 ignore`，9 个文档测试 `4 pass / 5 ignore`，与优化前完全一致）。
- `cargo test --no-default-features --test api_contract`：**32 passed、0 failed**。
- 独立下游项目 `tests/downstream/core/` 与 `tests/downstream/stream/`（`--locked`）分别通过 **2/2**。
- `cargo llvm-cov --workspace --all-features --summary-only`：总行覆盖率 **96.16%**（3200 行中 123 行未覆盖），区域覆盖率 **95.77%**，函数覆盖率 **94.93%**（伴随 LLVM `mismatched data` 映射提示，未压制任何告警）。

## 客观边界说明

- `kcp-throughput` 基准已由 macOS 本机 UDP loopback 系统调用与 28 字节线格式/逐包确认开销主导；`kcp-transfer` 在不破坏公开所有权与协议状态机的前提下已接近单机内存带宽极限。
- 优化期间未修改任何公开 API 签名、公开字段语义、线格式常量或第三方依赖版本锁。
