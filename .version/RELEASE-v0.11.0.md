# v0.11.0

本版本围绕高层流零分配直出通道、无锁状态检查与核心代码精简展开深度优化，并修复了 4 处批处理循环末位越界丢弃边界，同时保持全部公开 API、Trait 实现及 28 字节 KCP 线格式 100% 兼容。

## 主要变化

- **高层 UDP 零分配直出刷新与无锁状态快路径**：在 `Kcp` 内通过 `FrameOutput`、`DirectSender`、`(&mut Vec<u8>, &mut S)` 与 `Kcp::flush_or_update` 为高层 `KcpStream` / `KcpListener` 提供零堆分配直出刷新通道，空载荷控制帧（`Ack`、`Wask`、`Wins`）直接发送栈上 28 字节数组，有载荷帧复用工作任务内持久 `scratch` 缓冲区；`Lifecycle` 引入 `AtomicBool` 实现无锁 `is_open()` 判定（不阻塞诊断读写互斥校验）；`SessionOutput::send` 改为懒计算超时截止、兼容 macOS 回环突发 `ENOBUFS`（`errno 55`）重试；`KcpSender::enqueue` 新增 `try_reserve()` 快路径，并在 `recv_batch` 后置立即刷新前先排空可读队列。
- **修复 4 处批处理循环末位边界丢弃缺陷**：修正 `PacketSource::Socket`、`PacketSource::Channel`、`apply_send_commands` 以及 `KcpListener` `recv_from` 批量拉取循环在第 64 轮末多执行一次 `try_recv`/`try_recv_from` 导致已出队报文或控制指令被丢弃的问题，彻底消除高并发突发场景下的尾延迟尖刺与指令静默丢失风险。
- **核心与流层代码精简收敛**：移除 `KcpDeque` 6 个冗余 `*_clean` 包装并采用受控转发宏将 `deque.rs` 生产行数从 174 缩减至 91；统一 `send_with_retry`、`Lifecycle::reserve_open`/`await_reply`、`Kcp::input` 合法 `una` 判定与 `Drop -> close()` 委托，提升增量可维护性。

## 性能结果

同机环境实测（`aarch64-apple-darwin`，Rust `1.100.1`，基线为同机重测的 `v0.10.0` / `ecc4d03`）：

- **真实 UDP 单流 50 MiB 回环**（Criterion `kcp_loopback_throughput/single_stream_50mb_loopback`）：
  - `313.12 ms`（`159.69 MiB/s`）→ **`253.93 ms`**（**`196.90 MiB/s`**），耗时 **-18.90%** / 吞吐 **+23.31%**（`p=0.01 < 0.05`，`up_pkts=38214(drop=0)`、`wire_amp=1.0204x`）。
- **高层 UDP Stream 双向并发回环**（`udp_chaos::sustained_loopback_load_is_byte_exact --release`，两次隔离稳态测量）：
  - `clients=1`：`22.223 MiB/s`（`p99=0.566 ms`）→ **`24.260–37.305 MiB/s`**（`p99=0.219–0.514 ms`）。
  - `clients=8`：`69.390 MiB/s`（`p99=1.398 ms`）→ `68.503–74.844 MiB/s`（`p99=1.071–1.656 ms`）。
  - `clients=20`：`45.508 MiB/s`（`p99=31.785 ms`）→ **`83.577–88.294 MiB/s`**（**`+83.7% ~ +94.0%`**），`p99` 降至 **`2.306–2.853 ms`**（**-91%**）。
- **Core 内存态吞吐与丢包重传基准**（Criterion `kcp_transfer_wall`）：
  - `loss_0` / `loss_20` 与基线持平（`+0.28%` / `+0.04%`，`p > 0.44`）；高丢包场景进一步提速：`loss_40` **`-1.02%`**、`loss_60` **`-2.19%`**、`loss_80` **`-4.04%`**（`p=0.00 < 0.05`）。

完整优化过程、基准对比与覆盖率验证见 [v0.11.0 性能优化与验证记录](https://github.com/cherish-ltt/kcp-ovo/blob/v0.11.0/docs/perf-v0.11.0.md)。

## 升级注意

- Cargo 依赖更新为 `kcp-ovo = "0.11.0"`；Rust 最低版本仍为 `1.99.1`，外部依赖、公开 API 签名及对端线格式零破坏性变更，可原地平滑升级。
- 更多高层接口语义与历史迁移指引见 [API 指南](https://github.com/cherish-ltt/kcp-ovo/blob/v0.11.0/docs/api-guide.md)。
