# v0.10.0

本版本围绕零开销核心数据路径、事件驱动高层流 I/O 与统一会话驱动循环开展深度性能优化，保持全部公开 API、Trait 实现及 28 字节 KCP 线格式 100% 兼容。

## 主要变化

- **事件驱动高层 UDP 传输与直发快路径**：在收到 UDP 报文与发送命令并批量消费后，若存在待输出数据/控制帧则立即执行 `flush_now()`；`KcpStream` 与 `KcpListener` 输出路径优先走非阻塞 `try_send` / `try_send_to`，并移除 `KcpListener` 单一全局出站转发通道与 `oneshot` 漏斗，消除 10ms 更新间隔空转等待与跨任务转发延迟（同时保持 `drain` 确认屏障与接收背压语义不变）。
- **KCP 核心零分配与 O(1) 状态快路径**：消除包发送路径中的重复 `current_millis()` 系统调用与每包 `Box::pin` 堆分配（改为就地复用固定 Future 槽 `TypedOutput`）；包头编解码改为栈上 `[u8; 28]` 读写；用 1024-bit 内联位图 `AckSet` 替代 `HashSet<u32>`；`acklist` 改 `Vec<u32>` + 读游标；为 `KcpDeque` 引入公开 `&mut self` 脏标记跟踪，让 `update()`、`check()`、`flush()` 与顺序 `Push` 走 O(1) 快速路径。
- **统一会话驱动架构与代码收敛**：将客户端与服务端会话任务统一收敛为共享 `run_kcp_actor` + `PacketSource`，合并移除 5 个冗余内部子模块，源码文件从 20 个精简至 17 个，生产行数从 3116 降至 2821。

## 性能结果

同机环境实测（`aarch64-apple-darwin`、Rust 1.99.1）：

- **高层 UDP Stream 双向并发回环**（`udp_chaos::sustained_loopback_load_is_byte_exact --release`）：
  - `clients=1`：吞吐由 `0.273 MiB/s` 提升至 `15.263 MiB/s`（**55.9x**，无干扰复测峰值达 `53.472 MiB/s` / **~195.8x**），`p50` RTT 由 `20.684 ms` 降至 `0.509 ms`（峰值 `0.142 ms` / **~145.6x**）。
  - `clients=8`：吞吐由 `1.937 MiB/s` 提升至 `71.151 MiB/s`（**36.7x**），`p50` RTT 由 `24.005 ms` 降至 `0.829 ms`。
  - `clients=20`：吞吐由 `3.577 MiB/s` 提升至 `44.811 MiB/s`（**12.5x**），`p50` RTT 由 `29.366 ms` 降至 `1.695 ms`。
- **Core 内存态吞吐与丢包重传基准**（Criterion `kcp_transfer_wall`）：
  - `loss_0`：`2.1962 ms` → **`1.6886 ms`**（**-23.52%** 耗时，**`2.3133 GiB/s`**）；`loss_20`：`13.293 µs` → **`9.8619 µs`**（**-27.91%**，**`1.1604 GiB/s`**）；`loss_40` **-9.99%**；`loss_60` **-11.17%**；`loss_80` **-3.02%**。
- **真实 UDP 裸核吞吐**（Criterion `kcp_loopback_throughput`）：单流 `50 MiB` 无损与 `1%` 丢包 `10 MiB` 维持 `138–163 MiB/s`，主要受本机内核回环 syscall 上限支配。

完整优化轮次、验证数据及客观局限见 [v0.10.0 性能优化与验证记录](https://github.com/cherish-ltt/kcp-ovo/blob/v0.10.0/docs/perf-v0.10.0.md)。

## 升级注意

- Cargo 依赖更新为 `kcp-ovo = "0.10.0"`；Rust 最低版本仍为 `1.99.1`，外部依赖与公开 API 零破坏性变更，与对端线格式完全互通。
- 更多高层接口语义与历史迁移指引见 [API 指南](https://github.com/cherish-ltt/kcp-ovo/blob/v0.10.0/docs/api-guide.md)。
