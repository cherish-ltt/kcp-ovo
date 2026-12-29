# v0.16.0

## 变更内容

- **公开 API 易用性与零拷贝发送升级**：
  - 根路径新增常用类型重导出（`kcp_ovo::{Kcp, KcpConfig, KcpError, KcpErrorKind, KcpResult}`，开启 `stream` feature 时额外重导出 `KcpStream`、`KcpListener`、`KcpSender`、`KcpListenerSender`、`StreamConfig`、`KcpDiagnostics`），原有模块路径保持 100% 兼容。
  - 新增拥有所有权的零拷贝发送入口：`Kcp::send_owned`、`KcpStream::send_owned` / `try_send_owned`、`KcpSender::send_owned` / `try_send_owned`、`KcpListener::send_owned_to` / `try_send_owned_to` 与 `KcpListenerSender::send_owned_to` / `try_send_owned_to`，应用持有 `Vec<u8>` 时可直接移交载荷避免额外拷贝。
  - `KcpConfig` 与 `StreamConfig` 新增链式 Builder 方法及 `max_message_size()` 查询接口；`KcpError` 新增 `is_timeout()`、`is_invalid_config()`、`is_disconnected()`、`is_retryable()` 判定辅助方法。
- **异步事件循环 Tickless 调度与高并发延迟优化**：
  - 客户端与监听器事件循环全面切换为基于 `kcp.check()` / `next_wakeup_ms()` 的 Tickless 精准定时调度，监听器引入最小堆定时队列与边沿去重唤醒（`CommandWake` / `SessionWake`），显著降低空闲唤醒与锁竞争。
  - 修复 Tickless 收包前漏同步时钟导致的 RTT 归零问题，重构 `ListenerLoop` 热路径为单次会话哈希查找与单次定时入堆，并移除 `Lifecycle` 只读预检的互斥锁争用。
- **核心协议状态机、快速重传与热路径深度优化**：
  - `AckSet` 升级为 64 位环形滑动位图消除滑窗锁死；统一 `fastlimit` 门控、修正拥塞控制 `cwnd < rmt_wnd` 增长边界与快速恢复逻辑；多段合包新增整包 `conv` 原子校验与 `conv == 0` 单次学习锁定。
  - 补齐 `fast_due` 快速重传调度闭环与同轮突发防误判死链门控；优化 `input_segment` 批量 `fastack` 处理（栈上 64 槽）、`find_snd_buf` 旧 ACK 早退、已确认队头兜底 RTO 不误降 `cwnd`、稳态消除冗余 `WINS`；实现单段零大栈帧快路径、64 槽单遍合包预解析与 `encode_into` 原地写头。
- **有界内存复用与空闲归零缩容**：
  - 引入双上限 `PayloadPool` 段载荷复用池、二阶段时间驱动空闲归零缩容、`rcv_buf` 双切片二分插入，以及受控的监听器接收缓冲池 `LISTENER_RECV_POOL`，在压低分配与稳态驻留内存的同时保证全部队列与缓存有界可控。
- **标准 C 版 KCP 线协议兼容保障**：
  - 新增 `tests/ckcp_wire_compat.rs` 字节级 Golden Vector 测试套件，锁定 24 字节小端序包头、4 个标准指令码（81–84）、`ACK.ts` 原样回显、多段合包与 32 位回绕语义。

## 注意事项

- 本版本保持与 `v0.14.0` / `v0.15.0` 完全一致的 24 字节小端序标准 C KCP 线协议与既有公开 API，无破坏性变更，可直接平滑升级。
- `StreamConfig.update_interval` 仍保留非零合法性校验以兼容既有配置，实际协议刷新周期由 `KcpConfig.interval` 结合 Tickless 精准定时驱动。
- 详细基准对比数据与测试验证记录见 [docs/perf-v0.16.0.md](../docs/perf-v0.16.0.md)。
