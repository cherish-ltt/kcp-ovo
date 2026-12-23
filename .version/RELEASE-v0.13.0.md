# v0.13.0

本版本将 KCP 线格式全面对齐原版 C 实现 `skywind3000/kcp`：**24 字节小端序报文头 + 32 位单调相对毫秒时间戳**，可与 C 版及其他标准 KCP 实现互通消息，并消除系统墙钟回拨对时钟的潜在影响。

## 主要变化

- **24 字节小端序线格式（对齐原版 C KCP）**：
  - `IKCP_OVERHEAD` 由 `28` 改为 `24`（默认 `mtu=1400` 时 `mss=1376`，最小合法 `mtu=25`）。
  - `KcpPacketHeader::ts`、`PacketBuilder::timestamp`、`Kcp::ts_recent` 由 `u64` 改为 `u32`，全部多字节字段（`conv`/`wnd`/`ts`/`sn`/`una`/`len`）由大端序改为**小端序（LSB）**，与 `skywind3000/kcp` 逐字节一致。
  - RTT 采样与 `ts_recent` 比较统一采用 32 位模差值（`timediff_u32`），跨 `u32::MAX`（约 49.71 天）回绕时依然精确，无年份溢出限制。
- **单调相对毫秒时钟**：
  - `helper::current_millis()` 由 `SystemTime::now()` 墙钟改为进程内 `OnceLock<Instant>` 单调递增毫秒计数，不受系统 NTP 校时回拨影响。

## 升级注意（破坏性变更）

- **线格式破坏性变更**：`v0.13.0` 的 24 字节小端序报文与 `v0.12.x` 及更早版本的 28 字节大端序报文**不互通**，升级时需同步升级通信双方，或直接与原版 C KCP 对接。
- **API 变更**：`KcpPacketHeader::ts`、`KcpPacketHeader::new` 的 `ts` 参数、`PacketBuilder::timestamp` 及 `Kcp::ts_recent` 类型由 `u64` 变更为 `u32`。
- Cargo 依赖更新为 `kcp-ovo = "0.13.0"`，Rust 最低版本仍为 `1.99.1`。
