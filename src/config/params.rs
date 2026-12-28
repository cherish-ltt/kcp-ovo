//! KCP配置参数

use crate::helper::IKCP_OVERHEAD;

/// KCP配置选项
#[derive(Debug, Clone)]
pub struct KcpConfig {
    /// 最大传输单元（字节，包含 24 字节 KCP 头；高层 UDP API 要求 25..=65507）
    pub mtu: u32,
    /// 内部更新间隔（毫秒）
    pub interval: u64,
    /// 是否启用无延迟模式
    pub nodelay: bool,
    /// 快速重传阈值（0 表示禁用）
    pub fastresend: i32,
    /// 是否禁用拥塞控制
    pub nocwnd: bool,
    /// 发送窗口大小（segment 数）
    pub snd_wnd: u16,
    /// 接收窗口大小（segment 数）
    pub rcv_wnd: u16,
    /// 流模式：true 为纯字节流语义（frg=0，无分片上限），false 为消息边界模式
    pub stream_mode: bool,
}

impl Default for KcpConfig {
    fn default() -> Self {
        Self {
            mtu: 1400,
            interval: 100,
            nodelay: false,
            fastresend: 0,
            nocwnd: false,
            snd_wnd: 32,
            rcv_wnd: 128,
            stream_mode: false,
        }
    }
}

impl KcpConfig {
    /// 快速模式（低延迟）：nodelay, interval=20, fastresend=2, nocwnd
    pub fn fast_mode() -> Self {
        Self { interval: 20, nodelay: true, fastresend: 2, nocwnd: true, ..Self::default() }
    }

    /// 普通模式（默认平衡配置）
    pub fn normal_mode() -> Self {
        Self::default()
    }

    /// 快速模式并指定发送/接收窗口的段数
    ///
    /// ```
    /// use kcp_ovo::config::KcpConfig;
    ///
    /// let config = KcpConfig::fast_mode_with_wnd(512, 512);
    /// assert_eq!(config.snd_wnd, 512);
    /// assert_eq!(config.rcv_wnd, 512);
    /// assert!(config.nocwnd);
    /// ```
    pub fn fast_mode_with_wnd(snd_wnd: u16, rcv_wnd: u16) -> Self {
        Self { snd_wnd, rcv_wnd, ..Self::fast_mode() }
    }

    /// 流模式（无消息边界，无 255 分片限制）
    pub fn stream_mode() -> Self {
        Self { stream_mode: true, ..Self::fast_mode() }
    }

    /// 设置最大传输单元（字节，包含 24 字节 KCP 头）。
    #[must_use]
    pub fn with_mtu(mut self, mtu: u32) -> Self {
        self.mtu = mtu;
        self
    }

    /// 设置内部更新间隔（毫秒）。
    #[must_use]
    pub fn with_interval(mut self, interval: u64) -> Self {
        self.interval = interval;
        self
    }

    /// 设置是否启用无延迟模式。
    #[must_use]
    pub fn with_nodelay(mut self, nodelay: bool) -> Self {
        self.nodelay = nodelay;
        self
    }

    /// 设置快速重传触发次数（`0` 表示禁用）。
    #[must_use]
    pub fn with_fastresend(mut self, fastresend: i32) -> Self {
        self.fastresend = fastresend;
        self
    }

    /// 设置是否禁用拥塞控制。
    #[must_use]
    pub fn with_nocwnd(mut self, nocwnd: bool) -> Self {
        self.nocwnd = nocwnd;
        self
    }

    /// 同时设置发送窗口与接收窗口大小（段数）。
    #[must_use]
    pub fn with_wnd(mut self, snd_wnd: u16, rcv_wnd: u16) -> Self {
        self.snd_wnd = snd_wnd;
        self.rcv_wnd = rcv_wnd;
        self
    }

    /// 设置是否启用字节流模式（`true` 无 255 分片上限，`false` 保持消息边界）。
    #[must_use]
    pub fn with_stream_mode(mut self, stream_mode: bool) -> Self {
        self.stream_mode = stream_mode;
        self
    }

    /// 查询消息模式下单条消息的最大载荷字节数（`(mtu - 24) * 255`）。
    ///
    /// 当 `mtu <= 24`（无可用 MSS）或启用了 `stream_mode`（无单条消息分片上限）时返回 `None`。
    ///
    /// ```
    /// use kcp_ovo::KcpConfig;
    ///
    /// let cfg = KcpConfig::fast_mode().with_mtu(1400);
    /// assert_eq!(cfg.max_message_size(), Some((1400 - 24) * 255));
    /// assert_eq!(KcpConfig::stream_mode().max_message_size(), None);
    /// assert_eq!(KcpConfig::default().with_mtu(24).max_message_size(), None);
    /// ```
    pub fn max_message_size(&self) -> Option<usize> {
        if self.stream_mode || self.mtu <= IKCP_OVERHEAD as u32 {
            return None;
        }
        let mss = (self.mtu as usize).checked_sub(IKCP_OVERHEAD)?;
        mss.checked_mul(u8::MAX as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let c = KcpConfig::default();
        assert_eq!(c.mtu, 1400);
        assert_eq!(c.interval, 100);
        assert!(!c.nodelay && !c.nocwnd && !c.stream_mode);
        assert_eq!(c.fastresend, 0);
    }

    #[test]
    fn test_fast_mode() {
        let c = KcpConfig::fast_mode();
        assert!(c.nodelay && c.nocwnd && !c.stream_mode);
        assert_eq!(c.interval, 20);
        assert_eq!(c.fastresend, 2);
    }

    #[test]
    fn test_stream_mode() {
        let c = KcpConfig::stream_mode();
        assert!(c.stream_mode && c.nodelay && c.nocwnd);
        assert_eq!(c.interval, 20);
        assert_eq!(c.fastresend, 2);
    }

    #[test]
    fn test_fast_mode_with_wnd() {
        let c = KcpConfig::fast_mode_with_wnd(512, 512);
        assert_eq!((c.snd_wnd, c.rcv_wnd, c.interval, c.fastresend), (512, 512, 20, 2));
        assert!(c.nodelay && c.nocwnd && !c.stream_mode);
        let big = KcpConfig::fast_mode_with_wnd(1024, 2048);
        assert_eq!((big.snd_wnd, big.rcv_wnd), (1024, 2048));
    }

    #[test]
    fn test_config_clone() {
        let c1 = KcpConfig::fast_mode();
        assert_eq!(c1.clone().interval, c1.interval);
    }

    #[test]
    fn test_config_builder_and_max_message_size() {
        let c = KcpConfig::normal_mode()
            .with_mtu(1200)
            .with_interval(15)
            .with_nodelay(true)
            .with_fastresend(3)
            .with_nocwnd(true)
            .with_wnd(128, 256)
            .with_stream_mode(false);
        assert_eq!(c.mtu, 1200);
        assert_eq!(c.interval, 15);
        assert!(c.nodelay && c.nocwnd && !c.stream_mode);
        assert_eq!(c.fastresend, 3);
        assert_eq!((c.snd_wnd, c.rcv_wnd), (128, 256));
        assert_eq!(c.max_message_size(), Some((1200 - 24) * 255));
        assert_eq!(c.clone().with_stream_mode(true).max_message_size(), None);
        assert_eq!(c.with_mtu(24).max_message_size(), None);
    }
}
