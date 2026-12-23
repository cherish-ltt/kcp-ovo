//! KCP配置参数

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
}
