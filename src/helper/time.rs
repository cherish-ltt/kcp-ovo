//! 时间工具模块

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

static EPOCH: OnceLock<Instant> = OnceLock::new();

/// 获取进程内单调递增毫秒时间戳（非绝对日历时间，不受系统校时回拨影响）
#[inline]
pub fn current_millis() -> u64 {
    EPOCH.get_or_init(Instant::now).elapsed().as_millis() as u64
}

static CONV_COUNTER: AtomicU32 = AtomicU32::new(0);

/// 生成唯一会话 ID
#[inline]
pub fn generate_conv() -> u32 {
    let ts = current_millis() as u32;
    let id = ts.wrapping_add(CONV_COUNTER.fetch_add(1, Ordering::Relaxed).wrapping_add(1));
    if id == 0 { 1 } else { id }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_current_millis() {
        let ts1 = current_millis();
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(current_millis() > ts1);
    }

    #[test]
    fn test_generate_conv() {
        assert_ne!(generate_conv(), generate_conv());
    }
}
