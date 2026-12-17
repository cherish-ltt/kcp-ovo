//! 时间工具模块

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// 获取当前时间戳（毫秒）
#[inline]
pub fn current_millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

static CONV_COUNTER: AtomicU32 = AtomicU32::new(0);

/// 生成唯一会话 ID
#[inline]
pub fn generate_conv() -> u32 {
    let ts = current_millis() as u32;
    ts.wrapping_add(CONV_COUNTER.fetch_add(1, Ordering::Relaxed))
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
