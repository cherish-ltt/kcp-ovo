// KCP协议常量定义
pub const IKCP_CMD_PUSH: u32 = 81;
pub const IKCP_CMD_ACK: u32 = 82;
pub const IKCP_CMD_WASK: u32 = 83;
pub const IKCP_CMD_WINS: u32 = 84;

pub const IKCP_ASK_SEND: u32 = 1;
pub const IKCP_ASK_TELL: u32 = 2;

pub const IKCP_OVERHEAD: usize = 24;
pub const IKCP_DEADLINK: u32 = 20;
pub const IKCP_THRESH_INIT: u32 = 2;
/// 慢启动阈值初值，须大于 `IKCP_THRESH_INIT` 以避免跳过慢启动。
pub const IKCP_THRESH_INIT_WND: u32 = 64;
#[allow(dead_code)]
pub const IKCP_THRESH_MIN: u32 = 2;
pub const IKCP_FASTACK_LIMIT: i32 = 5;

pub const IKCP_RTO_NDL: u64 = 30;
pub const IKCP_RTO_MIN: u64 = 100;
pub const IKCP_RTO_DEF: u64 = 200;
pub const IKCP_RTO_MAX: u64 = 60000;

#[allow(dead_code)]
pub const IKCP_WND_SND: u32 = 32;
pub const IKCP_WND_RCV: u32 = 128;
#[allow(dead_code)]
pub const IKCP_MTU_DEF: u32 = 1400;
#[allow(dead_code)]
pub const IKCP_INTERVAL: u64 = 100;

pub const IKCP_PROBE_INIT: u64 = 5000;
pub const IKCP_PROBE_LIMIT: u64 = 120000;
