//! # KCP - 快速可靠ARQ协议的Rust实现
//!
//! 纯Rust实现的KCP低延迟可靠ARQ传输协议。底层控制块位于 `kcp_ovo::core::kcp::Kcp`。

pub mod config;
pub mod core;
pub mod error;
pub mod helper;
pub mod queue;

#[cfg(feature = "stream")]
pub mod stream;

pub use crate::config::KcpConfig;
pub use crate::error::{KcpError, KcpResult};
pub use crate::helper::KcpCmd;
pub use crate::queue::{KcpDeque, Segment};
