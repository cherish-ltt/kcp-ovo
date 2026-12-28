//! # KCP - 快速可靠ARQ协议的Rust实现
//!
//! 纯Rust实现的KCP低延迟可靠ARQ传输协议。常用类型已直接重导出至根路径，同时保留
//! `kcp_ovo::core::kcp::Kcp` 与 `kcp_ovo::stream::*` 原路径兼容。

pub mod config;
pub mod core;
pub mod error;
pub mod helper;
pub mod queue;

#[cfg(feature = "stream")]
pub mod stream;

pub use crate::config::KcpConfig;
pub use crate::core::kcp::Kcp;
pub use crate::error::{KcpError, KcpErrorKind, KcpResult};
pub use crate::helper::KcpCmd;
pub use crate::queue::{KcpDeque, Segment};

#[cfg(feature = "stream")]
pub use crate::stream::{
    KcpDiagnostics, KcpListener, KcpListenerSender, KcpSender, KcpStream, StreamConfig,
};
