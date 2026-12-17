//! KCP错误类型定义

use std::fmt::{self, Display};

/// KCP错误类型
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KcpError {
    InvalidCommand(u32),
    BufferTooSmall,
    QueueEmpty,
    IncompleteData(IncompleteDataType),
    InvalidSequence,
    InvalidConfig(String),
    OutputNotSet,
    IoError(String),
    TimedOut,
    NoAddress,
}

impl KcpError {
    /// 获取错误类型分类
    pub fn kind(&self) -> KcpErrorKind {
        match self {
            Self::InvalidCommand(_) => KcpErrorKind::InvalidCommand,
            Self::BufferTooSmall => KcpErrorKind::BufferTooSmall,
            Self::QueueEmpty => KcpErrorKind::QueueEmpty,
            Self::IncompleteData(_) => KcpErrorKind::IncompleteData,
            Self::InvalidSequence => KcpErrorKind::InvalidSequence,
            Self::InvalidConfig(_) => KcpErrorKind::InvalidConfig,
            Self::OutputNotSet => KcpErrorKind::OutputNotSet,
            Self::IoError(_) => KcpErrorKind::IoError,
            Self::TimedOut => KcpErrorKind::TimedOut,
            Self::NoAddress => KcpErrorKind::NoAddress,
        }
    }
}

/// KCP错误类型分类
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KcpErrorKind {
    InvalidCommand,
    BufferTooSmall,
    QueueEmpty,
    IncompleteData,
    InvalidSequence,
    InvalidConfig,
    OutputNotSet,
    IoError,
    TimedOut,
    NoAddress,
}

impl Display for KcpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCommand(cmd) => write!(f, "无效的命令类型: {cmd}"),
            Self::BufferTooSmall => f.write_str("缓冲区太小"),
            Self::QueueEmpty => f.write_str("队列为空"),
            Self::IncompleteData(msg) => Display::fmt(msg, f),
            Self::InvalidSequence => f.write_str("序列号错误"),
            Self::InvalidConfig(msg) => write!(f, "无效的配置参数: {msg}"),
            Self::OutputNotSet => f.write_str("输出回调未设置"),
            Self::IoError(msg) => write!(f, "IO错误: {msg}"),
            Self::TimedOut => f.write_str("协议确认等待超时"),
            Self::NoAddress => f.write_str("addr错误"),
        }
    }
}

impl std::error::Error for KcpError {}

impl From<std::io::Error> for KcpError {
    fn from(err: std::io::Error) -> Self {
        Self::IoError(err.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncompleteDataType {
    Header,
    Payload,
    PayloadWaitForFrg,
    PayloadErr,
}

impl Display for IncompleteDataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Header => "报文头不完整",
            Self::Payload => "载体数据不完整",
            Self::PayloadWaitForFrg => "载体数据不完整,等待完整分片",
            Self::PayloadErr => "载体数据损坏",
        })
    }
}

/// KCP Result类型别名
///
/// ```ignore
/// use kcp_ovo::KcpResult;
///
/// fn do_something() -> KcpResult<()> {
///     Ok(())
/// }
/// ```
pub type KcpResult<T> = Result<T, KcpError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        assert_eq!(format!("{}", KcpError::InvalidCommand(99)), "无效的命令类型: 99");
        assert_eq!(format!("{}", KcpError::BufferTooSmall), "缓冲区太小");
        assert_eq!(
            format!("{}", KcpError::InvalidConfig("test error".to_string())),
            "无效的配置参数: test error"
        );
    }

    #[test]
    fn test_result_type() {
        let ok_result: KcpResult<()> = Ok(());
        let err_result: KcpResult<()> = Err(KcpError::QueueEmpty);
        assert!(ok_result.is_ok() && err_result.is_err());
    }
}
