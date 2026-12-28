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

    /// 是否为超时错误（如 `drain` / `drain_to` 等待超时或底层 UDP 输出超时）。
    pub fn is_timeout(&self) -> bool {
        match self {
            Self::TimedOut => true,
            Self::IoError(msg) => msg.contains("timed out"),
            _ => false,
        }
    }

    /// 是否为配置或消息尺寸校验错误。
    pub fn is_invalid_config(&self) -> bool {
        matches!(self, Self::InvalidConfig(_))
    }

    /// 是否为连接/监听器/会话已断开或停止的错误。
    pub fn is_disconnected(&self) -> bool {
        match self {
            Self::IoError(msg) => {
                msg.contains("Not connected")
                    || msg.contains("worker stopped")
                    || msg.contains("stream closed")
                    || msg.contains("listener closed")
                    || msg.contains("Listener closed")
                    || msg.contains("session unavailable")
                    || msg.contains("Connection lost")
                    || msg.contains("closed")
                    || msg.contains("disconnected")
            },
            _ => false,
        }
    }

    /// 是否为可稍后重试的瞬态错误（队列空、等待分片到达、非阻塞队满或诊断锁竞争、超时）。
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::QueueEmpty
            | Self::IncompleteData(IncompleteDataType::PayloadWaitForFrg)
            | Self::TimedOut => true,
            Self::IoError(msg) => {
                msg.contains("no available capacity")
                    || msg.contains("empty")
                    || msg.contains("would block")
                    || msg.contains("timed out")
            },
            _ => false,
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

    #[test]
    fn test_error_predicates() {
        assert!(KcpError::TimedOut.is_timeout());
        assert!(KcpError::TimedOut.is_retryable());
        assert!(KcpError::InvalidConfig("x".into()).is_invalid_config());
        assert!(KcpError::QueueEmpty.is_retryable());
        assert!(KcpError::IncompleteData(IncompleteDataType::PayloadWaitForFrg).is_retryable());
        assert!(KcpError::IoError("stream worker stopped".into()).is_disconnected());
        assert!(
            KcpError::IoError("stream try send err:no available capacity".into()).is_retryable()
        );
        assert!(!KcpError::BufferTooSmall.is_retryable());
        assert!(!KcpError::InvalidCommand(1).is_disconnected());
        assert!(!KcpError::NoAddress.is_timeout());
        assert!(!KcpError::OutputNotSet.is_invalid_config());
    }
}
