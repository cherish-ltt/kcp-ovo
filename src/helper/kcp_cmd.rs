use crate::{KcpError, KcpResult};

/// KCP协议命令类型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KcpCmd {
    /// 推送数据命令
    Push = 81,
    /// 确认命令
    Ack = 82,
    /// 窗口探测请求
    Wask = 83,
    /// 窗口大小通知
    Wins = 84,
}

impl TryFrom<u8> for KcpCmd {
    type Error = KcpError;

    #[inline]
    fn try_from(value: u8) -> KcpResult<Self> {
        match value {
            81 => Ok(Self::Push),
            82 => Ok(Self::Ack),
            83 => Ok(Self::Wask),
            84 => Ok(Self::Wins),
            _ => Err(KcpError::InvalidCommand(value as u32)),
        }
    }
}

impl From<KcpCmd> for u32 {
    #[inline]
    fn from(cmd: KcpCmd) -> Self {
        cmd as u32
    }
}

impl From<KcpCmd> for u8 {
    #[inline]
    fn from(cmd: KcpCmd) -> Self {
        cmd as u8
    }
}
