//! KCP数据包解析和编码工具
//!
//! 本模块提供了类型安全的数据包解析和编码功能,
//! 替代了 kcp.rs 中手动操作字节的代码

use crate::{
    error::{IncompleteDataType, KcpError, KcpResult},
    helper::{IKCP_OVERHEAD, KcpCmd},
};

/// KCP数据包头 - 28字节
///
/// 使用结构化的方式表示KCP数据包的头部信息
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KcpPacketHeader {
    /// 会话ID
    pub conv: u32,
    /// 命令类型
    pub cmd: KcpCmd,
    /// 分片编号（0表示最后一个分片）
    pub frg: u8,
    /// 窗口大小
    pub wnd: u16,
    /// 时间戳(*从u32提升到u64,原版为u32)
    pub ts: u64,
    /// 序列号
    pub sn: u32,
    /// 未确认的最小序列号
    pub una: u32,
    /// 数据长度(不包含头部)
    pub len: u32,
}

impl KcpPacketHeader {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conv: u32,
        cmd: KcpCmd,
        frg: u8,
        wnd: u16,
        ts: u64,
        sn: u32,
        una: u32,
        len: u32,
    ) -> Self {
        Self { conv, cmd, frg, wnd, ts, sn, una, len }
    }

    /// 从字节数组解析数据包头
    ///
    /// # 参数
    ///
    /// - `data`: 输入数据,至少需要28字节
    ///
    /// # 返回
    ///
    /// 返回解析后的头部和借用的剩余数据；输入仅推进头部长度。
    #[inline]
    pub fn from_bytes<'a>(data: &mut &'a [u8]) -> KcpResult<(Self, &'a [u8])> {
        let header = Self::read_slice(data)?;
        *data = &data[IKCP_OVERHEAD..];
        Ok((header, *data))
    }

    #[inline]
    pub(crate) fn read_slice(data: &[u8]) -> KcpResult<Self> {
        if data.len() < IKCP_OVERHEAD {
            return Err(KcpError::IncompleteData(IncompleteDataType::Header));
        }
        // KCP头部布局 (28字节):
        // 0-3: conv, 4: cmd, 5: frg, 6-7: wnd, 8-15: ts, 16-19: sn, 20-23: una, 24-27: len
        let b: &[u8; IKCP_OVERHEAD] = data[..IKCP_OVERHEAD].try_into().unwrap();
        Ok(Self {
            conv: u32::from_be_bytes([b[0], b[1], b[2], b[3]]),
            cmd: KcpCmd::try_from(b[4])?,
            frg: b[5],
            wnd: u16::from_be_bytes([b[6], b[7]]),
            ts: u64::from_be_bytes([b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]]),
            sn: u32::from_be_bytes([b[16], b[17], b[18], b[19]]),
            una: u32::from_be_bytes([b[20], b[21], b[22], b[23]]),
            len: u32::from_be_bytes([b[24], b[25], b[26], b[27]]),
        })
    }

    #[inline]
    pub(crate) fn encode_array(&self) -> [u8; IKCP_OVERHEAD] {
        let mut out = [0u8; IKCP_OVERHEAD];
        out[0..4].copy_from_slice(&self.conv.to_be_bytes());
        out[4] = self.cmd.into();
        out[5] = self.frg;
        out[6..8].copy_from_slice(&self.wnd.to_be_bytes());
        out[8..16].copy_from_slice(&self.ts.to_be_bytes());
        out[16..20].copy_from_slice(&self.sn.to_be_bytes());
        out[20..24].copy_from_slice(&self.una.to_be_bytes());
        out[24..28].copy_from_slice(&self.len.to_be_bytes());
        out
    }

    /// 编码头部到字节数组
    ///
    /// # 参数
    ///
    /// - 输出拥有所有权的 `Vec<u8>`
    #[inline]
    pub fn to_bytes(&self) -> KcpResult<Vec<u8>> {
        let mut buf = Vec::with_capacity(IKCP_OVERHEAD + (self.len as usize));
        buf.extend_from_slice(&self.encode_array());
        Ok(buf)
    }
}

/// 完整的KCP数据包
#[derive(Debug, Clone)]
pub struct KcpPacket {
    /// 数据头
    pub header: KcpPacketHeader,
    /// 数据载荷
    pub data: Vec<u8>,
}

impl KcpPacket {
    #[inline]
    pub fn new_without_data(header: KcpPacketHeader) -> Self {
        Self { header, data: Vec::new() }
    }

    #[inline]
    pub fn new_with_data(header: KcpPacketHeader, data: Vec<u8>) -> Self {
        Self { header, data }
    }

    /// 从字节数组解析完整数据包
    #[inline]
    pub fn from_header_and_data(header: KcpPacketHeader, data: &[u8]) -> KcpResult<Self> {
        if data.len() < header.len as usize {
            return Err(KcpError::IncompleteData(IncompleteDataType::Payload));
        }

        let len = header.len as usize;
        Ok(Self { header, data: data[..len].to_vec() })
    }

    /// 从字节数组解析完整数据包
    ///
    /// 复制声明长度的载荷取得独立所有权；输入仅推进到载荷起点。
    #[inline]
    pub fn from_bytes(data: &mut &[u8]) -> KcpResult<Self> {
        let (header, payload) = KcpPacketHeader::from_bytes(data)?;
        Self::from_header_and_data(header, payload)
    }

    /// 编码完整数据包到字节数组
    #[inline]
    pub fn to_bytes(&self) -> KcpResult<Vec<u8>> {
        // 先编码头部
        let mut buf = self.header.to_bytes()?;

        if !self.data.is_empty() {
            buf.extend_from_slice(&self.data);
        }

        Ok(buf)
    }
}

/// 数据包构建器
///
/// 提供流式API来构建KCP数据包
pub struct PacketBuilder {
    header: KcpPacketHeader,
    data: Vec<u8>,
}

impl PacketBuilder {
    /// 创建新的数据包构建器
    pub fn new(conv: u32) -> Self {
        Self {
            header: KcpPacketHeader {
                conv,
                cmd: KcpCmd::Ack,
                frg: 0,
                wnd: 0,
                ts: 0,
                sn: 0,
                una: 0,
                len: 0,
            },
            data: Vec::new(),
        }
    }

    /// 设置命令类型
    pub fn command(mut self, cmd: impl Into<KcpCmd>) -> Self {
        self.header.cmd = cmd.into();
        self
    }

    /// 设置窗口大小
    pub fn window(mut self, wnd: u16) -> Self {
        self.header.wnd = wnd;
        self
    }

    /// 设置时间戳
    pub fn timestamp(mut self, ts: u64) -> Self {
        self.header.ts = ts;
        self
    }

    /// 设置序列号
    pub fn sequence(mut self, sn: u32) -> Self {
        self.header.sn = sn;
        self
    }

    /// 设置未确认序列号
    pub fn unacknowledged(mut self, una: u32) -> Self {
        self.header.una = una;
        self
    }

    /// 设置数据载荷
    pub fn data(mut self, data: Vec<u8>) -> Self {
        self.header.len = data.len() as u32;
        self.data = data;
        self
    }

    /// 构建数据包
    pub fn build(self) -> KcpPacket {
        KcpPacket { header: self.header, data: self.data }
    }
}

#[cfg(test)]
mod tests {
    use crate::helper::KcpCmd;

    use super::*;

    #[test]
    fn test_header_roundtrip() {
        let original = KcpPacketHeader {
            conv: 0x12345678,
            cmd: KcpCmd::Push,
            frg: 0,
            wnd: 128,
            ts: 1000,
            sn: 42,
            una: 10,
            len: 100,
        };

        let buf = original.to_bytes().unwrap();
        assert_eq!(buf.len(), IKCP_OVERHEAD);
        let (parsed, data) = KcpPacketHeader::from_bytes(&mut buf.as_slice()).unwrap();
        assert_eq!(original, parsed);
        assert_eq!(0, data.len());
    }

    #[test]
    fn test_packet_with_data() {
        let packet = KcpPacket {
            header: KcpPacketHeader {
                conv: 0x11223344,
                cmd: KcpCmd::Push,
                frg: 0,
                wnd: 32,
                ts: 500,
                sn: 1,
                una: 0,
                len: 0,
            },
            data: Vec::new(),
        };

        let buf = packet.to_bytes().unwrap();
        assert_eq!(buf.len(), IKCP_OVERHEAD);

        let parsed = KcpPacket::from_bytes(&mut buf.as_slice()).unwrap();
        assert_eq!(parsed.header, packet.header);
        assert!(parsed.data.is_empty());
    }

    #[test]
    fn test_packet_builder() {
        let packet = PacketBuilder::new(0x11223344)
            .command(KcpCmd::Push)
            .window(128)
            .timestamp(1000)
            .sequence(42)
            .data(vec![1, 2, 3])
            .build();

        assert_eq!(packet.header.conv, 0x11223344);
        assert_eq!(packet.header.cmd, KcpCmd::Push);
        assert_eq!(packet.header.cmd as u8, 81);
        assert_eq!(packet.header.wnd, 128);
        assert_eq!(packet.header.ts, 1000);
        assert_eq!(packet.header.sn, 42);
        assert_eq!(packet.data, vec![1, 2, 3]);
    }

    #[test]
    fn test_incomplete_data() {
        let data = &mut &[][..]; // 不足24字节
        assert!(KcpPacketHeader::from_bytes(data).is_err());
    }
}
