//! KCP数据包解析和编码工具

use crate::{
    error::{IncompleteDataType, KcpError, KcpResult},
    helper::{IKCP_OVERHEAD, KcpCmd},
};

/// KCP数据包头（24字节，小端序，与原版 C KCP 线格式完全兼容）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KcpPacketHeader {
    pub conv: u32,
    pub cmd: KcpCmd,
    pub frg: u8,
    pub wnd: u16,
    pub ts: u32,
    pub sn: u32,
    pub una: u32,
    pub len: u32,
}

impl KcpPacketHeader {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        conv: u32,
        cmd: KcpCmd,
        frg: u8,
        wnd: u16,
        ts: u32,
        sn: u32,
        una: u32,
        len: u32,
    ) -> Self {
        Self { conv, cmd, frg, wnd, ts, sn, una, len }
    }

    #[inline]
    pub fn from_bytes<'a>(data: &mut &'a [u8]) -> KcpResult<(Self, &'a [u8])> {
        let header = Self::read_slice(data)?;
        *data = &data[IKCP_OVERHEAD..];
        Ok((header, *data))
    }

    #[inline]
    pub(crate) fn read_slice(data: &[u8]) -> KcpResult<Self> {
        let b: &[u8; IKCP_OVERHEAD] = data
            .get(..IKCP_OVERHEAD)
            .ok_or(KcpError::IncompleteData(IncompleteDataType::Header))?
            .try_into()
            .unwrap();
        Ok(Self {
            conv: u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
            cmd: KcpCmd::try_from(b[4])?,
            frg: b[5],
            wnd: u16::from_le_bytes([b[6], b[7]]),
            ts: u32::from_le_bytes([b[8], b[9], b[10], b[11]]),
            sn: u32::from_le_bytes([b[12], b[13], b[14], b[15]]),
            una: u32::from_le_bytes([b[16], b[17], b[18], b[19]]),
            len: u32::from_le_bytes([b[20], b[21], b[22], b[23]]),
        })
    }

    #[inline]
    pub(crate) fn encode_array(&self) -> [u8; IKCP_OVERHEAD] {
        let mut out = [0u8; IKCP_OVERHEAD];
        out[0..4].copy_from_slice(&self.conv.to_le_bytes());
        out[4] = self.cmd.into();
        out[5] = self.frg;
        out[6..8].copy_from_slice(&self.wnd.to_le_bytes());
        out[8..12].copy_from_slice(&self.ts.to_le_bytes());
        out[12..16].copy_from_slice(&self.sn.to_le_bytes());
        out[16..20].copy_from_slice(&self.una.to_le_bytes());
        out[20..24].copy_from_slice(&self.len.to_le_bytes());
        out
    }

    #[inline]
    pub fn to_bytes(&self) -> KcpResult<Vec<u8>> {
        let mut buf = Vec::with_capacity(IKCP_OVERHEAD + (self.len as usize));
        buf.extend_from_slice(&self.encode_array());
        Ok(buf)
    }

    /// 只读校验整个 UDP 数据报是否由 1 个或多个合法且同 `conv` 的 KCP 段无缝拼接而成，并返回首段头部。
    #[inline]
    pub(crate) fn validate_datagram(mut data: &[u8]) -> KcpResult<Self> {
        let first = Self::read_slice(data)?;
        let mut cur = first;
        loop {
            let rest = &data[IKCP_OVERHEAD..];
            let declared = cur.len as usize;
            if rest.len() < declared {
                return Err(KcpError::IncompleteData(IncompleteDataType::Payload));
            }
            data = &rest[declared..];
            if data.is_empty() {
                return Ok(first);
            }
            cur = Self::read_slice(data)?;
            if cur.conv != first.conv {
                return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
            }
        }
    }
}

/// 完整的KCP数据包
#[derive(Debug, Clone)]
pub struct KcpPacket {
    pub header: KcpPacketHeader,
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

    #[inline]
    pub fn from_header_and_data(header: KcpPacketHeader, data: &[u8]) -> KcpResult<Self> {
        let len = header.len as usize;
        let payload =
            data.get(..len).ok_or(KcpError::IncompleteData(IncompleteDataType::Payload))?;
        Ok(Self { header, data: payload.to_vec() })
    }

    #[inline]
    pub fn from_bytes(data: &mut &[u8]) -> KcpResult<Self> {
        let (header, payload) = KcpPacketHeader::from_bytes(data)?;
        Self::from_header_and_data(header, payload)
    }

    #[inline]
    pub fn to_bytes(&self) -> KcpResult<Vec<u8>> {
        let mut buf = self.header.to_bytes()?;
        buf.extend_from_slice(&self.data);
        Ok(buf)
    }
}

/// 数据包构建器
pub struct PacketBuilder {
    header: KcpPacketHeader,
    data: Vec<u8>,
}

macro_rules! builder_setters {
    ($($name:ident : $field:ident = $ty:ty),* $(,)?) => {
        $(
            pub fn $name(mut self, value: $ty) -> Self {
                self.header.$field = value;
                self
            }
        )*
    };
}

impl PacketBuilder {
    pub fn new(conv: u32) -> Self {
        Self { header: KcpPacketHeader::new(conv, KcpCmd::Ack, 0, 0, 0, 0, 0, 0), data: Vec::new() }
    }
    pub fn command(mut self, cmd: impl Into<KcpCmd>) -> Self {
        self.header.cmd = cmd.into();
        self
    }
    builder_setters!(window: wnd = u16, timestamp: ts = u32, sequence: sn = u32, unacknowledged: una = u32);
    pub fn data(mut self, data: Vec<u8>) -> Self {
        self.header.len = data.len() as u32;
        self.data = data;
        self
    }
    pub fn build(self) -> KcpPacket {
        KcpPacket { header: self.header, data: self.data }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helper::KcpCmd;

    #[test]
    fn test_header_roundtrip() {
        let original = KcpPacketHeader::new(0x12345678, KcpCmd::Push, 0, 128, 1000, 42, 10, 100);
        let buf = original.to_bytes().unwrap();
        assert_eq!(buf.len(), IKCP_OVERHEAD);
        let (parsed, data) = KcpPacketHeader::from_bytes(&mut buf.as_slice()).unwrap();
        assert_eq!((original, 0), (parsed, data.len()));
    }

    #[test]
    fn test_packet_with_data() {
        let packet = KcpPacket::new_without_data(KcpPacketHeader::new(
            0x11223344,
            KcpCmd::Push,
            0,
            32,
            500,
            1,
            0,
            0,
        ));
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
        assert_eq!(
            (
                packet.header.conv,
                packet.header.cmd as u8,
                packet.header.wnd,
                packet.header.ts,
                packet.header.sn
            ),
            (0x11223344, 81, 128, 1000, 42)
        );
        assert_eq!(packet.data, vec![1, 2, 3]);
    }

    #[test]
    fn test_incomplete_data() {
        assert!(KcpPacketHeader::from_bytes(&mut &[][..]).is_err());
    }

    #[test]
    fn test_validate_datagram_coalesced_and_malformed() {
        let seg1 = PacketBuilder::new(0x11223344)
            .command(KcpCmd::Ack)
            .window(64)
            .timestamp(100)
            .sequence(1)
            .unacknowledged(2)
            .build();
        let seg2 = PacketBuilder::new(0x11223344)
            .command(KcpCmd::Push)
            .window(64)
            .timestamp(100)
            .sequence(2)
            .unacknowledged(2)
            .data(b"hello".to_vec())
            .build();

        let mut datagram = seg1.to_bytes().unwrap();
        datagram.extend_from_slice(&seg2.to_bytes().unwrap());

        let first = KcpPacketHeader::validate_datagram(&datagram).unwrap();
        assert_eq!(first, seg1.header);

        // 末尾多 1 字节垃圾 -> 整包拒绝
        let mut with_trailing = datagram.clone();
        with_trailing.push(0x00);
        assert!(KcpPacketHeader::validate_datagram(&with_trailing).is_err());

        // 第二段载荷被截断 -> 整包拒绝
        let mut truncated = datagram.clone();
        truncated.pop();
        assert!(KcpPacketHeader::validate_datagram(&truncated).is_err());

        // 第二段命令字非法 -> 整包拒绝
        let mut bad_cmd = datagram;
        bad_cmd[IKCP_OVERHEAD + 4] = 99;
        assert!(KcpPacketHeader::validate_datagram(&bad_cmd).is_err());
    }
}
