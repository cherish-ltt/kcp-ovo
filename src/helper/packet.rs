//! KCP数据包解析和编码工具

use crate::{
    error::{IncompleteDataType, KcpError, KcpResult},
    helper::{IKCP_OVERHEAD, KcpCmd},
};

/// KCP数据包头（28字节）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KcpPacketHeader {
    pub conv: u32,
    pub cmd: KcpCmd,
    pub frg: u8,
    pub wnd: u16,
    pub ts: u64,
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
        ts: u64,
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
    pub(crate) fn write_slice(&self, out: &mut [u8; IKCP_OVERHEAD]) {
        out[0..4].copy_from_slice(&self.conv.to_be_bytes());
        out[4] = self.cmd.into();
        out[5] = self.frg;
        out[6..8].copy_from_slice(&self.wnd.to_be_bytes());
        out[8..16].copy_from_slice(&self.ts.to_be_bytes());
        out[16..20].copy_from_slice(&self.sn.to_be_bytes());
        out[20..24].copy_from_slice(&self.una.to_be_bytes());
        out[24..28].copy_from_slice(&self.len.to_be_bytes());
    }

    #[inline]
    pub(crate) fn encode_array(&self) -> [u8; IKCP_OVERHEAD] {
        let mut out = [0u8; IKCP_OVERHEAD];
        self.write_slice(&mut out);
        out
    }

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

impl PacketBuilder {
    pub fn new(conv: u32) -> Self {
        Self { header: KcpPacketHeader::new(conv, KcpCmd::Ack, 0, 0, 0, 0, 0, 0), data: Vec::new() }
    }
    pub fn command(mut self, cmd: impl Into<KcpCmd>) -> Self {
        self.header.cmd = cmd.into();
        self
    }
    pub fn window(mut self, wnd: u16) -> Self {
        self.header.wnd = wnd;
        self
    }
    pub fn timestamp(mut self, ts: u64) -> Self {
        self.header.ts = ts;
        self
    }
    pub fn sequence(mut self, sn: u32) -> Self {
        self.header.sn = sn;
        self
    }
    pub fn unacknowledged(mut self, una: u32) -> Self {
        self.header.una = una;
        self
    }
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
}
