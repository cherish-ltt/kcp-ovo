//! KCP数据段定义

use crate::{
    KcpCmd, KcpResult,
    helper::{IKCP_OVERHEAD, KcpPacket, KcpPacketHeader},
};

/// KCP数据段（对应 IKCPSEG）
#[derive(Debug, Clone)]
pub struct Segment {
    pub kcp_packet: KcpPacket,
    pub resendts: u64,
    pub rto: u64,
    pub fastack: u32,
    pub xmit: u32,
}

impl Segment {
    #[inline]
    pub fn new(kcp_packet: KcpPacket) -> Self {
        Self { resendts: 0, rto: 0, fastack: 0, xmit: 0, kcp_packet }
    }

    #[inline]
    pub fn new_with_header_and_data(header: KcpPacketHeader, data: &[u8]) -> KcpResult<Self> {
        Ok(Self::new(KcpPacket::from_header_and_data(header, data)?))
    }

    #[inline]
    pub fn size(&self) -> usize {
        IKCP_OVERHEAD + self.kcp_packet.data.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.kcp_packet.data.is_empty()
    }

    #[inline]
    pub fn get_data(&self) -> &[u8] {
        &self.kcp_packet.data
    }

    #[inline]
    pub fn get_conv(&self) -> u32 {
        self.kcp_packet.header.conv
    }

    #[inline]
    pub fn get_cmd(&self) -> KcpCmd {
        self.kcp_packet.header.cmd
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_packet(data_len: usize, payload: &[u8]) -> KcpPacket {
        let raw: Vec<u8> = [
            vec![0, 0, 0, 1, 81, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            (data_len as u32).to_be_bytes().to_vec(),
            payload.to_vec(),
        ]
        .concat();
        KcpPacket::from_bytes(&mut raw.as_slice()).unwrap()
    }

    #[test]
    fn test_segment_new() {
        let seg = Segment::new(make_packet(0, &[]));
        assert_eq!(seg.size(), 28);
        assert!(seg.is_empty());
        assert_eq!(seg.get_conv(), 1);
        assert_eq!(seg.get_cmd(), KcpCmd::Push);
    }

    #[test]
    fn test_segment_new_with_data() {
        let payload = vec![1, 2, 3, 4, 5, 6, 7];
        let seg = Segment::new_with_header_and_data(
            KcpPacketHeader::new(1, KcpCmd::Push, 0, 1, 0, 0, 0, payload.len() as u32),
            &payload,
        )
        .unwrap();
        assert_eq!(seg.size(), 35);
        assert_eq!(seg.get_data().to_vec(), payload);
    }
}
