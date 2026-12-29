//! KCP数据包解析和编码工具

use std::mem::MaybeUninit;

use crate::{
    error::{IncompleteDataType, KcpError, KcpResult},
    helper::{IKCP_OVERHEAD, KcpCmd},
};

/// 单遍栈内联数据报解析槽位上限（MTU=1400 下最多 58 个 24 字节控制段，100% 命中零堆分配）。
pub(crate) const INLINE_DATAGRAM_SEGMENTS: usize = 64;

/// 预解析后的单段视图（包头 + 在原始数据报切片内的载荷起始偏移；载荷长度由 `header.len` 给出）。
#[derive(Clone, Copy)]
pub(crate) struct ParsedSegment {
    pub(crate) header: KcpPacketHeader,
    pub(crate) start: u32,
}

/// 单遍数据报解析结果：64 段以内直接交付栈内联数组；超 64 段回退到整包校验后的流式遍历。
pub(crate) enum DatagramParse {
    Inline(usize),
    Overflow,
}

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

    /// 原地向缓冲区追加 24 字节小端序标准 KCP 包头。
    #[inline]
    pub(crate) fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.reserve(IKCP_OVERHEAD);
        // SAFETY: `reserve(IKCP_OVERHEAD)` 已保证剩余容量不少于 24 字节。
        unsafe { self.encode_into_reserved(buf) };
    }

    /// 假定 `buf` 已有至少 `IKCP_OVERHEAD` 字节剩余容量，原地写入 24 字节小端序标准 KCP 包头。
    ///
    /// # Safety
    /// 调用方必须确保 `buf.capacity() - buf.len() >= IKCP_OVERHEAD`。
    #[inline]
    pub(crate) unsafe fn encode_into_reserved(&self, buf: &mut Vec<u8>) {
        let len = buf.len();
        // SAFETY: 调用方已保证 `[len..len + IKCP_OVERHEAD]` 在已分配容量内，写满 24 字节后再推进长度。
        unsafe {
            let dst = buf.as_mut_ptr().add(len);
            let conv = self.conv.to_le_bytes();
            let wnd = self.wnd.to_le_bytes();
            let ts = self.ts.to_le_bytes();
            let sn = self.sn.to_le_bytes();
            let una = self.una.to_le_bytes();
            let plen = self.len.to_le_bytes();
            std::ptr::copy_nonoverlapping(conv.as_ptr(), dst, 4);
            *dst.add(4) = self.cmd.into();
            *dst.add(5) = self.frg;
            std::ptr::copy_nonoverlapping(wnd.as_ptr(), dst.add(6), 2);
            std::ptr::copy_nonoverlapping(ts.as_ptr(), dst.add(8), 4);
            std::ptr::copy_nonoverlapping(sn.as_ptr(), dst.add(12), 4);
            std::ptr::copy_nonoverlapping(una.as_ptr(), dst.add(16), 4);
            std::ptr::copy_nonoverlapping(plen.as_ptr(), dst.add(20), 4);
            buf.set_len(len + IKCP_OVERHEAD);
        }
    }

    #[inline]
    pub fn to_bytes(&self) -> KcpResult<Vec<u8>> {
        let mut buf = Vec::with_capacity(IKCP_OVERHEAD + (self.len as usize));
        self.encode_into(&mut buf);
        Ok(buf)
    }

    /// 单遍解析并原子校验多段合包（调用方已解析完首段并确认存在后续字节）。
    ///
    /// 64 段以内直接写入调用方栈槽位，避免二次头部解码；超过 64 段或数据报超 `u32::MAX` 时继续完成全包校验后返回 `Overflow`，
    /// 保证任意子段畸形、载荷越界、尾部残留或跨段 `conv` 不一致时零状态修改地返回错误。
    #[inline]
    pub(crate) fn parse_coalesced_inline(
        data: &[u8],
        first: KcpPacketHeader,
        first_end: usize,
        out: &mut [MaybeUninit<ParsedSegment>; INLINE_DATAGRAM_SEGMENTS],
    ) -> KcpResult<DatagramParse> {
        let fits_u32 = data.len() <= u32::MAX as usize;
        if fits_u32 {
            out[0].write(ParsedSegment { header: first, start: IKCP_OVERHEAD as u32 });
        }
        let mut offset = first_end;
        let mut count = 1usize;
        loop {
            let cur = Self::read_slice(&data[offset..])?;
            if cur.conv != first.conv {
                return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
            }
            let payload_start = offset + IKCP_OVERHEAD;
            let declared = cur.len as usize;
            let remaining = data.len() - payload_start;
            if remaining < declared {
                return Err(KcpError::IncompleteData(IncompleteDataType::Payload));
            }
            let payload_end = payload_start + declared;
            if fits_u32 && count < INLINE_DATAGRAM_SEGMENTS {
                out[count].write(ParsedSegment { header: cur, start: payload_start as u32 });
            }
            count += 1;
            offset = payload_end;
            if offset == data.len() {
                return Ok(if fits_u32 && count <= INLINE_DATAGRAM_SEGMENTS {
                    DatagramParse::Inline(count)
                } else {
                    DatagramParse::Overflow
                });
            }
        }
    }

    /// 只读校验整个 UDP 数据报是否由 1 个或多个合法且同 `conv` 的 KCP 段无缝拼接而成，并返回首段头部。
    #[cfg(any(feature = "stream", test))]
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

    #[test]
    fn test_parse_coalesced_inline_and_overflow_atomic_rejection() {
        use std::mem::MaybeUninit;

        let make_ack = |conv: u32, sn: u32| {
            PacketBuilder::new(conv)
                .command(KcpCmd::Ack)
                .window(64)
                .timestamp(100)
                .sequence(sn)
                .unacknowledged(sn)
                .build()
                .to_bytes()
                .unwrap()
        };

        // 64 段恰好走 Inline(64)
        let mut exact_64 = Vec::new();
        for sn in 0..INLINE_DATAGRAM_SEGMENTS as u32 {
            exact_64.extend_from_slice(&make_ack(7, sn));
        }
        let first = KcpPacketHeader::read_slice(&exact_64).unwrap();
        let mut slots = [MaybeUninit::<ParsedSegment>::uninit(); INLINE_DATAGRAM_SEGMENTS];
        let parsed =
            KcpPacketHeader::parse_coalesced_inline(&exact_64, first, IKCP_OVERHEAD, &mut slots)
                .unwrap();
        assert!(matches!(parsed, DatagramParse::Inline(INLINE_DATAGRAM_SEGMENTS)));

        // 65 段合法合包走 Overflow
        let mut valid_65 = exact_64.clone();
        valid_65.extend_from_slice(&make_ack(7, 64));
        let parsed =
            KcpPacketHeader::parse_coalesced_inline(&valid_65, first, IKCP_OVERHEAD, &mut slots)
                .unwrap();
        assert!(matches!(parsed, DatagramParse::Overflow));

        // 第 65 段跨 conv -> 原子拒绝
        let mut cross_65 = exact_64.clone();
        cross_65.extend_from_slice(&make_ack(8, 64));
        assert!(
            KcpPacketHeader::parse_coalesced_inline(&cross_65, first, IKCP_OVERHEAD, &mut slots)
                .is_err()
        );

        // 第 65 段后多 1 字节垃圾 -> 原子拒绝
        let mut trailing_65 = valid_65.clone();
        trailing_65.push(0xFF);
        assert!(
            KcpPacketHeader::parse_coalesced_inline(&trailing_65, first, IKCP_OVERHEAD, &mut slots)
                .is_err()
        );

        // 第 65 段截断 -> 原子拒绝
        let mut trunc_65 = valid_65;
        trunc_65.pop();
        assert!(
            KcpPacketHeader::parse_coalesced_inline(&trunc_65, first, IKCP_OVERHEAD, &mut slots)
                .is_err()
        );
    }
}
