//! 黑盒测试：标准 C 版 KCP（`skywind3000/kcp`）线协议字节级兼容
//!
//! 所有 Golden Vector 与独立拆包器均严格按 `skywind3000/kcp` (`ikcp_encode_seg`) 的
//! 24 字节小端序规范手工构造，不借助本库自身编解码器自证：
//! `[0..4] conv(u32 LE) | [4] cmd(u8) | [5] frg(u8) | [6..8] wnd(u16 LE) |`
//! `[8..12] ts(u32 LE) | [12..16] sn(u32 LE) | [16..20] una(u32 LE) | [20..24] len(u32 LE)`

use std::sync::{Arc, Mutex};

use kcp_ovo::KcpConfig;
use kcp_ovo::core::kcp::Kcp;
use kcp_ovo::error::{IncompleteDataType, KcpError};
use kcp_ovo::helper::{
    IKCP_CMD_ACK, IKCP_CMD_PUSH, IKCP_CMD_WASK, IKCP_CMD_WINS, IKCP_OVERHEAD, KcpCmd, KcpPacket,
    KcpPacketHeader,
};

const CKCP_HEADER_LEN: usize = 24;
const CKCP_CMD_PUSH: u8 = 81;
const CKCP_CMD_ACK: u8 = 82;
const CKCP_CMD_WASK: u8 = 83;
const CKCP_CMD_WINS: u8 = 84;

/// 按 `skywind3000/kcp` 规范独立表示的线格式段，不依赖本库内部编解码逻辑。
#[derive(Debug, Clone, PartialEq, Eq)]
struct CkcpSegment {
    conv: u32,
    cmd: u8,
    frg: u8,
    wnd: u16,
    ts: u32,
    sn: u32,
    una: u32,
    payload: Vec<u8>,
}

impl CkcpSegment {
    /// 按 `ikcp_encode_seg` 精确编码为 24 字节小端头 + 载荷。
    fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(CKCP_HEADER_LEN + self.payload.len());
        buf.extend_from_slice(&self.conv.to_le_bytes());
        buf.push(self.cmd);
        buf.push(self.frg);
        buf.extend_from_slice(&self.wnd.to_le_bytes());
        buf.extend_from_slice(&self.ts.to_le_bytes());
        buf.extend_from_slice(&self.sn.to_le_bytes());
        buf.extend_from_slice(&self.una.to_le_bytes());
        buf.extend_from_slice(&(self.payload.len() as u32).to_le_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }
}

/// 按 `skywind3000/kcp` 24 字节小端布局独立拆解单个 UDP 数据报内的全部段。
fn decode_ckcp_datagram(mut wire: &[u8]) -> Vec<CkcpSegment> {
    assert!(!wire.is_empty(), "empty UDP datagram");
    let mut segs = Vec::new();
    while !wire.is_empty() {
        assert!(wire.len() >= CKCP_HEADER_LEN, "truncated C-KCP header: {} bytes", wire.len());
        let conv = u32::from_le_bytes([wire[0], wire[1], wire[2], wire[3]]);
        let cmd = wire[4];
        let frg = wire[5];
        let wnd = u16::from_le_bytes([wire[6], wire[7]]);
        let ts = u32::from_le_bytes([wire[8], wire[9], wire[10], wire[11]]);
        let sn = u32::from_le_bytes([wire[12], wire[13], wire[14], wire[15]]);
        let una = u32::from_le_bytes([wire[16], wire[17], wire[18], wire[19]]);
        let len = u32::from_le_bytes([wire[20], wire[21], wire[22], wire[23]]) as usize;
        let rest = &wire[CKCP_HEADER_LEN..];
        assert!(rest.len() >= len, "truncated C-KCP payload: declared {len}, got {}", rest.len());
        segs.push(CkcpSegment { conv, cmd, frg, wnd, ts, sn, una, payload: rest[..len].to_vec() });
        wire = &rest[len..];
    }
    segs
}

/// 创建带抓包缓冲的单端 `Kcp` 实例。
fn make_capture_kcp(conv: u32, cfg: KcpConfig) -> (Kcp, Arc<Mutex<Vec<Vec<u8>>>>) {
    let mut kcp = Kcp::new(conv, cfg).expect("create kcp");
    let out: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = out.clone();
    kcp.set_output(move |data| {
        let sink = sink.clone();
        Box::pin(async move {
            let n = data.len();
            sink.lock().unwrap().push(data);
            Ok::<usize, KcpError>(n)
        })
    });
    (kcp, out)
}

fn take_datagrams(out: &Arc<Mutex<Vec<Vec<u8>>>>) -> Vec<Vec<u8>> {
    std::mem::take(&mut *out.lock().unwrap())
}

fn assert_golden_vector(wire: &[u8], expected_header: KcpPacketHeader, expected_payload: &[u8]) {
    let mut cursor = wire;
    let (hdr, rem) = KcpPacketHeader::from_bytes(&mut cursor).expect("decode header");
    assert_eq!(hdr, expected_header);
    assert_eq!(rem, expected_payload);
    assert_eq!(cursor, expected_payload);

    let mut pkt_cursor = wire;
    let pkt = KcpPacket::from_bytes(&mut pkt_cursor).expect("decode packet");
    assert_eq!(pkt.header, expected_header);
    assert_eq!(pkt.data, expected_payload);

    let encoded = KcpPacket::new_with_data(expected_header, expected_payload.to_vec())
        .to_bytes()
        .expect("encode packet");
    assert_eq!(encoded, wire);
}

#[test]
fn golden_vectors_all_four_commands_encode_and_decode_exact_bytes() {
    assert_eq!(IKCP_OVERHEAD, CKCP_HEADER_LEN);
    assert_eq!(IKCP_CMD_PUSH, u32::from(CKCP_CMD_PUSH));
    assert_eq!(IKCP_CMD_ACK, u32::from(CKCP_CMD_ACK));
    assert_eq!(IKCP_CMD_WASK, u32::from(CKCP_CMD_WASK));
    assert_eq!(IKCP_CMD_WINS, u32::from(CKCP_CMD_WINS));

    // PUSH(81): conv=0x01020304, frg=3, wnd=256(0x0100), ts=0x11223344,
    // sn=0x55667788, una=0x99AABBCC, len=5, payload="hello"
    let push_wire: [u8; 29] = [
        0x04, 0x03, 0x02, 0x01, // conv LE
        0x51, // cmd = 81 (PUSH)
        0x03, // frg = 3
        0x00, 0x01, // wnd = 256 LE
        0x44, 0x33, 0x22, 0x11, // ts LE
        0x88, 0x77, 0x66, 0x55, // sn LE
        0xCC, 0xBB, 0xAA, 0x99, // una LE
        0x05, 0x00, 0x00, 0x00, // len = 5 LE
        0x68, 0x65, 0x6C, 0x6C, 0x6F, // "hello"
    ];
    assert_golden_vector(
        &push_wire,
        KcpPacketHeader::new(
            0x0102_0304,
            KcpCmd::Push,
            3,
            256,
            0x1122_3344,
            0x5566_7788,
            0x99AA_BBCC,
            5,
        ),
        b"hello",
    );

    // ACK(82): conv=0xAABBCCDD, frg=0, wnd=128(0x0080), ts=10000(0x00002710),
    // sn=42(0x2A), una=43(0x2B), len=0
    let ack_wire: [u8; 24] = [
        0xDD, 0xCC, 0xBB, 0xAA, // conv LE
        0x52, // cmd = 82 (ACK)
        0x00, // frg = 0
        0x80, 0x00, // wnd = 128 LE
        0x10, 0x27, 0x00, 0x00, // ts = 10000 LE
        0x2A, 0x00, 0x00, 0x00, // sn = 42 LE
        0x2B, 0x00, 0x00, 0x00, // una = 43 LE
        0x00, 0x00, 0x00, 0x00, // len = 0 LE
    ];
    assert_golden_vector(
        &ack_wire,
        KcpPacketHeader::new(0xAABB_CCDD, KcpCmd::Ack, 0, 128, 10_000, 42, 43, 0),
        b"",
    );

    // WASK(83): conv=0xCAFEBABE, frg=0, wnd=0, ts=5000(0x00001388), sn=0, una=7, len=0
    let wask_wire: [u8; 24] = [
        0xBE, 0xBA, 0xFE, 0xCA, // conv LE
        0x53, // cmd = 83 (WASK)
        0x00, // frg = 0
        0x00, 0x00, // wnd = 0 LE
        0x88, 0x13, 0x00, 0x00, // ts = 5000 LE
        0x00, 0x00, 0x00, 0x00, // sn = 0 LE
        0x07, 0x00, 0x00, 0x00, // una = 7 LE
        0x00, 0x00, 0x00, 0x00, // len = 0 LE
    ];
    assert_golden_vector(
        &wask_wire,
        KcpPacketHeader::new(0xCAFE_BABE, KcpCmd::Wask, 0, 0, 5_000, 0, 7, 0),
        b"",
    );

    // WINS(84): conv=0xDEADBEEF, frg=0, wnd=65535(0xFFFF), ts=u32::MAX,
    // sn=u32::MAX-1, una=u32::MAX, len=0
    let wins_wire: [u8; 24] = [
        0xEF, 0xBE, 0xAD, 0xDE, // conv LE
        0x54, // cmd = 84 (WINS)
        0x00, // frg = 0
        0xFF, 0xFF, // wnd = 65535 LE
        0xFF, 0xFF, 0xFF, 0xFF, // ts = u32::MAX LE
        0xFE, 0xFF, 0xFF, 0xFF, // sn = u32::MAX - 1 LE
        0xFF, 0xFF, 0xFF, 0xFF, // una = u32::MAX LE
        0x00, 0x00, 0x00, 0x00, // len = 0 LE
    ];
    assert_golden_vector(
        &wins_wire,
        KcpPacketHeader::new(
            0xDEAD_BEEF,
            KcpCmd::Wins,
            0,
            u16::MAX,
            u32::MAX,
            u32::MAX - 1,
            u32::MAX,
            0,
        ),
        b"",
    );
}

#[test]
fn header_field_offsets_are_strictly_isolated_and_little_endian() {
    let cases: &[(KcpPacketHeader, usize, &[u8])] = &[
        (
            KcpPacketHeader::new(0x0102_0304, KcpCmd::Push, 0, 0, 0, 0, 0, 0),
            0,
            &[0x04, 0x03, 0x02, 0x01],
        ),
        (KcpPacketHeader::new(0, KcpCmd::Push, 0xAB, 0, 0, 0, 0, 0), 5, &[0xAB]),
        (KcpPacketHeader::new(0, KcpCmd::Push, 0, 0x1234, 0, 0, 0, 0), 6, &[0x34, 0x12]),
        (
            KcpPacketHeader::new(0, KcpCmd::Push, 0, 0, 0x1234_5678, 0, 0, 0),
            8,
            &[0x78, 0x56, 0x34, 0x12],
        ),
        (
            KcpPacketHeader::new(0, KcpCmd::Push, 0, 0, 0, 0x1234_5678, 0, 0),
            12,
            &[0x78, 0x56, 0x34, 0x12],
        ),
        (
            KcpPacketHeader::new(0, KcpCmd::Push, 0, 0, 0, 0, 0x1234_5678, 0),
            16,
            &[0x78, 0x56, 0x34, 0x12],
        ),
        (
            KcpPacketHeader::new(0, KcpCmd::Push, 0, 0, 0, 0, 0, 0x1234_5678),
            20,
            &[0x78, 0x56, 0x34, 0x12],
        ),
    ];

    for (hdr, offset, expected_slice) in cases {
        let raw = hdr.to_bytes().expect("encode header");
        assert_eq!(raw.len(), CKCP_HEADER_LEN);
        assert_eq!(raw[4], CKCP_CMD_PUSH);
        assert_eq!(&raw[*offset..*offset + expected_slice.len()], *expected_slice);
        for (idx, &byte) in raw.iter().enumerate() {
            if idx != 4 && !(idx >= *offset && idx < *offset + expected_slice.len()) {
                assert_eq!(byte, 0, "unexpected non-zero byte at offset {idx}");
            }
        }
    }
}

#[tokio::test]
async fn kcp_emitted_push_ack_wask_and_wins_match_ckcp_wire_layout() {
    let conv = 0x1122_3344;
    let cfg = KcpConfig { rcv_wnd: 64, ..KcpConfig::fast_mode() };
    let (mut kcp, out) = make_capture_kcp(conv, cfg);

    // 1. 发送 PUSH：验证手工 24B 小端解码出的字段与原始载荷精确对齐
    // 初始 rmt_wnd=0 时首次 flush 会附带 WASK 探路，因此过滤检查 PUSH 段与 WASK 段各自格式
    kcp.send(b"ckcp-push").unwrap();
    kcp.update(1000).await.unwrap();
    let first_segs: Vec<_> =
        take_datagrams(&out).iter().flat_map(|d| decode_ckcp_datagram(d)).collect();
    let push_segs: Vec<_> = first_segs.iter().filter(|s| s.cmd == CKCP_CMD_PUSH).cloned().collect();
    assert_eq!(push_segs.len(), 1);
    assert_eq!(
        push_segs[0],
        CkcpSegment {
            conv,
            cmd: CKCP_CMD_PUSH,
            frg: 0,
            wnd: 64,
            ts: 1000,
            sn: 0,
            una: 0,
            payload: b"ckcp-push".to_vec(),
        }
    );

    // 2. 收到标准 C-KCP PUSH + WASK -> 必须回出 ACK(82) 与 WINS(84)
    let mut incoming = CkcpSegment {
        conv,
        cmd: CKCP_CMD_PUSH,
        frg: 0,
        wnd: 128,
        ts: 900,
        sn: 0,
        una: 1,
        payload: b"peer-hi".to_vec(),
    }
    .encode();
    incoming.extend_from_slice(
        &CkcpSegment {
            conv,
            cmd: CKCP_CMD_WASK,
            frg: 0,
            wnd: 128,
            ts: 900,
            sn: 0,
            una: 1,
            payload: Vec::new(),
        }
        .encode(),
    );
    kcp.input(&incoming).unwrap();
    assert_eq!(kcp.recv().unwrap(), b"peer-hi");

    kcp.update(1020).await.unwrap();
    let ctrl_segs: Vec<_> =
        take_datagrams(&out).iter().flat_map(|d| decode_ckcp_datagram(d)).collect();
    let ack = ctrl_segs.iter().find(|s| s.cmd == CKCP_CMD_ACK).expect("expected ACK segment");
    assert_eq!(
        (ack.conv, ack.frg, ack.ts, ack.sn, ack.una, ack.payload.len()),
        (conv, 0, 900, 0, 1, 0)
    );
    let wins = ctrl_segs.iter().find(|s| s.cmd == CKCP_CMD_WINS).expect("expected WINS segment");
    assert_eq!((wins.conv, wins.frg, wins.wnd, wins.una, wins.payload.len()), (conv, 0, 64, 1, 0));

    // 3. 收到对端零窗口 WINS(wnd=0) 后推进到探测时间 -> 必须发出 WASK(83)
    let zero_wins = CkcpSegment {
        conv,
        cmd: CKCP_CMD_WINS,
        frg: 0,
        wnd: 0,
        ts: 1020,
        sn: 0,
        una: 1,
        payload: Vec::new(),
    }
    .encode();
    kcp.input(&zero_wins).unwrap();
    kcp.update(1040).await.unwrap();
    take_datagrams(&out);
    kcp.update(6100).await.unwrap();
    let probe_segs: Vec<_> =
        take_datagrams(&out).iter().flat_map(|d| decode_ckcp_datagram(d)).collect();
    let wask = probe_segs.iter().find(|s| s.cmd == CKCP_CMD_WASK).expect("expected WASK segment");
    assert_eq!((wask.conv, wask.frg, wask.wnd, wask.una, wask.payload.len()), (conv, 0, 64, 1, 0));
}

#[tokio::test]
async fn coalesced_ckcp_datagram_ack_push_wins_consumed_and_emitted() {
    let conv = 0x2026_1229;
    let cfg = KcpConfig { mtu: 1400, ..KcpConfig::fast_mode_with_wnd(32, 64) };
    let (mut kcp, out) = make_capture_kcp(conv, cfg);

    // 预先建立对端窗口并发送 2 个本地段（sn=0, 1）进入 snd_buf
    let init_wins = CkcpSegment {
        conv,
        cmd: CKCP_CMD_WINS,
        frg: 0,
        wnd: 32,
        ts: 100,
        sn: 0,
        una: 0,
        payload: Vec::new(),
    }
    .encode();
    kcp.input(&init_wins).unwrap();
    kcp.send(b"out-0").unwrap();
    kcp.send(b"out-1").unwrap();
    kcp.update(100).await.unwrap();
    let sent_datagrams = take_datagrams(&out);
    assert_eq!(sent_datagrams.len(), 1, "two small segments should coalesce into one UDP datagram");
    assert!(sent_datagrams[0].len() <= 1400);
    let sent_segs = decode_ckcp_datagram(&sent_datagrams[0]);
    assert_eq!(sent_segs.len(), 2);
    assert_eq!((sent_segs[0].sn, sent_segs[1].sn), (0, 1));
    assert_eq!(kcp.waitsnd(), 2);

    // 构造标准 C-KCP 四段合包：ACK(sn=0,una=1) + PUSH(sn=0) + PUSH(sn=1) + WINS(wnd=48,una=2)
    let mut coalesced = Vec::new();
    for seg in [
        CkcpSegment {
            conv,
            cmd: CKCP_CMD_ACK,
            frg: 0,
            wnd: 32,
            ts: 100,
            sn: 0,
            una: 1,
            payload: Vec::new(),
        },
        CkcpSegment {
            conv,
            cmd: CKCP_CMD_PUSH,
            frg: 0,
            wnd: 32,
            ts: 110,
            sn: 0,
            una: 1,
            payload: b"alpha".to_vec(),
        },
        CkcpSegment {
            conv,
            cmd: CKCP_CMD_PUSH,
            frg: 0,
            wnd: 32,
            ts: 110,
            sn: 1,
            una: 1,
            payload: b"beta".to_vec(),
        },
        CkcpSegment {
            conv,
            cmd: CKCP_CMD_WINS,
            frg: 0,
            wnd: 48,
            ts: 115,
            sn: 0,
            una: 2,
            payload: Vec::new(),
        },
    ] {
        coalesced.extend_from_slice(&seg.encode());
    }

    kcp.input(&coalesced).unwrap();
    assert_eq!(kcp.snd_una, 2);
    assert_eq!(kcp.waitsnd(), 0);
    assert_eq!(kcp.rmt_wnd, 48);
    assert_eq!(kcp.rcv_nxt, 2);
    assert_eq!(kcp.recv().unwrap(), b"alpha");
    assert_eq!(kcp.recv().unwrap(), b"beta");

    // 刷新应合包发出两条 ACK（sn=0, 1），una 均推进至 2；合包同时包含回传窗口通告时均须符合 24B 规范
    kcp.update(120).await.unwrap();
    let reply_dgrams = take_datagrams(&out);
    assert_eq!(reply_dgrams.len(), 1);
    let reply_segs = decode_ckcp_datagram(&reply_dgrams[0]);
    let ack_segs: Vec<_> = reply_segs.iter().filter(|s| s.cmd == CKCP_CMD_ACK).collect();
    assert_eq!(ack_segs.len(), 2);
    assert!(ack_segs.iter().all(|s| s.una == 2 && s.ts == 110 && s.payload.is_empty()));
    assert_eq!((ack_segs[0].sn, ack_segs[1].sn), (0, 1));
}

#[derive(Debug, PartialEq, Eq)]
struct StateSnapshot {
    snd_una: u32,
    rcv_nxt: u32,
    rmt_wnd: u16,
    waitsnd: usize,
    peer_seen: bool,
    peek_ok: bool,
}

fn snapshot(kcp: &Kcp) -> StateSnapshot {
    StateSnapshot {
        snd_una: kcp.snd_una,
        rcv_nxt: kcp.rcv_nxt,
        rmt_wnd: kcp.rmt_wnd,
        waitsnd: kcp.waitsnd(),
        peer_seen: kcp.peer_seen,
        peek_ok: kcp.peeksize().is_ok(),
    }
}

fn build_malformed_wire_cases(conv: u32) -> Vec<(&'static str, Vec<u8>)> {
    let valid_ack = CkcpSegment {
        conv,
        cmd: CKCP_CMD_ACK,
        frg: 0,
        wnd: 99,
        ts: 200,
        sn: 0,
        una: 1,
        payload: Vec::new(),
    }
    .encode();
    let valid_push = CkcpSegment {
        conv,
        cmd: CKCP_CMD_PUSH,
        frg: 0,
        wnd: 99,
        ts: 200,
        sn: 1,
        una: 1,
        payload: b"poison".to_vec(),
    }
    .encode();

    let mut trunc_payload = valid_push.clone();
    trunc_payload.pop();

    let mut trailing_one = valid_push.clone();
    trailing_one.push(0xFF);

    let mut coalesced_trailing = valid_ack.clone();
    coalesced_trailing.extend_from_slice(&valid_push);
    coalesced_trailing.push(0x01);

    let mut coalesced_trunc_hdr = valid_ack.clone();
    coalesced_trunc_hdr.extend_from_slice(&valid_push[..CKCP_HEADER_LEN - 1]);

    let mut coalesced_trunc_payload = valid_ack.clone();
    coalesced_trunc_payload.extend_from_slice(&trunc_payload);

    let mut cases = vec![
        ("empty", Vec::new()),
        ("1_byte", vec![0x01]),
        ("23_byte_truncated_header", valid_push[..CKCP_HEADER_LEN - 1].to_vec()),
        ("truncated_payload", trunc_payload),
        ("trailing_1_byte_garbage", trailing_one),
        ("coalesced_trailing_1_byte", coalesced_trailing),
        ("coalesced_second_truncated_header", coalesced_trunc_hdr),
        ("coalesced_second_truncated_payload", coalesced_trunc_payload),
    ];

    for bad_cmd in [0u8, 80, 85, 255] {
        let mut single_bad = valid_push.clone();
        single_bad[4] = bad_cmd;
        cases.push(("single_unknown_cmd", single_bad));

        let mut second_bad = valid_ack.clone();
        let mut seg2 = valid_push.clone();
        seg2[4] = bad_cmd;
        second_bad.extend_from_slice(&seg2);
        cases.push(("coalesced_second_unknown_cmd", second_bad));
    }

    cases
}

#[tokio::test]
async fn malformed_wire_frames_atomically_rejected_without_state_pollution() {
    for bad_cmd in [0u8, 80, 85, 255] {
        assert_eq!(KcpCmd::try_from(bad_cmd), Err(KcpError::InvalidCommand(u32::from(bad_cmd))));
    }
    assert_eq!(
        KcpPacketHeader::from_bytes(&mut &[0u8; 23][..]),
        Err(KcpError::IncompleteData(IncompleteDataType::Header))
    );

    let conv = 0x4455_6677;
    let (mut kcp, out) = make_capture_kcp(conv, KcpConfig::fast_mode());

    // 建立基线状态：发出 1 段在途 sn=0，接收 1 段 sn=0 并读出使 rcv_nxt=1
    kcp.send(b"in-flight").unwrap();
    kcp.update(100).await.unwrap();
    take_datagrams(&out);

    let seed_push = CkcpSegment {
        conv,
        cmd: CKCP_CMD_PUSH,
        frg: 0,
        wnd: 32,
        ts: 100,
        sn: 0,
        una: 0,
        payload: b"seed".to_vec(),
    }
    .encode();
    kcp.input(&seed_push).unwrap();
    assert_eq!(kcp.recv().unwrap(), b"seed");
    kcp.update(120).await.unwrap();
    take_datagrams(&out);

    let baseline = snapshot(&kcp);
    for (name, bad_wire) in build_malformed_wire_cases(conv) {
        assert!(kcp.input(&bad_wire).is_err(), "case `{name}` must be rejected");
        assert_eq!(snapshot(&kcp), baseline, "case `{name}` polluted KCP state");
    }

    // 所有畸形包被拒绝后，不应产生任何新 ACK
    kcp.update(140).await.unwrap();
    let emitted_after_bad: Vec<_> =
        take_datagrams(&out).iter().flat_map(|d| decode_ckcp_datagram(d)).collect();
    assert!(emitted_after_bad.iter().all(|s| s.cmd != CKCP_CMD_ACK));

    // 紧接着输入合法合包，连接必须正常推进并交付数据
    let mut clean = CkcpSegment {
        conv,
        cmd: CKCP_CMD_ACK,
        frg: 0,
        wnd: 64,
        ts: 100,
        sn: 0,
        una: 1,
        payload: Vec::new(),
    }
    .encode();
    clean.extend_from_slice(
        &CkcpSegment {
            conv,
            cmd: CKCP_CMD_PUSH,
            frg: 0,
            wnd: 64,
            ts: 150,
            sn: 1,
            una: 1,
            payload: b"clean".to_vec(),
        }
        .encode(),
    );
    kcp.input(&clean).unwrap();
    assert_eq!((kcp.snd_una, kcp.waitsnd(), kcp.rmt_wnd, kcp.rcv_nxt), (1, 0, 64, 2));
    assert_eq!(kcp.recv().unwrap(), b"clean");
}

#[tokio::test]
async fn u32_wraparound_sn_una_ts_across_u32_max_boundary() {
    let conv = 0x7788_99AA;
    let cfg = KcpConfig::fast_mode_with_wnd(32, 32);
    let (mut sender, out_s) = make_capture_kcp(conv, cfg.clone());
    let (mut receiver, out_r) = make_capture_kcp(conv, cfg);

    // 将序列号定位在 u32::MAX - 2，时钟定位在 u32::MAX - 40，强制跨回绕边界收发
    let start_sn = u32::MAX - 2;
    sender.snd_una = start_sn;
    sender.snd_nxt = start_sn;
    sender.rcv_nxt = start_sn;
    receiver.snd_una = start_sn;
    receiver.snd_nxt = start_sn;
    receiver.rcv_nxt = start_sn;

    let mut now = u64::from(u32::MAX) - 40;
    let init_wins = CkcpSegment {
        conv,
        cmd: CKCP_CMD_WINS,
        frg: 0,
        wnd: 32,
        ts: now as u32,
        sn: start_sn,
        una: start_sn,
        payload: Vec::new(),
    }
    .encode();
    sender.input(&init_wins).unwrap();

    let mut observed_sns = Vec::new();
    let mut observed_ts = Vec::new();
    let mut received = Vec::new();

    for i in 0..6u32 {
        let msg = format!("wrap-{i}");
        sender.send(msg.as_bytes()).unwrap();
        // 步进间隔不小于 fast_mode 默认 interval(20ms)，确保每轮均触发 flush
        now += 20;
        sender.update(now).await.unwrap();
        for dgram in take_datagrams(&out_s) {
            for seg in decode_ckcp_datagram(&dgram) {
                if seg.cmd == CKCP_CMD_PUSH {
                    observed_sns.push(seg.sn);
                    observed_ts.push(seg.ts);
                }
            }
            receiver.input(&dgram).unwrap();
        }
        while let Ok(data) = receiver.recv() {
            received.push(String::from_utf8(data).unwrap());
        }
        receiver.update(now).await.unwrap();
        for dgram in take_datagrams(&out_r) {
            sender.input(&dgram).unwrap();
        }
    }

    assert_eq!(observed_sns, vec![u32::MAX - 2, u32::MAX - 1, u32::MAX, 0, 1, 2]);
    assert!(observed_ts.iter().any(|&t| t > u32::MAX - 100));
    assert!(observed_ts.iter().any(|&t| t < 100));
    assert_eq!(received, vec!["wrap-0", "wrap-1", "wrap-2", "wrap-3", "wrap-4", "wrap-5"]);
    assert_eq!(receiver.rcv_nxt, 3);
    assert_eq!(sender.snd_una, 3);
    assert_eq!(sender.waitsnd(), 0);

    // 乱序 + 过期重复跨回绕点验证：先收 sn=5，再收 sn=4，再收 sn=3，最后重放过期 sn=u32::MAX
    for (sn, body) in [(5u32, &b"m5"[..]), (4, b"m4"), (3, b"m3"), (u32::MAX, b"stale")] {
        let pkt = CkcpSegment {
            conv,
            cmd: CKCP_CMD_PUSH,
            frg: 0,
            wnd: 32,
            ts: now as u32,
            sn,
            una: start_sn,
            payload: body.to_vec(),
        }
        .encode();
        receiver.input(&pkt).unwrap();
    }
    assert_eq!(receiver.recv().unwrap(), b"m3");
    assert_eq!(receiver.recv().unwrap(), b"m4");
    assert_eq!(receiver.recv().unwrap(), b"m5");
    assert!(receiver.recv().is_err(), "stale wrapped segment must not be redelivered");
}

#[tokio::test]
async fn message_mode_frg_countdown_and_stream_mode_frg_zero_wire_format() {
    let conv = 0x3344_5566;
    let mtu = 64u32;
    let mss = (mtu as usize) - CKCP_HEADER_LEN; // 40 字节

    // 1. 消息模式：4 片消息 frg 必须为 [3, 2, 1, 0]，单段消息 frg 为 0
    let msg_cfg = KcpConfig { mtu, stream_mode: false, ..KcpConfig::fast_mode_with_wnd(300, 300) };
    let (mut msg_tx, out_tx) = make_capture_kcp(conv, msg_cfg.clone());
    let (mut msg_rx, _) = make_capture_kcp(conv, msg_cfg);
    msg_tx
        .input(
            &CkcpSegment {
                conv,
                cmd: CKCP_CMD_WINS,
                frg: 0,
                wnd: 300,
                ts: 0,
                sn: 0,
                una: 0,
                payload: Vec::new(),
            }
            .encode(),
        )
        .unwrap();

    let payload_4: Vec<u8> = (0..(4 * mss)).map(|i| (i & 0xFF) as u8).collect();
    msg_tx.send(&payload_4).unwrap();
    msg_tx.send(b"single").unwrap();
    msg_tx.update(20).await.unwrap();

    let dgrams = take_datagrams(&out_tx);
    let mut push_segs = Vec::new();
    for d in &dgrams {
        assert!(d.len() <= mtu as usize, "datagram {} exceeds mtu {mtu}", d.len());
        for seg in decode_ckcp_datagram(d) {
            if seg.cmd == CKCP_CMD_PUSH {
                push_segs.push(seg);
            }
        }
        msg_rx.input(d).unwrap();
    }
    assert_eq!(push_segs.len(), 5);
    assert_eq!(push_segs.iter().map(|s| s.frg).collect::<Vec<_>>(), vec![3, 2, 1, 0, 0]);
    assert_eq!(push_segs.iter().map(|s| s.sn).collect::<Vec<_>>(), vec![0, 1, 2, 3, 4]);
    assert_eq!(msg_rx.recv().unwrap(), payload_4);
    assert_eq!(msg_rx.recv().unwrap(), b"single");

    // 消息模式最大 255 分片边界：frg 从 254 严格递减至 0；255*mss+1 必须拒绝
    let max_payload: Vec<u8> = (0..(255 * mss)).map(|i| ((i * 7) & 0xFF) as u8).collect();
    assert!(msg_tx.send(&vec![0u8; 255 * mss + 1]).is_err());
    msg_tx.send(&max_payload).unwrap();
    msg_tx.update(40).await.unwrap();
    let max_dgrams = take_datagrams(&out_tx);
    let max_segs: Vec<_> = max_dgrams
        .iter()
        .flat_map(|d| decode_ckcp_datagram(d))
        .filter(|s| s.cmd == CKCP_CMD_PUSH)
        .collect();
    assert_eq!(max_segs.len(), 255);
    assert_eq!(
        max_segs.iter().map(|s| s.frg).collect::<Vec<_>>(),
        (0..=254u8).rev().collect::<Vec<_>>()
    );
    for d in &max_dgrams {
        msg_rx.input(d).unwrap();
    }
    assert_eq!(msg_rx.recv().unwrap(), max_payload);

    // 2. 流模式：超过 255 分片仍可发送，且所有 PUSH 段 frg 恒为 0
    let stream_cfg = KcpConfig { mtu, ..KcpConfig::stream_mode() };
    let stream_cfg = KcpConfig { snd_wnd: 300, rcv_wnd: 300, ..stream_cfg };
    let (mut st_tx, out_st) = make_capture_kcp(conv, stream_cfg.clone());
    let (mut st_rx, _) = make_capture_kcp(conv, stream_cfg);
    st_tx
        .input(
            &CkcpSegment {
                conv,
                cmd: CKCP_CMD_WINS,
                frg: 0,
                wnd: 300,
                ts: 0,
                sn: 0,
                una: 0,
                payload: Vec::new(),
            }
            .encode(),
        )
        .unwrap();

    let stream_payload: Vec<u8> = (0..(275 * mss + 13)).map(|i| ((i * 13) & 0xFF) as u8).collect();
    st_tx.send(&stream_payload).unwrap();
    st_tx.update(20).await.unwrap();
    let st_dgrams = take_datagrams(&out_st);
    let st_segs: Vec<_> = st_dgrams
        .iter()
        .flat_map(|d| {
            assert!(d.len() <= mtu as usize);
            decode_ckcp_datagram(d)
        })
        .filter(|s| s.cmd == CKCP_CMD_PUSH)
        .collect();
    assert_eq!(st_segs.len(), 276);
    assert!(st_segs.iter().all(|s| s.frg == 0 && s.payload.len() <= mss));
    for d in &st_dgrams {
        st_rx.input(d).unwrap();
    }
    assert_eq!(st_rx.recv().unwrap(), stream_payload);
}

#[tokio::test]
async fn coalesced_output_respects_mtu_limit_and_conv_mismatch_ignored() {
    let conv = 0x55AA_33CC;
    let mtu = 128u32;
    let cfg = KcpConfig { mtu, ..KcpConfig::fast_mode_with_wnd(64, 64) };
    let (mut kcp, out) = make_capture_kcp(conv, cfg);

    // 异构 conv 的标准 C-KCP 报文不得被消费或污染连接状态
    let foreign = CkcpSegment {
        conv: conv ^ 0xFFFF_FFFF,
        cmd: CKCP_CMD_PUSH,
        frg: 0,
        wnd: 64,
        ts: 10,
        sn: 0,
        una: 0,
        payload: b"wrong-conv".to_vec(),
    }
    .encode();
    kcp.input(&foreign).unwrap();
    assert!(!kcp.peer_seen);
    assert_eq!(kcp.rcv_nxt, 0);
    assert_eq!(kcp.rmt_wnd, 0);
    assert!(kcp.recv().is_err());

    // 开放窗口后连续发送多条小消息，验证合包拆界严格遵守 <= mtu 且每段均可独立解码还原
    kcp.input(
        &CkcpSegment {
            conv,
            cmd: CKCP_CMD_WINS,
            frg: 0,
            wnd: 64,
            ts: 10,
            sn: 0,
            una: 0,
            payload: Vec::new(),
        }
        .encode(),
    )
    .unwrap();
    for i in 0..10u8 {
        kcp.send(&[i; 20]).unwrap();
    }
    kcp.update(20).await.unwrap();

    let dgrams = take_datagrams(&out);
    assert!(
        dgrams.len() >= 2 && dgrams.len() < 10,
        "expected multi-segment coalescing across datagrams"
    );
    let mut decoded_pushes = Vec::new();
    for d in &dgrams {
        assert!(d.len() <= mtu as usize, "datagram {} exceeds mtu {mtu}", d.len());
        for seg in decode_ckcp_datagram(d) {
            assert_eq!(seg.conv, conv);
            if seg.cmd == CKCP_CMD_PUSH {
                decoded_pushes.push(seg);
            }
        }
    }
    assert_eq!(decoded_pushes.len(), 10);
    for (i, seg) in decoded_pushes.iter().enumerate() {
        assert_eq!(seg.sn, i as u32);
        assert_eq!(seg.frg, 0);
        assert_eq!(seg.payload, vec![i as u8; 20]);
    }
}

#[tokio::test]
async fn ack_echoes_peer_push_ts_golden_vector_across_clock_skew_and_wrap() {
    let conv = 0x0102_0304;
    let cfg = KcpConfig { rcv_wnd: 64, ..KcpConfig::fast_mode() };
    let (mut kcp, out) = make_capture_kcp(conv, cfg);

    // 本地时钟处于 1_000_000ms，与对端携带的 3 个 PUSH.ts 存在大幅偏移及 u32::MAX 回绕
    let mut coalesced = Vec::new();
    for (sn, peer_ts) in [(0u32, 0x0000_1234u32), (1, 0xFFFF_FFFC), (2, 0x0000_0005)] {
        coalesced.extend_from_slice(
            &CkcpSegment {
                conv,
                cmd: CKCP_CMD_PUSH,
                frg: 0,
                wnd: 64,
                ts: peer_ts,
                sn,
                una: 0,
                payload: vec![sn as u8],
            }
            .encode(),
        );
    }
    kcp.input(&coalesced).unwrap();
    for sn in 0..3u8 {
        assert_eq!(kcp.recv().unwrap(), vec![sn]);
    }

    kcp.update(1_000_000).await.unwrap();
    let dgrams = take_datagrams(&out);
    assert_eq!(dgrams.len(), 1);
    let (frames, remainder) = dgrams[0].as_chunks::<CKCP_HEADER_LEN>();
    assert!(remainder.is_empty());
    let raw_ack_frames: Vec<&[u8; CKCP_HEADER_LEN]> =
        frames.iter().filter(|f| f[4] == CKCP_CMD_ACK).collect();
    assert_eq!(raw_ack_frames.len(), 3);

    // 手工按 skywind3000/kcp 24B 小端布局核对每条 ACK 字节流：
    // conv=0x01020304, cmd=82(0x52), frg=0, wnd=64(0x0040), una=3, len=0
    let expected_ack_0: [u8; 24] = [
        0x04, 0x03, 0x02, 0x01, // conv LE
        0x52, 0x00, // cmd=ACK(82), frg=0
        0x40, 0x00, // wnd=64 LE
        0x34, 0x12, 0x00, 0x00, // ts=0x00001234 LE (原样回显对端 PUSH.ts)
        0x00, 0x00, 0x00, 0x00, // sn=0 LE
        0x03, 0x00, 0x00, 0x00, // una=3 LE
        0x00, 0x00, 0x00, 0x00, // len=0 LE
    ];
    let expected_ack_1: [u8; 24] = [
        0x04, 0x03, 0x02, 0x01, // conv LE
        0x52, 0x00, // cmd=ACK(82), frg=0
        0x40, 0x00, // wnd=64 LE
        0xFC, 0xFF, 0xFF, 0xFF, // ts=0xFFFFFFFC LE (回绕前对端 PUSH.ts)
        0x01, 0x00, 0x00, 0x00, // sn=1 LE
        0x03, 0x00, 0x00, 0x00, // una=3 LE
        0x00, 0x00, 0x00, 0x00, // len=0 LE
    ];
    let expected_ack_2: [u8; 24] = [
        0x04, 0x03, 0x02, 0x01, // conv LE
        0x52, 0x00, // cmd=ACK(82), frg=0
        0x40, 0x00, // wnd=64 LE
        0x05, 0x00, 0x00, 0x00, // ts=0x00000005 LE (回绕后对端 PUSH.ts)
        0x02, 0x00, 0x00, 0x00, // sn=2 LE
        0x03, 0x00, 0x00, 0x00, // una=3 LE
        0x00, 0x00, 0x00, 0x00, // len=0 LE
    ];

    assert_eq!(raw_ack_frames[0], &expected_ack_0);
    assert_eq!(raw_ack_frames[1], &expected_ack_1);
    assert_eq!(raw_ack_frames[2], &expected_ack_2);
}
