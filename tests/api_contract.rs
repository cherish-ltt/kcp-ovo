//! 黑盒测试：公开类型的行为契约
//!
//! 覆盖错误类型的分类/展示、命令字编解码、数据包编解码边界、
//! 以及队列容器的公开语义。这些都是使用者会直接接触的 API 表面。

mod common;

use kcp_ovo::core::kcp::Kcp;
use kcp_ovo::error::{IncompleteDataType, KcpErrorKind};
use kcp_ovo::helper::{KcpPacket, KcpPacketHeader};
use kcp_ovo::queue::{KcpDeque, Segment};
use kcp_ovo::{KcpCmd, KcpConfig, KcpError};

// 集成测试作为下游 crate，必须能够自行选择全局分配器。
#[global_allocator]
static ALLOCATOR: std::alloc::System = std::alloc::System;

// ===== 错误类型 =====

/// 每个错误变体都能映射到独立的分类
#[test]
fn every_error_has_distinct_kind() {
    let cases = [
        (KcpError::InvalidCommand(99), KcpErrorKind::InvalidCommand),
        (KcpError::BufferTooSmall, KcpErrorKind::BufferTooSmall),
        (KcpError::QueueEmpty, KcpErrorKind::QueueEmpty),
        (KcpError::IncompleteData(IncompleteDataType::Header), KcpErrorKind::IncompleteData),
        (KcpError::InvalidSequence, KcpErrorKind::InvalidSequence),
        (KcpError::InvalidConfig("x".into()), KcpErrorKind::InvalidConfig),
        (KcpError::OutputNotSet, KcpErrorKind::OutputNotSet),
        (KcpError::IoError("x".into()), KcpErrorKind::IoError),
        (KcpError::NoAddress, KcpErrorKind::NoAddress),
        (KcpError::TimedOut, KcpErrorKind::TimedOut),
    ];
    for (err, expected) in cases {
        assert_eq!(err.kind(), expected, "错误 {err:?} 的分类不匹配");
    }
}

/// 所有错误都必须能 Display，且非空
#[test]
fn every_error_is_displayable() {
    let errors = [
        KcpError::InvalidCommand(7),
        KcpError::BufferTooSmall,
        KcpError::QueueEmpty,
        KcpError::IncompleteData(IncompleteDataType::Payload),
        KcpError::InvalidSequence,
        KcpError::InvalidConfig("bad".into()),
        KcpError::OutputNotSet,
        KcpError::IoError("io".into()),
        KcpError::NoAddress,
        KcpError::TimedOut,
    ];
    for err in errors {
        let text = err.to_string();
        assert!(!text.is_empty(), "错误 {err:?} 的 Display 为空");
    }
}

/// 错误实现了 std::error::Error，可接入常规错误处理链
#[test]
fn error_implements_std_error() {
    fn assert_error<E: std::error::Error>(_: &E) {}
    assert_error(&KcpError::QueueEmpty);
}

/// io::Error 可以转换成 KcpError
#[test]
fn io_error_converts() {
    let io = std::io::Error::other("boom");
    let err: KcpError = io.into();
    assert_eq!(err.kind(), KcpErrorKind::IoError);
}

/// IncompleteDataType 的四种取值都有可读描述
#[test]
fn incomplete_data_type_display() {
    for t in [
        IncompleteDataType::Header,
        IncompleteDataType::Payload,
        IncompleteDataType::PayloadWaitForFrg,
        IncompleteDataType::PayloadErr,
    ] {
        assert!(!t.to_string().is_empty());
    }
}

// ===== 命令字 =====

/// 命令字与字节值双向一致
#[test]
fn command_roundtrip() {
    for cmd in [KcpCmd::Push, KcpCmd::Ack, KcpCmd::Wask, KcpCmd::Wins] {
        let b: u8 = cmd.into();
        assert_eq!(KcpCmd::try_from(b).unwrap(), cmd);
        let n: u32 = cmd.into();
        assert_eq!(n, b as u32);
    }
}

/// 四个命令字的字节值符合协议约定
#[test]
fn command_wire_values() {
    assert_eq!(u8::from(KcpCmd::Push), 81);
    assert_eq!(u8::from(KcpCmd::Ack), 82);
    assert_eq!(u8::from(KcpCmd::Wask), 83);
    assert_eq!(u8::from(KcpCmd::Wins), 84);
}

/// 非法命令字必须被拒绝
#[test]
fn invalid_command_rejected() {
    for bad in [0u8, 1, 80, 85, 255] {
        assert_eq!(KcpCmd::try_from(bad).unwrap_err(), KcpError::InvalidCommand(bad as u32));
    }
}

// ===== 数据包编解码 =====

/// 头部编码后能原样解析回来，且与原版 C KCP 的 24 字节小端序逐字节一致
#[test]
fn header_roundtrip() {
    let header =
        KcpPacketHeader::new(0xDEAD_BEEF, KcpCmd::Ack, 3, 0x0102, 0x1122_3344, 42, 40, 128);
    let encoded = header.to_bytes().unwrap();
    assert_eq!(encoded.len(), 24);
    assert_eq!(
        encoded,
        [
            0xEF, 0xBE, 0xAD, 0xDE, // conv (le)
            82,   // cmd = Ack
            3,    // frg
            0x02, 0x01, // wnd (le)
            0x44, 0x33, 0x22, 0x11, // ts (u32 le)
            42, 0, 0, 0, // sn (le)
            40, 0, 0, 0, // una (le)
            128, 0, 0, 0, // len (le)
        ]
    );
    let mut buf = encoded.as_slice();
    let (parsed, rest) = KcpPacketHeader::from_bytes(&mut buf).unwrap();
    assert_eq!(parsed, header);
    assert!(rest.is_empty());
}

/// 32 位时间戳跨 u32::MAX 回绕时仍可正确往返编码和计算相对差值
#[test]
fn header_timestamp_u32_wraparound() {
    let ts = u32::MAX - 10;
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 1, ts, 0, 0, 0);
    let encoded = header.to_bytes().unwrap();
    let mut buf = encoded.as_slice();
    let (parsed, _) = KcpPacketHeader::from_bytes(&mut buf).unwrap();
    assert_eq!(parsed.ts, ts);
}

/// 完整包解析应同时带回头部与负载
#[test]
fn packet_roundtrip_with_payload() {
    let payload = b"hello-kcp";
    let header = KcpPacketHeader::new(7, KcpCmd::Push, 0, 512, 1000, 9, 8, payload.len() as u32);
    let packet = KcpPacket::new_with_data(header, payload.to_vec());
    let encoded = packet.to_bytes().unwrap();
    let mut buf = encoded.as_slice();
    let parsed = KcpPacket::from_bytes(&mut buf).unwrap();
    assert_eq!(parsed.header, header);
    assert_eq!(parsed.data.as_slice(), payload);
}

/// 声明长度大于实际负载时必须报错
#[test]
fn packet_short_payload_errors() {
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 1, 0, 0, 0, 100);
    let err = KcpPacket::from_header_and_data(header, &[1, 2, 3]).unwrap_err();
    assert_eq!(err, KcpError::IncompleteData(IncompleteDataType::Payload));
}

#[test]
fn packet_from_header_limits_payload_to_declared_length() {
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 1, 0, 0, 0, 1);
    let packet = KcpPacket::from_header_and_data(header, b"AB").unwrap();
    assert_eq!(&packet.data[..], b"A");
}

#[test]
fn packet_parsing_owns_payload_and_preserves_remaining_input() {
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, 0, 0, 4);
    let mut encoded = KcpPacket::new_with_data(header, b"dataextra".to_vec()).to_bytes().unwrap();
    let mut input = encoded.as_slice();
    let (parsed, rest) = KcpPacketHeader::from_bytes(&mut input).unwrap();
    assert_eq!(parsed, header);
    assert_eq!(input, b"dataextra");
    assert_eq!(rest.as_ptr(), encoded[24..].as_ptr());
    let packet = KcpPacket::from_bytes(&mut encoded.as_slice()).unwrap();
    assert_eq!(&packet.data[..], b"data");
    assert_ne!(packet.data.as_ptr(), input.as_ptr());
    encoded.fill(0);
    drop(encoded);
    assert_eq!(&packet.data[..], b"data");
}

#[test]
fn packet_construction_moves_owned_payload() {
    let data = b"owned".to_vec();
    let pointer = data.as_ptr();
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, 0, 0, data.len() as u32);
    let packet = KcpPacket::new_with_data(header, data);
    assert_eq!(packet.data.as_ptr(), pointer);
    let segment = Segment::new(packet);
    assert_eq!(segment.get_data().as_ptr(), pointer);

    let data = b"builder".to_vec();
    let pointer = data.as_ptr();
    let packet = kcp_ovo::helper::PacketBuilder::new(1).data(data).build();
    assert_eq!(packet.data.as_ptr(), pointer);
}

#[test]
fn short_packet_payload_preserves_header_advancement() {
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, 0, 0, 5);
    let encoded = KcpPacket::new_with_data(header, b"short"[..2].to_vec()).to_bytes().unwrap();
    let mut input = encoded.as_slice();
    assert_eq!(
        KcpPacket::from_bytes(&mut input).unwrap_err(),
        KcpError::IncompleteData(IncompleteDataType::Payload)
    );
    assert_eq!(input, &encoded[24..]);
}

#[test]
fn single_segment_recv_reuses_owned_payload() {
    for config in [KcpConfig::fast_mode(), KcpConfig::stream_mode()] {
        let mut kcp = Kcp::new(1, config).unwrap();
        let packet = make_seg(0).kcp_packet.to_bytes().unwrap();
        kcp.input(&packet).unwrap();
        let pointer = kcp.rcv_queue.front().unwrap().kcp_packet.data.as_ptr();
        let data = kcp.recv().unwrap();
        assert_eq!(&data[..], b"data");
        assert_eq!(data.as_ptr(), pointer);
        assert_eq!(kcp.nrcv_que, 0);
        assert!(kcp.rcv_queue.is_empty());
        assert_eq!(kcp.recv().unwrap_err(), KcpError::QueueEmpty);
    }
}

#[test]
fn borrowed_input_owns_payload_after_caller_reuses_buffer() {
    let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
    let mut packet = make_seg(0).kcp_packet.to_bytes().unwrap().to_vec();
    kcp.input(&packet).unwrap();
    packet.fill(0);
    drop(packet);
    assert_eq!(&kcp.recv().unwrap()[..], b"data");
}

#[test]
fn queued_single_segment_messages_move_each_payload() {
    let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
    for sn in 0..3 {
        kcp.input(&make_seg(sn).kcp_packet.to_bytes().unwrap()).unwrap();
    }
    for remaining in (0..3).rev() {
        let pointer = kcp.rcv_queue.front().unwrap().kcp_packet.data.as_ptr();
        let data = kcp.recv().unwrap();
        assert_eq!(data, b"data");
        assert_eq!(data.as_ptr(), pointer);
        assert_eq!(kcp.nrcv_que, remaining);
    }
}

#[test]
fn single_segment_recv_promotes_backlog_before_reopening_window() {
    for stream_mode in [false, true] {
        let mut kcp =
            Kcp::new(1, KcpConfig { rcv_wnd: 1, stream_mode, ..KcpConfig::fast_mode() }).unwrap();
        for sn in 0..2 {
            kcp.input(&make_seg(sn).kcp_packet.to_bytes().unwrap()).unwrap();
        }
        assert_eq!((kcp.nrcv_que, kcp.nrcv_buf), (1, 1));
        assert_eq!(&kcp.recv().unwrap()[..], b"data");
        assert_eq!((kcp.nrcv_que, kcp.nrcv_buf, kcp.rcv_nxt), (1, 0, 2));
        assert_eq!(kcp.probe & kcp_ovo::helper::IKCP_ASK_TELL, 0);
        assert_eq!(&kcp.recv().unwrap()[..], b"data");
        assert_eq!((kcp.nrcv_que, kcp.nrcv_buf), (0, 0));
        assert_ne!(kcp.probe & kcp_ovo::helper::IKCP_ASK_TELL, 0);
    }
}

#[test]
fn kcp_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Kcp>();
}

/// 不足一个头部长度就解析必须报错
#[test]
fn packet_truncated_header_errors() {
    for len in [0usize, 1, 23] {
        let data = vec![0u8; len];
        let mut buf = data.as_slice();
        let err = KcpPacketHeader::from_bytes(&mut buf).unwrap_err();
        assert_eq!(err, KcpError::IncompleteData(IncompleteDataType::Header));
        assert_eq!(buf, data.as_slice());
    }
}

// ===== 队列容器 =====

/// KcpDeque 保持 FIFO 语义
#[test]
fn deque_fifo_order() {
    let mut q = KcpDeque::new();
    assert!(q.is_empty());
    for i in 0..5u32 {
        q.push_back(make_seg(i));
    }
    assert_eq!(q.len(), 5);
    for i in 0..5u32 {
        assert_eq!(q.pop_front().unwrap().kcp_packet.header.sn, i);
    }
    assert!(q.is_empty());
    assert!(q.pop_front().is_none());
}

/// push_front / pop_back 组合符合双端队列语义
#[test]
fn deque_both_ends() {
    let mut q = KcpDeque::new();
    q.push_back(make_seg(1));
    q.push_front(make_seg(0));
    assert_eq!(q.front().unwrap().kcp_packet.header.sn, 0);
    assert_eq!(q.back().unwrap().kcp_packet.header.sn, 1);
    assert_eq!(q.pop_back().unwrap().kcp_packet.header.sn, 1);
    assert_eq!(q.pop_front().unwrap().kcp_packet.header.sn, 0);
}

/// 队列上的可变访问可以就地修改元素
#[test]
fn deque_mutation_via_front_mut() {
    let mut q = KcpDeque::new();
    q.push_back(make_seg(0));
    q.front_mut().unwrap().xmit = 9;
    q.back_mut().unwrap().fastack = 4;
    let seg = q.front().unwrap();
    assert_eq!(seg.xmit, 9);
    assert_eq!(seg.fastack, 4);
}

/// get_mut 能按索引取到可变引用
#[test]
fn deque_get_mut() {
    let mut q = KcpDeque::new();
    for i in 0..3u32 {
        q.push_back(make_seg(i));
    }
    q.get_mut(1).unwrap().rto = 777;
    assert_eq!(q.get_mut(1).unwrap().rto, 777);
}

/// Segment 的字段默认值与大小计算
#[test]
fn segment_defaults_and_size() {
    let seg = make_seg(5);
    assert_eq!(seg.xmit, 0);
    assert_eq!(seg.fastack, 0);
    assert_eq!(seg.rto, 0);
    assert_eq!(seg.resendts, 0);
    let len = seg.kcp_packet.data.len();
    assert_eq!(seg.size(), 24 + len);
    assert_eq!(seg.get_conv(), 1);
    assert_eq!(seg.get_cmd(), KcpCmd::Push);
}

fn make_seg(sn: u32) -> Segment {
    let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, sn, 0, 4);
    Segment::new_with_header_and_data(header, b"data").unwrap()
}

// ===== Kcp 公开状态 =====

/// 流模式与非流模式下 mss 计算一致
#[test]
fn mss_independent_of_mode() {
    let a = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
    let b = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
    assert_eq!(a.mss, b.mss);
    assert_eq!(a.mss, a.mtu - 24);
}

/// 自定义 mtu 会同步影响 mss
#[test]
fn custom_mtu_reflected_in_mss() {
    let kcp = Kcp::new(1, KcpConfig { mtu: 1200, ..KcpConfig::default() }).unwrap();
    assert_eq!(kcp.mtu, 1200);
    assert_eq!(kcp.mss, 1176);
}

/// normal_mode 应等价于 Default
#[test]
fn normal_mode_equals_default() {
    let m = KcpConfig::normal_mode();
    let d = KcpConfig::default();
    assert_eq!(m.mtu, d.mtu);
    assert_eq!(m.interval, d.interval);
    assert_eq!(m.nodelay, d.nodelay);
    assert_eq!(m.fastresend, d.fastresend);
    assert_eq!(m.nocwnd, d.nocwnd);
    assert_eq!(m.snd_wnd, d.snd_wnd);
    assert_eq!(m.rcv_wnd, d.rcv_wnd);
    assert_eq!(m.stream_mode, d.stream_mode);
}

/// iter_mut 允许就地修改队列内所有元素
#[test]
fn deque_iter_mut_visits_all() {
    let mut q = KcpDeque::new();
    for i in 0..4u32 {
        q.push_back(make_seg(i));
    }
    for seg in q.iter_mut() {
        seg.rto = 1234;
    }
    assert!(q.iter().all(|s| s.rto == 1234));
    assert_eq!(q.iter().count(), 4);
}

/// 窗口配置应被如实反映到实例状态
#[test]
fn window_config_applied() {
    let kcp = Kcp::new(1, KcpConfig::fast_mode_with_wnd(256, 512)).unwrap();
    assert_eq!(kcp.snd_wnd, 256);
    assert_eq!(kcp.rcv_wnd, 512);
}

// ===== 根重导出、Config Builder、send_owned 零拷贝与 Error 判定 =====

/// 根路径直接重导出 `Kcp` 与 `KcpErrorKind`，且与原路径完全等价
#[test]
fn root_reexports_match_original_paths() {
    let kcp: kcp_ovo::Kcp = kcp_ovo::Kcp::new(42, kcp_ovo::KcpConfig::fast_mode()).unwrap();
    let _: Kcp = kcp;
    let kind: kcp_ovo::KcpErrorKind = KcpError::TimedOut.kind();
    assert_eq!(kind, KcpErrorKind::TimedOut);
}

/// `KcpConfig` 链式 Builder 方法可逐项定制且与结构体字段等价
#[test]
fn kcp_config_builder_and_max_message_size() {
    let cfg = KcpConfig::default()
        .with_mtu(1200)
        .with_interval(15)
        .with_nodelay(true)
        .with_fastresend(3)
        .with_nocwnd(true)
        .with_wnd(128, 256)
        .with_stream_mode(false);
    assert_eq!(cfg.mtu, 1200);
    assert_eq!(cfg.interval, 15);
    assert!(cfg.nodelay);
    assert_eq!(cfg.fastresend, 3);
    assert!(cfg.nocwnd);
    assert_eq!((cfg.snd_wnd, cfg.rcv_wnd), (128, 256));
    assert!(!cfg.stream_mode);
    assert_eq!(cfg.max_message_size(), Some((1200 - 24) * 255));

    assert_eq!(cfg.clone().with_stream_mode(true).max_message_size(), None);
    assert_eq!(cfg.clone().with_mtu(24).max_message_size(), None);
    assert_eq!(cfg.clone().with_mtu(0).max_message_size(), None);
    assert_eq!(cfg.with_mtu(25).max_message_size(), Some(255));
}

/// 底层 `Kcp::send_owned` 在消息模式单段路径下零拷贝移交原缓冲区，多段/流模式/超限语义与 `send` 一致
#[test]
fn kcp_send_owned_moves_single_segment_and_validates_bounds() {
    let mut kcp = Kcp::new(1, KcpConfig::fast_mode().with_mtu(1200)).unwrap();
    let owned = vec![0xABu8; 512];
    let original_ptr = owned.as_ptr();
    assert_eq!(kcp.send_owned(owned).unwrap(), 512);
    assert_eq!(kcp.nsnd_que, 1);
    assert_eq!(kcp.snd_queue.front().unwrap().kcp_packet.data.as_ptr(), original_ptr);

    // 多段消息正确分片并递减 frg
    let multi = vec![0xCDu8; kcp.mss as usize * 2 + 17];
    assert_eq!(kcp.send_owned(multi).unwrap(), kcp.mss as usize * 2 + 17);
    assert_eq!(kcp.nsnd_que, 4);

    // 超过单条消息上限的载荷被拒绝且不污染队列
    let max_size = KcpConfig::fast_mode().with_mtu(1200).max_message_size().unwrap();
    let err = kcp.send_owned(vec![0u8; max_size + 1]).unwrap_err();
    assert!(err.is_invalid_config());
    assert_eq!(kcp.nsnd_que, 4);

    // 空载荷合法返回 0 且不入队
    assert_eq!(kcp.send_owned(Vec::new()).unwrap(), 0);
    assert_eq!(kcp.nsnd_que, 4);

    // 流模式不设 255 分片上限
    let mut stream_kcp = Kcp::new(1, KcpConfig::stream_mode().with_mtu(128)).unwrap();
    let large = vec![0x55u8; stream_kcp.mss as usize * 260];
    assert_eq!(stream_kcp.send_owned(large).unwrap(), stream_kcp.mss as usize * 260);
    assert_eq!(stream_kcp.nsnd_que, 260);
}

/// `KcpError` 判定辅助方法与各变体语义保持一致
#[test]
fn error_helper_predicates_match_variants() {
    assert!(KcpError::TimedOut.is_timeout());
    assert!(KcpError::TimedOut.is_retryable());
    assert!(!KcpError::TimedOut.is_disconnected());
    assert!(!KcpError::TimedOut.is_invalid_config());

    let cfg_err = KcpError::InvalidConfig("bad mtu".into());
    assert!(cfg_err.is_invalid_config());
    assert!(!cfg_err.is_retryable());
    assert!(!cfg_err.is_disconnected());
    assert!(!cfg_err.is_timeout());

    assert!(KcpError::QueueEmpty.is_retryable());
    assert!(KcpError::IncompleteData(IncompleteDataType::PayloadWaitForFrg).is_retryable());
    assert!(!KcpError::IncompleteData(IncompleteDataType::Header).is_retryable());
    assert!(!KcpError::IncompleteData(IncompleteDataType::PayloadErr).is_retryable());

    for msg in [
        "Not connected",
        "stream worker stopped",
        "listener worker stopped",
        "stream closed",
        "listener closed",
        "Listener closed",
        "session unavailable",
        "Connection lost due to too many retransmissions",
    ] {
        let err = KcpError::IoError(msg.into());
        assert!(err.is_disconnected(), "应将 `{msg}` 判定为断开");
        assert!(!err.is_retryable(), "断开错误 `{msg}` 不应判定为可重试");
    }

    for msg in [
        "stream try send err:no available capacity",
        "stream try recv err:receiving on an empty channel",
        "diagnostics unavailable: try_lock failed because the operation would block",
    ] {
        let err = KcpError::IoError(msg.into());
        assert!(err.is_retryable(), "瞬态错误 `{msg}` 应判定为可重试");
        assert!(!err.is_disconnected(), "瞬态错误 `{msg}` 不应判定为断开");
    }

    let timeout_io = KcpError::IoError("UDP output timed out".into());
    assert!(timeout_io.is_timeout());
    assert!(timeout_io.is_retryable());
    assert!(!timeout_io.is_disconnected());
}
