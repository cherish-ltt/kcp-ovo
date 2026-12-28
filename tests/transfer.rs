//! 黑盒测试：基础传输正确性
//!
//! 覆盖真实使用场景下的数据完整性、大小边界、双向并发与多轮对话。

mod common;

use common::stress::{Rendezvous, Sink, control_packet};
use common::{Net, Rng, Sim, assert_same};
use kcp_ovo::KcpConfig;
use kcp_ovo::error::{IncompleteDataType, KcpError, KcpErrorKind};
use kcp_ovo::helper::KcpCmd;

#[tokio::test]
async fn maximum_message_survives_loss_and_blackout() {
    for mtu in [25, 128, 1400] {
        let config = KcpConfig { mtu, ..KcpConfig::fast_mode_with_wnd(255, 255) };
        let net = Net::loss(0.05)
            .with_delay(5)
            .with_jitter(3)
            .with_reorder(0.2, 0.1)
            .with_blackout(30, 300);
        let mut sim = Sim::new(config, net, 0x2550 + u64::from(mtu));
        let payload = Rng::new(0x2550).bytes((mtu as usize - 24) * 255);
        let expected = vec![payload, b"after maximum message".to_vec()];
        for message in &expected {
            assert_eq!(sim.a.borrow_mut().send(message).unwrap(), message.len());
        }
        let total = expected.iter().map(Vec::len).sum();
        let mut transfer = Rendezvous::new(&mut sim, total, 0);
        assert!(transfer.run(30_000).await, "mtu={mtu}: maximum message stalled");
        assert!(transfer.ticks() > 330, "transfer did not span the blackout");
        assert_eq!(transfer.messages_a_to_b(), expected, "mtu={mtu}");
        drop(transfer);
        sim.run(1000).await.unwrap();
        assert!(sim.b_messages().is_empty(), "late duplicates were delivered");
    }
}

#[tokio::test]
async fn rejected_send_preserves_pending_and_subsequent_messages() {
    for mtu in [25, 128, 1400] {
        let config = KcpConfig { mtu, ..KcpConfig::fast_mode_with_wnd(32, 64) };
        let mut sim = Sim::new(config, Net::loss(0.1).with_delay(5), 0x2560 + u64::from(mtu));
        let expected = vec![b"before rejection".to_vec(), b"after rejection".to_vec()];
        sim.a.borrow_mut().send(&expected[0]).unwrap();
        sim.tick().await.unwrap();
        let pending = sim.a.borrow().waitsnd();
        let oversized = vec![0xFF; (mtu as usize - 24) * 255 + 1];
        for _ in 0..3 {
            let error = sim.a.borrow_mut().send(&oversized).unwrap_err();
            assert_eq!(error.kind(), KcpErrorKind::InvalidConfig);
            assert_eq!(sim.a.borrow_mut().send(&[]).unwrap(), 0);
            assert_eq!(sim.a.borrow().waitsnd(), pending);
        }
        sim.a.borrow_mut().send(&expected[1]).unwrap();
        let total = expected.iter().map(Vec::len).sum();
        let mut transfer = Rendezvous::new(&mut sim, total, 0);
        assert!(transfer.run(10_000).await, "mtu={mtu}: rejected send broke delivery");
        assert_eq!(transfer.messages_a_to_b(), expected, "mtu={mtu}");
    }
}

#[tokio::test]
async fn repeated_peek_and_incomplete_recv_preserve_message_boundaries() {
    let config = KcpConfig { mtu: 128, ..KcpConfig::fast_mode() };
    let mss = (config.mtu as usize) - kcp_ovo::helper::IKCP_OVERHEAD;
    let mut sender = Sink::new(config.clone());
    let receiver = Sink::new(config);
    let first = Rng::new(0x2570).bytes(mss * 2 + mss / 2);
    let second = vec![b's'; mss];
    sender.kcp.borrow_mut().input(&control_packet(1, KcpCmd::Wins, 128)).unwrap();
    sender.kcp.borrow_mut().send(&first).unwrap();
    sender.kcp.borrow_mut().send(&second).unwrap();
    sender.update(0).await.unwrap();
    let packets = sender.emitted();
    assert_eq!(packets.len(), 4);
    for index in [0, 2, 3] {
        receiver.kcp.borrow_mut().input(&packets[index]).unwrap();
    }
    let incomplete = KcpError::IncompleteData(IncompleteDataType::PayloadWaitForFrg);
    for _ in 0..5 {
        assert_eq!(receiver.kcp.borrow().peeksize(), Err(incomplete.clone()));
        assert_eq!(receiver.kcp.borrow_mut().recv(), Err(incomplete.clone()));
    }
    receiver.kcp.borrow_mut().input(&packets[1]).unwrap();
    for expected in [&first[..], &second[..]] {
        for _ in 0..5 {
            assert_eq!(receiver.kcp.borrow().peeksize().unwrap(), expected.len());
        }
        assert_eq!(&receiver.kcp.borrow_mut().recv().unwrap()[..], expected);
    }
    assert_eq!(receiver.kcp.borrow().peeksize(), Err(KcpError::QueueEmpty));
    assert_eq!(receiver.kcp.borrow_mut().recv(), Err(KcpError::QueueEmpty));
}

/// 小消息在干净链路上应完整送达
#[tokio::test]
async fn small_message_roundtrip() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 1);
    let payload = b"kcp-ovo hello world".to_vec();
    sim.a.borrow_mut().send(&payload).unwrap();

    let got = sim.drain_a_to_b(200).await.unwrap();
    assert_same(&got, &payload);
}

/// 恰好等于 MSS 的单段边界
#[tokio::test]
async fn exactly_one_mss() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 2);
    let mss = sim.a.borrow().mss as usize;
    let payload = Rng::new(2).bytes(mss);
    sim.a.borrow_mut().send(&payload).unwrap();
    assert_eq!(sim.a.borrow().waitsnd(), 1, "MSS 长度应只切出 1 段");

    let got = sim.drain_a_to_b(200).await.unwrap();
    assert_same(&got, &payload);
}

/// MSS + 1 字节应切成 2 段，且尾段只有 1 字节
#[tokio::test]
async fn mss_plus_one() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 3);
    let mss = sim.a.borrow().mss as usize;
    let payload = Rng::new(3).bytes(mss + 1);
    sim.a.borrow_mut().send(&payload).unwrap();
    assert_eq!(sim.a.borrow().waitsnd(), 2);

    let got = sim.drain_a_to_b(400).await.unwrap();
    assert_same(&got, &payload);
}

/// 空数据不应产生任何段，也不应报错
#[tokio::test]
async fn empty_send_is_noop() {
    let sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 4);
    let n = sim.a.borrow_mut().send(&[]).unwrap();
    assert_eq!(n, 0);
    assert_eq!(sim.a.borrow().waitsnd(), 0);
}

/// 多字节内容的完整性：逐字节可区分，确保没有错位/覆盖
#[tokio::test]
async fn payload_bytes_are_bit_exact() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 5);
    let mss = sim.a.borrow().mss as usize;
    let mut payload = Vec::new();
    for i in 0..(mss * 3 + 17) {
        payload.push((i % 251) as u8);
    }
    sim.a.borrow_mut().send(&payload).unwrap();

    let got = sim.drain_a_to_b(800).await.unwrap();
    assert_same(&got, &payload);
}

/// 非流模式：单条消息应作为一条完整消息交付，不被拆散
#[tokio::test]
async fn message_mode_preserves_boundary() {
    let mut sim = Sim::new(KcpConfig::fast_mode(), Net::default(), 6);
    let mss = sim.a.borrow().mss as usize;
    let msg = Rng::new(6).bytes(mss * 2 + 100);
    sim.a.borrow_mut().send(&msg).unwrap();

    sim.run(600).await.unwrap();
    let got = sim.b_messages();
    assert_eq!(got.len(), 1, "非流模式下一条消息应只被 recv 一次");
    assert_same(&got[0], &msg);
}

/// 非流模式：连续两条消息必须各自独立交付，不能粘成一体
#[tokio::test]
async fn message_mode_two_messages_separate() {
    let mut sim = Sim::new(KcpConfig::fast_mode(), Net::default(), 7);
    let first = b"first-message".to_vec();
    let second = b"second-message".to_vec();
    sim.a.borrow_mut().send(&first).unwrap();
    sim.a.borrow_mut().send(&second).unwrap();

    sim.run(600).await.unwrap();
    let got = sim.b_messages();
    assert_eq!(got.len(), 2, "两条消息应分别交付");
    assert_same(&got[0], &first);
    assert_same(&got[1], &second);
}

/// 流模式：多次 send 后，对端可以一次性或分批读回同一串字节
#[tokio::test]
async fn stream_mode_multi_send_is_contiguous() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 8);
    let mut expect = Vec::new();
    for i in 0..5u8 {
        let part = vec![i; 300];
        expect.extend_from_slice(&part);
        sim.a.borrow_mut().send(&part).unwrap();
    }

    let got = sim.drain_a_to_b(800).await.unwrap();
    assert_same(&got, &expect);
}

/// 双向同时传输：两端各自收全对端数据，互不干扰
#[tokio::test]
async fn bidirectional_concurrent_transfer() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 9);
    let mss = sim.a.borrow().mss as usize;
    let a_payload = Rng::new(9).bytes(mss * 6);
    let b_payload = Rng::new(10).bytes(mss * 5 + 77);

    sim.a.borrow_mut().send(&a_payload).unwrap();
    sim.b.borrow_mut().send(&b_payload).unwrap();

    let mut got_a = Vec::new();
    let mut got_b = Vec::new();
    for _ in 0..2000 {
        sim.tick().await.unwrap();
        got_a.extend_from_slice(&sim.take_a());
        got_b.extend_from_slice(&sim.take_b());
        if got_a.len() >= b_payload.len() && got_b.len() >= a_payload.len() {
            break;
        }
    }
    assert_same(&got_b, &a_payload);
    assert_same(&got_a, &b_payload);
}

/// 序列化的多轮请求-响应，模拟真实会话
#[tokio::test]
async fn request_response_session() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 11);
    for round in 0..8u8 {
        let req = vec![round; 200];
        sim.a.borrow_mut().send(&req).unwrap();
        let got = sim.drain_a_to_b(300).await.unwrap();
        assert_same(&got, &req);

        let resp = vec![round.wrapping_add(100); 350];
        sim.b.borrow_mut().send(&resp).unwrap();
        let got = sim.drain_b_to_a(300).await.unwrap();
        assert_same(&got, &resp);
    }
}

/// 大块数据（约 1MB）在干净链路上的完整性
#[tokio::test]
async fn large_transfer_integrity() {
    let cfg = KcpConfig::fast_mode_with_wnd(512, 512);
    let cfg = KcpConfig { stream_mode: true, ..cfg };
    let mut sim = Sim::new(cfg, Net::default(), 12);
    let mss = sim.a.borrow().mss as usize;
    let payload = Rng::new(12).bytes(mss * 760);
    sim.a.borrow_mut().send(&payload).unwrap();

    let mut got = Vec::new();
    for _ in 0..20000 {
        sim.tick().await.unwrap();
        got.extend_from_slice(&sim.take_b());
        if got.len() >= payload.len() {
            break;
        }
    }
    assert_same(&got, &payload);
}

/// 数据在链路中保留顺序，没有被重排错乱
#[tokio::test]
async fn ordering_is_preserved() {
    let mut sim = Sim::new(KcpConfig::stream_mode(), Net::default(), 13);
    let mss = sim.a.borrow().mss as usize;
    let mut expect = Vec::new();
    for i in 0..40u32 {
        let part = Rng::new(i as u64 + 100).bytes(mss - 10);
        expect.extend_from_slice(&part);
        sim.a.borrow_mut().send(&part).unwrap();
    }

    let got = sim.drain_a_to_b(6000).await.unwrap();
    assert_same(&got, &expect);
}

/// 连续小消息在单次 flush 中自动合包发送，单包不超过 MTU 且完整保序交付
#[tokio::test]
async fn small_messages_coalesce_within_mtu_and_deliver_exact() {
    for cfg in [
        KcpConfig { mtu: 160, ..KcpConfig::fast_mode() },
        KcpConfig { mtu: 160, ..KcpConfig::stream_mode() },
    ] {
        let mut sender = Sink::new(cfg.clone());
        let mut receiver = Sink::new(cfg.clone());
        sender.kcp.borrow_mut().input(&control_packet(1, KcpCmd::Wins, 128)).unwrap();

        let messages: Vec<Vec<u8>> = (0..18u8).map(|i| vec![i; 10]).collect();
        for msg in &messages {
            sender.kcp.borrow_mut().send(msg).unwrap();
        }
        sender.update(0).await.unwrap();

        let datagrams = sender.emitted();
        assert!(
            datagrams.len() < messages.len(),
            "18 条小消息在 mtu=160 下应自动合包，实际发出了 {} 个数据报",
            datagrams.len()
        );
        assert!(datagrams.len() >= 2, "总长度超出 mtu=160 时应拆分为多个数据报");

        for dgram in &datagrams {
            assert!(dgram.len() <= 160, "数据报长度 {} 超出 MTU 160", dgram.len());
            receiver.kcp.borrow_mut().input(dgram).unwrap();
        }
        receiver.update(20).await.unwrap();
        let ack_datagrams = receiver.emitted();
        assert!(ack_datagrams.len() < messages.len(), "多个待发 ACK 也应自动合包");
        for ack_dgram in &ack_datagrams {
            assert!(ack_dgram.len() <= 160);
            sender.kcp.borrow_mut().input(ack_dgram).unwrap();
        }
        assert_eq!(sender.kcp.borrow().waitsnd(), 0, "所有合包发送的段应全部被确认");

        if cfg.stream_mode {
            let expected: Vec<u8> = messages.into_iter().flatten().collect();
            assert_eq!(receiver.kcp.borrow_mut().recv().unwrap(), expected);
        } else {
            for expected in &messages {
                assert_eq!(&receiver.kcp.borrow_mut().recv().unwrap(), expected);
            }
        }
    }
}

/// 流模式下高频小块写入应优先填满队尾未满 MSS 的段，降低段数与包头开销且字节精确
#[tokio::test]
async fn stream_mode_coalesces_small_sends_into_full_mss_segments() {
    let cfg = KcpConfig { stream_mode: true, ..KcpConfig::fast_mode_with_wnd(256, 256) };
    let mut sim = Sim::new(cfg, Net::loss(0.05).with_delay(5), 0x57ea_0001);
    let mss = sim.a.borrow().mss as usize;
    assert_eq!(mss, 1376);

    let total_chunks = 4096usize;
    let chunk_size = 32usize;
    let expected = Rng::new(0x57ea_0002).bytes(total_chunks * chunk_size);
    for chunk in expected.chunks(chunk_size) {
        assert_eq!(sim.a.borrow_mut().send(chunk).unwrap(), chunk.len());
    }

    let expected_segs = expected.len().div_ceil(mss);
    assert_eq!(expected_segs, 96);
    {
        let sender = sim.a.borrow();
        assert_eq!(sender.nsnd_que, expected_segs, "小块写入应合并至满 MSS 段");
        assert_eq!(sender.waitsnd(), expected_segs);
        for (i, seg) in sender.snd_queue.iter().enumerate() {
            let expected_len = if i + 1 < expected_segs {
                mss
            } else {
                expected.len() - (expected_segs - 1) * mss
            };
            assert_eq!(seg.kcp_packet.data.len(), expected_len);
            assert_eq!(seg.kcp_packet.header.len as usize, expected_len);
            assert_eq!(seg.kcp_packet.header.frg, 0);
            assert_eq!(seg.kcp_packet.header.sn, i as u32);
        }
    }

    let got = sim.drain_a_to_b(15_000).await.unwrap();
    assert_same(&got, &expected);
    assert_eq!(sim.a.borrow().waitsnd(), 0);

    // 跨队尾剩余空间的大块写入：先补满队尾段，剩余部分再按 MSS 切分新段
    let first = Rng::new(0x57ea_0003).bytes(10);
    let second = Rng::new(0x57ea_0004).bytes(mss * 2);
    sim.a.borrow_mut().send(&first).unwrap();
    sim.a.borrow_mut().send(&second).unwrap();
    {
        let sender = sim.a.borrow();
        assert_eq!(sender.nsnd_que, 3);
        let lens: Vec<usize> = sender.snd_queue.iter().map(|s| s.kcp_packet.data.len()).collect();
        assert_eq!(lens, vec![mss, mss, 10]);
    }
    let mut expected_second = first;
    expected_second.extend_from_slice(&second);
    let got_second = sim.drain_a_to_b(10_000).await.unwrap();
    assert_same(&got_second, &expected_second);
}
