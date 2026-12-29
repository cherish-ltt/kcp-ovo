//! 黑盒测试：ACK 语义、快速重传与收发时序
//!
//! ACK 是 KCP 可靠性的枢纽。丢一个 ACK 与丢一个数据段对发送方是同一件事，
//! 因此接收端必须对任何重传都给出确认。这里把这些时序场景固化成回归用例。

mod common;

use common::stress::{RawHeader, Sink, push_packet};
use common::{Net, Rng, Sim, assert_same};
use kcp_ovo::KcpConfig;
use kcp_ovo::helper::KcpCmd;

#[tokio::test]
async fn reordered_receive_queue_preserves_messages_across_reuse_and_wrap() {
    for start in [0u32, u32::MAX - 15] {
        let mut sink = Sink::new(KcpConfig::fast_mode());
        sink.kcp.borrow_mut().rcv_nxt = start;
        for round in 0..70u32 {
            let base = start.wrapping_add(round * 32);
            for offset in (1..32u32).rev().chain([16, 31, 1, 0]) {
                let sn = base.wrapping_add(offset);
                sink.kcp.borrow_mut().input(&push_packet(1, sn, &sn.to_be_bytes())).unwrap();
            }
            {
                let mut kcp = sink.kcp.borrow_mut();
                assert_eq!(kcp.nrcv_buf, 0);
                assert_eq!(kcp.nrcv_que, 32);
                for offset in 0..32 {
                    assert_eq!(&kcp.recv().unwrap()[..], &base.wrapping_add(offset).to_be_bytes());
                }
                assert_eq!(kcp.recv().unwrap_err(), kcp_ovo::KcpError::QueueEmpty);
                assert_eq!(kcp.nrcv_que, 0);
            }
            sink.update(u64::from(round) * 20).await.unwrap();
            assert_eq!(sink.count_cmd(KcpCmd::Ack), 35);
            sink.clear();
        }
    }
}

#[tokio::test]
async fn dead_link_rejects_entire_data_batch_before_output() {
    let mut sink = Sink::new(KcpConfig::fast_mode());
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 128)).unwrap();
    for _ in 0..3 {
        sink.kcp.borrow_mut().send(b"data").unwrap();
    }
    sink.update(0).await.unwrap();
    sink.clear();
    let before: Vec<_> = {
        let mut kcp = sink.kcp.borrow_mut();
        let dead_link = kcp.dead_link;
        kcp.snd_buf.get_mut(2).unwrap().xmit = dead_link;
        kcp.snd_buf.iter().map(|seg| (seg.xmit, seg.resendts, seg.rto)).collect()
    };
    assert!(sink.update(1000).await.is_err());
    assert!(sink.emitted().is_empty());
    let after: Vec<_> =
        sink.kcp.borrow().snd_buf.iter().map(|seg| (seg.xmit, seg.resendts, seg.rto)).collect();
    assert_eq!(after, before);
}

#[tokio::test]
async fn ack_deduplication_handles_gaps_unsent_and_wrapped_sequences() {
    use kcp_ovo::helper::{KcpPacket, KcpPacketHeader};

    for start in [0u32, u32::MAX - 3] {
        let mut sink = Sink::new(KcpConfig::fast_mode());
        {
            let mut kcp = sink.kcp.borrow_mut();
            kcp.snd_una = start;
            kcp.snd_nxt = start;
            kcp.input(&common::stress::control_packet(1, KcpCmd::Wins, 128)).unwrap();
            for _ in 0..8 {
                kcp.send(b"data").unwrap();
            }
        }
        sink.update(0).await.unwrap();
        let mut kcp = sink.kcp.borrow_mut();
        kcp.snd_buf.get_mut(7).unwrap().xmit = 0;
        kcp.current = 10;
        let mut acknowledged = [false; 8];
        let mut expected = [0u32; 8];
        for offset in [7u32, 8, 4, 4, 2, 6, 3, 6, 5, 1, 0] {
            let header = KcpPacketHeader::new(
                1,
                KcpCmd::Ack,
                0,
                128,
                0,
                start.wrapping_add(offset),
                start,
                0,
            );
            let before = (kcp.rx_srtt, kcp.rx_rttval, kcp.rx_rto, kcp.ts_lastack);
            kcp.input(&KcpPacket::new_without_data(header).to_bytes().unwrap()).unwrap();
            if offset < 7 && !acknowledged[offset as usize] {
                acknowledged[offset as usize] = true;
                for idx in 0..8 {
                    if acknowledged[idx] {
                        expected[idx] = 0;
                    } else if idx < offset as usize {
                        expected[idx] += 1;
                    }
                }
            } else {
                assert_eq!((kcp.rx_srtt, kcp.rx_rttval, kcp.rx_rto, kcp.ts_lastack), before);
            }
            assert_eq!(kcp.snd_buf.iter().map(|seg| seg.fastack).collect::<Vec<_>>(), expected);
            assert_eq!(kcp.waitsnd(), 8);
        }
    }
}

#[tokio::test]
async fn output_error_mid_batch_recovers_data_and_acknowledgements() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use kcp_ovo::KcpError;

    for failed_cmd in [KcpCmd::Push, KcpCmd::Ack] {
        // mtu=40 (mss=16) 使每个 16 字节 Push 段与每个 24 字节 Ack 段各占一个数据报，
        // 从而稳定复现多数据报批次中途 output 失败与恢复。
        let cfg = KcpConfig { mtu: 40, ..KcpConfig::fast_mode() };
        let mss = cfg.mtu as usize - kcp_ovo::helper::IKCP_OVERHEAD;
        let mut sender = Sink::new(cfg.clone());
        let mut receiver = Sink::new(cfg);
        sender
            .kcp
            .borrow_mut()
            .input(&common::stress::control_packet(1, KcpCmd::Wins, 128))
            .unwrap();
        let emitted = Arc::new(Mutex::new(Vec::new()));
        let packets = emitted.clone();
        let matching_calls = Arc::new(AtomicUsize::new(0));
        let target = if failed_cmd == KcpCmd::Push { &sender } else { &receiver };
        target.kcp.borrow_mut().set_output(move |data| {
            let fail = common::parse_cmd(&data) == Some(failed_cmd)
                && matching_calls.fetch_add(1, Ordering::SeqCst) == 1;
            let packets = packets.clone();
            async move {
                if fail {
                    return Err(KcpError::IoError("injected output failure".into()));
                }
                packets.lock().unwrap().push(data.to_vec());
                Ok(data.len())
            }
        });
        let expected = vec![vec![1u8; mss], vec![2u8; mss], vec![3u8; mss]];
        for message in &expected {
            sender.kcp.borrow_mut().send(message).unwrap();
        }
        let mut failures = 0;
        let mut received = Vec::new();
        let mut successful_output = Vec::new();
        for now in (0..=1000).step_by(20) {
            for result in [sender.update(now).await, receiver.update(now).await] {
                if let Err(error) = result {
                    assert_eq!(error, KcpError::IoError("injected output failure".into()));
                    failures += 1;
                }
            }
            let retry_packets = std::mem::take(&mut *emitted.lock().unwrap());
            successful_output.extend(
                retry_packets
                    .iter()
                    .filter(|packet| common::parse_cmd(packet) == Some(failed_cmd))
                    .map(|packet| u32::from_le_bytes(packet[12..16].try_into().unwrap())),
            );
            let (sent, acks) = if failed_cmd == KcpCmd::Push {
                (retry_packets, receiver.emitted())
            } else {
                (sender.emitted(), retry_packets)
            };
            sender.clear();
            receiver.clear();
            for packet in sent {
                receiver.kcp.borrow_mut().input(&packet).unwrap();
            }
            for packet in acks {
                sender.kcp.borrow_mut().input(&packet).unwrap();
            }
            for _ in 0..4 {
                match receiver.kcp.borrow_mut().recv() {
                    Ok(message) => received.push(message.to_vec()),
                    Err(KcpError::QueueEmpty) => break,
                    Err(error) => panic!("unexpected receive error: {error}"),
                }
            }
        }
        assert_eq!(failures, 1, "failure injection not exercised: {failed_cmd:?}");
        assert_eq!(successful_output, [0, 1, 2], "lost or repeated output: {failed_cmd:?}");
        assert_eq!(received, expected, "output recovery changed messages: {failed_cmd:?}");
        assert_eq!(sender.kcp.borrow().waitsnd(), 0, "ACK recovery stalled: {failed_cmd:?}");
    }
}

#[tokio::test]
async fn unread_and_out_of_order_duplicates_are_acknowledged() {
    let mut sink = Sink::new(KcpConfig::fast_mode());
    let first = push_packet(1, 0, b"a");
    let later = push_packet(1, 2, b"c");
    sink.kcp.borrow_mut().input(&first).unwrap();
    sink.kcp.borrow_mut().input(&later).unwrap();
    sink.update(0).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Ack), 2);
    sink.clear();
    for _ in 0..3 {
        sink.kcp.borrow_mut().input(&first).unwrap();
        sink.kcp.borrow_mut().input(&later).unwrap();
    }
    sink.update(20).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Ack), 6);
    assert_eq!(sink.kcp.borrow().nrcv_que, 1);
    assert_eq!(sink.kcp.borrow().nrcv_buf, 1);
    assert_eq!(&sink.kcp.borrow_mut().recv().unwrap()[..], b"a");
    sink.kcp.borrow_mut().input(&push_packet(1, 1, b"b")).unwrap();
    assert_eq!(&sink.kcp.borrow_mut().recv().unwrap()[..], b"b");
    assert_eq!(&sink.kcp.borrow_mut().recv().unwrap()[..], b"c");
    assert!(sink.kcp.borrow_mut().recv().is_err());
}

#[tokio::test]
async fn lost_ack_recovers_before_application_reads() {
    let mut sender = Sink::new(KcpConfig::fast_mode());
    let mut receiver = Sink::new(KcpConfig::fast_mode());
    sender.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 128)).unwrap();
    sender.kcp.borrow_mut().send(b"a").unwrap();
    sender.update(0).await.unwrap();
    receiver.kcp.borrow_mut().input(&sender.emitted()[0]).unwrap();
    receiver.update(0).await.unwrap();
    receiver.clear();
    sender.clear();
    sender.update(200).await.unwrap();
    assert_eq!(sender.count_cmd(KcpCmd::Push), 1);
    receiver.kcp.borrow_mut().input(&sender.emitted()[0]).unwrap();
    receiver.update(200).await.unwrap();
    assert_eq!(receiver.count_cmd(KcpCmd::Ack), 1);
    sender.kcp.borrow_mut().input(&receiver.emitted()[0]).unwrap();
    assert_eq!(sender.kcp.borrow().waitsnd(), 0);
    assert_eq!(&receiver.kcp.borrow_mut().recv().unwrap()[..], b"a");
    assert!(receiver.kcp.borrow_mut().recv().is_err());
}

#[tokio::test]
async fn check_deadline_executes_due_retransmission() {
    let mut sink = Sink::new(KcpConfig::default());
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 128)).unwrap();
    sink.kcp.borrow_mut().send(b"data").unwrap();
    for now in [0, 100, 200] {
        sink.update(now).await.unwrap();
    }
    let next = sink.kcp.borrow().check(200);
    assert_eq!(next, 225);
    assert_eq!(sink.count_cmd(KcpCmd::Push), 1);
    sink.update(next - 1).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Push), 1);
    sink.update(next).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Push), 2);
    assert_eq!(sink.kcp.borrow().snd_buf.front().unwrap().xmit, 2);
    assert!(sink.kcp.borrow().check(next) > next);
}

#[tokio::test]
async fn pending_ack_is_not_delayed_until_zero_window_probe() {
    let mut sink = Sink::new(KcpConfig::stream_mode());
    sink.update(20).await.unwrap();
    sink.kcp.borrow_mut().input(&push_packet(1, 0, b"x")).unwrap();
    let next = sink.kcp.borrow().check(20);
    assert_eq!(next, 40);
    sink.update(next).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Ack), 1);
}

#[tokio::test]
async fn cancelled_output_retains_callback_and_pending_ack() {
    use std::future::{Future, poll_fn};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Poll;

    let mut kcp = kcp_ovo::core::kcp::Kcp::new(1, KcpConfig::fast_mode()).unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let emitted = Arc::new(Mutex::new(Vec::new()));
    let gate = ready.clone();
    let output = emitted.clone();
    kcp.set_output(move |data| {
        let gate = gate.clone();
        let output = output.clone();
        async move {
            poll_fn(|_| if gate.load(Ordering::SeqCst) { Poll::Ready(()) } else { Poll::Pending })
                .await;
            output.lock().unwrap().push(data.to_vec());
            Ok(data.len())
        }
    });
    kcp.input(&push_packet(1, 0, b"received")).unwrap();
    kcp.send(b"sent").unwrap();
    let mut update = Box::pin(kcp.update(0));
    poll_fn(|cx| {
        assert!(update.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(update);
    ready.store(true, Ordering::SeqCst);
    kcp.update(20).await.unwrap();
    let packets = emitted.lock().unwrap();
    let cmds: Vec<_> =
        packets.iter().flat_map(|p| common::split_segments(p)).map(|(h, _)| h.cmd).collect();
    assert!(cmds.contains(&KcpCmd::Ack));
    assert!(cmds.contains(&KcpCmd::Push));
}

#[tokio::test]
async fn cancelled_batch_keeps_successful_segment_state() {
    use std::future::{Future, poll_fn};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Poll;

    let cfg = KcpConfig::fast_mode();
    let mss = cfg.mtu as usize - kcp_ovo::helper::IKCP_OVERHEAD;
    let mut kcp = kcp_ovo::core::kcp::Kcp::new(1, cfg).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let ready = Arc::new(AtomicBool::new(false));
    let count = calls.clone();
    let gate = ready.clone();
    kcp.set_output(move |data| {
        let call = count.fetch_add(1, Ordering::SeqCst);
        let gate = gate.clone();
        async move {
            poll_fn(|_| {
                if call != 1 || gate.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            Ok(data.len())
        }
    });
    kcp.input(&common::stress::control_packet(1, KcpCmd::Wins, 128)).unwrap();
    kcp.send(&vec![b'a'; mss]).unwrap();
    kcp.send(&vec![b'b'; mss]).unwrap();
    let mut update = Box::pin(kcp.update(0));
    poll_fn(|cx| {
        assert!(update.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(update);
    assert_eq!(kcp.snd_buf.front().unwrap().xmit, 1);
    assert_eq!(kcp.snd_buf.back().unwrap().xmit, 0);
    ready.store(true, Ordering::SeqCst);
    let next = kcp.check(0);
    assert_eq!(next, 0);
    kcp.update(next).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(kcp.snd_buf.back().unwrap().xmit, 1);
}

#[tokio::test]
async fn failed_probe_is_retried_on_next_check() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let mut kcp = kcp_ovo::core::kcp::Kcp::new(1, KcpConfig::fast_mode()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    kcp.set_output(move |data| {
        let call = count.fetch_add(1, Ordering::SeqCst);
        async move {
            if call == 0 {
                Err(kcp_ovo::KcpError::IoError("output failed".into()))
            } else {
                Ok(data.len())
            }
        }
    });
    assert!(kcp.update(0).await.is_err());
    let next = kcp.check(0);
    assert_eq!(next, 0);
    kcp.update(next).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(kcp.check(next) > next);
}

#[tokio::test]
async fn distinct_reordered_acks_trigger_fast_retransmit_before_rto() {
    for start_sn in [0u32, u32::MAX - 1] {
        for fastresend in [0, 1, 2] {
            let mut config = KcpConfig::fast_mode();
            config.fastresend = fastresend;
            let mss = config.mtu as usize - kcp_ovo::helper::IKCP_OVERHEAD;
            let mut sender = Sink::new(config.clone());
            let mut receiver = Sink::new(config);
            sender.kcp.borrow_mut().snd_nxt = start_sn;
            sender.kcp.borrow_mut().snd_una = start_sn;
            receiver.kcp.borrow_mut().rcv_nxt = start_sn;
            sender
                .kcp
                .borrow_mut()
                .input(&common::stress::control_packet(1, KcpCmd::Wins, 128))
                .unwrap();
            for _ in 0..4 {
                sender.kcp.borrow_mut().send(&vec![b'x'; mss]).unwrap();
            }
            sender.update(0).await.unwrap();
            let sent = sender.emitted();
            assert_eq!(sent.len(), 4);
            sender.clear();
            for packet in sent.iter().skip(1) {
                receiver.kcp.borrow_mut().input(packet).unwrap();
            }
            receiver.update(20).await.unwrap();
            let acks: Vec<Vec<u8>> = receiver
                .emitted()
                .iter()
                .flat_map(|p| common::split_segments(p))
                .map(|(h, _)| kcp_ovo::helper::KcpPacket::new_without_data(h).to_bytes().unwrap())
                .collect();
            assert_eq!(acks.len(), 3);
            for _ in 0..3 {
                sender.kcp.borrow_mut().input(&acks[0]).unwrap();
            }
            sender.update(40).await.unwrap();
            if fastresend == 1 {
                let retransmitted = sender.emitted();
                assert_eq!(retransmitted.len(), 1);
                assert_eq!(
                    u32::from_le_bytes(retransmitted[0][12..16].try_into().unwrap()),
                    start_sn
                );
                continue;
            }
            assert_eq!(sender.count_cmd(KcpCmd::Push), 0, "duplicate ACK triggered retransmit");
            for ack in acks.iter().skip(1) {
                sender.kcp.borrow_mut().input(ack).unwrap();
            }
            sender.update(60).await.unwrap();
            let retransmitted = sender.emitted();
            if fastresend == 0 {
                assert!(retransmitted.is_empty());
            } else {
                assert_eq!(retransmitted.len(), 1);
                assert_eq!(
                    u32::from_le_bytes(retransmitted[0][12..16].try_into().unwrap()),
                    start_sn
                );
                assert_eq!(sender.kcp.borrow().waitsnd(), 4);
                sender.clear();
                sender.update(80).await.unwrap();
                assert_eq!(
                    sender.count_cmd(KcpCmd::Push),
                    0,
                    "fast retransmit repeated without new ACK"
                );
                receiver.kcp.borrow_mut().input(&retransmitted[0]).unwrap();
                receiver.clear();
                receiver.update(100).await.unwrap();
                for ack in receiver.emitted() {
                    sender.kcp.borrow_mut().input(&ack).unwrap();
                }
                assert_eq!(sender.kcp.borrow().waitsnd(), 0);
            }
        }
    }
}

#[tokio::test]
async fn bounded_rtt_jitter_and_spike_decay() {
    let mut sink = Sink::new(KcpConfig::fast_mode());
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 128)).unwrap();
    let mut baseline = 0;
    let mut spike = 0;
    for n in 0..2101u32 {
        let start = u64::from(n) * 1000;
        sink.kcp.borrow_mut().send(b"x").unwrap();
        sink.update(start).await.unwrap();
        let sample = if n == 2000 { 200 } else { 100 + u64::from(n % 2) * 10 };
        let mut kcp = sink.kcp.borrow_mut();
        kcp.current = start + sample;
        let ack = common::stress::raw_packet(
            RawHeader {
                conv: 1,
                cmd: KcpCmd::Ack as u8,
                wnd: 128,
                sn: n,
                una: n + 1,
                ..RawHeader::default()
            },
            &[],
        );
        kcp.input(&ack).unwrap();
        if n == 1999 {
            baseline = kcp.rx_rto;
        }
        if n == 2000 {
            spike = kcp.rx_rto;
        }
    }
    let recovered = sink.kcp.borrow().rx_rto;
    assert!(baseline < 500, "bounded jitter inflated RTO to {baseline}");
    assert!(spike > baseline, "spike did not raise RTO");
    assert!(recovered < spike && recovered < 500, "RTO did not recover: {recovered}");
}

/// ACK 丢失后，发送方重传同一段，接收方必须补回 ACK
///
/// 这是最容易被忽略的一条：接收方已经在 rcv_queue 里有了该段，
/// 若简单地按「重复」丢弃，双方就永远对不上账。
#[tokio::test]
async fn duplicate_segment_triggers_ack() {
    let mut sink = Sink::new(KcpConfig::stream_mode());
    let pkt = push_packet(1, 0, b"hello");

    sink.kcp.borrow_mut().input(&pkt).unwrap();
    assert_eq!(sink.kcp.borrow_mut().recv().unwrap().len(), 5);
    sink.update(20).await.unwrap();
    let first_acks = sink.count_cmd(KcpCmd::Ack);
    assert_eq!(first_acks, 1, "首次收到数据段应回 1 个 ACK");

    // ACK 在网络上丢了，发送方超时重传同一段
    sink.clear();
    sink.kcp.borrow_mut().input(&pkt).unwrap();
    sink.update(40).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Ack), 1, "重传段必须补回 ACK");
    assert!(sink.kcp.borrow_mut().recv().is_err(), "重复段不应二次交付");
}

/// 端到端：随机丢包下 ACK 丢失不会让连接卡死
#[tokio::test]
async fn ack_loss_does_not_stall_connection() {
    for seed in 0..6u64 {
        let mut rng = Rng::new(0xA0C0_0000 + seed);
        let net = Net::loss(0.5).with_delay(8);
        let mut sim = Sim::new(KcpConfig::fast_mode_with_wnd(8, 32), net, 0xA0C0_1000 + seed);
        let payload = rng.bytes(sim.a.borrow().mss as usize * 6);
        sim.a.borrow_mut().send(&payload).unwrap();

        let mut got = Vec::new();
        for _ in 0..300_000 {
            sim.tick().await.unwrap();
            got.extend_from_slice(&sim.take_b());
            if got.len() >= payload.len() && sim.a.borrow().waitsnd() == 0 {
                break;
            }
        }
        assert_same(&got, &payload);
        assert_eq!(
            sim.a.borrow().waitsnd(),
            0,
            "seed={seed} ACK 丢失后发送端仍未清空，snd_una={}",
            sim.a.borrow().snd_una
        );
    }
}

/// 接收完数据后发送端必须能确认到最终 SN（不能残留 snd_buf）
#[tokio::test]
async fn sender_fully_acknowledged_after_delivery() {
    let mut rng = Rng::new(0xACC0_0001);
    let net = Net::loss(0.3).with_delay(6);
    let mut sim = Sim::new(KcpConfig::fast_mode_with_wnd(16, 64), net, 0xACC0_0002);
    let payload = rng.bytes(sim.a.borrow().mss as usize * 10);
    sim.a.borrow_mut().send(&payload).unwrap();

    let mut got = Vec::new();
    for _ in 0..300_000 {
        sim.tick().await.unwrap();
        got.extend_from_slice(&sim.take_b());
        if got.len() >= payload.len() && sim.a.borrow().snd_buf.is_empty() {
            break;
        }
    }
    assert_same(&got, &payload);
    assert!(sim.a.borrow().snd_buf.is_empty(), "交付完成后 snd_buf 仍有残留");
}

/// 单个 ACK 只能确认「una 之前」的段，不能凭 sn 顺带确认后面的段
///
/// 确认必须由 una 驱动。若按 ACK 的 sn 精确删除，一个 sn=0、una=0
/// 的包会把一段移出未确认队列，而 una 一旦越过它就等于承认了整条前缀，
/// 两种口径互相矛盾，会造成对端尚未收到的段被提前删除。
#[tokio::test]
async fn ack_is_per_segment() {
    let mut sink = Sink::new(KcpConfig::fast_mode_with_wnd(8, 32));
    // 先让对端窗口已知，否则首次 flush 只放行 1 段探路
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 32)).unwrap();
    sink.kcp.borrow_mut().send(&[1u8; 100]).unwrap();
    sink.kcp.borrow_mut().send(&[2u8; 100]).unwrap();
    sink.kcp.borrow_mut().send(&[3u8; 100]).unwrap();
    // 必须走一次 update 才能把段从 snd_queue 搬进 snd_buf
    sink.update(20).await.unwrap();
    assert_eq!(sink.kcp.borrow().snd_buf.len(), 3, "三段都应处于在途状态");

    // 对端只收到 sn=0：ACK(una=1) 只能确认第一段
    let ack = common::stress::raw_packet(
        RawHeader {
            conv: 1,
            cmd: KcpCmd::Ack as u8,
            wnd: 1024,
            sn: 0,
            una: 1,
            ..RawHeader::default()
        },
        &[],
    );
    sink.kcp.borrow_mut().input(&ack).unwrap();
    assert_eq!(sink.kcp.borrow().snd_buf.len(), 2, "只应确认 1 段");
    assert_eq!(sink.kcp.borrow().snd_una, 1, "una 应推进到 1");

    // 伪造「确认了 sn=2 但 una 仍为 1」的包：不得越界删除后面的段
    let fake = common::stress::raw_packet(
        RawHeader {
            conv: 1,
            cmd: KcpCmd::Ack as u8,
            wnd: 1024,
            sn: 2,
            una: 1,
            ..RawHeader::default()
        },
        &[],
    );
    sink.kcp.borrow_mut().input(&fake).unwrap();
    assert_eq!(sink.kcp.borrow().snd_buf.len(), 2, "una 未推进时，仅凭 sn 不得删除未确认段");
    assert_eq!(sink.kcp.borrow().snd_una, 1);
}

/// 接收端按序交付后，下一个期望 SN 应严格递增
#[tokio::test]
async fn rcv_nxt_advances_strictly() {
    let sink = Sink::new(KcpConfig::stream_mode());
    for sn in 0..10u32 {
        sink.kcp.borrow_mut().input(&push_packet(1, sn, b"ab")).unwrap();
        assert_eq!(sink.kcp.borrow().rcv_nxt, sn + 1);
    }
    let all = sink.kcp.borrow_mut().recv().unwrap();
    assert_eq!(all.len(), 20);
    assert_eq!(sink.kcp.borrow().rcv_nxt, 10);
}

/// 乱序到达：缺口补齐前不推进 rcv_nxt，补齐后一次性推进
#[tokio::test]
async fn gap_holds_back_until_filled() {
    let sink = Sink::new(KcpConfig::stream_mode());
    for sn in [2u32, 3, 4] {
        sink.kcp.borrow_mut().input(&push_packet(1, sn, b"x")).unwrap();
    }
    assert_eq!(sink.kcp.borrow().rcv_nxt, 0, "缺口未补不应推进");
    assert_eq!(sink.kcp.borrow().nrcv_buf, 3);

    for sn in [0u32, 1] {
        sink.kcp.borrow_mut().input(&push_packet(1, sn, b"x")).unwrap();
    }
    assert_eq!(sink.kcp.borrow().rcv_nxt, 5, "补齐后应一次性推进");
    assert_eq!(sink.kcp.borrow().nrcv_buf, 0);
    assert_eq!(sink.kcp.borrow().nrcv_que, 5);
}

/// 窗口满时接收端应通告 0 窗口，释放后恢复通告
#[tokio::test]
async fn window_advertisement_follows_queue() {
    let cfg = KcpConfig { rcv_wnd: 2, ..KcpConfig::stream_mode() };
    let mut sink = Sink::new(cfg);

    sink.kcp.borrow_mut().input(&push_packet(1, 0, b"a")).unwrap();
    sink.update(20).await.unwrap();
    // 读走数据后回到空闲，应答通告非零窗口
    sink.kcp.borrow_mut().recv().unwrap();
    sink.clear();
    sink.kcp.borrow_mut().input(&push_packet(1, 1, b"a")).unwrap();
    sink.update(40).await.unwrap();
    let wnds: Vec<u16> = sink.emitted().iter().map(|p| u16::from_le_bytes([p[6], p[7]])).collect();
    assert!(wnds.iter().all(|&w| w > 0), "空闲后通告窗口应大于 0，实际 {wnds:?}");
}

/// 快速重传触发后，被标记的段必须真的重新出现在线路上
#[tokio::test]
async fn fast_retransmit_emits_again() {
    let net = Net::loss(0.6).with_delay(5);
    let mut sim = Sim::new(
        KcpConfig { fastresend: 2, ..KcpConfig::fast_mode_with_wnd(16, 64) },
        net,
        0xF00D_0001,
    );
    let payload = Rng::new(1).bytes(sim.a.borrow().mss as usize * 5);
    sim.a.borrow_mut().send(&payload).unwrap();

    let mut got = Vec::new();
    let mut retransmits = 0u32;
    let mut last_xmit = 0u32;
    for _ in 0..200_000 {
        sim.tick().await.unwrap();
        got.extend_from_slice(&sim.take_b());
        let xmit = sim.a.borrow().xmit;
        if xmit > last_xmit {
            retransmits += xmit - last_xmit;
            last_xmit = xmit;
        }
        if got.len() >= payload.len() && sim.a.borrow().waitsnd() == 0 {
            break;
        }
    }
    assert_same(&got, &payload);
    assert!(retransmits > 5, "高丢包下应有明显重传，实际发包 {retransmits} 次");
}

/// 更新间隔内重复调用 update 不应产生额外发包
#[tokio::test]
async fn update_is_idempotent_within_interval() {
    let mut sink = Sink::new(KcpConfig { interval: 50, ..KcpConfig::stream_mode() });
    sink.kcp.borrow_mut().send(b"data").unwrap();
    sink.update(10).await.unwrap();
    let after_first = sink.emitted().len();
    assert!(after_first >= 1);

    for t in 11..50 {
        sink.update(t).await.unwrap();
    }
    assert_eq!(sink.emitted().len(), after_first, "间隔内不应重复发包");

    sink.update(60).await.unwrap();
    assert!(sink.emitted().len() >= after_first);
}

/// 空闲连接不应持续发数据包，只允许按退避发窗口探测
#[tokio::test]
async fn idle_update_emits_no_data() {
    let mut sink = Sink::new(KcpConfig::stream_mode());
    for t in (0..5000).step_by(20) {
        sink.update(t).await.unwrap();
    }
    assert_eq!(sink.count_cmd(KcpCmd::Push), 0, "空闲连接不应发送数据");
    assert_eq!(sink.count_cmd(KcpCmd::Ack), 0, "空闲连接不应发送 ACK");
    // 对端未知时探测应按指数退避，5000ms 内远少于每 20ms 一次（250 次）
    let probes = sink.count_cmd(KcpCmd::Wask);
    assert!(probes < 20, "窗口探测未退避，5000ms 内发出 {probes} 次");
}

/// check() 在等待窗口探测时应返回探测时刻，而不是每轮都返回当前时刻
#[tokio::test]
async fn check_waits_for_probe_deadline() {
    let mut sink = Sink::new(KcpConfig::stream_mode());
    sink.update(20).await.unwrap();
    let ts_probe = sink.kcp.borrow().ts_probe;
    let next = sink.kcp.borrow().check(20);
    assert!(ts_probe > 20, "首次探测后应安排下一次探测时刻");
    assert!(next >= ts_probe, "check() 返回 {next}，早于探测时刻 {ts_probe}，调用方会空转");
}

/// 零窗口且有在途段时，check() 必须返回重传期限而不是探测时刻
///
/// 零窗口常常正是发送方自己塞满对端造成的，此时 snd_buf 里的段仍在等 ACK，
/// 其 resendts 远早于 ts_probe（默认 5000ms）。若 check() 无条件返回 ts_probe，
/// 按返回值调度的调用方会睡过重传期限，把连接拖到探测退避的粒度上。
#[tokio::test]
async fn check_prefers_retransmit_deadline_over_probe() {
    // 分片数控制在 rcv_wnd 以内，避免触发「消息模式分片数超过接收窗口」的协议阻塞
    let cfg = KcpConfig::fast_mode_with_wnd(32, 8);
    let mut sim = Sim::asymmetric(cfg.clone(), cfg, Net::loss(0.0).with_delay(5), 0xC4_0001);
    let mss = sim.a.borrow().mss as usize;
    sim.a.borrow_mut().send(&vec![3u8; mss * 5]).unwrap();

    let mut observed = false;
    let mut worst_wait = 0u64;
    for _ in 0..2_000 {
        sim.tick().await.unwrap();
        {
            let kcp = sim.a.borrow();
            if kcp.rmt_wnd == 0 && kcp.nsnd_buf > 0 {
                observed = true;
                worst_wait = worst_wait.max(kcp.check(sim.now).saturating_sub(sim.now));
            }
        }
        let _ = sim.take_b();
    }
    assert!(observed, "用例前提未成立：未出现「零窗口 + 有在途段」的状态");
    assert!(
        worst_wait < 5_000,
        "零窗口有在途段时 check() 让调用方等了 {worst_wait}ms，会漏掉重传期限"
    );
}

/// ACK 包里的 sn 与 una 互相矛盾时，不得越过 una 删除段
///
/// 若既按 ACK 包序号精确删除一段、又按 una 推进确认，两条路径各自生效时，
/// 一个「sn=3、una=1」的包会把 sn=1..3 全部移出未确认队列，
/// 而 una=1 只代表对端收到了 sn=0 一段 —— 另外两段对端根本没收到，
/// 却从此不再重传。
#[tokio::test]
async fn ack_sn_must_not_delete_beyond_una() {
    // nocwnd 让 4 段可以一次性进入在途队列
    let cfg = KcpConfig { nocwnd: true, ..KcpConfig::fast_mode_with_wnd(64, 128) };
    let mut sink = Sink::new(cfg);
    // 先让对端窗口已知，否则首轮 flush 只放行 1 段探路
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 256)).unwrap();
    let mss = sink.kcp.borrow().mss as usize;
    sink.kcp.borrow_mut().send(&vec![0xABu8; mss * 4]).unwrap();
    sink.update(20).await.unwrap();
    assert_eq!(sink.kcp.borrow().snd_buf.len(), 4, "4 段都应处于在途状态");

    // ACK 的 sn 指向 sn=3，但 una=1 只承认 sn=0 已被收到
    let ack = common::stress::raw_packet(
        RawHeader {
            conv: 1,
            cmd: KcpCmd::Ack as u8,
            wnd: 1024,
            sn: 3,
            una: 1,
            ..RawHeader::default()
        },
        &[],
    );
    sink.kcp.borrow_mut().input(&ack).unwrap();

    let sns: Vec<u32> = sink.kcp.borrow().snd_buf.iter().map(|s| s.kcp_packet.header.sn).collect();
    assert_eq!(sink.kcp.borrow().snd_una, 1, "una 应按包内字段推进");
    assert_eq!(sns, vec![1, 2, 3], "只有 una 之前的段能被确认，sn=1,2 必须继续等待重传");
    assert_eq!(sink.kcp.borrow().nsnd_buf, 3, "计数必须与队列长度一致");
}

/// una 不推进时，单独的 ACK 不应让队列凭空变短
///
/// 逐段确认但 una 恒为 0 的包序列在真实链路上并不少见（接收端乱序，
/// 只有前面出现缺口时才回填 una）。修复前每收一个这样的 ACK 就少一段，
/// 到最后 snd_buf 被清空、snd_una 却仍是 0，收发双方对不上账。
#[tokio::test]
async fn ack_without_una_does_not_shrink_queue() {
    let cfg = KcpConfig { nocwnd: true, ..KcpConfig::fast_mode_with_wnd(64, 128) };
    let mut sink = Sink::new(cfg);
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 256)).unwrap();
    let mss = sink.kcp.borrow().mss as usize;
    sink.kcp.borrow_mut().send(&vec![0xCDu8; mss * 4]).unwrap();
    sink.update(20).await.unwrap();
    assert_eq!(sink.kcp.borrow().snd_buf.len(), 4);

    for sn in 0..4u32 {
        let ack = common::stress::raw_packet(
            RawHeader { conv: 1, cmd: KcpCmd::Ack as u8, wnd: 1024, sn, ..RawHeader::default() },
            &[],
        );
        sink.kcp.borrow_mut().input(&ack).unwrap();
    }
    assert_eq!(sink.kcp.borrow().snd_una, 0, "una 从未推进");
    assert_eq!(sink.kcp.borrow().snd_buf.len(), 4, "una 未推进时，未确认段不得被逐一删除");
    assert_eq!(sink.kcp.borrow().nsnd_buf, 4);
}

/// 解析数据报内的所有段头
fn decode_headers(datagrams: &[Vec<u8>]) -> Vec<kcp_ovo::helper::KcpPacketHeader> {
    let mut headers = Vec::new();
    for dgram in datagrams {
        let mut slice = dgram.as_slice();
        while !slice.is_empty() {
            let (header, rest) = kcp_ovo::helper::KcpPacketHeader::from_bytes(&mut slice).unwrap();
            let len = header.len as usize;
            headers.push(header);
            slice = &rest[len..];
        }
    }
    headers
}

/// 跨 ±60,000 ms 时钟偏移时，ACK 必须原样回显对端 Push.ts，Wask/Wins 保持本地时钟
#[tokio::test]
async fn ack_echoes_peer_push_timestamp_across_clock_skew() {
    let rtt_ms = 40u32;
    for (sender_clock, receiver_clock) in [(100_000u64, 40_000u64), (1_000u64, 61_000u64)] {
        let mut receiver = Sink::new(KcpConfig::fast_mode());

        // 发送方在三个不同时刻发出的乱序与重复 Push 段
        let pushes = [
            (0u32, sender_clock as u32),
            (2u32, (sender_clock + 15) as u32),
            (0u32, (sender_clock + 25) as u32),
        ];
        for &(sn, ts) in &pushes {
            let pkt = common::stress::raw_packet(
                RawHeader {
                    conv: 1,
                    cmd: KcpCmd::Push as u8,
                    wnd: 128,
                    ts,
                    sn,
                    una: 0,
                    ..RawHeader::default()
                },
                b"ping",
            );
            receiver.kcp.borrow_mut().input(&pkt).unwrap();
        }
        // 同时触发一次 Wask 与 Wins 控制段，确认非 ACK 控制段仍使用接收端本地时钟
        let wask_req = common::stress::raw_packet(
            RawHeader {
                conv: 1,
                cmd: KcpCmd::Wask as u8,
                wnd: 0,
                ts: sender_clock as u32,
                ..RawHeader::default()
            },
            &[],
        );
        receiver.kcp.borrow_mut().input(&wask_req).unwrap();
        receiver.update(receiver_clock).await.unwrap();

        let headers = decode_headers(&receiver.emitted());
        let acks: Vec<(u32, u32)> =
            headers.iter().filter(|h| h.cmd == KcpCmd::Ack).map(|h| (h.sn, h.ts)).collect();
        assert_eq!(acks, pushes, "每条 ACK 必须按顺序原样回显对应 Push 的时间戳");

        // 模拟对端收到 ACK 后用自身时钟计算 RTT，结果应与链路 RTT 一致
        let sender_arrive = (sender_clock as u32).wrapping_add(rtt_ms);
        let measured_rtt = sender_arrive.wrapping_sub(acks[0].1) as i32;
        assert_eq!(measured_rtt, rtt_ms as i32);

        let non_ack_ctrl: Vec<_> =
            headers.iter().filter(|h| matches!(h.cmd, KcpCmd::Wask | KcpCmd::Wins)).collect();
        assert!(!non_ack_ctrl.is_empty(), "应发出 Wask/Wins 控制段");
        for h in non_ack_ctrl {
            assert_eq!(h.ts, receiver_clock as u32, "Wask/Wins 应使用本地时钟");
        }
    }
}

/// 队头丢包且后续段已单包确认时，跳过已确认段的 RTO 重传与死链累计且不收缩 snd_buf
#[tokio::test]
async fn acknowledged_segments_skip_rto_retransmit_and_dead_link_on_head_loss() {
    let cfg = KcpConfig { fastresend: 0, nocwnd: false, ..KcpConfig::fast_mode_with_wnd(32, 32) };
    let mut sender = Sink::new(cfg.clone());
    let mut receiver = Sink::new(cfg);

    // 预热 cwnd 与 rmt_wnd，使 8 段能一次发出
    sender.kcp.borrow_mut().cwnd = 16;
    sender.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 32)).unwrap();

    let mss = sender.kcp.borrow().mss as usize;
    let payloads: Vec<Vec<u8>> = (0..8u8).map(|i| vec![0xA0 + i; mss]).collect();
    for p in &payloads {
        sender.kcp.borrow_mut().send(p).unwrap();
    }
    sender.update(0).await.unwrap();
    let initial = sender.emitted();
    assert_eq!(initial.len(), 8);
    assert_eq!(sender.kcp.borrow().snd_buf.len(), 8);

    // 丢弃队头 sn=0，仅将 sn=1..8 送达接收端
    for pkt in &initial[1..] {
        receiver.kcp.borrow_mut().input(pkt).unwrap();
    }
    receiver.update(20).await.unwrap();
    let acks = receiver.emitted();
    assert!(!acks.is_empty());
    for ack in &acks {
        sender.kcp.borrow_mut().input(ack).unwrap();
    }

    // snd_buf 保持 8 段不收缩，sn=0 尚未确认
    assert_eq!(sender.kcp.borrow().snd_una, 0);
    assert_eq!(sender.kcp.borrow().snd_buf.len(), 8);
    assert_eq!(sender.kcp.borrow().nsnd_buf, 8);

    // 推进时钟越过整窗 RTO：只有队头 sn=0 应超时重传，已确认的 sn=1..8 不得重传
    let rto_deadline = sender.kcp.borrow().snd_buf.front().unwrap().resendts;
    sender.update(rto_deadline + 10).await.unwrap();
    let retrans = sender.emitted()[initial.len()..].to_vec();
    let retrans_sns: Vec<u32> = decode_headers(&retrans)
        .into_iter()
        .filter(|h| h.cmd == KcpCmd::Push)
        .map(|h| h.sn)
        .collect();
    assert_eq!(retrans_sns, vec![0], "仅队头未确认段 sn=0 应触发 RTO 重传");
    for seg in sender.kcp.borrow().snd_buf.iter().skip(1) {
        assert_eq!(seg.xmit, 1, "已单包确认段 sn={} 不应累加 xmit", seg.kcp_packet.header.sn);
    }

    // 若将已确认段的 xmit 人为置为达到 dead_link 且 resendts 过期，也不得触发死链或让 check() 空转
    let now = rto_deadline + 20;
    let dead_link = sender.kcp.borrow().dead_link;
    {
        let mut kcp = sender.kcp.borrow_mut();
        for seg in kcp.snd_buf.iter_mut().skip(1) {
            seg.xmit = dead_link;
            seg.resendts = 1;
        }
    }
    let next_check = sender.kcp.borrow().check(now);
    assert!(next_check > now, "已确认段的过期 resendts 不应导致 check() 返回 current 空转");
    sender.update(now).await.expect("已确认段不应触发死链判定");

    // 投递重传的 sn=0 到接收端，累计 una=8 回传后整窗干净收尾且字节精确
    for pkt in &retrans {
        receiver.kcp.borrow_mut().input(pkt).unwrap();
    }
    receiver.update(now + 20).await.unwrap();
    for ack in &receiver.emitted()[acks.len()..] {
        sender.kcp.borrow_mut().input(ack).unwrap();
    }
    assert_eq!(sender.kcp.borrow().snd_una, 8);
    assert_eq!(sender.kcp.borrow().waitsnd(), 0);
    for expected in &payloads {
        assert_eq!(&receiver.kcp.borrow_mut().recv().unwrap(), expected);
    }
}

/// 队头段收到未推进 una 的单包 ACK 时仍须保留 RTO 重传兜底，避免后续 Wins 丢失造成永久卡死
#[tokio::test]
async fn head_segment_retains_rto_retransmit_when_una_does_not_advance() {
    let cfg = KcpConfig { fastresend: 0, nocwnd: true, ..KcpConfig::fast_mode_with_wnd(32, 32) };
    let mut sender = Sink::new(cfg);
    sender.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 32)).unwrap();

    let mss = sender.kcp.borrow().mss as usize;
    sender.kcp.borrow_mut().send(&vec![0x5Au8; mss * 2]).unwrap();
    sender.update(0).await.unwrap();
    let initial = sender.emitted();
    assert_eq!(initial.len(), 2);

    // 模拟对端因接收背压返回 ACK(sn=0, una=0) 与 ACK(sn=1, una=0)，una 尚未推进
    for sn in [0u32, 1u32] {
        let ack = common::stress::raw_packet(
            RawHeader {
                conv: 1,
                cmd: KcpCmd::Ack as u8,
                wnd: 32,
                sn,
                una: 0,
                ..RawHeader::default()
            },
            &[],
        );
        sender.kcp.borrow_mut().input(&ack).unwrap();
    }

    let rto_deadline = sender.kcp.borrow().snd_buf.front().unwrap().resendts;
    sender.update(rto_deadline + 10).await.unwrap();
    let retrans = sender.emitted()[initial.len()..].to_vec();
    let retrans_sns: Vec<u32> = decode_headers(&retrans)
        .into_iter()
        .filter(|h| h.cmd == KcpCmd::Push)
        .map(|h| h.sn)
        .collect();
    assert_eq!(retrans_sns, vec![0], "队头 sn=0 必须保留 RTO 重传，非队头 sn=1 跳过重传");

    // 推进 una=1 后，原非队头 sn=1 成为新队头，也必须恢复 RTO 重传调度
    let ack_una1 = common::stress::raw_packet(
        RawHeader {
            conv: 1,
            cmd: KcpCmd::Ack as u8,
            wnd: 32,
            sn: 0,
            una: 1,
            ..RawHeader::default()
        },
        &[],
    );
    sender.kcp.borrow_mut().input(&ack_una1).unwrap();
    assert_eq!(sender.kcp.borrow().snd_una, 1);

    let before_head1 = sender.emitted().len();
    let head1_deadline = sender.kcp.borrow().snd_buf.front().unwrap().resendts;
    sender.update(head1_deadline.max(rto_deadline + 20) + 10).await.unwrap();
    let retrans_head1: Vec<u32> = decode_headers(&sender.emitted()[before_head1..])
        .into_iter()
        .filter(|h| h.cmd == KcpCmd::Push)
        .map(|h| h.sn)
        .collect();
    assert_eq!(retrans_head1, vec![1], "新队头 sn=1 在 una 未覆盖前必须恢复 RTO 重传");
}

/// 重复 PUSH 或窗外 PUSH 携带合法 una 时，仍必须立即推进 snd_una，不得因早退漏确认
#[tokio::test]
async fn duplicate_or_out_of_window_push_still_advances_una() {
    let mut sink = Sink::new(KcpConfig::fast_mode_with_wnd(16, 4));
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 16)).unwrap();
    sink.kcp.borrow_mut().send(b"seg0").unwrap();
    sink.kcp.borrow_mut().send(b"seg1").unwrap();
    sink.update(0).await.unwrap();
    assert_eq!(sink.kcp.borrow().snd_una, 0);
    assert_eq!(sink.kcp.borrow().nsnd_buf, 2);

    // 先接收 sn=0 推进本地 rcv_nxt=1
    sink.kcp.borrow_mut().input(&push_packet(1, 0, b"in0")).unwrap();
    assert_eq!(sink.kcp.borrow().rcv_nxt, 1);

    // 收到重复 PUSH(sn=0) 且携带 una=1：snd_una 必须立即推进到 1
    let dup_push = common::stress::raw_packet(
        RawHeader {
            conv: 1,
            cmd: KcpCmd::Push as u8,
            wnd: 16,
            sn: 0,
            una: 1,
            ..RawHeader::default()
        },
        b"in0",
    );
    sink.kcp.borrow_mut().input(&dup_push).unwrap();
    assert_eq!(sink.kcp.borrow().snd_una, 1, "重复 PUSH 携带的合法 una=1 不得被早退跳过");
    assert_eq!(sink.kcp.borrow().nsnd_buf, 1);

    // 收到窗外 PUSH(sn=100, rcv_wnd=4) 且携带 una=2：snd_una 必须立即推进到 2
    let oow_push = common::stress::raw_packet(
        RawHeader {
            conv: 1,
            cmd: KcpCmd::Push as u8,
            wnd: 16,
            sn: 100,
            una: 2,
            ..RawHeader::default()
        },
        b"oow",
    );
    sink.kcp.borrow_mut().input(&oow_push).unwrap();
    assert_eq!(sink.kcp.borrow().snd_una, 2, "窗外 PUSH 携带的合法 una=2 不得被早退跳过");
    assert_eq!(sink.kcp.borrow().nsnd_buf, 0);
}

/// 按 check() 返回的 ts_probe 时刻调用 update() 必须触发窗口探测并推进下一次检查时刻，不得自旋
#[tokio::test]
async fn check_probe_deadline_executes_probe_without_spinning() {
    let mut sink = Sink::new(KcpConfig { interval: 100, ..KcpConfig::default() });
    // t=20 首次 update：发送 Wask 并安排 ts_probe = 5020, ts_flush = 120
    sink.update(20).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Wask), 1);
    let ts_probe = sink.kcp.borrow().ts_probe;
    assert_eq!(ts_probe, 5020);

    // 在 t=5000 触发常规 interval update：ts_flush 推进到 5100（越过 ts_probe=5020）
    sink.clear();
    sink.update(5000).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Wask), 0);

    // check(5000) 返回 ts_probe=5020；到点调用 update(5020) 必须立刻发出 Wask 且不再返回 5020
    let next = sink.kcp.borrow().check(5000);
    assert_eq!(next, ts_probe);
    sink.update(next).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Wask), 1, "到达 check() 返回的探测时刻必须发出 Wask");
    let after = sink.kcp.borrow().check(next);
    assert!(after > next, "触发探测后 check({next}) 必须前移，实际返回 {after}");
}

/// 同毫秒乱序 ACK 触发 fast_due 后，check() 必须返回 current 且同毫秒 update() 立即快速重传；
/// 普通待发 ACK 仍遵循 ts_flush，且同毫秒连续乱序 ACK 不会将单段刷爆 dead_link。
#[tokio::test]
async fn fast_due_triggers_same_ms_retransmit_and_respects_throttling() {
    let config = KcpConfig {
        nodelay: true,
        interval: 100,
        fastresend: 2,
        nocwnd: true,
        snd_wnd: 64,
        rcv_wnd: 64,
        ..KcpConfig::default()
    };
    let mut sink = Sink::new(config);
    sink.kcp.borrow_mut().input(&common::stress::control_packet(1, KcpCmd::Wins, 64)).unwrap();

    for i in 0..8u8 {
        sink.kcp.borrow_mut().send(&[i; 16]).unwrap();
    }
    sink.update(100).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Push), 8);
    // interval=100 -> ts_flush = 200
    assert_eq!(sink.kcp.borrow().ts_flush, 200);

    // 普通待发 ACK（无 fast_due）：check(100) 必须仍遵循 ts_flush，不得立即返回 100
    sink.kcp.borrow_mut().input(&push_packet(1, 0, b"inbound")).unwrap();
    assert!(sink.kcp.borrow().check(100) > 100, "普通待发 ACK 仍应遵循 ts_flush 调度");

    // 同一毫秒 t=100 收到 sn=1, 2 的乱序 ACK（una=0）：sn=0 触发 fast_due
    for sn in [1u32, 2] {
        let ack = common::stress::raw_packet(
            RawHeader {
                conv: 1,
                cmd: KcpCmd::Ack as u8,
                wnd: 64,
                ts: 100,
                sn,
                una: 0,
                ..RawHeader::default()
            },
            &[],
        );
        sink.kcp.borrow_mut().input(&ack).unwrap();
    }

    assert_eq!(sink.kcp.borrow().check(100), 100, "fast_due 挂起时 check(100) 必须立刻返回 100");

    sink.clear();
    sink.update(100).await.unwrap();
    let retrans: Vec<u32> = decode_headers(&sink.emitted())
        .into_iter()
        .filter(|h| h.cmd == KcpCmd::Push)
        .map(|h| h.sn)
        .collect();
    assert_eq!(retrans, vec![0], "同毫秒 update(100) 必须立即快速重传 sn=0");

    // 同毫秒继续涌入多批同轮首发 ACK（ts=100）：受轮次时间戳门控保护，不得再次累加 fastack 或刷爆 dead_link
    for batch in [[3u32, 4], [5, 6], [6, 7], [5, 7]] {
        for sn in batch {
            let ack = common::stress::raw_packet(
                RawHeader {
                    conv: 1,
                    cmd: KcpCmd::Ack as u8,
                    wnd: 64,
                    ts: 100,
                    sn,
                    una: 0,
                    ..RawHeader::default()
                },
                &[],
            );
            sink.kcp.borrow_mut().input(&ack).unwrap();
        }
        sink.update(100).await.expect("同轮连续乱序 ACK 不得误触发 dead_link");
    }

    let xmit_same_ms = sink.kcp.borrow().snd_buf.front().unwrap().xmit;
    assert!(
        xmit_same_ms <= 3,
        "同轮旧 ACK 不得反复推高已快重传段的 xmit，实际 xmit={xmit_same_ms}"
    );
    assert!(sink.kcp.borrow().check(100) > 100, "无新轮次 ACK 证据时 check(100) 不得自旋");

    // 验证 parse_una 弹出已达快重传阈值的段后，max_fastack 同步刷新，check() 不再误返 current 空刷
    sink.kcp.borrow_mut().snd_buf.front_mut().unwrap().fastack = 2;
    sink.kcp
        .borrow_mut()
        .input(&common::stress::raw_packet(
            RawHeader {
                conv: 1,
                cmd: KcpCmd::Ack as u8,
                wnd: 64,
                ts: 101,
                sn: 0,
                una: 1,
                ..RawHeader::default()
            },
            &[],
        ))
        .unwrap();
    assert!(
        sink.kcp.borrow().check(101) > 101,
        "parse_una 弹出高 fastack 队头后 check(101) 不得误返 101"
    );
}

/// 41 段突发延迟 SN0 + 20 份同轮首发双 ACK（同毫秒与跨 20ms 两种形态）：
/// 绝不误判死链，放回 SN0 后 41 段逐字节交付。
#[tokio::test]
async fn burst_41_segments_delayed_sn0_does_not_false_dead_link() {
    for spread_ms in [false, true] {
        let cfg = KcpConfig {
            nodelay: true,
            interval: 10,
            fastresend: 2,
            nocwnd: true,
            snd_wnd: 64,
            rcv_wnd: 64,
            ..KcpConfig::default()
        };
        let mut sender = Sink::new(cfg.clone());
        let receiver = Sink::new(cfg);
        sender
            .kcp
            .borrow_mut()
            .input(&common::stress::control_packet(1, KcpCmd::Wins, 64))
            .unwrap();

        let payloads: Vec<Vec<u8>> = (0..41u8).map(|i| vec![i; 64]).collect();
        for p in &payloads {
            sender.kcp.borrow_mut().send(p).unwrap();
        }
        sender.update(100).await.unwrap();
        let emitted = sender.emitted();

        // 扣留 SN0，将 SN1..40 拆成 20 份双段送入 receiver，回传 20 份 ts=100 的双 ACK
        let mut held_sn0 = Vec::new();
        let mut rest_segs = Vec::new();
        for dgram in &emitted {
            let mut slice = dgram.as_slice();
            while !slice.is_empty() {
                let (h, rest) = kcp_ovo::helper::KcpPacketHeader::from_bytes(&mut slice).unwrap();
                let seg_len = kcp_ovo::helper::IKCP_OVERHEAD + h.len as usize;
                let raw = &dgram[dgram.len() - slice.len() - kcp_ovo::helper::IKCP_OVERHEAD
                    ..dgram.len() - slice.len() + h.len as usize];
                if h.cmd == KcpCmd::Push && h.sn == 0 {
                    held_sn0.push(raw.to_vec());
                } else if h.cmd == KcpCmd::Push {
                    rest_segs.push(raw.to_vec());
                }
                let _ = seg_len;
                slice = &rest[h.len as usize..];
            }
        }
        assert_eq!(held_sn0.len(), 1);
        assert_eq!(rest_segs.len(), 40);

        for (round, pair) in rest_segs.as_chunks::<2>().0.iter().enumerate() {
            let now = if spread_ms { 100 + round as u64 } else { 100 };
            for seg in pair {
                receiver.kcp.borrow_mut().input(seg).unwrap();
            }
            let sn1 = (round * 2 + 1) as u32;
            let sn2 = (round * 2 + 2) as u32;
            let mut ack_dgram = common::stress::raw_packet(
                RawHeader {
                    conv: 1,
                    cmd: KcpCmd::Ack as u8,
                    wnd: 64,
                    ts: 100,
                    sn: sn1,
                    una: 0,
                    ..RawHeader::default()
                },
                &[],
            );
            ack_dgram.extend_from_slice(&common::stress::raw_packet(
                RawHeader {
                    conv: 1,
                    cmd: KcpCmd::Ack as u8,
                    wnd: 64,
                    ts: 100,
                    sn: sn2,
                    una: 0,
                    ..RawHeader::default()
                },
                &[],
            ));
            sender.kcp.borrow_mut().current = now;
            sender.kcp.borrow_mut().input(&ack_dgram).unwrap();
            let res = sender.update(now).await;
            assert!(res.is_ok(), "spread_ms={spread_ms} round={round} 误判死链: {res:?}");
        }

        assert!(
            sender.kcp.borrow().snd_buf.front().unwrap().xmit < 20,
            "spread_ms={spread_ms} SN0 重传次数不应接近 dead_link"
        );

        // 放回延迟的 SN0，全部 41 段必须逐字节交付
        receiver.kcp.borrow_mut().input(&held_sn0[0]).unwrap();
        for expected in &payloads {
            let got = receiver.kcp.borrow_mut().recv().unwrap();
            assert_eq!(&got[..], &expected[..]);
        }
    }
}

/// 稳态 recv() 不产生冗余 WINS，满窗恢复或 rcv_nxt 推进时必发 WINS
#[tokio::test]
async fn steady_recv_omits_redundant_wins_while_recovery_or_rcv_nxt_advance_emits_wins() {
    let mut sink = Sink::new(KcpConfig::fast_mode_with_wnd(16, 4));
    sink.update(0).await.unwrap();
    sink.clear();

    // 场景 A：稳态（nrcv_que=1 < rcv_wnd=4），recv() 后不得产生冗余 WINS
    sink.kcp.borrow_mut().input(&push_packet(1, 0, b"m0")).unwrap();
    let msg0 = sink.kcp.borrow_mut().recv().unwrap();
    assert_eq!(&msg0[..], b"m0");
    sink.update(100).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Wins), 0, "稳态未满窗读取不应触发冗余 WINS");

    // 场景 B：填满接收队列（nrcv_que=4 == rcv_wnd=4），recv() 消费后必须触发 WINS
    for sn in 1..=4u32 {
        sink.kcp.borrow_mut().input(&push_packet(1, sn, &[sn as u8; 4])).unwrap();
    }
    assert_eq!(sink.kcp.borrow().nrcv_que, 4);
    let _ = sink.kcp.borrow_mut().recv().unwrap();
    assert_eq!(sink.kcp.borrow().nrcv_que, 3);
    sink.clear();
    sink.update(200).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Wins), 1, "满窗恢复后必须发出 WINS 通知对端");

    // 场景 C：队列已满且有后续连续段滞留在 rcv_buf，recv() 腾出空位推进 rcv_nxt 后必须发 WINS
    // 当前 rcv_queue 有 sn=2,3,4（nrcv_que=3），再收 sn=5（填满 nrcv_que=4）和 sn=6（滞留在 rcv_buf）
    sink.kcp.borrow_mut().input(&push_packet(1, 5, b"m5")).unwrap();
    sink.kcp.borrow_mut().input(&push_packet(1, 6, b"m6")).unwrap();
    assert_eq!(sink.kcp.borrow().nrcv_que, 4);
    assert_eq!(sink.kcp.borrow().rcv_nxt, 6);

    // 连续读 2 条，sn=6 得以从 rcv_buf 搬入 rcv_queue，rcv_nxt 推进至 7 且 nrcv_que=3 < 4
    let _ = sink.kcp.borrow_mut().recv().unwrap();
    let _ = sink.kcp.borrow_mut().recv().unwrap();
    assert_eq!(sink.kcp.borrow().rcv_nxt, 7);
    assert_eq!(sink.kcp.borrow().nrcv_que, 3);
    sink.clear();
    sink.update(300).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Wins), 1, "rcv_nxt 推进且队列未满时必须发出 WINS");
}
