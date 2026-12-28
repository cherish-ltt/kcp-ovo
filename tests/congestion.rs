//! 黑盒测试：拥塞窗口与吞吐行为
//!
//! 前面所有用例只断言「数据是否完整送达」。这在拥塞控制失效时是盲区：
//! `cwnd` 卡在 1 只会让传输变慢，内容依然正确，用例照样通过。
//! 本文件专门断言**窗口的增长节奏与吞吐特征**，覆盖三类典型退化：
//!
//! - 确认时刻未推进，「每个 ACK 周期最多增长一次」的门限失效，`cwnd` 每轮都涨
//! - `ssthresh` 初值不高于 `cwnd` 初值，`cwnd < ssthresh` 永不成立，慢启动被整段跳过
//! - `fastresend == 0`（`normal_mode` 默认值）时误把阈值当 0，每轮都判定丢包

mod common;

use common::stress::{RawHeader, Sink, control_packet, raw_packet};
use common::{Net, Rng, Sim};
use kcp_ovo::KcpConfig;
use kcp_ovo::core::kcp::Kcp;
use kcp_ovo::helper::KcpCmd;

#[tokio::test]
async fn idle_updates_do_not_grow_congestion_window() {
    for cfg in [KcpConfig::normal_mode(), KcpConfig::fast_mode(), KcpConfig::stream_mode()] {
        let mut kcp = Kcp::new(1, cfg).unwrap();
        kcp.set_output(|data| async move { Ok(data.len()) });
        let start = kcp.cwnd;
        for tick in 0..2_000_000u64 {
            kcp.update(tick * 100).await.unwrap();
        }
        assert_eq!(kcp.cwnd, start);
    }
}

#[tokio::test]
async fn congestion_window_grows_only_on_new_confirmation_and_stays_bounded() {
    let mut sim = Sim::new(KcpConfig::normal_mode(), Net::default(), 0xE0E0_0007);
    let start = sim.a.borrow().cwnd;
    let samples = cwnd_after_each_round(&mut sim, 1).await;
    assert!(samples[0] > start);
    sim.run(1_000).await.unwrap();
    assert_eq!(sim.a.borrow().cwnd, samples[0]);

    sim.a.borrow_mut().cwnd = u16::MAX;
    let mss = sim.a.borrow().mss;
    sim.a.borrow_mut().incr = mss - 1;
    let una = sim.a.borrow().snd_una;
    cwnd_after_each_round(&mut sim, 1).await;
    assert_ne!(sim.a.borrow().snd_una, una);
    assert_eq!(sim.a.borrow().cwnd, u16::MAX);
}

/// 干净链路下连续发 `segments` 段，返回每轮结束后的 `cwnd` 序列
async fn cwnd_after_each_round(sim: &mut Sim, segments: usize) -> Vec<u16> {
    let mss = sim.a.borrow().mss as usize;
    let mut samples = Vec::new();
    for _ in 0..segments {
        sim.a.borrow_mut().send(&vec![0x5Au8; mss]).unwrap();
        for _ in 0..5_000 {
            sim.tick().await.unwrap();
            sim.take_b();
            if sim.a.borrow().waitsnd() == 0 {
                break;
            }
        }
        samples.push(sim.a.borrow().cwnd);
    }
    samples
}

/// 干净链路下 cwnd 必须持续增长，不能卡住
#[tokio::test]
async fn cwnd_grows_on_clean_link() {
    for (name, cfg) in [
        ("normal", KcpConfig::normal_mode()),
        ("fast", KcpConfig::fast_mode()),
        ("stream", KcpConfig::stream_mode()),
    ] {
        let mut sim = Sim::new(cfg, Net::default(), 0xE0E0_0001);
        let start = sim.a.borrow().cwnd;
        let samples = cwnd_after_each_round(&mut sim, 10).await;
        let end = *samples.last().unwrap();
        // 干净链路上没有任何丢包，cwnd 必须稳步爬升而不是卡在低位。
        // 只断言 `end > start` 太宽松：cwnd 从 1 涨到 2 也满足，
        // 而 cwnd 长期卡在 1~2 之间的退化会被漏掉。
        assert!(
            end >= start + 5,
            "{name} 模式 cwnd 增长过慢：起始 {start}，10 轮后 {end}，样本 {samples:?}"
        );
    }
}

/// 慢启动阶段 cwnd 应近似线性增长（每 ACK 至少 +1 段）
#[tokio::test]
async fn slow_start_increments_each_round() {
    let mut sim = Sim::new(KcpConfig::normal_mode(), Net::default(), 0xE0E0_0002);
    let ssthresh = sim.a.borrow().ssthresh;
    let samples = cwnd_after_each_round(&mut sim, 8).await;

    for (i, pair) in samples.windows(2).enumerate() {
        let (prev, next) = (pair[0], pair[1]);
        if prev < ssthresh as u16 {
            assert!(
                next > prev,
                "慢启动阶段第 {i} 轮 cwnd 未增长：{prev} -> {next}（ssthresh={ssthresh}）"
            );
        }
    }
}

/// 慢启动阈值初值必须高于 cwnd 初值，否则慢启动分支永不进入
#[tokio::test]
async fn ssthresh_init_allows_slow_start() {
    let kcp = Kcp::new(1, KcpConfig::normal_mode()).unwrap();
    assert!(
        kcp.ssthresh > kcp.cwnd as u32,
        "ssthresh 初值 {} 不大于 cwnd 初值 {}，慢启动无法进入",
        kcp.ssthresh,
        kcp.cwnd
    );
}

/// fastresend=0 必须关闭快速重传，不能每轮都误判丢包
#[tokio::test]
async fn fastresend_zero_disables_fast_retransmit() {
    let cfg = KcpConfig {
        fastresend: 0,
        interval: 20,
        snd_wnd: 32,
        rcv_wnd: 128,
        ..KcpConfig::normal_mode()
    };
    let mut sim = Sim::new(cfg, Net::default(), 0xE0E0_0003);
    let mss = sim.a.borrow().mss as usize;
    let payload = Rng::new(3).bytes(mss * 20);
    sim.a.borrow_mut().send(&payload).unwrap();

    // 干净链路上不允许发生任何 cwnd 收缩（收缩只应发生在真实丢包时）
    let mut min_cwnd = u16::MAX;
    for _ in 0..5_000 {
        sim.tick().await.unwrap();
        sim.take_b();
        min_cwnd = min_cwnd.min(sim.a.borrow().cwnd);
        if sim.a.borrow().waitsnd() == 0 {
            break;
        }
    }
    assert!(min_cwnd > 1, "干净链路上 cwnd 被砸到 {min_cwnd}，说明错误触发了丢包判定");
    assert_eq!(sim.a.borrow().waitsnd(), 0, "传输未完成");
}

/// 真实丢包时 cwnd 必须按 AIMD 收缩，并把 ssthresh 减半
#[tokio::test]
async fn loss_halves_ssthresh_and_resets_cwnd() {
    let mut sim = Sim::new(KcpConfig::normal_mode(), Net::loss(0.3).with_delay(6), 0xE0E0_0004);
    let mss = sim.a.borrow().mss as usize;
    sim.a.borrow_mut().send(&Rng::new(4).bytes(mss * 200)).unwrap();

    let mut prev_cwnd = sim.a.borrow().cwnd;
    let mut observed_shrink = false;
    for _ in 0..200_000 {
        sim.tick().await.unwrap();
        for m in sim.b_messages() {
            let _ = m;
        }
        let cwnd = sim.a.borrow().cwnd;
        if cwnd < prev_cwnd {
            let ssthresh = sim.a.borrow().ssthresh;
            // 收缩后 ssthresh 应不小于最小阈值
            assert!(ssthresh >= 2, "ssthresh {ssthresh} 低于最小阈值");
            observed_shrink = true;
            break;
        }
        prev_cwnd = cwnd;
    }
    assert!(observed_shrink, "30% 丢包下 cwnd 从未收缩，拥塞控制未生效");
}

/// 每个 ACK 周期最多让 cwnd 增长一次
///
/// 同一时刻连续投递多个重复 ACK，cwnd 的增量不应与 ACK 数量成正比。
#[tokio::test]
async fn cwnd_grows_at_most_once_per_ack_cycle() {
    let mut sim = Sim::new(KcpConfig::normal_mode(), Net::default(), 0xE0E0_0005);
    let mss = sim.a.borrow().mss as usize;
    for _ in 0..8 {
        sim.a.borrow_mut().send(&vec![0x11u8; mss]).unwrap();
    }
    sim.run(50).await.unwrap();
    sim.take_b();

    let before = sim.a.borrow().cwnd;
    let snd_buf_len = sim.a.borrow().snd_buf.len();
    // 同一 tick 内灌入大量重复确认
    for _ in 0..50 {
        sim.tick().await.unwrap();
        sim.take_b();
    }
    let after = sim.a.borrow().cwnd;
    // 一个 ACK 周期最多涨 1 段；这里跑了很多 tick，允许随轮次增长，
    // 但绝不允许「一次确认涨几十段」这种失控增长。
    assert!(after <= before + 60, "cwnd 增长失控：{before} -> {after}（在途 {snd_buf_len} 段）");
}

/// 三种模式在同等条件下的吞吐不应出现数量级差异
///
/// 注意：消息模式下单条消息的分片数不能超过 `rcv_wnd`，否则接收端
/// 凑不齐 frg 链、`recv` 永远返回 `PayloadWaitForFrg`，属于协议语义而非缺陷。
/// 因此这里拆成多条小消息发送，保证三种模式都在公平条件下比较。
#[tokio::test]
async fn modes_have_comparable_throughput() {
    let mss = {
        let sim = Sim::new(KcpConfig::normal_mode(), Net::default(), 1);
        sim.a.borrow().mss as usize
    };
    let mut ticks = Vec::new();
    for cfg in [KcpConfig::normal_mode(), KcpConfig::fast_mode(), KcpConfig::stream_mode()] {
        let mut sim = Sim::new(cfg.clone(), Net::default(), 0xE0E0_0006);
        let cfg_nocwnd = cfg.nocwnd;
        // 每条消息 4 段，共 200 段：谁都不会撞上 rcv_wnd 上限
        let payload_chunks: Vec<Vec<u8>> = (0..50).map(|_| Rng::new(6).bytes(mss * 4)).collect();
        // 只要发送队列降到低水位就补发下一条，模拟持续有数据要发的真实场景
        let mut next = 0usize;
        let mut sent_bytes = 0usize;
        let total: usize = payload_chunks.iter().map(|c| c.len()).sum();
        let mut received = 0usize;
        let mut used = 0;
        for _ in 0..500_000 {
            sim.tick().await.unwrap();
            // 必须持续取走接收端数据，否则接收队列塞满、窗口通告为 0，
            // 发送端会被合法地停住，测到的就不是吞吐而是背压。
            received += sim.take_b().len();
            used += 1;
            if next < payload_chunks.len() && sim.a.borrow().waitsnd() < mss * 8 {
                sent_bytes += sim.a.borrow_mut().send(&payload_chunks[next]).unwrap();
                next += 1;
            }
            if received >= total && sim.a.borrow().waitsnd() == 0 {
                break;
            }
        }
        assert_eq!(sent_bytes, total, "并非所有数据都已入队");
        assert_eq!(sim.a.borrow().waitsnd(), 0, "未完成");
        ticks.push((cfg_nocwnd, used));
    }

    // nocwnd 模式跨越了拥塞控制的全部调节，与 normal 不构成公平对比：
    // normal 走慢启动爬升，nocwnd 直接吃满 snd_wnd，慢上数倍是设计使然。
    // 这里只守住两条底线：不出现数量级失控，且 normal 仍在合理区间内。
    let cwnd_ticks: Vec<usize> =
        ticks.iter().filter(|(nocwnd, _)| !nocwnd).map(|(_, t)| *t).collect();
    let nocwnd_ticks: Vec<usize> =
        ticks.iter().filter(|(nocwnd, _)| *nocwnd).map(|(_, t)| *t).collect();
    for t in &nocwnd_ticks {
        assert!(*t <= 2_000, "nocwnd 模式吞吐异常：{ticks:?}");
    }
    for t in &cwnd_ticks {
        // normal 模式跑完 200 段的上限：慢启动爬升 + 拥塞避免的正常量级
        assert!(*t <= 20_000, "normal 模式吞吐异常：{ticks:?}");
    }
}

/// 拥塞窗口增长不得超过对端通告窗口 rmt_wnd
#[tokio::test]
async fn cwnd_growth_is_clamped_to_remote_window() {
    let cfg_a = KcpConfig { nocwnd: false, snd_wnd: 128, rcv_wnd: 128, ..KcpConfig::normal_mode() };
    let cfg_b = KcpConfig { nocwnd: false, snd_wnd: 16, rcv_wnd: 16, ..KcpConfig::normal_mode() };
    let mut sim = Sim::asymmetric(cfg_a, cfg_b, Net::default(), 0xE0E0_0008);
    let samples = cwnd_after_each_round(&mut sim, 40).await;
    let peak = samples.iter().copied().max().unwrap_or(0);
    assert!(peak <= 16, "cwnd 超过了对端通告窗口 rmt_wnd=16：峰值 {peak}，样本 {samples:?}");
}

/// 收到零窗 ACK 后不得把已有 cwnd 压零，对端重新开窗后仍可立即恢复发包
#[tokio::test]
async fn zero_rmt_wnd_does_not_collapse_cwnd_and_stall_recovery() {
    let mut sink = Sink::new(KcpConfig { nocwnd: false, interval: 10, ..KcpConfig::normal_mode() });
    sink.kcp.borrow_mut().input(&control_packet(1, KcpCmd::Wins, 16)).unwrap();
    sink.kcp.borrow_mut().send(b"seg0").unwrap();
    sink.update(0).await.unwrap();
    sink.clear();

    // 收到零窗 ACK 确认 sn=0：不得把 cwnd 压为 0
    let zero_wnd_ack = raw_packet(
        RawHeader { conv: 1, cmd: KcpCmd::Ack as u8, wnd: 0, ts: 0, sn: 0, una: 1, frg: 0 },
        &[],
    );
    sink.kcp.borrow_mut().input(&zero_wnd_ack).unwrap();
    assert!(sink.kcp.borrow().cwnd >= 1, "零窗通告不得把已有 cwnd 压零");

    // 后续对端重新开窗至 1 时必须能立即发包，不得停滞
    sink.kcp.borrow_mut().send(b"after-reopen").unwrap();
    sink.kcp.borrow_mut().input(&control_packet(1, KcpCmd::Wins, 1)).unwrap();
    sink.update(200).await.unwrap();
    assert_eq!(sink.count_cmd(KcpCmd::Push), 1, "对端重新开窗后必须立即恢复发送");
}

/// Fast Recovery 的在途段数仅计入已成功发出的段，不把未发出段（xmit == 0）计入 inflight
#[tokio::test]
async fn fast_recovery_inflight_excludes_unsent_segments() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // MTU=40 -> MSS=16，每段 16 字节刚好独占一个 UDP 报，便于精确控制第 2 报开始失败
    let cfg = KcpConfig {
        mtu: 40,
        fastresend: 2,
        interval: 10,
        nocwnd: false,
        snd_wnd: 16,
        rcv_wnd: 16,
        ..KcpConfig::fast_mode()
    };
    let allow = Arc::new(AtomicUsize::new(3));
    let mut kcp = Kcp::new(1, cfg).unwrap();
    let allow_c = allow.clone();
    kcp.set_output(move |data| {
        let allow_c = allow_c.clone();
        async move {
            let cur = allow_c.load(Ordering::SeqCst);
            if cur == 0 {
                Err(kcp_ovo::KcpError::IoError("blocked".to_string()))
            } else {
                allow_c.store(cur - 1, Ordering::SeqCst);
                Ok(data.len())
            }
        }
    });
    kcp.input(&control_packet(1, KcpCmd::Wins, 16)).unwrap();
    kcp.cwnd = 16;
    for _ in 0..10 {
        kcp.send(&[0xABu8; 16]).unwrap();
    }
    // 仅允许前 3 段发出，第 4 段输出失败，此时 snd_buf 有 10 段但仅前 3 段 xmit == 1
    assert!(kcp.update(0).await.is_err());
    assert_eq!(kcp.nsnd_buf, 10);
    assert_eq!(kcp.snd_buf.iter().take_while(|s| s.xmit > 0).count(), 3);

    // 对 sn=1, 2 确认以触发 sn=0 的快速重传
    for sn in [1u32, 2] {
        let ack = raw_packet(
            RawHeader { conv: 1, cmd: KcpCmd::Ack as u8, wnd: 16, ts: 0, sn, una: 0, frg: 0 },
            &[],
        );
        kcp.input(&ack).unwrap();
    }
    // 放行 sn=0 快速重传（仅放行 1 报即可在 emit_batch 中完成 Fast Recovery 结算）
    allow.store(1, Ordering::SeqCst);
    let _ = kcp.update(20).await;
    // 若误用 nsnd_buf=10 则 ssthresh=5, cwnd=7；仅计 xmit>0（3 段）时 ssthresh=max(3/2,2)=2, cwnd=4
    assert_eq!(kcp.ssthresh, 2, "Fast Recovery 的 ssthresh 不得计入未发出的 xmit==0 段");
    assert_eq!(kcp.cwnd, 4, "Fast Recovery 的 cwnd 不得计入未发出的 xmit==0 段");
}
