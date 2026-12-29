use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

use super::handle::KcpSender;
use crate::core::kcp::Kcp;
use crate::{KcpError, KcpResult};

/// 同一连接的一次完整协议采样，不代表对端在线或应用已经读取数据。
#[derive(Debug, Clone, Copy)]
pub struct KcpDiagnostics {
    /// 平滑 RTT（毫秒）；尚无有效样本时为 `None`，有效零毫秒为 `Some(0)`。
    pub smoothed_rtt_ms: Option<u64>,
    /// 本地重传超时估计（毫秒）。
    pub retransmission_timeout_ms: u64,
    /// 对端最近通告的剩余窗口（段）；未见对端时为 `None`。
    pub remote_window_segments: Option<u16>,
    /// 本地拥塞窗口（段）。
    pub congestion_window_segments: u16,
    /// KCP 内部待发送段数（不含高层发送通道积压）。
    pub queued_send_segments: usize,
    /// KCP 已发送但尚未累计确认的段数。
    pub in_flight_segments: usize,
    /// 本次采样的单调时钟时刻。
    pub sampled_at: Instant,
}

impl KcpDiagnostics {
    fn sample(kcp: &Kcp) -> Self {
        Self {
            smoothed_rtt_ms: kcp.rtt_sampled.then_some(kcp.rx_srtt as u64),
            retransmission_timeout_ms: kcp.rx_rto,
            remote_window_segments: kcp.peer_seen.then_some(kcp.rmt_wnd),
            congestion_window_segments: kcp.cwnd,
            queued_send_segments: kcp.nsnd_que,
            in_flight_segments: kcp.nsnd_buf,
            sampled_at: Instant::now(),
        }
    }
}

#[derive(Clone)]
pub(super) struct Diagnostics(Arc<Mutex<KcpDiagnostics>>);

impl Diagnostics {
    pub(super) fn new(kcp: &Kcp) -> Self {
        Self(Arc::new(Mutex::new(KcpDiagnostics::sample(kcp))))
    }

    pub(super) fn update(&self, kcp: &Kcp) {
        if let Ok(mut snapshot) = self.0.try_lock() {
            *snapshot = KcpDiagnostics::sample(kcp);
        }
    }

    pub(super) fn get(&self) -> KcpResult<KcpDiagnostics> {
        self.0
            .try_lock()
            .map(|snapshot| *snapshot)
            .map_err(|e| KcpError::IoError(format!("diagnostics unavailable: {e}")))
    }
}

pub(super) struct Lifecycle {
    open: Mutex<bool>,
    open_flag: AtomicBool,
    stopped: Notify,
}

impl Lifecycle {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(true),
            open_flag: AtomicBool::new(true),
            stopped: Notify::new(),
        })
    }

    #[inline]
    pub(super) fn is_open(&self) -> bool {
        self.open_flag.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn ensure_open(&self) -> KcpResult<()> {
        if self.is_open() { Ok(()) } else { Err(stopped("send worker stopped")) }
    }

    pub(super) fn try_is_open(&self) -> KcpResult<bool> {
        self.open
            .try_lock()
            .map(|open| *open)
            .map_err(|e| KcpError::IoError(format!("lifecycle unavailable: {e}")))
    }

    pub(super) fn with_open<T>(&self, commit: impl FnOnce() -> T) -> KcpResult<T> {
        let open = self.open.lock().expect("lifecycle lock poisoned");
        if !*open {
            return Err(stopped("send worker stopped"));
        }
        Ok(commit())
    }

    pub(super) fn close(&self) {
        *self.open.lock().expect("lifecycle lock poisoned") = false;
        self.open_flag.store(false, Ordering::Release);
        self.stopped.notify_waiters();
    }

    pub(super) async fn closed(&self) {
        let stopped = self.stopped.notified();
        tokio::pin!(stopped);
        stopped.as_mut().enable();
        if self.is_open() {
            stopped.await;
        }
    }

    pub(super) async fn reserve_open<'a, T>(
        &self,
        tx: &'a tokio::sync::mpsc::Sender<T>,
        msg: &str,
    ) -> KcpResult<tokio::sync::mpsc::Permit<'a, T>> {
        tokio::select! {
            biased;
            () = self.closed() => Err(stopped(msg)),
            permit = tx.reserve() => permit.map_err(|_| stopped(msg)),
        }
    }

    pub(super) async fn await_reply<T>(
        &self,
        mut rx: oneshot::Receiver<T>,
        msg: &str,
    ) -> KcpResult<T> {
        tokio::select! {
            biased;
            res = &mut rx => res.map_err(|_| stopped(msg)),
            () = self.closed() => rx.try_recv().map_err(|_| stopped(msg)),
        }
    }
}

pub(super) struct StopGuard(pub(super) Arc<Lifecycle>);

impl Drop for StopGuard {
    fn drop(&mut self) {
        self.0.close();
    }
}

pub(super) enum SendCommand {
    Data(Vec<u8>),
    Drain(oneshot::Sender<()>),
}

pub(super) fn stopped(msg: &str) -> KcpError {
    KcpError::IoError(msg.to_string())
}

pub(super) async fn drain(sender: KcpResult<KcpSender>, wait: Duration) -> KcpResult<()> {
    let sender = sender?;
    let (reply, completed) = oneshot::channel();
    timeout(wait, async {
        sender.enqueue(SendCommand::Drain(reply)).await?;
        sender.lifecycle.await_reply(completed, "send worker stopped").await
    })
    .await
    .map_err(|_| KcpError::TimedOut)?
}

pub(super) fn finish_drain(
    kcp: &Kcp,
    pending: &mut Option<oneshot::Sender<()>>,
    lifecycle: &Lifecycle,
) {
    if pending.as_ref().is_some_and(|r| r.is_closed() || kcp.is_drained()) {
        let _ = lifecycle.with_open(|| pending.take().unwrap().send(()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::KcpConfig;
    use crate::helper::{KcpCmd, KcpPacketHeader};
    use tokio::sync::mpsc;

    #[test]
    fn query_and_sampling_never_wait_for_another_reader() {
        let kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let cache = Diagnostics::new(&kcp);
        let held = cache.0.lock().unwrap();
        assert!(cache.get().is_err());
        cache.update(&kcp);
        assert_eq!(held.queued_send_segments, 0);
    }

    #[tokio::test]
    async fn lifecycle_commit_never_blocks_diagnostic_queries() {
        use super::super::{KcpListener, KcpStream};
        use std::sync::mpsc;

        timeout(Duration::from_secs(10), async {
            let mut listener = KcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut stream = KcpStream::connect(listener.local_addr()).await.unwrap();
            stream.send(b"diagnostics").await.unwrap();
            let (_, peer) = listener.recv().await.unwrap();
            let session = listener.clients.get(&peer).unwrap().sender.lifecycle.clone();
            let gates = [stream.data_sender.lifecycle.clone(), listener.lifecycle.clone(), session];
            for (index, lifecycle) in gates.into_iter().enumerate() {
                let (ready_tx, ready_rx) = mpsc::channel();
                let (release_tx, release_rx) = mpsc::channel();
                let holder = std::thread::spawn(move || {
                    lifecycle
                        .with_open(|| {
                            ready_tx.send(()).unwrap();
                            release_rx.recv_timeout(Duration::from_secs(2)).is_ok()
                        })
                        .unwrap()
                });
                ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                let result =
                    if index == 0 { stream.diagnostics() } else { listener.diagnostics_for(peer) };
                let release = release_tx.send(());
                assert!(holder.join().unwrap(), "diagnostic query waited for lifecycle gate");
                release.unwrap();
                assert!(result.is_err());
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn valid_zero_rtt_is_known_but_retransmitted_rtt_stays_unknown() {
        for retransmit in [false, true] {
            let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
            kcp.set_output(|data| async move { Ok(data.len()) });
            kcp.send(b"sample").unwrap();
            kcp.update(1000).await.unwrap();
            if retransmit {
                kcp.update(2000).await.unwrap();
            }
            let header = KcpPacketHeader::new(1, KcpCmd::Ack, 0, 128, 1000, 0, 1, 0);
            kcp.input(&header.to_bytes().unwrap()).unwrap();
            assert_eq!(KcpDiagnostics::sample(&kcp).smoothed_rtt_ms, (!retransmit).then_some(0));
        }
    }

    #[tokio::test]
    async fn blocked_output_preserves_sample_age_without_blocking_queries() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        kcp.set_output(|_| std::future::pending());
        kcp.send(b"pending output").unwrap();
        let cache = Diagnostics::new(&kcp);
        let sampled_at = cache.get().unwrap().sampled_at;
        let update = kcp.update(1000);
        tokio::pin!(update);
        tokio::select! {
            biased;
            result = &mut update => panic!("output did not block: {result:?}"),
            () = std::future::ready(()) => {},
        }
        for _ in 0..1000 {
            let snapshot = cache.get().unwrap();
            assert_eq!(snapshot.sampled_at, sampled_at);
            assert_eq!(snapshot.queued_send_segments, 1);
            assert_eq!(snapshot.in_flight_segments, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_includes_full_command_queue_and_cancellation_leaves_no_request() {
        let (tx, mut rx) = mpsc::channel(1);
        tx.send(SendCommand::Data(vec![1])).await.unwrap();
        let sender =
            KcpSender { channel: tx.clone(), lifecycle: Lifecycle::new(), mss: 1372, wake: None };
        assert_eq!(
            drain(Ok(sender.clone()), Duration::from_secs(1)).await,
            Err(KcpError::TimedOut)
        );
        assert!(matches!(rx.recv().await, Some(SendCommand::Data(_))));
        assert!(rx.try_recv().is_err());

        let waiting = tokio::spawn(drain(Ok(sender), Duration::from_secs(1)));
        let mut reply = match rx.recv().await {
            Some(SendCommand::Drain(reply)) => reply,
            _ => panic!("expected a drain request"),
        };
        assert_eq!(waiting.await.unwrap(), Err(KcpError::TimedOut));
        reply.closed().await;
    }

    #[tokio::test]
    async fn stopping_worker_wakes_pending_drain() {
        let (tx, mut rx) = mpsc::channel(1);
        let sender = KcpSender { channel: tx, lifecycle: Lifecycle::new(), mss: 1372, wake: None };
        let waiting = tokio::spawn(drain(Ok(sender), Duration::from_secs(60)));
        let request = rx.recv().await.unwrap();
        drop(request);
        assert!(matches!(waiting.await.unwrap(), Err(KcpError::IoError(_))));
    }

    #[tokio::test]
    async fn barrier_waits_for_wrapped_data_and_ack_output() {
        let mut sender = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let mut peer = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        sender.snd_nxt = u32::MAX;
        sender.snd_una = u32::MAX;
        peer.rcv_nxt = u32::MAX;
        let (out, mut packets) = mpsc::unbounded_channel();
        sender.set_output(move |data| {
            let out = out.clone();
            async move {
                let len = data.len();
                out.send(data).unwrap();
                Ok(len)
            }
        });
        let (out, mut acks) = mpsc::unbounded_channel();
        peer.set_output(move |data| {
            let out = out.clone();
            async move {
                let len = data.len();
                out.send(data).unwrap();
                Ok(len)
            }
        });
        sender.send(b"wrapped").unwrap();
        let (reply, mut done) = oneshot::channel();
        let mut pending = Some(reply);
        let lifecycle = Lifecycle::new();
        finish_drain(&sender, &mut pending, &lifecycle);
        assert!(done.try_recv().is_err());
        sender.update(0).await.unwrap();
        while let Ok(packet) = packets.try_recv() {
            peer.input(&packet).unwrap();
        }
        assert_eq!(&peer.recv().unwrap()[..], b"wrapped");
        assert!(!peer.is_drained(), "unflushed ACK must prevent completion");
        peer.update(0).await.unwrap();
        while let Ok(packet) = acks.try_recv() {
            sender.input(&packet).unwrap();
        }
        assert_eq!(sender.snd_una, 0);
        finish_drain(&sender, &mut pending, &lifecycle);
        done.await.unwrap();
        assert!(peer.is_drained());
    }

    #[tokio::test]
    async fn barrier_waits_for_cumulative_confirmation_after_receive_backpressure() {
        let config = KcpConfig { rcv_wnd: 1, ..KcpConfig::fast_mode() };
        let mut receiver = Kcp::new(1, config).unwrap();
        let (out, mut packets) = mpsc::unbounded_channel();
        receiver.set_output(move |data| {
            let out = out.clone();
            async move {
                let len = data.len();
                out.send(data).unwrap();
                Ok(len)
            }
        });
        for sn in 0..2 {
            let mut packet =
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, sn, 0, 1).to_bytes().unwrap();
            packet.extend_from_slice(&[sn as u8]);
            receiver.input(&packet).unwrap();
        }
        receiver.update(0).await.unwrap();
        let datagram = packets.try_recv().unwrap();
        let mut rest = datagram.as_slice();
        for sn in 0..2 {
            let (header, tail) = KcpPacketHeader::from_bytes(&mut rest).unwrap();
            assert_eq!(header.cmd, KcpCmd::Ack);
            assert_eq!(header.sn, sn);
            assert_eq!(header.una, 1);
            rest = &tail[header.len as usize..];
        }
        assert!(rest.is_empty());
        assert!(packets.try_recv().is_err());
        for byte in 0..2 {
            assert_eq!(receiver.recv().unwrap().as_slice(), &[byte]);
        }
        assert_eq!(receiver.rcv_nxt, 2);
        let (reply, mut completed) = oneshot::channel();
        let mut pending = Some(reply);
        let lifecycle = Lifecycle::new();
        finish_drain(&receiver, &mut pending, &lifecycle);
        assert!(
            matches!(completed.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "latest cumulative confirmation has not been output"
        );

        receiver.update(20).await.unwrap();
        let (header, _) =
            KcpPacketHeader::from_bytes(&mut packets.try_recv().unwrap().as_slice()).unwrap();
        assert_eq!(header.cmd, KcpCmd::Wins);
        assert_eq!(header.una, 2);
        finish_drain(&receiver, &mut pending, &lifecycle);
        completed.await.unwrap();
    }

    #[test]
    #[ignore = "manual sampling-cost measurement; run with --release --ignored --nocapture"]
    fn sampling_cost() {
        let kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let cache = Diagnostics::new(&kcp);
        let iterations = 1_000_000;
        let started = Instant::now();
        for _ in 0..iterations {
            cache.update(std::hint::black_box(&kcp));
        }
        let update_ns = started.elapsed().as_nanos() / iterations;
        let started = Instant::now();
        for _ in 0..iterations {
            std::hint::black_box(cache.get().unwrap());
        }
        let query_ns = started.elapsed().as_nanos() / iterations;
        println!(
            "diagnostics: {update_ns} ns/sample, {query_ns} ns/query ({iterations} iterations)"
        );
    }
}
