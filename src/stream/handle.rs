use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dashmap::DashMap;
use tokio::sync::Notify;
use tokio::sync::mpsc::{Sender, error::TrySendError};
use tokio::sync::oneshot;

use super::Clinet;
use super::state::{Lifecycle, SendCommand, drain, stopped};
use crate::core::kcp::Kcp;
use crate::{KcpError, KcpResult};

/// 监听器命令到达精准唤醒器：结合每会话边沿去重标记，将多发送端突发压缩为单次入队并低竞争唤醒事件循环。
#[derive(Clone)]
pub(super) struct CommandWake {
    addrs: Arc<Mutex<Vec<SocketAddr>>>,
    notify: Arc<Notify>,
}

/// 单会话唤醒去重令牌：仅在 `false -> true` 边沿向共享队列推送一次地址，避免同会话并发突发争锁与重复堆积。
#[derive(Clone)]
pub(super) struct SessionWake {
    wake: CommandWake,
    addr: SocketAddr,
    queued: Arc<AtomicBool>,
}

impl SessionWake {
    pub(super) fn new(wake: CommandWake, addr: SocketAddr) -> Self {
        Self { wake, addr, queued: Arc::new(AtomicBool::new(false)) }
    }

    #[inline]
    pub(super) fn trigger(&self) {
        if !self.queued.load(Ordering::Acquire) && !self.queued.swap(true, Ordering::AcqRel) {
            self.wake.push(self.addr);
        }
    }

    #[inline]
    pub(super) fn arm_flag(&self) -> Arc<AtomicBool> {
        self.queued.clone()
    }
}

impl CommandWake {
    pub(super) fn new() -> Self {
        Self { addrs: Arc::new(Mutex::new(Vec::new())), notify: Arc::new(Notify::new()) }
    }

    #[inline]
    pub(super) fn push(&self, addr: SocketAddr) {
        self.addrs.lock().expect("wake lock poisoned").push(addr);
        self.notify.notify_one();
    }

    pub(super) fn take_into(&self, out: &mut Vec<SocketAddr>) {
        let mut guard = self.addrs.lock().expect("wake lock poisoned");
        out.append(&mut guard);
        if guard.capacity() > 64 {
            guard.shrink_to(64);
        }
    }

    pub(super) async fn notified(&self) {
        self.notify.notified().await;
    }

    #[cfg(test)]
    pub(super) fn queued_len(&self) -> usize {
        self.addrs.lock().expect("wake lock poisoned").len()
    }
}

/// 可克隆的连接发送句柄；接收和生命周期仍由 [`super::KcpStream`] 管理。
#[derive(Clone)]
pub struct KcpSender {
    pub(super) channel: Sender<SendCommand>,
    pub(super) lifecycle: Arc<Lifecycle>,
    pub(super) mss: usize,
    pub(super) wake: Option<SessionWake>,
}

impl KcpSender {
    /// 等待有界队列空间并入队；成功不代表对端已接收。
    pub fn send(
        &self,
        data: &[u8],
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        let request = self.prepare(data);
        async move {
            let (sender, data) = request?;
            sender.enqueue(SendCommand::Data(data)).await
        }
    }

    /// 接管独立载荷缓冲区并等待有界队列空间入队（零拷贝路径，避免为调用方已持有的 `Vec<u8>` 再次分配拷贝）。
    pub fn send_owned(
        &self,
        data: Vec<u8>,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        let request = self.prepare_owned(data);
        async move {
            let (sender, data) = request?;
            sender.enqueue(SendCommand::Data(data)).await
        }
    }

    /// 尝试入队；队满或连接终止时明确报错（先预留槽位再复制载荷，满队拒绝零载荷分配）。
    pub fn try_send(&self, data: &[u8]) -> KcpResult<()> {
        self.lifecycle.with_open(|| ())?;
        Kcp::validate_send_size(data.len(), self.mss, false)?;
        let permit = self
            .channel
            .try_reserve()
            .map_err(|e| KcpError::IoError(format!("stream try send err:{e}")))?;
        self.lifecycle.with_open(|| permit.send(SendCommand::Data(data.to_vec())))?;
        self.notify_wake();
        Ok(())
    }

    /// 接管独立载荷缓冲区并尝试非阻塞入队；先校验长度并 `try_reserve()` 预留槽位再提交，零载荷拷贝。
    pub fn try_send_owned(&self, data: Vec<u8>) -> KcpResult<()> {
        self.lifecycle.with_open(|| ())?;
        Kcp::validate_send_size(data.len(), self.mss, false)?;
        let permit = self
            .channel
            .try_reserve()
            .map_err(|e| KcpError::IoError(format!("stream try send err:{e}")))?;
        self.lifecycle.with_open(|| permit.send(SendCommand::Data(data)))?;
        self.notify_wake();
        Ok(())
    }

    /// 查询当前连接单条消息允许的最大字节数（`255 * mss`）。
    #[inline]
    pub fn max_message_size(&self) -> usize {
        self.mss * u8::MAX as usize
    }

    /// 等待屏障前成功入队的数据获得 KCP 确认，并输出待发 ACK/窗口通告。
    pub fn drain(
        &self,
        wait: Duration,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        drain(Ok(self.clone()), wait)
    }

    fn prepare(&self, data: &[u8]) -> KcpResult<(Self, Vec<u8>)> {
        self.lifecycle.with_open(|| ())?;
        Kcp::validate_send_size(data.len(), self.mss, false)?;
        Ok((self.clone(), data.to_vec()))
    }

    fn prepare_owned(&self, data: Vec<u8>) -> KcpResult<(Self, Vec<u8>)> {
        self.lifecycle.with_open(|| ())?;
        Kcp::validate_send_size(data.len(), self.mss, false)?;
        Ok((self.clone(), data))
    }

    #[inline]
    fn notify_wake(&self) {
        if let Some(wake) = &self.wake {
            wake.trigger();
        }
    }

    pub(super) async fn enqueue(&self, command: SendCommand) -> KcpResult<()> {
        match self.channel.try_reserve() {
            Ok(permit) => self.lifecycle.with_open(|| permit.send(command))?,
            Err(TrySendError::Closed(_)) => return Err(stopped("send worker stopped")),
            Err(TrySendError::Full(_)) => {
                let permit =
                    self.lifecycle.reserve_open(&self.channel, "send worker stopped").await?;
                self.lifecycle.with_open(|| permit.send(command))?;
            },
        }
        self.notify_wake();
        Ok(())
    }
}

/// 可克隆的监听器发送句柄，只能向已有会话发送。
#[derive(Clone)]
pub struct KcpListenerSender {
    pub(super) clients: Arc<DashMap<SocketAddr, Clinet>>,
    pub(super) lifecycle: Arc<Lifecycle>,
}

impl KcpListenerSender {
    /// 调用时捕获当前会话，等待其有界 FIFO 空间后入队。
    pub fn send_to(
        &self,
        data: &[u8],
        addr: SocketAddr,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        let request = self.target(addr).and_then(|sender| sender.prepare(data));
        async move {
            let (sender, data) = request?;
            sender.enqueue(SendCommand::Data(data)).await
        }
    }

    /// 调用时捕获当前会话并接管独立载荷缓冲区入队（零拷贝路径）。
    pub fn send_owned_to(
        &self,
        data: Vec<u8>,
        addr: SocketAddr,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        let request = self.target(addr).and_then(|sender| sender.prepare_owned(data));
        async move {
            let (sender, data) = request?;
            sender.enqueue(SendCommand::Data(data)).await
        }
    }

    /// 尝试向当前已有会话非阻塞发送数据（先预留槽位再复制载荷，满队拒绝零载荷分配）。
    pub fn try_send_to(&self, data: &[u8], addr: SocketAddr) -> KcpResult<()> {
        self.target(addr)?.try_send(data)
    }

    /// 尝试向当前已有会话非阻塞发送独立载荷缓冲区（先校验长度并 `try_reserve()` 预留槽位再提交）。
    pub fn try_send_owned_to(&self, data: Vec<u8>, addr: SocketAddr) -> KcpResult<()> {
        self.target(addr)?.try_send_owned(data)
    }

    /// 调用时绑定当前会话的确认屏障，期限及成功语义与 [`KcpSender::drain`] 相同。
    pub fn drain_to(
        &self,
        addr: SocketAddr,
        wait: Duration,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        drain(self.target(addr), wait)
    }

    fn target(&self, addr: SocketAddr) -> KcpResult<KcpSender> {
        self.lifecycle.with_open(|| ())?;
        self.clients
            .get(&addr)
            .map(|client| client.sender.clone())
            .ok_or_else(|| KcpError::IoError("session unavailable".to_string()))
    }
}

pub(super) struct ReceivedMessage {
    pub(super) data: Vec<u8>,
    pub(super) addr: SocketAddr,
    pub(super) valid: Arc<Lifecycle>,
}

pub(super) struct CloseRequest {
    pub(super) addr: SocketAddr,
    pub(super) target: u64,
    pub(super) completed: oneshot::Sender<bool>,
}

pub(super) async fn close_session(
    sender: Sender<CloseRequest>,
    lifecycle: Arc<Lifecycle>,
    addr: SocketAddr,
    target: Option<u64>,
) -> KcpResult<bool> {
    lifecycle.with_open(|| ())?;
    let Some(target) = target else { return Ok(false) };
    let (completed, result) = oneshot::channel();
    let permit = lifecycle.reserve_open(&sender, "listener stopped").await?;
    lifecycle.with_open(|| permit.send(CloseRequest { addr, target, completed }))?;
    lifecycle.await_reply(result, "listener stopped").await
}

pub(super) fn finish_close(
    clients: &DashMap<SocketAddr, Clinet>,
    lifecycle: &Lifecycle,
    request: CloseRequest,
) -> bool {
    let mut removed = false;
    let _ = lifecycle.with_open(|| {
        removed = clients
            .remove_if(&request.addr, |_, client| {
                if client.id != request.target {
                    return false;
                }
                client.received.close();
                client.sender.lifecycle.close();
                true
            })
            .is_some();
        let _ = request.completed.send(removed);
    });
    removed
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::*;
    use crate::KcpConfig;
    use crate::stream::KcpListener;
    use crate::stream::state::{Diagnostics, finish_drain};

    fn client(id: u64) -> (Clinet, mpsc::Receiver<SendCommand>) {
        let (channel, commands) = mpsc::channel(1);
        let client = Clinet {
            sender: KcpSender { channel, lifecycle: Lifecycle::new(), mss: 1372, wake: None },
            received: Lifecycle::new(),
            id,
            diagnostics: Diagnostics::new(&Kcp::new(1, KcpConfig::fast_mode()).unwrap()),
        };
        (client, commands)
    }

    #[tokio::test]
    async fn close_rejects_reserved_send_and_preserves_committed_result() {
        let (channel, mut commands) = mpsc::channel(1);
        let lifecycle = Lifecycle::new();
        let sender = KcpSender { channel, lifecycle: lifecycle.clone(), mss: 1372, wake: None };
        let committed = sender.send(b"committed").await;
        let waiting = sender.send(b"waiting");
        tokio::pin!(waiting);
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending()
        );
        lifecycle.close();
        assert!(committed.is_ok());
        assert!(waiting.await.is_err());
        assert!(sender.send(b"closed").await.is_err());
        assert!(sender.try_send(b"closed").is_err());
        assert!(
            matches!(commands.recv().await, Some(SendCommand::Data(data)) if data == b"committed")
        );
        assert!(commands.try_recv().is_err());
    }

    #[tokio::test]
    async fn cancelled_queue_wait_does_not_enqueue_and_drain_preserves_committed_success()
    -> Result<(), &'static str> {
        let (channel, mut commands) = mpsc::channel(1);
        let lifecycle = Lifecycle::new();
        let sender = KcpSender { channel, lifecycle: lifecycle.clone(), mss: 1372, wake: None };
        sender.try_send(b"first").unwrap();
        let mut waiting = Box::pin(sender.send(b"cancelled"));
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending()
        );
        drop(waiting);
        assert!(matches!(commands.recv().await, Some(SendCommand::Data(_))));
        assert!(commands.try_recv().is_err());
        let waiting = sender.drain(Duration::from_secs(1));
        tokio::pin!(waiting);
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending()
        );
        let Some(SendCommand::Drain(reply)) = commands.recv().await else {
            return Err("missing barrier");
        };
        lifecycle.with_open(|| reply.send(())).unwrap().unwrap();
        lifecycle.close();
        waiting.await.unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn termination_wakes_drain_before_worker_drops_reply() -> Result<(), &'static str> {
        let (channel, mut commands) = mpsc::channel(1);
        let lifecycle = Lifecycle::new();
        let sender = KcpSender { channel, lifecycle: lifecycle.clone(), mss: 1372, wake: None };
        let waiting = sender.drain(Duration::from_secs(60));
        tokio::pin!(waiting);
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending()
        );
        let Some(SendCommand::Drain(reply)) = commands.recv().await else {
            return Err("missing barrier");
        };
        lifecycle.close();
        assert!(waiting.await.is_err());
        assert!(lifecycle.with_open(|| reply.send(())).is_err());
        let (reply, completed) = oneshot::channel::<()>();
        assert!(lifecycle.with_open(|| reply.send(())).is_err());
        assert!(completed.await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_close_only_takes_effect_after_enqueue() {
        let addr = "127.0.0.1:1".parse().unwrap();
        let clients = DashMap::new();
        let lifecycle = Lifecycle::new();
        let (tx, mut requests) = mpsc::channel(1);
        clients.insert(addr, client(1).0);
        let mut admitted = Box::pin(close_session(tx.clone(), lifecycle.clone(), addr, Some(1)));
        assert!(poll_fn(|cx| Poll::Ready(admitted.as_mut().poll(cx))).await.is_pending());
        let mut waiting = Box::pin(close_session(tx.clone(), lifecycle.clone(), addr, Some(1)));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending());
        drop(waiting);
        let request = requests.try_recv().unwrap();
        finish_close(&clients, &lifecycle, request);
        assert!(admitted.await.unwrap());
        assert!(requests.try_recv().is_err());

        clients.insert(addr, client(2).0);
        let mut cancelled = Box::pin(close_session(tx, lifecycle.clone(), addr, Some(2)));
        assert!(poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx))).await.is_pending());
        drop(cancelled);
        finish_close(&clients, &lifecycle, requests.try_recv().unwrap());
        assert!(clients.is_empty());
    }

    #[tokio::test]
    async fn stopped_listener_wakes_queued_and_unqueued_requests() {
        let addr = "127.0.0.1:1".parse().unwrap();
        let lifecycle = Lifecycle::new();
        let (tx, mut requests) = mpsc::channel(1);
        let mut admitted = Box::pin(close_session(tx.clone(), lifecycle.clone(), addr, Some(1)));
        assert!(poll_fn(|cx| Poll::Ready(admitted.as_mut().poll(cx))).await.is_pending());
        let mut waiting = Box::pin(close_session(tx, lifecycle.clone(), addr, Some(1)));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending());
        lifecycle.close();
        assert!(admitted.await.is_err());
        assert!(waiting.await.is_err());
        let request = requests.try_recv().unwrap();
        assert!(request.completed.is_closed());
        assert!(requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn close_and_drain_committed_results_survive_delayed_observation()
    -> Result<(), &'static str> {
        let addr = "127.0.0.1:1".parse().unwrap();
        let kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        for committed in [false, true] {
            let clients = DashMap::new();
            let (session, mut commands) = client(1);
            let session_lifetime = session.sender.lifecycle.clone();
            let mut drain = Box::pin(session.sender.drain(Duration::from_secs(60)));
            assert!(poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx))).await.is_pending());
            let Some(SendCommand::Drain(reply)) = commands.recv().await else {
                return Err("missing drain barrier");
            };
            let mut pending = Some(reply);
            clients.insert(addr, session);
            if committed {
                finish_drain(&kcp, &mut pending, &session_lifetime);
            }
            let lifecycle = Lifecycle::new();
            let (tx, mut requests) = mpsc::channel(1);
            let mut close = Box::pin(close_session(tx, lifecycle.clone(), addr, Some(1)));
            assert!(poll_fn(|cx| Poll::Ready(close.as_mut().poll(cx))).await.is_pending());
            finish_close(&clients, &lifecycle, requests.try_recv().unwrap());
            lifecycle.close();
            assert!(close.await.unwrap());
            finish_drain(&kcp, &mut pending, &session_lifetime);
            assert_eq!(drain.await.is_ok(), committed);
        }
        Ok(())
    }

    #[tokio::test]
    async fn close_discards_only_uncommitted_receive_and_reclaims_history() {
        let addr = "127.0.0.1:1".parse().unwrap();
        let clients = Arc::new(DashMap::new());
        let lifecycle = Lifecycle::new();
        let (close_tx, mut requests) = mpsc::channel(1);
        let (messages, recv_rx) = mpsc::channel(2);
        let mut listener = KcpListener {
            clients: clients.clone(),
            main_handle: tokio::spawn(std::future::pending()),
            recv_rx,
            close_tx,
            local_addr: addr,
            mss: 1376,
            session_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            lifecycle: lifecycle.clone(),
            timer_wakeups: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        };
        for id in 0..1000 {
            let (session, _) = client(id);
            let previous = Arc::downgrade(&session.received);
            messages
                .send(ReceivedMessage {
                    data: id.to_le_bytes().to_vec(),
                    addr,
                    valid: session.received.clone(),
                })
                .await
                .unwrap();
            clients.insert(addr, session);
            let received = if id % 2 == 0 { Some(listener.recv().await.unwrap()) } else { None };
            let mut close = Box::pin(listener.close_session(addr));
            let request = timeout(Duration::from_secs(1), async {
                tokio::select! {
                    result = &mut close => panic!("close completed before execution: {result:?}"),
                    request = requests.recv() => request.unwrap(),
                }
            })
            .await
            .unwrap();
            finish_close(&clients, &lifecycle, request);
            assert!(close.await.unwrap());
            if let Some((data, _)) = received {
                assert_eq!(data, id.to_le_bytes());
            } else {
                let (next, _) = client(id + 1);
                messages
                    .send(ReceivedMessage {
                        data: b"next".to_vec(),
                        addr,
                        valid: next.received.clone(),
                    })
                    .await
                    .unwrap();
                clients.insert(addr, next);
                assert_eq!(listener.recv().await.unwrap().0, b"next");
                clients.clear();
            }
            assert!(previous.upgrade().is_none(), "closed instance retained historical state");
            assert!(clients.is_empty());
        }
    }

    #[test]
    fn command_wake_deduplicates_concurrent_bursts_and_never_loses_wakeups() {
        use std::sync::Barrier;

        let wake = CommandWake::new();
        let addr: SocketAddr = "127.0.0.1:4242".parse().unwrap();
        let session_wake = SessionWake::new(wake.clone(), addr);
        let flag = session_wake.arm_flag();

        // 4 个发送线程并发向同一会话触发 10000 次突发唤醒，队列中只应存在 1 条去重记录。
        let barrier = Arc::new(Barrier::new(4));
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let sw = session_wake.clone();
                let b = barrier.clone();
                std::thread::spawn(move || {
                    b.wait();
                    for _ in 0..10_000 {
                        sw.trigger();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(wake.queued_len(), 1);

        let mut drained = Vec::new();
        wake.take_into(&mut drained);
        assert_eq!(drained, vec![addr]);
        assert_eq!(wake.queued_len(), 0);

        // 消费前清标志，随后再次突发仍必须能重新入队，保证不丢唤醒。
        flag.store(false, Ordering::Release);
        session_wake.trigger();
        session_wake.trigger();
        assert_eq!(wake.queued_len(), 1);
        drained.clear();
        wake.take_into(&mut drained);
        assert_eq!(drained, vec![addr]);
    }
}
