use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use log::error;
use tokio::net::UdpSocket;
use tokio::sync::mpsc::{Sender, error::TrySendError};
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout};

use super::state::{Lifecycle, SendCommand, drain};
use super::{Clinet, is_transient_send_err};
use crate::core::kcp::Kcp;
use crate::{KcpError, KcpResult};

/// 可克隆的连接发送句柄；接收和生命周期仍由 [`super::KcpStream`] 管理。
#[derive(Clone)]
pub struct KcpSender {
    pub(super) channel: Sender<SendCommand>,
    pub(super) lifecycle: Arc<Lifecycle>,
    pub(super) mss: usize,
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

    /// 尝试入队；队满或连接终止时明确报错。
    pub fn try_send(&self, data: &[u8]) -> KcpResult<()> {
        let (sender, data) = self.prepare(data)?;
        sender.lifecycle.with_open(|| {
            sender
                .channel
                .try_send(SendCommand::Data(data))
                .map_err(|e| KcpError::IoError(format!("stream try send err:{e}")))
        })?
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

    pub(super) async fn enqueue(&self, command: SendCommand) -> KcpResult<()> {
        match self.channel.try_reserve() {
            Ok(permit) => self.lifecycle.with_open(|| permit.send(command)),
            Err(TrySendError::Closed(_)) => {
                Err(KcpError::IoError("send worker stopped".to_string()))
            },
            Err(TrySendError::Full(_)) => {
                tokio::select! {
                    biased;
                    () = self.lifecycle.closed() => Err(KcpError::IoError("send worker stopped".to_string())),
                    permit = self.channel.reserve() => {
                        let permit = permit.map_err(|_| KcpError::IoError("send worker stopped".to_string()))?;
                        self.lifecycle.with_open(|| permit.send(command))
                    }
                }
            },
        }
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

/// 会话直发 UDP 输出上下文，持有所属会话生命周期与身份标识。
#[derive(Clone)]
pub(super) struct SessionOutput {
    pub(super) clients: Arc<DashMap<SocketAddr, Clinet>>,
    pub(super) session: Arc<Lifecycle>,
    pub(super) socket: Arc<UdpSocket>,
    pub(super) addr: SocketAddr,
    pub(super) id: u64,
}

impl SessionOutput {
    /// 由会话工作任务直接发送 UDP 报文；通过 `session.with_open` 与回收互斥，关闭后绝不补发。
    pub(super) async fn send(&self, data: &[u8]) -> KcpResult<usize> {
        let mut deadline = None;
        loop {
            match self.session.with_open(|| self.socket.try_send_to(data, self.addr))? {
                Ok(n) => return Ok(n),
                Err(e) if is_transient_send_err(&e) => {
                    let dl = *deadline
                        .get_or_insert_with(|| Instant::now() + Duration::from_millis(100));
                    let remain = dl.saturating_duration_since(Instant::now());
                    if remain.is_zero()
                        || (e.kind() == ErrorKind::WouldBlock
                            && !matches!(timeout(remain, self.socket.writable()).await, Ok(Ok(()))))
                    {
                        error!("socket.send_to err: timed out or writable failed");
                        self.clients.remove_if(&self.addr, |_, client| client.id == self.id);
                        return Err(KcpError::IoError("UDP output stopped".to_string()));
                    }
                    if e.kind() != ErrorKind::WouldBlock {
                        tokio::task::yield_now().await;
                    }
                },
                Err(e) => {
                    error!("socket.send_to err: {:?}", e);
                    self.clients.remove_if(&self.addr, |_, client| client.id == self.id);
                    return Err(KcpError::from(e));
                },
            }
        }
    }
}

pub(super) struct CloseRequest {
    addr: SocketAddr,
    target: u64,
    completed: oneshot::Sender<bool>,
}

pub(super) async fn close_session(
    sender: Sender<CloseRequest>,
    lifecycle: Arc<Lifecycle>,
    addr: SocketAddr,
    target: Option<u64>,
) -> KcpResult<bool> {
    lifecycle.with_open(|| ())?;
    let Some(target) = target else { return Ok(false) };
    let (completed, mut result) = oneshot::channel();
    tokio::select! {
        biased;
        () = lifecycle.closed() => return Err(KcpError::IoError("listener stopped".to_string())),
        permit = sender.reserve() => {
            let permit = permit.map_err(|_| KcpError::IoError("listener stopped".to_string()))?;
            lifecycle.with_open(|| permit.send(CloseRequest { addr, target, completed }))?;
        }
    }
    tokio::select! {
        biased;
        result = &mut result => result.map_err(|_| KcpError::IoError("listener stopped".to_string())),
        () = lifecycle.closed() => result.try_recv().map_err(|_| KcpError::IoError("listener stopped".to_string())),
    }
}

pub(super) fn finish_close(
    clients: &DashMap<SocketAddr, Clinet>,
    lifecycle: &Lifecycle,
    request: CloseRequest,
) {
    let _ = lifecycle.with_open(|| {
        let removed = clients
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
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    use tokio::sync::mpsc;

    use super::*;
    use crate::KcpConfig;
    use crate::stream::state::{Diagnostics, finish_drain};
    use crate::stream::{KcpListener, StreamConfig};

    fn client(addr: SocketAddr, id: u64) -> (Clinet, mpsc::Receiver<SendCommand>) {
        let (data_tx, _) = mpsc::channel(1);
        let (channel, commands) = mpsc::channel(1);
        let client = Clinet {
            addr,
            main_handle: tokio::spawn(std::future::pending()),
            data_tx,
            sender: KcpSender { channel, lifecycle: Lifecycle::new(), mss: 1372 },
            received: Lifecycle::new(),
            conv: 1,
            id,
            last_active: Instant::now(),
            diagnostics: Diagnostics::new(&Kcp::new(1, KcpConfig::fast_mode()).unwrap()),
        };
        (client, commands)
    }

    #[tokio::test]
    async fn close_rejects_reserved_send_and_preserves_committed_result() {
        let (channel, mut commands) = mpsc::channel(1);
        let lifecycle = Lifecycle::new();
        let sender = KcpSender { channel, lifecycle: lifecycle.clone(), mss: 1372 };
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
        let sender = KcpSender { channel, lifecycle: lifecycle.clone(), mss: 1372 };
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
        let sender = KcpSender { channel, lifecycle: lifecycle.clone(), mss: 1372 };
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
        clients.insert(addr, client(addr, 1).0);
        let mut admitted = Box::pin(close_session(tx.clone(), lifecycle.clone(), addr, Some(1)));
        assert!(poll_fn(|cx| Poll::Ready(admitted.as_mut().poll(cx))).await.is_pending());
        let mut waiting = Box::pin(close_session(tx.clone(), lifecycle.clone(), addr, Some(1)));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await.is_pending());
        drop(waiting);
        let request = requests.try_recv().unwrap();
        finish_close(&clients, &lifecycle, request);
        assert!(admitted.await.unwrap());
        assert!(requests.try_recv().is_err());

        clients.insert(addr, client(addr, 2).0);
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
            let (session, mut commands) = client(addr, 1);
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
            config: StreamConfig::default(),
            recv_rx,
            close_tx,
            local_addr: addr,
            lifecycle: lifecycle.clone(),
        };
        for id in 0..1000 {
            let (session, _) = client(addr, id);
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
                let (next, _) = client(addr, id + 1);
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

    #[tokio::test]
    async fn queued_udp_output_is_discarded_after_close_and_address_reuse() {
        timeout(Duration::from_secs(2), async {
            let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
            let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = peer.local_addr().unwrap();
            let clients = Arc::new(DashMap::new());
            let first_session = {
                let (c, _) = client(addr, 1);
                let life = c.sender.lifecycle.clone();
                clients.insert(addr, c);
                life
            };
            let first_out = SessionOutput {
                clients: clients.clone(),
                session: first_session,
                socket: socket.clone(),
                addr,
                id: 1,
            };
            assert_eq!(first_out.send(b"before close").await.unwrap(), b"before close".len());
            let mut packet = [0; 1500];
            let size = peer.recv(&mut packet).await.unwrap();
            assert_eq!(&packet[..size], b"before close");

            let lifecycle = Lifecycle::new();
            let (completed, closed) = oneshot::channel();
            finish_close(&clients, &lifecycle, CloseRequest { addr, target: 1, completed });
            assert!(closed.await.unwrap());
            let second_session = {
                let (c, _) = client(addr, 2);
                let life = c.sender.lifecycle.clone();
                clients.insert(addr, c);
                life
            };
            let second_out = SessionOutput {
                clients: clients.clone(),
                session: second_session,
                socket: socket.clone(),
                addr,
                id: 2,
            };
            assert!(first_out.send(b"stale output").await.is_err());
            assert_eq!(second_out.send(b"current output").await.unwrap(), b"current output".len());
            let size = peer.recv(&mut packet).await.unwrap();
            assert_eq!(&packet[..size], b"current output");
            assert!(
                matches!(peer.try_recv(&mut packet), Err(error) if error.kind() == ErrorKind::WouldBlock)
            );
        })
        .await
        .unwrap();
    }
}
