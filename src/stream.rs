//! KCP Stream API - 高级UDP传输层封装
//!
//! 本模块提供类似TCP的异步消息 `send` / `recv` 接口，自动管理UDP收发与KCP状态机。

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use log::{error, warn};
use tokio::net::UdpSocket;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, interval, timeout};

use crate::core::kcp::{DirectSender, Kcp};
use crate::error::IncompleteDataType;
use crate::helper::{KcpPacketHeader, current_millis, generate_conv};
use crate::{KcpConfig, KcpError, KcpResult};

mod handle;
mod state;

use handle::{CloseRequest, ReceivedMessage, SessionOutput, close_session, finish_close};
pub use handle::{KcpListenerSender, KcpSender};
pub use state::KcpDiagnostics;
use state::{Diagnostics, Lifecycle, SendCommand, StopGuard, finish_drain};

pub const CHANNEL_SIZE: usize = 64;
pub const BUFFER_SIZE: usize = u16::MAX as usize;

fn message_kcp(conv: u32, config: KcpConfig) -> KcpResult<Kcp> {
    if config.stream_mode {
        return Err(KcpError::InvalidConfig("high-level API requires message mode".to_string()));
    }
    if config.mtu > 65_507 {
        return Err(KcpError::InvalidConfig("UDP mtu must not exceed 65507 bytes".to_string()));
    }
    Kcp::new(conv, config)
}

async fn resolve_addresses<A: ToSocketAddrs + Send + 'static>(
    addr: A,
) -> KcpResult<Vec<SocketAddr>> {
    Ok(tokio::task::spawn_blocking(move || addr.to_socket_addrs().map(|addrs| addrs.collect()))
        .await
        .map_err(io::Error::other)??)
}

#[inline]
pub(super) fn is_transient_send_err(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::WouldBlock || e.raw_os_error() == Some(55)
}

pub(super) async fn send_with_retry(
    socket: &UdpSocket,
    wait: Duration,
    mut attempt: impl FnMut() -> KcpResult<io::Result<usize>>,
) -> KcpResult<usize> {
    match attempt()? {
        Ok(n) => Ok(n),
        Err(mut err) if is_transient_send_err(&err) => {
            let deadline = Instant::now() + wait;
            loop {
                let remain = deadline.saturating_duration_since(Instant::now());
                if remain.is_zero() {
                    return Err(KcpError::IoError("UDP output timed out".to_string()));
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    timeout(remain, socket.writable())
                        .await
                        .map_err(|_| KcpError::IoError("UDP output timed out".to_string()))??;
                } else {
                    tokio::task::yield_now().await;
                }
                match attempt()? {
                    Ok(n) => return Ok(n),
                    Err(next) if is_transient_send_err(&next) => err = next,
                    Err(next) => return Err(KcpError::from(next)),
                }
            }
        },
        Err(e) => Err(KcpError::from(e)),
    }
}

async fn send_udp(socket: &UdpSocket, data: &[u8], wait: Duration) -> KcpResult<usize> {
    send_with_retry(socket, wait, || Ok(socket.try_send(data))).await
}

enum PacketSource {
    Socket(Arc<UdpSocket>, Vec<u8>),
    Channel(Receiver<Vec<u8>>),
}

impl PacketSource {
    async fn recv_batch(&mut self, kcp: &mut Kcp) -> bool {
        match self {
            Self::Socket(socket, buf) => {
                let mut res = socket.recv(buf).await;
                for i in 0..64 {
                    match res {
                        Ok(n) => {
                            if let Err(e) = kcp.input(&buf[..n]) {
                                error!("kcp input err:{}", e);
                            }
                            res = socket.try_recv(buf);
                        },
                        Err(e) if i > 0 && e.kind() == io::ErrorKind::WouldBlock => return true,
                        Err(e) => {
                            error!("socket err:{}", e);
                            return false;
                        },
                    }
                }
                true
            },
            Self::Channel(rx) => {
                let Some(pkt) = rx.recv().await else { return false };
                let mut next = Ok(pkt);
                for _ in 0..64 {
                    match next {
                        Ok(pkt) => {
                            if let Err(e) = kcp.input(&pkt) {
                                error!("listener kcp input data err:{}", e);
                            }
                            next = rx.try_recv();
                        },
                        Err(mpsc::error::TryRecvError::Empty) => return true,
                        Err(mpsc::error::TryRecvError::Disconnected) => return false,
                    }
                }
                true
            },
        }
    }
}

enum UdpSink {
    Client(Arc<UdpSocket>, Duration),
    Session(SessionOutput),
}

impl DirectSender for UdpSink {
    #[inline]
    async fn send(&mut self, data: &[u8]) -> KcpResult<usize> {
        match self {
            Self::Client(socket, wait) => send_udp(socket, data, *wait).await,
            Self::Session(output) => output.send(data).await,
        }
    }
}

struct ActorCtx<F> {
    sink: UdpSink,
    update_interval: Duration,
    lifecycle: Arc<Lifecycle>,
    diagnostics: Diagnostics,
    wrap: F,
}

async fn flush_immediate(kcp: &mut Kcp, scratch: &mut Vec<u8>, sink: &mut UdpSink) -> bool {
    if kcp.has_immediate_output()
        && let Err(e) = kcp.flush_direct(current_millis(), scratch, sink).await
    {
        error!("kcp flush err:{}", e);
        return false;
    }
    true
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainState {
    Empty,
    Backpressure,
    Closed,
}

fn drain_readable<M>(
    kcp: &mut Kcp,
    recv_tx: &Sender<M>,
    wrap: &impl Fn(Vec<u8>) -> M,
    diag_dirty: &mut bool,
) -> DrainState {
    loop {
        match kcp.peeksize() {
            Ok(_) => match recv_tx.try_reserve() {
                Ok(permit) => match kcp.recv() {
                    Ok(data) => {
                        permit.send(wrap(data));
                        *diag_dirty = true;
                    },
                    Err(e) => error!("kcp recv err:{}", e),
                },
                Err(mpsc::error::TrySendError::Full(_)) => return DrainState::Backpressure,
                Err(mpsc::error::TrySendError::Closed(_)) => return DrainState::Closed,
            },
            Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr)) => {
                if let Err(e) = kcp.recv() {
                    error!("kcp recv err:{}", e);
                }
                *diag_dirty = true;
            },
            Err(_) => return DrainState::Empty,
        }
    }
}

fn drain_send_commands(
    kcp: &mut Kcp,
    rx: &mut Receiver<SendCommand>,
    pending: &mut Option<oneshot::Sender<()>>,
) -> bool {
    for _ in 0..64 {
        match rx.try_recv() {
            Ok(SendCommand::Data(data)) => {
                if let Err(e) = kcp.send(&data) {
                    error!("send data err:{}", e);
                    return true;
                }
            },
            Ok(SendCommand::Drain(reply)) => {
                *pending = Some(reply);
                break;
            },
            Err(mpsc::error::TryRecvError::Empty) => break,
            Err(mpsc::error::TryRecvError::Disconnected) => return true,
        }
    }
    false
}

/// 统一的 KCP 会话后台驱动（供客户端 `KcpStream` 与服务端会话共用）
async fn run_kcp_actor<M, F>(
    mut kcp: Kcp,
    mut source: PacketSource,
    mut cmd_rx: Receiver<SendCommand>,
    recv_tx: Sender<M>,
    mut ctx: ActorCtx<F>,
) where
    F: Fn(Vec<u8>) -> M,
{
    let _stopped = StopGuard(ctx.lifecycle);
    let mut ticker = interval(ctx.update_interval);
    let mut scratch = Vec::with_capacity(kcp.mtu as usize);
    let mut pending = None;
    let mut diag_dirty = true;
    loop {
        let readable = match drain_readable(&mut kcp, &recv_tx, &ctx.wrap, &mut diag_dirty) {
            DrainState::Empty => false,
            DrainState::Backpressure => true,
            DrainState::Closed => break,
        };
        if diag_dirty {
            ctx.diagnostics.update(&kcp);
            diag_dirty = false;
        }
        finish_drain(&kcp, &mut pending, &_stopped.0);
        tokio::select! {
            permit = recv_tx.reserve(), if readable => {
                let Ok(permit) = permit else { break };
                match kcp.recv() {
                    Ok(data) => {
                        permit.send((ctx.wrap)(data));
                        diag_dirty = true;
                    }
                    Err(e) => error!("kcp recv err:{}", e),
                }
            }
            _ = ticker.tick() => {
                if let Err(e) = kcp.update_direct(current_millis(), &mut scratch, &mut ctx.sink).await {
                    error!("kcp update err:{}", e);
                    break;
                }
                diag_dirty = true;
            }
            ok = source.recv_batch(&mut kcp) => {
                if !ok { break; }
                let state = drain_readable(&mut kcp, &recv_tx, &ctx.wrap, &mut diag_dirty);
                if !flush_immediate(&mut kcp, &mut scratch, &mut ctx.sink).await
                    || state == DrainState::Closed
                {
                    break;
                }
                diag_dirty = true;
            }
            _ = async { pending.as_mut().unwrap().closed().await }, if pending.is_some() => {
                pending = None;
            }
            result = cmd_rx.recv(), if pending.is_none() => {
                match result {
                    Some(SendCommand::Data(data)) => {
                        if let Err(e) = kcp.send(&data) {
                            error!("send data err:{}", e);
                            break;
                        }
                        if drain_send_commands(&mut kcp, &mut cmd_rx, &mut pending)
                            || !flush_immediate(&mut kcp, &mut scratch, &mut ctx.sink).await
                        {
                            break;
                        }
                        diag_dirty = true;
                    }
                    Some(SendCommand::Drain(reply)) => pending = Some(reply),
                    None => break,
                }
            }
        }
    }
}

/// Stream配置
#[derive(Debug, Clone)]
pub struct StreamConfig {
    /// 自动更新间隔
    pub update_interval: Duration,
    /// 连接超时时间
    pub connect_timeout: Duration,
    /// 监听器最多同时保留的会话数。
    pub max_sessions: usize,
    /// 监听器回收未收到有效报文的会话的间隔。
    pub session_idle_timeout: Duration,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            update_interval: Duration::from_millis(10),
            connect_timeout: Duration::from_secs(5),
            max_sessions: 1024,
            session_idle_timeout: Duration::from_secs(300),
        }
    }
}

/// KCP客户端流，提供类似TCP的连接和数据传输接口
pub struct KcpStream {
    main_handle: JoinHandle<()>,
    data_sender: KcpSender,
    data_receiver: Receiver<Vec<u8>>,
    remote: SocketAddr,
    diagnostics: Diagnostics,
}

impl KcpStream {
    /// 连接到远程KCP服务器
    ///
    /// ```no_run
    /// # async fn example() -> kcp_ovo::KcpResult<()> {
    /// let stream = kcp_ovo::stream::KcpStream::connect("127.0.0.1:8888").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect<A: ToSocketAddrs + Send + 'static>(addr: A) -> KcpResult<Self> {
        Self::connect_with_config(addr, StreamConfig::default()).await
    }

    /// 使用指定配置连接到远程KCP服务器
    pub async fn connect_with_config<A: ToSocketAddrs + Send + 'static>(
        addr: A,
        config: StreamConfig,
    ) -> KcpResult<Self> {
        Self::connect_with_kcp_config(addr, config, KcpConfig::fast_mode()).await
    }

    /// 使用显式协议配置创建消息连接；原有入口仍使用 `KcpConfig::fast_mode()`。
    ///
    /// ```no_run
    /// # async fn example() -> kcp_ovo::KcpResult<()> {
    /// use kcp_ovo::{KcpConfig, stream::{KcpStream, StreamConfig}};
    /// let protocol = KcpConfig { mtu: 1200, ..KcpConfig::fast_mode_with_wnd(64, 128) };
    /// let mut stream = KcpStream::connect_with_kcp_config(
    ///     "127.0.0.1:8888", StreamConfig::default(), protocol,
    /// ).await?;
    /// stream.send(b"hello").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect_with_kcp_config<A: ToSocketAddrs + Send + 'static>(
        addr: A,
        config: StreamConfig,
        kcp_config: KcpConfig,
    ) -> KcpResult<Self> {
        if config.update_interval.is_zero() {
            return Err(KcpError::InvalidConfig("update_interval must be non-zero".to_string()));
        }
        let kcp = message_kcp(generate_conv(), kcp_config)?;
        let mss = kcp.mss as usize;
        let remote =
            resolve_addresses(addr).await?.into_iter().next().ok_or(KcpError::NoAddress)?;

        let local = if remote.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
        let socket = Arc::new(UdpSocket::bind(local).await?);
        socket.connect(remote).await?;
        let sink = UdpSink::Client(socket.clone(), config.connect_timeout);

        let (data_tx, data_rx) = mpsc::channel::<SendCommand>(CHANNEL_SIZE);
        let (recv_tx, recv_rx) = mpsc::channel::<Vec<u8>>(CHANNEL_SIZE);
        let diagnostics = Diagnostics::new(&kcp);
        let lifecycle = Lifecycle::new();
        let ctx = ActorCtx {
            sink,
            update_interval: config.update_interval,
            lifecycle: lifecycle.clone(),
            diagnostics: diagnostics.clone(),
            wrap: |data| data,
        };
        let source = PacketSource::Socket(socket, vec![0; BUFFER_SIZE]);
        let main_handle = tokio::spawn(run_kcp_actor(kcp, source, data_rx, recv_tx, ctx));

        Ok(Self {
            main_handle,
            data_sender: KcpSender { channel: data_tx, lifecycle, mss },
            data_receiver: recv_rx,
            remote,
            diagnostics,
        })
    }

    #[inline]
    fn ensure_connected(&self) -> KcpResult<()> {
        if !self.is_connected() {
            return Err(io::Error::new(io::ErrorKind::NotConnected, "Not connected").into());
        }
        Ok(())
    }

    /// 发送数据
    pub async fn send(&mut self, data: &[u8]) -> KcpResult<()> {
        self.ensure_connected()?;
        self.data_sender.send(data).await
    }

    /// 等待此前成功入队的数据获得 KCP 确认，并输出当前待发 ACK 与窗口通告。
    pub fn drain(
        &self,
        wait: Duration,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        self.data_sender.drain(wait)
    }

    /// 异步等待并接收一条消息。
    pub async fn recv(&mut self) -> KcpResult<Vec<u8>> {
        self.ensure_connected()?;
        self.data_receiver
            .recv()
            .await
            .ok_or_else(|| KcpError::IoError("stream worker stopped".to_string()))
    }

    /// 尝试发送数据（非阻塞）
    pub fn try_send(&mut self, data: &[u8]) -> KcpResult<()> {
        self.ensure_connected()?;
        self.data_sender.try_send(data)
    }

    /// 尝试接收数据（非阻塞）
    pub fn try_recv(&mut self) -> KcpResult<Vec<u8>> {
        self.ensure_connected()?;
        self.data_receiver
            .try_recv()
            .map_err(|e| KcpError::IoError(format!("stream try recv err:{e}")))
    }

    /// 检查连接状态
    pub fn is_connected(&self) -> bool {
        self.data_sender.lifecycle.is_open() && !self.main_handle.is_finished()
    }

    /// 获取可克隆、可移入独立任务的发送句柄；本对象仍负责接收和生命周期。
    pub fn sender(&self) -> KcpSender {
        self.data_sender.clone()
    }

    /// 立即读取最近的完整协议采样；关闭、后台退出或查询竞争时返回错误。
    pub fn diagnostics(&self) -> KcpResult<KcpDiagnostics> {
        if !self.data_sender.lifecycle.try_is_open()? || self.main_handle.is_finished() {
            return Err(KcpError::IoError("stream closed".to_string()));
        }
        self.diagnostics.get()
    }

    /// 获取远程地址
    pub fn remote_addr(&self) -> SocketAddr {
        self.remote
    }

    /// 关闭连接，丢弃待发送及未读取数据；不会等待对端确认。
    pub fn close(&mut self) -> KcpResult<()> {
        self.data_sender.lifecycle.close();
        self.main_handle.abort();
        self.data_receiver.close();
        Ok(())
    }
}

impl Drop for KcpStream {
    fn drop(&mut self) {
        self.data_sender.lifecycle.close();
        self.main_handle.abort();
    }
}

pub struct Clinet {
    main_handle: JoinHandle<()>,
    data_tx: Sender<Vec<u8>>,
    sender: KcpSender,
    received: Arc<Lifecycle>,
    conv: u32,
    id: u64,
    last_active: Instant,
    diagnostics: Diagnostics,
}

impl Drop for Clinet {
    fn drop(&mut self) {
        self.sender.lifecycle.close();
        self.main_handle.abort();
    }
}

struct ListenerSessionCtx {
    clients: Arc<DashMap<SocketAddr, Clinet>>,
    socket: Arc<UdpSocket>,
    recv_tx: Sender<ReceivedMessage>,
    lifecycle: Arc<Lifecycle>,
    kcp_config: KcpConfig,
    update_interval: Duration,
    mss: usize,
}

fn spawn_listener_session(
    addr: SocketAddr,
    conv: u32,
    first_packet: Vec<u8>,
    id: u64,
    shared: &ListenerSessionCtx,
) {
    let Ok(kcp) = Kcp::new(0, shared.kcp_config.clone()) else {
        error!("Kcp create failed");
        return;
    };
    let (data_tx, data_rx) = mpsc::channel::<Vec<u8>>(CHANNEL_SIZE);
    let (send_tx, send_rx) = mpsc::channel::<SendCommand>(CHANNEL_SIZE);
    let diagnostics = Diagnostics::new(&kcp);
    let session = Lifecycle::new();
    let received = Lifecycle::new();
    let validity = received.clone();
    let output = SessionOutput {
        clients: shared.clients.clone(),
        session: session.clone(),
        socket: shared.socket.clone(),
        addr,
        id,
    };
    let ctx = ActorCtx {
        sink: UdpSink::Session(output),
        update_interval: shared.update_interval,
        lifecycle: session.clone(),
        diagnostics: diagnostics.clone(),
        wrap: move |data| ReceivedMessage { data, addr, valid: validity.clone() },
    };
    let main_handle = tokio::spawn(run_kcp_actor(
        kcp,
        PacketSource::Channel(data_rx),
        send_rx,
        shared.recv_tx.clone(),
        ctx,
    ));
    if let Err(e) = data_tx.try_send(first_packet) {
        warn!("listener packet queue: {}", e);
    }
    let client = Clinet {
        main_handle,
        data_tx,
        sender: KcpSender { channel: send_tx, lifecycle: session, mss: shared.mss },
        received,
        conv,
        id,
        last_active: Instant::now(),
        diagnostics,
    };
    let _ = shared.lifecycle.with_open(|| shared.clients.insert(addr, client));
}

/// KCP服务端监听器，用于接受KCP客户端连接
pub struct KcpListener {
    clients: Arc<DashMap<SocketAddr, Clinet>>,
    main_handle: JoinHandle<()>,
    recv_rx: Receiver<ReceivedMessage>,
    close_tx: Sender<CloseRequest>,
    local_addr: SocketAddr,
    lifecycle: Arc<Lifecycle>,
}

impl KcpListener {
    /// 绑定到指定地址并开始监听
    ///
    /// ```no_run
    /// # async fn example() -> kcp_ovo::KcpResult<()> {
    /// let listener = kcp_ovo::stream::KcpListener::bind("0.0.0.0:8888").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn bind<A: ToSocketAddrs + Send + 'static>(addr: A) -> KcpResult<Self> {
        Self::bind_with_config(addr, StreamConfig::default()).await
    }

    /// 使用指定配置绑定到指定地址
    pub async fn bind_with_config<A: ToSocketAddrs + Send + 'static>(
        addr: A,
        config: StreamConfig,
    ) -> KcpResult<Self> {
        Self::bind_with_kcp_config(addr, config, KcpConfig::fast_mode()).await
    }

    /// 使用显式协议配置监听，所有新会话共用该配置。
    pub async fn bind_with_kcp_config<A: ToSocketAddrs + Send + 'static>(
        addr: A,
        config: StreamConfig,
        kcp_config: KcpConfig,
    ) -> KcpResult<Self> {
        if config.update_interval.is_zero() {
            return Err(KcpError::InvalidConfig("update_interval must be non-zero".to_string()));
        }
        if config.max_sessions == 0 || config.session_idle_timeout.is_zero() {
            return Err(KcpError::InvalidConfig("session limits must be non-zero".to_string()));
        }
        let mss = message_kcp(0, kcp_config.clone())?.mss as usize;
        let addresses = resolve_addresses(addr).await?;
        let socket = UdpSocket::bind(addresses.as_slice())
            .await
            .map_err(|e| KcpError::IoError(e.to_string()))?;
        let local_addr = socket.local_addr().map_err(|e| KcpError::IoError(e.to_string()))?;

        let clients: Arc<DashMap<SocketAddr, Clinet>> = Arc::new(DashMap::new());
        let clients_clone = clients.clone();
        let lifecycle = Lifecycle::new();
        let stopped = StopGuard(lifecycle.clone());
        let socket = Arc::new(socket);
        let (recv_tx, recv_rx) = mpsc::channel::<ReceivedMessage>(CHANNEL_SIZE);
        let (close_tx, mut close_rx) = mpsc::channel::<CloseRequest>(CHANNEL_SIZE);
        let max_sessions = config.max_sessions;
        let idle_timeout = config.session_idle_timeout;
        let shared = ListenerSessionCtx {
            clients: clients.clone(),
            socket: socket.clone(),
            recv_tx,
            lifecycle: lifecycle.clone(),
            kcp_config,
            update_interval: config.update_interval,
            mss,
        };

        let main_handle: JoinHandle<()> = tokio::spawn(async move {
            struct Cleanup(Arc<DashMap<SocketAddr, Clinet>>);
            impl Drop for Cleanup {
                fn drop(&mut self) {
                    self.0.clear();
                }
            }
            let _stopped = stopped;
            let _cleanup = Cleanup(clients_clone.clone());
            let mut buf = vec![0; BUFFER_SIZE];
            let mut next_id = 0u64;
            let mut cleanup_interval = interval(idle_timeout.min(Duration::from_secs(1)));
            loop {
                tokio::select! {
                    Some(request) = close_rx.recv() => {
                        finish_close(&clients_clone, &_stopped.0, request);
                    }
                    _ = cleanup_interval.tick() => {
                        clients_clone.retain(|_, client| {
                            !client.main_handle.is_finished() && client.last_active.elapsed() < idle_timeout
                        });
                    }
                    result = socket.recv_from(&mut buf) => {
                        let batch_now = Instant::now();
                        let mut first = result;
                        for batch_idx in 0..64 {
                            let (size, addr) = match first {
                                Ok(pair) => pair,
                                Err(e) if batch_idx > 0 && e.kind() == io::ErrorKind::WouldBlock => break,
                                Err(e) => {
                                    error!("socket.recv_from err: {}", e);
                                    return;
                                }
                            };
                            let mut packet = &buf[..size];
                            if let Ok((header, payload)) = KcpPacketHeader::from_bytes(&mut packet)
                                && payload.len() == header.len as usize
                            {
                                match clients_clone.get_mut(&addr) {
                                    Some(mut client) if client.conv == header.conv => {
                                        client.last_active = batch_now;
                                        if let Err(e) = client.data_tx.try_send(buf[..size].to_vec()) {
                                            warn!("listener packet queue: {}", e);
                                        }
                                    }
                                    Some(_) => {}
                                    None if clients_clone.len() < max_sessions => {
                                        let id = next_id;
                                        next_id = next_id.wrapping_add(1);
                                        spawn_listener_session(
                                            addr,
                                            header.conv,
                                            buf[..size].to_vec(),
                                            id,
                                            &shared,
                                        );
                                    }
                                    None => {}
                                }
                            }
                            first = socket.try_recv_from(&mut buf);
                        }
                    }
                }
            }
        });

        Ok(Self { clients, main_handle, recv_rx, close_tx, local_addr, lifecycle })
    }

    /// 获取监听器实际绑定的本地地址
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// 立即读取指定地址当前会话的完整采样；监听器关闭、会话不存在或查询竞争时返回错误。
    pub fn diagnostics_for(&self, addr: SocketAddr) -> KcpResult<KcpDiagnostics> {
        if !self.lifecycle.try_is_open()? || self.main_handle.is_finished() {
            return Err(KcpError::IoError("listener closed".to_string()));
        }
        match self.clients.try_get(&addr) {
            dashmap::try_result::TryResult::Present(client)
                if client.sender.lifecycle.try_is_open()? && !client.main_handle.is_finished() =>
            {
                client.diagnostics.get()
            },
            _ => Err(KcpError::IoError("session diagnostics unavailable".to_string())),
        }
    }

    /// 关闭监听器和所有会话，丢弃待发送及未读取数据；不会等待对端确认。
    pub fn close(&mut self) -> KcpResult<()> {
        self.lifecycle.close();
        self.main_handle.abort();
        self.clients.clear();
        self.recv_rx.close();
        Ok(())
    }

    /// 立即回收调用时选中的当前会话，保留监听 socket 和其他会话。
    pub fn close_session(
        &self,
        addr: SocketAddr,
    ) -> impl Future<Output = KcpResult<bool>> + Send + 'static + use<> {
        let target = self.clients.get(&addr).map(|client| client.id);
        close_session(self.close_tx.clone(), self.lifecycle.clone(), addr, target)
    }

    /// 发送消息到指定已连接对端
    pub async fn send_to(&mut self, data: &[u8], addr: SocketAddr) -> KcpResult<()> {
        if !self.lifecycle.is_open() {
            return Err(io::Error::new(io::ErrorKind::NotConnected, "Listener closed").into());
        }
        self.sender().send_to(data, addr).await
    }

    /// 等待指定会话此前入队的数据获得 KCP 确认，并输出当前待发 ACK 与窗口通告。
    pub fn drain_to(
        &self,
        addr: SocketAddr,
        wait: Duration,
    ) -> impl Future<Output = KcpResult<()>> + Send + 'static + use<> {
        self.sender().drain_to(addr, wait)
    }

    /// 获取可克隆的已有会话发送句柄；本对象仍负责唯一接收和关闭。
    pub fn sender(&self) -> KcpListenerSender {
        KcpListenerSender { clients: self.clients.clone(), lifecycle: self.lifecycle.clone() }
    }

    /// 异步接收下一条来自任意客户端会话的消息及其来源地址
    pub async fn recv(&mut self) -> KcpResult<(Vec<u8>, SocketAddr)> {
        if !self.lifecycle.is_open() {
            return Err(io::Error::new(io::ErrorKind::NotConnected, "Listener closed").into());
        }
        while let Some(message) = self.recv_rx.recv().await {
            if let Ok(result) = message.valid.with_open(|| (message.data, message.addr)) {
                return Ok(result);
            }
        }
        Err(KcpError::IoError("listener worker stopped".to_string()))
    }
}

impl Drop for KcpListener {
    fn drop(&mut self) {
        self.lifecycle.close();
        self.main_handle.abort();
        self.clients.clear();
    }
}

#[cfg(test)]
mod test {
    use tokio::time::sleep;

    use super::*;

    #[tokio::test]
    async fn udp_output_preserves_socket_error() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.connect(peer.local_addr().unwrap()).await.unwrap();
        let result = send_udp(&socket, &vec![0; 65_508], Duration::from_secs(1)).await;
        assert!(matches!(result, Err(KcpError::IoError(_))), "{result:?}");
    }

    #[tokio::test]
    async fn stopped_stream_worker_wakes_confirmation_waiter() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut stream = KcpStream::connect(peer.local_addr().unwrap()).await.unwrap();
        stream.send(b"unconfirmed").await.unwrap();
        let waiting = tokio::spawn(stream.drain(Duration::from_secs(60)));
        let mut buf = [0; 1500];
        peer.recv(&mut buf).await.unwrap();
        stream.main_handle.abort();
        assert!(matches!(
            timeout(Duration::from_secs(1), waiting).await.unwrap().unwrap(),
            Err(KcpError::IoError(_))
        ));
    }

    #[tokio::test]
    async fn stopped_worker_reports_disconnection() {
        let mut waiting = KcpStream::connect("127.0.0.1:9").await.unwrap();
        let abort = waiting.main_handle.abort_handle();
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            abort.abort();
        });
        assert!(timeout(Duration::from_secs(1), waiting.recv()).await.unwrap().is_err());

        let mut stream = KcpStream::connect("127.0.0.1:9").await.unwrap();
        stream.main_handle.abort();
        timeout(Duration::from_secs(1), async {
            while !stream.main_handle.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!stream.is_connected());
        assert!(stream.diagnostics().is_err());
        assert!(stream.recv().await.is_err());
        assert!(stream.send(b"x").await.is_err());
    }

    #[tokio::test(start_paused = false)]
    async fn test_stream() {
        let data1 = [0_u8, 1, 2, 3, 4, 5];
        let data2 = [5_u8, 6, 7, 8, 9, 10];

        let (done, completed) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let mut listener = KcpListener::bind("0.0.0.0:19999").await.unwrap();
            if let Ok(result) = listener.recv().await {
                assert_eq!(result.0, data1);
                let data1 = [5, 4, 3, 2, 1, 0_u8];
                let _ = listener.send_to(&data1, result.1).await;
            }
            if let Ok(result) = listener.recv().await {
                assert_eq!(result.0, data2);
                let data2 = [10, 9, 8, 7, 6, 5_u8];
                let _ = listener.send_to(&data2, result.1).await;
            }
            timeout(Duration::from_secs(5), completed).await.unwrap().unwrap();
        });

        sleep(Duration::from_secs(1)).await;
        let mut stream = KcpStream::connect("127.0.0.1:19999").await.unwrap();
        let _ = stream.send(&data1).await;
        let _ = stream.send(&data2).await;
        let result = stream.recv().await.unwrap();
        assert_eq!(result, vec![5, 4, 3, 2, 1, 0]);
        let result = stream.recv().await.unwrap();
        assert_eq!(result, vec![10, 9, 8, 7, 6, 5]);
        done.send(()).unwrap();
        let _ = handle.await;
    }
}
