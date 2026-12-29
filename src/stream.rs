//! KCP Stream API - 高级UDP传输层封装
//!
//! 本模块提供类似TCP的异步消息 `send` / `recv` 接口，自动管理UDP收发与KCP状态机。

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use log::error;
use tokio::net::UdpSocket;
use tokio::sync::mpsc::{self, Permit, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, Sleep, interval, sleep_until, timeout};

use crate::core::kcp::{DirectSender, Kcp};
use crate::error::IncompleteDataType;
use crate::helper::{KcpPacketHeader, current_millis, generate_conv};
use crate::{KcpConfig, KcpError, KcpResult};

mod handle;
mod state;

use handle::{
    CloseRequest, CommandWake, ReceivedMessage, SessionWake, close_session, finish_close,
};
pub use handle::{KcpListenerSender, KcpSender};
pub use state::KcpDiagnostics;
use state::{Diagnostics, Lifecycle, SendCommand, StopGuard, finish_drain, stopped};

pub const CHANNEL_SIZE: usize = 64;
pub const BUFFER_SIZE: usize = u16::MAX as usize;
const LISTENER_RECV_POOL_CAP: usize = 8;

/// 监听器共享有界 UDP 接收缓冲池：按瞬时并发度按需借出与归还，避免多 worker 下每线程常驻副本或多监听器各自独占 64 KiB。
static LISTENER_RECV_POOL: std::sync::Mutex<Vec<Box<[u8; BUFFER_SIZE]>>> =
    std::sync::Mutex::new(Vec::new());

struct PooledRecvBuf(Option<Box<[u8; BUFFER_SIZE]>>);

impl PooledRecvBuf {
    #[inline]
    fn acquire() -> Self {
        let buf = LISTENER_RECV_POOL
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop()
            .unwrap_or_else(|| {
                vec![0u8; BUFFER_SIZE].into_boxed_slice().try_into().expect("buffer size matches")
            });
        Self(Some(buf))
    }
}

impl std::ops::Deref for PooledRecvBuf {
    type Target = [u8; BUFFER_SIZE];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().expect("buffer present")
    }
}

impl std::ops::DerefMut for PooledRecvBuf {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.as_mut().expect("buffer present")
    }
}

impl Drop for PooledRecvBuf {
    #[inline]
    fn drop(&mut self) {
        if let Some(buf) = self.0.take() {
            let mut pool = LISTENER_RECV_POOL.lock().unwrap_or_else(|e| e.into_inner());
            if pool.len() < LISTENER_RECV_POOL_CAP {
                pool.push(buf);
            }
        }
    }
}

thread_local! {
    /// 每个工作线程复用的最大 UDP 数据报接收缓冲；借用仅限同步 `try_recv` 作用域内，绝不跨越 `.await`。
    static CLIENT_RECV_BUF: RefCell<Box<[u8; BUFFER_SIZE]>> = RefCell::new(
        vec![0u8; BUFFER_SIZE].into_boxed_slice().try_into().expect("buffer size matches"),
    );
}

fn recv_client_batch(socket: &UdpSocket, kcp: &mut Kcp) -> (bool, bool) {
    CLIENT_RECV_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        let mut received = false;
        let mut now_ms = None;
        for _ in 0..256 {
            match socket.try_recv(&mut buf[..]) {
                Ok(n) => {
                    received = true;
                    kcp.current = *now_ms.get_or_insert_with(current_millis);
                    if let Err(e) = kcp.input(&buf[..n]) {
                        error!("kcp input err:{}", e);
                    }
                },
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return (true, received),
                Err(e) => {
                    error!("socket err:{}", e);
                    return (false, received);
                },
            }
        }
        (true, received)
    })
}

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

fn validate_interval(interval: Duration) -> KcpResult<()> {
    if interval.is_zero() {
        return Err(KcpError::InvalidConfig("update_interval must be non-zero".to_string()));
    }
    Ok(())
}

async fn send_with_retry(
    socket: &UdpSocket,
    wait: Duration,
    mut attempt: impl FnMut() -> KcpResult<io::Result<usize>>,
) -> KcpResult<usize> {
    let mut deadline = None;
    loop {
        let err = match attempt()? {
            Ok(n) => return Ok(n),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.raw_os_error() == Some(55) => e,
            Err(e) => return Err(e.into()),
        };
        let remain = deadline
            .get_or_insert_with(|| Instant::now() + wait)
            .saturating_duration_since(Instant::now());
        if remain.is_zero() {
            return Err(stopped("UDP output timed out"));
        }
        if err.kind() == io::ErrorKind::WouldBlock {
            timeout(remain, socket.writable())
                .await
                .map_err(|_| stopped("UDP output timed out"))??;
        } else {
            tokio::task::yield_now().await;
        }
    }
}

struct UdpSink<'a> {
    socket: &'a UdpSocket,
    peer: Option<SocketAddr>,
    wait: Duration,
}

async fn send_udp(socket: &UdpSocket, data: &[u8], wait: Duration) -> KcpResult<usize> {
    send_with_retry(socket, wait, || Ok(socket.try_send(data))).await
}

impl DirectSender for UdpSink<'_> {
    #[inline]
    async fn send(&mut self, data: &[u8]) -> KcpResult<usize> {
        match self.peer {
            Some(addr) => {
                send_with_retry(self.socket, self.wait, || Ok(self.socket.try_send_to(data, addr)))
                    .await
            },
            None => send_udp(self.socket, data, self.wait).await,
        }
    }
}

#[derive(Clone, Copy)]
enum FlushMode {
    Periodic,
    Immediate,
    WindowReopen,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlushOutcome {
    Idle,
    Flushed,
    Failed,
}

async fn flush_kcp<S: DirectSender>(
    kcp: &mut Kcp,
    now: u64,
    mode: FlushMode,
    scratch: &mut Vec<u8>,
    sink: &mut S,
) -> FlushOutcome {
    let should_flush = match mode {
        FlushMode::Periodic => false,
        FlushMode::Immediate => {
            if !kcp.has_immediate_output() {
                return FlushOutcome::Idle;
            }
            true
        },
        FlushMode::WindowReopen => {
            if !kcp.has_immediate_output() && !kcp.needs_window_tell() {
                return FlushOutcome::Idle;
            }
            true
        },
    };
    match kcp.flush_or_update(now, should_flush, scratch, sink).await {
        Ok(true) => FlushOutcome::Flushed,
        Ok(false) => FlushOutcome::Idle,
        Err(e) => {
            error!("kcp flush err:{}", e);
            FlushOutcome::Failed
        },
    }
}

fn deliver_one<M>(
    kcp: &mut Kcp,
    permit: Permit<'_, M>,
    wrap: &impl Fn(Vec<u8>) -> M,
    diag_dirty: &mut bool,
) {
    match kcp.recv() {
        Ok(data) => {
            permit.send(wrap(data));
            *diag_dirty = true;
        },
        Err(e) => error!("kcp recv err:{}", e),
    }
}

/// 返回 `Some(true)` 表示接收通道满需背压等待，`Some(false)` 表示暂无完整消息，`None` 表示接收端已关闭。
fn drain_readable<M>(
    kcp: &mut Kcp,
    recv_tx: &Sender<M>,
    wrap: &impl Fn(Vec<u8>) -> M,
    diag_dirty: &mut bool,
) -> Option<bool> {
    loop {
        match kcp.peeksize() {
            Ok(_) => match recv_tx.try_reserve() {
                Ok(permit) => deliver_one(kcp, permit, wrap, diag_dirty),
                Err(mpsc::error::TrySendError::Full(_)) => return Some(true),
                Err(mpsc::error::TrySendError::Closed(_)) => return None,
            },
            Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr)) => {
                if let Err(e) = kcp.recv() {
                    error!("kcp recv err:{}", e);
                }
                *diag_dirty = true;
            },
            Err(_) => return Some(false),
        }
    }
}

fn drain_send_commands(
    first: Option<SendCommand>,
    kcp: &mut Kcp,
    rx: &mut Receiver<SendCommand>,
    pending: &mut Option<oneshot::Sender<()>>,
) -> (bool, bool) {
    let mut cmd = match first {
        Some(c) => Ok(c),
        None => rx.try_recv(),
    };
    let mut consumed = false;
    for i in 0..64 {
        match cmd {
            Ok(SendCommand::Data(data)) => {
                consumed = true;
                if let Err(e) = kcp.send_owned(data) {
                    error!("send data err:{}", e);
                    return (true, consumed);
                }
            },
            Ok(SendCommand::Drain(reply)) => {
                *pending = Some(reply);
                return (false, true);
            },
            Err(mpsc::error::TryRecvError::Empty) => return (false, consumed),
            Err(mpsc::error::TryRecvError::Disconnected) => return (true, consumed),
        }
        if i == 63 {
            return (false, consumed);
        }
        cmd = rx.try_recv();
    }
    (false, consumed)
}

fn compute_sleep_deadline(now_ms: u64, next_ms: Option<u64>) -> Option<Instant> {
    let due_ms = next_ms?;
    let wait_ms = (due_ms as i64).wrapping_sub(now_ms as i64).max(0) as u64;
    Some(Instant::now() + Duration::from_millis(wait_ms))
}

fn arm_sleep(
    timer: std::pin::Pin<&mut Sleep>,
    armed_due_ms: &mut Option<u64>,
    now_ms: u64,
    next_ms: Option<u64>,
) -> bool {
    if next_ms == *armed_due_ms {
        return next_ms.is_some();
    }
    *armed_due_ms = next_ms;
    if let Some(at) = compute_sleep_deadline(now_ms, next_ms) {
        timer.reset(at);
        true
    } else {
        false
    }
}

struct ClientCtx {
    socket: UdpSocket,
    wait: Duration,
    lifecycle: Arc<Lifecycle>,
    diagnostics: Diagnostics,
    #[cfg(test)]
    timer_wakeups: Arc<std::sync::atomic::AtomicU64>,
}

async fn run_client_actor(
    mut kcp: Kcp,
    mut cmd_rx: Receiver<SendCommand>,
    recv_tx: Sender<Vec<u8>>,
    ctx: ClientCtx,
) {
    let _stopped = StopGuard(ctx.lifecycle);
    let mut sink = UdpSink { socket: &ctx.socket, peer: None, wait: ctx.wait };
    let timer = sleep_until(Instant::now());
    tokio::pin!(timer);
    let mut armed_due_ms: Option<u64> = None;
    let mut scratch = Vec::with_capacity(kcp.mtu as usize);
    let mut pending = None;
    let mut diag_dirty = true;
    let wrap = |data| data;

    while let Some(readable) = drain_readable(&mut kcp, &recv_tx, &wrap, &mut diag_dirty) {
        if diag_dirty {
            ctx.diagnostics.update(&kcp);
            diag_dirty = false;
        }
        finish_drain(&kcp, &mut pending, &_stopped.0);
        let now_ms = current_millis();
        let next_ms = kcp.next_wakeup_ms(now_ms);
        let timer_armed = arm_sleep(timer.as_mut(), &mut armed_due_ms, now_ms, next_ms);
        tokio::select! {
            permit = recv_tx.reserve(), if readable => {
                let Ok(permit) = permit else { break };
                deliver_one(&mut kcp, permit, &wrap, &mut diag_dirty);
            }
            () = &mut timer, if timer_armed => {
                armed_due_ms = None;
                #[cfg(test)]
                ctx.timer_wakeups.fetch_add(1, Ordering::Relaxed);
                match flush_kcp(&mut kcp, current_millis(), FlushMode::Periodic, &mut scratch, &mut sink).await {
                    FlushOutcome::Failed => break,
                    FlushOutcome::Flushed => diag_dirty = true,
                    FlushOutcome::Idle => {},
                }
            }
            res = ctx.socket.readable() => {
                if let Err(e) = res {
                    error!("socket err:{}", e);
                    break;
                }
                let (ok, received) = recv_client_batch(&ctx.socket, &mut kcp);
                if !ok {
                    break;
                }
                if !received {
                    continue;
                }
                let drained = drain_readable(&mut kcp, &recv_tx, &wrap, &mut diag_dirty);
                if flush_kcp(&mut kcp, current_millis(), FlushMode::Immediate, &mut scratch, &mut sink).await
                    == FlushOutcome::Failed
                    || drained.is_none()
                {
                    break;
                }
                diag_dirty = true;
            }
            _ = async { pending.as_mut().unwrap().closed().await }, if pending.is_some() => {
                pending = None;
            }
            result = cmd_rx.recv(), if pending.is_none() => {
                let Some(cmd) = result else { break };
                let (fatal, _) = drain_send_commands(Some(cmd), &mut kcp, &mut cmd_rx, &mut pending);
                if fatal
                    || flush_kcp(&mut kcp, current_millis(), FlushMode::Immediate, &mut scratch, &mut sink).await
                        == FlushOutcome::Failed
                {
                    break;
                }
                diag_dirty = true;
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

impl StreamConfig {
    /// 设置后台更新间隔（必须非零）。
    #[must_use]
    pub fn with_update_interval(mut self, interval: Duration) -> Self {
        self.update_interval = interval;
        self
    }

    /// 设置客户端底层 UDP 输出超时时间。
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// 设置监听器最多同时保留的会话数（必须非零）。
    #[must_use]
    pub fn with_max_sessions(mut self, max_sessions: usize) -> Self {
        self.max_sessions = max_sessions;
        self
    }

    /// 设置监听器空闲会话回收超时（对应 `session_idle_timeout`，必须非零）。
    #[must_use]
    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.session_idle_timeout = timeout;
        self
    }
}

/// KCP客户端流，提供类似TCP的连接和数据传输接口
pub struct KcpStream {
    main_handle: JoinHandle<()>,
    data_sender: KcpSender,
    data_receiver: Receiver<Vec<u8>>,
    local: SocketAddr,
    remote: SocketAddr,
    diagnostics: Diagnostics,
    #[cfg(test)]
    timer_wakeups: Arc<std::sync::atomic::AtomicU64>,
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
        validate_interval(config.update_interval)?;
        let kcp = message_kcp(generate_conv(), kcp_config)?;
        let mss = kcp.mss as usize;
        let remote =
            resolve_addresses(addr).await?.into_iter().next().ok_or(KcpError::NoAddress)?;

        let local = if remote.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
        let socket = UdpSocket::bind(local).await?;
        let local_addr = socket.local_addr()?;
        socket.connect(remote).await?;

        let (data_tx, data_rx) = mpsc::channel::<SendCommand>(CHANNEL_SIZE);
        let (recv_tx, recv_rx) = mpsc::channel::<Vec<u8>>(CHANNEL_SIZE);
        let diagnostics = Diagnostics::new(&kcp);
        let lifecycle = Lifecycle::new();
        #[cfg(test)]
        let timer_wakeups = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let main_handle = tokio::spawn(run_client_actor(
            kcp,
            data_rx,
            recv_tx,
            ClientCtx {
                socket,
                wait: config.connect_timeout,
                lifecycle: lifecycle.clone(),
                diagnostics: diagnostics.clone(),
                #[cfg(test)]
                timer_wakeups: timer_wakeups.clone(),
            },
        ));

        Ok(Self {
            main_handle,
            data_sender: KcpSender { channel: data_tx, lifecycle, mss, wake: None },
            data_receiver: recv_rx,
            local: local_addr,
            remote,
            diagnostics,
            #[cfg(test)]
            timer_wakeups,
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

    /// 接管独立载荷缓冲区发送（零拷贝路径，避免对调用方已持有的 `Vec<u8>` 再次拷贝）。
    pub async fn send_owned(&mut self, data: Vec<u8>) -> KcpResult<()> {
        self.ensure_connected()?;
        self.data_sender.send_owned(data).await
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

    /// 尝试发送独立载荷缓冲区（非阻塞、零拷贝路径；先校验长度并预留槽位再提交）。
    pub fn try_send_owned(&mut self, data: Vec<u8>) -> KcpResult<()> {
        self.ensure_connected()?;
        self.data_sender.try_send_owned(data)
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

    /// 获取本地绑定的 UDP 地址。
    pub fn local_addr(&self) -> KcpResult<SocketAddr> {
        Ok(self.local)
    }

    /// 获取远程地址
    pub fn remote_addr(&self) -> SocketAddr {
        self.remote
    }

    /// 查询当前连接单条消息允许的最大字节数（`255 * (mtu - 24)`）。
    #[inline]
    pub fn max_message_size(&self) -> usize {
        self.data_sender.max_message_size()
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
        let _ = self.close();
    }
}

/// 监听器对外暴露的轻量会话元数据，供发送句柄、诊断查询与显式回收无阻塞访问。
pub struct Clinet {
    sender: KcpSender,
    received: Arc<Lifecycle>,
    id: u64,
    diagnostics: Diagnostics,
}

impl Drop for Clinet {
    fn drop(&mut self) {
        self.sender.lifecycle.close();
    }
}

struct ListenerSession {
    id: u64,
    conv: u32,
    kcp: Kcp,
    cmd_rx: Receiver<SendCommand>,
    pending: Option<oneshot::Sender<()>>,
    lifecycle: Arc<Lifecycle>,
    received: Arc<Lifecycle>,
    diagnostics: Diagnostics,
    wake_queued: Arc<AtomicBool>,
    last_active: Instant,
    queued_readable: bool,
    touched: bool,
    sched_gen: u64,
    sched_due: Option<u64>,
}

struct ListenerLoop {
    clients: Arc<DashMap<SocketAddr, Clinet>>,
    sessions: HashMap<SocketAddr, ListenerSession>,
    session_count: Arc<AtomicUsize>,
    readable_queue: VecDeque<SocketAddr>,
    schedule: BinaryHeap<Reverse<(u64, u64, u64, SocketAddr)>>,
    lifecycle: Arc<Lifecycle>,
    wake: CommandWake,
    kcp_config: KcpConfig,
    mss: usize,
    max_sessions: usize,
    idle_timeout: Duration,
    scratch: Vec<u8>,
    next_id: u64,
    #[cfg(test)]
    timer_wakeups: Arc<std::sync::atomic::AtomicU64>,
}

impl ListenerLoop {
    fn schedule_session_entry(
        schedule: &mut BinaryHeap<Reverse<(u64, u64, u64, SocketAddr)>>,
        max_sessions: usize,
        addr: SocketAddr,
        s: &mut ListenerSession,
        now_ms: u64,
    ) -> bool {
        let next_due = s.kcp.next_wakeup_ms(now_ms);
        if next_due == s.sched_due {
            return false;
        }
        s.sched_due = next_due;
        s.sched_gen = s.sched_gen.wrapping_add(1);
        if let Some(due) = next_due {
            schedule.push(Reverse((due, s.id, s.sched_gen, addr)));
            let cap_limit = max_sessions.saturating_mul(2).max(64);
            if schedule.len() > cap_limit {
                return true;
            }
        }
        false
    }

    #[cold]
    #[inline(never)]
    fn compact_schedule(&mut self) {
        self.schedule.clear();
        for (&addr, s) in &self.sessions {
            if let Some(due) = s.sched_due {
                self.schedule.push(Reverse((due, s.id, s.sched_gen, addr)));
            }
        }
    }

    fn peek_next_schedule_ms(&mut self) -> Option<u64> {
        while let Some(&Reverse((due, id, sched_gen, addr))) = self.schedule.peek() {
            let valid = self.sessions.get(&addr).is_some_and(|s| {
                s.id == id && s.sched_gen == sched_gen && s.sched_due == Some(due)
            });
            if valid {
                return Some(due);
            }
            self.schedule.pop();
        }
        None
    }

    fn pop_due_sessions(&mut self, now_ms: u64, out: &mut Vec<SocketAddr>) {
        out.clear();
        while let Some(&Reverse((due, id, sched_gen, addr))) = self.schedule.peek() {
            let valid = self.sessions.get(&addr).is_some_and(|s| {
                s.id == id && s.sched_gen == sched_gen && s.sched_due == Some(due)
            });
            if !valid {
                self.schedule.pop();
                continue;
            }
            if (due as i64).wrapping_sub(now_ms as i64) > 0 {
                break;
            }
            self.schedule.pop();
            if let Some(s) = self.sessions.get_mut(&addr) {
                s.sched_due = None;
            }
            out.push(addr);
        }
    }

    fn remove_session(&mut self, addr: SocketAddr) {
        if let Some(s) = self.sessions.remove(&addr) {
            s.lifecycle.close();
            self.clients.remove_if(&addr, |_, c| c.id == s.id);
            self.session_count.store(self.sessions.len(), Ordering::Release);
        }
    }

    fn admit_session(&mut self, addr: SocketAddr, conv: u32, now: Instant) -> bool {
        if self.sessions.len() >= self.max_sessions {
            return false;
        }
        let Ok(kcp) = Kcp::new(0, self.kcp_config.clone()) else {
            error!("Kcp create failed");
            return false;
        };
        let (send_tx, cmd_rx) = mpsc::channel::<SendCommand>(CHANNEL_SIZE);
        let diagnostics = Diagnostics::new(&kcp);
        let session_life = Lifecycle::new();
        let received = Lifecycle::new();
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let session_wake = SessionWake::new(self.wake.clone(), addr);
        let wake_queued = session_wake.arm_flag();
        let client = Clinet {
            sender: KcpSender {
                channel: send_tx,
                lifecycle: session_life.clone(),
                mss: self.mss,
                wake: Some(session_wake),
            },
            received: received.clone(),
            id,
            diagnostics: diagnostics.clone(),
        };
        if self.lifecycle.with_open(|| self.clients.insert(addr, client)).is_err() {
            return false;
        }
        self.sessions.insert(
            addr,
            ListenerSession {
                id,
                conv,
                kcp,
                cmd_rx,
                pending: None,
                lifecycle: session_life,
                received,
                diagnostics,
                wake_queued,
                last_active: now,
                queued_readable: false,
                touched: false,
                sched_gen: 0,
                sched_due: None,
            },
        );
        self.session_count.store(self.sessions.len(), Ordering::Release);
        true
    }

    fn drain_readable_entry(
        readable_queue: &mut VecDeque<SocketAddr>,
        addr: SocketAddr,
        s: &mut ListenerSession,
        recv_tx: &Sender<ReceivedMessage>,
    ) -> Option<bool> {
        let validity = &s.received;
        let mut dirty = false;
        let wrap = |data| ReceivedMessage { data, addr, valid: validity.clone() };
        let res = drain_readable(&mut s.kcp, recv_tx, &wrap, &mut dirty);
        if dirty {
            s.diagnostics.update(&s.kcp);
            finish_drain(&s.kcp, &mut s.pending, &s.lifecycle);
        }
        if res == Some(true) && !s.queued_readable {
            s.queued_readable = true;
            readable_queue.push_back(addr);
        }
        res
    }

    async fn flush_entry(
        scratch: &mut Vec<u8>,
        sink: &mut UdpSink<'_>,
        s: &mut ListenerSession,
        now: u64,
        mode: FlushMode,
    ) -> bool {
        let outcome = flush_kcp(&mut s.kcp, now, mode, scratch, sink).await;
        match outcome {
            FlushOutcome::Failed => return false,
            FlushOutcome::Flushed => {
                s.diagnostics.update(&s.kcp);
                finish_drain(&s.kcp, &mut s.pending, &s.lifecycle);
            },
            FlushOutcome::Idle => {
                if !matches!(mode, FlushMode::Periodic) {
                    s.diagnostics.update(&s.kcp);
                }
                // 即使周期刷新空闲，仍须推进挂起 `drain_to` 的完成与取消回收。
                finish_drain(&s.kcp, &mut s.pending, &s.lifecycle);
            },
        }
        true
    }

    fn drain_session_commands_entry(
        wake: &CommandWake,
        addr: SocketAddr,
        s: &mut ListenerSession,
    ) -> (bool, bool) {
        s.wake_queued.store(false, Ordering::Release);
        finish_drain(&s.kcp, &mut s.pending, &s.lifecycle);
        if s.pending.is_some() {
            return (false, false);
        }
        let (fatal, consumed) =
            drain_send_commands(None, &mut s.kcp, &mut s.cmd_rx, &mut s.pending);
        finish_drain(&s.kcp, &mut s.pending, &s.lifecycle);
        // 若单次 64 条上限截断且无挂起屏障，重新投递一次唤醒以继续消费剩余命令。
        if !fatal
            && s.pending.is_none()
            && !s.cmd_rx.is_empty()
            && !s.wake_queued.swap(true, Ordering::AcqRel)
        {
            wake.push(addr);
        }
        (fatal, consumed)
    }

    async fn process_session_commands(&mut self, socket: &UdpSocket, addr: SocketAddr, now: u64) {
        let mut sink = UdpSink { socket, peer: Some(addr), wait: Duration::from_millis(100) };
        let (failed, needs_compact) = {
            let Some(s) = self.sessions.get_mut(&addr) else { return };
            let (fatal, changed) = Self::drain_session_commands_entry(&self.wake, addr, s);
            if fatal
                || (changed
                    && !Self::flush_entry(
                        &mut self.scratch,
                        &mut sink,
                        s,
                        now,
                        FlushMode::Immediate,
                    )
                    .await)
            {
                (true, false)
            } else {
                let compact = Self::schedule_session_entry(
                    &mut self.schedule,
                    self.max_sessions,
                    addr,
                    s,
                    now,
                );
                (false, compact)
            }
        };
        if failed {
            self.remove_session(addr);
        } else if needs_compact {
            self.compact_schedule();
        }
    }

    async fn process_due_session(&mut self, socket: &UdpSocket, addr: SocketAddr, now: u64) {
        let mut sink = UdpSink { socket, peer: Some(addr), wait: Duration::from_millis(100) };
        let (failed, needs_compact) = {
            let Some(s) = self.sessions.get_mut(&addr) else { return };
            let (fatal, changed) = Self::drain_session_commands_entry(&self.wake, addr, s);
            let mode = if changed { FlushMode::Immediate } else { FlushMode::Periodic };
            if fatal || !Self::flush_entry(&mut self.scratch, &mut sink, s, now, mode).await {
                (true, false)
            } else {
                let compact = Self::schedule_session_entry(
                    &mut self.schedule,
                    self.max_sessions,
                    addr,
                    s,
                    now,
                );
                (false, compact)
            }
        };
        if failed {
            self.remove_session(addr);
        } else if needs_compact {
            self.compact_schedule();
        }
    }

    async fn handle_readable_permit(
        &mut self,
        socket: &UdpSocket,
        recv_tx: &Sender<ReceivedMessage>,
        permit: Permit<'_, ReceivedMessage>,
    ) -> bool {
        while let Some(addr) = self.readable_queue.pop_front() {
            let now_ms = current_millis();
            let mut sink = UdpSink { socket, peer: Some(addr), wait: Duration::from_millis(100) };
            let (ok, failed, needs_compact) = {
                let Some(s) = self.sessions.get_mut(&addr) else { continue };
                s.queued_readable = false;
                if s.kcp.peeksize().is_err() {
                    continue;
                }
                let was_full = s.kcp.nrcv_que >= s.kcp.rcv_wnd as usize;
                let validity = s.received.clone();
                let mut dirty = false;
                deliver_one(
                    &mut s.kcp,
                    permit,
                    &|data| ReceivedMessage { data, addr, valid: validity.clone() },
                    &mut dirty,
                );
                let res = Self::drain_readable_entry(&mut self.readable_queue, addr, s, recv_tx);
                let failed = if was_full && s.kcp.nrcv_que < s.kcp.rcv_wnd as usize {
                    !Self::flush_entry(
                        &mut self.scratch,
                        &mut sink,
                        s,
                        now_ms,
                        FlushMode::WindowReopen,
                    )
                    .await
                } else {
                    false
                };
                let compact = if failed {
                    false
                } else {
                    Self::schedule_session_entry(
                        &mut self.schedule,
                        self.max_sessions,
                        addr,
                        s,
                        now_ms,
                    )
                };
                (res.is_some(), failed, compact)
            };
            if failed {
                self.remove_session(addr);
            } else if needs_compact {
                self.compact_schedule();
            }
            return ok;
        }
        true
    }

    async fn run(
        mut self,
        socket: UdpSocket,
        recv_tx: Sender<ReceivedMessage>,
        mut close_rx: Receiver<CloseRequest>,
    ) {
        struct Cleanup(Arc<DashMap<SocketAddr, Clinet>>, Arc<AtomicUsize>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                self.0.clear();
                self.1.store(0, Ordering::Release);
            }
        }
        let _stopped = StopGuard(self.lifecycle.clone());
        let _cleanup = Cleanup(self.clients.clone(), self.session_count.clone());
        let wake = self.wake.clone();
        let timer = sleep_until(Instant::now());
        tokio::pin!(timer);
        let mut armed_due_ms: Option<u64> = None;
        let mut cleanup_interval = interval(self.idle_timeout.min(Duration::from_secs(1)));
        let mut touched: Vec<SocketAddr> = Vec::with_capacity(64);
        let mut woken: Vec<SocketAddr> = Vec::with_capacity(64);
        let mut active: Vec<SocketAddr> = Vec::with_capacity(64);

        loop {
            let has_readable = !self.readable_queue.is_empty();
            let next_due = self.peek_next_schedule_ms();
            let timer_armed = if next_due == armed_due_ms {
                next_due.is_some()
            } else {
                arm_sleep(timer.as_mut(), &mut armed_due_ms, current_millis(), next_due)
            };
            tokio::select! {
                biased;
                Some(req) = close_rx.recv() => {
                    let addr = req.addr;
                    let target = req.target;
                    // 先从本地会话表移除并发布原子计数，再通过 finish_close 唤醒调用方，
                    // 确保 close_session().await 返回时名额与 session_count() 已对所有线程可见。
                    if self.sessions.get(&addr).is_some_and(|s| s.id == target) {
                        self.sessions.remove(&addr);
                        self.session_count.store(self.sessions.len(), Ordering::Release);
                    }
                    finish_close(&self.clients, &_stopped.0, req);
                }
                permit = recv_tx.reserve(), if has_readable => {
                    let Ok(permit) = permit else { return };
                    if !self.handle_readable_permit(&socket, &recv_tx, permit).await {
                        return;
                    }
                }
                res = socket.readable() => {
                    if let Err(e) = res {
                        error!("socket.readable err: {}", e);
                        return;
                    }
                    if !self.handle_udp_batch(&socket, &recv_tx, &mut touched).await {
                        return;
                    }
                }
                () = wake.notified() => {
                    woken.clear();
                    wake.take_into(&mut woken);
                    if !woken.is_empty() {
                        let now_ms = current_millis();
                        for &addr in &woken {
                            self.process_session_commands(&socket, addr, now_ms).await;
                        }
                    }
                }
                () = &mut timer, if timer_armed => {
                    armed_due_ms = None;
                    #[cfg(test)]
                    self.timer_wakeups.fetch_add(1, Ordering::Relaxed);
                    let now_ms = current_millis();
                    self.pop_due_sessions(now_ms, &mut active);
                    for &addr in &active {
                        self.process_due_session(&socket, addr, now_ms).await;
                    }
                }
                _ = cleanup_interval.tick(), if !self.sessions.is_empty() => {
                    active.clear();
                    active.extend(
                        self.sessions
                            .iter()
                            .filter(|(_, s)| s.last_active.elapsed() >= self.idle_timeout)
                            .map(|(&a, _)| a),
                    );
                    for &addr in &active {
                        self.remove_session(addr);
                    }
                }
            }
        }
    }

    async fn handle_udp_batch(
        &mut self,
        socket: &UdpSocket,
        recv_tx: &Sender<ReceivedMessage>,
        touched: &mut Vec<SocketAddr>,
    ) -> bool {
        let batch_now = Instant::now();
        let mut batch_now_ms = None;
        touched.clear();
        {
            let mut buf = PooledRecvBuf::acquire();
            for _ in 0..256 {
                let (size, addr) = match socket.try_recv_from(&mut buf[..]) {
                    Ok(pair) => pair,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => {
                        error!("socket.try_recv_from err: {}", e);
                        return false;
                    },
                };
                if let Ok(header) = KcpPacketHeader::validate_datagram(&buf[..size]) {
                    let now_ms = *batch_now_ms.get_or_insert_with(current_millis);
                    if let Some(s) = self.sessions.get_mut(&addr) {
                        if s.conv == header.conv {
                            s.last_active = batch_now;
                            s.kcp.current = now_ms;
                            s.kcp.input_validated(&buf[..size]);
                            if !s.touched {
                                s.touched = true;
                                touched.push(addr);
                            }
                        }
                    } else if self.admit_session(addr, header.conv, batch_now)
                        && let Some(s) = self.sessions.get_mut(&addr)
                    {
                        s.last_active = batch_now;
                        s.kcp.current = now_ms;
                        s.kcp.input_validated(&buf[..size]);
                        s.touched = true;
                        touched.push(addr);
                    }
                }
            }
        }
        if !touched.is_empty() {
            let now_ms = batch_now_ms.unwrap_or_else(current_millis);
            for &addr in touched.iter() {
                let mut sink =
                    UdpSink { socket, peer: Some(addr), wait: Duration::from_millis(100) };
                let (closed, failed, needs_compact) = {
                    let Some(s) = self.sessions.get_mut(&addr) else { continue };
                    s.touched = false;
                    if Self::drain_readable_entry(&mut self.readable_queue, addr, s, recv_tx)
                        .is_none()
                    {
                        (true, false, false)
                    } else {
                        let had_pending = s.pending.is_some();
                        if !Self::flush_entry(
                            &mut self.scratch,
                            &mut sink,
                            s,
                            now_ms,
                            FlushMode::Immediate,
                        )
                        .await
                        {
                            (false, true, false)
                        } else if had_pending && s.pending.is_none() && !s.cmd_rx.is_empty() {
                            let (fatal, changed) =
                                Self::drain_session_commands_entry(&self.wake, addr, s);
                            if fatal
                                || (changed
                                    && !Self::flush_entry(
                                        &mut self.scratch,
                                        &mut sink,
                                        s,
                                        now_ms,
                                        FlushMode::Immediate,
                                    )
                                    .await)
                            {
                                (false, true, false)
                            } else {
                                let compact = Self::schedule_session_entry(
                                    &mut self.schedule,
                                    self.max_sessions,
                                    addr,
                                    s,
                                    now_ms,
                                );
                                (false, false, compact)
                            }
                        } else {
                            let compact = Self::schedule_session_entry(
                                &mut self.schedule,
                                self.max_sessions,
                                addr,
                                s,
                                now_ms,
                            );
                            (false, false, compact)
                        }
                    }
                };
                if closed {
                    return false;
                }
                if failed {
                    self.remove_session(addr);
                } else if needs_compact {
                    self.compact_schedule();
                }
            }
        }
        true
    }
}

/// KCP服务端监听器，用于接受KCP客户端连接
pub struct KcpListener {
    clients: Arc<DashMap<SocketAddr, Clinet>>,
    main_handle: JoinHandle<()>,
    recv_rx: Receiver<ReceivedMessage>,
    close_tx: Sender<CloseRequest>,
    local_addr: SocketAddr,
    mss: usize,
    session_count: Arc<AtomicUsize>,
    lifecycle: Arc<Lifecycle>,
    #[cfg(test)]
    timer_wakeups: Arc<std::sync::atomic::AtomicU64>,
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
        validate_interval(config.update_interval)?;
        if config.max_sessions == 0 || config.session_idle_timeout.is_zero() {
            return Err(KcpError::InvalidConfig("session limits must be non-zero".to_string()));
        }
        let mss = message_kcp(0, kcp_config.clone())?.mss as usize;
        let addresses = resolve_addresses(addr).await?;
        let socket = UdpSocket::bind(addresses.as_slice()).await?;
        let local_addr = socket.local_addr()?;

        let clients: Arc<DashMap<SocketAddr, Clinet>> = Arc::new(DashMap::new());
        let session_count = Arc::new(AtomicUsize::new(0));
        let lifecycle = Lifecycle::new();
        let (recv_tx, recv_rx) = mpsc::channel::<ReceivedMessage>(CHANNEL_SIZE);
        let (close_tx, close_rx) = mpsc::channel::<CloseRequest>(CHANNEL_SIZE);
        let scratch = Vec::with_capacity(kcp_config.mtu as usize);
        #[cfg(test)]
        let timer_wakeups = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let driver = ListenerLoop {
            clients: clients.clone(),
            sessions: HashMap::new(),
            session_count: session_count.clone(),
            readable_queue: VecDeque::new(),
            schedule: BinaryHeap::new(),
            lifecycle: lifecycle.clone(),
            wake: CommandWake::new(),
            kcp_config,
            mss,
            max_sessions: config.max_sessions,
            idle_timeout: config.session_idle_timeout,
            scratch,
            next_id: 0,
            #[cfg(test)]
            timer_wakeups: timer_wakeups.clone(),
        };
        let main_handle = tokio::spawn(driver.run(socket, recv_tx, close_rx));

        Ok(Self {
            clients,
            main_handle,
            recv_rx,
            close_tx,
            local_addr,
            mss,
            session_count,
            lifecycle,
            #[cfg(test)]
            timer_wakeups,
        })
    }

    /// 获取监听器实际绑定的本地地址
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// 查询当前监听器配置下单条消息允许的最大字节数（`255 * (mtu - 24)`）。
    #[inline]
    pub fn max_message_size(&self) -> usize {
        self.mss * u8::MAX as usize
    }

    /// 无锁查询监听器当前活跃会话数快照，不阻塞后台数据面或会话映射锁。
    #[inline]
    pub fn session_count(&self) -> usize {
        self.session_count.load(Ordering::Acquire)
    }

    /// 立即读取指定地址当前会话的完整采样；监听器关闭、会话不存在或查询竞争时返回错误。
    pub fn diagnostics_for(&self, addr: SocketAddr) -> KcpResult<KcpDiagnostics> {
        if !self.lifecycle.try_is_open()? || self.main_handle.is_finished() {
            return Err(KcpError::IoError("listener closed".to_string()));
        }
        match self.clients.try_get(&addr) {
            dashmap::try_result::TryResult::Present(client)
                if client.sender.lifecycle.try_is_open()? =>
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
        self.session_count.store(0, Ordering::Release);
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

    #[inline]
    fn ensure_open(&self) -> KcpResult<()> {
        if !self.lifecycle.is_open() {
            return Err(io::Error::new(io::ErrorKind::NotConnected, "Listener closed").into());
        }
        Ok(())
    }

    /// 发送消息到指定已连接对端
    pub async fn send_to(&mut self, data: &[u8], addr: SocketAddr) -> KcpResult<()> {
        self.ensure_open()?;
        self.sender().send_to(data, addr).await
    }

    /// 接管独立载荷缓冲区并发送到指定已连接对端（零拷贝路径）。
    pub async fn send_owned_to(&mut self, data: Vec<u8>, addr: SocketAddr) -> KcpResult<()> {
        self.ensure_open()?;
        self.sender().send_owned_to(data, addr).await
    }

    /// 尝试向指定已连接对端非阻塞发送数据（先预留槽位再复制载荷，满队拒绝零载荷分配）。
    pub fn try_send_to(&mut self, data: &[u8], addr: SocketAddr) -> KcpResult<()> {
        self.ensure_open()?;
        self.sender().try_send_to(data, addr)
    }

    /// 尝试向指定已连接对端非阻塞发送独立载荷缓冲区（先校验长度并预留槽位再提交）。
    pub fn try_send_owned_to(&mut self, data: Vec<u8>, addr: SocketAddr) -> KcpResult<()> {
        self.ensure_open()?;
        self.sender().try_send_owned_to(data, addr)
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
        self.ensure_open()?;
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
        let _ = self.close();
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

    #[tokio::test]
    async fn cancelled_listener_drain_does_not_block_subsequent_send_to() {
        let cfg = StreamConfig { update_interval: Duration::from_millis(10), ..Default::default() };
        let mut listener = KcpListener::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();

        // 发送合法首包让监听器准入会话，但不回 ACK 使 drain_to 挂起。
        let init = crate::helper::KcpPacket::new_with_data(
            KcpPacketHeader::new(42, crate::KcpCmd::Push, 0, 32, 1, 0, 0, 4),
            b"init".to_vec(),
        )
        .to_bytes()
        .unwrap();
        peer.send_to(&init, listener.local_addr()).await.unwrap();
        let (msg, from) = timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(msg, b"init");
        assert_eq!(from, peer_addr);

        listener.send_to(b"first", peer_addr).await.unwrap();
        let drain_fut = listener.drain_to(peer_addr, Duration::from_secs(60));
        assert!(timeout(Duration::from_millis(40), drain_fut).await.is_err());

        // 取消挂起的 drain_to 后，后续 send_to 必须正常发出，不得永久阻塞。
        listener.send_to(b"second", peer_addr).await.unwrap();
        let mut buf = [0u8; 2048];
        let found = timeout(Duration::from_secs(2), async {
            loop {
                let (n, _) = peer.recv_from(&mut buf).await.unwrap();
                if buf[..n].windows(6).any(|w| w == b"second") {
                    return true;
                }
            }
        })
        .await
        .unwrap();
        assert!(found);
    }

    #[tokio::test]
    async fn idle_listener_skips_redundant_diagnostics_updates() {
        let cfg = StreamConfig { update_interval: Duration::from_millis(10), ..Default::default() };
        let mut listener = KcpListener::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
        let mut client = KcpStream::connect_with_config(listener.local_addr(), cfg).await.unwrap();

        client.send(b"ping").await.unwrap();
        let (msg, peer_addr) =
            timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(msg, b"ping");
        listener.send_to(b"pong", peer_addr).await.unwrap();
        assert_eq!(timeout(Duration::from_secs(2), client.recv()).await.unwrap().unwrap(), b"pong");
        client.drain(Duration::from_secs(2)).await.unwrap();
        listener.drain_to(peer_addr, Duration::from_secs(2)).await.unwrap();

        // 等待最近一次周期刷新落定后，连续空闲 tick 不应重复刷新诊断时间戳。
        sleep(Duration::from_millis(30)).await;
        let settled = listener.diagnostics_for(peer_addr).unwrap();
        sleep(Duration::from_millis(60)).await;
        let still_idle = listener.diagnostics_for(peer_addr).unwrap();
        assert_eq!(still_idle.sampled_at, settled.sampled_at);

        // 恢复收发后诊断时间戳必须推进。
        client.send(b"wake").await.unwrap();
        let (msg2, _) = timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(msg2, b"wake");
        let active = listener.diagnostics_for(peer_addr).unwrap();
        assert!(active.sampled_at > settled.sampled_at);
    }

    #[tokio::test]
    async fn tickless_idle_stream_and_listener_stop_polling_after_zero_shrink() {
        let cfg = StreamConfig { update_interval: Duration::from_millis(10), ..Default::default() };
        let mut listener = KcpListener::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
        let mut client = KcpStream::connect_with_config(listener.local_addr(), cfg).await.unwrap();

        // 突发交互触发队列/缓冲池分配，随后排空进入空闲。
        for i in 0..8u32 {
            let payload = vec![i as u8; 1024];
            client.send(&payload).await.unwrap();
            let (msg, peer) =
                timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
            assert_eq!(msg, payload);
            listener.send_to(&msg, peer).await.unwrap();
            let echo = timeout(Duration::from_secs(2), client.recv()).await.unwrap().unwrap();
            assert_eq!(echo, payload);
        }
        client.drain(Duration::from_secs(2)).await.unwrap();

        // 等待超过二阶段空闲归零缩容窗口（1000ms），确认归零缩容唤醒完成后进入静默。
        sleep(Duration::from_millis(1200)).await;
        let client_before = client.timer_wakeups.load(Ordering::Relaxed);
        let listener_before = listener.timer_wakeups.load(Ordering::Relaxed);
        sleep(Duration::from_millis(250)).await;
        let client_delta = client.timer_wakeups.load(Ordering::Relaxed) - client_before;
        let listener_delta = listener.timer_wakeups.load(Ordering::Relaxed) - listener_before;
        assert_eq!(
            client_delta, 0,
            "idle KcpStream should be completely silent after shrink, got {client_delta} wakeups"
        );
        assert_eq!(
            listener_delta, 0,
            "idle KcpListener should be completely silent after shrink, got {listener_delta} wakeups"
        );

        // 静默后恢复收发必须立即响应。
        client.send(b"after-silent").await.unwrap();
        let (msg, peer) = timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(msg, b"after-silent");
        listener.send_to(b"ok", peer).await.unwrap();
        assert_eq!(timeout(Duration::from_secs(2), client.recv()).await.unwrap().unwrap(), b"ok");
    }

    #[tokio::test]
    async fn tickless_listener_active_session_not_delayed_by_idle_sessions() {
        let cfg = StreamConfig { update_interval: Duration::from_millis(10), ..Default::default() };
        let mut listener = KcpListener::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
        let addr = listener.local_addr();

        // 建立 19 个空闲会话 + 1 个活跃会话。
        let mut idle_clients = Vec::with_capacity(19);
        for i in 0..19u8 {
            let mut c = KcpStream::connect_with_config(addr, cfg.clone()).await.unwrap();
            c.send(&[i]).await.unwrap();
            let (msg, peer) =
                timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
            assert_eq!(msg, &[i]);
            listener.send_to(&[i], peer).await.unwrap();
            assert_eq!(timeout(Duration::from_secs(2), c.recv()).await.unwrap().unwrap(), &[i]);
            c.drain(Duration::from_secs(2)).await.unwrap();
            idle_clients.push(c);
        }

        let mut active = KcpStream::connect_with_config(addr, cfg).await.unwrap();
        let started = Instant::now();
        for round in 0..20u32 {
            let body = round.to_le_bytes();
            active.send(&body).await.unwrap();
            let (msg, peer) =
                timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
            assert_eq!(msg, body);
            listener.send_to(&msg, peer).await.unwrap();
            let reply = timeout(Duration::from_secs(2), active.recv()).await.unwrap().unwrap();
            assert_eq!(reply, body);
        }
        active.drain(Duration::from_secs(2)).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(idle_clients);
    }

    #[tokio::test]
    async fn closed_or_recreated_session_ignores_stale_schedule_entries() {
        let cfg = StreamConfig {
            update_interval: Duration::from_millis(10),
            session_idle_timeout: Duration::from_secs(60),
            ..Default::default()
        };
        let mut listener = KcpListener::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();

        // 第一代会话（conv=100）：发首包并由监听器发送未确认数据，挂起调度堆中的重传条目。
        let p1 = crate::helper::KcpPacket::new_with_data(
            KcpPacketHeader::new(100, crate::KcpCmd::Push, 0, 32, 1, 0, 0, 2),
            b"g1".to_vec(),
        )
        .to_bytes()
        .unwrap();
        peer.send_to(&p1, listener.local_addr()).await.unwrap();
        let (msg, from) = timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(msg, b"g1");
        assert_eq!(from, peer_addr);
        listener.send_to(b"unacked-g1", peer_addr).await.unwrap();

        // 显式关闭第一代会话，堆中遗留第一代重传条目。
        assert!(listener.close_session(peer_addr).await.unwrap());

        // 同地址重建第二代会话（conv=200），必须正常收发且不受旧堆条目干扰。
        let p2 = crate::helper::KcpPacket::new_with_data(
            KcpPacketHeader::new(200, crate::KcpCmd::Push, 0, 32, 2, 0, 0, 2),
            b"g2".to_vec(),
        )
        .to_bytes()
        .unwrap();
        peer.send_to(&p2, listener.local_addr()).await.unwrap();
        let (msg2, from2) =
            timeout(Duration::from_secs(2), listener.recv()).await.unwrap().unwrap();
        assert_eq!(msg2, b"g2");
        assert_eq!(from2, peer_addr);
        listener.send_to(b"reply-g2", peer_addr).await.unwrap();

        let mut buf = [0u8; 2048];
        let got_g2 = timeout(Duration::from_secs(2), async {
            loop {
                let (n, _) = peer.recv_from(&mut buf).await.unwrap();
                if n >= 24
                    && u32::from_le_bytes(buf[..4].try_into().unwrap()) == 200
                    && buf[..n].windows(8).any(|w| w == b"reply-g2")
                {
                    return true;
                }
            }
        })
        .await
        .unwrap();
        assert!(got_g2);
    }

    #[tokio::test]
    async fn tickless_stream_and_listener_recover_under_lossy_cwnd_link() {
        // 验证开启拥塞控制（nocwnd=false）与确定性 5% 双向丢包下，Tickless 调度能按 RTO/快速重传稳定收敛。
        let kcp_cfg = KcpConfig { nocwnd: false, ..KcpConfig::fast_mode_with_wnd(128, 128) };
        let stream_cfg = StreamConfig::default();
        let mut listener =
            KcpListener::bind_with_kcp_config("127.0.0.1:0", stream_cfg.clone(), kcp_cfg.clone())
                .await
                .unwrap();
        let server_addr = listener.local_addr();

        let proxy_c = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let proxy_s = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let proxy_addr = proxy_c.local_addr().unwrap();
        let client_addr: Arc<tokio::sync::Mutex<Option<SocketAddr>>> =
            Arc::new(tokio::sync::Mutex::new(None));

        let pc1 = proxy_c.clone();
        let ps1 = proxy_s.clone();
        let ca1 = client_addr.clone();
        let up_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            let mut seq = 0u64;
            while let Ok((n, from)) = pc1.recv_from(&mut buf).await {
                *ca1.lock().await = Some(from);
                seq += 1;
                // 确定性每 20 包丢 1 包（5%），避免随机性导致用例偶发抖动。
                if seq.is_multiple_of(20) {
                    continue;
                }
                let _ = ps1.send_to(&buf[..n], server_addr).await;
            }
        });

        let pc2 = proxy_c.clone();
        let ps2 = proxy_s.clone();
        let ca2 = client_addr.clone();
        let down_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            let mut seq = 0u64;
            while let Ok((n, _)) = ps2.recv_from(&mut buf).await {
                let Some(to) = *ca2.lock().await else { continue };
                seq += 1;
                if seq.is_multiple_of(20) {
                    continue;
                }
                let _ = pc2.send_to(&buf[..n], to).await;
            }
        });

        let mut client =
            KcpStream::connect_with_kcp_config(proxy_addr, stream_cfg, kcp_cfg).await.unwrap();
        let count = 128usize;
        let payload = vec![0x5Au8; 1024];
        let expected_bytes = count * payload.len();

        let (done_tx, done_rx) = oneshot::channel::<()>();
        let recv_handle = tokio::spawn(async move {
            let mut got = 0usize;
            while got < expected_bytes {
                let (data, _) =
                    timeout(Duration::from_secs(5), listener.recv()).await.unwrap().unwrap();
                assert!(data.iter().all(|&b| b == 0x5A));
                got += data.len();
            }
            let _ = done_rx.await;
            got
        });

        for _ in 0..count {
            client.send(&payload).await.unwrap();
        }
        client.drain(Duration::from_secs(5)).await.unwrap();
        let _ = done_tx.send(());
        assert_eq!(recv_handle.await.unwrap(), expected_bytes);
        up_task.abort();
        down_task.abort();
    }
}
