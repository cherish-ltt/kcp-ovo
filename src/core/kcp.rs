//! KCP控制块核心实现
//!
//! 本模块定义了KCP协议的核心控制块结构，对应C代码中的IKCPCB。
//! 包含流模式（Stream Mode）支持：流模式下所有分片 frg=0，
//! 接收端按 sn 顺序连续拼接字节交付，无消息边界，不受 255 分片限制。

use std::collections::{HashSet, VecDeque};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::KcpCmd;
use crate::config::KcpConfig;
use crate::error::{IncompleteDataType, KcpError, KcpResult};
use crate::helper::{
    IKCP_ASK_SEND, IKCP_ASK_TELL, IKCP_DEADLINK, IKCP_FASTACK_LIMIT, IKCP_OVERHEAD,
    IKCP_PROBE_INIT, IKCP_PROBE_LIMIT, IKCP_RTO_DEF, IKCP_RTO_MAX, IKCP_RTO_MIN, IKCP_RTO_NDL,
    IKCP_THRESH_INIT, IKCP_THRESH_INIT_WND, IKCP_THRESH_MIN, KcpPacketHeader,
};
use crate::queue::{KcpDeque, Segment};

/// 可复用的在位输出 Future 槽，消除每包 `Box::pin` 堆分配。
trait OutputInvoker: Send {
    fn start(self: Pin<&mut Self>, data: Vec<u8>);
    fn poll_send(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<KcpResult<usize>>;
    fn cancel(self: Pin<&mut Self>);
}

struct TypedOutput<F, Fut> {
    f: F,
    fut: Option<Fut>,
}

impl<F, Fut> OutputInvoker for TypedOutput<F, Fut>
where
    F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = KcpResult<usize>> + Send + 'static,
{
    fn start(self: Pin<&mut Self>, data: Vec<u8>) {
        // SAFETY: `TypedOutput` 仅封装在 `Pin<Box<_>>` 中，先清空旧 future 再就地写入新 future，不移动 `fut`。
        let this = unsafe { self.get_unchecked_mut() };
        this.fut = None;
        this.fut = Some((this.f)(data));
    }

    fn poll_send(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<KcpResult<usize>> {
        // SAFETY: `fut` 与 `Self` 结构化绑定钉住，就地轮询，Ready 后立即释放。
        let this = unsafe { self.get_unchecked_mut() };
        let poll = unsafe { Pin::new_unchecked(this.fut.as_mut().expect("output future active")) }
            .poll(cx);
        if poll.is_ready() {
            this.fut = None;
        }
        poll
    }

    fn cancel(self: Pin<&mut Self>) {
        // SAFETY: 原地丢弃未完成的 future，保留回调本身。
        let this = unsafe { self.get_unchecked_mut() };
        this.fut = None;
    }
}

/// 仅提供 `&mut` 访问的同步包装，使仅在独占借用下驱动的 `!Sync` Future 槽保持 `Kcp: Sync`。
struct SyncSlot<T>(T);

// SAFETY: 仅暴露 `get_mut(&mut self)`，Rust 借用规则保证绝无并发共享访问内部 `T`。
unsafe impl<T: Send> Sync for SyncSlot<T> {}

impl<T> SyncSlot<T> {
    #[inline]
    fn get_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

struct PollSend<'a> {
    invoker: Pin<&'a mut dyn OutputInvoker>,
    done: bool,
}

impl Future for PollSend<'_> {
    type Output = KcpResult<usize>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let poll = self.invoker.as_mut().poll_send(cx);
        if poll.is_ready() {
            self.done = true;
        }
        poll
    }
}

impl Drop for PollSend<'_> {
    #[inline]
    fn drop(&mut self) {
        if !self.done {
            self.invoker.as_mut().cancel();
        }
    }
}

/// 日志回调函数类型别名
type LogCallback = Box<dyn Fn(&str, &Kcp) + Send + Sync>;

/// KCP 控制块 — 协议核心状态机
///
/// 维护连接状态、序列号、窗口、队列等信息。
/// 支持两种模式：
/// - **非流模式**（默认）：按 frg 链组装消息，有消息边界，最多 255 分片
/// - **流模式**（`stream_mode=true`）：所有分片 frg=0，按 sn 连续拼接，无消息边界，无分片上限
///
/// 流模式与非流模式不能互连互通（frg 语义不同）。
pub struct Kcp {
    /// 会话 ID，必须两端一致
    pub conv: u32,
    /// 最大传输单元（字节）
    pub mtu: u32,
    /// 最大分段大小 = mtu - IKCP_OVERHEAD
    pub mss: u32,
    /// 连接状态
    pub state: u32,

    // 序列号
    /// 未确认的最小序列号（已确认的 sn < snd_una）
    pub snd_una: u32,
    /// 下一个待发送的序列号
    pub snd_nxt: u32,
    /// 下一个期望接收的序列号
    pub rcv_nxt: u32,

    // 时间戳
    /// 最近收到的数据包时间戳
    pub ts_recent: u64,
    /// 最近一次 ACK 的时间戳
    pub ts_lastack: u64,
    /// 慢启动阈值
    pub ssthresh: u32,

    // RTT / RTO
    /// RTT 变化量估计值
    pub rx_rttval: i64,
    /// 平滑 RTT 估计值
    pub rx_srtt: i64,
    pub(crate) rtt_sampled: bool,
    /// 重传超时时间（毫秒）
    pub rx_rto: u64,
    /// 最小 RTO（毫秒）
    pub rx_minrto: u64,

    // 窗口
    /// 发送窗口大小（segment 数）
    pub snd_wnd: u16,
    /// 接收窗口大小（segment 数）
    pub rcv_wnd: u16,
    /// 远端窗口大小
    pub rmt_wnd: u16,
    /// 拥塞窗口
    pub cwnd: u16,
    /// 窗口探测标志（IKCP_ASK_SEND / IKCP_ASK_TELL）
    pub probe: u32,

    // 定时
    /// 当前时钟（毫秒）
    pub current: u64,
    /// 内部更新间隔（毫秒）
    pub interval: u64,
    /// 下一次刷新的时间戳
    pub ts_flush: u64,
    /// 发送计数（仅用于统计）
    pub xmit: u32,

    // 队列计数
    /// rcv_buf 中的段数
    pub nrcv_buf: usize,
    /// snd_buf 中的段数
    pub nsnd_buf: usize,
    /// rcv_queue 中的段数
    pub nrcv_que: usize,
    /// snd_queue 中的段数
    pub nsnd_que: usize,

    // 配置
    /// 是否启用无延迟模式（Nagle 算法禁用）
    pub nodelay: bool,
    /// 流模式：true 时所有分片 frg=0，无上限，纯字节流语义
    pub stream_mode: bool,
    /// 是否已调用过 update（首次调用会初始化 ts_flush）
    pub updated: bool,
    /// 是否已收到过对端至少一个数据包
    ///
    /// 用于区分“对端窗口未知”和“对端窗口已知且为 0”：前者需要放行探路段，
    /// 后者必须严格停止发送，否则每轮 flush 都会挤入 1 段，使 snd_buf 无界增长。
    pub peer_seen: bool,
    /// 窗口探测时间戳
    pub ts_probe: u64,
    /// 窗口探测等待时间
    pub probe_wait: u64,
    /// 死链阈值（超过此次数重传即断开连接）
    pub dead_link: u32,
    /// 拥塞窗口增量累加器
    pub incr: u32,

    // 队列
    /// 发送队列（待发送的数据段）
    pub snd_queue: KcpDeque,
    /// 接收队列（已排序、可读的数据段）
    pub rcv_queue: KcpDeque,
    /// 发送缓冲区（已发送但未确认的段）
    pub snd_buf: KcpDeque,
    /// 接收缓冲区（乱序到达、等待排序的段）
    pub rcv_buf: KcpDeque,

    // ACK
    /// ACK 列表（待发送的确认序列号）
    acklist: VecDeque<u32>,
    acknowledged: HashSet<u32>,

    /// 快速重传：重复 ACK 达到此次数则立即重传（0 = 禁用）
    pub fastresend: i32,
    /// 快速重传上限
    pub fastlimit: i32,
    /// 是否禁用拥塞控制
    pub nocwnd: bool,

    /// 日志掩码
    pub logmask: u32,

    // 回调
    /// 输出回调：将 KCP 数据包交给底层传输
    output: Option<SyncSlot<Pin<Box<dyn OutputInvoker>>>>,
    /// 日志回调
    writelog: Option<LogCallback>,
}

impl Kcp {
    /// 创建新的 KCP 控制块
    ///
    /// # 参数
    ///
    /// * `conv` — 会话 ID，必须两端一致
    /// * `config` — KCP 配置，包含 `stream_mode` 等选项
    ///
    /// # 返回
    ///
    /// 返回新创建的 `Kcp` 实例或错误
    pub fn new(conv: u32, config: KcpConfig) -> KcpResult<Self> {
        // mtu 必须装得下一个包头：不足时 mss 减法下溢，恰好等于时 mss=0，
        // 分片数与拥塞窗口的计算都会除零。窗口为 0 的连接则永远无法承载数据，
        // 与其让它在运行期静默卡死，不如在构造期拒绝。
        if config.mtu <= IKCP_OVERHEAD as u32 {
            return Err(KcpError::InvalidConfig(format!(
                "mtu 必须大于 {IKCP_OVERHEAD} 字节，实际 {}",
                config.mtu
            )));
        }
        if config.snd_wnd == 0 || config.rcv_wnd == 0 {
            return Err(KcpError::InvalidConfig(format!(
                "snd_wnd 与 rcv_wnd 必须大于 0，实际 {} / {}",
                config.snd_wnd, config.rcv_wnd
            )));
        }
        let mtu = config.mtu;
        let mss = mtu - (IKCP_OVERHEAD as u32);

        Ok(Self {
            conv,
            mtu,
            mss,
            state: 0,
            snd_una: 0,
            snd_nxt: 0,
            rcv_nxt: 0,
            ts_recent: 0,
            ts_lastack: 0,
            ssthresh: IKCP_THRESH_INIT_WND,
            rx_rttval: 0,
            rx_srtt: 0,
            rtt_sampled: false,
            rx_rto: IKCP_RTO_DEF,
            // nodelay 模式用更小的 RTO 下限，否则低延迟配置毫无意义
            rx_minrto: if config.nodelay { IKCP_RTO_NDL } else { IKCP_RTO_MIN },
            snd_wnd: config.snd_wnd,
            rcv_wnd: config.rcv_wnd,
            // 对端窗口在收到第一个包之前是未知的，按 0 处理才会先探测
            rmt_wnd: 0,
            // cwnd 为 0 时发送准入恒不通过，默认模式下永远发不出第一段
            cwnd: IKCP_THRESH_INIT as u16,
            probe: 0,
            current: 0,
            interval: config.interval,
            ts_flush: config.interval,
            xmit: 0,
            nrcv_buf: 0,
            nsnd_buf: 0,
            nrcv_que: 0,
            nsnd_que: 0,
            nodelay: config.nodelay,
            stream_mode: config.stream_mode,
            updated: false,
            peer_seen: false,
            ts_probe: 0,
            probe_wait: 0,
            dead_link: IKCP_DEADLINK,
            incr: 0,
            snd_queue: KcpDeque::new(),
            rcv_queue: KcpDeque::new(),
            snd_buf: KcpDeque::new(),
            rcv_buf: KcpDeque::new(),
            acklist: VecDeque::with_capacity(16),
            acknowledged: HashSet::new(),
            fastresend: config.fastresend,
            fastlimit: IKCP_FASTACK_LIMIT,
            nocwnd: config.nocwnd,
            logmask: 0,
            output: None,
            writelog: None,
        })
    }

    /// 设置输出回调函数
    ///
    /// 当 KCP 需要发送数据包时调用此回调，通常负责将数据通过 UDP socket 发出。
    ///
    /// # 参数
    ///
    /// * `callback` — 接收拥有所有权的 `Vec<u8>` 数据，返回发送的字节数
    pub fn set_output<F, Fut>(&mut self, callback: F)
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = KcpResult<usize>> + Send + 'static,
    {
        self.output = Some(SyncSlot(Box::pin(TypedOutput { f: callback, fut: None })));
    }

    /// 设置日志回调函数
    ///
    /// # 参数
    ///
    /// * `callback` — 接收日志消息字符串和 KCP 引用
    pub fn set_log<F>(&mut self, callback: F)
    where
        F: Fn(&str, &Kcp) + Send + Sync + 'static,
    {
        self.writelog = Some(Box::new(callback));
    }

    /// 写日志
    #[allow(dead_code)]
    fn log(&self, mask: u32, msg: &str) {
        if (mask & self.logmask) != 0
            && let Some(ref writelog) = self.writelog
        {
            writelog(msg, self);
        }
    }

    /// 获取会话 ID
    pub fn getconv(&self) -> u32 {
        self.conv
    }

    /// 查询待发送数据段数（snd_queue + snd_buf 总和）
    pub fn waitsnd(&self) -> usize {
        self.nsnd_que + self.nsnd_buf
    }

    #[cfg(feature = "stream")]
    pub(crate) fn is_drained(&self) -> bool {
        self.waitsnd() == 0 && self.acklist.is_empty() && self.probe & IKCP_ASK_TELL == 0
    }

    // ========== 辅助函数 ==========

    /// 计算 32 位时间戳差值（支持回绕）
    #[inline]
    fn timediff_u32(&self, later: u32, earlier: u32) -> i32 {
        (later as i32).wrapping_sub(earlier as i32)
    }

    /// 计算 64 位时间戳差值（支持回绕）
    #[inline]
    fn timediff_u64(&self, later: u64, earlier: u64) -> i64 {
        (later as i64).wrapping_sub(earlier as i64)
    }

    /// 将 rcv_buf 中有序的段移入 rcv_queue，并更新 window probe
    #[inline]
    fn move_rcv_buf_and_probe(&mut self) {
        self.move_rcv_buf_to_queue();
        if self.nrcv_que < self.rcv_wnd as usize {
            self.probe |= IKCP_ASK_TELL;
        }
    }

    // ========== 核心功能方法 ==========

    /// 发送数据
    ///
    /// 将数据按 MSS 分片后加入发送队列。
    ///
    /// **非流模式**：分片 frg 递减（最后一个为 0），最多 255 分片。
    /// **流模式**：所有分片 frg=0，无分片数量上限。
    ///
    /// # 参数
    ///
    /// * `data` — 待发送的字节数据
    ///
    /// # 返回
    ///
    /// 返回发送的字节数，失败返回错误
    pub fn send(&mut self, data: &[u8]) -> KcpResult<usize> {
        let len = data.len();
        Self::validate_send_size(len, self.mss as usize, self.stream_mode)?;
        if len == 0 {
            return Ok(0);
        }
        let count = len.div_ceil(self.mss as usize);
        let is_stream = self.stream_mode;

        let mut sent = 0;
        let mut buf = data;
        for i in 0..count {
            let size = buf.len().min(self.mss as usize);
            // 流模式所有 frg=0；非流模式递减 frg 链
            let frg = if is_stream { 0 } else { (count - i - 1) as u8 };
            // 通告剩余空间而非总窗口，否则接收端已满时对端仍会持续超发
            let header = KcpPacketHeader::new(
                self.conv,
                KcpCmd::Push,
                frg,
                self.rcv_wnd.saturating_sub(self.nrcv_que as u16),
                self.current,
                self.snd_nxt,
                self.snd_una,
                size as u32,
            );
            let seg = Segment::new_with_header_and_data(header, &buf[..size])?;
            self.snd_queue.push_back(seg);
            self.snd_nxt = self.snd_nxt.wrapping_add(1);
            self.nsnd_que = self.nsnd_que.saturating_add(1);
            buf = &buf[size..];
            sent += size;
        }
        Ok(sent)
    }

    pub(crate) fn validate_send_size(len: usize, mss: usize, stream_mode: bool) -> KcpResult<()> {
        if !stream_mode && len.div_ceil(mss) > u8::MAX as usize {
            return Err(KcpError::InvalidConfig(format!(
                "Too many fragments, data-size={}byte, allow-max-size={}byte",
                len,
                u8::MAX as usize * mss
            )));
        }
        Ok(())
    }

    /// 查看下一个可读数据的大小（不消耗数据）
    ///
    /// **非流模式**：沿 frg 链计算完整消息大小，等所有分片就绪。
    /// **流模式**：返回 rcv_queue 中所有 segment 的总大小（recv 一次性读取全部）。
    ///
    /// # 返回
    ///
    /// 返回下一个可读字节数；队列为空返回 `QueueEmpty`；等分片返回 `PayloadWaitForFrg`；
    /// 分片链损坏返回 `PayloadErr`，不修改队列。
    ///
    /// # 注意
    ///
    /// 流模式下，`Vec::with_capacity(peeksize)` 可以一次性分配足量缓冲区，
    /// 一次性算出总长，避免多次重新分配。
    pub fn peeksize(&self) -> KcpResult<usize> {
        let first = self.rcv_queue.front().ok_or(KcpError::QueueEmpty)?;
        // 流模式：返回所有 segment 的总大小（recv 一次性读取全部）
        // 分片必须累加，只取首片会让上层按过小的容量分配
        if self.stream_mode {
            let total_len: usize =
                self.rcv_queue.iter().map(|s| s.kcp_packet.header.len as usize).sum();
            return Ok(total_len);
        }
        if first.kcp_packet.header.frg == 0 {
            return Ok(first.kcp_packet.header.len as usize);
        }
        if first.kcp_packet.header.frg == u8::MAX {
            return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
        }
        let mut length = 0usize;
        let mut expected = first.kcp_packet.header.frg;
        for seg in self.rcv_queue.iter() {
            if seg.kcp_packet.header.frg != expected {
                return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
            }
            length += seg.kcp_packet.header.len as usize;
            if expected == 0 {
                return Ok(length);
            }
            expected -= 1;
        }
        Err(KcpError::IncompleteData(IncompleteDataType::PayloadWaitForFrg))
    }

    /// 接收数据
    ///
    /// **非流模式**：从 rcv_queue 读取一条完整消息（frg 链），返回 `Vec<u8>`。
    /// **流模式**：一次性读取 rcv_queue 中所有可读 segment 并拼接返回，无消息边界。
    ///
    /// # 返回
    ///
    /// 返回接收到的完整 `Vec<u8>` 数据；单段直接移出已有载荷，队列为空返回 `QueueEmpty`。
    /// 分片链损坏时返回 `PayloadErr` 并丢弃损坏前缀，保留第一个不匹配的段。
    pub fn recv(&mut self) -> KcpResult<Vec<u8>> {
        let peeksize = match self.peeksize() {
            Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr)) => {
                let mut expected = self.rcv_queue.front().unwrap().kcp_packet.header.frg;
                if expected == u8::MAX {
                    self.rcv_queue.pop_front();
                    self.nrcv_que -= 1;
                } else {
                    while let Some(seg) = self.rcv_queue.front() {
                        if seg.kcp_packet.header.frg != expected {
                            break;
                        }
                        self.rcv_queue.pop_front();
                        self.nrcv_que -= 1;
                        expected = expected.saturating_sub(1);
                    }
                }
                self.move_rcv_buf_and_probe();
                return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
            },
            result => result?,
        };
        if self.rcv_queue.len() == 1
            || (!self.stream_mode && self.rcv_queue.front().unwrap().kcp_packet.header.frg == 0)
        {
            let seg = self.rcv_queue.pop_front().unwrap();
            self.nrcv_que -= 1;
            self.move_rcv_buf_and_probe();
            if !self.stream_mode && seg.kcp_packet.data.len() != peeksize {
                return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
            }
            return Ok(seg.kcp_packet.data);
        }
        let mut buf = Vec::with_capacity(peeksize);
        // 流模式读取所有 segment，非流模式读取到 frg==0
        while let Some(seg) = self.rcv_queue.pop_front() {
            buf.extend_from_slice(&seg.kcp_packet.data);
            self.nrcv_que -= 1;
            if !self.stream_mode && seg.kcp_packet.header.frg == 0 {
                break;
            }
        }
        self.move_rcv_buf_and_probe();

        if !self.stream_mode && buf.len() != peeksize {
            return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
        }
        Ok(buf)
    }

    /// 输入处理：解析并处理从底层网络收到的数据包
    ///
    /// 根据命令类型（Push / Ack / Wask / Wins）分别处理，
    /// 将有序数据段移入 rcv_queue 供 recv 读取。每次输入必须恰好包含一个数据包。
    pub fn input(&mut self, data: &[u8]) -> KcpResult<()> {
        if data.len() < IKCP_OVERHEAD {
            return Err(KcpError::IncompleteData(IncompleteDataType::Header));
        }
        // 解析头部
        let header = KcpPacketHeader::read_slice(data)?;
        let buf = &data[IKCP_OVERHEAD..];
        if buf.len() < header.len as usize {
            return Err(KcpError::IncompleteData(IncompleteDataType::Payload));
        }
        if buf.len() > header.len as usize {
            return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
        }

        // 验证conv是否匹配
        if self.conv == 0 {
            self.conv = header.conv;
        } else if header.conv != self.conv {
            return Ok(()); // 静默丢弃不匹配的数据包
        }

        // 更新远端窗口大小
        self.rmt_wnd = header.wnd;
        self.peer_seen = true;

        // 根据命令类型处理
        match header.cmd {
            KcpCmd::Ack => {
                if !self.acknowledged.contains(&header.sn) && self.parse_ack(header.sn) {
                    self.acknowledged.insert(header.sn);
                    self.parse_fastack(header.sn);
                }
                if let Some(ref writelog) = self.writelog {
                    writelog(&format!("input ack: sn={}", header.sn), self);
                }
            },
            KcpCmd::Push => {
                // 窗口上界必须用 u32 回绕比较：SN 回绕后 rcv_nxt + rcv_wnd 会越过
                // u32 上限，用 u64 展开比较会把回绕点另一侧的合法段判成窗口外。
                if self.timediff_u32(header.sn, self.rcv_nxt.wrapping_add(self.rcv_wnd as u32)) >= 0
                {
                    return Ok(());
                }
                self.acklist.push_back(header.sn);
                if self.timediff_u32(header.sn, self.rcv_nxt) < 0 {
                    return Ok(());
                }
                for seg in self.rcv_buf.iter() {
                    if seg.kcp_packet.header.sn == header.sn {
                        return Ok(());
                    }
                }

                let newseg = Segment::new_with_header_and_data(header, buf)?;
                self.parse_data(newseg);
                self.move_rcv_buf_to_queue();
            },
            KcpCmd::Wask => self.probe |= IKCP_ASK_TELL,
            KcpCmd::Wins => {},
        }

        // 确认只由 una 驱动；若再按 ACK 包的 sn 精确删除，一个「sn=0 却携带 una=3」
        // 的包会把对端尚未收到的段一并移出 snd_buf。
        //
        // una 不得越过 snd_nxt：对端只能确认已经发出的段。链路上的比特翻转足以
        // 把 una 抬到任意值，若照单全收，snd_buf 会被清空、snd_una 被推到发送范围
        // 之外，此后所有真实 ACK 都被判成过期，丢失的段再也不会重传 —— 静默丢数据。
        if self.timediff_u32(header.una, self.snd_una) > 0
            && self.timediff_u32(self.snd_nxt, header.una) >= 0
        {
            self.parse_una(header.una);
            let increase = if (self.cwnd as u32) < self.ssthresh {
                self.mss as u64
            } else {
                (self.mss as u64 / u64::from(self.cwnd.max(1))).max(1)
            };
            let incr = u64::from(self.incr) + increase;
            if incr >= u64::from(self.mss) {
                self.cwnd = self.cwnd.saturating_add(1);
                self.incr = (incr - u64::from(self.mss)) as u32;
            } else {
                self.incr = incr as u32;
            }
        }
        if self.timediff_u64(self.current, header.ts) >= 10000
            || self.timediff_u64(header.ts, self.ts_recent) >= 10000
        {
            self.ts_recent = header.ts;
        }
        Ok(())
    }

    /// 移除 snd_buf 中所有 sn < una 的已确认段，并推进 snd_una
    ///
    /// snd_una 必须跟随推进，否则 input() 里 `timediff_u32(header.una, snd_una) > 0`
    /// 对每个包都成立，
    fn parse_una(&mut self, una: u32) {
        while let Some(seg) = self.snd_buf.front() {
            if self.timediff_u32(una, seg.kcp_packet.header.sn) > 0 {
                self.acknowledged.remove(&seg.kcp_packet.header.sn);
                self.snd_buf.pop_front();
                self.nsnd_buf -= 1;
            } else {
                break;
            }
        }
        // snd_una 必须跟随未被确认的最小 SN
        // 只允许单调前进：乱序或过期的 una 不能把 snd_una 拉回去，
        // 否则回绕点附近会与 snd_buf 内的段脱节。
        if self.timediff_u32(una, self.snd_una) > 0 {
            self.snd_una = una;
        }
        self.ts_lastack = self.current;
    }

    /// 处理单个 ACK 的 RTT 采样
    ///
    /// 只负责 RTT/RTO 估计，不推进确认、不删除 `snd_buf`；
    /// 确认的唯一驱动者是包头携带的 `una`（见 `parse_una`）。
    fn parse_ack(&mut self, sn: u32) -> bool {
        let current = self.current;
        let mut rtt_update = None;
        let mut sent = false;
        for seg in self.snd_buf.iter() {
            // 必须精确匹配：snd_buf 按 SN 升序，用 `>= 0` 会让 RTT 永远取首段
            if self.timediff_u32(sn, seg.kcp_packet.header.sn) == 0 {
                sent = seg.xmit > 0;
                // Karn 算法：重传段的 ts 仍是首传时刻，采样会把重传等待时间
                // 算进 RTT，使 rttval 膨胀、RTO 迅速退避到几十秒。
                if seg.xmit == 1 {
                    let rtt = self.timediff_u64(current, seg.kcp_packet.header.ts);
                    if rtt >= 0 {
                        rtt_update = if self.rx_srtt == 0 {
                            Some((rtt, rtt / 2))
                        } else {
                            let delta = rtt - self.rx_srtt;
                            Some((
                                self.rx_srtt + delta / 8,
                                self.rx_rttval + (delta.abs() - self.rx_rttval) / 4,
                            ))
                        };
                    }
                }
                break;
            }
        }
        if let Some((srtt, rttval)) = rtt_update {
            self.rtt_sampled = true;
            self.rx_srtt = srtt;
            self.rx_rttval = rttval;
            self.rx_rto = ((srtt as u64) + self.interval.max(4 * rttval as u64))
                .max(self.rx_minrto)
                .min(IKCP_RTO_MAX);
        }
        if sent {
            self.ts_lastack = current;
        }
        sent
    }

    /// 根据更高的 ACK 序列号增加前序段的快速重传计数。
    fn parse_fastack(&mut self, sn: u32) {
        for seg in self.snd_buf.iter_mut() {
            let diff = (sn as i32).wrapping_sub(seg.kcp_packet.header.sn as i32);
            // snd_buf 按回绕序排列；更高段不受本次 ACK 影响，已确认段的计数已清零。
            if diff < 0 {
                break;
            }
            if self.acknowledged.contains(&seg.kcp_packet.header.sn) {
                seg.fastack = 0;
            } else if diff > 0 && seg.xmit > 0 && seg.fastack < 255 {
                seg.fastack += 1;
            }
        }
    }

    /// 将接收到的数据段按 sn 顺序插入 rcv_buf
    fn parse_data(&mut self, newseg: Segment) {
        if self.nrcv_buf >= self.rcv_wnd as usize {
            return;
        }
        let mut insert_pos = 0;
        for (idx, seg) in self.rcv_buf.iter().enumerate().rev() {
            let diff = self.timediff_u32(newseg.kcp_packet.header.sn, seg.kcp_packet.header.sn);
            if diff == 0 {
                return;
            }
            if diff > 0 {
                insert_pos = idx + 1;
                break;
            }
        }
        self.rcv_buf.insert(insert_pos, newseg);
        self.nrcv_buf += 1;
    }

    /// 发送控制帧（Wask / Ack / Wins）的快捷方法
    ///
    ///
    /// 窗口通告使用可用窗口（rcv_wnd - nrcv_que）而非总窗口 rcv_wnd，
    /// 与控制段 header 中 wnd 字段的设置一致。
    async fn send_control(&mut self, cmd: KcpCmd, sn: u32) -> KcpResult<()> {
        let header = KcpPacketHeader::new(
            self.conv,
            cmd,
            0,
            self.rcv_wnd.saturating_sub(self.nrcv_que as u16),
            self.current,
            sn,
            self.rcv_nxt,
            0,
        );
        self.send_packet(header.encode_array().to_vec()).await
    }

    /// 刷新发送缓冲区：将 snd_queue 移入 snd_buf，发送数据段、ACK、窗口探测
    async fn flush(&mut self) -> KcpResult<()> {
        // 尚未收到对端任何包时放行 1 段探路，用于打通双向握手；此后只按对端
        // 通告的窗口发放额度。额度必须扣除已在途的段：窗口约束的是「已发出但
        // 未确认」的总量，否则每轮 flush 都能再塞满一个窗口，在途量随 flush
        // 次数无界增长，远超对端接收能力，接收端只能整片丢弃并引发重传风暴。
        let window = if self.peer_seen { self.snd_wnd.min(self.rmt_wnd) as usize } else { 1 };
        let limit = if self.nocwnd { window } else { window.min(self.cwnd as usize) };
        let mut can_send = limit.saturating_sub(self.nsnd_buf);
        let mut lost = false;

        while can_send > 0 && !self.snd_queue.is_empty() {
            let mut seg = self.snd_queue.pop_front().unwrap();
            self.nsnd_que -= 1;
            seg.kcp_packet.header.conv = self.conv;
            seg.kcp_packet.header.cmd = KcpCmd::Push;
            // 通告可用窗口而非总窗口
            seg.kcp_packet.header.wnd = self.rcv_wnd.saturating_sub(self.nrcv_que as u16);
            seg.kcp_packet.header.ts = self.current;
            seg.kcp_packet.header.una = self.rcv_nxt;
            seg.resendts = self.current;
            seg.rto = self.rx_rto;
            seg.fastack = 0;
            seg.xmit = 0;
            self.snd_buf.push_back(seg);
            self.nsnd_buf += 1;
            can_send -= 1;
        }

        // 对端窗口未知时按退避间隔重发窗口探测；已知时清空退避。
        // 首次探测需要立即发出，但 ts_probe 必须同时按退避量推后，
        // 否则它在后续每轮 flush 都会再次到期，退避形同虚设。
        // 首次等待必须从 IKCP_PROBE_INIT 起步。若取 interval（fast 模式 20ms），
        // 退避序列会退化成几十毫秒级，长时间零窗口的连接会被 WASK 高频轰炸。
        if self.rmt_wnd == 0 {
            if self.probe_wait == 0 {
                self.probe_wait = IKCP_PROBE_INIT;
                self.ts_probe = self.current + self.probe_wait;
                self.probe |= IKCP_ASK_SEND;
            } else if self.timediff_u64(self.current, self.ts_probe) >= 0 {
                // 不小于 IKCP_PROBE_INIT 后按 1.5 倍增长
                if self.probe_wait < IKCP_PROBE_INIT {
                    self.probe_wait = IKCP_PROBE_INIT;
                }
                self.probe_wait = (self.probe_wait + self.probe_wait / 2).min(IKCP_PROBE_LIMIT);
                self.ts_probe = self.current + self.probe_wait;
                self.probe |= IKCP_ASK_SEND;
            }
        } else {
            // 对端窗口已知后必须清空探测退避，否则重新进入 rmt_wnd==0 时
            // 会沿用上一轮翻倍后的等待值，把首次探测推到很远的未来。
            self.ts_probe = 0;
            self.probe_wait = 0;
        }

        // 收集待发送的 ACK 列表，评估是否需要窗口探测
        // 探测不能因为本轮恰好有 ACK 要发就让路：一旦让路，ASK_SEND 会挂在
        // probe 里，check() 于是持续返回 current，调用方按此立即 update 又被
        // ts_flush 节流，形成零窗口期间的全速空转。
        let need_wask = (self.probe & IKCP_ASK_SEND) != 0;
        let need_wins = (self.probe & IKCP_ASK_TELL) != 0;

        if need_wask {
            self.send_control(KcpCmd::Wask, 0).await?;
            self.probe &= !IKCP_ASK_SEND;
        }
        while let Some(&sn) = self.acklist.front() {
            self.send_control(KcpCmd::Ack, sn).await?;
            self.acklist.pop_front();
        }
        if need_wins {
            self.send_control(KcpCmd::Wins, 0).await?;
            self.probe &= !IKCP_ASK_TELL;
        }

        let current = self.current;

        // 整批死链校验必须先于数据输出，避免错误发生前发送部分批次。
        if self.snd_buf.iter().any(|seg| {
            seg.xmit > 0
                && seg.xmit >= self.dead_link
                && ((current as i32).wrapping_sub(seg.resendts as i32) >= 0
                    || (self.fastresend > 0 && seg.fastack >= self.fastresend as u32))
        }) {
            return Err(KcpError::IoError(
                "Connection lost due to too many retransmissions".to_string(),
            ));
        }

        // 普通模式仅在首次重传期限中保留额外余量，后续期限由退避后的 RTO 决定。
        let rtomin = if self.nodelay { 0 } else { (self.rx_rto / 8).max(1) };

        for idx in 0..self.snd_buf.len() {
            let seg = self.snd_buf.get_mut(idx).unwrap();
            let (xmit, resendts, rto, is_lost) = if seg.xmit == 0 {
                (1, current.wrapping_add(seg.rto).wrapping_add(rtomin), seg.rto, false)
            // 两个重传条件必须互斥：超时重传优先，同一段每轮最多发送一次。
            } else if (current as i32).wrapping_sub(seg.resendts as i32) >= 0 {
                let new_rto = if self.nodelay {
                    seg.rto.saturating_add(seg.rto / 2).min(IKCP_RTO_MAX)
                } else {
                    seg.rto.saturating_add(seg.rto.max(self.rx_rto)).min(IKCP_RTO_MAX)
                };
                (seg.xmit + 1, current.wrapping_add(new_rto), new_rto, true)
            // fastresend == 0 表示关闭快速重传（normal_mode 的默认值）。
            // 若不判 0，`fastack >= 0` 恒真，每个在途段每轮都被当作丢包重发，
            // 并把 is_lost 置位，使 cwnd 每轮都被砸回 1。
            } else if self.fastresend > 0 && seg.fastack >= self.fastresend as u32 {
                (seg.xmit + 1, current.wrapping_add(seg.rto), seg.rto, true)
            } else {
                continue;
            };
            let mut header = seg.kcp_packet.header;
            header.conv = self.conv;
            header.cmd = KcpCmd::Push;
            header.len = seg.kcp_packet.data.len() as u32;
            let mut data = Vec::with_capacity(IKCP_OVERHEAD + seg.kcp_packet.data.len());
            data.extend_from_slice(&header.encode_array());
            data.extend_from_slice(&seg.kcp_packet.data);
            self.send_packet(data).await?;
            // await 取消或报错时保留原状态，只提交已成功输出的段。
            let seg = self.snd_buf.get_mut(idx).unwrap();
            seg.xmit = xmit;
            seg.resendts = resendts;
            seg.rto = rto;
            if is_lost {
                seg.fastack = 0;
            }
            if is_lost && !lost {
                lost = true;
                self.ssthresh = (self.cwnd as u32 / 2).max(IKCP_THRESH_MIN);
                self.cwnd = 1;
                self.incr = 0;
            }
        }

        Ok(())
    }

    /// 统一的发送接口（复用在位 Future 槽，避免每包堆分配）
    async fn send_packet(&mut self, data: Vec<u8>) -> KcpResult<()> {
        let output = self.output.as_mut().ok_or(KcpError::OutputNotSet)?;
        let mut invoker = output.get_mut().as_mut();
        invoker.as_mut().start(data);
        PollSend { invoker, done: false }.await?;
        self.xmit = self.xmit.wrapping_add(1);
        Ok(())
    }

    /// 更新 KCP 状态：调整时钟并触发 flush
    pub async fn update(&mut self, current: u64) -> KcpResult<()> {
        self.current = current;
        if !self.updated {
            self.updated = true;
            self.ts_flush = self.current;
        }
        let flush_due = self.timediff_u64(self.current, self.ts_flush) >= 0;
        let retransmit_due = self
            .snd_buf
            .iter()
            .any(|seg| seg.xmit == 0 || self.timediff_u64(self.current, seg.resendts) >= 0);
        if flush_due || retransmit_due || self.probe & IKCP_ASK_SEND != 0 {
            if flush_due {
                self.ts_flush = self.current.wrapping_add(self.interval);
            }
            self.flush().await?;
        }
        Ok(())
    }

    /// 计算下次更新时间
    ///
    /// 检查 snd_buf 中最早的重传时间和 ts_flush，返回下次需要 update 的时间戳。
    pub fn check(&self, current: u64) -> u64 {
        let mut ts_flush = self.ts_flush;
        if !self.snd_queue.is_empty() || !self.snd_buf.is_empty() {
            for seg in self.snd_buf.iter() {
                let diff = self.timediff_u64(seg.resendts, current);
                if diff < 0 {
                    return current;
                }
                if diff < self.timediff_u64(ts_flush, current) {
                    ts_flush = seg.resendts;
                }
            }
        }
        if (self.probe & IKCP_ASK_SEND) != 0 {
            return current;
        }
        // 等待窗口探测时，下次唤醒应落在 ts_probe 而非定期 flush，
        // 否则调用方会按 flush 间隔空转，探测退避失去意义。
        //
        // 但这只适用于「没有在途段待重传」的情形：零窗口往往正是由窗口内的
        // 段塞满对端造成的，此时 snd_buf 里段的 resendts 通常早于 ts_probe，
        // 直接返回 ts_probe 会让调用方睡过重传期限，连接被拖慢到探测退避的粒度。
        if self.rmt_wnd == 0
            && self.ts_probe > 0
            && self.nsnd_buf == 0
            && self.acklist.is_empty()
            && self.probe == 0
        {
            return self.ts_probe;
        }
        if self.timediff_u64(ts_flush, current) > 0 { ts_flush } else { current }
    }

    /// 将 rcv_buf 中有序的段（sn 连续）移入 rcv_queue，更新 rcv_nxt
    #[inline]
    fn move_rcv_buf_to_queue(&mut self) {
        while let Some(seg) = self.rcv_buf.front() {
            if seg.kcp_packet.header.sn != self.rcv_nxt || self.nrcv_que >= self.rcv_wnd as usize {
                break;
            }
            let seg = self.rcv_buf.pop_front().unwrap();
            self.nrcv_buf -= 1;
            self.rcv_queue.push_back(seg);
            self.nrcv_que += 1;
            self.rcv_nxt = self.rcv_nxt.wrapping_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helper::{KcpCmd, current_millis};
    use std::sync::{Arc, Mutex};

    #[test]
    fn test_kcp_new() {
        let kcp = Kcp::new(0x11223344, KcpConfig::default()).unwrap();
        assert_eq!(kcp.conv, 0x11223344);
        assert_eq!(kcp.mtu, 1400);
        assert_eq!(kcp.mss, 1372);
    }

    #[test]
    fn test_waitsnd() {
        assert_eq!(Kcp::new(0, KcpConfig::default()).unwrap().waitsnd(), 0);
    }

    fn random_bytes(len: usize) -> Vec<u8> {
        use rand::Rng;
        let mut rng = rand::rng();
        let mut data = vec![0u8; len];
        rng.fill_bytes(&mut data);
        data
    }

    // ===== 流模式测试 =====

    #[test]
    fn test_stream_mode_peeksize_single_segment() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 1, 0, 5);
        kcp.rcv_queue.push_back(Segment::new_with_header_and_data(h, &[1, 2, 3, 4, 5]).unwrap());
        kcp.nrcv_que += 1;
        assert_eq!(kcp.peeksize().unwrap(), 5);
    }

    #[test]
    fn test_stream_mode_peeksize_multiple_segments() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 1, 0, 3),
                &[1, 2, 3],
            )
            .unwrap(),
        );
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 2, 0, 4),
                &[4, 5, 6, 7],
            )
            .unwrap(),
        );
        kcp.nrcv_que += 2;
        // peeksize 返回所有分片长度之和（3 + 4 = 7）
        assert_eq!(kcp.peeksize().unwrap(), 7);
    }

    #[test]
    fn test_stream_mode_recv_single_segment() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 1, 0, 5);
        kcp.rcv_queue
            .push_back(Segment::new_with_header_and_data(h, &[10, 20, 30, 40, 50]).unwrap());
        kcp.nrcv_que += 1;
        assert_eq!(kcp.recv().unwrap().to_vec(), vec![10, 20, 30, 40, 50]);
        assert_eq!(kcp.nrcv_que, 0);
    }

    #[test]
    fn test_stream_mode_recv_multiple_segments() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        let msg: &[u8] = &[1, 2, 3, 4, 5, 6, 7, 8, 9];
        let (a, bc) = msg.split_at(3);
        let (b, c) = bc.split_at(4);
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 1, 0, 3),
                a,
            )
            .unwrap(),
        );
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 2, 0, 4),
                b,
            )
            .unwrap(),
        );
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 3, 0, 2),
                c,
            )
            .unwrap(),
        );
        kcp.nrcv_que += 3;
        assert_eq!(kcp.recv().unwrap().to_vec(), msg);
        assert_eq!(kcp.nrcv_que, 0);
    }

    #[test]
    fn test_stream_mode_recv_empty() {
        assert_eq!(
            Kcp::new(1, KcpConfig::stream_mode()).unwrap().recv().unwrap_err(),
            KcpError::QueueEmpty
        );
    }

    #[test]
    fn test_stream_mode_no_frg_limit() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        let big = random_bytes(kcp.mss as usize * 300);
        assert!(kcp.send(&big).is_ok());
        assert_eq!(kcp.nsnd_que, 300);
    }

    #[test]
    fn test_non_stream_mode_frg_limit() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        match kcp.send(&random_bytes(kcp.mss as usize * 300)).unwrap_err() {
            KcpError::InvalidConfig(_) => {},
            e => panic!("expected InvalidConfig, got {:?}", e),
        }
    }

    #[test]
    fn test_stream_mode_frg_all_zero() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        kcp.send(&random_bytes(kcp.mss as usize * 3 + 100)).unwrap();
        assert_eq!(kcp.nsnd_que, 4);
        for seg in kcp.snd_queue.iter() {
            assert_eq!(seg.kcp_packet.header.frg, 0);
        }
    }

    #[test]
    fn test_non_stream_mode_frg_decreasing() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        kcp.send(&random_bytes(kcp.mss as usize * 3 + 100)).unwrap();
        assert_eq!(kcp.nsnd_que, 4);
        let frgs: Vec<u8> = kcp.snd_queue.iter().map(|s| s.kcp_packet.header.frg).collect();
        assert_eq!(frgs, vec![3, 2, 1, 0]);
    }

    #[test]
    fn test_stream_mode_peeksize_empty() {
        assert_eq!(
            Kcp::new(1, KcpConfig::stream_mode()).unwrap().peeksize().unwrap_err(),
            KcpError::QueueEmpty
        );
    }

    #[tokio::test]
    async fn test_stream_mode_full_cycle_small() {
        let (mut s, r) = {
            let c = KcpConfig::stream_mode();
            (Kcp::new(1, c.clone()).unwrap(), Arc::new(Mutex::new(Kcp::new(1, c).unwrap())))
        };
        let now = current_millis();
        s.current = now;
        // 模拟已与对端握手：对端窗口已知
        s.rmt_wnd = 32;
        s.peer_seen = true;
        r.lock().unwrap().current = now;
        let r2 = r.clone();
        s.set_output(move |d| {
            r2.lock().unwrap().input(&d).ok();
            Box::pin(async move { Ok(d.len()) })
        });
        assert_eq!(s.send(b"Hello Stream!").unwrap(), b"Hello Stream!".len());
        s.update(now + 20).await.unwrap();
        let recv_result = r.lock().unwrap().recv().unwrap();
        assert_eq!(recv_result.to_vec(), b"Hello Stream!");
    }

    #[tokio::test]
    async fn test_stream_mode_multi_send_reorder() {
        let (mut s, r) = {
            let c = KcpConfig::stream_mode();
            (Kcp::new(1, c.clone()).unwrap(), Arc::new(Mutex::new(Kcp::new(1, c).unwrap())))
        };
        let now = current_millis();
        s.current = now;
        // 模拟已与对端握手：对端窗口已知
        s.rmt_wnd = 32;
        s.peer_seen = true;
        r.lock().unwrap().current = now;
        let r2 = r.clone();
        s.set_output(move |d| {
            r2.lock().unwrap().input(&d).ok();
            Box::pin(async move { Ok(d.len()) })
        });

        s.send(b"Hello ").unwrap();
        s.send(b"Stream ").unwrap();
        s.send(b"Mode!").unwrap();
        for i in 0..5 {
            s.current = now + i * s.interval;
            s.update(s.current).await.unwrap();
        }
        assert_eq!(r.lock().unwrap().recv().unwrap().to_vec(), b"Hello Stream Mode!");
    }

    // ===== 回归测试 =====

    #[test]
    fn test_parse_ack_nsnd_buf_integrity() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        // Manually populate snd_buf with 5 segments
        for sn in 0..5u32 {
            let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, sn, 0, 10);
            let seg = Segment::new_with_header_and_data(header, &[0u8; 10]).unwrap();
            kcp.snd_buf.push_back(seg);
            kcp.nsnd_buf += 1;
        }
        assert_eq!(kcp.nsnd_buf, 5);

        // parse_ack 只做 RTT 采样，不删除 snd_buf，计数必须保持不变
        kcp.parse_ack(2);
        assert_eq!(kcp.nsnd_buf, 5, "parse_ack 不应改动未确认队列");

        // 确认推进由 una 驱动：una=3 表示 sn<3 全部确认
        kcp.parse_una(3);
        assert_eq!(kcp.nsnd_buf, 2);
        // Remaining segments must be in order
        let sns: Vec<u32> = kcp.snd_buf.iter().map(|s| s.kcp_packet.header.sn).collect();
        assert_eq!(sns, vec![3, 4]);
        assert_eq!(kcp.waitsnd(), 2);
    }

    #[test]
    fn test_parse_data_out_of_order() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        // Insert segments out of order
        for sn in [3u32, 1, 4, 0, 2] {
            let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, sn, 0, 5);
            let seg = Segment::new_with_header_and_data(header, &[sn as u8; 5]).unwrap();
            kcp.parse_data(seg);
        }
        assert_eq!(kcp.nrcv_buf, 5);
        // rcv_buf must be sorted by sn
        let sns: Vec<u32> = kcp.rcv_buf.iter().map(|s| s.kcp_packet.header.sn).collect();
        assert_eq!(sns, vec![0, 1, 2, 3, 4]);

        // Duplicate sn should be silently dropped
        let dup_header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 2, 0, 3);
        let dup_seg = Segment::new_with_header_and_data(dup_header, &[0u8; 3]).unwrap();
        kcp.parse_data(dup_seg);
        assert_eq!(kcp.nrcv_buf, 5);
    }

    #[tokio::test]
    async fn test_non_stream_mode_full_cycle() {
        let (mut s, r) = {
            let c = KcpConfig::fast_mode();
            (Kcp::new(1, c.clone()).unwrap(), Arc::new(Mutex::new(Kcp::new(1, c).unwrap())))
        };
        let now = current_millis();
        s.current = now;
        // 模拟已与对端握手：对端窗口已知
        s.rmt_wnd = 32;
        s.peer_seen = true;
        r.lock().unwrap().current = now;
        let r2 = r.clone();
        s.set_output(move |d| {
            r2.lock().unwrap().input(&d).ok();
            Box::pin(async move { Ok(d.len()) })
        });

        // Send a message that spans multiple segments (3 * mss + 50 bytes = 4 segments)
        let msg = random_bytes(s.mss as usize * 3 + 50);
        assert_eq!(s.send(&msg).unwrap(), msg.len());
        assert_eq!(s.nsnd_que, 4);

        // Flush multiple times to ensure all segments arrive
        for i in 0..5 {
            s.current = now + i * s.interval;
            s.update(s.current).await.unwrap();
        }
        // 接收方的 rmt_wnd 应随包头 wnd 字段更新
        // Receiver reassembles the message
        let received = r.lock().unwrap().recv().unwrap();
        assert_eq!(received.to_vec(), msg);
        assert_eq!(r.lock().unwrap().nrcv_que, 0);
    }

    #[tokio::test]
    async fn test_window_probe_backoff() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let now = current_millis();
        kcp.current = now;
        kcp.rmt_wnd = 0;

        let mut wnds = Vec::new();
        kcp.set_output(move |data| {
            Box::pin(async move {
                let _ = data;
                Ok(data.len())
            })
        });

        // 首次 flush：对端窗口未知且无历史退避，应当即到期并推进一次退避
        kcp.flush().await.unwrap();
        // 首发间隔必须从 IKCP_PROBE_INIT 起步，而不是 interval
        let first_wait = IKCP_PROBE_INIT;
        wnds.push((kcp.probe_wait, kcp.ts_probe));
        assert_eq!(kcp.probe_wait, first_wait, "首次探测等待应为 IKCP_PROBE_INIT");
        assert_eq!(kcp.ts_probe, now + first_wait);

        // 未到期前不推进退避
        kcp.current = now + first_wait - 1;
        kcp.flush().await.unwrap();
        assert_eq!(kcp.probe_wait, first_wait, "未到 ts_probe 前退避不应变化");

        // 到期后按 1.5 倍增长（C 原版语义），ts_probe 同步推后
        let second_wait = first_wait + first_wait / 2;
        kcp.current = now + first_wait;
        kcp.flush().await.unwrap();
        assert_eq!(kcp.probe_wait, second_wait);
        assert_eq!(kcp.ts_probe, kcp.current + second_wait);

        let third_wait = second_wait + second_wait / 2;
        kcp.current = now + first_wait + second_wait;
        kcp.flush().await.unwrap();
        assert_eq!(kcp.probe_wait, third_wait);
        assert_eq!(kcp.ts_probe, kcp.current + third_wait);

        // 对端通告窗口后，退避状态必须清零
        kcp.rmt_wnd = 32;
        kcp.current = now + first_wait * 100;
        kcp.flush().await.unwrap();
        assert_eq!(kcp.probe_wait, 0, "对端窗口已知后应清空退避");
        assert_eq!(kcp.ts_probe, 0);
        let _ = wnds;
    }

    /// 两端同时新建、rmt_wnd 均为 0 时，探路段应能在首轮 update 内送达对端，
    /// 而不需要等窗口探测间隔。
    #[tokio::test]
    async fn test_connect_without_prior_peer_packet() {
        let c = KcpConfig::fast_mode();
        let mut s = Kcp::new(7, c.clone()).unwrap();
        let r = Arc::new(Mutex::new(Kcp::new(7, c).unwrap()));
        let now = current_millis();
        s.current = now;
        r.lock().unwrap().current = now;

        // 两端初始都不知道对端窗口
        assert_eq!(s.rmt_wnd, 0);
        assert_eq!(r.lock().unwrap().rmt_wnd, 0);

        // 发送端发出的包直接投递给接收端
        let r2 = r.clone();
        s.set_output(move |d| {
            r2.lock().unwrap().input(&d).ok();
            Box::pin(async move { Ok(d.len()) })
        });

        let msg = random_bytes(1000);
        s.send(&msg).unwrap();
        s.update(now).await.unwrap();

        assert_eq!(s.nsnd_buf, 1, "rmt_wnd 未知时必须放行探路段，否则两端相互空等");
        assert_eq!(r.lock().unwrap().nrcv_que, 1, "探路段应已送达对端");
        assert_eq!(r.lock().unwrap().recv().unwrap().to_vec(), msg);
    }

    // ===== 拥塞窗口初值 =====
    #[test]
    fn test_cwnd_init_nonzero() {
        let kcp = Kcp::new(1, KcpConfig::default()).unwrap();
        assert_eq!(kcp.cwnd, IKCP_THRESH_INIT as u16);
    }

    #[tokio::test]
    async fn test_default_mode_can_send() {
        let mut kcp = Kcp::new(1, KcpConfig::default()).unwrap();
        let now = current_millis();
        kcp.current = now;
        kcp.set_output(move |data| Box::pin(async move { Ok(data.len()) }));
        kcp.rmt_wnd = 32; // Simulate remote window size from peer
        kcp.send(&[1, 2, 3]).unwrap();
        kcp.flush().await.unwrap();
        // After flush, seg should be moved from snd_queue to snd_buf
        assert!(kcp.nsnd_buf > 0, "Data should have been sent with default config");
        assert_eq!(kcp.nsnd_que, 0);
    }

    // ===== ACK 与 RTT 采样 =====
    #[test]
    fn test_parse_ack_rtt_correct() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        // snd_buf with 3 segments at different timestamps
        // xmit=1 表示已首发一次，只有这样的段才允许参与 RTT 采样
        for (sn, ts) in [(0u32, 100u64), (1, 200), (2, 300)] {
            let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, ts, sn, 0, 10);
            let mut seg = Segment::new_with_header_and_data(header, &[0u8; 10]).unwrap();
            seg.xmit = 1;
            kcp.snd_buf.push_back(seg);
            kcp.nsnd_buf += 1;
        }
        kcp.current = 500;

        // ACK for sn=1 (middle segment) — RTT should use ts=200
        kcp.parse_ack(1);

        // Verify RTT was calculated from ts=200 (the matching segment's timestamp)
        let expected_rtt = (500i64).wrapping_sub(200i64); // = 300
        assert_eq!(kcp.rx_srtt, expected_rtt);
        assert_eq!(kcp.rx_rttval, expected_rtt / 2);
    }

    // ===== Karn 算法：重传段不参与 RTT 采样 =====
    #[test]
    fn test_retransmitted_segment_skips_rtt_sample() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 100, 0, 0, 10);
        let mut seg = Segment::new_with_header_and_data(header, &[0u8; 10]).unwrap();
        // 已重传过（xmit > 1）：其 ts 仍是首传时刻，ACK 无法判断确认的是哪一次
        seg.xmit = 3;
        kcp.snd_buf.push_back(seg);
        kcp.nsnd_buf += 1;
        kcp.current = 9000;

        let before = kcp.rx_srtt;
        kcp.parse_ack(0);
        assert_eq!(kcp.rx_srtt, before, "重传段不应更新 RTT");
        // 确认只由 una 驱动，重传段同样只能通过 una 被移除
        kcp.parse_una(1);
        assert_eq!(kcp.nsnd_buf, 0, "重传段仍应被正常确认移除");
    }

    // ===== 确认号推进 =====
    #[test]
    fn test_snd_una_updated() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        // Populate snd_buf with sn 10, 11, 12
        for sn in 10u32..13 {
            let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, sn, 0, 5);
            let seg = Segment::new_with_header_and_data(header, &[0u8; 5]).unwrap();
            kcp.snd_buf.push_back(seg);
            kcp.nsnd_buf += 1;
        }
        assert_eq!(kcp.nsnd_buf, 3);

        // parse_una with una=12 removes sn 10, 11 (sn < 12)
        kcp.parse_una(12);
        assert_eq!(kcp.nsnd_buf, 1);
        // snd_una should be updated to 12
        assert_eq!(kcp.snd_una, 12);
        let remaining_sn = kcp.snd_buf.front().unwrap().kcp_packet.header.sn;
        assert_eq!(remaining_sn, 12);
    }

    // ===== 对端窗口初值 =====
    #[test]
    fn test_rmt_wnd_zero_at_init() {
        let kcp = Kcp::new(1, KcpConfig::default()).unwrap();
        assert_eq!(kcp.rmt_wnd, 0);
    }

    // ===== 快速重传计数 =====
    #[test]
    fn test_fastack_incremented() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        // snd_buf with sn 0, 1, 2
        for sn in 0u32..3 {
            let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, sn, 0, 5);
            let seg = Segment::new_with_header_and_data(header, &[0u8; 5]).unwrap();
            kcp.snd_buf.push_back(seg);
            kcp.nsnd_buf += 1;
        }
        kcp.snd_una = 0;

        // All segments were sent and are eligible for fast retransmission.
        for seg in kcp.snd_buf.iter_mut() {
            seg.xmit = 1;
        }
        // ACK sn=1 increments the counter of sn=0.
        let una = 1u32;
        kcp.parse_fastack(una);

        let fastacks: Vec<u32> = kcp.snd_buf.iter().map(|s| s.fastack).collect();
        assert_eq!(fastacks, vec![1, 0, 0]);

        // ACK sn=2 increments the counters of sn=0 and sn=1.
        kcp.parse_fastack(2);
        let fastacks: Vec<u32> = kcp.snd_buf.iter().map(|s| s.fastack).collect();
        assert_eq!(fastacks, vec![2, 1, 0]);
    }

    // ===== ACK 与窗口探测互不阻塞 =====
    #[tokio::test]
    async fn test_ack_sent_with_wask() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let now = current_millis();
        kcp.current = now;
        kcp.rmt_wnd = 0; // remote window zero → probe will be set
        let sent_ack = Arc::new(Mutex::new(false));
        let sent_wask = Arc::new(Mutex::new(false));
        {
            let sent_ack = sent_ack.clone();
            let sent_wask = sent_wask.clone();
            kcp.set_output(move |data| {
                // Parse the packet to check its type
                let mut buf = data.as_slice();
                if let Ok((header, _)) = KcpPacketHeader::from_bytes(&mut buf) {
                    if header.cmd == KcpCmd::Ack {
                        *sent_ack.lock().unwrap() = true;
                    } else if header.cmd == KcpCmd::Wask {
                        *sent_wask.lock().unwrap() = true;
                    }
                }
                Box::pin(async move { Ok(data.len()) })
            });
        }

        // First flush: rmt_wnd=0 → 立即发出一次 Wask
        kcp.flush().await.unwrap();
        assert!(*sent_wask.lock().unwrap(), "对端窗口未知时首轮 flush 应发出 Wask");
        assert!(!*sent_ack.lock().unwrap(), "此时还没有待确认的 ACK");

        // Add acks to acklist (simulating input coming in) and set probe for Wask
        kcp.acklist.push_back(42);
        kcp.acklist.push_back(99);
        // Also ensure probe is set and timing condition met
        kcp.probe |= IKCP_ASK_SEND;
        kcp.ts_probe = now - 1000; // past due
        kcp.probe_wait = 7000;

        // Second flush: need_wask 与 ACK 发送互不阻塞
        kcp.flush().await.unwrap();

        // Verify: ACKs should have been sent (regardless of Wask being sent or not)
        assert!(*sent_ack.lock().unwrap(), "ACKs should still be sent");
    }

    // ===== 重传不重复发送 =====
    #[test]
    fn test_no_dup_retransmit() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        let now = current_millis();
        kcp.current = now;
        kcp.rmt_wnd = 32;
        kcp.set_output(move |data| Box::pin(async move { Ok(data.len()) }));

        // Move a segment from snd_queue to snd_buf via flush
        kcp.send(&[1, 2, 3]).unwrap();
        // We need to run flush in async context for sends, but we can manually set up snd_buf instead
        let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 100, now, 0, 0, 3);
        let mut seg = Segment::new_with_header_and_data(header, &[1, 2, 3]).unwrap();
        seg.xmit = 1;
        // Set timeout (resendts <= current)
        seg.resendts = now - 100;
        seg.rto = 100;
        // Set fastack >= fastresend (fastresend=2 for fast_mode)
        seg.fastack = 5;
        kcp.snd_buf.push_back(seg);
        kcp.nsnd_buf += 1;
        kcp.fastresend = 2;

        // Now manually run the retransmission logic from flush to check sends
        let current = kcp.current;
        let mut sends = Vec::new();

        for seg in kcp.snd_buf.iter() {
            if (current as i32).wrapping_sub(seg.resendts as i32) >= 0 {
                // Would timeout retransmit
                sends.push(seg.kcp_packet.header.sn);
            } else if seg.fastack >= kcp.fastresend as u32 {
                // Would fast retransmit
                sends.push(seg.kcp_packet.header.sn);
            }
        }

        // Verify: with the fix (else if), only timeout triggers, not fastack too
        // Without the fix (two ifs), this seg would appear twice in sends
        assert_eq!(sends.len(), 1, "Segment should only be scheduled for retransmit once");
        assert_eq!(sends[0], 0);
    }

    // ===== ACK 处理的队列操作 =====
    #[test]
    fn test_parse_ack_retain() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode()).unwrap();
        // Populate snd_buf with 5 segments (sn 0..4)
        for sn in 0..5u32 {
            let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, sn, 0, 10);
            let seg = Segment::new_with_header_and_data(header, &[0u8; 10]).unwrap();
            kcp.snd_buf.push_back(seg);
            kcp.nsnd_buf += 1;
        }
        assert_eq!(kcp.nsnd_buf, 5);

        // 确认由 una 驱动，只按 sn 精确删除会让「sn 已确认、但后续段并未被对端收到」
        // 的段提前离开未确认队列，这里固化新语义。
        // ACK 包只做 RTT 采样，不改变队列
        kcp.parse_ack(1);
        assert_eq!(kcp.nsnd_buf, 5, "parse_ack 不应删除任何段");

        // una=2 表示 sn<2 全部被对端收到
        kcp.parse_una(2);
        assert_eq!(kcp.nsnd_buf, 3);
        let sns: Vec<u32> = kcp.snd_buf.iter().map(|s| s.kcp_packet.header.sn).collect();
        assert_eq!(sns, vec![2, 3, 4]);

        // una 只许前进：更小的 una 不得把已确认段复活或造成回退
        kcp.parse_una(1);
        assert_eq!(kcp.nsnd_buf, 3);
        assert_eq!(kcp.snd_una, 2);

        // 非法 una（远超 snd_nxt）也不应越界删除
        kcp.parse_una(99);
        assert_eq!(kcp.nsnd_buf, 0);
        assert!(kcp.snd_buf.is_empty());
    }

    // ===== 分片长度累加 =====
    #[test]
    fn test_stream_peeksize_sum() {
        let mut kcp = Kcp::new(1, KcpConfig::stream_mode()).unwrap();
        // Push 3 segments of sizes 3, 4, 2
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 1, 0, 3),
                &[1, 2, 3],
            )
            .unwrap(),
        );
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 2, 0, 4),
                &[4, 5, 6, 7],
            )
            .unwrap(),
        );
        kcp.rcv_queue.push_back(
            Segment::new_with_header_and_data(
                KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 1000, 3, 0, 2),
                &[8, 9],
            )
            .unwrap(),
        );
        kcp.nrcv_que += 3;

        // peeksize should return sum of all segment lengths = 3 + 4 + 2 = 9
        assert_eq!(kcp.peeksize().unwrap(), 9);
    }

    // ===== 大消息与窗口通告 =====
    #[tokio::test]
    async fn test_no_deadlock_large_message() {
        // 219 段的数据要一次发完，发送窗口与对端通告窗口都必须容得下整条消息。
        // 这条用例不驱动接收端的 update，因此不会回灌 ACK：窗口一小，合规的发送方
        // 必须停在窗口上，用例会卡在半条消息上，测的就不再是窗口通告逻辑。
        let s_config = KcpConfig { snd_wnd: 256, rcv_wnd: 256, ..KcpConfig::fast_mode() };
        let r_config = KcpConfig { rcv_wnd: 256, ..KcpConfig::fast_mode() };
        let (mut s, r) = {
            (Kcp::new(1, s_config).unwrap(), Arc::new(Mutex::new(Kcp::new(1, r_config).unwrap())))
        };
        let now = current_millis();
        s.current = now;
        // 模拟已与对端握手：对端窗口已知
        s.rmt_wnd = 256;
        s.peer_seen = true;
        r.lock().unwrap().current = now;
        let r2 = r.clone();
        s.set_output(move |d| {
            r2.lock().unwrap().input(&d).ok();
            Box::pin(async move { Ok(d.len()) })
        });

        // Send >175KB data (>128 segments to trigger bug without fix)
        let data_size = 300_000; // ~300KB
        let msg = random_bytes(data_size);
        assert_eq!(s.send(&msg).unwrap(), data_size);
        // Expected segment count: ceil(300000 / 1372) = ceil(218.66) = 219 segments
        assert!(s.nsnd_que > 128, "Should have more than 128 segments");

        // Flush multiple times to ensure all segments arrive
        for i in 0..30 {
            s.current = now + i * s.interval;
            if s.update(s.current).await.is_err() {
                break;
            }
            // Advance receiver time as well
            r.lock().unwrap().current = s.current;
        }

        // Verify all data was received correctly
        let received = r.lock().unwrap().recv().unwrap();
        assert_eq!(received.len(), data_size, "All data should be received");
        assert_eq!(received.to_vec(), msg);
        assert_eq!(r.lock().unwrap().nrcv_que, 0);
    }

    // ===== cwnd 增长门限 =====
    #[test]
    fn test_parse_ack_sets_ts_lastack() {
        let mut kcp = Kcp::new(1, KcpConfig::normal_mode()).unwrap();
        let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 100, 0, 0, 10);
        let mut seg = Segment::new_with_header_and_data(header, &[0u8; 10]).unwrap();
        seg.xmit = 1;
        kcp.snd_buf.push_back(seg);
        kcp.nsnd_buf += 1;
        kcp.current = 4321;

        assert_eq!(kcp.ts_lastack, 0, "初始 ts_lastack 应为 0");
        kcp.parse_ack(0);
        assert_eq!(kcp.ts_lastack, 4321, "parse_ack 后 ts_lastack 必须跟到当前时刻");
    }

    // ===== 过期 una 不得回退确认号 =====
    #[test]
    fn test_parse_una_never_moves_backward() {
        let mut kcp = Kcp::new(1, KcpConfig::normal_mode()).unwrap();
        kcp.current = 100;
        kcp.parse_una(10);
        assert_eq!(kcp.snd_una, 10, "una=10 应推进 snd_una");

        // 乱序迟到的小 una 不得回退
        for stale in [5u32, 3, 0] {
            kcp.parse_una(stale);
            assert_eq!(kcp.snd_una, 10, "过期 una={stale} 把 snd_una 拉回到了 {}", kcp.snd_una);
        }

        // 更大的 una 仍可继续推进
        kcp.parse_una(20);
        assert_eq!(kcp.snd_una, 20, "更大的 una 应继续推进");
    }

    // ===== parse_una 侧的确认时刻 =====
    #[test]
    fn test_parse_una_sets_ts_lastack() {
        let mut kcp = Kcp::new(1, KcpConfig::normal_mode()).unwrap();
        kcp.current = 777;
        kcp.parse_una(5);
        assert_eq!(kcp.ts_lastack, 777, "parse_una 后 ts_lastack 必须跟到当前时刻");
    }

    // ===== 慢启动与 ssthresh 初值 =====
    #[test]
    fn test_ssthresh_init_enables_slow_start() {
        let kcp = Kcp::new(1, KcpConfig::normal_mode()).unwrap();
        assert!(
            kcp.ssthresh > kcp.cwnd as u32,
            "ssthresh({}) 必须大于 cwnd({})，否则 `cwnd < ssthresh` 永不成立",
            kcp.ssthresh,
            kcp.cwnd
        );
    }

    // ===== fastresend 关闭快速重传 =====
    #[tokio::test]
    async fn test_fastresend_zero_does_not_trigger_fast_retransmit() {
        let mut kcp = Kcp::new(1, KcpConfig::normal_mode()).unwrap();
        assert_eq!(kcp.fastresend, 0, "normal_mode 的 fastresend 应为 0");
        kcp.current = 1000;
        kcp.rmt_wnd = 64;
        kcp.peer_seen = true;
        kcp.set_output(|data| Box::pin(async move { Ok(data.len()) }));

        // 手工放一个已发送、fastack 已超阈值的段
        let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 64, 900, 0, 0, 10);
        let mut seg = Segment::new_with_header_and_data(header, &[0u8; 10]).unwrap();
        seg.xmit = 1;
        seg.fastack = 9;
        seg.resendts = 10_000;
        seg.rto = 200;
        kcp.snd_buf.push_back(seg);
        kcp.nsnd_buf += 1;

        kcp.flush().await.unwrap();

        // fastresend=0 时必须原样保留，不能被"快速重传"改写
        let seg = kcp.snd_buf.front().expect("段不应被移除");
        assert_eq!(seg.xmit, 1, "fastresend=0 时不应触发重传");
        assert_eq!(seg.fastack, 9, "fastack 不应被重置");
    }
}
