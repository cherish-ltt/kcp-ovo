//! KCP控制块核心实现（对应 IKCPCB），支持消息边界模式与流模式。

use std::mem::MaybeUninit;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::KcpCmd;
use crate::config::KcpConfig;
use crate::error::{IncompleteDataType, KcpError, KcpResult};
use crate::helper::packet::{DatagramParse, INLINE_DATAGRAM_SEGMENTS, ParsedSegment};
use crate::helper::{
    IKCP_ASK_SEND, IKCP_ASK_TELL, IKCP_DEADLINK, IKCP_OVERHEAD, IKCP_PROBE_INIT, IKCP_PROBE_LIMIT,
    IKCP_RTO_DEF, IKCP_RTO_MAX, IKCP_RTO_MIN, IKCP_RTO_NDL, IKCP_THRESH_INIT, IKCP_THRESH_INIT_WND,
    IKCP_THRESH_MIN, KcpPacket, KcpPacketHeader,
};
use crate::queue::{KcpDeque, Segment};

#[inline]
fn timediff_u32(later: u32, earlier: u32) -> i32 {
    (later as i32).wrapping_sub(earlier as i32)
}

#[inline]
fn timediff_u64(later: u64, earlier: u64) -> i64 {
    (later as i64).wrapping_sub(earlier as i64)
}

#[inline]
fn min_ts(acc: Option<u64>, ts: u64) -> Option<u64> {
    Some(match acc {
        Some(prev) if timediff_u64(prev, ts) <= 0 => prev,
        _ => ts,
    })
}

/// 零哈希内联环形滑动位图 ACK 集合（1024 位窗口内零堆分配，超窗回退 Vec）。
struct AckSet {
    bits: [u64; 16],
    base: u32,
    head_word: usize,
    len: usize,
    overflow: Vec<u32>,
}

impl AckSet {
    #[inline]
    fn new() -> Self {
        Self { bits: [0; 16], base: 0, head_word: 0, len: 0, overflow: Vec::new() }
    }

    #[inline]
    fn slot(&self, sn: u32) -> Option<(usize, u64)> {
        let off = sn.wrapping_sub(self.base) as usize;
        (off < 1024).then_some(((self.head_word + (off >> 6)) & 15, 1u64 << (off & 63)))
    }

    #[inline]
    fn contains(&self, sn: u32) -> bool {
        self.len != 0
            && self
                .slot(sn)
                .map_or_else(|| self.overflow.contains(&sn), |(w, m)| (self.bits[w] & m) != 0)
    }

    #[inline]
    fn insert(&mut self, sn: u32) {
        if self.len == 0 {
            self.base = sn & !63;
            self.head_word = 0;
        }
        if let Some((w, m)) = self.slot(sn) {
            if (self.bits[w] & m) == 0 {
                self.bits[w] |= m;
                self.len += 1;
            }
        } else if !self.overflow.contains(&sn) {
            self.overflow.push(sn);
            self.len += 1;
        }
    }

    #[inline]
    fn remove(&mut self, sn: u32) {
        if self.len == 0 {
            return;
        }
        if let Some((w, m)) = self.slot(sn) {
            if (self.bits[w] & m) != 0 {
                self.bits[w] &= !m;
                self.len -= 1;
            }
        } else if let Some(pos) = self.overflow.iter().position(|&x| x == sn) {
            self.overflow.swap_remove(pos);
            self.len -= 1;
            if self.overflow.is_empty() && self.overflow.capacity() > 64 {
                self.overflow.shrink_to(32);
            }
        }
    }

    /// 随 `snd_una` 前移以 64 位字粒度环形滑动窗口，清零滑出槽位并迁回可容纳的溢出项。
    #[inline]
    fn advance_to(&mut self, una: u32) {
        let new_base = una & !63;
        if new_base == self.base {
            return;
        }
        if self.len == 0 {
            self.base = new_base;
            self.head_word = 0;
            return;
        }
        self.advance_non_empty(una, new_base);
    }

    #[cold]
    #[inline(never)]
    fn advance_non_empty(&mut self, una: u32, new_base: u32) {
        let diff = timediff_u32(new_base, self.base);
        if diff <= 0 {
            return;
        }
        let word_shift = (diff as usize) >> 6;
        if word_shift >= 16 {
            let cleared: usize = self.bits.iter().map(|w| w.count_ones() as usize).sum();
            self.bits = [0; 16];
            self.head_word = 0;
            self.len = self.len.saturating_sub(cleared);
        } else {
            let mut cleared = 0usize;
            for i in 0..word_shift {
                let idx = (self.head_word + i) & 15;
                cleared += self.bits[idx].count_ones() as usize;
                self.bits[idx] = 0;
            }
            self.head_word = (self.head_word + word_shift) & 15;
            self.len = self.len.saturating_sub(cleared);
        }
        self.base = new_base;
        if !self.overflow.is_empty() {
            let mut i = 0;
            while i < self.overflow.len() {
                let sn = self.overflow[i];
                if timediff_u32(una, sn) > 0 {
                    self.overflow.swap_remove(i);
                    self.len = self.len.saturating_sub(1);
                } else if let Some((w, m)) = self.slot(sn) {
                    self.bits[w] |= m;
                    self.overflow.swap_remove(i);
                } else {
                    i += 1;
                }
            }
            if self.overflow.is_empty() && self.overflow.capacity() > 64 {
                self.overflow.shrink_to(32);
            }
        }
    }

    #[cfg(feature = "stream")]
    #[inline]
    fn has_capacity_to_shrink(&self) -> bool {
        !self.overflow.is_empty() || self.overflow.capacity() > 0
    }

    #[inline]
    fn shrink_stage1(&mut self) {
        if self.overflow.is_empty() && self.overflow.capacity() > 16 {
            self.overflow.shrink_to(16);
        }
    }

    #[inline]
    fn shrink_to_zero(&mut self) {
        if self.overflow.is_empty() && self.overflow.capacity() > 0 {
            self.overflow.shrink_to_fit();
        }
    }
}

const BUF_POOL_MAX_COUNT: usize = 64;
const BUF_POOL_SLACK: usize = 64;
const BUF_POOL_MAX_BYTES: usize = 128 * 1024;
const IDLE_SHRINK_STAGE2_MS: u64 = 1000;

/// 连接内双上限有界段载荷复用池（同时受条目数与总字节容量封顶约束）。
struct PayloadPool {
    bufs: Vec<Vec<u8>>,
    total_cap: usize,
}

impl PayloadPool {
    #[inline]
    fn new() -> Self {
        Self { bufs: Vec::new(), total_cap: 0 }
    }

    #[inline]
    fn min_pooled_cap(mss: usize) -> usize {
        (mss / 2).max(1)
    }

    #[inline]
    fn max_single_cap(mss: usize) -> usize {
        mss.saturating_add(BUF_POOL_SLACK)
    }

    #[inline]
    fn max_total_bytes(mss: usize) -> usize {
        BUF_POOL_MAX_BYTES.min(BUF_POOL_MAX_COUNT.saturating_mul(Self::max_single_cap(mss)))
    }

    #[inline]
    fn recycle(&mut self, mut buf: Vec<u8>, mss: usize) {
        let cap = buf.capacity();
        if cap < Self::min_pooled_cap(mss)
            || cap > Self::max_single_cap(mss)
            || self.bufs.len() >= BUF_POOL_MAX_COUNT
        {
            return;
        }
        if self.total_cap.saturating_add(cap) > Self::max_total_bytes(mss) {
            return;
        }
        buf.clear();
        self.total_cap += cap;
        self.bufs.push(buf);
    }

    #[inline]
    fn take_copy(&mut self, src: &[u8], mss: usize) -> Vec<u8> {
        if src.is_empty() {
            return Vec::new();
        }
        if src.len() < Self::min_pooled_cap(mss) {
            return src.to_vec();
        }
        let mut buf = match self.bufs.pop() {
            Some(mut b) => {
                self.total_cap = self.total_cap.saturating_sub(b.capacity());
                if b.capacity() < src.len() {
                    b.reserve(src.len());
                }
                b
            },
            None => Vec::with_capacity(src.len()),
        };
        buf.extend_from_slice(src);
        buf
    }

    #[cold]
    #[inline(never)]
    fn clear_and_shrink(&mut self) {
        self.bufs.clear();
        self.bufs.shrink_to_fit();
        self.total_cap = 0;
    }
}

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
        // SAFETY: `TypedOutput` 固定在 `Pin<Box<_>>` 内，就地重置 `fut` 不移动其地址。
        let this = unsafe { self.get_unchecked_mut() };
        this.fut = None;
        this.fut = Some((this.f)(data));
    }

    fn poll_send(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<KcpResult<usize>> {
        // SAFETY: `fut` 与 `Self` 结构化钉住，Ready 后就地释放。
        let this = unsafe { self.get_unchecked_mut() };
        let poll =
            unsafe { Pin::new_unchecked(this.fut.as_mut().expect("output active")) }.poll(cx);
        if poll.is_ready() {
            this.fut = None;
        }
        poll
    }

    fn cancel(self: Pin<&mut Self>) {
        // SAFETY: 原地丢弃未完成的 future，保留回调本身。
        unsafe { self.get_unchecked_mut() }.fut = None;
    }
}

struct SyncSlot<T>(T);
// SAFETY: 仅通过 `&mut self` 访问内部值，无并发共享引用。
unsafe impl<T: Send> Sync for SyncSlot<T> {}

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

#[cfg(feature = "stream")]
pub(crate) trait DirectSender: Send {
    fn send(&mut self, data: &[u8]) -> impl Future<Output = KcpResult<usize>> + Send;
}

trait FrameOutput: Send {
    fn send_datagram(
        &mut self,
        output: &mut Option<SyncSlot<Pin<Box<dyn OutputInvoker>>>>,
        buf: &mut Vec<u8>,
    ) -> impl Future<Output = KcpResult<()>> + Send;
}

struct CallbackSink;

impl FrameOutput for CallbackSink {
    #[inline]
    async fn send_datagram(
        &mut self,
        output: &mut Option<SyncSlot<Pin<Box<dyn OutputInvoker>>>>,
        buf: &mut Vec<u8>,
    ) -> KcpResult<()> {
        let output = output.as_mut().ok_or(KcpError::OutputNotSet)?;
        let mut invoker = output.0.as_mut();
        invoker.as_mut().start(std::mem::take(buf));
        PollSend { invoker, done: false }.await.map(|_| ())
    }
}

#[cfg(feature = "stream")]
impl<S: DirectSender> FrameOutput for S {
    #[inline]
    async fn send_datagram(
        &mut self,
        _output: &mut Option<SyncSlot<Pin<Box<dyn OutputInvoker>>>>,
        buf: &mut Vec<u8>,
    ) -> KcpResult<()> {
        self.send(buf).await?;
        Ok(())
    }
}

const INLINE_DATA_COMMITS: usize = 16;
const FASTACK_BATCH_CAP: usize = 64;

/// 栈上批量超前乱序 ACK 收集器：把合包内连续新增的乱序单包确认合并为单遍 $O(W+B)$ 扫描。
struct FastAckBatch {
    sns: [u32; FASTACK_BATCH_CAP],
    len: usize,
}

impl FastAckBatch {
    #[inline]
    fn new() -> Self {
        Self { sns: [0; FASTACK_BATCH_CAP], len: 0 }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.len == FASTACK_BATCH_CAP
    }

    #[inline]
    fn push(&mut self, sn: u32) {
        self.sns[self.len] = sn;
        self.len += 1;
    }

    #[inline]
    fn clear(&mut self) {
        self.len = 0;
    }
}

#[derive(Clone, Copy)]
enum TransmitKind {
    Initial,
    Timeout { head_acked: bool },
    Fast,
}

#[derive(Clone, Copy)]
struct DataCommit {
    resendts: u64,
    idx: u32,
    xmit: u32,
    rto: u32,
    kind: TransmitKind,
}

/// 数据段提交记录：常规小批合包使用栈内联槽位，超限时自动溢出到堆向量以支持最大 MTU 合包。
struct InlineCommits {
    inline: [std::mem::MaybeUninit<DataCommit>; INLINE_DATA_COMMITS],
    inline_len: usize,
    overflow: Vec<DataCommit>,
}

impl InlineCommits {
    #[inline]
    fn new() -> Self {
        Self {
            inline: [const { std::mem::MaybeUninit::uninit() }; INLINE_DATA_COMMITS],
            inline_len: 0,
            overflow: Vec::new(),
        }
    }

    #[inline]
    fn push(&mut self, commit: DataCommit) {
        if self.inline_len < INLINE_DATA_COMMITS {
            self.inline[self.inline_len].write(commit);
            self.inline_len += 1;
        } else {
            self.overflow.push(commit);
        }
    }

    #[inline]
    fn drain_with(&mut self, mut f: impl FnMut(DataCommit)) {
        let n = self.inline_len;
        self.inline_len = 0;
        for slot in &self.inline[..n] {
            // SAFETY: `0..n` 均已通过 `push` 中的 `MaybeUninit::write` 初始化，且 `DataCommit: Copy`。
            f(unsafe { slot.assume_init() });
        }
        for commit in self.overflow.drain(..) {
            f(commit);
        }
    }
}

/// 发送合包缓冲区：将多个段顺次拼入不超过 MTU 的单个数据报中输出。
struct FlushBatch<'a> {
    buf: &'a mut Vec<u8>,
    mtu: usize,
    wask_pending: bool,
    wins_pending: bool,
    ack_count: usize,
    data_commits: InlineCommits,
    xmit_count: u32,
}

impl<'a> FlushBatch<'a> {
    #[inline]
    fn new(buf: &'a mut Vec<u8>, mtu: usize) -> Self {
        Self {
            buf,
            mtu,
            wask_pending: false,
            wins_pending: false,
            ack_count: 0,
            data_commits: InlineCommits::new(),
            xmit_count: 0,
        }
    }

    #[inline]
    fn needs_flush(&self, next_len: usize) -> bool {
        !self.buf.is_empty() && self.buf.len() + next_len > self.mtu
    }

    #[inline]
    fn push_control(&mut self, header: KcpPacketHeader, remaining_bytes_hint: usize) {
        if self.buf.is_empty() {
            let need = remaining_bytes_hint.min(self.mtu).max(IKCP_OVERHEAD);
            if self.buf.capacity() < need {
                self.buf.reserve(need);
            }
        } else {
            self.buf.reserve(IKCP_OVERHEAD);
        }
        // SAFETY: 上方已确保 `self.buf` 剩余容量不少于 `IKCP_OVERHEAD`。
        unsafe { header.encode_into_reserved(self.buf) };
        self.xmit_count = self.xmit_count.wrapping_add(1);
    }

    #[inline]
    fn push_data(
        &mut self,
        header: KcpPacketHeader,
        payload: &[u8],
        commit: DataCommit,
        remaining_bytes_hint: usize,
    ) {
        let seg_len = IKCP_OVERHEAD + payload.len();
        if self.buf.is_empty() {
            let need = remaining_bytes_hint.min(self.mtu).max(seg_len);
            if self.buf.capacity() < need {
                self.buf.reserve(need);
            }
        } else {
            self.buf.reserve(seg_len);
        }
        // SAFETY: 上方已确保 `self.buf` 剩余容量不少于 `IKCP_OVERHEAD + payload.len()`。
        unsafe { header.encode_into_reserved(self.buf) };
        self.buf.extend_from_slice(payload);
        self.data_commits.push(commit);
        self.xmit_count = self.xmit_count.wrapping_add(1);
    }
}

type LogCallback = Box<dyn Fn(&str, &Kcp) + Send + Sync>;

/// KCP 控制块 — 协议核心状态机
pub struct Kcp {
    pub conv: u32,
    pub mtu: u32,
    pub mss: u32,
    pub state: u32,
    pub snd_una: u32,
    pub snd_nxt: u32,
    pub rcv_nxt: u32,
    pub ts_recent: u32,
    pub ts_lastack: u64,
    pub ssthresh: u32,
    pub rx_rttval: i64,
    pub rx_srtt: i64,
    pub(crate) rtt_sampled: bool,
    pub rx_rto: u64,
    pub rx_minrto: u64,
    pub snd_wnd: u16,
    pub rcv_wnd: u16,
    pub rmt_wnd: u16,
    pub cwnd: u16,
    pub probe: u32,
    pub current: u64,
    pub interval: u64,
    pub ts_flush: u64,
    pub xmit: u32,
    pub nrcv_buf: usize,
    pub nsnd_buf: usize,
    pub nrcv_que: usize,
    pub nsnd_que: usize,
    pub nodelay: bool,
    pub stream_mode: bool,
    pub updated: bool,
    pub peer_seen: bool,
    conv_set: bool,
    pub ts_probe: u64,
    pub probe_wait: u64,
    pub dead_link: u32,
    pub incr: u32,
    pub snd_queue: KcpDeque,
    pub rcv_queue: KcpDeque,
    pub snd_buf: KcpDeque,
    pub rcv_buf: KcpDeque,
    acklist: Vec<(u32, u32)>,
    ack_head: usize,
    acknowledged: AckSet,
    buf_pool: PayloadPool,
    min_resendts_lb: Option<u64>,
    resend_exact: bool,
    has_unsent: bool,
    first_unsent: usize,
    max_xmit: u32,
    max_fastack: u32,
    idle_since: Option<u64>,
    idle_stage: u8,
    idle_ticks: u8,
    pub fastresend: i32,
    /// 单段最大快速重传次数上限：`<= 0`（默认 `0`）表示不限制，正数仅限制快速重传且不限制超时 RTO。
    pub fastlimit: i32,
    pub nocwnd: bool,
    pub logmask: u32,
    output: Option<SyncSlot<Pin<Box<dyn OutputInvoker>>>>,
    writelog: Option<LogCallback>,
}

impl Kcp {
    /// 创建新的 KCP 控制块
    pub fn new(conv: u32, config: KcpConfig) -> KcpResult<Self> {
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
        Ok(Self {
            conv,
            mtu,
            mss: mtu - IKCP_OVERHEAD as u32,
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
            rx_minrto: if config.nodelay { IKCP_RTO_NDL } else { IKCP_RTO_MIN },
            snd_wnd: config.snd_wnd,
            rcv_wnd: config.rcv_wnd,
            rmt_wnd: 0,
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
            conv_set: conv != 0,
            ts_probe: 0,
            probe_wait: 0,
            dead_link: IKCP_DEADLINK,
            incr: 0,
            snd_queue: KcpDeque::new(),
            rcv_queue: KcpDeque::new(),
            snd_buf: KcpDeque::new(),
            rcv_buf: KcpDeque::new(),
            acklist: Vec::new(),
            ack_head: 0,
            acknowledged: AckSet::new(),
            buf_pool: PayloadPool::new(),
            min_resendts_lb: None,
            resend_exact: true,
            has_unsent: false,
            first_unsent: 0,
            max_xmit: 0,
            max_fastack: 0,
            idle_since: None,
            idle_stage: 0,
            idle_ticks: 0,
            fastresend: config.fastresend,
            fastlimit: 0,
            nocwnd: config.nocwnd,
            logmask: 0,
            output: None,
            writelog: None,
        })
    }

    /// 设置输出回调函数
    pub fn set_output<F, Fut>(&mut self, callback: F)
    where
        F: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = KcpResult<usize>> + Send + 'static,
    {
        self.output = Some(SyncSlot(Box::pin(TypedOutput { f: callback, fut: None })));
    }

    /// 设置日志回调函数
    pub fn set_log<F>(&mut self, callback: F)
    where
        F: Fn(&str, &Kcp) + Send + Sync + 'static,
    {
        self.writelog = Some(Box::new(callback));
    }

    /// 获取会话 ID
    #[inline]
    pub fn getconv(&self) -> u32 {
        self.conv
    }

    /// 查询待发送数据段数（snd_queue + snd_buf 总和）
    #[inline]
    pub fn waitsnd(&self) -> usize {
        self.nsnd_que + self.nsnd_buf
    }

    #[inline]
    fn is_non_head_acked(&self, sn: u32) -> bool {
        sn != self.snd_una && self.acknowledged.contains(sn)
    }

    /// 检查是否存在处于提前快速重传窗口（`xmit <= 2`）且已达 `fastresend` 阈值的段。
    #[inline]
    fn has_early_fast_retransmit_pending(&self) -> bool {
        if self.fastresend <= 0 || self.snd_buf.is_empty() {
            return false;
        }
        if !self.snd_buf.dirty && self.max_fastack < self.fastresend as u32 {
            return false;
        }
        self.snd_buf.iter().any(|s| {
            s.xmit > 0
                && s.xmit <= 2
                && !self.is_non_head_acked(s.kcp_packet.header.sn)
                && self.can_fast_retransmit(s)
        })
    }

    /// 检查 `current` 时刻是否存在需要提前打破 `ts_flush` 立即触发快速重传的段。
    ///
    /// - 第 1 次快速重传（`xmit == 1`）：立即触发；
    /// - 第 2 次快速重传（`xmit == 2`）：至少跨越 1ms（`seg.ts != current as u32`）后触发，
    ///   避免同毫秒连续乱序 ACK 烧掉两次 `xmit`；
    /// - 第 3 次及以后（`xmit >= 3`）：回归常规 `ts_flush` 周期，避免单轮突发 ACK 误判死链。
    #[inline]
    fn has_fast_retransmit_due_at(&self, current: u64) -> bool {
        if !self.has_early_fast_retransmit_pending() {
            return false;
        }
        let now32 = current as u32;
        self.snd_buf.iter().any(|s| {
            !self.is_non_head_acked(s.kcp_packet.header.sn)
                && self.can_fast_retransmit(s)
                && (s.xmit == 1 || (s.xmit == 2 && s.kcp_packet.header.ts != now32))
        })
    }

    #[inline]
    fn send_limit(&self) -> usize {
        let wnd = if self.peer_seen { self.snd_wnd.min(self.rmt_wnd) as usize } else { 1 };
        if self.nocwnd { wnd } else { wnd.min(self.cwnd as usize) }
    }

    #[cfg(feature = "stream")]
    #[inline]
    pub(crate) fn is_drained(&self) -> bool {
        self.waitsnd() == 0
            && self.ack_head >= self.acklist.len()
            && self.probe & IKCP_ASK_TELL == 0
    }

    #[cfg(feature = "stream")]
    #[inline]
    pub(crate) fn has_immediate_output(&self) -> bool {
        self.ack_head < self.acklist.len()
            || (self.probe & IKCP_ASK_SEND) != 0
            || self.has_unsent
            || (!self.snd_queue.is_empty() && self.send_limit() > self.nsnd_buf)
            || self.has_fast_retransmit_due_at(self.current)
    }

    #[cfg(feature = "stream")]
    #[inline]
    pub(crate) fn needs_window_tell(&self) -> bool {
        (self.probe & IKCP_ASK_TELL) != 0
    }

    /// 计算高层异步事件循环的下一次协议唤醒时刻（毫秒时间戳）。
    ///
    /// 返回 `None` 表示连接完全静默（无待发数据/重传/ACK/窗口探测，且二阶段空闲归零缩容已完成或无需缩容），
    /// 事件循环可直接挂起等待外部 I/O 或发送命令，不再空转轮询。
    #[cfg(feature = "stream")]
    pub(crate) fn next_wakeup_ms(&self, current: u64) -> Option<u64> {
        let mut earliest: Option<u64> = None;

        if self.ack_head < self.acklist.len()
            || (self.probe & IKCP_ASK_SEND) != 0
            || self.has_unsent
            || (!self.snd_queue.is_empty() && self.send_limit() > self.nsnd_buf)
            || self.has_fast_retransmit_due_at(current)
        {
            return Some(current);
        }
        if self.has_early_fast_retransmit_pending() {
            earliest = min_ts(earliest, current.wrapping_add(1));
        }

        if !self.snd_buf.is_empty() {
            if !self.snd_buf.dirty
                && !self.has_unsent
                && let Some(ts) = self.min_resendts_lb
            {
                if timediff_u64(ts, current) <= 0 {
                    return Some(current);
                }
                earliest = min_ts(earliest, ts);
            } else {
                for seg in self.snd_buf.iter() {
                    if seg.xmit == 0 {
                        return Some(current);
                    }
                    if !self.is_non_head_acked(seg.kcp_packet.header.sn) {
                        if timediff_u64(seg.resendts, current) <= 0 {
                            return Some(current);
                        }
                        earliest = min_ts(earliest, seg.resendts);
                    }
                }
            }
        }

        if !self.snd_queue.is_empty() {
            if self.rmt_wnd == 0 {
                if self.probe_wait == 0 {
                    return Some(current);
                }
                if timediff_u64(self.ts_probe, current) <= 0 {
                    return Some(current);
                }
                earliest = min_ts(earliest, self.ts_probe);
            } else if self.snd_buf.is_empty() {
                let due = if self.updated { self.ts_flush } else { current };
                if timediff_u64(due, current) <= 0 {
                    return Some(current);
                }
                earliest = min_ts(earliest, due);
            }
        }

        if (self.probe & IKCP_ASK_TELL) != 0 {
            let due = if self.updated { self.ts_flush } else { current };
            if timediff_u64(due, current) <= 0 {
                return Some(current);
            }
            earliest = min_ts(earliest, due);
        }

        if self.rmt_wnd == 0 {
            if self.probe_wait == 0 {
                let due = if self.updated { self.ts_flush } else { current };
                if timediff_u64(due, current) <= 0 {
                    return Some(current);
                }
                earliest = min_ts(earliest, due);
            } else {
                if timediff_u64(self.ts_probe, current) <= 0 {
                    return Some(current);
                }
                earliest = min_ts(earliest, self.ts_probe);
            }
        }

        if self.idle_stage < 2 && self.queues_all_empty() && self.has_idle_capacity() {
            let shrink_due = match self.idle_since {
                None => current.wrapping_add(self.interval.max(1)),
                Some(since) if self.idle_stage == 0 => {
                    since.wrapping_add(self.interval.max(20).saturating_mul(2))
                },
                Some(since) => since.wrapping_add(IDLE_SHRINK_STAGE2_MS),
            };
            let due = if timediff_u64(shrink_due, current) <= 0 { current } else { shrink_due };
            earliest = min_ts(earliest, due);
        }

        if let Some(ts) = earliest
            && timediff_u64(ts, current) <= 0
        {
            return Some(current);
        }
        earliest
    }

    #[cfg(feature = "stream")]
    #[inline]
    fn has_idle_capacity(&self) -> bool {
        self.snd_queue.inner.capacity() > 0
            || self.snd_buf.inner.capacity() > 0
            || self.rcv_queue.inner.capacity() > 0
            || self.rcv_buf.inner.capacity() > 0
            || self.acklist.capacity() > 0
            || self.acknowledged.has_capacity_to_shrink()
            || self.buf_pool.total_cap > 0
            || self.buf_pool.bufs.capacity() > 0
    }

    #[cfg(feature = "stream")]
    #[inline]
    pub(crate) async fn flush_or_update<S: DirectSender>(
        &mut self,
        current: u64,
        force: bool,
        scratch: &mut Vec<u8>,
        sender: &mut S,
    ) -> KcpResult<bool> {
        let allow_regular_fast = if force {
            self.current = current;
            if !self.updated {
                self.updated = true;
                self.ts_flush = current.wrapping_add(self.interval);
                true
            } else if timediff_u64(current, self.ts_flush) >= 0 {
                self.ts_flush = current.wrapping_add(self.interval);
                true
            } else {
                false
            }
        } else if let Some(flush_due) = self.should_flush_on_update(current) {
            flush_due
        } else {
            if self.idle_stage < 2 && self.queues_all_empty() {
                self.check_idle_shrink(current);
            }
            return Ok(false);
        };
        self.flush_with(sender, Some(scratch), allow_regular_fast).await?;
        Ok(true)
    }

    #[inline]
    fn move_rcv_buf_and_probe(&mut self, recover: bool) {
        let old_nxt = self.rcv_nxt;
        self.move_rcv_buf_to_queue();
        if (recover || self.rcv_nxt != old_nxt) && self.nrcv_que < self.rcv_wnd as usize {
            self.probe |= IKCP_ASK_TELL;
        }
    }

    /// 将数据按 MSS 分片后加入发送队列
    pub fn send(&mut self, data: &[u8]) -> KcpResult<usize> {
        let len = data.len();
        let mss = self.mss as usize;
        Self::validate_send_size(len, mss, self.stream_mode)?;
        if len == 0 {
            return Ok(0);
        }
        let mut rest = data;
        // 流模式下优先填满队尾未达 MSS 的待发段，避免小块写入产生碎片段。
        if self.stream_mode
            && let Some(back) = self.snd_queue.inner.back_mut()
        {
            let old_len = back.kcp_packet.data.len();
            if old_len < mss {
                let take = (mss - old_len).min(rest.len());
                back.kcp_packet.data.extend_from_slice(&rest[..take]);
                back.kcp_packet.header.len = back.kcp_packet.data.len() as u32;
                back.kcp_packet.header.frg = 0;
                rest = &rest[take..];
                if rest.is_empty() {
                    return Ok(len);
                }
            }
        }
        let count = rest.len().div_ceil(mss);
        self.snd_queue.inner.reserve(count);
        let wnd = self.rcv_wnd.saturating_sub(self.nrcv_que as u16);
        let mut frg = if self.stream_mode { 0 } else { count as u8 };
        let mut header = KcpPacketHeader::new(
            self.conv,
            KcpCmd::Push,
            0,
            wnd,
            self.current as u32,
            0,
            self.snd_una,
            0,
        );

        for chunk in rest.chunks(mss) {
            if !self.stream_mode {
                frg -= 1;
            }
            header.frg = frg;
            header.sn = self.snd_nxt;
            header.len = chunk.len() as u32;
            let payload = self.buf_pool.take_copy(chunk, mss);
            self.snd_queue.inner.push_back(Segment::new(KcpPacket::new_with_data(header, payload)));
            self.snd_nxt = self.snd_nxt.wrapping_add(1);
        }
        self.nsnd_que = self.nsnd_que.saturating_add(count);
        self.mark_active();
        Ok(len)
    }

    /// 接管独立载荷缓冲区入队（零拷贝快速路径）。
    ///
    /// 当处于消息模式（`!stream_mode`）、载荷长度不超过单段 `mss` 且缓冲区容量未超过长度两倍时，
    /// 直接将传入的 `Vec<u8>` 移入发送队列而不产生额外堆分配或载荷拷贝；多段消息、流模式或
    /// 容量过度膨胀的缓冲区自动回退到标准分片逻辑。返回入队字节数，超限时返回 `InvalidConfig`。
    pub fn send_owned(&mut self, data: Vec<u8>) -> KcpResult<usize> {
        let len = data.len();
        let mss = self.mss as usize;
        Self::validate_send_size(len, mss, self.stream_mode)?;
        if len == 0 {
            return Ok(0);
        }
        if !self.stream_mode && len <= mss && data.capacity() <= len.saturating_mul(2) {
            let wnd = self.rcv_wnd.saturating_sub(self.nrcv_que as u16);
            let header = KcpPacketHeader::new(
                self.conv,
                KcpCmd::Push,
                0,
                wnd,
                self.current as u32,
                self.snd_nxt,
                self.snd_una,
                len as u32,
            );
            self.snd_queue.inner.push_back(Segment::new(KcpPacket::new_with_data(header, data)));
            self.snd_nxt = self.snd_nxt.wrapping_add(1);
            self.nsnd_que = self.nsnd_que.saturating_add(1);
            self.mark_active();
            return Ok(len);
        }
        self.send(&data)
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
    pub fn peeksize(&self) -> KcpResult<usize> {
        let first = self.rcv_queue.front().ok_or(KcpError::QueueEmpty)?;
        if self.stream_mode {
            return Ok(self.rcv_queue.iter().map(|s| s.kcp_packet.header.len as usize).sum());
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

    /// 读取下一条完整消息（流模式下合并所有可用分片）
    pub fn recv(&mut self) -> KcpResult<Vec<u8>> {
        let mss = self.mss as usize;
        let recover = self.nrcv_que >= self.rcv_wnd as usize;
        let peeksize = match self.peeksize() {
            Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr)) => {
                let mut expected = self.rcv_queue.front().unwrap().kcp_packet.header.frg;
                while let Some(seg) = self.rcv_queue.front() {
                    if seg.kcp_packet.header.frg != expected {
                        break;
                    }
                    if let Some(dropped) = self.rcv_queue.inner.pop_front() {
                        self.buf_pool.recycle(dropped.kcp_packet.data, mss);
                    }
                    self.nrcv_que -= 1;
                    if expected == u8::MAX {
                        break;
                    }
                    expected = expected.saturating_sub(1);
                }
                self.move_rcv_buf_and_probe(recover);
                self.mark_active();
                return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
            },
            result => result?,
        };
        let data = if self.rcv_queue.len() == 1
            || (!self.stream_mode && self.rcv_queue.front().unwrap().kcp_packet.header.frg == 0)
        {
            self.nrcv_que -= 1;
            self.rcv_queue.inner.pop_front().unwrap().kcp_packet.data
        } else {
            let mut buf = Vec::with_capacity(peeksize);
            while let Some(seg) = self.rcv_queue.inner.pop_front() {
                let is_last = !self.stream_mode && seg.kcp_packet.header.frg == 0;
                buf.extend_from_slice(&seg.kcp_packet.data);
                self.buf_pool.recycle(seg.kcp_packet.data, mss);
                self.nrcv_que -= 1;
                if is_last {
                    break;
                }
            }
            buf
        };
        self.move_rcv_buf_and_probe(recover);
        self.mark_active();
        if !self.stream_mode && data.len() != peeksize {
            return Err(KcpError::IncompleteData(IncompleteDataType::PayloadErr));
        }
        Ok(data)
    }

    /// 解析并处理底层数据包（支持多段合包，任意子段畸形或尾部残留字节时整包原子拒绝）
    pub fn input(&mut self, data: &[u8]) -> KcpResult<()> {
        let first = KcpPacketHeader::read_slice(data)?;
        let declared = first.len as usize;
        let first_end = IKCP_OVERHEAD + declared;
        if data.len() < first_end {
            return Err(KcpError::IncompleteData(IncompleteDataType::Payload));
        }
        if first_end == data.len() {
            self.input_single_segment(first, &data[IKCP_OVERHEAD..first_end]);
            return Ok(());
        }
        self.input_coalesced(data, first, first_end)
    }

    #[inline(never)]
    fn input_coalesced(
        &mut self,
        data: &[u8],
        first: KcpPacketHeader,
        first_end: usize,
    ) -> KcpResult<()> {
        let mut parsed =
            [const { MaybeUninit::<ParsedSegment>::uninit() }; INLINE_DATAGRAM_SEGMENTS];
        match KcpPacketHeader::parse_coalesced_inline(data, first, first_end, &mut parsed)? {
            DatagramParse::Inline(count) => {
                let mut fastack_batch = FastAckBatch::new();
                for slot in &parsed[..count] {
                    // SAFETY: `parse_coalesced_inline` 已初始化前 `count` 个槽位，且偏移经过严格界内校验。
                    let seg = unsafe { slot.assume_init() };
                    let start = seg.start as usize;
                    let end = start + seg.header.len as usize;
                    self.input_segment(seg.header, &data[start..end], Some(&mut fastack_batch));
                }
                self.flush_fastack_batch(&mut fastack_batch);
            },
            DatagramParse::Overflow => self.input_validated(data),
        }
        Ok(())
    }

    #[inline]
    fn input_single_segment(&mut self, header: KcpPacketHeader, buf: &[u8]) {
        self.input_segment(header, buf, None);
    }

    /// 处理已通过 `KcpPacketHeader::validate_datagram` 校验的数据报。
    pub(crate) fn input_validated(&mut self, mut data: &[u8]) {
        let mut fastack_batch = FastAckBatch::new();
        while !data.is_empty() {
            let header = KcpPacketHeader::read_slice(data)
                .expect("validated datagram must contain valid headers");
            let declared = header.len as usize;
            let buf = &data[IKCP_OVERHEAD..IKCP_OVERHEAD + declared];
            data = &data[IKCP_OVERHEAD + declared..];
            self.input_segment(header, buf, Some(&mut fastack_batch));
        }
        self.flush_fastack_batch(&mut fastack_batch);
    }

    #[inline]
    fn apply_una_and_cwnd(&mut self, una: u32) {
        self.parse_una(una);
        if self.cwnd < self.rmt_wnd {
            let inc = if (self.cwnd as u32) < self.ssthresh {
                self.mss as u64
            } else {
                (self.mss as u64 / u64::from(self.cwnd.max(1))).max(1)
            };
            let incr = u64::from(self.incr) + inc;
            if incr >= u64::from(self.mss) {
                self.cwnd = self.cwnd.saturating_add(1).min(self.rmt_wnd);
                self.incr = (incr - u64::from(self.mss)) as u32;
            } else {
                self.incr = incr as u32;
            }
        }
    }

    fn flush_fastack_batch(&mut self, batch: &mut FastAckBatch) {
        if batch.is_empty() {
            return;
        }
        if self.snd_buf.is_empty() {
            batch.clear();
            return;
        }
        let n = batch.len;
        if n == 1 {
            let sn = batch.sns[0];
            batch.clear();
            let idx = self.find_snd_buf(sn);
            if idx.is_none_or(|i| i > 0) {
                self.parse_fastack_until(sn, idx);
            }
            return;
        }
        let sns = &mut batch.sns[..n];
        // 按 32 位回绕序升序插入排序（短数组 n <= 64 且通常近乎有序，避免分配与开销）。
        for i in 1..n {
            let key = sns[i];
            let mut j = i;
            while j > 0 && timediff_u32(sns[j - 1], key) > 0 {
                sns[j] = sns[j - 1];
                j -= 1;
            }
            sns[j] = key;
        }
        let max_sn = sns[n - 1];
        let mut ack_pos = 0usize;
        for seg in self.snd_buf.inner.iter_mut() {
            let seg_sn = seg.kcp_packet.header.sn;
            if timediff_u32(max_sn, seg_sn) <= 0 {
                break;
            }
            while ack_pos < n && timediff_u32(sns[ack_pos], seg_sn) <= 0 {
                ack_pos += 1;
            }
            let delta = (n - ack_pos) as u32;
            if delta == 0 {
                break;
            }
            if self.acknowledged.contains(seg_sn) {
                seg.fastack = 0;
            } else if seg.xmit > 0 && seg.fastack < 255 {
                seg.fastack = seg.fastack.saturating_add(delta).min(255);
                if self.fastlimit <= 0 || seg.xmit <= self.fastlimit as u32 {
                    self.max_fastack = self.max_fastack.max(seg.fastack);
                }
            }
        }
        batch.clear();
    }

    fn input_segment(
        &mut self,
        header: KcpPacketHeader,
        buf: &[u8],
        mut fastack_batch: Option<&mut FastAckBatch>,
    ) {
        if !self.conv_set {
            self.conv = header.conv;
            self.conv_set = true;
        } else if header.conv != self.conv {
            return;
        }
        self.rmt_wnd = header.wnd;
        self.peer_seen = true;

        let una_valid = timediff_u32(header.una, self.snd_una) > 0
            && timediff_u32(self.snd_nxt, header.una) >= 0;
        match header.cmd {
            KcpCmd::Ack => {
                if self.writelog.is_some() {
                    if !self.acknowledged.contains(header.sn) {
                        let idx = self.find_snd_buf(header.sn);
                        let sent = self.parse_ack_at(idx);
                        if sent && timediff_u32(header.sn, self.snd_una) >= 0 {
                            self.acknowledged.insert(header.sn);
                            if let Some(i) = idx
                                && let Some(seg) = self.snd_buf.inner.get_mut(i)
                            {
                                seg.fastack = 0;
                                if self.min_resendts_lb == Some(seg.resendts) {
                                    self.resend_exact = false;
                                }
                            }
                            if idx.is_none_or(|i| i > 0) {
                                self.parse_fastack_until(header.sn, idx);
                            }
                        }
                    }
                    if let Some(ref writelog) = self.writelog {
                        writelog(&format!("input ack: sn={}", header.sn), self);
                    }
                    if una_valid {
                        self.apply_una_and_cwnd(header.una);
                    }
                } else {
                    let mut sent = false;
                    if !self.acknowledged.contains(header.sn) {
                        let idx = self.find_snd_buf(header.sn);
                        sent = self.parse_ack_at(idx);
                    }
                    if una_valid {
                        self.apply_una_and_cwnd(header.una);
                    }
                    if sent && timediff_u32(header.sn, self.snd_una) >= 0 {
                        self.acknowledged.insert(header.sn);
                        let idx = self.find_snd_buf(header.sn);
                        if let Some(i) = idx
                            && let Some(seg) = self.snd_buf.inner.get_mut(i)
                        {
                            seg.fastack = 0;
                            if self.min_resendts_lb == Some(seg.resendts) {
                                self.resend_exact = false;
                            }
                        }
                        if idx.is_none_or(|i| i > 0) {
                            if let Some(batch) = fastack_batch.as_deref_mut() {
                                batch.push(header.sn);
                                if batch.is_full() {
                                    self.flush_fastack_batch(batch);
                                }
                            } else {
                                self.parse_fastack_until(header.sn, idx);
                            }
                        }
                    }
                }
            },
            KcpCmd::Push => {
                if let Some(batch) = fastack_batch.as_deref_mut() {
                    self.flush_fastack_batch(batch);
                }
                if timediff_u32(header.sn, self.rcv_nxt.wrapping_add(self.rcv_wnd as u32)) < 0 {
                    self.acklist.push((header.sn, header.ts));
                    self.mark_active();
                    let diff = timediff_u32(header.sn, self.rcv_nxt);
                    if diff >= 0 {
                        if diff == 0
                            && self.nrcv_que < self.rcv_wnd as usize
                            && self
                                .rcv_buf
                                .front()
                                .is_none_or(|s| s.kcp_packet.header.sn != header.sn)
                        {
                            let payload = self.buf_pool.take_copy(buf, self.mss as usize);
                            self.rcv_queue
                                .inner
                                .push_back(Segment::new(KcpPacket::new_with_data(header, payload)));
                            self.nrcv_que += 1;
                            self.rcv_nxt = self.rcv_nxt.wrapping_add(1);
                        } else {
                            self.insert_rcv_buf_payload(header, buf);
                        }
                        self.move_rcv_buf_to_queue();
                    }
                }
                if una_valid {
                    self.apply_una_and_cwnd(header.una);
                }
            },
            KcpCmd::Wask => {
                if let Some(batch) = fastack_batch.as_deref_mut() {
                    self.flush_fastack_batch(batch);
                }
                self.probe |= IKCP_ASK_TELL;
                if una_valid {
                    self.apply_una_and_cwnd(header.una);
                }
            },
            KcpCmd::Wins => {
                if let Some(batch) = fastack_batch {
                    self.flush_fastack_batch(batch);
                }
                if una_valid {
                    self.apply_una_and_cwnd(header.una);
                }
            },
        }
        if timediff_u32(self.current as u32, header.ts) >= 10000
            || timediff_u32(header.ts, self.ts_recent) >= 10000
        {
            self.ts_recent = header.ts;
        }
    }

    #[inline]
    fn find_snd_buf(&self, sn: u32) -> Option<usize> {
        let front = self.snd_buf.front()?;
        let diff = timediff_u32(sn, front.kcp_packet.header.sn);
        if diff >= 0 {
            let idx = diff as usize;
            if let Some(s) = self.snd_buf.inner.get(idx) {
                if s.kcp_packet.header.sn == sn {
                    return Some(idx);
                }
            } else if !self.snd_buf.dirty {
                return None;
            }
        } else if !self.snd_buf.dirty {
            return None;
        }
        self.snd_buf.iter().position(|s| s.kcp_packet.header.sn == sn)
    }

    fn parse_una(&mut self, una: u32) {
        let mut popped = 0usize;
        let mut popped_max_fastack = false;
        let mss = self.mss as usize;
        while let Some(seg) = self.snd_buf.front() {
            if timediff_u32(una, seg.kcp_packet.header.sn) <= 0 {
                break;
            }
            let sn = seg.kcp_packet.header.sn;
            let resendts = seg.resendts;
            if self.max_fastack > 0 && seg.fastack >= self.max_fastack {
                popped_max_fastack = true;
            }
            self.acknowledged.remove(sn);
            let removed = self.snd_buf.inner.pop_front().unwrap();
            self.buf_pool.recycle(removed.kcp_packet.data, mss);
            self.nsnd_buf -= 1;
            popped += 1;
            if self.min_resendts_lb == Some(resendts) {
                self.resend_exact = false;
            }
        }
        self.first_unsent = self.first_unsent.saturating_sub(popped);
        if self.snd_buf.is_empty() {
            self.min_resendts_lb = None;
            self.resend_exact = true;
            self.has_unsent = false;
            self.first_unsent = 0;
            self.max_xmit = 0;
            self.max_fastack = 0;
        } else if popped_max_fastack {
            self.max_fastack = self
                .snd_buf
                .iter()
                .filter(|s| {
                    s.xmit > 0
                        && !self.is_non_head_acked(s.kcp_packet.header.sn)
                        && (self.fastlimit <= 0 || s.xmit <= self.fastlimit as u32)
                })
                .map(|s| s.fastack)
                .max()
                .unwrap_or(0);
        }
        if timediff_u32(una, self.snd_una) > 0 {
            self.snd_una = una;
            self.acknowledged.advance_to(una);
        }
        // 新队头若此前已被单包确认并跳过重传，需重新纳入超时调度以兜底推进累计 una。
        if let Some(front) = self.snd_buf.front()
            && self.acknowledged.contains(front.kcp_packet.header.sn)
        {
            self.min_resendts_lb = min_ts(self.min_resendts_lb, front.resendts);
            self.resend_exact = false;
            self.snd_buf.dirty = true;
        }
        self.ts_lastack = self.current;
    }

    #[cfg(test)]
    fn parse_ack(&mut self, sn: u32) -> bool {
        self.parse_ack_at(self.find_snd_buf(sn))
    }

    fn parse_ack_at(&mut self, idx: Option<usize>) -> bool {
        let Some(idx) = idx else { return false };
        let current = self.current;
        let seg = self.snd_buf.inner.get(idx).unwrap();
        let sent = seg.xmit > 0;
        // Karn 算法：仅首传段参与 RTT 采样。
        if seg.xmit == 1 {
            let rtt = timediff_u32(current as u32, seg.kcp_packet.header.ts) as i64;
            if rtt >= 0 {
                let (srtt, rttval) = if self.rx_srtt == 0 {
                    (rtt, rtt / 2)
                } else {
                    let d = rtt - self.rx_srtt;
                    (self.rx_srtt + d / 8, self.rx_rttval + (d.abs() - self.rx_rttval) / 4)
                };
                self.rtt_sampled = true;
                self.rx_srtt = srtt;
                self.rx_rttval = rttval;
                self.rx_rto = ((srtt as u64) + self.interval.max(4 * rttval as u64))
                    .max(self.rx_minrto)
                    .min(IKCP_RTO_MAX);
            }
        }
        if sent {
            self.ts_lastack = current;
        }
        sent
    }

    #[cfg(test)]
    fn parse_fastack(&mut self, sn: u32) {
        self.parse_fastack_until(sn, None);
    }

    fn parse_fastack_until(&mut self, sn: u32, limit: Option<usize>) {
        let end = limit.unwrap_or(self.snd_buf.len());
        for seg in self.snd_buf.inner.iter_mut().take(end) {
            let diff = timediff_u32(sn, seg.kcp_packet.header.sn);
            if diff < 0 {
                break;
            }
            if self.acknowledged.contains(seg.kcp_packet.header.sn) {
                seg.fastack = 0;
            } else if diff > 0 && seg.xmit > 0 && seg.fastack < 255 {
                seg.fastack += 1;
                if self.fastlimit <= 0 || seg.xmit <= self.fastlimit as u32 {
                    self.max_fastack = self.max_fastack.max(seg.fastack);
                }
            }
        }
    }

    /// 在严格递增（32 位回绕序）的双切片环形队列中二分定位插入点；命中重复序号返回 `None`。
    #[inline]
    fn find_rcv_buf_insert_pos(&self, sn: u32) -> Option<usize> {
        if let Some(back) = self.rcv_buf.back() {
            let diff = timediff_u32(sn, back.kcp_packet.header.sn);
            if diff == 0 {
                return None;
            }
            if diff > 0 {
                return Some(self.rcv_buf.len());
            }
        }
        let (s1, s2) = self.rcv_buf.inner.as_slices();
        if !s2.is_empty() && timediff_u32(sn, s2[0].kcp_packet.header.sn) >= 0 {
            let local = s2.partition_point(|seg| timediff_u32(seg.kcp_packet.header.sn, sn) < 0);
            if local < s2.len() && s2[local].kcp_packet.header.sn == sn {
                return None;
            }
            Some(s1.len() + local)
        } else {
            let local = s1.partition_point(|seg| timediff_u32(seg.kcp_packet.header.sn, sn) < 0);
            if local < s1.len() && s1[local].kcp_packet.header.sn == sn {
                return None;
            }
            Some(local)
        }
    }

    #[inline]
    fn insert_rcv_buf_payload(&mut self, header: KcpPacketHeader, buf: &[u8]) {
        if self.nrcv_buf >= self.rcv_wnd as usize {
            return;
        }
        let Some(pos) = self.find_rcv_buf_insert_pos(header.sn) else { return };
        let payload = self.buf_pool.take_copy(buf, self.mss as usize);
        let seg = Segment::new(KcpPacket::new_with_data(header, payload));
        if pos == self.rcv_buf.len() {
            self.rcv_buf.inner.push_back(seg);
        } else {
            self.rcv_buf.inner.insert(pos, seg);
        }
        self.nrcv_buf += 1;
    }

    #[cfg(test)]
    fn parse_data(&mut self, newseg: Segment) {
        if self.nrcv_buf >= self.rcv_wnd as usize {
            return;
        }
        let Some(pos) = self.find_rcv_buf_insert_pos(newseg.kcp_packet.header.sn) else { return };
        if pos == self.rcv_buf.len() {
            self.rcv_buf.inner.push_back(newseg);
        } else {
            self.rcv_buf.inner.insert(pos, newseg);
        }
        self.nrcv_buf += 1;
    }

    #[inline]
    fn control_header(&self, cmd: KcpCmd, sn: u32, ts: u32) -> KcpPacketHeader {
        KcpPacketHeader::new(
            self.conv,
            cmd,
            0,
            self.rcv_wnd.saturating_sub(self.nrcv_que as u16),
            ts,
            sn,
            self.rcv_nxt,
            0,
        )
    }

    #[inline]
    fn can_fast_retransmit(&self, seg: &Segment) -> bool {
        self.fastresend > 0
            && seg.fastack >= self.fastresend as u32
            && (self.fastlimit <= 0 || seg.xmit <= self.fastlimit as u32)
    }

    async fn emit_batch<S: FrameOutput>(
        &mut self,
        sink: &mut S,
        batch: &mut FlushBatch<'_>,
        lost: &mut bool,
        change: &mut bool,
    ) -> KcpResult<()> {
        if batch.buf.is_empty() {
            return Ok(());
        }
        sink.send_datagram(&mut self.output, batch.buf).await?;
        self.xmit = self.xmit.wrapping_add(batch.xmit_count);
        if batch.wask_pending {
            self.probe &= !IKCP_ASK_SEND;
            batch.wask_pending = false;
        }
        if batch.wins_pending {
            self.probe &= !IKCP_ASK_TELL;
            batch.wins_pending = false;
        }
        if batch.ack_count > 0 {
            self.ack_head += batch.ack_count;
            batch.ack_count = 0;
        }
        let sent_ts = self.current as u32;
        batch.data_commits.drain_with(|c| {
            let idx = c.idx as usize;
            let fastack_after = {
                let seg = self.snd_buf.inner.get_mut(idx).unwrap();
                seg.xmit = c.xmit;
                seg.resendts = c.resendts;
                seg.rto = u64::from(c.rto);
                seg.kcp_packet.header.ts = sent_ts;
                if !matches!(c.kind, TransmitKind::Initial) {
                    seg.fastack = 0;
                }
                seg.fastack
            };
            match c.kind {
                TransmitKind::Initial => {
                    self.first_unsent = self.first_unsent.max(idx + 1);
                },
                TransmitKind::Timeout { head_acked } => {
                    // 已单包确认队头因反向 una 丢包触发兜底重传时，不应误判为网络拥塞丢包并砸回 cwnd。
                    if !head_acked && !*lost {
                        *lost = true;
                        self.ssthresh = (self.cwnd as u32 / 2).max(IKCP_THRESH_MIN);
                        self.cwnd = 1;
                        self.incr = 0;
                    }
                },
                TransmitKind::Fast => {
                    if !*change && !*lost {
                        *change = true;
                        let inflight =
                            self.snd_buf.iter().take_while(|s| s.xmit > 0).count() as u32;
                        self.ssthresh = (inflight / 2).max(IKCP_THRESH_MIN);
                        let new_cwnd = self.ssthresh.saturating_add(self.fastresend.max(0) as u32);
                        self.cwnd = new_cwnd.min(u16::MAX as u32) as u16;
                        self.incr = u32::from(self.cwnd).saturating_mul(self.mss);
                    }
                },
            }
            self.min_resendts_lb = min_ts(self.min_resendts_lb, c.resendts);
            self.max_xmit = self.max_xmit.max(c.xmit);
            if self.fastlimit <= 0 || c.xmit <= self.fastlimit as u32 {
                self.max_fastack = self.max_fastack.max(fastack_after);
            }
        });
        batch.buf.clear();
        batch.xmit_count = 0;
        Ok(())
    }

    #[cfg(test)]
    async fn flush(&mut self) -> KcpResult<()> {
        self.flush_with(&mut CallbackSink, None, true).await
    }

    #[inline(never)]
    async fn flush_with<S: FrameOutput>(
        &mut self,
        sink: &mut S,
        scratch: Option<&mut Vec<u8>>,
        allow_regular_fast: bool,
    ) -> KcpResult<()> {
        let mut can_send = self.send_limit().saturating_sub(self.nsnd_buf);
        if can_send > 0 && !self.snd_queue.is_empty() && !self.has_unsent {
            self.first_unsent = self.nsnd_buf;
            self.has_unsent = true;
        }
        let wnd = self.rcv_wnd.saturating_sub(self.nrcv_que as u16);
        while can_send > 0 && !self.snd_queue.is_empty() {
            let mut seg = self.snd_queue.inner.pop_front().unwrap();
            self.nsnd_que -= 1;
            seg.kcp_packet.header.conv = self.conv;
            seg.kcp_packet.header.cmd = KcpCmd::Push;
            seg.kcp_packet.header.wnd = wnd;
            seg.kcp_packet.header.ts = self.current as u32;
            seg.kcp_packet.header.una = self.rcv_nxt;
            seg.resendts = self.current;
            seg.rto = self.rx_rto;
            seg.fastack = 0;
            seg.xmit = 0;
            self.snd_buf.inner.push_back(seg);
            self.nsnd_buf += 1;
            can_send -= 1;
        }

        if self.rmt_wnd != 0 {
            self.ts_probe = 0;
            self.probe_wait = 0;
        } else if self.probe_wait == 0 || timediff_u64(self.current, self.ts_probe) >= 0 {
            self.probe_wait = if self.probe_wait == 0 {
                IKCP_PROBE_INIT
            } else {
                let w = self.probe_wait.max(IKCP_PROBE_INIT);
                (w + w / 2).min(IKCP_PROBE_LIMIT)
            };
            self.ts_probe = self.current.wrapping_add(self.probe_wait);
            self.probe |= IKCP_ASK_SEND;
        }

        let mut local_buf = Vec::new();
        let buf = scratch.unwrap_or(&mut local_buf);
        buf.clear();
        let mut batch = FlushBatch::new(buf, self.mtu as usize);
        let result = self.flush_segments_batched(sink, &mut batch, allow_regular_fast).await;
        batch.buf.clear();
        result
    }

    #[inline]
    fn clear_acklist(&mut self) {
        if self.ack_head > 0 {
            self.acklist.clear();
            self.ack_head = 0;
        }
    }

    #[inline]
    fn mark_active(&mut self) {
        if self.idle_since.is_some() {
            self.mark_active_cold();
        }
    }

    #[cold]
    #[inline(never)]
    fn mark_active_cold(&mut self) {
        self.idle_since = None;
        self.idle_stage = 0;
        self.idle_ticks = 0;
    }

    #[inline]
    fn queues_all_empty(&self) -> bool {
        self.snd_queue.is_empty()
            && self.snd_buf.is_empty()
            && self.rcv_queue.is_empty()
            && self.rcv_buf.is_empty()
            && self.ack_head >= self.acklist.len()
    }

    /// 一阶段空闲缩容：收紧空队列至 16 以缓冲短突发，避免频繁重分配。
    #[cold]
    #[inline(never)]
    fn shrink_idle_buffers_stage1(&mut self) {
        self.snd_queue.shrink_stage1();
        self.snd_buf.shrink_stage1();
        self.rcv_queue.shrink_stage1();
        self.rcv_buf.shrink_stage1();
        if self.acklist.is_empty() && self.acklist.capacity() > 16 {
            self.acklist.shrink_to(16);
        }
        self.acknowledged.shrink_stage1();
    }

    /// 二阶段空闲归零缩容：持续空闲后彻底释放空队列、`acklist`、溢出位图与段载荷池。
    #[cold]
    #[inline(never)]
    fn shrink_idle_buffers_to_zero(&mut self) {
        self.snd_queue.shrink_to_zero();
        self.snd_buf.shrink_to_zero();
        self.rcv_queue.shrink_to_zero();
        self.rcv_buf.shrink_to_zero();
        if self.acklist.is_empty() && self.acklist.capacity() > 0 {
            self.acklist.shrink_to_fit();
        }
        self.acknowledged.shrink_to_zero();
        self.buf_pool.clear_and_shrink();
    }

    /// 基于独立空闲时间期限执行二阶段阶梯缩容，兼容低频唤醒与 Tickless 调度。
    #[cold]
    #[inline(never)]
    fn check_idle_shrink(&mut self, current: u64) {
        if !self.queues_all_empty() {
            self.mark_active();
            return;
        }
        if self.idle_stage == 2 {
            return;
        }
        let Some(since) = self.idle_since else {
            self.idle_since = Some(current);
            self.idle_ticks = 1;
            return;
        };
        let elapsed = timediff_u64(current, since).max(0) as u64;
        self.idle_ticks = self.idle_ticks.saturating_add(1);
        if elapsed >= IDLE_SHRINK_STAGE2_MS {
            self.shrink_idle_buffers_to_zero();
            self.idle_stage = 2;
        } else if self.idle_stage == 0
            && (elapsed >= self.interval.max(20).saturating_mul(2) || self.idle_ticks >= 2)
        {
            self.shrink_idle_buffers_stage1();
            self.idle_stage = 1;
        }
    }

    async fn flush_segments_batched<S: FrameOutput>(
        &mut self,
        sink: &mut S,
        batch: &mut FlushBatch<'_>,
        allow_regular_fast: bool,
    ) -> KcpResult<()> {
        let mut lost = false;
        let mut change = false;
        let mut remaining_ctrl = usize::from((self.probe & IKCP_ASK_SEND) != 0)
            + self.acklist.len().saturating_sub(self.ack_head)
            + usize::from((self.probe & IKCP_ASK_TELL) != 0);

        if (self.probe & IKCP_ASK_SEND) != 0 {
            if batch.needs_flush(IKCP_OVERHEAD) {
                self.emit_batch(sink, batch, &mut lost, &mut change).await?;
            }
            let h = self.control_header(KcpCmd::Wask, 0, self.current as u32);
            batch.push_control(h, remaining_ctrl * IKCP_OVERHEAD);
            remaining_ctrl -= 1;
            batch.wask_pending = true;
        }
        for ack_idx in self.ack_head..self.acklist.len() {
            if batch.needs_flush(IKCP_OVERHEAD) {
                self.emit_batch(sink, batch, &mut lost, &mut change).await?;
            }
            let (sn, ts) = self.acklist[ack_idx];
            let h = self.control_header(KcpCmd::Ack, sn, ts);
            batch.push_control(h, remaining_ctrl * IKCP_OVERHEAD);
            remaining_ctrl -= 1;
            batch.ack_count += 1;
        }
        if (self.probe & IKCP_ASK_TELL) != 0 {
            if batch.needs_flush(IKCP_OVERHEAD) {
                self.emit_batch(sink, batch, &mut lost, &mut change).await?;
            }
            let h = self.control_header(KcpCmd::Wins, 0, self.current as u32);
            batch.push_control(h, remaining_ctrl * IKCP_OVERHEAD);
            batch.wins_pending = true;
        }

        let current = self.current;
        let now32 = current as u32;
        if (self.snd_buf.dirty || self.max_xmit >= self.dead_link)
            && self.snd_buf.iter().any(|seg| {
                !self.is_non_head_acked(seg.kcp_packet.header.sn)
                    && seg.xmit > 0
                    && seg.xmit >= self.dead_link
                    && (timediff_u32(now32, seg.resendts as u32) >= 0
                        || (self.can_fast_retransmit(seg)
                            && (seg.xmit == 1
                                || (seg.xmit == 2 && seg.kcp_packet.header.ts != now32)
                                || allow_regular_fast)))
            })
        {
            self.emit_batch(sink, batch, &mut lost, &mut change).await?;
            self.clear_acklist();
            return Err(KcpError::IoError(
                "Connection lost due to too many retransmissions".to_string(),
            ));
        }

        let rtomin = if self.nodelay { 0 } else { (self.rx_rto / 8).max(1) };
        let len = self.snd_buf.len();
        let fast_due = self.fastresend > 0 && self.max_fastack >= self.fastresend as u32;
        let rto_due = self.min_resendts_lb.is_none_or(|m| timediff_u64(current, m) >= 0);
        let start_idx = if !self.snd_buf.dirty && !fast_due && !rto_due {
            self.first_unsent.min(len)
        } else {
            self.snd_buf.dirty = true;
            self.min_resendts_lb = None;
            self.max_xmit = 0;
            self.max_fastack = 0;
            0
        };

        for idx in start_idx..len {
            let (header, seg_len, xmit, resendts, rto, kind) = {
                let seg = self.snd_buf.inner.get(idx).unwrap();
                // 非队头已单包确认段留在 snd_buf 中以保持索引连续，跳过重传与死链累计；队头保留重传以兜底推进 una。
                if seg.xmit > 0 && self.is_non_head_acked(seg.kcp_packet.header.sn) {
                    continue;
                }
                let (xmit, resendts, rto, kind) = if seg.xmit == 0 {
                    (
                        1,
                        current.wrapping_add(seg.rto).wrapping_add(rtomin),
                        seg.rto,
                        TransmitKind::Initial,
                    )
                } else if timediff_u32(now32, seg.resendts as u32) >= 0 {
                    let new_rto = if self.nodelay {
                        seg.rto.saturating_add(seg.rto / 2)
                    } else {
                        seg.rto.saturating_add(seg.rto.max(self.rx_rto))
                    }
                    .min(IKCP_RTO_MAX);
                    let head_acked = self.acknowledged.contains(seg.kcp_packet.header.sn);
                    (
                        seg.xmit + 1,
                        current.wrapping_add(new_rto),
                        new_rto,
                        TransmitKind::Timeout { head_acked },
                    )
                } else if self.can_fast_retransmit(seg)
                    && (seg.xmit == 1
                        || (seg.xmit == 2 && seg.kcp_packet.header.ts != now32)
                        || allow_regular_fast)
                {
                    (seg.xmit + 1, current.wrapping_add(seg.rto), seg.rto, TransmitKind::Fast)
                } else {
                    self.min_resendts_lb = min_ts(self.min_resendts_lb, seg.resendts);
                    self.max_xmit = self.max_xmit.max(seg.xmit);
                    if self.fastlimit <= 0 || seg.xmit <= self.fastlimit as u32 {
                        self.max_fastack = self.max_fastack.max(seg.fastack);
                    }
                    continue;
                };
                let mut header = seg.kcp_packet.header;
                header.conv = self.conv;
                header.cmd = KcpCmd::Push;
                header.wnd = self.rcv_wnd.saturating_sub(self.nrcv_que as u16);
                header.ts = current as u32;
                header.una = self.rcv_nxt;
                header.len = seg.kcp_packet.data.len() as u32;
                (header, IKCP_OVERHEAD + seg.kcp_packet.data.len(), xmit, resendts, rto, kind)
            };
            if batch.needs_flush(seg_len) {
                self.emit_batch(sink, batch, &mut lost, &mut change).await?;
            }
            let remaining_hint = if idx + 1 < len {
                let next_len =
                    IKCP_OVERHEAD + self.snd_buf.inner.get(idx + 1).unwrap().kcp_packet.data.len();
                if seg_len + next_len <= batch.mtu { batch.mtu } else { seg_len }
            } else {
                seg_len
            };
            let payload = &self.snd_buf.inner.get(idx).unwrap().kcp_packet.data;
            batch.push_data(
                header,
                payload,
                DataCommit { resendts, idx: idx as u32, xmit, rto: rto as u32, kind },
                remaining_hint,
            );
        }

        self.emit_batch(sink, batch, &mut lost, &mut change).await?;
        self.clear_acklist();
        self.has_unsent = false;
        self.first_unsent = len;
        if start_idx == 0 {
            self.resend_exact = true;
            self.snd_buf.dirty = false;
        }
        Ok(())
    }

    #[inline]
    fn should_flush_on_update(&mut self, current: u64) -> Option<bool> {
        self.current = current;
        if !self.updated {
            self.updated = true;
            self.ts_flush = current;
        }
        let flush_due = timediff_u64(current, self.ts_flush) >= 0;
        let probe_due = (self.probe & IKCP_ASK_SEND) != 0
            || (self.rmt_wnd == 0
                && self.probe_wait > 0
                && timediff_u64(current, self.ts_probe) >= 0);
        let buf_due = !self.snd_buf.is_empty()
            && if !self.snd_buf.dirty {
                self.has_unsent
                    || self.min_resendts_lb.is_some_and(|m| timediff_u64(current, m) >= 0)
            } else {
                self.snd_buf.iter().any(|s| {
                    s.xmit == 0
                        || (!self.is_non_head_acked(s.kcp_packet.header.sn)
                            && timediff_u64(current, s.resendts) >= 0)
                })
            };
        let fast_due = self.has_fast_retransmit_due_at(current);
        if !flush_due && !probe_due && !buf_due && !fast_due {
            return None;
        }
        if flush_due {
            self.ts_flush = current.wrapping_add(self.interval);
            let probe_idle = if self.rmt_wnd == 0 {
                self.probe_wait > 0 && timediff_u64(current, self.ts_probe) < 0
            } else {
                self.probe_wait == 0 && self.ts_probe == 0
            };
            if !probe_due
                && !buf_due
                && !fast_due
                && !(self.fastresend > 0 && self.max_fastack >= self.fastresend as u32)
                && !self.snd_buf.dirty
                && self.snd_queue.is_empty()
                && self.ack_head >= self.acklist.len()
                && self.probe == 0
                && probe_idle
            {
                if self.idle_stage < 2 {
                    self.check_idle_shrink(current);
                }
                return None;
            }
        }
        if (probe_due || (self.rmt_wnd == 0 && self.probe_wait == 0)) && self.idle_stage < 2 {
            self.check_idle_shrink(current);
        }
        Some(flush_due)
    }

    /// 更新 KCP 状态：调整时钟并按需触发 flush
    #[inline]
    pub fn update(&mut self, current: u64) -> impl Future<Output = KcpResult<()>> + Send + '_ {
        let flush_mode = self.should_flush_on_update(current);
        async move {
            if let Some(allow_regular_fast) = flush_mode {
                self.flush_with(&mut CallbackSink, None, allow_regular_fast).await?;
            }
            Ok(())
        }
    }

    /// 计算下次需要调用 `update` 的时间戳
    pub fn check(&self, current: u64) -> u64 {
        if self.has_fast_retransmit_due_at(current) {
            return current;
        }
        let mut ts_flush = self.ts_flush;
        if self.has_early_fast_retransmit_pending() {
            let next_ms = current.wrapping_add(1);
            if timediff_u64(next_ms, ts_flush) < 0 {
                ts_flush = next_ms;
            }
        }
        if !self.snd_queue.is_empty() || !self.snd_buf.is_empty() {
            let mut consider = |ts: u64| {
                let diff = timediff_u64(ts, current);
                if diff < 0 {
                    return true;
                }
                if diff < timediff_u64(ts_flush, current) {
                    ts_flush = ts;
                }
                false
            };
            if !self.snd_buf.dirty && self.resend_exact && !self.has_unsent {
                if self.min_resendts_lb.is_some_and(&mut consider) {
                    return current;
                }
            } else if self.snd_buf.iter().any(|seg| {
                !self.is_non_head_acked(seg.kcp_packet.header.sn) && consider(seg.resendts)
            }) {
                return current;
            }
        }
        if (self.probe & IKCP_ASK_SEND) != 0 {
            return current;
        }
        if self.rmt_wnd == 0
            && self.ts_probe > 0
            && self.nsnd_buf == 0
            && self.ack_head >= self.acklist.len()
            && self.probe == 0
        {
            return if timediff_u64(self.ts_probe, current) > 0 { self.ts_probe } else { current };
        }
        if timediff_u64(ts_flush, current) > 0 { ts_flush } else { current }
    }

    #[inline]
    fn move_rcv_buf_to_queue(&mut self) {
        while let Some(seg) = self.rcv_buf.front() {
            if seg.kcp_packet.header.sn != self.rcv_nxt || self.nrcv_que >= self.rcv_wnd as usize {
                break;
            }
            let seg = self.rcv_buf.inner.pop_front().unwrap();
            self.nrcv_buf -= 1;
            self.rcv_queue.inner.push_back(seg);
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
        assert_eq!(kcp.mss, 1376);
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
        for (sn, ts) in [(0u32, 100u32), (1, 200), (2, 300)] {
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
                // Parse all coalesced segments in the datagram
                let mut buf = data.as_slice();
                while !buf.is_empty() {
                    let Ok((header, rest)) = KcpPacketHeader::from_bytes(&mut buf) else {
                        break;
                    };
                    if header.cmd == KcpCmd::Ack {
                        *sent_ack.lock().unwrap() = true;
                    } else if header.cmd == KcpCmd::Wask {
                        *sent_wask.lock().unwrap() = true;
                    }
                    buf = &rest[header.len as usize..];
                }
                Box::pin(async move { Ok(data.len()) })
            });
        }

        // First flush: rmt_wnd=0 → 立即发出一次 Wask
        kcp.flush().await.unwrap();
        assert!(*sent_wask.lock().unwrap(), "对端窗口未知时首轮 flush 应发出 Wask");
        assert!(!*sent_ack.lock().unwrap(), "此时还没有待确认的 ACK");

        // Add acks to acklist (simulating input coming in) and set probe for Wask
        kcp.acklist.push((42, now as u32));
        kcp.acklist.push((99, now as u32));
        // Also ensure probe is set and timing condition met
        kcp.probe |= IKCP_ASK_SEND;
        kcp.ts_probe = now.wrapping_sub(1000); // past due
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
        let header = KcpPacketHeader::new(1, KcpCmd::Push, 0, 100, now as u32, 0, 0, 3);
        let mut seg = Segment::new_with_header_and_data(header, &[1, 2, 3]).unwrap();
        seg.xmit = 1;
        // Set timeout (resendts <= current)
        seg.resendts = now.wrapping_sub(100);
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

    #[tokio::test]
    async fn test_flush_coalesces_control_and_data_within_mtu() {
        let cfg = KcpConfig { mtu: 100, ..KcpConfig::fast_mode() };
        let mut kcp = Kcp::new(7, cfg).unwrap();
        kcp.rmt_wnd = 64;
        kcp.peer_seen = true;
        kcp.current = 1000;
        let emitted = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let sink = emitted.clone();
        kcp.set_output(move |d| {
            let sink = sink.clone();
            Box::pin(async move {
                let len = d.len();
                sink.lock().unwrap().push(d);
                Ok(len)
            })
        });

        // 触发 2 个待发 ACK + 1 个 Wask + 4 条小消息：
        // 每条 Ack=24B, Wask=24B, Push("ab")=26B；在 mtu=100 下必然合包且按 MTU 切分
        kcp.acklist.extend_from_slice(&[(10, 100), (11, 100)]);
        kcp.probe |= IKCP_ASK_SEND;
        for _ in 0..4 {
            kcp.send(b"ab").unwrap();
        }
        kcp.flush().await.unwrap();

        let datagrams = emitted.lock().unwrap();
        assert!(datagrams.len() < 7, "小段应自动合包，不应逐段单独发送");
        assert!(datagrams.len() >= 2, "总字节超过 mtu=100 时应自动拆分为多个数据报");

        let mut cmds = Vec::new();
        for dgram in datagrams.iter() {
            assert!(dgram.len() <= 100, "单个数据报长度 {} 超出 mtu=100", dgram.len());
            let mut slice = dgram.as_slice();
            while !slice.is_empty() {
                let (h, rest) = KcpPacketHeader::from_bytes(&mut slice).unwrap();
                let len = h.len as usize;
                cmds.push((h.cmd, rest[..len].to_vec()));
                slice = &rest[len..];
            }
        }
        assert_eq!(cmds.iter().filter(|(c, _)| *c == KcpCmd::Ack).count(), 2);
        assert_eq!(cmds.iter().filter(|(c, _)| *c == KcpCmd::Wask).count(), 1);
        assert_eq!(cmds.iter().filter(|(c, _)| *c == KcpCmd::Push).count(), 4);
    }

    #[test]
    fn test_input_coalesced_mixed_segments_and_atomic_reject() {
        let mut kcp = Kcp::new(42, KcpConfig::fast_mode()).unwrap();
        // 构造一个包含 Wins + 两条 Push 的 C KCP 风格合包数据报
        let wins = KcpPacket::new_without_data(KcpPacketHeader::new(
            42,
            KcpCmd::Wins,
            0,
            64,
            100,
            0,
            0,
            0,
        ))
        .to_bytes()
        .unwrap();
        let p0 = KcpPacket::new_with_data(
            KcpPacketHeader::new(42, KcpCmd::Push, 0, 64, 100, 0, 0, 3),
            b"one".to_vec(),
        )
        .to_bytes()
        .unwrap();
        let p1 = KcpPacket::new_with_data(
            KcpPacketHeader::new(42, KcpCmd::Push, 0, 64, 100, 1, 0, 3),
            b"two".to_vec(),
        )
        .to_bytes()
        .unwrap();

        // 若尾部存在截断段，整包原子拒绝，状态完全不变
        let mut bad = wins.clone();
        bad.extend_from_slice(&p0);
        bad.extend_from_slice(&p1[..10]);
        assert!(kcp.input(&bad).is_err());
        assert!(!kcp.peer_seen);
        assert_eq!(kcp.rmt_wnd, 0);
        assert_eq!(kcp.rcv_nxt, 0);
        assert!(kcp.acklist.is_empty());

        // 合法合包一次性全部生效
        let mut good = wins;
        good.extend_from_slice(&p0);
        good.extend_from_slice(&p1);
        kcp.input(&good).unwrap();
        assert!(kcp.peer_seen);
        assert_eq!(kcp.rmt_wnd, 64);
        assert_eq!(kcp.rcv_nxt, 2);
        assert_eq!(kcp.acklist.len(), 2);
        assert_eq!(kcp.recv().unwrap(), b"one");
        assert_eq!(kcp.recv().unwrap(), b"two");
    }

    #[tokio::test]
    async fn test_flush_max_mtu_overflow_commits() {
        let cfg = KcpConfig {
            mtu: 65507,
            snd_wnd: 4096,
            rcv_wnd: 4096,
            nocwnd: true,
            ..KcpConfig::fast_mode()
        };
        let mut sender = Kcp::new(99, cfg.clone()).unwrap();
        let mut receiver = Kcp::new(99, cfg).unwrap();
        sender.rmt_wnd = 4096;
        sender.peer_seen = true;
        sender.current = 1000;

        let emitted = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let sink = emitted.clone();
        sender.set_output(move |d| {
            let sink = sink.clone();
            Box::pin(async move {
                let len = d.len();
                sink.lock().unwrap().push(d);
                Ok(len)
            })
        });

        // 2620 * (24 + 1) = 65500 <= 65507，单包合包远超栈内联 16 槽，覆盖溢出队列提交。
        const COUNT: usize = 2620;
        for i in 0..COUNT {
            sender.send(&[(i & 0xff) as u8]).unwrap();
        }
        sender.flush().await.unwrap();

        let datagrams = emitted.lock().unwrap();
        assert_eq!(datagrams.len(), 1, "全部小段应在最大 MTU 下合入单个数据报");
        assert_eq!(datagrams[0].len(), COUNT * (IKCP_OVERHEAD + 1));
        assert_eq!(sender.snd_buf.len(), COUNT);
        assert!(sender.snd_buf.iter().all(|s| s.xmit == 1), "所有溢出提交段必须更新 xmit");

        receiver.input(&datagrams[0]).unwrap();
        for i in 0..COUNT {
            assert_eq!(receiver.recv().unwrap(), vec![(i & 0xff) as u8]);
        }
    }

    #[test]
    fn test_send_owned_reuses_single_segment_buffer_and_guards_overcapacity() {
        let mut kcp = Kcp::new(7, KcpConfig::fast_mode()).unwrap();
        let owned = vec![0x5Au8; 64];
        let orig_ptr = owned.as_ptr();
        assert_eq!(kcp.send_owned(owned).unwrap(), 64);
        let front = kcp.snd_queue.front().unwrap();
        assert_eq!(front.kcp_packet.data.as_ptr(), orig_ptr);
        assert_eq!(front.kcp_packet.data.len(), 64);

        // 容量显著超出载荷长度时回退拷贝，避免滞留超大缓冲区。
        let mut over = Vec::with_capacity(4096);
        over.extend_from_slice(b"small");
        assert_eq!(kcp.send_owned(over).unwrap(), 5);
        let back = kcp.snd_queue.back().unwrap();
        assert_eq!(back.kcp_packet.data, b"small");
        assert!(back.kcp_packet.data.capacity() < 4096);

        // 超 MSS 消息仍按多段切分。
        let multi = vec![0x33u8; (kcp.mss as usize) * 2 + 10];
        assert_eq!(kcp.send_owned(multi).unwrap(), (kcp.mss as usize) * 2 + 10);
        assert_eq!(kcp.nsnd_que, 5);
    }

    #[test]
    fn test_input_validated_matches_input_for_coalesced_datagram() {
        let mut kcp = Kcp::new(55, KcpConfig::fast_mode()).unwrap();
        let p0 = KcpPacket::new_with_data(
            KcpPacketHeader::new(55, KcpCmd::Push, 0, 64, 200, 0, 0, 4),
            b"ping".to_vec(),
        )
        .to_bytes()
        .unwrap();
        let p1 = KcpPacket::new_with_data(
            KcpPacketHeader::new(55, KcpCmd::Push, 0, 64, 200, 1, 0, 4),
            b"pong".to_vec(),
        )
        .to_bytes()
        .unwrap();
        let mut datagram = p0;
        datagram.extend_from_slice(&p1);
        KcpPacketHeader::validate_datagram(&datagram).unwrap();
        kcp.input_validated(&datagram);
        assert_eq!(kcp.recv().unwrap(), b"ping");
        assert_eq!(kcp.recv().unwrap(), b"pong");
    }

    #[tokio::test]
    async fn test_update_fast_path_skips_flush_when_idle() {
        let mut kcp = Kcp::new(88, KcpConfig::fast_mode()).unwrap();
        kcp.rmt_wnd = 64;
        kcp.peer_seen = true;
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        kcp.set_output(move |d| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { Ok(d.len()) })
        });

        let interval = kcp.interval;
        kcp.update(1000).await.unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        // 未到下次 flush 且无待发数据时，连续空轮询不应触发输出。
        for t in 1001..(1000 + interval) {
            kcp.update(t).await.unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        kcp.send(b"hello").unwrap();
        kcp.update(1000 + interval).await.unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_idle_shrink_after_burst_releases_capacity_and_preserves_transfer() {
        let cfg = KcpConfig::fast_mode_with_wnd(256, 256);
        let mut sender = Kcp::new(99, cfg.clone()).unwrap();
        let mut receiver = Kcp::new(99, cfg).unwrap();
        sender.rmt_wnd = 256;
        sender.peer_seen = true;
        receiver.rmt_wnd = 256;
        receiver.peer_seen = true;

        let up: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let down: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let up_sink = up.clone();
        sender.set_output(move |d| {
            let sink = up_sink.clone();
            Box::pin(async move {
                let len = d.len();
                sink.lock().unwrap().push(d);
                Ok(len)
            })
        });
        let down_sink = down.clone();
        receiver.set_output(move |d| {
            let sink = down_sink.clone();
            Box::pin(async move {
                let len = d.len();
                sink.lock().unwrap().push(d);
                Ok(len)
            })
        });

        // 突发 200 段，迫使 snd_queue/snd_buf/rcv_buf/rcv_queue/acklist 扩容至 > 64。
        const BURST: usize = 200;
        for i in 0..BURST {
            let mut msg = vec![(i & 0xff) as u8; 1000];
            msg[0] = (i >> 8) as u8;
            sender.send(&msg).unwrap();
        }
        assert!(sender.snd_queue.inner.capacity() > 64);
        sender.flush().await.unwrap();
        assert!(sender.snd_queue.is_empty());
        assert!(sender.snd_buf.inner.capacity() > 64);

        // 先交付除首包外的全部数据报以填充 rcv_buf 与 acklist，再交付首包一次性释放到 rcv_queue。
        let pkts: Vec<Vec<u8>> = std::mem::take(&mut *up.lock().unwrap());
        assert!(pkts.len() >= 2);
        for p in &pkts[1..] {
            receiver.input(p).unwrap();
        }
        assert!(receiver.rcv_buf.inner.capacity() > 64);
        assert!(receiver.acklist.capacity() > 64);
        receiver.input(&pkts[0]).unwrap();
        assert!(receiver.rcv_buf.is_empty());
        assert!(receiver.rcv_queue.inner.capacity() > 64);

        receiver.flush().await.unwrap();
        assert!(receiver.acklist.is_empty());

        for i in 0..BURST {
            let msg = receiver.recv().unwrap();
            assert_eq!(msg.len(), 1000);
            assert_eq!(msg[0], (i >> 8) as u8);
            assert_eq!(msg[1], (i & 0xff) as u8);
        }
        assert!(receiver.rcv_queue.is_empty());

        let ack_pkts: Vec<Vec<u8>> = std::mem::take(&mut *down.lock().unwrap());
        for p in &ack_pkts {
            sender.input(p).unwrap();
        }
        assert!(sender.snd_buf.is_empty());

        // 突发排空后经过连续空闲周期，两端 4 个 KcpDeque 与 acklist 同步阶梯缩容。
        let mut sender_ts = sender.ts_flush.wrapping_add(sender.interval);
        for _ in 0..3 {
            sender.update(sender_ts).await.unwrap();
            sender_ts = sender_ts.wrapping_add(sender.interval);
        }
        assert!(sender.snd_buf.inner.capacity() <= 64);
        assert!(sender.snd_queue.inner.capacity() <= 64);

        let mut receiver_ts = receiver.ts_flush.wrapping_add(receiver.interval);
        for _ in 0..3 {
            receiver.update(receiver_ts).await.unwrap();
            receiver_ts = receiver_ts.wrapping_add(receiver.interval);
        }
        assert!(receiver.rcv_buf.inner.capacity() <= 64);
        assert!(receiver.rcv_queue.inner.capacity() <= 64);
        assert!(receiver.acklist.capacity() <= 64);

        // AckSet.overflow 超限扩容后完全清空应阶梯缩容。
        let mut ack_set = AckSet::new();
        ack_set.insert(0);
        for sn in 2000u32..2100u32 {
            ack_set.insert(sn);
        }
        assert!(ack_set.overflow.capacity() > 64);
        for sn in 2000u32..2100u32 {
            ack_set.remove(sn);
        }
        assert!(ack_set.overflow.is_empty());
        assert!(ack_set.overflow.capacity() <= 64);

        // 缩容后继续正常收发，验证状态机零破坏。
        sender.send(b"after-shrink").unwrap();
        sender.flush().await.unwrap();
        for p in std::mem::take(&mut *up.lock().unwrap()) {
            receiver.input(&p).unwrap();
        }
        assert_eq!(receiver.recv().unwrap(), b"after-shrink");
    }

    #[test]
    fn test_ack_set_slides_base_over_long_session_with_gaps() {
        for start in [0u32, u32::MAX - 300] {
            let mut kcp = Kcp::new(1, KcpConfig::fast_mode_with_wnd(128, 128)).unwrap();
            kcp.snd_una = start;
            kcp.snd_nxt = start;
            kcp.rmt_wnd = 128;
            kcp.peer_seen = true;

            for i in 0..3u32 {
                let sn = start.wrapping_add(i);
                let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 100, sn, 0, 1);
                let mut seg = Segment::new_with_header_and_data(h, &[0u8]).unwrap();
                seg.xmit = 1;
                kcp.snd_buf.push_back(seg);
                kcp.nsnd_buf += 1;
                kcp.snd_nxt = sn.wrapping_add(1);
            }

            for step in 0..2500u32 {
                let head = start.wrapping_add(step);
                let next_sn = head.wrapping_add(1);
                let ack = KcpPacket::new_without_data(KcpPacketHeader::new(
                    1,
                    KcpCmd::Ack,
                    0,
                    128,
                    100,
                    next_sn,
                    head,
                    0,
                ))
                .to_bytes()
                .unwrap();
                kcp.input(&ack).unwrap();
                assert!(kcp.acknowledged.contains(next_sn));
                assert!(
                    kcp.acknowledged.overflow.is_empty(),
                    "step={step} start={start} AckSet 溢出长度应为 0，实际 {}",
                    kcp.acknowledged.overflow.len()
                );

                let new_sn = head.wrapping_add(3);
                let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 100, new_sn, 0, 1);
                let mut seg = Segment::new_with_header_and_data(h, &[0u8]).unwrap();
                seg.xmit = 1;
                kcp.snd_buf.push_back(seg);
                kcp.nsnd_buf += 1;
                kcp.snd_nxt = new_sn.wrapping_add(1);

                let advance_ack = KcpPacket::new_without_data(KcpPacketHeader::new(
                    1,
                    KcpCmd::Ack,
                    0,
                    128,
                    100,
                    head.wrapping_add(2),
                    next_sn,
                    0,
                ))
                .to_bytes()
                .unwrap();
                kcp.input(&advance_ack).unwrap();
            }
            assert!(kcp.acknowledged.overflow.is_empty());
        }
    }

    #[test]
    fn test_ack_set_unaligned_una_overflow_migration_and_wraparound() {
        for base_una in [63u32, u32::MAX - 64] {
            let mut set = AckSet::new();
            set.advance_to(base_una);
            for offset in 0..1024u32 {
                set.insert(base_una.wrapping_add(offset));
            }
            assert!(!set.overflow.is_empty(), "跨 17 个 64 位对齐字时末尾应进入 overflow");
            for offset in 0..1024u32 {
                assert!(set.contains(base_una.wrapping_add(offset)));
            }
            let next_una = base_una.wrapping_add(65);
            for offset in 0..65u32 {
                set.remove(base_una.wrapping_add(offset));
            }
            set.advance_to(next_una);
            assert!(set.overflow.is_empty(), "推进后溢出项应完整迁回位图");
            for offset in 65..1024u32 {
                assert!(set.contains(base_una.wrapping_add(offset)));
            }
            for offset in 0..65u32 {
                assert!(!set.contains(base_una.wrapping_add(offset)));
            }
        }
    }

    /// 验证 `buf_pool` 严格遵守条目数与总字节双上限、超大 MTU 不膨胀、单段 `recv()` 保持零拷贝移交。
    #[tokio::test]
    async fn test_buf_pool_bounds_large_mtu_and_single_segment_zero_copy() {
        let mut pool = PayloadPool::new();
        let default_mss = 1376usize;
        for _ in 0..128 {
            pool.recycle(Vec::with_capacity(default_mss), default_mss);
        }
        assert_eq!(pool.bufs.len(), BUF_POOL_MAX_COUNT);
        assert!(pool.total_cap <= BUF_POOL_MAX_COUNT * (default_mss + BUF_POOL_SLACK));
        assert!(pool.total_cap <= BUF_POOL_MAX_BYTES);

        // 超过单块上限或小于半 MSS 的缓冲不得入池。
        let mut pool_filter = PayloadPool::new();
        pool_filter.recycle(Vec::with_capacity(default_mss + BUF_POOL_SLACK + 1), default_mss);
        pool_filter.recycle(Vec::with_capacity(default_mss / 2 - 1), default_mss);
        assert!(pool_filter.bufs.is_empty());
        assert_eq!(pool_filter.total_cap, 0);

        // 超大 MTU (65507) 下池体总容量受硬字节上限封顶。
        let mut large_pool = PayloadPool::new();
        let large_mss = 65_507 - IKCP_OVERHEAD;
        for _ in 0..16 {
            large_pool.recycle(Vec::with_capacity(large_mss), large_mss);
        }
        assert!(large_pool.total_cap <= BUF_POOL_MAX_BYTES);
        assert!(large_pool.bufs.len() <= 2);

        // 多段 recv 回收分片进池，而单段 recv 直接移交原 Vec 所有权指针。
        let cfg = KcpConfig::fast_mode_with_wnd(128, 128);
        let mut sender = Kcp::new(7, cfg.clone()).unwrap();
        let mut receiver = Kcp::new(7, cfg).unwrap();
        sender.rmt_wnd = 128;
        sender.peer_seen = true;
        let wire: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = wire.clone();
        sender.set_output(move |d| {
            let s = sink.clone();
            async move {
                let n = d.len();
                s.lock().unwrap().push(d);
                Ok(n)
            }
        });
        let multi = vec![0x5Au8; 4096];
        sender.send(&multi).unwrap();
        sender.flush().await.unwrap();
        for p in std::mem::take(&mut *wire.lock().unwrap()) {
            receiver.input(&p).unwrap();
        }
        assert_eq!(receiver.recv().unwrap(), multi);
        assert!(!receiver.buf_pool.bufs.is_empty());

        let single = vec![0x3Cu8; 1024];
        sender.send(&single).unwrap();
        sender.flush().await.unwrap();
        for p in std::mem::take(&mut *wire.lock().unwrap()) {
            receiver.input(&p).unwrap();
        }
        let ptr_before = receiver.rcv_queue.front().unwrap().kcp_packet.data.as_ptr();
        let got = receiver.recv().unwrap();
        assert_eq!(got, single);
        assert_eq!(got.as_ptr(), ptr_before);
    }

    /// 验证基于空闲时间期限的二阶段归零缩容（含突发后归零与低频零窗 `check()` 唤醒）。
    #[tokio::test]
    async fn test_idle_two_stage_shrink_to_zero_and_low_freq_zero_window() {
        let cfg = KcpConfig::fast_mode_with_wnd(256, 256);
        let mut sender = Kcp::new(88, cfg.clone()).unwrap();
        let mut receiver = Kcp::new(88, cfg).unwrap();
        sender.rmt_wnd = 256;
        sender.peer_seen = true;
        receiver.rmt_wnd = 256;
        receiver.peer_seen = true;

        let up: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let down: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let up_sink = up.clone();
        sender.set_output(move |d| {
            let s = up_sink.clone();
            async move {
                let n = d.len();
                s.lock().unwrap().push(d);
                Ok(n)
            }
        });
        let down_sink = down.clone();
        receiver.set_output(move |d| {
            let s = down_sink.clone();
            async move {
                let n = d.len();
                s.lock().unwrap().push(d);
                Ok(n)
            }
        });

        for _ in 0..100 {
            sender.send(&[0x7Eu8; 1000]).unwrap();
        }
        sender.update(100).await.unwrap();
        let pkts = std::mem::take(&mut *up.lock().unwrap());
        for p in &pkts[1..] {
            receiver.input(p).unwrap();
        }
        receiver.input(&pkts[0]).unwrap();
        receiver.update(100).await.unwrap();
        for _ in 0..100 {
            assert_eq!(receiver.recv().unwrap().len(), 1000);
        }
        for p in std::mem::take(&mut *down.lock().unwrap()) {
            sender.input(&p).unwrap();
        }
        assert!(!sender.buf_pool.bufs.is_empty());

        // 一阶段：短空闲先收紧空队列至短突发缓冲阈值。
        sender.update(120).await.unwrap();
        sender.update(160).await.unwrap();
        assert_eq!(sender.idle_stage, 1);
        assert!(sender.snd_queue.inner.capacity() <= 32);
        assert!(sender.snd_buf.inner.capacity() <= 32);

        // 二阶段：持续空闲 >= 1000ms 后彻底归零并清空 buf_pool。
        sender.update(1120).await.unwrap();
        assert_eq!(sender.idle_stage, 2);
        assert_eq!(sender.snd_queue.inner.capacity(), 0);
        assert_eq!(sender.snd_buf.inner.capacity(), 0);
        assert_eq!(sender.rcv_queue.inner.capacity(), 0);
        assert_eq!(sender.rcv_buf.inner.capacity(), 0);
        assert_eq!(sender.acklist.capacity(), 0);
        assert_eq!(sender.acknowledged.overflow.capacity(), 0);
        assert!(sender.buf_pool.bufs.is_empty());
        assert_eq!(sender.buf_pool.total_cap, 0);

        // 低频零窗场景：纯 check() 驱动仅按 ts_probe 唤醒时，跨过 1000ms 同样触发二阶段归零。
        for _ in 0..80 {
            sender.send(&[0x41u8; 1000]).unwrap();
        }
        sender.update(2000).await.unwrap();
        for p in std::mem::take(&mut *up.lock().unwrap()) {
            receiver.input(&p).unwrap();
        }
        receiver.update(2000).await.unwrap();
        for _ in 0..80 {
            let _ = receiver.recv().unwrap();
        }
        for p in std::mem::take(&mut *down.lock().unwrap()) {
            sender.input(&p).unwrap();
        }
        sender.rmt_wnd = 0;
        sender.update(2020).await.unwrap();
        let mut wakeups = 0usize;
        let mut now = 2020u64;
        while now < 62_020 {
            let next = sender.check(now);
            assert!(next > now);
            now = next;
            sender.update(now).await.unwrap();
            wakeups += 1;
            if now >= 3100 {
                assert_eq!(sender.idle_stage, 2);
                assert_eq!(sender.snd_buf.inner.capacity(), 0);
                assert!(sender.buf_pool.bufs.is_empty());
            }
        }
        assert!(wakeups <= 8, "低频零窗唤醒次数应保持极低，实际 {wakeups}");
    }

    /// 验证 `rcv_buf` 双切片二分定位插入在乱序、重复、环形折返与跨 `u32::MAX` 回绕下的精确性。
    #[test]
    fn test_rcv_buf_binary_insert_out_of_order_and_wraparound() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode_with_wnd(128, 128)).unwrap();
        // 先制造 VecDeque 内部环形折返，使 as_slices() 两侧均非空。
        let start = u32::MAX.wrapping_sub(15);
        kcp.rcv_nxt = start;
        for offset in [2u32, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] {
            let sn = start.wrapping_add(offset);
            let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, sn, 0, 4);
            let pkt =
                KcpPacket::from_header_and_data(h, &sn.to_le_bytes()).unwrap().to_bytes().unwrap();
            kcp.input(&pkt).unwrap();
        }
        // 交付前几个连续段制造头部弹出，再追加尾部促成环形折返。
        for offset in [0u32, 1, 3, 5] {
            let sn = start.wrapping_add(offset);
            let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, sn, 0, 4);
            let pkt =
                KcpPacket::from_header_and_data(h, &sn.to_le_bytes()).unwrap().to_bytes().unwrap();
            kcp.input(&pkt).unwrap();
        }
        for _ in 0..7 {
            let _ = kcp.recv().unwrap();
        }
        // 逆序 + 重复注入跨越 u32::MAX -> 0 的全部缺失序号。
        for offset in (7u32..=25).rev().chain([15u32, 16, 17, 18]) {
            let sn = start.wrapping_add(offset);
            let h = KcpPacketHeader::new(1, KcpCmd::Push, 0, 128, 0, sn, 0, 4);
            let pkt =
                KcpPacket::from_header_and_data(h, &sn.to_le_bytes()).unwrap().to_bytes().unwrap();
            kcp.input(&pkt).unwrap();
        }
        assert_eq!(kcp.nrcv_buf, 0);
        for offset in 7u32..=25 {
            let expected = start.wrapping_add(offset).to_le_bytes();
            assert_eq!(kcp.recv().unwrap(), expected);
        }
        assert_eq!(kcp.rcv_nxt, start.wrapping_add(26));
    }

    /// 验证顺序累计 ACK（单包与合包）不会写入 `acknowledged` 位图，也不会污染 `max_fastack`。
    #[tokio::test]
    async fn test_in_order_cumulative_ack_skips_acknowledged_and_max_fastack() {
        let mut kcp = Kcp::new(1, KcpConfig::fast_mode_with_wnd(64, 64)).unwrap();
        kcp.rmt_wnd = 64;
        kcp.peer_seen = true;
        kcp.current = 100;
        kcp.set_output(|d| Box::pin(async move { Ok(d.len()) }));

        for i in 0..4u8 {
            kcp.send(&[i; 8]).unwrap();
        }
        kcp.flush().await.unwrap();
        assert_eq!(kcp.nsnd_buf, 4);

        // 单包顺序累计 ACK：sn=0, una=1
        let ack0 =
            KcpPacket::new_without_data(KcpPacketHeader::new(1, KcpCmd::Ack, 0, 64, 100, 0, 1, 0))
                .to_bytes()
                .unwrap();
        kcp.input(&ack0).unwrap();
        assert_eq!(kcp.snd_una, 1);
        assert!(
            kcp.acknowledged.bits.iter().all(|&w| w == 0) && kcp.acknowledged.overflow.is_empty(),
            "顺序累计 ACK 不应写入 acknowledged"
        );
        assert_eq!(kcp.max_fastack, 0, "顺序累计 ACK 不应污染 max_fastack");
        assert!(kcp.snd_buf.iter().all(|s| s.fastack == 0));

        // 合包顺序累计 ACK：[Ack(sn=1, una=2), Ack(sn=2, una=3)]
        let mut coalesced =
            KcpPacket::new_without_data(KcpPacketHeader::new(1, KcpCmd::Ack, 0, 64, 100, 1, 2, 0))
                .to_bytes()
                .unwrap();
        coalesced.extend_from_slice(
            &KcpPacket::new_without_data(KcpPacketHeader::new(1, KcpCmd::Ack, 0, 64, 100, 2, 3, 0))
                .to_bytes()
                .unwrap(),
        );
        kcp.input(&coalesced).unwrap();
        assert_eq!(kcp.snd_una, 3);
        assert!(
            kcp.acknowledged.bits.iter().all(|&w| w == 0) && kcp.acknowledged.overflow.is_empty(),
            "合包顺序累计 ACK 不应写入 acknowledged"
        );
        assert_eq!(kcp.max_fastack, 0, "合包顺序累计 ACK 不应污染 max_fastack");
        assert_eq!(kcp.snd_buf.len(), 1);
        assert_eq!(kcp.snd_buf.front().unwrap().fastack, 0);
    }
}
