//! Criterion 真实 UDP 回环吞吐基准：KCP 在多档丢包环境下的传输吞吐。
//!
//! 测量模型：
//! - 常规 5 档（`kcp_loopback_throughput`）：0% (50 MiB)、0.1% / 1% / 5% / 10% (各 10 MiB)
//! - 极端 3 档（`kcp_loopback_extreme_loss`）：30% (10 MiB)、50% (5 MiB)、70% (64 KiB)，使用
//!   `SamplingMode::Flat` 并将 `dead_link` 设为 200（70% 丢包下默认 20 次极易数学触发死链）
//! - 使用真实 `127.0.0.1` UDP socket 收发与真实墙钟时间戳（`current_millis()`）
//! - 协议配置：发送端 `interval=1ms`、接收端 `interval=0ms`，`fast_mode_with_wnd(256, 256)`
//!   （`mtu=1400`、`mss=1372`、`nodelay=true`、`fastresend=2`、`nocwnd=true`），按 `mss` 切分单段载荷
//! - 每次迭代先完成 1 字节无损建连握手（确立对端窗口与初始 RTT），再开启双向对称随机丢包并计时传输载荷
//! - Criterion 测量完整回环传输真实墙钟耗时与吞吐（MiB/s），预热首轮打印发包/丢包与带宽放大统计
//!
//! 运行：
//! ```bash
//! cargo bench --bench kcp-throughput
//! ```

use std::hint::black_box;
use std::io::ErrorKind;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use criterion::{Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use kcp_ovo::config::KcpConfig;
use kcp_ovo::core::kcp::Kcp;
use kcp_ovo::error::{IncompleteDataType, KcpError};
use kcp_ovo::helper::current_millis;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::time::{MissedTickBehavior, interval, timeout};

const KIB: usize = 1024;
const MIB: usize = 1024 * 1024;
const BENCH_SND_WND: u16 = 256;
const BENCH_RCV_WND: u16 = 256;
const CONV: u32 = 0x1122_3344;
const SEED: u64 = 0x4b43_505f_5448_5250;
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(180);
const UDP_BUF_SIZE: usize = 2048;

const SCENARIOS: [(&str, f64, usize); 5] = [
    ("single_stream_50mb_loopback", 0.0, 50 * MIB),
    ("loss_0.1pct_10mib", 0.001, 10 * MIB),
    ("loss_1pct_10mib", 0.01, 10 * MIB),
    ("loss_5pct_10mib", 0.05, 10 * MIB),
    ("loss_10pct_10mib", 0.10, 10 * MIB),
];

const EXTREME_SCENARIOS: [(&str, f64, usize); 3] = [
    ("loss_30pct_10mib", 0.30, 10 * MIB),
    ("loss_50pct_5mib", 0.50, 5 * MIB),
    ("loss_70pct_64kib", 0.70, 64 * KIB),
];

struct LinkState {
    loss: f64,
    active: bool,
    rng: StdRng,
    sent_packets: u64,
    dropped_packets: u64,
    sent_bytes: u64,
}

impl LinkState {
    fn new(loss: f64, seed: u64) -> Self {
        Self {
            loss,
            active: false,
            rng: StdRng::seed_from_u64(seed),
            sent_packets: 0,
            dropped_packets: 0,
            sent_bytes: 0,
        }
    }

    fn start_measuring(&mut self) {
        self.active = true;
        self.sent_packets = 0;
        self.dropped_packets = 0;
        self.sent_bytes = 0;
    }

    fn should_drop(&mut self, len: usize) -> bool {
        if !self.active {
            return false;
        }
        self.sent_packets += 1;
        self.sent_bytes += len as u64;
        if self.loss > 0.0 && self.rng.random::<f64>() < self.loss {
            self.dropped_packets += 1;
            return true;
        }
        false
    }
}

#[derive(Debug, Clone, Copy)]
struct TransferStats {
    up_packets: u64,
    up_dropped: u64,
    up_bytes: u64,
    down_packets: u64,
    down_dropped: u64,
}

impl TransferStats {
    fn print_summary(&self, id: &str, payload_len: usize) {
        let size_label = if payload_len >= MIB {
            format!("{:.1}MiB", payload_len as f64 / MIB as f64)
        } else {
            format!("{:.1}KiB", payload_len as f64 / KIB as f64)
        };
        let wire_amp = self.up_bytes as f64 / payload_len as f64;
        println!(
            "[{id}] payload={size_label} up_pkts={}(drop={}) down_pkts={}(drop={}) wire_amp={wire_amp:.4}x",
            self.up_packets, self.up_dropped, self.down_packets, self.down_dropped,
        );
    }
}

async fn send_udp_with_retry(socket: &UdpSocket, data: &[u8]) -> Result<usize, KcpError> {
    for _ in 0..64 {
        match socket.send(data).await {
            Ok(n) => return Ok(n),
            Err(e) if e.raw_os_error() == Some(55) || e.kind() == ErrorKind::WouldBlock => {
                tokio::task::yield_now().await;
            },
            Err(e) => return Err(KcpError::from(e)),
        }
    }
    Err(KcpError::IoError("UDP loopback send retries exhausted".to_string()))
}

fn build_loopback_peer(
    cfg: KcpConfig,
    socket: Arc<UdpSocket>,
    loss: f64,
    seed: u64,
) -> (Kcp, Arc<Mutex<LinkState>>) {
    let mut kcp = Kcp::new(CONV, cfg).expect("valid bench KcpConfig");
    if loss >= 0.30 {
        kcp.dead_link = 200;
    }
    let state = Arc::new(Mutex::new(LinkState::new(loss, seed)));
    let state_clone = state.clone();
    kcp.set_output(move |data| {
        let socket = socket.clone();
        let state = state_clone.clone();
        async move {
            let len = data.len();
            if state.lock().unwrap().should_drop(len) {
                return Ok(len);
            }
            send_udp_with_retry(&socket, &data).await
        }
    });
    (kcp, state)
}

fn feed_sender(sender: &mut Kcp, payload: &[u8], sent: &mut usize, chunk_size: usize) {
    let queue_cap = (BENCH_SND_WND as usize) * 2;
    while *sent < payload.len() && sender.waitsnd() < queue_cap {
        let size = (payload.len() - *sent).min(chunk_size);
        sender.send(&payload[*sent..*sent + size]).expect("send succeeds");
        *sent += size;
    }
}

fn drain_receiver(receiver: &mut Kcp, payload: &[u8], recv_bytes: &mut usize, chunk_size: usize) {
    loop {
        match receiver.recv() {
            Ok(data) => {
                let expected_len = (payload.len() - *recv_bytes).min(chunk_size);
                assert_eq!(data.as_slice(), &payload[*recv_bytes..*recv_bytes + expected_len]);
                *recv_bytes += data.len();
            },
            Err(KcpError::QueueEmpty)
            | Err(KcpError::IncompleteData(IncompleteDataType::PayloadWaitForFrg)) => break,
            Err(err) => panic!("receive failed: {err}"),
        }
    }
}

fn drain_socket_input(socket: &UdpSocket, kcp: &mut Kcp, buf: &mut [u8], max_batch: usize) {
    for _ in 0..max_batch {
        match socket.try_recv(buf) {
            Ok(n) => kcp.input(&buf[..n]).expect("valid loopback packet"),
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) => panic!("loopback try_recv failed: {e}"),
        }
    }
}

async fn run_sender(
    mut sender: Kcp,
    sock: Arc<UdpSocket>,
    payload: Arc<Vec<u8>>,
    done_tx: oneshot::Sender<()>,
) {
    let chunk_size = sender.mss as usize;
    let mut sent = 0usize;
    let mut buf = [0u8; UDP_BUF_SIZE];
    let mut ticker = interval(Duration::from_millis(1));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    feed_sender(&mut sender, &payload, &mut sent, chunk_size);
    sender.update(current_millis()).await.expect("initial sender update");

    while sent < payload.len() || sender.waitsnd() > 0 {
        tokio::select! {
            biased;
            res = sock.recv(&mut buf) => {
                let n = res.expect("sender recv");
                sender.current = current_millis();
                sender.input(&buf[..n]).expect("sender input");
                drain_socket_input(&sock, &mut sender, &mut buf, 255);
            }
            _ = ticker.tick() => {}
        }
        feed_sender(&mut sender, &payload, &mut sent, chunk_size);
        sender.update(current_millis()).await.expect("sender update");
    }
    let _ = done_tx.send(());
}

async fn run_receiver(
    mut receiver: Kcp,
    sock: Arc<UdpSocket>,
    payload: Arc<Vec<u8>>,
    mut done_rx: oneshot::Receiver<()>,
) {
    let chunk_size = receiver.mss as usize;
    let mut recv_bytes = 0usize;
    let mut buf = [0u8; UDP_BUF_SIZE];
    let mut ticker = interval(Duration::from_millis(1));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            _ = &mut done_rx => {
                drain_receiver(&mut receiver, &payload, &mut recv_bytes, chunk_size);
                break;
            }
            res = sock.recv(&mut buf) => {
                let n = res.expect("receiver recv");
                receiver.input(&buf[..n]).expect("receiver input");
                drain_socket_input(&sock, &mut receiver, &mut buf, 127);
                drain_receiver(&mut receiver, &payload, &mut recv_bytes, chunk_size);
                receiver.update(current_millis()).await.expect("receiver update");
            }
            _ = ticker.tick() => {
                drain_receiver(&mut receiver, &payload, &mut recv_bytes, chunk_size);
                receiver.update(current_millis()).await.expect("receiver tick update");
            }
        }
    }
    assert_eq!(recv_bytes, payload.len(), "incomplete loopback payload");
}

async fn handshake_loopback(
    sender: &mut Kcp,
    receiver: &mut Kcp,
    sender_sock: &UdpSocket,
    receiver_sock: &UdpSocket,
) {
    let mut buf = [0u8; UDP_BUF_SIZE];
    sender.send(b"!").expect("handshake send");
    sender.update(current_millis()).await.expect("handshake sender update");

    loop {
        let n = receiver_sock.recv(&mut buf).await.expect("handshake receiver recv");
        receiver.input(&buf[..n]).expect("handshake receiver input");
        drain_socket_input(receiver_sock, receiver, &mut buf, 16);
        if matches!(receiver.recv(), Ok(msg) if msg == b"!") {
            receiver.update(current_millis()).await.expect("handshake receiver update");
            break;
        }
        receiver.update(current_millis()).await.expect("handshake receiver update");
    }

    while sender.waitsnd() > 0 {
        let n = sender_sock.recv(&mut buf).await.expect("handshake sender recv");
        sender.current = current_millis();
        sender.input(&buf[..n]).expect("handshake sender input");
        drain_socket_input(sender_sock, sender, &mut buf, 16);
    }
    drain_socket_input(receiver_sock, receiver, &mut buf, 16);
    drain_socket_input(sender_sock, sender, &mut buf, 16);
}

async fn transfer_loopback_once(loss: f64, payload: Arc<Vec<u8>>) -> TransferStats {
    let sender_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind sender"));
    let receiver_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind receiver"));
    let sender_addr = sender_sock.local_addr().expect("sender local_addr");
    let receiver_addr = receiver_sock.local_addr().expect("receiver local_addr");
    sender_sock.connect(receiver_addr).await.expect("connect sender");
    receiver_sock.connect(sender_addr).await.expect("connect receiver");

    let sender_cfg =
        KcpConfig { interval: 1, ..KcpConfig::fast_mode_with_wnd(BENCH_SND_WND, BENCH_RCV_WND) };
    let receiver_cfg =
        KcpConfig { interval: 0, ..KcpConfig::fast_mode_with_wnd(BENCH_SND_WND, BENCH_RCV_WND) };
    let (mut sender, up_state) = build_loopback_peer(sender_cfg, sender_sock.clone(), loss, SEED);
    let (mut receiver, down_state) =
        build_loopback_peer(receiver_cfg, receiver_sock.clone(), loss, SEED ^ 0x9e37_79b9);

    handshake_loopback(&mut sender, &mut receiver, &sender_sock, &receiver_sock).await;
    up_state.lock().unwrap().start_measuring();
    down_state.lock().unwrap().start_measuring();

    let (done_tx, done_rx) = oneshot::channel();
    let _keep_socks = (sender_sock.clone(), receiver_sock.clone());
    let recv_task = tokio::spawn(run_receiver(receiver, receiver_sock, payload.clone(), done_rx));
    let send_task = tokio::spawn(run_sender(sender, sender_sock, payload, done_tx));
    timeout(TRANSFER_TIMEOUT, async move {
        let (send_res, recv_res) = tokio::join!(send_task, recv_task);
        send_res.expect("sender task panicked");
        recv_res.expect("receiver task panicked");
    })
    .await
    .expect("loopback transfer timed out");
    drop(_keep_socks);

    let up = up_state.lock().unwrap();
    let down = down_state.lock().unwrap();
    TransferStats {
        up_packets: up.sent_packets,
        up_dropped: up.dropped_packets,
        up_bytes: up.sent_bytes,
        down_packets: down.sent_packets,
        down_dropped: down.dropped_packets,
    }
}

fn run_scenario_group(
    c: &mut Criterion,
    rt: &tokio::runtime::Runtime,
    group_name: &str,
    scenarios: &[(&str, f64, usize)],
    flat: bool,
) {
    let mut group = c.benchmark_group(group_name);
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(5));
    if flat {
        group.sampling_mode(SamplingMode::Flat);
        group.warm_up_time(Duration::from_millis(500));
    } else {
        group.warm_up_time(Duration::from_secs(1));
    }

    for &(id, loss, size) in scenarios {
        group.throughput(Throughput::Bytes(size as u64));
        let payload =
            Arc::new((0..size).map(|i| (i.wrapping_mul(31) ^ (i >> 8)) as u8).collect::<Vec<u8>>());
        let mut reported = false;
        group.bench_function(id, |b| {
            b.to_async(rt).iter(|| {
                let should_report = !reported;
                reported = true;
                let payload = payload.clone();
                async move {
                    let stats = transfer_loopback_once(loss, payload.clone()).await;
                    if should_report {
                        stats.print_summary(id, payload.len());
                    }
                    black_box(stats)
                }
            });
        });
    }

    group.finish();
}

fn bench_kcp_throughput(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    run_scenario_group(c, &rt, "kcp_loopback_throughput", &SCENARIOS, false);
    run_scenario_group(c, &rt, "kcp_loopback_extreme_loss", &EXTREME_SCENARIOS, true);
}

criterion_group!(benches, bench_kcp_throughput);
criterion_main!(benches);
