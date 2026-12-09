//! Criterion 真实 UDP 回环吞吐基准：KCP 在 0% / 0.1% / 1% / 5% / 10% 丢包环境下的传输吞吐。
//!
//! 测量模型：
//! - 5 档场景：0% (50 MiB)、0.1% (10 MiB)、1% (10 MiB)、5% (10 MiB)、10% (10 MiB)
//! - 使用真实 `127.0.0.1` UDP socket 收发与真实墙钟时间戳（`current_millis()`）
//! - 协议配置：发送端 `interval=1ms`、接收端 `interval=0ms`，`fast_mode_with_wnd(256, 256)`
//!   （`mtu=1400`、`mss=1372`、`nodelay=true`、`fastresend=2`、`nocwnd=true`），按 `mss` 切分单段载荷
//! - 双向对称独立随机丢包在应用发包侧注入，逐消息校验字节完整性并等待发送队列完全确认排空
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

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use kcp_ovo::config::KcpConfig;
use kcp_ovo::core::kcp::Kcp;
use kcp_ovo::error::{IncompleteDataType, KcpError};
use kcp_ovo::helper::current_millis;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::time::{MissedTickBehavior, interval, timeout};

const MIB: usize = 1024 * 1024;
const BENCH_SND_WND: u16 = 256;
const BENCH_RCV_WND: u16 = 256;
const CONV: u32 = 0x1122_3344;
const SEED: u64 = 0x4b43_505f_5448_5250;
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(30);
const UDP_BUF_SIZE: usize = 2048;

const SCENARIOS: [(&str, f64, usize); 5] = [
    ("single_stream_50mb_loopback", 0.0, 50 * MIB),
    ("loss_0.1pct_10mib", 0.001, 10 * MIB),
    ("loss_1pct_10mib", 0.01, 10 * MIB),
    ("loss_5pct_10mib", 0.05, 10 * MIB),
    ("loss_10pct_10mib", 0.10, 10 * MIB),
];

struct LinkState {
    loss: f64,
    rng: StdRng,
    sent_packets: u64,
    dropped_packets: u64,
    sent_bytes: u64,
}

impl LinkState {
    fn new(loss: f64, seed: u64) -> Self {
        Self {
            loss,
            rng: StdRng::seed_from_u64(seed),
            sent_packets: 0,
            dropped_packets: 0,
            sent_bytes: 0,
        }
    }

    fn should_drop(&mut self, len: usize) -> bool {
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
        let payload_mib = payload_len as f64 / MIB as f64;
        let wire_amp = self.up_bytes as f64 / payload_len as f64;
        println!(
            "[{id}] payload={payload_mib:.1}MiB up_pkts={}(drop={}) down_pkts={}(drop={}) wire_amp={wire_amp:.4}x",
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
    let (sender, up_state) = build_loopback_peer(sender_cfg, sender_sock.clone(), loss, SEED);
    let (receiver, down_state) =
        build_loopback_peer(receiver_cfg, receiver_sock.clone(), loss, SEED ^ 0x9e37_79b9);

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

fn bench_kcp_throughput(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let mut group = c.benchmark_group("kcp_loopback_throughput");
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(5));

    for (id, loss, size) in SCENARIOS {
        group.throughput(Throughput::Bytes(size as u64));
        let payload =
            Arc::new((0..size).map(|i| (i.wrapping_mul(31) ^ (i >> 8)) as u8).collect::<Vec<u8>>());
        let mut reported = false;
        group.bench_function(id, |b| {
            b.to_async(&rt).iter(|| {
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

criterion_group!(benches, bench_kcp_throughput);
criterion_main!(benches);
