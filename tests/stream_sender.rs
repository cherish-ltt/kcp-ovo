#![cfg(feature = "stream")]

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::task::Poll;
use std::time::Duration;

thread_local! {
    static TRACK_LARGE_ALLOCS: Cell<bool> = const { Cell::new(false) };
    static LARGE_ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
}

struct TrackingAlloc;

unsafe impl GlobalAlloc for TrackingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() >= 1024 {
            let _ = TRACK_LARGE_ALLOCS.try_with(|flag| {
                if flag.get() {
                    let _ = LARGE_ALLOC_COUNT.try_with(|cnt| cnt.set(cnt.get() + 1));
                }
            });
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size >= 1024 {
            let _ = TRACK_LARGE_ALLOCS.try_with(|flag| {
                if flag.get() {
                    let _ = LARGE_ALLOC_COUNT.try_with(|cnt| cnt.set(cnt.get() + 1));
                }
            });
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: TrackingAlloc = TrackingAlloc;

use kcp_ovo::helper::{IKCP_OVERHEAD, KcpPacketHeader};
use kcp_ovo::stream::{CHANNEL_SIZE, KcpListener, KcpStream, StreamConfig};
use kcp_ovo::{KcpCmd, KcpConfig, KcpError, KcpResult};
use tokio::net::UdpSocket;
use tokio::time::timeout;

use common::stress::{RawHeader, push_packet, raw_packet};
use common::udp::UdpRelay;
use common::{Net, Rng};

const LIMIT: Duration = Duration::from_secs(10);

async fn pending(future: impl Future<Output = KcpResult<()>>) {
    tokio::pin!(future);
    assert!(
        std::future::poll_fn(|context| Poll::Ready(future.as_mut().poll(context)))
            .await
            .is_pending()
    );
}

async fn receive(socket: &UdpSocket, cmd: KcpCmd) -> (KcpPacketHeader, Vec<u8>, SocketAddr) {
    timeout(LIMIT, async {
        let mut buffer = vec![0; 65_535];
        loop {
            let (size, addr) = socket.recv_from(&mut buffer).await.unwrap();
            for (header, payload) in common::split_segments(&buffer[..size]) {
                if header.cmd == cmd {
                    return (header, payload, addr);
                }
            }
        }
    })
    .await
    .unwrap()
}

async fn acknowledge(socket: &UdpSocket, addr: SocketAddr, header: KcpPacketHeader, una: u32) {
    let ack = RawHeader {
        conv: header.conv,
        cmd: KcpCmd::Ack as u8,
        wnd: 128,
        sn: header.sn,
        ts: header.ts,
        una,
        ..RawHeader::default()
    };
    socket.send_to(&raw_packet(ack, &[]), addr).await.unwrap();
}

#[tokio::test]
async fn sender_handles_work_in_separate_tasks_and_dropping_them_keeps_owner_open() {
    timeout(LIMIT, async {
        let mut listener = KcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut stream = KcpStream::connect(listener.local_addr()).await.unwrap();
        let sender = stream.sender();
        let outgoing = tokio::spawn(async move { sender.send(b"hello").await.unwrap() });
        let (message, peer) = listener.recv().await.unwrap();
        assert_eq!(message, b"hello");
        outgoing.await.unwrap();
        let sender = listener.sender();
        let reply = tokio::spawn(async move { sender.send_to(b"reply", peer).await.unwrap() });
        assert_eq!(stream.recv().await.unwrap(), b"reply");
        reply.await.unwrap();
        stream.send(b"owner still open").await.unwrap();
        assert_eq!(listener.recv().await.unwrap().0, b"owner still open");
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twenty_clients_and_multiple_producers_preserve_order_and_session_isolation() {
    const CLIENTS: usize = 20;
    const PRODUCERS: usize = 2;
    const MESSAGES: usize = 64;
    const LENGTH: usize = 512;
    timeout(LIMIT, async {
        let mut listener = KcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr();
        let replies = listener.sender();
        let server = tokio::spawn(async move {
            let mut next = HashMap::new();
            let mut peers = HashMap::new();
            let mut received_bytes = 0;
            for _ in 0..CLIENTS * PRODUCERS * MESSAGES {
                let (message, peer) = listener.recv().await.unwrap();
                assert_eq!(message.len(), LENGTH);
                received_bytes += message.len();
                let client = message[0] as usize;
                let producer = message[1] as usize;
                let sequence = message[2] as usize;
                assert!(client < CLIENTS && producer < PRODUCERS);
                assert_eq!(*peers.entry(client).or_insert(peer), peer);
                let expected = next.entry((client, producer)).or_insert(0);
                assert_eq!(sequence, *expected);
                *expected += 1;
                let reply = replies.clone();
                tokio::spawn(async move { reply.send_to(&message, peer).await.unwrap() })
                    .await
                    .unwrap();
            }
            for peer in peers.values() {
                replies.drain_to(*peer, LIMIT).await.unwrap();
            }
            assert!(received_bytes >= 1024 * 1024);
            listener
        });
        let mut clients = tokio::task::JoinSet::new();
        for client_id in 0..CLIENTS {
            clients.spawn(async move {
                let mut client = KcpStream::connect(address).await.unwrap();
                let mut producers = tokio::task::JoinSet::new();
                for producer in 0..PRODUCERS {
                    let sender = client.sender();
                    producers.spawn(async move {
                        let mut random = Rng::new((client_id * PRODUCERS + producer + 1) as u64);
                        for sequence in 0..MESSAGES {
                            let mut payload = random.bytes(LENGTH);
                            payload[..3].copy_from_slice(&[
                                client_id as u8,
                                producer as u8,
                                sequence as u8,
                            ]);
                            sender.send(&payload).await.unwrap();
                        }
                        sender.drain(LIMIT).await.unwrap();
                    });
                }
                let mut next = [0; PRODUCERS];
                let mut random = [
                    Rng::new((client_id * PRODUCERS + 1) as u64),
                    Rng::new((client_id * PRODUCERS + 2) as u64),
                ];
                for _ in 0..PRODUCERS * MESSAGES {
                    let received = client.recv().await.unwrap();
                    let producer = received[1] as usize;
                    assert!(producer < PRODUCERS);
                    let mut expected = random[producer].bytes(LENGTH);
                    expected[..3].copy_from_slice(&[
                        client_id as u8,
                        producer as u8,
                        next[producer],
                    ]);
                    assert_eq!(received, expected);
                    next[producer] += 1;
                }
                while let Some(result) = producers.join_next().await {
                    result.unwrap();
                }
                client.drain(LIMIT).await.unwrap();
                client
            });
        }
        let listener = server.await.unwrap();
        let mut owners = Vec::new();
        while let Some(result) = clients.join_next().await {
            owners.push(result.unwrap());
        }
        drop((owners, listener));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn full_fifo_keeps_receiving_and_excludes_cancelled_and_post_barrier_sends() {
    timeout(LIMIT, async {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut client = KcpStream::connect(peer.local_addr().unwrap()).await.unwrap();
        let sender = client.sender();
        sender.send(b"before").await.unwrap();
        let barrier = sender.drain(LIMIT);
        tokio::pin!(barrier);
        pending(&mut barrier).await;
        let (first, message, address) = receive(&peer, KcpCmd::Push).await;
        assert_eq!(message, b"before");
        for sequence in 0..CHANNEL_SIZE {
            sender.try_send(&[sequence as u8]).unwrap();
        }
        assert!(sender.try_send(b"full").is_err());
        let mut cancelled = Box::pin(sender.send(b"cancelled"));
        pending(&mut cancelled).await;
        drop(cancelled);
        let queued = sender.send(b"last");
        tokio::pin!(queued);
        pending(&mut queued).await;
        peer.send_to(&push_packet(first.conv, 0, b"receive while full"), address).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), b"receive while full");
        acknowledge(&peer, address, first, 1).await;
        barrier.await.unwrap();
        queued.await.unwrap();
        let mut next = 1;
        let mut pending = std::collections::VecDeque::new();
        let mut buffer = vec![0; 65_535];
        while next <= CHANNEL_SIZE + 1 {
            if pending.is_empty() {
                let (size, _) = peer.recv_from(&mut buffer).await.unwrap();
                pending.extend(
                    common::split_segments(&buffer[..size])
                        .into_iter()
                        .filter(|(h, _)| h.cmd == KcpCmd::Push),
                );
                continue;
            }
            let (header, payload) = pending.pop_front().unwrap();
            if header.sn < next as u32 {
                continue;
            }
            assert_eq!(header.sn, next as u32);
            if next <= CHANNEL_SIZE {
                assert_eq!(payload, [next as u8 - 1]);
            } else {
                assert_eq!(payload, b"last");
            }
            next += 1;
            acknowledge(&peer, address, header, next as u32).await;
        }
        sender.drain(LIMIT).await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_messages_fail_before_queue_and_blackout_recovers() {
    timeout(LIMIT, async {
        let protocol = KcpConfig { mtu: 128, ..KcpConfig::fast_mode_with_wnd(32, 64) };
        let mut listener = KcpListener::bind_with_kcp_config(
            "127.0.0.1:0",
            StreamConfig::default(),
            protocol.clone(),
        )
        .await
        .unwrap();
        let relay =
            UdpRelay::start(listener.local_addr(), Net::default().with_blackout(0, 200), 149).await;
        let mut client =
            KcpStream::connect_with_kcp_config(relay.addr, StreamConfig::default(), protocol)
                .await
                .unwrap();
        let sender = client.sender();
        let oversized = vec![0; (128 - IKCP_OVERHEAD) * 255 + 1];
        assert!(matches!(sender.send(&oversized).await, Err(KcpError::InvalidConfig(_))));
        assert!(matches!(sender.try_send(&oversized), Err(KcpError::InvalidConfig(_))));
        sender.send(b"first").await.unwrap();
        assert_eq!(sender.drain(Duration::from_millis(30)).await, Err(KcpError::TimedOut));
        let mut cancelled = Box::pin(sender.drain(LIMIT));
        pending(&mut cancelled).await;
        drop(cancelled);
        sender.send(b"second").await.unwrap();
        let replies = listener.sender();
        for expected in [b"first".as_slice(), b"second".as_slice()] {
            let (message, peer) = listener.recv().await.unwrap();
            assert_eq!(message, expected);
            assert!(matches!(
                replies.send_to(&oversized, peer).await,
                Err(KcpError::InvalidConfig(_))
            ));
            replies.send_to(&message, peer).await.unwrap();
            assert_eq!(client.recv().await.unwrap(), message);
        }
        sender.drain(LIMIT).await.unwrap();
        assert!(relay.stats.lock().unwrap().blackout_dropped > 0);
        relay.stop().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn owner_close_and_drop_wake_waiters_and_release_sockets_with_handles_alive() {
    timeout(LIMIT, async {
        for explicit in [false, true] {
            let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let mut client = KcpStream::connect(peer.local_addr().unwrap()).await.unwrap();
            let sender = client.sender();
            let retained = sender.clone();
            sender.send(b"unconfirmed").await.unwrap();
            let barrier = sender.drain(LIMIT);
            tokio::pin!(barrier);
            pending(&mut barrier).await;
            let (_, _, address) = receive(&peer, KcpCmd::Push).await;
            for _ in 0..CHANNEL_SIZE {
                sender.try_send(b"queued").unwrap();
            }
            let waiting = sender.send(b"blocked");
            tokio::pin!(waiting);
            pending(&mut waiting).await;
            if explicit {
                client.close().unwrap();
            }
            drop(client);
            assert!(waiting.await.is_err());
            assert!(barrier.await.is_err());
            assert!(retained.send(b"closed").await.is_err());
            assert!(retained.try_send(b"closed").is_err());
            loop {
                if let Ok(socket) = UdpSocket::bind(address).await {
                    drop(socket);
                    break;
                }
                tokio::task::yield_now().await;
            }
            let mut listener = KcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr();
            peer.send_to(&push_packet(49, 0, b"hello"), address).await.unwrap();
            let (_, target) = listener.recv().await.unwrap();
            let sender = listener.sender();
            sender.send_to(b"unconfirmed", target).await.unwrap();
            let barrier = sender.drain_to(target, LIMIT);
            tokio::pin!(barrier);
            pending(&mut barrier).await;
            receive(&peer, KcpCmd::Push).await;
            for _ in 0..CHANNEL_SIZE {
                sender.send_to(b"queued", target).await.unwrap();
            }
            let waiting = sender.send_to(b"blocked", target);
            tokio::pin!(waiting);
            pending(&mut waiting).await;
            if explicit {
                listener.close().unwrap();
            }
            drop(listener);
            assert!(waiting.await.is_err());
            assert!(barrier.await.is_err());
            assert!(sender.send_to(b"closed", target).await.is_err());
            loop {
                if let Ok(socket) = UdpSocket::bind(address).await {
                    drop(socket);
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn old_listener_operations_cannot_migrate_to_recreated_address() {
    timeout(LIMIT, async {
        let config = StreamConfig {
            session_idle_timeout: Duration::from_millis(100),
            ..StreamConfig::default()
        };
        let mut listener = KcpListener::bind_with_config("127.0.0.1:0", config).await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr();
        let target = peer.local_addr().unwrap();
        let sender = listener.sender();
        let missing = sender.send_to(b"not a creator", target);
        peer.send_to(&push_packet(49, 0, b"old"), address).await.unwrap();
        assert_eq!(listener.recv().await.unwrap().0, b"old");
        assert!(missing.await.is_err());
        let captured = sender.send_to(b"must stay old", target);
        let captured_drain = sender.drain_to(target, LIMIT);
        sender.send_to(b"unconfirmed", target).await.unwrap();
        let barrier = sender.drain_to(target, LIMIT);
        tokio::pin!(barrier);
        pending(&mut barrier).await;
        receive(&peer, KcpCmd::Push).await;
        for _ in 0..CHANNEL_SIZE {
            sender.send_to(b"queued", target).await.unwrap();
        }
        let waiting = sender.send_to(b"blocked", target);
        tokio::pin!(waiting);
        pending(&mut waiting).await;
        assert!(barrier.await.is_err());
        assert!(waiting.await.is_err());
        peer.send_to(&push_packet(50, 0, b"new"), address).await.unwrap();
        assert_eq!(listener.recv().await.unwrap().0, b"new");
        assert!(captured.await.is_err());
        assert!(captured_drain.await.is_err());
        sender.send_to(b"new only", target).await.unwrap();
        let (header, payload) = loop {
            let (header, payload, _) = receive(&peer, KcpCmd::Push).await;
            if header.conv == 50 {
                break (header, payload);
            }
        };
        assert_eq!(header.conv, 50);
        assert_eq!(header.sn, 0);
        assert_eq!(payload, b"new only");
        acknowledge(&peer, address, header, 1).await;
        sender.drain_to(target, LIMIT).await.unwrap();
    })
    .await
    .unwrap();
}

/// 验证发送通道满时 `try_send` 先预留槽位再拒绝，不发生载荷堆分配。
#[tokio::test]
async fn try_send_full_queue_avoids_payload_allocation() {
    let listener = KcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut stream = KcpStream::connect(listener.local_addr()).await.unwrap();
    let sender = stream.sender();
    let payload = vec![0x42u8; 4096];

    for _ in 0..(CHANNEL_SIZE * 4) {
        if sender.try_send(&payload).is_err() {
            break;
        }
    }

    LARGE_ALLOC_COUNT.with(|c| c.set(0));
    TRACK_LARGE_ALLOCS.with(|f| f.set(true));
    let mut rejected = 0usize;
    for _ in 0..64 {
        if sender.try_send(&payload).is_err() {
            rejected += 1;
        }
    }
    TRACK_LARGE_ALLOCS.with(|f| f.set(false));
    let large_allocs = LARGE_ALLOC_COUNT.with(Cell::get);

    assert_eq!(rejected, 64, "通道满时连续 64 次 try_send 应全部被拒绝");
    assert_eq!(large_allocs, 0, "满通道拒绝 try_send 不应产生任何载荷堆分配");
    stream.close().unwrap();
}

/// 实测对照：`send_owned` / `try_send_owned` 与 `send` / `try_send` 的载荷堆分配差异，
/// 证明所有权发送入口在调用方已持有 `Vec<u8>` 时完全消除载荷二次分配。
#[tokio::test]
async fn send_owned_eliminates_payload_allocation_on_stream_and_listener() {
    timeout(LIMIT, async {
        let mut listener = KcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut stream = KcpStream::connect(listener.local_addr()).await.unwrap();
        let stream_sender = stream.sender();
        let listener_sender = listener.sender();

        // 建立会话
        let seed = vec![0x11u8; 1024];
        stream.send_owned(seed).await.unwrap();
        let (first, peer) = listener.recv().await.unwrap();
        assert_eq!(first.len(), 1024);

        // 预先构造好全部 owned 缓冲区（分配发生在测量窗口外）
        let mut owned_batch: Vec<Vec<u8>> = (0..16).map(|i| vec![i as u8; 1200]).collect();
        let borrowed_ref = vec![0x77u8; 1200];

        // 1. 测量 `try_send(&[u8])` 在入队 16 条 1200B 消息时产生的 >=1024B 载荷分配次数
        LARGE_ALLOC_COUNT.with(|c| c.set(0));
        TRACK_LARGE_ALLOCS.with(|f| f.set(true));
        for _ in 0..16 {
            stream_sender.try_send(&borrowed_ref).unwrap();
        }
        TRACK_LARGE_ALLOCS.with(|f| f.set(false));
        let borrowed_allocs = LARGE_ALLOC_COUNT.with(Cell::get);

        for _ in 0..16 {
            let (got, src) = listener.recv().await.unwrap();
            assert_eq!(src, peer);
            assert_eq!(got, borrowed_ref);
        }

        // 2. 测量 `try_send_owned(Vec<u8>)` 在入队 16 条 1200B 消息时产生的 >=1024B 载荷分配次数
        LARGE_ALLOC_COUNT.with(|c| c.set(0));
        TRACK_LARGE_ALLOCS.with(|f| f.set(true));
        for buf in owned_batch.drain(..) {
            stream_sender.try_send_owned(buf).unwrap();
        }
        TRACK_LARGE_ALLOCS.with(|f| f.set(false));
        let owned_allocs = LARGE_ALLOC_COUNT.with(Cell::get);

        assert!(
            borrowed_allocs >= 16,
            "借用切片 try_send 应为每条消息拷贝一次载荷: {borrowed_allocs}"
        );
        assert_eq!(owned_allocs, 0, "所有权 try_send_owned 入队不应触发额外载荷分配");

        for i in 0..16 {
            let (got, src) = listener.recv().await.unwrap();
            assert_eq!(src, peer);
            assert_eq!(got, vec![i as u8; 1200]);
        }

        // 3. 测量 `KcpListenerSender::try_send_owned_to` 与 `send_owned_to` 零拷贝回发
        let mut reply_batch: Vec<Vec<u8>> = (0..8).map(|i| vec![0x80 + i as u8; 1200]).collect();
        LARGE_ALLOC_COUNT.with(|c| c.set(0));
        TRACK_LARGE_ALLOCS.with(|f| f.set(true));
        for buf in reply_batch.drain(..) {
            listener_sender.try_send_owned_to(buf, peer).unwrap();
        }
        TRACK_LARGE_ALLOCS.with(|f| f.set(false));
        let listener_owned_allocs = LARGE_ALLOC_COUNT.with(Cell::get);
        assert_eq!(listener_owned_allocs, 0, "监听器 try_send_owned_to 不应触发额外载荷分配");

        for i in 0..8 {
            assert_eq!(stream.recv().await.unwrap(), vec![0x80 + i as u8; 1200]);
        }

        // 4. 校验 `KcpStream::send_owned` / `try_send_owned` 与 `KcpListener::send_owned_to` / `try_send_owned_to`
        stream.try_send_owned(b"stream-try-owned".to_vec()).unwrap();
        assert_eq!(listener.recv().await.unwrap().0, b"stream-try-owned");

        listener.send_owned_to(b"listener-send-owned".to_vec(), peer).await.unwrap();
        assert_eq!(stream.recv().await.unwrap(), b"listener-send-owned");

        listener.try_send_owned_to(b"listener-try-owned".to_vec(), peer).unwrap();
        assert_eq!(stream.recv().await.unwrap(), b"listener-try-owned");

        let fut = listener_sender.send_owned_to(b"handle-send-owned".to_vec(), peer);
        fut.await.unwrap();
        assert_eq!(stream.recv().await.unwrap(), b"handle-send-owned");

        // 5. 超限载荷在所有 owned 入口均立即返回 InvalidConfig，不污染队列
        let max_msg = stream.max_message_size();
        assert_eq!(max_msg, listener.max_message_size());
        assert_eq!(max_msg, stream_sender.max_message_size());
        assert!(stream.send_owned(vec![0u8; max_msg + 1]).await.unwrap_err().is_invalid_config());
        assert!(stream.try_send_owned(vec![0u8; max_msg + 1]).unwrap_err().is_invalid_config());
        assert!(
            listener
                .send_owned_to(vec![0u8; max_msg + 1], peer)
                .await
                .unwrap_err()
                .is_invalid_config()
        );
        assert!(
            listener
                .try_send_owned_to(vec![0u8; max_msg + 1], peer)
                .unwrap_err()
                .is_invalid_config()
        );

        // 超限拒绝后连接仍可正常收发
        stream.send_owned(b"after-oversize".to_vec()).await.unwrap();
        assert_eq!(listener.recv().await.unwrap().0, b"after-oversize");

        // 6. 满队拒绝 `try_send_owned` 与 `try_send_owned_to` 返回可重试错误
        for _ in 0..(CHANNEL_SIZE * 4) {
            if stream_sender.try_send_owned(vec![0x33u8; 64]).is_err() {
                break;
            }
        }
        let full_err = stream_sender.try_send_owned(vec![0x33u8; 64]).unwrap_err();
        assert!(full_err.is_retryable(), "满队拒绝应判定为可重试: {full_err}");

        stream.close().unwrap();
        let closed_err = stream_sender.try_send_owned(vec![1u8; 4]).unwrap_err();
        assert!(closed_err.is_disconnected(), "关闭后拒绝应判定为断开: {closed_err}");
        listener.close().unwrap();
    })
    .await
    .unwrap();
}

/// 验证根路径重导出、`StreamConfig` Builder、`KcpStream::local_addr` 与 `KcpListener::session_count`。
#[tokio::test]
async fn root_reexports_stream_builder_and_status_queries_work_end_to_end() {
    use kcp_ovo::{
        KcpConfig as RootKcpConfig, KcpDiagnostics, KcpListener as RootListener, KcpListenerSender,
        KcpSender, KcpStream as RootStream, StreamConfig as RootStreamConfig,
    };

    timeout(LIMIT, async {
        let stream_cfg = RootStreamConfig::default()
            .with_update_interval(Duration::from_millis(5))
            .with_connect_timeout(Duration::from_secs(3))
            .with_max_sessions(16)
            .with_idle_timeout(Duration::from_secs(30));
        let kcp_cfg = RootKcpConfig::fast_mode().with_mtu(1200).with_wnd(64, 128);
        assert_eq!(kcp_cfg.max_message_size(), Some((1200 - 24) * 255));

        let mut listener =
            RootListener::bind_with_kcp_config("127.0.0.1:0", stream_cfg.clone(), kcp_cfg.clone())
                .await
                .unwrap();
        assert_eq!(listener.session_count(), 0);
        assert_eq!(listener.max_message_size(), (1200 - 24) * 255);

        let mut client =
            RootStream::connect_with_kcp_config(listener.local_addr(), stream_cfg, kcp_cfg)
                .await
                .unwrap();
        let client_local = client.local_addr().unwrap();
        assert_ne!(client_local.port(), 0);
        assert_eq!(client.max_message_size(), (1200 - 24) * 255);

        let client_sender: KcpSender = client.sender();
        let listener_sender: KcpListenerSender = listener.sender();
        client_sender.send_owned(b"hello-builder".to_vec()).await.unwrap();

        let (msg, peer) = listener.recv().await.unwrap();
        assert_eq!(msg, b"hello-builder");
        assert_eq!(peer.port(), client_local.port());
        assert_eq!(listener.session_count(), 1);

        let diag: KcpDiagnostics = listener.diagnostics_for(peer).unwrap();
        assert!(diag.remote_window_segments.is_some());

        listener_sender.send_owned_to(b"ack-builder".to_vec(), peer).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), b"ack-builder");

        // 等待双向确认排空后关闭客户端，避免在途 ACK 在 close_session 之后到达并重建同地址会话。
        listener.drain_to(peer, Duration::from_secs(2)).await.unwrap();
        client.drain(Duration::from_secs(2)).await.unwrap();
        client.close().unwrap();
        assert!(listener.close_session(peer).await.unwrap());
        assert_eq!(listener.session_count(), 0);

        listener.close().unwrap();
        assert_eq!(listener.session_count(), 0);
    })
    .await
    .unwrap();
}
