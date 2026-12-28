use std::io;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::thread::{self, ThreadId};
use std::time::Duration;

use bytes::Bytes;
use kcp_ovo::KcpError;
use kcp_ovo::stream::{
    KcpDiagnostics, KcpListener, KcpListenerSender, KcpSender, KcpStream, StreamConfig,
};
use tokio::time::timeout;

struct Addresses(Vec<SocketAddr>);

impl ToSocketAddrs for Addresses {
    type Iter = std::vec::IntoIter<SocketAddr>;

    fn to_socket_addrs(&self) -> io::Result<Self::Iter> {
        Ok(self.0.clone().into_iter())
    }
}

#[derive(Clone, Copy)]
enum Resolution {
    Empty,
    Error,
    Panic,
}

struct CheckedResolver {
    runtime_thread: ThreadId,
    resolution: Resolution,
}

impl ToSocketAddrs for CheckedResolver {
    type Iter = std::vec::IntoIter<SocketAddr>;

    fn to_socket_addrs(&self) -> io::Result<Self::Iter> {
        assert_ne!(thread::current().id(), self.runtime_thread);
        match self.resolution {
            Resolution::Empty => Ok(Vec::new().into_iter()),
            Resolution::Error => Err(io::Error::other("resolver error")),
            Resolution::Panic => panic!("resolver panic"),
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn address_resolution_runs_off_runtime_thread_and_preserves_failures() {
    for resolution in [Resolution::Empty, Resolution::Error, Resolution::Panic] {
        let resolver = CheckedResolver { runtime_thread: thread::current().id(), resolution };
        let error = match KcpStream::connect(resolver).await {
            Ok(_) => panic!("resolver failure unexpectedly connected"),
            Err(error) => error,
        };
        match resolution {
            Resolution::Empty => assert_eq!(error, KcpError::NoAddress),
            Resolution::Error => assert_eq!(error, KcpError::IoError("resolver error".into())),
            Resolution::Panic => {
                assert!(
                    matches!(error, KcpError::IoError(message) if message.contains("resolver panic"))
                );
            },
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_dependencies_and_standard_addresses_support_loopback() {
    timeout(Duration::from_secs(10), async {
        let occupied = UdpSocket::bind("127.0.0.1:0").unwrap();
        let occupied_addr = occupied.local_addr().unwrap();
        let addresses = Addresses(vec![occupied_addr, "127.0.0.1:0".parse().unwrap()]);
        let mut listener = tokio::spawn(KcpListener::bind(addresses)).await.unwrap().unwrap();
        assert_ne!(listener.local_addr(), occupied_addr);
        let address = listener.local_addr();
        let mut client = tokio::spawn(KcpStream::connect_with_config(
            Addresses(vec![address]),
            StreamConfig::default(),
        ))
        .await
        .unwrap()
        .unwrap();
        assert_eq!(client.remote_addr(), address);
        let initial: KcpDiagnostics = loop {
            if let Ok(snapshot) = client.diagnostics() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        };
        let _: std::time::Instant = initial.sampled_at;
        assert_eq!(initial.smoothed_rtt_ms, None);

        let payload = Bytes::from(vec![0xA5; 4096]);
        client.send(payload.as_ref()).await.unwrap();
        let (received, peer): (Vec<u8>, SocketAddr) = listener.recv().await.unwrap();
        assert_eq!(received.as_slice(), payload.as_ref());
        let snapshot: KcpDiagnostics = loop {
            if let Ok(snapshot) = listener.diagnostics_for(peer) {
                break snapshot;
            }
            tokio::task::yield_now().await;
        };
        assert!(snapshot.remote_window_segments.is_some());
        listener.send_to(&received, peer).await.unwrap();
        let echoed: Vec<u8> = client.recv().await.unwrap();
        assert_eq!(echoed.as_slice(), payload.as_ref());
        let owned_by_downstream = Bytes::from(echoed);
        assert_eq!(owned_by_downstream, payload);

        client.try_send(b"next message").unwrap();
        let (received, next_peer): (Vec<u8>, SocketAddr) = listener.recv().await.unwrap();
        assert_eq!(next_peer, peer);
        assert_eq!(received, b"next message");
        listener.send_to(&received, peer).await.unwrap();
        let received: Vec<u8> = loop {
            match client.try_recv() {
                Ok(received) => break received,
                Err(error) if client.is_connected() => {
                    assert!(error.to_string().contains("empty"), "{error}");
                    tokio::task::yield_now().await;
                },
                Err(error) => panic!("receive failed: {error}"),
            }
        };
        assert_eq!(received, b"next message");

        let sender: KcpSender = client.sender();
        let listener_sender: KcpListenerSender = listener.sender();
        let request = tokio::spawn(sender.send(b"independent"));
        let (received, peer) = listener.recv().await.unwrap();
        request.await.unwrap().unwrap();
        let response = tokio::spawn(listener_sender.send_to(&received, peer));
        assert_eq!(client.recv().await.unwrap(), b"independent");
        response.await.unwrap().unwrap();
        sender.drain(Duration::from_secs(2)).await.unwrap();
        listener_sender.drain_to(peer, Duration::from_secs(2)).await.unwrap();
        client.close().unwrap();
        assert!(sender.try_send(b"closed").is_err());
        let removed: bool = tokio::spawn(listener.close_session(peer)).await.unwrap().unwrap();
        assert!(removed);
        assert!(!listener.close_session(peer).await.unwrap());
        listener.close().unwrap();
        assert!(listener_sender.send_to(b"closed", peer).await.is_err());
    })
    .await
    .expect("loopback transfer timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_reexports_builders_and_send_owned_work_for_downstream() {
    use kcp_ovo::{KcpConfig, KcpListener, KcpStream, StreamConfig};

    timeout(Duration::from_secs(10), async {
        let stream_cfg = StreamConfig::default()
            .with_update_interval(Duration::from_millis(10))
            .with_connect_timeout(Duration::from_secs(3))
            .with_max_sessions(8)
            .with_idle_timeout(Duration::from_secs(30));
        let kcp_cfg = KcpConfig::fast_mode().with_mtu(1200).with_wnd(64, 64);

        let mut listener =
            KcpListener::bind_with_kcp_config("127.0.0.1:0", stream_cfg.clone(), kcp_cfg.clone())
                .await
                .unwrap();
        assert_eq!(listener.session_count(), 0);
        assert_eq!(listener.max_message_size(), kcp_cfg.max_message_size().unwrap());

        let mut client =
            KcpStream::connect_with_kcp_config(listener.local_addr(), stream_cfg, kcp_cfg)
                .await
                .unwrap();
        assert_ne!(client.local_addr().unwrap().port(), 0);
        assert_eq!(client.max_message_size(), listener.max_message_size());

        let sender = client.sender();
        let listener_sender = listener.sender();
        client.send_owned(b"downstream-owned".to_vec()).await.unwrap();
        let (msg, peer) = listener.recv().await.unwrap();
        assert_eq!(msg, b"downstream-owned");
        assert_eq!(listener.session_count(), 1);

        listener.send_owned_to(msg, peer).await.unwrap();
        assert_eq!(client.recv().await.unwrap(), b"downstream-owned");

        sender.try_send_owned(b"try-owned".to_vec()).unwrap();
        let (msg2, peer2) = listener.recv().await.unwrap();
        assert_eq!(peer2, peer);
        assert_eq!(msg2, b"try-owned");

        listener_sender.try_send_owned_to(msg2, peer).unwrap();
        assert_eq!(client.recv().await.unwrap(), b"try-owned");

        let oversized = client.send_owned(vec![0u8; client.max_message_size() + 1]).await;
        assert!(oversized.unwrap_err().is_invalid_config());

        // 等待双方确认排空再关闭，避免在途 ACK 落到 close_session 之后立即重建同地址会话。
        listener.drain_to(peer, Duration::from_secs(2)).await.unwrap();
        client.drain(Duration::from_secs(2)).await.unwrap();
        client.close().unwrap();
        let closed_err = sender.try_send_owned(b"after-close".to_vec()).unwrap_err();
        assert!(closed_err.is_disconnected());

        assert!(listener.close_session(peer).await.unwrap());
        assert_eq!(listener.session_count(), 0);
        listener.close().unwrap();
    })
    .await
    .expect("downstream ergonomic test timed out");
}
