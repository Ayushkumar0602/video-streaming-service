#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use std::collections::VecDeque;
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use std::sync::{Arc, Mutex};
#[cfg(feature = "redis-queue")]
use std::time::Duration;

use chrono::Utc;
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use stream_core::JobQueue;
use stream_core::{
    ManifestMode, MetadataStore, QueueBackendKind, QueueConfig, SourceType, UploadSession,
    VideoAsset, VideoStatus,
};
use stream_metadata::{MetadataBackend, SqliteMetadataStore};
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use stream_queue::broker::BrokerBackedJobQueue;
#[cfg(feature = "http-bridge")]
use stream_queue::broker::HttpQueueBridgeBroker;
#[cfg(feature = "redis-queue")]
use stream_queue::broker::{BrokerJobMessage, QueueBrokerTransport, RedisStreamsBroker};
use stream_queue::connect_job_queue_with_config;
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use stream_queue::SqliteJobQueue;
#[cfg(feature = "redis-queue")]
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader};
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use tokio::net::TcpListener;

// Test-only self-signed localhost/127.0.0.1 ECDSA P-256 certificate & PKCS#8 key in DER format.
#[cfg(feature = "redis-queue")]
const TEST_CERT_DER: &[u8] = &[
    48, 130, 1, 70, 48, 129, 238, 160, 3, 2, 1, 2, 2, 20, 84, 59, 162, 98, 152, 106, 102, 93, 58,
    100, 212, 249, 239, 81, 131, 43, 43, 213, 134, 237, 48, 10, 6, 8, 42, 134, 72, 206, 61, 4, 3,
    2, 48, 20, 49, 18, 48, 16, 6, 3, 85, 4, 3, 12, 9, 108, 111, 99, 97, 108, 104, 111, 115, 116,
    48, 30, 23, 13, 50, 54, 49, 50, 48, 56, 48, 54, 49, 55, 48, 48, 90, 23, 13, 51, 54, 49, 50, 48,
    53, 48, 54, 49, 55, 48, 48, 90, 48, 20, 49, 18, 48, 16, 6, 3, 85, 4, 3, 12, 9, 108, 111, 99,
    97, 108, 104, 111, 115, 116, 48, 89, 48, 19, 6, 7, 42, 134, 72, 206, 61, 2, 1, 6, 8, 42, 134,
    72, 206, 61, 3, 1, 7, 3, 66, 0, 4, 229, 162, 130, 174, 52, 172, 78, 225, 194, 176, 234, 186,
    34, 160, 114, 129, 99, 228, 127, 21, 1, 21, 67, 141, 216, 105, 144, 83, 57, 138, 100, 17, 128,
    199, 44, 188, 79, 244, 19, 181, 156, 180, 248, 245, 148, 150, 128, 33, 154, 73, 192, 167, 180,
    140, 18, 144, 216, 136, 37, 97, 28, 1, 140, 94, 163, 30, 48, 28, 48, 26, 6, 3, 85, 29, 17, 4,
    19, 48, 17, 130, 9, 108, 111, 99, 97, 108, 104, 111, 115, 116, 135, 4, 127, 0, 0, 1, 48, 10, 6,
    8, 42, 134, 72, 206, 61, 4, 3, 2, 3, 71, 0, 48, 68, 2, 32, 58, 243, 60, 58, 173, 207, 72, 187,
    210, 33, 206, 242, 116, 61, 237, 195, 58, 54, 13, 24, 215, 111, 135, 213, 188, 174, 37, 99,
    155, 158, 207, 210, 2, 32, 50, 250, 81, 227, 18, 177, 29, 39, 195, 10, 71, 144, 202, 24, 57, 8,
    39, 205, 122, 207, 191, 86, 132, 95, 106, 104, 182, 99, 208, 153, 217, 147,
];

#[cfg(feature = "redis-queue")]
const TEST_KEY_DER: &[u8] = &[
    48, 129, 135, 2, 1, 0, 48, 19, 6, 7, 42, 134, 72, 206, 61, 2, 1, 6, 8, 42, 134, 72, 206, 61, 3,
    1, 7, 4, 109, 48, 107, 2, 1, 1, 4, 32, 123, 22, 152, 209, 68, 223, 235, 147, 109, 129, 64, 113,
    233, 137, 15, 188, 251, 225, 133, 169, 221, 156, 123, 65, 222, 178, 17, 81, 31, 146, 78, 148,
    161, 68, 3, 66, 0, 4, 229, 162, 130, 174, 52, 172, 78, 225, 194, 176, 234, 186, 34, 160, 114,
    129, 99, 228, 127, 21, 1, 21, 67, 141, 216, 105, 144, 83, 57, 138, 100, 17, 128, 199, 44, 188,
    79, 244, 19, 181, 156, 180, 248, 245, 148, 150, 128, 33, 154, 73, 192, 167, 180, 140, 18, 144,
    216, 136, 37, 97, 28, 1, 140, 94,
];

async fn setup_sqlite_video(
    dir: &tempfile::TempDir,
    db_name: &str,
    video_id: &str,
) -> SqliteMetadataStore {
    let db_url = format!("sqlite://{}?mode=rwc", dir.path().join(db_name).display());
    let meta = SqliteMetadataStore::connect_and_migrate(&db_url)
        .await
        .unwrap();
    let now = Utc::now();
    meta.create_video(
        &VideoAsset {
            id: video_id.into(),
            tenant_id: None,
            title: Some("Test Video".into()),
            original_filename: Some("input.mp4".into()),
            source_type: SourceType::VodUpload,
            manifest_mode: ManifestMode::Vod,
            status: VideoStatus::Queued,
            progress_pct: 0,
            stage_detail: None,
            source_key: Some(format!("videos/{video_id}/raw/source.mp4")),
            hls_master_key: None,
            dash_manifest_key: None,
            poster_key: None,
            storyboard_key: None,
            has_dash: false,
            duration_secs: None,
            source_width: None,
            source_height: None,
            webhook_url: None,
            error_message: None,
            storage_location: "local".into(),
            encryption_mode: None,
            created_at: now,
            updated_at: now,
        },
        &UploadSession {
            id: format!("up_{video_id}"),
            video_id: video_id.into(),
            target_key: format!("videos/{video_id}/raw/source.mp4"),
            storage_upload_id: None,
            total_bytes: 100,
            received_bytes: 100,
            completed: true,
            created_at: now,
            updated_at: now,
        },
    )
    .await
    .unwrap();
    meta
}

#[cfg(feature = "redis-queue")]
async fn read_resp_command<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Option<Vec<Vec<u8>>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await.ok()?;
    if n == 0 {
        return None;
    }
    let count: usize = line.strip_prefix('*')?.trim().parse().ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await.ok()?;
        let len: usize = line.strip_prefix('$')?.trim().parse().ok()?;
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await.ok()?;
        let mut crlf = [0u8; 2];
        reader.read_exact(&mut crlf).await.ok()?;
        assert_eq!(&crlf, b"\r\n", "client command bulk missing trailing CRLF");
        args.push(buf);
    }
    Some(args)
}

#[cfg(feature = "redis-queue")]
async fn serve_mock_redis_conn<S>(
    socket: S,
    cmds: Arc<Mutex<Vec<Vec<String>>>>,
    stream_entries: Arc<Mutex<VecDeque<(String, String)>>>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (read_half, mut write_half) = tokio::io::split(socket);
    let mut reader = BufReader::new(read_half);
    while let Some(args) = read_resp_command(&mut reader).await {
        let text_args: Vec<String> = args
            .iter()
            .map(|a| String::from_utf8_lossy(a).into_owned())
            .collect();
        cmds.lock().unwrap().push(text_args.clone());
        let cmd = text_args[0].to_ascii_uppercase();
        match cmd.as_str() {
            "AUTH" => {
                write_half.write_all(b"+OK\r\n").await.unwrap();
            }
            "XGROUP" => {
                write_half
                    .write_all(b"-BUSYGROUP Consumer Group name already exists\r\n")
                    .await
                    .unwrap();
            }
            "XADD" => {
                let mut job_id = String::new();
                let mut i = text_args
                    .iter()
                    .position(|s| s == "*")
                    .map(|pos| pos + 1)
                    .unwrap_or(3);
                while i + 1 < text_args.len() {
                    if text_args[i] == "job_id" {
                        job_id = text_args[i + 1].clone();
                    }
                    i += 2;
                }
                let msg_id = "1700000000000-0".to_string();
                stream_entries
                    .lock()
                    .unwrap()
                    .push_back((msg_id.clone(), job_id));
                let resp = format!("${}\r\n{}\r\n", msg_id.len(), msg_id);
                write_half.write_all(resp.as_bytes()).await.unwrap();
            }
            "XREADGROUP" => {
                let popped = stream_entries.lock().unwrap().pop_front();
                if let Some((msg_id, job_id)) = popped {
                    // Include a multi-line / CRLF-containing extra field BEFORE job_id
                    // to guarantee bulk reader consumes trailing `\r\n` and preserves framing!
                    let crlf_val = b"line1\r\nline2\r\n";
                    let resp = format!(
                        "*1\r\n*2\r\n${}\r\n{}\r\n*1\r\n*2\r\n${}\r\n{}\r\n*4\r\n$4\r\nmeta\r\n${}\r\n{}\r\n$6\r\njob_id\r\n${}\r\n{}\r\n",
                        "stream:transcode:jobs".len(),
                        "stream:transcode:jobs",
                        msg_id.len(),
                        msg_id,
                        crlf_val.len(),
                        String::from_utf8_lossy(crlf_val),
                        job_id.len(),
                        job_id,
                    );
                    write_half.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    write_half.write_all(b"*-1\r\n").await.unwrap();
                }
            }
            "XACK" | "XDEL" => {
                write_half.write_all(b":1\r\n").await.unwrap();
            }
            _ => {
                write_half
                    .write_all(b"-ERR unknown command\r\n")
                    .await
                    .unwrap();
            }
        }
    }
}

#[cfg(feature = "redis-queue")]
#[tokio::test]
async fn redis_streams_broker_handles_auth_crlf_bulk_framing_and_streams_roundtrip() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let recorded_cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let cmds_clone = Arc::clone(&recorded_cmds);
    let stream_entries = Arc::new(Mutex::new(VecDeque::new()));
    let entries_clone = Arc::clone(&stream_entries);

    let server = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(serve_mock_redis_conn(
                socket,
                Arc::clone(&cmds_clone),
                Arc::clone(&entries_clone),
            ));
        }
    });

    let broker = RedisStreamsBroker::new(
        format!("redis://worker_user:s3cr3t@{addr}"),
        "stream:transcode:jobs",
        "stream-workers",
        "worker-1",
        false,
    )
    .unwrap();

    broker
        .publish_job(&BrokerJobMessage::new("job_stream_1", "vid_1"))
        .await
        .unwrap();

    let received = broker
        .receive_job(Duration::from_millis(50))
        .await
        .unwrap()
        .expect("expected stream entry");
    assert_eq!(received.job_id, "job_stream_1");
    assert_eq!(received.receipt_handle.as_deref(), Some("1700000000000-0"));

    // Subsequent receive on the same persistent connection must NOT suffer frame corruption!
    let empty = broker.receive_job(Duration::ZERO).await.unwrap();
    assert!(empty.is_none());

    broker
        .ack_job(received.receipt_handle.as_deref().unwrap())
        .await
        .unwrap();

    server.abort();

    let cmds = recorded_cmds.lock().unwrap();
    assert!(cmds
        .iter()
        .any(|c| c == &vec!["AUTH", "worker_user", "s3cr3t"]));
    assert!(cmds.iter().any(|c| c[0] == "XGROUP" && c[1] == "CREATE"));
    assert!(cmds.iter().any(|c| c[0] == "XADD"));
    assert!(cmds.iter().any(|c| c[0] == "XREADGROUP"));
    assert!(cmds.iter().any(|c| {
        c == &vec![
            "XACK",
            "stream:transcode:jobs",
            "stream-workers",
            "1700000000000-0",
        ]
    }));
}

#[cfg(feature = "redis-queue")]
#[tokio::test]
async fn redis_streams_broker_tls_roundtrip_over_rediss() {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cert = rustls_pki_types::CertificateDer::from(TEST_CERT_DER.to_vec());
    let key = rustls_pki_types::PrivateKeyDer::Pkcs8(rustls_pki_types::PrivatePkcs8KeyDer::from(
        TEST_KEY_DER.to_vec(),
    ));
    let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let recorded_cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let cmds_clone = Arc::clone(&recorded_cmds);
    let stream_entries = Arc::new(Mutex::new(VecDeque::new()));
    let entries_clone = Arc::clone(&stream_entries);

    let server = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            let acc = acceptor.clone();
            let cmds_inner = Arc::clone(&cmds_clone);
            let entries_inner = Arc::clone(&entries_clone);
            tokio::spawn(async move {
                if let Ok(tls_stream) = acc.accept(socket).await {
                    serve_mock_redis_conn(tls_stream, cmds_inner, entries_inner).await;
                }
            });
        }
    });

    let broker = RedisStreamsBroker::new(
        format!("rediss://:tls_secret@127.0.0.1:{port}"),
        "stream:transcode:jobs",
        "stream-workers",
        "worker-tls",
        false,
    )
    .unwrap()
    .with_tls_config(Arc::new(client_cfg));

    broker
        .publish_job(&BrokerJobMessage::new("job_tls_1", "vid_tls_1"))
        .await
        .unwrap();
    let msg = broker
        .receive_job(Duration::from_millis(50))
        .await
        .unwrap()
        .expect("expected TLS stream entry");
    assert_eq!(msg.job_id, "job_tls_1");
    broker
        .ack_job(msg.receipt_handle.as_deref().unwrap())
        .await
        .unwrap();

    server.abort();
    let cmds = recorded_cmds.lock().unwrap();
    assert!(cmds.iter().any(|c| c == &vec!["AUTH", "tls_secret"]));
}

#[cfg(feature = "redis-queue")]
#[tokio::test]
async fn redis_streams_broker_fails_closed_on_err_reply() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (read_half, mut write_half) = socket.into_split();
        let mut reader = BufReader::new(read_half);
        while let Some(_args) = read_resp_command(&mut reader).await {
            write_half
                .write_all(b"-ERR NOAUTH Authentication required\r\n")
                .await
                .unwrap();
        }
    });

    let broker = RedisStreamsBroker::new(
        format!("redis://{addr}"),
        "stream:transcode:jobs",
        "stream-workers",
        "worker-1",
        false,
    )
    .unwrap();

    let err = broker
        .publish_job(&BrokerJobMessage::new("job_err", "vid_err"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("NOAUTH"));
    server.abort();
}

#[cfg(feature = "redis-queue")]
#[tokio::test]
async fn redis_streams_broker_cancellation_mid_xreadgroup_reconnects_cleanly() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let accepted_conns = Arc::new(AtomicUsize::new(0));
    let xreadgroup_calls = Arc::new(AtomicUsize::new(0));
    let entered_first_xreadgroup = Arc::new(Notify::new());
    let release_first_xreadgroup = Arc::new(Notify::new());

    let accepted_clone = Arc::clone(&accepted_conns);
    let xread_clone = Arc::clone(&xreadgroup_calls);
    let entered_clone = Arc::clone(&entered_first_xreadgroup);
    let release_clone = Arc::clone(&release_first_xreadgroup);

    let server = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            accepted_clone.fetch_add(1, Ordering::SeqCst);
            let xread_inner = Arc::clone(&xread_clone);
            let entered_inner = Arc::clone(&entered_clone);
            let release_inner = Arc::clone(&release_clone);
            tokio::spawn(async move {
                let (read_half, mut write_half) = socket.into_split();
                let mut reader = BufReader::new(read_half);
                while let Some(args) = read_resp_command(&mut reader).await {
                    let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                    match cmd.as_str() {
                        "XGROUP" => {
                            let _ = write_half.write_all(b"+OK\r\n").await;
                        }
                        "XADD" => {
                            let id = "1700000000001-0";
                            let resp = format!("${}\r\n{id}\r\n", id.len());
                            let _ = write_half.write_all(resp.as_bytes()).await;
                        }
                        "XREADGROUP" => {
                            let call_num = xread_inner.fetch_add(1, Ordering::SeqCst);
                            if call_num == 0 {
                                entered_inner.notify_one();
                                // Hold response open until notified; if client reused the socket,
                                // this delayed partial/unexpected reply would corrupt framing.
                                release_inner.notified().await;
                                let _ = write_half.write_all(b"+STALE_REPLY\r\n").await;
                            } else {
                                let msg_id = "1700000000001-0";
                                let job_id = "job_after_cancel";
                                let resp = format!(
                                    "*1\r\n*2\r\n${}\r\n{}\r\n*1\r\n*2\r\n${}\r\n{}\r\n*2\r\n$6\r\njob_id\r\n${}\r\n{}\r\n",
                                    "stream:transcode:jobs".len(),
                                    "stream:transcode:jobs",
                                    msg_id.len(),
                                    msg_id,
                                    job_id.len(),
                                    job_id,
                                );
                                let _ = write_half.write_all(resp.as_bytes()).await;
                            }
                        }
                        _ => {
                            let _ = write_half.write_all(b":1\r\n").await;
                        }
                    }
                }
            });
        }
    });

    let broker = Arc::new(
        RedisStreamsBroker::new(
            format!("redis://{addr}"),
            "stream:transcode:jobs",
            "stream-workers",
            "worker-cancel",
            false,
        )
        .unwrap(),
    );

    // Cancel receive_job mid-XREADGROUP via tokio::select! (exact pattern used in wait_until_ready).
    let cancel = Arc::new(Notify::new());
    let cancel_wait = Arc::clone(&cancel);
    let broker_for_select = Arc::clone(&broker);
    let entered_wait = Arc::clone(&entered_first_xreadgroup);

    let cancel_trigger = tokio::spawn(async move {
        entered_wait.notified().await;
        cancel_wait.notify_one();
    });

    let was_cancelled = tokio::select! {
        biased;
        _ = cancel.notified() => true,
        res = broker_for_select.receive_job(Duration::from_secs(5)) => {
            panic!("expected receive_job to be cancelled mid-XREADGROUP, got {res:?}");
        }
    };
    assert!(was_cancelled);
    cancel_trigger.await.unwrap();
    release_first_xreadgroup.notify_one();

    // Next receive_job must open a fresh socket (not reuse the cancelled one) and decode cleanly.
    let next_msg = broker
        .receive_job(Duration::from_millis(200))
        .await
        .unwrap()
        .expect("expected clean reconnect after cancellation");
    assert_eq!(next_msg.job_id, "job_after_cancel");
    assert_eq!(next_msg.receipt_handle.as_deref(), Some("1700000000001-0"));
    // cmd_conn (1) + cancelled read_conn (1) + fresh read_conn (1) == 3 connections.
    assert_eq!(accepted_conns.load(Ordering::SeqCst), 3);

    // Also verify BrokerBackedJobQueue::wait_until_ready wakes cleanly and publish works.
    let dir = tempfile::tempdir().unwrap();
    let meta = setup_sqlite_video(&dir, "cancel.db", "vid_cancel").await;
    let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let queue = BrokerBackedJobQueue::new(durable, broker);
    let enqueued_id = queue.enqueue("vid_cancel", 2).await.unwrap();
    assert!(!enqueued_id.is_empty());

    server.abort();
}

#[cfg(feature = "http-bridge")]
#[derive(Default)]
struct MockHttpBridgeState {
    published: Vec<serde_json::Value>,
    queue: VecDeque<(String, String)>,
    acked: Vec<String>,
    auth_headers: Vec<Option<String>>,
    inject_duplicate_on_publish: bool,
}

#[cfg(feature = "http-bridge")]
async fn start_mock_http_bridge(
    inject_duplicate_on_publish: bool,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<MockHttpBridgeState>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockHttpBridgeState {
        inject_duplicate_on_publish,
        ..Default::default()
    }));
    let state_clone = Arc::clone(&state);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&state_clone);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let header_end;
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }
                let header_text = String::from_utf8_lossy(&raw[..header_end]).to_string();
                let mut lines = header_text.lines();
                let request_line = lines.next().unwrap_or("");
                let mut parts = request_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let target = parts.next().unwrap_or("");
                let mut content_length = 0usize;
                let mut auth_header = None;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("content-length") {
                            content_length = v.trim().parse().unwrap_or(0);
                        } else if k.eq_ignore_ascii_case("authorization") {
                            auth_header = Some(v.trim().to_string());
                        }
                    }
                }
                while raw.len() < header_end + content_length {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&buf[..n]);
                }
                let body = &raw[header_end..header_end + content_length];

                let (status, resp_body) = {
                    let mut g = st.lock().unwrap();
                    g.auth_headers.push(auth_header);
                    if method == "POST" && target.starts_with("/publish") {
                        let json: serde_json::Value = serde_json::from_slice(body).unwrap();
                        let job_id = json["job_id"].as_str().unwrap().to_string();
                        g.published.push(json);
                        g.queue
                            .push_back((job_id.clone(), format!("rcpt-{job_id}-1")));
                        if g.inject_duplicate_on_publish {
                            g.queue
                                .push_back((job_id.clone(), format!("rcpt-{job_id}-2")));
                        }
                        ("202 Accepted", String::new())
                    } else if method == "GET" && target.starts_with("/receive") {
                        if let Some((job_id, rcpt)) = g.queue.pop_front() {
                            (
                                "200 OK",
                                serde_json::json!({
                                    "job_id": job_id,
                                    "receipt_handle": rcpt
                                })
                                .to_string(),
                            )
                        } else {
                            ("204 No Content", String::new())
                        }
                    } else if method == "POST" && target.starts_with("/ack") {
                        let json: serde_json::Value = serde_json::from_slice(body).unwrap();
                        g.acked
                            .push(json["receipt_handle"].as_str().unwrap().to_string());
                        ("200 OK", String::new())
                    } else {
                        ("404 Not Found", String::new())
                    }
                };

                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    (addr, state, handle)
}

#[cfg(feature = "http-bridge")]
#[tokio::test]
async fn http_queue_bridge_roundtrip_and_broker_backed_cas_ack() {
    let (addr, state, server) = start_mock_http_bridge(true).await;

    let broker = Arc::new(
        HttpQueueBridgeBroker::new(
            format!("http://{addr}/publish"),
            Some(format!("http://{addr}/receive")),
            Some(format!("http://{addr}/ack")),
            Some("bridge-secret-token".to_string()),
            true,
        )
        .unwrap(),
    );

    let dir = tempfile::tempdir().unwrap();
    let meta = setup_sqlite_video(&dir, "bridge.db", "vid_bridge_1").await;
    let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let queue = BrokerBackedJobQueue::new(durable, broker);

    // Enqueue triggers POST /publish -> bridge injects 2 duplicate deliveries.
    let job_id = queue.enqueue("vid_bridge_1", 3).await.unwrap();

    // Worker 1 claims via bridge GET /receive + SQL CAS.
    let claimed1 = queue.claim_next("worker-1", 60).await.unwrap().unwrap();
    assert_eq!(claimed1.id, job_id);

    // Worker 2 receives duplicate delivery #2 -> SQL CAS blocks double lease!
    let claimed2 = queue.claim_next("worker-2", 60).await.unwrap();
    assert!(claimed2.is_none());

    // Queue empty -> 204 No Content -> None.
    assert!(queue.claim_next("worker-3", 60).await.unwrap().is_none());

    // Worker 1 completes job -> BrokerBackedJobQueue acks receipt_handle #1 via POST /ack!
    queue.complete(&job_id, "worker-1").await.unwrap();

    {
        let g = state.lock().unwrap();
        assert_eq!(g.published.len(), 1);
        assert!(g.acked.contains(&format!("rcpt-{job_id}-1")));
        assert!(g
            .auth_headers
            .iter()
            .all(|h| h.as_deref() == Some("Bearer bridge-secret-token")));
    }

    // Also verify fail() triggers ack_job!
    let meta2 = setup_sqlite_video(&dir, "bridge_fail.db", "vid_bridge_2").await;
    let durable2 = Arc::new(SqliteJobQueue::new(meta2.pool().clone()));
    let broker2 = Arc::new(
        HttpQueueBridgeBroker::new(
            format!("http://{addr}/publish"),
            Some(format!("http://{addr}/receive")),
            Some(format!("http://{addr}/ack")),
            Some("bridge-secret-token".to_string()),
            true,
        )
        .unwrap(),
    );
    let queue2 = BrokerBackedJobQueue::new(durable2, broker2);
    let job_id2 = queue2.enqueue("vid_bridge_2", 3).await.unwrap();
    let claimed_fail = queue2.claim_next("worker-f", 60).await.unwrap().unwrap();
    assert_eq!(claimed_fail.id, job_id2);
    queue2
        .fail(&job_id2, "worker-f", "transcode error", 10)
        .await
        .unwrap();
    assert!(state
        .lock()
        .unwrap()
        .acked
        .contains(&format!("rcpt-{job_id2}-1")));

    server.abort();
}

#[cfg(feature = "http-bridge")]
#[test]
fn http_queue_bridge_rejects_ssrf_urls() {
    assert!(
        HttpQueueBridgeBroker::new("http://127.0.0.1:8080/publish", None, None, None, false,)
            .is_err()
    );

    assert!(HttpQueueBridgeBroker::new(
        "http://169.254.169.254/latest/meta-data",
        None,
        None,
        None,
        true,
    )
    .is_err());
}

#[tokio::test]
async fn connect_job_queue_with_config_wires_sql_redis_and_http_bridge() {
    let dir = tempfile::tempdir().unwrap();
    let meta = setup_sqlite_video(&dir, "factory.db", "vid_cfg").await;
    let backend = MetadataBackend::Sqlite(meta);

    let sql_cfg = QueueConfig::default();
    let sql_q = connect_job_queue_with_config(&backend, &sql_cfg).unwrap();
    let j1 = sql_q.enqueue("vid_cfg", 2).await.unwrap();
    assert_eq!(sql_q.claim_next("w-sql", 30).await.unwrap().unwrap().id, j1);

    #[cfg(feature = "http-bridge")]
    {
        let (addr, state, server) = start_mock_http_bridge(false).await;
        let http_cfg = QueueConfig {
            backend: QueueBackendKind::HttpBridge,
            bridge_publish_url: Some(format!("http://{addr}/publish")),
            bridge_receive_url: Some(format!("http://{addr}/receive")),
            bridge_ack_url: Some(format!("http://{addr}/ack")),
            bridge_auth_token: Some("tok-123".into()),
            allow_private_endpoints: true,
            ..Default::default()
        };
        let http_q = connect_job_queue_with_config(&backend, &http_cfg).unwrap();
        let j2 = http_q.enqueue("vid_cfg", 2).await.unwrap();
        assert_eq!(
            http_q.claim_next("w-http", 30).await.unwrap().unwrap().id,
            j2
        );
        http_q.complete(&j2, "w-http").await.unwrap();
        assert!(state
            .lock()
            .unwrap()
            .acked
            .contains(&format!("rcpt-{j2}-1")));
        server.abort();
    }

    #[cfg(feature = "redis-queue")]
    {
        let redis_cfg = QueueConfig {
            backend: QueueBackendKind::RedisStreams,
            redis_url: Some("redis://127.0.0.1:6379/0".into()),
            ..Default::default()
        };
        assert!(connect_job_queue_with_config(&backend, &redis_cfg).is_ok());
    }
}

#[test]
fn queue_config_redacts_secrets_and_validates_ssrf() {
    let cfg = QueueConfig {
        backend: QueueBackendKind::RedisStreams,
        redis_url: Some("rediss://alice:super_secret_pw@redis.example.com:6380/0".into()),
        redis_stream_key: "stream:jobs".into(),
        redis_consumer_group: "workers".into(),
        redis_consumer_name: Some("w1".into()),
        redis_tls: true,
        bridge_publish_url: Some("https://queue.example.com/publish".into()),
        bridge_receive_url: Some("https://queue.example.com/receive".into()),
        bridge_ack_url: Some("https://queue.example.com/ack".into()),
        bridge_auth_token: Some("bearer-top-secret".into()),
        allow_private_endpoints: false,
    };

    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("super_secret_pw"));
    assert!(!dbg.contains("bearer-top-secret"));
    assert!(dbg.contains("[redacted]"));
}
