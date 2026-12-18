use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::{CoreError, WebhookConfig, WebhookEvent, WebhookNotifier};
use stream_worker::HttpWebhookNotifier;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[derive(Debug)]
struct RecordedWebhook {
    attempts: usize,
    path: String,
    signature: Option<String>,
    timestamp: Option<String>,
    content_type: Option<String>,
    body: Vec<u8>,
}

#[derive(Clone, Copy)]
enum MockFailure {
    Status(&'static str),
    DelayThen200(Duration),
}

async fn spawn_mock_webhook_server(
    failures: Vec<MockFailure>,
) -> (
    SocketAddr,
    Arc<AtomicUsize>,
    mpsc::Receiver<RecordedWebhook>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::channel(16);
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts);
    let failures = Arc::new(failures);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let attempt = attempts_clone.fetch_add(1, Ordering::SeqCst) + 1;
            let tx = tx.clone();
            let failures = Arc::clone(&failures);

            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_length = 0usize;

                loop {
                    let n = socket.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);

                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let headers_str = String::from_utf8_lossy(&buf[..pos]);
                            for line in headers_str.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        content_length = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }

                    if let Some(end) = header_end {
                        if buf.len() >= end + content_length {
                            break;
                        }
                    }
                }

                let end = header_end.unwrap_or(buf.len());
                let headers_str = String::from_utf8_lossy(&buf[..end]);
                let mut lines = headers_str.lines();
                let request_line = lines.next().unwrap_or_default();
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_string();

                let mut signature = None;
                let mut timestamp = None;
                let mut content_type = None;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("x-stream-signature") {
                            signature = Some(v.trim().to_string());
                        } else if k.trim().eq_ignore_ascii_case("x-stream-timestamp") {
                            timestamp = Some(v.trim().to_string());
                        } else if k.trim().eq_ignore_ascii_case("content-type") {
                            content_type = Some(v.trim().to_string());
                        }
                    }
                }
                let body = buf[end..].to_vec();

                match failures.get(attempt - 1).copied() {
                    Some(MockFailure::Status(status_line)) => {
                        let resp = format!("HTTP/1.1 {status_line}\r\nContent-Length: 0\r\n\r\n");
                        let _ = socket.write_all(resp.as_bytes()).await;
                    }
                    Some(MockFailure::DelayThen200(delay)) => {
                        tokio::time::sleep(delay).await;
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                            .await;
                    }
                    None => {
                        let _ = socket
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        let _ = tx
                            .send(RecordedWebhook {
                                attempts: attempt,
                                path,
                                signature,
                                timestamp,
                                content_type,
                                body,
                            })
                            .await;
                    }
                }
            });
        }
    });

    (addr, attempts, rx, handle)
}

#[tokio::test]
async fn webhook_notifier_retries_500_and_sends_valid_hmac_signature() {
    let (addr, _attempts, mut rx, _handle) = spawn_mock_webhook_server(vec![
        MockFailure::Status("500 Internal Server Error"),
        MockFailure::Status("500 Internal Server Error"),
    ])
    .await;
    let notifier = HttpWebhookNotifier::new(WebhookConfig {
        url: Some(format!("http://{addr}/hook")),
        secret: Some("topsecret".into()),
        timeout_secs: 2,
        max_retries: 3,
        allow_private_urls: true,
    });
    notifier
        .notify(WebhookEvent::ready("vid_1", None))
        .await
        .unwrap();
    let req = rx.recv().await.unwrap();
    assert_eq!(req.attempts, 3);
    assert_eq!(req.path, "/hook");
    assert_eq!(req.content_type.as_deref(), Some("application/json"));

    let ts = req.timestamp.expect("expected X-Stream-Timestamp header");
    let _parsed_ts: i64 = ts.parse().expect("X-Stream-Timestamp must be unix seconds");
    let sig = req.signature.expect("expected X-Stream-Signature header");
    assert!(sig.starts_with("sha256="));
    assert_eq!(
        sig,
        HttpWebhookNotifier::sign_payload_with_timestamp("topsecret", &ts, &req.body)
    );

    let parsed: WebhookEvent = serde_json::from_slice(&req.body).unwrap();
    assert_eq!(parsed.video_id, "vid_1");
    assert_eq!(parsed.event_type, "video.ready");
}

#[tokio::test]
async fn webhook_notifier_noop_when_url_missing_or_empty() {
    let notifier_none = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: None,
            secret: Some("secret".into()),
            timeout_secs: 1,
            max_retries: 3,
            allow_private_urls: false,
        },
        10,
    );
    notifier_none
        .notify(WebhookEvent::ready("vid_noop_1", None))
        .await
        .unwrap();

    let notifier_empty = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: Some("   ".into()),
            secret: None,
            timeout_secs: 1,
            max_retries: 3,
            allow_private_urls: false,
        },
        10,
    );
    notifier_empty
        .notify(WebhookEvent::ready("vid_noop_2", Some("".into())))
        .await
        .unwrap();
}

#[tokio::test]
async fn webhook_notifier_prefers_override_url_and_omits_signature_without_secret() {
    let (default_addr, default_attempts, _default_rx, _default_handle) =
        spawn_mock_webhook_server(vec![]).await;
    let (override_addr, _override_attempts, mut override_rx, _override_handle) =
        spawn_mock_webhook_server(vec![]).await;

    let notifier = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: Some(format!("http://{default_addr}/default")),
            secret: None,
            timeout_secs: 2,
            max_retries: 2,
            allow_private_urls: true,
        },
        10,
    );

    notifier
        .notify(WebhookEvent::failed(
            "vid_override",
            "transcode failed",
            Some(format!("http://{override_addr}/custom")),
        ))
        .await
        .unwrap();

    assert_eq!(default_attempts.load(Ordering::SeqCst), 0);
    let req = override_rx.recv().await.unwrap();
    assert_eq!(req.path, "/custom");
    assert_eq!(req.signature, None);
    let parsed: WebhookEvent = serde_json::from_slice(&req.body).unwrap();
    assert_eq!(parsed.event_type, "video.failed");
    assert_eq!(parsed.error_message.as_deref(), Some("transcode failed"));
}

#[tokio::test]
async fn webhook_notifier_retries_429_and_timeouts() {
    let (addr, _attempts, mut rx, _handle) = spawn_mock_webhook_server(vec![
        MockFailure::Status("429 Too Many Requests"),
        MockFailure::DelayThen200(Duration::from_millis(1_500)),
    ])
    .await;

    let notifier = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: Some(format!("http://{addr}/retry")),
            secret: Some("".into()),
            timeout_secs: 1,
            max_retries: 3,
            allow_private_urls: true,
        },
        10,
    );

    notifier
        .notify(WebhookEvent::ready("vid_retry", None))
        .await
        .unwrap();

    let req = rx.recv().await.unwrap();
    assert_eq!(req.attempts, 3);
    assert_eq!(req.signature, None);
}

#[tokio::test]
async fn webhook_notifier_does_not_retry_non_retryable_4xx() {
    let (addr, attempts, _rx, _handle) =
        spawn_mock_webhook_server(vec![MockFailure::Status("400 Bad Request")]).await;

    let notifier = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: Some(format!("http://{addr}/bad")),
            secret: None,
            timeout_secs: 1,
            max_retries: 3,
            allow_private_urls: true,
        },
        10,
    );

    let err = notifier
        .notify(WebhookEvent::ready("vid_400", None))
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::External(_)));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn webhook_notifier_errors_after_exhausting_retries_on_500_and_network_errors() {
    let (addr, attempts, _rx, _handle) = spawn_mock_webhook_server(vec![
        MockFailure::Status("503 Service Unavailable"),
        MockFailure::Status("502 Bad Gateway"),
        MockFailure::Status("500 Internal Server Error"),
    ])
    .await;

    let notifier = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: Some(format!("http://{addr}/fail")),
            secret: None,
            timeout_secs: 1,
            max_retries: 3,
            allow_private_urls: true,
        },
        10,
    );

    let err = notifier
        .notify(WebhookEvent::ready("vid_500", None))
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::External(_)));
    assert_eq!(attempts.load(Ordering::SeqCst), 3);

    // Bind and immediately drop a listener so the port refuses connections.
    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);

    let net_notifier = HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: Some(format!("http://{closed_addr}/down")),
            secret: None,
            timeout_secs: 1,
            max_retries: 2,
            allow_private_urls: true,
        },
        10,
    );

    let net_err = net_notifier
        .notify(WebhookEvent::ready("vid_down", None))
        .await
        .unwrap_err();
    assert!(matches!(net_err, CoreError::External(_)));
}

#[test]
fn sign_payload_matches_known_rfc4231_hmac_sha256_vector() {
    // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
    let sig = HttpWebhookNotifier::sign_payload("Jefe", b"what do ya want for nothing?");
    assert_eq!(
        sig,
        "sha256=5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );

    let ts_sig =
        HttpWebhookNotifier::sign_payload_with_timestamp("secret", "1700000000", b"{\"ok\":true}");
    assert_eq!(
        ts_sig,
        HttpWebhookNotifier::sign_payload("secret", b"1700000000.{\"ok\":true}")
    );
}

#[tokio::test]
async fn webhook_notifier_blocks_ssrf_targets_by_default() {
    let (addr, attempts, _rx, _handle) = spawn_mock_webhook_server(vec![]).await;
    let notifier = HttpWebhookNotifier::new(WebhookConfig {
        url: None,
        secret: None,
        timeout_secs: 1,
        max_retries: 1,
        allow_private_urls: false,
    });

    for bad_url in [
        format!("http://{addr}/hook"),
        "http://169.254.169.254/latest/meta-data/".to_string(),
        "http://10.0.0.1/hook".to_string(),
        "http://[::1]:8080/hook".to_string(),
        "http://localhost:8080/hook".to_string(),
    ] {
        let err = notifier
            .deliver_once(WebhookEvent::ready("vid_ssrf", Some(bad_url)))
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn outbox_dispatcher_recovers_pending_event_after_simulated_crash_and_dead_letters_failures()
{
    use chrono::Utc;
    use stream_core::{
        MetadataStore, UploadSession, VideoAsset, VideoStatus, WebhookOutboxEntry,
        WebhookOutboxStatus,
    };
    use stream_metadata::SqliteMetadataStore;
    use stream_worker::OutboxDispatcher;

    let dir = tempfile::TempDir::new().unwrap();
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("crash.db").display()
    );

    // Simulate worker committing Ready + outbox event, then crashing before HTTP delivery.
    let (addr, _attempts, mut rx, _handle) = spawn_mock_webhook_server(vec![]).await;
    {
        let store = SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap();
        let asset = VideoAsset::new_vod(
            "vid_crash",
            Some("Crash Test".into()),
            None,
            Some(format!("http://{addr}/recovered")),
        );
        let upload = UploadSession {
            id: "up_crash".into(),
            video_id: "vid_crash".into(),
            target_key: "videos/vid_crash/raw/source.mp4".into(),
            storage_upload_id: None,
            total_bytes: 10,
            received_bytes: 10,
            completed: true,
            created_at: asset.created_at,
            updated_at: asset.updated_at,
        };
        store.create_video(&asset, &upload).await.unwrap();
        store
            .transition_video_status("vid_crash", VideoStatus::Queued, Some(0), None)
            .await
            .unwrap();
        store
            .transition_video_status("vid_crash", VideoStatus::Processing, Some(80), None)
            .await
            .unwrap();

        let event = WebhookEvent::ready("vid_crash", Some(format!("http://{addr}/recovered")));
        let now = Utc::now();
        let outbox_entry = WebhookOutboxEntry {
            id: "outbox_crash_1".into(),
            video_id: "vid_crash".into(),
            event_type: event.event_type.clone(),
            target_url: format!("http://{addr}/recovered"),
            payload_json: serde_json::to_string(&event).unwrap(),
            status: WebhookOutboxStatus::Pending,
            attempts: 0,
            max_attempts: 3,
            next_attempt_at: now,
            lease_token: None,
            last_error: None,
            created_at: now,
            updated_at: now,
        };
        store
            .transition_video_status_with_outbox(
                "vid_crash",
                VideoStatus::Ready,
                Some(100),
                None,
                Some(&outbox_entry),
            )
            .await
            .unwrap();
    }

    // Worker restarts against same SQLite DB and OutboxDispatcher delivers the recovered webhook.
    let recovered_store = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let notifier = Arc::new(HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: None,
            secret: Some("recovery-secret".into()),
            timeout_secs: 2,
            max_retries: 3,
            allow_private_urls: true,
        },
        10,
    ));
    let dispatcher = OutboxDispatcher::with_timing(
        recovered_store.clone(),
        notifier.clone(),
        Duration::from_millis(50),
        0,
    );

    let delivered = dispatcher.dispatch_due_once().await.unwrap();
    assert_eq!(delivered, 1);

    let req = rx.recv().await.unwrap();
    assert_eq!(req.path, "/recovered");
    let ts = req.timestamp.expect("expected X-Stream-Timestamp");
    assert_eq!(
        req.signature.as_deref(),
        Some(
            HttpWebhookNotifier::sign_payload_with_timestamp("recovery-secret", &ts, &req.body)
                .as_str()
        )
    );
    let status_after: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'outbox_crash_1'")
            .fetch_one(recovered_store.pool())
            .await
            .unwrap();
    assert_eq!(status_after, "delivered");

    // Exhausted retries transition an outbox entry to dead_letter without nested retry loops.
    let (fail_addr, fail_attempts, _fail_rx, _fail_handle) = spawn_mock_webhook_server(vec![
        MockFailure::Status("500 Internal Server Error"),
        MockFailure::Status("500 Internal Server Error"),
    ])
    .await;
    let now = Utc::now();
    let fail_event =
        WebhookEvent::failed("vid_crash", "bad", Some(format!("http://{fail_addr}/dl")));
    recovered_store
        .enqueue_webhook_outbox(&WebhookOutboxEntry {
            id: "outbox_dl_1".into(),
            video_id: "vid_crash".into(),
            event_type: fail_event.event_type.clone(),
            target_url: format!("http://{fail_addr}/dl"),
            payload_json: serde_json::to_string(&fail_event).unwrap(),
            status: WebhookOutboxStatus::Pending,
            attempts: 0,
            max_attempts: 2,
            next_attempt_at: now,
            lease_token: None,
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    assert_eq!(dispatcher.dispatch_due_once().await.unwrap(), 0);
    // OutboxDispatcher uses single-attempt delivery (1 HTTP request per dispatch pass, even with max_retries=3).
    assert_eq!(fail_attempts.load(Ordering::SeqCst), 1);
    let mid_status: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'outbox_dl_1'")
            .fetch_one(recovered_store.pool())
            .await
            .unwrap();
    assert_eq!(mid_status, "pending");

    assert_eq!(dispatcher.dispatch_due_once().await.unwrap(), 0);
    assert_eq!(fail_attempts.load(Ordering::SeqCst), 2);
    let dl_status: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'outbox_dl_1'")
            .fetch_one(recovered_store.pool())
            .await
            .unwrap();
    assert_eq!(dl_status, "dead_letter");
}

#[tokio::test]
async fn outbox_dispatcher_fences_concurrent_workers_and_avoids_head_of_line_blocking() {
    use chrono::Utc;
    use stream_core::{
        MetadataStore, UploadSession, VideoAsset, VideoStatus, WebhookOutboxEntry,
        WebhookOutboxStatus,
    };
    use stream_metadata::SqliteMetadataStore;
    use stream_worker::OutboxDispatcher;

    let dir = tempfile::TempDir::new().unwrap();
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("concurrent_outbox.db").display()
    );
    let store = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );

    let (fast_addr, fast_attempts, mut fast_rx, _fast_handle) =
        spawn_mock_webhook_server(vec![]).await;
    let (slow_addr, _slow_attempts, _slow_rx, _slow_handle) =
        spawn_mock_webhook_server(vec![MockFailure::DelayThen200(Duration::from_millis(800))])
            .await;

    for (vid, url, outbox_id) in [
        ("vid_slow", format!("http://{slow_addr}/slow"), "ob_slow"),
        ("vid_fast", format!("http://{fast_addr}/fast"), "ob_fast"),
    ] {
        let asset = VideoAsset::new_vod(vid, None, None, Some(url.clone()));
        let upload = UploadSession {
            id: format!("up_{vid}"),
            video_id: vid.into(),
            target_key: format!("videos/{vid}/raw/source.mp4"),
            storage_upload_id: None,
            total_bytes: 10,
            received_bytes: 10,
            completed: true,
            created_at: asset.created_at,
            updated_at: asset.updated_at,
        };
        store.create_video(&asset, &upload).await.unwrap();
        let now = Utc::now();
        let event = WebhookEvent::ready(vid, Some(url.clone()));
        store
            .enqueue_webhook_outbox(&WebhookOutboxEntry {
                id: outbox_id.into(),
                video_id: vid.into(),
                event_type: event.event_type.clone(),
                target_url: url,
                payload_json: serde_json::to_string(&event).unwrap(),
                status: WebhookOutboxStatus::Pending,
                attempts: 0,
                max_attempts: 3,
                next_attempt_at: now - chrono::Duration::seconds(5),
                lease_token: None,
                last_error: None,
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
    }

    // Deleted video's outbox row must NOT be delivered.
    let del_asset = VideoAsset::new_vod(
        "vid_deleted_hook",
        None,
        None,
        Some(format!("http://{fast_addr}/should-not-fire")),
    );
    let del_upload = UploadSession {
        id: "up_del_hook".into(),
        video_id: "vid_deleted_hook".into(),
        target_key: "videos/vid_deleted_hook/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: del_asset.created_at,
        updated_at: del_asset.updated_at,
    };
    store.create_video(&del_asset, &del_upload).await.unwrap();
    let now = Utc::now();
    let del_event = WebhookEvent::failed(
        "vid_deleted_hook",
        "err",
        Some(format!("http://{fast_addr}/should-not-fire")),
    );
    store
        .enqueue_webhook_outbox(&WebhookOutboxEntry {
            id: "ob_deleted".into(),
            video_id: "vid_deleted_hook".into(),
            event_type: del_event.event_type.clone(),
            target_url: format!("http://{fast_addr}/should-not-fire"),
            payload_json: serde_json::to_string(&del_event).unwrap(),
            status: WebhookOutboxStatus::Pending,
            attempts: 0,
            max_attempts: 3,
            next_attempt_at: now - chrono::Duration::seconds(5),
            lease_token: None,
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();
    store
        .transition_video_status("vid_deleted_hook", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    let notifier = Arc::new(HttpWebhookNotifier::with_backoff(
        WebhookConfig {
            url: None,
            secret: None,
            timeout_secs: 2,
            max_retries: 1,
            allow_private_urls: true,
        },
        10,
    ));

    // Two concurrent OutboxDispatchers racing on the same SQLite DB deliver ob_fast and ob_slow once each.
    let d1 = OutboxDispatcher::new(store.clone(), notifier.clone());
    let d2 = OutboxDispatcher::new(store.clone(), notifier.clone());
    let (res1, res2) = tokio::join!(d1.dispatch_due_once(), d2.dispatch_due_once());
    let total_delivered = res1.unwrap() + res2.unwrap();
    assert_eq!(total_delivered, 2);

    // ob_fast arrived even though ob_slow took 800ms; ob_deleted was skipped.
    let req = fast_rx.recv().await.unwrap();
    assert_eq!(req.path, "/fast");
    assert_eq!(fast_attempts.load(Ordering::SeqCst), 1);

    let ob_del_status: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'ob_deleted'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(ob_del_status, "dead_letter");
}

#[tokio::test]
async fn orchestrator_terminal_failure_and_upload_expiry_commit_video_failed_outbox_and_deliver() {
    use std::ops::RangeInclusive;
    use std::path::Path;

    use async_trait::async_trait;
    use bytes::Bytes;
    use chrono::Utc;
    use futures_util::stream;
    use stream_core::{
        AppConfig, BoxAsyncRead, ByteStream, HeartbeatOutcome, JobQueue, MediaInspector,
        MediaProbe, MetadataStore, ObjectMeta, PackageArtifacts, PackageRequest, Packager,
        ProgressSink, StorageBackend, StorageKeys, TranscodeArtifacts, TranscodeEngine,
        TranscodeJob, TranscodeRequest, UploadHandle, UploadSession, VideoAsset, VideoStatus,
    };
    use stream_metadata::SqliteMetadataStore;
    use stream_worker::{CancellationRegistry, OrchestratorDeps, PipelineOrchestrator};
    use tokio_util::sync::CancellationToken;

    struct StubStorage;
    #[async_trait]
    impl StorageBackend for StubStorage {
        async fn put_stream(&self, _key: &str, _reader: BoxAsyncRead) -> Result<u64, CoreError> {
            Ok(0)
        }
        async fn put_bytes(&self, _key: &str, _bytes: Bytes) -> Result<(), CoreError> {
            Ok(())
        }
        async fn open_read(
            &self,
            _key: &str,
            _range: Option<RangeInclusive<u64>>,
        ) -> Result<ByteStream, CoreError> {
            let chunk = Bytes::from_static(b"raw");
            Ok(Box::pin(stream::once(async move { Ok(chunk) })))
        }
        async fn stat(&self, _key: &str) -> Result<ObjectMeta, CoreError> {
            Err(CoreError::NotFound("unused".into()))
        }
        async fn delete_prefix(&self, _prefix: &str) -> Result<(), CoreError> {
            Ok(())
        }
        async fn init_upload(
            &self,
            upload_id: &str,
            target_key: &str,
        ) -> Result<UploadHandle, CoreError> {
            Ok(UploadHandle {
                upload_id: upload_id.into(),
                target_key: target_key.into(),
                backend_upload_id: None,
            })
        }
        async fn append_upload_chunk(
            &self,
            _handle: &UploadHandle,
            _offset: u64,
            _reader: BoxAsyncRead,
        ) -> Result<u64, CoreError> {
            Ok(0)
        }
        async fn copy_object(&self, _src_key: &str, _dst_key: &str) -> Result<(), CoreError> {
            Ok(())
        }
        async fn finalize_upload(
            &self,
            _handle: &UploadHandle,
            _target_key: &str,
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn abort_upload(&self, _handle: &UploadHandle) -> Result<(), CoreError> {
            Ok(())
        }
        fn public_url(&self, _key: &str) -> Option<String> {
            None
        }
    }

    struct StubQueue;
    #[async_trait]
    impl JobQueue for StubQueue {
        async fn enqueue(&self, _video_id: &str, _max_attempts: u32) -> Result<String, CoreError> {
            Ok("j1".into())
        }
        async fn claim_next(
            &self,
            _worker_id: &str,
            _lease_secs: i64,
        ) -> Result<Option<TranscodeJob>, CoreError> {
            Ok(None)
        }
        async fn heartbeat(
            &self,
            _job_id: &str,
            _worker_id: &str,
            _lease_secs: i64,
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn heartbeat_checked(
            &self,
            _job_id: &str,
            _worker_id: &str,
            _lease_secs: i64,
        ) -> Result<HeartbeatOutcome, CoreError> {
            Ok(HeartbeatOutcome::Continue)
        }
        async fn complete(&self, _job_id: &str, _worker_id: &str) -> Result<(), CoreError> {
            Ok(())
        }
        async fn fail(
            &self,
            _job_id: &str,
            _worker_id: &str,
            _error: &str,
            _retry_after_secs: i64,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    struct FailingInspector;
    #[async_trait]
    impl MediaInspector for FailingInspector {
        async fn probe(&self, _input_path: &Path) -> Result<MediaProbe, CoreError> {
            Err(CoreError::Media("corrupt stream header".into()))
        }
    }

    struct DummyTranscoder;
    #[async_trait]
    impl TranscodeEngine for DummyTranscoder {
        async fn transcode(
            &self,
            _req: TranscodeRequest,
            _progress: ProgressSink,
            _cancel: CancellationToken,
        ) -> Result<TranscodeArtifacts, CoreError> {
            unreachable!()
        }
    }

    struct DummyPackager;
    #[async_trait]
    impl Packager for DummyPackager {
        async fn package(
            &self,
            _req: PackageRequest,
            _cancel: CancellationToken,
        ) -> Result<PackageArtifacts, CoreError> {
            unreachable!()
        }
    }

    let dir = tempfile::TempDir::new().unwrap();
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("orch_outbox.db").display()
    );
    let store = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );

    let (addr, _attempts, mut rx, _handle) = spawn_mock_webhook_server(vec![]).await;
    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    cfg.server.upload_expiry_secs = 60;
    cfg.webhooks.allow_private_urls = true;
    cfg.webhooks.secret = Some("orch-hook-secret".into());

    let webhook: Arc<dyn WebhookNotifier> =
        Arc::new(HttpWebhookNotifier::with_backoff(cfg.webhooks.clone(), 10));
    let stub_storage: Arc<dyn StorageBackend> = Arc::new(StubStorage);
    let orchestrator = PipelineOrchestrator::new(
        OrchestratorDeps {
            storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
                Arc::clone(&stub_storage),
                "local",
            )),
            storage: stub_storage,
            metadata: store.clone(),
            queue: Arc::new(StubQueue),
            inspector: Arc::new(FailingInspector),
            transcoder: Arc::new(DummyTranscoder),
            packager: Arc::new(DummyPackager),
            webhook,
            cancellation: Arc::new(CancellationRegistry::new()),
            metrics: Arc::new(stream_core::NoopMetricsRecorder),
        },
        cfg,
    );

    // 1. Terminal transcode failure commits Failed + video.failed outbox row + HTTP delivery
    let hook_url = format!("http://{addr}/failed");
    let asset = VideoAsset::new_vod("vid_term_fail", None, None, Some(hook_url.clone()));
    let upload = UploadSession {
        id: "up_term_fail".into(),
        video_id: "vid_term_fail".into(),
        target_key: StorageKeys::raw_source("vid_term_fail", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 3,
        received_bytes: 3,
        completed: true,
        created_at: asset.created_at,
        updated_at: asset.updated_at,
    };
    store.create_video(&asset, &upload).await.unwrap();
    store
        .transition_video_status("vid_term_fail", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();

    let job = TranscodeJob {
        id: "job_term_fail".into(),
        video_id: "vid_term_fail".into(),
        source_key: upload.target_key.clone(),
        attempts: 3,
        max_attempts: 3,
        dispatch_generation: 1,
        claimed_by: Some("worker-1".into()),
        lease_expires_at: None,
        next_run_at: Utc::now(),
        last_error: None,
        parent_job_id: None,
        job_kind: "full".into(),
        chunk_index: None,
        chunk_meta_json: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    assert!(orchestrator.process_job(job).await.is_err());

    assert_eq!(
        store.get_video("vid_term_fail").await.unwrap().status,
        VideoStatus::Failed
    );
    let req1 = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let parsed1: WebhookEvent = serde_json::from_slice(&req1.body).unwrap();
    assert_eq!(parsed1.video_id, "vid_term_fail");
    assert_eq!(parsed1.event_type, "video.failed");

    // 2. Upload expiration reaps upload, emits video.failed outbox row, and delivers webhook
    let exp_url = format!("http://{addr}/expired");
    let exp_asset = VideoAsset::new_vod("vid_exp_orch", None, None, Some(exp_url));
    let exp_upload = UploadSession {
        id: "up_exp_orch".into(),
        video_id: "vid_exp_orch".into(),
        target_key: StorageKeys::raw_source("vid_exp_orch", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 0,
        completed: false,
        created_at: exp_asset.created_at,
        updated_at: exp_asset.updated_at,
    };
    store.create_video(&exp_asset, &exp_upload).await.unwrap();
    let old_ts = (Utc::now() - chrono::Duration::seconds(3600))
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    sqlx::query("UPDATE upload_sessions SET updated_at = ?1 WHERE id = 'up_exp_orch'")
        .bind(&old_ts)
        .execute(store.pool())
        .await
        .unwrap();

    let cleaned = orchestrator.cleanup_expired_uploads().await.unwrap();
    assert_eq!(cleaned, 1);
    assert_eq!(
        store.get_video("vid_exp_orch").await.unwrap().status,
        VideoStatus::Failed
    );

    let req2 = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(req2.path, "/expired");
    let parsed2: WebhookEvent = serde_json::from_slice(&req2.body).unwrap();
    assert_eq!(parsed2.video_id, "vid_exp_orch");
    assert_eq!(parsed2.event_type, "video.failed");
    assert_eq!(parsed2.error_message.as_deref(), Some("upload expired"));
}
