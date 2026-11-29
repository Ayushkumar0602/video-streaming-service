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
                let mut content_type = None;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("x-stream-signature") {
                            signature = Some(v.trim().to_string());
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
    });
    notifier
        .notify(WebhookEvent::ready("vid_1", None))
        .await
        .unwrap();
    let req = rx.recv().await.unwrap();
    assert_eq!(req.attempts, 3);
    assert_eq!(req.path, "/hook");
    assert_eq!(req.content_type.as_deref(), Some("application/json"));

    let sig = req.signature.expect("expected X-Stream-Signature header");
    assert!(sig.starts_with("sha256="));
    assert_eq!(
        sig,
        HttpWebhookNotifier::sign_payload("topsecret", &req.body)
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
            max_retries: 1,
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
    assert_eq!(
        req.signature.as_deref(),
        Some(HttpWebhookNotifier::sign_payload("recovery-secret", &req.body).as_str())
    );
    let status_after: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'outbox_crash_1'")
            .fetch_one(recovered_store.pool())
            .await
            .unwrap();
    assert_eq!(status_after, "delivered");

    // Exhausted retries transition an outbox entry to dead_letter.
    let (fail_addr, _, _fail_rx, _fail_handle) = spawn_mock_webhook_server(vec![
        MockFailure::Status("400 Bad Request"),
        MockFailure::Status("400 Bad Request"),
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
            last_error: None,
            created_at: now,
            updated_at: now,
        })
        .await
        .unwrap();

    assert_eq!(dispatcher.dispatch_due_once().await.unwrap(), 0);
    let mid_status: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'outbox_dl_1'")
            .fetch_one(recovered_store.pool())
            .await
            .unwrap();
    assert_eq!(mid_status, "pending");

    assert_eq!(dispatcher.dispatch_due_once().await.unwrap(), 0);
    let dl_status: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'outbox_dl_1'")
            .fetch_one(recovered_store.pool())
            .await
            .unwrap();
    assert_eq!(dl_status, "dead_letter");
}
