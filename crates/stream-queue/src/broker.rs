//! Pluggable external message-broker push adapters (SQS/HTTP, Redis RESP2, NATS) backed by
//! durable SQL lease CAS so duplicate broker deliveries never cause double-transcoding.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "redis-queue", feature = "sqs"))]
use stream_core::CoreError;
use stream_core::{CoreResult, ExpiredLeaseSweepReport, HeartbeatOutcome, JobQueue, TranscodeJob};
use tokio::sync::Notify;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerJobMessage {
    pub job_id: String,
    pub video_id: String,
}

/// Strategy port for external queue push/pop notifications (`SQS`, `Redis Streams/List`, `NATS`).
#[async_trait]
pub trait QueueBrokerTransport: Send + Sync {
    fn broker_name(&self) -> &'static str;
    async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()>;
    async fn receive_job(&self, max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>>;
}

/// Redis RESP2 list transport (`RPUSH` / `LPOP`) implemented directly over `tokio::net::TcpStream`
/// without external driver lock-in (`cfg(feature = "redis-queue")`).
#[cfg(feature = "redis-queue")]
#[derive(Debug, Clone)]
pub struct RedisRespBroker {
    pub addr: String,
    pub list_key: String,
}

#[cfg(feature = "redis-queue")]
impl RedisRespBroker {
    pub fn new(addr: impl Into<String>, list_key: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            list_key: list_key.into(),
        }
    }

    async fn send_resp(&self, args: &[&str]) -> CoreResult<String> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpStream;

        let io_timeout = Duration::from_secs(5);
        let fut = async {
            let stream = TcpStream::connect(&self.addr).await.map_err(|err| {
                CoreError::External(format!(
                    "failed to connect Redis broker '{}': {err}",
                    self.addr
                ))
            })?;
            let (read_half, mut write_half) = stream.into_split();

            let mut cmd = format!("*{}\r\n", args.len());
            for a in args {
                cmd.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
            }
            write_half.write_all(cmd.as_bytes()).await.map_err(|err| {
                CoreError::External(format!("failed writing Redis command: {err}"))
            })?;

            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            reader.read_line(&mut line).await.map_err(|err| {
                CoreError::External(format!("failed reading Redis response: {err}"))
            })?;
            if let Some(err_msg) = line.strip_prefix('-') {
                return Err(CoreError::External(format!(
                    "Redis broker returned error: {}",
                    err_msg.trim()
                )));
            }
            if let Some(rest) = line.strip_prefix('$') {
                let len: isize = rest.trim().parse().unwrap_or(-1);
                if len < 0 {
                    return Ok(String::new());
                }
                let mut payload = vec![0u8; len as usize];
                tokio::io::AsyncReadExt::read_exact(&mut reader, &mut payload)
                    .await
                    .map_err(|err| CoreError::External(format!("Redis bulk read error: {err}")))?;
                Ok(String::from_utf8_lossy(&payload).into_owned())
            } else {
                Ok(line)
            }
        };
        tokio::time::timeout(io_timeout, fut)
            .await
            .map_err(|_| CoreError::External(format!("Redis broker '{}' timed out", self.addr)))?
    }
}

#[cfg(feature = "redis-queue")]
#[async_trait]
impl QueueBrokerTransport for RedisRespBroker {
    fn broker_name(&self) -> &'static str {
        "redis_streams"
    }

    async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()> {
        let json = serde_json::to_string(msg)
            .map_err(|err| CoreError::External(format!("serialize broker msg: {err}")))?;
        let _ = self.send_resp(&["RPUSH", &self.list_key, &json]).await?;
        Ok(())
    }

    async fn receive_job(&self, _max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
        let raw = self.send_resp(&["LPOP", &self.list_key]).await?;
        if raw.trim().is_empty() {
            return Ok(None);
        }
        let parsed = serde_json::from_str::<BrokerJobMessage>(&raw)
            .map_err(|err| CoreError::External(format!("invalid broker msg: {err}")))?;
        Ok(Some(parsed))
    }
}

/// HTTP webhook / SQS bridge transport (`cfg(feature = "sqs")`).
#[cfg(feature = "sqs")]
#[derive(Debug, Clone)]
pub struct HttpQueueBridgeBroker {
    pub publish_url: String,
    pub client: reqwest::Client,
}

#[cfg(feature = "sqs")]
#[async_trait]
impl QueueBrokerTransport for HttpQueueBridgeBroker {
    fn broker_name(&self) -> &'static str {
        "sqs"
    }

    async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()> {
        self.client
            .post(&self.publish_url)
            .json(msg)
            .send()
            .await
            .map_err(|err| CoreError::External(format!("SQS bridge publish error: {err}")))?
            .error_for_status()
            .map_err(|err| CoreError::External(format!("SQS bridge status error: {err}")))?;
        Ok(())
    }

    async fn receive_job(&self, _max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
        Ok(None)
    }
}

/// Decorator around durable SQL [`JobQueue`] using push broker dispatch for fast worker wake
/// and SQL CAS `claim_job_by_id` to guarantee at-most-once active lease per job despite duplicates.
#[derive(Clone)]
pub struct BrokerBackedJobQueue {
    durable: Arc<dyn JobQueue>,
    broker: Arc<dyn QueueBrokerTransport>,
    wake: Arc<Notify>,
}

impl BrokerBackedJobQueue {
    pub fn new(durable: Arc<dyn JobQueue>, broker: Arc<dyn QueueBrokerTransport>) -> Self {
        Self {
            durable,
            broker,
            wake: Arc::new(Notify::new()),
        }
    }
}

#[async_trait]
impl JobQueue for BrokerBackedJobQueue {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
        let job_id = self.durable.enqueue(video_id, max_attempts).await?;
        let msg = BrokerJobMessage {
            job_id: job_id.clone(),
            video_id: video_id.to_string(),
        };
        if let Err(err) = self.broker.publish_job(&msg).await {
            tracing::warn!(
                broker = self.broker.broker_name(),
                job_id = %job_id,
                error = %err,
                "failed external broker push; SQL durable polling fallback remains intact"
            );
        } else {
            self.wake.notify_waiters();
        }
        Ok(job_id)
    }

    async fn claim_next(
        &self,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        loop {
            match self.broker.receive_job(Duration::from_millis(0)).await {
                Ok(Some(msg)) => {
                    if let Some(job) = self
                        .durable
                        .claim_job_by_id(&msg.job_id, worker_id, lease_secs)
                        .await?
                    {
                        return Ok(Some(job));
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    tracing::warn!(
                        broker = self.broker.broker_name(),
                        error = %err,
                        "external broker receive failed; falling back to durable SQL poll"
                    );
                    break;
                }
            }
        }
        self.durable.claim_next(worker_id, lease_secs).await
    }

    async fn claim_job_by_id(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.durable
            .claim_job_by_id(job_id, worker_id, lease_secs)
            .await
    }

    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()> {
        self.durable.heartbeat(job_id, worker_id, lease_secs).await
    }

    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        self.durable
            .heartbeat_checked(job_id, worker_id, lease_secs)
            .await
    }

    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.durable.complete(job_id, worker_id).await
    }

    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()> {
        self.durable
            .fail(job_id, worker_id, error, retry_after_secs)
            .await
    }

    async fn release_lease(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.durable.release_lease(job_id, worker_id).await?;
        self.wake.notify_one();
        Ok(())
    }

    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
    ) -> CoreResult<()> {
        self.durable
            .release_lease_after(job_id, worker_id, delay)
            .await?;
        if delay.is_zero() {
            self.wake.notify_one();
        }
        Ok(())
    }

    async fn wait_until_ready(&self, max_wait: Duration) {
        tokio::select! {
            biased;
            _ = self.wake.notified() => {}
            _ = self.durable.wait_until_ready(max_wait) => {}
        }
    }

    async fn reclaim_or_deadletter_expired_leases(
        &self,
        now: DateTime<Utc>,
        retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        let report = self
            .durable
            .reclaim_or_deadletter_expired_leases(now, retry_after_secs)
            .await?;
        for (job_id, video_id) in &report.requeued {
            let msg = BrokerJobMessage {
                job_id: job_id.clone(),
                video_id: video_id.clone(),
            };
            if let Err(err) = self.broker.publish_job(&msg).await {
                tracing::warn!(
                    broker = self.broker.broker_name(),
                    job_id = %job_id,
                    error = %err,
                    "failed broker re-publish for reclaimed lease; SQL polling fallback intact"
                );
            }
        }
        if !report.requeued.is_empty() {
            self.wake.notify_waiters();
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use chrono::Utc;
    use stream_core::{
        ManifestMode, MetadataStore, SourceType, UploadSession, VideoAsset, VideoStatus,
    };
    use stream_metadata::SqliteMetadataStore;

    use super::*;
    use crate::SqliteJobQueue;

    struct DuplicateDeliveryMockBroker {
        msgs: Mutex<VecDeque<BrokerJobMessage>>,
    }

    #[async_trait]
    impl QueueBrokerTransport for DuplicateDeliveryMockBroker {
        fn broker_name(&self) -> &'static str {
            "mock_sqs"
        }

        async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()> {
            // Intentionally inject TWO duplicate deliveries for every enqueue!
            let mut g = self.msgs.lock().unwrap();
            g.push_back(msg.clone());
            g.push_back(msg.clone());
            Ok(())
        }

        async fn receive_job(&self, _max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
            Ok(self.msgs.lock().unwrap().pop_front())
        }
    }

    #[tokio::test]
    async fn broker_duplicate_delivery_is_fenced_by_sql_cas() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("q.db").display());
        let meta = SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap();
        let now = Utc::now();
        meta.create_video(
            &VideoAsset {
                id: "vid_dup".into(),
                tenant_id: None,
                title: Some("Dup".into()),
                original_filename: Some("a.mp4".into()),
                source_type: SourceType::VodUpload,
                manifest_mode: ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_dup/raw/source.mp4".into()),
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
                id: "up_dup".into(),
                video_id: "vid_dup".into(),
                target_key: "videos/vid_dup/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 10,
                received_bytes: 10,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

        let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
        let broker = Arc::new(DuplicateDeliveryMockBroker {
            msgs: Mutex::new(VecDeque::new()),
        });
        let queue = BrokerBackedJobQueue::new(durable, broker);
        let job_id = queue.enqueue("vid_dup", 3).await.unwrap();

        // Worker 1 receives delivery #1 and claims successfully.
        let claimed1 = queue.claim_next("worker-1", 60).await.unwrap();
        assert_eq!(claimed1.unwrap().id, job_id);

        // Worker 2 receives duplicate delivery #2 of same job_id -> SQL CAS blocks double lease!
        let claimed2 = queue.claim_next("worker-2", 60).await.unwrap();
        assert!(claimed2.is_none());
    }

    struct FailingBroker;

    #[async_trait]
    impl QueueBrokerTransport for FailingBroker {
        fn broker_name(&self) -> &'static str {
            "failing_mock"
        }
        async fn publish_job(&self, _msg: &BrokerJobMessage) -> CoreResult<()> {
            Err(CoreError::External("redis down".into()))
        }
        async fn receive_job(&self, _max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
            Err(CoreError::External("redis down".into()))
        }
    }

    #[tokio::test]
    async fn failing_broker_falls_back_to_durable_sql_claim() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("fb.db").display());
        let meta = SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap();
        let now = Utc::now();
        meta.create_video(
            &VideoAsset {
                id: "vid_fb".into(),
                tenant_id: None,
                title: Some("FB".into()),
                original_filename: Some("a.mp4".into()),
                source_type: SourceType::VodUpload,
                manifest_mode: ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_fb/raw/source.mp4".into()),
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
                id: "up_fb".into(),
                video_id: "vid_fb".into(),
                target_key: "videos/vid_fb/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 10,
                received_bytes: 10,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

        let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
        let queue = BrokerBackedJobQueue::new(durable, Arc::new(FailingBroker));
        let job_id = queue.enqueue("vid_fb", 3).await.unwrap();
        let claimed = queue.claim_next("worker-fb", 60).await.unwrap();
        assert_eq!(claimed.unwrap().id, job_id);
    }
}
