//! Durable job queueing, push compute dispatch, and executor port abstractions.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::{
    ChunkFanoutItem, ComputeAttachmentSpec, ComputeDispatchReceipt, ComputeDispatchRequest,
    CoreError, CoreResult, ExpiredLeaseSweepReport, TranscodeJob,
};

/// Outcome returned by [`JobQueue::heartbeat_checked`] indicating whether a leased job should
/// continue executing or abort due to remote cancellation/deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    Continue,
    CancelRequested,
}

/// Port for durable transcode job queueing and lease-based worker execution.
#[async_trait]
pub trait JobQueue: Send + Sync {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String>;
    /// Atomically checks per-tenant `max_active_jobs` quota, transitions `video_id` from
    /// `uploading` to `queued`, and inserts a pending transcode job. Returns `Ok(None)` when
    /// the video is already `ready`, `processing`, or `queued` with an existing active job.
    async fn enqueue_admitted_job(
        &self,
        video_id: &str,
        max_attempts: u32,
    ) -> CoreResult<Option<String>> {
        self.enqueue(video_id, max_attempts).await.map(Some)
    }
    async fn claim_next(
        &self,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>>;
    /// Claims a specific `job_id` atomically for single-shot compute execution (`--mode worker-once`).
    async fn claim_job_by_id(
        &self,
        _job_id: &str,
        _worker_id: &str,
        _lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "claim_job_by_id is not supported on this job queue".into(),
        ))
    }
    /// Looks up a single durable job record by `job_id` without modifying its lease state.
    async fn get_job(&self, _job_id: &str) -> CoreResult<Option<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "get_job is not supported on this job queue".into(),
        ))
    }
    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()>;
    /// Renews the worker lease for `job_id` and checks whether the parent video was deleted or
    /// cancelled remotely, returning [`HeartbeatOutcome::CancelRequested`] if so.
    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        self.heartbeat(job_id, worker_id, lease_secs)
            .await
            .map(|()| HeartbeatOutcome::Continue)
    }
    /// Lease-fenced heartbeat enforcing expected `(attempt, dispatch_generation)` when provided.
    async fn heartbeat_checked_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<HeartbeatOutcome> {
        self.heartbeat_checked(job_id, worker_id, lease_secs).await
    }
    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()>;
    /// Lease-fenced completion enforcing expected `(attempt, dispatch_generation)` when provided.
    async fn complete_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.complete(job_id, worker_id).await
    }
    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()>;
    /// Records a job failure, immediately transitioning to `dead` when `retryable == false`
    /// even if `attempts < max_attempts`.
    async fn fail_with_options(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        _retryable: bool,
    ) -> CoreResult<()> {
        self.fail(job_id, worker_id, error, retry_after_secs).await
    }
    /// Lease-fenced failure transition enforcing expected `(attempt, dispatch_generation)` when provided.
    #[allow(clippy::too_many_arguments)]
    async fn fail_with_options_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.fail_with_options(job_id, worker_id, error, retry_after_secs, retryable)
            .await
    }
    /// Releases a claimed lease cleanly back to `pending` (for SIGTERM / Spot / disk deferral)
    /// without consuming a retry attempt.
    async fn release_lease(&self, _job_id: &str, _worker_id: &str) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "release_lease is not supported on this job queue".into(),
        ))
    }
    /// Releases a claimed lease cleanly back to `pending`, deferring re-claim by `delay`.
    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        _delay: Duration,
    ) -> CoreResult<()> {
        self.release_lease(job_id, worker_id).await
    }
    /// Lease-fenced release enforcing expected `(attempt, dispatch_generation)` when provided.
    async fn release_lease_after_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.release_lease_after(job_id, worker_id, delay).await
    }
    /// Waits up to `max_wait` for a newly enqueued job signal (push wake via `LISTEN/NOTIFY` or fallback sleep).
    async fn wait_until_ready(&self, max_wait: Duration) {
        tokio::time::sleep(max_wait).await;
    }

    /// Sweeps expired `leased` jobs: re-queues those with remaining attempts and dead-letters exhausted ones.
    async fn reclaim_or_deadletter_expired_leases(
        &self,
        _now: DateTime<Utc>,
        _retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        Err(CoreError::Unsupported(
            "reclaim_or_deadletter_expired_leases is not supported on this job queue".into(),
        ))
    }

    /// Atomically transitions a leased `'full'`/`'split'` parent job to `'completed'` (`job_kind = 'split'`)
    /// and inserts `N` pending `'chunk'` sub-jobs while keeping `videos.status = 'processing'`.
    async fn enqueue_chunk_fanout(
        &self,
        _parent_job_id: &str,
        _worker_id: &str,
        _expected_attempt: u32,
        _parent_meta_json: Option<&str>,
        _chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "distributed chunk fan-out is not supported on this job queue".into(),
        ))
    }

    async fn enqueue_chunk_fanout_fenced(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        _expected_dispatch_generation: Option<u32>,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        self.enqueue_chunk_fanout(
            parent_job_id,
            worker_id,
            expected_attempt,
            parent_meta_json,
            chunks,
        )
        .await
    }

    /// Atomically marks a leased `'chunk'` job completed with `chunk_meta_json` and, when all
    /// sibling `'chunk'` jobs sharing `parent_job_id` are completed, atomically inserts 1 `'stitch'`
    /// job guarded by `idx_jobs_unique_stitch_per_parent`.
    async fn try_complete_chunk_and_enqueue_stitch(
        &self,
        _chunk_job_id: &str,
        _worker_id: &str,
        _expected_attempt: u32,
        _chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "distributed chunk fan-in is not supported on this job queue".into(),
        ))
    }

    async fn try_complete_chunk_and_enqueue_stitch_fenced(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        _expected_dispatch_generation: Option<u32>,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.try_complete_chunk_and_enqueue_stitch(
            chunk_job_id,
            worker_id,
            expected_attempt,
            chunk_meta_json,
        )
        .await
    }
}

/// Non-blocking port for pushing newly queued transcode jobs to external compute backends.
#[async_trait]
pub trait JobDispatcherPort: Send + Sync {
    /// Asynchronously dispatches `req` to the executor configured by `spec` after a job
    /// has been durably committed to the queue. Never blocks or fails the caller.
    fn notify_job_enqueued(&self, spec: ComputeAttachmentSpec, req: ComputeDispatchRequest);
}

/// No-op [`JobDispatcherPort`] used in tests or API deployments without eager push dispatch.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopJobDispatcher;

impl JobDispatcherPort for NoopJobDispatcher {
    fn notify_job_enqueued(&self, _spec: ComputeAttachmentSpec, _req: ComputeDispatchRequest) {}
}

/// Strategy port for dispatching transcode execution onto Embedded workers, EKS K8s Jobs, ECS Tasks, or webhooks.
#[async_trait]
pub trait ComputeExecutor: Send + Sync {
    fn executor_name(&self) -> &'static str;
    async fn dispatch_job(&self, req: ComputeDispatchRequest)
        -> CoreResult<ComputeDispatchReceipt>;
}
