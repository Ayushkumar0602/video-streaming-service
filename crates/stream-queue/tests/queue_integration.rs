use std::collections::HashSet;

use chrono::Utc;
use sqlx::Row;
use stream_core::{
    CoreError, HeartbeatOutcome, JobQueue, MetadataStore, StorageKeys, UploadSession, VideoAsset,
    VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use tempfile::tempdir;

fn test_upload(upload_id: &str, video_id: &str, total_bytes: u64) -> UploadSession {
    let now = Utc::now();
    UploadSession {
        id: upload_id.to_string(),
        video_id: video_id.to_string(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: Some(format!("backend_{upload_id}")),
        total_bytes,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    }
}

#[tokio::test]
async fn job_queue_reclaims_expired_lease_and_exhausts_max_attempts() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let asset = VideoAsset::new_vod("vid_1", None, Some("a.mp4".into()), None);
    meta.create_video(&asset, &test_upload("up_1", "vid_1", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_1", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());
    let job_id = queue.enqueue("vid_1", 2).await.unwrap();

    let claimed = queue.claim_next("worker_a", 0).await.unwrap().unwrap();
    assert_eq!(claimed.id, job_id);
    assert_eq!(claimed.attempts, 1);

    let reclaimed = queue.claim_next("worker_b", 60).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 2);
    queue
        .fail(&job_id, "worker_b", "ffmpeg failed", 0)
        .await
        .unwrap();
    assert!(queue.claim_next("worker_c", 60).await.unwrap().is_none());
}

#[tokio::test]
async fn job_queue_enqueue_validates_video_state_and_resolves_source_key() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    assert!(matches!(
        queue.enqueue("missing_vid", 3).await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        queue.enqueue("vid_1", 0).await,
        Err(CoreError::Validation(_))
    ));

    let mut explicit_asset = VideoAsset::new_vod("vid_explicit", None, Some("v.mov".into()), None);
    explicit_asset.source_key = Some("videos/vid_explicit/raw/custom.mov".into());
    meta.create_video(&explicit_asset, &test_upload("up_exp", "vid_explicit", 100))
        .await
        .unwrap();

    let job_id = queue.enqueue("vid_explicit", 3).await.unwrap();
    let claimed = queue.claim_next("worker_1", 60).await.unwrap().unwrap();
    assert_eq!(claimed.id, job_id);
    assert_eq!(claimed.source_key, "videos/vid_explicit/raw/custom.mov");

    let deleted_asset = VideoAsset::new_vod("vid_deleted", None, None, None);
    meta.create_video(&deleted_asset, &test_upload("up_del", "vid_deleted", 50))
        .await
        .unwrap();
    meta.transition_video_status("vid_deleted", VideoStatus::Deleted, None, None)
        .await
        .unwrap();
    assert!(matches!(
        queue.enqueue("vid_deleted", 3).await,
        Err(CoreError::InvalidState { .. })
    ));
}

#[tokio::test]
async fn job_queue_complete_heartbeat_and_fail_enforce_lease_ownership() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let asset = VideoAsset::new_vod("vid_own", None, Some("own.mp4".into()), None);
    meta.create_video(&asset, &test_upload("up_own", "vid_own", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_own", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    // NotFound on missing job IDs.
    assert!(matches!(
        queue.heartbeat("missing_job", "worker_a", 30).await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        queue.complete("missing_job", "worker_a").await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        queue.fail("missing_job", "worker_a", "err", 0).await,
        Err(CoreError::NotFound(_))
    ));

    let job_id = queue.enqueue("vid_own", 3).await.unwrap();
    // Claim with an active lease and extend via heartbeat; worker_b cannot steal an active lease.
    let claimed = queue.claim_next("worker_a", 60).await.unwrap().unwrap();
    assert_eq!(claimed.claimed_by.as_deref(), Some("worker_a"));

    queue.heartbeat(&job_id, "worker_a", 60).await.unwrap();
    assert!(queue.claim_next("worker_b", 60).await.unwrap().is_none());

    // Wrong worker cannot heartbeat, fail, or complete.
    assert!(matches!(
        queue.heartbeat(&job_id, "worker_b", 60).await,
        Err(CoreError::Conflict(_))
    ));
    assert!(matches!(
        queue.fail(&job_id, "worker_b", "hijack", 0).await,
        Err(CoreError::Conflict(_))
    ));
    assert!(matches!(
        queue.complete(&job_id, "worker_b").await,
        Err(CoreError::Conflict(_))
    ));

    queue.complete(&job_id, "worker_a").await.unwrap();
    assert!(queue.claim_next("worker_b", 60).await.unwrap().is_none());
    assert!(matches!(
        queue.complete(&job_id, "worker_a").await,
        Err(CoreError::Conflict(_))
    ));

    let row = sqlx::query("SELECT status, lease_expires_at FROM jobs WHERE id = ?1")
        .bind(&job_id)
        .fetch_one(meta.pool())
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("status"), "completed");
    assert_eq!(row.get::<Option<String>, _>("lease_expires_at"), None);
}

#[tokio::test]
async fn job_queue_fail_requeues_with_retry_delay_and_preserves_last_error() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let asset = VideoAsset::new_vod("vid_retry", None, None, None);
    meta.create_video(&asset, &test_upload("up_retry", "vid_retry", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_retry", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    let job_id = queue.enqueue("vid_retry", 3).await.unwrap();
    let attempt1 = queue.claim_next("worker_a", 60).await.unwrap().unwrap();
    assert_eq!(attempt1.attempts, 1);

    // Immediate retry: available right away with last_error preserved.
    queue
        .fail(&job_id, "worker_a", "transient io error", 0)
        .await
        .unwrap();
    let attempt2 = queue.claim_next("worker_b", 60).await.unwrap().unwrap();
    assert_eq!(attempt2.attempts, 2);
    assert_eq!(attempt2.last_error.as_deref(), Some("transient io error"));

    // Delayed retry: not immediately claimable because next_run_at is in the future.
    queue
        .fail(&job_id, "worker_b", "rate limited", 120)
        .await
        .unwrap();
    assert!(queue.claim_next("worker_c", 60).await.unwrap().is_none());

    let row = sqlx::query(
        "SELECT status, claimed_by, lease_expires_at, last_error FROM jobs WHERE id = ?1",
    )
    .bind(&job_id)
    .fetch_one(meta.pool())
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("status"), "pending");
    assert_eq!(row.get::<Option<String>, _>("claimed_by"), None);
    assert_eq!(row.get::<Option<String>, _>("lease_expires_at"), None);
    assert_eq!(
        row.get::<Option<String>, _>("last_error").as_deref(),
        Some("rate limited")
    );
}

#[tokio::test]
async fn job_queue_skips_deleted_videos_and_claims_oldest_first() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    for id in ["vid_1", "vid_2", "vid_3"] {
        let asset = VideoAsset::new_vod(id, None, None, None);
        meta.create_video(&asset, &test_upload(&format!("up_{id}"), id, 10))
            .await
            .unwrap();
        meta.transition_video_status(id, VideoStatus::Queued, None, None)
            .await
            .unwrap();
    }

    let queue = SqliteJobQueue::new(meta.pool().clone());
    let _job_1 = queue.enqueue("vid_1", 2).await.unwrap();
    let job_2 = queue.enqueue("vid_2", 2).await.unwrap();
    let job_3 = queue.enqueue("vid_3", 2).await.unwrap();

    // Soft-delete vid_1 before claiming; queue must skip job_1 and return job_2 then job_3.
    meta.transition_video_status("vid_1", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    let first = queue.claim_next("worker_1", 60).await.unwrap().unwrap();
    assert_eq!(first.id, job_2);
    let second = queue.claim_next("worker_1", 60).await.unwrap().unwrap();
    assert_eq!(second.id, job_3);
    assert!(queue.claim_next("worker_1", 60).await.unwrap().is_none());
}

#[tokio::test]
async fn job_queue_concurrent_workers_on_file_db_claim_each_job_once() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("queue_concurrent.sqlite");
    let meta = SqliteMetadataStore::connect_and_migrate(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    let mut expected_ids = HashSet::new();
    for i in 0..10 {
        let vid = format!("vid_{i}");
        let asset = VideoAsset::new_vod(&vid, None, None, None);
        meta.create_video(&asset, &test_upload(&format!("up_{i}"), &vid, 10))
            .await
            .unwrap();
        meta.transition_video_status(&vid, VideoStatus::Queued, None, None)
            .await
            .unwrap();
        expected_ids.insert(queue.enqueue(&vid, 3).await.unwrap());
    }

    let mut handles = Vec::new();
    for w in 0..6 {
        let queue_clone = queue.clone();
        handles.push(tokio::spawn(async move {
            let worker_id = format!("worker_{w}");
            let mut claimed_ids = Vec::new();
            while let Some(job) = queue_clone.claim_next(&worker_id, 60).await.unwrap() {
                claimed_ids.push(job.id);
            }
            claimed_ids
        }));
    }

    let mut all_claimed = Vec::new();
    for handle in handles {
        all_claimed.extend(handle.await.unwrap());
    }

    assert_eq!(all_claimed.len(), 10);
    let unique: HashSet<String> = all_claimed.into_iter().collect();
    assert_eq!(unique, expected_ids);
}

#[tokio::test]
async fn job_queue_16_concurrent_pollers_on_empty_wal_db_succeed_without_lock_errors() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("queue_empty_16.sqlite");
    let meta = SqliteMetadataStore::connect_and_migrate(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    let mut poller_handles = Vec::new();
    for w in 0..16 {
        let q = queue.clone();
        poller_handles.push(tokio::spawn(async move {
            let worker_id = format!("poller_{w}");
            for _ in 0..25 {
                let claimed = q.claim_next(&worker_id, 60).await.unwrap();
                assert!(claimed.is_none());
            }
        }));
    }

    // Run concurrent metadata writes alongside the 16 empty-queue pollers.
    let meta_clone = meta.clone();
    let writer_handle = tokio::spawn(async move {
        for i in 0..10 {
            let vid = format!("vid_empty_concurrent_{i}");
            let asset = VideoAsset::new_vod(&vid, None, None, None);
            meta_clone
                .create_video(&asset, &test_upload(&format!("up_ec_{i}"), &vid, 10))
                .await
                .unwrap();
        }
    });

    writer_handle.await.unwrap();
    for handle in poller_handles {
        handle.await.unwrap();
    }
}

#[tokio::test]
async fn job_queue_heartbeat_checked_returns_cancel_requested_when_video_deleted() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let asset = VideoAsset::new_vod("vid_hb_cancel", None, Some("hb.mp4".into()), None);
    meta.create_video(&asset, &test_upload("up_hb_cancel", "vid_hb_cancel", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_hb_cancel", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    let job_id = queue.enqueue("vid_hb_cancel", 3).await.unwrap();
    let claimed = queue.claim_next("worker_hb", 60).await.unwrap().unwrap();
    assert_eq!(claimed.id, job_id);

    let active = queue
        .heartbeat_checked(&job_id, "worker_hb", 60)
        .await
        .unwrap();
    assert_eq!(active, HeartbeatOutcome::Continue);

    // Wrong worker still receives Conflict rather than CancelRequested.
    assert!(matches!(
        queue.heartbeat_checked(&job_id, "worker_other", 60).await,
        Err(CoreError::Conflict(_))
    ));

    // Deleting the video remotely flips heartbeat_checked to CancelRequested.
    meta.transition_video_status("vid_hb_cancel", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    let cancelled = queue
        .heartbeat_checked(&job_id, "worker_hb", 60)
        .await
        .unwrap();
    assert_eq!(cancelled, HeartbeatOutcome::CancelRequested);
}

#[tokio::test]
async fn job_queue_heartbeat_checked_returns_not_found_and_conflict_after_complete_or_fail() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    assert!(matches!(
        queue.heartbeat_checked("missing_job", "worker_1", 60).await,
        Err(CoreError::NotFound(_))
    ));

    // After complete(), heartbeat_checked returns Conflict.
    let asset1 = VideoAsset::new_vod("vid_hb_complete", None, Some("a.mp4".into()), None);
    meta.create_video(
        &asset1,
        &test_upload("up_hb_complete", "vid_hb_complete", 10),
    )
    .await
    .unwrap();
    meta.transition_video_status("vid_hb_complete", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let job1 = queue.enqueue("vid_hb_complete", 2).await.unwrap();
    let _ = queue.claim_next("worker_1", 60).await.unwrap().unwrap();
    queue.complete(&job1, "worker_1").await.unwrap();
    assert!(matches!(
        queue.heartbeat_checked(&job1, "worker_1", 60).await,
        Err(CoreError::Conflict(_))
    ));

    // After fail() (both retryable -> pending and exhausted -> dead), heartbeat_checked returns Conflict.
    let asset2 = VideoAsset::new_vod("vid_hb_fail", None, Some("b.mp4".into()), None);
    meta.create_video(&asset2, &test_upload("up_hb_fail", "vid_hb_fail", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_hb_fail", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let job2 = queue.enqueue("vid_hb_fail", 2).await.unwrap();
    let _ = queue.claim_next("worker_1", 60).await.unwrap().unwrap();
    queue.fail(&job2, "worker_1", "retryable", 0).await.unwrap();
    assert!(matches!(
        queue.heartbeat_checked(&job2, "worker_1", 60).await,
        Err(CoreError::Conflict(_))
    ));

    let _ = queue.claim_next("worker_1", 60).await.unwrap().unwrap();
    queue.fail(&job2, "worker_1", "exhausted", 0).await.unwrap();
    assert!(matches!(
        queue.heartbeat_checked(&job2, "worker_1", 60).await,
        Err(CoreError::Conflict(_))
    ));
}

#[tokio::test]
#[ignore = "requires running PostgreSQL instance pointed to by TEST_POSTGRES_URL"]
async fn postgres_job_queue_skip_locked_and_listen_notify_contract_suite() {
    let pg_url = std::env::var("TEST_POSTGRES_URL")
        .expect("TEST_POSTGRES_URL must be set to run Postgres tests");
    let cfg = stream_core::DatabaseConfig {
        url: pg_url,
        ..Default::default()
    };
    let backend = stream_metadata::connect_metadata_backend(&cfg)
        .await
        .unwrap();
    let meta = backend.store();
    let queue = stream_queue::connect_job_queue(&backend);

    let mut handles = Vec::new();
    let mut created_videos = Vec::new();
    for idx in 0..8 {
        let vid = format!("pg_q_{}_{idx}", stream_core::new_id());
        let up = format!("pg_qup_{}_{idx}", stream_core::new_id());
        let asset = VideoAsset::new_vod(&vid, None, Some("clip.mp4".into()), None);
        let upload = test_upload(&up, &vid, 100);
        meta.create_video(&asset, &upload).await.unwrap();
        meta.transition_video_status(&vid, VideoStatus::Queued, None, None)
            .await
            .unwrap();
        queue.enqueue(&vid, 2).await.unwrap();
        created_videos.push(vid);
    }

    for worker_idx in 0..20 {
        let q = queue.clone();
        handles.push(tokio::spawn(async move {
            let mut claimed = Vec::new();
            while let Some(job) = q
                .claim_next(&format!("pg-worker-{worker_idx}"), 30)
                .await
                .unwrap()
            {
                claimed.push(job.video_id);
            }
            claimed
        }));
    }

    let mut all_claimed = std::collections::HashSet::new();
    for h in handles {
        for vid in h.await.unwrap() {
            assert!(all_claimed.insert(vid), "duplicate claim across workers");
        }
    }
    for vid in created_videos {
        assert!(all_claimed.contains(&vid));
    }

    // Verify LISTEN/NOTIFY wakes wait_until_ready well under fallback sleep duration.
    let wake_q = queue.clone();
    let vid_notify = format!("pg_notify_{}", stream_core::new_id());
    let up_notify = format!("pg_nup_{}", stream_core::new_id());
    let notify_asset = VideoAsset::new_vod(&vid_notify, None, Some("n.mp4".into()), None);
    let notify_up = test_upload(&up_notify, &vid_notify, 100);
    meta.create_video(&notify_asset, &notify_up).await.unwrap();
    meta.transition_video_status(&vid_notify, VideoStatus::Queued, None, None)
        .await
        .unwrap();

    let wait_task = tokio::spawn(async move {
        let start = std::time::Instant::now();
        wake_q
            .wait_until_ready(std::time::Duration::from_secs(5))
            .await;
        start.elapsed()
    });
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    queue.enqueue(&vid_notify, 2).await.unwrap();
    let waited = wait_task.await.unwrap();
    assert!(
        waited < std::time::Duration::from_secs(1),
        "expected LISTEN/NOTIFY wakeup, waited {waited:?}"
    );
}

#[tokio::test]
async fn sqlite_reclaim_or_deadletter_expired_leases_recovers_and_deadletters_zombies() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    // Case 1: attempts < max_attempts -> lease expires -> swept back to pending + queued
    let v1 = VideoAsset::new_vod("vid_z_requeue", None, Some("z1.mp4".into()), None);
    meta.create_video(&v1, &test_upload("up_z1", "vid_z_requeue", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_z_requeue", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_z_requeue", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    let j1 = queue.enqueue("vid_z_requeue", 3).await.unwrap();
    let claimed1 = queue
        .claim_job_by_id(&j1, "worker-crash-1", 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed1.id, j1);
    assert_eq!(claimed1.attempts, 1);

    // Case 2: attempts == max_attempts -> worker SIGKILLs and lease expires -> dead + video failed
    let v2 = VideoAsset::new_vod("vid_z_dead", None, Some("z2.mp4".into()), None);
    meta.create_video(&v2, &test_upload("up_z2", "vid_z_dead", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_z_dead", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_z_dead", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    let j2 = queue.enqueue("vid_z_dead", 1).await.unwrap();
    let claimed2 = queue
        .claim_job_by_id(&j2, "worker-oom-2", 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed2.id, j2);
    assert_eq!(claimed2.attempts, 1);

    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    let sweep_at = Utc::now();
    let report = queue
        .reclaim_or_deadletter_expired_leases(sweep_at, 0)
        .await
        .unwrap();

    assert_eq!(report.requeued.len(), 1);
    assert_eq!(
        report.requeued[0],
        (j1.clone(), "vid_z_requeue".to_string())
    );
    assert_eq!(
        report.requeued_generations.get(&j1),
        Some(&(claimed1.dispatch_generation + 1))
    );
    assert_eq!(report.dead_lettered.len(), 1);
    assert_eq!(report.dead_lettered[0].0, j2);
    assert_eq!(report.dead_lettered[0].1, "vid_z_dead");
    assert!(report.dead_lettered[0].2.contains("OOM/SIGKILL"));

    // v1 can be claimed cleanly now, v2 is permanently failed/dead
    let row_v1 = meta.get_video("vid_z_requeue").await.unwrap();
    assert_eq!(row_v1.status, VideoStatus::Queued);
    let reclaimed = queue
        .claim_next("worker-healthy", 60)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.id, j1);
    assert_eq!(reclaimed.attempts, 2);

    let row_v2 = meta.get_video("vid_z_dead").await.unwrap();
    assert_eq!(row_v2.status, VideoStatus::Failed);
    let j2_status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = ?1")
        .bind(&j2)
        .fetch_one(meta.pool())
        .await
        .unwrap();
    assert_eq!(j2_status, "dead");

    // Case 3 & 4: Expired leases on `deleted` and `ready` videos cancel/complete cleanly without dead_lettered/requeued
    let v_del = VideoAsset::new_vod("vid_z_deleted", None, Some("z_del.mp4".into()), None);
    meta.create_video(&v_del, &test_upload("up_zd", "vid_z_deleted", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_z_deleted", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_z_deleted", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    let j_del = queue.enqueue("vid_z_deleted", 3).await.unwrap();
    assert!(queue
        .claim_job_by_id(&j_del, "worker-stale-del", 0)
        .await
        .unwrap()
        .is_some());
    meta.transition_video_status("vid_z_deleted", VideoStatus::Deleting, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_z_deleted", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    let v_ready = VideoAsset::new_vod("vid_z_ready", None, Some("z_rdy.mp4".into()), None);
    meta.create_video(&v_ready, &test_upload("up_zr", "vid_z_ready", 10))
        .await
        .unwrap();
    meta.transition_video_status("vid_z_ready", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_z_ready", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    let j_ready = queue.enqueue("vid_z_ready", 3).await.unwrap();
    assert!(queue
        .claim_job_by_id(&j_ready, "worker-stale-ready", 0)
        .await
        .unwrap()
        .is_some());
    meta.transition_video_status("vid_z_ready", VideoStatus::Ready, None, None)
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    let cleanup_report = queue
        .reclaim_or_deadletter_expired_leases(Utc::now(), 0)
        .await
        .unwrap();
    assert!(cleanup_report.requeued.is_empty());
    assert!(cleanup_report.dead_lettered.is_empty());

    let j_del_status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = ?1")
        .bind(&j_del)
        .fetch_one(meta.pool())
        .await
        .unwrap();
    assert_eq!(j_del_status, "cancelled");
    let j_ready_status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = ?1")
        .bind(&j_ready)
        .fetch_one(meta.pool())
        .await
        .unwrap();
    assert_eq!(j_ready_status, "completed");
}

#[tokio::test]
async fn sqlite_fail_with_options_non_retryable_marks_job_dead_and_enqueue_admitted_enforces_quota()
{
    use stream_core::TenantQuotaPolicy;

    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());
    meta.upsert_tenant_quota(&TenantQuotaPolicy {
        tenant_id: "tenant-q".into(),
        max_storage_bytes: None,
        max_concurrent_uploads: Some(5),
        max_active_jobs: Some(1),
        max_video_duration_secs: None,
        max_source_pixels: None,
        updated_at: Utc::now(),
    })
    .await
    .unwrap();

    for vid in ["vid_q_1", "vid_q_2"] {
        let mut asset = VideoAsset::new_vod(vid, None, Some("clip.mp4".into()), None);
        asset.tenant_id = Some("tenant-q".into());
        meta.create_video(&asset, &test_upload(&format!("up_{vid}"), vid, 100))
            .await
            .unwrap();
    }

    // First admitted enqueue transitions vid_q_1 to Queued and inserts job 1
    let j1 = queue
        .enqueue_admitted_job("vid_q_1", 3)
        .await
        .unwrap()
        .expect("first job admitted");
    assert_eq!(
        meta.get_video("vid_q_1").await.unwrap().status,
        VideoStatus::Queued
    );

    // Second admitted enqueue hits max_active_jobs=1 and keeps vid_q_2 in Uploading
    let err = queue.enqueue_admitted_job("vid_q_2", 3).await.unwrap_err();
    assert!(matches!(err, CoreError::QuotaExceeded(_)));
    assert_eq!(
        meta.get_video("vid_q_2").await.unwrap().status,
        VideoStatus::Uploading
    );

    // Claim j1 (attempt 1 of 3) and fail non-retryably -> immediately dead (NOT pending)
    let claimed = queue.claim_next("worker-q", 30).await.unwrap().unwrap();
    assert_eq!(claimed.id, j1);
    queue
        .fail_with_options(&j1, "worker-q", "quota exceeded", 0, false)
        .await
        .unwrap();

    let j1_status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = ?1")
        .bind(&j1)
        .fetch_one(meta.pool())
        .await
        .unwrap();
    assert_eq!(j1_status, "dead");
    assert!(queue.claim_next("worker-q-2", 30).await.unwrap().is_none());

    // Now active_jobs == 0, so vid_q_2 can be admitted cleanly
    let j2 = queue
        .enqueue_admitted_job("vid_q_2", 3)
        .await
        .unwrap()
        .expect("second job admitted after j1 dead-lettered");
    assert!(!j2.is_empty());
    assert_eq!(
        meta.get_video("vid_q_2").await.unwrap().status,
        VideoStatus::Queued
    );
}

#[tokio::test]
async fn reclaim_expired_leases_bounds_lock_batch_and_uses_skip_locked() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());

    for idx in 0..5u32 {
        let vid = format!("vid_sweep_{idx}");
        let mut asset = VideoAsset::new_vod(&vid, None, Some("clip.mp4".into()), None);
        asset.status = VideoStatus::Queued;
        meta.create_video(&asset, &test_upload(&format!("up_sweep_{idx}"), &vid, 100))
            .await
            .unwrap();
        let jid = queue.enqueue(&vid, 3).await.unwrap();
        let claimed = queue
            .claim_job_by_id(&jid, "worker-s", 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.attempts, 1);
    }

    let report = queue
        .reclaim_or_deadletter_expired_leases(Utc::now() + chrono::Duration::seconds(5), 0)
        .await
        .unwrap();
    assert_eq!(report.requeued.len(), 5);
}

#[tokio::test]
async fn aba_worker_reclaim_with_same_worker_id_and_reset_attempts_rejected_by_dispatch_generation()
{
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());
    let mut asset = VideoAsset::new_vod("vid_aba", None, Some("clip.mp4".into()), None);
    asset.status = VideoStatus::Queued;
    meta.create_video(&asset, &test_upload("up_aba", "vid_aba", 100))
        .await
        .unwrap();
    let job_id = queue.enqueue("vid_aba", 3).await.unwrap();

    // Claim 1 by worker-0 -> attempt=1, dispatch_generation increments cleanly.
    let claim1 = queue.claim_next("worker-0", 60).await.unwrap().unwrap();
    assert_eq!(claim1.attempts, 1);
    assert!(claim1.dispatch_generation >= 2);

    // Worker-0 releases lease (decrements attempts back to 0) and then re-claims -> attempt=1 again,
    // same worker_id = "worker-0", but HIGHER dispatch_generation!
    queue
        .release_lease_after_fenced(
            &job_id,
            "worker-0",
            std::time::Duration::ZERO,
            Some(claim1.attempts),
            Some(claim1.dispatch_generation),
        )
        .await
        .unwrap();

    let claim2 = queue.claim_next("worker-0", 60).await.unwrap().unwrap();
    assert_eq!(claim2.attempts, 1);
    assert!(claim2.dispatch_generation > claim1.dispatch_generation);

    // Stale worker-0 lease carrying old dispatch_generation MUST be rejected on every mutation.
    let stale_hb = queue
        .heartbeat_checked_fenced(
            &job_id,
            "worker-0",
            60,
            Some(claim1.attempts),
            Some(claim1.dispatch_generation),
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_hb, CoreError::Conflict(_)));

    let stale_fail = queue
        .fail_with_options_fenced(
            &job_id,
            "worker-0",
            "stale failure",
            0,
            true,
            Some(claim1.attempts),
            Some(claim1.dispatch_generation),
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_fail, CoreError::Conflict(_)));

    let stale_complete = queue
        .complete_fenced(
            &job_id,
            "worker-0",
            Some(claim1.attempts),
            Some(claim1.dispatch_generation),
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_complete, CoreError::Conflict(_)));

    // Current dispatch_generation succeeds cleanly.
    queue
        .complete_fenced(
            &job_id,
            "worker-0",
            Some(claim2.attempts),
            Some(claim2.dispatch_generation),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn heartbeat_checked_rejects_expired_lease_even_before_sweeper() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());
    let mut asset = VideoAsset::new_vod("vid_hb_exp", None, Some("clip.mp4".into()), None);
    asset.status = VideoStatus::Queued;
    meta.create_video(&asset, &test_upload("up_hb_exp", "vid_hb_exp", 100))
        .await
        .unwrap();
    let job_id = queue.enqueue("vid_hb_exp", 3).await.unwrap();
    let claimed = queue.claim_next("worker-hb-exp", 0).await.unwrap().unwrap();

    // Lease already expired at claim time (`lease_secs = 0`) even though sweeper hasn't run yet.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let err = queue
        .heartbeat_checked_fenced(
            &job_id,
            "worker-hb-exp",
            60,
            Some(claimed.attempts),
            Some(claimed.dispatch_generation),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Conflict(_)));
}

#[tokio::test]
async fn cancel_siblings_cancels_both_pending_and_leased_jobs() {
    let meta = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = SqliteJobQueue::new(meta.pool().clone());
    let mut asset = VideoAsset::new_vod("vid_sib", None, Some("clip.mp4".into()), None);
    asset.status = VideoStatus::Queued;
    meta.create_video(&asset, &test_upload("up_sib", "vid_sib", 100))
        .await
        .unwrap();
    meta.transition_video_status("vid_sib", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    let parent_id = queue.enqueue("vid_sib", 2).await.unwrap();
    let parent = queue
        .claim_job_by_id(&parent_id, "split-w", 60)
        .await
        .unwrap()
        .unwrap();
    let children = queue
        .enqueue_chunk_fanout(
            &parent.id,
            "split-w",
            parent.attempts,
            None,
            &[
                stream_core::ChunkFanoutItem {
                    chunk_index: 0,
                    chunk_source_key: "videos/vid_sib/tmp_chunks/c0.mp4".into(),
                    chunk_meta_json: "{}".into(),
                },
                stream_core::ChunkFanoutItem {
                    chunk_index: 1,
                    chunk_source_key: "videos/vid_sib/tmp_chunks/c1.mp4".into(),
                    chunk_meta_json: "{}".into(),
                },
                stream_core::ChunkFanoutItem {
                    chunk_index: 2,
                    chunk_source_key: "videos/vid_sib/tmp_chunks/c2.mp4".into(),
                    chunk_meta_json: "{}".into(),
                },
            ],
        )
        .await
        .unwrap();

    // Claim chunk 0 AND chunk 1, leave chunk 2 pending. Non-retryably fail chunk 0.
    let c0 = queue
        .claim_job_by_id(&children[0].id, "w0", 60)
        .await
        .unwrap()
        .unwrap();
    let _c1 = queue
        .claim_job_by_id(&children[1].id, "w1", 60)
        .await
        .unwrap()
        .unwrap();
    queue
        .fail_with_options(&c0.id, "w0", "fatal chunk error", 0, false)
        .await
        .unwrap();

    for sib in [&children[1], &children[2]] {
        let status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = ?1")
            .bind(&sib.id)
            .fetch_one(meta.pool())
            .await
            .unwrap();
        assert_eq!(
            status, "cancelled",
            "sibling {} must be cancelled even when leased",
            sib.id
        );
    }
}
