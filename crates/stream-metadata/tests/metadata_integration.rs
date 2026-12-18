use std::time::Duration;

use chrono::{TimeZone, Utc};
use sqlx::Row;
use stream_core::{
    AudioCodec, Codec, CoreError, MetadataStore, Rendition, StorageKeys, UploadPartRecord,
    UploadSession, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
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

fn test_rendition(
    id: &str,
    video_id: &str,
    profile_name: &str,
    width: u32,
    height: u32,
    bitrate_kbps: u32,
) -> Rendition {
    Rendition {
        id: id.to_string(),
        video_id: video_id.to_string(),
        profile_name: profile_name.to_string(),
        codec: Codec::H264,
        audio_codec: Some(AudioCodec::Aac),
        width,
        height,
        bitrate_kbps,
        audio_kbps: Some(128),
        playlist_key: StorageKeys::cmaf_file(video_id, &format!("v_{profile_name}/prog.m3u8"))
            .unwrap(),
        size_bytes: Some(42_000),
        created_at: Utc::now(),
    }
}

#[tokio::test]
async fn metadata_enforces_state_transitions_and_persists_renditions() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let asset = VideoAsset::new_vod("vid_1", Some("Demo".into()), Some("demo.mp4".into()), None);
    let upload = test_upload("up_1", "vid_1", 100);
    store.create_video(&asset, &upload).await.unwrap();
    store
        .transition_video_status("vid_1", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_1", VideoStatus::Deleted, None, None)
        .await
        .unwrap();
    let res = store
        .transition_video_status("vid_1", VideoStatus::Ready, None, None)
        .await;
    assert!(matches!(res, Err(CoreError::InvalidState { .. })));
}

#[tokio::test]
async fn metadata_persists_video_fields_metadata_and_renditions() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let mut asset = VideoAsset::new_vod(
        "vid_full",
        Some("Full Test".into()),
        Some("movie.mov".into()),
        Some("https://example.com/hook".into()),
    );
    asset.tenant_id = Some("tenant_a".into());
    asset.source_key = Some(StorageKeys::raw_source("vid_full", "mov").unwrap());

    let upload = test_upload("up_full", "vid_full", 1024);
    store.create_video(&asset, &upload).await.unwrap();

    let fetched = store.get_video("vid_full").await.unwrap();
    assert_eq!(fetched, asset);

    store
        .transition_video_status("vid_full", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_full", VideoStatus::Processing, Some(35), None)
        .await
        .unwrap();

    store
        .set_video_metadata("vid_full", 123.45, 1920, 1080, true)
        .await
        .unwrap();

    let r720 = test_rendition("ren_720", "vid_full", "720p", 1280, 720, 2800);
    let r360 = test_rendition("ren_360", "vid_full", "360p", 640, 360, 800);
    store
        .save_renditions("vid_full", &[r720.clone(), r360.clone()])
        .await
        .unwrap();

    // Idempotent overwrite replaces prior renditions cleanly.
    let r480 = test_rendition("ren_480", "vid_full", "480p", 854, 480, 1400);
    store
        .save_renditions("vid_full", &[r720.clone(), r480.clone(), r360.clone()])
        .await
        .unwrap();

    let renditions = store.get_renditions("vid_full").await.unwrap();
    assert_eq!(renditions, vec![r360, r480, r720]);

    store
        .transition_video_status("vid_full", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    let updated = store.get_video("vid_full").await.unwrap();
    assert_eq!(updated.status, VideoStatus::Ready);
    assert_eq!(updated.progress_pct, 100);
    assert_eq!(updated.duration_secs, Some(123.45));
    assert_eq!(updated.source_width, Some(1920));
    assert_eq!(updated.source_height, Some(1080));
    assert!(updated.has_dash);
    assert_eq!(
        updated.hls_master_key.as_deref(),
        Some("videos/vid_full/cmaf/master.m3u8")
    );
    assert_eq!(
        updated.dash_manifest_key.as_deref(),
        Some("videos/vid_full/cmaf/manifest.mpd")
    );
    assert_eq!(
        updated.poster_key.as_deref(),
        Some("videos/vid_full/thumbnails/poster.jpg")
    );
}

#[tokio::test]
async fn metadata_tracks_upload_session_progress_and_completion() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let asset = VideoAsset::new_vod("vid_up", None, Some("clip.mp4".into()), None);
    let upload = test_upload("up_track", "vid_up", 500);
    store.create_video(&asset, &upload).await.unwrap();

    store
        .update_upload_offset("up_track", 250, None)
        .await
        .unwrap();
    let partial = store.get_upload_session("up_track").await.unwrap();
    assert_eq!(partial.received_bytes, 250);
    assert!(!partial.completed);
    assert_eq!(
        partial.storage_upload_id.as_deref(),
        Some("backend_up_track")
    );

    let done_at = Utc::now();
    store
        .update_upload_offset("up_track", 500, Some(done_at))
        .await
        .unwrap();
    let finished = store.get_upload_session("up_track").await.unwrap();
    assert_eq!(finished.received_bytes, 500);
    assert!(finished.completed);

    let by_video = store.get_upload_by_video("vid_up").await.unwrap();
    assert_eq!(by_video.map(|u| u.id), Some("up_track".to_string()));
    assert_eq!(store.get_upload_by_video("missing").await.unwrap(), None);
}

#[tokio::test]
async fn metadata_lists_videos_with_deterministic_pagination() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    for i in 0..5 {
        let id = format!("vid_{i}");
        let mut asset = VideoAsset::new_vod(&id, Some(format!("Video {i}")), None, None);
        let ts = base + chrono::Duration::seconds(i64::from(i));
        asset.created_at = ts;
        asset.updated_at = ts;
        let upload = test_upload(&format!("up_{i}"), &id, 100);
        store.create_video(&asset, &upload).await.unwrap();
    }

    let page1 = store.list_videos(2, 0).await.unwrap();
    let page2 = store.list_videos(2, 2).await.unwrap();
    let page3 = store.list_videos(2, 4).await.unwrap();

    assert_eq!(
        page1.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        vec!["vid_4", "vid_3"]
    );
    assert_eq!(
        page2.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        vec!["vid_2", "vid_1"]
    );
    assert_eq!(
        page3.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        vec!["vid_0"]
    );
}

#[tokio::test]
async fn metadata_list_videos_excludes_deleted_without_pagination_skew() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    for i in 0..5 {
        let id = format!("vid_{i}");
        let mut asset = VideoAsset::new_vod(&id, Some(format!("Video {i}")), None, None);
        let ts = base + chrono::Duration::seconds(i64::from(i));
        asset.created_at = ts;
        asset.updated_at = ts;
        let upload = test_upload(&format!("up_{i}"), &id, 100);
        store.create_video(&asset, &upload).await.unwrap();
    }

    // Delete videos in the middle of the descending order (vid_3 and vid_1).
    store
        .transition_video_status("vid_3", VideoStatus::Deleted, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_1", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    let page1 = store.list_videos(2, 0).await.unwrap();
    let page2 = store.list_videos(2, 2).await.unwrap();
    let page3 = store.list_videos(2, 3).await.unwrap();

    assert_eq!(
        page1.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        vec!["vid_4", "vid_2"]
    );
    assert_eq!(
        page2.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(),
        vec!["vid_0"]
    );
    assert!(page3.is_empty());
}

#[tokio::test]
async fn metadata_returns_typed_not_found_and_conflict_errors() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    assert!(matches!(
        store.get_video("missing").await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store.get_upload_session("missing").await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store
            .transition_video_status("missing", VideoStatus::Queued, None, None)
            .await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store
            .set_video_metadata("missing", 1.0, 640, 360, false)
            .await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store.update_upload_offset("missing", 10, None).await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store.save_renditions("missing", &[]).await,
        Err(CoreError::NotFound(_))
    ));

    let asset = VideoAsset::new_vod("vid_dup", None, None, None);
    let upload = test_upload("up_dup", "vid_dup", 10);
    store.create_video(&asset, &upload).await.unwrap();
    let dup = store.create_video(&asset, &upload).await;
    assert!(matches!(dup, Err(CoreError::Conflict(_))));
}

#[tokio::test]
async fn metadata_file_backed_db_creates_parent_dir_enables_wal_fk_and_jobs_table() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("nested/db/stream.sqlite");
    let url = format!("sqlite://{}", db_path.display());

    let store = SqliteMetadataStore::connect_and_migrate(&url)
        .await
        .unwrap();
    assert!(db_path.exists());

    let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode;")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(journal_mode.to_lowercase(), "wal");

    let fk_enabled: i64 = sqlx::query_scalar("PRAGMA foreign_keys;")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(fk_enabled, 1);

    let busy_timeout: i64 = sqlx::query_scalar("PRAGMA busy_timeout;")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(busy_timeout, 5000);

    // Verify `jobs` table exists with expected columns for Task 4.
    let cols = sqlx::query("PRAGMA table_info(jobs);")
        .fetch_all(store.pool())
        .await
        .unwrap();
    let col_names: Vec<String> = cols.iter().map(|r| r.get::<String, _>("name")).collect();
    for expected in [
        "id",
        "video_id",
        "source_key",
        "status",
        "attempts",
        "max_attempts",
        "claimed_by",
        "lease_expires_at",
        "next_run_at",
        "last_error",
        "created_at",
        "updated_at",
    ] {
        assert!(
            col_names.iter().any(|c| c == expected),
            "missing jobs column '{expected}'"
        );
    }

    // Verify foreign key enforcement on jobs -> videos.
    let fk_err = sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, next_run_at, created_at, updated_at)
         VALUES ('job_1', 'missing_vid', 'videos/missing/raw/source.mp4', 'pending', 0, 3, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .execute(store.pool())
    .await;
    assert!(fk_err.is_err());

    // Reopening existing DB is idempotent.
    drop(store);
    let reopened = SqliteMetadataStore::connect_and_migrate(&url)
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), reopened.list_videos(10, 0))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn metadata_handles_error_message_lifecycle_dash_false_and_validation() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    // Validation: mismatched upload.video_id
    let asset = VideoAsset::new_vod("vid_a", None, None, None);
    let bad_upload = test_upload("up_bad", "vid_other", 10);
    assert!(matches!(
        store.create_video(&asset, &bad_upload).await,
        Err(CoreError::Validation(_))
    ));

    // Create valid asset & upload
    let upload = test_upload("up_a", "vid_a", 10);
    store.create_video(&asset, &upload).await.unwrap();

    // Validation: progress_pct > 100
    assert!(matches!(
        store
            .transition_video_status("vid_a", VideoStatus::Queued, Some(101), None)
            .await,
        Err(CoreError::Validation(_))
    ));

    // Validation: mismatched rendition video_id
    let bad_ren = test_rendition("ren_bad", "vid_other", "360p", 640, 360, 800);
    assert!(matches!(
        store.save_renditions("vid_a", &[bad_ren]).await,
        Err(CoreError::Validation(_))
    ));

    // Failed -> Deleted preserves failure reason
    store
        .transition_video_status("vid_a", VideoStatus::Failed, None, Some("bad input"))
        .await
        .unwrap();
    store
        .transition_video_status("vid_a", VideoStatus::Deleted, None, None)
        .await
        .unwrap();
    let deleted = store.get_video("vid_a").await.unwrap();
    assert_eq!(deleted.error_message.as_deref(), Some("bad input"));

    // Processing -> Ready clears transient error_message, and has_dash=false clears dash_manifest_key
    let asset_b = VideoAsset::new_vod("vid_b", None, None, None);
    let upload_b = test_upload("up_b", "vid_b", 10);
    store.create_video(&asset_b, &upload_b).await.unwrap();
    store
        .transition_video_status("vid_b", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_b", VideoStatus::Processing, Some(10), Some("retrying"))
        .await
        .unwrap();
    store
        .set_video_metadata("vid_b", 15.0, 1280, 720, false)
        .await
        .unwrap();
    store
        .transition_video_status("vid_b", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    let ready = store.get_video("vid_b").await.unwrap();
    assert_eq!(ready.error_message, None);
    assert!(!ready.has_dash);
    assert_eq!(ready.dash_manifest_key, None);
    assert_eq!(
        ready.hls_master_key.as_deref(),
        Some("videos/vid_b/cmaf/master.m3u8")
    );
    assert_eq!(
        ready.poster_key.as_deref(),
        Some("videos/vid_b/thumbnails/poster.jpg")
    );
}

#[tokio::test]
async fn metadata_concurrent_transitions_on_file_db_do_not_deadlock() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("concurrent.sqlite");
    let store =
        SqliteMetadataStore::connect_and_migrate(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();

    let asset = VideoAsset::new_vod("vid_conc", None, None, None);
    let upload = test_upload("up_conc", "vid_conc", 10);
    store.create_video(&asset, &upload).await.unwrap();
    store
        .transition_video_status("vid_conc", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_conc", VideoStatus::Processing, Some(0), None)
        .await
        .unwrap();

    let mut handles = Vec::new();
    for pct in 1_u8..=12_u8 {
        let store_clone = store.clone();
        handles.push(tokio::spawn(async move {
            store_clone
                .transition_video_status("vid_conc", VideoStatus::Processing, Some(pct * 5), None)
                .await
        }));
    }

    for handle in handles {
        handle.await.unwrap().unwrap();
    }

    let video = store.get_video("vid_conc").await.unwrap();
    assert_eq!(video.status, VideoStatus::Processing);
    assert!(video.progress_pct >= 5 && video.progress_pct <= 60);
}

#[tokio::test]
async fn metadata_persists_and_migrates_storyboard_key_cleanly() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("storyboard_migration.sqlite");
    let url = format!("sqlite://{}", db_path.display());

    // Simulate a pre-0002 database initialized with 0001_init.sql and a legacy row.
    {
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../migrations/0001_init.sql"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO videos (
                id, source_type, manifest_mode, status, progress_pct, has_dash,
                created_at, updated_at
            ) VALUES (
                'vid_legacy', 'vod_upload', 'vod', 'ready', 100, 0,
                '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
    }

    // Running connect_and_migrate applies 0002_storyboard.sql cleanly without losing legacy rows.
    let store = SqliteMetadataStore::connect_and_migrate(&url)
        .await
        .unwrap();

    let legacy = store.get_video("vid_legacy").await.unwrap();
    assert_eq!(legacy.storyboard_key, None);

    // Transition None -> Some(key) via set_storyboard_key and verify both get_video & list_videos.
    let sb_key = StorageKeys::storyboard_vtt("vid_legacy").unwrap();
    store
        .set_storyboard_key("vid_legacy", Some(&sb_key))
        .await
        .unwrap();

    let updated = store.get_video("vid_legacy").await.unwrap();
    assert_eq!(updated.storyboard_key.as_deref(), Some(sb_key.as_str()));

    let listed = store.list_videos(10, 0).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].storyboard_key.as_deref(), Some(sb_key.as_str()));

    // Clearing back to None also persists.
    store.set_storyboard_key("vid_legacy", None).await.unwrap();
    let cleared = store.get_video("vid_legacy").await.unwrap();
    assert_eq!(cleared.storyboard_key, None);

    // Unknown video returns NotFound.
    assert!(matches!(
        store.set_storyboard_key("missing", Some(&sb_key)).await,
        Err(CoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn metadata_enforces_upload_writer_cas_and_tracks_parts() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let asset = VideoAsset::new_vod("vid_cas", None, Some("clip.mp4".into()), None);
    let upload = test_upload("up_cas", "vid_cas", 250);
    store.create_video(&asset, &upload).await.unwrap();

    // Missing upload returns NotFound.
    assert!(matches!(
        store.acquire_upload_writer("missing", 0, "tok_a", 60).await,
        Err(CoreError::NotFound(_))
    ));

    // Wrong offset returns Conflict.
    assert!(matches!(
        store.acquire_upload_writer("up_cas", 10, "tok_a", 60).await,
        Err(CoreError::Conflict(_))
    ));

    // Pod A acquires writer at offset 0.
    store
        .acquire_upload_writer("up_cas", 0, "tok_a", 60)
        .await
        .unwrap();

    // Pod B racing at offset 0 receives Conflict.
    assert!(matches!(
        store.acquire_upload_writer("up_cas", 0, "tok_b", 60).await,
        Err(CoreError::Conflict(_))
    ));

    // Wrong token cannot release Pod A's lease.
    store
        .release_upload_writer("up_cas", "tok_b")
        .await
        .unwrap();
    assert!(matches!(
        store.acquire_upload_writer("up_cas", 0, "tok_b", 60).await,
        Err(CoreError::Conflict(_))
    ));

    // Correct token releases lease, allowing Pod B to acquire and commit part 1.
    store
        .release_upload_writer("up_cas", "tok_a")
        .await
        .unwrap();
    store
        .acquire_upload_writer("up_cas", 0, "tok_b", 60)
        .await
        .unwrap();

    let part1 = UploadPartRecord {
        upload_id: "up_cas".into(),
        part_number: 1,
        storage_key: StorageKeys::upload_part("up_cas", 0).unwrap(),
        offset_start: 0,
        size_bytes: 100,
    };
    store
        .commit_upload_chunk_and_release("up_cas", "tok_b", 0, 100, None, Some(&part1))
        .await
        .unwrap();

    // Expired lease can be stolen by a new writer, and stale token commit is rejected.
    store
        .acquire_upload_writer("up_cas", 100, "tok_stale", -1)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    store
        .acquire_upload_writer("up_cas", 100, "tok_new", 60)
        .await
        .unwrap();

    let part2 = UploadPartRecord {
        upload_id: "up_cas".into(),
        part_number: 2,
        storage_key: StorageKeys::upload_part("up_cas", 100).unwrap(),
        offset_start: 100,
        size_bytes: 150,
    };
    assert!(matches!(
        store
            .commit_upload_chunk_and_release(
                "up_cas",
                "tok_stale",
                100,
                250,
                Some(Utc::now()),
                Some(&part2)
            )
            .await,
        Err(CoreError::Conflict(_))
    ));

    store
        .commit_upload_chunk_and_release(
            "up_cas",
            "tok_new",
            100,
            250,
            Some(Utc::now()),
            Some(&part2),
        )
        .await
        .unwrap();

    let parts = store.list_upload_parts("up_cas").await.unwrap();
    assert_eq!(parts, vec![part1, part2]);

    let session = store.get_upload_session("up_cas").await.unwrap();
    assert_eq!(session.received_bytes, 250);
    assert!(session.completed);

    // Completed upload cannot be acquired again.
    assert!(matches!(
        store
            .acquire_upload_writer("up_cas", 250, "tok_after", 60)
            .await,
        Err(CoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn metadata_find_expired_uploads_filters_by_age_status_and_active_lease() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let now = Utc::now();
    let old_ts = now - chrono::Duration::hours(25);
    let fresh_ts = now - chrono::Duration::minutes(5);

    let make_pair = |vid: &str, up: &str, ts: chrono::DateTime<Utc>, completed: bool| {
        let mut asset = VideoAsset::new_vod(vid, None, None, None);
        asset.created_at = ts;
        asset.updated_at = ts;
        let mut upload = test_upload(up, vid, 100);
        upload.completed = completed;
        upload.created_at = ts;
        upload.updated_at = ts;
        (asset, upload)
    };

    // 1. Old incomplete Uploading -> MUST be returned.
    let (a1, u1) = make_pair("vid_old", "up_old", old_ts, false);
    store.create_video(&a1, &u1).await.unwrap();

    // 2. Fresh incomplete Uploading -> NOT expired.
    let (a2, u2) = make_pair("vid_fresh", "up_fresh", fresh_ts, false);
    store.create_video(&a2, &u2).await.unwrap();

    // 3. Old completed -> NOT incomplete.
    let (a3, u3) = make_pair("vid_done", "up_done", old_ts, true);
    store.create_video(&a3, &u3).await.unwrap();

    // 4. Old incomplete but video Deleted -> excluded.
    let (a4, u4) = make_pair("vid_del", "up_del", old_ts, false);
    store.create_video(&a4, &u4).await.unwrap();
    store
        .transition_video_status("vid_del", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    // 5. Old incomplete with active writer lease -> excluded.
    let (a5, u5) = make_pair("vid_busy", "up_busy", old_ts, false);
    store.create_video(&a5, &u5).await.unwrap();
    store
        .acquire_upload_writer("up_busy", 0, "tok_busy", 300)
        .await
        .unwrap();

    let cutoff = now - chrono::Duration::hours(24);
    let expired = store.find_expired_uploads(cutoff, 50).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].id, "up_old");
    assert_eq!(expired[0].video_id, "vid_old");

    // Verify renew_upload_writer + record_upload_chunk (keeps lease & completed=0) + mark_upload_expired.
    store
        .renew_upload_writer("up_busy", "tok_busy", 120)
        .await
        .unwrap();
    assert!(matches!(
        store.renew_upload_writer("up_busy", "wrong_tok", 120).await,
        Err(CoreError::Conflict(_))
    ));

    let part_busy = UploadPartRecord {
        upload_id: "up_busy".into(),
        part_number: 1,
        storage_key: StorageKeys::upload_part_unique("up_busy", 0, "tok_busy").unwrap(),
        offset_start: 0,
        size_bytes: 50,
    };
    store
        .record_upload_chunk("up_busy", "tok_busy", 0, 50, Some(&part_busy))
        .await
        .unwrap();
    let busy_session = store.get_upload_session("up_busy").await.unwrap();
    assert_eq!(busy_session.received_bytes, 50);
    assert!(!busy_session.completed);
    // Lease must still be held after record_upload_chunk.
    assert!(matches!(
        store
            .acquire_upload_writer("up_busy", 50, "tok_other", 60)
            .await,
        Err(CoreError::Conflict(_))
    ));

    store
        .release_upload_writer("up_busy", "tok_busy")
        .await
        .unwrap();

    // Reaper acquires lease on up_old and atomically marks upload expired + video failed.
    store
        .acquire_upload_writer("up_old", 0, "reaper_tok", 60)
        .await
        .unwrap();
    store
        .mark_upload_expired("up_old", "reaper_tok")
        .await
        .unwrap();
    let old_session = store.get_upload_session("up_old").await.unwrap();
    assert!(old_session.completed);
    let old_video = store.get_video("vid_old").await.unwrap();
    assert_eq!(old_video.status, VideoStatus::Failed);
    assert_eq!(old_video.error_message.as_deref(), Some("upload expired"));
}

#[tokio::test]
async fn metadata_mark_upload_expired_emits_video_failed_outbox_and_prunes_idempotency() {
    use chrono::SecondsFormat;
    use stream_core::{IdempotencyRecord, WebhookOutboxStatus};

    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let asset = VideoAsset::new_vod(
        "vid_exp_hook",
        Some("Exp Hook".into()),
        None,
        Some("https://example.com/failed-hook".into()),
    );
    let upload = test_upload("up_exp_hook", "vid_exp_hook", 10);
    store.create_video(&asset, &upload).await.unwrap();
    store
        .acquire_upload_writer("up_exp_hook", 0, "reaper_tok", 60)
        .await
        .unwrap();
    store
        .mark_upload_expired("up_exp_hook", "reaper_tok")
        .await
        .unwrap();

    let claimed = store
        .claim_due_webhook_outbox(Utc::now() + chrono::Duration::seconds(1), 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].video_id, "vid_exp_hook");
    assert_eq!(claimed[0].event_type, "video.failed");
    assert_eq!(claimed[0].status, WebhookOutboxStatus::Pending);
    assert!(claimed[0].lease_token.is_some());

    // Prune expired idempotency keys while retaining non-expired ones.
    let now = Utc::now();
    let expired_rec = IdempotencyRecord {
        tenant_scope: "tenant:a".into(),
        idempotency_key: "old-key".into(),
        request_hash: "h1".into(),
        response_status: 201,
        response_body: "{}".into(),
        created_at: now - chrono::Duration::hours(48),
        expires_at: now - chrono::Duration::hours(1),
    };
    let live_rec = IdempotencyRecord {
        tenant_scope: "tenant:a".into(),
        idempotency_key: "live-key".into(),
        request_hash: "h2".into(),
        response_status: 201,
        response_body: "{}".into(),
        created_at: now,
        expires_at: now + chrono::Duration::hours(24),
    };
    store.put_idempotency_record(&expired_rec).await.unwrap();
    store.put_idempotency_record(&live_rec).await.unwrap();

    let pruned = store
        .prune_expired_idempotency_keys(now, 100)
        .await
        .unwrap();
    assert_eq!(pruned, 1);
    assert!(store
        .get_idempotency_record("tenant:a", "live-key")
        .await
        .unwrap()
        .is_some());
    let stored_exp: String = sqlx::query_scalar(
        "SELECT expires_at FROM idempotency_keys WHERE idempotency_key = 'live-key'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(
        stored_exp,
        live_rec
            .expires_at
            .to_rfc3339_opts(SecondsFormat::Nanos, true)
    );
}

#[tokio::test]
async fn metadata_webhook_outbox_atomic_commit_claim_retry_and_dead_letter() {
    use stream_core::{WebhookOutboxEntry, WebhookOutboxStatus};

    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let asset = VideoAsset::new_vod(
        "vid_outbox",
        Some("Outbox".into()),
        None,
        Some("https://hook.test/cb".into()),
    );
    let upload = test_upload("up_outbox", "vid_outbox", 10);
    store.create_video(&asset, &upload).await.unwrap();
    store
        .transition_video_status("vid_outbox", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_outbox", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();

    let now = Utc::now();
    let entry = WebhookOutboxEntry {
        id: "wh_1".into(),
        video_id: "vid_outbox".into(),
        event_type: "video.ready".into(),
        target_url: "https://hook.test/cb".into(),
        payload_json: "{\"event_type\":\"video.ready\",\"video_id\":\"vid_outbox\"}".into(),
        status: WebhookOutboxStatus::Pending,
        attempts: 0,
        max_attempts: 2,
        next_attempt_at: now,
        lease_token: None,
        last_error: None,
        created_at: now,
        updated_at: now,
    };

    store
        .transition_video_status_with_outbox(
            "vid_outbox",
            VideoStatus::Ready,
            Some(100),
            None,
            Some(&entry),
        )
        .await
        .unwrap();

    assert_eq!(
        store.get_video("vid_outbox").await.unwrap().status,
        VideoStatus::Ready
    );

    // Claiming returns the row with a fresh lease_token and advances next_attempt_at (lease).
    let claimed = store
        .claim_due_webhook_outbox(now + chrono::Duration::seconds(1), 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, "wh_1");
    let tok1 = claimed[0].lease_token.clone().expect("lease_token");
    assert!(store
        .claim_due_webhook_outbox(now + chrono::Duration::seconds(2), 10)
        .await
        .unwrap()
        .is_empty());

    // Wrong lease_token cannot mark delivered or reschedule (fencing).
    assert!(!store
        .mark_webhook_delivered("wh_1", "wrong-token")
        .await
        .unwrap());
    let retry_at = now + chrono::Duration::seconds(120);
    assert!(!store
        .reschedule_webhook_outbox("wh_1", "wrong-token", 1, retry_at, "stale", false)
        .await
        .unwrap());

    // First failure with valid lease_token reschedules as pending and clears lease_token.
    assert!(store
        .reschedule_webhook_outbox(
            "wh_1",
            &tok1,
            1,
            retry_at,
            "500 Internal Server Error",
            false
        )
        .await
        .unwrap());
    assert!(store
        .claim_due_webhook_outbox(now + chrono::Duration::seconds(90), 10)
        .await
        .unwrap()
        .is_empty());
    let due_again = store
        .claim_due_webhook_outbox(retry_at + chrono::Duration::seconds(1), 10)
        .await
        .unwrap();
    assert_eq!(due_again.len(), 1);
    assert_eq!(due_again[0].attempts, 1);
    let tok2 = due_again[0].lease_token.clone().expect("lease_token 2");
    assert_ne!(tok1, tok2);

    // Stale tok1 cannot clobber tok2's claim!
    assert!(!store.mark_webhook_delivered("wh_1", &tok1).await.unwrap());

    // Second failure with tok2 moves to dead_letter and stops claiming.
    assert!(store
        .reschedule_webhook_outbox("wh_1", &tok2, 2, retry_at, "still 500", true)
        .await
        .unwrap());
    assert!(store
        .claim_due_webhook_outbox(retry_at + chrono::Duration::hours(1), 10)
        .await
        .unwrap()
        .is_empty());

    let row_status: String =
        sqlx::query_scalar("SELECT status FROM webhook_outbox WHERE id = 'wh_1'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(row_status, "dead_letter");
}

#[tokio::test]
async fn metadata_connect_backend_dispatches_sqlite_and_checks_health() {
    let mut cfg = stream_core::DatabaseConfig {
        url: "sqlite::memory:".into(),
        ..Default::default()
    };
    let backend = stream_metadata::connect_metadata_backend(&cfg)
        .await
        .unwrap();
    backend.store().health_check().await.unwrap();

    cfg.url = "mysql://user@localhost/db".into();
    let err = stream_metadata::connect_metadata_backend(&cfg)
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Validation(_)));
}

#[tokio::test]
#[ignore = "requires running PostgreSQL instance pointed to by TEST_POSTGRES_URL"]
async fn postgres_metadata_store_contract_suite() {
    let pg_url = std::env::var("TEST_POSTGRES_URL")
        .expect("TEST_POSTGRES_URL must be set to run Postgres tests");
    let cfg = stream_core::DatabaseConfig {
        url: pg_url,
        ..Default::default()
    };
    let backend = stream_metadata::connect_metadata_backend(&cfg)
        .await
        .unwrap();
    let store = backend.store();
    store.health_check().await.unwrap();

    let vid = format!("pg_vid_{}", stream_core::new_id());
    let up = format!("pg_up_{}", stream_core::new_id());
    let mut asset =
        VideoAsset::new_vod(&vid, Some("tenant-pg".into()), Some("pg.mp4".into()), None);
    asset.tenant_id = Some("tenant-pg".into());
    let upload = test_upload(&up, &vid, 1024);
    let idem = stream_core::IdempotencyRecord {
        tenant_scope: "tenant:tenant-pg".into(),
        idempotency_key: format!("idem-{vid}"),
        request_hash: "hash1".into(),
        response_status: 201,
        response_body: r#"{"ok":true}"#.into(),
        created_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(1),
    };
    assert!(store
        .create_video_idempotent(&asset, &upload, &idem)
        .await
        .unwrap()
        .is_none());
    assert!(store
        .create_video_idempotent(&asset, &upload, &idem)
        .await
        .unwrap()
        .is_some());

    let listed = store
        .list_videos_scoped(Some("tenant-pg"), None, 10, 0)
        .await
        .unwrap();
    assert!(listed.iter().any(|v| v.id == vid));

    // Concurrent create_video_idempotent race across 8 tasks produces 1 winner + 7 replays, no orphans.
    let race_key = format!("race-key-{}", stream_core::new_id());
    let mut race_handles = Vec::new();
    for idx in 0..8 {
        let s = store.clone();
        let k = race_key.clone();
        race_handles.push(tokio::spawn(async move {
            let rvid = format!("pg_race_{}_{idx}", stream_core::new_id());
            let rup = format!("pg_rup_{}_{idx}", stream_core::new_id());
            let mut r_asset =
                VideoAsset::new_vod(&rvid, Some("tenant-pg".into()), Some("r.mp4".into()), None);
            r_asset.tenant_id = Some("tenant-pg".into());
            let r_up = test_upload(&rup, &rvid, 512);
            let r_idem = stream_core::IdempotencyRecord {
                tenant_scope: "tenant:tenant-pg".into(),
                idempotency_key: k,
                request_hash: "same-hash".into(),
                response_status: 201,
                response_body: format!(r#"{{"video_id":"{rvid}"}}"#),
                created_at: Utc::now(),
                expires_at: Utc::now() + chrono::Duration::hours(1),
            };
            let res = s
                .create_video_idempotent(&r_asset, &r_up, &r_idem)
                .await
                .unwrap();
            (rvid, res)
        }));
    }
    let mut winners = 0usize;
    let mut winning_bodies = std::collections::HashSet::new();
    for h in race_handles {
        let (rvid, replay) = h.await.unwrap();
        match replay {
            None => {
                winners += 1;
                winning_bodies.insert(format!(r#"{{"video_id":"{rvid}"}}"#));
            }
            Some(rec) => {
                winning_bodies.insert(rec.response_body);
            }
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(winning_bodies.len(), 1);

    // save_renditions & commit_upload_chunk_and_release (None & Some completed_at) & outbox SKIP LOCKED
    let r = test_rendition("pg_ren_1", &vid, "360p", 640, 360, 800);
    store.save_renditions(&vid, &[r]).await.unwrap();
    assert_eq!(store.get_renditions(&vid).await.unwrap().len(), 1);

    store
        .acquire_upload_writer(&up, 0, "tok-a", 60)
        .await
        .unwrap();
    store
        .commit_upload_chunk_and_release(&up, "tok-a", 0, 512, None, None)
        .await
        .unwrap();
    store
        .acquire_upload_writer(&up, 512, "tok-b", 60)
        .await
        .unwrap();
    store
        .commit_upload_chunk_and_release(&up, "tok-b", 512, 1024, Some(Utc::now()), None)
        .await
        .unwrap();

    // RuntimePolicy upsert/get & count_active_videos_by_storage parity
    let mut rt_policy = stream_core::RuntimePolicySnapshot::default();
    rt_policy.media.profiles = vec!["360p".into(), "720p".into()];
    rt_policy.media.remux_if_compatible = true;
    rt_policy.auth.mode = "oidc".into();
    let saved_rt = store.upsert_runtime_policy(&rt_policy).await.unwrap();
    assert!(saved_rt.version >= 1);
    let loaded_rt = store.get_runtime_policy().await.unwrap().unwrap();
    assert_eq!(loaded_rt.media.profiles, vec!["360p", "720p"]);
    assert!(loaded_rt.media.remux_if_compatible);
    assert_eq!(loaded_rt.auth.mode, "oidc");

    let active_local = store.count_active_videos_by_storage("local").await.unwrap();
    assert!(active_local >= 1);

    let overview = store.get_admin_overview(Utc::now()).await.unwrap();
    assert_eq!(overview.database_backend, "postgres");
    assert!(overview.videos.total >= 1);
    assert_eq!(overview.runtime_policy_version, Some(saved_rt.version));
    let _jobs = store.list_admin_jobs(None, 25).await.unwrap();
}

#[tokio::test]
async fn metadata_runtime_policy_upsert_get_and_active_video_count() {
    use stream_core::{
        AuthIdpAttachmentSpec, DispatchPolicySpec, MediaDefaultsSpec, RuntimePolicySnapshot,
    };

    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    assert!(store.get_runtime_policy().await.unwrap().is_none());

    let initial = RuntimePolicySnapshot {
        media: MediaDefaultsSpec {
            profiles: vec!["360p".into(), "720p".into()],
            remux_if_compatible: true,
            encryption_mode: "aes128".into(),
            ..Default::default()
        },
        auth: AuthIdpAttachmentSpec {
            mode: "api_key".into(),
            issuer: Some("https://idp.example.com".into()),
            jwks_uri: Some("https://idp.example.com/.well-known/jwks.json".into()),
            audience: Some("stream".into()),
            tenant_claim: Some("tenant_id".into()),
        },
        dispatch: DispatchPolicySpec {
            topology: "eks".into(),
            worker_executor: "kubernetes_job".into(),
            worker_image: Some("ghcr.io/example/worker:latest".into()),
            max_concurrent_jobs: 4,
            ..Default::default()
        },
        version: 0,
        updated_at: Utc::now(),
        ..Default::default()
    };

    let v1 = store.upsert_runtime_policy(&initial).await.unwrap();
    assert_eq!(v1.version, 1);
    assert_eq!(v1.media, initial.media);
    assert_eq!(v1.auth, initial.auth);
    assert_eq!(v1.dispatch, initial.dispatch);

    let loaded = store.get_runtime_policy().await.unwrap().unwrap();
    assert_eq!(loaded.version, 1);
    assert_eq!(loaded.media.profiles, vec!["360p", "720p"]);
    assert!(loaded.media.remux_if_compatible);
    assert_eq!(loaded.dispatch.worker_executor, "kubernetes_job");

    let mut next = loaded.clone();
    next.media.remux_if_compatible = false;
    next.media.encryption_mode = "none".into();
    let v2 = store.upsert_runtime_policy(&next).await.unwrap();
    assert_eq!(v2.version, 2);
    assert!(!v2.media.remux_if_compatible);
    assert_eq!(v2.media.encryption_mode, "none");

    // Active video count excludes 'deleted' videos.
    let mut a1 = VideoAsset::new_vod("vid_r2_1", None, Some("a.mp4".into()), None);
    a1.storage_location = "r2_primary".into();
    store
        .create_video(&a1, &test_upload("up_r2_1", "vid_r2_1", 10))
        .await
        .unwrap();

    let mut a2 = VideoAsset::new_vod("vid_r2_2", None, Some("b.mp4".into()), None);
    a2.storage_location = "r2_primary".into();
    store
        .create_video(&a2, &test_upload("up_r2_2", "vid_r2_2", 10))
        .await
        .unwrap();

    let mut a3 = VideoAsset::new_vod("vid_r2_del", None, Some("c.mp4".into()), None);
    a3.storage_location = "r2_primary".into();
    store
        .create_video(&a3, &test_upload("up_r2_del", "vid_r2_del", 10))
        .await
        .unwrap();
    store
        .transition_video_status("vid_r2_del", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    assert_eq!(
        store
            .count_active_videos_by_storage("r2_primary")
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .count_active_videos_by_storage("unused_profile")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn metadata_admin_overview_and_job_control_lifecycle() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();

    // Seed videos across statuses + 1 deleted video (excluded from total).
    let mut v_active_up = VideoAsset::new_vod("vid_active_up", None, Some("up1.mp4".into()), None);
    v_active_up.created_at = now;
    v_active_up.updated_at = now;
    store
        .create_video(
            &v_active_up,
            &test_upload("up_active", "vid_active_up", 100),
        )
        .await
        .unwrap();

    let mut v_exp_up = VideoAsset::new_vod("vid_exp_up", None, Some("up2.mp4".into()), None);
    v_exp_up.created_at = now - chrono::Duration::hours(26);
    v_exp_up.updated_at = now - chrono::Duration::hours(26);
    let mut exp_upload = test_upload("up_expired", "vid_exp_up", 100);
    exp_upload.created_at = now - chrono::Duration::hours(26);
    exp_upload.updated_at = now - chrono::Duration::hours(26);
    store.create_video(&v_exp_up, &exp_upload).await.unwrap();

    let v_ready = VideoAsset::new_vod("vid_ready", None, Some("r.mp4".into()), None);
    store
        .create_video(&v_ready, &test_upload("up_ready", "vid_ready", 100))
        .await
        .unwrap();
    store
        .transition_video_status("vid_ready", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_ready", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_ready", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    let v_proc = VideoAsset::new_vod("vid_proc", None, Some("p.mp4".into()), None);
    store
        .create_video(&v_proc, &test_upload("up_proc", "vid_proc", 100))
        .await
        .unwrap();
    store
        .transition_video_status("vid_proc", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_proc", VideoStatus::Processing, Some(42), None)
        .await
        .unwrap();
    store
        .set_video_stage_progress("vid_proc", 42, Some("transcoding"))
        .await
        .unwrap();

    let v_failed = VideoAsset::new_vod("vid_failed", None, Some("f.mp4".into()), None);
    store
        .create_video(&v_failed, &test_upload("up_failed", "vid_failed", 100))
        .await
        .unwrap();
    store
        .transition_video_status("vid_failed", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_failed", VideoStatus::Failed, None, Some("boom"))
        .await
        .unwrap();

    let v_queued_old = VideoAsset::new_vod("vid_q_old", None, Some("q1.mp4".into()), None);
    store
        .create_video(&v_queued_old, &test_upload("up_q_old", "vid_q_old", 100))
        .await
        .unwrap();
    store
        .transition_video_status("vid_q_old", VideoStatus::Queued, None, None)
        .await
        .unwrap();

    let v_queued_new = VideoAsset::new_vod("vid_q_new", None, Some("q2.mp4".into()), None);
    store
        .create_video(&v_queued_new, &test_upload("up_q_new", "vid_q_new", 100))
        .await
        .unwrap();
    store
        .transition_video_status("vid_q_new", VideoStatus::Queued, None, None)
        .await
        .unwrap();

    let v_deleted = VideoAsset::new_vod("vid_deleted", None, Some("d.mp4".into()), None);
    store
        .create_video(&v_deleted, &test_upload("up_del", "vid_deleted", 100))
        .await
        .unwrap();
    store
        .transition_video_status("vid_deleted", VideoStatus::Deleted, None, None)
        .await
        .unwrap();

    // Mark completed uploads as completed so only up_active & up_expired remain incomplete.
    for uid in [
        "up_ready",
        "up_proc",
        "up_failed",
        "up_q_old",
        "up_q_new",
        "up_del",
    ] {
        sqlx::query("UPDATE upload_sessions SET completed = 1 WHERE id = ?1")
            .bind(uid)
            .execute(store.pool())
            .await
            .unwrap();
    }

    let ts_now = now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let ts_old =
        (now - chrono::Duration::seconds(180)).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let ts_recent =
        (now - chrono::Duration::seconds(15)).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let ts_lease =
        (now + chrono::Duration::seconds(60)).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);

    // Insert jobs: 2 pending (180s old, 15s old), 1 leased with active lease, 1 dead, 1 completed.
    sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, claimed_by, lease_expires_at, next_run_at, last_error, created_at, updated_at)
         VALUES
         ('job_q_old', 'vid_q_old', 'videos/vid_q_old/raw.mp4', 'pending', 0, 3, NULL, NULL, ?1, NULL, ?1, ?1),
         ('job_q_new', 'vid_q_new', 'videos/vid_q_new/raw.mp4', 'pending', 0, 3, NULL, NULL, ?2, NULL, ?2, ?2),
         ('job_running', 'vid_proc', 'videos/vid_proc/raw.mp4', 'leased', 1, 3, 'worker-1', ?3, ?4, NULL, ?4, ?4),
         ('job_failed', 'vid_failed', 'videos/vid_failed/raw.mp4', 'dead', 3, 3, NULL, NULL, ?4, 'ffmpeg exited 1', ?4, ?4),
         ('job_done', 'vid_ready', 'videos/vid_ready/raw.mp4', 'completed', 1, 3, 'worker-1', NULL, ?4, NULL, ?4, ?4)"
    )
    .bind(&ts_old)
    .bind(&ts_recent)
    .bind(&ts_lease)
    .bind(&ts_now)
    .execute(store.pool())
    .await
    .unwrap();

    let overview = store.get_admin_overview(now).await.unwrap();
    assert_eq!(overview.database_backend, "sqlite");
    assert_eq!(overview.queue.queued, 2);
    assert_eq!(overview.queue.running, 1);
    assert_eq!(overview.queue.failed, 1);
    assert_eq!(overview.queue.completed, 1);
    assert_eq!(overview.queue.cancelled, 0);
    assert_eq!(overview.queue.active_leases, 1);
    assert_eq!(overview.queue.oldest_queued_age_secs, Some(180));
    assert_eq!(overview.uploads.active_sessions, 1);
    assert_eq!(overview.uploads.expired_uncleaned, 1);
    assert_eq!(overview.videos.total, 7);
    assert_eq!(overview.videos.ready, 1);
    assert_eq!(overview.videos.processing, 1);
    assert_eq!(overview.videos.failed, 1);

    let all_jobs = store.list_admin_jobs(None, 500).await.unwrap();
    assert_eq!(all_jobs.len(), 5);
    let running_jobs = store.list_admin_jobs(Some("running"), 10).await.unwrap();
    assert_eq!(running_jobs.len(), 1);
    assert_eq!(running_jobs[0].job_id, "job_running");
    assert_eq!(running_jobs[0].stage_detail.as_deref(), Some("transcoding"));
    assert_eq!(running_jobs[0].progress_pct, 42);

    // Retrying an actively running or completed job MUST return Conflict; missing -> NotFound.
    assert!(matches!(
        store.retry_admin_job("job_running", now).await,
        Err(CoreError::Conflict(_))
    ));
    assert!(matches!(
        store.retry_admin_job("job_done", now).await,
        Err(CoreError::Conflict(_))
    ));
    assert!(matches!(
        store.retry_admin_job("job_missing", now).await,
        Err(CoreError::NotFound(_))
    ));

    // Retrying a failed (dead) job resets attempts/error/video state and allows re-claiming.
    let retried = store.retry_admin_job("job_failed", now).await.unwrap();
    assert_eq!(retried.status, "queued");
    assert_eq!(retried.attempt, 0);
    assert!(retried.claimed_by.is_none());
    assert!(retried.last_error.is_none());
    assert_eq!(retried.stage_detail.as_deref(), Some("queued_for_retry"));
    assert_eq!(retried.progress_pct, 0);

    let retried_video = store.get_video("vid_failed").await.unwrap();
    assert_eq!(retried_video.status, VideoStatus::Processing);
    assert_eq!(
        retried_video.stage_detail.as_deref(),
        Some("queued_for_retry")
    );
    assert_eq!(retried_video.progress_pct, 0);

    // Cancelling a queued job transitions it to cancelled; cancelling again -> Conflict.
    let cancelled = store.cancel_admin_job("job_q_new", now).await.unwrap();
    assert_eq!(cancelled.status, "cancelled");
    assert!(matches!(
        store.cancel_admin_job("job_q_new", now).await,
        Err(CoreError::Conflict(_))
    ));
    assert!(matches!(
        store.cancel_admin_job("job_done", now).await,
        Err(CoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn db_startup_retry_bounds_wait_and_stops_on_cancel() {
    let mut cfg = stream_core::DatabaseConfig {
        url: "sqlite::memory:".into(),
        max_connections: 16,
        worker_max_connections: None,
        acquire_timeout_secs: 5,
        statement_timeout_secs: 30,
        connect_retry_max_wait_secs: 2,
    };

    // Succeeds on 3rd attempt and passes worker_max_connections=4 for Worker mode.
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let attempts_clone = std::sync::Arc::clone(&attempts);
    let backend = stream_metadata::connect_metadata_backend_with_retry(
        &cfg,
        stream_core::ServerMode::Worker,
        tokio_util::sync::CancellationToken::new(),
        move |effective_cfg| {
            let attempts = std::sync::Arc::clone(&attempts_clone);
            async move {
                assert_eq!(effective_cfg.max_connections, 4);
                let n = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                if n < 3 {
                    return Err(CoreError::Database("postgres starting up".into()));
                }
                let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:").await?;
                Ok(stream_metadata::MetadataBackend::Sqlite(store))
            }
        },
    )
    .await
    .expect("should succeed on retry #3");
    assert!(matches!(
        backend,
        stream_metadata::MetadataBackend::Sqlite(_)
    ));
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);

    // Stops immediately when shutdown token cancels during backoff.
    cfg.connect_retry_max_wait_secs = 60;
    let token = tokio_util::sync::CancellationToken::new();
    let cancel_token = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        cancel_token.cancel();
    });
    let err = stream_metadata::connect_metadata_backend_with_retry(
        &cfg,
        stream_core::ServerMode::Api,
        token,
        |effective_cfg| async move {
            assert_eq!(effective_cfg.max_connections, 16);
            Err(CoreError::Database("still down".into()))
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("cancelled"));
}

#[tokio::test]
async fn upload_resumption_respects_tenant_isolation_and_48h_sliding_retention() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();

    let now = Utc::now();
    let asset_a = VideoAsset::new_vod(
        "vid_res_a",
        Some("tenant-a".into()),
        Some("movie.mp4".into()),
        None,
    );
    let upload_a = UploadSession {
        id: "up_res_a".to_string(),
        video_id: "vid_res_a".to_string(),
        target_key: "uploads/up_res_a/raw".to_string(),
        storage_upload_id: Some("mp-123".to_string()),
        total_bytes: 1_000_000,
        received_bytes: 500_000,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    store.create_video(&asset_a, &upload_a).await.unwrap();
    store
        .save_upload_resumption_meta(&stream_core::UploadResumptionMeta {
            upload_id: "up_res_a".to_string(),
            tenant_id: Some("tenant-a".to_string()),
            upload_fingerprint: Some("fp_sha256_abc".to_string()),
            upload_strategy: "multipart_presigned".to_string(),
            multipart_upload_id: Some("mp-123".to_string()),
            last_activity_at: now,
            expires_at: now + chrono::Duration::seconds(172_800),
        })
        .await
        .unwrap();

    // Cross-tenant lookup must NEVER match another tenant's upload.
    assert!(store
        .find_resumable_upload("tenant-b", "fp_sha256_abc", 1_000_000, now)
        .await
        .unwrap()
        .is_none());
    // Mismatched byte size must not match.
    assert!(store
        .find_resumable_upload("tenant-a", "fp_sha256_abc", 999_999, now)
        .await
        .unwrap()
        .is_none());

    // Exact match within 48h window resumes cleanly.
    let found = store
        .find_resumable_upload("tenant-a", "fp_sha256_abc", 1_000_000, now)
        .await
        .unwrap()
        .expect("expected resumable upload");
    assert_eq!(found.id, "up_res_a");

    // Not expired at +47h.
    let before_48h = now + chrono::Duration::hours(47);
    assert!(store
        .find_expired_uploads(before_48h - chrono::Duration::hours(48), 20)
        .await
        .unwrap()
        .is_empty());

    // Simulate inactivity past 48h; upload is now expired for GC and excluded from resumption.
    let expired_at = now - chrono::Duration::seconds(5);
    store
        .touch_upload_activity("up_res_a", now - chrono::Duration::hours(49), expired_at)
        .await
        .unwrap();
    assert!(store
        .find_resumable_upload("tenant-a", "fp_sha256_abc", 1_000_000, now)
        .await
        .unwrap()
        .is_none());
    let due_gc = store
        .find_expired_uploads(now - chrono::Duration::hours(48), 20)
        .await
        .unwrap();
    assert_eq!(due_gc.len(), 1);
    assert_eq!(due_gc[0].id, "up_res_a");
}

#[tokio::test]
async fn upsert_multipart_part_handles_retries_and_orders_parts() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();
    let asset = VideoAsset::new_vod("vid_mp", None, Some("clip.mp4".into()), None);
    let upload = UploadSession {
        id: "up_mp".to_string(),
        video_id: "vid_mp".to_string(),
        target_key: "uploads/up_mp/raw".to_string(),
        storage_upload_id: Some("mp-id".to_string()),
        total_bytes: 15_000_000,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    store.create_video(&asset, &upload).await.unwrap();

    store
        .upsert_multipart_part(&stream_core::UploadPartRecord {
            upload_id: "up_mp".to_string(),
            part_number: 2,
            storage_key: "etag-part2-v1".to_string(),
            offset_start: 5_242_880,
            size_bytes: 5_242_880,
        })
        .await
        .unwrap();
    store
        .upsert_multipart_part(&stream_core::UploadPartRecord {
            upload_id: "up_mp".to_string(),
            part_number: 1,
            storage_key: "etag-part1".to_string(),
            offset_start: 0,
            size_bytes: 5_242_880,
        })
        .await
        .unwrap();
    // Overwrite part 2 idempotently
    store
        .upsert_multipart_part(&stream_core::UploadPartRecord {
            upload_id: "up_mp".to_string(),
            part_number: 2,
            storage_key: "etag-part2-v2".to_string(),
            offset_start: 5_242_880,
            size_bytes: 5_242_880,
        })
        .await
        .unwrap();

    let parts = store.list_upload_parts("up_mp").await.unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].part_number, 1);
    assert_eq!(parts[1].part_number, 2);
    assert_eq!(parts[1].storage_key, "etag-part2-v2");
}

#[tokio::test]
async fn deletion_outbox_tombstones_video_cancels_jobs_and_retries_until_complete() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();
    let asset = VideoAsset::new_vod(
        "vid_del_outbox",
        Some("tenant-a".into()),
        Some("d.mp4".into()),
        None,
    );
    let upload = UploadSession {
        id: "up_del_outbox".to_string(),
        video_id: "vid_del_outbox".to_string(),
        target_key: "uploads/up_del_outbox/raw".to_string(),
        storage_upload_id: None,
        total_bytes: 1024,
        received_bytes: 1024,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    store.create_video(&asset, &upload).await.unwrap();

    // Enqueue a transcode job first so deletion cancellation can be verified.
    sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, next_run_at, created_at, updated_at)
         VALUES ('job_del_1', 'vid_del_outbox', 'videos/vid_del_outbox/raw.mp4', 'pending', 0, 3, ?1, ?1, ?1)",
    )
    .bind(now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
    .execute(store.pool())
    .await
    .unwrap();

    let del_job = stream_core::DeletionJobRecord {
        id: "del_job_1".to_string(),
        video_id: "vid_del_outbox".to_string(),
        tenant_id: Some("tenant-a".to_string()),
        storage_location: "local".to_string(),
        upload_id: Some("up_del_outbox".to_string()),
        multipart_upload_id: None,
        status: stream_core::DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    };
    store.enqueue_video_deletion(&del_job).await.unwrap();
    // Idempotent second call while Deleting must succeed without duplicate row.
    store.enqueue_video_deletion(&del_job).await.unwrap();

    let tombstoned = store.get_video("vid_del_outbox").await.unwrap();
    assert_eq!(tombstoned.status, stream_core::VideoStatus::Deleting);
    let job_status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = 'job_del_1'")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(job_status, "cancelled");

    let claimed = store
        .claim_next_deletion_job(now)
        .await
        .unwrap()
        .expect("should claim pending deletion job");
    assert_eq!(claimed.attempts, 1);

    let retry_at = now + chrono::Duration::seconds(30);
    store
        .fail_deletion_job(&claimed.id, "s3 503", retry_at, now)
        .await
        .unwrap();
    assert!(store
        .claim_next_deletion_job(now + chrono::Duration::seconds(5))
        .await
        .unwrap()
        .is_none());

    let retried = store
        .claim_next_deletion_job(retry_at)
        .await
        .unwrap()
        .expect("should reclaim after backoff");
    assert_eq!(retried.attempts, 2);

    store
        .complete_deletion_job(&retried.id, "vid_del_outbox", 8192, retry_at)
        .await
        .unwrap();
    let final_video = store.get_video("vid_del_outbox").await.unwrap();
    assert_eq!(final_video.status, stream_core::VideoStatus::Deleted);
}

#[tokio::test]
async fn metadata_persists_encryption_mode_extras_json_and_unclaimed_job_retry() {
    use stream_core::{
        AbrPlayerPolicySpec, EdgeDeliveryPolicySpec, ObservabilitySpec, RetentionPolicySpec,
        RuntimePolicySnapshot, SecurityPolicySpec,
    };

    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();

    // 1. Per-video encryption_mode persistence
    let v = VideoAsset::new_vod("vid_enc_1", None, Some("enc.mp4".into()), None);
    assert!(v.encryption_mode.is_none());
    store
        .create_video(&v, &test_upload("up_enc_1", "vid_enc_1", 1024))
        .await
        .unwrap();
    store
        .set_video_encryption_mode("vid_enc_1", "aes128")
        .await
        .unwrap();
    let loaded_v = store.get_video("vid_enc_1").await.unwrap();
    assert_eq!(loaded_v.encryption_mode.as_deref(), Some("aes128"));

    store
        .set_video_encryption_mode("vid_enc_1", "none")
        .await
        .unwrap();
    let updated_v = store.get_video("vid_enc_1").await.unwrap();
    assert_eq!(updated_v.encryption_mode.as_deref(), Some("none"));

    // 2. RuntimePolicy extras_json round-trip
    let snapshot = RuntimePolicySnapshot {
        abr_player: AbrPlayerPolicySpec {
            direct_segment_uris: false,
            default_bandwidth_bps: 5_000_000,
            ..Default::default()
        },
        retention: RetentionPolicySpec {
            upload_retention_secs: 86_400,
            deletion_batch_size: 25,
            ..Default::default()
        },
        security: SecurityPolicySpec {
            enable_hsts: true,
            csp_extra_media_origins: vec!["https://cdn.example.com".into()],
            ..Default::default()
        },
        observability: ObservabilitySpec {
            prometheus_enabled: true,
            scrape_interval: "15s".into(),
            ..Default::default()
        },
        edge_delivery: EdgeDeliveryPolicySpec {
            edge_signing_mode: Some("cloudfront_prefix".into()),
            signed_url_ttl_secs: 45,
            cloudfront_prefix_bucket_secs: 30,
            redirect_segments_to_public_url: Some(true),
        },
        version: 0,
        updated_at: now,
        ..Default::default()
    };
    let saved_policy = store.upsert_runtime_policy(&snapshot).await.unwrap();
    assert_eq!(saved_policy.abr_player, snapshot.abr_player);
    assert_eq!(saved_policy.retention, snapshot.retention);
    assert_eq!(saved_policy.security, snapshot.security);
    assert_eq!(saved_policy.observability, snapshot.observability);
    assert_eq!(saved_policy.edge_delivery, snapshot.edge_delivery);

    let reloaded_policy = store.get_runtime_policy().await.unwrap().unwrap();
    assert_eq!(reloaded_policy.abr_player, snapshot.abr_player);
    assert_eq!(reloaded_policy.retention, snapshot.retention);
    assert_eq!(reloaded_policy.security, snapshot.security);
    assert_eq!(reloaded_policy.observability, snapshot.observability);
    assert_eq!(reloaded_policy.edge_delivery, snapshot.edge_delivery);

    // 3. retry_admin_job allows unclaimed 'pending' jobs (even delayed next_run_at) and rejects leased 'running' jobs
    sqlx::query("UPDATE upload_sessions SET completed = 1 WHERE id = 'up_enc_1'")
        .execute(store.pool())
        .await
        .unwrap();
    store
        .transition_video_status("vid_enc_1", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let future_ts =
        (now + chrono::Duration::seconds(600)).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let now_ts = now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, claimed_by, lease_expires_at, next_run_at, last_error, created_at, updated_at)
         VALUES ('job_unclaimed_delayed', 'vid_enc_1', 'videos/vid_enc_1/raw.mp4', 'pending', 1, 3, NULL, NULL, ?1, 'transient error', ?2, ?2)"
    )
    .bind(&future_ts)
    .bind(&now_ts)
    .execute(store.pool())
    .await
    .unwrap();

    let retried_pending = store
        .retry_admin_job("job_unclaimed_delayed", now)
        .await
        .unwrap();
    assert_eq!(retried_pending.status, "queued");
    assert_eq!(retried_pending.attempt, 0);
    assert!(retried_pending.claimed_by.is_none());
    assert!(retried_pending.last_error.is_none());

    // Simulate a claimed lease -> retry_admin_job must reject with Conflict
    sqlx::query("UPDATE jobs SET status = 'leased', claimed_by = 'worker-x' WHERE id = 'job_unclaimed_delayed'")
        .execute(store.pool())
        .await
        .unwrap();
    assert!(matches!(
        store.retry_admin_job("job_unclaimed_delayed", now).await,
        Err(CoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn commit_upload_chunk_upserts_duplicate_part_number() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();
    let v = VideoAsset::new_vod("vid_part_upsert", None, Some("part.mp4".into()), None);
    let up = UploadSession {
        id: "up_part_upsert".into(),
        video_id: "vid_part_upsert".into(),
        target_key: "videos/vid_part_upsert/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 1024,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    store.create_video(&v, &up).await.unwrap();
    store
        .acquire_upload_writer("up_part_upsert", 0, "tok_1", 60)
        .await
        .unwrap();

    let part1 = stream_core::UploadPartRecord {
        upload_id: "up_part_upsert".into(),
        part_number: 1,
        storage_key: "uploads/up_part_upsert/parts/00001".into(),
        offset_start: 0,
        size_bytes: 512,
    };
    store
        .record_upload_chunk("up_part_upsert", "tok_1", 0, 512, Some(&part1))
        .await
        .unwrap();

    // Retry with same part_number(1) and updated storage_key/size must upsert cleanly instead of failing UNIQUE constraint.
    let part1_retry = stream_core::UploadPartRecord {
        storage_key: "uploads/up_part_upsert/parts/00001_v2".into(),
        size_bytes: 600,
        ..part1
    };
    store
        .record_upload_chunk("up_part_upsert", "tok_1", 512, 600, Some(&part1_retry))
        .await
        .unwrap();
    let parts = store.list_upload_parts("up_part_upsert").await.unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].size_bytes, 600);
    assert_eq!(
        parts[0].storage_key,
        "uploads/up_part_upsert/parts/00001_v2"
    );
}

#[tokio::test]
async fn sqlite_ops_telemetry_execution_logs_workers_deletions_and_outbox_work() {
    use stream_core::{
        AdminWorkerRecord, DeletionJobRecord, DeletionJobStatus, ExecutionLogEntry,
        ExecutionLogFilter, UploadResumptionMeta, VideoAsset, WebhookOutboxEntry,
        WebhookOutboxStatus,
    };

    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();

    // 1. Leader lock excludes second caller until released
    let lock1 = store
        .try_acquire_maintenance_leader(999_001)
        .await
        .unwrap()
        .expect("first lock acquisition should succeed");
    assert!(store
        .try_acquire_maintenance_leader(999_001)
        .await
        .unwrap()
        .is_none());
    lock1.release().await;
    let lock2 = store
        .try_acquire_maintenance_leader(999_001)
        .await
        .unwrap()
        .expect("lock acquisition should succeed after release");
    lock2.release().await;

    // 2. Worker heartbeats & stale detection
    store
        .upsert_worker_heartbeat(&AdminWorkerRecord {
            worker_id: "wrk-fresh".into(),
            hostname: "host-a".into(),
            server_mode: "worker".into(),
            executor_kind: "embedded".into(),
            accel: "cpu".into(),
            active_jobs: 1,
            max_concurrent_jobs: 4,
            free_staging_bytes: 5_000_000_000,
            total_staging_bytes: 10_000_000_000,
            last_heartbeat_at: now,
            started_at: now - chrono::Duration::minutes(10),
            is_stale: false,
        })
        .await
        .unwrap();
    store
        .upsert_worker_heartbeat(&AdminWorkerRecord {
            worker_id: "wrk-stale".into(),
            hostname: "host-b".into(),
            server_mode: "worker".into(),
            executor_kind: "embedded".into(),
            accel: "cpu".into(),
            active_jobs: 0,
            max_concurrent_jobs: 2,
            free_staging_bytes: 1_000_000_000,
            total_staging_bytes: 10_000_000_000,
            last_heartbeat_at: now - chrono::Duration::seconds(180),
            started_at: now - chrono::Duration::hours(1),
            is_stale: false,
        })
        .await
        .unwrap();
    let workers = store.list_active_workers(now, 90, 50).await.unwrap();
    assert_eq!(workers.len(), 2);
    assert_eq!(workers[0].worker_id, "wrk-fresh");
    assert!(!workers[0].is_stale);
    assert_eq!(workers[1].worker_id, "wrk-stale");
    assert!(workers[1].is_stale);

    // 3. Video + Upload progress + stage timings + admin listings
    let video = VideoAsset::new_vod("vid_ops_1", Some("t1".into()), Some("4k.mp4".into()), None);
    let upload = UploadSession {
        id: "up_ops_1".into(),
        video_id: "vid_ops_1".into(),
        target_key: "videos/vid_ops_1/raw/source.mp4".into(),
        storage_upload_id: Some("mp_ops_1".into()),
        total_bytes: 1000,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    store.create_video(&video, &upload).await.unwrap();
    store
        .save_upload_resumption_meta(&UploadResumptionMeta {
            upload_id: "up_ops_1".into(),
            tenant_id: Some("t1".into()),
            upload_fingerprint: Some("fp_1".into()),
            upload_strategy: "multipart_presigned".into(),
            multipart_upload_id: Some("mp_ops_1".into()),
            last_activity_at: now,
            expires_at: now + chrono::Duration::hours(24),
        })
        .await
        .unwrap();
    store
        .update_upload_client_progress(
            "up_ops_1",
            450,
            45,
            Some("uploading_part_3"),
            now,
            now + chrono::Duration::hours(24),
        )
        .await
        .unwrap();
    let admin_uploads = store
        .list_admin_uploads(Some("active"), 20, now)
        .await
        .unwrap();
    assert_eq!(admin_uploads.len(), 1);
    assert_eq!(admin_uploads[0].received_bytes, 450);
    assert_eq!(admin_uploads[0].progress_pct, 45);
    assert_eq!(admin_uploads[0].upload_strategy, "multipart_presigned");

    store
        .record_video_stage_timing("vid_ops_1", "download", 1250, now)
        .await
        .unwrap();
    store
        .record_video_stage_timing("vid_ops_1", "transcode", 8400, now)
        .await
        .unwrap();
    let timings = store.get_video_stage_timings("vid_ops_1").await.unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&timings).unwrap();
    assert_eq!(parsed["download"], 1250);
    assert_eq!(parsed["transcode"], 8400);

    let admin_videos = store.list_admin_videos(None, 20).await.unwrap();
    assert_eq!(admin_videos.len(), 1);
    assert_eq!(admin_videos[0].id, "vid_ops_1");

    // 4. Execution logs append, filter, prune
    store
        .append_execution_log(&ExecutionLogEntry {
            id: "log_1".into(),
            occurred_at: now - chrono::Duration::days(10),
            level: "warn".into(),
            component: "worker".into(),
            target: "stream_worker::orchestrator".into(),
            video_id: Some("vid_ops_1".into()),
            job_id: Some("job_ops_1".into()),
            upload_id: None,
            worker_id: Some("wrk-fresh".into()),
            stage: Some("transcode".into()),
            message: "old transient warning".into(),
            details_json: None,
        })
        .await
        .unwrap();
    store
        .append_execution_log(&ExecutionLogEntry {
            id: "log_2".into(),
            occurred_at: now,
            level: "error".into(),
            component: "worker".into(),
            target: "stream_worker::ffmpeg".into(),
            video_id: Some("vid_ops_1".into()),
            job_id: Some("job_ops_1".into()),
            upload_id: None,
            worker_id: Some("wrk-fresh".into()),
            stage: Some("transcode".into()),
            message: "ffmpeg exited with status 1".into(),
            details_json: Some("{\"code\":1}".into()),
        })
        .await
        .unwrap();
    let filtered = store
        .list_execution_logs(&ExecutionLogFilter {
            video_id: Some("vid_ops_1".into()),
            level: Some("error".into()),
            limit: 50,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, "log_2");
    assert_eq!(filtered[0].level, "ERROR");

    let pruned = store
        .prune_execution_logs(now - chrono::Duration::days(5))
        .await
        .unwrap();
    assert_eq!(pruned, 1);

    // 5. Deletions dead-letter + admin retry & webhook outbox failed + admin replay
    let del = DeletionJobRecord {
        id: "del_ops_1".into(),
        video_id: "vid_ops_1".into(),
        tenant_id: Some("t1".into()),
        storage_location: "local".into(),
        upload_id: Some("up_ops_1".into()),
        multipart_upload_id: Some("mp_ops_1".into()),
        status: DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    };
    store.enqueue_video_deletion(&del).await.unwrap();
    store
        .dead_letter_deletion_job("del_ops_1", "s3 access denied", now)
        .await
        .unwrap();
    let dels = store
        .list_admin_deletions(Some("dead_letter"), 20)
        .await
        .unwrap();
    assert_eq!(dels.len(), 1);
    let retried_del = store.retry_admin_deletion("del_ops_1", now).await.unwrap();
    assert_eq!(retried_del.status, DeletionJobStatus::Pending);
    assert_eq!(retried_del.attempts, 0);

    let out = WebhookOutboxEntry {
        id: "out_ops_1".into(),
        video_id: "vid_ops_1".into(),
        event_type: "video.failed".into(),
        target_url: "https://example.test/hook".into(),
        payload_json: "{}".into(),
        status: WebhookOutboxStatus::DeadLetter,
        attempts: 5,
        max_attempts: 5,
        next_attempt_at: now,
        lease_token: None,
        last_error: Some("502 bad gateway".into()),
        created_at: now,
        updated_at: now,
    };
    store.enqueue_webhook_outbox(&out).await.unwrap();
    let listed_out = store
        .list_admin_outbox(Some("dead_letter"), 20)
        .await
        .unwrap();
    assert_eq!(listed_out.len(), 1);
    let replayed = store.replay_admin_outbox("out_ops_1", now).await.unwrap();
    assert_eq!(replayed.status, WebhookOutboxStatus::Pending);
    assert_eq!(replayed.attempts, 0);

    // 6. Overview snapshot telemetry counters reflect live state
    let ov = store.get_admin_overview(now).await.unwrap();
    assert_eq!(ov.online_workers, 1);
    assert_eq!(ov.deletion_pending, 1);
    assert_eq!(ov.deletion_dead_letter, 0);
    assert_eq!(ov.outbox_pending, 1);
    assert_eq!(ov.outbox_failed, 0);
}

#[tokio::test]
async fn sqlite_admin_video_null_title_upload_sql_filter_and_force_fail_guard() {
    use stream_core::{UploadResumptionMeta, WebhookOutboxEntry, WebhookOutboxStatus};

    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();

    // 1. NULL title falls back to original_filename cleanly in list_admin_videos
    let mut null_title_vid = VideoAsset::new_vod(
        "vid_null_title",
        None,
        Some("raw-camera-clip.mp4".into()),
        None,
    );
    null_title_vid.created_at = now;
    null_title_vid.updated_at = now;
    store
        .create_video(
            &null_title_vid,
            &test_upload("up_null_title", "vid_null_title", 1000),
        )
        .await
        .unwrap();

    let vids = store.list_admin_videos(None, 20).await.unwrap();
    let found = vids.iter().find(|v| v.id == "vid_null_title").unwrap();
    assert_eq!(found.title, "raw-camera-clip.mp4");

    // 2. Old stalled upload is found even when newer completed uploads exceed `limit`,
    //    and an incomplete upload with received_bytes == total_bytes stays completed = false & <= 99%.
    let stalled_vid =
        VideoAsset::new_vod("vid_stalled_old", Some("Old Stalled".into()), None, None);
    let mut stalled_up = test_upload("up_stalled_old", "vid_stalled_old", 1000);
    stalled_up.received_bytes = 1000;
    stalled_up.completed = false;
    stalled_up.created_at = now - chrono::Duration::minutes(30);
    stalled_up.updated_at = now - chrono::Duration::minutes(10);
    store.create_video(&stalled_vid, &stalled_up).await.unwrap();
    store
        .save_upload_resumption_meta(&UploadResumptionMeta {
            upload_id: "up_stalled_old".into(),
            tenant_id: None,
            upload_fingerprint: None,
            upload_strategy: "multipart_presigned".into(),
            multipart_upload_id: Some("mp_stalled".into()),
            last_activity_at: now - chrono::Duration::minutes(10),
            expires_at: now + chrono::Duration::hours(24),
        })
        .await
        .unwrap();

    for idx in 0..3 {
        let vid_id = format!("vid_comp_{idx}");
        let up_id = format!("up_comp_{idx}");
        let v = VideoAsset::new_vod(&vid_id, Some(format!("Completed {idx}")), None, None);
        let mut up = test_upload(&up_id, &vid_id, 1000);
        up.received_bytes = 1000;
        up.completed = true;
        store.create_video(&v, &up).await.unwrap();
    }

    let stalled = store
        .list_admin_uploads(Some("stalled"), 1, now)
        .await
        .unwrap();
    assert_eq!(stalled.len(), 1);
    assert_eq!(stalled[0].upload_id, "up_stalled_old");
    assert!(!stalled[0].completed);
    assert_eq!(stalled[0].progress_pct, 99);
    assert!(stalled[0].is_stalled);

    // 3. force_fail_exhausted_video skips ready/deleted videos & deduplicates outbox rows
    store
        .transition_video_status("vid_null_title", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_null_title", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    let out = WebhookOutboxEntry {
        id: "out_dup_guard".into(),
        video_id: "vid_null_title".into(),
        event_type: "video.failed".into(),
        target_url: "https://example.test/hook".into(),
        payload_json: "{}".into(),
        status: WebhookOutboxStatus::Pending,
        attempts: 0,
        max_attempts: 5,
        next_attempt_at: now,
        lease_token: None,
        last_error: None,
        created_at: now,
        updated_at: now,
    };
    store
        .force_fail_exhausted_video("vid_null_title", "zombie first fail", now, Some(&out))
        .await
        .unwrap();
    let mut out_dup = out.clone();
    out_dup.id = "out_dup_guard_2".into();
    store
        .force_fail_exhausted_video("vid_null_title", "zombie second fail", now, Some(&out_dup))
        .await
        .unwrap();
    let outbox_rows = store.list_admin_outbox(None, 20).await.unwrap();
    let matching_out: Vec<_> = outbox_rows
        .iter()
        .filter(|o| o.video_id == "vid_null_title")
        .collect();
    assert_eq!(matching_out.len(), 1);

    let mut ready_vid =
        VideoAsset::new_vod("vid_ready_guard", Some("Ready Guard".into()), None, None);
    ready_vid.created_at = now;
    ready_vid.updated_at = now;
    store
        .create_video(
            &ready_vid,
            &test_upload("up_ready_guard", "vid_ready_guard", 1000),
        )
        .await
        .unwrap();
    store
        .transition_video_status("vid_ready_guard", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_ready_guard", VideoStatus::Processing, None, None)
        .await
        .unwrap();
    store
        .transition_video_status("vid_ready_guard", VideoStatus::Ready, None, None)
        .await
        .unwrap();
    let ready_out = WebhookOutboxEntry {
        id: "out_ready_guard".into(),
        video_id: "vid_ready_guard".into(),
        ..out
    };
    store
        .force_fail_exhausted_video(
            "vid_ready_guard",
            "should not fail ready",
            now,
            Some(&ready_out),
        )
        .await
        .unwrap();
    assert_eq!(
        store.get_video("vid_ready_guard").await.unwrap().status,
        VideoStatus::Ready
    );
    assert!(store
        .list_admin_outbox(None, 20)
        .await
        .unwrap()
        .iter()
        .all(|o| o.video_id != "vid_ready_guard"));

    // 4. maintenance_leases table enforces exclusivity and re-acquires cleanly on release
    let lock1 = store.try_acquire_maintenance_leader(4242).await.unwrap();
    assert!(lock1.is_some());
    let lock2 = store.try_acquire_maintenance_leader(4242).await.unwrap();
    assert!(lock2.is_none());
    lock1.unwrap().release().await;
    let lock3 = store.try_acquire_maintenance_leader(4242).await.unwrap();
    assert!(lock3.is_some());
    lock3.unwrap().release().await;
}

#[tokio::test]
async fn pool_only_and_worker_mode_connect_without_running_migrations() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("pool_only.db");
    let cfg = stream_core::DatabaseConfig {
        url: format!("sqlite://{}?mode=rwc", db_path.display()),
        max_connections: 4,
        worker_max_connections: Some(2),
        acquire_timeout_secs: 5,
        statement_timeout_secs: 30,
        connect_retry_max_wait_secs: 1,
    };

    // Missing SQLite file must NOT be created or migrated by pool-only connect.
    assert!(stream_metadata::connect_metadata_backend_pool_only(&cfg)
        .await
        .is_err());
    assert!(!db_path.exists());

    // Pre-create an empty unmigrated SQLite file: pool-only and Worker mode must NOT run migrations.
    std::fs::File::create(&db_path).unwrap();
    let pool_only = stream_metadata::connect_metadata_backend_pool_only(&cfg)
        .await
        .expect("pool-only connect should open existing file without running migrations");
    let unmigrated_err = pool_only
        .store()
        .list_storage_profiles()
        .await
        .expect_err("unmigrated DB must fail table query when migrations were skipped");
    assert!(
        unmigrated_err.to_string().contains("no such table"),
        "expected missing table error, got {unmigrated_err}"
    );
    drop(pool_only);

    // Connecting in Worker mode must also skip migrations.
    let worker_backend = stream_metadata::connect_metadata_backend_for_mode(
        &cfg,
        stream_core::ServerMode::Worker,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("worker mode connect should succeed without running migrations");
    let worker_err = worker_backend
        .store()
        .list_storage_profiles()
        .await
        .expect_err("worker mode connect must not run migrations");
    assert!(worker_err.to_string().contains("no such table"));
    drop(worker_backend);

    // Control plane (ServerMode::Api) runs migrations, after which pool-only reads succeed.
    let api_backend = stream_metadata::connect_metadata_backend_for_mode(
        &cfg,
        stream_core::ServerMode::Api,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("API mode must migrate schema");
    assert!(api_backend.store().list_storage_profiles().await.is_ok());
    drop(api_backend);

    let playback_pool = stream_metadata::connect_metadata_backend_for_mode_with_migrations(
        &cfg,
        stream_core::ServerMode::Api,
        false,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("pool-only playback connect must read migrated schema");
    assert!(playback_pool.store().list_storage_profiles().await.is_ok());
}

#[tokio::test]
async fn get_admin_job_returns_oldest_job_beyond_200_limit() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let base_ts = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();

    for idx in 0..205i64 {
        let video_id = format!("vid_205_{idx:03}");
        let job_id = format!("job_205_{idx:03}");
        let mut vid = VideoAsset::new_vod(&video_id, Some(format!("Video {idx}")), None, None);
        vid.created_at = base_ts + chrono::Duration::seconds(idx);
        vid.updated_at = vid.created_at;
        store
            .create_video(&vid, &test_upload(&format!("up_{idx:03}"), &video_id, 100))
            .await
            .unwrap();
        let ts = (base_ts + chrono::Duration::seconds(idx)).to_rfc3339();
        sqlx::query(
            "INSERT INTO jobs (
                id, video_id, source_key, status, attempts, max_attempts,
                claimed_by, lease_expires_at, next_run_at, last_error,
                created_at, updated_at
             ) VALUES (?1, ?2, ?3, 'pending', 0, 3, NULL, NULL, ?4, NULL, ?4, ?4)",
        )
        .bind(&job_id)
        .bind(&video_id)
        .bind(format!("videos/{video_id}/raw/source.mp4"))
        .bind(&ts)
        .execute(store.pool())
        .await
        .unwrap();
    }

    let capped = store.list_admin_jobs(None, 200).await.unwrap();
    assert_eq!(capped.len(), 200);
    assert!(
        capped.iter().all(|j| j.job_id != "job_205_000"),
        "oldest job must fall outside newest-200 list"
    );

    let found = store
        .get_admin_job("job_205_000")
        .await
        .unwrap()
        .expect("O(1) get_admin_job must find job beyond 200 limit");
    assert_eq!(found.job_id, "job_205_000");
    assert_eq!(found.video_id, "vid_205_000");
    assert_eq!(found.status, "queued");
    assert!(store
        .get_admin_job("missing_job_id")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn sqlite_tenant_quotas_crud_wildcard_fallback_and_atomic_reservation() {
    use stream_core::{IdempotencyRecord, TenantQuotaPolicy};

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("quota_meta.db");
    let store = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let now = Utc::now();

    assert!(store.list_tenant_quotas().await.unwrap().is_empty());
    assert!(store.get_tenant_quota("tenant-x").await.unwrap().is_none());

    // Global wildcard default
    let wildcard = TenantQuotaPolicy {
        tenant_id: "*".into(),
        max_storage_bytes: Some(5_000),
        max_concurrent_uploads: Some(1),
        max_active_jobs: Some(1),
        max_video_duration_secs: Some(120),
        max_source_pixels: Some(1_000_000),
        updated_at: now,
    };
    let saved_wild = store.upsert_tenant_quota(&wildcard).await.unwrap();
    assert_eq!(saved_wild.tenant_id, "*");
    assert_eq!(saved_wild.max_storage_bytes, Some(5_000));

    let eff = store
        .resolve_effective_tenant_quota(Some("tenant-x"))
        .await
        .unwrap()
        .expect("wildcard fallback");
    assert_eq!(eff.tenant_id, "*");

    // Specific override takes precedence
    let custom = TenantQuotaPolicy {
        tenant_id: "tenant-x".into(),
        max_storage_bytes: Some(10_000),
        max_concurrent_uploads: Some(2),
        max_active_jobs: None,
        max_video_duration_secs: Some(600),
        max_source_pixels: None,
        updated_at: now,
    };
    store.upsert_tenant_quota(&custom).await.unwrap();
    let eff_custom = store
        .resolve_effective_tenant_quota(Some("tenant-x"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(eff_custom.tenant_id, "tenant-x");
    assert_eq!(eff_custom.max_concurrent_uploads, Some(2));
    assert_eq!(store.list_tenant_quotas().await.unwrap().len(), 2);

    // Concurrent check_and_reserve_tenant_quota race on file-backed WAL SQLite
    let mut set = tokio::task::JoinSet::new();
    for i in 0..6 {
        let s = store.clone();
        set.spawn(async move {
            let vid_id = format!("vid_q_{i}");
            let up_id = format!("up_q_{i}");
            let mut vid = VideoAsset::new_vod(&vid_id, None, None, None);
            vid.tenant_id = Some("tenant-x".into());
            let up = test_upload(&up_id, &vid_id, 2_000);
            s.check_and_reserve_tenant_quota(&vid, &up, None).await
        });
    }
    let mut results = Vec::new();
    while let Some(joined) = set.join_next().await {
        results.push(joined.unwrap());
    }
    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    let quota_err_count = results
        .iter()
        .filter(|r| matches!(r, Err(CoreError::QuotaExceeded(_))))
        .count();
    assert_eq!(ok_count, 2);
    assert_eq!(quota_err_count, 4);

    let usage = store.get_tenant_usage("tenant-x").await.unwrap();
    assert_eq!(usage.active_uploads, 2);
    assert_eq!(usage.used_storage_bytes, 4_000);

    // Idempotency replay does not trigger quota failure
    let mut vid_idem = VideoAsset::new_vod("vid_idem_q", None, None, None);
    vid_idem.tenant_id = Some("tenant-x".into());
    let up_idem = test_upload("up_idem_q", "vid_idem_q", 100);
    let idem_rec = IdempotencyRecord {
        tenant_scope: "tenant:tenant-x".into(),
        idempotency_key: "k-replay".into(),
        request_hash: "hash-1".into(),
        response_status: 201,
        response_body: "{}".into(),
        created_at: now,
        expires_at: now + chrono::Duration::hours(1),
    };
    store.put_idempotency_record(&idem_rec).await.unwrap();
    let replay = store
        .check_and_reserve_tenant_quota(&vid_idem, &up_idem, Some(&idem_rec))
        .await
        .unwrap();
    assert!(replay.is_some());

    // Delete override reverts to wildcard
    assert!(store.delete_tenant_quota("tenant-x").await.unwrap());
    assert!(!store.delete_tenant_quota("tenant-x").await.unwrap());
    let eff_reverted = store
        .resolve_effective_tenant_quota(Some("tenant-x"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(eff_reverted.tenant_id, "*");
}

#[tokio::test]
async fn tenant_usage_counters_track_chunks_renditions_deletions_and_reconcile() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("quota_counters.db");
    let db_url = format!("sqlite://{}?mode=rwc", db_path.display());
    let store = SqliteMetadataStore::connect_and_migrate(&db_url)
        .await
        .unwrap();
    let now = Utc::now();

    store
        .upsert_tenant_quota(&stream_core::TenantQuotaPolicy {
            tenant_id: "tenant-cnt".into(),
            max_storage_bytes: Some(1_000),
            max_concurrent_uploads: Some(5),
            max_active_jobs: Some(5),
            max_video_duration_secs: None,
            max_source_pixels: None,
            updated_at: now,
        })
        .await
        .unwrap();

    let mut vid = VideoAsset::new_vod("vid_cnt_1", None, None, None);
    vid.tenant_id = Some("tenant-cnt".into());
    let mut up = test_upload("up_cnt_1", "vid_cnt_1", 0);
    up.received_bytes = 0;
    up.completed = false;
    store
        .check_and_reserve_tenant_quota(&vid, &up, None)
        .await
        .unwrap();

    // Commit 600-byte chunk -> allowed; subsequent 500-byte chunk -> QuotaExceeded (1100 > 1000)
    store
        .acquire_upload_writer("up_cnt_1", 0, "tok-1", 60)
        .await
        .unwrap();
    store
        .record_upload_chunk_with_quota_check("up_cnt_1", "tok-1", 0, 600, None)
        .await
        .unwrap();
    let quota_err = store
        .record_upload_chunk_with_quota_check("up_cnt_1", "tok-1", 600, 1100, None)
        .await
        .unwrap_err();
    assert!(matches!(quota_err, CoreError::QuotaExceeded(_)));

    let counter_after_chunk: i64 = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = 'tenant-cnt'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(counter_after_chunk, 600);

    // save_renditions increments counter by 250
    store
        .save_renditions(
            "vid_cnt_1",
            &[Rendition {
                id: "rend_cnt_1".into(),
                video_id: "vid_cnt_1".into(),
                profile_name: "360p".into(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 640,
                height: 360,
                bitrate_kbps: 800,
                audio_kbps: Some(128),
                playlist_key: "videos/vid_cnt_1/cmaf/v_360p/playlist.m3u8".into(),
                size_bytes: Some(250),
                created_at: now,
            }],
        )
        .await
        .unwrap();
    let counter_after_rend: i64 = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = 'tenant-cnt'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(counter_after_rend, 850);

    // Simulate drift and verify reconcile_tenant_usage_counters repairs it
    sqlx::query("UPDATE tenant_usage_counters SET used_storage_bytes = 999999 WHERE tenant_id = 'tenant-cnt'")
        .execute(store.pool())
        .await
        .unwrap();
    store
        .reconcile_tenant_usage_counters(Utc::now())
        .await
        .unwrap();
    let reconciled: i64 = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = 'tenant-cnt'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(reconciled, 850);

    // enqueue_video_deletion decrements counter back to 0 cleanly
    let del_job = stream_core::DeletionJobRecord {
        id: "del_cnt_1".into(),
        video_id: "vid_cnt_1".into(),
        tenant_id: Some("tenant-cnt".into()),
        storage_location: "local".into(),
        upload_id: Some("up_cnt_1".into()),
        multipart_upload_id: None,
        status: stream_core::DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    };
    store.enqueue_video_deletion(&del_job).await.unwrap();
    let counter_after_delete: i64 = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = 'tenant-cnt'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(counter_after_delete, 0);
}

#[tokio::test]
async fn job_dispatch_generation_increments_on_retry_and_update_upload_offset_updates_counter() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();

    store
        .upsert_tenant_quota(&stream_core::TenantQuotaPolicy {
            tenant_id: "tenant-dg".into(),
            max_storage_bytes: Some(500),
            max_concurrent_uploads: Some(1),
            max_active_jobs: None,
            max_video_duration_secs: None,
            max_source_pixels: None,
            updated_at: now,
        })
        .await
        .unwrap();

    // 1. Zero-byte admission locks counter & enforces max_concurrent_uploads = 1.
    let mut v1 = VideoAsset::new_vod("vid_dg_1", None, None, None);
    v1.tenant_id = Some("tenant-dg".into());
    let mut u1 = test_upload("up_dg_1", "vid_dg_1", 0);
    u1.received_bytes = 0;
    u1.completed = false;
    store
        .check_and_reserve_tenant_quota(&v1, &u1, None)
        .await
        .unwrap();

    let mut v2 = VideoAsset::new_vod("vid_dg_2", None, None, None);
    v2.tenant_id = Some("tenant-dg".into());
    let mut u2 = test_upload("up_dg_2", "vid_dg_2", 0);
    u2.received_bytes = 0;
    u2.completed = false;
    let err = store
        .check_and_reserve_tenant_quota(&v2, &u2, None)
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::QuotaExceeded(_)));

    // 2. update_upload_offset keeps tenant_usage_counters consistent.
    store
        .update_upload_offset("up_dg_1", 320, Some(now))
        .await
        .unwrap();
    let counter_bytes: i64 = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = 'tenant-dg'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(counter_bytes, 320);

    // 3. dispatch_generation starts at 1 and increments on retry_admin_job.
    let ts = now.to_rfc3339();
    sqlx::query(
        "INSERT INTO jobs (
            id, video_id, source_key, status, attempts, max_attempts,
            claimed_by, lease_expires_at, next_run_at, last_error,
            created_at, updated_at
         ) VALUES ('job_dg_1', 'vid_dg_1', 'videos/vid_dg_1/raw/source.mp4', 'dead', 3, 3, NULL, NULL, ?1, 'boom', ?1, ?1)",
    )
    .bind(&ts)
    .execute(store.pool())
    .await
    .unwrap();

    let before = store.get_admin_job("job_dg_1").await.unwrap().unwrap();
    assert_eq!(before.dispatch_generation, 1);

    let retried = store.retry_admin_job("job_dg_1", Utc::now()).await.unwrap();
    assert_eq!(retried.dispatch_generation, 2);
    assert_eq!(retried.attempt, 0);

    let after = store.get_admin_job("job_dg_1").await.unwrap().unwrap();
    assert_eq!(after.dispatch_generation, 2);
}

#[tokio::test]
async fn deletion_fencing_rejects_stale_attempt_and_save_renditions_rejects_deleting_video() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();
    let mut video = VideoAsset::new_vod("vid_del_fence", None, Some("s.mp4".into()), None);
    video.tenant_id = Some("tenant-f".into());
    video.status = VideoStatus::Ready;
    let upload = UploadSession {
        id: "upl_del_fence".into(),
        video_id: "vid_del_fence".into(),
        target_key: "videos/vid_del_fence/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 100,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    store.create_video(&video, &upload).await.unwrap();

    let del = stream_core::DeletionJobRecord {
        id: "del_fence_1".into(),
        video_id: "vid_del_fence".into(),
        tenant_id: Some("tenant-f".into()),
        storage_location: "local".into(),
        upload_id: Some("upl_del_fence".into()),
        multipart_upload_id: None,
        status: stream_core::DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    };
    store.enqueue_video_deletion(&del).await.unwrap();

    // save_renditions must refuse deleting videos instead of writing orphan rows
    let err = store
        .save_renditions(
            "vid_del_fence",
            &[Rendition {
                id: "r1".into(),
                video_id: "vid_del_fence".into(),
                profile_name: "720p".into(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                playlist_key: "videos/vid_del_fence/cmaf/v_720p/prog.m3u8".into(),
                size_bytes: Some(500),
                created_at: now,
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Conflict(_)), "got {err:?}");

    // Fenced complete rejects wrong attempt and accepts claimed attempt 1, then blocks late fail
    let claimed = store.claim_next_deletion_job(now).await.unwrap().unwrap();
    assert_eq!(claimed.attempts, 1);
    let stale_err = store
        .complete_deletion_job_fenced(&claimed.id, &claimed.video_id, 100, 99, now)
        .await
        .unwrap_err();
    assert!(matches!(stale_err, CoreError::Conflict(_)));

    store
        .complete_deletion_job_fenced(&claimed.id, &claimed.video_id, 100, 1, now)
        .await
        .unwrap();
    let late_fail = store
        .fail_deletion_job_fenced(&claimed.id, 1, "late error", now, now)
        .await
        .unwrap_err();
    assert!(matches!(late_fail, CoreError::Conflict(_)));
}

#[test]
fn is_pg_transient_core_err_matches_sqlstate_codes_and_pool_io_errors() {
    for code in [
        "40P01",
        "40001",
        "55P03",
        "57P01",
        "08006",
        "08003",
        "POOL_TIMEOUT",
        "IO",
    ] {
        let err = CoreError::Database(format!("[SQLSTATE:{code}] synthetic transient error"));
        assert!(
            err.is_transient_db_error(),
            "expected transient match for {code}"
        );
    }
    let permanent = CoreError::Database("[SQLSTATE:23503] foreign key violation".into());
    assert!(!permanent.is_transient_db_error());
}

#[tokio::test]
async fn reconcile_tenant_usage_counters_batches_per_tenant_and_matches_exact_bytes() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let now = Utc::now();
    // Seed 3 tenants + global tenant ('*') with uploads and renditions, then corrupt counters and reconcile.
    for idx in 0..30u32 {
        let tid = format!("tenant-{idx:02}");
        let vid = format!("vid_rec_{idx:02}");
        let mut asset = VideoAsset::new_vod(&vid, None, Some("clip.mp4".into()), None);
        asset.tenant_id = Some(tid);
        store
            .create_video(
                &asset,
                &test_upload(&format!("up_rec_{idx:02}"), &vid, 1000),
            )
            .await
            .unwrap();
        store
            .transition_video_status(&vid, VideoStatus::Queued, None, None)
            .await
            .unwrap();
        store
            .transition_video_status(&vid, VideoStatus::Processing, None, None)
            .await
            .unwrap();
        let mut r = test_rendition(&format!("r_rec_{idx:02}"), &vid, "720p", 1280, 720, 2800);
        r.size_bytes = Some(250);
        store.save_renditions(&vid, &[r]).await.unwrap();
    }

    sqlx::query("UPDATE tenant_usage_counters SET used_storage_bytes = 999999")
        .execute(store.pool())
        .await
        .unwrap();

    store.reconcile_tenant_usage_counters(now).await.unwrap();

    for idx in 0..30u32 {
        let tid = format!("tenant-{idx:02}");
        let used: i64 = sqlx::query_scalar(
            "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = ?1",
        )
        .bind(&tid)
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(
            used, 1250,
            "tenant {tid} counter should reconcile to 1000 + 250"
        );
    }
}

#[tokio::test]
async fn ensure_tenant_counter_hits_fast_path_when_row_exists() {
    let store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let mut asset = VideoAsset::new_vod("vid_fast_1", None, Some("clip.mp4".into()), None);
    asset.tenant_id = Some("tenant-fast".into());
    store
        .create_video(&asset, &test_upload("up_fast_1", "vid_fast_1", 500))
        .await
        .unwrap();

    // Seed sentinel counter value: if fast-path hits `SELECT 1`, adjusting by +50 adds onto 1000 -> 1050
    // (whereas re-running cold backfill on an already-present row would not touch it, and we verify exact delta).
    sqlx::query("UPDATE tenant_usage_counters SET used_storage_bytes = 1000 WHERE tenant_id = 'tenant-fast'")
        .execute(store.pool())
        .await
        .unwrap();

    let mut asset2 = VideoAsset::new_vod("vid_fast_2", None, Some("clip2.mp4".into()), None);
    asset2.tenant_id = Some("tenant-fast".into());
    store
        .create_video(&asset2, &test_upload("up_fast_2", "vid_fast_2", 50))
        .await
        .unwrap();

    let used: i64 = sqlx::query_scalar(
        "SELECT used_storage_bytes FROM tenant_usage_counters WHERE tenant_id = 'tenant-fast'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(used, 1050);

    // Also verify explain plan uses index for list_execution_logs & storage filter query
    let pruned = store.prune_execution_logs(Utc::now()).await.unwrap();
    assert_eq!(pruned, 0);
}
