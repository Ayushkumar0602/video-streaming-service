use std::time::Duration;

use chrono::{TimeZone, Utc};
use sqlx::Row;
use stream_core::{
    AudioCodec, Codec, CoreError, MetadataStore, Rendition, StorageKeys, UploadSession, VideoAsset,
    VideoStatus,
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
