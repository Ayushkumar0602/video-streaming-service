-- Initial SQLite schema for video metadata, upload sessions, renditions, and transcode jobs.

CREATE TABLE IF NOT EXISTS videos (
    id TEXT PRIMARY KEY,
    tenant_id TEXT,
    title TEXT,
    original_filename TEXT,
    source_type TEXT NOT NULL,
    manifest_mode TEXT NOT NULL,
    status TEXT NOT NULL,
    progress_pct INTEGER NOT NULL DEFAULT 0,
    source_key TEXT,
    hls_master_key TEXT,
    dash_manifest_key TEXT,
    poster_key TEXT,
    has_dash INTEGER NOT NULL DEFAULT 0,
    duration_secs REAL,
    source_width INTEGER,
    source_height INTEGER,
    webhook_url TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_videos_status_created_at
    ON videos (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_videos_created_at
    ON videos (created_at DESC);

CREATE TABLE IF NOT EXISTS upload_sessions (
    id TEXT PRIMARY KEY,
    video_id TEXT NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    target_key TEXT NOT NULL,
    storage_upload_id TEXT,
    total_bytes INTEGER NOT NULL,
    received_bytes INTEGER NOT NULL DEFAULT 0,
    completed INTEGER NOT NULL DEFAULT 0,
    completed_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_upload_sessions_video_id
    ON upload_sessions (video_id);

CREATE TABLE IF NOT EXISTS renditions (
    id TEXT PRIMARY KEY,
    video_id TEXT NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    profile_name TEXT NOT NULL,
    codec TEXT NOT NULL,
    audio_codec TEXT,
    width INTEGER NOT NULL,
    height INTEGER NOT NULL,
    bitrate_kbps INTEGER NOT NULL,
    audio_kbps INTEGER,
    playlist_key TEXT NOT NULL,
    size_bytes INTEGER,
    created_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_renditions_video_profile
    ON renditions (video_id, profile_name);

CREATE INDEX IF NOT EXISTS idx_renditions_video_id
    ON renditions (video_id);

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    video_id TEXT NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    source_key TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    claimed_by TEXT,
    lease_expires_at TEXT,
    next_run_at TEXT NOT NULL,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_run_at
    ON jobs (status, next_run_at);

CREATE INDEX IF NOT EXISTS idx_jobs_video_id
    ON jobs (video_id);
