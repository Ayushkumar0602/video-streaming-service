-- Consolidated PostgreSQL schema (parity with SQLite migrations 0001 through 0006).

CREATE TABLE IF NOT EXISTS videos (
    id TEXT PRIMARY KEY,
    tenant_id TEXT,
    title TEXT,
    original_filename TEXT,
    source_type TEXT NOT NULL,
    manifest_mode TEXT NOT NULL,
    status TEXT NOT NULL,
    progress_pct INTEGER NOT NULL DEFAULT 0,
    stage_detail TEXT,
    source_key TEXT,
    hls_master_key TEXT,
    dash_manifest_key TEXT,
    poster_key TEXT,
    storyboard_key TEXT,
    has_dash BOOLEAN NOT NULL DEFAULT FALSE,
    duration_secs DOUBLE PRECISION,
    source_width INTEGER,
    source_height INTEGER,
    webhook_url TEXT,
    error_message TEXT,
    storage_location TEXT NOT NULL DEFAULT 'local',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_videos_status_created_at
    ON videos (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_videos_created_at
    ON videos (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_videos_tenant_created_at
    ON videos (tenant_id, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS upload_sessions (
    id TEXT PRIMARY KEY,
    video_id TEXT NOT NULL REFERENCES videos(id) ON DELETE CASCADE,
    target_key TEXT NOT NULL,
    storage_upload_id TEXT,
    total_bytes BIGINT NOT NULL,
    received_bytes BIGINT NOT NULL DEFAULT 0,
    completed BOOLEAN NOT NULL DEFAULT FALSE,
    completed_at TIMESTAMPTZ,
    in_flight_token TEXT,
    in_flight_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_upload_sessions_video_id
    ON upload_sessions (video_id);

CREATE INDEX IF NOT EXISTS idx_upload_sessions_incomplete
    ON upload_sessions (completed, updated_at);

CREATE TABLE IF NOT EXISTS upload_parts (
    upload_id TEXT NOT NULL REFERENCES upload_sessions(id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL,
    storage_key TEXT NOT NULL,
    offset_start BIGINT NOT NULL,
    size_bytes BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (upload_id, part_number)
);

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
    size_bytes BIGINT,
    created_at TIMESTAMPTZ NOT NULL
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
    lease_expires_at TIMESTAMPTZ,
    next_run_at TIMESTAMPTZ NOT NULL,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_run_at
    ON jobs (status, next_run_at);

CREATE INDEX IF NOT EXISTS idx_jobs_status_lease_expires_at
    ON jobs (status, lease_expires_at);

CREATE INDEX IF NOT EXISTS idx_jobs_video_id
    ON jobs (video_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_body TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_scope, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
    ON idempotency_keys (expires_at);

CREATE TABLE IF NOT EXISTS webhook_outbox (
    id TEXT PRIMARY KEY,
    video_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    target_url TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    lease_token TEXT,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_webhook_outbox_status_next_attempt
    ON webhook_outbox (status, next_attempt_at);

CREATE INDEX IF NOT EXISTS idx_webhook_outbox_video_id
    ON webhook_outbox (video_id);
