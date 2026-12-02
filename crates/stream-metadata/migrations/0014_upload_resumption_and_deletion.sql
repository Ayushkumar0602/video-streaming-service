-- Add upload resumption fingerprint/retention tracking and durable video deletion outbox.

ALTER TABLE upload_sessions ADD COLUMN tenant_id TEXT;
ALTER TABLE upload_sessions ADD COLUMN upload_fingerprint TEXT;
ALTER TABLE upload_sessions ADD COLUMN upload_strategy TEXT NOT NULL DEFAULT 'tus';
ALTER TABLE upload_sessions ADD COLUMN multipart_upload_id TEXT;
ALTER TABLE upload_sessions ADD COLUMN last_activity_at TEXT;
ALTER TABLE upload_sessions ADD COLUMN expires_at TEXT;

CREATE INDEX IF NOT EXISTS idx_upload_resumption_lookup
    ON upload_sessions (tenant_id, upload_fingerprint, total_bytes, completed, expires_at)
    WHERE upload_fingerprint IS NOT NULL;

CREATE TABLE IF NOT EXISTS deletion_jobs (
    id TEXT PRIMARY KEY,
    video_id TEXT NOT NULL UNIQUE,
    tenant_id TEXT,
    storage_location TEXT NOT NULL,
    upload_id TEXT,
    multipart_upload_id TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT NOT NULL,
    last_error TEXT,
    reclaimed_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deletion_jobs_status_retry
    ON deletion_jobs (status, next_retry_at);
