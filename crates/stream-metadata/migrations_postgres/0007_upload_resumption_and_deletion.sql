-- Add upload resumption fingerprint/retention tracking and durable video deletion outbox (PostgreSQL).

ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS tenant_id TEXT;
ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS upload_fingerprint TEXT;
ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS upload_strategy TEXT NOT NULL DEFAULT 'tus';
ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS multipart_upload_id TEXT;
ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS last_activity_at TIMESTAMPTZ;
ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;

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
    next_retry_at TIMESTAMPTZ NOT NULL,
    last_error TEXT,
    reclaimed_bytes BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deletion_jobs_status_retry
    ON deletion_jobs (status, next_retry_at);
