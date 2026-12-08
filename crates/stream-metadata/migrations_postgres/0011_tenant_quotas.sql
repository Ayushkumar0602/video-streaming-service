-- Per-tenant admission and media quota policies (PostgreSQL).

CREATE TABLE IF NOT EXISTS tenant_quotas (
    tenant_id TEXT PRIMARY KEY,
    max_storage_bytes BIGINT,
    max_concurrent_uploads INTEGER,
    max_active_jobs INTEGER,
    max_video_duration_secs BIGINT,
    max_source_pixels BIGINT,
    updated_at TIMESTAMPTZ NOT NULL
);
