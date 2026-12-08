-- Per-tenant admission and media quota policies (SQLite).

CREATE TABLE IF NOT EXISTS tenant_quotas (
    tenant_id TEXT PRIMARY KEY,
    max_storage_bytes INTEGER,
    max_concurrent_uploads INTEGER,
    max_active_jobs INTEGER,
    max_video_duration_secs INTEGER,
    max_source_pixels INTEGER,
    updated_at TEXT NOT NULL
);
