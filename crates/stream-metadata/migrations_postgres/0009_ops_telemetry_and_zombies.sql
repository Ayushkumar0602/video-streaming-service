-- Operational observability tables (worker heartbeats, persistent cross-node execution logs)
-- and per-video stage timing breakdown (PostgreSQL).

ALTER TABLE videos ADD COLUMN IF NOT EXISTS stage_timings_json TEXT NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS worker_heartbeats (
    worker_id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    server_mode TEXT NOT NULL,
    executor_kind TEXT NOT NULL,
    accel TEXT NOT NULL,
    active_jobs INTEGER NOT NULL DEFAULT 0,
    max_concurrent_jobs INTEGER NOT NULL DEFAULT 1,
    free_staging_bytes BIGINT NOT NULL DEFAULT 0,
    total_staging_bytes BIGINT NOT NULL DEFAULT 0,
    last_heartbeat_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_worker_heartbeats_last_hb
    ON worker_heartbeats (last_heartbeat_at DESC);

CREATE TABLE IF NOT EXISTS execution_logs (
    id TEXT PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL,
    level TEXT NOT NULL,
    component TEXT NOT NULL,
    target TEXT NOT NULL,
    video_id TEXT,
    job_id TEXT,
    upload_id TEXT,
    worker_id TEXT,
    stage TEXT,
    message TEXT NOT NULL,
    details_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_execution_logs_occurred_at
    ON execution_logs (occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_execution_logs_video_id
    ON execution_logs (video_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_execution_logs_job_id
    ON execution_logs (job_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_execution_logs_upload_id
    ON execution_logs (upload_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_execution_logs_level
    ON execution_logs (level, occurred_at DESC);
