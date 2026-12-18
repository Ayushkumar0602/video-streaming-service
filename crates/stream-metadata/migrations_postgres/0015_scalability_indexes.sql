-- Scalability index optimization & redundant/non-partial index cleanup (PostgreSQL).

DROP INDEX IF EXISTS idx_renditions_video_id;

CREATE INDEX IF NOT EXISTS idx_videos_storage_active
    ON videos (LOWER(storage_location))
    WHERE status != 'deleted';

CREATE INDEX IF NOT EXISTS idx_upload_sessions_updated_id
    ON upload_sessions (updated_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_upload_sessions_expires_at_open
    ON upload_sessions (expires_at, id)
    WHERE completed = FALSE AND expires_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_jobs_pending_claim
    ON jobs (next_run_at ASC, created_at ASC, id ASC)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_leased_reclaim
    ON jobs (lease_expires_at ASC, created_at ASC, id ASC)
    WHERE status = 'leased';

CREATE INDEX IF NOT EXISTS idx_execution_logs_worker_id
    ON execution_logs (worker_id, occurred_at DESC)
    WHERE worker_id IS NOT NULL;

DROP INDEX IF EXISTS idx_execution_logs_video_id;
CREATE INDEX IF NOT EXISTS idx_execution_logs_video_id
    ON execution_logs (video_id, occurred_at DESC)
    WHERE video_id IS NOT NULL;

DROP INDEX IF EXISTS idx_execution_logs_job_id;
CREATE INDEX IF NOT EXISTS idx_execution_logs_job_id
    ON execution_logs (job_id, occurred_at DESC)
    WHERE job_id IS NOT NULL;

DROP INDEX IF EXISTS idx_execution_logs_upload_id;
CREATE INDEX IF NOT EXISTS idx_execution_logs_upload_id
    ON execution_logs (upload_id, occurred_at DESC)
    WHERE upload_id IS NOT NULL;
