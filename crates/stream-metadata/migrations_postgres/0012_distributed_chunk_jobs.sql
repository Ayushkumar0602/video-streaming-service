-- Distributed GOP chunk fan-out / fan-in DAG columns on jobs (PostgreSQL).

ALTER TABLE jobs ADD COLUMN IF NOT EXISTS parent_job_id TEXT;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS job_kind TEXT NOT NULL DEFAULT 'full';
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS chunk_index INTEGER;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS chunk_meta_json TEXT;

CREATE INDEX IF NOT EXISTS idx_jobs_parent_kind_status
    ON jobs (parent_job_id, job_kind, status);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_unique_stitch_per_parent
    ON jobs (parent_job_id)
    WHERE job_kind = 'stitch' AND parent_job_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_unique_chunk_index_per_parent
    ON jobs (parent_job_id, chunk_index)
    WHERE job_kind = 'chunk' AND parent_job_id IS NOT NULL;
