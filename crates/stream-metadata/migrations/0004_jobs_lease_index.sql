-- Index expired lease lookups for distributed job claiming.

CREATE INDEX IF NOT EXISTS idx_jobs_status_lease_expires_at
    ON jobs (status, lease_expires_at);
