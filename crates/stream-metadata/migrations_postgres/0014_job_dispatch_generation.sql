-- Monotonic dispatch generation for zombie lease recovery and admin retries (PostgreSQL).

ALTER TABLE jobs ADD COLUMN IF NOT EXISTS dispatch_generation INTEGER NOT NULL DEFAULT 1;
