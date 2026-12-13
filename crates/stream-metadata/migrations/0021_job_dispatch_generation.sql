-- Monotonic dispatch generation for zombie lease recovery and admin retries (SQLite).

ALTER TABLE jobs ADD COLUMN dispatch_generation INTEGER NOT NULL DEFAULT 1;
