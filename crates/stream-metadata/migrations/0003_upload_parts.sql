-- Distributed upload writer lease and staged upload part tracking.

ALTER TABLE upload_sessions ADD COLUMN in_flight_token TEXT;
ALTER TABLE upload_sessions ADD COLUMN in_flight_expires_at TEXT;

CREATE INDEX IF NOT EXISTS idx_upload_sessions_incomplete
    ON upload_sessions (completed, updated_at);

CREATE TABLE IF NOT EXISTS upload_parts (
    upload_id TEXT NOT NULL REFERENCES upload_sessions(id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL,
    storage_key TEXT NOT NULL,
    offset_start INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (upload_id, part_number)
);
