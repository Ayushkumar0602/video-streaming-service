-- Distributed maintenance lease table (SQLite) avoiding long-held pool locks.

CREATE TABLE IF NOT EXISTS maintenance_leases (
    lock_key INTEGER PRIMARY KEY,
    holder_id TEXT NOT NULL,
    lease_expires_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
