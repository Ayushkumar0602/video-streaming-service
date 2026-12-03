-- Distributed maintenance lease table (PostgreSQL) avoiding long-held pool connections or session lock leaks.

CREATE TABLE IF NOT EXISTS maintenance_leases (
    lock_key BIGINT PRIMARY KEY,
    holder_id TEXT NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
