-- Immutable control-plane audit log for storage & video mutations (Phase 1).

CREATE TABLE IF NOT EXISTS audit_events (
    id TEXT PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL,
    actor_subject TEXT,
    actor_role TEXT NOT NULL,
    tenant_id TEXT,
    action TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_id TEXT,
    outcome TEXT NOT NULL,
    source_ip TEXT,
    metadata_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_audit_events_occurred_at
    ON audit_events (occurred_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_audit_events_tenant_occurred_at
    ON audit_events (tenant_id, occurred_at DESC, id DESC);
