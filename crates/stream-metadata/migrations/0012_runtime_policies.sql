-- Hot-reloadable control-plane runtime policy snapshot (Phase 1 Task 3).

CREATE TABLE IF NOT EXISTS runtime_policies (
    id TEXT PRIMARY KEY,
    media_json TEXT NOT NULL,
    auth_json TEXT NOT NULL,
    dispatch_json TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);
