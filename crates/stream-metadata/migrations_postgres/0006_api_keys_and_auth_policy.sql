-- Dynamic RBAC API keys and hot-reloadable access-control policy state.

CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    roles_json TEXT NOT NULL,
    tenant_id TEXT,
    created_by TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_api_keys_active
    ON api_keys (revoked_at, created_at DESC);

CREATE TABLE IF NOT EXISTS auth_policy_state (
    id TEXT PRIMARY KEY,
    policy_json TEXT NOT NULL,
    encrypted_secrets_json TEXT,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL
);
