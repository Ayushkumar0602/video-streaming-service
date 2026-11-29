-- Cluster-shared named & per-tenant BYOS storage profiles (Phase 2).

CREATE TABLE IF NOT EXISTS storage_profiles (
    id TEXT PRIMARY KEY,
    tenant_id TEXT,
    provider TEXT NOT NULL,
    config_json TEXT NOT NULL,
    encrypted_secrets_json TEXT,
    is_default_upload BOOLEAN NOT NULL DEFAULT FALSE,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT NOT NULL DEFAULT 1,
    last_verified_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_storage_profiles_tenant
    ON storage_profiles (tenant_id, enabled);

CREATE UNIQUE INDEX IF NOT EXISTS idx_storage_profiles_global_default
    ON storage_profiles (is_default_upload)
    WHERE is_default_upload = TRUE AND tenant_id IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_storage_profiles_tenant_default
    ON storage_profiles (tenant_id)
    WHERE is_default_upload = TRUE AND tenant_id IS NOT NULL;
