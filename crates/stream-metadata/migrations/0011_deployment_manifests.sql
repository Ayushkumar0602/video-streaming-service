-- Declarative deployment manifest revisions (Phase 3).

CREATE TABLE IF NOT EXISTS deployment_manifests (
    version INTEGER PRIMARY KEY AUTOINCREMENT,
    checksum_sha256 TEXT NOT NULL,
    manifest_yaml TEXT NOT NULL,
    applied_by TEXT,
    applied_at TEXT NOT NULL,
    status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_deployment_manifests_status
    ON deployment_manifests (status, version DESC);
