-- Additive parity migration fixing 0020_tenant_usage_counters (SQLite):
-- 1) Add DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) on updated_at matching Postgres 0013.
-- 2) Recompute initial rows ordering upload_sessions by created_at DESC LIMIT 1 matching Postgres 0013.

CREATE TABLE IF NOT EXISTS tenant_usage_counters_v2 (
    tenant_id TEXT PRIMARY KEY,
    used_storage_bytes INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

INSERT OR REPLACE INTO tenant_usage_counters_v2 (tenant_id, used_storage_bytes, updated_at)
SELECT
    scoped_tenant,
    COALESCE(SUM(video_bytes), 0),
    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
FROM (
    SELECT
        COALESCE(NULLIF(TRIM(v.tenant_id), ''), '*') AS scoped_tenant,
        (
            COALESCE(
                (SELECT CASE WHEN COALESCE(u.total_bytes, 0) > COALESCE(u.received_bytes, 0)
                             THEN COALESCE(u.total_bytes, 0)
                             ELSE COALESCE(u.received_bytes, 0)
                        END
                 FROM upload_sessions u
                 WHERE u.video_id = v.id
                 ORDER BY u.created_at DESC
                 LIMIT 1),
                0
            )
            + COALESCE(
                (SELECT SUM(COALESCE(r.size_bytes, 0))
                 FROM renditions r
                 WHERE r.video_id = v.id),
                0
            )
        ) AS video_bytes
    FROM videos v
    WHERE v.status NOT IN ('deleting', 'deleted')
)
GROUP BY scoped_tenant;

DROP TABLE tenant_usage_counters;
ALTER TABLE tenant_usage_counters_v2 RENAME TO tenant_usage_counters;
