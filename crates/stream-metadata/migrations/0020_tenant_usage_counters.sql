-- Incremental tenant storage usage counters avoiding per-chunk 4-table scans (SQLite).

CREATE TABLE IF NOT EXISTS tenant_usage_counters (
    tenant_id TEXT PRIMARY KEY,
    used_storage_bytes INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

INSERT OR REPLACE INTO tenant_usage_counters (tenant_id, used_storage_bytes, updated_at)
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
