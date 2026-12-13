-- Incremental tenant storage usage counters avoiding per-chunk advisory locks and scans (PostgreSQL).

CREATE TABLE IF NOT EXISTS tenant_usage_counters (
    tenant_id TEXT PRIMARY KEY,
    used_storage_bytes BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO tenant_usage_counters (tenant_id, used_storage_bytes, updated_at)
SELECT
    scoped_tenant,
    COALESCE(SUM(video_bytes), 0)::BIGINT,
    NOW()
FROM (
    SELECT
        COALESCE(NULLIF(BTRIM(v.tenant_id), ''), '*') AS scoped_tenant,
        (
            COALESCE(
                (SELECT GREATEST(COALESCE(u.total_bytes, 0), COALESCE(u.received_bytes, 0))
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
) sub
GROUP BY scoped_tenant
ON CONFLICT (tenant_id) DO UPDATE SET
    used_storage_bytes = EXCLUDED.used_storage_bytes,
    updated_at = EXCLUDED.updated_at;
