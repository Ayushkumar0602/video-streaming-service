-- Production hardening controls: per-video encryption mode and full runtime policy persistence.

ALTER TABLE videos ADD COLUMN IF NOT EXISTS encryption_mode TEXT;
ALTER TABLE runtime_policies ADD COLUMN IF NOT EXISTS extras_json TEXT NOT NULL DEFAULT '{}';
