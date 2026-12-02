-- Production hardening controls: per-video encryption mode and full runtime policy persistence.

ALTER TABLE videos ADD COLUMN encryption_mode TEXT;
ALTER TABLE runtime_policies ADD COLUMN extras_json TEXT NOT NULL DEFAULT '{}';
