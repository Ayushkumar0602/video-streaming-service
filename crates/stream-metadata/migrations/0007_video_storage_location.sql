-- Store per-video storage location so EC2 local uploads and external Cloudflare R2 uploads coexist.

ALTER TABLE videos ADD COLUMN storage_location TEXT NOT NULL DEFAULT 'local';
