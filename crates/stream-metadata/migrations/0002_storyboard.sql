-- Additive migration adding optional WebVTT storyboard key to videos.

ALTER TABLE videos ADD COLUMN storyboard_key TEXT;
