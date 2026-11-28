//! Bounded in-memory LRU cache for rendered VOD manifests and storyboard WebVTT cues.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

use stream_core::{CachedManifest, ManifestCache, ManifestCacheKey};

/// Default maximum number of manifest entries retained by [`BoundedManifestCache`].
pub const DEFAULT_MAX_MANIFEST_ENTRIES: usize = 2048;

/// Default maximum total payload bytes (`32 MiB`) retained by [`BoundedManifestCache`].
pub const DEFAULT_MAX_MANIFEST_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
struct CacheEntry {
    value: CachedManifest,
    seq: u64,
    bytes: usize,
}

#[derive(Debug, Default)]
struct CacheInner {
    entries: HashMap<ManifestCacheKey, CacheEntry>,
    order: BTreeMap<u64, ManifestCacheKey>,
    video_index: HashMap<String, HashSet<ManifestCacheKey>>,
    total_bytes: usize,
    next_seq: u64,
}

/// Thread-safe bounded LRU cache implementing [`ManifestCache`].
///
/// Enforces both an entry count limit (`max_entries`) and a total body byte limit (`max_bytes`).
#[derive(Debug)]
pub struct BoundedManifestCache {
    max_entries: usize,
    max_bytes: usize,
    inner: Mutex<CacheInner>,
}

impl Default for BoundedManifestCache {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_MANIFEST_ENTRIES, DEFAULT_MAX_MANIFEST_BYTES)
    }
}

impl BoundedManifestCache {
    /// Creates a new [`BoundedManifestCache`] bounded by `max_entries` and `max_bytes`.
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            max_entries,
            max_bytes,
            inner: Mutex::new(CacheInner::default()),
        }
    }

    /// Returns the number of cached manifest entries currently stored.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    /// Returns `true` if no manifest entries are currently cached.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the total cached manifest body bytes currently stored.
    pub fn total_bytes(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .total_bytes
    }
}

impl CacheInner {
    fn next_sequence(&mut self) -> u64 {
        self.next_seq = self.next_seq.wrapping_add(1);
        self.next_seq
    }

    fn remove_key(&mut self, key: &ManifestCacheKey) -> Option<CacheEntry> {
        let removed = self.entries.remove(key)?;
        self.order.remove(&removed.seq);
        self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);

        if let Some(keys) = self.video_index.get_mut(&key.video_id) {
            keys.remove(key);
            if keys.is_empty() {
                self.video_index.remove(&key.video_id);
            }
        }
        Some(removed)
    }

    fn evict_oldest(&mut self) {
        if let Some((_seq, oldest_key)) = self.order.pop_first() {
            if let Some(removed) = self.entries.remove(&oldest_key) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
                if let Some(keys) = self.video_index.get_mut(&oldest_key.video_id) {
                    keys.remove(&oldest_key);
                    if keys.is_empty() {
                        self.video_index.remove(&oldest_key.video_id);
                    }
                }
            }
        }
    }
}

impl ManifestCache for BoundedManifestCache {
    fn get(&self, key: &ManifestCacheKey) -> Option<CachedManifest> {
        if self.max_entries == 0 || self.max_bytes == 0 {
            return None;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let old_seq = inner.entries.get(key)?.seq;
        inner.order.remove(&old_seq);
        let new_seq = inner.next_sequence();
        inner.order.insert(new_seq, key.clone());
        let entry = inner.entries.get_mut(key)?;
        entry.seq = new_seq;
        Some(entry.value.clone())
    }

    fn put(&self, key: ManifestCacheKey, value: CachedManifest) {
        if self.max_entries == 0 || self.max_bytes == 0 {
            return;
        }

        let bytes = value.body.len();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        // Never store an item larger than the entire byte budget; remove any stale prior entry.
        if bytes > self.max_bytes {
            inner.remove_key(&key);
            return;
        }

        let new_seq = inner.next_sequence();
        if let Some(existing) = inner.entries.get_mut(&key) {
            let old_seq = existing.seq;
            let old_bytes = existing.bytes;
            existing.value = value;
            existing.seq = new_seq;
            existing.bytes = bytes;

            inner.order.remove(&old_seq);
            inner.order.insert(new_seq, key);
            inner.total_bytes = inner.total_bytes.saturating_sub(old_bytes) + bytes;
        } else {
            inner
                .video_index
                .entry(key.video_id.clone())
                .or_default()
                .insert(key.clone());
            inner.order.insert(new_seq, key.clone());
            inner.entries.insert(
                key,
                CacheEntry {
                    value,
                    seq: new_seq,
                    bytes,
                },
            );
            inner.total_bytes += bytes;
        }

        while inner.entries.len() > self.max_entries || inner.total_bytes > self.max_bytes {
            inner.evict_oldest();
        }
    }

    fn invalidate_video(&self, video_id: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(keys) = inner.video_index.remove(video_id) else {
            return;
        };
        for key in keys {
            if let Some(removed) = inner.entries.remove(&key) {
                inner.order.remove(&removed.seq);
                inner.total_bytes = inner.total_bytes.saturating_sub(removed.bytes);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use stream_core::ManifestMode;

    use super::*;

    fn make_key(video_id: &str, artifact_path: &str, variant_key: &str) -> ManifestCacheKey {
        ManifestCacheKey {
            video_id: video_id.to_string(),
            artifact_path: artifact_path.to_string(),
            variant_key: variant_key.to_string(),
        }
    }

    fn make_val(body: &str) -> CachedManifest {
        CachedManifest {
            body: Arc::from(body),
            etag: format!("\"{}\"", body.len()),
            content_type: "application/vnd.apple.mpegurl",
            manifest_mode: ManifestMode::Vod,
        }
    }

    #[test]
    fn zero_limits_are_noops_and_oversized_entries_are_skipped() {
        let zero_entries = BoundedManifestCache::new(0, 1024);
        let k1 = make_key("v1", "master.m3u8", "");
        zero_entries.put(k1.clone(), make_val("abc"));
        assert!(zero_entries.get(&k1).is_none());
        assert_eq!(zero_entries.len(), 0);
        assert_eq!(zero_entries.total_bytes(), 0);

        let zero_bytes = BoundedManifestCache::new(10, 0);
        zero_bytes.put(k1.clone(), make_val("abc"));
        assert!(zero_bytes.get(&k1).is_none());

        let small_cap = BoundedManifestCache::new(10, 5);
        small_cap.put(k1.clone(), make_val("12345"));
        assert_eq!(small_cap.total_bytes(), 5);
        // Oversized replacement evicts stale prior value and does not store oversized one.
        small_cap.put(k1.clone(), make_val("123456"));
        assert!(small_cap.get(&k1).is_none());
        assert_eq!(small_cap.len(), 0);
        assert_eq!(small_cap.total_bytes(), 0);
    }

    #[test]
    fn lru_eviction_touches_on_get_and_evicts_least_recently_used() {
        let cache = BoundedManifestCache::new(2, 1024);
        let k1 = make_key("v1", "master.m3u8", "");
        let k2 = make_key("v2", "master.m3u8", "");
        let k3 = make_key("v3", "master.m3u8", "");

        cache.put(k1.clone(), make_val("aaaa"));
        cache.put(k2.clone(), make_val("bbbb"));

        // Touch k1 so k2 becomes the least recently used entry.
        assert_eq!(cache.get(&k1).unwrap().body.as_ref(), "aaaa");

        cache.put(k3.clone(), make_val("cccc"));
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&k1).is_some());
        assert!(cache.get(&k2).is_none());
        assert!(cache.get(&k3).is_some());
        assert_eq!(cache.total_bytes(), 8);
    }

    #[test]
    fn byte_cap_evicts_oldest_entries_until_within_budget() {
        let cache = BoundedManifestCache::new(100, 10);
        let k1 = make_key("v1", "master.m3u8", "");
        let k2 = make_key("v2", "master.m3u8", "");
        let k3 = make_key("v3", "master.m3u8", "");

        cache.put(k1.clone(), make_val("1234")); // 4 bytes
        cache.put(k2.clone(), make_val("5678")); // 8 bytes total
        assert_eq!(cache.total_bytes(), 8);

        // Inserting 5 bytes brings total to 13 > 10, evicting k1 (leaving 9 bytes).
        cache.put(k3.clone(), make_val("99999"));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.total_bytes(), 9);
        assert!(cache.get(&k1).is_none());
        assert!(cache.get(&k2).is_some());
        assert!(cache.get(&k3).is_some());
    }

    #[test]
    fn duplicate_key_replacement_updates_total_bytes_accurately() {
        let cache = BoundedManifestCache::new(10, 12);
        let k1 = make_key("v1", "master.m3u8", "");
        let k2 = make_key("v2", "master.m3u8", "");

        cache.put(k1.clone(), make_val("123456")); // 6
        cache.put(k2.clone(), make_val("abcdef")); // 12
        assert_eq!(cache.total_bytes(), 12);

        // Replace k1 with smaller payload -> total_bytes drops to 8
        cache.put(k1.clone(), make_val("xy"));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.total_bytes(), 8);
        assert_eq!(cache.get(&k1).unwrap().body.as_ref(), "xy");

        // Replace k1 with larger payload (9 bytes) -> 9 + 6 = 15 > 12, so k2 is evicted.
        cache.put(k1.clone(), make_val("123456789"));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.total_bytes(), 9);
        assert!(cache.get(&k2).is_none());
        assert_eq!(cache.get(&k1).unwrap().body.as_ref(), "123456789");
    }

    #[test]
    fn invalidate_video_evicts_all_variants_and_artifacts_for_that_video() {
        let cache = BoundedManifestCache::new(16, 1024);
        let v1_master = make_key("v1", "master.m3u8", "");
        let v1_filtered = make_key("v1", "master.m3u8", "360p,720p");
        let v1_vtt = make_key("v1", "storyboard.vtt", "");
        let v2_master = make_key("v2", "master.m3u8", "");

        cache.put(v1_master.clone(), make_val("12345"));
        cache.put(v1_filtered.clone(), make_val("67890"));
        cache.put(v1_vtt.clone(), make_val("WEBVTT"));
        cache.put(v2_master.clone(), make_val("other"));
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.total_bytes(), 5 + 5 + 6 + 5);

        cache.invalidate_video("v1");
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.total_bytes(), 5);
        assert!(cache.get(&v1_master).is_none());
        assert!(cache.get(&v1_filtered).is_none());
        assert!(cache.get(&v1_vtt).is_none());
        assert!(cache.get(&v2_master).is_some());

        // Idempotent on unknown video ID
        cache.invalidate_video("does-not-exist");
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.total_bytes(), 5);
    }
}
