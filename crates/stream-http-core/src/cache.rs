//! Bounded in-memory LRU caches for rendered VOD manifests, storyboard WebVTT cues, and
//! ready-video status summaries.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use stream_core::{
    CachedManifest, CoreError, ManifestCache, ManifestCacheKey, ReadyStatusCache, ReadyVideoSummary,
};

/// Default maximum number of manifest entries retained by [`BoundedManifestCache`].
pub const DEFAULT_MAX_MANIFEST_ENTRIES: usize = 2048;

/// Default maximum total payload bytes (`32 MiB`) retained by [`BoundedManifestCache`].
pub const DEFAULT_MAX_MANIFEST_BYTES: usize = 32 * 1024 * 1024;

/// Default maximum number of ready-video status entries retained by [`BoundedReadyStatusCache`].
pub const DEFAULT_MAX_READY_ENTRIES: usize = 10_000;

/// Default TTL (`300s`) for ready-video status cache entries.
pub const DEFAULT_READY_TTL: Duration = Duration::from_secs(300);

const DEFAULT_MAX_TOMBSTONES: usize = 16_384;

#[derive(Debug)]
struct LruIndex<K> {
    order: BTreeMap<u64, K>,
    next_seq: u64,
}

impl<K> Default for LruIndex<K> {
    fn default() -> Self {
        Self {
            order: BTreeMap::new(),
            next_seq: 0,
        }
    }
}

impl<K> LruIndex<K> {
    fn next_sequence(&mut self) -> u64 {
        self.next_seq = self.next_seq.wrapping_add(1);
        self.next_seq
    }

    fn push(&mut self, key: K) -> u64 {
        let seq = self.next_sequence();
        self.order.insert(seq, key);
        seq
    }

    fn touch(&mut self, old_seq: u64, key: K) -> u64 {
        self.order.remove(&old_seq);
        self.push(key)
    }

    fn remove(&mut self, seq: u64) {
        self.order.remove(&seq);
    }

    fn pop_oldest(&mut self) -> Option<K> {
        self.order.pop_first().map(|(_, key)| key)
    }
}

#[derive(Debug)]
struct TombstoneEntry {
    generation: u64,
    seq: u64,
}

/// Bounded per-video invalidation epoch tracker with a monotonic floor so evicted tombstones
/// can never cause stale concurrent readers to resurrect a deleted video.
#[derive(Debug)]
struct InvalidationEpochs {
    max_entries: usize,
    floor: u64,
    next_gen: u64,
    entries: HashMap<Arc<str>, TombstoneEntry>,
    lru: LruIndex<Arc<str>>,
}

impl Default for InvalidationEpochs {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_MAX_TOMBSTONES,
            floor: 0,
            next_gen: 0,
            entries: HashMap::new(),
            lru: LruIndex::default(),
        }
    }
}

impl InvalidationEpochs {
    fn current(&self, video_id: &str) -> u64 {
        self.entries
            .get(video_id)
            .map_or(self.floor, |entry| entry.generation)
    }

    fn bump(&mut self, video_id: &str) -> u64 {
        self.next_gen = self.next_gen.saturating_add(1);
        let generation = self.next_gen;

        if self.max_entries == 0 {
            self.floor = generation;
            return generation;
        }

        if let Some((existing_key, old_seq)) = self
            .entries
            .get_key_value(video_id)
            .map(|(k, e)| (Arc::clone(k), e.seq))
        {
            let new_seq = self.lru.touch(old_seq, existing_key);
            if let Some(entry) = self.entries.get_mut(video_id) {
                entry.generation = generation;
                entry.seq = new_seq;
            }
        } else {
            let key: Arc<str> = Arc::from(video_id);
            let seq = self.lru.push(Arc::clone(&key));
            self.entries.insert(key, TombstoneEntry { generation, seq });
        }

        while self.entries.len() > self.max_entries {
            if let Some(oldest_key) = self.lru.pop_oldest() {
                if let Some(evicted) = self.entries.remove(&oldest_key) {
                    self.floor = self.floor.max(evicted.generation);
                }
            } else {
                break;
            }
        }

        generation
    }

    fn bump_all(&mut self) -> u64 {
        self.next_gen = self.next_gen.saturating_add(1);
        self.floor = self.next_gen;
        self.entries.clear();
        self.lru = LruIndex::default();
        self.floor
    }
}

#[derive(Debug)]
struct CacheEntry {
    value: CachedManifest,
    seq: u64,
    bytes: usize,
}

#[derive(Debug, Default)]
struct CacheInner {
    entries: HashMap<Arc<ManifestCacheKey>, CacheEntry>,
    lru: LruIndex<Arc<ManifestCacheKey>>,
    video_index: HashMap<Arc<str>, HashSet<Arc<ManifestCacheKey>>>,
    epochs: InvalidationEpochs,
    total_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SingleflightErrorKind {
    Validation,
    NotFound,
    Unauthorized,
    Forbidden,
    Conflict,
    Storage,
    External,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestSingleflightError {
    pub kind: SingleflightErrorKind,
    pub message: String,
}

impl ManifestSingleflightError {
    pub fn from_core_error(err: &CoreError) -> Self {
        let (kind, message) = match err {
            CoreError::Validation(msg) => (SingleflightErrorKind::Validation, msg.clone()),
            CoreError::NotFound(msg) => (SingleflightErrorKind::NotFound, msg.clone()),
            CoreError::Unauthorized(msg) => (SingleflightErrorKind::Unauthorized, msg.clone()),
            CoreError::Forbidden(msg) => (SingleflightErrorKind::Forbidden, msg.clone()),
            CoreError::Conflict(msg) => (SingleflightErrorKind::Conflict, msg.clone()),
            CoreError::Storage(msg) => (SingleflightErrorKind::Storage, msg.clone()),
            other => (SingleflightErrorKind::External, other.to_string()),
        };
        Self { kind, message }
    }

    pub fn into_core_error(self) -> CoreError {
        match self.kind {
            SingleflightErrorKind::Validation => CoreError::Validation(self.message),
            SingleflightErrorKind::NotFound => CoreError::NotFound(self.message),
            SingleflightErrorKind::Unauthorized => CoreError::Unauthorized(self.message),
            SingleflightErrorKind::Forbidden => CoreError::Forbidden(self.message),
            SingleflightErrorKind::Conflict => CoreError::Conflict(self.message),
            SingleflightErrorKind::Storage => CoreError::Storage(self.message),
            SingleflightErrorKind::External => CoreError::External(self.message),
        }
    }
}

type SingleflightResult = Result<CachedManifest, ManifestSingleflightError>;
type SingleflightMap =
    HashMap<ManifestCacheKey, tokio::sync::watch::Sender<Option<SingleflightResult>>>;

/// Coordinated singleflight slot for cold-cache manifest renders.
pub enum ManifestInflightSlot {
    Leader(ManifestInflightGuard),
    Follower(tokio::sync::watch::Receiver<Option<SingleflightResult>>),
}

/// RAII singleflight guard notifying waiting followers even if the leader aborts or drops.
pub struct ManifestInflightGuard {
    key: ManifestCacheKey,
    map: Arc<Mutex<SingleflightMap>>,
    tx: Option<tokio::sync::watch::Sender<Option<SingleflightResult>>>,
}

impl ManifestInflightGuard {
    fn remove_if_same_channel(&self, tx: &tokio::sync::watch::Sender<Option<SingleflightResult>>) {
        let mut guard = self.map.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(&self.key)
            .is_some_and(|existing| existing.same_channel(tx))
        {
            guard.remove(&self.key);
        }
    }

    pub fn finish(mut self, result: SingleflightResult) {
        if let Some(tx) = self.tx.take() {
            self.remove_if_same_channel(&tx);
            let _ = tx.send(Some(result));
        }
    }
}

impl Drop for ManifestInflightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.remove_if_same_channel(&tx);
            let _ = tx.send(Some(Err(ManifestSingleflightError {
                kind: SingleflightErrorKind::External,
                message: "manifest leader aborted".to_string(),
            })));
        }
    }
}

/// Thread-safe bounded LRU cache implementing [`ManifestCache`].
///
/// Enforces both an entry count limit (`max_entries`) and a total body byte limit (`max_bytes`).
#[derive(Debug)]
pub struct BoundedManifestCache {
    max_entries: usize,
    max_bytes: usize,
    inner: Mutex<CacheInner>,
    inflight: Arc<Mutex<SingleflightMap>>,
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
            inflight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Acquires the leader role for `key` or subscribes as a follower when an identical fetch is in progress.
    pub fn try_begin_or_subscribe(&self, key: &ManifestCacheKey) -> ManifestInflightSlot {
        let mut guard = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing_tx) = guard.get(key) {
            return ManifestInflightSlot::Follower(existing_tx.subscribe());
        }
        let (tx, _rx) = tokio::sync::watch::channel(None);
        guard.insert(key.clone(), tx.clone());
        ManifestInflightSlot::Leader(ManifestInflightGuard {
            key: key.clone(),
            map: Arc::clone(&self.inflight),
            tx: Some(tx),
        })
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
    fn remove_key(&mut self, key: &ManifestCacheKey) -> Option<CacheEntry> {
        let removed = self.entries.remove(key)?;
        self.lru.remove(removed.seq);
        self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);

        if let Some(keys) = self.video_index.get_mut(key.video_id.as_str()) {
            keys.remove(key);
            if keys.is_empty() {
                self.video_index.remove(key.video_id.as_str());
            }
        }
        Some(removed)
    }

    fn evict_oldest(&mut self) -> bool {
        let Some(oldest_key) = self.lru.pop_oldest() else {
            return false;
        };
        if let Some(removed) = self.entries.remove(&oldest_key) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
            if let Some(keys) = self.video_index.get_mut(oldest_key.video_id.as_str()) {
                keys.remove(&oldest_key);
                if keys.is_empty() {
                    self.video_index.remove(oldest_key.video_id.as_str());
                }
            }
        }
        true
    }

    fn put_entry(
        &mut self,
        key: ManifestCacheKey,
        value: CachedManifest,
        max_entries: usize,
        max_bytes: usize,
    ) {
        let bytes = value.body.len();

        // Never store an item larger than the entire byte budget; remove any stale prior entry.
        if bytes > max_bytes {
            self.remove_key(&key);
            return;
        }

        if let Some((arc_key, old_seq, old_bytes)) = self
            .entries
            .get_key_value(&key)
            .map(|(k, e)| (Arc::clone(k), e.seq, e.bytes))
        {
            let new_seq = self.lru.touch(old_seq, Arc::clone(&arc_key));
            if let Some(existing) = self.entries.get_mut(&arc_key) {
                existing.value = value;
                existing.seq = new_seq;
                existing.bytes = bytes;
            }
            self.total_bytes = self.total_bytes.saturating_sub(old_bytes) + bytes;
        } else {
            let arc_key = Arc::new(key);
            let video_id: Arc<str> = Arc::from(arc_key.video_id.as_str());
            self.video_index
                .entry(video_id)
                .or_default()
                .insert(Arc::clone(&arc_key));
            let new_seq = self.lru.push(Arc::clone(&arc_key));
            self.entries.insert(
                arc_key,
                CacheEntry {
                    value,
                    seq: new_seq,
                    bytes,
                },
            );
            self.total_bytes += bytes;
        }

        while self.entries.len() > max_entries || self.total_bytes > max_bytes {
            if !self.evict_oldest() {
                break;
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
        let (arc_key, old_seq) = inner
            .entries
            .get_key_value(key)
            .map(|(k, entry)| (Arc::clone(k), entry.seq))?;
        let new_seq = inner.lru.touch(old_seq, Arc::clone(&arc_key));
        let entry = inner.entries.get_mut(&arc_key)?;
        entry.seq = new_seq;
        Some(entry.value.clone())
    }

    fn put(&self, key: ManifestCacheKey, value: CachedManifest) {
        if self.max_entries == 0 || self.max_bytes == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.put_entry(key, value, self.max_entries, self.max_bytes);
    }

    fn generation(&self, video_id: &str) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .epochs
            .current(video_id)
    }

    fn put_if_unchanged(
        &self,
        key: ManifestCacheKey,
        value: CachedManifest,
        expected_generation: u64,
    ) {
        if self.max_entries == 0 || self.max_bytes == 0 {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.epochs.current(&key.video_id) != expected_generation {
            return;
        }
        inner.put_entry(key, value, self.max_entries, self.max_bytes);
    }

    fn invalidate_video(&self, video_id: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.epochs.bump(video_id);
        let Some(keys) = inner.video_index.remove(video_id) else {
            return;
        };
        for key in keys {
            if let Some(removed) = inner.entries.remove(&key) {
                inner.lru.remove(removed.seq);
                inner.total_bytes = inner.total_bytes.saturating_sub(removed.bytes);
            }
        }
    }

    fn invalidate_all(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.epochs.bump_all();
        inner.entries.clear();
        inner.lru = LruIndex::default();
        inner.video_index.clear();
        inner.total_bytes = 0;
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

#[derive(Debug)]
struct ReadyCacheEntry {
    summary: Arc<ReadyVideoSummary>,
    seq: u64,
    inserted_at: Instant,
}

#[derive(Debug, Default)]
struct ReadyCacheInner {
    entries: HashMap<Arc<str>, ReadyCacheEntry>,
    lru: LruIndex<Arc<str>>,
    epochs: InvalidationEpochs,
}

impl ReadyCacheInner {
    fn put_entry(&mut self, video_id: &str, summary: Arc<ReadyVideoSummary>, max_entries: usize) {
        let now = Instant::now();
        if let Some((arc_key, old_seq)) = self
            .entries
            .get_key_value(video_id)
            .map(|(k, e)| (Arc::clone(k), e.seq))
        {
            let new_seq = self.lru.touch(old_seq, Arc::clone(&arc_key));
            if let Some(existing) = self.entries.get_mut(&arc_key) {
                existing.summary = summary;
                existing.seq = new_seq;
                existing.inserted_at = now;
            }
        } else {
            let arc_key: Arc<str> = Arc::from(video_id);
            let new_seq = self.lru.push(Arc::clone(&arc_key));
            self.entries.insert(
                arc_key,
                ReadyCacheEntry {
                    summary,
                    seq: new_seq,
                    inserted_at: now,
                },
            );
        }

        while self.entries.len() > max_entries {
            if let Some(oldest_id) = self.lru.pop_oldest() {
                self.entries.remove(&oldest_id);
            } else {
                break;
            }
        }
    }
}

/// Thread-safe bounded LRU + TTL cache implementing [`ReadyStatusCache`].
///
/// Stores lightweight [`ReadyVideoSummary`] records for `Ready` + `Vod` videos only.
#[derive(Debug)]
pub struct BoundedReadyStatusCache {
    max_entries: usize,
    ttl: Duration,
    inner: Mutex<ReadyCacheInner>,
}

impl Default for BoundedReadyStatusCache {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_READY_ENTRIES, DEFAULT_READY_TTL)
    }
}

impl BoundedReadyStatusCache {
    /// Creates a new [`BoundedReadyStatusCache`] bounded by `max_entries` and entry `ttl`.
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries,
            ttl,
            inner: Mutex::new(ReadyCacheInner::default()),
        }
    }

    /// Returns the number of cached ready-video entries currently stored (including unpruned expired entries).
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    /// Returns `true` if no entries are currently stored.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl ReadyStatusCache for BoundedReadyStatusCache {
    fn get(&self, video_id: &str) -> Option<Arc<ReadyVideoSummary>> {
        if self.max_entries == 0 || self.ttl.is_zero() {
            return None;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (arc_key, expired, old_seq) = {
            let (k, entry) = inner.entries.get_key_value(video_id)?;
            (
                Arc::clone(k),
                entry.inserted_at.elapsed() >= self.ttl,
                entry.seq,
            )
        };
        if expired {
            inner.entries.remove(&arc_key);
            inner.lru.remove(old_seq);
            return None;
        }
        let new_seq = inner.lru.touch(old_seq, Arc::clone(&arc_key));
        let entry = inner.entries.get_mut(&arc_key)?;
        entry.seq = new_seq;
        Some(Arc::clone(&entry.summary))
    }

    fn put(&self, video_id: &str, summary: Arc<ReadyVideoSummary>) {
        if self.max_entries == 0 || self.ttl.is_zero() {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.put_entry(video_id, summary, self.max_entries);
    }

    fn generation(&self, video_id: &str) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .epochs
            .current(video_id)
    }

    fn put_if_unchanged(
        &self,
        video_id: &str,
        summary: Arc<ReadyVideoSummary>,
        expected_generation: u64,
    ) {
        if self.max_entries == 0 || self.ttl.is_zero() {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.epochs.current(video_id) != expected_generation {
            return;
        }
        inner.put_entry(video_id, summary, self.max_entries);
    }

    fn invalidate(&self, video_id: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.epochs.bump(video_id);
        if let Some(removed) = inner.entries.remove(video_id) {
            inner.lru.remove(removed.seq);
        }
    }

    fn invalidate_all(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.epochs.bump_all();
        inner.entries.clear();
        inner.lru = LruIndex::default();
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

    #[test]
    fn manifest_cache_put_if_unchanged_rejects_stale_generation_after_invalidation() {
        let cache = BoundedManifestCache::new(16, 1024);
        let v1 = make_key("v1", "master.m3u8", "");
        let v2 = make_key("v2", "master.m3u8", "");

        let gen_v1 = cache.generation("v1");
        let gen_v2 = cache.generation("v2");
        cache.invalidate_video("v1");

        // Stale v1 write with pre-invalidation generation must be ignored.
        cache.put_if_unchanged(v1.clone(), make_val("stale"), gen_v1);
        assert!(cache.get(&v1).is_none());

        // Unrelated video v2 is unaffected by v1 invalidation.
        cache.put_if_unchanged(v2.clone(), make_val("fresh"), gen_v2);
        assert_eq!(cache.get(&v2).unwrap().body.as_ref(), "fresh");

        // New generation for v1 succeeds if re-created later.
        let new_gen_v1 = cache.generation("v1");
        assert_ne!(new_gen_v1, gen_v1);
        cache.put_if_unchanged(v1.clone(), make_val("recreated"), new_gen_v1);
        assert_eq!(cache.get(&v1).unwrap().body.as_ref(), "recreated");
    }

    fn make_summary(tenant: Option<&str>, has_dash: bool) -> Arc<ReadyVideoSummary> {
        Arc::new(ReadyVideoSummary {
            tenant_id: tenant.map(ToOwned::to_owned),
            manifest_mode: ManifestMode::Vod,
            has_dash,
            storage_location: "local".to_string(),
        })
    }

    #[test]
    fn ready_cache_zero_limits_and_zero_ttl_are_noops() {
        let zero_cap = BoundedReadyStatusCache::new(0, Duration::from_secs(60));
        zero_cap.put("v1", make_summary(None, true));
        assert!(zero_cap.get("v1").is_none());
        assert!(zero_cap.is_empty());

        let zero_ttl = BoundedReadyStatusCache::new(10, Duration::ZERO);
        zero_ttl.put("v1", make_summary(None, true));
        assert!(zero_ttl.get("v1").is_none());
        assert!(zero_ttl.is_empty());
    }

    #[test]
    fn ready_cache_lru_eviction_updates_order_on_get_and_supports_overwrite_and_invalidate() {
        let cache = BoundedReadyStatusCache::new(2, Duration::from_secs(60));
        cache.put("v1", make_summary(Some("t1"), false));
        cache.put("v2", make_summary(Some("t2"), true));
        assert_eq!(cache.len(), 2);

        // Touch v1 so v2 becomes least recently used.
        assert_eq!(cache.get("v1").unwrap().tenant_id.as_deref(), Some("t1"));

        // Overwrite v1 with updated summary; capacity stays 2.
        cache.put("v1", make_summary(Some("t1-updated"), true));
        assert_eq!(cache.len(), 2);
        assert_eq!(
            cache.get("v1").unwrap(),
            make_summary(Some("t1-updated"), true)
        );

        // Insert v3 -> evicts v2.
        cache.put("v3", make_summary(None, false));
        assert_eq!(cache.len(), 2);
        assert!(cache.get("v2").is_none());
        assert!(cache.get("v1").is_some());
        assert!(cache.get("v3").is_some());

        // Explicit invalidate removes entry and is idempotent on missing IDs.
        cache.invalidate("v1");
        assert!(cache.get("v1").is_none());
        assert_eq!(cache.len(), 1);
        cache.invalidate("does-not-exist");
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn ready_cache_actively_expires_entries_on_get_after_ttl() {
        let cache = BoundedReadyStatusCache::new(10, Duration::from_millis(30));
        cache.put("v-ttl", make_summary(Some("tenant"), true));
        assert!(cache.get("v-ttl").is_some());

        std::thread::sleep(Duration::from_millis(45));
        assert!(cache.get("v-ttl").is_none());
        assert!(cache.is_empty());
    }

    #[test]
    fn ready_cache_put_if_unchanged_rejects_stale_generation_and_bounds_tombstones() {
        let cache = BoundedReadyStatusCache::new(10, Duration::from_secs(60));
        let gen_v1 = cache.generation("v1");
        cache.invalidate("v1");
        cache.put_if_unchanged("v1", make_summary(None, true), gen_v1);
        assert!(cache.get("v1").is_none());

        // Even after tombstone eviction, monotonic floor blocks ancient pre-invalidation generations.
        for i in 0..(DEFAULT_MAX_TOMBSTONES + 32) {
            cache.invalidate(&format!("other-{i}"));
        }
        cache.put_if_unchanged("v1", make_summary(None, true), gen_v1);
        assert!(cache.get("v1").is_none());
    }

    #[test]
    fn ready_cache_handles_concurrent_multithreaded_operations_safely() {
        let cache = Arc::new(BoundedReadyStatusCache::new(16, Duration::from_secs(60)));
        let mut handles = Vec::new();

        for thread_idx in 0..8usize {
            let cache_clone = Arc::clone(&cache);
            handles.push(std::thread::spawn(move || {
                for iter in 0..200usize {
                    let id = format!("vid-{}", (thread_idx * 7 + iter) % 24);
                    let epoch = cache_clone.generation(&id);
                    let _ = cache_clone.get(&id);
                    if iter % 5 == 0 {
                        cache_clone.invalidate(&id);
                    } else if iter % 2 == 0 {
                        cache_clone.put_if_unchanged(&id, make_summary(None, true), epoch);
                    } else {
                        cache_clone.put(&id, make_summary(Some("t"), false));
                    }
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        assert!(cache.len() <= 16);
    }

    #[test]
    fn inflight_guard_finish_does_not_evict_concurrent_successor_leader() {
        let cache = BoundedManifestCache::default();
        let key = make_key("v_race", "master.m3u8", "");
        let ManifestInflightSlot::Leader(leader1) = cache.try_begin_or_subscribe(&key) else {
            panic!("expected first leader");
        };
        leader1.finish(Ok(make_val("first")));

        let ManifestInflightSlot::Leader(leader2) = cache.try_begin_or_subscribe(&key) else {
            panic!("expected second leader after first finished");
        };
        assert!(
            matches!(
                cache.try_begin_or_subscribe(&key),
                ManifestInflightSlot::Follower(_)
            ),
            "second leader must remain active in map"
        );
        leader2.finish(Ok(make_val("second")));
    }
}
