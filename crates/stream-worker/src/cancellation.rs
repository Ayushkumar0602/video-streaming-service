//! Cooperative per-video cancellation registry for active transcode/package jobs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio_util::sync::CancellationToken;

/// Thread-safe registry mapping active `video_id`s to their cooperative [`CancellationToken`]s.
///
/// Shared between HTTP deletion handlers (`DELETE /v1/videos/{id}`) and [`crate::PipelineOrchestrator`]
/// so deleting an in-flight video cancels running subprocesses and blocks late commits.
#[derive(Debug, Default, Clone)]
pub struct CancellationRegistry {
    tokens: Arc<Mutex<HashMap<String, Vec<CancellationToken>>>>,
}

impl CancellationRegistry {
    /// Creates an empty [`CancellationRegistry`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers and returns a fresh [`CancellationToken`] for `video_id`.
    pub fn register(&self, video_id: &str) -> CancellationToken {
        let token = CancellationToken::new();
        let mut guard = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(video_id.to_string())
            .or_default()
            .push(token.clone());
        token
    }

    /// Cancels and removes all active tokens associated with `video_id`.
    pub fn cancel(&self, video_id: &str) {
        let tokens = {
            let mut guard = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(video_id)
        };
        if let Some(tokens) = tokens {
            for token in tokens {
                token.cancel();
            }
        }
    }

    /// Removes only the matching `token` for `video_id` so stale tasks never remove newer tokens.
    pub fn remove(&self, video_id: &str, token: &CancellationToken) {
        let mut guard = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(list) = guard.get_mut(video_id) {
            list.retain(|existing| existing != token);
            if list.is_empty() {
                guard.remove(video_id);
            }
        }
    }

    /// Returns `true` if `video_id` currently has at least one active token registered.
    pub fn is_registered(&self, video_id: &str) -> bool {
        let guard = self.tokens.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(video_id).is_some_and(|list| !list.is_empty())
    }
}
