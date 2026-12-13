//! AES-128 key derivation helpers and cooperative per-video cancellation registry.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroize;

use crate::{
    AppConfig, CoreError, CoreResult, EncryptionKeyProvider, MediaEncryptionKey,
    MIN_HMAC_SECRET_BYTES,
};

type HmacSha256 = Hmac<Sha256>;

/// Thread-safe registry mapping active `video_id`s to their cooperative [`CancellationToken`]s.
///
/// Shared between HTTP deletion handlers (`DELETE /v1/videos/{id}`) and worker pipeline
/// orchestrators so deleting an in-flight video cancels running subprocesses and blocks late commits.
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

/// Returns `true` when `mode` enables HLS AES-128 encryption (`"aes-128"` or `"aes128"`).
pub fn is_aes128_encryption_mode(mode: &str) -> bool {
    matches!(
        mode.trim().to_ascii_lowercase().as_str(),
        "aes-128" | "aes128"
    )
}

/// Resolves the deterministic AES-128 content key derivation secret shared by `stream-worker` and `stream-api`.
///
/// Checks `master_key_override` (if provided) or `STREAM_MASTER_KEY` first, then explicit
/// `[auth].jwt_hs256_secret`. Never falls back to `[security].admin_bootstrap_token`, which can
/// be generated ephemerally per process and diverge between API and worker pods.
pub fn resolve_aes128_derivation_secret(
    cfg: &AppConfig,
    master_key_override: Option<&str>,
) -> Option<String> {
    let env_master;
    let master = match master_key_override {
        Some(val) => Some(val),
        None => {
            env_master = std::env::var("STREAM_MASTER_KEY").ok();
            env_master.as_deref()
        }
    };
    if let Some(trimmed) = master
        .map(str::trim)
        .filter(|s| s.len() >= MIN_HMAC_SECRET_BYTES)
    {
        return Some(trimmed.to_string());
    }
    cfg.auth
        .jwt_hs256_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| s.len() >= MIN_HMAC_SECRET_BYTES)
        .map(ToOwned::to_owned)
}

/// Deterministic HMAC-SHA256 [`EncryptionKeyProvider`] issuing 128-bit HLS AES-128 keys
/// derived from the cluster master secret so `stream-worker` and `stream-api` agree without
/// storing plaintext keys in the database or CDN manifests.
#[derive(Clone)]
pub struct StaticAes128KeyProvider {
    master_secret: Vec<u8>,
}

impl Drop for StaticAes128KeyProvider {
    fn drop(&mut self) {
        self.master_secret.zeroize();
    }
}

impl fmt::Debug for StaticAes128KeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticAes128KeyProvider")
            .field("master_secret", &"[redacted]")
            .finish()
    }
}

/// Decodes a canonical 32-byte AES-256 master key encoded as 64 hex chars or 32-byte base64.
pub fn decode_master_key_32(encoded: &str) -> CoreResult<[u8; 32]> {
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;

    let trimmed = encoded.trim();
    let mut bytes = if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        hex::decode(trimmed)
            .map_err(|err| CoreError::Validation(format!("invalid hex master key: {err}")))?
    } else {
        BASE64_STANDARD.decode(trimmed).map_err(|err| {
            CoreError::Validation(format!(
                "master key must be 64-char hex or base64-encoded 32 bytes: {err}"
            ))
        })?
    };
    if bytes.len() != 32 {
        bytes.zeroize();
        return Err(CoreError::Validation(format!(
            "master key must decode to exactly 32 bytes (got {})",
            bytes.len()
        )));
    }
    let mut raw = [0u8; 32];
    raw.copy_from_slice(&bytes);
    bytes.zeroize();
    Ok(raw)
}

impl StaticAes128KeyProvider {
    /// Creates an AES-128 key provider from either a canonical 64-hex / 32-byte base64 master key
    /// or a >=32-byte shared secret string.
    pub fn from_encoded_or_secret(secret: &str) -> CoreResult<Self> {
        let trimmed = secret.trim();
        if let Ok(decoded) = decode_master_key_32(trimmed) {
            return Self::new(decoded);
        }
        Self::new(trimmed.as_bytes())
    }

    pub fn new(master_secret: impl AsRef<[u8]>) -> CoreResult<Self> {
        let bytes = master_secret.as_ref();
        if let Ok(as_str) = std::str::from_utf8(bytes) {
            let trimmed = as_str.trim();
            if let Ok(decoded) = decode_master_key_32(trimmed) {
                return Ok(Self {
                    master_secret: decoded.to_vec(),
                });
            }
        }
        if bytes.len() < MIN_HMAC_SECRET_BYTES {
            return Err(CoreError::Validation(format!(
                "AES-128 master key derivation secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            )));
        }
        Ok(Self {
            master_secret: bytes.to_vec(),
        })
    }

    /// Derives the raw 16-byte AES-128 content key for `video_id` (`GET /streams/{id}/encryption.key`).
    pub fn derive_raw_key(&self, video_id: &str) -> [u8; 16] {
        let mut mac =
            HmacSha256::new_from_slice(&self.master_secret).expect("HMAC accepts keys of any size");
        mac.update(format!("stream-aes128-key:{video_id}").as_bytes());
        let digest = mac.finalize().into_bytes();
        let mut out = [0u8; 16];
        out.copy_from_slice(&digest[..16]);
        out
    }

    /// Derives the deterministic 16-byte IV for `video_id`.
    pub fn derive_iv(&self, video_id: &str) -> [u8; 16] {
        let mut mac =
            HmacSha256::new_from_slice(&self.master_secret).expect("HMAC accepts keys of any size");
        mac.update(format!("stream-aes128-iv:{video_id}").as_bytes());
        let digest = mac.finalize().into_bytes();
        let mut out = [0u8; 16];
        out.copy_from_slice(&digest[..16]);
        out
    }
}

#[async_trait]
impl EncryptionKeyProvider for StaticAes128KeyProvider {
    async fn issue_key(
        &self,
        video_id: &str,
        mode: &str,
    ) -> CoreResult<Option<MediaEncryptionKey>> {
        if !is_aes128_encryption_mode(mode) {
            return Ok(None);
        }
        let raw_key = self.derive_raw_key(video_id);
        let iv = self.derive_iv(video_id);
        Ok(Some(MediaEncryptionKey {
            scheme: "aes-128".to_string(),
            key_id: format!("k-{video_id}"),
            key_hex: hex::encode(raw_key),
            iv_hex: Some(hex::encode(iv)),
            key_uri: format!("/streams/{video_id}/encryption.key"),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn aes128_key_provider_derives_consistent_16_byte_keys_and_skips_none() {
        let provider = StaticAes128KeyProvider::new(b"0123456789abcdef0123456789abcdef").unwrap();
        assert!(provider.issue_key("vid_1", "none").await.unwrap().is_none());

        let k1 = provider
            .issue_key("vid_1", "aes-128")
            .await
            .unwrap()
            .unwrap();
        let k2 = provider
            .issue_key("vid_1", "aes-128")
            .await
            .unwrap()
            .unwrap();
        let k3 = provider
            .issue_key("vid_2", "aes-128")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(k1.key_hex, k2.key_hex);
        assert_eq!(k1.key_hex, "b4260d4782c36ff46ebda454f8db16cb");
        assert_eq!(
            k1.iv_hex.as_deref(),
            Some("48ae8284626ed00ab3e973a5373f0b76")
        );
        assert_ne!(k1.key_hex, k3.key_hex);
        assert_eq!(k1.key_hex.len(), 32);
        assert_eq!(k1.key_uri, "/streams/vid_1/encryption.key");
        assert!(!format!("{k1:?}").contains(&k1.key_hex));

        // Manifest schema uses "aes128"; both spellings must derive the identical key.
        let k_manifest = provider
            .issue_key("vid_1", "aes128")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(k_manifest.key_hex, k1.key_hex);
        assert_eq!(k_manifest.iv_hex, k1.iv_hex);
        assert_eq!(k_manifest.scheme, "aes-128");
    }

    #[test]
    fn resolve_aes128_secret_prefers_master_key_then_jwt_and_never_uses_bootstrap_token() {
        let mut cfg = AppConfig::default();
        cfg.security.admin_bootstrap_token =
            Some("bootstrap-token-must-never-be-used-for-aes128".into());
        assert_eq!(resolve_aes128_derivation_secret(&cfg, Some("")), None);

        cfg.auth.jwt_hs256_secret = Some("shared-jwt-secret-at-least-32-bytes!".into());
        assert_eq!(
            resolve_aes128_derivation_secret(&cfg, Some("")).as_deref(),
            Some("shared-jwt-secret-at-least-32-bytes!")
        );

        assert_eq!(
            resolve_aes128_derivation_secret(&cfg, Some("explicit-master-key-at-least-32-bytes!"))
                .as_deref(),
            Some("explicit-master-key-at-least-32-bytes!")
        );
    }

    #[test]
    fn is_aes128_encryption_mode_handles_case_and_whitespace() {
        assert!(is_aes128_encryption_mode("aes-128"));
        assert!(is_aes128_encryption_mode("aes128"));
        assert!(is_aes128_encryption_mode("  AES-128 "));
        assert!(!is_aes128_encryption_mode("none"));
        assert!(!is_aes128_encryption_mode(""));
    }

    #[test]
    fn cancellation_registry_ignores_stale_token_removal() {
        let reg = CancellationRegistry::new();
        let t1 = reg.register("vid_1");
        let t2 = reg.register("vid_1");

        reg.remove("vid_1", &t1);
        assert!(reg.is_registered("vid_1"));

        reg.cancel("vid_1");
        assert!(!t1.is_cancelled());
        assert!(t2.is_cancelled());
        assert!(!reg.is_registered("vid_1"));

        reg.cancel("nonexistent");
    }

    #[test]
    fn decode_master_key_32_matches_hex_and_base64_for_aes128_provider() {
        use base64::Engine as _;
        let raw = [0x42u8; 32];
        let hex_key = hex::encode(raw);
        let b64_key = base64::engine::general_purpose::STANDARD.encode(raw);
        assert_eq!(decode_master_key_32(&hex_key).unwrap(), raw);
        assert_eq!(decode_master_key_32(&b64_key).unwrap(), raw);

        let p_hex = StaticAes128KeyProvider::from_encoded_or_secret(&hex_key).unwrap();
        let p_b64 = StaticAes128KeyProvider::from_encoded_or_secret(&b64_key).unwrap();
        assert_eq!(p_hex.derive_raw_key("vid-1"), p_b64.derive_raw_key("vid-1"));
    }
}
