//! Embedded compute executor, adapter re-exports, and AES-128 key provisioning.

use std::fmt;

use async_trait::async_trait;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use stream_core::{
    AppConfig, ComputeDispatchReceipt, ComputeDispatchRequest, ComputeExecutor, CoreError,
    CoreResult, EncryptionKeyProvider, MediaEncryptionKey, MIN_HMAC_SECRET_BYTES,
};
use zeroize::Zeroize;

pub use crate::adapters::{
    AwsSigV4Config, EcsTaskExecutor, EcsTaskRuntimeConfig, ExternalWebhookExecutor,
    KubernetesJobExecutor, KubernetesJobTemplate,
};

type HmacSha256 = Hmac<Sha256>;

/// In-process embedded worker dispatch executor (default single-node / DaemonSet mode).
#[derive(Debug, Clone, Copy, Default)]
pub struct EmbeddedWorkerExecutor;

#[async_trait]
impl ComputeExecutor for EmbeddedWorkerExecutor {
    fn executor_name(&self) -> &'static str {
        "embedded"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        Ok(ComputeDispatchReceipt {
            executor: self.executor_name().to_string(),
            execution_ref: req.job_id,
        })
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

impl StaticAes128KeyProvider {
    pub fn new(master_secret: impl AsRef<[u8]>) -> CoreResult<Self> {
        let bytes = master_secret.as_ref();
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

    #[tokio::test]
    async fn embedded_executor_dispatches_cleanly() {
        let exec = EmbeddedWorkerExecutor;
        let receipt = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "job_42".into(),
                video_id: "vid_42".into(),
                storage_location: "r2".into(),
                tenant_id: None,
            })
            .await
            .unwrap();
        assert_eq!(receipt.executor, "embedded");
        assert_eq!(receipt.execution_ref, "job_42");
    }
}
