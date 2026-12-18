//! Envelope and AEAD encryption adapters implementing [`stream_core::SecretCipher`].

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use ring::rand::{SecureRandom, SystemRandom};
use stream_core::{AppConfig, CoreError, CoreResult, EncryptedSecret, SecretCipher};
use zeroize::{Zeroize, Zeroizing};

const AES_256_KEY_LEN: usize = 32;
const ENV_MASTER_KEY: &str = "STREAM_MASTER_KEY";
const ENV_MASTER_KEY_ID: &str = "STREAM_MASTER_KEY_ID";

/// AEAD AES-256-GCM [`SecretCipher`] binding each ciphertext to its AAD `context` string.
#[derive(Clone)]
pub struct LocalAesGcmCipher {
    key_id: String,
    key_bytes: Arc<ZeroizingKey>,
    rng: SystemRandom,
}

struct ZeroizingKey([u8; AES_256_KEY_LEN]);

impl Drop for ZeroizingKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for LocalAesGcmCipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalAesGcmCipher")
            .field("key_id", &self.key_id)
            .field("key_bytes", &"[redacted]")
            .finish()
    }
}

impl LocalAesGcmCipher {
    /// Constructs a cipher directly from a 32-byte AES-256 key and key identifier.
    pub fn from_key_bytes(key_id: impl Into<String>, key: [u8; AES_256_KEY_LEN]) -> Self {
        Self {
            key_id: key_id.into(),
            key_bytes: Arc::new(ZeroizingKey(key)),
            rng: SystemRandom::new(),
        }
    }

    /// Parses a master key encoded as 64 hex chars or 32-byte base64 string.
    pub fn from_encoded_key(key_id: impl Into<String>, encoded: &str) -> CoreResult<Self> {
        let raw = stream_core::decode_master_key_32(encoded)?;
        Ok(Self::from_key_bytes(key_id, raw))
    }

    /// Loads `STREAM_MASTER_KEY` from environment variables if present.
    pub fn from_env() -> CoreResult<Option<Self>> {
        let Ok(raw) = std::env::var(ENV_MASTER_KEY) else {
            return Ok(None);
        };
        if raw.trim().is_empty() {
            return Ok(None);
        }
        let key_id = std::env::var(ENV_MASTER_KEY_ID)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "env-master-v1".to_string());
        Ok(Some(Self::from_encoded_key(key_id, &raw)?))
    }

    /// Loads a 32-byte key file, or creates one with `0600` permissions when `create_if_missing` is true.
    pub fn from_key_file(path: &Path, create_if_missing: bool) -> CoreResult<Option<Self>> {
        if path.exists() {
            let content = std::fs::read_to_string(path).map_err(|err| {
                CoreError::Storage(format!(
                    "failed to read master key file {}: {err}",
                    path.display()
                ))
            })?;
            return Ok(Some(Self::from_encoded_key("local-keyfile-v1", &content)?));
        }
        if !create_if_missing {
            return Ok(None);
        }
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(|err| {
                CoreError::Storage(format!(
                    "failed to create master key parent dir {}: {err}",
                    parent.display()
                ))
            })?;
        }
        let mut raw = [0u8; AES_256_KEY_LEN];
        SystemRandom::new().fill(&mut raw).map_err(|_| {
            CoreError::External("failed to gather CSPRNG bytes for master key".into())
        })?;
        let encoded = hex::encode(raw);
        write_owner_only_file(path, encoded.as_bytes())?;
        Ok(Some(Self::from_key_bytes("local-keyfile-v1", raw)))
    }

    /// Generates an ephemeral per-process CSPRNG AES-256-GCM cipher for tests or transient sessions.
    pub fn ephemeral_for_tests() -> Self {
        let mut raw = [0u8; AES_256_KEY_LEN];
        SystemRandom::new()
            .fill(&mut raw)
            .expect("CSPRNG must supply 32 bytes for ephemeral cipher");
        Self::from_key_bytes("ephemeral-test-v1", raw)
    }
}

#[async_trait]
impl SecretCipher for LocalAesGcmCipher {
    fn provider_name(&self) -> &'static str {
        "local_aes_256_gcm"
    }

    async fn encrypt(&self, context: &str, plaintext: &[u8]) -> CoreResult<EncryptedSecret> {
        seal_aes_gcm(
            self.provider_name(),
            &self.key_id,
            &self.key_bytes.0,
            context,
            plaintext,
            None,
            &self.rng,
        )
    }

    async fn decrypt(&self, context: &str, blob: &EncryptedSecret) -> CoreResult<Vec<u8>> {
        if blob.provider != self.provider_name() {
            return Err(CoreError::Validation(format!(
                "encrypted secret provider mismatch: expected '{}', got '{}'",
                self.provider_name(),
                blob.provider
            )));
        }
        open_aes_gcm(&self.key_bytes.0, context, blob)
    }
}

/// Generated data encryption key returned by a cloud KMS / HSM wrapper.
#[derive(Clone)]
pub struct GeneratedDataKey {
    pub key_id: String,
    pub plaintext_dek: [u8; AES_256_KEY_LEN],
    pub wrapped_dek: Vec<u8>,
}

impl Drop for GeneratedDataKey {
    fn drop(&mut self) {
        self.plaintext_dek.zeroize();
    }
}

impl fmt::Debug for GeneratedDataKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeneratedDataKey")
            .field("key_id", &self.key_id)
            .field("plaintext_dek", &"[redacted]")
            .field("wrapped_dek_len", &self.wrapped_dek.len())
            .finish()
    }
}

/// Strategy port for external KMS / HSM key-wrapping backends (`AwsKms`, Azure Key Vault, HashiCorp Vault).
#[async_trait]
pub trait KmsKeyWrapper: Send + Sync {
    async fn generate_data_key(&self, context: &str) -> CoreResult<GeneratedDataKey>;
    async fn decrypt_data_key(&self, context: &str, wrapped_dek: &[u8]) -> CoreResult<[u8; 32]>;
}

#[async_trait]
impl<T: KmsKeyWrapper + ?Sized> KmsKeyWrapper for Arc<T> {
    async fn generate_data_key(&self, context: &str) -> CoreResult<GeneratedDataKey> {
        (**self).generate_data_key(context).await
    }

    async fn decrypt_data_key(&self, context: &str, wrapped_dek: &[u8]) -> CoreResult<[u8; 32]> {
        (**self).decrypt_data_key(context, wrapped_dek).await
    }
}

const DEFAULT_DEK_CACHE_CAPACITY: usize = 1024;
const DEFAULT_DEK_CACHE_TTL: Duration = Duration::from_secs(300);

type DekCacheKey = (String, Vec<u8>);

struct CachedDekEntry {
    dek: Zeroizing<[u8; AES_256_KEY_LEN]>,
    inserted_at: Instant,
}

#[derive(Default)]
struct DekCacheState {
    order: VecDeque<DekCacheKey>,
    entries: HashMap<DekCacheKey, CachedDekEntry>,
}

/// Bounded, TTL-expiring, zeroizing in-memory cache of unwrapped DEKs keyed by `(context, wrapped_dek)`.
pub(crate) struct ZeroizingDekCache {
    capacity: usize,
    ttl: Duration,
    state: StdMutex<DekCacheState>,
}

impl ZeroizingDekCache {
    pub(crate) fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity: capacity.max(1),
            ttl,
            state: StdMutex::new(DekCacheState::default()),
        }
    }

    pub(crate) fn default_bounded() -> Self {
        Self::new(DEFAULT_DEK_CACHE_CAPACITY, DEFAULT_DEK_CACHE_TTL)
    }

    pub(crate) fn get(
        &self,
        context: &str,
        wrapped_dek: &[u8],
    ) -> Option<Zeroizing<[u8; AES_256_KEY_LEN]>> {
        let key = (context.to_string(), wrapped_dek.to_vec());
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let expired = guard
            .entries
            .get(&key)
            .is_some_and(|entry| entry.inserted_at.elapsed() >= self.ttl);
        if expired {
            guard.entries.remove(&key);
            guard.order.retain(|queued| queued != &key);
            return None;
        }
        guard
            .entries
            .get(&key)
            .map(|entry| Zeroizing::new(*entry.dek))
    }

    pub(crate) fn insert(&self, context: &str, wrapped_dek: &[u8], dek: [u8; AES_256_KEY_LEN]) {
        let key = (context.to_string(), wrapped_dek.to_vec());
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let state = &mut *guard;
        let ttl = self.ttl;
        // Purge expired entries from both map and FIFO queue before capacity eviction.
        state
            .entries
            .retain(|_, entry| entry.inserted_at.elapsed() < ttl);
        let entries_ref = &state.entries;
        state
            .order
            .retain(|queued| queued != &key && entries_ref.contains_key(queued));

        while state.entries.len() >= self.capacity {
            let Some(oldest) = state.order.pop_front() else {
                break;
            };
            state.entries.remove(&oldest);
        }
        state.order.push_back(key.clone());
        state.entries.insert(
            key,
            CachedDekEntry {
                dek: Zeroizing::new(dek),
                inserted_at: Instant::now(),
            },
        );
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entries
            .len()
    }
}

/// Envelope-encryption [`SecretCipher`] generating per-secret DEKs via [`KmsKeyWrapper`] and
/// sealing secrets locally with AES-256-GCM + AAD context binding.
pub struct EnvelopeSecretCipher<W: KmsKeyWrapper> {
    wrapper: W,
    rng: SystemRandom,
    dek_cache: ZeroizingDekCache,
}

impl<W: KmsKeyWrapper + fmt::Debug> fmt::Debug for EnvelopeSecretCipher<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvelopeSecretCipher")
            .field("wrapper", &self.wrapper)
            .finish()
    }
}

impl<W: KmsKeyWrapper> EnvelopeSecretCipher<W> {
    pub fn new(wrapper: W) -> Self {
        Self {
            wrapper,
            rng: SystemRandom::new(),
            dek_cache: ZeroizingDekCache::default_bounded(),
        }
    }
}

#[async_trait]
impl<W: KmsKeyWrapper> SecretCipher for EnvelopeSecretCipher<W> {
    fn provider_name(&self) -> &'static str {
        "kms_envelope_aes_256_gcm"
    }

    async fn encrypt(&self, context: &str, plaintext: &[u8]) -> CoreResult<EncryptedSecret> {
        let dek = self.wrapper.generate_data_key(context).await?;
        if dek.wrapped_dek.is_empty() {
            return Err(CoreError::External(
                "KMS wrapper returned empty wrapped_dek".into(),
            ));
        }
        if dek.wrapped_dek.as_slice() == dek.plaintext_dek.as_slice() {
            return Err(CoreError::External(
                "KMS wrapper returned unwrapped plaintext DEK".into(),
            ));
        }
        let wrapped_b64 = BASE64_STANDARD.encode(&dek.wrapped_dek);
        let sealed = seal_aes_gcm(
            self.provider_name(),
            &dek.key_id,
            &dek.plaintext_dek,
            context,
            plaintext,
            Some(wrapped_b64),
            &self.rng,
        )?;
        // Pre-warm the bounded DEK cache so subsequent reads avoid an immediate KMS Decrypt round-trip.
        self.dek_cache
            .insert(context, &dek.wrapped_dek, dek.plaintext_dek);
        Ok(sealed)
    }

    async fn decrypt(&self, context: &str, blob: &EncryptedSecret) -> CoreResult<Vec<u8>> {
        if blob.provider != self.provider_name() {
            return Err(CoreError::Validation(format!(
                "encrypted secret provider mismatch: expected '{}', got '{}'",
                self.provider_name(),
                blob.provider
            )));
        }
        let wrapped_b64 = blob.wrapped_dek_b64.as_deref().ok_or_else(|| {
            CoreError::Validation("envelope secret is missing wrapped_dek_b64".into())
        })?;
        let wrapped = BASE64_STANDARD
            .decode(wrapped_b64)
            .map_err(|err| CoreError::Validation(format!("invalid wrapped_dek_b64: {err}")))?;
        if wrapped.is_empty() {
            return Err(CoreError::Validation(
                "envelope secret wrapped_dek_b64 must not be empty".into(),
            ));
        }
        if let Some(cached_dek) = self.dek_cache.get(context, &wrapped) {
            return open_aes_gcm(&cached_dek, context, blob);
        }
        let mut dek = Zeroizing::new(self.wrapper.decrypt_data_key(context, &wrapped).await?);
        let res = open_aes_gcm(&dek, context, blob);
        if res.is_ok() {
            self.dek_cache.insert(context, &wrapped, *dek);
        }
        dek.zeroize();
        res
    }
}

/// Strictly dev-gated plaintext [`SecretCipher`]. Startup/persistence validators refuse it in
/// non-dev configurations unless `security.allow_plaintext_dev_secrets = true`.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopDevCipher;

#[async_trait]
impl SecretCipher for NoopDevCipher {
    fn provider_name(&self) -> &'static str {
        "noop_dev"
    }

    async fn encrypt(&self, _context: &str, plaintext: &[u8]) -> CoreResult<EncryptedSecret> {
        Ok(EncryptedSecret {
            provider: self.provider_name().to_string(),
            key_id: "dev-plaintext".to_string(),
            algorithm: "none".to_string(),
            nonce_b64: String::new(),
            ciphertext_b64: BASE64_STANDARD.encode(plaintext),
            wrapped_dek_b64: None,
        })
    }

    async fn decrypt(&self, _context: &str, blob: &EncryptedSecret) -> CoreResult<Vec<u8>> {
        if blob.provider != self.provider_name() {
            return Err(CoreError::Validation(format!(
                "encrypted secret provider mismatch: expected '{}', got '{}'",
                self.provider_name(),
                blob.provider
            )));
        }
        BASE64_STANDARD
            .decode(&blob.ciphertext_b64)
            .map_err(|err| CoreError::Validation(format!("invalid plaintext dev secret: {err}")))
    }
}

/// Rejects [`NoopDevCipher`] in hardened or non-dev configurations (including loopback bind behind TLS proxies).
pub fn validate_cipher_for_config(cfg: &AppConfig, cipher: &dyn SecretCipher) -> CoreResult<()> {
    if cipher.provider_name() == "noop_dev"
        && (cfg.security.hardened || !cfg.security.allow_plaintext_dev_secrets)
    {
        return Err(CoreError::Validation(
            "NoopDevCipher cannot be used in non-dev/hardened deployments; configure STREAM_MASTER_KEY or KMS envelope encryption".into(),
        ));
    }
    Ok(())
}

/// Generates a 256-bit CSPRNG secret token prefixed with `prefix`.
pub fn generate_random_token(prefix: &str) -> CoreResult<String> {
    let mut raw = [0u8; 32];
    SystemRandom::new()
        .fill(&mut raw)
        .map_err(|_| CoreError::External("failed to generate CSPRNG bootstrap token".into()))?;
    Ok(format!("{prefix}{}", hex::encode(raw)))
}

fn seal_aes_gcm(
    provider: &str,
    key_id: &str,
    key_bytes: &[u8; AES_256_KEY_LEN],
    context: &str,
    plaintext: &[u8],
    wrapped_dek_b64: Option<String>,
    rng: &SystemRandom,
) -> CoreResult<EncryptedSecret> {
    let unbound = UnboundKey::new(&AES_256_GCM, key_bytes)
        .map_err(|_| CoreError::External("invalid AES-256-GCM key length".into()))?;
    let key = LessSafeKey::new(unbound);

    let mut nonce_bytes = [0u8; NONCE_LEN];
    rng.fill(&mut nonce_bytes)
        .map_err(|_| CoreError::External("failed to generate AES-GCM nonce".into()))?;
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);

    let mut in_out = plaintext.to_vec();
    key.seal_in_place_append_tag(nonce, Aad::from(context.as_bytes()), &mut in_out)
        .map_err(|_| CoreError::External("AES-256-GCM encryption failed".into()))?;

    Ok(EncryptedSecret {
        provider: provider.to_string(),
        key_id: key_id.to_string(),
        algorithm: "AES-256-GCM".to_string(),
        nonce_b64: BASE64_STANDARD.encode(nonce_bytes),
        ciphertext_b64: BASE64_STANDARD.encode(&in_out),
        wrapped_dek_b64,
    })
}

fn open_aes_gcm(
    key_bytes: &[u8; AES_256_KEY_LEN],
    context: &str,
    blob: &EncryptedSecret,
) -> CoreResult<Vec<u8>> {
    if blob.algorithm != "AES-256-GCM" {
        return Err(CoreError::Validation(format!(
            "unsupported secret encryption algorithm '{}'",
            blob.algorithm
        )));
    }
    let nonce_vec = BASE64_STANDARD
        .decode(&blob.nonce_b64)
        .map_err(|err| CoreError::Validation(format!("invalid secret nonce_b64: {err}")))?;
    if nonce_vec.len() != NONCE_LEN {
        return Err(CoreError::Validation(format!(
            "invalid AES-GCM nonce length: expected {NONCE_LEN}, got {}",
            nonce_vec.len()
        )));
    }
    let mut nonce_arr = [0u8; NONCE_LEN];
    nonce_arr.copy_from_slice(&nonce_vec);

    let mut buffer = BASE64_STANDARD
        .decode(&blob.ciphertext_b64)
        .map_err(|err| CoreError::Validation(format!("invalid secret ciphertext_b64: {err}")))?;

    let unbound = UnboundKey::new(&AES_256_GCM, key_bytes)
        .map_err(|_| CoreError::External("invalid AES-256-GCM key length".into()))?;
    let key = LessSafeKey::new(unbound);
    let plain = key
        .open_in_place(
            Nonce::assume_unique_for_key(nonce_arr),
            Aad::from(context.as_bytes()),
            &mut buffer,
        )
        .map_err(|_| {
            CoreError::Validation(
                "AEAD decryption failed (invalid key, tampered ciphertext, nonce, or AAD context)"
                    .into(),
            )
        })?;
    Ok(plain.to_vec())
}

pub(crate) fn write_owner_only_file(path: &Path, bytes: &[u8]) -> CoreResult<()> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let tmp = path.with_extension("tmp");
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(|err| {
                CoreError::Storage(format!("failed to create file {}: {err}", tmp.display()))
            })?;
        f.write_all(bytes).map_err(|err| {
            CoreError::Storage(format!("failed to write file {}: {err}", tmp.display()))
        })?;
        f.sync_all().map_err(|err| {
            CoreError::Storage(format!("failed to sync file {}: {err}", tmp.display()))
        })?;
        std::fs::rename(&tmp, path).map_err(|err| {
            CoreError::Storage(format!("failed to rename file {}: {err}", path.display()))
        })?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, bytes).map_err(|err| {
            CoreError::Storage(format!("failed to write file {}: {err}", path.display()))
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn aes_gcm_roundtrip_and_tamper_detection() {
        let cipher = LocalAesGcmCipher::from_key_bytes("test-key", [7u8; 32]);
        let ctx = "storage_profile:r2";
        let secret = b"r2_super_secret_key_material";

        let sealed = cipher.encrypt(ctx, secret).await.expect("encrypt succeeds");
        assert!(!sealed.ciphertext_b64.is_empty());
        assert_eq!(
            cipher
                .decrypt(ctx, &sealed)
                .await
                .expect("decrypt succeeds"),
            secret
        );

        // Wrong AAD context fails AEAD verification.
        assert!(cipher
            .decrypt("storage_profile:other", &sealed)
            .await
            .is_err());

        // Mutating 1 bit in ciphertext fails AEAD verification.
        let mut ct_bytes = BASE64_STANDARD.decode(&sealed.ciphertext_b64).unwrap();
        ct_bytes[0] ^= 0x01;
        let mut tampered_ct = sealed.clone();
        tampered_ct.ciphertext_b64 = BASE64_STANDARD.encode(&ct_bytes);
        assert!(cipher.decrypt(ctx, &tampered_ct).await.is_err());

        // Mutating 1 bit in nonce fails AEAD verification.
        let mut nonce_bytes = BASE64_STANDARD.decode(&sealed.nonce_b64).unwrap();
        nonce_bytes[0] ^= 0x80;
        let mut tampered_nonce = sealed.clone();
        tampered_nonce.nonce_b64 = BASE64_STANDARD.encode(&nonce_bytes);
        assert!(cipher.decrypt(ctx, &tampered_nonce).await.is_err());

        // Debug representation never reveals key material.
        let dbg = format!("{cipher:?}");
        assert!(dbg.contains("[redacted]"));
    }

    #[tokio::test]
    async fn envelope_cipher_with_kms_wrapper_roundtrips_and_validates_non_dev_policy() {
        struct MockKmsWrapper;

        #[async_trait]
        impl KmsKeyWrapper for MockKmsWrapper {
            async fn generate_data_key(&self, context: &str) -> CoreResult<GeneratedDataKey> {
                let mut dek = [9u8; 32];
                dek[0] = context.len() as u8;
                Ok(GeneratedDataKey {
                    key_id: "arn:aws:kms:us-east-1:123:key/mock".into(),
                    plaintext_dek: dek,
                    wrapped_dek: dek.iter().map(|b| b ^ 0x5A).collect(),
                })
            }

            async fn decrypt_data_key(
                &self,
                _context: &str,
                wrapped_dek: &[u8],
            ) -> CoreResult<[u8; 32]> {
                let mut dek = [0u8; 32];
                for (i, b) in wrapped_dek.iter().take(32).enumerate() {
                    dek[i] = b ^ 0x5A;
                }
                Ok(dek)
            }
        }

        let env_cipher = EnvelopeSecretCipher::new(MockKmsWrapper);
        let blob = env_cipher
            .encrypt("profile:prod", b"secret-token-value")
            .await
            .unwrap();
        assert!(blob.wrapped_dek_b64.is_some());
        assert_eq!(
            env_cipher.decrypt("profile:prod", &blob).await.unwrap(),
            b"secret-token-value"
        );

        let mut non_dev_cfg = AppConfig::default();
        non_dev_cfg.server.host = "0.0.0.0".into();
        non_dev_cfg.security.allow_plaintext_dev_secrets = false;
        assert!(validate_cipher_for_config(&non_dev_cfg, &NoopDevCipher).is_err());

        // Loopback bind host (e.g. behind nginx/ALB) must also reject NoopDevCipher when plaintext dev secrets are disabled.
        let mut loopback_cfg = AppConfig::default();
        loopback_cfg.server.host = "127.0.0.1".into();
        loopback_cfg.security.hardened = false;
        loopback_cfg.security.allow_plaintext_dev_secrets = false;
        assert!(
            validate_cipher_for_config(&loopback_cfg, &NoopDevCipher).is_err(),
            "loopback bind must not bypass validate_cipher_for_config"
        );

        non_dev_cfg.security.allow_plaintext_dev_secrets = true;
        assert!(validate_cipher_for_config(&non_dev_cfg, &NoopDevCipher).is_ok());

        non_dev_cfg.security.hardened = true;
        assert!(validate_cipher_for_config(&non_dev_cfg, &NoopDevCipher).is_err());
    }

    #[tokio::test]
    async fn envelope_cipher_caches_decrypted_dek_bounded_and_evicts_oldest() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingKms(AtomicUsize);

        #[async_trait]
        impl KmsKeyWrapper for CountingKms {
            async fn generate_data_key(&self, context: &str) -> CoreResult<GeneratedDataKey> {
                let mut dek = [3u8; 32];
                dek[0] = context.as_bytes().first().copied().unwrap_or(1);
                Ok(GeneratedDataKey {
                    key_id: "k1".into(),
                    plaintext_dek: dek,
                    wrapped_dek: dek.iter().map(|b| b ^ 0x5A).collect(),
                })
            }

            async fn decrypt_data_key(
                &self,
                _context: &str,
                wrapped_dek: &[u8],
            ) -> CoreResult<[u8; 32]> {
                self.0.fetch_add(1, Ordering::SeqCst);
                let mut dek = [0u8; 32];
                for (i, b) in wrapped_dek.iter().take(32).enumerate() {
                    dek[i] = b ^ 0x5A;
                }
                Ok(dek)
            }
        }

        let wrapper = Arc::new(CountingKms(AtomicUsize::new(0)));
        let env_cipher = EnvelopeSecretCipher::new(Arc::clone(&wrapper));
        let blob = env_cipher.encrypt("ctx:a", b"secret-1").await.unwrap();
        // Encrypt pre-warms DEK cache so immediate decrypt makes 0 KMS decrypt calls.
        assert_eq!(
            env_cipher.decrypt("ctx:a", &blob).await.unwrap(),
            b"secret-1"
        );
        assert_eq!(wrapper.0.load(Ordering::SeqCst), 0);

        // Fresh cipher without pre-warmed DEK cache calls KMS decrypt once, then hits cache.
        let cold_cipher = EnvelopeSecretCipher::new(Arc::clone(&wrapper));
        assert_eq!(
            cold_cipher.decrypt("ctx:a", &blob).await.unwrap(),
            b"secret-1"
        );
        assert_eq!(wrapper.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            cold_cipher.decrypt("ctx:a", &blob).await.unwrap(),
            b"secret-1"
        );
        assert_eq!(wrapper.0.load(Ordering::SeqCst), 1);

        // Verify bounded capacity eviction on ZeroizingDekCache and clean TTL re-insertion.
        let cache = ZeroizingDekCache::new(2, Duration::from_secs(60));
        cache.insert("c1", b"w1", [1u8; 32]);
        cache.insert("c2", b"w2", [2u8; 32]);
        cache.insert("c3", b"w3", [3u8; 32]);
        assert_eq!(cache.len(), 2);
        assert!(cache.get("c1", b"w1").is_none());
        assert!(cache.get("c2", b"w2").is_some());
        assert!(cache.get("c3", b"w3").is_some());

        let ttl_cache = ZeroizingDekCache::new(2, Duration::from_millis(1));
        ttl_cache.insert("c1", b"w1", [1u8; 32]);
        std::thread::sleep(Duration::from_millis(5));
        assert!(ttl_cache.get("c1", b"w1").is_none());
        ttl_cache.insert("c1", b"w1", [1u8; 32]);
        ttl_cache.insert("c2", b"w2", [2u8; 32]);
        assert_eq!(ttl_cache.len(), 2);
        let fresh_cache = ZeroizingDekCache::new(2, Duration::from_secs(60));
        fresh_cache.insert("c1", b"w1", [1u8; 32]);
        fresh_cache.insert("c2", b"w2", [2u8; 32]);
        // Re-inserting c1 must refresh order without duplicating deque entries.
        fresh_cache.insert("c1", b"w1", [9u8; 32]);
        fresh_cache.insert("c3", b"w3", [3u8; 32]);
        assert_eq!(fresh_cache.len(), 2);
        assert!(fresh_cache.get("c2", b"w2").is_none());
        assert_eq!(&*fresh_cache.get("c1", b"w1").unwrap(), &[9u8; 32]);
    }
}
