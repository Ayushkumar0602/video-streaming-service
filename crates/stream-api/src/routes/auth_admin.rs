//! Admin access-control, RBAC API key management, and hot-reloadable auth policy routes.

use std::sync::Arc;

use axum::extract::{Extension, Path as AxumPath, State};
use axum::http::HeaderMap;
use axum::routing::{delete, get};
use axum::{Json, Router};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use stream_core::{
    new_id, ApiKeyRecord, AuthMode, AuthPolicySecrets, AuthPolicyState, ClusterEvent, CoreError,
    SecretCipher, TenantScope, MIN_HMAC_SECRET_BYTES,
};
use stream_storage::{LocalAesGcmCipher, NoopDevCipher};

use crate::auth::{
    generate_api_key_material, normalize_and_validate_roles, HotReloadableAuthPolicy,
};
use crate::error::ApiError;
use crate::state::{
    authorize_request, is_bootstrap_admin_request, record_control_audit_event,
    require_admin_access, require_operator_access, AuditRecordInput,
};
use crate::AppState;

/// Registers `/v1/admin/auth/*` routes onto the admin control-plane router.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/auth/whoami", get(whoami))
        .route("/v1/admin/auth/policy", get(get_policy).put(update_policy))
        .route("/v1/admin/auth/keys", get(list_keys).post(create_key))
        .route("/v1/admin/auth/keys/{id}", delete(revoke_key))
}

#[derive(Debug, Serialize)]
pub struct WhoAmIResponse {
    pub authenticated: bool,
    pub mode: String,
    pub is_bootstrap_admin: bool,
    pub principal: String,
    pub roles: Vec<String>,
    pub tenant_id: Option<String>,
    pub allow_public_streams: bool,
    pub public_expose_admin: bool,
    pub permissions: EffectivePermissions,
}

#[derive(Debug, Serialize)]
pub struct EffectivePermissions {
    pub manage_security: bool,
    pub manage_storage: bool,
    pub manage_manifests: bool,
    pub manage_jobs: bool,
    pub upload_media: bool,
}

#[derive(Debug, Serialize)]
pub struct AuthPolicyView {
    pub version: i64,
    pub mode: String,
    pub allow_public_streams: bool,
    pub playback_token_ttl_secs: u64,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    pub oidc_jwks_uri: Option<String>,
    pub oidc_tenant_claim: Option<String>,
    pub has_jwt_hs256_secret: bool,
    pub has_playback_signing_secret: bool,
    pub active_db_key_count: usize,
    pub static_key_count: usize,
    pub public_expose_admin: bool,
    pub updated_at: DateTime<Utc>,
}

#[derive(Deserialize)]
pub struct UpdateAuthPolicyRequest {
    pub mode: String,
    #[serde(default = "default_true")]
    pub allow_public_streams: bool,
    #[serde(default = "default_ttl_secs")]
    pub playback_token_ttl_secs: u64,
    #[serde(default)]
    pub jwt_issuer: Option<String>,
    #[serde(default)]
    pub jwt_audience: Option<String>,
    #[serde(default)]
    pub oidc_jwks_uri: Option<String>,
    #[serde(default)]
    pub oidc_tenant_claim: Option<String>,
    #[serde(default)]
    pub jwt_hs256_secret: Option<String>,
    #[serde(default)]
    pub playback_signing_secret: Option<String>,
    #[serde(default)]
    pub clear_jwt_hs256_secret: bool,
    #[serde(default)]
    pub clear_playback_signing_secret: bool,
}

impl std::fmt::Debug for UpdateAuthPolicyRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateAuthPolicyRequest")
            .field("mode", &self.mode)
            .field("allow_public_streams", &self.allow_public_streams)
            .field("playback_token_ttl_secs", &self.playback_token_ttl_secs)
            .field("jwt_issuer", &self.jwt_issuer)
            .field("jwt_audience", &self.jwt_audience)
            .field("oidc_jwks_uri", &self.oidc_jwks_uri)
            .field("oidc_tenant_claim", &self.oidc_tenant_claim)
            .field(
                "jwt_hs256_secret",
                &self.jwt_hs256_secret.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "playback_signing_secret",
                &self.playback_signing_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("clear_jwt_hs256_secret", &self.clear_jwt_hs256_secret)
            .field(
                "clear_playback_signing_secret",
                &self.clear_playback_signing_secret,
            )
            .finish()
    }
}

fn default_true() -> bool {
    true
}

fn default_ttl_secs() -> u64 {
    3600
}

#[derive(Debug, Serialize)]
pub struct ApiKeyView {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    pub roles: Vec<String>,
    pub tenant_id: Option<String>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub active: bool,
}

impl ApiKeyView {
    fn from_record(rec: ApiKeyRecord, now: DateTime<Utc>) -> Self {
        let active = rec.is_active_at(now);
        Self {
            id: rec.id,
            name: rec.name,
            key_prefix: rec.key_prefix,
            roles: rec.roles,
            tenant_id: rec.tenant_id,
            created_by: rec.created_by,
            created_at: rec.created_at,
            expires_at: rec.expires_at,
            revoked_at: rec.revoked_at,
            last_used_at: rec.last_used_at,
            active,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ListApiKeysResponse {
    pub keys: Vec<ApiKeyView>,
}

#[derive(Debug, Deserialize)]
pub struct CreateApiKeyRequest {
    pub name: String,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub ttl_days: Option<u32>,
}

#[derive(Serialize)]
pub struct CreateApiKeyResponse {
    pub key: String,
    pub secret: String,
    pub api_key: ApiKeyView,
}

impl std::fmt::Debug for CreateApiKeyResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateApiKeyResponse")
            .field("key", &"[redacted]")
            .field("secret", &"[redacted]")
            .field("api_key", &self.api_key)
            .finish()
    }
}

#[derive(Debug, Serialize)]
pub struct RevokeApiKeyResponse {
    pub ok: bool,
    pub id: String,
    pub revoked_at: DateTime<Utc>,
}

async fn resolve_caller_scope(
    state: &AppState,
    headers: &HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<(bool, TenantScope), ApiError> {
    let is_bootstrap = is_bootstrap_admin_request(state, headers);
    let scope = if is_bootstrap {
        TenantScope {
            tenant_id: None,
            subject: Some("bootstrap-admin".to_string()),
            roles: vec!["admin".to_string()],
        }
    } else {
        authorize_request(state, headers, cached_scope.as_ref().map(|Extension(s)| s)).await?
    };
    Ok((is_bootstrap, scope))
}

/// `GET /v1/admin/auth/whoami` returns caller identity, active auth mode, and UI permissions.
pub async fn whoami(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<WhoAmIResponse>, ApiError> {
    let (is_bootstrap, scope) = resolve_caller_scope(&state, &headers, cached_scope).await?;
    require_operator_access(&state, &headers, &scope, "inspect caller identity")?;

    let is_admin =
        is_bootstrap || !state.auth.is_enforced() || crate::state::is_global_admin(&scope);
    let is_operator = is_admin || scope.is_operator();
    let can_write = is_admin || !state.auth.is_enforced() || scope.can_write();

    let principal = if is_bootstrap {
        "bootstrap-admin".to_string()
    } else if let Some(sub) = scope.subject.clone() {
        sub
    } else if !state.auth.is_enforced() {
        "local-unauthenticated".to_string()
    } else {
        "authenticated-caller".to_string()
    };

    Ok(Json(WhoAmIResponse {
        authenticated: is_bootstrap || state.auth.is_enforced(),
        mode: state.effective_auth_mode().as_str().to_string(),
        is_bootstrap_admin: is_bootstrap,
        principal,
        roles: scope.roles,
        tenant_id: scope.tenant_id,
        allow_public_streams: state.effective_allow_public_streams(),
        public_expose_admin: state.config.security.public_expose_admin,
        permissions: EffectivePermissions {
            manage_security: is_admin,
            manage_storage: is_admin,
            manage_manifests: is_admin,
            manage_jobs: is_operator,
            upload_media: can_write,
        },
    }))
}

/// `GET /v1/admin/auth/policy` returns the active redacted authentication & playback security policy.
pub async fn get_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AuthPolicyView>, ApiError> {
    let (_, scope) = resolve_caller_scope(&state, &headers, cached_scope).await?;
    require_admin_access(&state, &headers, &scope, "inspect auth policy")?;
    sync_dynamic_auth_if_present(&state).await?;
    Ok(Json(build_policy_view(&state).await?))
}

/// `PUT /v1/admin/auth/policy` validates, encrypts, persists, and hot-reloads auth policy.
pub async fn update_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<UpdateAuthPolicyRequest>,
) -> Result<Json<AuthPolicyView>, ApiError> {
    let (_, scope) = resolve_caller_scope(&state, &headers, cached_scope).await?;
    require_admin_access(&state, &headers, &scope, "update auth policy")?;

    let mode = parse_mode(&req.mode)?;
    if mode == AuthMode::Disabled {
        ensure_auth_mode_disable_allowed(&state)?;
    }
    if req.playback_token_ttl_secs == 0 {
        return Err(ApiError(CoreError::Validation(
            "playback_token_ttl_secs must be greater than 0".into(),
        )));
    }

    let cipher = resolve_cipher(&state)?;
    let existing = state.metadata.get_auth_policy_state().await?;
    let mut secrets = match existing.as_ref() {
        Some(prev) => HotReloadableAuthPolicy::decrypt_secrets(cipher.as_ref(), prev).await?,
        None => AuthPolicySecrets {
            jwt_hs256_secret: state.config.auth.jwt_hs256_secret.clone(),
            playback_signing_secret: state.config.auth.playback_signing_secret.clone(),
        },
    };

    if req.clear_jwt_hs256_secret {
        secrets.jwt_hs256_secret = None;
    } else if let Some(raw) = clean_opt(req.jwt_hs256_secret.as_deref()) {
        if raw.len() < MIN_HMAC_SECRET_BYTES {
            return Err(ApiError(CoreError::Validation(format!(
                "jwt_hs256_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            ))));
        }
        secrets.jwt_hs256_secret = Some(raw);
    }

    if req.clear_playback_signing_secret {
        secrets.playback_signing_secret = None;
    } else if let Some(raw) = clean_opt(req.playback_signing_secret.as_deref()) {
        if raw.len() < MIN_HMAC_SECRET_BYTES {
            return Err(ApiError(CoreError::Validation(format!(
                "playback_signing_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            ))));
        }
        secrets.playback_signing_secret = Some(raw);
    }

    let jwks_uri = clean_opt(req.oidc_jwks_uri.as_deref());
    if mode == AuthMode::Oidc {
        let Some(uri) = jwks_uri.as_deref() else {
            return Err(ApiError(CoreError::Validation(
                "oidc_jwks_uri is required when mode is 'oidc'".into(),
            )));
        };
        stream_core::validate_https_or_loopback_url(
            "oidc_jwks_uri",
            uri,
            state.config.webhooks.allow_private_urls,
        )?;
    } else if let Some(uri) = jwks_uri.as_deref() {
        stream_core::validate_https_or_loopback_url(
            "oidc_jwks_uri",
            uri,
            state.config.webhooks.allow_private_urls,
        )?;
    }

    if mode == AuthMode::Jwt
        && secrets
            .jwt_hs256_secret
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
    {
        return Err(ApiError(CoreError::Validation(
            "jwt_hs256_secret is required when mode is 'jwt'".into(),
        )));
    }

    let encrypted_secrets_json =
        HotReloadableAuthPolicy::encrypt_secrets(cipher.as_ref(), &secrets).await?;

    let next_state = AuthPolicyState {
        version: existing.as_ref().map(|e| e.version + 1).unwrap_or(1),
        mode: mode.as_str().to_string(),
        allow_public_streams: req.allow_public_streams,
        playback_token_ttl_secs: req.playback_token_ttl_secs,
        jwt_issuer: clean_opt(req.jwt_issuer.as_deref()),
        jwt_audience: clean_opt(req.jwt_audience.as_deref()),
        oidc_jwks_uri: jwks_uri,
        oidc_tenant_claim: clean_opt(req.oidc_tenant_claim.as_deref())
            .or_else(|| Some("tenant_id".to_string())),
        encrypted_secrets_json: Some(encrypted_secrets_json),
        updated_at: Utc::now(),
    };

    let saved = state.metadata.upsert_auth_policy_state(&next_state).await?;
    sync_dynamic_auth_if_present(&state).await?;
    sync_runtime_policy_auth_snapshot(&state, &saved).await?;
    state.manifest_cache.invalidate_all();
    let _ = state
        .control_bus
        .publish(ClusterEvent::AuthPolicyChanged {
            version: saved.version,
        })
        .await;

    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "auth.policy.updated",
            target_type: "auth_policy",
            target_id: Some("active"),
            outcome: "ok",
            metadata: serde_json::json!({
                "version": saved.version,
                "mode": saved.mode,
                "allow_public_streams": saved.allow_public_streams,
                "playback_token_ttl_secs": saved.playback_token_ttl_secs,
            }),
        },
    )
    .await;

    Ok(Json(build_policy_view(&state).await?))
}

/// `GET /v1/admin/auth/keys` lists persisted dynamic API keys (never exposes secrets or hashes).
pub async fn list_keys(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<ListApiKeysResponse>, ApiError> {
    let (_, scope) = resolve_caller_scope(&state, &headers, cached_scope).await?;
    require_admin_access(&state, &headers, &scope, "list API keys")?;

    let records = state.metadata.list_api_keys().await?;
    let now = Utc::now();
    let keys = records
        .into_iter()
        .map(|rec| ApiKeyView::from_record(rec, now))
        .collect();
    Ok(Json(ListApiKeysResponse { keys }))
}

/// `POST /v1/admin/auth/keys` creates a new scoped RBAC API key and returns its secret once.
pub async fn create_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<CreateApiKeyRequest>,
) -> Result<Json<CreateApiKeyResponse>, ApiError> {
    let (_, scope) = resolve_caller_scope(&state, &headers, cached_scope).await?;
    require_admin_access(&state, &headers, &scope, "create API key")?;

    let name = req.name.trim().to_string();
    if name.is_empty() || name.len() > 128 {
        return Err(ApiError(CoreError::Validation(
            "API key name must be 1..=128 characters".into(),
        )));
    }
    let roles = normalize_and_validate_roles(&req.roles)?;
    let tenant_id = clean_opt(req.tenant_id.as_deref());
    if tenant_id.is_some()
        && roles
            .iter()
            .any(|r| r.eq_ignore_ascii_case("admin") || r.eq_ignore_ascii_case("operator"))
    {
        return Err(ApiError(CoreError::Validation(
            "tenant-scoped API keys cannot carry cluster-global 'admin' or 'operator' roles".into(),
        )));
    }
    let now = Utc::now();
    let expires_at = match req.ttl_days {
        Some(0) => {
            return Err(ApiError(CoreError::Validation(
                "ttl_days must be between 1 and 3650".into(),
            )));
        }
        Some(days) if days > 3650 => {
            return Err(ApiError(CoreError::Validation(
                "ttl_days must be between 1 and 3650".into(),
            )));
        }
        Some(days) => Some(
            now.checked_add_signed(Duration::days(i64::from(days)))
                .ok_or_else(|| ApiError(CoreError::Validation("ttl_days overflow".into())))?,
        ),
        None => None,
    };

    let (secret, prefix, hash_hex) = generate_api_key_material();
    let record = ApiKeyRecord {
        id: new_id(),
        name: name.clone(),
        key_prefix: prefix,
        key_hash_hex: hash_hex,
        roles: roles.clone(),
        tenant_id: tenant_id.clone(),
        created_by: scope.subject.clone(),
        created_at: now,
        expires_at,
        revoked_at: None,
        last_used_at: None,
    };

    state.metadata.create_api_key(&record).await?;
    sync_dynamic_auth_if_present(&state).await?;
    let _ = state
        .control_bus
        .publish(ClusterEvent::AuthPolicyChanged { version: 0 })
        .await;

    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "auth.key.created",
            target_type: "api_key",
            target_id: Some(&record.id),
            outcome: "ok",
            metadata: serde_json::json!({
                "name": name,
                "roles": roles,
                "tenant_id": tenant_id,
                "expires_at": expires_at,
            }),
        },
    )
    .await;

    Ok(Json(CreateApiKeyResponse {
        key: secret.clone(),
        secret,
        api_key: ApiKeyView::from_record(record, now),
    }))
}

/// `DELETE /v1/admin/auth/keys/{id}` revokes an active dynamic API key immediately.
pub async fn revoke_key(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<RevokeApiKeyResponse>, ApiError> {
    let (_, scope) = resolve_caller_scope(&state, &headers, cached_scope).await?;
    require_admin_access(&state, &headers, &scope, "revoke API key")?;

    let trimmed_id = id.trim();
    if trimmed_id.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "API key id must not be empty".into(),
        )));
    }
    let now = Utc::now();
    let updated = state.metadata.revoke_api_key(trimmed_id, now).await?;
    if !updated {
        return Err(ApiError(CoreError::NotFound(format!(
            "active API key '{trimmed_id}'"
        ))));
    }

    if let Some(dyn_auth) = state.dynamic_auth() {
        dyn_auth.evict_api_key(trimmed_id).await;
    }
    let _ = state
        .control_bus
        .publish(ClusterEvent::ApiKeyRevoked {
            key_id: trimmed_id.to_string(),
        })
        .await;
    let _ = state
        .control_bus
        .publish(ClusterEvent::AuthPolicyChanged { version: 0 })
        .await;

    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "auth.key.revoked",
            target_type: "api_key",
            target_id: Some(trimmed_id),
            outcome: "ok",
            metadata: serde_json::json!({ "revoked_at": now }),
        },
    )
    .await;

    Ok(Json(RevokeApiKeyResponse {
        ok: true,
        id: trimmed_id.to_string(),
        revoked_at: now,
    }))
}

pub(crate) async fn sync_dynamic_auth_if_present(state: &AppState) -> Result<(), ApiError> {
    if let Some(dyn_auth) = state.dynamic_auth() {
        dyn_auth.sync_from_store().await?;
    }
    Ok(())
}

async fn build_policy_view(state: &AppState) -> Result<AuthPolicyView, ApiError> {
    if let Some(dyn_auth) = state.dynamic_auth() {
        let snap = dyn_auth.snapshot().await;
        return Ok(AuthPolicyView {
            version: snap.version,
            mode: snap.mode.as_str().to_string(),
            allow_public_streams: snap.allow_public_streams,
            playback_token_ttl_secs: snap.playback_token_ttl_secs,
            jwt_issuer: snap.issuer.clone(),
            jwt_audience: snap.audience.clone(),
            oidc_jwks_uri: snap.jwks_uri.clone(),
            oidc_tenant_claim: snap.tenant_claim.clone(),
            has_jwt_hs256_secret: snap.has_jwt_hs256_secret,
            has_playback_signing_secret: snap.has_playback_signing_secret,
            active_db_key_count: snap.active_db_key_count,
            static_key_count: snap.static_key_count,
            public_expose_admin: state.config.security.public_expose_admin,
            updated_at: snap.updated_at,
        });
    }

    let db_keys = state.metadata.list_api_keys().await?;
    let now = Utc::now();
    Ok(AuthPolicyView {
        version: 0,
        mode: state.config.auth.mode.as_str().to_string(),
        allow_public_streams: state.config.auth.allow_public_streams,
        playback_token_ttl_secs: state.config.auth.playback_token_ttl_secs,
        jwt_issuer: state.config.auth.jwt_issuer.clone(),
        jwt_audience: state.config.auth.jwt_audience.clone(),
        oidc_jwks_uri: state.config.auth.oidc_jwks_uri.clone(),
        oidc_tenant_claim: state.config.auth.oidc_tenant_claim.clone(),
        has_jwt_hs256_secret: state
            .config
            .auth
            .jwt_hs256_secret
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty()),
        has_playback_signing_secret: state
            .config
            .auth
            .playback_signing_secret
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty()),
        active_db_key_count: db_keys.iter().filter(|k| k.is_active_at(now)).count(),
        static_key_count: state.config.auth.api_keys.len(),
        public_expose_admin: state.config.security.public_expose_admin,
        updated_at: DateTime::UNIX_EPOCH,
    })
}

fn resolve_cipher(state: &AppState) -> Result<Arc<dyn SecretCipher>, ApiError> {
    if let Some(cipher) = state.storage_resolver.secret_cipher() {
        return Ok(cipher);
    }
    if let Some(env_cipher) = LocalAesGcmCipher::from_env()? {
        return Ok(Arc::new(env_cipher));
    }
    if state.config.security.allow_plaintext_dev_secrets {
        return Ok(Arc::new(NoopDevCipher));
    }
    Err(ApiError(CoreError::Validation(
        "STREAM_MASTER_KEY is required to encrypt access-control secrets".into(),
    )))
}

pub(crate) fn ensure_auth_mode_disable_allowed(state: &AppState) -> Result<(), ApiError> {
    ensure_auth_mode_disable_allowed_for_config(&state.config)
}

pub(crate) fn ensure_auth_mode_disable_allowed_for_config(
    config: &stream_core::AppConfig,
) -> Result<(), ApiError> {
    let has_bootstrap = config.security.protect_admin_routes
        && config
            .security
            .admin_bootstrap_token
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
    let non_loopback = !stream_core::is_loopback_host(&config.server.host);
    if (config.security.hardened || non_loopback)
        && !config.security.allow_unauthenticated_admin
        && !has_bootstrap
    {
        return Err(ApiError(CoreError::Validation(
            "cannot disable auth at runtime on non-loopback or hardened deployments without allow_unauthenticated_admin = true or admin_bootstrap_token"
                .into(),
        )));
    }
    if config.security.hardened && !config.security.allow_unauthenticated_ingest {
        return Err(ApiError(CoreError::Validation(
            "cannot disable auth at runtime when security.hardened = true without security.allow_unauthenticated_ingest = true"
                .into(),
        )));
    }
    Ok(())
}

async fn sync_runtime_policy_auth_snapshot(
    state: &AppState,
    saved: &AuthPolicyState,
) -> Result<(), ApiError> {
    let mut policy = match state.metadata.get_runtime_policy().await? {
        Some(p) => p,
        None => state.runtime_policy.get().await,
    };
    policy.auth = stream_core::AuthIdpAttachmentSpec {
        mode: saved.mode.clone(),
        issuer: saved.jwt_issuer.clone(),
        jwks_uri: saved.oidc_jwks_uri.clone(),
        audience: saved.jwt_audience.clone(),
        tenant_claim: saved.oidc_tenant_claim.clone(),
    };
    let saved_rp = state.metadata.upsert_runtime_policy(&policy).await?;
    state.runtime_policy.set(saved_rp.clone()).await;
    let _ = state
        .control_bus
        .publish(ClusterEvent::RuntimePolicyChanged {
            version: saved_rp.version,
        })
        .await;
    Ok(())
}

pub(crate) async fn persist_auth_policy_from_manifest(
    state: &AppState,
    auth_spec: &stream_core::AuthIdpAttachmentSpec,
) -> Result<i64, ApiError> {
    let mode = parse_mode(&auth_spec.mode)?;
    if mode == AuthMode::Disabled {
        ensure_auth_mode_disable_allowed(state)?;
    }
    let jwks_uri = clean_opt(auth_spec.jwks_uri.as_deref());
    if mode == AuthMode::Oidc {
        let Some(uri) = jwks_uri.as_deref() else {
            return Err(ApiError(CoreError::Validation(
                "spec.auth_idp.jwks_uri is required when mode is 'oidc'".into(),
            )));
        };
        stream_core::validate_https_or_loopback_url(
            "spec.auth_idp.jwks_uri",
            uri,
            state.config.webhooks.allow_private_urls,
        )?;
    } else if let Some(uri) = jwks_uri.as_deref() {
        stream_core::validate_https_or_loopback_url(
            "spec.auth_idp.jwks_uri",
            uri,
            state.config.webhooks.allow_private_urls,
        )?;
    }

    let cipher = resolve_cipher(state)?;
    let existing = state.metadata.get_auth_policy_state().await?;
    let secrets = match existing.as_ref() {
        Some(prev) => HotReloadableAuthPolicy::decrypt_secrets(cipher.as_ref(), prev).await?,
        None => AuthPolicySecrets {
            jwt_hs256_secret: state.config.auth.jwt_hs256_secret.clone(),
            playback_signing_secret: state.config.auth.playback_signing_secret.clone(),
        },
    };
    if mode == AuthMode::Jwt
        && secrets
            .jwt_hs256_secret
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
    {
        return Err(ApiError(CoreError::Validation(
            "jwt_hs256_secret is required before switching auth_idp.mode to 'jwt' (set via PUT /v1/admin/auth/policy or config)"
                .into(),
        )));
    }
    let encrypted_secrets_json =
        HotReloadableAuthPolicy::encrypt_secrets(cipher.as_ref(), &secrets).await?;
    let allow_public_streams = existing
        .as_ref()
        .map(|p| p.allow_public_streams)
        .unwrap_or_else(|| state.effective_allow_public_streams());
    let playback_token_ttl_secs = existing
        .as_ref()
        .map(|p| p.playback_token_ttl_secs)
        .unwrap_or(state.config.auth.playback_token_ttl_secs.max(1));

    let next_state = AuthPolicyState {
        version: existing.as_ref().map(|e| e.version + 1).unwrap_or(1),
        mode: mode.as_str().to_string(),
        allow_public_streams,
        playback_token_ttl_secs,
        jwt_issuer: clean_opt(auth_spec.issuer.as_deref()),
        jwt_audience: clean_opt(auth_spec.audience.as_deref()),
        oidc_jwks_uri: jwks_uri,
        oidc_tenant_claim: clean_opt(auth_spec.tenant_claim.as_deref())
            .or_else(|| Some("tenant_id".to_string())),
        encrypted_secrets_json: Some(encrypted_secrets_json),
        updated_at: Utc::now(),
    };
    let saved = state.metadata.upsert_auth_policy_state(&next_state).await?;
    sync_dynamic_auth_if_present(state).await?;
    state.manifest_cache.invalidate_all();
    Ok(saved.version)
}

#[allow(dead_code)]
pub(crate) async fn sync_auth_policy_from_manifest(
    state: &AppState,
    auth_spec: &stream_core::AuthIdpAttachmentSpec,
) -> Result<(), ApiError> {
    let version = persist_auth_policy_from_manifest(state, auth_spec).await?;
    let _ = state
        .control_bus
        .publish(ClusterEvent::AuthPolicyChanged { version })
        .await;
    Ok(())
}

fn clean_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn parse_mode(raw: &str) -> Result<AuthMode, ApiError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "disabled" => Ok(AuthMode::Disabled),
        "api_key" | "apikey" => Ok(AuthMode::ApiKey),
        "jwt" => Ok(AuthMode::Jwt),
        "oidc" => Ok(AuthMode::Oidc),
        other => Err(ApiError(CoreError::Validation(format!(
            "unsupported auth mode '{other}'; expected disabled, api_key, jwt, or oidc"
        )))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stream_core::AppConfig;

    #[test]
    fn ensure_auth_mode_disable_allowed_rejects_hardened_without_ingest_opt_in() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.admin_bootstrap_token = Some("bootstrap_secret_token_1234".into());

        let err = ensure_auth_mode_disable_allowed_for_config(&cfg)
            .unwrap_err()
            .0
            .to_string();
        assert!(
            err.contains("allow_unauthenticated_ingest"),
            "expected error mentioning allow_unauthenticated_ingest, got: {err}"
        );

        let mut cfg_unauth_admin = AppConfig::default();
        cfg_unauth_admin.security.hardened = true;
        cfg_unauth_admin.security.allow_unauthenticated_admin = true;
        let err = ensure_auth_mode_disable_allowed_for_config(&cfg_unauth_admin)
            .unwrap_err()
            .0
            .to_string();
        assert!(
            err.contains("allow_unauthenticated_ingest"),
            "expected error mentioning allow_unauthenticated_ingest even with allow_unauthenticated_admin, got: {err}"
        );
    }

    #[test]
    fn ensure_auth_mode_disable_allowed_requires_admin_and_ingest_opt_ins_under_hardened() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.allow_unauthenticated_ingest = true;
        // Missing bootstrap token / allow_unauthenticated_admin -> still rejected.
        assert!(ensure_auth_mode_disable_allowed_for_config(&cfg).is_err());

        cfg.security.admin_bootstrap_token = Some("bootstrap_secret_token_1234".into());
        ensure_auth_mode_disable_allowed_for_config(&cfg)
            .expect("hardened disable allowed when bootstrap admin and ingest opt-in are set");

        let mut dev_cfg = AppConfig::default();
        dev_cfg.server.host = "127.0.0.1".into();
        ensure_auth_mode_disable_allowed_for_config(&dev_cfg)
            .expect("non-hardened loopback allows disabling auth");
    }
}
