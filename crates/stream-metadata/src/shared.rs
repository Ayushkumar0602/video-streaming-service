//! Shared DB-agnostic domain validators, status normalizers, JSON serializers, and error mapping
//! used by both SQLite and PostgreSQL [`stream_core::MetadataStore`] and [`stream_core::JobQueue`] adapters.

use chrono::{DateTime, Utc};
use stream_core::{
    AbrPlayerPolicySpec, AuthIdpAttachmentSpec, AuthPolicyState, CoreError, CoreResult,
    DispatchPolicySpec, EdgeDeliveryPolicySpec, MediaDefaultsSpec, ObservabilitySpec,
    RetentionPolicySpec, RuntimePolicySnapshot, SecurityPolicySpec, TenantQuotaPolicy,
    TenantUsageSummary, UploadSession, VideoAsset,
};

pub(crate) const OUTBOX_LEASE_SECS: i64 = 60;
pub(crate) const MAINTENANCE_LEASE_SECS: i64 = 60;
pub(crate) const DEFAULT_ADMIN_UPLOAD_EXPIRY_SECS: i64 = 86_400;

/// Maps an [`sqlx::Error`] into a typed [`CoreError`], preserving conflict/constraint and transient SQLSTATE markers.
pub fn map_sqlx_err(err: sqlx::Error) -> CoreError {
    match err {
        sqlx::Error::RowNotFound => CoreError::NotFound("record not found".to_string()),
        sqlx::Error::Database(db_err) => {
            if db_err.is_unique_violation() {
                CoreError::Conflict(db_err.message().to_string())
            } else if let Some(code) = db_err.code() {
                CoreError::Database(format!("[SQLSTATE:{code}] {}", db_err.message()))
            } else {
                CoreError::Database(db_err.message().to_string())
            }
        }
        sqlx::Error::PoolTimedOut => CoreError::Database(format!("[SQLSTATE:POOL_TIMEOUT] {err}")),
        sqlx::Error::Io(_) => CoreError::Database(format!("[SQLSTATE:IO] {err}")),
        other => CoreError::Database(other.to_string()),
    }
}

pub(crate) fn upload_expiry_cutoff(now: DateTime<Utc>) -> DateTime<Utc> {
    now - chrono::Duration::seconds(DEFAULT_ADMIN_UPLOAD_EXPIRY_SECS)
}

pub(crate) fn compute_oldest_queued_age_secs(
    now: DateTime<Utc>,
    oldest_created_at: Option<DateTime<Utc>>,
) -> Option<u64> {
    oldest_created_at.map(|created| {
        let secs = now.signed_duration_since(created).num_seconds();
        u64::try_from(secs.max(0)).unwrap_or(0)
    })
}

pub(crate) fn normalize_admin_job_status(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "pending" | "queued" => "queued".to_string(),
        "leased" | "running" => "running".to_string(),
        "dead" | "failed" => "failed".to_string(),
        "completed" => "completed".to_string(),
        "cancelled" | "canceled" => "cancelled".to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn parse_admin_job_status_filter(raw: Option<&str>) -> CoreResult<Option<&'static str>> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    match trimmed.to_ascii_lowercase().as_str() {
        "pending" | "queued" => Ok(Some("queued")),
        "leased" | "running" => Ok(Some("running")),
        "zombie" | "expired" => Ok(Some("zombie")),
        "dead" | "failed" => Ok(Some("failed")),
        "completed" => Ok(Some("completed")),
        "cancelled" | "canceled" => Ok(Some("cancelled")),
        other => Err(CoreError::Validation(format!(
            "unsupported job status filter '{other}'"
        ))),
    }
}

pub(crate) fn validate_admin_job_retry_preconditions(
    job_id: &str,
    job_status: &str,
    claimed_by: Option<&str>,
    video_id: &str,
    video_status: &str,
) -> CoreResult<()> {
    if matches!(video_status, "deleted" | "deleting" | "ready") {
        return Err(CoreError::Conflict(format!(
            "cannot retry job '{job_id}' because parent video '{video_id}' is '{video_status}'"
        )));
    }
    if matches!(job_status, "dead" | "failed" | "cancelled") {
        return Ok(());
    }
    let unclaimed = claimed_by
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_none();
    if matches!(job_status, "pending" | "queued") && unclaimed {
        return Ok(());
    }
    Err(CoreError::Conflict(format!(
        "job '{job_id}' cannot be retried from status '{}'",
        normalize_admin_job_status(job_status)
    )))
}

pub(crate) fn validate_admin_job_cancel_preconditions(
    job_id: &str,
    job_status: &str,
) -> CoreResult<()> {
    if matches!(job_status, "pending" | "queued" | "leased" | "running") {
        return Ok(());
    }
    Err(CoreError::Conflict(format!(
        "job '{job_id}' cannot be cancelled from status '{}'",
        normalize_admin_job_status(job_status)
    )))
}

pub(crate) fn check_tenant_quota_admission(
    policy: &TenantQuotaPolicy,
    usage: &TenantUsageSummary,
    additional_bytes: u64,
    additional_uploads: u32,
) -> CoreResult<()> {
    if let Some(max_uploads) = policy.max_concurrent_uploads {
        if usage.active_uploads.saturating_add(additional_uploads) > max_uploads {
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{}' active uploads ({}) + {} exceeds max_concurrent_uploads ({max_uploads})",
                usage.tenant_id, usage.active_uploads, additional_uploads
            )));
        }
    }
    if let Some(max_jobs) = policy.max_active_jobs {
        if usage.active_jobs >= max_jobs {
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{}' active jobs ({}) reached max_active_jobs ({max_jobs})",
                usage.tenant_id, usage.active_jobs
            )));
        }
    }
    if let Some(max_bytes) = policy.max_storage_bytes {
        let projected = usage.used_storage_bytes.saturating_add(additional_bytes);
        if projected > max_bytes {
            return Err(CoreError::QuotaExceeded(format!(
                "tenant '{}' storage usage ({} + {} = {} bytes) exceeds max_storage_bytes ({max_bytes} bytes)",
                usage.tenant_id, usage.used_storage_bytes, additional_bytes, projected
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct RuntimePolicyExtrasJson {
    pub retention: RetentionPolicySpec,
    pub abr_player: AbrPlayerPolicySpec,
    pub security: SecurityPolicySpec,
    pub observability: ObservabilitySpec,
    pub edge_delivery: EdgeDeliveryPolicySpec,
}

pub(crate) fn serialize_runtime_policy_parts(
    policy: &RuntimePolicySnapshot,
) -> CoreResult<(String, String, String, String)> {
    let redacted = policy.redacted();
    let media_json = serde_json::to_string(&redacted.media).map_err(|err| {
        CoreError::External(format!("failed to serialize runtime media policy: {err}"))
    })?;
    let auth_json = serde_json::to_string(&redacted.auth).map_err(|err| {
        CoreError::External(format!("failed to serialize runtime auth policy: {err}"))
    })?;
    let dispatch_json = serde_json::to_string(&redacted.dispatch).map_err(|err| {
        CoreError::External(format!(
            "failed to serialize runtime dispatch policy: {err}"
        ))
    })?;
    let extras = RuntimePolicyExtrasJson {
        retention: redacted.retention,
        abr_player: redacted.abr_player,
        security: redacted.security,
        observability: redacted.observability,
        edge_delivery: redacted.edge_delivery,
    };
    let extras_json = serde_json::to_string(&extras).map_err(|err| {
        CoreError::External(format!("failed to serialize runtime extras policy: {err}"))
    })?;
    Ok((media_json, auth_json, dispatch_json, extras_json))
}

pub(crate) fn deserialize_runtime_policy_parts(
    media_json: &str,
    auth_json: &str,
    dispatch_json: &str,
    extras_json: Option<&str>,
    version: i64,
    updated_at: DateTime<Utc>,
) -> CoreResult<RuntimePolicySnapshot> {
    let media: MediaDefaultsSpec = serde_json::from_str(media_json).map_err(|err| {
        CoreError::Database(format!("invalid runtime_policies.media_json: {err}"))
    })?;
    let auth: AuthIdpAttachmentSpec = serde_json::from_str(auth_json)
        .map_err(|err| CoreError::Database(format!("invalid runtime_policies.auth_json: {err}")))?;
    let dispatch: DispatchPolicySpec = serde_json::from_str(dispatch_json).map_err(|err| {
        CoreError::Database(format!("invalid runtime_policies.dispatch_json: {err}"))
    })?;
    let extras: RuntimePolicyExtrasJson = match extras_json.map(str::trim).filter(|s| !s.is_empty())
    {
        Some(raw) => serde_json::from_str(raw).map_err(|err| {
            CoreError::Database(format!("invalid runtime_policies.extras_json: {err}"))
        })?,
        None => RuntimePolicyExtrasJson::default(),
    };
    Ok(RuntimePolicySnapshot {
        media,
        auth,
        dispatch,
        retention: extras.retention,
        abr_player: extras.abr_player,
        security: extras.security,
        observability: extras.observability,
        edge_delivery: extras.edge_delivery,
        version,
        updated_at,
    })
}

pub(crate) fn serialize_roles_json(roles: &[String]) -> CoreResult<String> {
    serde_json::to_string(roles)
        .map_err(|err| CoreError::External(format!("failed to serialize roles_json: {err}")))
}

pub(crate) fn deserialize_roles_json(raw: &str) -> CoreResult<Vec<String>> {
    serde_json::from_str(raw)
        .map_err(|err| CoreError::Database(format!("invalid api_keys.roles_json: {err}")))
}

pub(crate) fn serialize_auth_policy_json(policy: &AuthPolicyState) -> CoreResult<String> {
    serde_json::to_string(policy)
        .map_err(|err| CoreError::External(format!("failed to serialize auth_policy_state: {err}")))
}

pub(crate) fn deserialize_auth_policy_json(
    policy_json: &str,
    encrypted_secrets_json: Option<String>,
    version: i64,
    updated_at: DateTime<Utc>,
) -> CoreResult<AuthPolicyState> {
    let mut parsed: AuthPolicyState = serde_json::from_str(policy_json).map_err(|err| {
        CoreError::Database(format!("invalid auth_policy_state.policy_json: {err}"))
    })?;
    parsed.encrypted_secrets_json = encrypted_secrets_json;
    parsed.version = version;
    parsed.updated_at = updated_at;
    Ok(parsed)
}

pub(crate) fn validate_create_video_inputs(
    asset: &VideoAsset,
    upload: &UploadSession,
) -> CoreResult<()> {
    if upload.video_id != asset.id {
        return Err(CoreError::Validation(format!(
            "upload session video_id '{}' does not match asset id '{}'",
            upload.video_id, asset.id
        )));
    }
    if asset.progress_pct > 100 {
        return Err(CoreError::Validation(format!(
            "progress_pct {} exceeds 100",
            asset.progress_pct
        )));
    }
    Ok(())
}

pub(crate) fn u64_to_i64(value: u64, field: &str) -> CoreResult<i64> {
    i64::try_from(value)
        .map_err(|_| CoreError::Validation(format!("{field} value {value} exceeds i64::MAX")))
}

pub(crate) fn i64_to_u8(value: i64, field: &str) -> CoreResult<u8> {
    u8::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u8 in '{field}': {value}")))
}

pub(crate) fn i64_to_u32(value: i64, field: &str) -> CoreResult<u32> {
    u32::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u32 in '{field}': {value}")))
}

pub(crate) fn i64_to_u64(value: i64, field: &str) -> CoreResult<u64> {
    u64::try_from(value)
        .map_err(|_| CoreError::Database(format!("out-of-range u64 in '{field}': {value}")))
}

pub(crate) fn is_lease_expired_at(
    normalized_status: &str,
    lease_expires_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    normalized_status == "running" && lease_expires_at.is_some_and(|exp| exp <= now)
}

pub(crate) fn normalize_log_level(level: &str) -> String {
    match level.trim().to_ascii_uppercase().as_str() {
        "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR" => level.trim().to_ascii_uppercase(),
        "WARNING" => "WARN".to_string(),
        _ => "INFO".to_string(),
    }
}

pub(crate) fn validate_stage_key(stage: &str) -> CoreResult<&str> {
    let trimmed = stage.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(CoreError::Validation(
            "stage key must be 1..=64 characters".to_string(),
        ));
    }
    Ok(trimmed)
}

pub(crate) fn merge_stage_timing_json(
    existing_json: &str,
    stage: &str,
    duration_ms: u64,
) -> CoreResult<String> {
    let mut map: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(existing_json).unwrap_or_default();
    map.insert(
        stage.to_string(),
        serde_json::Value::Number(serde_json::Number::from(duration_ms)),
    );
    serde_json::to_string(&map)
        .map_err(|err| CoreError::External(format!("failed serializing stage timings: {err}")))
}

pub(crate) fn compute_upload_stalled_expired(
    last_activity: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
    completed: bool,
    now: DateTime<Utc>,
) -> (bool, bool) {
    if completed {
        return (false, false);
    }
    let is_expired = match expires_at {
        Some(exp) => exp <= now,
        None => {
            now.signed_duration_since(last_activity).num_seconds()
                >= DEFAULT_ADMIN_UPLOAD_EXPIRY_SECS
        }
    };
    let is_stalled = !is_expired && now.signed_duration_since(last_activity).num_seconds() >= 120;
    (is_stalled, is_expired)
}

pub(crate) fn normalize_admin_upload_status_filter(filter: Option<&str>) -> Option<String> {
    match filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("active") => Some("active".to_string()),
        Some("stalled") => Some("stalled".to_string()),
        Some("expired") => Some("expired".to_string()),
        Some("completed") => Some("completed".to_string()),
        _ => None,
    }
}
