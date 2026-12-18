//! Worker bearer / job-token authentication and active-lease ownership verification.

use axum::http::{header, HeaderMap};
use chrono::Utc;
use sha2::{Digest, Sha256};
use stream_core::{
    verify_job_token, AdminJobRecord, CoreError, SignedJobClaims, MIN_HMAC_SECRET_BYTES,
};
use subtle::ConstantTimeEq;
use tracing::warn;

use crate::error::ApiError;
use crate::AppState;

pub(super) fn resolve_job_token_secret(_state: &AppState) -> Option<String> {
    if let Ok(v) = std::env::var("STREAM_WORKER_CONTROL_TOKEN") {
        let trimmed = v.trim();
        if trimmed.len() >= MIN_HMAC_SECRET_BYTES {
            return Some(trimmed.to_string());
        }
        if !trimmed.is_empty() {
            warn!(
                env_var = "STREAM_WORKER_CONTROL_TOKEN",
                min_bytes = MIN_HMAC_SECRET_BYTES,
                "ignoring worker job token secret shorter than minimum required bytes"
            );
        }
    }
    None
}

pub(super) fn resolve_worker_control_secrets(_state: &AppState) -> Vec<String> {
    let mut secrets = Vec::new();
    if let Ok(v) = std::env::var("STREAM_WORKER_CONTROL_TOKEN") {
        let trimmed = v.trim();
        if trimmed.len() >= MIN_HMAC_SECRET_BYTES {
            secrets.push(trimmed.to_string());
        } else if !trimmed.is_empty() {
            warn!(
                env_var = "STREAM_WORKER_CONTROL_TOKEN",
                min_bytes = MIN_HMAC_SECRET_BYTES,
                "ignoring worker control secret shorter than minimum required bytes"
            );
        }
    }
    secrets
}

pub(super) fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            trimmed
                .get(..7)
                .filter(|p| p.eq_ignore_ascii_case("bearer "))
                .map(|_| trimmed[7..].trim())
        })
        .filter(|s| !s.is_empty())
}

pub(super) fn ct_eq_secret(expected: &str, candidate: &str) -> bool {
    let expected_digest = Sha256::digest(expected.as_bytes());
    let candidate_digest = Sha256::digest(candidate.as_bytes());
    bool::from(expected_digest.ct_eq(&candidate_digest))
}

pub(super) fn verify_worker_control_bearer(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(), ApiError> {
    let secrets = resolve_worker_control_secrets(state);
    if secrets.is_empty() {
        return Err(ApiError(CoreError::Unauthorized(
            "worker control authentication secret is not configured".into(),
        )));
    }
    let token = extract_bearer_token(headers).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "missing worker control bearer token".into(),
        ))
    })?;
    if secrets.iter().any(|expected| ct_eq_secret(expected, token)) {
        Ok(())
    } else {
        Err(ApiError(CoreError::Unauthorized(
            "invalid worker control bearer token".into(),
        )))
    }
}

pub(super) fn verify_worker_bearer(
    state: &AppState,
    headers: &HeaderMap,
    job_id: &str,
) -> Result<SignedJobClaims, ApiError> {
    let secret = resolve_job_token_secret(state).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "worker job token verifier secret is not configured".into(),
        ))
    })?;
    let token = extract_bearer_token(headers).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "missing worker job bearer token".into(),
        ))
    })?;

    verify_job_token(&secret, token, job_id, Utc::now().timestamp()).map_err(ApiError)
}

pub(super) enum WorkerCallerAuth {
    JobToken {
        claims: SignedJobClaims,
        raw_token: String,
    },
    #[allow(dead_code)]
    ControlSecret,
}

pub(super) fn verify_worker_job_or_control(
    state: &AppState,
    headers: &HeaderMap,
    job_id: &str,
) -> Result<WorkerCallerAuth, ApiError> {
    let token = extract_bearer_token(headers).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "missing worker job bearer token".into(),
        ))
    })?;
    let claims = verify_worker_bearer(state, headers, job_id)?;
    Ok(WorkerCallerAuth::JobToken {
        claims,
        raw_token: token.to_string(),
    })
}

pub(super) fn verify_scoped_job_token_header_or_query(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
    job_id: &str,
) -> Result<SignedJobClaims, ApiError> {
    let secret = resolve_job_token_secret(state).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "worker job token verifier secret is not configured".into(),
        ))
    })?;
    let header_token = extract_bearer_token(headers);
    if header_token.is_none()
        && state.config.security.hardened
        && query_token.is_some_and(|s| !s.trim().is_empty())
    {
        return Err(ApiError(CoreError::Unauthorized(
            "query ?token= is disabled on internal worker routes in hardened mode; pass Authorization: Bearer <job_token>".into(),
        )));
    }
    let token = header_token
        .or_else(|| query_token.map(str::trim).filter(|s| !s.is_empty()))
        .ok_or_else(|| {
            ApiError(CoreError::Unauthorized(
                "missing scoped worker job token".into(),
            ))
        })?;
    verify_job_token(&secret, token, job_id, Utc::now().timestamp()).map_err(ApiError)
}

pub(super) fn validate_job_id_segment(job_id: &str) -> Result<(), ApiError> {
    let trimmed = job_id.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed.contains("..")
    {
        return Err(ApiError(CoreError::Validation(format!(
            "invalid job_id '{job_id}'"
        ))));
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(super) struct VerifiedLeaseOwner {
    pub(super) worker_id: String,
    pub(super) attempt: i32,
    pub(super) dispatch_generation: u32,
}

pub(super) fn is_leased_job_status(status: &str) -> bool {
    status.eq_ignore_ascii_case("running") || status.eq_ignore_ascii_case("leased")
}

pub(super) fn verify_active_lease_ownership(
    job_id: &str,
    job_record: Option<&AdminJobRecord>,
    auth: &WorkerCallerAuth,
    payload_worker_id: Option<&str>,
    payload_attempt: Option<i32>,
    allow_already_completed_match: bool,
) -> Result<VerifiedLeaseOwner, ApiError> {
    verify_active_lease_ownership_with_cancel(
        job_id,
        job_record,
        auth,
        payload_worker_id,
        payload_attempt,
        allow_already_completed_match,
        false,
    )
}

pub(super) fn verify_active_lease_ownership_with_cancel(
    job_id: &str,
    job_record: Option<&AdminJobRecord>,
    auth: &WorkerCallerAuth,
    payload_worker_id: Option<&str>,
    payload_attempt: Option<i32>,
    allow_already_completed_match: bool,
    allow_cancelled_match: bool,
) -> Result<VerifiedLeaseOwner, ApiError> {
    let job = job_record.ok_or_else(|| ApiError(CoreError::NotFound(format!("job '{job_id}'"))))?;
    let status_ok = is_leased_job_status(&job.status)
        || (allow_already_completed_match && job.status.eq_ignore_ascii_case("completed"))
        || (allow_cancelled_match && job.status.eq_ignore_ascii_case("cancelled"));
    if !status_ok {
        return Err(ApiError(CoreError::Conflict(format!(
            "job '{job_id}' is not actively leased (status '{}')",
            job.status
        ))));
    }

    let active_worker_id = job
        .claimed_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError(CoreError::Conflict(format!(
                "job '{job_id}' has no active lease owner (status '{}')",
                job.status
            )))
        })?;
    let active_attempt = i32::try_from(job.attempt).unwrap_or(i32::MAX);
    let active_generation = job.dispatch_generation.max(1);

    match auth {
        WorkerCallerAuth::JobToken { claims, .. } => {
            let token_worker = claims
                .worker_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ApiError(CoreError::Conflict(format!(
                        "job token for '{job_id}' is missing lease worker_id claim"
                    )))
                })?;
            let token_attempt = claims.attempt.ok_or_else(|| {
                ApiError(CoreError::Conflict(format!(
                    "job token for '{job_id}' is missing lease attempt claim"
                )))
            })?;
            if token_worker != active_worker_id
                || token_attempt != active_attempt
                || claims
                    .dispatch_generation
                    .is_some_and(|tok_gen| tok_gen != active_generation)
            {
                return Err(ApiError(CoreError::Conflict(format!(
                    "stale job lease for '{job_id}': token=(worker='{token_worker}', attempt={token_attempt}, gen={:?}), active=(worker='{active_worker_id}', attempt={active_attempt}, gen={active_generation})",
                    claims.dispatch_generation
                ))));
            }
            if let Some(pw) = payload_worker_id.map(str::trim).filter(|s| !s.is_empty()) {
                if pw != token_worker {
                    return Err(ApiError(CoreError::Conflict(format!(
                        "stale job lease worker for '{job_id}': payload worker '{pw}' != active '{token_worker}'"
                    ))));
                }
            }
            if let Some(pa) = payload_attempt {
                if pa != active_attempt {
                    return Err(ApiError(CoreError::Conflict(format!(
                        "stale job attempt for '{job_id}': payload attempt {pa} != active {active_attempt}"
                    ))));
                }
            }
            Ok(VerifiedLeaseOwner {
                worker_id: token_worker.to_string(),
                attempt: token_attempt,
                dispatch_generation: active_generation,
            })
        }
        WorkerCallerAuth::ControlSecret => {
            let pw = payload_worker_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ApiError(CoreError::Conflict(format!(
                        "worker_id is required on ControlSecret lease callbacks for '{job_id}'"
                    )))
                })?;
            if pw != active_worker_id {
                return Err(ApiError(CoreError::Conflict(format!(
                    "stale worker lease for '{job_id}': caller worker '{pw}' != active '{active_worker_id}'"
                ))));
            }
            let pa = payload_attempt.ok_or_else(|| {
                ApiError(CoreError::Conflict(format!(
                    "attempt is required on ControlSecret lease callbacks for '{job_id}'"
                )))
            })?;
            if pa != active_attempt {
                return Err(ApiError(CoreError::Conflict(format!(
                    "stale job attempt for '{job_id}': caller attempt {pa} != active {active_attempt}"
                ))));
            }
            Ok(VerifiedLeaseOwner {
                worker_id: active_worker_id.to_string(),
                attempt: active_attempt,
                dispatch_generation: active_generation,
            })
        }
    }
}
