//! Declarative Pluggable-Box Control-Plane Manifest endpoints (`/v1/admin/manifest*`).
//!
//! Enforces DRY, strict admin authorization, secret redaction (`secret://profile/<id>`),
//! zero-mutation dry-run validation, atomic DB revisions, and immutable rollback history.

mod apply;
mod export;
mod reconcile;

use axum::routing::{get, post};
use axum::Router;
use serde::{Deserialize, Serialize};
use stream_core::{DeploymentManifestRecord, PlatformManifestV1, RuntimePolicySnapshot};

use crate::AppState;

pub use apply::{apply_manifest, batch_manifests, dry_run_manifest, rollback_manifest};
pub use export::{get_active_manifest, get_runtime_policy, list_revisions};

pub(super) const MANIFEST_APPLY_LOCK_KEY: i64 = 0x5653_534d_414e_4946;

/// Query options for `GET /v1/admin/manifest`.
#[derive(Debug, Default, Deserialize)]
pub struct ManifestExportQuery {
    pub format: Option<String>,
}

/// Query options for `POST /v1/admin/manifests/batch`.
#[derive(Debug, Default, Deserialize)]
pub struct ManifestBatchQuery {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub prune: bool,
    #[serde(default)]
    pub force_prune: bool,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

/// Response returned by `POST /v1/admin/manifests/batch`.
#[derive(Debug, Serialize)]
pub struct ManifestBatchResponse {
    pub dry_run: bool,
    pub applied_resources: usize,
    pub storage_profiles_reconciled: Vec<String>,
    pub storage_profiles_pruned: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tenant_quotas_reconciled: Vec<String>,
    pub runtime_policy: Option<RuntimePolicySnapshot>,
    pub revision: Option<ManifestRevisionSummary>,
    pub warnings: Vec<String>,
    pub diff_summary: Vec<String>,
    pub redacted_yaml: String,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restart_required_fields: Vec<String>,
}

/// Body accepted by `POST /v1/admin/manifest/dry-run` and `POST /v1/admin/manifest/apply`.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum ManifestInputBody {
    Wrapped { manifest: String },
    Structured(Box<PlatformManifestV1>),
}

/// Summary metadata returned for manifest revisions and apply operations.
#[derive(Debug, Serialize)]
pub struct ManifestRevisionSummary {
    pub version: i64,
    pub checksum_sha256: String,
    pub applied_by: Option<String>,
    pub applied_at: String,
    pub status: String,
}

#[derive(Debug, Serialize)]
pub struct ManifestApplyResponse {
    pub revision: ManifestRevisionSummary,
    pub manifest: PlatformManifestV1,
    pub redacted_yaml: String,
    pub diff_summary: Vec<String>,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restart_required_fields: Vec<String>,
}

impl From<DeploymentManifestRecord> for ManifestRevisionSummary {
    fn from(r: DeploymentManifestRecord) -> Self {
        Self {
            version: r.version,
            checksum_sha256: r.checksum_sha256,
            applied_by: r.applied_by,
            applied_at: r.applied_at.to_rfc3339(),
            status: r.status,
        }
    }
}

/// Registers `/v1/admin/manifest*` and `/v1/admin/runtime-policy` routes.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/manifest", get(get_active_manifest))
        .route("/v1/admin/manifest/revisions", get(list_revisions))
        .route("/v1/admin/manifest/dry-run", post(dry_run_manifest))
        .route("/v1/admin/manifest/apply", post(apply_manifest))
        .route("/v1/admin/manifests/batch", post(batch_manifests))
        .route(
            "/v1/admin/manifest/rollback/{version}",
            post(rollback_manifest),
        )
        .route("/v1/admin/runtime-policy", get(get_runtime_policy))
}

