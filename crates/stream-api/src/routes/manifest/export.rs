//! Manifest export, revision history, runtime policy inspection, and diff helpers.

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use stream_core::{
    AuthMode, JobQueueAttachmentSpec, ManifestMetadata, MetadataStoreAttachmentSpec,
    PlatformManifestSpec, PlatformManifestV1, RuntimePolicySnapshot, SecretsKmsAttachmentSpec,
    StorageProfileManifestSpec, TenantQuotaSpec, TenantScope, MANIFEST_API_VERSION, MANIFEST_KIND,
};

use crate::error::ApiError;
use crate::state::{authorize_admin_or_request, require_admin_access};
use crate::AppState;

use super::{ManifestExportQuery, ManifestRevisionSummary};

/// `GET /v1/admin/manifest` exports the currently active platform manifest (with all secrets redacted).
pub async fn get_active_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ManifestExportQuery>,
) -> Result<Response, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "export platform manifest")?;

    let active = build_effective_redacted_manifest(&state).await?;
    let wants_json = query
        .format
        .as_deref()
        .is_some_and(|f| f.eq_ignore_ascii_case("json"))
        || headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|a| a.contains("application/json") && !a.contains("yaml"));

    if wants_json {
        return Ok((StatusCode::OK, Json(active)).into_response());
    }
    let yaml = active.to_yaml()?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/yaml; charset=utf-8")],
        yaml,
    )
        .into_response())
}

/// `GET /v1/admin/manifest/revisions` lists immutable platform manifest revision history.
pub async fn list_revisions(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<Vec<ManifestRevisionSummary>>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "list platform manifest revisions")?;

    let records = state.metadata.list_deployment_manifests(50).await?;
    Ok(Json(records.into_iter().map(Into::into).collect()))
}

/// `POST /v1/admin/manifest/dry-run` validates and diffs a proposed manifest without mutating state.

/// `GET /v1/admin/runtime-policy` returns the active hot-reloadable runtime policy snapshot.
pub async fn get_runtime_policy(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<RuntimePolicySnapshot>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "read runtime policy")?;

    let snapshot = load_effective_runtime_policy(&state).await?;
    Ok(Json(snapshot.redacted()))
}


async fn export_live_storage_profiles(state: &AppState) -> Option<Vec<StorageProfileManifestSpec>> {
    let reg = state.storage_resolver.as_profile_registry()?;
    let admin_scope = TenantScope {
        tenant_id: None,
        subject: Some("manifest-export".into()),
        roles: vec!["admin".into()],
    };
    let profiles = reg.list_profiles(&admin_scope, false).await.ok()?;
    Some(
        profiles
            .into_iter()
            .map(|p| StorageProfileManifestSpec {
                id: p.id.clone(),
                tenant_id: p.tenant_id,
                provider: p.provider,
                bucket: p.bucket,
                endpoint: p.endpoint,
                region: p.region,
                account_id: None,
                public_base_url: p.public_base_url,
                upload_mode: p.upload_mode,
                signed_url_ttl_secs: p.signed_url_ttl_secs,
                delete_raw_after_ready: p.delete_raw_after_ready,
                is_default_upload: p.is_default_upload,
                enabled: p.enabled,
                edge_delivery: p.edge_delivery,
                secret_ref: Some(format!("secret://profile/{}", p.id)),
                access_key_id: None,
                secret_access_key: None,
            })
            .collect(),
    )
}

pub(super) async fn build_effective_redacted_manifest(
    state: &AppState,
) -> Result<PlatformManifestV1, ApiError> {
    let policy = load_effective_runtime_policy(state).await?;
    let live_profiles = export_live_storage_profiles(state).await;
    let live_quotas = state.metadata.list_tenant_quotas().await?;
    let exported_quotas = if live_quotas.is_empty() {
        None
    } else {
        Some(live_quotas.iter().map(TenantQuotaSpec::from).collect())
    };

    if let Some(active) = state.metadata.get_active_deployment_manifest().await? {
        if let Ok(mut parsed) = PlatformManifestV1::parse_yaml_or_json(&active.manifest_yaml) {
            parsed.spec.compute = policy.dispatch.redacted();
            parsed.spec.auth_idp = policy.auth.clone();
            parsed.spec.media_defaults = policy.media.clone();
            parsed.spec.abr_player = policy.abr_player.clone();
            parsed.spec.retention = policy.retention.clone();
            parsed.spec.security = policy.security.clone();
            parsed.spec.observability = policy.observability.clone();
            parsed.spec.edge_delivery = policy.edge_delivery.clone();
            if let Some(profiles) = live_profiles {
                parsed.spec.storage_profiles = profiles;
            }
            if exported_quotas.is_some() {
                parsed.spec.quotas = exported_quotas;
            }
            if let Some(ref mut dt) = parsed.spec.distributed_transcode {
                dt.enabled = Some(policy.media.distributed_chunking);
                dt.split_min_secs = Some(policy.media.distributed_split_min_secs);
            }
            if let Some(ref mut pp) = parsed.spec.playback_plane {
                if let Ok(mode) = policy.auth.mode.trim().parse::<AuthMode>() {
                    pp.auth_mode = Some(mode);
                }
                if pp.cookie_enabled.is_some() {
                    pp.cookie_enabled = Some(policy.abr_player.cookie_enabled);
                }
                if pp.suppress_unsigned_direct_urls.is_some() {
                    pp.suppress_unsigned_direct_urls = Some(!policy.abr_player.direct_segment_uris);
                }
            }
            return Ok(parsed.redacted());
        }
    }

    let storage_profiles = live_profiles.unwrap_or_default();
    let db_provider = if state
        .config
        .database
        .url
        .trim()
        .to_ascii_lowercase()
        .starts_with("postgres")
    {
        "postgres"
    } else {
        "sqlite"
    };
    let mut dispatch = policy.dispatch.redacted();
    if dispatch.topology.trim().is_empty() {
        dispatch.topology = state.config.server.mode.as_str().to_string();
    }
    let manifest = PlatformManifestV1 {
        api_version: MANIFEST_API_VERSION.to_string(),
        kind: MANIFEST_KIND.to_string(),
        metadata: ManifestMetadata {
            name: "runtime-derived".to_string(),
            environment: Some("live".to_string()),
            ..Default::default()
        },
        spec: PlatformManifestSpec {
            compute: dispatch,
            metadata_store: MetadataStoreAttachmentSpec {
                provider: db_provider.to_string(),
                max_connections: state.config.database.max_connections,
                read_replica_url_secret: None,
            },
            job_queue: JobQueueAttachmentSpec {
                provider: "sql_poll".to_string(),
                ..Default::default()
            },
            secrets_kms: SecretsKmsAttachmentSpec::default(),
            storage_profiles,
            auth_idp: policy.auth,
            media_defaults: policy.media,
            retention: policy.retention,
            abr_player: policy.abr_player,
            security: policy.security,
            observability: policy.observability,
            edge_delivery: policy.edge_delivery,
            playback_plane: None,
            distributed_transcode: None,
            quotas: exported_quotas,
        },
    };
    Ok(manifest.redacted())
}

pub(super) async fn load_effective_runtime_policy(
    state: &AppState,
) -> Result<RuntimePolicySnapshot, ApiError> {
    if let Some(persisted) = state.metadata.get_runtime_policy().await? {
        state.runtime_policy.set(persisted.clone()).await;
        return Ok(persisted);
    }
    Ok(state.runtime_policy.get().await)
}

pub(super) fn policy_from_deployment_manifest(
    current: &RuntimePolicySnapshot,
    manifest: &PlatformManifestV1,
) -> RuntimePolicySnapshot {
    let mut next = current.clone();
    let mut next_media = manifest.spec.media_defaults.clone();
    if manifest.spec.distributed_transcode.is_none()
        && !next_media.distributed_chunking
        && next_media.distributed_split_min_secs == 300
    {
        next_media.distributed_chunking = current.media.distributed_chunking;
        next_media.distributed_split_min_secs = current.media.distributed_split_min_secs;
    }
    if manifest.api_version.trim() == MANIFEST_API_VERSION && next_media.max_fps.is_none() {
        next_media.max_fps = current.media.max_fps;
    }
    if let Some(ref dt) = manifest.spec.distributed_transcode {
        if let Some(enabled) = dt.enabled {
            next_media.distributed_chunking = enabled;
        }
        if let Some(split_min_secs) = dt.split_min_secs {
            next_media.distributed_split_min_secs = split_min_secs;
        }
    }
    next.media = next_media;
    next.auth = manifest.spec.auth_idp.clone();
    next.dispatch = manifest.spec.compute.redacted();
    next.abr_player = manifest.spec.abr_player.clone();
    if manifest.api_version.trim() == MANIFEST_API_VERSION
        && manifest.spec.playback_plane.is_none()
        && next.abr_player.cookie_enabled
    {
        next.abr_player.cookie_enabled = current.abr_player.cookie_enabled;
    }
    next.retention = manifest.spec.retention.clone();
    next.security = manifest.spec.security.clone();
    next.observability = manifest.spec.observability.clone();
    next.edge_delivery = manifest.spec.edge_delivery.clone();
    if let Some(ref pp) = manifest.spec.playback_plane {
        if let Some(auth_mode) = pp.auth_mode {
            next.auth.mode = auth_mode.as_str().to_string();
        }
        if let Some(cookie_enabled) = pp.cookie_enabled {
            next.abr_player.cookie_enabled = cookie_enabled;
        }
        if let Some(suppress) = pp.suppress_unsigned_direct_urls {
            next.abr_player.direct_segment_uris = !suppress;
        }
    }
    next
}


pub(super) fn detect_restart_required_fields(
    state: &AppState,
    deployment: Option<&PlatformManifestV1>,
    runtime: Option<&stream_core::RuntimePolicyResource>,
) -> Vec<String> {
    let mut fields = Vec::new();
    let cfg = &state.config;
    if let Some(m) = deployment {
        let active_db = if cfg
            .database
            .url
            .trim()
            .to_ascii_lowercase()
            .starts_with("postgres")
        {
            "postgres"
        } else {
            "sqlite"
        };
        if !m
            .spec
            .metadata_store
            .provider
            .trim()
            .eq_ignore_ascii_case(active_db)
            || m.spec.metadata_store.max_connections != cfg.database.max_connections
        {
            fields.push("spec.metadata_store".to_string());
        }
        if !m
            .spec
            .job_queue
            .provider
            .trim()
            .eq_ignore_ascii_case(cfg.queue.backend.as_str())
        {
            fields.push("spec.job_queue.provider".to_string());
        }
        if !m
            .spec
            .secrets_kms
            .provider
            .trim()
            .eq_ignore_ascii_case(cfg.kms.provider.as_str())
        {
            fields.push("spec.secrets_kms.provider".to_string());
        }
        if m.spec.compute.topology.trim() != cfg.server.mode.as_str()
            && !m
                .spec
                .compute
                .topology
                .trim()
                .eq_ignore_ascii_case("embedded")
        {
            fields.push("spec.compute.topology".to_string());
        }
        if m.spec.observability.worker_metrics_listen_addr
            != cfg.observability.worker_metrics_listen_addr
        {
            fields.push("spec.observability.worker_metrics_listen_addr".to_string());
        }
        if let Some(ref pp) = m.spec.playback_plane {
            if pp.streams_rate_limit_rps.is_some() || pp.streams_rate_limit_burst.is_some() {
                fields.push("spec.playback_plane.streams_rate_limit".to_string());
            }
        }
    }
    if let Some(rp) = runtime {
        if rp.spec.observability.worker_metrics_listen_addr
            != cfg.observability.worker_metrics_listen_addr
        {
            fields.push("spec.observability.worker_metrics_listen_addr".to_string());
        }
        if let Some(ref pp) = rp.spec.playback_plane {
            if pp.streams_rate_limit_rps.is_some() || pp.streams_rate_limit_burst.is_some() {
                fields.push("spec.playback_plane.streams_rate_limit".to_string());
            }
        }
    }
    fields
}


pub(super) fn compute_batch_diff_items(
    current: &RuntimePolicySnapshot,
    next: &RuntimePolicySnapshot,
    policy_changed: bool,
    changed_profile_ids: &[String],
    prune_targets: &[String],
    changed_quota_ids: &[String],
) -> Vec<String> {
    let mut diffs = Vec::new();
    if !changed_profile_ids.is_empty() {
        diffs.push(format!(
            "storage_profiles changed: {}",
            changed_profile_ids.join(", ")
        ));
    }
    if !prune_targets.is_empty() {
        diffs.push(format!(
            "storage_profiles pruned: {}",
            prune_targets.join(", ")
        ));
    }
    if !changed_quota_ids.is_empty() {
        diffs.push(format!(
            "tenant_quotas changed: {}",
            changed_quota_ids.join(", ")
        ));
    }
    if policy_changed {
        if current.media != next.media {
            diffs.push("runtime_policy.media updated".to_string());
        }
        if current.auth != next.auth {
            diffs.push(format!(
                "runtime_policy.auth.mode: '{}' -> '{}'",
                current.auth.mode, next.auth.mode
            ));
        }
        if current.dispatch != next.dispatch {
            diffs.push(format!(
                "runtime_policy.dispatch: {}/{} -> {}/{}",
                current.dispatch.topology,
                current.dispatch.worker_executor,
                next.dispatch.topology,
                next.dispatch.worker_executor
            ));
        }
        if current.abr_player != next.abr_player {
            diffs.push("runtime_policy.abr_player updated".to_string());
        }
        if current.edge_delivery != next.edge_delivery {
            diffs.push("runtime_policy.edge_delivery updated".to_string());
        }
        if current.retention != next.retention {
            diffs.push("runtime_policy.retention updated".to_string());
        }
        if current.security != next.security {
            diffs.push("runtime_policy.security updated".to_string());
        }
        if current.observability != next.observability {
            diffs.push("runtime_policy.observability updated".to_string());
        }
    }
    diffs
}


pub(super) fn compute_manifest_diff(current: &PlatformManifestV1, next: &PlatformManifestV1) -> Vec<String> {
    let mut diffs = Vec::new();
    if current.spec.compute != next.spec.compute {
        diffs.push(format!(
            "compute: {}/{} -> {}/{}",
            current.spec.compute.topology,
            current.spec.compute.worker_executor,
            next.spec.compute.topology,
            next.spec.compute.worker_executor,
        ));
    }
    if current.spec.storage_profiles != next.spec.storage_profiles {
        diffs.push(format!(
            "storage_profiles: {} -> {} profile(s)",
            current.spec.storage_profiles.len(),
            next.spec.storage_profiles.len()
        ));
    }
    if current.spec.auth_idp != next.spec.auth_idp {
        diffs.push(format!(
            "auth_idp.mode: '{}' -> '{}'",
            current.spec.auth_idp.mode, next.spec.auth_idp.mode
        ));
    }
    if current.spec.media_defaults != next.spec.media_defaults {
        diffs.push("media_defaults updated".to_string());
    }
    if next.spec.distributed_transcode.is_some()
        && current.spec.distributed_transcode != next.spec.distributed_transcode
    {
        diffs.push("distributed_transcode updated".to_string());
    }
    if next.spec.playback_plane.is_some() && current.spec.playback_plane != next.spec.playback_plane
    {
        diffs.push("playback_plane updated".to_string());
    }
    if let Some(ref next_quotas) = next.spec.quotas {
        if current.spec.quotas.as_ref() != Some(next_quotas) {
            diffs.push(format!("quotas: {} tenant rule(s)", next_quotas.len()));
        }
    }
    if diffs.is_empty() {
        diffs.push("no effective configuration changes".to_string());
    }
    diffs
}
