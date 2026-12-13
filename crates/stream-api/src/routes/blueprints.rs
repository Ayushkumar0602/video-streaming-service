//! Dynamic zero-secret deployment blueprint generator (`GET /v1/admin/blueprints/{target}`).

use std::collections::HashSet;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use stream_core::{CoreError, DatabaseBackendKind, StorageBackendKind, TenantScope};

use crate::error::ApiError;
use crate::state::{authorize_admin_or_request, require_admin_access};
use crate::AppState;

const DEFAULT_API_IMAGE: &str = "stream-server:control-plane";
const DEFAULT_PLAYBACK_IMAGE: &str = "stream-server:playback";
const DEFAULT_WORKER_IMAGE: &str = "stream-server:worker";
const MAX_IMAGE_REF_LEN: usize = 512;

/// Supported blueprint output targets for `GET /v1/admin/blueprints/{target}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlueprintTarget {
    Env,
    DockerCompose,
    K8sScaledJob,
    EcsFargate,
    Systemd,
    ThreePlaneEcs,
    ThreePlaneEks,
    ThreePlaneCompose,
    ExternalCustomWorker,
}

impl BlueprintTarget {
    fn parse(raw: &str) -> Result<Self, CoreError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "env" => Ok(Self::Env),
            "docker-compose" => Ok(Self::DockerCompose),
            "k8s-scaledjob" => Ok(Self::K8sScaledJob),
            "ecs-fargate" => Ok(Self::EcsFargate),
            "systemd" => Ok(Self::Systemd),
            "three-plane-ecs" => Ok(Self::ThreePlaneEcs),
            "three-plane-eks" => Ok(Self::ThreePlaneEks),
            "three-plane-compose" => Ok(Self::ThreePlaneCompose),
            "external-custom-worker" => Ok(Self::ExternalCustomWorker),
            other => Err(CoreError::Validation(format!(
                "unsupported blueprint target '{other}' (expected one of: env, docker-compose, k8s-scaledjob, ecs-fargate, systemd, three-plane-ecs, three-plane-eks, three-plane-compose, external-custom-worker)"
            ))),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::DockerCompose => "docker-compose",
            Self::K8sScaledJob => "k8s-scaledjob",
            Self::EcsFargate => "ecs-fargate",
            Self::Systemd => "systemd",
            Self::ThreePlaneEcs => "three-plane-ecs",
            Self::ThreePlaneEks => "three-plane-eks",
            Self::ThreePlaneCompose => "three-plane-compose",
            Self::ExternalCustomWorker => "external-custom-worker",
        }
    }

    fn content_type(self) -> &'static str {
        match self {
            Self::Env | Self::Systemd => "text/plain; charset=utf-8",
            Self::DockerCompose
            | Self::K8sScaledJob
            | Self::ThreePlaneEks
            | Self::ThreePlaneCompose
            | Self::ExternalCustomWorker => "application/yaml; charset=utf-8",
            Self::EcsFargate | Self::ThreePlaneEcs => "application/json; charset=utf-8",
        }
    }

    fn filename(self) -> &'static str {
        match self {
            Self::Env => ".env.stream",
            Self::DockerCompose => "docker-compose.yml",
            Self::K8sScaledJob => "stream-k8s-scaledjob.yaml",
            Self::EcsFargate => "ecs-fargate-task-definitions.json",
            Self::Systemd => "stream-systemd.service",
            Self::ThreePlaneEcs => "three-plane-ecs-task-definitions.json",
            Self::ThreePlaneEks => "three-plane-eks.yaml",
            Self::ThreePlaneCompose => "docker-compose.three-plane.yml",
            Self::ExternalCustomWorker => "external-custom-worker.yaml",
        }
    }

    fn default_worker_mode(self) -> &'static str {
        match self {
            Self::K8sScaledJob
            | Self::EcsFargate
            | Self::ThreePlaneEcs
            | Self::ThreePlaneEks
            | Self::ExternalCustomWorker => "worker-once",
            Self::Env | Self::DockerCompose | Self::Systemd | Self::ThreePlaneCompose => "worker",
        }
    }
}

/// Query parameters accepted by `GET /v1/admin/blueprints/{target}`.
#[derive(Debug, Default, Deserialize)]
pub struct BlueprintQuery {
    pub db: Option<String>,
    pub topology: Option<String>,
    pub worker_mode: Option<String>,
    pub api_image: Option<String>,
    #[serde(default)]
    pub playback_image: Option<String>,
    pub worker_image: Option<String>,
    pub format: Option<String>,
}

/// Structured blueprint payload returned by `GET /v1/admin/blueprints/{target}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlueprintResponse {
    pub target: String,
    pub content_type: String,
    pub filename: String,
    pub topology: String,
    pub db: String,
    pub worker_mode: String,
    pub active_storage_target: String,
    pub storage_profile_ids: Vec<String>,
    pub content: String,
    pub instructions: Vec<String>,
}

struct BlueprintContext {
    target: BlueprintTarget,
    db: &'static str,
    topology: &'static str,
    worker_mode: &'static str,
    api_image: String,
    playback_image: String,
    worker_image: String,
    active_storage_target: String,
    storage_profile_ids: Vec<String>,
    storage_backend: &'static str,
    has_external_storage: bool,
    redirect_segments_to_public_url: bool,
    media_profiles: Vec<String>,
    encryption_mode: String,
    remux_if_compatible: bool,
    distributed_chunking: bool,
    distributed_split_min_secs: u64,
    max_fps: Option<u32>,
    auth_mode: String,
    direct_segment_uris: bool,
    accel: String,
    max_concurrent_jobs: usize,
    server_port: u16,
    streams_rate_limit_rps: u32,
    streams_rate_limit_burst: u32,
    public_expose_admin: bool,
    admin_listen_addr: Option<String>,
    service_name: String,
    queue_backend: String,
    kms_provider: String,
}

impl BlueprintContext {
    fn worker_cli_args(&self) -> Vec<&'static str> {
        if self.worker_mode == "worker-once" {
            vec!["--mode", "worker-once", "--claim-next"]
        } else {
            vec!["--mode", "worker"]
        }
    }

    fn worker_cli_flags_str(&self) -> &'static str {
        if self.worker_mode == "worker-once" {
            "--mode worker-once --claim-next"
        } else {
            "--mode worker"
        }
    }

    fn media_profiles_figment(&self) -> String {
        format!("[{}]", self.media_profiles.join(","))
    }

    fn storage_profiles_csv(&self) -> String {
        if self.storage_profile_ids.is_empty() {
            self.active_storage_target.clone()
        } else {
            self.storage_profile_ids.join(", ")
        }
    }
}

/// `GET /v1/admin/blueprints/{target}` renders zero-secret deployment blueprints
/// reflecting active storage profile IDs, database mode, and live runtime policy.
pub async fn get_blueprint(
    State(state): State<AppState>,
    AxumPath(target): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<BlueprintQuery>,
) -> Result<Response, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "generate deployment blueprints")?;

    let target = BlueprintTarget::parse(&target)?;
    let wants_raw = resolve_wants_raw(query.format.as_deref(), &headers)?;
    let ctx = build_blueprint_context(&state, target, &query).await?;
    let content = render_blueprint(&ctx)?;
    let instructions = build_instructions(&ctx);

    if wants_raw {
        return Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, target.content_type())],
            content,
        )
            .into_response());
    }

    Ok((
        StatusCode::OK,
        Json(BlueprintResponse {
            target: target.as_str().to_string(),
            content_type: target.content_type().to_string(),
            filename: target.filename().to_string(),
            topology: ctx.topology.to_string(),
            db: ctx.db.to_string(),
            worker_mode: ctx.worker_mode.to_string(),
            active_storage_target: ctx.active_storage_target,
            storage_profile_ids: ctx.storage_profile_ids,
            content,
            instructions,
        }),
    )
        .into_response())
}

fn resolve_wants_raw(format: Option<&str>, headers: &HeaderMap) -> Result<bool, ApiError> {
    if let Some(raw_fmt) = format {
        return match raw_fmt.trim().to_ascii_lowercase().as_str() {
            "raw" => Ok(true),
            "json" => Ok(false),
            other => Err(ApiError(CoreError::Validation(format!(
                "unsupported format '{other}' (expected 'json' or 'raw')"
            )))),
        };
    }

    let Some(accept) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) else {
        return Ok(false);
    };

    let mut wants_raw_media = false;
    let mut wants_json = false;
    for part in accept.split(',') {
        let media_type = part.split(';').next().unwrap_or("").trim();
        if media_type.eq_ignore_ascii_case("application/json") {
            wants_json = true;
        } else if media_type.eq_ignore_ascii_case("text/plain")
            || media_type.eq_ignore_ascii_case("application/yaml")
            || media_type.eq_ignore_ascii_case("text/yaml")
        {
            wants_raw_media = true;
        }
    }

    Ok(wants_raw_media && !wants_json)
}

async fn build_blueprint_context(
    state: &AppState,
    target: BlueprintTarget,
    query: &BlueprintQuery,
) -> Result<BlueprintContext, ApiError> {
    let db = parse_db_choice(query.db.as_deref(), state)?;
    let topology = parse_topology_choice(query.topology.as_deref())?;
    let worker_mode = parse_worker_mode_choice(query.worker_mode.as_deref(), target)?;
    let api_image = match query.api_image.as_deref() {
        Some(raw) => validate_image_ref("api_image", raw)?,
        None => DEFAULT_API_IMAGE.to_string(),
    };
    let playback_image = match query.playback_image.as_deref() {
        Some(raw) => validate_image_ref("playback_image", raw)?,
        None => DEFAULT_PLAYBACK_IMAGE.to_string(),
    };
    let worker_image = match query.worker_image.as_deref() {
        Some(raw) => validate_image_ref("worker_image", raw)?,
        None => DEFAULT_WORKER_IMAGE.to_string(),
    };

    let policy = if let Some(persisted) = state.metadata.get_runtime_policy().await? {
        state.runtime_policy.set(persisted.clone()).await;
        persisted
    } else {
        state.runtime_policy.get().await
    };

    let active_storage_target = state.storage_resolver.default_upload_location();
    let storage_status = state.storage_resolver.status();
    let admin_scope = TenantScope {
        tenant_id: None,
        subject: Some("admin-blueprints".to_string()),
        roles: vec!["admin".to_string()],
    };
    let profiles = match state.storage_resolver.as_profile_registry() {
        Some(registry) => registry
            .list_profiles(&admin_scope, false)
            .await
            .unwrap_or_default(),
        None => Vec::new(),
    };

    let mut storage_profile_ids = Vec::new();
    let mut seen_ids = HashSet::new();
    for profile in &profiles {
        if profile.enabled && seen_ids.insert(profile.id.clone()) {
            storage_profile_ids.push(profile.id.clone());
        }
    }
    for available in &storage_status.available_targets {
        if seen_ids.insert(available.clone()) {
            storage_profile_ids.push(available.clone());
        }
    }
    if !active_storage_target.is_empty() && seen_ids.insert(active_storage_target.clone()) {
        storage_profile_ids.push(active_storage_target.clone());
    }

    let has_external_storage = state.config.storage.backend != StorageBackendKind::Local
        || storage_status.r2.configured
        || profiles
            .iter()
            .any(|p| p.enabled && !p.provider.eq_ignore_ascii_case("local"))
        || storage_profile_ids
            .iter()
            .any(|id| !id.eq_ignore_ascii_case("local"));

    let media_profiles = if policy.media.profiles.is_empty() {
        state.config.transcoder.profiles.clone()
    } else {
        policy.media.profiles.clone()
    };

    Ok(BlueprintContext {
        target,
        db,
        topology,
        worker_mode,
        api_image,
        playback_image,
        worker_image,
        active_storage_target,
        storage_profile_ids,
        storage_backend: state.config.storage.backend.as_str(),
        has_external_storage,
        redirect_segments_to_public_url: state.config.storage.redirect_segments_to_public_url,
        media_profiles,
        encryption_mode: policy.media.encryption_mode,
        remux_if_compatible: policy.media.remux_if_compatible,
        distributed_chunking: policy.media.distributed_chunking,
        distributed_split_min_secs: policy.media.distributed_split_min_secs,
        max_fps: policy.media.max_fps,
        auth_mode: policy.auth.mode,
        direct_segment_uris: policy.abr_player.direct_segment_uris,
        accel: policy.dispatch.accel,
        max_concurrent_jobs: policy.dispatch.max_concurrent_jobs,
        server_port: state.config.server.port,
        streams_rate_limit_rps: state.config.server.streams_rate_limit_rps,
        streams_rate_limit_burst: state.config.server.streams_rate_limit_burst,
        public_expose_admin: state.config.security.public_expose_admin,
        admin_listen_addr: state.config.security.admin_listen_addr.clone(),
        service_name: state.config.observability.service_name.clone(),
        queue_backend: state.config.queue.backend.as_str().to_string(),
        kms_provider: state.config.kms.provider.as_str().to_string(),
    })
}

fn parse_db_choice(raw: Option<&str>, state: &AppState) -> Result<&'static str, ApiError> {
    match raw {
        None => Ok(match state.config.database.backend_kind() {
            Ok(DatabaseBackendKind::Postgres) => "postgres",
            Ok(DatabaseBackendKind::Sqlite) | Err(_) => "sqlite",
        }),
        Some(val) => match val.trim().to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" => Ok("postgres"),
            "sqlite" => Ok("sqlite"),
            other => Err(ApiError(CoreError::Validation(format!(
                "unsupported db '{other}' (expected 'postgres' or 'sqlite')"
            )))),
        },
    }
}

fn parse_topology_choice(raw: Option<&str>) -> Result<&'static str, ApiError> {
    match raw {
        None => Ok("split"),
        Some(val) => match val.trim().to_ascii_lowercase().as_str() {
            "split" => Ok("split"),
            "all" => Ok("all"),
            other => Err(ApiError(CoreError::Validation(format!(
                "unsupported topology '{other}' (expected 'split' or 'all')"
            )))),
        },
    }
}

fn parse_worker_mode_choice(
    raw: Option<&str>,
    target: BlueprintTarget,
) -> Result<&'static str, ApiError> {
    match raw {
        None => Ok(target.default_worker_mode()),
        Some(val) => match val.trim().to_ascii_lowercase().as_str() {
            "worker-once" | "worker_once" => Ok("worker-once"),
            "worker" => Ok("worker"),
            other => Err(ApiError(CoreError::Validation(format!(
                "unsupported worker_mode '{other}' (expected 'worker-once' or 'worker')"
            )))),
        },
    }
}

fn validate_image_ref(field: &str, raw: &str) -> Result<String, ApiError> {
    if raw.is_empty() || raw.len() > MAX_IMAGE_REF_LEN {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} must be between 1 and {MAX_IMAGE_REF_LEN} characters"
        ))));
    }
    if raw.starts_with('-') {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} must not start with '-'"
        ))));
    }
    if !raw
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':' | '/' | '@'))
    {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} contains invalid characters (allowed: ASCII alphanumeric, '.', '_', '-', ':', '/', '@')"
        ))));
    }
    Ok(raw.to_string())
}

fn render_blueprint(ctx: &BlueprintContext) -> Result<String, ApiError> {
    match ctx.target {
        BlueprintTarget::Env => Ok(render_env(ctx)),
        BlueprintTarget::DockerCompose => render_docker_compose(ctx),
        BlueprintTarget::K8sScaledJob => render_k8s_scaledjob(ctx),
        BlueprintTarget::EcsFargate => render_ecs_fargate(ctx),
        BlueprintTarget::Systemd => Ok(render_systemd(ctx)),
        BlueprintTarget::ThreePlaneEcs => render_three_plane_ecs(ctx),
        BlueprintTarget::ThreePlaneEks => render_three_plane_eks(ctx),
        BlueprintTarget::ThreePlaneCompose => render_three_plane_compose(ctx),
        BlueprintTarget::ExternalCustomWorker => render_external_custom_worker(ctx),
    }
}

fn build_instructions(ctx: &BlueprintContext) -> Vec<String> {
    let mut notes = vec![
        "Populate secret placeholders (${STREAM_MASTER_KEY}, ${STREAM_DATABASE_URL}, ${STREAM_ADMIN_BOOTSTRAP_TOKEN}) via your secret manager before starting processes.".to_string(),
        format!(
            "Active default storage target is '{}' (enabled profiles: {}). Apply declarative storage/policy updates anytime with: streamctl apply -f platform.yaml",
            ctx.active_storage_target,
            ctx.storage_profiles_csv()
        ),
    ];
    if ctx.has_external_storage && !ctx.redirect_segments_to_public_url {
        notes.push(
            "Consider setting STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL=true and verifying bucket CORS via `streamctl storage verify-playback` for direct edge delivery.".to_string(),
        );
    }
    match ctx.target {
        BlueprintTarget::Env => notes.push(
            "Split deployments source .env.control-plane for `stream-server --mode api` and .env.worker for worker nodes.".to_string(),
        ),
        BlueprintTarget::DockerCompose => notes.push(
            "Start the stack with `docker compose --env-file .env up -d`.".to_string(),
        ),
        BlueprintTarget::K8sScaledJob => notes.push(
            "Create the `stream-secrets` Kubernetes Secret first, then apply with `kubectl apply -f stream-k8s-scaledjob.yaml`.".to_string(),
        ),
        BlueprintTarget::EcsFargate => notes.push(
            "Register each task definition via `aws ecs register-task-definition` after substituting Secrets Manager ARNs and IAM role ARNs.".to_string(),
        ),
        BlueprintTarget::Systemd => notes.push(
            "Install unit files into `/etc/systemd/system/`, write `/etc/stream/stream.env` with `chmod 0600`, then run `systemctl daemon-reload && systemctl enable --now stream-control-plane`.".to_string(),
        ),
        BlueprintTarget::ThreePlaneEcs => notes.push(
            "Register `stream-control-plane`, `stream-playback`, and `stream-worker` ECS Fargate task definitions; pass matching KMS/master-key and playback-signing Secrets Manager ARNs to control-plane and playback, and only STREAM_WORKER_CONTROL_TOKEN_SECRET_ARN to workers.".to_string(),
        ),
        BlueprintTarget::ThreePlaneEks => notes.push(
            "Create `stream-secrets` and `stream-worker-secrets` in your cluster, then apply with `kubectl apply -f three-plane-eks.yaml`. Workers talk exclusively to `stream-control-plane` over HTTPS/HTTP without DB or master-key access.".to_string(),
        ),
        BlueprintTarget::ThreePlaneCompose => notes.push(
            "Start the hardened 3-plane stack (`stream-control-plane`, `stream-playback`, `stream-worker`) with `docker compose -f docker-compose.three-plane.yml --env-file .env up -d`.".to_string(),
        ),
        BlueprintTarget::ExternalCustomWorker => notes.push(
            "Run your external worker (such as `examples/custom-python-worker/worker.py`) with `STREAM_CONTROL_PLANE_URL` and `STREAM_WORKER_CONTROL_TOKEN`, and apply the `streamstudio.io/v1alpha2` manifest via `streamctl apply -f external-custom-worker.yaml`.".to_string(),
        ),
    }
    notes
}

fn render_env(ctx: &BlueprintContext) -> String {
    let mut out = String::new();
    out.push_str("# Stream Studio Deployment Environment Blueprint\n");
    out.push_str(&format!(
        "# Target: env | Topology: {} | Database: {} | Worker mode: {}\n",
        ctx.topology, ctx.db, ctx.worker_mode
    ));
    out.push_str(&format!(
        "# Active storage target: {} | Storage profiles: {}\n",
        ctx.active_storage_target,
        ctx.storage_profiles_csv()
    ));
    out.push_str(&format!(
        "# Runtime policy: profiles={} | encryption_mode={} | auth.mode={} | redirect_segments_to_public_url={}\n",
        ctx.media_profiles_figment(),
        ctx.encryption_mode,
        ctx.auth_mode,
        ctx.redirect_segments_to_public_url
    ));
    out.push_str(
        "# Reconcile storage profiles & runtime policy with: streamctl apply -f platform.yaml\n\n",
    );

    let db_example = if ctx.db == "postgres" {
        "# Example Postgres URL: postgres://stream:${STREAM_DB_PASSWORD}@localhost:5432/stream"
    } else {
        "# Example SQLite URL: sqlite:///data/stream.db?mode=rwc"
    };

    if ctx.topology == "all" {
        out.push_str("# === Single-Node (.env) — run: stream-server --mode all ===\n");
        out.push_str("STREAM_SERVER__MODE=all\n");
        out.push_str(&format!("STREAM_SERVER__PORT={}\n", ctx.server_port));
        out.push_str("STREAM_MASTER_KEY=${STREAM_MASTER_KEY}\n");
        out.push_str(&format!("{db_example}\n"));
        out.push_str("STREAM_DATABASE__URL=${STREAM_DATABASE_URL}\n");
        out.push_str("STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN=${STREAM_ADMIN_BOOTSTRAP_TOKEN}\n");
        out.push_str(&format!(
            "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN={}\n",
            ctx.public_expose_admin
        ));
        if let Some(addr) = &ctx.admin_listen_addr {
            out.push_str(&format!("STREAM_SECURITY__ADMIN_LISTEN_ADDR={addr}\n"));
        }
        out.push_str(&format!(
            "STREAM_STORAGE__BACKEND={}\n",
            ctx.storage_backend
        ));
        out.push_str(&format!(
            "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL={}\n",
            ctx.redirect_segments_to_public_url
        ));
        out.push_str(&format!(
            "STREAM_TRANSCODER__PROFILES={}\n",
            ctx.media_profiles_figment()
        ));
        out.push_str(&format!(
            "STREAM_TRANSCODER__ENCRYPTION_MODE={}\n",
            ctx.encryption_mode
        ));
        out.push_str(&format!(
            "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE={}\n",
            ctx.remux_if_compatible
        ));
        out.push_str(&format!("STREAM_TRANSCODER__ACCEL={}\n", ctx.accel));
        out.push_str(&format!(
            "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS={}\n",
            ctx.max_concurrent_jobs
        ));
        out.push_str(&format!("STREAM_AUTH__MODE={}\n", ctx.auth_mode));
        if ctx.auth_mode == "jwt" {
            out.push_str("STREAM_AUTH__JWT_HS256_SECRET=${STREAM_JWT_HS256_SECRET}\n");
        }
        if ctx.has_external_storage {
            out.push_str("# Object storage profile secrets live encrypted in DB via STREAM_MASTER_KEY (managed by `streamctl apply`).\n");
        }
        out.push_str(&format!(
            "STREAM_OBSERVABILITY__SERVICE_NAME={}\n",
            ctx.service_name
        ));
        return out;
    }

    out.push_str("# === Control-Plane (.env.control-plane) — run: stream-server --mode api ===\n");
    out.push_str("STREAM_SERVER__MODE=api\n");
    out.push_str(&format!("STREAM_SERVER__PORT={}\n", ctx.server_port));
    out.push_str("STREAM_MASTER_KEY=${STREAM_MASTER_KEY}\n");
    out.push_str(&format!("{db_example}\n"));
    out.push_str("STREAM_DATABASE__URL=${STREAM_DATABASE_URL}\n");
    out.push_str("STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN=${STREAM_ADMIN_BOOTSTRAP_TOKEN}\n");
    out.push_str(&format!(
        "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN={}\n",
        ctx.public_expose_admin
    ));
    if let Some(addr) = &ctx.admin_listen_addr {
        out.push_str(&format!("STREAM_SECURITY__ADMIN_LISTEN_ADDR={addr}\n"));
    }
    out.push_str(&format!(
        "STREAM_STORAGE__BACKEND={}\n",
        ctx.storage_backend
    ));
    out.push_str(&format!(
        "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL={}\n",
        ctx.redirect_segments_to_public_url
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__PROFILES={}\n",
        ctx.media_profiles_figment()
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__ENCRYPTION_MODE={}\n",
        ctx.encryption_mode
    ));
    out.push_str(&format!("STREAM_AUTH__MODE={}\n", ctx.auth_mode));
    if ctx.auth_mode == "jwt" {
        out.push_str("STREAM_AUTH__JWT_HS256_SECRET=${STREAM_JWT_HS256_SECRET}\n");
    }
    out.push_str(&format!(
        "STREAM_OBSERVABILITY__SERVICE_NAME={}-api\n\n",
        ctx.service_name
    ));

    out.push_str(&format!(
        "# === Worker (.env.worker) — run: stream-server {} ===\n",
        ctx.worker_cli_flags_str()
    ));
    out.push_str(&format!("STREAM_SERVER__MODE={}\n", ctx.worker_mode));
    if ctx.worker_mode == "worker-once" {
        out.push_str("STREAM_CLAIM_NEXT=true\n");
    }
    out.push_str("STREAM_MASTER_KEY=${STREAM_MASTER_KEY}\n");
    out.push_str("STREAM_DATABASE__URL=${STREAM_DATABASE_URL}\n");
    out.push_str(&format!(
        "STREAM_STORAGE__BACKEND={}\n",
        ctx.storage_backend
    ));
    out.push_str(&format!(
        "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL={}\n",
        ctx.redirect_segments_to_public_url
    ));
    out.push_str(&format!("STREAM_TRANSCODER__ACCEL={}\n", ctx.accel));
    out.push_str(&format!(
        "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS={}\n",
        ctx.max_concurrent_jobs
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__PROFILES={}\n",
        ctx.media_profiles_figment()
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__ENCRYPTION_MODE={}\n",
        ctx.encryption_mode
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE={}\n",
        ctx.remux_if_compatible
    ));
    out.push_str("STREAM_TRANSCODER__RAW_STAGING_DIR=/data/tmp\n");
    if ctx.has_external_storage {
        out.push_str("# Object storage profile credentials are decrypted from metadata DB via STREAM_MASTER_KEY.\n");
    }
    out.push_str(&format!(
        "STREAM_OBSERVABILITY__SERVICE_NAME={}-worker\n",
        ctx.service_name
    ));

    out
}

fn shared_env_json_map(
    ctx: &BlueprintContext,
    include_admin: bool,
) -> serde_json::Map<String, Value> {
    let mut env = serde_json::Map::new();
    let db_url = if ctx.db == "postgres" {
        "postgres://stream:${STREAM_DB_PASSWORD}@postgres:5432/stream"
    } else {
        "sqlite:///data/stream.db?mode=rwc"
    };
    env.insert("STREAM_MASTER_KEY".into(), json!("${STREAM_MASTER_KEY}"));
    env.insert("STREAM_DATABASE__URL".into(), json!(db_url));
    env.insert("STREAM_STORAGE__BACKEND".into(), json!(ctx.storage_backend));
    env.insert(
        "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL".into(),
        json!(ctx.redirect_segments_to_public_url.to_string()),
    );
    env.insert(
        "STREAM_TRANSCODER__PROFILES".into(),
        json!(ctx.media_profiles_figment()),
    );
    env.insert(
        "STREAM_TRANSCODER__ENCRYPTION_MODE".into(),
        json!(ctx.encryption_mode),
    );
    env.insert(
        "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE".into(),
        json!(ctx.remux_if_compatible.to_string()),
    );
    if include_admin {
        env.insert(
            "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN".into(),
            json!("${STREAM_ADMIN_BOOTSTRAP_TOKEN}"),
        );
        env.insert(
            "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN".into(),
            json!(ctx.public_expose_admin.to_string()),
        );
        env.insert("STREAM_AUTH__MODE".into(), json!(ctx.auth_mode));
        if ctx.auth_mode == "jwt" {
            env.insert(
                "STREAM_AUTH__JWT_HS256_SECRET".into(),
                json!("${STREAM_JWT_HS256_SECRET}"),
            );
        }
    }
    env
}

fn render_docker_compose(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let mut services = serde_json::Map::new();
    let port_mapping = format!("{}:{}", ctx.server_port, ctx.server_port);
    let health_cmd = format!("http://127.0.0.1:{}/healthz", ctx.server_port);

    let labels = json!({
        "io.streamstudio.active_storage_target": ctx.active_storage_target,
        "io.streamstudio.storage_profiles": ctx.storage_profiles_csv(),
    });

    if ctx.topology == "all" {
        let mut env = shared_env_json_map(ctx, true);
        env.insert("STREAM_SERVER__MODE".into(), json!("all"));
        env.insert(
            "STREAM_SERVER__PORT".into(),
            json!(ctx.server_port.to_string()),
        );
        env.insert("STREAM_TRANSCODER__ACCEL".into(), json!(ctx.accel));
        env.insert(
            "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS".into(),
            json!(ctx.max_concurrent_jobs.to_string()),
        );
        let mut svc = json!({
            "image": ctx.api_image,
            "build": {
                "context": ".",
                "dockerfile": "Dockerfile",
                "target": "all-in-one"
            },
            "command": ["--mode", "all"],
            "ports": [port_mapping],
            "environment": env,
            "volumes": ["stream_data:/data"],
            "networks": ["stream-net"],
            "labels": labels,
            "healthcheck": {
                "test": ["CMD", "curl", "-fsS", health_cmd],
                "interval": "15s",
                "timeout": "5s",
                "retries": 5
            },
            "restart": "unless-stopped"
        });
        if ctx.db == "postgres" {
            svc.as_object_mut().unwrap().insert(
                "depends_on".into(),
                json!({ "postgres": { "condition": "service_healthy" } }),
            );
        }
        services.insert("stream".into(), svc);
    } else {
        let mut api_env = shared_env_json_map(ctx, true);
        api_env.insert("STREAM_SERVER__MODE".into(), json!("api"));
        api_env.insert(
            "STREAM_SERVER__PORT".into(),
            json!(ctx.server_port.to_string()),
        );
        let mut api_svc = json!({
            "image": ctx.api_image,
            "build": {
                "context": ".",
                "dockerfile": "Dockerfile",
                "target": "control-plane"
            },
            "command": ["--mode", "api"],
            "ports": [port_mapping],
            "environment": api_env,
            "volumes": ["stream_data:/data"],
            "networks": ["stream-net"],
            "labels": labels.clone(),
            "healthcheck": {
                "test": ["CMD", "curl", "-fsS", health_cmd],
                "interval": "15s",
                "timeout": "5s",
                "retries": 5
            },
            "restart": "unless-stopped"
        });
        if ctx.db == "postgres" {
            api_svc.as_object_mut().unwrap().insert(
                "depends_on".into(),
                json!({ "postgres": { "condition": "service_healthy" } }),
            );
        }
        services.insert("control-plane".into(), api_svc);

        let mut worker_env = shared_env_json_map(ctx, false);
        worker_env.insert("STREAM_SERVER__MODE".into(), json!(ctx.worker_mode));
        if ctx.worker_mode == "worker-once" {
            worker_env.insert("STREAM_CLAIM_NEXT".into(), json!("true"));
        }
        worker_env.insert("STREAM_TRANSCODER__ACCEL".into(), json!(ctx.accel));
        worker_env.insert(
            "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS".into(),
            json!(ctx.max_concurrent_jobs.to_string()),
        );
        worker_env.insert(
            "STREAM_TRANSCODER__RAW_STAGING_DIR".into(),
            json!("/data/tmp"),
        );
        let worker_restart = if ctx.worker_mode == "worker-once" {
            "no"
        } else {
            "unless-stopped"
        };
        let mut worker_svc = json!({
            "image": ctx.worker_image,
            "build": {
                "context": ".",
                "dockerfile": "Dockerfile",
                "target": "worker"
            },
            "command": ctx.worker_cli_args(),
            "environment": worker_env,
            "volumes": ["stream_data:/data"],
            "networks": ["stream-net"],
            "labels": labels,
            "restart": worker_restart
        });
        if ctx.db == "postgres" {
            worker_svc.as_object_mut().unwrap().insert(
                "depends_on".into(),
                json!({ "postgres": { "condition": "service_healthy" } }),
            );
        }
        services.insert("worker".into(), worker_svc);
    }

    let mut volumes = serde_json::Map::new();
    volumes.insert("stream_data".into(), json!({}));

    if ctx.db == "postgres" {
        services.insert(
            "postgres".into(),
            json!({
                "image": "postgres:16-alpine",
                "environment": {
                    "POSTGRES_USER": "stream",
                    "POSTGRES_PASSWORD": "${STREAM_DB_PASSWORD}",
                    "POSTGRES_DB": "stream"
                },
                "volumes": ["postgres_data:/var/lib/postgresql/data"],
                "networks": ["stream-net"],
                "healthcheck": {
                    "test": ["CMD-SHELL", "pg_isready -U stream -d stream"],
                    "interval": "10s",
                    "timeout": "5s",
                    "retries": 5
                },
                "restart": "unless-stopped"
            }),
        );
        volumes.insert("postgres_data".into(), json!({}));
    }

    let doc = json!({
        "services": services,
        "networks": {
            "stream-net": {
                "driver": "bridge"
            }
        },
        "volumes": volumes
    });

    let yaml = serde_yaml::to_string(&doc).map_err(|err| {
        ApiError(CoreError::External(format!(
            "yaml serialization error: {err}"
        )))
    })?;
    let header = format!(
        "# Stream Studio Docker Compose Blueprint (topology: {}, db: {}, worker_mode: {})\n# Active storage target: {} | Profiles: {}\n# Apply runtime profiles/policy via: streamctl apply -f platform.yaml\n",
        ctx.topology,
        ctx.db,
        ctx.worker_mode,
        ctx.active_storage_target,
        ctx.storage_profiles_csv()
    );
    Ok(format!("{header}{yaml}"))
}

fn k8s_secret_env(name: &str, secret_key: &str) -> Value {
    json!({
        "name": name,
        "valueFrom": {
            "secretKeyRef": {
                "name": "stream-secrets",
                "key": secret_key
            }
        }
    })
}

fn k8s_policy_env(ctx: &BlueprintContext, include_admin: bool) -> Vec<Value> {
    let mut env = vec![
        k8s_secret_env("STREAM_MASTER_KEY", "master-key"),
        k8s_secret_env("STREAM_DATABASE__URL", "database-url"),
        json!({ "name": "STREAM_STORAGE__BACKEND", "value": ctx.storage_backend }),
        json!({
            "name": "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL",
            "value": ctx.redirect_segments_to_public_url.to_string()
        }),
        json!({ "name": "STREAM_TRANSCODER__PROFILES", "value": ctx.media_profiles_figment() }),
        json!({ "name": "STREAM_TRANSCODER__ENCRYPTION_MODE", "value": ctx.encryption_mode }),
        json!({
            "name": "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE",
            "value": ctx.remux_if_compatible.to_string()
        }),
    ];
    if include_admin {
        env.push(k8s_secret_env(
            "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN",
            "admin-bootstrap-token",
        ));
        env.push(json!({
            "name": "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN",
            "value": ctx.public_expose_admin.to_string()
        }));
        env.push(json!({ "name": "STREAM_AUTH__MODE", "value": ctx.auth_mode }));
        if ctx.auth_mode == "jwt" {
            env.push(k8s_secret_env(
                "STREAM_AUTH__JWT_HS256_SECRET",
                "jwt-hs256-secret",
            ));
        }
    }
    env
}

fn render_k8s_scaledjob(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let mut docs: Vec<Value> = Vec::new();
    let annotations = json!({
        "streamstudio.io/active-storage-target": ctx.active_storage_target,
        "streamstudio.io/storage-profiles": ctx.storage_profiles_csv()
    });

    if ctx.topology == "all" {
        let mut env = k8s_policy_env(ctx, true);
        env.push(json!({ "name": "STREAM_SERVER__MODE", "value": "all" }));
        env.push(json!({ "name": "STREAM_TRANSCODER__ACCEL", "value": ctx.accel }));
        docs.push(json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "stream-server",
                "labels": { "app": "stream-server", "component": "all-in-one" },
                "annotations": annotations
            },
            "spec": {
                "replicas": 1,
                "selector": { "matchLabels": { "app": "stream-server" } },
                "template": {
                    "metadata": { "labels": { "app": "stream-server" } },
                    "spec": {
                        "containers": [{
                            "name": "stream-server",
                            "image": ctx.api_image,
                            "args": ["--mode", "all"],
                            "ports": [{ "name": "http", "containerPort": ctx.server_port }],
                            "env": env,
                            "readinessProbe": {
                                "httpGet": { "path": "/healthz/ready", "port": "http" },
                                "initialDelaySeconds": 5,
                                "periodSeconds": 10
                            },
                            "livenessProbe": {
                                "httpGet": { "path": "/healthz/live", "port": "http" },
                                "initialDelaySeconds": 10,
                                "periodSeconds": 15
                            }
                        }]
                    }
                }
            }
        }));
        docs.push(json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "stream-server", "labels": { "app": "stream-server" } },
            "spec": {
                "selector": { "app": "stream-server" },
                "ports": [{ "name": "http", "port": 80, "targetPort": "http" }]
            }
        }));
    } else {
        let mut cp_env = k8s_policy_env(ctx, true);
        cp_env.push(json!({ "name": "STREAM_SERVER__MODE", "value": "api" }));
        cp_env.push(json!({
            "name": "STREAM_SERVER__PORT",
            "value": ctx.server_port.to_string()
        }));

        docs.push(json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "stream-control-plane",
                "labels": { "app": "stream-control-plane", "component": "control-plane" },
                "annotations": annotations.clone()
            },
            "spec": {
                "replicas": 2,
                "selector": { "matchLabels": { "app": "stream-control-plane" } },
                "template": {
                    "metadata": { "labels": { "app": "stream-control-plane" } },
                    "spec": {
                        "containers": [{
                            "name": "control-plane",
                            "image": ctx.api_image,
                            "args": ["--mode", "api"],
                            "ports": [{ "name": "http", "containerPort": ctx.server_port }],
                            "env": cp_env,
                            "readinessProbe": {
                                "httpGet": { "path": "/healthz/ready", "port": "http" },
                                "initialDelaySeconds": 5,
                                "periodSeconds": 10
                            },
                            "livenessProbe": {
                                "httpGet": { "path": "/healthz/live", "port": "http" },
                                "initialDelaySeconds": 10,
                                "periodSeconds": 15
                            }
                        }]
                    }
                }
            }
        }));

        docs.push(json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {
                "name": "stream-control-plane",
                "labels": { "app": "stream-control-plane" }
            },
            "spec": {
                "selector": { "app": "stream-control-plane" },
                "ports": [{ "name": "http", "port": ctx.server_port, "targetPort": "http" }]
            }
        }));

        let mut worker_env = k8s_policy_env(ctx, false);
        worker_env.push(json!({ "name": "STREAM_SERVER__MODE", "value": ctx.worker_mode }));
        if ctx.worker_mode == "worker-once" {
            worker_env.push(json!({ "name": "STREAM_CLAIM_NEXT", "value": "true" }));
        }
        worker_env.push(json!({ "name": "STREAM_TRANSCODER__ACCEL", "value": ctx.accel }));
        worker_env.push(json!({
            "name": "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS",
            "value": ctx.max_concurrent_jobs.to_string()
        }));

        if ctx.worker_mode == "worker-once" {
            let pod_template = json!({
                "metadata": {
                    "labels": { "app": "stream-worker", "component": "worker" },
                    "annotations": annotations.clone()
                },
                "spec": {
                    "restartPolicy": "Never",
                    "securityContext": {
                        "runAsNonRoot": true,
                        "runAsUser": 10001,
                        "fsGroup": 10001
                    },
                    "containers": [{
                        "name": "worker",
                        "image": ctx.worker_image,
                        "args": ["--mode", "worker-once", "--claim-next"],
                        "env": worker_env.clone()
                    }]
                }
            });

            if ctx.db == "postgres" {
                docs.push(json!({
                    "apiVersion": "keda.sh/v1alpha1",
                    "kind": "TriggerAuthentication",
                    "metadata": {
                        "name": "stream-keda-pg-auth",
                        "annotations": annotations.clone()
                    },
                    "spec": {
                        "secretTargetRef": [{
                            "parameter": "connection",
                            "name": "stream-secrets",
                            "key": "database-url"
                        }]
                    }
                }));
            }

            let trigger = if ctx.db == "postgres" {
                json!({
                    "type": "postgresql",
                    "metadata": {
                        "query": "SELECT COUNT(*)::int FROM jobs WHERE status = 'pending';",
                        "targetQueryValue": "1"
                    },
                    "authenticationRef": { "name": "stream-keda-pg-auth" }
                })
            } else {
                json!({
                    "type": "prometheus",
                    "metadata": {
                        "serverAddress": "http://prometheus-operated.monitoring.svc:9090",
                        "query": "sum(stream_jobs_queued)",
                        "threshold": "1"
                    }
                })
            };

            docs.push(json!({
                "apiVersion": "keda.sh/v1alpha1",
                "kind": "ScaledJob",
                "metadata": {
                    "name": "stream-worker-scaledjob",
                    "annotations": annotations.clone()
                },
                "spec": {
                    "pollingInterval": 10,
                    "successfulJobsHistoryLimit": 5,
                    "failedJobsHistoryLimit": 5,
                    "maxReplicaCount": 16,
                    "scalingStrategy": { "strategy": "accurate" },
                    "jobTargetRef": {
                        "backoffLimit": 2,
                        "template": pod_template.clone()
                    },
                    "triggers": [trigger]
                }
            }));

            docs.push(json!({
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {
                    "name": "stream-worker-job-template",
                    "annotations": annotations
                },
                "spec": {
                    "backoffLimit": 2,
                    "template": pod_template
                }
            }));
        } else {
            docs.push(json!({
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {
                    "name": "stream-worker",
                    "labels": { "app": "stream-worker", "component": "worker" },
                    "annotations": annotations
                },
                "spec": {
                    "replicas": 1,
                    "selector": { "matchLabels": { "app": "stream-worker" } },
                    "template": {
                        "metadata": { "labels": { "app": "stream-worker" } },
                        "spec": {
                            "containers": [{
                                "name": "worker",
                                "image": ctx.worker_image,
                                "args": ["--mode", "worker"],
                                "env": worker_env
                            }]
                        }
                    }
                }
            }));
        }
    }

    let mut rendered = format!(
        "# Stream Studio Kubernetes Blueprint (topology: {}, db: {}, worker_mode: {})\n# Active storage target: {} | Profiles: {}\n# Expected Secret `stream-secrets` keys: master-key (${{STREAM_MASTER_KEY}}), database-url (${{STREAM_DATABASE_URL}}), admin-bootstrap-token (${{STREAM_ADMIN_BOOTSTRAP_TOKEN}})\n",
        ctx.topology,
        ctx.db,
        ctx.worker_mode,
        ctx.active_storage_target,
        ctx.storage_profiles_csv()
    );
    for (idx, doc) in docs.iter().enumerate() {
        if idx > 0 {
            rendered.push_str("---\n");
        }
        let yaml = serde_yaml::to_string(doc).map_err(|err| {
            ApiError(CoreError::External(format!(
                "yaml serialization error: {err}"
            )))
        })?;
        rendered.push_str(&yaml);
    }
    Ok(rendered)
}

fn ecs_env_pairs(ctx: &BlueprintContext, mode: &str, include_admin: bool) -> Vec<Value> {
    let mut pairs = vec![
        json!({ "name": "STREAM_SERVER__MODE", "value": mode }),
        json!({ "name": "STREAM_STORAGE__BACKEND", "value": ctx.storage_backend }),
        json!({
            "name": "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL",
            "value": ctx.redirect_segments_to_public_url.to_string()
        }),
        json!({ "name": "STREAM_TRANSCODER__PROFILES", "value": ctx.media_profiles_figment() }),
        json!({ "name": "STREAM_TRANSCODER__ENCRYPTION_MODE", "value": ctx.encryption_mode }),
        json!({
            "name": "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE",
            "value": ctx.remux_if_compatible.to_string()
        }),
    ];
    if mode == "worker-once" {
        pairs.push(json!({ "name": "STREAM_CLAIM_NEXT", "value": "true" }));
    }
    if include_admin {
        pairs.push(json!({ "name": "STREAM_SERVER__PORT", "value": ctx.server_port.to_string() }));
        pairs.push(json!({
            "name": "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN",
            "value": ctx.public_expose_admin.to_string()
        }));
        pairs.push(json!({ "name": "STREAM_AUTH__MODE", "value": ctx.auth_mode }));
    } else {
        pairs.push(json!({ "name": "STREAM_TRANSCODER__ACCEL", "value": ctx.accel }));
        pairs.push(json!({
            "name": "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS",
            "value": ctx.max_concurrent_jobs.to_string()
        }));
    }
    pairs
}

fn ecs_secret_pairs(ctx: &BlueprintContext, include_admin: bool) -> Vec<Value> {
    let mut secrets = vec![
        json!({ "name": "STREAM_MASTER_KEY", "valueFrom": "${STREAM_MASTER_KEY_SECRET_ARN}" }),
        json!({ "name": "STREAM_DATABASE__URL", "valueFrom": "${STREAM_DATABASE_URL_SECRET_ARN}" }),
    ];
    if include_admin {
        secrets.push(json!({
            "name": "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN",
            "valueFrom": "${STREAM_ADMIN_BOOTSTRAP_TOKEN_SECRET_ARN}"
        }));
        if ctx.auth_mode == "jwt" {
            secrets.push(json!({
                "name": "STREAM_AUTH__JWT_HS256_SECRET",
                "valueFrom": "${STREAM_JWT_HS256_SECRET_ARN}"
            }));
        }
    }
    secrets
}

fn render_ecs_fargate(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let metadata = json!({
        "topology": ctx.topology,
        "db": ctx.db,
        "worker_mode": ctx.worker_mode,
        "active_storage_target": ctx.active_storage_target,
        "storage_profile_ids": ctx.storage_profile_ids,
        "media_profiles": ctx.media_profiles,
        "encryption_mode": ctx.encryption_mode,
        "auth_mode": ctx.auth_mode,
        "redirect_segments_to_public_url": ctx.redirect_segments_to_public_url,
    });

    let payload = if ctx.topology == "all" {
        json!({
            "metadata": metadata,
            "all_in_one_task_definition": {
                "family": "stream-server",
                "networkMode": "awsvpc",
                "requiresCompatibilities": ["FARGATE"],
                "cpu": "2048",
                "memory": "4096",
                "executionRoleArn": "${ECS_EXECUTION_ROLE_ARN}",
                "taskRoleArn": "${ECS_TASK_ROLE_ARN}",
                "containerDefinitions": [{
                    "name": "stream-server",
                    "image": ctx.api_image,
                    "essential": true,
                    "command": ["--mode", "all"],
                    "portMappings": [{ "containerPort": ctx.server_port, "protocol": "tcp" }],
                    "environment": ecs_env_pairs(ctx, "all", true),
                    "secrets": ecs_secret_pairs(ctx, true),
                    "healthCheck": {
                        "command": ["CMD-SHELL", format!("curl -fsS http://127.0.0.1:{}/healthz || exit 1", ctx.server_port)],
                        "interval": 15,
                        "timeout": 5,
                        "retries": 3
                    }
                }]
            }
        })
    } else {
        json!({
            "metadata": metadata,
            "control_plane_task_definition": {
                "family": "stream-control-plane",
                "networkMode": "awsvpc",
                "requiresCompatibilities": ["FARGATE"],
                "cpu": "512",
                "memory": "1024",
                "executionRoleArn": "${ECS_EXECUTION_ROLE_ARN}",
                "taskRoleArn": "${ECS_TASK_ROLE_ARN}",
                "containerDefinitions": [{
                    "name": "control-plane",
                    "image": ctx.api_image,
                    "essential": true,
                    "command": ["--mode", "api"],
                    "portMappings": [{ "containerPort": ctx.server_port, "protocol": "tcp" }],
                    "environment": ecs_env_pairs(ctx, "api", true),
                    "secrets": ecs_secret_pairs(ctx, true),
                    "healthCheck": {
                        "command": ["CMD-SHELL", format!("curl -fsS http://127.0.0.1:{}/healthz || exit 1", ctx.server_port)],
                        "interval": 15,
                        "timeout": 5,
                        "retries": 3
                    }
                }]
            },
            "worker_task_definition": {
                "family": "stream-worker",
                "networkMode": "awsvpc",
                "requiresCompatibilities": ["FARGATE"],
                "cpu": "2048",
                "memory": "4096",
                "executionRoleArn": "${ECS_EXECUTION_ROLE_ARN}",
                "taskRoleArn": "${ECS_TASK_ROLE_ARN}",
                "containerDefinitions": [{
                    "name": "worker",
                    "image": ctx.worker_image,
                    "essential": true,
                    "command": ctx.worker_cli_args(),
                    "environment": ecs_env_pairs(ctx, ctx.worker_mode, false),
                    "secrets": ecs_secret_pairs(ctx, false)
                }]
            }
        })
    };

    serde_json::to_string_pretty(&payload).map_err(|err| {
        ApiError(CoreError::External(format!(
            "json serialization error: {err}"
        )))
    })
}

fn render_systemd(ctx: &BlueprintContext) -> String {
    let mut out = String::new();
    out.push_str("# Stream Studio systemd Unit Blueprint\n");
    out.push_str(&format!(
        "# Topology: {} | Database: {} | Worker mode: {}\n",
        ctx.topology, ctx.db, ctx.worker_mode
    ));
    out.push_str(&format!(
        "# Active storage target: {} | Profiles: {}\n",
        ctx.active_storage_target,
        ctx.storage_profiles_csv()
    ));
    out.push_str(&format!(
        "# Runtime policy: profiles={} | encryption_mode={} | auth.mode={} | redirect_segments_to_public_url={}\n\n",
        ctx.media_profiles_figment(),
        ctx.encryption_mode,
        ctx.auth_mode,
        ctx.redirect_segments_to_public_url
    ));

    if ctx.topology == "all" {
        out.push_str("# === /etc/systemd/system/stream-server.service ===\n");
        out.push_str("[Unit]\n");
        out.push_str("Description=Stream Studio All-in-One Server\n");
        out.push_str("After=network-online.target\n");
        out.push_str("Wants=network-online.target\n\n");
        out.push_str("[Service]\n");
        out.push_str("Type=simple\n");
        out.push_str("User=stream\n");
        out.push_str("Group=stream\n");
        out.push_str("EnvironmentFile=/etc/stream/stream.env\n");
        out.push_str(
            "ExecStart=/usr/local/bin/stream-server --config /etc/stream/stream.toml --mode all\n",
        );
        out.push_str("Restart=on-failure\n");
        out.push_str("RestartSec=5s\n\n");
        out.push_str("[Install]\n");
        out.push_str("WantedBy=multi-user.target\n\n");
    } else {
        out.push_str("# === /etc/systemd/system/stream-control-plane.service ===\n");
        out.push_str("[Unit]\n");
        out.push_str("Description=Stream Studio Control Plane & Delivery API\n");
        out.push_str("After=network-online.target\n");
        out.push_str("Wants=network-online.target\n\n");
        out.push_str("[Service]\n");
        out.push_str("Type=simple\n");
        out.push_str("User=stream\n");
        out.push_str("Group=stream\n");
        out.push_str("EnvironmentFile=/etc/stream/stream.env\n");
        out.push_str(
            "ExecStart=/usr/local/bin/stream-server --config /etc/stream/stream.toml --mode api\n",
        );
        out.push_str("Restart=on-failure\n");
        out.push_str("RestartSec=5s\n\n");
        out.push_str("[Install]\n");
        out.push_str("WantedBy=multi-user.target\n\n");

        out.push_str("# === /etc/systemd/system/stream-worker.service ===\n");
        out.push_str("[Unit]\n");
        out.push_str("Description=Stream Studio Media Worker\n");
        out.push_str("After=network-online.target\n");
        out.push_str("Wants=network-online.target\n\n");
        out.push_str("[Service]\n");
        if ctx.worker_mode == "worker-once" {
            out.push_str("Type=oneshot\n");
        } else {
            out.push_str("Type=simple\n");
            out.push_str("Restart=on-failure\n");
            out.push_str("RestartSec=5s\n");
        }
        out.push_str("User=stream\n");
        out.push_str("Group=stream\n");
        out.push_str("EnvironmentFile=/etc/stream/stream.env\n");
        out.push_str(&format!(
            "ExecStart=/usr/local/bin/stream-server --config /etc/stream/stream.toml {}\n\n",
            ctx.worker_cli_flags_str()
        ));
        out.push_str("[Install]\n");
        out.push_str("WantedBy=multi-user.target\n\n");
    }

    out.push_str("# === /etc/stream/stream.env (chmod 0600, root:stream) ===\n");
    out.push_str(&format!("STREAM_SERVER__PORT={}\n", ctx.server_port));
    out.push_str("STREAM_MASTER_KEY=${STREAM_MASTER_KEY}\n");
    out.push_str("STREAM_DATABASE__URL=${STREAM_DATABASE_URL}\n");
    out.push_str("STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN=${STREAM_ADMIN_BOOTSTRAP_TOKEN}\n");
    out.push_str(&format!(
        "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN={}\n",
        ctx.public_expose_admin
    ));
    out.push_str(&format!(
        "STREAM_STORAGE__BACKEND={}\n",
        ctx.storage_backend
    ));
    out.push_str(&format!(
        "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL={}\n",
        ctx.redirect_segments_to_public_url
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__PROFILES={}\n",
        ctx.media_profiles_figment()
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__ENCRYPTION_MODE={}\n",
        ctx.encryption_mode
    ));
    out.push_str(&format!(
        "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE={}\n",
        ctx.remux_if_compatible
    ));
    out.push_str(&format!("STREAM_TRANSCODER__ACCEL={}\n", ctx.accel));
    out.push_str(&format!(
        "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS={}\n",
        ctx.max_concurrent_jobs
    ));
    out.push_str(&format!("STREAM_AUTH__MODE={}\n", ctx.auth_mode));
    if ctx.auth_mode == "jwt" {
        out.push_str("STREAM_AUTH__JWT_HS256_SECRET=${STREAM_JWT_HS256_SECRET}\n");
    }
    out
}

fn three_plane_v1alpha2_manifest_value(ctx: &BlueprintContext, worker_executor: &str) -> Value {
    let topology = match worker_executor {
        "ecs_task" => "ecs",
        "kubernetes_job" => "eks",
        "external_webhook" => "remote_worker",
        _ => "split",
    };
    let mut compute = json!({
        "topology": topology,
        "worker_executor": worker_executor,
        "accel": ctx.accel,
        "max_concurrent_jobs": ctx.max_concurrent_jobs,
    });
    if worker_executor == "ecs_task" {
        let obj = compute.as_object_mut().unwrap();
        obj.insert("ecs_cluster".into(), json!("${ECS_CLUSTER_NAME}"));
        obj.insert("ecs_task_definition".into(), json!("stream-worker"));
        obj.insert("ecs_launch_type".into(), json!("FARGATE"));
        obj.insert(
            "ecs_subnets".into(),
            json!(["${PRIVATE_SUBNET_A}", "${PRIVATE_SUBNET_B}"]),
        );
        obj.insert(
            "ecs_security_groups".into(),
            json!(["${WORKER_SECURITY_GROUP}"]),
        );
        obj.insert("worker_image".into(), json!(ctx.worker_image));
    } else if worker_executor == "kubernetes_job" {
        let obj = compute.as_object_mut().unwrap();
        obj.insert("k8s_namespace".into(), json!("stream"));
        obj.insert("worker_image".into(), json!(ctx.worker_image));
    } else if worker_executor == "external_webhook" {
        let obj = compute.as_object_mut().unwrap();
        obj.insert(
            "webhook_url".into(),
            json!("https://${WORKER_HTTP_HOST}/invoke"),
        );
        obj.insert("webhook_envelope_mode".into(), json!("signed_job_token"));
    }

    let mut media_defaults = json!({
        "profiles": ctx.media_profiles,
        "remux_if_compatible": ctx.remux_if_compatible,
        "encryption_mode": ctx.encryption_mode,
        "distributed_chunking": ctx.distributed_chunking,
        "distributed_split_min_secs": ctx.distributed_split_min_secs,
    });
    if let Some(fps) = ctx.max_fps {
        media_defaults
            .as_object_mut()
            .unwrap()
            .insert("max_fps".into(), json!(fps));
    }

    json!({
        "api_version": "streamstudio.io/v1alpha2",
        "kind": "DeploymentManifest",
        "metadata": {
            "name": format!("{}-three-plane", ctx.service_name),
            "environment": "production"
        },
        "spec": {
            "compute": compute,
            "metadata_store": {
                "provider": ctx.db,
                "max_connections": 32
            },
            "job_queue": {
                "provider": if ctx.queue_backend == "redis_streams" { "redis_streams" } else if ctx.queue_backend == "http_bridge" { "http_bridge" } else { "sql_poll" }
            },
            "secrets_kms": {
                "provider": if ctx.kms_provider == "local" { "local_aead" } else { ctx.kms_provider.as_str() },
                "key_ref": "secret://kms/master"
            },
            "auth_idp": {
                "mode": ctx.auth_mode
            },
            "media_defaults": media_defaults,
            "playback_plane": {
                "auth_mode": ctx.auth_mode,
                "cookie_enabled": true,
                "suppress_unsigned_direct_urls": !ctx.direct_segment_uris,
                "streams_rate_limit_rps": ctx.streams_rate_limit_rps,
                "streams_rate_limit_burst": ctx.streams_rate_limit_burst
            },
            "distributed_transcode": {
                "enabled": ctx.distributed_chunking,
                "split_min_secs": ctx.distributed_split_min_secs
            }
        }
    })
}

fn three_plane_queue_env_pairs(ctx: &BlueprintContext) -> Vec<Value> {
    let mut pairs = vec![json!({ "name": "STREAM_QUEUE__BACKEND", "value": ctx.queue_backend })];
    match ctx.queue_backend.as_str() {
        "redis_streams" => {
            pairs.push(
                json!({ "name": "STREAM_QUEUE__REDIS_URL", "value": "${STREAM_QUEUE_REDIS_URL}" }),
            );
        }
        "http_bridge" => {
            pairs.push(json!({ "name": "STREAM_QUEUE__BRIDGE_PUBLISH_URL", "value": "${STREAM_QUEUE_BRIDGE_PUBLISH_URL}" }));
            pairs.push(json!({ "name": "STREAM_QUEUE__BRIDGE_RECEIVE_URL", "value": "${STREAM_QUEUE_BRIDGE_RECEIVE_URL}" }));
        }
        _ => {}
    }
    pairs
}

fn three_plane_control_and_playback_env_pairs(
    ctx: &BlueprintContext,
    is_control_plane: bool,
) -> Vec<Value> {
    let mut pairs = vec![
        json!({ "name": "STREAM_SERVER__HOST", "value": "0.0.0.0" }),
        json!({ "name": "STREAM_SERVER__PORT", "value": ctx.server_port.to_string() }),
        json!({ "name": "STREAM_SERVER__CORS_ALLOWED_ORIGINS", "value": "${STREAM_CORS_ALLOWED_ORIGINS}" }),
        json!({ "name": "STREAM_SERVER__RATE_LIMIT_RPS", "value": "60" }),
        json!({ "name": "STREAM_STORAGE__BACKEND", "value": ctx.storage_backend }),
        json!({
            "name": "STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL",
            "value": ctx.redirect_segments_to_public_url.to_string()
        }),
        json!({ "name": "STREAM_SECURITY__HARDENED", "value": "true" }),
        json!({ "name": "STREAM_KMS__PROVIDER", "value": ctx.kms_provider }),
        json!({ "name": "STREAM_AUTH__MODE", "value": ctx.auth_mode }),
        json!({
            "name": "STREAM_OBSERVABILITY__SERVICE_NAME",
            "value": if is_control_plane {
                format!("{}-control-plane", ctx.service_name)
            } else {
                format!("{}-playback", ctx.service_name)
            }
        }),
    ];
    if ctx.auth_mode == "disabled" {
        pairs.push(
            json!({ "name": "STREAM_SECURITY__ALLOW_UNAUTHENTICATED_INGEST", "value": "true" }),
        );
        if !is_control_plane {
            pairs.push(
                json!({ "name": "STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN", "value": "true" }),
            );
        }
    }
    if ctx.auth_mode == "oidc" {
        pairs.push(
            json!({ "name": "STREAM_AUTH__OIDC_JWKS_URI", "value": "${STREAM_OIDC_JWKS_URI}" }),
        );
    }
    if ctx.kms_provider != "local" {
        pairs.push(json!({ "name": "STREAM_KMS__ENDPOINT", "value": "${STREAM_KMS_ENDPOINT}" }));
        pairs.push(json!({ "name": "STREAM_KMS__KEY_ID", "value": "${STREAM_KMS_KEY_ID}" }));
        if ctx.kms_provider == "vault_transit" {
            pairs.push(json!({ "name": "STREAM_KMS__VAULT_MOUNT", "value": "transit" }));
        } else if ctx.kms_provider == "aws_kms_http" {
            pairs.push(json!({ "name": "STREAM_KMS__AWS_REGION", "value": "${AWS_REGION}" }));
        }
    }
    if is_control_plane {
        pairs.extend(three_plane_queue_env_pairs(ctx));
        pairs
            .push(json!({ "name": "STREAM_SECURITY__ADMIN_LISTEN_ADDR", "value": "0.0.0.0:9090" }));
        pairs.push(json!({
            "name": "STREAM_SECURITY__PUBLIC_EXPOSE_ADMIN",
            "value": ctx.public_expose_admin.to_string()
        }));
        pairs.push(
            json!({ "name": "STREAM_TRANSCODER__PROFILES", "value": ctx.media_profiles_figment() }),
        );
        pairs.push(
            json!({ "name": "STREAM_TRANSCODER__ENCRYPTION_MODE", "value": ctx.encryption_mode }),
        );
        pairs.push(json!({
            "name": "STREAM_TRANSCODER__REMUX_IF_COMPATIBLE",
            "value": ctx.remux_if_compatible.to_string()
        }));
    } else {
        pairs.push(json!({
            "name": "STREAM_SERVER__STREAMS_RATE_LIMIT_RPS",
            "value": ctx.streams_rate_limit_rps.to_string()
        }));
        pairs.push(json!({
            "name": "STREAM_SERVER__STREAMS_RATE_LIMIT_BURST",
            "value": ctx.streams_rate_limit_burst.max(1).to_string()
        }));
    }
    pairs
}

fn three_plane_ecs_secrets(ctx: &BlueprintContext, is_control_plane: bool) -> Vec<Value> {
    let mut secrets = vec![
        json!({ "name": "STREAM_MASTER_KEY", "valueFrom": "${STREAM_MASTER_KEY_SECRET_ARN}" }),
        json!({ "name": "STREAM_DATABASE__URL", "valueFrom": "${STREAM_DATABASE_URL_SECRET_ARN}" }),
        json!({
            "name": "STREAM_AUTH__PLAYBACK_SIGNING_SECRET",
            "valueFrom": "${STREAM_PLAYBACK_SIGNING_SECRET_ARN}"
        }),
    ];
    if ctx.auth_mode == "jwt" {
        secrets.push(json!({
            "name": "STREAM_AUTH__JWT_HS256_SECRET",
            "valueFrom": "${STREAM_JWT_HS256_SECRET_ARN}"
        }));
    }
    if ctx.kms_provider == "vault_transit" {
        secrets.push(json!({
            "name": "VAULT_TOKEN",
            "valueFrom": "${VAULT_TOKEN_SECRET_ARN}"
        }));
    }
    if is_control_plane {
        secrets.push(json!({
            "name": "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN",
            "valueFrom": "${STREAM_ADMIN_BOOTSTRAP_TOKEN_SECRET_ARN}"
        }));
        secrets.push(json!({
            "name": "STREAM_WORKER_CONTROL_TOKEN",
            "valueFrom": "${STREAM_WORKER_CONTROL_TOKEN_SECRET_ARN}"
        }));
    }
    secrets
}

fn render_three_plane_ecs(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let worker_args: Vec<&str> = if ctx.worker_mode == "worker-once" {
        vec![
            "--config",
            "/etc/stream/stream.toml",
            "--mode",
            "worker-once",
            "--claim-next",
        ]
    } else {
        vec!["--config", "/etc/stream/stream.toml", "--mode", "worker"]
    };
    let mut cp_volumes = vec![json!({ "name": "tmp", "host": {} })];
    let mut cp_mounts =
        vec![json!({ "sourceVolume": "tmp", "containerPath": "/tmp", "readOnly": false })];
    if ctx.db == "sqlite" {
        cp_volumes.push(json!({ "name": "data", "host": {} }));
        cp_mounts
            .push(json!({ "sourceVolume": "data", "containerPath": "/data", "readOnly": false }));
    }
    let mut worker_env =
        vec![json!({ "name": "STREAM_CONTROL_PLANE_URL", "value": "${STREAM_CONTROL_PLANE_URL}" })];
    worker_env.extend(three_plane_queue_env_pairs(ctx));
    worker_env.extend([
        json!({ "name": "STREAM_TRANSCODER__ACCEL", "value": ctx.accel }),
        json!({ "name": "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS", "value": ctx.max_concurrent_jobs.to_string() }),
        json!({ "name": "STREAM_TRANSCODER__RAW_STAGING_DIR", "value": "/data/tmp" }),
        json!({ "name": "STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR", "value": "0.0.0.0:9091" }),
    ]);

    let metadata = json!({
        "target": "three-plane-ecs",
        "planes": ["control-plane", "playback", "worker"],
        "binaries": ["stream-control-plane", "stream-playback", "stream-worker"],
        "dockerfile_targets": ["control-plane", "playback", "worker"],
        "manifest_api_version": "streamstudio.io/v1alpha2",
        "db": ctx.db,
        "worker_mode": ctx.worker_mode,
        "active_storage_target": ctx.active_storage_target,
        "storage_profile_ids": ctx.storage_profile_ids,
        "queue_backend": ctx.queue_backend,
        "kms_provider": ctx.kms_provider,
    });

    let payload = json!({
        "metadata": metadata,
        "control_plane_task_definition": {
            "family": "stream-control-plane",
            "networkMode": "awsvpc",
            "requiresCompatibilities": ["FARGATE"],
            "cpu": "1024",
            "memory": "2048",
            "executionRoleArn": "${ECS_EXECUTION_ROLE_ARN}",
            "taskRoleArn": "${ECS_CONTROL_PLANE_TASK_ROLE_ARN}",
            "volumes": cp_volumes.clone(),
            "containerDefinitions": [{
                "name": "stream-control-plane",
                "image": ctx.api_image,
                "essential": true,
                "user": "10001:10001",
                "readonlyRootFilesystem": true,
                "command": ["--config", "/etc/stream/stream.toml"],
                "portMappings": [
                    { "containerPort": ctx.server_port, "protocol": "tcp" },
                    { "containerPort": 9090, "protocol": "tcp" }
                ],
                "mountPoints": cp_mounts.clone(),
                "environment": three_plane_control_and_playback_env_pairs(ctx, true),
                "secrets": three_plane_ecs_secrets(ctx, true),
                "healthCheck": {
                    "command": ["CMD", "stream-control-plane", "--healthcheck"],
                    "interval": 15,
                    "timeout": 5,
                    "retries": 3
                }
            }]
        },
        "playback_task_definition": {
            "family": "stream-playback",
            "networkMode": "awsvpc",
            "requiresCompatibilities": ["FARGATE"],
            "cpu": "512",
            "memory": "1024",
            "executionRoleArn": "${ECS_EXECUTION_ROLE_ARN}",
            "taskRoleArn": "${ECS_PLAYBACK_TASK_ROLE_ARN}",
            "volumes": cp_volumes,
            "containerDefinitions": [{
                "name": "stream-playback",
                "image": ctx.playback_image,
                "essential": true,
                "user": "10001:10001",
                "readonlyRootFilesystem": true,
                "command": ["--config", "/etc/stream/stream.toml"],
                "portMappings": [{ "containerPort": ctx.server_port, "protocol": "tcp" }],
                "mountPoints": cp_mounts,
                "environment": three_plane_control_and_playback_env_pairs(ctx, false),
                "secrets": three_plane_ecs_secrets(ctx, false),
                "healthCheck": {
                    "command": ["CMD", "stream-playback", "--healthcheck"],
                    "interval": 15,
                    "timeout": 5,
                    "retries": 3
                }
            }]
        },
        "worker_task_definition": {
            "family": "stream-worker",
            "networkMode": "awsvpc",
            "requiresCompatibilities": ["FARGATE"],
            "cpu": "2048",
            "memory": "4096",
            "ephemeralStorage": { "sizeInGiB": 50 },
            "executionRoleArn": "${ECS_EXECUTION_ROLE_ARN}",
            "taskRoleArn": "${ECS_WORKER_TASK_ROLE_ARN}",
            "volumes": [
                { "name": "tmp", "host": {} },
                { "name": "staging", "host": {} }
            ],
            "containerDefinitions": [{
                "name": "stream-worker",
                "image": ctx.worker_image,
                "essential": true,
                "user": "10001:10001",
                "readonlyRootFilesystem": true,
                "command": worker_args,
                "mountPoints": [
                    { "sourceVolume": "tmp", "containerPath": "/tmp", "readOnly": false },
                    { "sourceVolume": "staging", "containerPath": "/data/tmp", "readOnly": false }
                ],
                "environment": worker_env,
                "secrets": [
                    { "name": "STREAM_WORKER_CONTROL_TOKEN", "valueFrom": "${STREAM_WORKER_CONTROL_TOKEN_SECRET_ARN}" }
                ]
            }]
        },
        "manifest_v1alpha2_example": three_plane_v1alpha2_manifest_value(ctx, "ecs_task")
    });

    serde_json::to_string_pretty(&payload).map_err(|err| {
        ApiError(CoreError::External(format!(
            "json serialization error: {err}"
        )))
    })
}

fn three_plane_k8s_secret_env(secret_name: &str, env_name: &str, key: &str) -> Value {
    json!({
        "name": env_name,
        "valueFrom": {
            "secretKeyRef": {
                "name": secret_name,
                "key": key
            }
        }
    })
}

fn render_three_plane_eks(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let annotations = json!({
        "streamstudio.io/active-storage-target": ctx.active_storage_target,
        "streamstudio.io/storage-profiles": ctx.storage_profiles_csv(),
        "streamstudio.io/manifest-api-version": "streamstudio.io/v1alpha2"
    });
    let hardened_pod_sec = json!({
        "runAsNonRoot": true,
        "runAsUser": 10001,
        "runAsGroup": 10001,
        "fsGroup": 10001
    });
    let hardened_container_sec = json!({
        "allowPrivilegeEscalation": false,
        "readOnlyRootFilesystem": true,
        "capabilities": { "drop": ["ALL"] }
    });

    let mut cp_env: Vec<Value> = three_plane_control_and_playback_env_pairs(ctx, true);
    cp_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_MASTER_KEY",
        "master-key",
    ));
    cp_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_DATABASE__URL",
        "database-url",
    ));
    cp_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN",
        "admin-bootstrap-token",
    ));
    cp_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_AUTH__PLAYBACK_SIGNING_SECRET",
        "playback-signing-secret",
    ));
    cp_env.push(three_plane_k8s_secret_env(
        "stream-worker-secrets",
        "STREAM_WORKER_CONTROL_TOKEN",
        "worker-control-token",
    ));
    if ctx.auth_mode == "jwt" {
        cp_env.push(three_plane_k8s_secret_env(
            "stream-secrets",
            "STREAM_AUTH__JWT_HS256_SECRET",
            "jwt-hs256-secret",
        ));
    }
    if ctx.kms_provider == "vault_transit" {
        cp_env.push(three_plane_k8s_secret_env(
            "stream-secrets",
            "VAULT_TOKEN",
            "vault-token",
        ));
    }

    let mut pb_env: Vec<Value> = three_plane_control_and_playback_env_pairs(ctx, false);
    pb_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_MASTER_KEY",
        "master-key",
    ));
    pb_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_DATABASE__URL",
        "database-url",
    ));
    pb_env.push(three_plane_k8s_secret_env(
        "stream-secrets",
        "STREAM_AUTH__PLAYBACK_SIGNING_SECRET",
        "playback-signing-secret",
    ));
    if ctx.auth_mode == "jwt" {
        pb_env.push(three_plane_k8s_secret_env(
            "stream-secrets",
            "STREAM_AUTH__JWT_HS256_SECRET",
            "jwt-hs256-secret",
        ));
    }
    if ctx.kms_provider == "vault_transit" {
        pb_env.push(three_plane_k8s_secret_env(
            "stream-secrets",
            "VAULT_TOKEN",
            "vault-token",
        ));
    }

    let worker_args: Vec<&str> = if ctx.worker_mode == "worker-once" {
        vec![
            "--config",
            "/etc/stream/stream.toml",
            "--mode",
            "worker-once",
            "--claim-next",
        ]
    } else {
        vec!["--config", "/etc/stream/stream.toml", "--mode", "worker"]
    };
    let mut worker_env = vec![
        json!({ "name": "STREAM_CONTROL_PLANE_URL", "value": format!("http://stream-control-plane:{}", ctx.server_port) }),
        three_plane_k8s_secret_env(
            "stream-worker-secrets",
            "STREAM_WORKER_CONTROL_TOKEN",
            "worker-control-token",
        ),
    ];
    worker_env.extend(three_plane_queue_env_pairs(ctx));
    worker_env.extend([
        json!({ "name": "STREAM_TRANSCODER__ACCEL", "value": ctx.accel }),
        json!({ "name": "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS", "value": ctx.max_concurrent_jobs.to_string() }),
        json!({ "name": "STREAM_TRANSCODER__RAW_STAGING_DIR", "value": "/data/tmp" }),
        json!({ "name": "STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR", "value": "0.0.0.0:9091" }),
    ]);

    let mut cp_pb_mounts = vec![json!({ "name": "tmp", "mountPath": "/tmp" })];
    let mut cp_pb_volumes = vec![json!({ "name": "tmp", "emptyDir": { "sizeLimit": "128Mi" } })];
    if ctx.db == "sqlite" {
        cp_pb_mounts.push(json!({ "name": "data", "mountPath": "/data" }));
        cp_pb_volumes.push(json!({ "name": "data", "emptyDir": { "sizeLimit": "1Gi" } }));
    }

    let mut docs = vec![
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "stream-control-plane",
                "labels": { "app": "stream-control-plane", "app.kubernetes.io/part-of": "stream-studio", "component": "control-plane" },
                "annotations": annotations.clone()
            },
            "spec": {
                "replicas": 2,
                "selector": { "matchLabels": { "app": "stream-control-plane" } },
                "template": {
                    "metadata": { "labels": { "app": "stream-control-plane", "app.kubernetes.io/part-of": "stream-studio" } },
                    "spec": {
                        "securityContext": hardened_pod_sec.clone(),
                        "containers": [{
                            "name": "stream-control-plane",
                            "image": ctx.api_image,
                            "args": ["--config", "/etc/stream/stream.toml"],
                            "ports": [
                                { "name": "http", "containerPort": ctx.server_port },
                                { "name": "admin", "containerPort": 9090 }
                            ],
                            "env": cp_env,
                            "securityContext": hardened_container_sec.clone(),
                            "volumeMounts": cp_pb_mounts.clone(),
                            "readinessProbe": {
                                "httpGet": { "path": "/healthz/ready", "port": "http" },
                                "initialDelaySeconds": 5,
                                "periodSeconds": 10
                            },
                            "livenessProbe": {
                                "httpGet": { "path": "/healthz/live", "port": "http" },
                                "initialDelaySeconds": 10,
                                "periodSeconds": 15
                            }
                        }],
                        "volumes": cp_pb_volumes.clone()
                    }
                }
            }
        }),
        json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "stream-control-plane", "labels": { "app": "stream-control-plane" } },
            "spec": {
                "selector": { "app": "stream-control-plane" },
                "ports": [
                    { "name": "http", "port": ctx.server_port, "targetPort": "http" },
                    { "name": "admin", "port": 9090, "targetPort": "admin" }
                ]
            }
        }),
        json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "stream-playback",
                "labels": { "app": "stream-playback", "app.kubernetes.io/part-of": "stream-studio", "component": "playback" },
                "annotations": annotations.clone()
            },
            "spec": {
                "replicas": 2,
                "selector": { "matchLabels": { "app": "stream-playback" } },
                "template": {
                    "metadata": { "labels": { "app": "stream-playback", "app.kubernetes.io/part-of": "stream-studio" } },
                    "spec": {
                        "securityContext": hardened_pod_sec.clone(),
                        "containers": [{
                            "name": "stream-playback",
                            "image": ctx.playback_image,
                            "args": ["--config", "/etc/stream/stream.toml"],
                            "ports": [{ "name": "http", "containerPort": ctx.server_port }],
                            "env": pb_env,
                            "securityContext": hardened_container_sec.clone(),
                            "volumeMounts": cp_pb_mounts,
                            "readinessProbe": {
                                "httpGet": { "path": "/healthz/ready", "port": "http" },
                                "initialDelaySeconds": 5,
                                "periodSeconds": 10
                            },
                            "livenessProbe": {
                                "httpGet": { "path": "/healthz/live", "port": "http" },
                                "initialDelaySeconds": 10,
                                "periodSeconds": 15
                            }
                        }],
                        "volumes": cp_pb_volumes
                    }
                }
            }
        }),
        json!({
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": { "name": "stream-playback", "labels": { "app": "stream-playback" } },
            "spec": {
                "selector": { "app": "stream-playback" },
                "ports": [{ "name": "http", "port": ctx.server_port, "targetPort": "http" }]
            }
        }),
    ];

    let worker_pod_spec = json!({
        "restartPolicy": if ctx.worker_mode == "worker-once" { "Never" } else { "Always" },
        "securityContext": hardened_pod_sec,
        "containers": [{
            "name": "stream-worker",
            "image": ctx.worker_image,
            "args": worker_args,
            "ports": [{ "name": "worker-metrics", "containerPort": 9091 }],
            "env": worker_env,
            "securityContext": hardened_container_sec,
            "volumeMounts": [
                { "name": "tmp", "mountPath": "/tmp" },
                { "name": "staging", "mountPath": "/data/tmp" }
            ]
        }],
        "volumes": [
            { "name": "tmp", "emptyDir": { "sizeLimit": "256Mi" } },
            { "name": "staging", "emptyDir": { "sizeLimit": "10Gi" } }
        ]
    });

    if ctx.worker_mode == "worker-once" {
        if ctx.db == "postgres" {
            docs.push(json!({
                "apiVersion": "keda.sh/v1alpha1",
                "kind": "TriggerAuthentication",
                "metadata": { "name": "stream-keda-pg-auth", "annotations": annotations.clone() },
                "spec": {
                    "secretTargetRef": [{
                        "parameter": "connection",
                        "name": "stream-secrets",
                        "key": "database-url"
                    }]
                }
            }));
        }
        let trigger = if ctx.db == "postgres" {
            json!({
                "type": "postgresql",
                "metadata": {
                    "query": "SELECT COUNT(*)::int FROM jobs WHERE status = 'pending';",
                    "targetQueryValue": "1"
                },
                "authenticationRef": { "name": "stream-keda-pg-auth" }
            })
        } else {
            json!({
                "type": "prometheus",
                "metadata": {
                    "serverAddress": "http://prometheus-operated.monitoring.svc:9090",
                    "query": "sum(stream_jobs_queued)",
                    "threshold": "1"
                }
            })
        };
        docs.push(json!({
            "apiVersion": "keda.sh/v1alpha1",
            "kind": "ScaledJob",
            "metadata": { "name": "stream-worker-scaledjob", "annotations": annotations },
            "spec": {
                "pollingInterval": 10,
                "maxReplicaCount": 16,
                "scalingStrategy": { "strategy": "accurate" },
                "jobTargetRef": {
                    "backoffLimit": 2,
                    "template": {
                        "metadata": { "labels": { "app": "stream-worker", "app.kubernetes.io/part-of": "stream-studio" } },
                        "spec": worker_pod_spec
                    }
                },
                "triggers": [trigger]
            }
        }));
    } else {
        docs.push(json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": { "name": "stream-worker", "annotations": annotations },
            "spec": {
                "replicas": 1,
                "selector": { "matchLabels": { "app": "stream-worker" } },
                "template": {
                    "metadata": { "labels": { "app": "stream-worker", "app.kubernetes.io/part-of": "stream-studio" } },
                    "spec": worker_pod_spec
                }
            }
        }));
    }

    let manifest_yaml =
        serde_yaml::to_string(&three_plane_v1alpha2_manifest_value(ctx, "kubernetes_job"))
            .map_err(|err| {
                ApiError(CoreError::External(format!(
                    "yaml serialization error: {err}"
                )))
            })?;
    let commented_manifest = manifest_yaml
        .lines()
        .map(|l| format!("# {l}"))
        .collect::<Vec<_>>()
        .join("\n");

    let sqlite_note = if ctx.db == "sqlite" {
        "# NOTE: db=sqlite mounts a per-pod emptyDir at /data; use Postgres (or an RWX PVC with replicas=1) for multi-replica HA.\n"
    } else {
        ""
    };

    let mut rendered = format!(
        "# Stream Studio 3-Plane EKS Blueprint (db: {}, worker_mode: {}, queue: {}, kms: {})\n\
         # Binaries: stream-control-plane, stream-playback, stream-worker (Dockerfile targets: control-plane, playback, worker)\n\
         # Active storage target: {} | Profiles: {}\n\
         # Secrets: `stream-secrets` (master-key, database-url, admin-bootstrap-token, playback-signing-secret)\n\
         #          `stream-worker-secrets` (worker-control-token) -- workers receive ZERO DB/master-key secrets\n\
         {sqlite_note}\
         # Companion streamstudio.io/v1alpha2 manifest (`streamctl apply -f platform.yaml`):\n\
         {commented_manifest}\n",
        ctx.db,
        ctx.worker_mode,
        ctx.queue_backend,
        ctx.kms_provider,
        ctx.active_storage_target,
        ctx.storage_profiles_csv(),
    );
    for (idx, doc) in docs.iter().enumerate() {
        if idx > 0 {
            rendered.push_str("---\n");
        }
        let yaml = serde_yaml::to_string(doc).map_err(|err| {
            ApiError(CoreError::External(format!(
                "yaml serialization error: {err}"
            )))
        })?;
        rendered.push_str(&yaml);
    }
    Ok(rendered)
}

fn render_three_plane_compose(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let mut services = serde_json::Map::new();
    let cp_port = format!("{}:{}", ctx.server_port, ctx.server_port);
    let pb_port = format!("{}:{}", ctx.server_port.saturating_add(1), ctx.server_port);
    let labels = json!({
        "io.streamstudio.active_storage_target": ctx.active_storage_target,
        "io.streamstudio.storage_profiles": ctx.storage_profiles_csv(),
        "io.streamstudio.manifest_api_version": "streamstudio.io/v1alpha2",
    });

    let db_url = if ctx.db == "postgres" {
        "postgres://stream:${STREAM_DB_PASSWORD}@postgres:5432/stream"
    } else {
        "sqlite:///data/stream.db?mode=rwc"
    };

    if ctx.db == "postgres" {
        services.insert(
            "postgres".into(),
            json!({
                "image": "postgres:16-alpine",
                "read_only": true,
                "cap_drop": ["ALL"],
                "cap_add": ["CHOWN", "DAC_OVERRIDE", "FOWNER", "SETGID", "SETUID"],
                "security_opt": ["no-new-privileges:true"],
                "tmpfs": [
                    "/tmp:rw,noexec,nosuid,nodev,size=64m",
                    "/var/run/postgresql:rw,noexec,nosuid,nodev,size=16m"
                ],
                "environment": {
                    "POSTGRES_USER": "stream",
                    "POSTGRES_PASSWORD": "${STREAM_DB_PASSWORD}",
                    "POSTGRES_DB": "stream"
                },
                "volumes": ["pg_data:/var/lib/postgresql/data"],
                "healthcheck": {
                    "test": ["CMD-SHELL", "pg_isready -U stream -d stream"],
                    "interval": "10s",
                    "timeout": "5s",
                    "retries": 5
                },
                "networks": ["stream-net"],
                "restart": "unless-stopped"
            }),
        );
    }

    let mut cp_env = serde_json::Map::new();
    for pair in three_plane_control_and_playback_env_pairs(ctx, true) {
        let name = pair["name"].as_str().unwrap().to_string();
        let val = pair["value"].as_str().unwrap().to_string();
        cp_env.insert(name, json!(val));
    }
    cp_env.insert(
        "STREAM_SERVER__CORS_ALLOWED_ORIGINS".into(),
        json!("${STREAM_CORS_ALLOWED_ORIGINS:?set STREAM_CORS_ALLOWED_ORIGINS}"),
    );
    cp_env.insert(
        "STREAM_SERVER__RATE_LIMIT_RPS".into(),
        json!("${STREAM_RATE_LIMIT_RPS:-60}"),
    );
    cp_env.insert("STREAM_MASTER_KEY".into(), json!("${STREAM_MASTER_KEY}"));
    cp_env.insert("STREAM_DATABASE__URL".into(), json!(db_url));
    cp_env.insert(
        "STREAM_SECURITY__ADMIN_BOOTSTRAP_TOKEN".into(),
        json!("${STREAM_ADMIN_BOOTSTRAP_TOKEN}"),
    );
    cp_env.insert(
        "STREAM_AUTH__PLAYBACK_SIGNING_SECRET".into(),
        json!("${STREAM_PLAYBACK_SIGNING_SECRET}"),
    );
    cp_env.insert(
        "STREAM_WORKER_CONTROL_TOKEN".into(),
        json!("${STREAM_WORKER_CONTROL_TOKEN}"),
    );
    if ctx.auth_mode == "jwt" {
        cp_env.insert(
            "STREAM_AUTH__JWT_HS256_SECRET".into(),
            json!("${STREAM_JWT_HS256_SECRET}"),
        );
    }
    if ctx.kms_provider == "vault_transit" {
        cp_env.insert("VAULT_TOKEN".into(), json!("${VAULT_TOKEN}"));
    }

    let mut cp_svc = json!({
        "image": ctx.api_image,
        "build": { "context": ".", "dockerfile": "Dockerfile", "target": "control-plane" },
        "command": ["--config", "/etc/stream/stream.toml"],
        "read_only": true,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "tmpfs": ["/tmp:rw,noexec,nosuid,nodev,size=64m,mode=0700,uid=10001,gid=10001"],
        "ports": [cp_port, "127.0.0.1:9090:9090"],
        "environment": cp_env,
        "labels": labels.clone(),
        "healthcheck": {
            "test": ["CMD", "stream-control-plane", "--healthcheck"],
            "interval": "15s",
            "timeout": "5s",
            "retries": 5
        },
        "networks": ["stream-net"],
        "restart": "unless-stopped"
    });
    if ctx.db == "postgres" {
        cp_svc.as_object_mut().unwrap().insert(
            "depends_on".into(),
            json!({ "postgres": { "condition": "service_healthy" } }),
        );
    } else {
        cp_svc
            .as_object_mut()
            .unwrap()
            .insert("volumes".into(), json!(["stream_data:/data"]));
    }
    services.insert("control-plane".into(), cp_svc);

    let mut pb_env = serde_json::Map::new();
    for pair in three_plane_control_and_playback_env_pairs(ctx, false) {
        let name = pair["name"].as_str().unwrap().to_string();
        let val = pair["value"].as_str().unwrap().to_string();
        pb_env.insert(name, json!(val));
    }
    pb_env.insert(
        "STREAM_SERVER__CORS_ALLOWED_ORIGINS".into(),
        json!("${STREAM_CORS_ALLOWED_ORIGINS:?set STREAM_CORS_ALLOWED_ORIGINS}"),
    );
    pb_env.insert(
        "STREAM_SERVER__RATE_LIMIT_RPS".into(),
        json!("${STREAM_RATE_LIMIT_RPS:-60}"),
    );
    pb_env.insert("STREAM_MASTER_KEY".into(), json!("${STREAM_MASTER_KEY}"));
    pb_env.insert("STREAM_DATABASE__URL".into(), json!(db_url));
    pb_env.insert(
        "STREAM_AUTH__PLAYBACK_SIGNING_SECRET".into(),
        json!("${STREAM_PLAYBACK_SIGNING_SECRET}"),
    );
    if ctx.auth_mode == "jwt" {
        pb_env.insert(
            "STREAM_AUTH__JWT_HS256_SECRET".into(),
            json!("${STREAM_JWT_HS256_SECRET}"),
        );
    }
    if ctx.kms_provider == "vault_transit" {
        pb_env.insert("VAULT_TOKEN".into(), json!("${VAULT_TOKEN}"));
    }

    let mut pb_svc = json!({
        "image": ctx.playback_image,
        "build": { "context": ".", "dockerfile": "Dockerfile", "target": "playback" },
        "command": ["--config", "/etc/stream/stream.toml"],
        "read_only": true,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "tmpfs": ["/tmp:rw,noexec,nosuid,nodev,size=64m,mode=0700,uid=10001,gid=10001"],
        "ports": [pb_port],
        "environment": pb_env,
        "labels": labels.clone(),
        "depends_on": { "control-plane": { "condition": "service_healthy" } },
        "healthcheck": {
            "test": ["CMD", "stream-playback", "--healthcheck"],
            "interval": "15s",
            "timeout": "5s",
            "retries": 5
        },
        "networks": ["stream-net"],
        "restart": "unless-stopped"
    });
    if ctx.db == "sqlite" {
        pb_svc
            .as_object_mut()
            .unwrap()
            .insert("volumes".into(), json!(["stream_data:/data"]));
    }
    services.insert("playback".into(), pb_svc);

    let worker_cmd: Vec<&str> = if ctx.worker_mode == "worker-once" {
        vec![
            "--config",
            "/etc/stream/stream.toml",
            "--mode",
            "worker-once",
            "--claim-next",
        ]
    } else {
        vec!["--config", "/etc/stream/stream.toml", "--mode", "worker"]
    };
    let mut worker_env = serde_json::Map::new();
    worker_env.insert(
        "STREAM_CONTROL_PLANE_URL".into(),
        json!(format!("http://control-plane:{}", ctx.server_port)),
    );
    worker_env.insert(
        "STREAM_WORKER_CONTROL_TOKEN".into(),
        json!("${STREAM_WORKER_CONTROL_TOKEN}"),
    );
    for pair in three_plane_queue_env_pairs(ctx) {
        let name = pair["name"].as_str().unwrap().to_string();
        let val = pair["value"].as_str().unwrap().to_string();
        worker_env.insert(name, json!(val));
    }
    worker_env.insert("STREAM_TRANSCODER__ACCEL".into(), json!(ctx.accel));
    worker_env.insert(
        "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS".into(),
        json!(ctx.max_concurrent_jobs.to_string()),
    );
    worker_env.insert(
        "STREAM_TRANSCODER__RAW_STAGING_DIR".into(),
        json!("/data/tmp"),
    );
    worker_env.insert(
        "STREAM_OBSERVABILITY__WORKER_METRICS_LISTEN_ADDR".into(),
        json!("0.0.0.0:9091"),
    );
    services.insert(
        "worker".into(),
        json!({
            "image": ctx.worker_image,
            "build": { "context": ".", "dockerfile": "Dockerfile", "target": "worker" },
            "command": worker_cmd,
            "read_only": true,
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges:true"],
            "tmpfs": [
                "/tmp:rw,noexec,nosuid,nodev,size=128m,mode=0700,uid=10001,gid=10001",
                "/data/tmp:rw,noexec,nosuid,nodev,size=4g,mode=0700,uid=10001,gid=10001"
            ],
            "environment": worker_env,
            "labels": labels,
            "depends_on": { "control-plane": { "condition": "service_healthy" } },
            "networks": ["stream-net"],
            "restart": if ctx.worker_mode == "worker-once" { "no" } else { "unless-stopped" }
        }),
    );

    let mut volumes = serde_json::Map::new();
    if ctx.db == "postgres" {
        volumes.insert("pg_data".into(), json!({}));
    } else {
        volumes.insert("stream_data".into(), json!({}));
    }

    let doc = json!({
        "services": services,
        "networks": { "stream-net": { "driver": "bridge" } },
        "volumes": volumes
    });
    let yaml = serde_yaml::to_string(&doc).map_err(|err| {
        ApiError(CoreError::External(format!(
            "yaml serialization error: {err}"
        )))
    })?;
    let header = format!(
        "# Stream Studio 3-Plane Docker Compose Blueprint (db: {}, worker_mode: {}, queue: {}, kms: {})\n\
         # Services: control-plane (stream-control-plane), playback (stream-playback), worker (stream-worker)\n\
         # Active storage target: {} | Profiles: {}\n\
         # Declarative runtime/quota policy: streamctl apply -f platform.v1alpha2.yaml\n",
        ctx.db,
        ctx.worker_mode,
        ctx.queue_backend,
        ctx.kms_provider,
        ctx.active_storage_target,
        ctx.storage_profiles_csv()
    );
    Ok(format!("{header}{yaml}"))
}

fn render_external_custom_worker(ctx: &BlueprintContext) -> Result<String, ApiError> {
    let docs = vec![
        json!({
            "api_version": "streamstudio.io/v1alpha2",
            "kind": "RuntimePolicy",
            "metadata": {
                "name": "three-plane-runtime",
                "environment": "production"
            },
            "spec": {
                "auth_idp": {
                    "mode": ctx.auth_mode
                },
                "media_defaults": {
                    "profiles": ctx.media_profiles,
                    "remux_if_compatible": ctx.remux_if_compatible,
                    "encryption_mode": ctx.encryption_mode,
                    "max_fps": ctx.max_fps,
                    "distributed_chunking": ctx.distributed_chunking,
                    "distributed_split_min_secs": ctx.distributed_split_min_secs
                },
                "playback_plane": {
                    "auth_mode": ctx.auth_mode,
                    "cookie_enabled": true,
                    "suppress_unsigned_direct_urls": !ctx.direct_segment_uris,
                    "streams_rate_limit_rps": ctx.streams_rate_limit_rps,
                    "streams_rate_limit_burst": ctx.streams_rate_limit_burst
                },
                "distributed_transcode": {
                    "enabled": ctx.distributed_chunking,
                    "split_min_secs": ctx.distributed_split_min_secs
                }
            }
        }),
        json!({
            "api_version": "streamstudio.io/v1alpha2",
            "kind": "DispatchPolicy",
            "metadata": {
                "name": "external-custom-worker",
                "environment": "production"
            },
            "spec": {
                "topology": "remote_worker",
                "worker_executor": "external_webhook",
                "accel": ctx.accel,
                "max_concurrent_jobs": ctx.max_concurrent_jobs,
                "webhook_url": "https://${WORKER_HTTP_HOST}/invoke",
                "webhook_envelope_mode": "signed_job_token",
                "worker_image": ctx.worker_image
            }
        }),
        json!({
            "api_version": "streamstudio.io/v1alpha2",
            "kind": "TenantQuota",
            "metadata": {
                "name": "default-tenant-quota",
                "environment": "production"
            },
            "spec": {
                "tenant_id": "*",
                "max_storage_bytes": 107_374_182_400_u64,
                "max_concurrent_uploads": 10,
                "max_active_jobs": 20,
                "max_video_duration_secs": 7200,
                "max_source_pixels": 8_294_400
            }
        }),
    ];

    let mut rendered = format!(
        "# Stream Studio External / Custom BYO Worker Blueprint (streamstudio.io/v1alpha2)\n\
         # Reference implementation: examples/custom-python-worker/worker.py (zero DB, zero STREAM_MASTER_KEY, zero S3 keys)\n\
         # Active storage target: {} | Profiles: {}\n\
         # Required worker env:\n\
         #   STREAM_CONTROL_PLANE_URL=https://${{CONTROL_PLANE_HOST}}\n\
         #   STREAM_WORKER_CONTROL_TOKEN=${{STREAM_WORKER_CONTROL_TOKEN}}\n\
         #   STREAM_WORKER_ID=custom-worker-1\n\
         # Control Plane HTTP Worker Protocol (Authorization: Bearer ${{STREAM_WORKER_CONTROL_TOKEN}} -> job_token):\n\
         #   1. POST /v1/internal/workers/jobs/claim\n\
         #   2. POST /v1/internal/workers/jobs/{{job_id}}/heartbeat\n\
         #   3. POST /v1/internal/workers/jobs/{{job_id}}/presign-downloads  (or GET .../source)\n\
         #   4. POST /v1/internal/workers/jobs/{{job_id}}/presign-uploads    (or PUT .../object/{{key}})\n\
         #   5. POST /v1/internal/workers/jobs/{{job_id}}/progress\n\
         #   6. POST /v1/internal/workers/jobs/{{job_id}}/complete  (or /fail)\n",
        ctx.active_storage_target,
        ctx.storage_profiles_csv()
    );
    for doc in &docs {
        rendered.push_str("---\n");
        let yaml = serde_yaml::to_string(doc).map_err(|err| {
            ApiError(CoreError::External(format!(
                "yaml serialization error: {err}"
            )))
        })?;
        rendered.push_str(&yaml);
    }
    Ok(rendered)
}
