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
}

impl BlueprintTarget {
    fn parse(raw: &str) -> Result<Self, CoreError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "env" => Ok(Self::Env),
            "docker-compose" => Ok(Self::DockerCompose),
            "k8s-scaledjob" => Ok(Self::K8sScaledJob),
            "ecs-fargate" => Ok(Self::EcsFargate),
            "systemd" => Ok(Self::Systemd),
            other => Err(CoreError::Validation(format!(
                "unsupported blueprint target '{other}' (expected one of: env, docker-compose, k8s-scaledjob, ecs-fargate, systemd)"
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
        }
    }

    fn content_type(self) -> &'static str {
        match self {
            Self::Env | Self::Systemd => "text/plain; charset=utf-8",
            Self::DockerCompose | Self::K8sScaledJob => "application/yaml; charset=utf-8",
            Self::EcsFargate => "application/json; charset=utf-8",
        }
    }

    fn filename(self) -> &'static str {
        match self {
            Self::Env => ".env.stream",
            Self::DockerCompose => "docker-compose.yml",
            Self::K8sScaledJob => "stream-k8s-scaledjob.yaml",
            Self::EcsFargate => "ecs-fargate-task-definitions.json",
            Self::Systemd => "stream-systemd.service",
        }
    }

    fn default_worker_mode(self) -> &'static str {
        match self {
            Self::K8sScaledJob | Self::EcsFargate => "worker-once",
            Self::Env | Self::DockerCompose | Self::Systemd => "worker",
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
    worker_image: String,
    active_storage_target: String,
    storage_profile_ids: Vec<String>,
    storage_backend: &'static str,
    has_external_storage: bool,
    redirect_segments_to_public_url: bool,
    media_profiles: Vec<String>,
    encryption_mode: String,
    remux_if_compatible: bool,
    auth_mode: String,
    accel: String,
    max_concurrent_jobs: usize,
    server_port: u16,
    public_expose_admin: bool,
    admin_listen_addr: Option<String>,
    service_name: String,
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
        worker_image,
        active_storage_target,
        storage_profile_ids,
        storage_backend: state.config.storage.backend.as_str(),
        has_external_storage,
        redirect_segments_to_public_url: state.config.storage.redirect_segments_to_public_url,
        media_profiles,
        encryption_mode: policy.media.encryption_mode,
        remux_if_compatible: policy.media.remux_if_compatible,
        auth_mode: policy.auth.mode,
        accel: policy.dispatch.accel,
        max_concurrent_jobs: policy.dispatch.max_concurrent_jobs,
        server_port: state.config.server.port,
        public_expose_admin: state.config.security.public_expose_admin,
        admin_listen_addr: state.config.security.admin_listen_addr.clone(),
        service_name: state.config.observability.service_name.clone(),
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
