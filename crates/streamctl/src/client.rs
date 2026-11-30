//! Typed HTTP client for verifying connectivity and driving control-plane endpoints.

use std::time::Duration;

use reqwest::{RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use stream_core::AdminOverviewSnapshot;

use crate::config::{normalize_server_url, AuthHeaderMode, ResolvedConnection};
use crate::error::{CliError, CliResult};

const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 30;

/// Result of verifying connectivity and admin credentials via `/healthz` + `/v1/admin/overview`.
#[derive(Debug, Clone)]
pub struct LoginVerification {
    pub health: serde_json::Value,
    pub overview: AdminOverviewSnapshot,
}

#[derive(Debug, Deserialize)]
struct ApiErrorPayload {
    #[serde(default)]
    error: String,
    #[serde(default)]
    message: String,
}

/// Async HTTP client targeting the `stream-api` control plane.
#[derive(Clone)]
pub struct ControlPlaneClient {
    http: reqwest::Client,
    base_url: String,
    token: String,
    auth_header: AuthHeaderMode,
}

impl ControlPlaneClient {
    /// Builds a new client from a [`ResolvedConnection`].
    pub fn new(conn: &ResolvedConnection) -> CliResult<Self> {
        let base_url = normalize_server_url(&conn.server);
        if base_url.is_empty() {
            return Err(CliError::Config("server URL cannot be empty".to_string()));
        }

        let http = reqwest::Client::builder()
            .danger_accept_invalid_certs(conn.tls_insecure)
            .timeout(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS))
            .user_agent(concat!("streamctl/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| CliError::Network(format!("failed to construct HTTP client: {err}")))?;

        Ok(Self {
            http,
            base_url,
            token: conn.token.clone(),
            auth_header: conn.auth_header,
        })
    }

    /// Returns the normalized base URL configured for this client.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn apply_auth(&self, req: RequestBuilder) -> RequestBuilder {
        let token = self.token.trim();
        if token.is_empty() {
            return req;
        }
        match self.auth_header {
            AuthHeaderMode::Bearer => req.bearer_auth(token),
            AuthHeaderMode::AdminToken => req.header("X-Admin-Token", token),
            AuthHeaderMode::Auto => {
                if looks_like_jwt(token) {
                    req.bearer_auth(token)
                } else {
                    req.header("X-Admin-Token", token).bearer_auth(token)
                }
            }
        }
    }

    /// Calls `GET /healthz` to verify server reachability and basic liveness.
    pub async fn healthz(&self) -> CliResult<serde_json::Value> {
        let url = format!("{}/healthz", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|err| CliError::Network(format!("failed to reach {url}: {err}")))?;

        if !resp.status().is_success() {
            return Err(extract_http_error(resp, "health check").await);
        }

        resp.json::<serde_json::Value>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {url}: {err}")))
    }

    /// Calls `GET /healthz` and `GET /v1/admin/overview`, rejecting invalid credentials
    /// or unreachable servers before any context is persisted.
    pub async fn verify_login(&self) -> CliResult<LoginVerification> {
        let health = self.healthz().await?;

        let overview_url = format!("{}/v1/admin/overview", self.base_url);
        let req = self.apply_auth(self.http.get(&overview_url));
        let resp = req
            .send()
            .await
            .map_err(|err| CliError::Network(format!("failed to reach {overview_url}: {err}")))?;

        if !resp.status().is_success() {
            return Err(extract_http_error(resp, "admin overview authentication").await);
        }

        let overview = resp
            .json::<AdminOverviewSnapshot>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {overview_url}: {err}")))?;

        Ok(LoginVerification { health, overview })
    }
}

fn looks_like_jwt(token: &str) -> bool {
    token.matches('.').count() == 2 && !token.contains(char::is_whitespace)
}

async fn extract_http_error(resp: Response, action: &str) -> CliError {
    let status = resp.status();
    let code = status.as_u16();
    let body = resp.text().await.unwrap_or_default();
    let detail = parse_error_detail(&body, status);

    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        CliError::Auth(format!("{action} rejected (HTTP {code}): {detail}"))
    } else {
        CliError::Api {
            status: code,
            message: format!("{action} failed: {detail}"),
        }
    }
}

fn parse_error_detail(body: &str, status: StatusCode) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return status
            .canonical_reason()
            .unwrap_or("request failed")
            .to_string();
    }
    if let Ok(payload) = serde_json::from_str::<ApiErrorPayload>(trimmed) {
        if !payload.message.trim().is_empty() {
            return payload.message;
        }
        if !payload.error.trim().is_empty() {
            return payload.error;
        }
    }
    trimmed.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use axum::{Json, Router};
    use chrono::Utc;
    use stream_core::{JobQueueSummary, UploadBacklogSummary, VideoLibrarySummary};
    use tokio::net::TcpListener;

    #[derive(Clone)]
    struct MockServerState {
        expected_token: String,
    }

    async fn mock_healthz() -> Json<serde_json::Value> {
        Json(serde_json::json!({
            "status": "ok",
            "mode": "all-in-one"
        }))
    }

    async fn mock_overview(
        State(state): State<MockServerState>,
        headers: HeaderMap,
    ) -> Result<Json<AdminOverviewSnapshot>, (StatusCode, Json<serde_json::Value>)> {
        let admin_header = headers
            .get("x-admin-token")
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        let bearer = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::trim);

        let authorized = admin_header == Some(state.expected_token.as_str())
            || bearer == Some(state.expected_token.as_str());

        if !authorized {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "error": "unauthorized",
                    "message": "invalid admin token"
                })),
            ));
        }

        Ok(Json(AdminOverviewSnapshot {
            generated_at: Utc::now(),
            server_mode: "all-in-one".to_string(),
            database_backend: "sqlite".to_string(),
            active_default_storage: "local".to_string(),
            queue: JobQueueSummary::default(),
            uploads: UploadBacklogSummary::default(),
            videos: VideoLibrarySummary::default(),
            staging_pressure_active: false,
            cost_hints: Vec::new(),
            runtime_policy_version: Some(1),
        }))
    }

    async fn spawn_mock_server(expected_token: &str) -> String {
        let state = MockServerState {
            expected_token: expected_token.to_string(),
        };
        let app = Router::new()
            .route("/healthz", get(mock_healthz))
            .route("/v1/admin/overview", get(mock_overview))
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn verify_login_rejects_401_and_accepts_200() {
        let server_url = spawn_mock_server("valid-admin-secret").await;

        let bad_conn = ResolvedConnection {
            context_name: Some("dev".to_string()),
            server: server_url.clone(),
            token: "wrong-secret".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
        };
        let bad_client = ControlPlaneClient::new(&bad_conn).expect("client");
        let err = bad_client
            .verify_login()
            .await
            .expect_err("401 must fail verification");
        assert!(
            matches!(err, CliError::Auth(_)),
            "expected CliError::Auth, got {err:?}"
        );

        let good_conn = ResolvedConnection {
            context_name: Some("dev".to_string()),
            server: server_url,
            token: "valid-admin-secret".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
        };
        let good_client = ControlPlaneClient::new(&good_conn).expect("client");
        let verified = good_client.verify_login().await.expect("200 must succeed");
        assert_eq!(verified.overview.server_mode, "all-in-one");
    }

    #[tokio::test]
    async fn verify_login_supports_jwt_bearer_header_mode() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.sig";
        let server_url = spawn_mock_server(jwt).await;

        let conn = ResolvedConnection {
            context_name: Some("prod".to_string()),
            server: server_url,
            token: jwt.to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
        };
        let client = ControlPlaneClient::new(&conn).expect("client");
        let verified = client.verify_login().await.expect("JWT login must succeed");
        assert_eq!(verified.overview.database_backend, "sqlite");
    }
}
