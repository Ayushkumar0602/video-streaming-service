//! Control-plane HTTP rate-limiting middleware backed by [`TokenBucketRateLimiter`].

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderValue, Request, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use stream_http_core::{extract_client_ip, json_error_response};

pub use stream_http_core::TokenBucketRateLimiter;

use crate::state::auth_context_from_headers;
use crate::AppState;

fn rate_limit_429_response(req: &Request<Body>, message: String) -> Response {
    let is_tus = req.headers().contains_key("tus-resumable");
    let mut resp = json_error_response(StatusCode::TOO_MANY_REQUESTS, "rate_limited", message);
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    if is_tus {
        resp.headers_mut().insert(
            axum::http::HeaderName::from_static("tus-resumable"),
            HeaderValue::from_static("1.0.0"),
        );
    }
    resp
}

/// Axum middleware enforcing `TokenBucketRateLimiter` on control-plane routes when `rate_limit_rps > 0`.
pub async fn rate_limit_middleware(
    State(state): State<AppState>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    if state.rate_limiter.is_disabled() {
        return next.run(req).await;
    }

    let path = req.uri().path();
    let is_ops_probe = path == "/metrics" || path == "/healthz" || path == "/healthz/ready";
    let client_ip = extract_client_ip(&req, state.rate_limiter.trusted_proxies());
    let unauth_ip_key = if is_ops_probe {
        format!("ops:ip:{client_ip}")
    } else {
        format!("unauth:ip:{client_ip}")
    };
    let auth_ctx = auth_context_from_headers(req.headers());
    if path == "/metrics" {
        let valid_metrics_tok = state
            .config
            .observability
            .metrics_auth_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .zip(auth_ctx.bearer_token.as_deref())
            .is_some_and(|(expected, provided)| {
                stream_http_core::auth::constant_time_eq(expected.as_bytes(), provided.as_bytes())
            });
        if valid_metrics_tok {
            if state.rate_limiter.check("ops:metrics:auth") {
                return next.run(req).await;
            }
            state.metrics.record_rate_limit_rejected("ops");
            return rate_limit_429_response(&req, "metrics rate limit exceeded".to_string());
        }
    }

    if state.rate_limiter.is_exhausted(&unauth_ip_key) {
        state.metrics.record_rate_limit_rejected("ip");
        return rate_limit_429_response(
            &req,
            format!("rate limit exceeded for '{unauth_ip_key}'; retry later"),
        );
    }

    let key = if !is_ops_probe && (auth_ctx.api_key.is_some() || auth_ctx.bearer_token.is_some()) {
        match state.auth.authorize(auth_ctx).await {
            Ok(scope) => {
                let key = if let Some(tid) = scope.tenant_id.as_deref() {
                    format!("tenant:{tid}")
                } else if let Some(sub) = scope.subject.as_deref() {
                    format!("subject:{sub}")
                } else {
                    unauth_ip_key.clone()
                };
                req.extensions_mut().insert(scope);
                key
            }
            Err(_) => unauth_ip_key.clone(),
        }
    } else {
        unauth_ip_key.clone()
    };

    if state.rate_limiter.check(&key) {
        return next.run(req).await;
    }

    let scope_kind = if key.starts_with("tenant:") {
        "tenant"
    } else if key.starts_with("subject:") {
        "subject"
    } else {
        "ip"
    };
    state.metrics.record_rate_limit_rejected(scope_kind);
    rate_limit_429_response(&req, "control-plane rate limit exceeded".to_string())
}
