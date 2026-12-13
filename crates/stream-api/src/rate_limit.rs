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

/// Axum middleware enforcing `TokenBucketRateLimiter` on control-plane routes when `rate_limit_rps > 0`.
pub async fn rate_limit_middleware(
    State(state): State<AppState>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    if state.rate_limiter.is_disabled() {
        return next.run(req).await;
    }

    let client_ip = extract_client_ip(&req, state.rate_limiter.trusted_proxies());
    let ip_key = format!("ip:{client_ip}");
    if state.rate_limiter.is_exhausted(&ip_key) {
        state.metrics.record_rate_limit_rejected("ip");
        let is_tus = req.headers().contains_key("tus-resumable");
        let mut resp = json_error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            format!("rate limit exceeded for '{ip_key}'; retry later"),
        );
        resp.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        if is_tus {
            resp.headers_mut().insert(
                axum::http::HeaderName::from_static("tus-resumable"),
                HeaderValue::from_static("1.0.0"),
            );
        }
        return resp;
    }

    let auth_ctx = auth_context_from_headers(req.headers());
    let key = if auth_ctx.api_key.is_some() || auth_ctx.bearer_token.is_some() {
        match state.auth.authorize(auth_ctx).await {
            Ok(scope) => {
                let key = if let Some(tid) = scope.tenant_id.as_deref() {
                    format!("tenant:{tid}")
                } else if let Some(sub) = scope.subject.as_deref() {
                    format!("subject:{sub}")
                } else {
                    ip_key.clone()
                };
                req.extensions_mut().insert(scope);
                key
            }
            Err(_) => ip_key,
        }
    } else {
        ip_key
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

    let is_tus = req.headers().contains_key("tus-resumable");
    let mut resp = json_error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "control-plane rate limit exceeded",
    );
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    if is_tus {
        resp.headers_mut()
            .insert("tus-resumable", HeaderValue::from_static("1.0.0"));
    }
    resp
}
