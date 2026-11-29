//! Bounded in-memory token-bucket rate limiter and control-plane HTTP middleware.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{ConnectInfo, State};
use axum::http::{header, HeaderValue, Request, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use stream_core::ServerConfig;

use crate::error::json_error_response;
use crate::state::auth_context_from_headers;
use crate::AppState;

const DEFAULT_MAX_BUCKETS: usize = 10_000;

#[derive(Debug, Clone)]
struct BucketState {
    tokens: f64,
    last_refill: Instant,
    seq: u64,
}

#[derive(Debug)]
struct LimiterInner {
    buckets: HashMap<String, BucketState>,
    lru: VecDeque<(String, u64)>,
    next_seq: u64,
}

/// Bounded per-key token-bucket rate limiter (`max_buckets = 10_000` default).
#[derive(Debug)]
pub struct TokenBucketRateLimiter {
    rps: u32,
    burst: u32,
    max_buckets: usize,
    inner: Mutex<LimiterInner>,
}

impl TokenBucketRateLimiter {
    /// Creates a [`TokenBucketRateLimiter`] from [`ServerConfig`].
    pub fn from_config(cfg: &ServerConfig) -> Self {
        Self::new(
            cfg.rate_limit_rps,
            cfg.rate_limit_burst,
            DEFAULT_MAX_BUCKETS,
        )
    }

    /// Creates a [`TokenBucketRateLimiter`] with explicit `rps`, `burst`, and `max_buckets`.
    pub fn new(rps: u32, burst: u32, max_buckets: usize) -> Self {
        Self {
            rps,
            burst: burst.max(1),
            max_buckets: max_buckets.max(1),
            inner: Mutex::new(LimiterInner {
                buckets: HashMap::new(),
                lru: VecDeque::new(),
                next_seq: 0,
            }),
        }
    }

    /// Returns `true` when rate limiting is disabled (`rps == 0`).
    pub fn is_disabled(&self) -> bool {
        self.rps == 0
    }

    /// Checks and consumes 1 token for `key` at `now`, returning `false` when exhausted.
    pub fn check_at(&self, key: &str, now: Instant) -> bool {
        if self.rps == 0 {
            return true;
        }

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let burst_f = f64::from(self.burst);
        let rps_f = f64::from(self.rps);

        let seq = guard.next_seq;
        guard.next_seq = guard.next_seq.wrapping_add(1);

        if let Some(bucket) = guard.buckets.get_mut(key) {
            let elapsed = now
                .saturating_duration_since(bucket.last_refill)
                .as_secs_f64();
            bucket.tokens = (bucket.tokens + elapsed * rps_f).min(burst_f);
            bucket.last_refill = now;
            bucket.seq = seq;
            let allowed = if bucket.tokens >= 1.0 {
                bucket.tokens -= 1.0;
                true
            } else {
                false
            };
            guard.lru.push_back((key.to_string(), seq));
            return allowed;
        }

        while guard.buckets.len() >= self.max_buckets {
            let Some((oldest_key, oldest_seq)) = guard.lru.pop_front() else {
                break;
            };
            let should_evict = guard
                .buckets
                .get(&oldest_key)
                .is_some_and(|b| b.seq == oldest_seq);
            if should_evict {
                guard.buckets.remove(&oldest_key);
            }
        }

        let initial_tokens = (burst_f - 1.0).max(0.0);
        guard.buckets.insert(
            key.to_string(),
            BucketState {
                tokens: initial_tokens,
                last_refill: now,
                seq,
            },
        );
        guard.lru.push_back((key.to_string(), seq));
        true
    }

    /// Checks and consumes 1 token for `key` using `Instant::now()`.
    pub fn check(&self, key: &str) -> bool {
        self.check_at(key, Instant::now())
    }
}

/// Axum middleware enforcing `TokenBucketRateLimiter` on control-plane routes when `rate_limit_rps > 0`.
pub async fn rate_limit_middleware(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if state.rate_limiter.is_disabled() {
        return next.run(req).await;
    }

    let client_ip = extract_client_ip(&req);
    let auth_ctx = auth_context_from_headers(req.headers());
    let key = if auth_ctx.api_key.is_some() || auth_ctx.bearer_token.is_some() {
        match state.auth.authorize(auth_ctx).await {
            Ok(scope) => {
                if let Some(tid) = scope.tenant_id {
                    format!("tenant:{tid}")
                } else if let Some(sub) = scope.subject {
                    format!("subject:{sub}")
                } else {
                    format!("ip:{client_ip}")
                }
            }
            Err(_) => format!("ip:{client_ip}"),
        }
    } else {
        format!("ip:{client_ip}")
    };

    if state.rate_limiter.check(&key) {
        return next.run(req).await;
    }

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

fn extract_client_ip(req: &Request<Body>) -> String {
    if let Some(forwarded) = req
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return forwarded.to_string();
    }

    if let Some(real_ip) = req
        .headers()
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return real_ip.to_string();
    }

    if let Some(ConnectInfo(addr)) = req.extensions().get::<ConnectInfo<SocketAddr>>() {
        return addr.ip().to_string();
    }

    "unknown".to_string()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn token_bucket_exhausts_burst_and_refills() {
        let limiter = TokenBucketRateLimiter::new(10, 3, 100);
        let t0 = Instant::now();

        assert!(limiter.check_at("tenant:a", t0));
        assert!(limiter.check_at("tenant:a", t0));
        assert!(limiter.check_at("tenant:a", t0));
        assert!(!limiter.check_at("tenant:a", t0));

        // Different key has independent bucket
        assert!(limiter.check_at("tenant:b", t0));

        // After 100ms at 10 rps -> +1 token
        let t1 = t0 + Duration::from_millis(100);
        assert!(limiter.check_at("tenant:a", t1));
        assert!(!limiter.check_at("tenant:a", t1));
    }

    #[test]
    fn token_bucket_enforces_max_buckets_bound() {
        let limiter = TokenBucketRateLimiter::new(1, 1, 3);
        let t0 = Instant::now();

        assert!(limiter.check_at("k1", t0));
        assert!(limiter.check_at("k2", t0));
        assert!(limiter.check_at("k3", t0));
        assert!(limiter.check_at("k4", t0));

        let guard = limiter.inner.lock().unwrap();
        assert_eq!(guard.buckets.len(), 3);
        assert!(!guard.buckets.contains_key("k1"));
        assert!(guard.buckets.contains_key("k4"));
    }
}
