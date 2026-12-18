//! Bounded in-memory token-bucket rate limiter and trusted-proxy client IP extraction.
//!
//! ## Per-Instance Overload Protection vs. Distributed Quotas
//! - [`TokenBucketRateLimiter`] provides zero-round-trip, per-instance overload protection
//!   using bounded LRU token buckets (`max_buckets = 10_000` default):
//!   - Control-plane `/v1/*` routes use `server.rate_limit_rps` / `server.rate_limit_burst`.
//!   - Playback-plane `/streams/*` routes optionally use a separate high-throughput tier
//!     (`server.streams_rate_limit_rps` / `server.streams_rate_limit_burst`, disabled by default).
//! - For multi-pod deployments requiring strict global RPS ceilings across pods, an optional
//!   distributed Redis token/sliding-window counter (or upstream CDN/WAF rate limiting) can
//!   complement this local overload guard without blocking hot segment delivery.
//! - Persistent business/resource limits (storage bytes, concurrent uploads, active jobs,
//!   duration, and source resolution) are enforced cluster-wide via [`stream_core::TenantQuotaPolicy`]
//!   and atomic SQL transactions in `MetadataStore`.

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::sync::Mutex;
use std::time::Instant;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Request};
use stream_core::{normalize_ip, IpCidr, ServerConfig};

const DEFAULT_MAX_BUCKETS: usize = 10_000;

#[derive(Debug, Clone)]
struct BucketState {
    tokens: f64,
    last_refill: Instant,
    last_seq: u64,
}

#[derive(Debug)]
struct LimiterInner {
    buckets: HashMap<String, BucketState>,
    lru: BTreeMap<u64, String>,
    next_seq: u64,
}

/// Bounded per-key token-bucket rate limiter (`max_buckets = 10_000` default).
#[derive(Debug)]
pub struct TokenBucketRateLimiter {
    rps: u32,
    burst: u32,
    max_buckets: usize,
    trusted_proxies: Vec<IpCidr>,
    inner: Mutex<LimiterInner>,
}

impl TokenBucketRateLimiter {
    /// Creates a [`TokenBucketRateLimiter`] from [`ServerConfig`] for control-plane `/v1/*` routes.
    pub fn from_config(cfg: &ServerConfig) -> Self {
        let trusted_proxies = cfg
            .trusted_proxies
            .iter()
            .filter_map(|raw| IpCidr::from_str(raw.trim()).ok())
            .collect();
        Self::new(
            cfg.rate_limit_rps,
            cfg.rate_limit_burst,
            DEFAULT_MAX_BUCKETS,
        )
        .with_trusted_proxies(trusted_proxies)
    }

    /// Creates a separate high-throughput [`TokenBucketRateLimiter`] for `/streams/*` burst protection.
    pub fn streams_from_config(cfg: &ServerConfig) -> Self {
        let trusted_proxies = cfg
            .trusted_proxies
            .iter()
            .filter_map(|raw| IpCidr::from_str(raw.trim()).ok())
            .collect();
        Self::new(
            cfg.streams_rate_limit_rps,
            cfg.streams_rate_limit_burst,
            DEFAULT_MAX_BUCKETS,
        )
        .with_trusted_proxies(trusted_proxies)
    }

    /// Creates a [`TokenBucketRateLimiter`] with explicit `rps`, `burst`, and `max_buckets`.
    pub fn new(rps: u32, burst: u32, max_buckets: usize) -> Self {
        Self {
            rps,
            burst: burst.max(1),
            max_buckets: max_buckets.max(1),
            trusted_proxies: Vec::new(),
            inner: Mutex::new(LimiterInner {
                buckets: HashMap::new(),
                lru: BTreeMap::new(),
                next_seq: 0,
            }),
        }
    }

    /// Configures trusted proxy CIDRs allowed to forward client IP headers.
    pub fn with_trusted_proxies(mut self, trusted_proxies: Vec<IpCidr>) -> Self {
        self.trusted_proxies = trusted_proxies;
        self
    }

    /// Returns the configured trusted proxy CIDRs.
    pub fn trusted_proxies(&self) -> &[IpCidr] {
        &self.trusted_proxies
    }

    /// Returns `true` when rate limiting is disabled (`rps == 0`).
    pub fn is_disabled(&self) -> bool {
        self.rps == 0
    }

    /// Returns `true` when `key` already exists and has fewer than `1.0` tokens available.
    /// Does not consume any tokens, allowing pre-auth IP throttling without penalizing shared NATs.
    /// Refreshes LRU recency when exhausted so an actively throttled key cannot age out via LRU eviction.
    pub fn is_exhausted(&self, key: &str) -> bool {
        self.is_exhausted_at(key, Instant::now())
    }

    /// Returns `true` when `key` already exists and has fewer than `1.0` tokens available at `now`.
    pub fn is_exhausted_at(&self, key: &str, now: Instant) -> bool {
        if self.rps == 0 {
            return false;
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let burst_f = f64::from(self.burst);
        let rps_f = f64::from(self.rps);
        let seq = guard.next_seq;
        let old_seq = {
            let Some(bucket) = guard.buckets.get_mut(key) else {
                return false;
            };
            let elapsed = now
                .saturating_duration_since(bucket.last_refill)
                .as_secs_f64();
            bucket.tokens = (bucket.tokens + elapsed * rps_f).min(burst_f);
            bucket.last_refill = now;
            if bucket.tokens >= 1.0 {
                return false;
            }
            let old_seq = bucket.last_seq;
            bucket.last_seq = seq;
            old_seq
        };
        guard.next_seq = seq.wrapping_add(1);
        guard.lru.remove(&old_seq);
        guard.lru.insert(seq, key.to_string());
        true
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
            let old_seq = bucket.last_seq;
            bucket.last_seq = seq;
            let allowed = if bucket.tokens >= 1.0 {
                bucket.tokens -= 1.0;
                true
            } else {
                false
            };
            guard.lru.remove(&old_seq);
            guard.lru.insert(seq, key.to_string());
            return allowed;
        }

        while guard.buckets.len() >= self.max_buckets {
            let Some((_, oldest_key)) = guard.lru.pop_first() else {
                break;
            };
            guard.buckets.remove(&oldest_key);
        }

        let initial_tokens = (burst_f - 1.0).max(0.0);
        guard.buckets.insert(
            key.to_string(),
            BucketState {
                tokens: initial_tokens,
                last_refill: now,
                last_seq: seq,
            },
        );
        guard.lru.insert(seq, key.to_string());
        true
    }

    /// Checks and consumes 1 token for `key` using `Instant::now()`.
    pub fn check(&self, key: &str) -> bool {
        self.check_at(key, Instant::now())
    }
}

fn is_trusted_proxy(ip: IpAddr, trusted_proxies: &[IpCidr]) -> bool {
    trusted_proxies.iter().any(|cidr| cidr.contains(ip))
}

/// Extracts the effective client IP from headers and optional `ConnectInfo` peer socket address.
pub fn extract_client_ip_from_parts(
    headers: &HeaderMap,
    peer_addr: Option<SocketAddr>,
    trusted_proxies: &[IpCidr],
) -> Option<String> {
    let trusted_peer = peer_addr
        .map(|addr| normalize_ip(addr.ip()))
        .filter(|peer| is_trusted_proxy(*peer, trusted_proxies));

    if let Some(peer) = peer_addr.map(|addr| normalize_ip(addr.ip())) {
        if trusted_peer.is_none() {
            return Some(peer.to_string());
        }
    } else if trusted_proxies.is_empty() {
        return None;
    }

    // Without ConnectInfo peer metadata in non-ConnectInfo test routers, only trust XFF when
    // trusted_proxies is configured? No — without peer ConnectInfo we must NOT trust XFF blindly!
    let peer = trusted_peer?;

    let xff_entries: Vec<&str> = headers
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|raw| raw.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    for raw_ip in xff_entries.into_iter().rev() {
        if let Ok(parsed) = raw_ip.parse::<IpAddr>() {
            let normalized = normalize_ip(parsed);
            if !is_trusted_proxy(normalized, trusted_proxies) {
                return Some(normalized.to_string());
            }
        } else {
            // Stop at the first unparseable rightmost hop instead of trusting spoofed entries left of it.
            break;
        }
    }

    // Parse RFC 7239 `Forwarded: for=...` right-to-left outside quotes when XFF wasn't conclusive.
    for value in headers.get_all("forwarded").iter().rev() {
        if let Ok(raw) = value.to_str() {
            for element in raw.rsplit(',') {
                for param in element.split(';') {
                    if let Some((k, v)) = param.trim().split_once('=') {
                        if k.trim().eq_ignore_ascii_case("for") {
                            let clean = v.trim().trim_matches('"');
                            let host_part = clean
                                .strip_prefix('[')
                                .and_then(|s| s.split(']').next())
                                .unwrap_or_else(|| {
                                    clean.rsplit_once(':').map_or(clean, |(h, _)| h)
                                });
                            if let Ok(parsed) = host_part.parse::<IpAddr>() {
                                let normalized = normalize_ip(parsed);
                                if !is_trusted_proxy(normalized, trusted_proxies) {
                                    return Some(normalized.to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(real_ip) = headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<IpAddr>().ok())
    {
        let normalized = normalize_ip(real_ip);
        if !is_trusted_proxy(normalized, trusted_proxies) {
            return Some(normalized.to_string());
        }
    }

    Some(peer.to_string())
}

/// Extracts the effective client IP from `ConnectInfo` and trusted proxy forwarding headers.
pub fn extract_client_ip(req: &Request<Body>, trusted_proxies: &[IpCidr]) -> String {
    let peer_addr = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(addr)| *addr);
    extract_client_ip_from_parts(req.headers(), peer_addr, trusted_proxies)
        .unwrap_or_else(|| "unknown".to_string())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::http::HeaderValue;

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
    fn token_bucket_enforces_max_buckets_bound_and_lru_invariant() {
        let limiter = TokenBucketRateLimiter::new(1, 1, 3);
        let t0 = Instant::now();

        assert!(limiter.check_at("k1", t0));
        assert!(limiter.check_at("k2", t0));
        assert!(limiter.check_at("k3", t0));
        // Repeated hits on k1 must update LRU in place without growing lru.len()
        for i in 0..1500 {
            let _ = limiter.check_at("k1", t0 + Duration::from_millis(i));
        }
        {
            let guard = limiter.inner.lock().unwrap();
            assert_eq!(guard.buckets.len(), 3);
            assert_eq!(guard.lru.len(), 3);
        }

        // Inserting k4 evicts k2 (since k1 was most recently touched)
        assert!(limiter.check_at("k4", t0));

        let guard = limiter.inner.lock().unwrap();
        assert_eq!(guard.buckets.len(), 3);
        assert_eq!(guard.lru.len(), 3);
        assert!(guard.buckets.contains_key("k1"));
        assert!(!guard.buckets.contains_key("k2"));
        assert!(guard.buckets.contains_key("k3"));
        assert!(guard.buckets.contains_key("k4"));
    }

    #[test]
    fn throttled_key_refreshes_lru_order_and_survives_capacity_eviction() {
        let limiter = TokenBucketRateLimiter::new(1, 1, 3);
        let t0 = Instant::now();

        // Exhaust attacker key so it is throttled.
        assert!(limiter.check_at("ip:attacker", t0));
        assert!(limiter.is_exhausted_at("ip:attacker", t0));
        assert!(!limiter.check_at("ip:attacker", t0));

        // Touch > max_buckets (3) other keys while attacker continues hitting is_exhausted.
        // Without LRU refresh in is_exhausted, ip:attacker would be evicted and regain its burst.
        for i in 0..6 {
            let other = format!("ip:other-{i}");
            assert!(limiter.check_at(&other, t0));
            assert!(
                limiter.is_exhausted_at("ip:attacker", t0),
                "attacker must remain exhausted after touching {other}"
            );
        }

        // Verify attacker is still present, still exhausted, and LRU size invariant holds.
        assert!(!limiter.check_at("ip:attacker", t0));
        let guard = limiter.inner.lock().unwrap();
        assert_eq!(guard.buckets.len(), 3);
        assert_eq!(guard.lru.len(), 3);
        assert!(guard.buckets.contains_key("ip:attacker"));
    }

    #[test]
    fn extract_client_ip_ignores_spoofed_headers_from_untrusted_peers() {
        let untrusted_req = |xff: &str, peer: SocketAddr| {
            let mut req = Request::builder().body(Body::empty()).unwrap();
            req.headers_mut()
                .insert("x-forwarded-for", HeaderValue::from_str(xff).unwrap());
            req.headers_mut()
                .insert("x-real-ip", HeaderValue::from_static("198.51.100.77"));
            req.extensions_mut().insert(ConnectInfo(peer));
            req
        };

        let trusted = vec!["10.0.0.0/8".parse().unwrap()];
        let external_peer: SocketAddr = "203.0.113.9:4321".parse().unwrap();
        assert_eq!(
            extract_client_ip(&untrusted_req("1.2.3.4", external_peer), &trusted),
            "203.0.113.9"
        );
        assert_eq!(
            extract_client_ip(&untrusted_req("1.2.3.4", external_peer), &[]),
            "203.0.113.9"
        );

        // Trusted peer walks XFF right-to-left, ignoring invalid & trusted proxy hops
        let proxy_peer: SocketAddr = "10.0.0.5:8080".parse().unwrap();
        let req_chain = untrusted_req("spoofed, 198.51.100.10, 10.0.0.2", proxy_peer);
        assert_eq!(extract_client_ip(&req_chain, &trusted), "198.51.100.10");

        // Invalid XFF falls back to valid X-Real-IP, else peer
        let req_invalid_xff = untrusted_req("not-an-ip", proxy_peer);
        assert_eq!(
            extract_client_ip(&req_invalid_xff, &trusted),
            "198.51.100.77"
        );

        let mut req_all_bad = Request::builder().body(Body::empty()).unwrap();
        req_all_bad
            .headers_mut()
            .insert("x-forwarded-for", HeaderValue::from_static("garbage"));
        req_all_bad
            .headers_mut()
            .insert("x-real-ip", HeaderValue::from_static("also-garbage"));
        req_all_bad.extensions_mut().insert(ConnectInfo(proxy_peer));
        assert_eq!(extract_client_ip(&req_all_bad, &trusted), "10.0.0.5");

        let mut hdrs = HeaderMap::new();
        hdrs.insert("x-forwarded-proto", HeaderValue::from_static("https, http"));
        assert_eq!(
            crate::common::extract_forwarded_proto(&hdrs, true),
            Some("http")
        );

        let mut fwd_spoof = HeaderMap::new();
        fwd_spoof.insert(
            "forwarded",
            HeaderValue::from_static("by=\"xproto=https\";for=198.51.100.1;proto=http"),
        );
        assert_eq!(
            crate::common::extract_forwarded_proto(&fwd_spoof, true),
            Some("http")
        );
        assert!(!crate::common::is_https_request(
            &fwd_spoof,
            &"http://example.com".parse().unwrap(),
            true
        ));

        // Unparseable rightmost XFF token MUST halt leftward walk instead of trusting client-spoofed IP.
        let mut req_malformed_right = Request::builder().body(Body::empty()).unwrap();
        req_malformed_right.headers_mut().insert(
            "x-forwarded-for",
            HeaderValue::from_static("198.51.100.99, unknown"),
        );
        req_malformed_right
            .extensions_mut()
            .insert(ConnectInfo(proxy_peer));
        assert_eq!(
            extract_client_ip(&req_malformed_right, &trusted),
            "10.0.0.5"
        );

        // Precedence: valid Forwarded overrides X-Forwarded-Proto, and malformed rightmost proto fails closed.
        let mut proto_hdrs = HeaderMap::new();
        proto_hdrs.insert(
            "forwarded",
            HeaderValue::from_static("for=198.51.100.1;proto=http"),
        );
        proto_hdrs.insert("x-forwarded-proto", HeaderValue::from_static("https"));
        assert_eq!(
            crate::common::extract_forwarded_proto(&proto_hdrs, true),
            Some("http")
        );
        let mut bad_proto_hdrs = HeaderMap::new();
        bad_proto_hdrs.insert(
            "x-forwarded-proto",
            HeaderValue::from_static("https, bogus"),
        );
        assert_eq!(
            crate::common::extract_forwarded_proto(&bad_proto_hdrs, true),
            None
        );
    }
}
