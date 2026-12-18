//! In-memory ring-buffer diagnostics log store and `tracing_subscriber` layer.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use stream_core::{DiagnosticLogEntry, DiagnosticsLogStore};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::Layer;

/// Default maximum number of diagnostic log entries retained in memory.
pub const DEFAULT_DIAGNOSTICS_CAPACITY: usize = 500;

/// Thread-safe bounded ring buffer implementing [`DiagnosticsLogStore`].
#[derive(Debug)]
pub struct RingDiagnosticsLogStore {
    capacity: usize,
    entries: Mutex<VecDeque<DiagnosticLogEntry>>,
}

impl RingDiagnosticsLogStore {
    /// Creates a new bounded ring store retaining at most `capacity` entries.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::new(VecDeque::with_capacity(capacity.min(1024))),
        }
    }
}

impl Default for RingDiagnosticsLogStore {
    fn default() -> Self {
        Self::new(DEFAULT_DIAGNOSTICS_CAPACITY)
    }
}

impl DiagnosticsLogStore for RingDiagnosticsLogStore {
    fn push(&self, entry: DiagnosticLogEntry) {
        if self.capacity == 0 {
            return;
        }
        let mut guard = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        while guard.len() >= self.capacity {
            guard.pop_front();
        }
        guard.push_back(entry);
    }

    fn recent(&self, limit: usize) -> Vec<DiagnosticLogEntry> {
        if limit == 0 {
            return Vec::new();
        }
        let guard = self.entries.lock().unwrap_or_else(|err| err.into_inner());
        guard.iter().rev().take(limit).cloned().collect()
    }
}

/// `tracing_subscriber::Layer` capturing `INFO`, `WARN`, and `ERROR` events from
/// `stream_*` and `tower_http` targets into a [`DiagnosticsLogStore`].
#[derive(Clone)]
pub struct RingLogLayer {
    store: Arc<dyn DiagnosticsLogStore>,
}

impl RingLogLayer {
    /// Creates a new layer forwarding matching events to `store`.
    pub fn new(store: Arc<dyn DiagnosticsLogStore>) -> Self {
        Self { store }
    }
}

impl<S: Subscriber> Layer<S> for RingLogLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        if !matches!(*meta.level(), Level::INFO | Level::WARN | Level::ERROR) {
            return;
        }
        let target = meta.target();
        if !is_captured_target(target) {
            return;
        }

        let mut visitor = EventFieldVisitor::default();
        event.record(&mut visitor);

        let entry = DiagnosticLogEntry {
            timestamp: Utc::now(),
            level: meta.level().to_string(),
            target: target.to_string(),
            message: visitor.finish(),
        };
        self.store.push(entry);
    }
}

fn is_captured_target(target: &str) -> bool {
    target.starts_with("stream_") || target.starts_with("tower_http")
}

fn is_sensitive_field_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "token"
            | "bearer"
            | "secret"
            | "password"
            | "authorization"
            | "api_key"
            | "apikey"
            | "x-api-key"
            | "signature"
            | "credential"
            | "private_key"
    ) || lower.ends_with("_token")
        || lower.ends_with("_secret")
        || lower.ends_with("_password")
        || lower.ends_with("_key")
        || lower.ends_with("_signature")
}

pub(crate) fn scrub_diagnostic_secrets(raw: &str) -> String {
    let mut out = redact_url_userinfo_in_text(raw);
    for marker in [
        "set-cookie:",
        "cookie:",
        "bearer ",
        "basic ",
        "authorization:",
        "\"authorization\":",
        "x-api-key:",
        "\"x-api-key\":",
        "x-playback-token:",
        "\"x-playback-token\":",
        "x-stream-signature:",
        "\"x-stream-signature\":",
        "stream_pb=",
        "token=",
        "\"token\":",
        "signature=",
        "policy=",
        "x-amz-signature=",
        "x-amz-security-token=",
        "password=",
        "\"password\":",
        "secret=",
        "\"secret\":",
        "api_key=",
        "\"api_key\":",
    ] {
        out = redact_marker_values_ci(&out, marker);
    }
    redact_raw_jwts(&out)
}

fn redact_raw_jwts(input: &str) -> String {
    let bytes = input.as_bytes();
    let is_b64url = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_');
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    while let Some(rel) = input[cursor..].find("eyJ") {
        let start = cursor + rel;
        if start > 0 && is_b64url(bytes[start - 1]) {
            out.push_str(&input[cursor..start + 3]);
            cursor = start + 3;
            continue;
        }
        let mut idx = start;
        let mut dots = 0usize;
        let mut seg_lens = [0usize; 3];
        while idx < bytes.len() {
            let b = bytes[idx];
            if is_b64url(b) {
                seg_lens[dots] += 1;
                idx += 1;
            } else if b == b'.' && dots < 2 {
                dots += 1;
                idx += 1;
            } else {
                break;
            }
        }
        if dots == 2 && seg_lens[0] >= 8 && seg_lens[1] >= 8 && seg_lens[2] >= 8 {
            out.push_str(&input[cursor..start]);
            out.push_str("[redacted-jwt]");
            cursor = idx;
        } else {
            out.push_str(&input[cursor..start + 3]);
            cursor = start + 3;
        }
    }
    out.push_str(&input[cursor..]);
    out
}

fn redact_url_userinfo_in_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    while let Some(rel) = input[cursor..].find("://") {
        let sep_idx = cursor + rel;
        let auth_start = sep_idx + 3;
        let auth_end = input[auth_start..]
            .find(|c: char| {
                c.is_whitespace() || matches!(c, '/' | '?' | '#' | '"' | '\'' | ',' | ';')
            })
            .map(|i| auth_start + i)
            .unwrap_or(input.len());
        let authority = &input[auth_start..auth_end];
        if let Some(at_idx) = authority.rfind('@') {
            out.push_str(&input[cursor..auth_start]);
            out.push_str("[redacted]");
            out.push_str(&authority[at_idx..]);
            cursor = auth_end;
        } else {
            out.push_str(&input[cursor..auth_end]);
            cursor = auth_end;
        }
    }
    out.push_str(&input[cursor..]);
    out
}

fn find_unescaped_quote_or_eol(s: &str) -> usize {
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' => escaped = true,
            '"' | '\r' | '\n' => return idx,
            _ => {}
        }
    }
    s.len()
}

fn redact_marker_values_ci(input: &str, marker_lower: &str) -> String {
    let bytes = input.as_bytes();
    let marker_bytes = marker_lower.as_bytes();
    if marker_bytes.is_empty() || bytes.len() < marker_bytes.len() {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    while cursor + marker_bytes.len() <= bytes.len() {
        let Some(rel) = bytes[cursor..]
            .windows(marker_bytes.len())
            .position(|w| w.eq_ignore_ascii_case(marker_bytes))
        else {
            break;
        };
        let start = cursor + rel;
        let mut val_start = start + marker_bytes.len();
        if marker_lower.ends_with(':') {
            while val_start < bytes.len() && matches!(bytes[val_start], b' ' | b'\t') {
                val_start += 1;
            }
        }
        out.push_str(&input[cursor..val_start]);
        let rest = &input[val_start..];
        let full_header_value =
            matches!(marker_lower, "authorization:" | "cookie:" | "set-cookie:");
        if let Some(quote) = rest.chars().next().filter(|c| matches!(c, '"' | '\'')) {
            out.push(quote);
            let inner_start = val_start + quote.len_utf8();
            let inner_rest = &input[inner_start..];
            let inner_end = inner_rest
                .find(|c: char| c == quote || matches!(c, '\r' | '\n'))
                .unwrap_or(inner_rest.len());
            out.push_str("[redacted]");
            cursor = inner_start + inner_end;
        } else {
            let enclosed_in_double_quote =
                full_header_value && input[..start].trim_end().ends_with('"');
            let val_end = if full_header_value {
                if enclosed_in_double_quote {
                    find_unescaped_quote_or_eol(rest)
                } else {
                    rest.find(|c: char| matches!(c, '\r' | '\n'))
                        .unwrap_or(rest.len())
                }
            } else {
                rest.find(|c: char| {
                    c.is_whitespace() || matches!(c, '&' | '"' | '\'' | ',' | ';' | ')' | ']')
                })
                .unwrap_or(rest.len())
            };
            out.push_str("[redacted]");
            cursor = val_start + val_end;
        }
    }
    out.push_str(&input[cursor..]);
    out
}

#[derive(Default)]
struct EventFieldVisitor {
    message: Option<String>,
    fields: Vec<String>,
}

impl EventFieldVisitor {
    fn push_value(&mut self, field: &Field, rendered: String) {
        let redacted = if is_sensitive_field_name(field.name()) {
            "[redacted]".to_string()
        } else {
            scrub_diagnostic_secrets(&rendered)
        };
        if field.name() == "message" {
            self.message = Some(redacted);
        } else {
            self.fields.push(format!("{}={redacted}", field.name()));
        }
    }

    fn finish(self) -> String {
        match (self.message, self.fields.is_empty()) {
            (Some(msg), true) => msg,
            (Some(msg), false) => format!("{msg} [{}]", self.fields.join(" ")),
            (None, false) => self.fields.join(" "),
            (None, true) => String::new(),
        }
    }
}

impl Visit for EventFieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.push_value(field, value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.push_value(field, format!("{value:?}"));
    }
}

#[cfg(test)]
mod tests {
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    fn sample_entry(msg: &str) -> DiagnosticLogEntry {
        DiagnosticLogEntry {
            timestamp: Utc::now(),
            level: "INFO".to_string(),
            target: "stream_api::routes::streams".to_string(),
            message: msg.to_string(),
        }
    }

    #[test]
    fn ring_store_evicts_oldest_at_capacity_and_returns_newest_first() {
        let store = RingDiagnosticsLogStore::new(3);
        store.push(sample_entry("one"));
        store.push(sample_entry("two"));
        store.push(sample_entry("three"));
        store.push(sample_entry("four"));

        let all = store.recent(10);
        let msgs: Vec<&str> = all.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(msgs, vec!["four", "three", "two"]);

        let top_two = store.recent(2);
        let top_msgs: Vec<&str> = top_two.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(top_msgs, vec!["four", "three"]);
    }

    #[test]
    fn ring_store_handles_zero_capacity_and_zero_limit() {
        let zero_cap = RingDiagnosticsLogStore::new(0);
        zero_cap.push(sample_entry("ignored"));
        assert!(zero_cap.recent(10).is_empty());

        let store = RingDiagnosticsLogStore::new(2);
        store.push(sample_entry("kept"));
        assert!(store.recent(0).is_empty());
    }

    #[test]
    fn ring_log_layer_captures_info_warn_error_for_stream_and_tower_http_targets() {
        let store = Arc::new(RingDiagnosticsLogStore::new(10));
        let subscriber = tracing_subscriber::registry().with(RingLogLayer::new(
            Arc::clone(&store) as Arc<dyn DiagnosticsLogStore>
        ));

        tracing::subscriber::with_default(subscriber, || {
            tracing::debug!(target: "stream_api::routes::streams", "debug ignored");
            tracing::info!(
                target: "stream_api::routes::streams",
                video_id = "vid-1",
                status = 200u16,
                "stream artifact served"
            );
            tracing::warn!(target: "tower_http::trace", latency_ms = 15u64, "slow request");
            tracing::error!(target: "stream_worker::pipeline", "transcode failed");
            tracing::info!(target: "sqlx::query", "external target ignored");
        });

        let logs = store.recent(10);
        assert_eq!(logs.len(), 3);
        assert_eq!(logs[0].level, "ERROR");
        assert_eq!(logs[0].target, "stream_worker::pipeline");
        assert_eq!(logs[0].message, "transcode failed");

        assert_eq!(logs[1].level, "WARN");
        assert_eq!(logs[1].target, "tower_http::trace");
        assert!(logs[1].message.contains("slow request"));
        assert!(logs[1].message.contains("latency_ms=15"));

        assert_eq!(logs[2].level, "INFO");
        assert_eq!(logs[2].target, "stream_api::routes::streams");
        assert!(logs[2].message.contains("stream artifact served"));
        assert!(logs[2].message.contains("video_id=vid-1"));
        assert!(logs[2].message.contains("status=200"));
    }

    #[test]
    fn ring_log_layer_scrubs_sensitive_fields_and_url_token_patterns() {
        let store = Arc::new(RingDiagnosticsLogStore::new(10));
        let subscriber = tracing_subscriber::registry().with(RingLogLayer::new(
            Arc::clone(&store) as Arc<dyn DiagnosticsLogStore>
        ));

        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(
                target: "stream_api::routes::auth",
                token = "super-secret-jwt-token",
                api_key = "sk-live-secret-123",
                auth_header = "Authorization: BEARER my-bearer-secret",
                basic_header = "Authorization: Basic dXNlcjpwYXNz",
                sigv4_header = "Authorization:\tAWS4-HMAC-SHA256 Credential=AKIA_SECRET/20261218/us-east-1/ecs/aws4_request, SignedHeaders=host, Signature=deadbeef",
                sig_header = "Authorization: Signature keyId=\"k1\",signature=\"sigscheme-secret\"",
                digest_header = "Authorization: Digest username=\"alice\", realm=\"vss\", response=\"digest-secret-hash\"",
                json_header = "{\"auth\":\"Authorization: Digest username=\\\"bob\\\", response=\\\"json-digest-secret\\\"\",\"ok\":true}",
                pb_hdr = "X-Playback-Token: pb-header-secret",
                sig_hdr = "X-Stream-Signature: sha256=stream-sig-secret",
                debug_hdr = "\"x-api-key\": \"debug-hdr-api-secret\"",
                raw_jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1MSJ9.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
                cookie_header = "Cookie: session=abc; stream_pb=cookie-secret-val",
                set_cookie_header = "Set-Cookie: stream_pb=set-cookie-secret; HttpOnly",
                api_hdr = "X-Api-Key: hdr-secret-999",
                "rejected postgres://dbuser:pg-pass-secret@db.internal:5432/vss {{\"token\":\"json-tok-secret\"}} token=\"quoted-token-secret\" Policy=cf-policy-secret and https://cdn.example.com/seg.m4s?TOKEN=signed-pb-secret&Signature=aws-sig-secret"
            );
        });

        let logs = store.recent(10);
        assert_eq!(logs.len(), 1);
        let msg = &logs[0].message;
        assert!(!msg.contains("super-secret-jwt-token"), "{msg}");
        assert!(!msg.contains("sk-live-secret-123"), "{msg}");
        assert!(!msg.contains("my-bearer-secret"), "{msg}");
        assert!(!msg.contains("dXNlcjpwYXNz"), "{msg}");
        assert!(!msg.contains("AKIA_SECRET"), "{msg}");
        assert!(!msg.contains("deadbeef"), "{msg}");
        assert!(!msg.contains("sigscheme-secret"), "{msg}");
        assert!(!msg.contains("digest-secret-hash"), "{msg}");
        assert!(!msg.contains("alice"), "{msg}");
        assert!(!msg.contains("json-digest-secret"), "{msg}");
        assert!(
            msg.contains("\"ok\":true") || msg.contains("\\\"ok\\\":true"),
            "{msg}"
        );
        assert!(!msg.contains("digest-secret-hash"), "{msg}");
        assert!(!msg.contains("alice"), "{msg}");
        assert!(!msg.contains("json-digest-secret"), "{msg}");
        assert!(
            msg.contains("\"ok\":true") || msg.contains("\\\"ok\\\":true"),
            "{msg}"
        );
        assert!(!msg.contains("pb-header-secret"), "{msg}");
        assert!(!msg.contains("stream-sig-secret"), "{msg}");
        assert!(!msg.contains("debug-hdr-api-secret"), "{msg}");
        assert!(
            !msg.contains("SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"),
            "{msg}"
        );
        assert!(!msg.contains("json-tok-secret"), "{msg}");
        assert!(!msg.contains("cf-policy-secret"), "{msg}");
        assert!(!msg.contains("cookie-secret-val"), "{msg}");
        assert!(!msg.contains("set-cookie-secret"), "{msg}");
        assert!(!msg.contains("hdr-secret-999"), "{msg}");
        assert!(!msg.contains("pg-pass-secret"), "{msg}");
        assert!(!msg.contains("quoted-token-secret"), "{msg}");
        assert!(!msg.contains("signed-pb-secret"), "{msg}");
        assert!(!msg.contains("aws-sig-secret"), "{msg}");
        assert!(msg.contains("[redacted]"), "{msg}");
    }
}
