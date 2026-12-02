//! Bounded-cardinality Prometheus text exposition (`0.0.4`) implementing [`MetricsRecorder`].

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;

use stream_core::MetricsRecorder;

const DEFAULT_HISTOGRAM_BUCKETS: [f64; 15] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
];
const MAX_LABEL_SERIES: usize = 512;

#[derive(Debug, Clone)]
struct HistogramState {
    buckets: [u64; DEFAULT_HISTOGRAM_BUCKETS.len()],
    sum: f64,
    count: u64,
}

impl Default for HistogramState {
    fn default() -> Self {
        Self {
            buckets: [0; DEFAULT_HISTOGRAM_BUCKETS.len()],
            sum: 0.0,
            count: 0,
        }
    }
}

impl HistogramState {
    fn observe(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        let clamped = value.max(0.0);
        self.sum += clamped;
        self.count = self.count.saturating_add(1);
        for (idx, bound) in DEFAULT_HISTOGRAM_BUCKETS.iter().enumerate() {
            if clamped <= *bound {
                self.buckets[idx] = self.buckets[idx].saturating_add(1);
                return;
            }
        }
    }

    fn write_series(&self, out: &mut String, metric: &str, extra_labels: &[(&str, &str)]) {
        let mut cumulative: u64 = 0;
        for (idx, bound) in DEFAULT_HISTOGRAM_BUCKETS.iter().enumerate() {
            cumulative = cumulative.saturating_add(self.buckets[idx]);
            let _ = write!(out, "{metric}_bucket{{");
            write_labels(out, extra_labels);
            if !extra_labels.is_empty() {
                out.push(',');
            }
            let _ = writeln!(out, "le=\"{bound}\"}} {cumulative}");
        }
        let _ = write!(out, "{metric}_bucket{{");
        write_labels(out, extra_labels);
        if !extra_labels.is_empty() {
            out.push(',');
        }
        let _ = writeln!(out, "le=\"+Inf\"}} {}", self.count);

        let _ = write!(out, "{metric}_sum");
        if !extra_labels.is_empty() {
            out.push('{');
            write_labels(out, extra_labels);
            out.push('}');
        }
        let _ = writeln!(out, " {:.6}", self.sum);

        let _ = write!(out, "{metric}_count");
        if !extra_labels.is_empty() {
            out.push('{');
            write_labels(out, extra_labels);
            out.push('}');
        }
        let _ = writeln!(out, " {}", self.count);
    }
}

#[derive(Debug, Default)]
struct MetricsState {
    http_requests: BTreeMap<(String, u16), u64>,
    http_duration: HistogramState,
    cache_lookups: BTreeMap<(String, &'static str), u64>,
    rate_limit_rejected: BTreeMap<String, u64>,
    uploads_bytes: BTreeMap<String, u64>,
    upload_resumptions: u64,
    upload_resumed_bytes_saved: u64,
    expired_uploads_reaped: u64,
    deletion_jobs: BTreeMap<String, u64>,
    deleted_bytes_reclaimed: u64,
    manifest_singleflight_coalesced: u64,
    transcode_jobs: BTreeMap<(String, String), u64>,
    transcode_duration: BTreeMap<String, HistogramState>,
    queue_claim_wait: HistogramState,
    webhook_outbox: BTreeMap<String, u64>,
    compute_dispatch: BTreeMap<(String, String), u64>,
    storage_errors: BTreeMap<String, u64>,
    worker_staging_pressure: u8,
    worker_jobs_active: u64,
    worker_disk_deferrals: u64,
}

/// Thread-safe Prometheus text (`0.0.4`) [`MetricsRecorder`] with bounded label cardinality.
#[derive(Debug, Default)]
pub struct PrometheusMetricsRecorder {
    inner: Mutex<MetricsState>,
}

impl PrometheusMetricsRecorder {
    /// Creates an empty [`PrometheusMetricsRecorder`].
    pub fn new() -> Self {
        Self::default()
    }
}

impl MetricsRecorder for PrometheusMetricsRecorder {
    fn record_http_request(&self, route: &str, status: u16, duration_secs: f64) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let route_norm = normalize_label(route);
        let route_key = bounded_label(&route_norm, &guard.http_requests, |(r, _), target| {
            r == target
        });
        let key = (route_key, status);
        increment_counter(&mut guard.http_requests, key);
        guard.http_duration.observe(duration_secs);
    }

    fn record_cache_lookup(&self, cache: &str, hit: bool) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let cache_norm = normalize_label(cache);
        let cache_key = bounded_label(&cache_norm, &guard.cache_lookups, |(c, _), target| {
            c == target
        });
        let result = if hit { "hit" } else { "miss" };
        increment_counter(&mut guard.cache_lookups, (cache_key, result));
    }

    fn record_rate_limit_rejected(&self, scope_kind: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let key = bounded_single_label(scope_kind, &guard.rate_limit_rejected);
        increment_counter(&mut guard.rate_limit_rejected, key);
    }

    fn record_upload_bytes(&self, method: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let key = bounded_single_label(method, &guard.uploads_bytes);
        let entry = guard.uploads_bytes.entry(key).or_insert(0);
        *entry = entry.saturating_add(bytes);
    }

    fn record_transcode_job(&self, status: &str, encoder: &str, duration_secs: Option<f64>) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let status_norm = normalize_label(status);
        let enc_norm = normalize_label(encoder);
        let enc_label = if guard.transcode_jobs.keys().any(|(_, enc)| enc == &enc_norm)
            || guard.transcode_duration.contains_key(&enc_norm)
            || (guard.transcode_jobs.len() < MAX_LABEL_SERIES
                && guard.transcode_duration.len() < MAX_LABEL_SERIES)
        {
            enc_norm
        } else {
            "other".to_string()
        };
        let status_label = bounded_label(&status_norm, &guard.transcode_jobs, |(s, _), target| {
            s == target
        });
        increment_counter(&mut guard.transcode_jobs, (status_label, enc_label.clone()));
        if let Some(secs) = duration_secs {
            guard
                .transcode_duration
                .entry(enc_label)
                .or_default()
                .observe(secs);
        }
    }

    fn record_queue_claim_wait(&self, wait_secs: f64) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.queue_claim_wait.observe(wait_secs);
    }

    fn record_webhook_outbox(&self, outcome: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let key = bounded_single_label(outcome, &guard.webhook_outbox);
        increment_counter(&mut guard.webhook_outbox, key);
    }

    fn record_compute_dispatch(&self, executor: &str, outcome: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let exec_norm = normalize_label(executor);
        let outcome_norm = normalize_label(outcome);
        let exec_label = bounded_label(&exec_norm, &guard.compute_dispatch, |(e, _), target| {
            e == target
        });
        let outcome_label =
            bounded_label(&outcome_norm, &guard.compute_dispatch, |(_, o), target| {
                o == target
            });
        increment_counter(&mut guard.compute_dispatch, (exec_label, outcome_label));
    }

    fn record_storage_error(&self, op: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let key = bounded_single_label(op, &guard.storage_errors);
        increment_counter(&mut guard.storage_errors, key);
    }

    fn record_worker_staging_pressure(&self, under_pressure: bool) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.worker_staging_pressure = u8::from(under_pressure);
    }

    fn record_worker_job_active(&self, active: bool) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if active {
            guard.worker_jobs_active = guard.worker_jobs_active.saturating_add(1);
        } else {
            guard.worker_jobs_active = guard.worker_jobs_active.saturating_sub(1);
        }
    }

    fn record_worker_disk_deferral(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.worker_disk_deferrals = guard.worker_disk_deferrals.saturating_add(1);
    }

    fn record_upload_resumed(&self, bytes_saved: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.upload_resumptions = guard.upload_resumptions.saturating_add(1);
        guard.upload_resumed_bytes_saved =
            guard.upload_resumed_bytes_saved.saturating_add(bytes_saved);
    }

    fn record_expired_upload_reaped(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.expired_uploads_reaped = guard.expired_uploads_reaped.saturating_add(1);
    }

    fn record_deletion_job(&self, outcome: &str, reclaimed_bytes: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let key = bounded_single_label(outcome, &guard.deletion_jobs);
        increment_counter(&mut guard.deletion_jobs, key);
        guard.deleted_bytes_reclaimed = guard
            .deleted_bytes_reclaimed
            .saturating_add(reclaimed_bytes);
    }

    fn record_manifest_singleflight_coalesced(&self) {
        let mut guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        guard.manifest_singleflight_coalesced =
            guard.manifest_singleflight_coalesced.saturating_add(1);
    }

    fn render_prometheus(&self) -> String {
        let guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut out = String::with_capacity(2048);

        out.push_str(
            "# HELP http_requests_total Total HTTP requests handled partitioned by route and status.\n\
             # TYPE http_requests_total counter\n",
        );
        for ((route, status), count) in &guard.http_requests {
            let status_str = status.to_string();
            let _ = writeln!(
                out,
                "http_requests_total{{route=\"{}\",status=\"{}\"}} {}",
                escape_label_value(route),
                escape_label_value(&status_str),
                count
            );
        }

        out.push_str(
            "# HELP http_request_duration_seconds HTTP request latency histogram in seconds.\n\
             # TYPE http_request_duration_seconds histogram\n",
        );
        guard
            .http_duration
            .write_series(&mut out, "http_request_duration_seconds", &[]);

        out.push_str(
            "# HELP stream_cache_hits_total Stream ready-status and manifest cache lookup outcomes.\n\
             # TYPE stream_cache_hits_total counter\n",
        );
        for ((cache, result), count) in &guard.cache_lookups {
            let _ = writeln!(
                out,
                "stream_cache_hits_total{{cache=\"{}\",result=\"{}\"}} {}",
                escape_label_value(cache),
                escape_label_value(result),
                count
            );
        }

        out.push_str(
            "# HELP rate_limit_rejected_total Control-plane requests rejected by rate limiting.\n\
             # TYPE rate_limit_rejected_total counter\n",
        );
        for (scope, count) in &guard.rate_limit_rejected {
            let _ = writeln!(
                out,
                "rate_limit_rejected_total{{scope=\"{}\"}} {}",
                escape_label_value(scope),
                count
            );
        }

        out.push_str(
            "# HELP uploads_bytes_total Total uploaded bytes committed partitioned by ingestion method.\n\
             # TYPE uploads_bytes_total counter\n",
        );
        for (method, bytes) in &guard.uploads_bytes {
            let _ = writeln!(
                out,
                "uploads_bytes_total{{method=\"{}\"}} {}",
                escape_label_value(method),
                bytes
            );
        }

        out.push_str(
            "# HELP transcode_jobs_total Transcode worker jobs partitioned by status and encoder.\n\
             # TYPE transcode_jobs_total counter\n",
        );
        for ((status, encoder), count) in &guard.transcode_jobs {
            let _ = writeln!(
                out,
                "transcode_jobs_total{{status=\"{}\",encoder=\"{}\"}} {}",
                escape_label_value(status),
                escape_label_value(encoder),
                count
            );
        }

        out.push_str(
            "# HELP transcode_duration_seconds Transcode job execution duration in seconds.\n\
             # TYPE transcode_duration_seconds histogram\n",
        );
        for (encoder, hist) in &guard.transcode_duration {
            hist.write_series(
                &mut out,
                "transcode_duration_seconds",
                &[("encoder", encoder.as_str())],
            );
        }

        out.push_str(
            "# HELP queue_claim_wait_seconds Delay between queued job readiness and worker claim.\n\
             # TYPE queue_claim_wait_seconds histogram\n",
        );
        guard
            .queue_claim_wait
            .write_series(&mut out, "queue_claim_wait_seconds", &[]);

        out.push_str(
            "# HELP webhook_outbox_total Webhook outbox delivery attempt outcomes.\n\
             # TYPE webhook_outbox_total counter\n",
        );
        for (outcome, count) in &guard.webhook_outbox {
            let _ = writeln!(
                out,
                "webhook_outbox_total{{outcome=\"{}\"}} {}",
                escape_label_value(outcome),
                count
            );
        }

        out.push_str(
            "# HELP compute_dispatch_total Compute executor push dispatch attempt outcomes.\n\
             # TYPE compute_dispatch_total counter\n",
        );
        for ((executor, outcome), count) in &guard.compute_dispatch {
            let _ = writeln!(
                out,
                "compute_dispatch_total{{executor=\"{}\",outcome=\"{}\"}} {}",
                escape_label_value(executor),
                escape_label_value(outcome),
                count
            );
        }

        out.push_str(
            "# HELP storage_errors_total Storage backend errors partitioned by operation.\n\
             # TYPE storage_errors_total counter\n",
        );
        for (op, count) in &guard.storage_errors {
            let _ = writeln!(
                out,
                "storage_errors_total{{op=\"{}\"}} {}",
                escape_label_value(op),
                count
            );
        }

        out.push_str(
            "# HELP stream_worker_staging_pressure 1 when staging filesystem free bytes is below min_free_staging_bytes.\n\
             # TYPE stream_worker_staging_pressure gauge\n",
        );
        let _ = writeln!(
            out,
            "stream_worker_staging_pressure {}",
            guard.worker_staging_pressure
        );

        out.push_str(
            "# HELP stream_worker_jobs_active Active transcode jobs currently running on this process.\n\
             # TYPE stream_worker_jobs_active gauge\n",
        );
        let _ = writeln!(
            out,
            "stream_worker_jobs_active {}",
            guard.worker_jobs_active
        );

        out.push_str(
            "# HELP stream_worker_disk_deferrals_total Total worker poll cycles deferred due to low staging disk headroom.\n\
             # TYPE stream_worker_disk_deferrals_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_worker_disk_deferrals_total {}",
            guard.worker_disk_deferrals
        );

        out.push_str(
            "# HELP stream_upload_resumptions_total Total interrupted upload sessions resumed cleanly.\n\
             # TYPE stream_upload_resumptions_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_upload_resumptions_total {}",
            guard.upload_resumptions
        );

        out.push_str(
            "# HELP stream_upload_resumed_bytes_saved_total Total previously uploaded bytes skipped via resumption.\n\
             # TYPE stream_upload_resumed_bytes_saved_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_upload_resumed_bytes_saved_total {}",
            guard.upload_resumed_bytes_saved
        );

        out.push_str(
            "# HELP stream_expired_uploads_reaped_total Total abandoned uploads cleaned after retention expiry.\n\
             # TYPE stream_expired_uploads_reaped_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_expired_uploads_reaped_total {}",
            guard.expired_uploads_reaped
        );

        out.push_str(
            "# HELP stream_deletion_jobs_total Video deletion outbox jobs partitioned by outcome.\n\
             # TYPE stream_deletion_jobs_total counter\n",
        );
        for (outcome, count) in &guard.deletion_jobs {
            let _ = writeln!(
                out,
                "stream_deletion_jobs_total{{outcome=\"{}\"}} {}",
                escape_label_value(outcome),
                count
            );
        }

        let completed_deletions = guard.deletion_jobs.get("completed").copied().unwrap_or(0);
        let failed_deletions = guard.deletion_jobs.get("failed").copied().unwrap_or(0);
        out.push_str(
            "# HELP stream_deletions_completed_total Total video deletions purged from storage cleanly.\n\
             # TYPE stream_deletions_completed_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_deletions_completed_total {completed_deletions}"
        );

        out.push_str(
            "# HELP stream_deletions_failed_total Total video deletion purge attempts scheduled for retry.\n\
             # TYPE stream_deletions_failed_total counter\n",
        );
        let _ = writeln!(out, "stream_deletions_failed_total {failed_deletions}");

        out.push_str(
            "# HELP stream_deleted_bytes_reclaimed_total Total storage bytes reclaimed by asynchronous video deletions.\n\
             # TYPE stream_deleted_bytes_reclaimed_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_deleted_bytes_reclaimed_total {}",
            guard.deleted_bytes_reclaimed
        );

        out.push_str(
            "# HELP stream_manifest_singleflight_coalesced_total Total thundering-herd cold manifest fetches coalesced by singleflight.\n\
             # TYPE stream_manifest_singleflight_coalesced_total counter\n",
        );
        let _ = writeln!(
            out,
            "stream_manifest_singleflight_coalesced_total {}",
            guard.manifest_singleflight_coalesced
        );

        out
    }
}

fn increment_counter<K: Ord>(map: &mut BTreeMap<K, u64>, key: K) {
    let entry = map.entry(key).or_insert(0);
    *entry = entry.saturating_add(1);
}

fn normalize_label(raw: &str) -> String {
    let normalized = raw.trim();
    if normalized.is_empty() {
        "unknown".to_string()
    } else {
        normalized.to_string()
    }
}

fn bounded_single_label<V>(raw: &str, map: &BTreeMap<String, V>) -> String {
    let normalized = normalize_label(raw);
    if map.contains_key(&normalized) || map.len() < MAX_LABEL_SERIES {
        normalized
    } else {
        "other".to_string()
    }
}

fn bounded_label<K, V, F>(normalized: &str, map: &BTreeMap<K, V>, exists: F) -> String
where
    F: Fn(&K, &str) -> bool,
{
    if map.len() < MAX_LABEL_SERIES || map.keys().any(|k| exists(k, normalized)) {
        normalized.to_string()
    } else {
        "other".to_string()
    }
}

fn write_labels(out: &mut String, labels: &[(&str, &str)]) {
    for (idx, (k, v)) in labels.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{k}=\"{}\"", escape_label_value(v));
    }
}

fn escape_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            c if c.is_control() => escaped.push(' '),
            _ => escaped.push(ch),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_recorder_formats_counters_histograms_and_escapes_labels() {
        let rec = PrometheusMetricsRecorder::new();
        rec.record_http_request("/v1/videos/{id}", 200, 0.042);
        rec.record_http_request("/v1/videos/{id}", 200, 0.080);
        rec.record_cache_lookup("manifest", true);
        rec.record_cache_lookup("ready_status", false);
        rec.record_rate_limit_rejected("tenant");
        rec.record_upload_bytes("tus", 4096);
        rec.record_transcode_job("ready", "cpu", Some(1.25));
        rec.record_queue_claim_wait(0.015);
        rec.record_webhook_outbox("delivered");
        rec.record_compute_dispatch("external_webhook", "compute_dispatch_failed");
        rec.record_storage_error("put\"\\line\nx");

        let rendered = rec.render_prometheus();
        assert!(rendered.contains("# TYPE http_requests_total counter"));
        assert!(
            rendered.contains("http_requests_total{route=\"/v1/videos/{id}\",status=\"200\"} 2")
        );
        assert!(rendered.contains("# TYPE http_request_duration_seconds histogram"));
        assert!(rendered.contains("http_request_duration_seconds_bucket{le=\"+Inf\"} 2"));
        assert!(rendered.contains("http_request_duration_seconds_count 2"));
        assert!(rendered.contains("stream_cache_hits_total{cache=\"manifest\",result=\"hit\"} 1"));
        assert!(rendered.contains("rate_limit_rejected_total{scope=\"tenant\"} 1"));
        assert!(rendered.contains("uploads_bytes_total{method=\"tus\"} 4096"));
        assert!(rendered.contains("transcode_jobs_total{status=\"ready\",encoder=\"cpu\"} 1"));
        assert!(rendered.contains("transcode_duration_seconds_count{encoder=\"cpu\"} 1"));
        assert!(rendered.contains("queue_claim_wait_seconds_count 1"));
        assert!(rendered.contains("webhook_outbox_total{outcome=\"delivered\"} 1"));
        assert!(rendered.contains(
            "compute_dispatch_total{executor=\"external_webhook\",outcome=\"compute_dispatch_failed\"} 1"
        ));
        assert!(rendered.contains(r#"storage_errors_total{op="put\"\\line\nx"} 1"#));
    }

    #[test]
    fn prometheus_recorder_enforces_series_cap_escapes_controls_and_ignores_non_finite() {
        let rec = PrometheusMetricsRecorder::new();

        // Fill transcode_jobs without duration observations so MAX_LABEL_SERIES still caps it.
        for idx in 0..=MAX_LABEL_SERIES + 10 {
            rec.record_transcode_job("ready", &format!("enc_{idx}"), None);
        }
        // Trimmed vs untrimmed label hits the same series without duplicating or bypassing cap.
        rec.record_http_request(" /v1/videos ", 200, f64::NAN);
        rec.record_http_request("/v1/videos", 200, f64::INFINITY);
        rec.record_http_request("/v1/videos", 200, -0.5);
        rec.record_http_request("/v1/videos", 200, 0.005);
        rec.record_storage_error("get\r\x07err");

        let rendered = rec.render_prometheus();
        assert!(rendered.contains("transcode_jobs_total{status=\"ready\",encoder=\"other\"} 11"));
        assert!(rendered.contains("http_requests_total{route=\"/v1/videos\",status=\"200\"} 4"));
        // Negative -0.5 clamped to 0.0 (+0.005) and NaN/Infinity ignored -> count = 2, bucket <=0.005 = 2.
        assert!(rendered.contains("http_request_duration_seconds_bucket{le=\"0.005\"} 2"));
        assert!(rendered.contains("http_request_duration_seconds_count 2"));
        assert!(rendered.contains(r#"storage_errors_total{op="get\r err"} 1"#));
    }

    #[test]
    fn prometheus_metrics_render_resumption_deletion_cache_and_worker_series() {
        let rec = PrometheusMetricsRecorder::new();
        rec.record_upload_resumed(524_288);
        rec.record_upload_resumed(1_048_576);
        rec.record_expired_upload_reaped();
        rec.record_deletion_job("completed", 4_194_304);
        rec.record_deletion_job("failed", 0);
        rec.record_manifest_singleflight_coalesced();
        rec.record_manifest_singleflight_coalesced();
        rec.record_cache_lookup("manifest", true);
        rec.record_worker_job_active(true);
        rec.record_worker_job_active(true);
        rec.record_worker_job_active(false);
        rec.record_worker_disk_deferral();
        rec.record_worker_staging_pressure(true);

        let rendered = rec.render_prometheus();
        assert!(rendered.contains("stream_upload_resumptions_total 2"));
        assert!(rendered.contains("stream_upload_resumed_bytes_saved_total 1572864"));
        assert!(rendered.contains("stream_expired_uploads_reaped_total 1"));
        assert!(rendered.contains("stream_deletions_completed_total 1"));
        assert!(rendered.contains("stream_deletions_failed_total 1"));
        assert!(rendered.contains("stream_deletion_jobs_total{outcome=\"completed\"} 1"));
        assert!(rendered.contains("stream_deleted_bytes_reclaimed_total 4194304"));
        assert!(rendered.contains("stream_manifest_singleflight_coalesced_total 2"));
        assert!(rendered.contains("stream_cache_hits_total{cache=\"manifest\",result=\"hit\"} 1"));
        assert!(rendered.contains("stream_worker_jobs_active 1"));
        assert!(rendered.contains("stream_worker_disk_deferrals_total 1"));
        assert!(rendered.contains("stream_worker_staging_pressure 1"));
    }
}
