//! Tracing subscriber and optional OpenTelemetry OTLP exporter initialization.

use std::sync::Arc;

use opentelemetry::trace::TracerProvider as _;
use opentelemetry::KeyValue;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use stream_core::{DiagnosticsLogStore, ObservabilityConfig};
use tracing::warn;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

use crate::RingLogLayer;

/// Drop guard that flushes and shuts down any active OpenTelemetry tracer provider on exit.
#[derive(Default)]
pub struct OtelGuard {
    provider: Option<SdkTracerProvider>,
}

impl OtelGuard {
    /// Returns `true` when OpenTelemetry OTLP trace exporting was initialized cleanly.
    pub fn is_otlp_enabled(&self) -> bool {
        self.provider.is_some()
    }
}

const OTEL_SHUTDOWN_TIMEOUT_SECS: u64 = 5;

fn shutdown_otel_provider_blocking(provider: SdkTracerProvider) {
    let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
    if std::thread::Builder::new()
        .name("otel-shutdown".to_string())
        .spawn(move || {
            let _ = provider.shutdown();
            let _ = tx.send(());
        })
        .is_ok()
    {
        let _ = rx.recv_timeout(std::time::Duration::from_secs(OTEL_SHUTDOWN_TIMEOUT_SECS));
    }
}

impl Drop for OtelGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take() {
            shutdown_otel_provider_blocking(provider);
        }
    }
}

struct ScrubbingStdoutWriter(Vec<u8>);

impl ScrubbingStdoutWriter {
    fn new() -> Self {
        Self(Vec::with_capacity(256))
    }

    fn flush_line(&mut self) {
        if self.0.is_empty() {
            return;
        }
        let raw = String::from_utf8_lossy(&self.0);
        let scrubbed = crate::diagnostics::scrub_diagnostic_secrets(&raw);
        let _ = std::io::Write::write_all(&mut std::io::stdout(), scrubbed.as_bytes());
        self.0.clear();
    }
}

impl std::io::Write for ScrubbingStdoutWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.extend_from_slice(buf);
        if self.0.ends_with(b"\n") {
            self.flush_line();
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.flush_line();
        std::io::stdout().flush()
    }
}

impl Drop for ScrubbingStdoutWriter {
    fn drop(&mut self) {
        self.flush_line();
    }
}

/// Initializes `tracing_subscriber` with scrubbed stdout formatting, in-memory diagnostics ring logging,
/// and an optional OTLP/HTTP trace exporter when [`ObservabilityConfig::otlp_endpoint`] is set.
pub fn init_tracing(
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
    observability: &ObservabilityConfig,
) -> OtelGuard {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let otel_provider = build_otlp_tracer_provider(observability);
    let otel_layer = otel_provider.as_ref().map(|provider| {
        let tracer = provider.tracer(observability.service_name.clone());
        tracing_opentelemetry::layer().with_tracer(tracer)
    });

    let installed = tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer().with_writer(ScrubbingStdoutWriter::new))
        .with(RingLogLayer::new(diagnostics_logs))
        .with(otel_layer)
        .try_init()
        .is_ok();

    if !installed {
        if let Some(provider) = otel_provider {
            shutdown_otel_provider_blocking(provider);
        }
        return OtelGuard::default();
    }

    OtelGuard {
        provider: otel_provider,
    }
}

/// Builds an OTLP/HTTP [`SdkTracerProvider`] when [`ObservabilityConfig::otlp_endpoint`] is set.
pub fn build_otlp_tracer_provider(
    observability: &ObservabilityConfig,
) -> Option<SdkTracerProvider> {
    let endpoint = observability
        .otlp_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;

    let exporter = match SpanExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .build()
    {
        Ok(exporter) => exporter,
        Err(err) => {
            warn!(endpoint, error = %err, "failed to initialize OTLP span exporter; continuing without OTLP");
            return None;
        }
    };

    let resource = Resource::builder()
        .with_attributes([KeyValue::new(
            "service.name",
            observability.service_name.clone(),
        )])
        .build();

    Some(
        SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(resource)
            .build(),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::Router;
    use opentelemetry::trace::{Span, Tracer};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn build_otlp_tracer_provider_exports_span_and_flushes_without_panic() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let app = Router::new().route(
            "/v1/traces",
            post(move || {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                async { StatusCode::OK }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let obs = ObservabilityConfig {
            otlp_endpoint: Some(format!("http://{addr}/v1/traces")),
            service_name: "otel-unit-test".into(),
            ..Default::default()
        };
        let provider = build_otlp_tracer_provider(&obs).expect("provider should build");
        let tracer = provider.tracer("otel-unit-test");
        let mut span = tracer.start("test.span");
        span.end();

        // BatchSpanProcessor with reqwest-blocking-client runs off-Tokio and must NOT panic.
        tokio::task::spawn_blocking(move || {
            let _ = provider.force_flush();
            let _ = provider.shutdown();
        })
        .await
        .unwrap();

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(hits.load(Ordering::SeqCst) >= 1);
        server.abort();
    }
}
