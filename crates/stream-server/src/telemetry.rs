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

impl Drop for OtelGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take() {
            let _ = provider.shutdown();
        }
    }
}

/// Initializes `tracing_subscriber` with stdout formatting, in-memory diagnostics ring logging,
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

    let _ = tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .with(RingLogLayer::new(diagnostics_logs))
        .with(otel_layer)
        .try_init();

    OtelGuard {
        provider: otel_provider,
    }
}

fn build_otlp_tracer_provider(observability: &ObservabilityConfig) -> Option<SdkTracerProvider> {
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
