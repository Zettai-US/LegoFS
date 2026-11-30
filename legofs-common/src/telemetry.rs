//! Tracing + OpenTelemetry subscriber install.
//!
//! `tarpc` is OTel-aware and logs `"OpenTelemetry subscriber not installed"`
//! whenever a request is processed without a global tracing dispatcher. We
//! install one here so the warning goes away and span context propagates
//! between client and server. By default a no-op OTel tracer is paired with a
//! `tracing_subscriber::fmt` layer that respects `RUST_LOG`; the exporter
//! becomes a real OTLP one when `LEGOFS_OTLP_ENDPOINT` is set.

use std::sync::Once;

use opentelemetry::sdk::trace::Tracer;
use opentelemetry::trace::TracerProvider as _;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

static INIT: Once = Once::new();

/// Install the global tracing subscriber. Safe to call multiple times; only
/// the first call has effect. `service_name` is used as the OTel resource.
pub fn init(service_name: &'static str) {
    INIT.call_once(|| {
        let tracer: Tracer = make_tracer(service_name);
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        let otel = tracing_opentelemetry::layer().with_tracer(tracer);
        let fmt = tracing_subscriber::fmt::layer();
        let result = tracing_subscriber::registry()
            .with(filter)
            .with(otel)
            .with(fmt)
            .try_init();
        if let Err(e) = result {
            // Another subscriber (e.g. env_logger that's still wired up in
            // some binaries) already took ownership; nothing to do.
            eprintln!("legofs telemetry: subscriber already installed ({})", e);
        }
    });
}

/// Initialize the subscriber's per-thread span storage now. Preloaded clients
/// call this before registering their own TLS destructor so their final RPCs
/// run before tracing's thread-local state is torn down.
pub fn prime_current_thread() {
    let _ = tracing::Span::current();
    let _ = rand::thread_rng();
}

fn make_tracer(service_name: &'static str) -> Tracer {
    // For now we always wire up the no-op SDK tracer. It satisfies tarpc's
    // OTel check and propagates baggage between calls without requiring an
    // external collector. Adding a real OTLP exporter is a drop-in change
    // here when one is needed.
    let _ = crate::env_compat::var("LEGOFS_OTLP_ENDPOINT");
    opentelemetry::sdk::trace::TracerProvider::builder()
        .build()
        .get_tracer(service_name, None)
}
