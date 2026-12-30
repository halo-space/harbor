use std::borrow::Cow;
use std::sync::OnceLock;
use std::time::Duration;

use fastrace::collector::{Config, Reporter, SpanRecord};
use fastrace_opentelemetry::OpenTelemetryReporter;
use opentelemetry::InstrumentationScope;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::Resource;

static ENDPOINT: OnceLock<Option<(String, String)>> = OnceLock::new();

pub(super) fn install(endpoint: &str, service: &str) {
    let configured = ENDPOINT.get_or_init(|| {
        // The global collector outlives individual Worker runtimes.
        let url = endpoint.to_owned();
        let name = service.to_owned();
        let reporter = std::thread::Builder::new()
            .name("harbor-otlp".into())
            .spawn(move || build(&url, &name))
            .ok()?
            .join()
            .ok()??;
        fastrace::set_reporter(reporter, Config::default());
        Some((endpoint.to_owned(), service.to_owned()))
    });
    match configured {
        Some((url, name)) if url != endpoint || name != service => {
            tracing::warn!(
                "OTLP already configured; keeping the first process-wide endpoint and service"
            );
        }
        None => tracing::warn!("could not initialize OTLP; continuing without export"),
        _ => (),
    }
}

fn build(endpoint: &str, service: &str) -> Option<Batch> {
    let url = url::Url::parse(endpoint).ok()?;
    if !matches!(url.scheme(), "https" | "http")
        || url.password().is_some()
        || !url.username().is_empty()
        || url.query().is_some()
        || url.fragment().is_some()
        || service.trim().is_empty()
    {
        return None;
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    let timeout = Duration::from_secs(3);
    let exporter = {
        let _enter = rt.enter();
        if url.path().ends_with("/v1/traces") {
            SpanExporter::builder()
                .with_http()
                .with_endpoint(endpoint)
                .with_timeout(timeout)
                .build()
                .ok()?
        } else {
            SpanExporter::builder()
                .with_tonic()
                .with_endpoint(endpoint)
                .with_timeout(timeout)
                .build()
                .ok()?
        }
    };
    let resource = Resource::builder_empty()
        .with_service_name(service.to_string())
        .build();
    let reporter = OpenTelemetryReporter::new(
        exporter,
        Cow::Owned(resource),
        InstrumentationScope::builder("halo-harbor").build(),
    )
    .with_block_on(move |future| rt.block_on(future));
    Some(Batch(reporter))
}

// Keep large response bodies from accumulating in a single OTLP message.
struct Batch(OpenTelemetryReporter);

impl Reporter for Batch {
    fn report(&mut self, spans: Vec<SpanRecord>) {
        const LIMIT: usize = 3 * 1024 * 1024;
        let mut batch = Vec::new();
        let mut bytes = 0;
        for span in spans {
            let size = 256
                + span.name.len()
                + span
                    .properties
                    .iter()
                    .chain(span.events.iter().flat_map(|e| &e.properties))
                    .map(|(key, v)| key.len() + v.len() + 32)
                    .sum::<usize>();
            if bytes + size > LIMIT && !batch.is_empty() {
                self.0.report(std::mem::take(&mut batch));
                bytes = 0;
            }
            bytes += size;
            batch.push(span);
        }
        if !batch.is_empty() {
            self.0.report(batch);
        }
    }
}
