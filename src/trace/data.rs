use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Arc, Mutex};

use crate::net;
use fastrace::future::FutureExt;
use fastrace::prelude::{Event, LocalSpan, Span, SpanContext};
use serde_json::{Value, json};

mod redact;
use super::tracing::bounded_identity;
use redact::Redactor;

#[derive(Clone)]
pub(crate) struct Data(Arc<Mutex<Redactor>>);

tokio::task_local! {
    static CURRENT: Option<Data>;
}

pub(crate) fn current() -> Option<Data> {
    CURRENT.try_with(Clone::clone).ok().flatten()
}

pub(super) fn scope<F: Future>(
    sensitive: &BTreeSet<String>,
    span: Span,
    future: F,
) -> impl Future<Output = F::Output> + use<F> {
    let data = SpanContext::from_span(&span)
        .filter(|ctx| ctx.sampled)
        .map(|_| Data(Arc::new(Mutex::new(Redactor::new(sensitive.clone())))));
    resume(data, future.in_span(span))
}

pub(super) fn resume<F: Future>(data: Option<Data>, future: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(data, future)
}

pub(crate) fn parent_id() -> Option<u64> {
    current()?;
    SpanContext::current_local_parent()
        .map(|ctx| ctx.span_id.0)
        .filter(|id| *id != 0)
}

pub(crate) fn enqueue(requests: &mut [net::Request], parent: &str) {
    let Some(id) = parent_id() else { return };
    for request in requests {
        request.parent_span_id = Some(id);
        event(
            "request.enqueue",
            [
                ("parent_request_id", bounded_identity(parent)),
                ("request_id", bounded_identity(&request.id)),
                ("node", bounded_identity(request.node_key())),
            ],
        );
    }
}

fn with_redactor(f: impl FnOnce(&mut Redactor)) {
    if let Some(data) = current()
        && let Ok(mut redact) = data.0.lock()
    {
        // User-provided Item serializers must not be able to fail the crawl via tracing.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&mut redact)));
    }
}

pub(crate) fn middleware(hook: &'static str, spec: &crate::middleware::Spec) {
    with_redactor(|redact| {
        event(
            "middleware",
            [
                ("hook", hook.into()),
                ("name", spec.name.clone()),
                ("args", redact.json("", spec.args.clone())),
            ],
        )
    });
}

pub(crate) fn event<const N: usize>(name: &'static str, attrs: [(&'static str, String); N]) {
    if current().is_some() {
        LocalSpan::add_event(Event::new(name).with_properties(|| attrs));
    }
}

pub(crate) fn field(kind: &'static str, name: &str, row: Option<usize>, value: &Value) {
    with_redactor(|redact| {
        event(
            kind,
            [
                ("name", name.to_string()),
                ("row", row.map(|r| r.to_string()).unwrap_or_default()),
                ("value", redact.json(name, value.clone())),
            ],
        )
    });
}

fn media(headers: &net::Headers) -> String {
    headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

pub(crate) fn request(request: &net::Request) {
    with_redactor(|redact| {
        let headers = redact.headers(&request.headers, &request.cookies);
        let url = redact.url(&request.url);
        let vals = redact.json("", json!(request.vals));
        let kwargs = redact.json("", json!(request.kwargs));
        let body = match &request.body {
            net::Body::Json(v) => Some(redact.json("", v.clone())),
            net::Body::Text(t) => redact
                .body(t, &media(&request.headers), t.len())
                .map(|p| p.0),
            net::Body::Bytes(b) => std::str::from_utf8(b)
                .ok()
                .and_then(|t| redact.body(t, &media(&request.headers), b.len()))
                .map(|p| p.0),
            net::Body::Empty => None,
        };
        LocalSpan::add_properties(|| {
            [
                ("request.url", redact.plain(&url)),
                ("request.headers", redact.plain(&headers)),
                ("request.vals", redact.plain(&vals)),
                ("request.kwargs", redact.plain(&kwargs)),
            ]
        });
        if let Some(body) = body {
            LocalSpan::add_property(|| ("request.body", body));
        }
    });
}

pub(crate) fn response(response: &net::Response, index: usize) {
    with_redactor(|redact| {
        let bytes = response.body().len();
        let headers = redact.headers(&response.headers, &response.cookies);
        let url = redact.url(&response.url);
        let media = if response.request.mode == net::Mode::Browser {
            "text/html".into()
        } else {
            media(&response.headers)
        };
        let body = response
            .text()
            .ok()
            .and_then(|text| redact.body(&text, &media, bytes));
        LocalSpan::add_properties(|| {
            [
                ("response.index", index.to_string()),
                ("response.url", redact.plain(&url)),
                ("response.headers", redact.plain(&headers)),
                ("response.body_bytes", bytes.to_string()),
            ]
        });
        match body {
            Some((body, truncated)) => LocalSpan::add_properties(|| {
                [
                    ("response.body", body),
                    ("response.truncated", truncated.to_string()),
                ]
            }),
            None => LocalSpan::add_property(|| ("response.omitted", "true")),
        }
    });
}

pub(crate) fn item(item: &dyn crate::item::Item) {
    with_redactor(|redact| {
        if let Ok(values) = item.values() {
            event(
                "item",
                [
                    ("id", bounded_identity(item.id())),
                    ("values", redact.json("", json!(values))),
                ],
            );
        }
    });
}
