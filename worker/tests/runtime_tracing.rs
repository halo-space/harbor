#![cfg(feature = "runtime-tracing")]

use harbor::downloader::{self, http::Http};
use harbor::net::Mode;
use harbor::scheduler::Init;
use harbor::trace::{Snapshot, Tracing};
use harbor::{Memory, Request};
use worker::{Config, Engine};

struct Closed;

#[harbor::harbor::async_trait]
impl harbor::load::Load for Closed {
    async fn load(&self) -> Result<Option<harbor::load::Message>, harbor::load::Error> {
        Ok(None)
    }
}

#[tokio::test]
async fn worker_samples_only_when_requested() {
    let (reporter, records) = fastrace::collector::TestReporter::new();
    fastrace::set_reporter(reporter, fastrace::collector::Config::default());

    for (sampling, parent, expected) in [
        (None, Some(42), false),
        (Some(Tracing::all()), None, false),
        (Some(Tracing::all()), Some(42), true),
        (Some(Tracing::sample(0.0).unwrap()), Some(42), true),
    ] {
        // A mode mismatch stops the long-running Worker after one claim, without network or signals.
        let scheduler = Memory::new().with_modes([Mode::Browser]).unwrap();
        let mut request = Request::new("https://example.com/")
            .unwrap()
            .with_mode(Mode::Browser);
        request.task_id = "task".into();
        request.trace_id = "trace".into();
        request.parent_span_id = parent;
        scheduler
            .init("trace".into(), Snapshot::code("task"), vec![request])
            .await
            .unwrap();

        let worker = Engine::new(Config::default());
        let worker = match sampling {
            Some(tracing) => worker.with_tracing(tracing),
            None => worker,
        };
        let worker = worker
            .with_scheduler(scheduler.clone())
            .with_load(Closed)
            .with_downloader(Http::new())
            .with_topic("articles");
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), worker.run())
            .await
            .expect("mode mismatch must stop the Worker");
        assert!(matches!(
            result,
            Err(harbor::Error::Download(downloader::Error::UnsupportedMode(
                _
            )))
        ));
        assert_eq!(scheduler.queued_len(), 1);
        assert_eq!(scheduler.processing_len(), 0);

        fastrace::flush();
        let spans = std::mem::take(&mut *records.lock());
        if expected {
            let root = spans
                .iter()
                .find(|span| span.name == "crawler.request")
                .unwrap();
            assert_eq!(root.parent_id.0, 42);
            assert!(
                spans
                    .iter()
                    .any(|span| span.name == "downloader.fetch" && span.trace_id == root.trace_id)
            );
        } else {
            assert!(spans.is_empty());
        }
    }
}
