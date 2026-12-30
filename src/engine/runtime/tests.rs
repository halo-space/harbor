use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{Notify, oneshot};
use tracing::instrument::WithSubscriber;

use super::*;

struct Books(crate::Tx);
impl crate::Spider for Books {
    type Item = crate::item::Map;
    fn name(&self) -> &str {
        "books"
    }
    fn tx(&self) -> &crate::Tx {
        &self.0
    }
}

#[test]
fn startup_futures_do_not_embed_the_runtime_lifecycle() {
    let mut runtime = engine::Engine::new().with_spider(Books).build();
    let start = std::mem::size_of_val(&runtime.start());
    let idle = std::mem::size_of_val(&runtime.idle());
    assert!(start < 4096 && idle < 4096, "start={start}, idle={idle}");
}

#[tokio::test]
async fn static_and_loaded_starts_share_admission_and_commit_only_after_init() {
    use crate::engine::init::Init;
    use crate::engine::load::tests::Queue;
    use crate::scheduler::Scheduler;

    struct Mark;
    #[async_trait]
    impl middleware::Middleware for Mark {
        async fn before_scheduler(
            &self,
            request: crate::Request,
            _: &middleware::Spec,
        ) -> Result<middleware::Next<crate::Request>, middleware::Error> {
            assert!(!request.vals.contains_key("marked"));
            Ok(middleware::Next::Continue(request.with_val("marked", true)))
        }
    }

    let mut config = crate::config::Config::from_yaml(
        r#"
spider:
  name: books
  start:
    - node: index
      url: https://example.com/books
      allow_url_pattern: ['^https://example\.com/catalog/']
      middlewares:
        - {name: dedup, hook: before_scheduler, args: {key: ["$request.url"], ttl: -1}}
    - node: index
      url: https://example.com/books
      allow_url_pattern: ['^https://example\.com/books$']
      middlewares:
        - {name: mark, hook: before_scheduler}
        - {name: dedup, hook: before_scheduler, args: {key: ["$request.url"], ttl: -1}}
graph: {nodes: {index: {}}}
"#,
    )
    .unwrap();
    config.spider.start.push(config.spider.start[1].clone());
    let engine = || {
        engine::Engine::new()
            .with_spider(Books)
            .with_middleware("mark", Mark)
    };
    let runtime = engine().with_rules(config.clone()).build();
    runtime.init.init(runtime.scheduler.clone()).await.unwrap();
    let starts = runtime.scheduler.next_requests(10).await.unwrap();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].vals["marked"], true);
    let skipped = |dedup| crate::stats::Counter {
        total: 1 + dedup,
        filter: 1,
        dedup,
        ..Default::default()
    };
    assert_eq!(
        runtime.scheduler.trace_stats(&starts[0].trace_id)["index"],
        skipped(1)
    );

    let snapshot = crate::trace::Snapshot::rules("books", config);
    let messages = ["conflict", "accepted", "duplicate"]
        .map(|id| crate::load::Message::new("books", id, snapshot.clone()));
    let mut runtime = engine().with_load(Queue::new(messages)).build();
    let scheduler = runtime.scheduler.clone();
    // A rejected initialization must not suppress the next valid trace.
    crate::scheduler::Init::init(&*scheduler, "conflict".into(), snapshot, vec![])
        .await
        .unwrap();
    let (_stop, stopped) = oneshot::channel();
    runtime.load.take().unwrap()(scheduler.clone(), stopped, Default::default())
        .await
        .unwrap();
    assert_eq!(scheduler.trace_len(), 3);
    let starts = scheduler.next_requests(10).await.unwrap();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].trace_id, "accepted");
    assert_eq!(starts[0].vals["marked"], true);
    assert_eq!(scheduler.trace_stats("conflict")["index"], skipped(0));
    assert_eq!(scheduler.trace_stats("accepted")["index"], skipped(1));
    assert_eq!(scheduler.trace_stats("duplicate")["index"], skipped(2));
}

#[tokio::test]
async fn skipped_starts_are_counted_even_without_a_queued_request() {
    use crate::engine::init::Init;
    use crate::scheduler::Scheduler;

    struct Skip;
    #[async_trait]
    impl middleware::Middleware for Skip {
        async fn before_scheduler(
            &self,
            request: crate::Request,
            spec: &middleware::Spec,
        ) -> Result<middleware::Next<crate::Request>, middleware::Error> {
            if spec.name == "validate" && request.node_key() == "index" {
                return Ok(middleware::Next::Continue(request));
            }
            Ok(middleware::Next::Skip)
        }
    }

    let config = crate::config::Config::from_yaml(
        r#"
spider:
  name: books
  start:
    - node: index
      url: https://example.com/books
      middlewares: [{name: hide, hook: before_scheduler}]
    - node: detail
      url: https://example.com/book
      middlewares: [{name: validate, hook: before_scheduler}]
graph: {nodes: {index: {}, detail: {}}}
"#,
    )
    .unwrap();
    let runtime = engine::Engine::new()
        .with_spider(Books)
        .with_middleware("hide", Skip)
        .with_middleware("validate", Skip)
        .with_rules(config)
        .build();
    runtime.init.init(runtime.scheduler.clone()).await.unwrap();
    let id = runtime.scheduler.trace_ids().pop().unwrap();
    let stats = runtime.scheduler.trace_stats(&id);
    assert_eq!(runtime.scheduler.queued_len(), 0);
    assert_eq!((stats["index"].total, stats["index"].filter), (1, 1));
    assert_eq!((stats["detail"].total, stats["detail"].validate), (1, 1));
    let stored = runtime.scheduler.trace(&id).await.unwrap().unwrap();
    assert!(stored.initial_stats().unwrap().is_empty());
}

#[tokio::test]
async fn rules_check_active_middleware_before_creating_any_trace() {
    use crate::engine::load::tests::{Queue, message};

    let config = crate::config::Config::from_yaml(
        r#"
spider: {name: books, start: [{node: index, url: "https://example.com/books"}]}
graph:
  nodes:
    index:
      middlewares:
        - {name: missing, hook: before_item, key: export}
    detail: {}
  edges:
    - {from: index, kind: request, request: {node: detail, url: /detail}}
    - {from: index, kind: item}
item:
  schema:
    fields: {title: {type: string}}
"#,
    )
    .unwrap();
    let engine = || engine::Engine::new().with_spider(Books);
    let runtime = engine().with_rules(config.clone()).build();
    let error = runtime.open().await.unwrap_err().to_string();
    for part in ["index", "missing", "before_item"] {
        assert!(error.contains(part), "{error}");
    }
    assert_eq!(runtime.scheduler().trace_len(), 0);
    assert_eq!(runtime.scheduler().queued_len(), 0);

    let mut invalid = message("invalid");
    invalid.snapshot.dsl = Some(config.clone());
    invalid.validate().unwrap();
    let mut skipped = message("skipped");
    let mut config = config;
    let specs = &mut config.graph.nodes.get_mut("index").unwrap().middlewares;
    let mut skip = specs[0].clone();
    skip.skip = true;
    specs.push(skip);
    skipped.snapshot.dsl = Some(config);
    let mut runtime = engine().with_load(Queue::new([invalid, skipped])).build();
    let (_stop, stopped) = oneshot::channel();
    let scheduler = runtime.scheduler.clone();
    runtime.load.take().unwrap()(scheduler.clone(), stopped, Default::default())
        .await
        .unwrap();
    assert_eq!(scheduler.trace_ids(), ["skipped"]);
    assert_eq!(scheduler.queued_len(), 1);
}

#[tokio::test]
async fn rules_check_start_and_child_request_hooks_including_error_handlers() {
    use crate::engine::load::tests::message;

    let mut config = message("books").snapshot.dsl.unwrap();
    let mut child = config.spider.start[0].clone();
    child
        .transport
        .middlewares
        .push(middleware::Spec::new("child").hook("error_parse"));
    config.graph.edges.push(
        serde_json::from_value(serde_json::json!({
            "from": "index", "kind": "request", "request": child
        }))
        .unwrap(),
    );
    config.spider.start[0]
        .transport
        .middlewares
        .push(middleware::Spec::new("start").hook("after_download"));
    for hook in ["after_download", "error_parse"] {
        let runtime = engine::Engine::new()
            .with_spider(Books)
            .with_rules(config.clone())
            .build();
        let error = runtime.open().await.unwrap_err().to_string();
        assert!(error.contains(hook), "{error}");
        assert_eq!(runtime.scheduler().trace_len(), 0);
        config.spider.start[0].transport.middlewares.clear();
    }
}

#[tokio::test]
async fn engine_with_load_validates_before_init_and_resolves_topics() {
    use crate::engine::load::tests::{Queue, message};
    use crate::scheduler::Scheduler;

    let mut missing_ai = message("ai");
    missing_ai.snapshot.dsl = Some(
        serde_saphyr::from_str(
            r#"
spider: {name: books, start: [{node: index, url: "https://example.com/books"}]}
graph:
  nodes:
    index:
      fields:
        title:
          selectors: [{kind: ai, expr: "extract title"}]
  edges: []
"#,
        )
        .unwrap(),
    );
    let mut explicit = message("explicit");
    explicit.snapshot.dsl.as_mut().unwrap().spider.topic = Some("prices".into());
    let mut runtime = engine::Engine::new()
        .with_spider(Books)
        .with_topic("library")
        .with_load(Queue::new([missing_ai, message("fallback"), explicit]))
        .build();
    let (_stop, stopped) = oneshot::channel();
    let scheduler = runtime.scheduler.clone();
    let load = runtime.load.take().unwrap();
    load(scheduler.clone(), stopped, Default::default())
        .await
        .unwrap();
    assert_eq!(scheduler.trace_ids(), ["explicit", "fallback"]);
    let requests = scheduler.next_requests(2).await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        let expected = if request.trace_id == "explicit" {
            "prices"
        } else {
            "library"
        };
        assert_eq!(request.vals["topic"], expected);
    }
}

struct TestDownload {
    fetches: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl downloader::Download for TestDownload {
    async fn open(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn fetch(
        &self,
        request: crate::net::Request,
    ) -> impl futures_util::Stream<Item = Result<crate::net::Response, downloader::Error>> + Send
    {
        futures_util::stream::once(async move {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            Ok(crate::net::Response::new(
                request,
                crate::net::StatusCode(200),
                bytes::Bytes::new(),
            ))
        })
    }
}

struct TestExecutor;

impl engine::contract::Execute for TestExecutor {
    async fn allowed_domains(
        &self,
        _request: &crate::net::Request,
    ) -> Result<Vec<String>, crate::Error> {
        Ok(Vec::new())
    }

    fn validate(&self, _request: &crate::net::Request) -> Result<(), crate::Error> {
        Ok(())
    }

    async fn parse(
        &self,
        _request: crate::net::Request,
        _response: crate::net::Response,
    ) -> Result<Vec<serde_json::Value>, crate::Error> {
        Ok(Vec::new())
    }
}

struct TestStore;

impl crate::item::Store for TestStore {
    async fn open(&self) -> Result<(), crate::item::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), crate::item::Error> {
        Ok(())
    }

    async fn submit(&self, _payload: &crate::payload::Payload) -> Result<(), crate::item::Error> {
        Ok(())
    }
}

#[derive(Clone)]
struct RecordedEvents {
    values: Arc<Mutex<Vec<String>>>,
    next_span: Arc<AtomicU64>,
}

impl RecordedEvents {
    fn new(values: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            values,
            next_span: Arc::new(AtomicU64::new(1)),
        }
    }
}

impl tracing::Subscriber for RecordedEvents {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Visitor(String);

        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                let _ = write!(&mut self.0, " {}={value:?}", field.name());
            }
        }

        let mut visitor = Visitor(String::new());
        event.record(&mut visitor);
        self.values.lock().unwrap().push(visitor.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

struct IdleScheduler {
    claims: Mutex<Vec<Instant>>,
    pending_checks: AtomicUsize,
}

impl IdleScheduler {
    fn new() -> Self {
        Self {
            claims: Mutex::new(Vec::new()),
            pending_checks: AtomicUsize::new(0),
        }
    }
}

impl scheduler::Scheduler for IdleScheduler {
    async fn open(&self, _concurrency: usize) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn push(&self, _payload: crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn trace(
        &self,
        _trace_id: &str,
    ) -> Result<Option<crate::trace::Snapshot>, scheduler::Error> {
        Ok(None)
    }

    async fn next_requests(
        &self,
        _limit: usize,
    ) -> Result<Vec<crate::net::Request>, scheduler::Error> {
        self.claims.lock().unwrap().push(Instant::now());
        Ok(Vec::new())
    }

    async fn has_pending_requests(&self) -> Result<bool, scheduler::Error> {
        Ok(self.pending_checks.fetch_add(1, Ordering::SeqCst) == 0)
    }

    async fn ack(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn release(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn refresh_lease(
        &self,
        _payload: &crate::payload::Payload,
    ) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn success(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn failure(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }
}

struct FailingDownload;

impl downloader::Download for FailingDownload {
    async fn open(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        Err(downloader::Error::InvalidConfig(
            "downloader close failed".to_string(),
        ))
    }

    fn fetch(
        &self,
        _request: crate::net::Request,
    ) -> impl futures_util::Stream<Item = Result<crate::net::Response, downloader::Error>> + Send
    {
        futures_util::stream::once(async move { unreachable!() })
    }
}

struct FailingStore;

impl crate::item::Store for FailingStore {
    async fn open(&self) -> Result<(), crate::item::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), crate::item::Error> {
        Err(crate::item::Error::Message(
            "store close failed".to_string(),
        ))
    }

    async fn submit(&self, _payload: &crate::payload::Payload) -> Result<(), crate::item::Error> {
        Ok(())
    }
}

struct FailingScheduler;

impl scheduler::Scheduler for FailingScheduler {
    async fn open(&self, _concurrency: usize) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), scheduler::Error> {
        Err(scheduler::Error::Message(
            "scheduler close failed".to_string(),
        ))
    }

    async fn push(&self, _payload: crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn trace(
        &self,
        _trace_id: &str,
    ) -> Result<Option<crate::trace::Snapshot>, scheduler::Error> {
        Ok(None)
    }

    async fn next_requests(
        &self,
        _limit: usize,
    ) -> Result<Vec<crate::net::Request>, scheduler::Error> {
        Ok(Vec::new())
    }

    async fn has_pending_requests(&self) -> Result<bool, scheduler::Error> {
        Ok(false)
    }

    async fn ack(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn release(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn refresh_lease(
        &self,
        _payload: &crate::payload::Payload,
    ) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn success(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn failure(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }
}

struct FailingLifecycle;

#[async_trait]
impl middleware::Middleware for FailingLifecycle {
    async fn before_spider(&self, _spec: &middleware::Spec) -> Result<(), middleware::Error> {
        Err(middleware::Error::Message(
            "before_spider failed".to_string(),
        ))
    }

    async fn after_spider(&self, _spec: &middleware::Spec) -> Result<(), middleware::Error> {
        Err(middleware::Error::Message(
            "after_spider failed".to_string(),
        ))
    }
}

struct BlockingInit {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

struct ClaimScheduler {
    started: Arc<Notify>,
    release: Arc<Notify>,
    batches: Mutex<std::collections::VecDeque<Vec<crate::net::Request>>>,
    returned: Mutex<Vec<String>>,
    claims: Arc<AtomicUsize>,
    successes: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl scheduler::Scheduler for ClaimScheduler {
    async fn open(&self, _concurrency: usize) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), scheduler::Error> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn push(&self, _payload: crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn trace(
        &self,
        _trace_id: &str,
    ) -> Result<Option<crate::trace::Snapshot>, scheduler::Error> {
        Ok(None)
    }

    async fn next_requests(
        &self,
        _limit: usize,
    ) -> Result<Vec<crate::net::Request>, scheduler::Error> {
        self.claims.fetch_add(1, Ordering::SeqCst);
        let requests = {
            let mut batches = self.batches.lock().unwrap();
            let Some(batch) = batches.pop_front() else {
                return Ok(Vec::new());
            };
            if !batches.is_empty() {
                return Ok(batch);
            }
            batch
        };
        self.started.notify_one();
        self.release.notified().await;
        Ok(requests)
    }

    async fn has_pending_requests(&self) -> Result<bool, scheduler::Error> {
        Ok(false)
    }

    async fn ack(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn release(&self, payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        self.returned.lock().unwrap().push(payload.id.clone());
        Ok(())
    }

    async fn refresh_lease(
        &self,
        _payload: &crate::payload::Payload,
    ) -> Result<(), scheduler::Error> {
        Ok(())
    }

    async fn success(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        self.successes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn failure(&self, _payload: &crate::payload::Payload) -> Result<(), scheduler::Error> {
        Ok(())
    }
}

impl engine::init::Init<scheduler::Memory> for BlockingInit {
    async fn init(
        &self,
        scheduler: Arc<scheduler::Memory>,
    ) -> Result<engine::init::Output, crate::Error> {
        let mut request = crate::net::Request::new("https://example.com/pending")
            .map_err(|error| crate::Error::message(error.to_string()))?;
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        crate::scheduler::Init::init(
            scheduler.as_ref(),
            "trace-1".to_string(),
            crate::trace::Snapshot::code("task-1"),
            vec![request],
        )
        .await
        .map_err(crate::Error::Scheduler)?;
        self.started.notify_one();
        self.release.notified().await;
        Ok(engine::init::Output::Consume)
    }
}

#[tokio::test]
async fn signal_is_listened_for_before_open_starts() {
    let listening = Arc::new(AtomicBool::new(false));
    let signal_listening = Arc::clone(&listening);
    let (_signal, received) = oneshot::channel::<()>();
    let mut shutdown: ShutdownSignal = Box::pin(async move {
        signal_listening.store(true, Ordering::SeqCst);
        received
            .await
            .map_err(|error| crate::Error::message(error.to_string()))
    });

    let shutdown_requested = open_while_listening(
        async move {
            assert!(listening.load(Ordering::SeqCst));
            Ok(())
        },
        &mut shutdown,
    )
    .await
    .unwrap();

    assert_eq!(shutdown_requested, Some(false));
}

#[tokio::test]
async fn startup_signal_waits_for_open_to_finish() {
    let listening = Arc::new(AtomicBool::new(false));
    let signal_listening = Arc::clone(&listening);
    let (send_signal, received) = oneshot::channel::<()>();
    let mut shutdown: ShutdownSignal = Box::pin(async move {
        signal_listening.store(true, Ordering::SeqCst);
        received
            .await
            .map_err(|error| crate::Error::message(error.to_string()))
    });
    let open_started = Arc::new(Notify::new());
    let open_completed = Arc::new(Notify::new());
    let opened = Arc::new(AtomicBool::new(false));

    let started = Arc::clone(&open_started);
    let completed = Arc::clone(&open_completed);
    let did_open = Arc::clone(&opened);
    let task = tokio::spawn(async move {
        let opening = async move {
            assert!(listening.load(Ordering::SeqCst));
            started.notify_one();
            completed.notified().await;
            did_open.store(true, Ordering::SeqCst);
            Ok(())
        };
        open_while_listening(opening, &mut shutdown).await
    });

    open_started.notified().await;
    send_signal.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(!opened.load(Ordering::SeqCst));
    assert!(!task.is_finished());

    open_completed.notify_one();
    assert_eq!(task.await.unwrap().unwrap(), Some(true));
    assert!(opened.load(Ordering::SeqCst));
}

#[tokio::test]
async fn ready_signal_does_not_start_open() {
    let polled = Arc::new(AtomicBool::new(false));
    let opening_polled = Arc::clone(&polled);
    let mut shutdown: ShutdownSignal = Box::pin(async { Ok(()) });

    let result = open_while_listening(
        async move {
            opening_polled.store(true, Ordering::SeqCst);
            Ok(())
        },
        &mut shutdown,
    )
    .await
    .unwrap();

    assert_eq!(result, None);
    assert!(!polled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn ready_signal_skips_an_unstarted_startup_stage() {
    let polled = Arc::new(AtomicBool::new(false));
    let stage_polled = Arc::clone(&polled);
    let mut shutdown: ShutdownSignal = Box::pin(async { Ok(()) });

    let (result, shutdown_requested) = complete_while_listening(
        async move {
            stage_polled.store(true, Ordering::SeqCst);
            Ok(())
        },
        &mut shutdown,
    )
    .await
    .unwrap();

    assert!(shutdown_requested);
    assert!(result.is_none());
    assert!(!polled.load(Ordering::SeqCst));
}

#[tokio::test]
async fn startup_signal_waits_for_an_active_stage_then_stops_the_next_stage() {
    let (send_signal, received) = oneshot::channel::<()>();
    let mut shutdown: ShutdownSignal = Box::pin(async move {
        received
            .await
            .map_err(|error| crate::Error::message(error.to_string()))
    });
    let started = Arc::new(Notify::new());
    let completed = Arc::new(Notify::new());
    let stage_started = Arc::clone(&started);
    let stage_completed = Arc::clone(&completed);

    let task = tokio::spawn(async move {
        complete_while_listening(
            async move {
                stage_started.notify_one();
                stage_completed.notified().await;
                Ok("complete")
            },
            &mut shutdown,
        )
        .await
    });

    started.notified().await;
    send_signal.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());

    completed.notify_one();
    let (result, shutdown_requested) = task.await.unwrap().unwrap();
    assert!(shutdown_requested);
    assert_eq!(result, Some("complete"));
}

#[tokio::test]
async fn shutdown_error_waits_for_an_active_stage_before_returning() {
    let (send_signal, received) = oneshot::channel::<()>();
    let mut shutdown: ShutdownSignal = Box::pin(async move {
        received
            .await
            .map_err(|error| crate::Error::message(format!("shutdown signal failed: {error}")))?;
        Err(crate::Error::message("shutdown listener failed"))
    });
    let started = Arc::new(Notify::new());
    let completed = Arc::new(Notify::new());
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let stage_started = Arc::clone(&started);
    let stage_completed = Arc::clone(&completed);
    let stage_events = Arc::clone(&recorded);

    let task = tokio::spawn(async move {
        complete_while_listening(
            async move {
                stage_started.notify_one();
                stage_completed.notified().await;
                Err::<(), _>(crate::Error::message("lifecycle stage failed"))
            },
            &mut shutdown,
        )
        .with_subscriber(RecordedEvents::new(stage_events))
        .await
    });

    started.notified().await;
    send_signal.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());

    completed.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("shutdown error did not wait for the active stage")
        .unwrap();
    assert!(matches!(
        result,
        Err(crate::Error::Message(message)) if message == "shutdown listener failed"
    ));
    assert!(recorded.lock().unwrap().iter().any(|event| {
        event.contains("Engine lifecycle stage failed while handling a shutdown listener error")
            && event.contains("lifecycle stage failed")
    }));
}

#[tokio::test]
async fn loader_panic_stops_the_actor_and_closes_the_downloader() {
    let closes = Arc::new(AtomicUsize::new(0));
    let (_tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    let mut runtime = Runtime::new(Setup {
        scheduler: scheduler::Memory::new(),
        downloader: TestDownload {
            fetches: Arc::new(AtomicUsize::new(0)),
            closes: Arc::clone(&closes),
        },
        executor: TestExecutor,
        store: TestStore,
        events,
        registry: Arc::new(middleware::Registry::new()),
        middlewares: Vec::new(),
        load: Some(Box::new(|_, _, _| {
            tokio::spawn(async { panic!("load failed") })
        })),
    });
    let mut shutdown: ShutdownSignal = Box::pin(std::future::pending());
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        runtime.start_with_shutdown(false, &mut shutdown),
    )
    .await
    .expect("loader failure must stop the actor")
    .unwrap_err();
    assert!(error.to_string().contains("task loader failed"));
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn signal_during_init_preserves_initial_requests_without_starting_the_actor() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let fetches = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let (_tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    let mut runtime = Runtime::new(Setup {
        scheduler: scheduler::Memory::new(),
        downloader: TestDownload {
            fetches: Arc::clone(&fetches),
            closes: Arc::clone(&closes),
        },
        executor: TestExecutor,
        store: TestStore,
        events,
        registry: Arc::new(middleware::Registry::new()),
        middlewares: Vec::new(),
        load: None,
    })
    .with_init(BlockingInit {
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    });
    let (send_signal, received) = oneshot::channel::<()>();
    let mut shutdown: ShutdownSignal = Box::pin(async move {
        received
            .await
            .map_err(|error| crate::Error::message(error.to_string()))
    });

    let task = tokio::spawn(async move {
        let result = runtime.start_with_shutdown(false, &mut shutdown).await;
        (result, runtime.scheduler().queued_len())
    });
    started.notified().await;
    send_signal.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());

    release.notify_one();
    let (result, queued) = tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .expect("Engine did not close after the active init completed")
        .unwrap();
    result.unwrap();
    assert_eq!(queued, 1);
    assert_eq!(fetches.load(Ordering::SeqCst), 0);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

fn claimed(ids: &[&str]) -> Vec<crate::net::Request> {
    let snapshot = Arc::new(crate::trace::Snapshot::code("task-1"));
    ids.iter()
        .map(|&id| {
            let mut request = crate::net::Request::new(format!("https://example.com/{id}"))
                .unwrap()
                .with_id(id);
            request.task_id = "task-1".to_string();
            request.trace_id = "trace-1".to_string();
            request.version = 1;
            request.state = crate::net::State::Processing;
            request.leased_by = "worker-1".to_string();
            request.set_snapshot(Arc::clone(&snapshot));
            request
        })
        .collect()
}

#[tokio::test]
async fn unsupported_mode_stops_load_and_drains_the_active_claim_before_release() {
    struct Mixed {
        claiming: Arc<Notify>,
        running: Notify,
        finish: Arc<Notify>,
        calls: Mutex<Vec<String>>,
    }
    impl downloader::Download for Mixed {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }
        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }
        fn fetch(
            &self,
            request: crate::Request,
        ) -> impl futures_util::Stream<Item = Result<crate::Response, downloader::Error>> + Send
        {
            futures_util::stream::once(async move {
                self.calls.lock().unwrap().push(request.id.clone());
                if request.id == "running" {
                    self.running.notify_one();
                    self.finish.notified().await;
                    return Ok(crate::Response::new(
                        request,
                        crate::net::StatusCode(200),
                        "ok",
                    ));
                }
                self.running.notified().await;
                self.claiming.notified().await;
                Err(downloader::Error::UnsupportedMode("browser".into()))
            })
        }
    }
    let claiming = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut first = claimed(&["running", "mismatch"]);
    first[1] = first[1]
        .clone()
        .with_mode(crate::net::Mode::Browser)
        .with_retry(2, [0]);
    let scheduler = ClaimScheduler {
        started: claiming.clone(),
        release: release.clone(),
        batches: Mutex::new([first, claimed(&["late"])].into()),
        returned: Mutex::default(),
        claims: Arc::default(),
        successes: Arc::default(),
        closes: Arc::default(),
    };
    let (_tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    let (stopped, loader_stopped) = oneshot::channel();
    let mut runtime = Runtime::new(Setup {
        scheduler,
        downloader: Mixed {
            claiming,
            running: Notify::new(),
            finish: finish.clone(),
            calls: Mutex::default(),
        },
        executor: TestExecutor,
        store: TestStore,
        events,
        registry: Arc::new(middleware::Registry::new()),
        middlewares: Vec::new(),
        load: Some(Box::new(move |_, stop, _| {
            tokio::spawn(async move {
                stop.await.unwrap();
                stopped.send(()).unwrap();
            })
        })),
    })
    .with_concurrency(3);
    let scheduler = runtime.scheduler.clone();
    let downloader = runtime.downloader.clone();
    let mut shutdown: ShutdownSignal = Box::pin(std::future::pending());
    let task = tokio::spawn(async move { runtime.start_with_shutdown(false, &mut shutdown).await });
    tokio::time::timeout(Duration::from_secs(2), loader_stopped)
        .await
        .unwrap()
        .unwrap();
    assert!(scheduler.returned.lock().unwrap().is_empty());
    release.notify_one();
    finish.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        result,
        Err(crate::Error::Download(downloader::Error::UnsupportedMode(
            _
        )))
    ));
    assert_eq!(scheduler.claims.load(Ordering::SeqCst), 2);
    assert_eq!(scheduler.successes.load(Ordering::SeqCst), 1);
    let mut returned = scheduler.returned.lock().unwrap().clone();
    returned.sort();
    assert_eq!(returned, ["late", "mismatch"]);
    let mut calls = downloader.calls.lock().unwrap().clone();
    calls.sort();
    assert_eq!(calls, ["mismatch", "running"]);
}

#[tokio::test]
async fn shutdown_during_backoff_finishes_retries_before_close() {
    struct Busy {
        first: Arc<Notify>,
        calls: Mutex<Vec<(String, Instant)>>,
        last_status: u16,
    }

    impl downloader::Download for Busy {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), downloader::Error> {
            assert_eq!(self.calls.lock().unwrap().len(), 2);
            Ok(())
        }

        fn fetch(
            &self,
            request: crate::Request,
        ) -> impl futures_util::Stream<Item = Result<crate::Response, downloader::Error>> + Send
        {
            futures_util::stream::once(async move {
                let mut calls = self.calls.lock().unwrap();
                calls.push((request.id.clone(), Instant::now()));
                let status = if calls.len() == 1 {
                    self.first.notify_one();
                    503
                } else {
                    self.last_status
                };
                Ok(crate::Response::new(
                    request,
                    crate::net::StatusCode(status),
                    "body",
                ))
            })
        }
    }

    let config = crate::config::Config::from_yaml(
        r#"
spider:
  name: books
  start:
    - node: index
      url: https://example.com/first
      priority: 10
      middlewares:
        - {name: retry, hook: error_download, args: {count: 1, backoff: [100]}}
    - {node: index, url: https://example.com/second}
graph: {nodes: {index: {}}}
"#,
    )
    .unwrap();
    for last_status in [200, 503] {
        let first = Arc::new(Notify::new());
        let mut runtime = engine::Engine::new()
            .with_spider(Books)
            .with_rules(config.clone())
            .with_downloader(Busy {
                first: first.clone(),
                calls: Mutex::default(),
                last_status,
            })
            .with_store(TestStore)
            .build()
            .with_concurrency(1);
        let mut shutdown: ShutdownSignal = Box::pin(async move {
            first.notified().await;
            Ok(())
        });
        tokio::time::timeout(
            Duration::from_secs(3),
            runtime.start_with_shutdown(false, &mut shutdown),
        )
        .await
        .unwrap()
        .unwrap();
        let calls = runtime.downloader.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, calls[1].0);
        assert!(calls[1].1.duration_since(calls[0].1) >= Duration::from_millis(100));
        let scheduler = runtime.scheduler();
        assert_eq!(scheduler.done_len(), usize::from(last_status == 200));
        assert_eq!(scheduler.failed_len(), usize::from(last_status == 503));
        assert_eq!(scheduler.processing_len(), 0);
        assert_eq!(scheduler.queued_len(), 1);
    }
}

#[tokio::test]
async fn signal_drains_every_request_from_an_active_claim_without_claiming_again() {
    let claim_started = Arc::new(Notify::new());
    let release_claim = Arc::new(Notify::new());
    let claims = Arc::new(AtomicUsize::new(0));
    let successes = Arc::new(AtomicUsize::new(0));
    let scheduler_closes = Arc::new(AtomicUsize::new(0));
    let fetches = Arc::new(AtomicUsize::new(0));
    let downloader_closes = Arc::new(AtomicUsize::new(0));
    let scheduler = ClaimScheduler {
        started: Arc::clone(&claim_started),
        release: Arc::clone(&release_claim),
        batches: Mutex::new([claimed(&["one", "two"])].into()),
        returned: Mutex::default(),
        claims: Arc::clone(&claims),
        successes: Arc::clone(&successes),
        closes: Arc::clone(&scheduler_closes),
    };
    let (tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    drop(tx);
    let mut runtime = Runtime::new(Setup {
        scheduler,
        downloader: TestDownload {
            fetches: Arc::clone(&fetches),
            closes: Arc::clone(&downloader_closes),
        },
        executor: TestExecutor,
        store: TestStore,
        events,
        registry: Arc::new(middleware::Registry::new()),
        middlewares: Vec::new(),
        load: None,
    });
    let (send_signal, received) = oneshot::channel::<()>();
    let mut shutdown: ShutdownSignal = Box::pin(async move {
        received
            .await
            .map_err(|error| crate::Error::message(error.to_string()))
    });

    let task = tokio::spawn(async move { runtime.start_with_shutdown(false, &mut shutdown).await });
    claim_started.notified().await;
    send_signal.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());

    release_claim.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .expect("Engine did not drain the active claim after shutdown")
        .unwrap()
        .unwrap();
    assert_eq!(claims.load(Ordering::SeqCst), 1);
    assert_eq!(fetches.load(Ordering::SeqCst), 2);
    assert_eq!(successes.load(Ordering::SeqCst), 2);
    assert_eq!(downloader_closes.load(Ordering::SeqCst), 1);
    assert_eq!(scheduler_closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idle_uses_the_configured_idle_interval() {
    let interval = Duration::from_millis(80);
    let (tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    drop(tx);
    let mut runtime = Runtime::new(Setup {
        scheduler: IdleScheduler::new(),
        downloader: TestDownload {
            fetches: Arc::new(AtomicUsize::new(0)),
            closes: Arc::new(AtomicUsize::new(0)),
        },
        executor: TestExecutor,
        store: TestStore,
        events,
        registry: Arc::new(middleware::Registry::new()),
        middlewares: Vec::new(),
        load: None,
    })
    .with_idle_interval(interval);

    tokio::time::timeout(Duration::from_secs(2), runtime.idle())
        .await
        .expect("Engine did not stop after Scheduler became idle")
        .unwrap();

    let claims = runtime.scheduler().claims.lock().unwrap();
    assert_eq!(claims.len(), 2);
    assert!(
        claims[1].duration_since(claims[0]) >= interval,
        "claims were separated by {:?}, expected at least {interval:?}",
        claims[1].duration_since(claims[0])
    );
}

#[tokio::test]
async fn close_returns_the_first_error_and_logs_later_failures() {
    let (_tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    let runtime = Runtime::new(Setup {
        scheduler: FailingScheduler,
        downloader: FailingDownload,
        executor: TestExecutor,
        store: FailingStore,
        events,
        registry: Arc::new(middleware::Registry::new()),
        middlewares: Vec::new(),
        load: None,
    });
    let recorded = Arc::new(Mutex::new(Vec::new()));

    let result = runtime
        .close()
        .with_subscriber(RecordedEvents::new(Arc::clone(&recorded)))
        .await;

    assert!(matches!(
        result,
        Err(crate::Error::Download(downloader::Error::InvalidConfig(message)))
            if message == "downloader close failed"
    ));
    let recorded = recorded.lock().unwrap();
    assert!(recorded.iter().any(|event| {
        event.contains("additional Item Store close failure")
            && event.contains("store close failed")
    }));
    assert!(recorded.iter().any(|event| {
        event.contains("additional Scheduler close failure")
            && event.contains("scheduler close failed")
    }));
}

#[tokio::test]
async fn lifecycle_returns_the_first_error_and_logs_cleanup_failures() {
    let (tx, events) = crate::harbor::tx::channel(EVENT_LIMIT);
    drop(tx);
    let registry = middleware::Registry::new();
    registry.register("failing-lifecycle", FailingLifecycle);
    let mut runtime = Runtime::new(Setup {
        scheduler: IdleScheduler::new(),
        downloader: FailingDownload,
        executor: TestExecutor,
        store: TestStore,
        events,
        registry: Arc::new(registry),
        middlewares: vec![middleware::Spec::new("failing-lifecycle")],
        load: None,
    });
    let mut shutdown: ShutdownSignal = Box::pin(std::future::pending());
    let recorded = Arc::new(Mutex::new(Vec::new()));

    let result = runtime
        .start_with_shutdown(true, &mut shutdown)
        .with_subscriber(RecordedEvents::new(Arc::clone(&recorded)))
        .await;

    assert!(matches!(
        result,
        Err(crate::Error::Middleware(middleware::Error::Message(message)))
            if message == "before_spider failed"
    ));
    let recorded = recorded.lock().unwrap();
    assert!(recorded.iter().any(|event| {
        event.contains("after_spider failed after Engine execution failed")
            && event.contains("after_spider failed")
    }));
    assert!(recorded.iter().any(|event| {
        event.contains("Engine close failed after execution failed")
            && event.contains("downloader close failed")
    }));
}
