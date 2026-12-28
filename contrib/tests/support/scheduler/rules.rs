use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use harbor::scheduler::Init;
use harbor::{Scheduler, Spider, Tx, downloader, engine, net, payload, scheduler, trace};

pub(crate) async fn filtered_starts(scheduler: &impl Init) {
    let config = harbor::config::Config::from_yaml(
        r#"
spider:
  name: books
  start:
    - node: index
      url: {from: "$vals.entry"}
      allow_url_pattern: ['/books$']
    - node: index
      url: https://example.com/other
      allow_url_pattern: ['/books$']
graph: {nodes: {index: {}}}
"#,
    )
    .unwrap();
    scheduler.open(4).await.unwrap();
    for (id, path) in [("blocked", "news"), ("mixed", "books")] {
        let mut snapshot = trace::Snapshot::rules("books", config.clone());
        snapshot
            .params
            .insert("entry".into(), format!("https://example.com/{path}").into());
        let requests = config
            .initial_requests("books", id, snapshot.params.clone())
            .unwrap();
        scheduler
            .init(id.into(), snapshot.clone(), requests)
            .await
            .unwrap();
        assert!(
            scheduler
                .init(id.into(), snapshot, Vec::new())
                .await
                .is_err()
        );
    }
    let requests = scheduler.next_requests(4).await.unwrap();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.trace_id, "mixed");
    scheduler
        .ack(&super::payload::processing(request))
        .await
        .unwrap();
    let mut success = super::payload::success(request);
    success.stats.insert(
        "index".into(),
        serde_json::to_value(harbor::stats::Counter {
            total: 1,
            done: 1,
            ..Default::default()
        })
        .unwrap(),
    );
    scheduler.success(&success).await.unwrap();
    scheduler.close().await.unwrap();
}

/// A Rules trace is observable only when the Scheduler restores its Trace Snapshot onto a claim.
/// Without that attachment, Engine treats the Request as code mode and never evaluates the edge.
pub(super) async fn claimed_requests_preserve_trace<S>(scheduler: S)
where
    S: Scheduler + scheduler::Init + 'static,
{
    let config = harbor::config::Config::from_yaml(
        r#"
spider:
  name: conformance-rules
  start: [{node: index, url: https://example.com/rules/start, vals: {page: 1}}]
graph:
  nodes:
    index:
      binds:
        link:
          kind: template
          template: "https://example.com/rules/list?page={p}"
          vars: {p: {from: "$binds.next_page"}}
        next_page:
          kind: pipeline
          from: "$vals.page"
          transforms: [{kind: add, value: 1}]
    page: {}
  edges:
    - from: index
      kind: request
      request:
        node: page
        url: {from: "$binds.link"}
        vals: {page: {from: "$binds.next_page"}}
"#,
    )
    .unwrap();
    let fetched = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_rules(config)
        .with_spider(|tx| LocalSpider { tx })
        .with_downloader(Download {
            fetched: fetched.clone(),
        })
        .build()
        .with_concurrency(1);
    engine.idle().await.unwrap();

    assert_eq!(fetched.load(Ordering::SeqCst), 2);
}

pub(super) async fn existing_trace_runs_without_local_seed<S>(scheduler: S)
where
    S: Scheduler + scheduler::Init + 'static,
{
    let config = harbor::config::Config::from_yaml(
        r#"
spider:
  name: remote-rules
  start: [{node: detail, url: https://example.com/remote/detail}]
graph:
  nodes:
    detail: {}
  edges: []
"#,
    )
    .unwrap();
    let task_id = "remote-task";
    let trace_id = "remote-trace";
    let scheduler = NoSeed(scheduler);
    scheduler.open(16).await.unwrap();
    scheduler
        .init(
            trace_id.to_string(),
            trace::Snapshot::rules(task_id, config.clone()),
            config
                .initial_requests(task_id, trace_id, Default::default())
                .unwrap(),
        )
        .await
        .unwrap();
    scheduler.close().await.unwrap();

    let fetched = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let indexed = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_spider({
            let started = started.clone();
            let indexed = indexed.clone();
            move |tx| RemoteSpider {
                tx,
                started,
                indexed,
            }
        })
        .with_downloader(Download {
            fetched: fetched.clone(),
        })
        .build()
        .with_concurrency(1);
    engine.idle().await.unwrap();

    assert_eq!(started.load(Ordering::SeqCst), 0);
    assert_eq!(fetched.load(Ordering::SeqCst), 1);
    assert_eq!(indexed.load(Ordering::SeqCst), 0);
}

struct LocalSpider {
    tx: Tx,
}

impl Spider for LocalSpider {
    type Item = harbor::item::Map;

    fn name(&self) -> &str {
        "conformance-rules"
    }

    fn tx(&self) -> &Tx {
        &self.tx
    }

    async fn index(&self, _response: net::Response) -> Result<(), harbor::Error> {
        Ok(())
    }
}

struct Download {
    fetched: Arc<AtomicUsize>,
}

struct NoSeed<S>(S);

impl<S> Scheduler for NoSeed<S>
where
    S: Scheduler,
{
    fn lease(&self) -> Option<scheduler::Lease> {
        self.0.lease()
    }

    fn limit(&self) -> usize {
        self.0.limit()
    }

    async fn open(&self, concurrency: usize) -> Result<(), scheduler::Error> {
        self.0.open(concurrency).await
    }

    async fn close(&self) -> Result<(), scheduler::Error> {
        self.0.close().await
    }

    async fn push(&self, payload: payload::Payload) -> Result<(), scheduler::Error> {
        self.0.push(payload).await
    }

    async fn trace(&self, trace_id: &str) -> Result<Option<trace::Snapshot>, scheduler::Error> {
        self.0.trace(trace_id).await
    }

    async fn next_requests(&self, limit: usize) -> Result<Vec<net::Request>, scheduler::Error> {
        self.0.next_requests(limit).await
    }

    async fn has_pending_requests(&self) -> Result<bool, scheduler::Error> {
        self.0.has_pending_requests().await
    }

    async fn ack(&self, payload: &payload::Payload) -> Result<(), scheduler::Error> {
        self.0.ack(payload).await
    }

    async fn release(&self, payload: &payload::Payload) -> Result<(), scheduler::Error> {
        self.0.release(payload).await
    }

    async fn refresh_lease(&self, payload: &payload::Payload) -> Result<(), scheduler::Error> {
        self.0.refresh_lease(payload).await
    }

    async fn success(&self, payload: &payload::Payload) -> Result<(), scheduler::Error> {
        self.0.success(payload).await
    }

    async fn failure(&self, payload: &payload::Payload) -> Result<(), scheduler::Error> {
        self.0.failure(payload).await
    }
}

impl<S> scheduler::Init for NoSeed<S>
where
    S: scheduler::Init,
{
    fn initializes_run(&self) -> bool {
        false
    }

    async fn init(
        &self,
        trace_id: String,
        snapshot: trace::Snapshot,
        requests: Vec<net::Request>,
    ) -> Result<(), scheduler::Error> {
        self.0.init(trace_id, snapshot, requests).await
    }
}

struct RemoteSpider {
    tx: Tx,
    started: Arc<AtomicUsize>,
    indexed: Arc<AtomicUsize>,
}

impl Spider for RemoteSpider {
    type Item = harbor::item::Map;

    fn name(&self) -> &str {
        "remote-rules"
    }

    fn tx(&self) -> &Tx {
        &self.tx
    }

    async fn start(&self) -> Result<(), harbor::Error> {
        self.started.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn index(&self, _response: net::Response) -> Result<(), harbor::Error> {
        self.indexed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

impl downloader::Download for Download {
    async fn open(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    fn fetch(
        &self,
        request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        futures_util::stream::once(async move {
            if request.node_key() == "page" {
                assert_eq!(request.url, "https://example.com/rules/list?page=2");
                assert_eq!(request.vals["page"], 2);
            }
            self.fetched.fetch_add(1, Ordering::SeqCst);
            let mut response = net::Response::new(request, net::StatusCode(200), Vec::new());
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}
