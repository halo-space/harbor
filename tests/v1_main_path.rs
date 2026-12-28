use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use halo::harbor::async_trait;
use halo::harbor::item::{Item, Store};
use halo::harbor::middleware::{self, Middleware, Spec};
use halo::harbor::scheduler::{Init, Scheduler};
use halo::harbor::{downloader, engine, net, payload};
use serde_json::Value;

static TEMP_ID: AtomicU64 = AtomicU64::new(1);

const FIXTURE_TASK: &str = "v1-main-path-fixture";
const FIXTURE_TRACE: &str = "v1-main-path-trace";

fn bound_request(url: impl Into<String>) -> net::Request {
    let mut request = net::Request::new(url).unwrap();
    request.task_id = FIXTURE_TASK.to_string();
    request.trace_id = FIXTURE_TRACE.to_string();
    request
}

async fn init_run(scheduler: &impl Init) {
    scheduler
        .init(
            FIXTURE_TRACE.to_string(),
            halo::harbor::trace::Snapshot::code(FIXTURE_TASK),
            Vec::new(),
        )
        .await
        .unwrap();
}

#[derive(Clone, Debug)]
struct PayloadRecord {
    id: String,
    state: payload::State,
    stats: HashMap<String, Value>,
    error: Option<String>,
}

struct RecordingScheduler {
    inner: halo::harbor::Memory,
    records: Arc<Mutex<Vec<PayloadRecord>>>,
}

impl RecordingScheduler {
    fn new(records: Arc<Mutex<Vec<PayloadRecord>>>) -> Self {
        Self {
            inner: halo::harbor::Memory::new(),
            records,
        }
    }

    fn trace_stats(&self) -> HashMap<String, halo::harbor::stats::Counter> {
        let trace_ids = self.inner.trace_ids();
        assert_eq!(trace_ids.len(), 1);
        self.inner.trace_stats(&trace_ids[0])
    }
}

impl Scheduler for RecordingScheduler {
    fn lease(&self) -> Option<halo::harbor::scheduler::Lease> {
        self.inner.lease()
    }

    async fn open(&self, concurrency: usize) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.open(concurrency).await
    }

    async fn close(&self) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.close().await
    }

    async fn push(&self, payload: payload::Payload) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.push(payload).await
    }

    async fn trace(
        &self,
        trace_id: &str,
    ) -> Result<Option<halo::harbor::trace::Snapshot>, halo::harbor::scheduler::Error> {
        self.inner.trace(trace_id).await
    }

    async fn next_requests(
        &self,
        limit: usize,
    ) -> Result<Vec<net::Request>, halo::harbor::scheduler::Error> {
        self.inner.next_requests(limit).await
    }

    async fn has_pending_requests(&self) -> Result<bool, halo::harbor::scheduler::Error> {
        self.inner.has_pending_requests().await
    }

    async fn ack(&self, payload: &payload::Payload) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.ack(payload).await
    }

    async fn release(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.release(payload).await
    }

    async fn refresh_lease(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.refresh_lease(payload).await
    }

    async fn success(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.records.lock().unwrap().push(PayloadRecord {
            id: payload.id.clone(),
            state: payload.state,
            stats: payload.stats.clone(),
            error: payload.error.clone(),
        });
        self.inner.success(payload).await
    }

    async fn failure(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.records.lock().unwrap().push(PayloadRecord {
            id: payload.id.clone(),
            state: payload.state,
            stats: payload.stats.clone(),
            error: payload.error.clone(),
        });
        self.inner.failure(payload).await
    }
}

impl Init for RecordingScheduler {
    fn initializes_run(&self) -> bool {
        self.inner.initializes_run()
    }

    async fn init(
        &self,
        trace_id: String,
        snapshot: halo::harbor::trace::Snapshot,
        requests: Vec<net::Request>,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.init(trace_id, snapshot, requests).await
    }
}

struct FlakyStore {
    inner: halo::harbor::item::Jsonl,
    dir: PathBuf,
    attempts: Arc<AtomicUsize>,
    failures: usize,
    block_snapshots: bool,
}

impl FlakyStore {
    fn new(dir: impl Into<PathBuf>, attempts: Arc<AtomicUsize>, failures: usize) -> Self {
        let dir = dir.into();
        Self {
            inner: halo::harbor::item::Jsonl::with_dir(&dir),
            dir,
            attempts,
            failures,
            block_snapshots: false,
        }
    }

    fn block_snapshots(mut self) -> Self {
        self.block_snapshots = true;
        self
    }

    async fn block_output(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::item::Error> {
        let output = self
            .dir
            .join("data")
            .join("items")
            .join("output")
            .join(&payload.task_id);
        match tokio::fs::remove_dir_all(&output).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotADirectory => {
                tokio::fs::remove_file(&output).await?;
            }
            Err(error) => return Err(error.into()),
        }
        tokio::fs::write(&output, b"blocked").await?;

        if self.block_snapshots {
            let snapshots = self.dir.join("data").join("items").join("snapshots");
            match tokio::fs::remove_dir_all(&snapshots).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotADirectory => {
                    tokio::fs::remove_file(&snapshots).await?;
                }
                Err(error) => return Err(error.into()),
            }
            tokio::fs::write(&snapshots, b"blocked").await?;
        }
        Ok(())
    }

    async fn unblock_output(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::item::Error> {
        let output = self
            .dir
            .join("data")
            .join("items")
            .join("output")
            .join(&payload.task_id);
        match tokio::fs::remove_file(output).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

impl Store for FlakyStore {
    async fn open(&self) -> Result<(), halo::harbor::item::Error> {
        self.inner.open().await
    }

    async fn close(&self) -> Result<(), halo::harbor::item::Error> {
        self.inner.close().await
    }

    async fn submit(&self, payload: &payload::Payload) -> Result<(), halo::harbor::item::Error> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if attempt <= self.failures {
            self.block_output(payload).await?;
        } else {
            self.unblock_output(payload).await?;
        }
        self.inner.submit(payload).await
    }
}

struct StatusDownload {
    status: u16,
}

impl downloader::Download for StatusDownload {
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
        futures_util::stream::once(async move { Ok(response(request, self.status)) })
    }
}

struct FlakyDownload {
    attempts: Arc<AtomicUsize>,
    failures: usize,
}

impl downloader::Download for FlakyDownload {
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
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if attempt <= self.failures {
                return Err(downloader::Error::Timeout);
            }
            Ok(response(request, 200))
        })
    }
}

fn response(request: net::Request, status: u16) -> net::Response {
    net::Response::new(request, net::StatusCode(status), Bytes::new())
}

#[derive(serde::Serialize)]
struct TestItem {
    #[serde(skip)]
    state: halo::harbor::item::State,
    title: Option<String>,
    #[serde(skip)]
    middlewares: Vec<Spec>,
}

impl TestItem {
    fn valid() -> Self {
        Self {
            state: halo::harbor::item::State::default(),
            title: Some("book".to_string()),
            middlewares: Vec::new(),
        }
    }

    fn with_middlewares(mut self, middlewares: Vec<Spec>) -> Self {
        self.middlewares = middlewares;
        self
    }
}

impl Item for TestItem {
    fn from_values(
        mut values: halo::harbor::item::Values,
    ) -> Result<Self, halo::harbor::item::Error> {
        let title = values
            .shift_remove("title")
            .and_then(|value| value.as_str().map(str::to_string));
        Ok(Self {
            state: halo::harbor::item::State::default(),
            title,
            middlewares: Vec::new(),
        })
    }

    fn state(&self) -> &halo::harbor::item::State {
        &self.state
    }

    fn state_mut(&mut self) -> &mut halo::harbor::item::State {
        &mut self.state
    }

    fn middlewares(&self) -> &[Spec] {
        &self.middlewares
    }
}

#[macros::harbor]
struct ItemSpider;

#[macros::harbor]
impl ItemSpider {
    fn name(&self) -> &str {
        "item"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![TestItem::valid()]).await
    }
}

#[macros::harbor]
struct NoopSpider {
    calls: Arc<AtomicUsize>,
}

#[macros::harbor]
impl NoopSpider {
    fn name(&self) -> &str {
        "noop"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[macros::harbor]
struct DedupSpider;

#[macros::harbor]
impl DedupSpider {
    fn name(&self) -> &str {
        "dedup"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com/list")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        self.tx.request(vec![request]).await
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        let first = response
            .follow("/detail")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .with_node(Self::detail)
            .with_dedup(["$request.url"], Some(60_000));
        let second = response
            .follow("/detail")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .with_node(Self::detail)
            .with_dedup(["$request.url"], Some(60_000));
        self.tx.request(vec![first, second]).await
    }

    async fn detail(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct ValidateItemSpider;

struct CheckTitle;

#[async_trait]
impl Middleware for CheckTitle {
    async fn before_item(
        &self,
        item: Box<dyn Item>,
        _: &Spec,
    ) -> Result<middleware::Next<Box<dyn Item>>, middleware::Error> {
        if item.downcast_ref::<TestItem>().unwrap().title.is_none() {
            return Ok(middleware::Next::Skip);
        }
        Ok(middleware::Next::Continue(item))
    }
}

#[macros::harbor]
impl ValidateItemSpider {
    fn name(&self) -> &str {
        "validate_item"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        let item = TestItem {
            state: halo::harbor::item::State::default(),
            title: None,
            middlewares: Vec::new(),
        };
        self.tx.item(vec![item]).await
    }
}

#[macros::harbor]
struct ValidateRequestSpider;

#[macros::harbor]
impl ValidateRequestSpider {
    fn name(&self) -> &str {
        "validate_request"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        let mut request = net::Request::new("https://example.com/invalid")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        request.url = "not-an-absolute-url".to_string();
        self.tx.request(vec![request]).await
    }
}

#[macros::harbor]
struct ParseRetrySpider {
    attempts: Arc<AtomicUsize>,
}

#[macros::harbor]
impl ParseRetrySpider {
    fn name(&self) -> &str {
        "parse_retry"
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        let request = response
            .follow("/detail")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .with_node(Self::detail);
        self.tx.request(vec![request]).await?;
        if attempt < 3 {
            return Err(halo::harbor::Error::Message("temporary parse".to_string()));
        }
        Ok(())
    }

    async fn detail(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct RequeueSpider {
    attempts: Arc<AtomicUsize>,
}

#[macros::harbor]
impl RequeueSpider {
    fn name(&self) -> &str {
        "requeue"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .with_requeue_limit(2);
        self.tx.request(vec![request]).await
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let request = response
            .follow("/detail")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .with_node(Self::detail);
        self.tx.request(vec![request]).await?;
        Err(halo::harbor::Error::Message("parse failed".to_string()))
    }

    async fn detail(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct RetryItemSpider;

#[macros::harbor]
impl RetryItemSpider {
    fn name(&self) -> &str {
        "retry_item"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        let retry = Spec::new("retry")
            .hook("error_item")
            .args(serde_json::json!({"count": 2, "backoff": [0, 0]}));
        self.tx
            .item(vec![TestItem::valid().with_middlewares(vec![retry])])
            .await
    }
}

struct SpiderLifecycle {
    calls: Arc<Mutex<Vec<&'static str>>>,
    fail_before: bool,
}

#[async_trait]
impl Middleware for SpiderLifecycle {
    async fn before_spider(&self, _spec: &Spec) -> Result<(), middleware::Error> {
        self.calls.lock().unwrap().push("before_spider");
        if self.fail_before {
            return Err(middleware::Error::Message("before spider".to_string()));
        }
        Ok(())
    }

    async fn after_spider(&self, _spec: &Spec) -> Result<(), middleware::Error> {
        self.calls.lock().unwrap().push("after_spider");
        Ok(())
    }
}

#[macros::harbor]
struct LifecycleSpider {
    calls: Arc<Mutex<Vec<&'static str>>>,
}

#[macros::harbor]
struct FailingStartSpider;

#[macros::harbor]
impl FailingStartSpider {
    fn name(&self) -> &str {
        "failing_start"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        Err(halo::harbor::Error::Message("start failed".to_string()))
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
impl LifecycleSpider {
    fn name(&self) -> &str {
        "lifecycle"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        self.calls.lock().unwrap().push("start");
        let request = net::Request::new("https://example.com")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        self.tx.request(vec![request]).await
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.calls.lock().unwrap().push("index");
        Ok(())
    }
}

fn counter(record: &PayloadRecord, name: &str) -> halo::harbor::stats::Counter {
    serde_json::from_value(record.stats[name].clone()).unwrap()
}

fn temp_dir() -> PathBuf {
    std::env::temp_dir().join(format!(
        "spider-v1-main-path-{}-{}",
        std::process::id(),
        TEMP_ID.fetch_add(1, Ordering::Relaxed)
    ))
}

async fn snapshot_files(runtime_dir: &Path, task_id: &str) -> Vec<PathBuf> {
    let task_dir = runtime_dir
        .join("data")
        .join("items")
        .join("snapshots")
        .join(task_id);
    let Ok(mut hours) = tokio::fs::read_dir(task_dir).await else {
        return Vec::new();
    };
    let mut files = Vec::new();
    while let Some(hour) = hours.next_entry().await.unwrap() {
        let mut directory = tokio::fs::read_dir(hour.path()).await.unwrap();
        while let Some(entry) = directory.next_entry().await.unwrap() {
            if entry
                .path()
                .extension()
                .is_some_and(|value| value == "json")
            {
                files.push(entry.path());
            }
        }
    }
    files
}

#[tokio::test]
async fn payload_contains_request_and_item_stats() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records.clone());
    init_run(&scheduler).await;
    let mut request = bound_request("https://example.com");
    request.id = "stats-success".to_string();
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(ItemSpider::new())
        .build();

    engine.idle().await.unwrap();

    let records = records.lock().unwrap();
    let record = records
        .iter()
        .find(|record| record.id == "stats-success")
        .unwrap();
    assert_eq!(record.state, payload::State::Done);
    assert_eq!(counter(record, "index").total, 1);
    assert_eq!(counter(record, "index").done, 1);
    assert_eq!(counter(record, "items").total, 1);
    assert_eq!(counter(record, "items").done, 1);
}

#[tokio::test]
async fn not_found_fails_the_request_without_filtering_or_parsing() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records.clone());
    init_run(&scheduler).await;
    scheduler
        .push(
            payload::Payload::new().requests(vec![bound_request("https://example.com/not-found")]),
        )
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 404 })
        .with_spider(NoopSpider::new(calls.clone()))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let records = records.lock().unwrap();
    assert_eq!(records[0].state, payload::State::Failed);
    let stats = counter(&records[0], "index");
    assert_eq!(stats.total, 1);
    assert_eq!(stats.done, 0);
    assert_eq!(stats.filter, 0);
    assert_eq!(stats.download, 1);
}

#[tokio::test]
async fn download_retry_recovers_without_recording_final_download_failure() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records.clone());
    let attempts = Arc::new(AtomicUsize::new(0));
    init_run(&scheduler).await;
    let request = bound_request("https://example.com").with_retry(2, [0, 0]);
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(FlakyDownload {
            attempts: attempts.clone(),
            failures: 2,
        })
        .with_spider(NoopSpider::new(Arc::new(AtomicUsize::new(0))))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    let records = records.lock().unwrap();
    let stats = counter(&records[0], "index");
    assert_eq!(stats.done, 1);
    assert_eq!(stats.download, 0);
}

#[tokio::test]
async fn default_download_retries_settle_one_failure_after_four_attempts() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let scheduler = RecordingScheduler::new(records.clone());
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(FlakyDownload {
            attempts: attempts.clone(),
            failures: usize::MAX,
        })
        .with_spider(NoopSpider::new(Arc::new(AtomicUsize::new(0))))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    let records = records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].state, payload::State::Failed);
    let stats = counter(&records[0], "index");
    assert_eq!(stats.total, 1);
    assert_eq!(stats.done, 0);
    assert_eq!(stats.download, 1);
}

#[tokio::test]
async fn dedup_skips_duplicate_request_and_memory_accumulates_stats() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records);
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(DedupSpider::new())
        .build();

    engine.idle().await.unwrap();

    let stats = engine.scheduler().trace_stats();
    assert_eq!(stats["index"].total, 1);
    assert_eq!(stats["index"].done, 1);
    assert_eq!(stats["detail"].total, 2);
    assert_eq!(stats["detail"].done, 1);
    assert_eq!(stats["detail"].dedup, 1);
}

#[tokio::test]
async fn custom_item_validate_skip_does_not_fail_current_request() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records.clone());
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(ValidateItemSpider::new())
        .with_middleware("validate", CheckTitle)
        .build();

    engine.idle().await.unwrap();

    let records = records.lock().unwrap();
    assert_eq!(records[0].state, payload::State::Done);
    let stats = counter(&records[0], "items");
    assert_eq!(stats.total, 1);
    assert_eq!(stats.done, 0);
    assert_eq!(stats.validate, 1);
}

#[tokio::test]
async fn request_validate_skip_does_not_fail_current_request() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records.clone());
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(ValidateRequestSpider::new())
        .build();

    engine.idle().await.unwrap();

    let records = records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].state, payload::State::Done);
    let stats = counter(&records[0], "index");
    assert_eq!(stats.total, 2);
    assert_eq!(stats.done, 1);
    assert_eq!(stats.validate, 1);
}

#[tokio::test]
async fn parse_retry_reinvokes_handler_until_it_succeeds() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(records.clone());
    let attempts = Arc::new(AtomicUsize::new(0));
    init_run(&scheduler).await;
    let request = bound_request("https://example.com").with_retry(2, [0, 0]);
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(ParseRetrySpider::new(attempts.clone()))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(engine.scheduler().inner.done_len(), 2);
    assert!(
        records
            .lock()
            .unwrap()
            .iter()
            .all(|record| record.state == payload::State::Done)
    );
}

#[tokio::test]
async fn requeue_replays_the_same_child_request() {
    let records = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(RecordingScheduler::new(records))
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(RequeueSpider::new(attempts.clone()))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(engine.scheduler().inner.done_len(), 1);
    assert_eq!(engine.scheduler().inner.failed_len(), 1);
}

#[tokio::test]
async fn item_retry_removes_failure_snapshot_after_recovery() {
    let runtime_dir = temp_dir();
    let records = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let scheduler = RecordingScheduler::new(records.clone());
    let store = FlakyStore::new(&runtime_dir, attempts.clone(), 1);
    scheduler
        .inner
        .init(
            "trace-item".to_string(),
            halo::harbor::trace::Snapshot::code("task"),
            Vec::new(),
        )
        .await
        .unwrap();
    let mut request = net::Request::new("https://example.com").unwrap();
    request.task_id = "task".to_string();
    request.trace_id = "trace-item".to_string();
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(RetryItemSpider::new())
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(snapshot_files(&runtime_dir, "task").await.is_empty());
    assert_eq!(records.lock().unwrap()[0].state, payload::State::Done);
    tokio::fs::remove_dir_all(runtime_dir).await.unwrap();
}

#[tokio::test]
async fn final_item_failure_keeps_complete_local_snapshot() {
    let runtime_dir = temp_dir();
    let records = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let scheduler = RecordingScheduler::new(records.clone());
    let store = FlakyStore::new(&runtime_dir, attempts.clone(), 3);
    scheduler
        .inner
        .init(
            "trace-item".to_string(),
            halo::harbor::trace::Snapshot::code("task"),
            Vec::new(),
        )
        .await
        .unwrap();
    let mut request = net::Request::new("https://example.com").unwrap();
    request.id = "request-1".to_string();
    request.task_id = "task".to_string();
    request.trace_id = "trace-item".to_string();
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(RetryItemSpider::new())
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(records.lock().unwrap()[0].state, payload::State::Failed);
    let files = snapshot_files(&runtime_dir, "task").await;
    assert_eq!(files.len(), 1);
    let snapshot: Value =
        serde_json::from_slice(&tokio::fs::read(&files[0]).await.unwrap()).unwrap();
    assert_eq!(snapshot["id"], "request-1");
    let item_id = snapshot["items"][0]["id"].as_str().unwrap();
    assert!(item_id.starts_with("item_"));
    assert_eq!(snapshot["items"][0]["data"]["title"], "book");
    assert!(
        snapshot["error"]
            .as_str()
            .unwrap()
            .contains("item I/O failed")
    );
    tokio::fs::remove_dir_all(runtime_dir).await.unwrap();
}

#[tokio::test]
async fn snapshot_write_failure_preserves_original_submit_error() {
    let runtime_dir = temp_dir();
    let records = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let scheduler = RecordingScheduler::new(records.clone());
    let store = FlakyStore::new(&runtime_dir, attempts, 1).block_snapshots();
    scheduler
        .inner
        .init(
            "trace-item".to_string(),
            halo::harbor::trace::Snapshot::code("task"),
            Vec::new(),
        )
        .await
        .unwrap();
    let mut request = net::Request::new("https://example.com").unwrap();
    request.task_id = "task".to_string();
    request.trace_id = "trace-item".to_string();
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(ItemSpider::new())
        .build();

    engine.idle().await.unwrap();

    {
        let records = records.lock().unwrap();
        assert_eq!(records[0].state, payload::State::Failed);
        let error = records[0].error.as_deref().unwrap();
        assert!(error.contains("item I/O failed"));
        assert!(!error.contains("failure snapshot"));
    }
    tokio::fs::remove_dir_all(runtime_dir).await.unwrap();
}

#[tokio::test]
async fn spider_lifecycle_wraps_start_and_request_processing() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(Arc::new(Mutex::new(Vec::new())));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(LifecycleSpider::new(calls.clone()))
        .with_middleware(
            "lifecycle",
            SpiderLifecycle {
                calls: calls.clone(),
                fail_before: false,
            },
        )
        .with_spider_middleware(Spec::new("lifecycle"))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["before_spider", "start", "index", "after_spider"]
    );
}

#[tokio::test]
async fn after_spider_runs_when_before_spider_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(Arc::new(Mutex::new(Vec::new())));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(StatusDownload { status: 200 })
        .with_spider(LifecycleSpider::new(calls.clone()))
        .with_middleware(
            "lifecycle",
            SpiderLifecycle {
                calls: calls.clone(),
                fail_before: true,
            },
        )
        .with_spider_middleware(Spec::new("lifecycle"))
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(matches!(error, halo::harbor::Error::Middleware(_)));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["before_spider", "after_spider"]
    );
}

#[tokio::test]
async fn after_spider_runs_when_spider_start_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_spider(FailingStartSpider::new())
        .with_middleware(
            "lifecycle",
            SpiderLifecycle {
                calls: calls.clone(),
                fail_before: false,
            },
        )
        .with_spider_middleware(Spec::new("lifecycle"))
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("start failed"));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["before_spider", "after_spider"]
    );
}
