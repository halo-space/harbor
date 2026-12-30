use std::collections::HashMap;
use std::path::PathBuf;
#[cfg(feature = "ai")]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use halo::harbor::async_trait;
use halo::harbor::item::{Item, Store};
use halo::harbor::middleware::{self, Middleware, Next, Spec};
use halo::harbor::scheduler::{Init, Scheduler};
use halo::harbor::{downloader, engine, net, payload};
use serde_json::Value;

#[cfg(feature = "ai")]
#[path = "support/ai.rs"]
mod ai;

const FIXTURE_TASK: &str = "fixture-task";
const FIXTURE_TRACE: &str = "fixture-trace";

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

#[macros::harbor]
struct RulesSpider;

#[macros::harbor]
impl RulesSpider {
    fn name(&self) -> &str {
        "rules"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[derive(serde::Deserialize, serde::Serialize, macros::Item)]
#[serde(deny_unknown_fields)]
struct RulesItem {
    title: String,
    #[serde(skip)]
    state: halo::harbor::item::State,
}

#[macros::harbor]
struct TypedRulesSpider {
    called: Arc<AtomicBool>,
}

#[macros::harbor(item = RulesItem)]
impl TypedRulesSpider {
    fn name(&self) -> &str {
        "typed-rules"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }

    #[item]
    async fn publish(&self, item: RulesItem) -> Result<(), halo::harbor::Error> {
        assert_eq!(item.title, "First Book");
        assert!(item.schema().is_some());
        self.called.store(true, Ordering::SeqCst);
        self.tx.item(vec![item]).await
    }
}

#[macros::harbor]
struct RetryingRequestSpider {
    attempts: Arc<AtomicUsize>,
}

#[macros::harbor]
impl RetryingRequestSpider {
    fn name(&self) -> &str {
        "retrying-request"
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        let request = response
            .follow("/child")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
            .with_node(Self::child);
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        let mut requests = vec![request];
        if attempt > 0 {
            requests.push(response.follow("/new-child")?.with_node(Self::child));
        }
        self.tx.request(requests).await?;
        if attempt == 0 {
            return Err(halo::harbor::Error::Message("retry parse".to_string()));
        }
        Ok(())
    }

    async fn child(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct RetryingItemSpider {
    attempts: Arc<AtomicUsize>,
}

#[macros::harbor]
impl RetryingItemSpider {
    fn name(&self) -> &str {
        "retrying-item"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![TestItem::new()]).await?;
        self.tx.item(vec![TestItem::new()]).await?;
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(halo::harbor::Error::Message("retry item parse".to_string()));
        }
        Ok(())
    }
}

#[macros::harbor]
struct CorrectedItems {
    attempts: Arc<AtomicUsize>,
}

#[macros::harbor]
impl CorrectedItems {
    fn name(&self) -> &str {
        "corrected-items"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        let first = self.attempts.fetch_add(1, Ordering::SeqCst) == 0;
        let article = |id: &str, title: &str| {
            let mut item = halo::harbor::item::Map::new(
                [("title".into(), Value::from(title))].into_iter().collect(),
            );
            *item.id_mut() = id.to_string();
            item.middlewares_mut()
                .push(Spec::new("title").hook("before_item"));
            item
        };
        let title = if first { "" } else { "corrected" };
        self.tx
            .item(vec![article("one", "ready"), article("two", title)])
            .await?;
        self.tx.item(vec![article("three", title)]).await?;
        if first {
            return Err(halo::harbor::Error::Message("retry parse".into()));
        }
        Ok(())
    }
}

#[macros::harbor]
struct RetryingRulesSpider {
    attempts: Arc<AtomicUsize>,
}

#[macros::harbor]
struct RetryingRulesStoreSpider;

#[cfg(feature = "ai")]
#[macros::harbor]
struct AiCodeSpider {
    value: Arc<Mutex<Option<Value>>>,
}

#[cfg(feature = "ai")]
#[macros::harbor]
impl AiCodeSpider {
    fn name(&self) -> &str {
        "ai-code"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com/article")
            .map_err(halo::harbor::Error::Net)?
            .with_middleware(
                Spec::new("retry")
                    .hook("error_parse")
                    .args(serde_json::json!({"count": 1, "backoff": [25]})),
            );
        self.tx.request(vec![request]).await
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        let value = response.ai("extract the article as JSON").await?;
        *self.value.lock().unwrap() = Some(value);
        Ok(())
    }
}

#[macros::harbor(item = RulesItem)]
impl RetryingRulesSpider {
    fn name(&self) -> &str {
        "retrying-rules"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }

    #[item]
    async fn publish(&self, _item: RulesItem) -> Result<(), halo::harbor::Error> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(halo::harbor::Error::Message("retry rules item".to_string()));
        }
        Ok(())
    }
}

#[macros::harbor(item = TestItem)]
impl RetryingRulesStoreSpider {
    fn name(&self) -> &str {
        "retrying-rules-store"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }

    #[item]
    async fn publish(&self, item: TestItem) -> Result<(), halo::harbor::Error> {
        let retry = Spec::new("retry")
            .hook("error_item")
            .args(serde_json::json!({"count": 1, "backoff": [0]}));
        self.tx.item(vec![item.with_middlewares(vec![retry])]).await
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PayloadRecord {
    id: String,
    task_id: String,
    trace_id: String,
    version: i64,
    worker_id: String,
    node: String,
    vals: HashMap<String, Value>,
    state: payload::State,
    has_start_time: bool,
    has_end_time: bool,
}

impl PayloadRecord {
    fn from_payload(payload: &payload::Payload) -> Self {
        Self {
            id: payload.id.clone(),
            task_id: payload.task_id.clone(),
            trace_id: payload.trace_id.clone(),
            version: payload.version,
            worker_id: payload.worker_id.clone(),
            node: payload.node.clone(),
            vals: payload.vals.clone(),
            state: payload.state,
            has_start_time: payload.start_time.is_some(),
            has_end_time: payload.end_time.is_some(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct FailureAttempt {
    payload: PayloadRecord,
    error: Option<String>,
    stats: HashMap<String, Value>,
    start_time: Option<i64>,
    end_time: Option<i64>,
}

impl FailureAttempt {
    fn from_payload(payload: &payload::Payload) -> Self {
        Self {
            payload: PayloadRecord::from_payload(payload),
            error: payload.error.clone(),
            stats: payload.stats.clone(),
            start_time: payload.start_time,
            end_time: payload.end_time,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ItemAttempt {
    id: String,
    data: Value,
    schema: Option<halo::harbor::item::SchemaKey>,
    vals: HashMap<String, Value>,
    middlewares: Vec<Spec>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct StoreAttempt {
    payload: FailureAttempt,
    request_ids: Vec<String>,
    items: Vec<ItemAttempt>,
}

impl StoreAttempt {
    fn from_payload(payload: &payload::Payload) -> Result<Self, halo::harbor::item::Error> {
        let items = payload
            .items
            .iter()
            .map(|item| {
                Ok(ItemAttempt {
                    id: item.id().to_string(),
                    data: serde_json::to_value(item.as_ref())?,
                    schema: item.schema(),
                    vals: item.vals().clone(),
                    middlewares: item.middlewares().to_vec(),
                })
            })
            .collect::<Result<Vec<_>, halo::harbor::item::Error>>()?;
        Ok(Self {
            payload: FailureAttempt::from_payload(payload),
            request_ids: payload
                .requests
                .iter()
                .map(|request| request.id.clone())
                .collect(),
            items,
        })
    }
}

struct LifecycleMiddleware {
    calls: Arc<Mutex<Vec<&'static str>>>,
}

struct FailingErrorItemMiddleware {
    calls: Arc<AtomicUsize>,
}

struct RejectStart;

struct UpdatePage;

#[async_trait]
impl Middleware for UpdatePage {
    async fn before_download(
        &self,
        request: net::Request,
        _: &Spec,
    ) -> Result<Next<net::Request>, middleware::Error> {
        Ok(Next::Continue(request.with_val("region", "cn")))
    }

    async fn after_download(
        &self,
        mut response: net::Response,
        _: &Spec,
    ) -> Result<Next<net::Response>, middleware::Error> {
        response.vals.insert("source".into(), Value::from("list"));
        Ok(Next::Continue(response))
    }

    async fn before_parse(
        &self,
        mut response: net::Response,
        _: &Spec,
    ) -> Result<Next<net::Response>, middleware::Error> {
        assert_eq!(response.request.vals["page"], 1);
        response.vals.insert("page".into(), Value::from(2));
        response.vals.remove("obsolete");
        Ok(Next::Continue(response))
    }
}

#[async_trait]
impl Middleware for RejectStart {
    async fn before_scheduler(
        &self,
        _request: net::Request,
        _spec: &Spec,
    ) -> Result<Next<net::Request>, middleware::Error> {
        Err(middleware::Error::Message(
            "start request rejected".to_string(),
        ))
    }
}

#[async_trait]
impl Middleware for LifecycleMiddleware {
    async fn before_scheduler(
        &self,
        request: net::Request,
        _spec: &Spec,
    ) -> Result<Next<net::Request>, middleware::Error> {
        self.calls.lock().unwrap().push("before_scheduler");
        Ok(Next::Continue(request))
    }

    async fn before_download(
        &self,
        request: net::Request,
        _spec: &Spec,
    ) -> Result<Next<net::Request>, middleware::Error> {
        self.calls.lock().unwrap().push("before_download");
        Ok(Next::Continue(request))
    }

    async fn after_download(
        &self,
        response: net::Response,
        _spec: &Spec,
    ) -> Result<Next<net::Response>, middleware::Error> {
        self.calls.lock().unwrap().push("after_download");
        Ok(Next::Continue(response))
    }

    async fn before_parse(
        &self,
        response: net::Response,
        _spec: &Spec,
    ) -> Result<Next<net::Response>, middleware::Error> {
        self.calls.lock().unwrap().push("before_parse");
        Ok(Next::Continue(response))
    }

    async fn before_item(
        &self,
        item: Box<dyn Item>,
        _spec: &Spec,
    ) -> Result<Next<Box<dyn Item>>, middleware::Error> {
        self.calls.lock().unwrap().push("before_item");
        Ok(Next::Continue(item))
    }

    async fn error_selector(
        &self,
        _response: &net::Response,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), middleware::Error> {
        self.calls.lock().unwrap().push("error_selector");
        Ok(())
    }

    async fn error_parse(
        &self,
        _response: &net::Response,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), middleware::Error> {
        self.calls.lock().unwrap().push("error_parse");
        Ok(())
    }

    async fn error_item(
        &self,
        _item: &dyn Item,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), middleware::Error> {
        self.calls.lock().unwrap().push("error_item");
        Ok(())
    }
}

#[async_trait]
impl Middleware for FailingErrorItemMiddleware {
    async fn error_item(
        &self,
        _item: &dyn Item,
        _error: &str,
        _spec: &Spec,
    ) -> Result<(), middleware::Error> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(middleware::Error::Message(
                "error item callback".to_string(),
            ));
        }
        Ok(())
    }
}

struct TestDownload;

impl downloader::Download for TestDownload {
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
            if request.url.contains("/fail") {
                return Err(downloader::Error::Timeout);
            }

            let mut response = net::Response::new(request, net::StatusCode(200), Bytes::new());
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}

#[cfg(feature = "ai")]
fn ai_rules() -> halo::harbor::config::Config {
    halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: ai-rules
  start: [{node: index, url: https://example.com/article}]
graph:
  nodes:
    index:
      fields:
          article:
            selectors:
              - kind: ai
                expr: extract the article as JSON
  edges: []
"#,
    )
    .unwrap()
}

#[cfg(feature = "ai")]
fn assert_ai_request(request: &ai::Request) {
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/v1/chat/completions");
    assert_eq!(
        request.headers.get("authorization").map(String::as_str),
        Some("Bearer engine-secret")
    );
    assert_eq!(request.body["model"], Value::from("engine-model"));
}

#[cfg(feature = "ai")]
fn ai_test_lock() -> &'static tokio::sync::Mutex<()> {
    // Keep the blocking mock providers from contending inside this test binary.
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[cfg(feature = "ai")]
fn ai_test_lease() -> halo::harbor::scheduler::Lease {
    halo::harbor::scheduler::Lease::new(
        std::time::Duration::from_secs(5),
        std::time::Duration::from_millis(100),
    )
    .unwrap()
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn rules_ai_without_a_provider_returns_a_startup_error() {
    let mut engine = engine::Engine::new()
        .with_rules(ai_rules())
        .with_spider(RulesSpider::new())
        .build();
    let error = engine.idle().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Rules config uses an AI selector but Engine has no AI provider")
    );
}

#[cfg(feature = "ai")]
#[test]
fn rules_trace_does_not_persist_ai_provider_configuration() {
    let encoded = serde_json::to_string(&halo::harbor::trace::Snapshot::rules(
        "ai-rules",
        ai_rules(),
    ))
    .unwrap();

    for provider_field in ["base_url", "api_key", "model_name"] {
        assert!(!encoded.contains(provider_field), "{provider_field}");
    }
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn code_parse_retry_keeps_openai_after_scheduler_replacement() {
    let _guard = ai_test_lock().lock().await;
    let provider = ai::Server::start(["not JSON", r#"{"title":"Rust"}"#]);
    let openai =
        halo::harbor::ai::OpenAI::new(provider.base_url(), "engine-secret", "engine-model")
            .unwrap();
    let value = Arc::new(Mutex::new(None));
    let scheduler =
        LifecycleScheduler::new(Arc::new(Mutex::new(Vec::new()))).with_lease(ai_test_lease());
    let mut engine = engine::Engine::new()
        .with_ai(openai)
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(AiCodeSpider::new(value.clone()))
        .build();

    engine.idle().await.unwrap();

    let requests = provider.finish();
    assert_eq!(
        *value.lock().unwrap(),
        Some(serde_json::json!({"title": "Rust"}))
    );
    assert_eq!(engine.scheduler().inner.done_len(), 1);
    assert_eq!(requests.len(), 2);
    requests.iter().for_each(assert_ai_request);
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn rules_declarative_parser_uses_engine_openai() {
    let _guard = ai_test_lock().lock().await;
    let provider = ai::Server::start([r#"{"source":"rules"}"#]);
    let openai =
        halo::harbor::ai::OpenAI::new(provider.base_url(), "engine-secret", "engine-model")
            .unwrap();
    let mut engine = engine::Engine::new()
        .with_ai(openai)
        .with_rules(ai_rules())
        .with_spider(RulesSpider::new())
        .with_downloader(TestDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().done_len(), 1);
    let requests = provider.finish();
    assert_eq!(requests.len(), 1);
    requests.iter().for_each(assert_ai_request);
}

#[cfg(feature = "ai")]
fn selector_retry_rules() -> halo::harbor::config::Config {
    halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: retrying-rules
  start:
    - node: index
      url: https://example.com/article
      middlewares:
        - {name: retry, hook: error_selector, args: {count: 1, backoff: [0]}}
        - {name: retry, hook: error_parse, args: {count: 1, backoff: [0]}}
        - {name: lifecycle, hook: before_download}
        - {name: lifecycle, hook: error_selector}
        - {name: lifecycle, hook: error_parse}
graph:
  nodes:
    index:
      fields:
        raw: {selectors: [{kind: ai, expr: "read article"}]}
        article: {selectors: [{kind: ai, from: $fields.raw, expr: "extract title"}]}
        title: {selectors: [{kind: json, from: $fields.article, expr: "$.title"}]}
  edges:
    - from: index
      kind: item
      fn: publish
      vals: {title: {from: $fields.title}}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
"#,
    )
    .unwrap()
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn selector_retry_does_not_repeat_dependencies_or_spend_the_parse_budget() {
    let _guard = ai_test_lock().lock().await;
    // The first publish fails after both fields succeed. The second parse has fresh budgets.
    let provider = ai::Server::start([
        r#"{"text":"first"}"#,
        "invalid",
        r#"{"title":"A"}"#,
        r#"{"text":"second"}"#,
        "invalid",
        r#"{"title":"B"}"#,
    ]);
    let openai = halo::harbor::ai::OpenAI::new(provider.base_url(), "test", "test-model").unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_ai(openai)
        .with_rules(selector_retry_rules())
        .with_middleware(
            "lifecycle",
            LifecycleMiddleware {
                calls: calls.clone(),
            },
        )
        .with_spider(RetryingRulesSpider::new(attempts.clone()))
        .with_downloader(TestDownload)
        .build();
    engine.idle().await.unwrap();

    assert_eq!(
        engine.scheduler().done_len(),
        1,
        "{:?}",
        engine.scheduler().errors()
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(*calls.lock().unwrap(), ["before_download"]);
    let requests = provider.finish();
    assert_eq!(requests.len(), 6);
    for (batch, text) in requests.as_chunks::<3>().0.iter().zip(["first", "second"]) {
        let prompt = |i: usize| batch[i].body["messages"][0]["content"].as_str().unwrap();
        assert!(prompt(0).contains("read article"));
        assert!(prompt(1).contains("extract title") && prompt(1).contains(text));
        assert_eq!(prompt(1), prompt(2));
    }
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn exhausted_selector_notifies_once_without_replaying_the_response() {
    let _guard = ai_test_lock().lock().await;
    let provider = ai::Server::start([r#"{"text":"one"}"#, "invalid", "invalid"]);
    let openai = halo::harbor::ai::OpenAI::new(provider.base_url(), "test", "test-model").unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_ai(openai)
        .with_rules(selector_retry_rules())
        .with_middleware(
            "lifecycle",
            LifecycleMiddleware {
                calls: calls.clone(),
            },
        )
        .with_spider(RetryingRulesSpider::new(attempts.clone()))
        .with_downloader(TestDownload)
        .build();
    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().failed_len(), 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    assert_eq!(
        *calls.lock().unwrap(),
        ["before_download", "error_selector"]
    );
    let errors = engine.scheduler().errors().join("\n");
    assert!(errors.contains("field=article selectors[0]"), "{errors}");
    assert_eq!(provider.finish().len(), 3);
}

#[tokio::test]
async fn exhausted_selector_reports_the_original_row_only_for_row_fields() {
    #[derive(Clone, Default)]
    struct Errors(Arc<Mutex<Vec<String>>>);

    #[async_trait]
    impl Middleware for Errors {
        async fn error_selector(
            &self,
            _: &net::Response,
            error: &str,
            _: &Spec,
        ) -> Result<(), middleware::Error> {
            self.0.lock().unwrap().push(error.to_owned());
            Ok(())
        }
    }

    let yaml = r#"
spider:
  name: prices
  start:
    - node: index
      url: https://example.org/list
      middlewares:
        - {name: retry, hook: error_selector, args: {count: 1, backoff: [0]}}
        - {name: capture, hook: error_selector}
graph:
  nodes:
    index:
      fields:
        rows:
          default:
            - {enabled: false, html: "<span>1</span>"}
            - {enabled: true, html: "<span>private-row-value</span>"}
        shared: {default: "<span>private-page-value</span>"}
        price:
          selectors:
            - {kind: css, from: INPUT, expr: "b::text"}
            - {kind: xpath, from: INPUT, expr: "number(//span)"}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $item.enabled, op: eq, value: true}
      request: {node: detail, url: /detail, vals: {price: {from: $fields.price}}}
"#;
    for (input, location) in [
        ("$item.html", "each=$fields.rows row=2 "),
        ("$fields.shared", ""),
    ] {
        let config =
            halo::harbor::config::Config::from_yaml(&yaml.replace("INPUT", input)).unwrap();
        let errors = Errors::default();
        let mut engine = engine::Engine::new()
            .with_rules(config)
            .with_middleware("capture", errors.clone())
            .with_spider(RulesSpider::new())
            .with_downloader(TestDownload)
            .build();
        engine.idle().await.unwrap();
        let messages = errors.0.lock().unwrap();
        assert_eq!(messages.len(), 1, "{messages:?}");
        let message = &messages[0];
        assert!(
            message.contains(&format!("{location}field=price selectors[1] failed:")),
            "{message}"
        );
        assert_eq!(message.contains("each="), !location.is_empty());
        assert_eq!(message.contains("row="), !location.is_empty());
        assert!(!message.contains("private-"), "{message}");
        assert_eq!(engine.scheduler().failed_len(), 1);
        assert!(engine.scheduler().errors().join("\n").contains(message));
    }
}

#[cfg(feature = "ai")]
#[tokio::test]
async fn rules_builder_keeps_openai_after_scheduler_replacement() {
    let _guard = ai_test_lock().lock().await;
    let provider = ai::Server::start([r#"{"title":"Rust"}"#]);
    let openai =
        halo::harbor::ai::OpenAI::new(provider.base_url(), "engine-secret", "engine-model")
            .unwrap();
    let scheduler =
        LifecycleScheduler::new(Arc::new(Mutex::new(Vec::new()))).with_lease(ai_test_lease());
    let mut engine = engine::Engine::new()
        .with_rules(ai_rules())
        .with_ai(openai)
        .with_scheduler(scheduler)
        .with_spider(RulesSpider::new())
        .with_downloader(TestDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().inner.done_len(), 1);
    let requests = provider.finish();
    assert_eq!(requests.len(), 1);
    assert_ai_request(&requests[0]);
}

#[tokio::test]
async fn rules_node_without_emissions_succeeds() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-test
  start:
    - node: index
      url: https://example.com/
      method: GET

graph:
  nodes:
    index:
      binds: {}
  edges: []
"#,
    )
    .unwrap();

    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(TestDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().trace_len(), 1);
    assert_eq!(engine.scheduler().done_len(), 1);
    assert_eq!(engine.scheduler().failed_len(), 0);
}

#[tokio::test]
async fn rules_rejected_start_aborts_before_trace_creation() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: books
  start:
    - node: index
      url: https://example.com/
      middlewares:
        - {name: reject, hook: before_scheduler}
graph: {nodes: {index: {}}}
"#,
    )
    .unwrap();
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_middleware("reject", RejectStart)
        .with_spider(RulesSpider::new())
        .with_downloader(TestDownload)
        .build();
    let error = engine.idle().await.unwrap_err();
    assert!(error.to_string().contains("start request rejected"));
    assert_eq!(engine.scheduler().trace_len(), 0);
}

#[tokio::test]
async fn rules_start_and_child_requests_only_deduplicate_when_configured() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-admission
  start:
    - node: index
      url: https://example.com/article
      middlewares:
        - name: dedup
          hook: before_scheduler
          args:
            key: ["$request.url"]
            ttl: -1
    - node: index
      url: https://example.com/article
      middlewares:
        - name: dedup
          hook: before_scheduler
          args:
            key: ["$request.url"]
            ttl: -1
    - node: index
      url: https://example.com/article
graph:
  nodes:
    index: {}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $response.url}
        allow_url_pattern: ['^https://example\.com/books/']
        middlewares:
          - {name: dedup, hook: before_scheduler, args: {key: ["$request.url"], ttl: -1}}
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $response.url}
        middlewares:
          - name: dedup
            hook: before_scheduler
            args:
              key: ["$request.url"]
              ttl: -1
"#,
    )
    .unwrap();
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(TestDownload)
        .build()
        .with_concurrency(1);

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().trace_len(), 1);
    assert_eq!(engine.scheduler().done_len(), 3);
    assert_eq!(engine.scheduler().failed_len(), 0);
    let trace_id = engine.scheduler().trace_ids().pop().unwrap();
    let stats = engine.scheduler().trace_stats(&trace_id);
    assert_eq!(stats["index"].total, 3);
    assert_eq!(stats["index"].dedup, 1);
    assert_eq!(stats["index"].done, 2);
    assert_eq!(stats["detail"].total, 4);
    assert_eq!(stats["detail"].filter, 2);
    assert_eq!(stats["detail"].done, 1);
    assert_eq!(stats["detail"].dedup, 1);
}

#[cfg(feature = "browser")]
#[tokio::test]
async fn scroll_keys_are_request_local_and_each_render_keeps_its_own_outputs() {
    struct Feed;

    impl downloader::Download for Feed {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }
        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }
        fn fetch(
            &self,
            request: net::Request,
        ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
        {
            let pages = ["AB", "BC", "A", "D", "C", "A", "unexpected"];
            futures_util::stream::iter(pages.into_iter().map(move |page| {
                assert_ne!(page, "unexpected", "polled past the second stable round");
                let body: String = page.chars().map(|id| format!("<b>{id}</b>")).collect();
                Ok(net::Response::new(
                    request.clone(),
                    net::StatusCode(200),
                    body,
                ))
            }))
        }
    }

    let config = halo::harbor::config::Config::from_yaml(r#"
spider:
  name: feed
  start:
    - {node: index, url: https://example.org/one, download_mode: browser, scroll: {key: "$fields.codes"}}
    - {node: index, url: https://example.org/two, download_mode: browser, scroll: {key: "$fields.codes"}}
graph:
  nodes:
    index:
      fields:
        codes: {selectors: [{kind: css, expr: "b::text"}]}
  edges:
    - from: index
      kind: item
      vals:
        title: {value: "same"}
item:
  schema:
    fields:
      title: {type: string}
"#).unwrap();
    let ids = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_scheduler(
            halo::harbor::Memory::new()
                .with_modes([net::Mode::Browser])
                .unwrap(),
        )
        .with_spider(RulesSpider::new())
        .with_downloader(Feed)
        .with_store(ItemIdsStore { ids: ids.clone() })
        .build();
    engine.idle().await.unwrap();
    let scheduler = engine.scheduler();
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert_eq!((stats["index"].total, stats["index"].done), (2, 2));
    assert_eq!(stats["items"].done, 12);
    let mut ids = ids.lock().unwrap();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 12);
}

struct RulesDownload;

impl downloader::Download for RulesDownload {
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
            let body = if request.url.ends_with("/list") {
                r#"<a class="detail" href="/detail/1">One</a><a class="detail" href="/detail/2">Two</a>"#
            } else if request.url.ends_with("/funds") {
                r#"[
                {"url":"/detail/1","code":"001","title":"基金A"},
                {"url":"/detail/2","code":"002"},
                {"url":"/detail/3","code":"003","title":"基金C"}
            ]"#
            } else if request.url.ends_with("/sparse") {
                r#"<h1>Books</h1>
               <a class="detail" href="/detail/1">One</a>
               <a class="detail" href="">Blank</a>
               <a class="detail">Missing</a>
               <a class="detail" href="  ">Whitespace</a>
               <a class="detail" href="mailto:editor@example.com">Editor</a>
               <a class="detail" href="/preview/2">Preview</a>
               <a class="detail" href="/detail/2" data-code=" B "></a>"#
            } else if request.url.ends_with("/detail/1") {
                "<h1> First Book </h1>"
            } else {
                "<h1> Second Book </h1>"
            };
            let mut response = net::Response::new(request, net::StatusCode(200), body);
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}

struct KeywordDownload {
    bodies: Arc<Mutex<Vec<Value>>>,
}

impl KeywordDownload {
    fn new(bodies: Arc<Mutex<Vec<Value>>>) -> Self {
        Self { bodies }
    }
}

impl downloader::Download for KeywordDownload {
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
            let net::Body::Json(body) = &request.body else {
                return Err(downloader::Error::InvalidConfig(
                    "expected a JSON POST body".to_string(),
                ));
            };
            self.bodies.lock().unwrap().push(body.clone());

            let mut response = net::Response::new(
                request,
                net::StatusCode(200),
                r#"{"data":{"items":[{"title":"returned from POST"}]}}"#,
            );
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}

#[tokio::test]
async fn rules_post_body_uses_vals_and_parses_returned_data() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: keyword-post
  start:
    - node: search
      url: https://example.com/search
      method: POST
      vals: {keyword: Rust}
      body:
        kind: json
        data:
          query: "{vals.keyword}"
    - node: search
      url: https://example.com/search
      method: POST
      vals: {keyword: OpenAI}
      body:
        kind: json
        data:
          query: "{vals.keyword}"

graph:
  nodes:
    search:
      fields:
        title:
          selectors:
            - kind: json
              expr: "$.data.items[0].title"
  edges:
    - from: search
      kind: item
      vals:
        keyword: {from: "$vals.keyword"}
        title: {from: "$fields.title"}

item:
  schema:
    fields:
      keyword:
        type: string
        rules: [required]
      title:
        type: string
        rules: [required]
"#,
    )
    .unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let stored = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(KeywordDownload::new(bodies.clone()))
        .with_store(RecordingStore::new(stored.clone()))
        .build();

    engine.idle().await.unwrap();

    let bodies = bodies.lock().unwrap();
    assert_eq!(
        bodies.as_slice(),
        [
            serde_json::json!({"query": "Rust"}),
            serde_json::json!({"query": "OpenAI"}),
        ]
    );
    assert_eq!(stored.lock().unwrap().len(), 2);
    assert_eq!(engine.scheduler().done_len(), 2);
}

#[tokio::test]
async fn rules_use_response_vals_for_conditions_binds_and_request_inheritance() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: books
  topic: catalog
  start:
    - node: list
      url: https://example.com/list
      vals: {page: 1, obsolete: old}
      middlewares:
        - {hook: before_download, name: update_page}
        - {hook: after_download, name: update_page}
        - {hook: before_parse, name: update_page}
graph:
  nodes:
    list:
      binds:
        page: {kind: pipeline, from: $vals.page}
    detail: {}
  edges:
    - from: list
      when: {from: $vals.page, op: eq, value: 2}
      kind: request
      request:
        node: detail
        url: https://example.com/detail
        vals:
          page: 3
          original: {from: $binds.page}
          current: {from: $vals.page}
        headers: {X-Page: "{vals.page}"}
"#,
    )
    .unwrap();
    let pushed = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_scheduler(RecordingScheduler::new(pushed.clone(), Default::default()))
        .with_middleware("update_page", UpdatePage)
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(TestDownload)
        .build();
    engine.idle().await.unwrap();
    let scheduler = &engine.scheduler().inner;
    assert_eq!(scheduler.done_len(), 2, "{:?}", scheduler.errors());
    let batches = pushed.lock().unwrap();
    let (payload, requests) = &batches[0];
    assert_eq!(payload.vals.len(), 1);
    assert_eq!(payload.vals["topic"], "catalog");
    let child = &requests[0];
    assert_eq!(child.vals["topic"], "catalog");
    assert_eq!(child.vals["region"], "cn");
    assert_eq!(child.vals["source"], "list");
    assert_eq!(child.vals["page"], 3);
    assert_eq!(child.vals["original"], 2);
    assert_eq!(child.vals["current"], 2);
    assert!(!child.vals.contains_key("obsolete"));
    assert_eq!(child.headers.get("X-Page").unwrap(), "3");
}

#[tokio::test]
async fn rules_keep_missing_json_titles_aligned_through_item_storage() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: funds
  start: [{node: list, url: https://example.com/funds}]
graph:
  nodes:
    list:
      fields:
        rows: {selectors: [{kind: json, expr: "$"}]}
        title: {default: "", selectors: [{kind: json, from: $item, expr: "$.title"}]}
    detail: {}
  edges:
    - from: list
      kind: request
      each: $fields.rows
      request:
        node: detail
        url: {from: $item.url}
        vals:
          code: {from: $item.code}
          title: {from: $fields.title}
    - from: detail
      kind: item
      vals:
        code: {from: $vals.code}
        title: {from: $vals.title}
item:
  schema:
    fields:
      code: {type: string, rules: [required]}
      title: {type: string}
"#,
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!("harbor-funds-{}", uuid::Uuid::now_v7()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(RulesDownload)
        .with_store(halo::harbor::item::Jsonl::with_dir(&dir))
        .build();
    engine.idle().await.unwrap();
    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 4, "{:?}", scheduler.errors());

    let mut files = tokio::fs::read_dir(dir.join("data/items/output/funds"))
        .await
        .unwrap();
    let mut rows = Vec::new();
    while let Some(file) = files.next_entry().await.unwrap() {
        let records = tokio::fs::read_to_string(file.path()).await.unwrap();
        for line in records.lines() {
            let mut record: Value = serde_json::from_str(line).unwrap();
            rows.push(record["data"].take());
        }
    }
    tokio::fs::remove_dir_all(dir).await.unwrap();
    rows.sort_by(|a, b| a["code"].as_str().cmp(&b["code"].as_str()));
    assert_eq!(
        Value::Array(rows),
        serde_json::json!([
            {"code": "001", "title": "基金A"},
            {"code": "002", "title": ""},
            {"code": "003", "title": "基金C"}
        ])
    );
}

#[tokio::test]
async fn rules_filtering_every_detail_keeps_the_list_item() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: list-only
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        links:
          selectors: [{kind: css, expr: "a.detail::attr(href)"}]
    detail: {}
  edges:
    - from: list
      kind: request
      each: $fields.links
      request:
        node: detail
        url: {from: $item}
        allow_url_pattern: ['^https://example\.com/books/']
    - from: list
      kind: item
      vals: {url: {from: $response.url}}
item:
  schema:
    fields:
      url: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let pushed = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_scheduler(RecordingScheduler::new(pushed.clone(), Default::default()))
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(RulesDownload)
        .build();
    engine.idle().await.unwrap();

    let scheduler = &engine.scheduler().inner;
    assert!(pushed.lock().unwrap().is_empty());
    assert_eq!(scheduler.done_len(), 1);
    assert_eq!(scheduler.failed_len(), 0);
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert_eq!(stats["detail"].total, 2);
    assert_eq!(stats["detail"].filter, 2);
    assert_eq!(stats["detail"].done, 0);
    assert_eq!(stats["items"].done, 1);
}

#[tokio::test]
async fn rules_mode_expands_list_requests_and_submits_items() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-books
  start: [{node: list, url: https://example.com/sparse, method: GET}]

graph:
  nodes:
    list:
      fields:
          rows:
            selectors: [{kind: css, expr: "a.detail"}]
          links:
            selectors: [{kind: css, from: $item, expr: "a::attr(href)"}]
          titles:
            default: ""
            selectors: [{kind: css, from: $item, expr: "a::text"}]
          codes:
            default: ""
            selectors: [{kind: css, from: $item, expr: "a::attr(data-code)"}]
          category:
            selectors: [{kind: css, expr: "h1::text"}]
      binds:
        codes:
          kind: pipeline
          from: $fields.codes
          transforms: [{kind: trim}]
        urls:
          kind: pipeline
          from: $fields.links
          transforms:
            - {kind: url_join, base_url: $response.url}
    detail:
      fields:
          title:
            selectors:
              - {kind: css, expr: "h1::text"}
      binds:
        title:
          kind: pipeline
          from: $fields.title
          transforms:
            - {kind: trim}
  edges:
    - from: list
      kind: request
      each: $fields.rows
      when:
        from: $binds.urls
        op: present
      request:
        node: detail
        url: {from: $binds.urls}
        allow_url_pattern: ['^https://example\.com/detail/\d+$']
        vals:
          label: {from: $fields.titles}
          code: {from: $binds.codes}
          category: {from: $fields.category}
        method: GET
    - from: list
      kind: item
      vals:
        title: {from: $fields.category}
        url: {from: $response.url}
    - from: detail
      kind: item
      vals:
        title: {from: $binds.title}
        url: {from: $response.url}

item:
  schema:
    fields:
      title:
        type: string
        rules:
          - required
          - {min: 1}
      url:
        type: string
        rules:
          - required
          - url
"#,
    )
    .unwrap();
    let pushed = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(pushed.clone(), Default::default());
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(RulesDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().inner.done_len(), 3);
    assert_eq!(engine.scheduler().inner.failed_len(), 0);
    let scheduler = &engine.scheduler().inner;
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert_eq!(stats["items"].done, 3);
    assert_eq!(stats["detail"].filter, 1);
    let batches = pushed.lock().unwrap();
    assert_eq!(batches.len(), 1);
    let requests = &batches[0].1;
    let expected = [(1, "/detail/1", "One", ""), (7, "/detail/2", "", "B")];
    assert_eq!(requests.len(), expected.len());
    for (request, (idx, path, label, code)) in requests.iter().zip(expected) {
        assert_eq!(request.url, format!("https://example.com{path}"));
        assert_eq!(request.vals["idx"], idx);
        assert_eq!(request.vals["label"], label);
        assert_eq!(request.vals["code"], code);
        assert_eq!(request.vals["category"], "Books");
    }
}

#[tokio::test]
async fn rules_each_submits_one_filtered_batch_and_retries_it_unchanged() {
    assert_filtered_batch(RulesSpider::new()).await;
    assert_filtered_batch(TypedRulesSpider::new(Default::default())).await;
}

async fn assert_filtered_batch<P: halo::harbor::Spider + 'static>(
    spider: impl FnOnce(halo::harbor::Tx) -> P + Send + 'static,
) {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: batch
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        title:
          selectors: [{kind: css, expr: "h1.missing"}]
          default: Page title
        rows:
          selectors: [{kind: css, expr: "a.missing"}]
          default: [{text: One}, {text: One}, {text: x}, {text: ""}, {text: null}, {}, {text: Two}]
      middlewares:
        - {hook: before_item, name: dedup, args: {key: ["$item.title"]}}
        - {hook: error_item, name: retry, args: {count: 1, backoff: [0]}}
  edges:
    - from: list
      kind: item
      each: $fields.rows
      vals:
        title: {from: $item.text}
item:
  schema:
    fields:
      title: {type: string, rules: [required, {min: 2}]}
"#,
    )
    .unwrap();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(spider)
        .with_downloader(RulesDownload)
        .with_store(RetryOnceStore::new(attempts.clone()))
        .build();
    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 1, "{:?}", scheduler.errors());
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    let counter = &stats["items"];
    assert_eq!(counter.total, 7);
    assert_eq!(counter.dedup, 1);
    assert_eq!(counter.validate, 4);
    assert_eq!(counter.done, 2);
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    let items = &attempts[0].items;
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].data["title"], "One");
    assert_eq!(items[1].data["title"], "Two");
    assert_ne!(items[0].id, items[1].id);
}

#[tokio::test]
async fn rules_filters_an_invalid_page_only_when_item_validation_is_active() {
    let mut config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: missing-titles
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        rows: {default: [{}, {text: null}]}
  edges:
    - from: list
      kind: item
      each: $fields.rows
      vals:
        title: {from: $item.text}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let skip = Spec {
        skip: true,
        ..Spec::new("validate").hook("before_item")
    };
    let named = Spec::new("validate").hook("before_item").key("titles");
    for (specs, active) in [
        (vec![], true),
        (vec![skip.clone()], false),
        (vec![skip, named], true),
    ] {
        config.graph.nodes.get_mut("list").unwrap().middlewares = specs;
        let stored = Arc::new(Mutex::new(Vec::new()));
        let mut engine = engine::Engine::new()
            .with_rules(config.clone())
            .with_spider(TypedRulesSpider::new(Default::default()))
            .with_downloader(RulesDownload)
            .with_store(RecordingStore::new(stored.clone()))
            .build();
        engine.idle().await.unwrap();
        let scheduler = engine.scheduler();
        let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
        assert!(stored.lock().unwrap().is_empty());
        if active {
            assert_eq!(scheduler.done_len(), 1, "{:?}", scheduler.errors());
            assert_eq!(stats["items"].total, 2);
            assert_eq!(stats["items"].validate, 2);
            assert_eq!(stats["items"].done, 0);
        } else {
            assert_eq!(scheduler.failed_len(), 1);
            assert!(
                scheduler
                    .errors()
                    .join("\n")
                    .contains("missing field `title`")
            );
            assert!(!stats.contains_key("items"));
        }
    }
}

#[tokio::test]
async fn rules_reports_incompatible_rust_item_when_schema_accepts_the_row() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: incompatible
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list: {}
  edges:
    - from: list
      kind: item
      vals:
        headline: {value: "Allowed by the schema"}
item:
  schema:
    fields:
      headline: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let stored = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(TypedRulesSpider::new(Default::default()))
        .with_downloader(RulesDownload)
        .with_store(RecordingStore::new(stored.clone()))
        .build();
    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.failed_len(), 1);
    let errors = scheduler.errors().join("\n");
    assert!(errors.contains("unknown field `headline`"), "{errors}");
    assert!(stored.lock().unwrap().is_empty());
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert!(!stats.contains_key("items"));
}

#[macros::harbor]
struct RowSpider;

#[macros::harbor(item = RulesItem)]
impl RowSpider {
    fn name(&self) -> &str {
        "rows"
    }

    async fn item(&self, item: RulesItem) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![item]).await
    }

    #[item]
    async fn save(&self, item: RulesItem) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![item]).await
    }
}

#[tokio::test]
async fn rules_each_keeps_user_item_handlers_per_row() {
    let mut config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rows
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        rows:
          selectors: [{kind: css, expr: "a.missing"}]
          default: [{text: One}, {}, {text: Two}]
  edges:
    - from: list
      kind: item
      each: $fields.rows
      vals:
        title: {from: $item.text}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
"#,
    )
    .unwrap();

    for handler in [None, Some("save".to_string())] {
        config.graph.edges[0].function = handler;
        let stored = Arc::new(Mutex::new(Vec::new()));
        let mut engine = engine::Engine::new()
            .with_rules(config.clone())
            .with_spider(RowSpider::new())
            .with_downloader(RulesDownload)
            .with_store(RecordingStore::new(stored.clone()))
            .build();
        engine.idle().await.unwrap();
        assert_eq!(engine.scheduler().done_len(), 1);
        assert_eq!(stored.lock().unwrap().len(), 2);
        let scheduler = engine.scheduler();
        let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
        assert_eq!(stats["items"].validate, 1);
        assert_eq!(stats["items"].total, 3);
    }
}

#[tokio::test]
async fn rules_store_retry_reuses_the_same_payload_and_settles_success() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: retrying-rules-store
  start: [{node: detail, url: https://example.com/detail/1}]
graph:
  nodes:
    detail: {}
  edges:
    - from: detail
      kind: item
      fn: publish
      vals: {}
item:
  schema:
    fields: {}
"#,
    )
    .unwrap();
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_store(RetryOnceStore::new(attempts.clone()))
        .with_spider(RetryingRulesStoreSpider::new())
        .with_downloader(RulesDownload)
        .build();

    engine.idle().await.unwrap();

    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    assert!(!attempts[0].items[0].id.is_empty());
    drop(attempts);
    assert_eq!(engine.scheduler().done_len(), 1);
    assert_eq!(engine.scheduler().failed_len(), 0);
}

#[tokio::test]
async fn rules_builds_the_spider_item_type_and_calls_the_configured_function() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: typed-rules
  start: [{node: detail, url: https://example.com/detail/1}]
graph:
  nodes:
    detail:
      fields:
          title:
            selectors:
              - {kind: css, expr: "h1::text"}
      binds:
        title:
          kind: pipeline
          from: $fields.title
          transforms:
            - {kind: trim}
  edges:
    - from: detail
      kind: item
      fn: publish
      vals: {}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let called = Arc::new(AtomicBool::new(false));
    let dir = std::env::temp_dir().join(format!("crawler-typed-{}", uuid::Uuid::now_v7()));
    let mut engine = engine::Engine::new()
        .with_store(halo::harbor::item::Jsonl::with_dir(&dir))
        .with_rules(config)
        .with_spider(TypedRulesSpider::new(called.clone()))
        .with_downloader(RulesDownload)
        .build();

    engine.idle().await.unwrap();

    assert!(called.load(Ordering::SeqCst));
    assert_eq!(engine.scheduler().done_len(), 1);
    tokio::fs::remove_dir_all(dir).await.unwrap();
}

#[tokio::test]
async fn code_parse_retry_does_not_duplicate_an_item() {
    let pushed_requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let stored_ids = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let scheduler = RecordingScheduler::new(pushed_requests, records);
    init_run(&scheduler.inner).await;
    let request = bound_request("https://example.com/item-retry").with_retry(1, [0]);
    scheduler
        .inner
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(ItemIdsStore {
            ids: stored_ids.clone(),
        })
        .with_downloader(TestDownload)
        .with_spider(RetryingItemSpider::new(attempts.clone()))
        .build();
    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let stored_ids = stored_ids.lock().unwrap();
    assert_eq!(stored_ids.len(), 2);
    assert!(stored_ids.iter().all(|id| id.starts_with("item_")));
    assert_ne!(stored_ids[0], stored_ids[1]);
}

#[tokio::test]
async fn parse_retry_resubmits_only_items_not_accepted_by_the_store() {
    struct Title;
    #[async_trait]
    impl Middleware for Title {
        async fn before_item(
            &self,
            item: Box<dyn Item>,
            _: &Spec,
        ) -> Result<Next<Box<dyn Item>>, middleware::Error> {
            if item.values().unwrap()["title"] == "" {
                return Ok(Next::Skip);
            }
            Ok(Next::Continue(item))
        }
    }

    let scheduler = halo::harbor::Memory::new();
    init_run(&scheduler).await;
    let request = bound_request("https://example.com/items").with_retry(1, [0]);
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let ids = Arc::new(Mutex::new(Vec::new()));
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler.clone())
        .with_downloader(TestDownload)
        .with_store(ItemIdsStore { ids: ids.clone() })
        .with_middleware("title", Title)
        .with_spider(CorrectedItems::new(attempts.clone()))
        .build();
    engine.idle().await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(*ids.lock().unwrap(), ["one", "two", "three"]);
    assert_eq!(scheduler.trace_stats(FIXTURE_TRACE)["items"].done, 3);
}

#[tokio::test]
async fn code_parse_retry_only_pushes_new_children_in_a_mixed_batch() {
    let pushed_requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(pushed_requests.clone(), records);
    let attempts = Arc::new(AtomicUsize::new(0));
    init_run(&scheduler.inner).await;
    let request = bound_request("https://example.com/source")
        .with_val("page", 1)
        .with_val("obsolete", "old")
        .with_middleware(Spec::new("update_page").hook("before_parse"))
        .with_retry(1, [0]);
    scheduler
        .inner
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_middleware("update_page", UpdatePage)
        .with_spider(RetryingRequestSpider::new(attempts.clone()))
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let pushed_requests = pushed_requests.lock().unwrap();
    let children = pushed_requests
        .iter()
        .flat_map(|(_, requests)| requests)
        .filter(|request| request.node_key() == "child")
        .map(|request| {
            assert_eq!(request.vals["page"], 2);
            assert!(!request.vals.contains_key("obsolete"));
            request.url.as_str()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        children,
        ["https://example.com/child", "https://example.com/new-child"]
    );
    assert_eq!(engine.scheduler().inner.done_len(), 3);
}

#[tokio::test]
async fn rules_parse_retry_counts_submitted_and_deduplicated_children_once() {
    let mut config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: retrying-rules
  start:
    - node: detail
      url: https://example.com/detail/1
      middlewares:
        - name: retry
          hook: error_parse
          args: {count: 1, backoff: [0]}
graph:
  nodes:
    detail:
      fields:
          title:
            selectors:
              - {kind: css, expr: "h1::text"}
      binds:
        title:
          kind: pipeline
          from: $fields.title
          transforms:
            - {kind: trim}
    child: {}
  edges:
    - from: detail
      kind: request
      request:
        node: child
        url: {from: $response.url}
        middlewares:
          - {name: dedup, hook: before_scheduler, args: {key: ["$request.url"], ttl: -1}}
    - from: detail
      kind: item
      fn: publish
      vals: {}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    // Two intentional outputs of the same URL, replayed by the second parse.
    config.graph.edges.insert(1, config.graph.edges[0].clone());
    let pushed_requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(pushed_requests.clone(), records);
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_rules(config)
        .with_spider(RetryingRulesSpider::new(attempts.clone()))
        .with_downloader(RulesDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let pushed_requests = pushed_requests.lock().unwrap();
    let children = pushed_requests
        .iter()
        .flat_map(|(_, requests)| requests)
        .filter(|request| request.node_key() == "child")
        .count();
    assert_eq!(children, 1);
    let scheduler = &engine.scheduler().inner;
    assert_eq!(scheduler.done_len(), 2);
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert_eq!(
        stats["child"],
        halo::harbor::stats::Counter {
            total: 2,
            done: 1,
            dedup: 1,
            ..Default::default()
        }
    );
}

#[tokio::test]
async fn rules_builder_rejects_an_unregistered_item_function() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: typed-rules
  start: [{node: detail, url: https://example.com/detail/1}]
graph:
  nodes:
    detail: {}
  edges:
    - from: detail
      kind: item
      fn: missing
      vals: {}
item:
  schema:
    fields:
      title: {type: string}
"#,
    )
    .unwrap();

    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(TypedRulesSpider::new(Arc::new(AtomicBool::new(false))))
        .build();
    let error = engine.idle().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Rules item function is not registered")
    );
}

struct MediaDownload;

impl downloader::Download for MediaDownload {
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
            Ok(response(
                request,
                r#"<img src="../cover.JPG#preview" width="640" height="480" alt="Cover">"#,
            ))
        })
    }
}

struct AttachmentPageDownload {
    source: String,
}

impl downloader::Download for AttachmentPageDownload {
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
            Ok(response(
                request,
                &format!(
                    r#"<img src="{}" width="640" height="480" alt="Cover">"#,
                    self.source
                ),
            ))
        })
    }
}

#[derive(Clone, Copy)]
enum AttachmentFailure {
    Error,
    Timeout,
    Oversize,
}

struct FailingAttachmentDownloader {
    attempts: Arc<AtomicUsize>,
    failure: AttachmentFailure,
}

#[async_trait]
impl halo::harbor::item::attachment::AttachmentDownloader for FailingAttachmentDownloader {
    async fn download(
        &self,
        item: &dyn Item,
        _config: &halo::harbor::item::attachment::Config,
    ) -> Result<halo::harbor::item::Values, halo::harbor::item::Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let mut values = item.values()?;
        let image = &mut values["images"][0];
        assert_eq!(image["src"], "../cover.JPG#preview");
        assert_eq!(image["url"], "https://example.com/cover.JPG");
        assert_eq!(image["size"], 0);
        image["url"] = Value::from("file:///oversize");
        image["size"] = Value::from(5);
        match self.failure {
            AttachmentFailure::Error => Err(halo::harbor::item::Error::Message(
                "attachment fixture failure".to_string(),
            )),
            AttachmentFailure::Timeout => std::future::pending().await,
            AttachmentFailure::Oversize => Ok(values),
        }
    }
}

struct SuccessfulAttachmentDownloader;

#[async_trait]
impl halo::harbor::item::attachment::AttachmentDownloader for SuccessfulAttachmentDownloader {
    async fn download(
        &self,
        item: &dyn Item,
        config: &halo::harbor::item::attachment::Config,
    ) -> Result<halo::harbor::item::Values, halo::harbor::item::Error> {
        let path = PathBuf::from(&config.store.path).join("attachment.bin");
        tokio::fs::create_dir_all(&config.store.path).await?;
        tokio::fs::write(&path, b"attachment-bytes").await?;

        let mut values = item.values()?;
        values.retain(|field, _| item.state().download_fields().contains(field));
        for value in values.values_mut() {
            let Value::Array(media) = value else {
                continue;
            };
            for value in media {
                let Some(object) = value.as_object_mut() else {
                    continue;
                };
                object.insert(
                    "url".to_string(),
                    Value::String(path.to_string_lossy().into_owned()),
                );
                object.insert("size".to_string(), Value::from(16));
            }
        }
        Ok(values)
    }
}

fn media_download_rules(
    task: &str,
    media_path: &std::path::Path,
    source: &str,
    retry_count: usize,
) -> halo::harbor::config::Config {
    halo::harbor::config::Config::from_yaml(&media_download_rules_yaml(
        task,
        media_path,
        source,
        retry_count,
    ))
    .unwrap_or_else(|error| panic!("invalid media attachment rules for {source}: {error}"))
}

fn media_download_rules_yaml(
    task: &str,
    media_path: &std::path::Path,
    _source: &str,
    retry_count: usize,
) -> String {
    format!(
        r#"
spider:
  name: {task}
  attachment:
    enabled: true
    store:
      kind: local
      path: "{}"
    retry:
      count: {retry_count}
      backoff: []
  start: [{{node: index, url: https://example.com/books/1, method: GET}}]
graph:
  nodes:
    index:
      fields:
        images:
          kind: image
          download: true
          selectors:
            - {{kind: css, expr: "img"}}
      binds: {{}}
  edges:
    - from: index
      kind: item
      vals:
        images: {{from: $fields.images}}
item:
  schema:
    fields:
      images:
        type: array
        fields:
          name: {{type: string}}
          url: {{type: string, rules: [required]}}
          src: {{type: string, rules: [required]}}
          width: {{type: int}}
          height: {{type: int}}
          size: {{type: int}}
          ext: {{type: string}}
          alt: {{type: string}}
"#,
        media_path.display(),
    )
}

#[tokio::test]
async fn rules_media_field_is_normalized_before_validation_and_submit() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-media
  start: [{node: index, url: https://example.com/books/1, method: GET}]
graph:
  nodes:
    index:
      fields:
          images:
            kind: image
            selectors:
              - {kind: css, expr: "img"}
      binds: {}
  edges:
    - from: index
      kind: item
      vals:
        images: {from: $fields.images}
item:
  schema:
    fields:
      images:
        type: array
        fields:
          name: {type: string}
          url: {type: string, rules: [required, url]}
          src: {type: string, rules: [required]}
          width: {type: int}
          height: {type: int}
          size: {type: int}
          ext: {type: string}
          alt: {type: string}
"#,
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!("crawler-media-{}", uuid::Uuid::now_v7()));
    let mut engine = engine::Engine::new()
        .with_store(halo::harbor::item::Jsonl::with_dir(&dir))
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(MediaDownload)
        .build();

    engine.idle().await.unwrap();

    let item_dir = dir
        .join("data")
        .join("items")
        .join("output")
        .join("rules-media");
    let mut files = tokio::fs::read_dir(item_dir).await.unwrap();
    let path = files.next_entry().await.unwrap().unwrap().path();
    let line = tokio::fs::read_to_string(path).await.unwrap();
    let item: Value = serde_json::from_str(line.trim()).unwrap();
    let media = &item["data"]["images"][0];
    assert_eq!(media["name"], "");
    assert_eq!(media["url"], "https://example.com/cover.JPG");
    assert_eq!(media["src"], "../cover.JPG#preview");
    assert_eq!(media["width"], 640);
    assert_eq!(media["height"], 480);
    assert_eq!(media["size"], 0);
    assert_eq!(media["ext"], "jpg");
    assert_eq!(media["alt"], "Cover");
    tokio::fs::remove_dir_all(dir).await.unwrap();
}

#[tokio::test]
async fn code_attachment_config_is_saved_in_the_trace() {
    let config = halo::harbor::item::attachment::Config {
        enabled: true,
        max_body_bytes: 10 * 1024 * 1024,
        ..Default::default()
    };
    let expected = serde_json::to_value(&config).unwrap();
    let mut engine = engine::Engine::new()
        .with_spider(RulesSpider::new())
        .with_attachment_config(config)
        .with_attachment_downloader(SuccessfulAttachmentDownloader)
        .build();
    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    let ids = scheduler.trace_ids();
    assert_eq!(ids.len(), 1);
    let snapshot = scheduler.trace(&ids[0]).await.unwrap().unwrap();
    assert!(snapshot.dsl.is_none());
    assert_eq!(snapshot.attachment, Some(expected));
}

#[tokio::test]
async fn rules_attachment_download_runs_before_store_and_preserves_src() {
    let source = "https://example.com/cover.jpg".to_string();
    let root = std::env::temp_dir().join(format!("crawler-attachment-{}", uuid::Uuid::now_v7()));
    let output_dir = root.join("output");
    let media_dir = root.join("media");
    let config = media_download_rules("rules-attachment", &media_dir, &source, 0);
    let mut engine = engine::Engine::new()
        .with_store(halo::harbor::item::Jsonl::with_dir(&output_dir))
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_attachment_downloader(SuccessfulAttachmentDownloader)
        .with_downloader(AttachmentPageDownload {
            source: source.clone(),
        })
        .build();

    engine.idle().await.unwrap();

    let item_dir = output_dir
        .join("data")
        .join("items")
        .join("output")
        .join("rules-attachment");
    let mut files = tokio::fs::read_dir(item_dir).await.unwrap();
    let path = files.next_entry().await.unwrap().unwrap().path();
    let line = tokio::fs::read_to_string(path).await.unwrap();
    let item: Value = serde_json::from_str(line.trim()).unwrap();
    let media = &item["data"]["images"][0];
    let local_url = media["url"].as_str().unwrap();
    assert_eq!(media["src"], source);
    assert_ne!(local_url, source);
    assert_eq!(
        tokio::fs::read(local_url).await.unwrap(),
        b"attachment-bytes"
    );
    assert_eq!(media["size"], 16);

    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn exhausted_attachment_download_retries_keep_request_successful() {
    for failure in [
        AttachmentFailure::Error,
        AttachmentFailure::Timeout,
        AttachmentFailure::Oversize,
    ] {
        check_attachment_failure(failure).await;
    }
}

async fn check_attachment_failure(failure: AttachmentFailure) {
    let root = std::env::temp_dir().join(format!(
        "crawler-attachment-failure-{}",
        uuid::Uuid::now_v7()
    ));
    let output_dir = root.join("output");
    let media_dir = root.join("media");
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut config = media_download_rules(
        "rules-attachment-failure",
        &media_dir,
        "https://example.com/cover.jpg",
        2,
    );
    let attachment = config.spider.attachment.as_mut().unwrap();
    attachment.max_body_bytes = 4;
    attachment.timeout = 50;
    let mut engine = engine::Engine::new()
        .with_store(halo::harbor::item::Jsonl::with_dir(&output_dir))
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_attachment_downloader(FailingAttachmentDownloader {
            attempts: attempts.clone(),
            failure,
        })
        .with_downloader(MediaDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(engine.scheduler().done_len(), 1);
    assert_eq!(engine.scheduler().failed_len(), 0);
    let scheduler = engine.scheduler();
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert_eq!(stats["items"].done, 1);
    assert_eq!(stats["items"].download, 0);
    let item_dir = output_dir
        .join("data")
        .join("items")
        .join("output")
        .join("rules-attachment-failure");
    let mut files = tokio::fs::read_dir(item_dir).await.unwrap();
    let path = files.next_entry().await.unwrap().unwrap().path();
    let line = tokio::fs::read_to_string(path).await.unwrap();
    let item: Value = serde_json::from_str(line.trim()).unwrap();
    let image = &item["data"]["images"][0];
    assert_eq!(image["url"], "https://example.com/cover.JPG");
    assert_eq!(image["src"], "../cover.JPG#preview");
    assert_eq!(image["size"], 0);

    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn rules_node_can_skip_item_download_middleware() {
    let root =
        std::env::temp_dir().join(format!("crawler-attachment-skip-{}", uuid::Uuid::now_v7()));
    let output_dir = root.join("output");
    let media_dir = root.join("media");
    let attempts = Arc::new(AtomicUsize::new(0));
    let rules = media_download_rules_yaml(
        "rules-attachment-skip",
        &media_dir,
        "https://example.com/cover.jpg",
        0,
    );
    let rules = rules.replace(
        "    index:\n      fields:",
        "    index:\n      middlewares:\n        - hook: before_item\n          name: download\n          skip: true\n      fields:",
    );
    let config = halo::harbor::config::Config::from_yaml(&rules).unwrap();
    let mut engine = engine::Engine::new()
        .with_store(halo::harbor::item::Jsonl::with_dir(&output_dir))
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_attachment_downloader(FailingAttachmentDownloader {
            attempts: attempts.clone(),
            failure: AttachmentFailure::Error,
        })
        .with_downloader(MediaDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 0);
    assert_eq!(engine.scheduler().done_len(), 1);
    assert_eq!(engine.scheduler().failed_len(), 0);
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn rules_missing_title_uses_default_and_only_item_schema_filters_it() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: missing-title
  start:
    - {node: index, url: https://example.com/list}
    - {node: index, url: https://example.com/detail/1}
graph:
  nodes:
    index:
      fields:
        title:
          default: ""
          selectors: [{kind: css, expr: "h1::text"}]
        category:
          default: "books"
          selectors: [{kind: css, expr: "h2::text"}]
  edges:
    - {from: index, kind: item}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
      category: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let stored = Arc::new(Mutex::new(Vec::new()));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(RulesDownload)
        .with_store(RecordingStore::new(stored.clone()))
        .build();

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 2, "{:?}", scheduler.errors());
    assert_eq!(scheduler.failed_len(), 0);
    let stats = scheduler.trace_stats(&scheduler.trace_ids()[0]);
    assert_eq!(stats["items"].total, 2);
    assert_eq!(stats["items"].validate, 1);
    assert_eq!(stats["items"].done, 1);
    assert_eq!(stored.lock().unwrap().len(), 1);
}

struct PagingDownload;

impl downloader::Download for PagingDownload {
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
            let body = if request.url.ends_with("/page/1") {
                r#"<a class="next" href="/page/2">Next</a>"#
            } else {
                ""
            };
            Ok(response(request, body))
        })
    }
}

#[tokio::test]
async fn rules_pagination_self_loop_stops_when_next_link_is_absent() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-pages
  start: [{node: page, url: https://example.com/page/1, method: GET}]
graph:
  nodes:
    page:
      fields:
          next:
            selectors:
              - {kind: css, expr: "a.next::attr(href)"}
      binds:
        next_url:
          kind: pipeline
          from: $fields.next
          transforms:
            - {kind: url_join, base_url: $response.url}
  edges:
    - from: page
      kind: request
      when:
        from: $fields.next
        op: present
      request:
        node: page
        url: {from: $binds.next_url}
        method: GET
"#,
    )
    .unwrap();
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(PagingDownload)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().done_len(), 2);
    assert_eq!(engine.scheduler().failed_len(), 0);
}

#[tokio::test]
async fn rules_invalid_json_fails_only_that_request_even_with_a_default() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-isolation
  start:
    - {node: index, url: https://example.com/funds}
    - {node: index, url: https://example.com/list}
graph:
  nodes:
    index:
      fields:
        title:
          default: ""
          selectors: [{kind: json, expr: "$[0].title"}]
  edges: []
"#,
    )
    .unwrap();
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(RulesDownload)
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().done_len(), 1);
    assert_eq!(engine.scheduler().failed_len(), 1);
}

struct ConcurrentRulesDownload {
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
}

impl downloader::Download for ConcurrentRulesDownload {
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
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(response(request, ""))
        })
    }
}

#[tokio::test]
async fn rules_requests_execute_concurrently() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-concurrent
  start:
    - {node: index, url: https://example.com/1, method: GET}
    - {node: index, url: https://example.com/2, method: GET}
    - {node: index, url: https://example.com/3, method: GET}
    - {node: index, url: https://example.com/4, method: GET}
graph:
  nodes:
    index:
      binds: {}
  edges: []
"#,
    )
    .unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesSpider::new())
        .with_downloader(ConcurrentRulesDownload {
            active: active.clone(),
            max_active: max_active.clone(),
        })
        .build()
        .with_concurrency(4);

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().done_len(), 4);
    assert_eq!(engine.scheduler().failed_len(), 0);
    assert!(max_active.load(Ordering::SeqCst) > 1);
}

fn response(request: net::Request, body: &str) -> net::Response {
    let mut response = net::Response::new(request, net::StatusCode(200), body.to_string());
    response.reason = Some("OK".to_string());
    response
}

struct RetryDownload {
    attempts: Arc<Mutex<Vec<(i64, i32)>>>,
}

impl downloader::Download for RetryDownload {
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
            self.attempts
                .lock()
                .unwrap()
                .push((request.version, request.requeue_count));
            if request.requeue_count == 0 {
                Err(downloader::Error::Timeout)
            } else {
                Ok(response(request, ""))
            }
        })
    }
}

struct LifecycleDownload {
    calls: Arc<Mutex<Vec<&'static str>>>,
}

impl downloader::Download for LifecycleDownload {
    async fn open(&self) -> Result<(), downloader::Error> {
        self.calls.lock().unwrap().push("downloader.open");
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        self.calls.lock().unwrap().push("downloader.close");
        Ok(())
    }

    fn fetch(
        &self,
        request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        futures_util::stream::once(async move {
            self.calls.lock().unwrap().push("downloader.fetch");

            let mut response = net::Response::new(request, net::StatusCode(200), Bytes::new());
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}

struct FailingOpenDownload {
    calls: Arc<Mutex<Vec<&'static str>>>,
}

struct FailingCloseDownload {
    calls: Arc<Mutex<Vec<&'static str>>>,
}

struct LifecycleStore {
    calls: Arc<Mutex<Vec<&'static str>>>,
    fail_open: bool,
    fail_close: bool,
    fail_submit: bool,
}

impl LifecycleStore {
    fn new(calls: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            calls,
            fail_open: false,
            fail_close: false,
            fail_submit: false,
        }
    }

    fn fail_open(calls: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            calls,
            fail_open: true,
            fail_close: false,
            fail_submit: false,
        }
    }

    fn fail_close(calls: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            calls,
            fail_open: false,
            fail_close: true,
            fail_submit: false,
        }
    }

    fn fail_submit(calls: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            calls,
            fail_open: false,
            fail_close: false,
            fail_submit: true,
        }
    }
}

impl Store for LifecycleStore {
    async fn open(&self) -> Result<(), halo::harbor::item::Error> {
        self.calls.lock().unwrap().push("store.open");
        if self.fail_open {
            return Err(halo::harbor::item::Error::Message("store open".to_string()));
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), halo::harbor::item::Error> {
        self.calls.lock().unwrap().push("store.close");
        if self.fail_close {
            return Err(halo::harbor::item::Error::Message(
                "store close".to_string(),
            ));
        }
        Ok(())
    }

    async fn submit(&self, _payload: &payload::Payload) -> Result<(), halo::harbor::item::Error> {
        self.calls.lock().unwrap().push("store.submit");
        if self.fail_submit {
            return Err(halo::harbor::item::Error::Message(
                "store submit".to_string(),
            ));
        }
        Ok(())
    }
}

struct GatedStore {
    calls: Arc<Mutex<Vec<&'static str>>>,
    gate: Arc<PushGate>,
}

impl Store for GatedStore {
    async fn open(&self) -> Result<(), halo::harbor::item::Error> {
        self.calls.lock().unwrap().push("store.open");
        Ok(())
    }

    async fn close(&self) -> Result<(), halo::harbor::item::Error> {
        self.calls.lock().unwrap().push("store.close");
        Ok(())
    }

    async fn submit(&self, payload: &payload::Payload) -> Result<(), halo::harbor::item::Error> {
        payload
            .validate_store()
            .map_err(|message| halo::harbor::item::Error::Message(message.to_string()))?;
        self.calls.lock().unwrap().push("store.submit");
        self.gate.entered.add_permits(1);
        self.gate.release.acquire().await.unwrap().forget();
        self.calls.lock().unwrap().push("store.submit.complete");
        Ok(())
    }
}

impl downloader::Download for FailingCloseDownload {
    async fn open(&self) -> Result<(), downloader::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        self.calls.lock().unwrap().push("downloader.close");
        Err(downloader::Error::UnsupportedMode(
            "downloader close".to_string(),
        ))
    }

    fn fetch(
        &self,
        _request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        futures_util::stream::once(async move {
            Err(downloader::Error::UnsupportedMode("fetch".to_string()))
        })
    }
}

impl downloader::Download for FailingOpenDownload {
    async fn open(&self) -> Result<(), downloader::Error> {
        self.calls.lock().unwrap().push("downloader.open");
        Err(downloader::Error::UnsupportedMode("open".to_string()))
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        self.calls.lock().unwrap().push("downloader.close");
        Ok(())
    }

    fn fetch(
        &self,
        _request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        futures_util::stream::once(async move {
            Err(downloader::Error::UnsupportedMode("fetch".to_string()))
        })
    }
}

struct SlowDownload {
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
}

impl downloader::Download for SlowDownload {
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
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            self.active.fetch_sub(1, Ordering::SeqCst);

            let mut response = net::Response::new(request, net::StatusCode(200), Bytes::new());
            response.reason = Some("OK".to_string());
            Ok(response)
        })
    }
}

struct LifecycleScheduler {
    inner: halo::harbor::Memory,
    calls: Arc<Mutex<Vec<&'static str>>>,
    fail_push: bool,
    push_gate: Option<Arc<PushGate>>,
    reject_refresh: bool,
    block_refresh: bool,
    transient_refreshes: AtomicUsize,
    completion_delay: std::time::Duration,
    lease_refreshes: AtomicUsize,
    completions: AtomicUsize,
}

impl LifecycleScheduler {
    fn test_lease() -> halo::harbor::scheduler::Lease {
        halo::harbor::scheduler::Lease::new(
            std::time::Duration::from_millis(100),
            std::time::Duration::from_millis(5),
        )
        .unwrap()
    }

    fn new(calls: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            inner: halo::harbor::Memory::new().with_lease(Self::test_lease()),
            calls,
            fail_push: false,
            push_gate: None,
            reject_refresh: false,
            block_refresh: false,
            transient_refreshes: AtomicUsize::new(0),
            completion_delay: std::time::Duration::ZERO,
            lease_refreshes: AtomicUsize::new(0),
            completions: AtomicUsize::new(0),
        }
    }

    fn fail_push(calls: Arc<Mutex<Vec<&'static str>>>) -> Self {
        Self {
            inner: halo::harbor::Memory::new().with_lease(Self::test_lease()),
            calls,
            fail_push: true,
            push_gate: None,
            reject_refresh: false,
            block_refresh: false,
            transient_refreshes: AtomicUsize::new(0),
            completion_delay: std::time::Duration::ZERO,
            lease_refreshes: AtomicUsize::new(0),
            completions: AtomicUsize::new(0),
        }
    }

    fn reject_refresh(mut self) -> Self {
        self.reject_refresh = true;
        self
    }

    #[cfg(feature = "ai")]
    fn with_lease(mut self, lease: halo::harbor::scheduler::Lease) -> Self {
        self.inner = halo::harbor::Memory::new().with_lease(lease);
        self
    }

    fn gate_push(mut self, gate: Arc<PushGate>) -> Self {
        self.push_gate = Some(gate);
        self
    }

    fn block_refresh(mut self) -> Self {
        self.block_refresh = true;
        self
    }

    fn transient_refreshes(mut self, count: usize) -> Self {
        self.transient_refreshes = AtomicUsize::new(count);
        self
    }

    fn delay_completion(mut self, delay: std::time::Duration) -> Self {
        self.completion_delay = delay;
        self
    }
}

impl Scheduler for LifecycleScheduler {
    fn lease(&self) -> Option<halo::harbor::scheduler::Lease> {
        self.inner.lease()
    }

    async fn open(&self, concurrency: usize) -> Result<(), halo::harbor::scheduler::Error> {
        self.calls.lock().unwrap().push("scheduler.open");
        self.inner.open(concurrency).await
    }

    async fn close(&self) -> Result<(), halo::harbor::scheduler::Error> {
        self.calls.lock().unwrap().push("scheduler.close");
        self.inner.close().await
    }

    async fn push(&self, payload: payload::Payload) -> Result<(), halo::harbor::scheduler::Error> {
        if self.fail_push {
            self.calls.lock().unwrap().push("scheduler.push");
            if let Some(gate) = &self.push_gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            return Err(halo::harbor::scheduler::Error::Message("push".to_string()));
        }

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
        self.lease_refreshes.fetch_add(1, Ordering::SeqCst);
        if self.reject_refresh {
            return Err(halo::harbor::scheduler::Error::LeaseMismatch(
                payload.id.clone(),
            ));
        }
        if self
            .transient_refreshes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return Err(halo::harbor::scheduler::Error::Unavailable(
                "transient lease refresh".to_string(),
            ));
        }
        if self.block_refresh {
            std::future::pending::<()>().await;
        }
        self.inner.refresh_lease(payload).await
    }

    async fn success(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.completions.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.completion_delay).await;
        self.inner.success(payload).await
    }

    async fn failure(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.completions.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.completion_delay).await;
        self.inner.failure(payload).await
    }
}

struct PushGate {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl PushGate {
    fn new() -> Self {
        Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

impl Init for LifecycleScheduler {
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

struct FailingCloseScheduler {
    inner: halo::harbor::Memory,
    calls: Arc<Mutex<Vec<&'static str>>>,
}

struct FlakyScheduler {
    inner: halo::harbor::Memory,
    fail_next: AtomicBool,
    fail_after_commit: AtomicBool,
    transient_after_commit: bool,
    failure_response_lost: AtomicBool,
    failure_attempts: Arc<Mutex<Vec<FailureAttempt>>>,
    claim_calls: AtomicUsize,
    delay_second_claim: bool,
}

impl Scheduler for FlakyScheduler {
    fn limit(&self) -> usize {
        self.inner.limit()
    }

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
        let call = self.claim_calls.fetch_add(1, Ordering::SeqCst);
        if self.delay_second_claim && call == 1 {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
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
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(halo::harbor::scheduler::Error::Unavailable(
                "success failed".to_string(),
            ));
        }
        self.inner.success(payload).await?;
        if self.fail_after_commit.swap(false, Ordering::SeqCst) {
            return if self.transient_after_commit {
                Err(halo::harbor::scheduler::Error::Unavailable(
                    "success response lost after commit".to_string(),
                ))
            } else {
                Err(halo::harbor::scheduler::Error::Message(
                    "success response failed after commit".to_string(),
                ))
            };
        }
        Ok(())
    }

    async fn failure(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.failure_attempts
            .lock()
            .unwrap()
            .push(FailureAttempt::from_payload(payload));
        self.inner.failure(payload).await?;
        if self.failure_response_lost.swap(false, Ordering::SeqCst) {
            return Err(halo::harbor::scheduler::Error::Unavailable(
                "failure response lost after commit".to_string(),
            ));
        }
        Ok(())
    }
}

impl Init for FlakyScheduler {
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

type RequestRecords = Arc<Mutex<Vec<(PayloadRecord, Vec<net::Request>)>>>;

struct RecordingScheduler {
    inner: halo::harbor::Memory,
    requests: RequestRecords,
    records: Arc<Mutex<Vec<PayloadRecord>>>,
    reject_emitted: bool,
    claim_sync: Option<Arc<ClaimSync>>,
}

impl RecordingScheduler {
    fn new(requests: RequestRecords, records: Arc<Mutex<Vec<PayloadRecord>>>) -> Self {
        Self {
            inner: halo::harbor::Memory::new(),
            requests,
            records,
            reject_emitted: false,
            claim_sync: None,
        }
    }

    fn reject_emitted(mut self) -> Self {
        self.reject_emitted = true;
        self
    }

    fn with_stale_claim(mut self, sync: Arc<ClaimSync>) -> Self {
        self.claim_sync = Some(sync);
        self
    }
}

struct RecordingStore {
    items: Arc<Mutex<Vec<PayloadRecord>>>,
    reject: bool,
}

struct ItemIdsStore {
    ids: Arc<Mutex<Vec<String>>>,
}

struct RetryOnceStore {
    attempts: Arc<Mutex<Vec<StoreAttempt>>>,
    fail_next: AtomicBool,
}

impl RecordingStore {
    fn new(items: Arc<Mutex<Vec<PayloadRecord>>>) -> Self {
        Self {
            items,
            reject: false,
        }
    }

    fn reject(mut self) -> Self {
        self.reject = true;
        self
    }
}

impl RetryOnceStore {
    fn new(attempts: Arc<Mutex<Vec<StoreAttempt>>>) -> Self {
        Self {
            attempts,
            fail_next: AtomicBool::new(true),
        }
    }
}

impl Store for RecordingStore {
    async fn open(&self) -> Result<(), halo::harbor::item::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), halo::harbor::item::Error> {
        Ok(())
    }

    async fn submit(&self, payload: &payload::Payload) -> Result<(), halo::harbor::item::Error> {
        payload
            .validate_store()
            .map_err(|message| halo::harbor::item::Error::Message(message.to_string()))?;
        self.items
            .lock()
            .unwrap()
            .push(PayloadRecord::from_payload(payload));
        if self.reject {
            return Err(halo::harbor::item::Error::Message(
                "item submit".to_string(),
            ));
        }
        Ok(())
    }
}

impl Store for ItemIdsStore {
    async fn open(&self) -> Result<(), halo::harbor::item::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), halo::harbor::item::Error> {
        Ok(())
    }

    async fn submit(&self, payload: &payload::Payload) -> Result<(), halo::harbor::item::Error> {
        payload
            .validate_store()
            .map_err(|message| halo::harbor::item::Error::Message(message.to_string()))?;
        self.ids
            .lock()
            .unwrap()
            .extend(payload.items.iter().map(|item| item.id().to_string()));
        Ok(())
    }
}

impl Store for RetryOnceStore {
    async fn open(&self) -> Result<(), halo::harbor::item::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), halo::harbor::item::Error> {
        Ok(())
    }

    async fn submit(&self, payload: &payload::Payload) -> Result<(), halo::harbor::item::Error> {
        payload
            .validate_store()
            .map_err(|message| halo::harbor::item::Error::Message(message.to_string()))?;
        self.attempts
            .lock()
            .unwrap()
            .push(StoreAttempt::from_payload(payload)?);
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(halo::harbor::item::Error::Message(
                "retrying Rules Store submit".to_string(),
            ));
        }
        Ok(())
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
        let emitted = payload
            .requests
            .iter()
            .any(|request| request.url.ends_with("/emitted"));
        let reject = self.reject_emitted
            && payload
                .requests
                .iter()
                .any(|request| request.url.ends_with("/emitted"));
        self.requests.lock().unwrap().push((
            PayloadRecord::from_payload(&payload),
            payload.requests.clone(),
        ));
        if reject {
            return Err(halo::harbor::scheduler::Error::Message(
                "emitted request push".to_string(),
            ));
        }

        let result = self.inner.push(payload).await;
        if result.is_ok()
            && emitted
            && let Some(sync) = &self.claim_sync
        {
            sync.pushed.add_permits(1);
        }
        result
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
        let requests = self.inner.next_requests(limit).await?;
        if requests.is_empty()
            && let Some(sync) = &self.claim_sync
            && sync.armed.swap(false, Ordering::SeqCst)
        {
            sync.empty.add_permits(1);
            ClaimSync::acquire(&sync.pushed).await;
            ClaimSync::acquire(&sync.producer_done).await;
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            return self.inner.next_requests(limit).await;
        }
        Ok(requests)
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
        self.records
            .lock()
            .unwrap()
            .push(PayloadRecord::from_payload(payload));
        self.inner.success(payload).await
    }

    async fn failure(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.records
            .lock()
            .unwrap()
            .push(PayloadRecord::from_payload(payload));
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

impl Scheduler for FailingCloseScheduler {
    fn lease(&self) -> Option<halo::harbor::scheduler::Lease> {
        self.inner.lease()
    }

    async fn open(&self, _concurrency: usize) -> Result<(), halo::harbor::scheduler::Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), halo::harbor::scheduler::Error> {
        self.calls.lock().unwrap().push("scheduler.close");
        Err(halo::harbor::scheduler::Error::Message(
            "scheduler close".to_string(),
        ))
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
        self.inner.success(payload).await
    }

    async fn failure(
        &self,
        payload: &payload::Payload,
    ) -> Result<(), halo::harbor::scheduler::Error> {
        self.inner.failure(payload).await
    }
}

impl Init for FailingCloseScheduler {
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

#[macros::harbor]
struct TestSpider;

#[macros::harbor]
impl TestSpider {
    fn name(&self) -> &str {
        "test"
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        if !response.url.contains("/ok") {
            let next = net::Request::new("https://example.com/detail")
                .map_err(|error| halo::harbor::Error::Message(error.to_string()))?
                .with_node(Self::detail);
            self.tx.request(vec![next]).await?;
        }

        self.tx.item(vec![TestItem::new()]).await?;
        Ok(())
    }

    async fn detail(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![TestItem::new()]).await?;
        Ok(())
    }
}

#[macros::harbor]
struct StartSpider;

#[macros::harbor]
impl StartSpider {
    fn name(&self) -> &str {
        "start"
    }

    async fn start_urls(&self) -> Vec<String> {
        vec!["https://example.com/ok".to_string()]
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![TestItem::new()]).await?;
        Ok(())
    }
}

#[macros::harbor]
struct EmptySpider;

#[macros::harbor]
impl EmptySpider {
    fn name(&self) -> &str {
        "empty"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct MiddlewareSpider;

#[macros::harbor]
impl MiddlewareSpider {
    fn name(&self) -> &str {
        "middleware"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let mut request = net::Request::new("https://example.com/middleware")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        request.middlewares = vec![lifecycle_spec("before_scheduler")];
        request.middlewares.push(lifecycle_spec("before_download"));
        request.middlewares.push(lifecycle_spec("after_download"));
        request.middlewares.push(lifecycle_spec("before_parse"));
        self.tx.request(vec![request]).await
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        let item = TestItem::new().with_middlewares(vec![lifecycle_spec("before_item")]);
        self.tx.item(vec![item]).await
    }
}

fn lifecycle_spec(hook: &str) -> Spec {
    Spec {
        hook: Some(hook.to_string()),
        name: "lifecycle".to_string(),
        ..Spec::default()
    }
}

#[macros::harbor]
struct StartItemSpider;

#[macros::harbor]
struct FailingStartItemsSpider;

#[macros::harbor]
impl StartItemSpider {
    fn name(&self) -> &str {
        "start_item"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![TestItem::new()]).await
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
impl FailingStartItemsSpider {
    fn name(&self) -> &str {
        "failing_start_items"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let middleware = Spec::new("failing-error-item").hook("error_item");
        self.tx
            .item(vec![
                TestItem::new().with_middlewares(vec![middleware.clone()]),
                TestItem::new().with_middlewares(vec![middleware]),
            ])
            .await
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct StartFailSpider;

#[macros::harbor]
impl StartFailSpider {
    fn name(&self) -> &str {
        "start_fail"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        Err(halo::harbor::Error::Message("start".to_string()))
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct PanicStartSpider;

#[macros::harbor]
impl PanicStartSpider {
    fn name(&self) -> &str {
        "panic-start"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        panic!("startup task panic")
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

#[macros::harbor]
struct StartEmitFailSpider {
    calls: Arc<AtomicUsize>,
}

#[macros::harbor]
impl StartEmitFailSpider {
    fn name(&self) -> &str {
        "start-emit-fail"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com/accepted")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        self.tx.request(vec![request]).await?;
        Err(halo::harbor::Error::Message(
            "start after output".to_string(),
        ))
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[macros::harbor]
struct CancelledOutputSpider {
    task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

#[macros::harbor]
impl CancelledOutputSpider {
    fn name(&self) -> &str {
        "cancelled-output"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let tx = self.tx.clone();
        let task = tokio::spawn(async move {
            let request = net::Request::new("https://example.com/cancelled").unwrap();
            let _ = tx.request(vec![request]).await;
        });
        *self.task.lock().unwrap() = Some(task);
        Ok(())
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        Ok(())
    }
}

struct Args {
    start_url: String,
}

#[macros::harbor]
struct ArgsSpider {
    args: Args,
}

#[macros::harbor]
struct EventSpider;

#[macros::harbor]
impl EventSpider {
    fn name(&self) -> &str {
        "events"
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        if response.url.ends_with("/emit") || response.url.ends_with("/push-fail") {
            let emitted = net::Request::new("https://example.com/emitted")
                .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
            self.tx.request(vec![emitted]).await?;
        }
        if response.url.ends_with("/emit") || response.url.ends_with("/item-fail") {
            let mut item = TestItem::new();
            if response.url.ends_with("/item-fail") {
                item = item.with_middlewares(vec![lifecycle_spec("error_item")]);
            }
            self.tx.item(vec![item]).await?;
        }

        Ok(())
    }
}

#[macros::harbor]
struct LateEventSpider;

#[macros::harbor]
struct DetachedItemSpider;

#[macros::harbor]
struct RulesIndexProbeSpider {
    indexed: Arc<AtomicBool>,
}

#[macros::harbor]
impl LateEventSpider {
    fn name(&self) -> &str {
        "late-event"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com/source")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        self.tx.request(vec![request]).await?;
        Ok(())
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        if response.url.ends_with("/source") {
            let tx = self.tx.clone();
            let _task = tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                let emitted = net::Request::new("https://example.com/emitted").unwrap();
                tx.request(vec![emitted]).await.unwrap();
                tx.item(vec![TestItem::new()]).await.unwrap();
            });
        }
        Ok(())
    }
}

#[macros::harbor]
impl RulesIndexProbeSpider {
    fn name(&self) -> &str {
        "rules-late-event"
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.indexed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[macros::harbor]
impl DetachedItemSpider {
    fn name(&self) -> &str {
        "detached-item"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com/source")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        self.tx.request(vec![request]).await
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            tx.item(vec![TestItem::new()]).await.unwrap();
        });
        Ok(())
    }
}

struct ClaimSync {
    armed: AtomicBool,
    empty: tokio::sync::Semaphore,
    pushed: tokio::sync::Semaphore,
    producer_done: tokio::sync::Semaphore,
}

impl ClaimSync {
    fn new() -> Self {
        Self {
            armed: AtomicBool::new(true),
            empty: tokio::sync::Semaphore::new(0),
            pushed: tokio::sync::Semaphore::new(0),
            producer_done: tokio::sync::Semaphore::new(0),
        }
    }

    async fn acquire(semaphore: &tokio::sync::Semaphore) {
        semaphore.acquire().await.unwrap().forget();
    }
}

#[macros::harbor]
struct StaleClaimSpider {
    sync: Arc<ClaimSync>,
}

#[macros::harbor]
impl StaleClaimSpider {
    fn name(&self) -> &str {
        "stale-claim"
    }

    async fn start(&self) -> Result<(), halo::harbor::Error> {
        let request = net::Request::new("https://example.com/source")
            .map_err(|error| halo::harbor::Error::Message(error.to_string()))?;
        self.tx.request(vec![request]).await
    }

    async fn index(&self, response: net::Response) -> Result<(), halo::harbor::Error> {
        if response.url.ends_with("/source") {
            let tx = self.tx.clone();
            let sync = self.sync.clone();
            tokio::spawn(async move {
                ClaimSync::acquire(&sync.empty).await;
                let request = net::Request::new("https://example.com/emitted").unwrap();
                tx.request(vec![request]).await.unwrap();
                sync.producer_done.add_permits(1);
            });
        }
        Ok(())
    }
}

#[macros::harbor]
impl ArgsSpider {
    fn name(&self) -> &str {
        "args"
    }

    async fn start_urls(&self) -> Vec<String> {
        vec![self.args.start_url.clone()]
    }

    async fn index(&self, _response: net::Response) -> Result<(), halo::harbor::Error> {
        self.tx.item(vec![TestItem::new()]).await?;
        Ok(())
    }
}

#[derive(serde::Serialize)]
struct TestItem {
    #[serde(skip)]
    state: halo::harbor::item::State,
    #[serde(skip)]
    middlewares: Vec<Spec>,
}

impl TestItem {
    fn new() -> Self {
        Self {
            state: halo::harbor::item::State::default(),
            middlewares: Vec::new(),
        }
    }

    fn with_middlewares(mut self, middlewares: Vec<Spec>) -> Self {
        self.middlewares = middlewares;
        self
    }
}

impl Item for TestItem {
    fn from_values(_values: halo::harbor::item::Values) -> Result<Self, halo::harbor::item::Error> {
        Ok(Self::new())
    }

    fn state(&self) -> &halo::harbor::item::State {
        &self.state
    }

    fn state_mut(&mut self) -> &mut halo::harbor::item::State {
        &mut self.state
    }

    fn middlewares(&self) -> &[halo::harbor::middleware::Spec] {
        &self.middlewares
    }
}

#[tokio::test]
async fn engine_open_opens_scheduler_downloader_and_store() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let spider = TestSpider::new();
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };

    let engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::new(calls.clone()))
        .with_spider(spider)
        .build();

    engine.open().await.unwrap();

    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["scheduler.open", "downloader.open", "store.open"]
    );
}

#[tokio::test]
async fn engine_close_closes_downloader_store_and_scheduler() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let spider = TestSpider::new();
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };

    let engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::new(calls.clone()))
        .with_spider(spider)
        .build();

    engine.close().await.unwrap();

    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["downloader.close", "store.close", "scheduler.close"]
    );
}

#[tokio::test]
async fn engine_close_attempts_every_component_when_cleanup_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = FailingCloseScheduler {
        inner: halo::harbor::Memory::new(),
        calls: calls.clone(),
    };
    let downloader = FailingCloseDownload {
        calls: calls.clone(),
    };
    let engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::fail_close(calls.clone()))
        .with_spider(EmptySpider::new())
        .build();

    engine.close().await.unwrap_err();
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["downloader.close", "store.close", "scheduler.close"]
    );
}

#[tokio::test]
async fn engine_start_opens_runs_and_closes_resources() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let spider = StartSpider::new();
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::new(calls.clone()))
        .with_spider(spider)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "scheduler.open",
            "downloader.open",
            "store.open",
            "downloader.fetch",
            "store.submit",
            "downloader.close",
            "store.close",
            "scheduler.close"
        ]
    );
}

#[tokio::test]
async fn engine_runs_request_response_and_item_middleware_hooks_in_order() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let middleware = LifecycleMiddleware {
        calls: calls.clone(),
    };
    let mut engine = engine::Engine::new()
        .with_scheduler(halo::harbor::Memory::new())
        .with_downloader(TestDownload)
        .with_spider(MiddlewareSpider::new())
        .with_middleware("lifecycle", middleware)
        .build();

    engine.idle().await.unwrap();

    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "before_scheduler",
            "before_download",
            "after_download",
            "before_parse",
            "before_item"
        ]
    );
}

#[tokio::test]
async fn engine_start_closes_resources_when_spider_start_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let spider = StartFailSpider::new();
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::new(calls.clone()))
        .with_spider(spider)
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("start"));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "scheduler.open",
            "downloader.open",
            "store.open",
            "downloader.close",
            "store.close",
            "scheduler.close"
        ]
    );
}

#[tokio::test]
async fn start_item_store_failure_keeps_store_error_and_closes_resources() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let error_item_calls = Arc::new(AtomicUsize::new(0));
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::fail_submit(calls.clone()))
        .with_spider(FailingStartItemsSpider::new())
        .with_middleware(
            "failing-error-item",
            FailingErrorItemMiddleware {
                calls: error_item_calls.clone(),
            },
        )
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("store submit"));
    assert!(!error.to_string().contains("error item callback"));
    assert_eq!(error_item_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "scheduler.open",
            "downloader.open",
            "store.open",
            "store.submit",
            "downloader.close",
            "store.close",
            "scheduler.close"
        ]
    );
}

#[tokio::test]
async fn engine_reports_start_task_panic_without_hanging() {
    let mut engine = engine::Engine::new()
        .with_scheduler(halo::harbor::Memory::new())
        .with_downloader(TestDownload)
        .with_spider(PanicStartSpider::new())
        .build();

    let error = tokio::time::timeout(std::time::Duration::from_secs(1), engine.idle())
        .await
        .expect("engine must clear a panicked start task")
        .unwrap_err();

    assert!(error.to_string().contains("startup task panic"));
}

#[tokio::test]
async fn spider_start_error_submits_accepted_output_without_claiming_it() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut engine = engine::Engine::new()
        .with_scheduler(halo::harbor::Memory::new())
        .with_downloader(TestDownload)
        .with_spider(StartEmitFailSpider::new(calls.clone()))
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("start after output"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(engine.scheduler().queued_len(), 1);
    assert_eq!(engine.scheduler().done_len(), 0);
    assert_eq!(engine.scheduler().processing_len(), 0);
}

#[tokio::test]
async fn engine_start_closes_resources_when_event_push_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let spider = StartSpider::new();
    let scheduler = LifecycleScheduler::fail_push(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::new(calls.clone()))
        .with_spider(spider)
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("push"));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "scheduler.open",
            "downloader.open",
            "store.open",
            "scheduler.push",
            "downloader.close",
            "store.close",
            "scheduler.close"
        ]
    );
}

#[tokio::test]
async fn engine_reports_output_failure_after_the_sender_is_cancelled() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(PushGate::new());
    let task = Arc::new(Mutex::new(None));
    let scheduler = LifecycleScheduler::fail_push(calls).gate_push(gate.clone());
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(CancelledOutputSpider::new(task.clone()))
        .build()
        .with_idle_interval(std::time::Duration::from_secs(60));

    let runtime = tokio::spawn(async move { engine.start().await });
    gate.entered.acquire().await.unwrap().forget();
    let sender = task.lock().unwrap().take().unwrap();
    sender.abort();
    let _ = sender.await;
    gate.release.add_permits(1);

    let error = tokio::time::timeout(std::time::Duration::from_secs(1), runtime)
        .await
        .expect("engine must drain a failed output after its sender is cancelled")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("push"));
}

#[tokio::test]
async fn engine_start_closes_resources_when_downloader_open_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let spider = EmptySpider::new();
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = FailingOpenDownload {
        calls: calls.clone(),
    };

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_spider(spider)
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("open"));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        ["scheduler.open", "downloader.open", "scheduler.close"]
    );
}

#[tokio::test]
async fn engine_open_closes_prior_resources_when_store_open_fails() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(LifecycleStore::fail_open(calls.clone()))
        .with_spider(EmptySpider::new())
        .build();

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("store open"));
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "scheduler.open",
            "downloader.open",
            "store.open",
            "downloader.close",
            "scheduler.close"
        ]
    );
}

#[tokio::test]
async fn executor_completes_current_request() {
    let scheduler = halo::harbor::Memory::new();
    init_run(&scheduler).await;
    let request = bound_request("https://example.com");

    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(EmptySpider::new())
        .build();

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 1);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.processing_len(), 0);
}

#[tokio::test]
async fn engine_starts_until_scheduler_is_empty() {
    let spider = StartSpider::new();
    let scheduler = halo::harbor::Memory::new();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(spider)
        .build();

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 1);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.processing_len(), 0);
}

#[tokio::test]
async fn engine_waits_for_output_sent_after_the_request_task_finishes() {
    let pushed_requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let pushed_items = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(pushed_requests.clone(), records);
    let store = RecordingStore::new(pushed_items.clone());
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(TestDownload)
        .with_spider(LateEventSpider::new())
        .build()
        .with_concurrency(1);

    tokio::time::timeout(std::time::Duration::from_secs(2), engine.idle())
        .await
        .expect("engine must drain late output")
        .unwrap();

    assert_eq!(engine.scheduler().inner.done_len(), 2);
    assert_eq!(engine.scheduler().inner.queued_len(), 0);
    assert_eq!(engine.scheduler().inner.processing_len(), 0);

    let pushed_requests = pushed_requests.lock().unwrap();
    let (_, emitted) = pushed_requests
        .iter()
        .find(|(_, requests)| {
            requests
                .iter()
                .any(|request| request.url.ends_with("/emitted"))
        })
        .unwrap();
    assert_eq!(emitted[0].task_id, "late-event");
    assert!(emitted[0].trace_id.starts_with("trace_"));
    let trace_id = emitted[0].trace_id.clone();
    let items = pushed_items.lock().unwrap();
    assert_eq!(items[0].task_id, "late-event");
    assert_eq!(items[0].trace_id, trace_id);
    drop(items);
    let stats = engine.scheduler().inner.trace_stats(&trace_id);
    assert!(!stats.contains_key("items"));
}

#[tokio::test]
async fn engine_waits_for_detached_item_submit_before_closing_store() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(PushGate::new());
    let scheduler = LifecycleScheduler::new(calls.clone());
    let downloader = LifecycleDownload {
        calls: calls.clone(),
    };
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_store(GatedStore {
            calls: calls.clone(),
            gate: gate.clone(),
        })
        .with_spider(DetachedItemSpider::new())
        .build();

    let runtime = tokio::spawn(async move { engine.idle().await });
    tokio::time::timeout(std::time::Duration::from_secs(1), gate.entered.acquire())
        .await
        .expect("detached Item submission must reach the Store")
        .unwrap()
        .forget();

    tokio::task::yield_now().await;
    assert!(!runtime.is_finished());
    assert!(!calls.lock().unwrap().contains(&"store.close"));

    gate.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(1), runtime)
        .await
        .expect("Engine must finish after the Store submission is released")
        .unwrap()
        .unwrap();

    assert_eq!(
        calls.lock().unwrap().as_slice(),
        [
            "scheduler.open",
            "downloader.open",
            "store.open",
            "downloader.fetch",
            "store.submit",
            "store.submit.complete",
            "downloader.close",
            "store.close",
            "scheduler.close"
        ]
    );
}

#[tokio::test]
async fn stale_empty_claim_is_rechecked_after_detached_output() {
    let sync = Arc::new(ClaimSync::new());
    let scheduler = RecordingScheduler::new(
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(Mutex::new(Vec::new())),
    )
    .with_stale_claim(sync.clone());
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(StaleClaimSpider::new(sync))
        .build()
        .with_concurrency(2);

    tokio::time::timeout(std::time::Duration::from_secs(2), engine.idle())
        .await
        .expect("engine must recheck an empty claim after detached output")
        .unwrap();

    assert_eq!(engine.scheduler().inner.done_len(), 2);
    assert_eq!(engine.scheduler().inner.queued_len(), 0);
    assert_eq!(engine.scheduler().inner.processing_len(), 0);
}

#[tokio::test]
async fn rules_does_not_invoke_spider_index() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: rules-late-event
  topic: rules-late-topic
  start:
    - node: index
      url: https://example.com/source
      vals:
        account: account-001
graph:
  nodes:
    index: {}
  edges: []
"#,
    )
    .unwrap();
    let indexed = Arc::new(AtomicBool::new(false));
    let mut engine = engine::Engine::new()
        .with_rules(config)
        .with_spider(RulesIndexProbeSpider::new(indexed.clone()))
        .with_downloader(TestDownload)
        .build()
        .with_concurrency(1);

    engine.idle().await.unwrap();
    assert!(!indexed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn engine_submits_start_items_to_store() {
    let spider = StartItemSpider::new();
    let scheduler = halo::harbor::Memory::new();
    let items = Arc::new(Mutex::new(Vec::new()));
    let store = RecordingStore::new(items.clone());

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(TestDownload)
        .with_spider(spider)
        .build();

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 0);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.processing_len(), 0);
    assert_eq!(items.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn replacing_scheduler_does_not_change_store_submission() {
    let items = Arc::new(Mutex::new(Vec::new()));

    let mut memory = engine::Engine::new()
        .with_scheduler(halo::harbor::Memory::new())
        .with_store(RecordingStore::new(items.clone()))
        .with_downloader(TestDownload)
        .with_spider(StartItemSpider::new())
        .build();
    memory.idle().await.unwrap();

    let mut alternate = engine::Engine::new()
        .with_scheduler(LifecycleScheduler::new(Arc::new(Mutex::new(Vec::new()))))
        .with_store(RecordingStore::new(items.clone()))
        .with_downloader(TestDownload)
        .with_spider(StartItemSpider::new())
        .build();
    alternate.idle().await.unwrap();

    assert_eq!(items.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn builder_uses_memory_scheduler_and_jsonl_store_by_default() {
    let mut engine = engine::Engine::new()
        .with_spider(EmptySpider::new())
        .build();

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 0);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.processing_len(), 0);
    assert_eq!(engine.store().dir(), std::path::Path::new("."));
}

#[tokio::test]
async fn spider_macro_keeps_user_business_fields_and_injects_tx() {
    let spider = ArgsSpider::new(Args {
        start_url: "https://example.com/ok".to_string(),
    });
    let scheduler = halo::harbor::Memory::new();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(spider)
        .build();

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 1);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.processing_len(), 0);
}

#[tokio::test]
async fn engine_records_failed_request_and_continues_other_requests() {
    let spider = TestSpider::new();
    let scheduler = halo::harbor::Memory::new();
    init_run(&scheduler).await;
    let failed = bound_request("https://example.com/fail");
    let ok = bound_request("https://example.com/ok");

    scheduler
        .push(payload::Payload::new().requests(vec![failed, ok]))
        .await
        .unwrap();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(spider)
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 1);
    assert_eq!(scheduler.failed_len(), 1);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.processing_len(), 0);
}

#[tokio::test]
async fn engine_concurrency_controls_concurrent_requests() {
    let spider = EmptySpider::new();
    let scheduler = halo::harbor::Memory::new();
    init_run(&scheduler).await;
    let requests = vec![
        bound_request("https://example.com/1"),
        bound_request("https://example.com/2"),
    ];

    scheduler
        .push(payload::Payload::new().requests(requests))
        .await
        .unwrap();

    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let downloader = SlowDownload {
        active: active.clone(),
        max_active: max_active.clone(),
    };

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_spider(spider)
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    let scheduler = engine.scheduler();
    assert_eq!(scheduler.done_len(), 2);
    assert_eq!(max_active.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn engine_refreshes_the_lease_while_a_request_is_running() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = LifecycleScheduler::new(calls);
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com/slow")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(SlowDownload {
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
        })
        .with_spider(EmptySpider::new())
        .build()
        .with_concurrency(1);

    engine.idle().await.unwrap();

    assert!(engine.scheduler().lease_refreshes.load(Ordering::SeqCst) > 0);
    assert_eq!(engine.scheduler().inner.done_len(), 1);
}

#[tokio::test]
async fn slow_lease_refresh_does_not_pause_request_execution() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = LifecycleScheduler::new(calls).block_refresh();
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com/slow")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(SlowDownload {
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
        })
        .with_spider(EmptySpider::new())
        .build()
        .with_concurrency(1);

    tokio::time::timeout(std::time::Duration::from_millis(500), engine.idle())
        .await
        .expect("request execution must continue while lease refresh is pending")
        .unwrap();

    assert!(engine.scheduler().lease_refreshes.load(Ordering::SeqCst) > 0);
    assert_eq!(engine.scheduler().inner.done_len(), 1);
}

#[tokio::test]
async fn transient_refresh_errors_are_retried_before_the_lease_expires() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = LifecycleScheduler::new(calls).transient_refreshes(2);
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com/slow")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(SlowDownload {
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
        })
        .with_spider(EmptySpider::new())
        .build()
        .with_concurrency(1);

    engine.idle().await.unwrap();

    assert!(engine.scheduler().lease_refreshes.load(Ordering::SeqCst) >= 3);
    assert_eq!(engine.scheduler().completions.load(Ordering::SeqCst), 1);
    assert_eq!(engine.scheduler().inner.done_len(), 1);
}

#[tokio::test]
async fn lease_is_refreshed_until_completion_finishes() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler =
        LifecycleScheduler::new(calls).delay_completion(std::time::Duration::from_millis(50));
    init_run(&scheduler).await;
    scheduler
        .push(
            payload::Payload::new().requests(vec![bound_request("https://example.com/completion")]),
        )
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(EmptySpider::new())
        .build()
        .with_concurrency(1);

    engine.idle().await.unwrap();

    assert!(engine.scheduler().lease_refreshes.load(Ordering::SeqCst) > 1);
    assert_eq!(engine.scheduler().inner.done_len(), 1);
}

#[tokio::test]
async fn engine_does_not_settle_after_lease_refresh_is_rejected() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = LifecycleScheduler::new(calls).reject_refresh();
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com/slow")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(SlowDownload {
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
        })
        .with_spider(EmptySpider::new())
        .build()
        .with_concurrency(1);

    let error = engine.idle().await.unwrap_err();

    assert!(error.to_string().contains("not leased by worker"));
    assert_eq!(engine.scheduler().lease_refreshes.load(Ordering::SeqCst), 1);
    assert_eq!(engine.scheduler().completions.load(Ordering::SeqCst), 0);
    assert_eq!(engine.scheduler().inner.processing_len(), 1);
    assert_eq!(engine.scheduler().inner.failed_len(), 0);
}

#[tokio::test]
async fn tx_events_keep_current_request_context_and_inherit_trace_fields() {
    let pushed_requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let pushed_items = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(pushed_requests.clone(), records.clone());
    let store = RecordingStore::new(pushed_items.clone());
    scheduler
        .inner
        .init(
            "trace-7".to_string(),
            halo::harbor::trace::Snapshot::code("task-7"),
            Vec::new(),
        )
        .await
        .unwrap();
    let mut request = net::Request::new("https://example.com/emit")
        .unwrap()
        .with_val("page", 1)
        .with_val("obsolete", "old")
        .with_middleware(Spec::new("update_page").hook("before_parse"));
    request.id = "source-7".to_string();
    request.task_id = "task-7".to_string();
    request.trace_id = "trace-7".to_string();
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(TestDownload)
        .with_middleware("update_page", UpdatePage)
        .with_spider(EventSpider::new())
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    let pushed_requests = pushed_requests.lock().unwrap();
    let (payload, requests) = pushed_requests
        .iter()
        .find(|(_, requests)| {
            requests
                .iter()
                .any(|request| request.url.ends_with("/emitted"))
        })
        .unwrap();
    let payload = payload.clone();
    assert_eq!(
        payload,
        PayloadRecord {
            id: "source-7".to_string(),
            task_id: "task-7".to_string(),
            trace_id: "trace-7".to_string(),
            version: 1,
            worker_id: "local".to_string(),
            node: "index".to_string(),
            vals: HashMap::new(),
            state: payload::State::Done,
            has_start_time: false,
            has_end_time: false,
        }
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].task_id, "task-7");
    assert_eq!(requests[0].trace_id, "trace-7");
    assert_eq!(requests[0].vals["page"], 2);
    assert!(!requests[0].vals.contains_key("obsolete"));
    drop(pushed_requests);

    assert_eq!(pushed_items.lock().unwrap().as_slice(), [payload]);

    let records = records.lock().unwrap();
    let current = records
        .iter()
        .find(|payload| payload.id == "source-7")
        .unwrap();
    assert_eq!(current.task_id, "task-7");
    assert_eq!(current.trace_id, "trace-7");
    assert_eq!(current.version, 1);
    assert_eq!(current.worker_id, "local");
    assert_eq!(current.node, "index");
    assert_eq!(current.state, payload::State::Done);
    assert!(current.has_start_time);
    assert!(current.has_end_time);
}

#[tokio::test]
async fn rejected_requests_only_fail_current_request_and_keep_consuming() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(requests, records.clone()).reject_emitted();
    init_run(&scheduler).await;
    let failed = bound_request("https://example.com/push-fail");
    let failed_id = failed.id.clone();
    let ok = bound_request("https://example.com/ok");
    let ok_id = ok.id.clone();
    scheduler
        .push(payload::Payload::new().requests(vec![failed, ok]))
        .await
        .unwrap();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(EventSpider::new())
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    let records = records.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(
        records
            .iter()
            .find(|payload| payload.id == failed_id)
            .unwrap()
            .state,
        payload::State::Failed
    );
    assert_eq!(
        records
            .iter()
            .find(|payload| payload.id == ok_id)
            .unwrap()
            .state,
        payload::State::Done
    );
}

#[tokio::test]
async fn rejected_items_only_fail_current_request_and_keep_consuming() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let records = Arc::new(Mutex::new(Vec::new()));
    let pushed_items = Arc::new(Mutex::new(Vec::new()));
    let scheduler = RecordingScheduler::new(requests, records.clone());
    let store = RecordingStore::new(pushed_items.clone()).reject();
    let calls = Arc::new(Mutex::new(Vec::new()));
    init_run(&scheduler).await;
    let mut failed = bound_request("https://example.com/item-fail");
    failed.middlewares = vec![lifecycle_spec("error_parse")];
    let failed_id = failed.id.clone();
    let ok = bound_request("https://example.com/ok");
    let ok_id = ok.id.clone();
    scheduler
        .push(payload::Payload::new().requests(vec![failed, ok]))
        .await
        .unwrap();

    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_store(store)
        .with_downloader(TestDownload)
        .with_spider(EventSpider::new())
        .with_middleware(
            "lifecycle",
            LifecycleMiddleware {
                calls: calls.clone(),
            },
        )
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    assert_eq!(pushed_items.lock().unwrap().len(), 1);
    assert_eq!(calls.lock().unwrap().as_slice(), ["error_item"]);
    let records = records.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(
        records
            .iter()
            .find(|payload| payload.id == failed_id)
            .unwrap()
            .state,
        payload::State::Failed
    );
    assert_eq!(
        records
            .iter()
            .find(|payload| payload.id == ok_id)
            .unwrap()
            .state,
        payload::State::Done
    );
}

#[tokio::test]
async fn independent_items_run_concurrently() {
    let scheduler = halo::harbor::Memory::new();
    init_run(&scheduler).await;
    let requests = vec![
        bound_request("https://example.com/item-fail"),
        bound_request("https://example.com/item-fail"),
    ];
    scheduler
        .push(payload::Payload::new().requests(requests))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(EventSpider::new())
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().done_len(), 2);
}

#[tokio::test]
async fn engine_retries_transient_success_error_without_reexecution() {
    let scheduler = FlakyScheduler {
        inner: halo::harbor::Memory::new(),
        fail_next: AtomicBool::new(true),
        fail_after_commit: AtomicBool::new(false),
        transient_after_commit: false,
        failure_response_lost: AtomicBool::new(false),
        failure_attempts: Arc::new(Mutex::new(Vec::new())),
        claim_calls: AtomicUsize::new(0),
        delay_second_claim: false,
    };
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![
            bound_request("https://example.com/one"),
            bound_request("https://example.com/two"),
        ]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(SlowDownload {
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
        })
        .with_spider(EmptySpider::new())
        .build()
        .with_idle_interval(std::time::Duration::from_millis(1))
        .with_concurrency(2);

    let completion = tokio::time::timeout(std::time::Duration::from_secs(1), engine.idle())
        .await
        .expect("engine must not wait forever after success fails");

    completion.unwrap();
    assert_eq!(engine.scheduler().inner.done_len(), 2);
    assert_eq!(engine.scheduler().inner.processing_len(), 0);
}

#[tokio::test]
async fn engine_retries_the_same_success_payload_after_a_lost_response() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let scheduler = FlakyScheduler {
        inner: halo::harbor::Memory::new(),
        fail_next: AtomicBool::new(false),
        fail_after_commit: AtomicBool::new(true),
        transient_after_commit: true,
        failure_response_lost: AtomicBool::new(false),
        failure_attempts: Arc::new(Mutex::new(Vec::new())),
        claim_calls: AtomicUsize::new(0),
        delay_second_claim: false,
    };
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![bound_request("https://example.com/one")]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(LifecycleDownload {
            calls: calls.clone(),
        })
        .with_spider(EmptySpider::new())
        .build();

    engine.idle().await.unwrap();

    assert_eq!(engine.scheduler().inner.done_len(), 1);
    assert_eq!(engine.scheduler().inner.processing_len(), 0);
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| **call == "downloader.fetch")
            .count(),
        1
    );
}

#[tokio::test]
async fn engine_retries_the_same_failure_payload_after_a_lost_response() {
    let downloads = Arc::new(Mutex::new(Vec::new()));
    let failure_attempts = Arc::new(Mutex::new(Vec::new()));
    let scheduler = FlakyScheduler {
        inner: halo::harbor::Memory::new(),
        fail_next: AtomicBool::new(false),
        fail_after_commit: AtomicBool::new(false),
        transient_after_commit: false,
        failure_response_lost: AtomicBool::new(true),
        failure_attempts: failure_attempts.clone(),
        claim_calls: AtomicUsize::new(0),
        delay_second_claim: false,
    };
    init_run(&scheduler).await;
    // Exercise settlement retries independently of the download retry budget.
    let request = bound_request("https://example.com/retry")
        .with_retry(0, [])
        .with_requeue_limit(2);
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(RetryDownload {
            attempts: downloads.clone(),
        })
        .with_spider(EmptySpider::new())
        .build();

    engine.idle().await.unwrap();

    assert_eq!(downloads.lock().unwrap().as_slice(), [(1, 0), (2, 1)]);
    let failure_attempts = failure_attempts.lock().unwrap();
    assert_eq!(failure_attempts.len(), 2);
    assert_eq!(failure_attempts[0], failure_attempts[1]);
    drop(failure_attempts);

    assert_eq!(engine.scheduler().inner.done_len(), 1);
    assert_eq!(engine.scheduler().inner.failed_len(), 0);
    assert_eq!(engine.scheduler().inner.queued_len(), 0);
    assert_eq!(engine.scheduler().inner.processing_len(), 0);
    let stats = engine.scheduler().inner.trace_stats(FIXTURE_TRACE);
    assert_eq!(stats["index"].total, 1);
    assert_eq!(stats["index"].done, 1);
    assert_eq!(stats["index"].download, 0);
}

#[tokio::test]
async fn claim_returning_after_a_request_error_still_executes_its_request() {
    let scheduler = FlakyScheduler {
        inner: halo::harbor::Memory::new().with_limit(1).unwrap(),
        fail_next: AtomicBool::new(false),
        fail_after_commit: AtomicBool::new(true),
        transient_after_commit: false,
        failure_response_lost: AtomicBool::new(false),
        failure_attempts: Arc::new(Mutex::new(Vec::new())),
        claim_calls: AtomicUsize::new(0),
        delay_second_claim: true,
    };
    init_run(&scheduler).await;
    scheduler
        .push(payload::Payload::new().requests(vec![
            bound_request("https://example.com/one"),
            bound_request("https://example.com/two"),
            bound_request("https://example.com/three"),
        ]))
        .await
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(TestDownload)
        .with_spider(EmptySpider::new())
        .build()
        .with_concurrency(2);

    let error = tokio::time::timeout(std::time::Duration::from_secs(1), engine.idle())
        .await
        .expect("engine must drain the late claim")
        .unwrap_err();

    assert!(error.to_string().contains("after commit"));
    assert_eq!(engine.scheduler().inner.done_len(), 2);
    assert_eq!(engine.scheduler().inner.processing_len(), 0);
    assert_eq!(engine.scheduler().inner.queued_len(), 1);
}
