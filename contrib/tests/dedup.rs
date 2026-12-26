use std::time::Duration;

use base64::Engine as _;
use halo_harbor_contrib::middleware::dedup::{Options, Redis as Dedup};
use harbor::middleware::{Middleware as _, Next, Spec};
use harbor::net::Request;

const DEFAULT_URL: &str = "redis://127.0.0.1:6379";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

struct Articles(harbor::Tx, String);

struct CheckTitle;

#[async_trait::async_trait]
impl harbor::middleware::Middleware for CheckTitle {
    async fn before_item(
        &self,
        item: Box<dyn harbor::Item>,
        _: &Spec,
    ) -> Result<Next<Box<dyn harbor::Item>>, harbor::middleware::Error> {
        let article = item.downcast_ref::<harbor::item::Map>().unwrap();
        if article.fields()["title"] == "" {
            return Ok(Next::Skip);
        }
        Ok(Next::Continue(item))
    }
}

impl harbor::Spider for Articles {
    type Item = harbor::item::Map;

    fn name(&self) -> &str {
        &self.1
    }

    fn tx(&self) -> &harbor::Tx {
        &self.0
    }

    async fn start(&self) -> Result<(), harbor::Error> {
        use harbor::Item;
        use serde_json::json;

        let article = |title: &str, code: &str| {
            let mut item = harbor::item::Map::new(harbor::item::Values::from([
                ("code".into(), json!(code)),
                ("title".into(), json!(title)),
            ]));
            item.middlewares_mut().extend([
                Spec::new("dedup")
                    .key("by_code")
                    .hook("before_item")
                    .args(json!({"key": ["$item.code"]})),
                Spec::new("dedup")
                    .key("by_title")
                    .hook("before_item")
                    .args(json!({"key": ["$item.title"]})),
                Spec::new("check_title").hook("before_item").order(200),
            ]);
            item
        };
        self.tx().item(vec![article("", "X")]).await?;
        self.tx()
            .item(vec![
                article("A", "X"),
                article("B", "A"),
                article("duplicate", "X"),
            ])
            .await?;
        self.tx()
            .item(vec![
                article("A", "Y"),
                article("C", "A"),
                article("X", "B"),
            ])
            .await
    }
}

#[tokio::test]
async fn item_dedup_only_records_successful_submissions_per_rule() {
    let Some(url) = redis_url().await else {
        return;
    };
    let task = unique("articles");
    let store = halo_harbor_contrib::store::redis::Redis::new(&url)
        .unwrap()
        .with_namespace(&task)
        .unwrap();
    let queue = store.topic_key("articles");
    let key = bucket(&task, "items");
    let mut engine = harbor::engine::Engine::new()
        .with_spider(move |tx| Articles(tx, task))
        .with_topic("articles")
        .with_store(store)
        .with_middleware("check_title", CheckTitle)
        .with_middleware(
            "dedup",
            Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap(),
        )
        .build();
    engine.idle().await.unwrap();
    let rows: Vec<String> = redis::cmd("LRANGE")
        .arg(&queue)
        .arg(0)
        .arg(-1)
        .query_async(&mut connection(&url).await)
        .await
        .unwrap();
    clear(&url, &[&key, &queue]).await;
    assert_eq!(rows.len(), 3);
    for (row, (title, code)) in rows.iter().zip([("A", "X"), ("B", "A"), ("X", "B")]) {
        let record: serde_json::Value = serde_json::from_str(row).unwrap();
        assert_eq!(record["data"]["title"], title);
        assert_eq!(record["data"]["code"], code);
    }
}

#[tokio::test]
async fn concurrent_checks_do_not_record_a_fingerprint_before_push() {
    let Some(url) = redis_url().await else {
        return;
    };
    let task = unique("concurrent");
    let node = "detail";
    let key = bucket(&task, node);
    clear(&url, &[&key]).await;
    let first = Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap();
    let second = Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap();
    let spec = spec();
    let mut left = request(&task, node);
    left.trace_id = "trace-a".to_string();
    let mut right = request(&task, node);
    right.trace_id = "trace-b".to_string();

    let (left, right) = tokio::join!(
        first.before_scheduler(left, &spec),
        second.before_scheduler(right, &spec)
    );
    let continued = [left.unwrap(), right.unwrap()]
        .into_iter()
        .filter(|result| matches!(result, Next::Continue(_)))
        .count();

    assert_eq!(continued, 2);
    assert!(
        !redis::cmd("EXISTS")
            .arg(&key)
            .query_async::<bool>(&mut connection(&url).await)
            .await
            .unwrap()
    );
    clear(&url, &[&key]).await;
}

struct Page {
    tx: harbor::Tx,
    task: String,
    url: String,
}

impl harbor::Spider for Page {
    type Item = harbor::item::Map;

    fn name(&self) -> &str {
        &self.task
    }

    fn tx(&self) -> &harbor::Tx {
        &self.tx
    }

    async fn start(&self) -> Result<(), harbor::Error> {
        let request = Request::new(&self.url)
            .unwrap()
            .with_middleware(spec().key("first"));
        let mut invalid = request.clone();
        invalid.version = 1;
        // Both attempts must reach the Scheduler: an earlier rejection is not a duplicate.
        for _ in 0..2 {
            assert!(self.tx.request(vec![invalid.clone()]).await.is_err());
        }
        self.tx.request(vec![request]).await
    }

    async fn index(&self, response: harbor::Response) -> Result<(), harbor::Error> {
        use harbor::Item;
        let article = || {
            let mut item = harbor::item::Map::new(harbor::item::Values::from([(
                "url".into(),
                serde_json::json!(response.url),
            )]));
            item.middlewares_mut().push(
                Spec::new("dedup")
                    .hook("before_item")
                    .args(serde_json::json!({"key": ["$item.url"]})),
            );
            item
        };
        self.tx.item(vec![article(), article()]).await?;
        self.tx.item(vec![article()]).await
    }
}

#[tokio::test]
async fn isolates_task_node_and_object_but_shares_membership_across_traces() {
    let Some(url) = redis_url().await else {
        return;
    };
    let first_task = unique("task-a");
    let second_task = unique("task-b");
    let store = halo_harbor_contrib::store::redis::Redis::new(&url).unwrap();
    let queue = store.topic_key(&first_task);
    let keys = [
        queue.clone(),
        bucket(&first_task, "index"),
        bucket(&second_task, "index"),
        bucket(&first_task, "page"),
    ];
    let dedup = Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap();
    let first = spec().key("first");
    let second = spec().key("second");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let page = format!("http://{}/article", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 4096];
        let mut len = 0;
        while !buffer[..len].windows(4).any(|value| value == b"\r\n\r\n") {
            let n = stream.read(&mut buffer[len..]).await.unwrap();
            assert_ne!(n, 0);
            len += n;
        }
        assert!(buffer[..len].starts_with(b"GET /article "));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    });
    let mut engine = harbor::engine::Engine::new()
        .with_spider({
            let task = first_task.clone();
            let url = page.clone();
            move |tx| Page { tx, task, url }
        })
        .with_store(store)
        .with_middleware(
            "dedup",
            Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap(),
        )
        .build();
    tokio::time::timeout(Duration::from_secs(10), async {
        engine.idle().await.unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();

    let rows: Vec<String> = redis::cmd("LRANGE")
        .arg(&queue)
        .arg(0)
        .arg(-1)
        .query_async(&mut connection(&url).await)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&rows[0]).unwrap()["data"]["url"],
        page
    );

    let mut same_bucket = request(&first_task, "index");
    same_bucket.url = format!("{page}#section");
    same_bucket.trace_id = "trace-b".to_string();
    assert!(matches!(
        dedup
            .before_scheduler(same_bucket.clone(), &first)
            .await
            .unwrap(),
        Next::Skip
    ));
    // The stored HTTP URL has no fragment. A browser can render a different page at #section.
    let browser = same_bucket.clone().with_mode(harbor::net::Mode::Browser);
    assert!(matches!(
        dedup.before_scheduler(browser, &first).await.unwrap(),
        Next::Continue(_)
    ));
    assert!(matches!(
        dedup.before_scheduler(same_bucket, &second).await.unwrap(),
        Next::Continue(_)
    ));

    for mut value in [request(&second_task, "index"), request(&first_task, "page")] {
        value.url = page.clone();
        assert!(matches!(
            dedup.before_scheduler(value, &first).await.unwrap(),
            Next::Continue(_)
        ));
    }

    clear(&url, &keys.iter().map(String::as_str).collect::<Vec<_>>()).await;
}

#[tokio::test]
async fn rejects_a_non_bloom_bucket_without_changing_it() {
    let Some(url) = redis_url().await else {
        return;
    };
    let task = unique("wrong-type");
    let key = bucket(&task, "detail");
    let mut connection = connection(&url).await;
    redis::cmd("SET")
        .arg(&key)
        .arg("owned-by-another-capability")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    let dedup = Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap();

    let error = dedup
        .before_scheduler(request(&task, "detail"), &spec())
        .await
        .unwrap_err();

    assert!(error.to_string().contains("Redis Dedup operation failed"));
    assert_eq!(
        redis::cmd("GET")
            .arg(&key)
            .query_async::<String>(&mut connection)
            .await
            .unwrap(),
        "owned-by-another-capability"
    );
    clear(&url, &[&key]).await;
}

#[tokio::test]
async fn disabled_and_unfiltered_requests_do_not_create_a_bucket() {
    let Some(url) = redis_url().await else {
        return;
    };
    let task = unique("bypass");
    let key = bucket(&task, "detail");
    clear(&url, &[&key]).await;
    let dedup = Dedup::new(&url, Options::new(10_000, 0.001).unwrap()).unwrap();
    let disabled = Spec::new("dedup").args(serde_json::json!({
        "key": ["$request.url"],
        "ttl": 0
    }));
    assert!(matches!(
        dedup
            .before_scheduler(request(&task, "detail"), &disabled)
            .await
            .unwrap(),
        Next::Continue(_)
    ));

    let mut unfiltered = request(&task, "detail");
    unfiltered.dont_filter = true;
    assert!(matches!(
        dedup.before_scheduler(unfiltered, &spec()).await.unwrap(),
        Next::Continue(_)
    ));

    assert!(
        !redis::cmd("EXISTS")
            .arg(&key)
            .query_async::<bool>(&mut connection(&url).await)
            .await
            .unwrap()
    );
}

fn spec() -> Spec {
    Spec::new("dedup").args(serde_json::json!({
        "key": ["$request.url"],
        "ttl": -1
    }))
}

fn request(task: &str, node: &str) -> Request {
    let mut request = Request::new("https://example.com/article")
        .unwrap()
        .with_node(node);
    request.task_id = task.to_string();
    request
}

fn unique(label: &str) -> String {
    format!("crawler-test-dedup-{label}-{}", uuid::Uuid::now_v7())
}

fn bucket(task: &str, node: &str) -> String {
    let encoder = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    format!("dedup:{}:{}", encoder.encode(task), encoder.encode(node))
}

async fn redis_url() -> Option<String> {
    let (url, required) = match std::env::var("CRAWLER_REDIS_URL") {
        Ok(url) => (url, true),
        Err(std::env::VarError::NotPresent) => (DEFAULT_URL.to_string(), false),
        Err(error) => panic!("invalid CRAWLER_REDIS_URL: {error}"),
    };
    let client = redis::Client::open(url.as_str())
        .unwrap_or_else(|error| panic!("invalid CRAWLER_REDIS_URL {url:?}: {error}"));
    let result = tokio::time::timeout(CONNECT_TIMEOUT, async {
        let mut connection = client.get_multiplexed_async_connection().await?;
        redis::cmd("BF.EXISTS")
            .arg(unique("probe"))
            .arg("probe")
            .query_async::<bool>(&mut connection)
            .await
    })
    .await;
    match result {
        Ok(Ok(_)) => Some(url),
        Ok(Err(error)) if required => {
            panic!("configured Redis Bloom at {url} is unavailable: {error}")
        }
        Ok(Err(error)) => {
            eprintln!("skipping Redis Dedup test: Redis Bloom at {url} is unavailable: {error}");
            None
        }
        Err(_) if required => panic!("configured Redis Bloom at {url} did not answer in time"),
        Err(_) => {
            eprintln!("skipping Redis Dedup test: Redis Bloom at {url} did not answer in time");
            None
        }
    }
}

async fn connection(url: &str) -> redis::aio::MultiplexedConnection {
    redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

async fn clear(url: &str, keys: &[&str]) {
    if keys.is_empty() {
        return;
    }
    redis::cmd("DEL")
        .arg(keys)
        .query_async::<usize>(&mut connection(url).await)
        .await
        .unwrap();
}
