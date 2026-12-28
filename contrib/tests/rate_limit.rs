use std::collections::HashMap;
use std::time::{Duration, Instant};

use base64::Engine as _;
use halo_harbor_contrib::middleware::rate_limit::Redis;
use harbor::middleware::{Middleware as _, Next, Spec};
use harbor::net::Request;

#[allow(dead_code)]
#[path = "redis/server.rs"]
mod server;

#[tokio::test]
async fn workers_share_one_group_schedule_across_tasks() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let group = server::namespace("rate-limit-shared");
    let first = Redis::new(server.url()).unwrap();
    let second = Redis::new(server.url()).unwrap();
    let spec = spec(&group, 10.0);
    let mut one = Request::new("https://example.com/one").unwrap();
    one.task_id = "task-one".to_string();
    let mut two = Request::new("https://example.com/two").unwrap();
    two.task_id = "task-two".to_string();
    let started = Instant::now();

    let (one, two) = tokio::join!(
        first.before_download(one, &spec),
        second.before_download(two, &spec)
    );

    assert!(matches!(one.unwrap(), Next::Continue(_)));
    assert!(matches!(two.unwrap(), Next::Continue(_)));
    assert!(started.elapsed() >= Duration::from_millis(80));
    remove(&server, &group).await;
}

#[tokio::test]
async fn different_groups_reserve_independent_schedules() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let first_group = server::namespace("rate-limit-first-group");
    let second_group = server::namespace("rate-limit-second-group");
    let limiter = Redis::new(server.url()).unwrap();
    let first_spec = spec(&first_group, 0.5);
    let second_spec = spec(&second_group, 0.5);
    let first = limiter.before_download(
        Request::new("https://example.com/one").unwrap(),
        &first_spec,
    );
    let second = limiter.before_download(
        Request::new("https://example.com/two").unwrap(),
        &second_spec,
    );

    let (first, second) = tokio::time::timeout(Duration::from_millis(500), async {
        tokio::join!(first, second)
    })
    .await
    .expect("independent groups must not wait behind each other");

    assert!(matches!(first.unwrap(), Next::Continue(_)));
    assert!(matches!(second.unwrap(), Next::Continue(_)));
    remove(&server, &first_group).await;
    remove(&server, &second_group).await;
}

#[tokio::test]
async fn active_qps_conflict_does_not_change_the_schedule() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let group = server::namespace("rate-limit-conflict");
    let limiter = Redis::new(server.url()).unwrap();
    let request = || Request::new("https://example.com/data").unwrap();

    limiter
        .before_download(request(), &spec(&group, 2.0))
        .await
        .unwrap();
    let before = state(&server, &group).await;
    let result = tokio::time::timeout(
        Duration::from_millis(100),
        limiter.before_download(request(), &spec(&group, 4.0)),
    )
    .await
    .expect("a conflicting qps must fail without waiting");

    assert!(matches!(
        result,
        Err(harbor::middleware::Error::InvalidConfig { name, message })
            if name == "rate_limit" && message.contains("different qps")
    ));
    assert_eq!(state(&server, &group).await, before);

    tokio::time::sleep(Duration::from_millis(550)).await;
    limiter
        .before_download(request(), &spec(&group, 4.0))
        .await
        .unwrap();
    assert_eq!(state(&server, &group).await["interval"], "250000");
    remove(&server, &group).await;
}

#[tokio::test]
async fn group_state_uses_a_bounded_idle_expiration() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let group = server::namespace("rate-limit-expiration");
    let limiter = Redis::new(server.url()).unwrap();

    limiter
        .before_download(
            Request::new("https://example.com/data").unwrap(),
            &spec(&group, 10.0),
        )
        .await
        .unwrap();

    let mut connection = server.connection().await;
    let ttl = redis::cmd("PTTL")
        .arg(key(&group))
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert!((59_000..=61_000).contains(&ttl), "unexpected TTL: {ttl}");
    remove(&server, &group).await;
}

#[tokio::test]
async fn corrupt_group_state_is_rejected_without_mutation() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let group = server::namespace("rate-limit-corrupt");
    let mut connection = server.connection().await;
    redis::cmd("HSET")
        .arg(key(&group))
        .arg("interval")
        .arg("9007199254740992")
        .arg("next")
        .arg("0")
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    let before = state(&server, &group).await;
    let limiter = Redis::new(server.url()).unwrap();

    let error = limiter
        .before_download(
            Request::new("https://example.com/data").unwrap(),
            &spec(&group, 1.0),
        )
        .await
        .unwrap_err();

    assert!(error.to_string().contains("state is invalid"));
    assert_eq!(state(&server, &group).await, before);
    remove(&server, &group).await;
}

#[test]
fn invalid_redis_url_fails_during_construction() {
    let error = match Redis::new("not a redis URL") {
        Ok(_) => panic!("an invalid Redis URL must fail construction"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("Redis RateLimit operation failed")
    );
}

struct Page {
    tx: harbor::Tx,
    url: String,
    limit: Spec,
}

impl harbor::Spider for Page {
    type Item = harbor::item::Map;

    fn name(&self) -> &str {
        "adaptive"
    }

    fn tx(&self) -> &harbor::Tx {
        &self.tx
    }

    async fn start(&self) -> Result<(), harbor::Error> {
        let request = Request::new(&self.url)
            .unwrap()
            .with_middleware(self.limit.clone())
            .with_retry(4, [0]);
        self.tx.request(vec![request]).await
    }
}

async fn worker(server: &server::Handle, url: String, limit: Spec) {
    let mut engine = harbor::engine::Engine::new()
        .with_spider(move |tx| Page { tx, url, limit })
        .with_middleware("rate_limit", Redis::new(server.url()).unwrap())
        .build();
    engine.idle().await.unwrap();
    assert_eq!(engine.scheduler().done_len(), 1);
}

async fn receive(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    use tokio::io::AsyncReadExt;
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut buffer = [0; 4096];
    let mut len = 0;
    while !buffer[..len].windows(4).any(|bytes| bytes == b"\r\n\r\n") {
        let n = stream.read(&mut buffer[len..]).await.unwrap();
        assert_ne!(n, 0);
        len += n;
    }
    stream
}

#[tokio::test]
async fn adaptive_workers_share_rounds_pauses_and_recovery() {
    use tokio::io::AsyncWriteExt;
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let group = server::namespace("adaptive");
    let limit = Spec::new("rate_limit")
        .hook("before_download")
        .args(serde_json::json!({"group":group,"qps":100,"adaptive":true,"min_qps":30}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/page", listener.local_addr().unwrap());
    let scenario = async {
        // Hold both connections until both Workers have been admitted in the same round.
        let serve = async {
            let mut paused = None;
            for (round, rate, status) in [
                ("0", "100", "429 Too Many Requests"),
                ("1", "50", "429 Too Many Requests"),
                ("2", "30", "429 Too Many Requests"),
                ("3", "30", "503 Busy\r\nRetry-After: 1"),
                ("3", "30", "200 OK"),
            ] {
                let mut first = receive(&listener).await;
                if let Some(start) = paused {
                    assert!(Instant::now().duration_since(start) >= Duration::from_secs(1));
                }
                let mut second = receive(&listener).await;
                let current = state(&server, &group).await;
                assert_eq!(current["round"], round);
                assert_eq!(current["qps"], rate);
                if status.starts_with("503") {
                    paused = Some(Instant::now());
                }
                let response =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                first.write_all(response.as_bytes()).await.unwrap();
                second.write_all(response.as_bytes()).await.unwrap();
            }
            paused.unwrap()
        };
        let (_, _, pause) = tokio::join!(
            worker(&server, url.clone(), limit.clone()),
            worker(&server, url.clone(), limit.clone()),
            serve
        );
        let reduced = state(&server, &group).await;
        assert_eq!(reduced["successes"], "2");
        assert!(
            Redis::new(server.url())
                .unwrap()
                .before_download(Request::new(&url).unwrap(), &spec(&group, 100.0))
                .await
                .is_err()
        );

        // A pause is not part of the ten-second success window. No timer-only increase.
        tokio::time::sleep_until((pause + Duration::from_millis(11_200)).into()).await;
        assert_eq!(state(&server, &group).await["qps"], "30");
        tokio::join!(worker(&server, url, limit), async {
            let mut stream = receive(&listener).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        });
        let recovered = state(&server, &group).await;
        assert_eq!(recovered["qps"], "40");
        assert_eq!(recovered["successes"], "0");
    };
    tokio::time::timeout(Duration::from_secs(30), scenario)
        .await
        .unwrap();
    remove(&server, &group).await;
}

fn spec(group: &str, qps: f64) -> Spec {
    Spec::new("rate_limit")
        .hook("before_download")
        .args(serde_json::json!({"group": group, "qps": qps}))
}

fn key(group: &str) -> String {
    let group = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(group.as_bytes());
    format!("rate_limit:{group}")
}

async fn state(server: &server::Handle, group: &str) -> HashMap<String, String> {
    let mut connection = server.connection().await;
    redis::cmd("HGETALL")
        .arg(key(group))
        .query_async(&mut connection)
        .await
        .unwrap()
}

async fn remove(server: &server::Handle, group: &str) {
    let mut connection = server.connection().await;
    redis::cmd("DEL")
        .arg(key(group))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
}
