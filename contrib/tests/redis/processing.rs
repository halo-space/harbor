use std::time::Duration;

use harbor::{Scheduler, net, payload};

use super::{key, request, server, settlement, worker};

#[tokio::test]
async fn settlement_uses_the_current_lease_worker_instead_of_payload_worker() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-observed-worker");
    let scheduler = server.redis(&namespace);
    let worker_b = server.redis_as(&namespace, worker::B);
    server::open(&scheduler).await;
    server::open(&worker_b).await;
    super::run::init(&scheduler).await;

    let mut original = request::new(
        "processing-observed-worker",
        "https://example.com/processing-observed-worker",
    );
    original.requeue_limit = 2;
    scheduler
        .push(payload::Payload::new().requests(vec![original]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();

    let mut active = settlement::processing(&claimed);
    active.worker_id = "reported-worker".to_string();
    scheduler.ack(&active).await.unwrap();
    let mut failed = payload::Payload::for_request(&claimed, "reported-worker").failed("boom");
    failed.start_time = Some(1);
    failed.end_time = Some(2);
    scheduler.failure(&failed).await.unwrap();

    let mut connection = server.connection().await;
    let completed_by = redis::cmd("HGET")
        .arg(key::completion(&namespace, &claimed.id, claimed.version))
        .arg("worker_id")
        .query_async::<String>(&mut connection)
        .await
        .unwrap();
    assert_eq!(completed_by, worker::A);

    let retried = worker_b.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(retried.failed_workers, [worker::A]);
    settlement::succeed(&worker_b, &retried).await;

    scheduler.close().await.unwrap();
    worker_b.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn push_rejects_a_wrong_type_index_before_writing() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-push-type");
    let scheduler = server.redis(&namespace);
    server::open(&scheduler).await;
    super::run::init(&scheduler).await;

    let browser = key::processing(&namespace, "browser");
    let mut connection = server.connection().await;
    redis::cmd("SET")
        .arg(&browser)
        .arg("wrong-type")
        .query_async::<String>(&mut connection)
        .await
        .unwrap();

    assert!(
        scheduler
            .push(payload::Payload::new().requests(vec![request::new(
                "push-type",
                "https://example.com/push-type",
            )]))
            .await
            .is_err()
    );
    let exists = redis::cmd("EXISTS")
        .arg(key::request(&namespace, "push-type"))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    assert_eq!(exists, 0);

    scheduler.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn indices_are_mode_scoped_and_removed_on_settlement() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-modes");
    let scheduler = server.redis(&namespace);
    let browser_worker = server
        .redis_as(&namespace, worker::B)
        .with_modes([net::Mode::Browser])
        .unwrap();
    server::open(&scheduler).await;
    server::open(&browser_worker).await;
    super::run::init(&scheduler).await;

    let http = request::new("processing-http", "https://example.com/http");
    let mut browser = request::new("processing-browser", "https://example.com/browser");
    browser.mode = net::Mode::Browser;
    browser.requeue_limit = 1;
    scheduler
        .push(payload::Payload::new().requests(vec![http, browser]))
        .await
        .unwrap();

    let http = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let browser = browser_worker
        .next_requests(1)
        .await
        .unwrap()
        .pop()
        .unwrap();

    let http_index = key::processing(&namespace, "http");
    let browser_index = key::processing(&namespace, "browser");
    let mut connection = server.connection().await;
    assert!(
        score(&mut connection, &http_index, &http.id)
            .await
            .is_some()
    );
    assert!(
        score(&mut connection, &browser_index, &browser.id)
            .await
            .is_some()
    );
    assert!(
        score(&mut connection, &browser_index, &http.id)
            .await
            .is_none()
    );
    assert!(
        score(&mut connection, &http_index, &browser.id)
            .await
            .is_none()
    );
    assert!(scheduler.has_pending_requests().await.unwrap());
    assert!(browser_worker.has_pending_requests().await.unwrap());

    settlement::succeed(&scheduler, &http).await;
    assert!(
        score(&mut connection, &http_index, &http.id)
            .await
            .is_none()
    );
    assert!(!scheduler.has_pending_requests().await.unwrap());
    assert!(browser_worker.has_pending_requests().await.unwrap());

    browser_worker
        .ack(&settlement::processing(&browser))
        .await
        .unwrap();
    let mut failure =
        payload::Payload::for_request(&browser, browser.leased_by.clone()).failed("failed");
    failure.start_time = Some(1);
    failure.end_time = Some(2);
    browser_worker.failure(&failure).await.unwrap();
    assert!(
        score(&mut connection, &browser_index, &browser.id)
            .await
            .is_none()
    );
    assert!(!browser_worker.has_pending_requests().await.unwrap());

    scheduler.close().await.unwrap();
    browser_worker.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn refresh_restores_the_index_and_updates_its_lease_score() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-refresh");
    let scheduler = server.redis(&namespace);
    let worker_b = server.redis_as(&namespace, worker::B);
    server::open(&scheduler).await;
    server::open(&worker_b).await;
    super::run::init(&scheduler).await;

    scheduler
        .push(payload::Payload::new().requests(vec![request::new(
            "refresh-index",
            "https://example.com/refresh-index",
        )]))
        .await
        .unwrap();
    let request = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let active = settlement::processing(&request);
    scheduler.ack(&active).await.unwrap();

    let index = key::processing(&namespace, "http");
    let other_index = key::processing(&namespace, "browser");
    let key = key::request(&namespace, &request.id);
    let mut connection = server.connection().await;
    let initial = score(&mut connection, &index, &request.id).await.unwrap();
    let stored = redis::cmd("HGET")
        .arg(&key)
        .arg("lease_time")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert_eq!(initial, stored);

    redis::cmd("ZREM")
        .arg(&index)
        .arg(key::segment(&request.id))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    redis::cmd("ZADD")
        .arg(&other_index)
        .arg(initial)
        .arg(key::segment(&request.id))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    assert!(!worker_b.has_pending_requests().await.unwrap());
    tokio::time::sleep(Duration::from_millis(2)).await;
    scheduler.refresh_lease(&active).await.unwrap();

    let refreshed = score(&mut connection, &index, &request.id).await.unwrap();
    let stored = redis::cmd("HGET")
        .arg(&key)
        .arg("lease_time")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert_eq!(refreshed, stored);
    assert!(refreshed > initial);
    assert!(
        score(&mut connection, &other_index, &request.id)
            .await
            .is_none()
    );
    assert!(worker_b.has_pending_requests().await.unwrap());

    redis::cmd("ZADD")
        .arg(&other_index)
        .arg(refreshed)
        .arg(key::segment(&request.id))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    scheduler
        .success(&settlement::success(&request))
        .await
        .unwrap();
    assert!(score(&mut connection, &index, &request.id).await.is_none());
    assert!(
        score(&mut connection, &other_index, &request.id)
            .await
            .is_none()
    );
    scheduler.close().await.unwrap();
    worker_b.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn refresh_rejects_a_malformed_lease_time_without_mutation() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-invalid-lease-time");
    let scheduler = server.redis(&namespace);
    server::open(&scheduler).await;
    super::run::init(&scheduler).await;

    scheduler
        .push(payload::Payload::new().requests(vec![request::new(
            "invalid-lease-time",
            "https://example.com/invalid-lease-time",
        )]))
        .await
        .unwrap();
    let request = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let active = settlement::processing(&request);
    scheduler.ack(&active).await.unwrap();

    let request_key = key::request(&namespace, &request.id);
    let index = key::processing(&namespace, "http");
    let mut connection = server.connection().await;
    let initial_score = score(&mut connection, &index, &request.id).await;
    redis::cmd("HSET")
        .arg(&request_key)
        .arg("lease_time")
        .arg("invalid")
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();

    let error = scheduler.refresh_lease(&active).await.unwrap_err();
    assert!(error.to_string().contains("CORRUPT_REQUEST_LEASE"));
    let stored: String = redis::cmd("HGET")
        .arg(&request_key)
        .arg("lease_time")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(stored, "invalid");
    assert_eq!(
        score(&mut connection, &index, &request.id).await,
        initial_score
    );

    scheduler.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn offline_worker_recovery_requeues_the_request() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-expiry");
    let scheduler = server.redis(&namespace);
    let worker_b = server.redis_as(&namespace, worker::B);
    server::open(&scheduler).await;
    server::open(&worker_b).await;
    super::run::init(&scheduler).await;

    let mut original = request::new(
        "expired-processing",
        "https://example.com/expired-processing",
    );
    original.requeue_limit = 1;
    scheduler
        .push(payload::Payload::new().requests(vec![original]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    scheduler
        .ack(&settlement::processing(&claimed))
        .await
        .unwrap();

    scheduler.close().await.unwrap();
    assert_eq!(worker_b.recover_worker(worker::A).await.unwrap(), 1);
    let recovered = worker_b.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(recovered.id, claimed.id);
    assert_eq!(recovered.version, claimed.version + 1);
    assert_eq!(recovered.requeue_count, 0);
    assert_eq!(recovered.failed_workers, [worker::A]);
    let mut connection = server.connection().await;
    let stored = redis::cmd("HGET")
        .arg(key::request(&namespace, &recovered.id))
        .arg("lease_time")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        score(
            &mut connection,
            &key::processing(&namespace, "http"),
            &recovered.id,
        )
        .await,
        Some(stored)
    );

    settlement::succeed(&worker_b, &recovered).await;
    worker_b.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn claim_removes_orphans_and_repairs_a_request_in_the_wrong_mode_index() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-repair");
    let scheduler = server.redis(&namespace);
    let worker_b = server.redis_as(&namespace, worker::B);
    let browser_worker = server
        .redis_as(&namespace, "worker-browser")
        .with_modes([net::Mode::Browser])
        .unwrap();
    server::open(&scheduler).await;
    server::open(&worker_b).await;
    server::open(&browser_worker).await;
    super::run::init(&scheduler).await;

    let http_index = key::processing(&namespace, "http");
    let browser_index = key::processing(&namespace, "browser");
    let mut connection = server.connection().await;
    redis::cmd("ZADD")
        .arg(&http_index)
        .arg(4_000_000_000_000_i64)
        .arg(key::segment("missing-request"))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    assert!(scheduler.has_pending_requests().await.unwrap());
    assert!(scheduler.next_requests(1).await.unwrap().is_empty());
    assert!(
        score(&mut connection, &http_index, "missing-request")
            .await
            .is_none()
    );
    assert!(!browser_worker.has_pending_requests().await.unwrap());

    scheduler
        .push(payload::Payload::new().requests(vec![request::new(
            "wrong-mode-index",
            "https://example.com/wrong-mode-index",
        )]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let lease_time = redis::cmd("HGET")
        .arg(key::request(&namespace, &claimed.id))
        .arg("lease_time")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    redis::cmd("ZADD")
        .arg(&http_index)
        .arg(lease_time + 2)
        .arg(key::segment(&claimed.id))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    redis::cmd("ZADD")
        .arg(&browser_index)
        .arg(lease_time + 1)
        .arg(key::segment(&claimed.id))
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();

    assert!(worker_b.next_requests(1).await.unwrap().is_empty());
    assert_eq!(
        score(&mut connection, &http_index, &claimed.id).await,
        Some(lease_time)
    );
    assert!(
        score(&mut connection, &browser_index, &claimed.id)
            .await
            .is_none()
    );
    assert!(worker_b.has_pending_requests().await.unwrap());
    assert!(!browser_worker.has_pending_requests().await.unwrap());

    settlement::succeed(&scheduler, &claimed).await;
    scheduler.close().await.unwrap();
    worker_b.close().await.unwrap();
    browser_worker.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn offline_worker_recovery_requeues_all_modes() {
    const PER_MODE: usize = 129;

    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-recovery-limit");
    let scheduler = server
        .redis(&namespace)
        .with_limit(PER_MODE * 2)
        .unwrap()
        .with_modes([net::Mode::Http, net::Mode::Browser])
        .unwrap();
    let worker_b = server
        .redis_as(&namespace, worker::B)
        .with_modes([net::Mode::Http, net::Mode::Browser])
        .unwrap();
    server::open(&scheduler).await;
    server::open(&worker_b).await;
    super::run::init(&scheduler).await;

    let mut requests = Vec::with_capacity(PER_MODE * 2);
    for index in 0..PER_MODE {
        requests.push(request::new(
            &format!("recovery-http-{index}"),
            "https://example.com/recovery/http",
        ));
        let mut browser = request::new(
            &format!("recovery-browser-{index}"),
            "https://example.com/recovery/browser",
        );
        browser.mode = net::Mode::Browser;
        requests.push(browser);
    }
    scheduler
        .push(payload::Payload::new().requests(requests))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(PER_MODE * 2).await.unwrap();
    assert_eq!(claimed.len(), PER_MODE * 2);

    scheduler.close().await.unwrap();
    assert_eq!(
        worker_b.recover_worker(worker::A).await.unwrap(),
        PER_MODE * 2
    );

    let recovered = worker_b.next_requests(1).await.unwrap();
    assert_eq!(recovered.len(), 1);
    let mut connection = server.connection().await;
    let mut counts = Vec::new();
    for mode in ["http", "browser"] {
        counts.push(
            redis::cmd("ZCARD")
                .arg(key::processing(&namespace, mode))
                .query_async::<usize>(&mut connection)
                .await
                .unwrap(),
        );
    }
    counts.sort_unstable();
    assert_eq!(counts, [0, 1]);

    worker_b.close().await.unwrap();
    server.clear(&namespace).await;
}

#[tokio::test]
async fn opposite_mode_type_errors_do_not_partially_refresh_or_settle() {
    let Some(server) = server::Handle::connect().await else {
        return;
    };
    let namespace = server::namespace("processing-opposite-type");
    let scheduler = server.redis(&namespace);
    server::open(&scheduler).await;
    super::run::init(&scheduler).await;

    scheduler
        .push(payload::Payload::new().requests(vec![request::new(
            "opposite-type",
            "https://example.com/opposite-type",
        )]))
        .await
        .unwrap();
    let request = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let active = settlement::processing(&request);
    scheduler.ack(&active).await.unwrap();

    let key = key::request(&namespace, &request.id);
    let http = key::processing(&namespace, "http");
    let browser = key::processing(&namespace, "browser");
    let mut connection = server.connection().await;
    let lease_time = redis::cmd("HGET")
        .arg(&key)
        .arg("lease_time")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    let lease_score = score(&mut connection, &http, &request.id).await;
    redis::cmd("SET")
        .arg(&browser)
        .arg("wrong-type")
        .query_async::<String>(&mut connection)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(2)).await;
    assert!(scheduler.refresh_lease(&active).await.is_err());
    assert_eq!(
        redis::cmd("HGET")
            .arg(&key)
            .arg("lease_time")
            .query_async::<i64>(&mut connection)
            .await
            .unwrap(),
        lease_time
    );
    assert_eq!(
        score(&mut connection, &http, &request.id).await,
        lease_score
    );

    assert!(
        scheduler
            .success(&settlement::success(&request))
            .await
            .is_err()
    );
    assert_eq!(
        redis::cmd("HGET")
            .arg(&key)
            .arg("state")
            .query_async::<String>(&mut connection)
            .await
            .unwrap(),
        "1"
    );
    assert_eq!(
        score(&mut connection, &http, &request.id).await,
        lease_score
    );

    redis::cmd("DEL")
        .arg(&browser)
        .query_async::<usize>(&mut connection)
        .await
        .unwrap();
    scheduler
        .success(&settlement::success(&request))
        .await
        .unwrap();

    scheduler.close().await.unwrap();
    server.clear(&namespace).await;
}

async fn score(
    connection: &mut redis::aio::MultiplexedConnection,
    key: &str,
    request_id: &str,
) -> Option<i64> {
    redis::cmd("ZSCORE")
        .arg(key)
        .arg(key::segment(request_id))
        .query_async::<Option<f64>>(connection)
        .await
        .unwrap()
        .map(|score| score as i64)
}
