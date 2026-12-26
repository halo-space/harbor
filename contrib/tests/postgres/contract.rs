use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use halo_harbor_contrib::scheduler::postgres::Postgres;
use harbor::Scheduler as _;
use harbor::scheduler::Lease;

use super::{conformance, fixture, server};

#[tokio::test]
async fn scheduler_uses_read_committed_even_when_connections_start_serializable() {
    use sqlx::Connection;

    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("isolation").await;
    let mut url = url::Url::parse(database.url()).unwrap();
    url.query_pairs_mut()
        .append_pair("options", "-c default_transaction_isolation=serializable");
    let mut independent = sqlx::PgConnection::connect(url.as_str()).await.unwrap();
    // Check the isolation inside the scheduler's own worker registration transaction.
    sqlx::query::<sqlx::Postgres>(
        "ALTER TABLE workers ADD CHECK (current_setting('transaction_isolation') = 'read committed')",
    )
    .execute(database.pool())
    .await
    .unwrap();
    let scheduler = fixture::scheduler(url.as_str(), "isolation");
    fixture::open(&scheduler).await;
    let level: String = sqlx::query_scalar("SHOW transaction_isolation")
        .fetch_one(&mut independent)
        .await
        .unwrap();
    assert_eq!(level, "serializable");
    independent.close().await.unwrap();
    scheduler.close().await.unwrap();
    database.remove().await;
}

#[tokio::test]
async fn direct_claim_respects_worker_limit() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("direct-claim-limit").await;
    let scheduler = fixture::scheduler(database.url(), "worker-limit")
        .with_limit(1)
        .unwrap();
    fixture::open(&scheduler).await;
    fixture::init(&scheduler).await;
    let requests = (0..4)
        .map(|index| fixture::request(&format!("direct-limit-{index}")))
        .collect();
    scheduler
        .push(harbor::payload::Payload::new().requests(requests))
        .await
        .unwrap();

    assert_eq!(scheduler.next_requests(4).await.unwrap().len(), 1);
    scheduler.close().await.unwrap();
    database.remove().await;
}

const DATABASES: usize = 17;
const TIMING: conformance::Timing = conformance::Timing::new(
    Duration::from_secs(2),
    Duration::from_millis(250),
    Duration::from_millis(300),
    Duration::from_millis(300),
    Duration::from_millis(200),
);

#[tokio::test]
async fn counts_filtered_starts() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("filtered-starts").await;
    let scheduler = super::fixture::scheduler(database.url(), "filtered-starts");
    conformance::filtered_starts(&scheduler).await;
    let rows: Vec<(String, i64, i64, i64)> = sqlx::query_as(
        r#"SELECT trace_id, total, done, "filter" FROM trace_stats WHERE name = 'index' ORDER BY trace_id"#,
    ).fetch_all(database.pool()).await.unwrap();
    assert_eq!(
        rows,
        [("blocked".into(), 2, 0, 2), ("mixed".into(), 2, 1, 1)]
    );
    database.remove().await;
}

#[tokio::test]
async fn all_operations_conform() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let mut databases = Vec::with_capacity(DATABASES);
    for index in 0..DATABASES {
        databases.push(server.database(&format!("contract-{index}")).await);
    }
    let urls = Arc::new(Mutex::new(
        databases
            .iter()
            .map(|database| database.url().to_string())
            .collect::<VecDeque<_>>(),
    ));
    let lease = Lease::new(TIMING.lease().0, TIMING.lease().1).unwrap();
    conformance::run(
        {
            let urls = urls.clone();
            move || isolated(&urls, lease)
        },
        false,
        TIMING,
    )
    .await;
    conformance::lease(isolated(&urls, lease), TIMING).await;

    for database in databases {
        database.remove().await;
    }
    assert!(urls.lock().unwrap().is_empty());
}

fn isolated(urls: &Arc<Mutex<VecDeque<String>>>, lease: Lease) -> Postgres {
    let url = urls
        .lock()
        .unwrap()
        .pop_front()
        .expect("PostgreSQL conformance fixture exhausted its isolated databases");
    Postgres::new(url)
        .unwrap()
        .with_worker_id("worker-a")
        .unwrap()
        .with_worker_host("crawler-test-host")
        .unwrap()
        .with_worker_version("test")
        .unwrap()
        .with_modes([harbor::net::Mode::Http, harbor::net::Mode::Browser])
        .unwrap()
        .with_lease(lease)
        .unwrap()
}

#[tokio::test]
async fn claims_and_settles_a_request() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("basic").await;
    let scheduler = fixture::scheduler(database.url(), "worker-basic");
    fixture::open(&scheduler).await;
    fixture::init(&scheduler).await;

    scheduler
        .push(harbor::payload::Payload::new().requests(vec![fixture::request("basic")]))
        .await
        .unwrap();
    let request = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    scheduler.ack(&fixture::processing(&request)).await.unwrap();
    scheduler
        .success(&fixture::success(&request))
        .await
        .unwrap();
    assert!(!scheduler.has_pending_requests().await.unwrap());

    scheduler.close().await.unwrap();
    database.remove().await;
}
