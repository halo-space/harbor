use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use halo_harbor_contrib::scheduler::mysql::MySql;
use harbor::scheduler::Lease;

use super::{conformance, server};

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
        r#"SELECT trace_id, total, done, `filter` FROM trace_stats WHERE name = 'index' ORDER BY trace_id"#,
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

    let result = tokio::spawn({
        let urls = urls.clone();
        async move {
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
        }
    })
    .await;

    for database in databases {
        database.remove().await;
    }
    result.unwrap();
    assert!(urls.lock().unwrap().is_empty());
}

fn isolated(urls: &Arc<Mutex<VecDeque<String>>>, lease: Lease) -> MySql {
    let url = urls
        .lock()
        .unwrap()
        .pop_front()
        .expect("MySQL conformance fixture exhausted its isolated databases");
    MySql::new(url)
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
