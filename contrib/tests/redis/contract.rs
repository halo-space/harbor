use std::sync::{Arc, Mutex};
use std::time::Duration;

use halo_harbor_contrib::scheduler::redis::Redis;
use harbor::scheduler::Lease;

use super::{conformance, server::Handle};

const TIMING: conformance::Timing = conformance::Timing::new(
    Duration::from_secs(2),
    Duration::from_millis(250),
    Duration::from_millis(300),
    Duration::from_millis(300),
    Duration::from_millis(200),
);

#[tokio::test]
async fn counts_filtered_starts() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let namespace = super::server::namespace("filtered-starts");
    conformance::filtered_starts(&server.redis(&namespace)).await;
    let mut connection = server.connection().await;
    for (id, expected) in [("blocked", (2, 0, 2)), ("mixed", (2, 1, 1))] {
        let stats: (i64, i64, i64) = redis::cmd("HMGET")
            .arg(super::key::stats(&namespace, id))
            .arg("index.total")
            .arg("index.done")
            .arg("index.filter")
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(stats, expected);
    }
    server.clear(&namespace).await;
}

#[tokio::test]
async fn unsupported_mode_releases_for_corrected_worker() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let namespace = super::server::namespace("unsupported-mode");
    super::restart::unsupported_mode(|id| {
        server
            .redis_as(&namespace, id)
            .with_modes([harbor::net::Mode::Http, harbor::net::Mode::Browser])
            .unwrap()
    })
    .await;
    server.clear(&namespace).await;
}

#[tokio::test]
async fn lone_failed_worker_stays_excluded_after_restart() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let namespace = super::server::namespace("requeue");
    super::restart::failed_worker_stays_excluded(|id| server.redis_as(&namespace, id)).await;
    server.clear(&namespace).await;
}

#[tokio::test]
async fn restart_requires_recovery() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let namespace = super::server::namespace("restart");
    let browser = |id| {
        server
            .redis_as(&namespace, id)
            .with_modes([harbor::net::Mode::Browser])
            .unwrap()
    };
    super::restart::check(
        browser("worker-a").with_limit(2).unwrap(),
        server.redis(&namespace).with_limit(5).unwrap(),
        browser("worker-b"),
    )
    .await;
    server.clear(&namespace).await;
}

#[tokio::test]
async fn all_operations_conform() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let url = server.url().to_string();
    let namespaces = Arc::new(Mutex::new(Vec::new()));
    let lease = Lease::new(TIMING.lease().0, TIMING.lease().1).unwrap();

    let result = tokio::spawn({
        let url = url.clone();
        let namespaces = namespaces.clone();
        async move {
            conformance::run(
                {
                    let url = url.clone();
                    let namespaces = namespaces.clone();
                    move || isolated(&url, &namespaces, lease)
                },
                false,
                TIMING,
            )
            .await;
            conformance::lease(isolated(&url, &namespaces, lease), TIMING).await;
        }
    })
    .await;

    let namespaces = std::mem::take(&mut *namespaces.lock().unwrap());
    for namespace in namespaces {
        server.clear(&namespace).await;
    }
    result.unwrap();
}

fn isolated(url: &str, namespaces: &Arc<Mutex<Vec<String>>>, lease: Lease) -> Redis {
    let namespace = format!("crawler-test-redis-{}", uuid::Uuid::now_v7().simple());
    namespaces.lock().unwrap().push(namespace.clone());
    Redis::new(url)
        .unwrap()
        .with_namespace(namespace)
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
