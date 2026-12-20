use std::time::Duration;

use harbor::Scheduler as _;

use super::{fixture, server};

#[tokio::test]
async fn unsupported_mode_releases_for_corrected_worker() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("mode").await;
    super::restart::unsupported_mode(|id| fixture::scheduler(database.url(), id)).await;
    database.remove().await;
}

#[tokio::test]
async fn lone_failed_worker_stays_excluded_after_restart() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("requeue").await;
    super::restart::failed_worker_stays_excluded(|id| fixture::scheduler(database.url(), id)).await;
    database.remove().await;
}

#[tokio::test]
async fn restart_requires_recovery() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("restart").await;
    let worker = |id| fixture::scheduler(database.url(), id);
    super::restart::check(
        worker("worker-a").with_limit(2).unwrap(),
        worker("worker-a")
            .with_limit(5)
            .unwrap()
            .with_modes([harbor::net::Mode::Http])
            .unwrap(),
        worker("worker-b"),
    )
    .await;
    database.remove().await;
}

#[tokio::test]
async fn expired_heartbeat_does_not_transfer_processing_requests() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("expired-restart").await;
    let first = fixture::scheduler_with_heartbeat(
        database.url(),
        "worker-a",
        Duration::from_secs(60),
        Duration::from_secs(120),
    );
    let replacement = fixture::scheduler(database.url(), "worker-a");
    let other = fixture::scheduler(database.url(), "worker-b");
    fixture::open(&first).await;
    fixture::open(&other).await;
    fixture::init(&first).await;
    first
        .push(harbor::payload::Payload::new().requests(vec![fixture::request("first")]))
        .await
        .unwrap();
    assert_eq!(first.next_requests(1).await.unwrap().len(), 1);
    sqlx::query("UPDATE workers SET last_heartbeat = 0 WHERE worker_id = 'worker-a'")
        .execute(database.pool())
        .await
        .unwrap();
    let error = replacement.open(16).await.unwrap_err();
    assert!(error.to_string().contains("recover"), "{error}");
    assert!(other.recover_worker("worker-a").await.is_err());

    sqlx::query("UPDATE workers SET offline_time = 1 WHERE worker_id = 'worker-a'")
        .execute(database.pool())
        .await
        .unwrap();
    assert_eq!(other.recover_worker("worker-a").await.unwrap(), 1);
    fixture::open(&replacement).await;
    assert!(first.next_requests(1).await.unwrap().is_empty());
    assert_eq!(replacement.next_requests(1).await.unwrap().len(), 1);
    first.close().await.unwrap();
    replacement.close().await.unwrap();
    other.close().await.unwrap();
    database.remove().await;
}
