use harbor::scheduler::Init as _;
use harbor::{Scheduler as _, payload::Payload, trace};

use super::{fixture, server};

#[tokio::test]
async fn namespace_scopes_initial_requests_push_and_settlement() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("namespaces").await;
    let worker = |id| fixture::scheduler(database.url(), id);
    for name in [" ", "a\nb", &"x".repeat(129)] {
        assert!(worker("invalid").with_namespace(name).is_err());
    }
    let first = worker("one").with_namespace("rules").unwrap();
    let second = worker("two");
    assert_eq!(first.namespace(), "rules");
    assert_eq!(second.namespace(), "crawler");
    fixture::open(&first).await;
    fixture::open(&second).await;
    first
        .init(
            fixture::TRACE_ID.to_string(),
            trace::Snapshot::code(fixture::TASK_ID),
            vec![fixture::request("initial")],
        )
        .await
        .unwrap();
    assert!(!second.has_pending_requests().await.unwrap());
    assert!(second.next_requests(1).await.unwrap().is_empty());
    let initial = first.next_requests(1).await.unwrap().remove(0);
    assert!(!second.has_pending_requests().await.unwrap());
    let processing = fixture::processing(&initial);
    assert!(matches!(
        second.ack(&processing).await,
        Err(harbor::scheduler::Error::RequestNotFound(_))
    ));
    first.release(&processing).await.unwrap();
    assert!(second.next_requests(1).await.unwrap().is_empty());
    let initial = first.next_requests(1).await.unwrap().remove(0);
    first.ack(&fixture::processing(&initial)).await.unwrap();
    let done = fixture::success(&initial);
    first.success(&done).await.unwrap();

    let push = || Payload::new().requests(vec![fixture::request("child")]);
    second.push(push()).await.unwrap();
    second.push(push()).await.unwrap();
    assert!(matches!(
        first.push(push()).await,
        Err(harbor::scheduler::Error::IdentityMismatch {
            field: "namespace",
            ..
        })
    ));
    assert!(!first.has_pending_requests().await.unwrap());
    assert!(first.next_requests(1).await.unwrap().is_empty());
    let child = second.next_requests(1).await.unwrap().remove(0);
    assert_eq!(child.id, "child");
    second.ack(&fixture::processing(&child)).await.unwrap();
    second.success(&fixture::success(&child)).await.unwrap();

    first.close().await.unwrap();
    let moved = worker("one");
    fixture::open(&moved).await;
    assert!(matches!(
        moved.success(&done).await,
        Err(harbor::scheduler::Error::RequestNotFound(_))
    ));
    moved.close().await.unwrap();
    second.close().await.unwrap();
    database.remove().await;
}

#[tokio::test]
async fn failed_completions_exclude_workers_in_attempt_order() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("completion-order").await;
    let worker = |id| {
        fixture::scheduler(database.url(), id)
            .with_namespace("feed")
            .unwrap()
    };
    let first = worker("z");
    let second = worker("a");
    let third = worker("b");
    let other = fixture::scheduler(database.url(), "outside");
    for scheduler in [&first, &second, &third, &other] {
        fixture::open(scheduler).await;
    }
    fixture::init(&first).await;
    let request = fixture::request("retry").with_requeue_limit(2);
    first
        .push(Payload::new().requests(vec![request]))
        .await
        .unwrap();
    for scheduler in [&first, &second] {
        let request = scheduler.next_requests(1).await.unwrap().remove(0);
        scheduler.ack(&fixture::processing(&request)).await.unwrap();
        let failure = fixture::failure(&request, "parse failed");
        scheduler.failure(&failure).await.unwrap();
        scheduler.failure(&failure).await.unwrap();
        assert!(!scheduler.has_pending_requests().await.unwrap());
        assert!(scheduler.next_requests(1).await.unwrap().is_empty());
        assert!(other.next_requests(1).await.unwrap().is_empty());
    }
    assert!(first.next_requests(1).await.unwrap().is_empty());
    let request = third.next_requests(1).await.unwrap().remove(0);
    assert_eq!(request.failed_workers, ["z", "a"]);
    assert_eq!(request.requeue_count, 2);
    third.ack(&fixture::processing(&request)).await.unwrap();
    third.success(&fixture::success(&request)).await.unwrap();
    for scheduler in [&first, &second, &third, &other] {
        scheduler.close().await.unwrap();
    }
    database.remove().await;
}

#[tokio::test]
async fn restore_failure_requeues_in_the_original_namespace() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("restore-namespace").await;
    let worker = |id| {
        fixture::scheduler(database.url(), id)
            .with_namespace("feed")
            .unwrap()
    };
    let first = worker("owner");
    let peer = worker("peer");
    let other = fixture::scheduler(database.url(), "outside");
    for scheduler in [&first, &peer, &other] {
        fixture::open(scheduler).await;
    }
    fixture::init(&first).await;
    let request = fixture::request("missing-trace").with_requeue_limit(1);
    first
        .push(Payload::new().requests(vec![request]))
        .await
        .unwrap();
    // Each test has its own database with just this Trace.
    sqlx::query("DELETE FROM traces")
        .execute(database.pool())
        .await
        .unwrap();
    assert!(first.next_requests(1).await.unwrap().is_empty());
    fixture::init(&first).await;
    assert!(!first.has_pending_requests().await.unwrap());
    assert!(first.next_requests(1).await.unwrap().is_empty());
    assert!(other.next_requests(1).await.unwrap().is_empty());
    let request = peer.next_requests(1).await.unwrap().remove(0);
    assert_eq!(request.id, "missing-trace");
    assert_eq!(request.failed_workers, ["owner"]);
    assert_eq!(request.requeue_count, 1);
    peer.ack(&fixture::processing(&request)).await.unwrap();
    peer.success(&fixture::success(&request)).await.unwrap();
    for scheduler in [&first, &peer, &other] {
        scheduler.close().await.unwrap();
    }
    database.remove().await;
}

#[tokio::test]
async fn recovery_preserves_namespace_and_only_excludes_acknowledged_workers() {
    let Some(server) = server::Server::connect().await else {
        return;
    };
    let database = server.database("recover-namespace").await;
    let worker = |id| {
        fixture::scheduler(database.url(), id)
            .with_namespace("feed")
            .unwrap()
    };
    let first = worker("owner");
    let peer = worker("peer");
    let other = fixture::scheduler(database.url(), "outside");
    for scheduler in [&first, &peer, &other] {
        fixture::open(scheduler).await;
    }
    fixture::init(&first).await;
    first
        .push(Payload::new().requests(vec![fixture::request("acked"), fixture::request("unacked")]))
        .await
        .unwrap();
    let claimed = first.next_requests(2).await.unwrap();
    assert_eq!(claimed.len(), 2);
    first.ack(&fixture::processing(&claimed[0])).await.unwrap();
    first.close().await.unwrap();
    assert_eq!(other.recover_worker("owner").await.unwrap(), 0);
    assert!(
        fixture::scheduler(database.url(), "owner")
            .open(16)
            .await
            .is_err()
    );
    assert_eq!(peer.recover_worker("owner").await.unwrap(), 2);
    assert_eq!(peer.recover_worker("owner").await.unwrap(), 0);
    assert!(!other.has_pending_requests().await.unwrap());
    fixture::open(&first).await;
    let reissued = first.next_requests(2).await.unwrap();
    assert_eq!(reissued.len(), 1);
    assert_eq!(reissued[0].id, claimed[1].id);
    assert!(reissued[0].failed_workers.is_empty());
    let retried = peer.next_requests(2).await.unwrap();
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].id, claimed[0].id);
    assert_eq!(retried[0].failed_workers, ["owner"]);
    for (scheduler, request) in [(&first, &reissued[0]), (&peer, &retried[0])] {
        scheduler.ack(&fixture::processing(request)).await.unwrap();
        scheduler.success(&fixture::success(request)).await.unwrap();
    }
    for scheduler in [&first, &peer, &other] {
        scheduler.close().await.unwrap();
    }
    database.remove().await;
}
