use harbor::scheduler::Init;
use harbor::{Scheduler, net, trace};

use super::conformance::payload;

pub(super) async fn failed_worker_stays_excluded<S: Scheduler + Init>(worker: impl Fn(&str) -> S) {
    let first = worker("worker-a");
    first.open(1).await.unwrap();
    let request = payload::request("requeue", "https://example.com/requeue").with_requeue_limit(1);
    first
        .init(
            request.trace_id.clone(),
            trace::Snapshot::code(&request.task_id),
            vec![request],
        )
        .await
        .unwrap();
    let claimed = first.next_requests(1).await.unwrap().pop().unwrap();
    first.ack(&payload::processing(&claimed)).await.unwrap();
    first
        .failure(&payload::failure(&claimed, "failed"))
        .await
        .unwrap();
    assert!(first.next_requests(1).await.unwrap().is_empty());
    assert!(!first.has_pending_requests().await.unwrap());
    first.close().await.unwrap();

    // The exclusion belongs to the Worker ID, not this process or its registration.
    let replacement = worker("worker-a");
    replacement.open(1).await.unwrap();
    assert!(replacement.next_requests(1).await.unwrap().is_empty());
    assert!(!replacement.has_pending_requests().await.unwrap());

    let other = worker("worker-b");
    other.open(1).await.unwrap();
    assert!(other.has_pending_requests().await.unwrap());
    let next = other.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(next.id, claimed.id);
    assert_eq!(next.leased_by, "worker-b");
    assert_eq!(next.requeue_count, 1);
    assert_eq!(next.failed_workers, ["worker-a"]);
    other.ack(&payload::processing(&next)).await.unwrap();
    other.success(&payload::success(&next)).await.unwrap();
    replacement.close().await.unwrap();
    other.close().await.unwrap();
}

pub(super) async fn check<S: Scheduler + Init>(first: S, replacement: S, other: S) {
    first.open(2).await.unwrap();
    assert_eq!(first.claim_limit(16), 2);
    other.open(2).await.unwrap();
    let request =
        payload::request("restart", "https://example.com/restart").with_mode(net::Mode::Browser);
    first
        .init(
            request.trace_id.clone(),
            trace::Snapshot::code(&request.task_id),
            vec![request],
        )
        .await
        .unwrap();
    let claimed = first.next_requests(1).await.unwrap().pop().unwrap();
    first.ack(&payload::processing(&claimed)).await.unwrap();
    first.close().await.unwrap();

    // A replacement with different capabilities still has to wait for the old Browser request.
    let rejected = replacement.open(2).await;
    if rejected.is_ok() {
        replacement.close().await.unwrap();
    }
    let error = rejected.unwrap_err();
    assert!(error.to_string().contains("recover"), "{error}");
    assert!(other.next_requests(1).await.unwrap().is_empty());
    assert_eq!(other.recover_worker(&claimed.leased_by).await.unwrap(), 1);
    let recovered = other.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(recovered.id, claimed.id);
    assert!(recovered.version > claimed.version);

    // Processing by a different worker does not block reuse of the old ID.
    replacement.open(2).await.unwrap();
    assert_eq!(replacement.claim_limit(16), 2);
    assert!(
        replacement
            .success(&payload::success(&claimed))
            .await
            .is_err()
    );
    other.ack(&payload::processing(&recovered)).await.unwrap();
    other.success(&payload::success(&recovered)).await.unwrap();
    replacement.close().await.unwrap();
    // A subsequent registration must observe the same persisted limit, not the local 5.
    replacement.open(2).await.unwrap();
    assert_eq!(replacement.claim_limit(16), 2);
    replacement.close().await.unwrap();
    other.close().await.unwrap();
}
