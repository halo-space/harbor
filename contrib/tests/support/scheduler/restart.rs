use harbor::scheduler::Init;
use harbor::{Scheduler, net, trace};

use super::conformance::payload;

pub(super) async fn unsupported_mode<S: Scheduler + Init + 'static>(worker: impl Fn(&str) -> S) {
    struct Books(harbor::Tx);
    impl harbor::Spider for Books {
        type Item = harbor::item::Map;

        fn name(&self) -> &str {
            "books"
        }
        fn tx(&self) -> &harbor::Tx {
            &self.0
        }
    }

    let producer = worker("producer");
    producer.open(1).await.unwrap();
    let request = payload::owned_request(
        "browser",
        "https://example.com/browser",
        "books",
        "trace-mode",
    )
    .with_mode(net::Mode::Browser)
    .with_retry(3, [60_000])
    .with_requeue_limit(0);
    producer
        .init(
            request.trace_id.clone(),
            trace::Snapshot::code(&request.task_id),
            vec![request],
        )
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut engine = harbor::engine::Engine::new()
        .with_spider(Books)
        .with_scheduler(worker("worker-a"))
        .with_downloader(harbor::downloader::http::Http::new())
        .build();
    let result = tokio::time::timeout(std::time::Duration::from_secs(8), engine.start())
        .await
        .expect("a mode mismatch must stop the Worker without retrying");
    assert!(
        matches!(
            result,
            Err(harbor::Error::Download(
                harbor::downloader::Error::UnsupportedMode(_)
            ))
        ),
        "{result:?}"
    );

    // A corrected Worker with the same ID must still be eligible, even with no requeue budget.
    let corrected = worker("worker-a");
    corrected.open(1).await.unwrap();
    let claimed = corrected.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(claimed.id, "browser");
    assert_eq!(claimed.requeue_count, 0);
    assert!(claimed.failed_workers.is_empty());
    corrected.ack(&payload::processing(&claimed)).await.unwrap();
    corrected
        .success(&payload::success(&claimed))
        .await
        .unwrap();
    assert!(!corrected.has_pending_requests().await.unwrap());
    corrected.close().await.unwrap();
}

pub(super) async fn failed_worker_stays_excluded<S: Scheduler + Init>(worker: impl Fn(&str) -> S) {
    let first = worker("worker-a");
    first.open(1).await.unwrap();
    let mut request =
        payload::request("requeue", "https://example.com/requeue").with_requeue_limit(1);
    request.parent_span_id = Some(u64::MAX);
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
    assert_eq!(next.parent_span_id, Some(u64::MAX));
    assert_eq!(next.failed_workers, ["worker-a"]);
    other.ack(&payload::processing(&next)).await.unwrap();
    other.success(&payload::success(&next)).await.unwrap();
    replacement.close().await.unwrap();
    other.close().await.unwrap();
}

pub(super) async fn check<S: Scheduler + Init>(first: S, replacement: S, other: S) {
    assert_eq!(first.limit(), 2);
    assert_eq!(replacement.limit(), 5);
    first.open(2).await.unwrap();
    assert_eq!(first.limit(), 2);
    other.open(2).await.unwrap();
    let mut request =
        payload::request("restart", "https://example.com/restart").with_mode(net::Mode::Browser);
    request.parent_span_id = Some(u64::MAX);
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
    assert_eq!(recovered.parent_span_id, Some(u64::MAX));
    assert!(recovered.version > claimed.version);

    // Processing by a different worker does not block reuse of the old ID.
    replacement.open(2).await.unwrap();
    assert_eq!(replacement.limit(), 2);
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
    assert_eq!(replacement.limit(), 2);
    replacement.close().await.unwrap();
    other.close().await.unwrap();
}
