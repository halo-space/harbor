use harbor::{Scheduler, payload};

use super::{
    fixture::{close, open_run},
    payload::request,
    settlement::succeed,
};

pub(super) async fn request_requeue_limit_is_enforced<S>(scheduler: S)
where
    S: Scheduler + harbor::scheduler::Init,
{
    open_run(&scheduler).await;

    let mut accepted = request("retry-limit", "https://example.com/retry-limit");
    accepted.requeue_limit = harbor::net::request::MAX_REQUEUES;
    scheduler
        .push(payload::Payload::new().requests(vec![accepted]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(claimed.requeue_limit, harbor::net::request::MAX_REQUEUES);
    succeed(&scheduler, &claimed).await;

    let mut rejected = request("retry-overflow", "https://example.com/retry-overflow");
    rejected.requeue_limit = harbor::net::request::MAX_REQUEUES + 1;
    assert!(
        scheduler
            .push(payload::Payload::new().requests(vec![rejected]))
            .await
            .is_err()
    );
    assert!(!scheduler.has_pending_requests().await.unwrap());

    close(&scheduler).await;
}
