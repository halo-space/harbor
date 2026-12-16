use super::*;

#[tokio::test]
async fn ack_is_idempotent_for_the_same_execution() {
    let scheduler = memory();
    let request = request("https://example.com");
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap();
    let lease_time = crate::utils::time::now_millis().saturating_sub(1);
    scheduler
        .state()
        .processing
        .get_mut(&claimed[0].id)
        .unwrap()
        .lease_time = lease_time;
    let mut first = payload::Payload::for_request(&claimed[0], WORKER);
    first.state = net::State::Processing;
    scheduler.ack(&first).await.unwrap();

    let mut duplicate = payload::Payload::for_request(&claimed[0], WORKER);
    duplicate.state = net::State::Processing;
    scheduler.ack(&duplicate).await.unwrap();
    assert_eq!(scheduler.processing_len(), 1);
    assert_eq!(
        scheduler.state().processing[&claimed[0].id].lease_time,
        lease_time
    );
}

#[tokio::test]
async fn refresh_lease_updates_an_acknowledged_lease() {
    let scheduler = memory();
    let request = request("https://example.com");
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let mut lease = payload::Payload::for_request(&claimed, WORKER);
    lease.state = net::State::Processing;
    scheduler.ack(&lease).await.unwrap();
    let before = crate::utils::time::now_millis().saturating_sub(1);
    scheduler
        .state()
        .processing
        .get_mut(&claimed.id)
        .unwrap()
        .lease_time = before;

    scheduler.refresh_lease(&lease).await.unwrap();

    assert!(scheduler.state().processing[&claimed.id].lease_time >= before);
    assert_eq!(scheduler.processing_len(), 1);
}

#[tokio::test]
async fn lease_expiry_does_not_reclaim_an_online_request() {
    let policy = scheduler::Lease::new(
        std::time::Duration::from_millis(40),
        std::time::Duration::from_millis(10),
    )
    .unwrap();
    let scheduler = memory_with_lease(policy);
    let mut request = request("https://example.com");
    request.requeue_limit = 2;
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let mut lease = payload::Payload::for_request(&claimed, WORKER);
    lease.state = net::State::Processing;
    scheduler.ack(&lease).await.unwrap();

    for _ in 0..3 {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        scheduler.refresh_lease(&lease).await.unwrap();
        assert!(scheduler.next_requests(1).await.unwrap().is_empty());
    }

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(scheduler.next_requests(1).await.unwrap().is_empty());
    assert_eq!(scheduler.processing_len(), 1);
}
