use super::*;

fn processing(request: &net::Request) -> payload::Payload {
    let mut payload = payload::Payload::for_request(request, WORKER);
    payload.state = net::State::Processing;
    payload
}

#[tokio::test]
async fn failure_rejects_stats_overflow_without_partial_settlement() {
    let scheduler = memory();
    let mut request = request("https://example.com");
    request.requeue_limit = 0;
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let mut ack = payload::Payload::for_request(&claimed, WORKER);
    ack.state = net::State::Processing;
    scheduler.ack(&ack).await.unwrap();
    scheduler.state().trace_stats.insert(
        TRACE.to_string(),
        HashMap::from([(
            "overflow".to_string(),
            stats::Counter {
                total: i64::MAX,
                ..stats::Counter::default()
            },
        )]),
    );
    let mut failure = payload::Payload::for_request(&claimed, WORKER).failed("boom");
    failure.start_time = Some(1);
    failure.end_time = Some(2);
    for name in ["new", "overflow"] {
        failure.stats.insert(
            name.to_string(),
            serde_json::to_value(stats::Counter {
                total: 1,
                ..stats::Counter::default()
            })
            .unwrap(),
        );
    }

    let error = scheduler.failure(&failure).await.unwrap_err();

    assert!(error.to_string().contains("stats counter overflow"));
    assert_eq!(scheduler.processing_len(), 1);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.done_len(), 0);
    assert_eq!(scheduler.failed_len(), 0);
    let stats = scheduler.trace_stats(TRACE);
    assert_eq!(stats.len(), 1);
    assert_eq!(stats["overflow"].total, i64::MAX);
    let state = scheduler.state();
    assert!(
        state
            .acknowledged
            .contains(&(claimed.id.clone(), claimed.version))
    );
    assert!(state.completed.is_empty());
    assert_eq!(state.processing[&claimed.id].requeue_count, 0);
}

#[tokio::test]
async fn repeated_requeued_failure_does_not_duplicate_the_queue() {
    let scheduler = memory();
    let mut request = request("https://example.com");
    request.requeue_limit = 2;
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let mut ack = payload::Payload::for_request(&claimed, WORKER);
    ack.state = net::State::Processing;
    scheduler.ack(&ack).await.unwrap();
    let mut failure = payload::Payload::for_request(&claimed, WORKER).failed("boom");
    failure.start_time = Some(1);
    failure.end_time = Some(2);

    scheduler.failure(&failure).await.unwrap();
    scheduler.failure(&failure).await.unwrap();

    assert_eq!(scheduler.queued_len(), 1);
    assert_eq!(scheduler.failed_len(), 0);
}

#[tokio::test]
async fn local_worker_can_reclaim_its_requeued_request() {
    let scheduler = memory();
    let request = request("https://example.com").with_requeue_limit(1);

    scheduler
        .push(payload::Payload::for_request(&request, WORKER).requests(vec![request]))
        .await
        .unwrap();

    let claimed = scheduler.next_requests(1).await.unwrap();
    let mut ack = payload::Payload::for_request(&claimed[0], WORKER);
    ack.state = net::State::Processing;
    scheduler.ack(&ack).await.unwrap();
    let mut payload = payload::Payload::for_request(&claimed[0], WORKER).failed("boom");
    payload.worker_id = "reported-worker".to_string();
    payload.start_time = Some(1);
    payload.end_time = Some(2);
    scheduler.failure(&payload).await.unwrap();

    assert_eq!(scheduler.queued_len(), 1);
    assert_eq!(scheduler.failed_len(), 0);
    assert!(scheduler.has_pending_requests().await.unwrap());
    let retried = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(retried.id, claimed[0].id);
    assert_eq!(retried.leased_by, WORKER);
    assert_eq!(retried.requeue_count, 1);
    assert_eq!(retried.failed_workers, [WORKER]);
}

#[tokio::test]
async fn requeued_failure_does_not_update_stats_until_terminal() {
    let scheduler = memory();
    let mut request = request("https://example.com");
    request.requeue_limit = 2;
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();

    let first = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    scheduler.ack(&processing(&first)).await.unwrap();
    let mut first_failure = payload::Payload::for_request(&first, WORKER).failed("first");
    first_failure.start_time = Some(1);
    first_failure.end_time = Some(2);
    first_failure.stats.insert(
        "detail".to_string(),
        serde_json::to_value(stats::Counter {
            total: 1,
            download: 1,
            ..stats::Counter::default()
        })
        .unwrap(),
    );
    scheduler.failure(&first_failure).await.unwrap();
    assert!(scheduler.trace_stats(TRACE).is_empty());

    let stats = first_failure.stats.clone();
    let second = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    scheduler.ack(&processing(&second)).await.unwrap();
    let mut second_failure = payload::Payload::for_request(&second, WORKER).failed("second");
    second_failure.start_time = Some(3);
    second_failure.end_time = Some(4);
    second_failure.stats = stats.clone();
    scheduler.failure(&second_failure).await.unwrap();
    assert!(scheduler.trace_stats(TRACE).is_empty());

    let third = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    scheduler.ack(&processing(&third)).await.unwrap();
    let mut final_failure = payload::Payload::for_request(&third, WORKER).failed("final");
    final_failure.start_time = Some(5);
    final_failure.end_time = Some(6);
    final_failure.stats = stats;
    scheduler.failure(&final_failure).await.unwrap();

    assert_eq!(scheduler.trace_stats(TRACE)["detail"].total, 1);
    assert_eq!(scheduler.trace_stats(TRACE)["detail"].download, 1);
}

#[tokio::test]
async fn repeated_failures_do_not_duplicate_the_worker_history() {
    let scheduler = memory();
    let mut request = request("https://example.com");
    request.requeue_limit = 3;
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();

    for _ in 0..2 {
        let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
        let mut ack = payload::Payload::for_request(&claimed, WORKER);
        ack.state = net::State::Processing;
        scheduler.ack(&ack).await.unwrap();
        let mut failure = payload::Payload::for_request(&claimed, WORKER).failed("boom");
        failure.start_time = Some(1);
        failure.end_time = Some(2);
        scheduler.failure(&failure).await.unwrap();
    }

    let retried = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    assert_eq!(retried.failed_workers, [WORKER]);
    assert_eq!(retried.requeue_count, 2);
}

#[tokio::test]
async fn failure_moves_to_failed_when_requeue_budget_is_exhausted() {
    let scheduler = memory();
    let request = request("https://example.com");

    scheduler
        .push(payload::Payload::for_request(&request, WORKER).requests(vec![request]))
        .await
        .unwrap();

    let claimed = scheduler.next_requests(1).await.unwrap();
    let mut ack = payload::Payload::for_request(&claimed[0], WORKER);
    ack.state = net::State::Processing;
    scheduler.ack(&ack).await.unwrap();
    let mut payload = payload::Payload::for_request(&claimed[0], WORKER).failed("boom");
    payload.start_time = Some(1);
    payload.end_time = Some(2);
    scheduler.failure(&payload).await.unwrap();

    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.failed_len(), 1);
}

#[tokio::test]
async fn an_invalid_large_requeue_counter_still_reaches_a_terminal_completion() {
    let scheduler = memory();
    let request = request("https://example.com");
    scheduler
        .push(payload::Payload::new().requests(vec![request]))
        .await
        .unwrap();
    let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let mut ack = payload::Payload::for_request(&claimed, WORKER);
    ack.state = net::State::Processing;
    scheduler.ack(&ack).await.unwrap();
    scheduler
        .state()
        .processing
        .get_mut(&claimed.id)
        .unwrap()
        .requeue_count = i32::MAX;
    let mut failure = payload::Payload::for_request(&claimed, WORKER).failed("overflow");
    failure.start_time = Some(1);
    failure.end_time = Some(2);

    scheduler.failure(&failure).await.unwrap();

    assert_eq!(scheduler.processing_len(), 0);
    assert_eq!(scheduler.queued_len(), 0);
    assert_eq!(scheduler.failed_len(), 1);
    let errors = scheduler.errors();
    assert_eq!(errors.len(), 1);
    assert!(errors[0].contains("overflow"));
}

#[tokio::test]
async fn failure_retry_preserves_browser_mode_eligibility() {
    let scheduler = browser_memory();
    let mut browser = request("https://example.com/browser").with_mode(net::Mode::Browser);
    browser.requeue_limit = 2;
    scheduler
        .push(payload::Payload::new().requests(vec![browser]))
        .await
        .unwrap();
    let first = scheduler.next_requests(1).await.unwrap().pop().unwrap();
    let mut ack = payload::Payload::for_request(&first, WORKER);
    ack.state = net::State::Processing;
    scheduler.ack(&ack).await.unwrap();
    let mut failure = payload::Payload::for_request(&first, WORKER).failed("boom");
    failure.start_time = Some(1);
    failure.end_time = Some(2);
    scheduler.failure(&failure).await.unwrap();

    let retried = scheduler.next_requests(1).await.unwrap().pop().unwrap();

    assert_eq!(retried.id, first.id);
    assert_eq!(retried.mode, net::Mode::Browser);
    assert_eq!(retried.version, first.version + 1);
    assert_eq!(retried.requeue_count, 1);
}
