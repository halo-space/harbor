use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;

use crate::{downloader, engine, middleware, payload, scheduler, stats};

const MAX_ATTEMPTS: usize = 3;
const RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(25);

enum Ack {
    Accepted,
    Expired,
}

/// Executes and settles one claimed Request.
pub(in crate::engine) async fn execute<S, D, E>(
    request: crate::net::Request,
    claim_started: tokio::time::Instant,
    scheduler: Arc<S>,
    downloader: Arc<D>,
    executor: Arc<E>,
    registry: Arc<middleware::Registry>,
    claims: &engine::actor::Claims,
) -> Result<(), crate::Error>
where
    S: scheduler::Scheduler + 'static,
    D: downloader::Download + 'static,
    E: engine::contract::Execute + 'static,
{
    let payload = payload::Payload::processing(&request);
    if claims.rejected() {
        claims.drain().await;
        return release_unstarted(scheduler.as_ref(), &payload).await;
    }
    let expires_at =
        engine::lease::expires_at(scheduler.lease(), claim_started, request.id.as_str())
            .map_err(crate::Error::Scheduler)?;
    match acknowledge(scheduler.as_ref(), &payload, expires_at).await {
        Ok(Ack::Accepted) if claims.rejected() => {
            claims.drain().await;
            return release_unstarted(scheduler.as_ref(), &payload).await;
        }
        Ok(Ack::Accepted) => {}
        Ok(Ack::Expired) => return release_unstarted(scheduler.as_ref(), &payload).await,
        Err(error) => {
            if !error.is_ownership_loss()
                && let Err(cleanup_error) = retry_release(scheduler.as_ref(), &payload).await
            {
                tracing::warn!(
                    request_id = %payload.id,
                    task_id = %payload.task_id,
                    trace_id = %payload.trace_id,
                    version = payload.version,
                    worker_id = %payload.worker_id,
                    node = %payload.node,
                    error = %cleanup_error,
                    "failed to release Request after acknowledgement failed"
                );
            }
            return Err(crate::Error::Scheduler(error));
        }
    }

    let start_time = crate::utils::time::now_millis();
    let stats = Arc::new(stats::Delta::default());
    stats.total(request.node_key(), 1);
    let execution = async {
        let execution = async {
            AssertUnwindSafe(engine::request::execute(
                &request,
                downloader,
                executor,
                registry,
                stats.clone(),
            ))
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| Err(crate::Error::message(panic_message(panic))))
        };
        let result = crate::trace::operation(
            "crawler.execute",
            None,
            execution,
            crate::trace::error_class,
        )
        .await;

        if let Err(error @ crate::Error::Download(downloader::Error::UnsupportedMode(_))) = result {
            claims.reject();
            tracing::error!(
                worker_id = %request.leased_by, request_id = %request.id,
                task_id = %request.task_id, trace_id = %request.trace_id, mode = ?request.mode,
                %error, "Worker cannot serve the claimed mode; check Scheduler and Downloader configuration"
            );
            return Err(error);
        }

        let end_time = crate::utils::time::now_millis();
        let mut payload = match result {
            Ok(()) => payload::Payload::done(&request, start_time, end_time),
            Err(error) => payload::Payload::failed(
                &request,
                start_time,
                end_time,
                format!(
                    "request {} at node {} failed: {error}",
                    request.id,
                    request.node_key()
                ),
            ),
        };
        payload.stats = stats.snapshot();
        Ok(payload)
    };
    let settlement_scheduler = scheduler.clone();
    engine::lease::execute_with_lease(
        scheduler.as_ref(),
        &request,
        claim_started,
        execution,
        move |result| async move {
            match result {
                Err(error) => {
                    claims.drain().await;
                    if let Err(release_error) =
                        release_unstarted(settlement_scheduler.as_ref(), &payload).await
                    {
                        tracing::error!(request_id = %payload.id, %release_error,
                            "failed to release Request after unsupported capture mode");
                    }
                    Err(error)
                }
                Ok(payload) if payload.state == crate::net::State::Failed => {
                    retry_failure(settlement_scheduler.as_ref(), &payload).await
                }
                Ok(payload) => retry_success(settlement_scheduler.as_ref(), &payload).await,
            }
        },
    )
    .await
}

async fn acknowledge<S: scheduler::Scheduler>(
    scheduler: &S,
    payload: &payload::Payload,
    expires_at: Option<tokio::time::Instant>,
) -> Result<Ack, scheduler::Error> {
    let Some(expires_at) = expires_at else {
        retry_ack(scheduler, payload).await?;
        return Ok(Ack::Accepted);
    };
    if tokio::time::Instant::now() >= expires_at {
        return Ok(Ack::Expired);
    }

    match tokio::time::timeout_at(expires_at, retry_ack(scheduler, payload)).await {
        Ok(Ok(())) if tokio::time::Instant::now() < expires_at => Ok(Ack::Accepted),
        Ok(Ok(())) | Err(_) => Ok(Ack::Expired),
        Ok(Err(error)) => Err(error),
    }
}

async fn release_unstarted<S: scheduler::Scheduler>(
    scheduler: &S,
    payload: &payload::Payload,
) -> Result<(), crate::Error> {
    match retry_release(scheduler, payload).await {
        Ok(()) => Ok(()),
        Err(error) if error.is_ownership_loss() => Ok(()),
        Err(error) => Err(crate::Error::Scheduler(error)),
    }
}

fn panic_message(panic: Box<dyn Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        format!("request execution panicked: {message}")
    } else if let Some(message) = panic.downcast_ref::<String>() {
        format!("request execution panicked: {message}")
    } else {
        "request execution panicked".to_string()
    }
}

async fn retry_success<S: scheduler::Scheduler>(
    scheduler: &S,
    payload: &payload::Payload,
) -> Result<(), crate::Error> {
    retry("scheduler.success", || scheduler.success(payload))
        .await
        .map_err(crate::Error::Scheduler)
}

async fn retry_failure<S: scheduler::Scheduler>(
    scheduler: &S,
    payload: &payload::Payload,
) -> Result<(), crate::Error> {
    retry("scheduler.failure", || scheduler.failure(payload))
        .await
        .map_err(crate::Error::Scheduler)
}

async fn retry_ack<S: scheduler::Scheduler>(
    scheduler: &S,
    payload: &payload::Payload,
) -> Result<(), scheduler::Error> {
    retry("scheduler.ack", || scheduler.ack(payload)).await
}

async fn retry_release<S: scheduler::Scheduler>(
    scheduler: &S,
    payload: &payload::Payload,
) -> Result<(), scheduler::Error> {
    retry("scheduler.release", || scheduler.release(payload)).await
}

async fn retry<Fut>(
    name: &'static str,
    mut operation: impl FnMut() -> Fut,
) -> Result<(), scheduler::Error>
where
    Fut: std::future::Future<Output = Result<(), scheduler::Error>>,
{
    for attempt in 0..MAX_ATTEMPTS {
        match crate::trace::operation(
            name,
            Some(attempt + 1),
            operation(),
            crate::trace::scheduler_error_class,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(error) if error.is_transient() && attempt + 1 < MAX_ATTEMPTS => {
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(error) => return Err(error),
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::scheduler::{Init, Scheduler};
    use tracing::instrument::WithSubscriber;

    #[derive(Clone)]
    struct Events {
        values: Arc<Mutex<Vec<String>>>,
        next_span: Arc<AtomicU64>,
    }

    impl Events {
        fn new(values: Arc<Mutex<Vec<String>>>) -> Self {
            Self {
                values,
                next_span: Arc::new(AtomicU64::new(1)),
            }
        }
    }

    impl tracing::Subscriber for Events {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed))
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            struct Visitor(String);

            impl tracing::field::Visit for Visitor {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write;
                    let _ = write!(&mut self.0, " {}={value:?}", field.name());
                }
            }

            let mut visitor = Visitor(String::new());
            event.record(&mut visitor);
            self.values.lock().unwrap().push(visitor.0);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[derive(Default)]
    struct FailedAcknowledgement {
        acknowledgements: AtomicUsize,
        releases: AtomicUsize,
        ambiguous_release: AtomicBool,
    }

    impl Scheduler for FailedAcknowledgement {
        async fn open(&self, _concurrency: usize) -> Result<(), scheduler::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), scheduler::Error> {
            Ok(())
        }

        async fn push(&self, _: payload::Payload) -> Result<(), scheduler::Error> {
            Ok(())
        }

        async fn trace(&self, _: &str) -> Result<Option<crate::trace::Snapshot>, scheduler::Error> {
            Ok(None)
        }

        async fn next_requests(
            &self,
            _: usize,
        ) -> Result<Vec<crate::net::Request>, scheduler::Error> {
            Ok(Vec::new())
        }

        async fn has_pending_requests(&self) -> Result<bool, scheduler::Error> {
            Ok(false)
        }

        async fn ack(&self, _: &payload::Payload) -> Result<(), scheduler::Error> {
            self.acknowledgements.fetch_add(1, Ordering::Relaxed);
            Err(scheduler::Error::Message(
                "acknowledgement failed".to_string(),
            ))
        }

        async fn release(&self, _: &payload::Payload) -> Result<(), scheduler::Error> {
            let attempt = self.releases.fetch_add(1, Ordering::Relaxed);
            if self.ambiguous_release.load(Ordering::Relaxed) {
                return if attempt == 0 {
                    Err(scheduler::Error::Unavailable(
                        "release response lost after commit".to_string(),
                    ))
                } else {
                    Err(scheduler::Error::StateMismatch("request-1".to_string()))
                };
            }
            Err(scheduler::Error::Message("cleanup failed".to_string()))
        }

        async fn refresh_lease(&self, _: &payload::Payload) -> Result<(), scheduler::Error> {
            Ok(())
        }

        async fn success(&self, _: &payload::Payload) -> Result<(), scheduler::Error> {
            Ok(())
        }

        async fn failure(&self, _: &payload::Payload) -> Result<(), scheduler::Error> {
            Ok(())
        }
    }

    struct PanickingDownload;

    impl downloader::Download for PanickingDownload {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        fn fetch(
            &self,
            _request: crate::net::Request,
        ) -> impl futures_util::Stream<Item = Result<crate::net::Response, downloader::Error>> + Send
        {
            futures_util::stream::once(async move { panic!("download exploded") })
        }
    }

    struct CountingDownload {
        calls: Arc<AtomicUsize>,
    }

    impl downloader::Download for CountingDownload {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        fn fetch(
            &self,
            _request: crate::net::Request,
        ) -> impl futures_util::Stream<Item = Result<crate::net::Response, downloader::Error>> + Send
        {
            futures_util::stream::once(async move {
                self.calls.fetch_add(1, Ordering::Relaxed);
                Err(downloader::Error::UnsupportedMode("browser".to_string()))
            })
        }
    }

    struct Executor;

    impl engine::contract::Execute for Executor {
        async fn allowed_domains(
            &self,
            _request: &crate::net::Request,
        ) -> Result<Vec<String>, crate::Error> {
            Ok(Vec::new())
        }

        fn validate(&self, _request: &crate::net::Request) -> Result<(), crate::Error> {
            Ok(())
        }

        async fn parse(
            &self,
            _request: crate::net::Request,
            _response: crate::net::Response,
        ) -> Result<Vec<serde_json::Value>, crate::Error> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn unsupported_mode_releases_without_failure_stats_or_retry() {
        let scheduler = Arc::new(
            scheduler::Memory::new()
                .with_modes([crate::net::Mode::Browser])
                .unwrap(),
        );
        let mut request = crate::net::Request::new("https://example.com")
            .unwrap()
            .with_mode(crate::net::Mode::Browser)
            .with_retry(3, [0])
            .with_requeue_limit(2);
        request.task_id = "task-1".into();
        request.trace_id = "trace-1".into();
        scheduler
            .init(
                request.trace_id.clone(),
                crate::trace::Snapshot::code(&request.task_id),
                vec![request],
            )
            .await
            .unwrap();
        let request = scheduler.next_requests(1).await.unwrap().pop().unwrap();
        let id = request.id.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let claims = engine::actor::Claims::default();
        let result = execute(
            request,
            tokio::time::Instant::now(),
            scheduler.clone(),
            Arc::new(CountingDownload {
                calls: calls.clone(),
            }),
            Arc::new(Executor),
            Arc::new(middleware::Registry::new()),
            &claims,
        )
        .await;
        assert!(matches!(
            result,
            Err(crate::Error::Download(downloader::Error::UnsupportedMode(
                _
            )))
        ));
        assert!(claims.stopped());
        assert!(claims.rejected());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.processing_len(), 0);
        assert_eq!(scheduler.queued_len(), 1);
        assert_eq!(scheduler.failed_len(), 0);
        assert!(scheduler.trace_stats("trace-1").is_empty());
        assert!(scheduler.errors().is_empty());
        let returned = scheduler.next_requests(1).await.unwrap().pop().unwrap();
        assert_eq!(returned.id, id);
        assert_eq!(returned.requeue_count, 0);
        assert!(returned.failed_workers.is_empty());
    }

    #[tokio::test]
    async fn request_panic_is_settled_as_failure() {
        let scheduler = Arc::new(scheduler::Memory::new());
        scheduler
            .init(
                "trace-1".to_string(),
                crate::trace::Snapshot::code("task-1"),
                Vec::new(),
            )
            .await
            .unwrap();
        let mut request =
            crate::net::Request::new("https://example.com/private?api_key=url-secret").unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        scheduler
            .push(payload::Payload::new().requests(vec![request]))
            .await
            .unwrap();
        let mut request = scheduler.next_requests(1).await.unwrap().pop().unwrap();
        request.url = "https://user:password@example.com/private?api_key=url-secret".to_string();

        execute(
            request,
            tokio::time::Instant::now(),
            scheduler.clone(),
            Arc::new(PanickingDownload),
            Arc::new(Executor),
            Arc::new(middleware::Registry::new()),
            &engine::actor::Claims::default(),
        )
        .await
        .unwrap();

        assert_eq!(scheduler.processing_len(), 0);
        assert_eq!(scheduler.failed_len(), 1);
        assert!(
            scheduler
                .errors()
                .iter()
                .any(|error| error.contains("request execution panicked: download exploded"))
        );
        let errors = scheduler.errors().join("\n");
        for secret in ["user", "password", "api_key", "url-secret"] {
            assert!(
                !errors.contains(secret),
                "failure settlement exposed {secret}: {errors}"
            );
        }
    }

    #[tokio::test]
    async fn acknowledgement_error_remains_primary_when_release_cleanup_fails() {
        let scheduler = Arc::new(FailedAcknowledgement::default());
        let mut request = crate::net::Request::new("https://example.com").unwrap();
        request.id = "request-1".to_string();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.version = 7;
        request.leased_by = "worker-1".to_string();
        request.state = crate::net::State::Processing;
        let events = Arc::new(Mutex::new(Vec::new()));

        let result = execute(
            request,
            tokio::time::Instant::now(),
            scheduler.clone(),
            Arc::new(CountingDownload {
                calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(Executor),
            Arc::new(middleware::Registry::new()),
            &engine::actor::Claims::default(),
        )
        .with_subscriber(Events::new(Arc::clone(&events)))
        .await;

        assert!(matches!(
            result,
            Err(crate::Error::Scheduler(scheduler::Error::Message(message)))
                if message == "acknowledgement failed"
        ));
        assert_eq!(scheduler.acknowledgements.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.releases.load(Ordering::Relaxed), 1);
        let events = events.lock().unwrap();
        let warning = events
            .iter()
            .find(|event| event.contains("failed to release Request after acknowledgement failed"))
            .expect("release cleanup failure must be observable");
        for value in [
            "request-1",
            "task-1",
            "trace-1",
            "worker-1",
            "index",
            "cleanup failed",
            "version=7",
        ] {
            assert!(warning.contains(value), "missing {value} in {warning}");
        }
    }

    #[tokio::test]
    async fn release_retry_converges_after_commit_response_loss() {
        let scheduler = FailedAcknowledgement {
            ambiguous_release: AtomicBool::new(true),
            ..Default::default()
        };

        release_unstarted(&scheduler, &payload::Payload::new())
            .await
            .unwrap();

        assert_eq!(scheduler.releases.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn expired_acknowledgement_releases_without_downloading_or_retrying() {
        let lease =
            scheduler::Lease::new(Duration::from_millis(10), Duration::from_millis(1)).unwrap();
        let scheduler = Arc::new(scheduler::Memory::new().with_lease(lease));
        scheduler
            .init(
                "trace-1".to_string(),
                crate::trace::Snapshot::code("task-1"),
                Vec::new(),
            )
            .await
            .unwrap();
        let mut request = crate::net::Request::new("https://example.com").unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        let request_id = request.id.clone();
        scheduler
            .push(payload::Payload::new().requests(vec![request]))
            .await
            .unwrap();
        let claimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));

        execute(
            claimed,
            tokio::time::Instant::now() - Duration::from_millis(20),
            scheduler.clone(),
            Arc::new(CountingDownload {
                calls: calls.clone(),
            }),
            Arc::new(Executor),
            Arc::new(middleware::Registry::new()),
            &engine::actor::Claims::default(),
        )
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.processing_len(), 0);
        assert_eq!(scheduler.queued_len(), 1);

        let reclaimed = scheduler.next_requests(1).await.unwrap().pop().unwrap();
        assert_eq!(reclaimed.id, request_id);
        assert_eq!(reclaimed.requeue_count, 0);
    }
}
