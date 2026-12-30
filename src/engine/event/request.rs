use std::sync::Arc;

use crate::harbor::tx::Context;
use crate::{middleware, net, scheduler};

pub(super) async fn handle<S>(
    mut requests: Vec<net::Request>,
    context: Option<&Context>,
    scheduler: Arc<S>,
    registry: Arc<middleware::Registry>,
) -> Result<(), crate::Error>
where
    S: scheduler::Scheduler + Send,
{
    let tracking = context.filter(|context| context.tracks_outputs());
    let explicit = tracking
        .map(|context| context.explicit_ids(&requests))
        .transpose()?
        .unwrap_or_default();
    let ids = context
        .map(|context| context.assign_ids(&mut requests))
        .transpose()?;
    if let Some(context) = tracking {
        context.retain_requests(&mut requests, &explicit);
    }
    let (requests, dedup) = crate::engine::admission::prepare(
        requests,
        context,
        tracking.map(|_| &explicit),
        &registry,
    )
    .await?;
    if requests.is_empty() {
        if let Some(ids) = ids {
            ids.commit();
        }
        return Ok(());
    }

    let submitted = tracking.map(|context| {
        let ids = requests.iter().map(|request| request.id.clone()).collect();
        (context, ids)
    });
    let payload = context
        .map(Context::payload)
        .unwrap_or_default()
        .requests(requests);

    crate::trace::operation(
        "scheduler.push",
        None,
        async {
            #[cfg(feature = "runtime-tracing")]
            let payload = {
                let mut payload = payload;
                crate::trace::data::enqueue(&mut payload.requests, &payload.id);
                payload
            };
            scheduler.push(payload).await
        },
        crate::trace::scheduler_error_class,
    )
    .await
    .map_err(crate::Error::Scheduler)?;
    if let Some((context, ids)) = submitted {
        context.mark_requests(ids, explicit);
    }
    if let Some(ids) = ids {
        ids.commit();
    }
    dedup.commit().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;

    use super::*;

    use crate::middleware::{Middleware, Next, Spec};
    use crate::scheduler::{Init, Scheduler};

    async fn queue() -> Arc<crate::scheduler::Memory> {
        let scheduler = Arc::new(crate::scheduler::Memory::new());
        scheduler
            .init("trace".into(), crate::trace::Snapshot::code("task"), vec![])
            .await
            .unwrap();
        scheduler
    }

    fn article(id: &str) -> net::Request {
        let mut request = net::Request::new("https://example.com/article")
            .unwrap()
            .with_id(id)
            .with_dedup(["$request.url"], None);
        request.task_id = "task".into();
        request.trace_id = "trace".into();
        request
    }

    #[tokio::test]
    async fn parse_retry_only_skips_successful_pushes_of_the_same_parent() {
        use crate::harbor::tx;
        use crate::stats;

        let scheduler = queue().await;
        let registry = Arc::new(middleware::Registry::new());
        let (sender, _events) = tx::channel(1);
        let parent = article("parent");
        let response = net::Response::new(parent.clone(), net::StatusCode(200), "");
        let submitted = Some(Arc::default());
        let stats = Arc::new(stats::Delta::default());
        for attempt in 0..3 {
            tx::scope(
                &parent,
                &response,
                stats.clone(),
                submitted.clone(),
                attempt,
                0,
                async {
                    let context = sender.context().unwrap();
                    let mut child = article("child");
                    if attempt == 0 {
                        child.version = 1;
                    }
                    let outcome = handle(
                        vec![child],
                        Some(&context),
                        scheduler.clone(),
                        registry.clone(),
                    )
                    .await;
                    if attempt == 0 {
                        assert!(matches!(outcome, Err(crate::Error::Scheduler(_))));
                        assert_eq!(scheduler.queued_len(), 0);
                    } else {
                        outcome.unwrap();
                        assert_eq!(scheduler.queued_len(), 1);
                    }
                },
            )
            .await;
        }
        assert!(stats.snapshot().is_empty());

        // A different parent emitting the same URL is a real business duplicate.
        let other = article("other-parent");
        let response = net::Response::new(other.clone(), net::StatusCode(200), "");
        tx::scope(
            &other,
            &response,
            stats.clone(),
            Some(Arc::default()),
            0,
            0,
            async {
                let context = sender.context().unwrap();
                handle(
                    vec![article("other-child")],
                    Some(&context),
                    scheduler.clone(),
                    registry,
                )
                .await
                .unwrap();
            },
        )
        .await;
        assert_eq!(scheduler.queued_len(), 1);
        assert_eq!(stats.snapshot()["index"]["dedup"], 1);
        assert_eq!(stats.snapshot()["index"]["total"], 1);
    }

    #[tokio::test]
    async fn parse_retry_does_not_hide_a_changed_request_with_an_explicit_id() {
        use crate::harbor::tx;
        let scheduler = queue().await;
        let registry = Arc::new(middleware::Registry::new());
        let (sender, _events) = tx::channel(1);
        let parent = article("parent");
        let response = net::Response::new(parent.clone(), net::StatusCode(200), "");
        let submitted = Some(Arc::default());
        for attempt in 0..2 {
            let mut child = article("child");
            child.middlewares.clear();
            child.url = format!("https://example.com/{attempt}");
            let result = tx::scope(
                &parent,
                &response,
                Arc::default(),
                submitted.clone(),
                attempt,
                0,
                async {
                    let context = sender.context().unwrap();
                    handle(
                        vec![child],
                        Some(&context),
                        scheduler.clone(),
                        registry.clone(),
                    )
                    .await
                },
            )
            .await;
            if attempt == 0 {
                result.unwrap();
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("conflicts with existing snapshot")
                );
            }
        }
        assert_eq!(scheduler.queued_len(), 1);
    }

    #[tokio::test]
    async fn failed_push_does_not_consume_a_fingerprint() {
        let scheduler = queue().await;
        let registry = Arc::new(middleware::Registry::new());
        let mut invalid = article("invalid");
        invalid.version = 1;
        for _ in 0..2 {
            let error = handle(
                vec![invalid.clone()],
                None,
                scheduler.clone(),
                registry.clone(),
            )
            .await
            .unwrap_err();
            assert!(matches!(error, crate::Error::Scheduler(_)));
        }
        assert_eq!(scheduler.queued_len(), 0);

        handle(
            vec![article("first"), article("duplicate")],
            None,
            scheduler.clone(),
            registry.clone(),
        )
        .await
        .unwrap();
        handle(vec![article("later")], None, scheduler.clone(), registry)
            .await
            .unwrap();
        let requests = scheduler.next_requests(3).await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].id, "first");
    }

    struct Skip;

    #[async_trait]
    impl Middleware for Skip {
        async fn before_scheduler(
            &self,
            _: net::Request,
            _: &Spec,
        ) -> Result<Next<net::Request>, middleware::Error> {
            Ok(Next::Skip)
        }
    }

    #[derive(Default)]
    struct SkipOnce(std::sync::atomic::AtomicBool);

    #[async_trait]
    impl Middleware for SkipOnce {
        async fn before_scheduler(
            &self,
            request: net::Request,
            _: &Spec,
        ) -> Result<Next<net::Request>, middleware::Error> {
            if self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
                Ok(Next::Continue(request))
            } else {
                Ok(Next::Skip)
            }
        }
    }

    #[tokio::test]
    async fn parse_retry_keeps_only_the_last_skip_or_successful_push() {
        use crate::harbor::tx;
        for (validate, changed) in [(false, false), (true, false), (false, true)] {
            let scheduler = queue().await;
            let registry = Arc::new(middleware::Registry::new());
            registry.register("filter", SkipOnce::default());
            if validate {
                registry.register("validate", Skip);
            }
            let (sender, _events) = tx::channel(1);
            let parent = article("parent");
            let response = net::Response::new(parent.clone(), net::StatusCode(200), "");
            let submitted = Some(Arc::default());
            let stats = Arc::new(crate::stats::Delta::default());
            for attempt in 0..3 {
                let mut child = article("child");
                child.middlewares = vec![Spec::new("filter").hook("before_scheduler").order(-1)];
                if changed && attempt > 0 {
                    child.url = "https://example.com/other".into();
                }
                tx::scope(
                    &parent,
                    &response,
                    stats.clone(),
                    submitted.clone(),
                    attempt,
                    0,
                    async {
                        let context = sender.context().unwrap();
                        handle(
                            vec![child],
                            Some(&context),
                            scheduler.clone(),
                            registry.clone(),
                        )
                        .await
                        .unwrap();
                    },
                )
                .await;
                if attempt == 0 {
                    assert_eq!(stats.snapshot()["index"]["filter"], 1);
                    assert_eq!(scheduler.queued_len(), 0);
                }
            }
            assert_eq!(scheduler.queued_len(), usize::from(!validate));
            let result = stats.snapshot();
            if validate || changed {
                assert_eq!(result["index"]["total"], 1);
                assert_eq!(result["index"]["validate"], i64::from(validate));
                assert_eq!(result["index"]["filter"], i64::from(changed));
            } else {
                // The child itself will count its execution, not the parent.
                assert!(result.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn later_skip_discards_only_that_requests_fingerprints() {
        let scheduler = queue().await;
        let registry = Arc::new(middleware::Registry::new());
        registry.register("filter", Skip);
        let mut rejected = article("filtered");
        rejected.middlewares.push(Spec::new("filter").order(500));
        handle(
            vec![rejected, article("accepted")],
            None,
            scheduler.clone(),
            registry,
        )
        .await
        .unwrap();
        let requests = scheduler.next_requests(2).await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].id, "accepted");
    }

    struct BrokenWrite;

    #[async_trait]
    impl Middleware for BrokenWrite {
        async fn before_scheduler(
            &self,
            request: net::Request,
            spec: &Spec,
        ) -> Result<Next<net::Request>, middleware::Error> {
            let config = middleware::dedup::Config::from_spec(spec)?;
            let key = config.fingerprint(&request)?.unwrap();
            middleware::dedup::defer(key, async {
                Err(middleware::Error::Message("write failed".into()))
            });
            Ok(Next::Continue(request))
        }
    }

    #[tokio::test]
    async fn failed_fingerprint_write_does_not_fail_an_accepted_push() {
        let scheduler = queue().await;
        let registry = Arc::new(middleware::Registry::new());
        registry.register("dedup", BrokenWrite);
        handle(vec![article("accepted")], None, scheduler.clone(), registry)
            .await
            .unwrap();
        assert_eq!(scheduler.queued_len(), 1);
    }
}
