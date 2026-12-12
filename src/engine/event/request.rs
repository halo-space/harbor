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
    let ids = context
        .map(|context| context.assign_ids(&mut requests))
        .transpose()?;
    let mut dedup = middleware::dedup::Batch::default();
    let requests = crate::trace::operation(
        "middleware.before_scheduler",
        None,
        crate::engine::admission::apply(requests, context, registry.as_ref(), &mut dedup),
        crate::trace::error_class,
    )
    .await?;
    if requests.is_empty() {
        if let Some(ids) = ids {
            ids.commit();
        }
        return Ok(());
    }

    let payload = context
        .map(Context::payload)
        .unwrap_or_default()
        .requests(requests);

    crate::trace::operation(
        "scheduler.push",
        None,
        scheduler.push(payload),
        crate::trace::scheduler_error_class,
    )
    .await
    .map_err(crate::Error::Scheduler)?;
    if let Some(ids) = ids {
        ids.commit();
    }
    dedup.commit().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::middleware::{BoxFuture, Middleware, Next, Spec};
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
        let mut request = net::Request::follow("https://example.com/article")
            .unwrap()
            .with_id(id)
            .with_dedup(["$request.url"], None);
        request.task_id = "task".into();
        request.trace_id = "trace".into();
        request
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

    impl Middleware for Skip {
        fn before_scheduler<'a>(
            &'a self,
            _: net::Request,
            _: &'a Spec,
        ) -> BoxFuture<'a, Next<net::Request>> {
            Box::pin(async { Ok(Next::Skip) })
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

    impl Middleware for BrokenWrite {
        fn before_scheduler<'a>(
            &'a self,
            request: net::Request,
            spec: &'a Spec,
        ) -> BoxFuture<'a, Next<net::Request>> {
            Box::pin(async move {
                let config = middleware::dedup::Config::from_spec(spec)?;
                let key = config.fingerprint(&request)?.unwrap();
                middleware::dedup::defer(key, async {
                    Err(middleware::Error::Message("write failed".into()))
                });
                Ok(Next::Continue(request))
            })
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
