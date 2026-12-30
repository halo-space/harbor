use std::collections::HashMap;

use crate::harbor::tx::Context;
use crate::{middleware, net, stats};

pub(super) async fn initial(
    requests: Vec<net::Request>,
    snapshot: &mut crate::trace::Snapshot,
    registry: &middleware::Registry,
) -> Result<(Vec<net::Request>, middleware::dedup::Batch), crate::Error> {
    let skipped = stats::Delta::default();
    let batch = batch(requests, Some(&skipped), None, registry).await?;
    #[cfg(feature = "runtime-tracing")]
    let batch = {
        let (mut requests, dedup) = batch;
        crate::trace::data::enqueue(&mut requests, "");
        (requests, dedup)
    };
    snapshot.skipped = skipped.into_counters();
    Ok(batch)
}

/// Commit the returned fingerprints only after the Scheduler accepts the batch.
pub(super) async fn prepare(
    requests: Vec<net::Request>,
    context: Option<&Context>,
    explicit: Option<&HashMap<String, [u8; 32]>>,
    registry: &middleware::Registry,
) -> Result<(Vec<net::Request>, middleware::dedup::Batch), crate::Error> {
    for request in &requests {
        validate_identity(request, context)?;
    }
    batch(
        requests,
        context.and_then(Context::stats),
        explicit,
        registry,
    )
    .await
}

async fn batch(
    requests: Vec<net::Request>,
    stats: Option<&stats::Delta>,
    explicit: Option<&HashMap<String, [u8; 32]>>,
    registry: &middleware::Registry,
) -> Result<(Vec<net::Request>, middleware::dedup::Batch), crate::Error> {
    let mut dedup = middleware::dedup::Batch::default();
    if requests.is_empty() {
        return Ok((requests, dedup));
    }
    let requests = crate::trace::operation(
        "middleware.before_scheduler",
        None,
        apply(requests, stats, explicit, registry, &mut dedup),
        crate::trace::error_class,
    )
    .await?;
    Ok((requests, dedup))
}

async fn apply(
    requests: Vec<net::Request>,
    stats: Option<&stats::Delta>,
    explicit: Option<&HashMap<String, [u8; 32]>>,
    registry: &middleware::Registry,
    dedup: &mut middleware::dedup::Batch,
) -> Result<Vec<net::Request>, crate::Error> {
    let mut accepted = Vec::with_capacity(requests.len());
    for request in requests {
        let node = request.node_key().to_string();
        #[cfg(feature = "runtime-tracing")]
        let request_id = request.id.clone();
        let output = explicit.map(|ids| (request.id.clone(), ids.get(&request.id).copied()));
        match dedup
            .check(registry.before_scheduler(request))
            .await
            .map_err(crate::Error::Middleware)?
        {
            middleware::registry::Output::Continue(request) => accepted.push(request),
            middleware::registry::Output::Skip { middleware } => {
                #[cfg(feature = "runtime-tracing")]
                crate::trace::data::event(
                    "request.skip",
                    [("id", request_id), ("middleware", middleware.clone())],
                );
                if let Some(stats) = stats {
                    stats.skip_request(node, middleware, output);
                }
            }
        }
    }
    Ok(accepted)
}

fn validate_identity(
    request: &net::Request,
    context: Option<&Context>,
) -> Result<(), crate::Error> {
    let Some(context) = context else {
        return Ok(());
    };
    if request.task_id != context.task_id() {
        return Err(crate::Error::Middleware(middleware::Error::Message(
            "Request task_id does not match its Tx context".to_string(),
        )));
    }
    if request.trace_id != context.trace_id() {
        return Err(crate::Error::Middleware(middleware::Error::Message(
            "Request trace_id does not match its Tx context".to_string(),
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;

    use super::{Context, middleware, net};
    use crate::middleware::{Middleware, Next, Spec};

    async fn apply(
        requests: Vec<net::Request>,
        context: Option<&Context>,
        registry: &middleware::Registry,
    ) -> Result<Vec<net::Request>, crate::Error> {
        super::prepare(requests, context, None, registry)
            .await
            .map(|(requests, _)| requests)
    }

    struct ChangeIdentity {
        id: Option<&'static str>,
        task_id: Option<&'static str>,
        trace_id: Option<&'static str>,
    }

    #[async_trait]
    impl Middleware for ChangeIdentity {
        fn order(&self, _hook: &str) -> i32 {
            200
        }

        async fn before_scheduler(
            &self,
            mut request: net::Request,
            _spec: &Spec,
        ) -> Result<Next<net::Request>, middleware::Error> {
            if let Some(id) = self.id {
                request.id = id.to_string();
            }
            if let Some(task_id) = self.task_id {
                request.task_id = task_id.to_string();
            }
            if let Some(trace_id) = self.trace_id {
                request.trace_id = trace_id.to_string();
            }
            Ok(Next::Continue(request))
        }
    }

    #[tokio::test]
    async fn rejects_wrong_owner_before_dedup_observes_the_fingerprint() {
        let registry = middleware::Registry::new();
        let mut request = net::Request::new("https://example.com/article").unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.middlewares.push(
            middleware::Spec::new("dedup")
                .hook("before_scheduler")
                .args(serde_json::json!({
                    "key": ["$request.url"],
                    "ttl": -1
                })),
        );
        let mut wrong_owner = request.clone();
        wrong_owner.task_id = "task-2".to_string();
        let context = Context::trace("task-1", "trace-1");

        let error = apply(
            vec![request.clone(), wrong_owner],
            Some(&context),
            &registry,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, crate::Error::Middleware(_)));

        assert_eq!(
            apply(vec![request.clone()], Some(&context), &registry)
                .await
                .unwrap()
                .len(),
            1
        );

        request.url = "https://example.com/other".to_string();
        request.trace_id = "trace-2".to_string();
        let error = apply(vec![request], Some(&context), &registry)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::Error::Middleware(_)));
    }

    #[tokio::test]
    async fn rejects_middleware_identity_changes_before_dedup() {
        let registry = middleware::Registry::new();
        registry.register(
            "change-task",
            ChangeIdentity {
                id: None,
                task_id: Some("other-task"),
                trace_id: None,
            },
        );
        registry.register(
            "change-trace",
            ChangeIdentity {
                id: None,
                task_id: None,
                trace_id: Some("other-trace"),
            },
        );
        let dedup = Spec::new("dedup")
            .hook("before_scheduler")
            .args(serde_json::json!({
                "key": ["$request.url"],
                "ttl": -1
            }));
        let mut request = net::Request::new("https://example.com/article").unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.middlewares = vec![
            Spec::new("change-task").hook("before_scheduler"),
            dedup.clone(),
        ];
        let context = Context::trace("task-1", "trace-1");

        let error = apply(vec![request], Some(&context), &registry)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::Error::Middleware(_)));

        let mut valid = net::Request::new("https://example.com/article").unwrap();
        valid.task_id = "task-1".to_string();
        valid.trace_id = "trace-1".to_string();
        valid.middlewares = vec![dedup];
        assert_eq!(
            apply(vec![valid], Some(&context), &registry)
                .await
                .unwrap()
                .len(),
            1
        );

        let mut changed_trace = net::Request::new("https://example.com/other").unwrap();
        changed_trace.task_id = "task-1".to_string();
        changed_trace.trace_id = "trace-1".to_string();
        changed_trace.middlewares = vec![
            Spec::new("change-trace").hook("before_scheduler"),
            Spec::new("dedup")
                .hook("before_scheduler")
                .args(serde_json::json!({
                    "key": ["$request.url"],
                    "ttl": -1
                })),
        ];
        let error = apply(vec![changed_trace], Some(&context), &registry)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::Error::Middleware(_)));
    }

    #[tokio::test]
    async fn rejects_middleware_identity_id_changes_before_dedup() {
        let registry = middleware::Registry::new();
        registry.register(
            "change-id",
            ChangeIdentity {
                id: Some("other-id"),
                task_id: None,
                trace_id: None,
            },
        );
        let dedup = Spec::new("dedup")
            .hook("before_scheduler")
            .args(serde_json::json!({
                "key": ["$request.url"],
                "ttl": -1
            }));
        let mut request = net::Request::new("https://example.com/article").unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.middlewares = vec![
            Spec::new("change-id").hook("before_scheduler"),
            dedup.clone(),
        ];
        let context = Context::trace("task-1", "trace-1");

        let error = apply(vec![request], Some(&context), &registry)
            .await
            .unwrap_err();

        assert!(matches!(error, crate::Error::Middleware(_)));
        assert!(error.to_string().contains("Request id"));

        let mut valid = net::Request::new("https://example.com/article").unwrap();
        valid.task_id = "task-1".to_string();
        valid.trace_id = "trace-1".to_string();
        valid.middlewares = vec![dedup];
        assert_eq!(
            apply(vec![valid], Some(&context), &registry)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}
