use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::load::{Load, Message};
use crate::{Error, harbor, middleware, scheduler};

const ATTEMPTS: usize = 5;
const BACKOFF: Duration = Duration::from_millis(100);

#[cfg(test)]
pub(super) mod tests;

pub(super) type Loader<S> = Box<
    dyn FnOnce(Arc<S>, oneshot::Receiver<()>, crate::trace::Tracing) -> JoinHandle<()>
        + Send
        + Sync,
>;

pub(super) fn bind<S, P>(
    source: Option<Arc<dyn Load>>,
    topic: Option<String>,
    spider: &Arc<P>,
    has_ai: bool,
    registry: &Arc<middleware::Registry>,
) -> Option<Loader<S>>
where
    S: scheduler::Init + 'static,
    P: harbor::Spider + 'static,
{
    let source = source?;
    let spider = Arc::clone(spider);
    let schemas = registry.schemas.clone();
    let registry = Arc::clone(registry);
    let prepare = move |message: &mut Message, registry: &middleware::Registry| {
        message.snapshot.sort_binds().map_err(Error::message)?;
        let config =
            super::rules::validate_loaded_message(message, spider.as_ref(), has_ai, registry)?;
        config
            .initial_requests_with_topic(
                &message.task_id,
                &message.trace_id,
                message.snapshot.params.clone(),
                topic.as_deref(),
            )
            .map_err(Error::Config)
    };
    Some(Box::new(move |scheduler, stop, _tracing| {
        tokio::spawn(schemas.scope(consume(source, stop, move |mut message| {
            #[cfg(feature = "runtime-tracing")]
            let root = _tracing.root(&message.task_id, &message.trace_id);
            let requests = prepare(&mut message, &registry);
            let init = initialize(
                Arc::clone(&scheduler),
                message,
                requests,
                Arc::clone(&registry),
            );
            #[cfg(feature = "runtime-tracing")]
            let init = _tracing.scope(root, init);
            init
        })))
    }))
}

async fn initialize<S: scheduler::Init>(
    scheduler: Arc<S>,
    mut message: Message,
    requests: Result<Vec<crate::Request>, Error>,
    registry: Arc<middleware::Registry>,
) {
    let task_id = &message.task_id;
    let trace_id = &message.trace_id;
    let requests = match requests {
        Ok(requests) => requests,
        Err(error) => {
            tracing::error!(%task_id, %trace_id, phase = "validation", %error,
                "loaded task failed validation");
            return;
        }
    };
    // Retry only the scheduler write, keeping request IDs and admission decisions stable.
    let (requests, dedup) =
        match super::admission::initial(requests, &mut message.snapshot, &registry).await {
            Ok(batch) => batch,
            Err(error) => {
                tracing::error!(%task_id, %trace_id, phase = "before_scheduler", %error,
                "failed to prepare initial requests");
                return;
            }
        };
    if let Err((attempts, error)) = retry(&message, || {
        scheduler.init(trace_id.clone(), message.snapshot.clone(), requests.clone())
    })
    .await
    {
        tracing::error!(%task_id, %trace_id, phase = "scheduler_init", attempts, %error,
            "failed to initialize loaded task");
        return;
    }
    dedup.commit().await;
}

async fn consume<F>(
    source: Arc<dyn Load>,
    mut stop: oneshot::Receiver<()>,
    mut process: impl FnMut(Message) -> F,
) where
    F: Future<Output = ()>,
{
    loop {
        let result = tokio::select! {
            biased;
            _ = &mut stop => return,
            result = source.load() => result,
        };
        match result {
            Ok(Some(message)) => process(message).await,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(phase = "load", %error, "failed to load task configuration");
                tokio::select! {
                    _ = &mut stop => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        }
        // A constantly ready in-memory source must not starve the shutdown listener.
        tokio::task::yield_now().await;
    }
}

async fn retry<F>(
    message: &Message,
    mut init: impl FnMut() -> F,
) -> Result<(), (usize, scheduler::Error)>
where
    F: Future<Output = Result<(), scheduler::Error>>,
{
    let mut attempt = 1;
    loop {
        match init().await {
            Ok(()) => return Ok(()),
            Err(error) if error.is_transient() && attempt < ATTEMPTS => {
                let delay = BACKOFF * attempt as u32;
                tracing::warn!(task_id = %message.task_id, trace_id = %message.trace_id,
                    phase = "scheduler_init", attempt, delay_ms = delay.as_millis(), %error,
                    "task initialization failed; retrying");
                tokio::time::sleep(delay).await;
                attempt += 1;
            }
            Err(error) => return Err((attempt, error)),
        }
    }
}
