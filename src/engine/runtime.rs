use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use kameo::actor::Spawn;

use crate::harbor::tx::{Event, Events};
use crate::{downloader, engine, middleware, scheduler};

pub const MAX_REQUEST_CONCURRENCY: usize = 16;
pub const MAX_EVENTS: usize = 32;
pub const DEFAULT_IDLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
const TASK_INIT_ATTEMPTS: usize = 5;
const TASK_INIT_BACKOFF: Duration = Duration::from_millis(100);

type ShutdownSignal = Pin<Box<dyn Future<Output = Result<(), crate::Error>> + Send>>;
pub(super) type TaskInitializer<S> = Arc<
    dyn Fn(
            Arc<S>,
            crate::load::Message,
        ) -> Pin<Box<dyn Future<Output = Result<(), crate::Error>> + Send>>
        + Send
        + Sync,
>;
pub(super) type TaskValidator =
    Arc<dyn Fn(&crate::load::Message) -> Result<(), crate::Error> + Send + Sync>;

pub(super) struct Setup<S, D, E, O> {
    pub(super) scheduler: S,
    pub(super) downloader: D,
    pub(super) executor: E,
    pub(super) store: O,
    pub(super) events: Events,
    pub(super) registry: middleware::Registry,
    pub(super) middlewares: Vec<middleware::Spec>,
    pub(super) load: Option<Arc<dyn crate::load::Load>>,
    pub(super) load_validator: Option<TaskValidator>,
    pub(super) task_initializer: Option<TaskInitializer<S>>,
}

pub struct Runtime<S, D, E, N = engine::NoInit, O = crate::item::Jsonl> {
    scheduler: Arc<S>,
    downloader: Arc<D>,
    executor: Arc<E>,
    store: Arc<O>,
    events: Option<Events>,
    registry: Arc<middleware::Registry>,
    middlewares: Arc<Vec<middleware::Spec>>,
    load: Option<Arc<dyn crate::load::Load>>,
    load_validator: Option<TaskValidator>,
    task_initializer: Option<TaskInitializer<S>>,
    concurrency: usize,
    claim_limit: Option<usize>,
    event_limit: usize,
    idle_interval: std::time::Duration,
    tracing: crate::trace::Tracing,
    init: N,
}

impl<S: scheduler::Scheduler, D, E, O> Runtime<S, D, E, engine::NoInit, O>
where
    O: crate::item::Store + 'static,
{
    pub(super) fn new(setup: Setup<S, D, E, O>) -> Self {
        Self {
            scheduler: Arc::new(setup.scheduler),
            downloader: Arc::new(setup.downloader),
            executor: Arc::new(setup.executor),
            store: Arc::new(setup.store),
            events: Some(setup.events),
            registry: Arc::new(setup.registry),
            middlewares: Arc::new(setup.middlewares),
            load: setup.load,
            load_validator: setup.load_validator,
            task_initializer: setup.task_initializer,
            concurrency: MAX_REQUEST_CONCURRENCY,
            claim_limit: None,
            event_limit: MAX_EVENTS,
            idle_interval: DEFAULT_IDLE_INTERVAL,
            tracing: crate::trace::Tracing::default(),
            init: engine::NoInit,
        }
    }
}

impl<S, D, E, N, O> Runtime<S, D, E, N, O> {
    pub(super) fn with_init<T>(self, init: T) -> Runtime<S, D, E, T, O> {
        Runtime {
            scheduler: self.scheduler,
            downloader: self.downloader,
            executor: self.executor,
            store: self.store,
            events: self.events,
            registry: self.registry,
            middlewares: self.middlewares,
            load: self.load,
            load_validator: self.load_validator,
            task_initializer: self.task_initializer,
            concurrency: self.concurrency,
            claim_limit: self.claim_limit,
            event_limit: self.event_limit,
            idle_interval: self.idle_interval,
            tracing: self.tracing,
            init,
        }
    }

    /// Selects runtime tracing for subsequent Request execution.
    pub fn with_tracing(mut self, tracing: crate::trace::Tracing) -> Self {
        self.tracing = tracing;
        self
    }
}

impl<S, D, E, N, O> Runtime<S, D, E, N, O>
where
    S: scheduler::Scheduler + 'static,
    D: downloader::Download + 'static,
    E: engine::contract::Execute + 'static,
    N: engine::init::Init<S> + 'static,
    O: crate::item::Store + 'static,
{
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    pub fn with_claim_limit(mut self, limit: usize) -> Self {
        self.claim_limit = Some(limit);
        self
    }

    pub fn with_event_limit(mut self, limit: usize) -> Self {
        self.event_limit = limit;
        self
    }

    pub fn with_idle_interval(mut self, interval: std::time::Duration) -> Self {
        self.idle_interval = interval;
        self
    }

    pub fn scheduler(&self) -> &S {
        self.scheduler.as_ref()
    }

    pub fn store(&self) -> &O {
        self.store.as_ref()
    }

    pub async fn open(&self) -> Result<(), crate::Error> {
        protect(async {
            self.scheduler
                .open(self.concurrency)
                .await
                .map_err(crate::Error::Scheduler)
        })
        .await?;

        if let Err(error) =
            protect(async { self.downloader.open().await.map_err(crate::Error::Download) }).await
        {
            if let Err(close_error) = protect(async {
                self.scheduler
                    .close()
                    .await
                    .map_err(crate::Error::Scheduler)
            })
            .await
            {
                tracing::warn!(
                    error = %close_error,
                    "failed to close Scheduler after Downloader open failed"
                );
            }
            return Err(error);
        }

        if let Err(error) =
            protect(async { self.store.open().await.map_err(crate::Error::Item) }).await
        {
            if let Err(close_error) = protect(async {
                self.downloader
                    .close()
                    .await
                    .map_err(crate::Error::Download)
            })
            .await
            {
                tracing::warn!(
                    error = %close_error,
                    "failed to close Downloader after Item Store open failed"
                );
            }
            if let Err(close_error) = protect(async {
                self.scheduler
                    .close()
                    .await
                    .map_err(crate::Error::Scheduler)
            })
            .await
            {
                tracing::warn!(
                    error = %close_error,
                    "failed to close Scheduler after Item Store open failed"
                );
            }
            return Err(error);
        }

        Ok(())
    }

    pub async fn close(&self) -> Result<(), crate::Error> {
        let mut first_error = None;
        if let Err(error) = protect(async {
            self.downloader
                .close()
                .await
                .map_err(crate::Error::Download)
        })
        .await
        {
            first_error = Some(error);
        }
        if let Err(error) =
            protect(async { self.store.close().await.map_err(crate::Error::Item) }).await
        {
            if first_error.is_some() {
                tracing::warn!(error = %error, "additional Item Store close failure");
            } else {
                first_error = Some(error);
            }
        }
        if let Err(error) = protect(async {
            self.scheduler
                .close()
                .await
                .map_err(crate::Error::Scheduler)
        })
        .await
        {
            if first_error.is_some() {
                tracing::warn!(error = %error, "additional Scheduler close failure");
            } else {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    pub async fn start(&mut self) -> Result<(), crate::Error> {
        self.start_with(false).await
    }

    /// Internal finite-run helper used by deterministic integration tests.
    #[doc(hidden)]
    pub async fn idle(&mut self) -> Result<(), crate::Error> {
        self.start_with(true).await
    }

    async fn start_with(&mut self, exit_when_idle: bool) -> Result<(), crate::Error> {
        let mut shutdown: ShutdownSignal = Box::pin(shutdown_signal());
        self.start_with_shutdown(exit_when_idle, &mut shutdown)
            .await
    }

    async fn start_with_shutdown(
        &mut self,
        exit_when_idle: bool,
        shutdown: &mut ShutdownSignal,
    ) -> Result<(), crate::Error> {
        self.validate()?;
        let opened = open_while_listening(protect(self.open()), shutdown).await;
        let Some(shutdown_requested) = (match opened {
            Ok(value) => value,
            // `open` owns rollback for every stage it has started. Calling
            // `close` here would close those components a second time and
            // could invalidate a Scheduler/Store lifecycle that is already
            // back in its closed state.
            Err(error) => return Err(error),
        }) else {
            return Ok(());
        };

        let execution = if shutdown_requested {
            Ok(())
        } else {
            self.execute_lifecycle(exit_when_idle, shutdown).await
        };
        let closing = protect(self.close()).await;
        lifecycle_result(execution, closing)
    }

    async fn execute_lifecycle(
        &mut self,
        exit_when_idle: bool,
        shutdown: &mut ShutdownSignal,
    ) -> Result<(), crate::Error> {
        let before_spider = complete_while_listening(
            protect(async {
                self.registry
                    .before_spider(&self.middlewares)
                    .await
                    .map_err(crate::Error::Middleware)
            }),
            shutdown,
        )
        .await;
        let execution = match before_spider {
            Ok((Some(()), false)) => self.coordinate(exit_when_idle, shutdown).await,
            Ok((_, true)) => Ok(()),
            Ok((None, false)) => unreachable!(),
            Err(error) => Err(error),
        };
        let after_spider = protect(async {
            self.registry
                .after_spider(&self.middlewares)
                .await
                .map_err(crate::Error::Middleware)
        })
        .await;
        match (execution, after_spider) {
            (Ok(()), result) => result,
            (Err(error), Err(after_error)) => {
                tracing::warn!(
                    error = %after_error,
                    "after_spider failed after Engine execution failed"
                );
                Err(error)
            }
            (Err(error), Ok(())) => Err(error),
        }
    }

    async fn coordinate(
        &mut self,
        exit_when_idle: bool,
        shutdown: &mut ShutdownSignal,
    ) -> Result<(), crate::Error> {
        let Some(events) = self.events.take() else {
            return Err(crate::Error::message("engine already started"));
        };
        events.set_limit(self.event_limit);
        let (init, shutdown_requested) =
            complete_while_listening(protect(self.init.init(self.scheduler.clone())), shutdown)
                .await?;
        if shutdown_requested {
            return Ok(());
        }
        let Some(init) = init else {
            return Ok(());
        };
        let actor = engine::actor::Engine::new(
            self.scheduler.clone(),
            self.downloader.clone(),
            self.executor.clone(),
            self.store.clone(),
            self.registry.clone(),
            events.clone(),
            engine::actor::Config::new(
                self.concurrency,
                self.claim_limit.unwrap_or(self.concurrency),
                self.idle_interval,
                self.tracing,
                exit_when_idle,
            ),
        );
        let prepared =
            engine::actor::Engine::<S, D, E, O>::prepare_with_mailbox(kameo::mailbox::unbounded());
        let actor_ref = prepared.actor_ref().clone();
        events.bind(actor_ref.clone().reply_recipient::<Event>())?;
        let mut handle = prepared.spawn((actor, init));
        let load_task = match (self.load.as_ref(), self.task_initializer.as_ref()) {
            (Some(load), Some(initializer)) => {
                let scheduler = self.scheduler.clone();
                let load = Arc::clone(load);
                let initializer = Arc::clone(initializer);
                Some(tokio::spawn(load_tasks(
                    scheduler,
                    load,
                    self.load_validator.clone(),
                    initializer,
                )))
            }
            _ => None,
        };
        let stopped = tokio::select! {
            stopped = &mut handle => stopped,
            signal = shutdown.as_mut() => {
                if let Err(error) = actor_ref.tell(engine::actor::Shutdown).await
                    && !actor_ref.is_alive()
                {
                    tracing::debug!(error = %error, "Engine Actor stopped before shutdown signal was delivered");
                }
                let stopped = handle.await;
                signal?;
                stopped
            }
        };
        if let Some(load_task) = load_task {
            load_task.abort();
            let _ = load_task.await;
        }
        let (actor, reason) = stopped
            .map_err(|error| crate::Error::message(error.to_string()))?
            .map_err(|error| crate::Error::message(error.to_string()))?;
        if !reason.is_normal() {
            return Err(crate::Error::message(reason.to_string()));
        }
        actor.into_result()
    }

    fn validate(&self) -> Result<(), crate::Error> {
        if self.concurrency == 0 {
            return Err(crate::Error::message(
                "Request concurrency must be positive",
            ));
        }
        if self.claim_limit == Some(0) {
            return Err(crate::Error::message(
                "Request claim limit must be positive",
            ));
        }
        if self.event_limit == 0 {
            return Err(crate::Error::message("Event limit must be positive"));
        }
        if self.idle_interval.is_zero() {
            return Err(crate::Error::message("Idle interval must be positive"));
        }
        Ok(())
    }
}

async fn load_tasks<S>(
    scheduler: Arc<S>,
    load: Arc<dyn crate::load::Load>,
    validator: Option<TaskValidator>,
    initializer: TaskInitializer<S>,
) where
    S: scheduler::Scheduler + 'static,
{
    loop {
        match load.load().await {
            Ok(Some(message)) => {
                let task_id = message.task_id.clone();
                let trace_id = message.trace_id.clone();
                if let Some(validator) = &validator
                    && let Err(error) = validator(&message)
                {
                    tracing::error!(
                        task_id = %task_id,
                        trace_id = %trace_id,
                        phase = "validation",
                        error = %error,
                        "loaded crawler task failed runtime validation"
                    );
                    continue;
                }
                if let Err(error) =
                    init_task_with_retry(Arc::clone(&scheduler), Arc::clone(&initializer), message)
                        .await
                {
                    tracing::error!(
                        task_id = %task_id,
                        trace_id = %trace_id,
                        phase = "scheduler_init",
                        attempts = TASK_INIT_ATTEMPTS,
                        error = %error,
                        "failed to initialize loaded crawler task"
                    );
                }
            }
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(phase = "load", error = %error, "failed to load a crawler task configuration");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
}

async fn init_task_with_retry<S>(
    scheduler: Arc<S>,
    initializer: TaskInitializer<S>,
    message: crate::load::Message,
) -> Result<(), crate::Error>
where
    S: scheduler::Scheduler + 'static,
{
    for attempt in 0..TASK_INIT_ATTEMPTS {
        match initializer(Arc::clone(&scheduler), message.clone()).await {
            Ok(()) => return Ok(()),
            Err(error)
                if is_transient_task_init_error(&error) && attempt + 1 < TASK_INIT_ATTEMPTS =>
            {
                let multiplier = u32::try_from(attempt + 1).unwrap_or(u32::MAX);
                let delay = TASK_INIT_BACKOFF.saturating_mul(multiplier);
                tracing::warn!(
                    task_id = %message.task_id,
                    trace_id = %message.trace_id,
                    phase = "scheduler_init",
                    attempt = attempt + 1,
                    delay_ms = delay.as_millis(),
                    error = %error,
                    "task initialization failed; retrying"
                );
                tokio::time::sleep(delay).await;
            }
            Err(error) => return Err(error),
        }
    }

    unreachable!("task initialization attempts must be positive")
}

fn is_transient_task_init_error(error: &crate::Error) -> bool {
    matches!(error, crate::Error::Scheduler(error) if error.is_transient())
}

pub(super) async fn init_task<S>(
    scheduler: Arc<S>,
    message: crate::load::Message,
) -> Result<(), crate::Error>
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
{
    init_task_with_topic(scheduler, message, None).await
}

pub(super) async fn init_task_with_topic<S>(
    scheduler: Arc<S>,
    message: crate::load::Message,
    fallback_topic: Option<String>,
) -> Result<(), crate::Error>
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
{
    message
        .validate()
        .map_err(|error| crate::Error::message(error.to_string()))?;
    let config = message
        .snapshot
        .dsl
        .as_ref()
        .ok_or_else(|| crate::Error::message("loaded task configuration must contain DSL"))?;
    let requests = config
        .initial_requests_with_topic(
            message.task_id.clone(),
            message.trace_id.clone(),
            message.snapshot.params.clone(),
            fallback_topic.as_deref(),
        )
        .map_err(crate::Error::Config)?;
    scheduler
        .init(message.trace_id, message.snapshot, requests)
        .await
        .map_err(crate::Error::Scheduler)
}

pub(super) fn task_initializer<S>(
    scheduler: Arc<S>,
    message: crate::load::Message,
) -> Pin<Box<dyn Future<Output = Result<(), crate::Error>> + Send>>
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
{
    Box::pin(init_task(scheduler, message))
}

pub(super) fn task_initializer_with_topic<S>(
    scheduler: Arc<S>,
    message: crate::load::Message,
    fallback_topic: Option<String>,
) -> Pin<Box<dyn Future<Output = Result<(), crate::Error>> + Send>>
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
{
    Box::pin(init_task_with_topic(scheduler, message, fallback_topic))
}

fn lifecycle_result(
    execution: Result<(), crate::Error>,
    closing: Result<(), crate::Error>,
) -> Result<(), crate::Error> {
    match (execution, closing) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Err(close_error)) => {
            tracing::warn!(error = %close_error, "Engine close failed after execution failed");
            Err(error)
        }
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
    }
}

async fn protect<T>(
    future: impl Future<Output = Result<T, crate::Error>>,
) -> Result<T, crate::Error> {
    AssertUnwindSafe(future)
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| Err(crate::Error::message(panic_message(payload))))
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        format!("engine lifecycle panicked: {message}")
    } else if let Some(message) = payload.downcast_ref::<String>() {
        format!("engine lifecycle panicked: {message}")
    } else {
        "engine lifecycle panicked".to_string()
    }
}

async fn open_while_listening(
    opening: impl Future<Output = Result<(), crate::Error>>,
    shutdown: &mut ShutdownSignal,
) -> Result<Option<bool>, crate::Error> {
    let (opened, shutdown_requested) = complete_while_listening(opening, shutdown).await?;
    Ok(opened.map(|()| shutdown_requested))
}

async fn complete_while_listening<T>(
    stage: impl Future<Output = Result<T, crate::Error>>,
    shutdown: &mut ShutdownSignal,
) -> Result<(Option<T>, bool), crate::Error> {
    tokio::pin!(stage);
    let started = std::sync::atomic::AtomicBool::new(false);
    let tracked = std::future::poll_fn(|context| {
        started.store(true, std::sync::atomic::Ordering::Relaxed);
        stage.as_mut().poll(context)
    });
    tokio::pin!(tracked);

    tokio::select! {
        biased;
        signal = shutdown.as_mut() => {
            // A shutdown signal can fail (for example, when the OS signal
            // listener cannot be installed).  Once the lifecycle stage has
            // been polled, it still owns resources that must be allowed to
            // finish before that error is returned.
            let stage_result = if started.load(std::sync::atomic::Ordering::Relaxed) {
                Some(tracked.await)
            } else {
                None
            };
            match (signal, stage_result) {
                (Err(error), Some(Err(stage_error))) => {
                    tracing::warn!(
                        error = %stage_error,
                        "Engine lifecycle stage failed while handling a shutdown listener error"
                    );
                    Err(error)
                }
                (Err(error), _) => Err(error),
                (Ok(()), Some(result)) => Ok((Some(result?), true)),
                (Ok(()), None) => Ok((None, true)),
            }
        }
        result = &mut tracked => Ok((Some(result?), false)),
    }
}

async fn shutdown_signal() -> Result<(), crate::Error> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .map_err(|error| crate::Error::message(error.to_string()))?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                result.map_err(|error| crate::Error::message(error.to_string()))
            }
            _ = terminate.recv() => Ok(()),
        }
    }

    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map_err(|error| crate::Error::message(error.to_string()))
    }
}

#[cfg(test)]
mod tests;
