use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::FutureExt;
use kameo::actor::Spawn;

use crate::harbor::tx::{Event, Events};
use crate::{downloader, engine, middleware, scheduler};

/// Initial request concurrency, configurable with [`Runtime::with_concurrency`].
pub const CONCURRENCY: usize = 16;
/// Initial event capacity, configurable with [`Runtime::with_event_limit`].
pub const EVENT_LIMIT: usize = 32;
pub const IDLE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
type ShutdownSignal = Pin<Box<dyn Future<Output = Result<(), crate::Error>> + Send>>;

pub(super) struct Setup<S, D, E, O> {
    pub(super) scheduler: S,
    pub(super) downloader: D,
    pub(super) executor: E,
    pub(super) store: O,
    pub(super) events: Events,
    pub(super) registry: Arc<middleware::Registry>,
    pub(super) middlewares: Vec<middleware::Spec>,
    pub(super) load: Option<engine::load::Loader<S>>,
}

pub struct Runtime<S, D, E, N = engine::NoInit, O = crate::item::Jsonl> {
    scheduler: Arc<S>,
    downloader: Arc<D>,
    executor: Arc<E>,
    store: Arc<O>,
    events: Option<Events>,
    registry: Arc<middleware::Registry>,
    middlewares: Arc<Vec<middleware::Spec>>,
    load: Option<engine::load::Loader<S>>,
    concurrency: usize,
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
            registry: setup.registry,
            middlewares: Arc::new(setup.middlewares),
            load: setup.load,
            concurrency: CONCURRENCY,
            event_limit: EVENT_LIMIT,
            idle_interval: IDLE_INTERVAL,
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
            concurrency: self.concurrency,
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
        self.init.validate()?;
        #[cfg(feature = "runtime-tracing")]
        self.tracing.open();
        for spec in self.middlewares.iter() {
            middleware::check_spider(spec).map_err(crate::Error::Middleware)?;
        }
        self.registry
            .check_bindings(&self.middlewares, middleware::SPIDER_HOOKS)
            .map_err(crate::Error::Middleware)?;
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
        // Keep the full lifecycle out of the caller's future, including direct Runtime users.
        Box::pin(self.start_with_shutdown(exit_when_idle, &mut shutdown)).await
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
        #[cfg(feature = "runtime-tracing")]
        self.tracing.flush().await;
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
        // Rules initialization holds the snapshot and starting requests across awaits.
        let init = Box::pin(self.init.init(self.scheduler.clone()));
        #[cfg(feature = "runtime-tracing")]
        let root = self
            .init
            .identity()
            .map_or_else(fastrace::Span::noop, |(task, trace)| {
                self.tracing.root(task, trace)
            });
        #[cfg(feature = "runtime-tracing")]
        let init = self.tracing.scope(
            fastrace::Span::enter_with_parent("scheduler.init", &root),
            init,
        );
        let init = self.registry.schemas.clone().scope(init);
        let (init, shutdown_requested) = complete_while_listening(protect(init), shutdown).await?;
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
                self.idle_interval,
                self.tracing.clone(),
                exit_when_idle,
            ),
        );
        #[cfg(feature = "runtime-tracing")]
        let actor = {
            let mut actor = actor;
            actor.config.startup = (init == engine::init::Output::Start).then_some(root);
            actor
        };
        let claims = actor.claims.clone();
        let mut stopped_claims = claims.subscribe();
        let prepared =
            engine::actor::Engine::<S, D, E, O>::prepare_with_mailbox(kameo::mailbox::unbounded());
        let actor_ref = prepared.actor_ref().clone();
        events.bind(actor_ref.clone().reply_recipient::<Event>())?;
        let mut handle = prepared.spawn((actor, init));
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let mut loading = self
            .load
            .take()
            .map(|load| load(self.scheduler.clone(), stopped, self.tracing.clone()));
        let mut failure = None;
        let actor_result = loop {
            tokio::select! {
                result = &mut handle => break Some(result),
                _ = stopped_claims.changed() => break None,
                signal = shutdown.as_mut() => {
                    failure = signal.err();
                    break None;
                }
                Some(result) = async {
                    match loading.as_mut() {
                        Some(task) => Some(task.await),
                        None => std::future::pending().await,
                    }
                } => {
                    loading = None;
                    if let Err(error) = result {
                        failure = Some(crate::Error::message(format!("task loader failed: {error}")));
                        break None;
                    }
                }
            }
        };
        // Fence new reads and claim retries before the Actor processes its shutdown message.
        claims.stop();
        let _ = stop.send(());
        let result = match actor_result {
            Some(result) => result,
            None => {
                if let Err(error) = actor_ref.tell(engine::actor::Shutdown).await {
                    tracing::debug!(%error, "Engine Actor stopped before shutdown was delivered");
                }
                handle.await
            }
        };
        if let Some(task) = loading {
            task.await
                .map_err(|error| crate::Error::message(format!("task loader failed: {error}")))?;
        }
        if let Some(error) = failure {
            return Err(error);
        }
        let (actor, reason) = result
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
        if self.event_limit == 0 {
            return Err(crate::Error::message("Event limit must be positive"));
        }
        if self.idle_interval.is_zero() {
            return Err(crate::Error::message("Idle interval must be positive"));
        }
        Ok(())
    }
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
