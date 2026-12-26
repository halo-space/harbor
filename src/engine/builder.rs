use std::any::Any;
use std::sync::Arc;

use super::runtime::{EVENT_LIMIT, Runtime};
use crate::harbor::tx;
use crate::{config, downloader, engine, harbor, middleware, scheduler};

pub struct Engine<S = scheduler::Memory, D = downloader::Downloader, P = (), O = crate::item::Jsonl>
{
    pub(super) scheduler: S,
    pub(super) downloader: D,
    pub(super) spider: Box<dyn FnOnce(tx::Tx) -> P + Send>,
    pub(super) store: O,
    pub(super) registry: middleware::Registry,
    pub(super) schemas: Arc<crate::item::schema::Store>,
    #[cfg(feature = "ai")]
    pub(super) ai: Option<Arc<crate::ai::OpenAI>>,
    pub(super) middlewares: Vec<middleware::Spec>,
    pub(super) attachment: Option<crate::item::attachment::Config>,
    pub(super) load: Option<Arc<dyn crate::load::Load>>,
    pub(super) topic: Option<String>,
}

impl Engine<scheduler::Memory, downloader::Downloader, (), crate::item::Jsonl> {
    pub fn new() -> Self {
        let schemas = Arc::new(crate::item::schema::Store::new());
        Self {
            scheduler: scheduler::Memory::new(),
            downloader: downloader::Downloader::new(),
            spider: Box::new(|_| ()),
            store: crate::item::Jsonl::new(),
            registry: middleware::Registry::with_schemas(schemas.clone()),
            schemas,
            #[cfg(feature = "ai")]
            ai: None,
            middlewares: Vec::new(),
            attachment: None,
            load: None,
            topic: None,
        }
    }
}

impl Default for Engine<scheduler::Memory, downloader::Downloader, ()> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S, D, P, O> Engine<S, D, P, O> {
    pub fn with_scheduler<NextS>(self, scheduler: NextS) -> Engine<NextS, D, P, O> {
        Engine {
            scheduler,
            downloader: self.downloader,
            spider: self.spider,
            store: self.store,
            registry: self.registry,
            schemas: self.schemas,
            #[cfg(feature = "ai")]
            ai: self.ai,
            middlewares: self.middlewares,
            attachment: self.attachment,
            load: self.load,
            topic: self.topic,
        }
    }

    pub fn with_downloader<NextD>(self, downloader: NextD) -> Engine<S, NextD, P, O> {
        Engine {
            scheduler: self.scheduler,
            downloader,
            spider: self.spider,
            store: self.store,
            registry: self.registry,
            schemas: self.schemas,
            #[cfg(feature = "ai")]
            ai: self.ai,
            middlewares: self.middlewares,
            attachment: self.attachment,
            load: self.load,
            topic: self.topic,
        }
    }

    pub fn with_spider<NextP, F>(self, spider: F) -> Engine<S, D, NextP, O>
    where
        F: FnOnce(tx::Tx) -> NextP + Send + 'static,
    {
        Engine {
            scheduler: self.scheduler,
            downloader: self.downloader,
            spider: Box::new(spider),
            store: self.store,
            registry: self.registry,
            schemas: self.schemas,
            #[cfg(feature = "ai")]
            ai: self.ai,
            middlewares: self.middlewares,
            attachment: self.attachment,
            load: self.load,
            topic: self.topic,
        }
    }

    /// Selects a static configuration instead of a dynamic [`Self::with_load`] source.
    ///
    /// ```compile_fail,E0599
    /// use halo::harbor::{config::Config, engine::Engine, load::Load};
    ///
    /// fn configure(rules: Config, source: impl Load + 'static) {
    ///     Engine::new().with_rules(rules).with_load(source);
    /// }
    /// ```
    pub fn with_rules(self, config: config::Config) -> super::rules::Rules<S, D, P, O> {
        super::rules::Rules {
            engine: self,
            config,
        }
    }

    pub fn with_store<NextO>(self, store: NextO) -> Engine<S, D, P, NextO> {
        Engine {
            scheduler: self.scheduler,
            downloader: self.downloader,
            spider: self.spider,
            store,
            registry: self.registry,
            schemas: self.schemas,
            #[cfg(feature = "ai")]
            ai: self.ai,
            middlewares: self.middlewares,
            attachment: self.attachment,
            load: self.load,
            topic: self.topic,
        }
    }

    /// Loads configurations dynamically. Adding [`Self::with_rules`] afterwards
    /// fails at startup before any configuration is consumed.
    pub fn with_load<L>(mut self, load: L) -> Self
    where
        L: crate::load::Load + 'static,
    {
        self.load = Some(Arc::new(load));
        self
    }

    /// Sets the Item Store topic when the spider has no explicit topic.
    pub fn with_topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    #[cfg(feature = "ai")]
    /// Selects the Worker-local OpenAI provider used by every parsed Response.
    pub fn with_ai(mut self, openai: crate::ai::OpenAI) -> Self {
        self.ai = Some(Arc::new(openai));
        self
    }

    pub(super) fn has_ai(&self) -> bool {
        #[cfg(feature = "ai")]
        {
            self.ai.is_some()
        }
        #[cfg(not(feature = "ai"))]
        {
            false
        }
    }

    pub fn with_middleware<M>(self, name: impl Into<String>, value: M) -> Self
    where
        M: middleware::Middleware + 'static,
    {
        self.registry.register(name, value);
        self
    }

    pub fn with_attachment_downloader<A>(mut self, downloader: A) -> Self
    where
        A: crate::item::attachment::AttachmentDownloader + 'static,
    {
        self.registry = self.registry.with_attachment_downloader(downloader);
        self
    }

    /// Sets attachment policy when creating a Code trace. Rules and Load use
    /// `spider.attachment` in the DSL instead.
    pub fn with_attachment_config(mut self, config: crate::item::attachment::Config) -> Self {
        self.attachment = Some(config);
        self
    }

    pub fn with_spider_middleware(mut self, spec: middleware::Spec) -> Self {
        self.middlewares.push(spec);
        self
    }
}

impl<S, D, P, O> Engine<S, D, P, O>
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
    D: downloader::Download + 'static,
    P: Any + harbor::Spider + 'static,
    O: crate::item::Store + 'static,
{
    pub fn build(mut self) -> Runtime<S, D, engine::executor::Executor<P>, engine::code::Init, O> {
        let start = self.load.is_none() && self.scheduler.initializes_run();
        let attachment = self.attachment.take();
        let topic = self.topic.clone();
        self.assemble(|spider, _| {
            let trace = start.then(|| {
                let task_id = spider.name().to_string();
                let trace_id = crate::trace::next_id();
                let topic = topic.unwrap_or_else(|| task_id.clone());
                spider
                    .tx()
                    .set_trace(task_id.clone(), trace_id.clone(), topic);
                (task_id, trace_id)
            });
            engine::code::Init::new(trace, attachment)
        })
    }

    pub(super) fn assemble<I>(
        self,
        init: impl FnOnce(&P, &Arc<middleware::Registry>) -> I,
    ) -> Runtime<S, D, engine::executor::Executor<P>, I, O> {
        let (tx, events) = tx::channel(EVENT_LIMIT);
        let has_ai = self.has_ai();
        let spider = Arc::new((self.spider)(tx));
        let registry = Arc::new(self.registry);
        let init = init(&spider, &registry);
        let load = super::load::bind(
            self.load,
            self.topic,
            &spider,
            &self.schemas,
            has_ai,
            &registry,
        );
        let executor = engine::executor::Executor::new(
            spider,
            self.schemas,
            #[cfg(feature = "ai")]
            self.ai,
        );

        Runtime::new(super::runtime::Setup {
            scheduler: self.scheduler,
            downloader: self.downloader,
            executor,
            store: self.store,
            events,
            registry,
            middlewares: self.middlewares,
            load,
        })
        .with_init(init)
    }
}
