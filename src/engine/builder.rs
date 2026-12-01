use std::any::Any;
use std::sync::Arc;

use super::runtime::{MAX_EVENTS, Runtime};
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
            ai: self.ai,
            middlewares: self.middlewares,
            attachment: self.attachment,
            load: self.load,
            topic: self.topic,
        }
    }

    pub fn with_rules(self, config: config::Config) -> super::rules::Rules<S, D, P, O> {
        super::rules::Rules {
            scheduler: self.scheduler,
            downloader: self.downloader,
            spider: self.spider,
            store: self.store,
            config,
            registry: self.registry,
            schemas: self.schemas,
            ai: self.ai,
            middlewares: self.middlewares,
            load: self.load,
            topic: self.topic,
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
            ai: self.ai,
            middlewares: self.middlewares,
            attachment: self.attachment,
            load: self.load,
            topic: self.topic,
        }
    }

    pub fn with_load<L>(mut self, load: L) -> Self
    where
        L: crate::load::Load + 'static,
    {
        self.load = Some(Arc::new(load));
        self
    }

    /// Sets the fallback Item Store topic for code-mode spiders.
    pub fn with_topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    /// Selects the Worker-local OpenAI provider used by every parsed Response.
    pub fn with_ai(mut self, openai: crate::ai::OpenAI) -> Self {
        self.ai = Some(Arc::new(openai));
        self
    }

    pub fn with_middleware<M>(self, name: impl Into<String>, value: M) -> Self
    where
        M: middleware::Middleware + 'static,
    {
        self.registry.register(name, value);
        self
    }

    pub fn with_attachment_downloader<A>(self, downloader: A) -> Self
    where
        A: crate::item::attachment::AttachmentDownloader + 'static,
    {
        self.registry.register_attachment(downloader);
        self
    }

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
    pub fn build(self) -> Runtime<S, D, engine::executor::Executor<P>, engine::code::Init, O> {
        let (tx, events) = tx::channel(MAX_EVENTS);
        let spider = (self.spider)(tx);
        let run_init = (self.load.is_none() && self.scheduler.initializes_run()).then(|| {
            let task_id = spider.name().to_string();
            let trace_id = crate::trace::next_id();
            let topic = self
                .topic
                .clone()
                .unwrap_or_else(|| spider.name().to_string());
            spider
                .tx()
                .set_trace(task_id.clone(), trace_id.clone(), topic);
            (task_id, trace_id, self.attachment.clone())
        });
        let executor = engine::executor::Executor::new(Arc::new(spider), self.schemas, self.ai);
        let task_initializer = self.load.as_ref().map(|_| {
            Arc::new(super::runtime::task_initializer::<S>) as super::runtime::TaskInitializer<S>
        });

        Runtime::new(super::runtime::Setup {
            scheduler: self.scheduler,
            downloader: self.downloader,
            executor,
            store: self.store,
            events,
            registry: self.registry,
            middlewares: self.middlewares,
            load: self.load,
            load_validator: None,
            task_initializer,
        })
        .with_init(engine::code::Init::new(run_init))
    }
}
