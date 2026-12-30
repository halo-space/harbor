use std::any::Any;

#[cfg(any(feature = "browser", test))]
use harbor::downloader;
use harbor::downloader::Downloader;
use harbor::item::Jsonl;
use harbor::middleware::{self, Spec};
use harbor::scheduler::{Init, Scheduler};
use harbor::{Spider, Tx, engine};

use crate::config::Config;
use crate::rules::{RulesSpider, rules};

pub struct Engine<S = harbor::scheduler::Memory, D = Downloader, P = RulesSpider, O = Jsonl> {
    config: Config,
    engine: engine::Engine<S, D, P, O>,
    #[cfg(feature = "runtime-tracing")]
    tracing: harbor::trace::Tracing,
}

impl Engine<harbor::scheduler::Memory, Downloader, RulesSpider, Jsonl> {
    pub fn new(config: Config) -> Self {
        #[cfg(feature = "browser")]
        let downloader = downloader(&config);
        #[cfg(not(feature = "browser"))]
        let downloader = Downloader::new();
        let engine = engine::Engine::new()
            .with_downloader(downloader)
            .with_store(Jsonl::with_dir(&config.store_dir))
            .with_spider(rules);
        Self {
            config,
            engine,
            #[cfg(feature = "runtime-tracing")]
            tracing: harbor::trace::Tracing::default(),
        }
    }
}

impl<S, D, P, O> Engine<S, D, P, O> {
    pub fn with_scheduler<NextS>(self, scheduler: NextS) -> Engine<NextS, D, P, O> {
        Engine {
            config: self.config,
            engine: self.engine.with_scheduler(scheduler),
            #[cfg(feature = "runtime-tracing")]
            tracing: self.tracing,
        }
    }

    pub fn with_downloader<NextD>(self, downloader: NextD) -> Engine<S, NextD, P, O> {
        Engine {
            config: self.config,
            engine: self.engine.with_downloader(downloader),
            #[cfg(feature = "runtime-tracing")]
            tracing: self.tracing,
        }
    }

    pub fn with_load<L>(self, load: L) -> Self
    where
        L: harbor::load::Load + 'static,
    {
        Self {
            engine: self.engine.with_load(load),
            ..self
        }
    }

    pub fn with_spider<NextP, F>(self, spider: F) -> Engine<S, D, NextP, O>
    where
        F: FnOnce(Tx) -> NextP + Send + 'static,
    {
        Engine {
            config: self.config,
            engine: self.engine.with_spider(spider),
            #[cfg(feature = "runtime-tracing")]
            tracing: self.tracing,
        }
    }

    pub fn with_store<NextO>(self, store: NextO) -> Engine<S, D, P, NextO> {
        Engine {
            config: self.config,
            engine: self.engine.with_store(store),
            #[cfg(feature = "runtime-tracing")]
            tracing: self.tracing,
        }
    }

    /// Selects Request span sampling for this Worker. Sampling is off by default.
    /// Use an OTLP endpoint or install a process-wide fastrace reporter in the application.
    #[cfg(feature = "runtime-tracing")]
    pub fn with_tracing(mut self, tracing: harbor::trace::Tracing) -> Self {
        self.tracing = tracing;
        self
    }

    /// Supplies the provider for AI selectors in dynamically loaded rules.
    #[cfg(feature = "ai")]
    pub fn with_ai(mut self, provider: harbor::ai::OpenAI) -> Self {
        self.engine = self.engine.with_ai(provider);
        self
    }

    pub fn with_topic(self, topic: impl Into<String>) -> Self {
        Self {
            engine: self.engine.with_topic(topic),
            ..self
        }
    }

    pub fn with_middleware<M>(self, name: impl Into<String>, middleware: M) -> Self
    where
        M: middleware::Middleware + 'static,
    {
        Self {
            engine: self.engine.with_middleware(name, middleware),
            ..self
        }
    }

    /// Sets the policy for a new Code trace. Loaded tasks use their DSL instead.
    pub fn with_attachment_config(mut self, config: harbor::item::attachment::Config) -> Self {
        self.engine = self.engine.with_attachment_config(config);
        self
    }

    pub fn with_attachment_downloader<A>(self, downloader: A) -> Self
    where
        A: harbor::item::attachment::AttachmentDownloader + 'static,
    {
        Self {
            engine: self.engine.with_attachment_downloader(downloader),
            ..self
        }
    }

    pub fn with_spider_middleware(self, spec: Spec) -> Self {
        Self {
            engine: self.engine.with_spider_middleware(spec),
            ..self
        }
    }
}

impl<S, D, P, O> Engine<S, D, P, O>
where
    S: Scheduler + Init + 'static,
    D: harbor::downloader::Download + 'static,
    P: Any + Spider + 'static,
    O: harbor::item::Store + 'static,
{
    /// Runs the configured Worker until shutdown, waiting for work when the queue is empty.
    pub async fn run(self) -> Result<(), harbor::Error> {
        // Avoid retaining a partially moved Engine, including space for the Store, across await.
        let Self {
            engine,
            config,
            #[cfg(feature = "runtime-tracing")]
            tracing,
        } = self;
        let mut runtime = engine.build().with_concurrency(config.concurrency);
        #[cfg(feature = "runtime-tracing")]
        {
            runtime = runtime.with_tracing(tracing);
        }
        runtime.start().await
    }
}

#[cfg(feature = "browser")]
fn downloader(config: &Config) -> Downloader {
    let mut browser = downloader::browser::Browser::new();
    if let Some(url) = &config.browser.webdriver_url {
        browser = browser.with_webdriver_url(url.clone());
    }
    if let Some(binary) = &config.browser.binary {
        browser = browser.with_binary(binary.clone());
    }
    browser = browser.with_headless(config.browser.headless);
    Downloader::new().with_browser(browser)
}

#[cfg(test)]
mod tests {
    use super::*;
    use harbor::{Request, Response, harbor::async_trait, item::attachment, load, net, trace};

    struct Page;

    impl downloader::Download for Page {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        fn fetch(
            &self,
            request: Request,
        ) -> impl futures_util::Stream<Item = Result<Response, downloader::Error>> + Send {
            futures_util::stream::once(async move {
                Ok(Response::new(request, net::StatusCode(200), "article"))
            })
        }
    }

    #[tokio::test]
    async fn worker_forwards_attachment_policy_to_the_code_trace() {
        let policy = attachment::Config {
            enabled: true,
            max_body_bytes: 4096,
            ..Default::default()
        };
        let worker = Engine::new(Config::default())
            .with_attachment_config(policy)
            .with_downloader(Page)
            .with_attachment_downloader(attachment::Local);
        let mut runtime = worker.engine.build();
        runtime.idle().await.unwrap();
        let scheduler = runtime.scheduler();
        let ids = scheduler.trace_ids();
        assert_eq!(ids.len(), 1);
        let trace = scheduler.trace(&ids[0]).await.unwrap().unwrap();
        assert!(trace.dsl.is_none());
        let policy = trace.attachment.unwrap();
        assert_eq!(policy["enabled"], true);
        assert_eq!(policy["max_body_bytes"], 4096);
    }

    struct Unread;

    #[async_trait]
    impl load::Load for Unread {
        async fn load(&self) -> Result<Option<load::Message>, load::Error> {
            panic!("configuration must be rejected before calling Load");
        }
    }

    #[tokio::test]
    async fn worker_rejects_attachment_policy_before_consuming_load() {
        let engine = || Engine::new(Config::default());
        let policy = attachment::Config::default();
        for worker in [
            engine()
                .with_attachment_config(policy.clone())
                .with_load(Unread),
            engine().with_load(Unread).with_attachment_config(policy),
        ] {
            let error = worker.run().await.unwrap_err().to_string();
            assert!(error.contains("with_attachment_config"), "{error}");
            assert!(error.contains("spider.attachment"), "{error}");
        }
    }

    #[tokio::test]
    async fn rules_worker_does_not_complete_a_code_trace_without_a_handler() {
        let engine = Engine::new(Config::default()).with_downloader(Page);
        let mut runtime = engine.engine.build();
        let mut request = Request::new("https://example.com/")
            .unwrap()
            .with_requeue_limit(0);
        request.task_id = "code".into();
        request.trace_id = "trace".into();
        runtime
            .scheduler()
            .init("trace".into(), trace::Snapshot::code("code"), vec![request])
            .await
            .unwrap();
        runtime.idle().await.unwrap();
        assert_eq!(runtime.scheduler().done_len(), 0);
        assert_eq!(runtime.scheduler().failed_len(), 1);
        assert!(runtime.scheduler().errors().iter().any(|error| {
            error
                .to_string()
                .contains("Rules Worker cannot parse a code trace")
        }));
    }
}
