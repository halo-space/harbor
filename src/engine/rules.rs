use std::sync::Arc;

use crate::harbor::tx;
use crate::{config, downloader, harbor, middleware, scheduler};

/// Rules 模式装配完成后的 Engine 类型。
pub type Runtime<S, D, P, O = crate::item::Jsonl> =
    super::runtime::Runtime<S, D, super::executor::Executor<P>, Init, O>;

#[doc(hidden)]
pub mod executor;

pub struct Rules<S, D, P, O = crate::item::Jsonl> {
    pub(super) engine: super::Engine<S, D, P, O>,
    pub(super) config: config::Config,
}

impl<S, D, P, O> Rules<S, D, P, O> {
    pub fn with_spider<NextP, F>(self, spider: F) -> Rules<S, D, NextP, O>
    where
        F: FnOnce(tx::Tx) -> NextP + Send + 'static,
    {
        Rules {
            engine: self.engine.with_spider(spider),
            config: self.config,
        }
    }

    pub fn with_scheduler<NextS>(self, scheduler: NextS) -> Rules<NextS, D, P, O> {
        Rules {
            engine: self.engine.with_scheduler(scheduler),
            config: self.config,
        }
    }

    pub fn with_downloader<NextD>(self, downloader: NextD) -> Rules<S, NextD, P, O> {
        Rules {
            engine: self.engine.with_downloader(downloader),
            config: self.config,
        }
    }

    pub fn with_store<NextO>(self, store: NextO) -> Rules<S, D, P, NextO> {
        Rules {
            engine: self.engine.with_store(store),
            config: self.config,
        }
    }

    #[cfg(feature = "ai")]
    /// Selects the Worker-local OpenAI provider used by every parsed Response.
    pub fn with_ai(mut self, openai: crate::ai::OpenAI) -> Self {
        self.engine = self.engine.with_ai(openai);
        self
    }

    /// A dynamic source and a static Rules configuration cannot be used together.
    pub fn with_load<L>(mut self, load: L) -> Self
    where
        L: crate::load::Load + 'static,
    {
        self.engine = self.engine.with_load(load);
        self
    }

    /// Sets the fallback Item Store topic when the DSL does not define one.
    pub fn with_topic(mut self, topic: impl Into<String>) -> Self {
        self.engine = self.engine.with_topic(topic);
        self
    }

    pub fn with_middleware<M>(mut self, name: impl Into<String>, value: M) -> Self
    where
        M: middleware::Middleware + 'static,
    {
        self.engine = self.engine.with_middleware(name, value);
        self
    }

    pub fn with_attachment_downloader<A>(mut self, downloader: A) -> Self
    where
        A: crate::item::attachment::AttachmentDownloader + 'static,
    {
        self.engine = self.engine.with_attachment_downloader(downloader);
        self
    }

    pub fn with_spider_middleware(mut self, spec: middleware::Spec) -> Self {
        self.engine = self.engine.with_spider_middleware(spec);
        self
    }
}

impl<S, D, P, O> Rules<S, D, P, O>
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
    D: downloader::Download + 'static,
    P: std::any::Any + harbor::Spider + 'static,
    O: crate::item::Store + 'static,
{
    pub fn build(self) -> Runtime<S, D, P, O> {
        let Self {
            mut engine,
            mut config,
        } = self;
        let conflict = if engine.load.take().is_some() {
            Some("with_rules and with_load cannot be used together")
        } else if engine.attachment.is_some() {
            Some("with_attachment_config and with_rules conflict; use spider.attachment in the DSL")
        } else {
            None
        };
        if config.spider.topic.is_none() {
            config.spider.topic = engine.topic.take();
        }
        let has_ai = engine.has_ai();
        let schemas = engine.schemas.clone();
        engine.assemble(|spider| {
            let validation_error = conflict
                .map(str::to_owned)
                .or_else(|| validate_ai(&config, has_ai))
                .or_else(|| validate_item_functions(spider, &config));
            Init {
                trace_id: config.next_trace_id(),
                config: Arc::new(config),
                schemas,
                validation_error,
            }
        })
    }
}

fn validate_ai(config: &config::Config, has_ai: bool) -> Option<String> {
    if has_ai || !cfg!(feature = "ai") {
        return None;
    }
    let uses_ai = config.graph.nodes.values().any(|node| {
        node.fields.values().any(|field| {
            field
                .extractors
                .iter()
                .any(|extractor| matches!(extractor, crate::graph::rules::Extractor::Ai { .. }))
        })
    });
    uses_ai.then_some("Rules config uses an AI extractor but Engine has no AI provider".to_string())
}

fn validate_item_functions<P>(spider: &P, config: &config::Config) -> Option<String>
where
    P: harbor::Spider,
{
    for edge in &config.graph.edges {
        if !matches!(edge.kind, crate::graph::edge::Kind::Item) {
            continue;
        }
        let name = edge.function.as_deref().unwrap_or("item");
        if spider.item_fn(name).is_none() {
            return Some(format!(
                "Rules item function is not registered: spider={}, node={}, fn={name}",
                spider.name(),
                edge.from,
            ));
        }
    }
    None
}

pub(super) fn validate_loaded_message<'a, P>(
    message: &'a crate::load::Message,
    spider: &P,
    has_ai: bool,
    schemas: &crate::item::schema::Store,
) -> Result<&'a config::Config, crate::Error>
where
    P: harbor::Spider,
{
    message
        .validate()
        .map_err(|error| crate::Error::message(error.to_string()))?;
    let config = message
        .snapshot
        .dsl
        .as_ref()
        .ok_or_else(|| crate::Error::message("loaded task configuration must contain DSL"))?;
    if let Some(error) = validate_ai(config, has_ai) {
        return Err(crate::Error::message(error));
    }
    if let Some(error) = validate_item_functions(spider, config) {
        return Err(crate::Error::message(error));
    }
    if let Some(item) = &config.item {
        schemas.register(&item.schema).map_err(crate::Error::Item)?;
    }
    Ok(config)
}

#[doc(hidden)]
pub struct Init {
    config: Arc<config::Config>,
    trace_id: String,
    schemas: Arc<crate::item::schema::Store>,
    validation_error: Option<String>,
}

impl<S> super::init::Init<S> for Init
where
    S: scheduler::Scheduler + scheduler::Init + 'static,
{
    fn validate(&self) -> Result<(), crate::Error> {
        if let Some(error) = &self.validation_error {
            return Err(crate::Error::message(error.clone()));
        }
        Ok(())
    }

    async fn init(&self, scheduler: Arc<S>) -> Result<super::init::Output, crate::Error> {
        if let Some(item) = &self.config.item {
            self.schemas
                .register(&item.schema)
                .map_err(crate::Error::Item)?;
        }
        let snapshot = crate::trace::Snapshot::rules(
            self.config.spider.name.clone(),
            self.config.as_ref().clone(),
        );
        let requests = self
            .config
            .initial_requests(
                self.config.spider.name.clone(),
                self.trace_id.clone(),
                Default::default(),
            )
            .map_err(crate::Error::Config)?;
        scheduler
            .init(self.trace_id.clone(), snapshot, requests)
            .await
            .map_err(crate::Error::Scheduler)?;
        Ok(super::init::Output::Consume)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net;

    struct ValidationSpider {
        tx: crate::harbor::tx::Tx,
    }

    impl harbor::Spider for ValidationSpider {
        type Item = crate::item::Map;

        fn name(&self) -> &str {
            "validation"
        }

        fn tx(&self) -> &crate::harbor::tx::Tx {
            &self.tx
        }

        async fn index(&self, _response: net::Response) -> Result<(), crate::Error> {
            Ok(())
        }
    }

    fn validation_spider() -> ValidationSpider {
        let (tx, _) = crate::harbor::tx::channel(super::super::runtime::EVENT_LIMIT);
        ValidationSpider { tx }
    }

    struct Unread;

    #[async_trait::async_trait]
    impl crate::load::Load for Unread {
        async fn load(&self) -> Result<Option<crate::load::Message>, crate::load::Error> {
            panic!("invalid startup settings must not consume a configuration");
        }
    }

    #[tokio::test]
    async fn rules_reject_code_attachment_config_even_without_dsl_settings() {
        use crate::engine::load::tests::message;
        use crate::item::attachment::Config;

        for enabled in [None, Some(false), Some(true)] {
            let mut rules = message("static").snapshot.dsl.unwrap();
            rules.spider.attachment = enabled.map(|enabled| Config {
                enabled,
                ..Config::default()
            });
            let mut runtime = crate::engine::Engine::new()
                .with_spider(|tx| ValidationSpider { tx })
                .with_attachment_config(Config::default())
                .with_rules(rules)
                .build();
            let error = runtime.idle().await.unwrap_err().to_string();
            assert!(error.contains("with_attachment_config"), "{error}");
            assert!(error.contains("spider.attachment"), "{error}");
            assert_eq!(runtime.scheduler().trace_len(), 0);
            assert_eq!(runtime.scheduler().queued_len(), 0);
        }
    }

    #[tokio::test]
    async fn load_rejects_code_attachment_config_before_reading() {
        let config = crate::item::attachment::Config {
            enabled: true,
            ..Default::default()
        };
        for load_first in [false, true] {
            let engine = crate::engine::Engine::new().with_spider(|tx| ValidationSpider { tx });
            let mut runtime = if load_first {
                engine
                    .with_load(Unread)
                    .with_attachment_config(config.clone())
            } else {
                engine
                    .with_attachment_config(config.clone())
                    .with_load(Unread)
            }
            .build();
            let error = runtime.idle().await.unwrap_err().to_string();
            assert!(error.contains("with_attachment_config"), "{error}");
            assert!(error.contains("with_load"), "{error}");
            assert_eq!(runtime.scheduler().trace_len(), 0);
        }
    }

    #[test]
    fn loaded_rules_reject_a_second_attachment_source() {
        let mut message = crate::engine::load::tests::message("mixed");
        message.snapshot.attachment = Some(serde_json::json!({"enabled": true}));
        let error = message.validate().unwrap_err().to_string();
        assert!(error.contains("spider.attachment"), "{error}");
    }

    #[tokio::test]
    async fn invalid_spider_hooks_fail_before_consuming_configuration() {
        for hook in ["before_download", "before_spidr"] {
            let runtime = crate::engine::Engine::new()
                .with_spider(|tx| ValidationSpider { tx })
                .with_spider_middleware(crate::middleware::Spec::new("custom").hook(hook))
                .with_load(Unread)
                .build();
            let error = runtime.open().await.unwrap_err();
            assert!(matches!(error, crate::Error::Middleware(_)));
            assert!(error.to_string().contains(hook), "{error}");
            assert_eq!(runtime.scheduler().trace_len(), 0);
        }
    }

    #[tokio::test]
    async fn conflicting_sources_fail_before_consuming_either_source() {
        use crate::engine::load::tests::message;

        for rules_first in [false, true] {
            let engine = crate::engine::Engine::new().with_spider(|tx| ValidationSpider { tx });
            let config = message("static").snapshot.dsl.unwrap();
            let mut runtime = if rules_first {
                engine.with_rules(config).with_load(Unread)
            } else {
                engine.with_load(Unread).with_rules(config)
            }
            .build();
            let error = runtime.idle().await.unwrap_err();
            assert!(
                error.to_string().contains("with_rules and with_load"),
                "{error}"
            );
            assert_eq!(runtime.scheduler().trace_len(), 0);
            assert_eq!(runtime.scheduler().queued_len(), 0);
        }
    }

    #[cfg(feature = "ai")]
    #[test]
    fn loaded_rules_require_the_worker_ai_provider_before_scheduler_init() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: ai-task
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index:
      fields:
        title:
          extractors:
            - {kind: ai, expr: "extract title"}
  edges: []
"#,
        )
        .unwrap();
        let message = crate::load::Message::new(
            "ai-task",
            "trace-ai",
            crate::trace::Snapshot::rules("ai-task", config),
        );

        let error = validate_loaded_message(
            &message,
            &validation_spider(),
            false,
            &crate::item::schema::Store::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("no AI provider"));
    }

    #[test]
    fn loaded_rules_require_registered_item_functions_before_scheduler_init() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: item-task
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index: {}
  edges:
    - from: index
      kind: item
      fn: persist
item:
  schema:
    fields:
      title: {type: string}
"#,
        )
        .unwrap();
        let message = crate::load::Message::new(
            "item-task",
            "trace-item",
            crate::trace::Snapshot::rules("item-task", config),
        );

        let error = validate_loaded_message(
            &message,
            &validation_spider(),
            false,
            &crate::item::schema::Store::new(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("not registered"));
    }
}
