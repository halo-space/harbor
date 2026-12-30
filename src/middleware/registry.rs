use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::item::Item;
use crate::middleware::{Error, Middleware, Next, Spec};
use crate::net::{Request, Response};

pub struct Registry {
    middlewares: RwLock<HashMap<String, Arc<dyn Middleware>>>,
    pub(crate) schemas: Arc<crate::item::schema::Store>,
    attachment: Box<dyn crate::item::attachment::AttachmentDownloader>,
    defaults: Vec<Spec>,
    preview: bool,
}

struct Attachment;

impl Middleware for Attachment {
    fn order(&self, hook: &str) -> i32 {
        if hook == "before_item" { 150 } else { 0 }
    }
}

#[derive(Debug)]
pub(crate) enum Output<T> {
    Continue(T),
    Skip { middleware: String },
}

struct Bind {
    spec: Spec,
    middleware: Arc<dyn Middleware>,
    order: i32,
    sequence: usize,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn for_preview(&self) -> Self {
        Self {
            middlewares: RwLock::new(self.read().clone()),
            schemas: self.schemas.clone(),
            attachment: Box::new(crate::item::attachment::Local),
            defaults: self.defaults.clone(),
            preview: true,
        }
    }

    pub fn register<M>(&self, name: impl Into<String>, middleware: M)
    where
        M: Middleware + 'static,
    {
        self.write().insert(name.into(), Arc::new(middleware));
    }

    pub fn with_attachment_downloader<D>(mut self, downloader: D) -> Self
    where
        D: crate::item::attachment::AttachmentDownloader + 'static,
    {
        self.attachment = Box::new(downloader);
        self
    }

    pub(crate) async fn download_item(
        &self,
        mut item: Box<dyn Item>,
        config: &crate::item::attachment::Config,
    ) -> Box<dyn Item> {
        if !config.enabled || item.state().download_fields().is_empty() {
            return item;
        }
        if let Err(error) = config.validate() {
            tracing::error!(item_id = %item.id(), error, "invalid attachment configuration");
            return item;
        }
        for attempt in 0..=config.retry.count {
            let result = tokio::time::timeout(
                std::time::Duration::from_millis(config.timeout),
                self.attachment.download(item.as_ref(), config),
            )
            .await
            .map_err(|_| crate::item::Error::Message("attachment download timed out".to_string()))
            .and_then(|result| result)
            .and_then(|updates| crate::item::attachment::apply(item.as_mut(), updates, config));
            match result {
                Ok(()) => return item,
                Err(error) if attempt < config.retry.count => {
                    let delay = config
                        .retry
                        .backoff
                        .get(attempt)
                        .copied()
                        .or_else(|| config.retry.backoff.last().copied())
                        .unwrap_or_default();
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    tracing::warn!(item_id = %item.id(), attempt = attempt + 1, error = %error, "attachment download failed; retrying");
                }
                Err(error) => {
                    tracing::error!(item_id = %item.id(), error = %error, "attachment download failed after retries");
                    return item;
                }
            }
        }
        item
    }

    pub(crate) async fn before_scheduler(
        &self,
        mut request: Request,
    ) -> Result<Output<Request>, Error> {
        let id = request.id.clone();
        let task_id = request.task_id.clone();
        let trace_id = request.trace_id.clone();
        let node = request.node_key().to_string();
        let topic = request.vals.get("topic").cloned();
        for bind in self.resolve(&request.middlewares, "before_scheduler", true)? {
            request = match bind
                .middleware
                .before_scheduler(request, &bind.spec)
                .await?
            {
                Next::Continue(request) => request,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
            validate_unchanged(
                "before_scheduler",
                "Request",
                [
                    ("id", request.id == id),
                    ("task_id", request.task_id == task_id),
                    ("trace_id", request.trace_id == trace_id),
                    ("node", request.node_key() == node),
                    ("vals.topic", request.vals.get("topic") == topic.as_ref()),
                ],
            )?;
        }

        Ok(Output::Continue(request))
    }

    pub(crate) async fn before_download(
        &self,
        mut request: Request,
    ) -> Result<Output<Request>, Error> {
        let id = request.id.clone();
        let task_id = request.task_id.clone();
        let trace_id = request.trace_id.clone();
        let node = request.node_key().to_string();
        let mode = request.mode.clone();
        let topic = request.vals.get("topic").cloned();
        for bind in self.resolve(&request.middlewares, "before_download", true)? {
            request = match bind.middleware.before_download(request, &bind.spec).await? {
                Next::Continue(request) => request,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
            validate_unchanged(
                "before_download",
                "Request",
                [
                    ("id", request.id == id),
                    ("task_id", request.task_id == task_id),
                    ("trace_id", request.trace_id == trace_id),
                    ("node", request.node_key() == node),
                    ("mode", request.mode == mode),
                    ("vals.topic", request.vals.get("topic") == topic.as_ref()),
                ],
            )?;
        }

        Ok(Output::Continue(request))
    }

    pub(crate) async fn after_download(
        &self,
        mut response: Response,
    ) -> Result<Output<Response>, Error> {
        let topic = response.vals.get("topic").cloned();
        for bind in self.resolve(&response.middlewares, "after_download", true)? {
            response = match bind.middleware.after_download(response, &bind.spec).await? {
                Next::Continue(response) => response,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
            validate_unchanged(
                "after_download",
                "Response",
                [("vals.topic", response.vals.get("topic") == topic.as_ref())],
            )?;
        }

        Ok(Output::Continue(response))
    }

    pub(crate) async fn before_parse(
        &self,
        mut response: Response,
    ) -> Result<Output<Response>, Error> {
        let topic = response.vals.get("topic").cloned();
        for bind in self.resolve(&response.middlewares, "before_parse", true)? {
            response = match bind.middleware.before_parse(response, &bind.spec).await? {
                Next::Continue(response) => response,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
            validate_unchanged(
                "before_parse",
                "Response",
                [("vals.topic", response.vals.get("topic") == topic.as_ref())],
            )?;
        }

        Ok(Output::Continue(response))
    }

    pub(crate) async fn before_item(
        &self,
        mut item: Box<dyn Item>,
        attachment: Option<&crate::item::attachment::Config>,
    ) -> Result<Output<Box<dyn Item>>, Error> {
        let specs = crate::item::middleware_specs(item.as_ref());
        for spec in &specs {
            super::check_item(spec)?;
        }
        for bind in self.resolve(&specs, "before_item", true)? {
            item = match bind.middleware.before_item(item, &bind.spec).await? {
                Next::Continue(item) => item,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
            if bind.spec.name == "download"
                && let Some(config) = attachment
            {
                item = self.download_item(item, config).await;
            }
        }

        Ok(Output::Continue(item))
    }

    pub async fn before_spider(&self, specs: &[Spec]) -> Result<(), Error> {
        for bind in self.resolve(specs, "before_spider", false)? {
            bind.middleware.before_spider(&bind.spec).await?;
        }
        Ok(())
    }

    pub async fn after_spider(&self, specs: &[Spec]) -> Result<(), Error> {
        for bind in self.resolve(specs, "after_spider", false)? {
            bind.middleware.after_spider(&bind.spec).await?;
        }
        Ok(())
    }

    pub async fn error_download(&self, request: &Request, error: &str) -> Result<(), Error> {
        for bind in self.resolve(&request.middlewares, "error_download", false)? {
            bind.middleware
                .error_download(request, error, &bind.spec)
                .await?;
        }
        Ok(())
    }

    pub async fn error_selector(&self, response: &Response, error: &str) -> Result<(), Error> {
        for bind in self.resolve(&response.middlewares, "error_selector", false)? {
            bind.middleware
                .error_selector(response, error, &bind.spec)
                .await?;
        }
        Ok(())
    }

    pub async fn error_parse(&self, response: &Response, error: &str) -> Result<(), Error> {
        for bind in self.resolve(&response.middlewares, "error_parse", false)? {
            bind.middleware
                .error_parse(response, error, &bind.spec)
                .await?;
        }
        Ok(())
    }

    pub async fn error_item(&self, item: &dyn Item, error: &str) -> Result<(), Error> {
        let specs = crate::item::middleware_specs(item);
        for bind in self.resolve(&specs, "error_item", false)? {
            bind.middleware.error_item(item, error, &bind.spec).await?;
        }
        Ok(())
    }

    pub(crate) fn download_retry(
        &self,
        request: &Request,
    ) -> Result<crate::middleware::retry::Policy, Error> {
        let hook = "error_download";
        // An explicit zero budget or skip must also suppress automatic retries.
        if http::Method::from(&request.method).is_idempotent()
            && !request.middlewares.iter().any(|spec| {
                spec.name == "retry" && spec.hook.as_deref().is_none_or(|value| value == hook)
            })
        {
            return crate::middleware::retry::Policy::from_spec(&Spec::new("retry"), hook);
        }
        Self::retry_policy(&request.middlewares, hook)
    }

    pub(crate) fn retry_policy(
        specs: &[Spec],
        hook: &str,
    ) -> Result<crate::middleware::retry::Policy, Error> {
        let retries = specs.iter().filter(|spec| spec.name == "retry");
        let mut active = effective(retries, hook)?.collect::<Vec<_>>();
        active.sort_by_key(|(sequence, spec)| (spec.order.unwrap_or(100), *sequence));

        let mut policy = crate::middleware::retry::Policy::default();
        for (_, spec) in active {
            policy.extend(crate::middleware::retry::Policy::from_spec(spec, hook)?);
        }
        Ok(policy)
    }

    pub(crate) fn check_bindings(&self, specs: &[Spec], hooks: &[&str]) -> Result<(), Error> {
        if specs.is_empty() {
            return Ok(());
        }
        let registered = self.read();
        // Built-in defaults are registered at construction. Do not call user code during validation.
        for &hook in hooks {
            for (_, spec) in effective(specs.iter(), hook)? {
                if !registered.contains_key(&spec.name) {
                    return Err(Error::InvalidConfig {
                        name: spec.name.clone(),
                        message: format!("middleware is not registered for {hook}"),
                    });
                }
            }
        }
        Ok(())
    }

    fn resolve(
        &self,
        specs: &[Spec],
        hook: &'static str,
        include_defaults: bool,
    ) -> Result<impl Iterator<Item = Bind> + use<>, Error> {
        let middlewares = self.read();
        let defaults = if include_defaults {
            self.defaults.as_slice()
        } else {
            &[]
        };
        let mut resolved = Vec::new();
        for (sequence, spec) in effective(defaults.iter().chain(specs), hook)? {
            let middleware = middlewares
                .get(&spec.name)
                .ok_or_else(|| Error::NotRegistered(spec.name.clone()))?;
            if self.preview
                && (matches!(spec.name.as_str(), "download" | "retry" | "dedup")
                    || !middleware.preview(hook, spec))
            {
                continue;
            }
            let order = spec.order.unwrap_or_else(|| middleware.order(hook));
            resolved.push(Bind {
                spec: spec.clone(),
                middleware: middleware.clone(),
                order,
                sequence,
            });
        }
        resolved.sort_by_key(|bind| (bind.order, bind.sequence));

        let chain = resolved.into_iter();
        #[cfg(feature = "runtime-tracing")]
        let chain = chain.inspect(move |bind| crate::trace::data::middleware(hook, &bind.spec));
        Ok(chain)
    }

    fn read(&self) -> RwLockReadGuard<'_, HashMap<String, Arc<dyn Middleware>>> {
        self.middlewares
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, HashMap<String, Arc<dyn Middleware>>> {
        self.middlewares
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn effective<'a>(
    specs: impl Iterator<Item = &'a Spec>,
    hook: &str,
) -> Result<impl Iterator<Item = (usize, &'a Spec)>, Error> {
    let mut active = HashMap::new();
    for (sequence, spec) in specs.enumerate() {
        if spec.hook.as_deref().is_some_and(|value| value != hook) {
            continue;
        }
        crate::middleware::check(spec)?;
        let key = (spec.name.as_str(), spec.key.as_deref());
        if spec.skip {
            active.remove(&key);
        } else {
            active.insert(key, (sequence, spec));
        }
    }
    Ok(active.into_values())
}

pub(crate) fn validates_items(specs: &[Spec]) -> Result<bool, Error> {
    if !specs
        .iter()
        .any(|spec| spec.name == "validate" && spec.skip && spec.key.is_none())
    {
        return Ok(true);
    }
    let validate = Spec::new("validate").hook("before_item");
    let rules = specs.iter().filter(|spec| spec.name == "validate");
    let mut active = effective(std::iter::once(&validate).chain(rules), "before_item")?;
    Ok(active.next().is_some())
}

fn validate_unchanged<const N: usize>(
    hook: &str,
    object: &str,
    fields: [(&'static str, bool); N],
) -> Result<(), Error> {
    if let Some((field, _)) = fields.into_iter().find(|(_, unchanged)| !unchanged) {
        return Err(Error::Message(format!(
            "{hook} middleware must not change {object} {field}"
        )));
    }
    Ok(())
}

impl Default for Registry {
    fn default() -> Self {
        Self::with_schemas(Arc::new(crate::item::schema::Store::new()))
    }
}

impl Registry {
    pub(crate) fn with_schemas(schemas: Arc<crate::item::schema::Store>) -> Self {
        let mut defaults = [
            "before_scheduler",
            "before_download",
            "after_download",
            "before_parse",
            "before_item",
        ]
        .into_iter()
        .map(|hook| Spec::new("validate").hook(hook))
        .collect::<Vec<_>>();
        defaults.push(Spec::new("download").hook("before_item").order(150));
        let registry = Self {
            middlewares: RwLock::new(HashMap::new()),
            schemas: schemas.clone(),
            attachment: Box::new(crate::item::attachment::Local),
            defaults,
            preview: false,
        };
        registry.register(
            "validate",
            crate::middleware::validate::Validate::new(schemas),
        );
        registry.register("download", Attachment);
        registry.register("dedup", crate::middleware::dedup::Memory::default());
        registry.register(
            "rate_limit",
            crate::middleware::rate_limit::Memory::default(),
        );
        registry.register("retry", crate::middleware::retry::Retry);
        registry
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use indexmap::IndexMap;
    use serde_json::Value;

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;

    struct Recorder {
        name: &'static str,
        calls: Arc<Mutex<Vec<String>>>,
    }

    struct AttachmentProbe(Arc<AtomicUsize>);

    struct AttachmentConfigProbe {
        calls: Arc<AtomicUsize>,
        configs: Arc<Mutex<Vec<(u64, u64)>>>,
        size: i64,
    }

    #[async_trait]
    impl crate::item::attachment::AttachmentDownloader for AttachmentProbe {
        async fn download(
            &self,
            item: &dyn Item,
            _config: &crate::item::attachment::Config,
        ) -> Result<crate::item::Values, crate::item::Error> {
            self.0.fetch_add(1, Ordering::SeqCst);
            item.values()
        }
    }

    #[async_trait]
    impl crate::item::attachment::AttachmentDownloader for AttachmentConfigProbe {
        async fn download(
            &self,
            item: &dyn Item,
            config: &crate::item::attachment::Config,
        ) -> Result<crate::item::Values, crate::item::Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.configs
                .lock()
                .unwrap()
                .push((config.timeout, config.max_body_bytes));
            let mut values = item.values()?;
            assert_eq!(values["cover"][0]["url"], "https://example.com/cover.jpg");
            assert_eq!(values["cover"][0]["size"], 0);
            values["cover"][0]["url"] = Value::from("file:///cover.jpg");
            values["cover"][0]["size"] = Value::from(self.size);
            Ok(values)
        }
    }

    fn attachment_item() -> crate::item::Map {
        let mut item = crate::item::Map::new(IndexMap::from([(
            "cover".to_string(),
            serde_json::json!([{
                "src": "https://example.com/cover.jpg",
                "url": "https://example.com/cover.jpg",
                "size": 0
            }]),
        )]));
        item.state_mut().set_download_fields(["cover"]);
        item.state_mut().id_mut().push_str("item-1");
        item
    }

    #[derive(Clone, Copy)]
    enum RequestField {
        Id,
        TaskId,
        TraceId,
        Node,
        Mode,
    }

    struct ChangeRequest(RequestField);

    struct ChangeTransport;

    #[derive(serde::Serialize)]
    struct TestItem {
        #[serde(skip)]
        state: crate::item::State,
        #[serde(skip)]
        middlewares: Vec<Spec>,
    }

    impl Item for TestItem {
        fn from_values(_values: crate::item::Values) -> Result<Self, crate::item::Error> {
            Ok(Self {
                state: crate::item::State::default(),
                middlewares: Vec::new(),
            })
        }

        fn state(&self) -> &crate::item::State {
            &self.state
        }

        fn state_mut(&mut self) -> &mut crate::item::State {
            &mut self.state
        }

        fn middlewares(&self) -> &[Spec] {
            &self.middlewares
        }
    }

    #[async_trait]
    impl Middleware for Recorder {
        async fn before_scheduler(
            &self,
            mut request: Request,
            spec: &Spec,
        ) -> Result<Next<Request>, Error> {
            let name = spec
                .args
                .get("label")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(self.name);
            self.calls.lock().unwrap().push(name.to_string());
            request.headers.try_set(self.name, "called").unwrap();
            Ok(Next::Continue(request))
        }

        async fn error_download(
            &self,
            _request: &Request,
            error: &str,
            _spec: &Spec,
        ) -> Result<(), Error> {
            self.calls.lock().unwrap().push(error.to_string());
            Ok(())
        }
    }

    #[async_trait]
    impl Middleware for ChangeRequest {
        fn order(&self, _hook: &str) -> i32 {
            200
        }

        async fn before_download(
            &self,
            mut request: Request,
            _spec: &Spec,
        ) -> Result<Next<Request>, Error> {
            match self.0 {
                RequestField::Id => request.id = "other-request".to_string(),
                RequestField::TaskId => request.task_id = "other-task".to_string(),
                RequestField::TraceId => request.trace_id = "other-trace".to_string(),
                RequestField::Node => request = request.with_node("other-node"),
                RequestField::Mode => request.mode = crate::net::Mode::Browser,
            }
            Ok(Next::Continue(request))
        }
    }

    #[async_trait]
    impl Middleware for ChangeTransport {
        fn order(&self, _hook: &str) -> i32 {
            200
        }

        async fn before_download(
            &self,
            mut request: Request,
            _spec: &Spec,
        ) -> Result<Next<Request>, Error> {
            request.url = "https://cdn.example.com/article".to_string();
            request.headers.try_set("x-route", "cdn").unwrap();
            Ok(Next::Continue(request))
        }
    }

    fn spec(name: &str, hook: &str) -> Spec {
        Spec {
            name: name.to_string(),
            hook: Some(hook.to_string()),
            ..Spec::default()
        }
    }

    #[tokio::test]
    async fn before_scheduler_preserves_topic_but_allows_business_values() {
        struct Edit;

        #[async_trait]
        impl Middleware for Edit {
            async fn before_scheduler(
                &self,
                mut request: Request,
                spec: &Spec,
            ) -> Result<Next<Request>, Error> {
                match &spec.args["topic"] {
                    Value::Null => {
                        request.vals.remove("topic");
                    }
                    topic => {
                        request.vals.insert("topic".into(), topic.clone());
                    }
                }
                Ok(Next::Continue(request.with_val("page", 2)))
            }
        }

        let registry = Registry::new();
        registry.register("edit", Edit);
        for (original, replacement) in [
            (None, Some("other")),
            (Some("feed"), None),
            (Some("feed"), Some("other")),
            (Some("feed"), Some("feed")),
            (None, None),
        ] {
            let mut request = Request::new("https://example.com").unwrap();
            if let Some(topic) = original {
                request = request.with_val("topic", topic);
            }
            request.middlewares.push(
                spec("edit", "before_scheduler").args(serde_json::json!({"topic": replacement})),
            );
            let result = registry.before_scheduler(request).await;
            if original == replacement {
                let Output::Continue(request) = result.unwrap() else {
                    panic!("ordinary values must not cause a skip");
                };
                assert_eq!(request.vals["page"], 2);
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("vals.topic"));
                assert!(!error.contains("other"));
            }
        }
    }

    #[tokio::test]
    async fn download_and_parse_hooks_cannot_reroute_items() {
        struct Reroute;

        #[async_trait]
        impl Middleware for Reroute {
            async fn before_download(
                &self,
                request: Request,
                _: &Spec,
            ) -> Result<Next<Request>, Error> {
                Ok(Next::Continue(request.with_val("topic", "untrusted")))
            }

            async fn after_download(
                &self,
                mut response: Response,
                _: &Spec,
            ) -> Result<Next<Response>, Error> {
                response.vals.remove("topic");
                Ok(Next::Continue(response))
            }

            async fn before_parse(
                &self,
                mut response: Response,
                _: &Spec,
            ) -> Result<Next<Response>, Error> {
                response
                    .vals
                    .insert("topic".into(), Value::from("untrusted"));
                Ok(Next::Continue(response))
            }
        }

        let registry = Registry::new();
        registry.register("reroute", Reroute);
        for hook in ["before_download", "after_download", "before_parse"] {
            let mut request = Request::new("https://example.com")
                .unwrap()
                .with_middleware(spec("reroute", hook));
            if hook != "before_download" {
                request = request.with_val("topic", "original");
            }
            let error = if hook == "before_download" {
                registry.before_download(request).await.unwrap_err()
            } else {
                let response = Response::new(request, crate::net::StatusCode(200), "ok");
                if hook == "after_download" {
                    registry.after_download(response).await.unwrap_err()
                } else {
                    registry.before_parse(response).await.unwrap_err()
                }
            };
            let message = error.to_string();
            assert!(
                message.contains(hook) && message.contains("vals.topic"),
                "{message}"
            );
            assert!(!message.contains("original") && !message.contains("untrusted"));
        }
    }

    #[tokio::test]
    async fn resolves_in_spec_order_and_applies_skip() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let registry = Registry::new();
        registry.register(
            "first",
            Recorder {
                name: "first",
                calls: calls.clone(),
            },
        );
        registry.register(
            "second",
            Recorder {
                name: "second",
                calls: calls.clone(),
            },
        );

        let mut skipped = spec("unused", "before_scheduler");
        skipped.skip = true;
        let mut request = Request::new("https://example.com").unwrap();
        let mut second = spec("second", "before_scheduler");
        second.order = Some(20);
        second.args = serde_json::json!({"label": "second"});
        let mut first = spec("first", "before_scheduler");
        first.order = Some(10);
        first.args = serde_json::json!({"label": "first"});
        request.middlewares = vec![second, skipped, first, spec("first", "before_download")];

        let Output::Continue(request) = registry.before_scheduler(request).await.unwrap() else {
            panic!("request should continue");
        };

        assert_eq!(calls.lock().unwrap().as_slice(), ["first", "second"]);
        assert_eq!(
            request
                .headers
                .get("first")
                .and_then(|value| value.to_str().ok()),
            Some("called")
        );
        assert_eq!(
            request
                .headers
                .get("second")
                .and_then(|value| value.to_str().ok()),
            Some("called")
        );
    }

    #[tokio::test]
    async fn reports_missing_registration_for_active_spec() {
        let registry = Registry::new();
        let mut request = Request::new("https://example.com").unwrap();
        request.middlewares = vec![spec("missing", "before_scheduler")];

        let error = registry.before_scheduler(request).await.unwrap_err();

        assert!(matches!(error, Error::NotRegistered(name) if name == "missing"));
    }

    #[tokio::test]
    async fn before_download_rejects_request_identity_and_node_changes() {
        for (change, field) in [
            (RequestField::Id, "id"),
            (RequestField::TaskId, "task_id"),
            (RequestField::TraceId, "trace_id"),
            (RequestField::Node, "node"),
            (RequestField::Mode, "mode"),
        ] {
            let registry = Registry::new();
            registry.register("change", ChangeRequest(change));
            let mut request = Request::new("https://example.com").unwrap();
            request.task_id = "task-1".to_string();
            request.trace_id = "trace-1".to_string();
            request.middlewares = vec![spec("change", "before_download")];

            let error = registry.before_download(request).await.unwrap_err();

            assert!(matches!(
                error,
                Error::Message(message)
                    if message == format!(
                        "before_download middleware must not change Request {field}"
                    )
            ));
        }
    }

    #[tokio::test]
    async fn before_download_allows_transport_changes() {
        let registry = Registry::new();
        registry.register("transport", ChangeTransport);
        let mut request = Request::new("https://example.com/article").unwrap();
        let id = request.id.clone();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.middlewares = vec![spec("transport", "before_download")];

        let Output::Continue(request) = registry.before_download(request).await.unwrap() else {
            panic!("request should continue");
        };

        assert_eq!(request.id, id);
        assert_eq!(request.task_id, "task-1");
        assert_eq!(request.trace_id, "trace-1");
        assert_eq!(request.node_key(), "index");
        assert_eq!(request.url, "https://cdn.example.com/article");
        assert_eq!(request.headers.get("x-route").unwrap(), "cdn");
    }

    #[tokio::test]
    async fn rejects_invalid_item_middleware_before_execution() {
        let registry = Registry::new();
        let mut item = TestItem {
            state: crate::item::State::default(),
            middlewares: Vec::new(),
        };
        item.state.middlewares_mut().push(
            Spec::new("validate")
                .hook("before_item")
                .args(serde_json::json!({"required": ["title"]})),
        );

        let error = match registry.before_item(Box::new(item), None).await {
            Ok(_) => panic!("invalid Item middleware must be rejected"),
            Err(error) => error,
        };

        assert!(matches!(error, Error::InvalidConfig { name, .. } if name == "validate"));
    }

    #[tokio::test]
    async fn item_download_has_one_effective_instance() {
        let calls = Arc::new(AtomicUsize::new(0));
        let registry = Registry::new().with_attachment_downloader(AttachmentProbe(calls.clone()));
        let config = crate::item::attachment::Config {
            enabled: true,
            ..Default::default()
        };
        let download = Spec::new("download").hook("before_item");
        for spec in [
            download.clone().key("images"),
            download.clone().key("").skip(),
        ] {
            let mut item = attachment_item();
            item.state_mut().middlewares_mut().push(spec);
            assert!(matches!(
                registry.before_item(Box::new(item), Some(&config)).await,
                Err(Error::InvalidConfig { name, .. }) if name == "download"
            ));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let mut item = attachment_item();
        item.state_mut()
            .middlewares_mut()
            .extend([download.clone().order(110), download.order(125)]);
        let chain = registry
            .resolve(item.state().middlewares(), "before_item", true)
            .unwrap();
        let orders: Vec<_> = chain
            .filter(|bind| bind.spec.name == "download")
            .map(|bind| bind.order)
            .collect();
        assert_eq!(orders, [125]);
        assert!(matches!(
            registry.before_item(Box::new(item), Some(&config)).await,
            Ok(Output::Continue(_))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn download_hook_controls_item_admission_before_calling_the_downloader() {
        struct Gate {
            calls: Arc<AtomicUsize>,
            downloads: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl Middleware for Gate {
            async fn before_item(
                &self,
                item: Box<dyn Item>,
                spec: &Spec,
            ) -> Result<Next<Box<dyn Item>>, Error> {
                assert_eq!(self.downloads.load(Ordering::SeqCst), 0);
                self.calls.fetch_add(1, Ordering::SeqCst);
                match spec.args["result"].as_str() {
                    Some("filter") => Ok(Next::Skip),
                    Some("error") => Err(Error::Message("blocked".into())),
                    _ => Ok(Next::Continue(item)),
                }
            }
        }

        let config = crate::item::attachment::Config {
            enabled: true,
            ..Default::default()
        };
        for case in ["continue", "filter", "error", "skip"] {
            let calls = Arc::new(AtomicUsize::new(0));
            let downloads = Arc::new(AtomicUsize::new(0));
            let registry =
                Registry::new().with_attachment_downloader(AttachmentProbe(downloads.clone()));
            registry.register(
                "download",
                Gate {
                    calls: calls.clone(),
                    downloads: downloads.clone(),
                },
            );
            let mut item = attachment_item();
            let mut spec =
                spec("download", "before_item").args(serde_json::json!({"result": case}));
            spec.skip = case == "skip";
            item.state_mut().middlewares_mut().push(spec);

            let result = registry.before_item(Box::new(item), Some(&config)).await;
            match case {
                "filter" => assert!(
                    matches!(result, Ok(Output::Skip { middleware }) if middleware == "download")
                ),
                "error" => {
                    assert!(matches!(result, Err(Error::Message(message)) if message == "blocked"))
                }
                _ => assert!(matches!(result, Ok(Output::Continue(_)))),
            }
            assert_eq!(calls.load(Ordering::SeqCst), usize::from(case != "skip"));
            assert_eq!(
                downloads.load(Ordering::SeqCst),
                usize::from(case == "continue")
            );
        }
    }

    #[tokio::test]
    async fn custom_attachment_downloader_receives_default_and_overridden_limits() {
        let calls = Arc::new(AtomicUsize::new(0));
        let configs = Arc::new(Mutex::new(Vec::new()));
        let registry = Registry::new().with_attachment_downloader(AttachmentConfigProbe {
            calls: calls.clone(),
            configs: configs.clone(),
            size: 1,
        });

        let default_config = crate::item::attachment::Config {
            enabled: true,
            ..Default::default()
        };
        let Output::Continue(_) = registry
            .before_item(Box::new(attachment_item()), Some(&default_config))
            .await
            .unwrap()
        else {
            panic!("item should continue after attachment download");
        };

        let overridden_config = crate::item::attachment::Config {
            enabled: true,
            timeout: 12_345,
            max_body_bytes: 1_024,
            ..Default::default()
        };
        let Output::Continue(_) = registry
            .before_item(Box::new(attachment_item()), Some(&overridden_config))
            .await
            .unwrap()
        else {
            panic!("item should continue after attachment download");
        };

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            configs.lock().unwrap().as_slice(),
            &[
                (
                    crate::item::attachment::TIMEOUT_MILLIS,
                    crate::item::attachment::MAX_BODY_BYTES
                ),
                (12_345, 1_024)
            ]
        );
    }

    #[tokio::test]
    async fn oversized_custom_attachment_is_retried_and_then_logged() {
        let calls = Arc::new(AtomicUsize::new(0));
        let registry = Registry::new().with_attachment_downloader(AttachmentConfigProbe {
            calls: calls.clone(),
            configs: Arc::new(Mutex::new(Vec::new())),
            size: 5,
        });
        let config = crate::item::attachment::Config {
            enabled: true,
            max_body_bytes: 4,
            retry: crate::item::attachment::Retry {
                count: 1,
                backoff: Vec::new(),
            },
            ..Default::default()
        };

        let Output::Continue(item) = registry
            .before_item(Box::new(attachment_item()), Some(&config))
            .await
            .unwrap()
        else {
            panic!("attachment failure must not fail the Item lifecycle");
        };
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(item.values().unwrap(), attachment_item().values().unwrap());
    }

    #[tokio::test]
    async fn runs_error_hook_for_matching_specs() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let registry = Registry::new();
        registry.register(
            "errors",
            Recorder {
                name: "errors",
                calls: calls.clone(),
            },
        );
        let mut request = Request::new("https://example.com").unwrap();
        request.middlewares = vec![spec("errors", "error_download")];

        registry
            .error_download(&request, "network down")
            .await
            .unwrap();

        assert_eq!(calls.lock().unwrap().as_slice(), ["network down"]);
    }

    #[tokio::test]
    async fn default_validate_can_be_skipped_for_one_hook() {
        let registry = Registry::new();
        let mut request = Request::new("https://example.com").unwrap();
        request.url = "invalid".to_string();

        assert!(matches!(
            registry.before_scheduler(request.clone()).await.unwrap(),
            Output::Skip { .. }
        ));

        request.middlewares = vec![Spec {
            hook: Some("before_scheduler".to_string()),
            name: "validate".to_string(),
            skip: true,
            ..Spec::default()
        }];
        assert!(matches!(
            registry.before_scheduler(request).await.unwrap(),
            Output::Continue(_)
        ));
    }

    #[test]
    fn builtins_keep_the_documented_default_order() {
        assert_eq!(
            crate::middleware::validate::Validate::default().order("before_scheduler"),
            100
        );
        assert_eq!(
            crate::middleware::dedup::Memory::default().order("before_scheduler"),
            400
        );
        assert_eq!(
            crate::middleware::rate_limit::Memory::default().order("before_download"),
            200
        );
        assert_eq!(crate::middleware::retry::Retry.order("error_download"), 100);
        assert_eq!(
            crate::middleware::validate::Validate::default().order("before_item"),
            200
        );
    }
}
