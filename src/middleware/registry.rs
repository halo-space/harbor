use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::item::Item;
use crate::middleware::{Error, Middleware, Next, Spec};
use crate::net::{Request, Response};

pub struct Registry {
    middlewares: RwLock<HashMap<String, Arc<dyn Middleware>>>,
    attachment: RwLock<Arc<dyn crate::item::attachment::AttachmentDownloader>>,
    defaults: Vec<Spec>,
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

    pub fn register<M>(&self, name: impl Into<String>, middleware: M)
    where
        M: Middleware + 'static,
    {
        self.write().insert(name.into(), Arc::new(middleware));
    }

    pub fn register_attachment<D>(&self, downloader: D)
    where
        D: crate::item::attachment::AttachmentDownloader + 'static,
    {
        *self
            .attachment
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(downloader);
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
        let downloader = self
            .attachment
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for attempt in 0..=config.retry.count {
            let result = tokio::time::timeout(
                std::time::Duration::from_millis(config.timeout),
                downloader.download(item.as_mut(), config),
            )
            .await
            .map_err(|_| crate::item::Error::Message("attachment download timed out".to_string()))
            .and_then(|result| result)
            .and_then(|()| validate_attachment_sizes(item.as_ref(), config));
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
                [
                    ("id", request.id == id),
                    ("task_id", request.task_id == task_id),
                    ("trace_id", request.trace_id == trace_id),
                    ("node", request.node_key() == node),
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
                [
                    ("id", request.id == id),
                    ("task_id", request.task_id == task_id),
                    ("trace_id", request.trace_id == trace_id),
                    ("node", request.node_key() == node),
                    ("mode", request.mode == mode),
                ],
            )?;
        }

        Ok(Output::Continue(request))
    }

    pub(crate) async fn after_download(
        &self,
        mut response: Response,
    ) -> Result<Output<Response>, Error> {
        for bind in self.resolve(&response.middlewares, "after_download", true)? {
            response = match bind.middleware.after_download(response, &bind.spec).await? {
                Next::Continue(response) => response,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
        }

        Ok(Output::Continue(response))
    }

    pub(crate) async fn before_parse(
        &self,
        mut response: Response,
    ) -> Result<Output<Response>, Error> {
        for bind in self.resolve(&response.middlewares, "before_parse", true)? {
            response = match bind.middleware.before_parse(response, &bind.spec).await? {
                Next::Continue(response) => response,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
        }

        Ok(Output::Continue(response))
    }

    pub(crate) async fn before_item(
        &self,
        mut item: Box<dyn Item>,
        attachment: Option<&crate::item::attachment::Config>,
    ) -> Result<Output<Box<dyn Item>>, Error> {
        let specs = crate::item::middleware_specs(item.as_ref());
        for bind in self.resolve(&specs, "before_item", true)? {
            if bind.spec.name == "download" {
                if let Some(config) = attachment {
                    item = self.download_item(item, config).await;
                }
                continue;
            }
            item = match bind.middleware.before_item(item, &bind.spec).await? {
                Next::Continue(item) => item,
                Next::Skip => {
                    return Ok(Output::Skip {
                        middleware: bind.spec.name,
                    });
                }
            };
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

    pub(crate) fn retry_policy(
        &self,
        specs: &[Spec],
        hook: &str,
    ) -> Result<crate::middleware::retry::Policy, Error> {
        let mut effective = HashMap::<Option<String>, (usize, Spec)>::new();
        for (sequence, spec) in specs.iter().enumerate() {
            if spec.name != "retry" || spec.hook.as_deref().is_some_and(|value| value != hook) {
                continue;
            }
            crate::middleware::check(spec)?;
            if spec.skip {
                effective.remove(&spec.key);
            } else {
                effective.insert(spec.key.clone(), (sequence, spec.clone()));
            }
        }
        let mut effective = effective.into_values().collect::<Vec<_>>();
        effective.sort_by_key(|(sequence, spec)| (spec.order.unwrap_or(100), *sequence));

        let mut policy = crate::middleware::retry::Policy::default();
        for (_, spec) in effective {
            policy.extend(crate::middleware::retry::Policy::from_spec(&spec)?);
        }
        Ok(policy)
    }

    fn resolve(
        &self,
        specs: &[Spec],
        hook: &str,
        include_defaults: bool,
    ) -> Result<Vec<Bind>, Error> {
        let middlewares = self.read();
        let mut effective = HashMap::<(String, Option<String>), (usize, Spec)>::new();

        let defaults = if include_defaults {
            self.defaults.as_slice()
        } else {
            &[]
        };
        for (sequence, spec) in defaults.iter().chain(specs).enumerate() {
            if spec.hook.as_deref().is_some_and(|value| value != hook) {
                continue;
            }

            crate::middleware::check(spec)?;

            let key = (spec.name.clone(), spec.key.clone());
            if spec.skip {
                effective.remove(&key);
            } else {
                effective.insert(key, (sequence, spec.clone()));
            }
        }

        let mut resolved = effective
            .into_values()
            .map(|(sequence, spec)| {
                let middleware = middlewares
                    .get(&spec.name)
                    .cloned()
                    .ok_or_else(|| Error::NotRegistered(spec.name.clone()))?;
                let order = spec.order.unwrap_or_else(|| middleware.order(hook));
                Ok(Bind {
                    spec,
                    middleware,
                    order,
                    sequence,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        resolved.sort_by_key(|bind| (bind.order, bind.sequence));

        Ok(resolved)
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

fn validate_attachment_sizes(
    item: &dyn Item,
    config: &crate::item::attachment::Config,
) -> Result<(), crate::item::Error> {
    let values = item.values()?;
    for field in item.state().download_fields() {
        let Some(serde_json::Value::Array(media)) = values.get(field) else {
            continue;
        };
        for value in media {
            let Some(object) = value.as_object() else {
                continue;
            };
            let has_source = object
                .get("src")
                .or_else(|| object.get("url"))
                .and_then(serde_json::Value::as_str)
                .is_some_and(|source| !source.is_empty());
            if !has_source {
                continue;
            }
            let Some(size) = object.get("size").and_then(serde_json::Value::as_i64) else {
                return Err(crate::item::Error::Message(format!(
                    "attachment size for {field} is missing"
                )));
            };
            if size < 0 || size as u64 > config.max_body_bytes {
                return Err(crate::item::Error::Message(format!(
                    "attachment size for {field} exceeds {} bytes",
                    config.max_body_bytes
                )));
            }
        }
    }
    Ok(())
}

fn validate_unchanged<const N: usize>(
    hook: &str,
    fields: [(&'static str, bool); N],
) -> Result<(), Error> {
    if let Some((field, _)) = fields.into_iter().find(|(_, unchanged)| !unchanged) {
        return Err(Error::Message(format!(
            "{hook} middleware must not change Request {field}"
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
            attachment: RwLock::new(Arc::new(crate::item::attachment::Local)),
            defaults,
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

    impl crate::item::attachment::AttachmentDownloader for AttachmentProbe {
        fn download<'a>(
            &'a self,
            _item: &'a mut dyn Item,
            _config: &'a crate::item::attachment::Config,
        ) -> crate::item::attachment::BoxFuture<'a, Result<(), crate::item::Error>> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
    }

    impl crate::item::attachment::AttachmentDownloader for AttachmentConfigProbe {
        fn download<'a>(
            &'a self,
            item: &'a mut dyn Item,
            config: &'a crate::item::attachment::Config,
        ) -> crate::item::attachment::BoxFuture<'a, Result<(), crate::item::Error>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.configs
                    .lock()
                    .unwrap()
                    .push((config.timeout, config.max_body_bytes));
                let mut values = item.values()?;
                if let Some(Value::Array(media)) = values.get_mut("cover") {
                    for value in media {
                        if let Some(object) = value.as_object_mut() {
                            object.insert("size".to_string(), Value::from(self.size));
                        }
                    }
                }
                item.replace_values(values)
            })
        }
    }

    fn attachment_item() -> crate::item::Map {
        let mut item = crate::item::Map::new(IndexMap::from([(
            "cover".to_string(),
            serde_json::json!([{"src": "https://example.com/cover.jpg"}]),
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

    impl Middleware for Recorder {
        fn before_scheduler<'a>(
            &'a self,
            mut request: Request,
            spec: &'a Spec,
        ) -> crate::middleware::BoxFuture<'a, Next<Request>> {
            Box::pin(async move {
                let name = spec
                    .args
                    .get("label")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(self.name);
                self.calls.lock().unwrap().push(name.to_string());
                request.headers.try_set(self.name, "called").unwrap();
                Ok(Next::Continue(request))
            })
        }

        fn error_download<'a>(
            &'a self,
            _request: &'a Request,
            error: &'a str,
            _spec: &'a Spec,
        ) -> crate::middleware::BoxFuture<'a, ()> {
            Box::pin(async move {
                self.calls.lock().unwrap().push(error.to_string());
                Ok(())
            })
        }
    }

    impl Middleware for ChangeRequest {
        fn order(&self, _hook: &str) -> i32 {
            200
        }

        fn before_download<'a>(
            &'a self,
            mut request: Request,
            _spec: &'a Spec,
        ) -> crate::middleware::BoxFuture<'a, Next<Request>> {
            Box::pin(async move {
                match self.0 {
                    RequestField::Id => request.id = "other-request".to_string(),
                    RequestField::TaskId => request.task_id = "other-task".to_string(),
                    RequestField::TraceId => request.trace_id = "other-trace".to_string(),
                    RequestField::Node => request = request.node("other-node"),
                    RequestField::Mode => request.mode = crate::net::Mode::Browser,
                }
                Ok(Next::Continue(request))
            })
        }
    }

    impl Middleware for ChangeTransport {
        fn order(&self, _hook: &str) -> i32 {
            200
        }

        fn before_download<'a>(
            &'a self,
            mut request: Request,
            _spec: &'a Spec,
        ) -> crate::middleware::BoxFuture<'a, Next<Request>> {
            Box::pin(async move {
                request.url = "https://cdn.example.com/article".to_string();
                request.headers.try_set("x-route", "cdn").unwrap();
                Ok(Next::Continue(request))
            })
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
        let mut request = Request::follow("https://example.com").unwrap();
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
        let mut request = Request::follow("https://example.com").unwrap();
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
            let mut request = Request::follow("https://example.com").unwrap();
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
        let mut request = Request::follow("https://example.com/article").unwrap();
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
                .args(serde_json::json!({"required": "title"})),
        );

        let error = match registry.before_item(Box::new(item), None).await {
            Ok(_) => panic!("invalid Item middleware must be rejected"),
            Err(error) => error,
        };

        assert!(matches!(error, Error::InvalidConfig { name, .. } if name == "validate"));
    }

    #[tokio::test]
    async fn item_download_middleware_can_be_skipped_per_item() {
        let calls = Arc::new(AtomicUsize::new(0));
        let registry = Registry::new();
        registry.register_attachment(AttachmentProbe(calls.clone()));
        let mut item = TestItem {
            state: crate::item::State::default(),
            middlewares: Vec::new(),
        };
        item.state_mut().set_download_fields(["cover"]);
        item.state_mut().id_mut().push_str("item-1");
        item.state_mut().middlewares_mut().push(Spec {
            hook: Some("before_item".to_string()),
            name: "download".to_string(),
            skip: true,
            ..Spec::default()
        });

        let config = crate::item::attachment::Config {
            enabled: true,
            ..Default::default()
        };
        let Output::Continue(_) = registry
            .before_item(Box::new(item), Some(&config))
            .await
            .unwrap()
        else {
            panic!("item should continue when download is skipped");
        };
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn custom_attachment_downloader_receives_default_and_overridden_limits() {
        let calls = Arc::new(AtomicUsize::new(0));
        let configs = Arc::new(Mutex::new(Vec::new()));
        let registry = Registry::new();
        registry.register_attachment(AttachmentConfigProbe {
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
        let registry = Registry::new();
        registry.register_attachment(AttachmentConfigProbe {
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

        let Output::Continue(_) = registry
            .before_item(Box::new(attachment_item()), Some(&config))
            .await
            .unwrap()
        else {
            panic!("attachment failure must not fail the Item lifecycle");
        };
        assert_eq!(calls.load(Ordering::SeqCst), 2);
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
        let mut request = Request::follow("https://example.com").unwrap();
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
        let mut request = Request::follow("https://example.com").unwrap();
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
