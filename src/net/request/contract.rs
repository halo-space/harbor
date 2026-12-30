use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::net::IpAddr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use url::Url;

use crate::middleware;
use crate::net::{Body, Cookies, Error, Headers, Method, Protocol};

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Http,
    Browser,
}

/// Optional Browser subresources that may be blocked for a single navigation.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Resource {
    Image,
    Font,
    Media,
    Stylesheet,
}

impl Mode {
    pub(crate) fn validate_request(&self, request: &Request) -> Result<(), String> {
        self.validate(
            &request.method,
            !matches!(request.body, Body::Empty),
            &request.wait_selector,
            request.scroll.as_ref(),
            request.block_resources.as_ref(),
        )
    }

    pub(super) fn validate(
        &self,
        method: &Method,
        has_body: bool,
        selector: &str,
        scroll: Option<&Scroll>,
        block_resources: Option<&BTreeSet<Resource>>,
    ) -> Result<(), String> {
        match self {
            Self::Http => {
                if !selector.is_empty() {
                    return Err(
                        "HTTP Downloader does not support wait_selector; use browser mode".into(),
                    );
                }
                if scroll.is_some() {
                    return Err("HTTP Downloader does not support scroll; use browser mode".into());
                }
                if block_resources.is_some() {
                    return Err(
                        "HTTP Downloader does not support block_resources; use browser mode".into(),
                    );
                }
            }
            Self::Browser => {
                if *method != Method::Get {
                    return Err(format!(
                        "Browser Downloader only supports GET, received {method:?}"
                    ));
                }
                if has_body {
                    return Err("Browser Downloader does not support request.body".into());
                }
                if !selector.is_empty() {
                    scrape_core::CompiledSelector::compile(selector)
                        .map_err(|error| format!("invalid wait_selector: {error}"))?;
                }
                if let Some(scroll) = scroll {
                    scroll.validate()?;
                }
            }
        }
        Ok(())
    }
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum State {
    #[default]
    Pending = 0,
    Processing = 1,
    Done = 2,
    Failed = 3,
}

impl TryFrom<u8> for State {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Pending),
            1 => Ok(Self::Processing),
            2 => Ok(Self::Done),
            3 => Ok(Self::Failed),
            _ => Err("Request state must be 0, 1, 2, or 3"),
        }
    }
}

impl Serialize for State {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u8(*self as u8)
    }
}

impl<'de> Deserialize<'de> for State {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_from(u8::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyConfig {
    pub url: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    pub accept_invalid_certs: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Scroll {
    /// Reference to a Rules field or binding holding the list's business keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default = "default_scroll_max_rounds")]
    pub max_rounds: u32,
    #[serde(default = "default_scroll_wait_ms")]
    pub wait_ms: u64,
    #[serde(default = "default_scroll_stable_rounds")]
    pub stable_rounds: u32,
}

impl Default for Scroll {
    fn default() -> Self {
        Self {
            key: None,
            max_rounds: default_scroll_max_rounds(),
            wait_ms: default_scroll_wait_ms(),
            stable_rounds: default_scroll_stable_rounds(),
        }
    }
}

impl Scroll {
    pub(crate) fn check_node(&self, node: &crate::graph::node::Config) -> Result<(), String> {
        if let Some(key) = &self.key
            && !key
                .strip_prefix("$fields.")
                .is_some_and(|k| node.fields.contains_key(k))
            && !key
                .strip_prefix("$binds.")
                .is_some_and(|k| node.binds.contains_key(k))
        {
            return Err(format!(
                "scroll.key is not defined on the target node: {key}"
            ));
        }
        if let Some(key) = &self.key
            && node.scope("scroll")?.is_row(key)
        {
            return Err(format!("scroll.key must reference a page value: {key}"));
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        if let Some(key) = &self.key
            && !key
                .strip_prefix("$fields.")
                .or_else(|| key.strip_prefix("$binds."))
                .is_some_and(|name| !name.trim().is_empty())
        {
            return Err("scroll.key must reference $fields.name or $binds.name".into());
        }
        if self.max_rounds == 0 {
            return Err("scroll.max_rounds must be positive".to_string());
        }
        if self.wait_ms == 0 {
            return Err("scroll.wait_ms must be positive".to_string());
        }
        if self.stable_rounds == 0 {
            return Err("scroll.stable_rounds must be positive".to_string());
        }
        Ok(())
    }
}

fn default_scroll_max_rounds() -> u32 {
    10
}

fn default_scroll_wait_ms() -> u64 {
    500
}

fn default_scroll_stable_rounds() -> u32 {
    2
}

#[derive(Clone)]
pub struct Request {
    pub id: String,
    pub task_id: String,
    pub trace_id: String,
    /// Parent of this execution in a sampled trace. Never sent to the target.
    pub parent_span_id: Option<u64>,
    pub version: i64,

    pub protocol: Protocol,
    pub url: String,
    pub method: Method,
    pub headers: Headers,
    pub body: Body,
    pub cookies: Cookies,

    pub vals: HashMap<String, Value>,
    pub kwargs: HashMap<String, Value>,

    pub priority: i32,
    pub dont_filter: bool,

    pub mode: Mode,
    pub timeout: Option<u64>,
    pub max_body_bytes: Option<u64>,
    pub wait_selector: String,
    pub scroll: Option<Scroll>,
    pub block_resources: Option<BTreeSet<Resource>>,
    pub proxy: Option<ProxyConfig>,
    pub tls: Option<TlsConfig>,

    pub middlewares: Vec<middleware::Spec>,

    pub state: State,
    pub next_time: i64,
    pub leased_by: String,
    pub lease_time: i64,
    /// Number of times this Request was requeued after a failure.
    pub requeue_count: i32,
    /// Maximum requeues after failure. Zero makes the first failure terminal.
    pub requeue_limit: i32,
    pub failed_workers: Vec<String>,

    node: String,
    snapshot: Option<std::sync::Arc<crate::trace::Snapshot>>,
    allowed_domains: Vec<String>,
    generated_id: Option<String>,
}

impl Request {
    pub(crate) fn parse_url(url: &str) -> Result<Url, Error> {
        let parsed = Url::parse(url)?;

        if !parsed.has_host() {
            return Err(Error::UrlNotAbsolute);
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(Error::UrlCredentials);
        }

        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(Error::UnsupportedProtocol(parsed.scheme().to_owned()));
        }
        Ok(parsed)
    }

    /// Creates an independent Request from an absolute HTTP or HTTPS URL.
    /// Use [`Response::follow`](crate::net::Response::follow) to follow a link from a page.
    pub fn new(url: impl Into<String>) -> Result<Self, Error> {
        let url = url.into();
        Self::parse_url(&url)?;
        let id = next_id();
        Ok(Self {
            id: id.clone(),
            task_id: String::new(),
            trace_id: String::new(),
            parent_span_id: None,
            version: 0,
            protocol: Protocol::Http,
            url,
            method: Method::Get,
            headers: Headers::new(),
            body: Body::Empty,
            cookies: Cookies::new(),
            vals: HashMap::new(),
            kwargs: HashMap::new(),
            priority: 0,
            dont_filter: false,
            mode: Mode::Http,
            timeout: None,
            max_body_bytes: None,
            wait_selector: String::new(),
            scroll: None,
            block_resources: None,
            proxy: None,
            tls: None,
            middlewares: Vec::new(),
            state: State::Pending,
            next_time: 0,
            leased_by: String::new(),
            lease_time: 0,
            requeue_count: 0,
            requeue_limit: 0,
            failed_workers: Vec::new(),
            node: "index".to_string(),
            snapshot: None,
            allowed_domains: Vec::new(),
            generated_id: Some(id),
        })
    }

    /// Sets an application-owned Request ID.
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self.generated_id = None;
        self
    }

    pub fn with_node(mut self, node: impl Into<String>) -> Self {
        self.node = node.into();
        self
    }

    pub(crate) fn set_node(&mut self, node: impl Into<String>) {
        self.node = node.into();
    }

    pub(crate) fn set_snapshot(&mut self, snapshot: std::sync::Arc<crate::trace::Snapshot>) {
        self.snapshot = Some(snapshot);
    }

    pub(crate) fn snapshot(&self) -> Option<&std::sync::Arc<crate::trace::Snapshot>> {
        self.snapshot.as_ref()
    }

    pub fn node_key(&self) -> &str {
        &self.node
    }

    pub(crate) fn has_unassigned_id(&self) -> bool {
        self.generated_id.as_deref() == Some(self.id.as_str())
    }

    pub(crate) fn assign_id(&mut self, id: String) {
        self.id = id;
        self.generated_id = None;
    }

    pub(crate) fn set_allowed_domains(&mut self, domains: Vec<String>) {
        self.allowed_domains = domains
            .into_iter()
            .map(|domain| canonical_host(&domain))
            .collect();
    }

    pub(crate) fn allows(&self, url: &Url) -> bool {
        if self.allowed_domains.is_empty() {
            return true;
        }
        let Some(host) = url.host_str() else {
            return false;
        };
        let host = host.strip_suffix('.').unwrap_or(host);
        self.allowed_domains.iter().any(|domain| {
            host.eq_ignore_ascii_case(domain)
                || (host.len() > domain.len()
                    && host.as_bytes()[host.len() - domain.len() - 1] == b'.'
                    && host[host.len() - domain.len()..].eq_ignore_ascii_case(domain))
        })
    }

    pub fn with_header(
        mut self,
        key: impl AsRef<str>,
        value: impl AsRef<str>,
    ) -> Result<Self, Error> {
        if key.as_ref().eq_ignore_ascii_case("cookie") {
            return Err(Error::CookieHeader);
        }
        self.headers.try_set(key.as_ref(), value.as_ref())?;
        Ok(self)
    }

    pub fn with_cookie(
        mut self,
        key: impl AsRef<str>,
        value: impl AsRef<str>,
    ) -> Result<Self, Error> {
        let url = Url::parse(&self.url)?;
        self.cookies.insert(&url, key, value)?;
        Ok(self)
    }

    pub fn with_method(mut self, method: Method) -> Self {
        self.method = method;
        self
    }

    pub fn with_body(mut self, body: Body) -> Self {
        self.body = body;
        self
    }

    pub fn with_mode(mut self, mode: Mode) -> Self {
        self.mode = mode;
        self
    }

    /// Sets the download timeout in milliseconds for this Request.
    pub fn with_timeout(mut self, millis: u64) -> Self {
        self.timeout = Some(millis);
        self
    }

    pub fn with_max_body_bytes(mut self, max_body_bytes: u64) -> Self {
        self.max_body_bytes = Some(max_body_bytes);
        self
    }

    /// Sets the maximum number of times this Request may be re-enqueued after failure.
    /// Memory allows `local` to claim it again. Redis, MySQL and PostgreSQL wait for a
    /// different eligible Worker ID, even if only the failed Worker is online.
    pub fn with_requeue_limit(mut self, limit: i32) -> Self {
        self.requeue_limit = limit;
        self
    }

    pub fn with_wait_selector(mut self, selector: impl Into<String>) -> Self {
        self.wait_selector = selector.into();
        self
    }

    pub fn with_scroll(mut self, scroll: Scroll) -> Self {
        self.scroll = Some(scroll);
        self
    }

    pub fn with_block_resources(mut self, resources: impl IntoIterator<Item = Resource>) -> Self {
        self.block_resources = Some(resources.into_iter().collect());
        self
    }

    pub fn with_val(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.vals.insert(key.into(), value.into());
        self
    }

    pub fn with_kwarg(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.kwargs.insert(key.into(), value.into());
        self
    }

    pub fn with_middleware(mut self, spec: middleware::Spec) -> Self {
        self.middlewares.push(spec);
        self
    }

    /// Retries a failed stage on this Worker. Backoff values are milliseconds.
    pub fn with_retry(self, count: usize, backoff: impl IntoIterator<Item = u64>) -> Self {
        self.with_middleware(middleware::Spec::new("retry").args(serde_json::json!({
            "count": count,
            "backoff": backoff.into_iter().collect::<Vec<_>>(),
        })))
    }

    pub fn with_rate_limit(self, group: impl Into<String>, qps: f64) -> Self {
        self.with_middleware(
            middleware::Spec::new("rate_limit")
                .hook("before_download")
                .args(serde_json::json!({
                    "group": group.into(),
                    "qps": qps,
                })),
        )
    }

    pub fn with_dedup<I, K>(self, key: I, ttl: Option<u64>) -> Self
    where
        I: IntoIterator<Item = K>,
        K: Into<String>,
    {
        let ttl = ttl.map_or_else(|| Value::from(-1), Value::from);
        self.with_middleware(
            middleware::Spec::new("dedup")
                .hook("before_scheduler")
                .args(serde_json::json!({
                    "key": key.into_iter().map(Into::into).collect::<Vec<String>>(),
                    "normalize": {"enabled": true},
                    "ttl": ttl,
                })),
        )
    }

    /// Validates the execution fields required for a newly scheduled Request.
    ///
    /// [`Request::new`] creates an unbound Request. The Engine must attach its task and Trace
    /// identities before this scheduling boundary is validated.
    pub fn validate_initial(&self) -> Result<(), String> {
        super::check_node(self.node_key())?;
        if self.id.is_empty() {
            return Err("new Request id must not be empty".to_string());
        }
        if self.task_id.is_empty() {
            return Err("new Request task_id must not be empty".to_string());
        }
        if self.trace_id.is_empty() {
            return Err("new Request trace_id must not be empty".to_string());
        }
        let url = Url::parse(&self.url)
            .map_err(|error| format!("new Request URL is invalid: {error}"))?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err("new Request URL must not contain username or password".to_string());
        }
        if self.version != 0 {
            return Err("new Request version must be 0".to_string());
        }
        if self.state != State::Pending {
            return Err("new Request state must be pending".to_string());
        }
        if !self.leased_by.is_empty() || self.lease_time != 0 {
            return Err("new Request must not have a lease".to_string());
        }
        if !self.failed_workers.is_empty() {
            return Err("new Request failed_workers must be empty".to_string());
        }
        if self.next_time < 0 {
            return Err("new Request next_time must not be negative".to_string());
        }
        if self.requeue_count != 0
            || !(0..=super::snapshot::MAX_REQUEUES).contains(&self.requeue_limit)
        {
            return Err(format!(
                "new Request requires requeue_count 0 and requeue_limit between 0 and {}",
                super::snapshot::MAX_REQUEUES
            ));
        }
        self.mode
            .validate_request(self)
            .map_err(|error| format!("new Request: {error}"))?;
        for spec in &self.middlewares {
            middleware::check_request(spec)
                .map_err(|error| format!("new Request has invalid middleware: {error}"))?;
        }
        Ok(())
    }
}

fn next_id() -> String {
    format!("req_{}", uuid::Uuid::now_v7())
}

fn canonical_host(value: &str) -> String {
    if let Ok(address) = value.parse::<IpAddr>() {
        return match address {
            IpAddr::V4(address) => address.to_string(),
            IpAddr::V6(address) => format!("[{address}]"),
        };
    }
    match url::Host::parse(value) {
        Ok(url::Host::Domain(domain)) => domain.strip_suffix('.').unwrap_or(&domain).to_string(),
        Ok(url::Host::Ipv4(address)) => address.to_string(),
        Ok(url::Host::Ipv6(address)) => format!("[{address}]"),
        Err(_) => value.to_string(),
    }
}

pub(super) fn debug_origin(value: &str) -> String {
    Url::parse(value)
        .map(|url| url.origin().ascii_serialization())
        .unwrap_or_else(|_| "<invalid URL>".to_string())
}

pub(super) fn body_kind(body: &Body) -> &'static str {
    match body {
        Body::Empty => "empty",
        Body::Bytes(_) => "bytes",
        Body::Text(_) => "text",
        Body::Json(_) => "json",
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProxyConfig")
            .field("origin", &debug_origin(&self.url))
            .finish()
    }
}

impl fmt::Debug for Request {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Request")
            .field("id", &self.id)
            .field("task_id", &self.task_id)
            .field("trace_id", &self.trace_id)
            .field("version", &self.version)
            .field("protocol", &self.protocol)
            .field("origin", &debug_origin(&self.url))
            .field("node", &self.node_key())
            .field("method", &self.method)
            .field("headers_len", &self.headers.len())
            .field("body_kind", &body_kind(&self.body))
            .field("cookies_len", &self.cookies.len())
            .field("vals_len", &self.vals.len())
            .field("kwargs_len", &self.kwargs.len())
            .field("priority", &self.priority)
            .field("dont_filter", &self.dont_filter)
            .field("mode", &self.mode)
            .field("timeout", &self.timeout)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("wait_selector", &self.wait_selector)
            .field("scroll", &self.scroll)
            .field("block_resources", &self.block_resources)
            .field("proxy", &self.proxy)
            .field("tls", &self.tls)
            .field("middlewares_len", &self.middlewares.len())
            .field("state", &self.state)
            .field("next_time", &self.next_time)
            .field("leased_by", &self.leased_by)
            .field("lease_time", &self.lease_time)
            .field("requeue_count", &self.requeue_count)
            .field("requeue_limit", &self.requeue_limit)
            .field("failed_workers_len", &self.failed_workers.len())
            .field("allowed_domains_len", &self.allowed_domains.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_uses_numeric_wire_values() {
        for (state, value) in [
            (State::Pending, 0),
            (State::Processing, 1),
            (State::Done, 2),
            (State::Failed, 3),
        ] {
            assert_eq!(serde_json::to_value(state).unwrap(), value);
            assert_eq!(
                serde_json::from_value::<State>(value.into()).unwrap(),
                state
            );
        }
        assert!(serde_json::from_value::<State>(4.into()).is_err());
    }

    #[test]
    fn new_requires_absolute_url() {
        let error = Request::new("/detail").unwrap_err();
        assert!(matches!(error, Error::UrlParse(_)));
    }

    #[test]
    fn new_rejects_url_credentials() {
        let error = Request::new("https://user:password@example.com/private").unwrap_err();
        assert!(matches!(error, Error::UrlCredentials));
    }

    #[test]
    fn new_defaults_to_index_node() {
        let request = Request::new("https://example.com").unwrap();

        assert_eq!(request.node_key(), "index");
        assert!(request.task_id.is_empty());
        assert!(request.trace_id.is_empty());
        assert_eq!(request.method, Method::Get);
        assert_eq!(request.mode, Mode::Http);
        let id = uuid::Uuid::parse_str(request.id.strip_prefix("req_").unwrap()).unwrap();
        assert_eq!(id.get_version(), Some(uuid::Version::SortRand));
    }

    #[test]
    fn initial_validation_rejects_an_unbound_request() {
        let request = Request::new("https://example.com").unwrap();

        assert_eq!(
            request.validate_initial(),
            Err("new Request task_id must not be empty".to_string())
        );
    }

    #[test]
    fn body_limit_builder_sets_the_request_limit() {
        let request = Request::new("https://example.com")
            .unwrap()
            .with_max_body_bytes(1_024);

        assert_eq!(request.max_body_bytes, Some(1_024));
    }

    #[test]
    fn stage_retries_and_requeues_are_independent() {
        let request = Request::new("https://example.com")
            .unwrap()
            .with_timeout(10_000)
            .with_retry(3, [1_000, 3_000])
            .with_requeue_limit(2);

        assert_eq!(request.timeout, Some(10_000));
        assert_eq!(request.middlewares.len(), 1);
        assert_eq!(request.middlewares[0].args["count"], 3);
        assert_eq!(request.requeue_count, 0);
        assert_eq!(request.requeue_limit, 2);
    }

    #[test]
    fn middleware_helpers_write_specs() {
        let request = Request::new("https://example.com")
            .unwrap()
            .with_retry(2, [10, 20])
            .with_rate_limit("example", 2.0)
            .with_dedup(["$request.url"], Some(1_000));

        assert_eq!(
            request
                .middlewares
                .iter()
                .map(|spec| spec.name.as_str())
                .collect::<Vec<_>>(),
            ["retry", "rate_limit", "dedup"]
        );
        assert_eq!(request.middlewares[0].args["count"], 2);
        assert_eq!(request.middlewares[1].args["group"], "example");
        assert_eq!(
            request.middlewares[2].args["key"],
            serde_json::json!(["$request.url"])
        );
    }

    #[test]
    fn initial_validation_accepts_the_complete_boundary() {
        let mut request = Request::new("https://example.com").unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.requeue_limit = crate::net::request::MAX_REQUEUES;
        request.middlewares.push(
            middleware::Spec::new("retry")
                .hook("error_parse")
                .args(serde_json::json!({"count": 1, "backoff": [0]})),
        );

        assert!(request.validate_initial().is_ok());
    }

    #[test]
    fn initial_validation_rejects_every_non_initial_execution_field() {
        type Mutate = fn(&mut Request);
        let cases: &[(&str, Mutate, &str)] = &[
            (
                "reserved node",
                |request| request.set_node("items"),
                "reserved name",
            ),
            (
                "Item hook",
                |request| {
                    request
                        .middlewares
                        .push(middleware::Spec::new("download").hook("before_item"))
                },
                "invalid middleware",
            ),
            (
                "empty id",
                |request| request.id.clear(),
                "new Request id must not be empty",
            ),
            (
                "empty task",
                |request| request.task_id.clear(),
                "new Request task_id must not be empty",
            ),
            (
                "empty trace",
                |request| request.trace_id.clear(),
                "new Request trace_id must not be empty",
            ),
            (
                "positive version",
                |request| request.version = 1,
                "new Request version must be 0",
            ),
            (
                "negative version",
                |request| request.version = -1,
                "new Request version must be 0",
            ),
            (
                "processing state",
                |request| request.state = State::Processing,
                "new Request state must be pending",
            ),
            (
                "leased worker",
                |request| request.leased_by = "worker-1".to_string(),
                "new Request must not have a lease",
            ),
            (
                "lease time",
                |request| request.lease_time = 1,
                "new Request must not have a lease",
            ),
            (
                "failed worker history",
                |request| request.failed_workers.push("worker-1".to_string()),
                "new Request failed_workers must be empty",
            ),
            (
                "negative next time",
                |request| request.next_time = -1,
                "new Request next_time must not be negative",
            ),
            (
                "requeue count",
                |request| {
                    request.requeue_count = 1;
                    request.requeue_limit = 2;
                },
                "new Request requires requeue_count 0 and requeue_limit between",
            ),
            (
                "negative requeue limit",
                |request| request.requeue_limit = -1,
                "new Request requires requeue_count 0 and requeue_limit between",
            ),
            (
                "requeue limit overflow",
                |request| {
                    request.requeue_limit = crate::net::request::MAX_REQUEUES + 1;
                },
                "new Request requires requeue_count 0 and requeue_limit between",
            ),
            (
                "invalid middleware",
                |request| {
                    request
                        .middlewares
                        .push(middleware::Spec::new("retry").hook("before_download"));
                },
                "new Request has invalid middleware",
            ),
        ];

        for (name, mutate, expected) in cases {
            let mut request = Request::new("https://example.com").unwrap();
            request.task_id = "task-1".to_string();
            request.trace_id = "trace-1".to_string();
            mutate(&mut request);

            let error = request.validate_initial().expect_err(name);
            assert!(
                error.contains(expected),
                "{name} returned the wrong error: {error}"
            );
        }
    }

    #[test]
    fn cookie_header_must_use_the_cookie_api() {
        let error = Request::new("https://example.com")
            .unwrap()
            .with_header("COOKIE", "sid=one")
            .unwrap_err();

        assert!(matches!(error, Error::CookieHeader));
    }

    #[test]
    fn node_is_a_single_stable_key() {
        let code = Request::new("https://example.com")
            .unwrap()
            .with_node("detail");
        assert_eq!(code.node_key(), "detail");

        let mut rules = code;
        rules.set_node("list");
        assert_eq!(rules.node_key(), "list");
    }

    #[test]
    fn debug_redacts_request_content_and_url_credentials() {
        let mut request = Request::new("https://example.com/private?api_key=url-secret")
            .unwrap()
            .with_header("authorization", "header-secret")
            .unwrap()
            .with_cookie("session", "cookie-secret")
            .unwrap()
            .with_body(Body::Text("body-secret".to_string()))
            .with_val("token", "vals-secret")
            .with_kwarg("api_key", "kwargs-secret")
            .with_middleware(
                middleware::Spec::new("custom")
                    .args(serde_json::json!({"api_key": "middleware-secret"})),
            );
        request.url =
            "https://request-user:request-password@example.com/private?api_key=url-secret"
                .to_string();
        request.proxy = Some(ProxyConfig {
            url: "http://proxy-user:proxy-password@proxy.example:8080".to_string(),
        });

        let debug = format!("{request:?}");

        for secret in [
            "request-user",
            "request-password",
            "url-secret",
            "header-secret",
            "cookie-secret",
            "body-secret",
            "vals-secret",
            "kwargs-secret",
            "middleware-secret",
            "proxy-user",
            "proxy-password",
        ] {
            assert!(!debug.contains(secret), "Debug exposed {secret}: {debug}");
        }
        assert!(debug.contains("https://example.com"));
        assert!(debug.contains("http://proxy.example:8080"));
        assert!(debug.contains("headers_len: 1"));
        assert!(debug.contains("body_kind: \"text\""));

        let proxy = format!("{:?}", request.proxy.unwrap());
        assert!(!proxy.contains("proxy-user"));
        assert!(!proxy.contains("proxy-password"));
    }

    #[test]
    fn allowed_domains_normalize_idn_and_ipv6_hosts() {
        let mut request = Request::new("https://example.com").unwrap();
        request.set_allowed_domains(vec![
            "\u{4f8b}\u{5b50}.\u{6d4b}\u{8bd5}".to_string(),
            "::1".to_string(),
            "Example.COM.".to_string(),
        ]);

        assert!(request.allows(&Url::parse("https://xn--fsqu00a.xn--0zwm56d").unwrap()));
        assert!(request.allows(&Url::parse("http://[::1]").unwrap()));
        assert!(request.allows(&Url::parse("https://sub.example.com").unwrap()));
        assert!(request.allows(&Url::parse("https://example.com./path").unwrap()));
    }
}
