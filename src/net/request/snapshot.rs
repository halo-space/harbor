use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::fmt;

use crate::{middleware, net, trace};

/// Maximum number of failure-driven requeues, excluding the initial execution.
pub const MAX_REQUEUES: i32 = 128;

#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub id: String,
    pub task_id: String,
    pub trace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<u64>,
    pub node: String,
    pub protocol: net::Protocol,
    pub url: String,
    pub method: net::Method,
    pub headers: net::Headers,
    pub body: net::Body,
    #[serde(with = "crate::net::cookies::request_snapshot")]
    pub cookies: net::Cookies,
    pub vals: HashMap<String, Value>,
    pub kwargs: HashMap<String, Value>,
    pub priority: i32,
    pub dont_filter: bool,
    pub mode: net::Mode,
    pub timeout: Option<u64>,
    pub max_body_bytes: Option<u64>,
    pub wait_selector: String,
    pub scroll: Option<net::Scroll>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_resources: Option<BTreeSet<net::Resource>>,
    pub proxy: Option<net::ProxyConfig>,
    pub tls: Option<net::TlsConfig>,
    pub middlewares: Vec<middleware::Spec>,
    pub state: net::State,
    pub version: i64,
    pub next_time: i64,
    pub leased_by: String,
    pub lease_time: i64,
    pub requeue_count: i32,
    pub requeue_limit: i32,
    pub failed_workers: Vec<String>,
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Snapshot")
            .field("id", &self.id)
            .field("task_id", &self.task_id)
            .field("trace_id", &self.trace_id)
            .field("node", &self.node)
            .field("protocol", &self.protocol)
            .field("origin", &super::contract::debug_origin(&self.url))
            .field("method", &self.method)
            .field("headers_len", &self.headers.len())
            .field("body_kind", &super::contract::body_kind(&self.body))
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
            .field("version", &self.version)
            .field("next_time", &self.next_time)
            .field("leased_by", &self.leased_by)
            .field("lease_time", &self.lease_time)
            .field("requeue_count", &self.requeue_count)
            .field("requeue_limit", &self.requeue_limit)
            .field("failed_workers_len", &self.failed_workers.len())
            .finish()
    }
}

impl TryFrom<net::Request> for Snapshot {
    type Error = String;

    fn try_from(request: net::Request) -> Result<Self, Self::Error> {
        let node = request.node_key().to_string();
        let snapshot = Self {
            id: request.id,
            task_id: request.task_id,
            trace_id: request.trace_id,
            parent_span_id: request.parent_span_id,
            node,
            protocol: request.protocol,
            url: request.url,
            method: request.method,
            headers: request.headers,
            body: request.body,
            cookies: request.cookies,
            vals: request.vals,
            kwargs: request.kwargs,
            priority: request.priority,
            dont_filter: request.dont_filter,
            mode: request.mode,
            timeout: request.timeout,
            max_body_bytes: request.max_body_bytes,
            wait_selector: request.wait_selector,
            scroll: request.scroll,
            block_resources: request.block_resources,
            proxy: request.proxy,
            tls: request.tls,
            middlewares: request.middlewares,
            state: request.state,
            version: request.version,
            next_time: request.next_time,
            leased_by: request.leased_by,
            lease_time: request.lease_time,
            requeue_count: request.requeue_count,
            requeue_limit: request.requeue_limit,
            failed_workers: request.failed_workers,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }
}

impl Snapshot {
    /// Calculates the canonical identity hash of this initial queued Snapshot.
    ///
    /// Scheduler implementations must call this before overlaying mutable claim, retry, or lease
    /// fields from their runtime state.
    pub fn hash(&self) -> Result<[u8; 32], super::hash::Error> {
        super::hash::calculate(self)
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.id.is_empty() {
            return Err("Request Snapshot id must not be empty".to_string());
        }
        if self.task_id.is_empty() {
            return Err("Request Snapshot task_id must not be empty".to_string());
        }
        if self.trace_id.is_empty() {
            return Err("Request Snapshot trace_id must not be empty".to_string());
        }
        if self.node.is_empty() {
            return Err("Request Snapshot node must not be empty".to_string());
        }
        super::check_node(&self.node)?;
        let parsed = url::Url::parse(&self.url)
            .map_err(|error| format!("Request Snapshot URL is invalid: {error}"))?;
        if !parsed.has_host() {
            return Err("Request Snapshot URL must have a host".to_string());
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err("Request Snapshot URL must not contain username or password".to_string());
        }
        let protocol = match parsed.scheme() {
            "http" | "https" => net::Protocol::Http,
            scheme => {
                return Err(format!(
                    "Request Snapshot URL uses unsupported protocol: {scheme}"
                ));
            }
        };
        if self.protocol != protocol {
            return Err("Request Snapshot protocol does not match its URL".to_string());
        }
        self.headers.validate_snapshot()?;
        if self.headers.contains(http::header::COOKIE) {
            return Err(
                "Request Snapshot Cookie header is reserved; use cookies instead".to_string(),
            );
        }
        if let Some(proxy) = &self.proxy {
            super::transport::validate_proxy_url(&proxy.url)
                .map_err(|message| format!("Request Snapshot proxy URL {message}"))?;
        }
        if self.max_body_bytes == Some(0) {
            return Err("Request Snapshot max_body_bytes must be positive".to_string());
        }
        self.mode
            .validate(
                &self.method,
                !matches!(self.body, net::Body::Empty),
                &self.wait_selector,
                self.scroll.as_ref(),
                self.block_resources.as_ref(),
            )
            .map_err(|error| format!("Request Snapshot: {error}"))?;
        if self.state != net::State::Pending {
            return Err("queued Request Snapshot state must be pending".to_string());
        }
        if self.version < 0 {
            return Err("Request Snapshot version must not be negative".to_string());
        }
        if self.next_time < 0 {
            return Err("Request Snapshot next_time must not be negative".to_string());
        }
        if !self.leased_by.is_empty() || self.lease_time != 0 {
            return Err("queued Request Snapshot must not have an active lease".to_string());
        }
        if self.requeue_count < 0
            || self.requeue_limit < 0
            || self.requeue_limit > MAX_REQUEUES
            || self.requeue_count > self.requeue_limit
        {
            return Err(format!(
                "Request Snapshot requeue fields must use at most {MAX_REQUEUES} re-enqueues"
            ));
        }
        let mut workers = std::collections::HashSet::with_capacity(self.failed_workers.len());
        if self
            .failed_workers
            .iter()
            .any(|worker| worker.is_empty() || !workers.insert(worker))
        {
            return Err(
                "Request Snapshot failed_workers must contain unique non-empty values".to_string(),
            );
        }
        if self.failed_workers.len() > MAX_REQUEUES as usize {
            return Err(format!(
                "Request Snapshot failed_workers must not exceed {MAX_REQUEUES} entries"
            ));
        }
        for spec in &self.middlewares {
            crate::middleware::check_request(spec)
                .map_err(|error| format!("Request Snapshot has invalid middleware: {error}"))?;
        }
        Ok(())
    }

    pub fn restore(
        self,
        trace: Option<std::sync::Arc<trace::Snapshot>>,
    ) -> Result<net::Request, String> {
        self.validate()?;
        let Some(trace) = trace else {
            return Err("Request Snapshot requires a Trace Snapshot".to_string());
        };
        if trace.task_id != self.task_id {
            return Err("Request Snapshot task_id does not match Trace Snapshot".to_string());
        }
        if let Some(config) = trace.dsl.as_ref()
            && !config.graph.nodes.contains_key(&self.node)
        {
            return Err(format!(
                "Request Snapshot node does not exist in Trace Snapshot: {}",
                self.node
            ));
        }

        let mut request = self.into_request()?;
        request.set_snapshot(trace);
        Ok(request)
    }

    pub(crate) fn into_request(self) -> Result<net::Request, String> {
        let mut request = net::Request::new(self.url.clone())
            .map_err(|error| format!("Request Snapshot URL is invalid: {error}"))?;
        request.assign_id(self.id);
        request.task_id = self.task_id;
        request.trace_id = self.trace_id;
        request.parent_span_id = self.parent_span_id;
        request.protocol = self.protocol;
        request.url = self.url;
        request.method = self.method;
        request.headers = self.headers;
        request.body = self.body;
        request.cookies = self.cookies;
        request.vals = self.vals;
        request.kwargs = self.kwargs;
        request.priority = self.priority;
        request.dont_filter = self.dont_filter;
        request.mode = self.mode;
        request.timeout = self.timeout;
        request.max_body_bytes = self.max_body_bytes;
        request.wait_selector = self.wait_selector;
        request.scroll = self.scroll;
        request.block_resources = self.block_resources;
        request.proxy = self.proxy;
        request.tls = self.tls;
        request.middlewares = self.middlewares;
        request.state = self.state;
        request.version = self.version;
        request.next_time = self.next_time;
        request.leased_by = self.leased_by;
        request.lease_time = self.lease_time;
        request.requeue_count = self.requeue_count;
        request.requeue_limit = self.requeue_limit;
        request.failed_workers = self.failed_workers;
        request.set_node(self.node);
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(url: &str) -> net::Request {
        let mut request = net::Request::new(url).unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.parent_span_id = Some(u64::MAX);
        request
    }

    fn code_trace() -> std::sync::Arc<trace::Snapshot> {
        std::sync::Arc::new(trace::Snapshot::code("task-1"))
    }

    fn rules_trace() -> std::sync::Arc<trace::Snapshot> {
        let config = crate::config::Config::from_yaml(
            r#"
spider:
  name: books
  start:
    - node: detail
      url: https://example.com
graph:
  nodes:
    detail: {}
  edges: []
"#,
        )
        .unwrap();
        std::sync::Arc::new(trace::Snapshot::rules("task-1", config))
    }

    #[test]
    fn rules_request_round_trip_preserves_executable_fields() {
        let mut request = request("https://example.com/detail/1");
        request.id = "req-1".to_string();
        request.priority = 7;
        request.timeout = Some(3_000);
        request.max_body_bytes = Some(1_048_576);
        request.mode = net::Mode::Browser;
        request = request.with_block_resources([
            net::Resource::Font,
            net::Resource::Image,
            net::Resource::Image,
        ]);
        request.scroll = Some(net::Scroll {
            key: Some("$fields.links".into()),
            max_rounds: 3,
            wait_ms: 100,
            stable_rounds: 1,
        });
        request.headers.try_append("X-Test", "one").unwrap();
        request.headers.try_append("x-test", "two").unwrap();
        request
            .cookies
            .insert(&url::Url::parse(&request.url).unwrap(), "sid", "session")
            .unwrap();
        request
            .vals
            .insert("category".to_string(), Value::String("rust".to_string()));
        request.set_node("detail");

        let snapshot = Snapshot::try_from(request).unwrap();
        let encoded = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(encoded["protocol"], "http");
        assert_eq!(encoded["method"], "GET");
        assert_eq!(encoded["mode"], "browser");
        assert_eq!(
            encoded["block_resources"],
            serde_json::json!(["image", "font"])
        );
        assert_eq!(encoded["state"], 0);
        assert_eq!(
            encoded["headers"]["x-test"],
            serde_json::json!(["one", "two"])
        );
        assert!(encoded["cookies"].is_array());
        assert!(encoded.get("schema_version").is_none());
        assert!(encoded.get("created_time").is_none());
        assert!(encoded.get("updated_time").is_none());
        let decoded = serde_json::from_value::<Snapshot>(encoded).unwrap();
        let restored = decoded.restore(Some(rules_trace())).unwrap();

        assert_eq!(restored.id, "req-1");
        assert_eq!(restored.task_id, "task-1");
        assert_eq!(restored.trace_id, "trace-1");
        assert_eq!(restored.parent_span_id, Some(u64::MAX));
        assert_eq!(restored.node_key(), "detail");
        assert_eq!(restored.priority, 7);
        assert_eq!(restored.timeout, Some(3_000));
        assert_eq!(restored.max_body_bytes, Some(1_048_576));
        assert_eq!(
            restored.block_resources,
            Some(BTreeSet::from([net::Resource::Image, net::Resource::Font]))
        );
        assert_eq!(
            restored.scroll,
            Some(net::Scroll {
                key: Some("$fields.links".into()),
                max_rounds: 3,
                wait_ms: 100,
                stable_rounds: 1,
            })
        );
        assert_eq!(
            restored
                .headers
                .get_all("x-test")
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["one", "two"]
        );
        assert_eq!(
            restored
                .cookies
                .get(&url::Url::parse(&restored.url).unwrap(), "sid"),
            Some("session")
        );
        assert_eq!(restored.vals["category"], "rust");
        assert!(restored.snapshot().is_some());
    }

    #[test]
    fn round_trip_preserves_requeues_and_middleware_retries() {
        let mut request = request("https://example.com/detail")
            .with_timeout(1_500)
            .with_requeue_limit(2)
            .with_retry(3, [100, 200]);
        request.requeue_count = 1;
        let snapshot = Snapshot::try_from(request).unwrap();
        let encoded = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(encoded["requeue_count"], 1);
        assert_eq!(encoded["requeue_limit"], 2);
        assert!(encoded.get("retry_count").is_none());
        assert!(encoded.get("max_retry_count").is_none());
        let restored = serde_json::from_value::<Snapshot>(encoded)
            .unwrap()
            .restore(Some(code_trace()))
            .unwrap();
        assert_eq!(restored.timeout, Some(1_500));
        assert_eq!(restored.requeue_count, 1);
        assert_eq!(restored.requeue_limit, 2);
        assert_eq!(restored.middlewares[0].args["count"], 3);
    }

    #[test]
    fn code_request_round_trip_contains_only_the_stable_node() {
        let request = request("https://example.com/detail").with_node("detail");

        let snapshot = Snapshot::try_from(request).unwrap();
        let encoded = serde_json::to_value(&snapshot).unwrap();

        assert_eq!(encoded["node"], "detail");
        assert!(encoded.get("handler").is_none());
        let restored = serde_json::from_value::<Snapshot>(encoded)
            .unwrap()
            .restore(Some(code_trace()))
            .unwrap();
        assert_eq!(restored.node_key(), "detail");
        assert!(restored.snapshot().is_some());
    }

    #[test]
    fn rejects_missing_run_identity() {
        let unbound = net::Request::new("https://example.com").unwrap();

        assert_eq!(
            Snapshot::try_from(unbound).unwrap_err(),
            "Request Snapshot task_id must not be empty"
        );

        let mut missing_trace = request("https://example.com");
        missing_trace.trace_id.clear();
        assert_eq!(
            Snapshot::try_from(missing_trace).unwrap_err(),
            "Request Snapshot trace_id must not be empty"
        );
    }

    #[test]
    fn download_options_are_checked_before_queueing_and_after_restore() {
        let http = request("https://example.com/");
        let browser = http.clone().with_mode(net::Mode::Browser);
        let mut snapshot = Snapshot::try_from(browser.clone()).unwrap();
        for invalid in [
            http.clone().with_wait_selector("#app"),
            http.clone().with_block_resources([net::Resource::Media]),
            browser.clone().with_method(net::Method::Post),
            browser.clone().with_body(net::Body::Text("payload".into())),
            browser.clone().with_wait_selector("["),
        ] {
            assert!(invalid.validate_initial().is_err());
            assert!(Snapshot::try_from(invalid).is_err());
        }
        snapshot.method = net::Method::Head;
        assert!(
            snapshot
                .restore(Some(code_trace()))
                .unwrap_err()
                .contains("only supports GET")
        );
        let mut snapshot = Snapshot::try_from(http).unwrap();
        let mut invalid = snapshot.clone();
        invalid.block_resources = Some(BTreeSet::from([net::Resource::Font]));
        assert!(
            invalid
                .restore(Some(code_trace()))
                .unwrap_err()
                .contains("block_resources")
        );
        snapshot.wait_selector = "#app".into();
        assert!(
            snapshot
                .restore(Some(code_trace()))
                .unwrap_err()
                .contains("wait_selector")
        );
        let valid = browser
            .with_wait_selector("#app")
            .with_scroll(net::Scroll::default());
        valid.validate_initial().unwrap();
        Snapshot::try_from(valid)
            .unwrap()
            .restore(Some(code_trace()))
            .unwrap();
    }

    #[test]
    fn restore_rejects_invalid_runtime_state_and_failed_workers() {
        let request = request("https://example.com");
        let mut snapshot = Snapshot::try_from(request).unwrap();
        snapshot.state = net::State::Processing;
        assert!(snapshot.clone().restore(Some(code_trace())).is_err());

        snapshot.state = net::State::Pending;
        snapshot.failed_workers = vec!["worker-1".to_string(), "worker-1".to_string()];
        assert!(snapshot.restore(Some(code_trace())).is_err());
    }

    #[test]
    fn enforces_the_requeue_limit_boundary() {
        let default = request("https://example.com/default");
        assert!(Snapshot::try_from(default).is_ok());

        let mut accepted = request("https://example.com/accepted");
        accepted.requeue_limit = MAX_REQUEUES;
        assert!(Snapshot::try_from(accepted).is_ok());

        let mut rejected = request("https://example.com/rejected");
        rejected.requeue_limit = MAX_REQUEUES + 1;
        let error = Snapshot::try_from(rejected).unwrap_err();

        assert!(error.contains(&MAX_REQUEUES.to_string()));
    }

    #[test]
    fn rejects_a_zero_response_body_limit() {
        let request = request("https://example.com");
        let mut snapshot = Snapshot::try_from(request).unwrap();
        snapshot.max_body_bytes = Some(0);

        let error = snapshot.restore(Some(code_trace())).unwrap_err();

        assert!(error.contains("max_body_bytes must be positive"));
    }

    #[test]
    fn restore_rejects_an_unsupported_proxy_protocol() {
        let request = request("https://example.com");
        let mut snapshot = Snapshot::try_from(request).unwrap();
        snapshot.proxy = Some(net::ProxyConfig {
            url: "ftp://proxy.example.com".to_string(),
        });

        let error = snapshot.restore(Some(code_trace())).unwrap_err();

        assert!(error.contains("unsupported protocol: ftp"));
    }

    #[test]
    fn request_rejects_an_invalid_cookie_name_before_snapshotting() {
        let error = net::Request::new("https://example.com")
            .unwrap()
            .with_cookie("bad;name", "value")
            .unwrap_err();

        assert!(error.to_string().contains("invalid cookie name"));
    }

    #[test]
    fn rejects_an_opaque_request_header() {
        let mut request = request("https://example.com");
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::HeaderName::from_static("x-opaque"),
            http::header::HeaderValue::from_bytes(b"\xFF").unwrap(),
        );
        request.headers = net::Headers::from(headers);

        let error = Snapshot::try_from(request).unwrap_err();

        assert!(error.contains("is not a string"));
    }

    #[test]
    fn rejects_a_raw_cookie_header() {
        let request = request("https://example.com");
        let mut snapshot = Snapshot::try_from(request).unwrap();
        snapshot.headers.try_set("Cookie", "sid=one").unwrap();

        let error = snapshot.restore(Some(code_trace())).unwrap_err();

        assert!(error.contains("Cookie header is reserved"));
    }

    #[test]
    fn cookie_scope_survives_snapshot_recovery() {
        let mut request = request("https://www.example.com/admin/page");
        let origin = url::Url::parse(&request.url).unwrap();
        let mut headers = net::Headers::new();
        headers
            .try_append(
                "set-cookie",
                "shared=one; Domain=example.com; Path=/; Secure; Expires=Thu, 01 Jan 2099 00:00:00 GMT",
            )
            .unwrap();
        headers
            .try_append("set-cookie", "admin=two; Path=/admin")
            .unwrap();
        headers
            .try_append("set-cookie", "public=three; Path=/public")
            .unwrap();
        request.cookies.store_response(&origin, &headers);

        let encoded = serde_json::to_value(Snapshot::try_from(request).unwrap()).unwrap();
        let restored = serde_json::from_value::<Snapshot>(encoded)
            .unwrap()
            .restore(Some(code_trace()))
            .unwrap();

        let admin = url::Url::parse("https://www.example.com/admin/next").unwrap();
        assert_eq!(
            restored.cookies.request_header(&admin).unwrap().unwrap(),
            "admin=two; shared=one"
        );
        let insecure = url::Url::parse("http://www.example.com/admin/next").unwrap();
        assert_eq!(
            restored.cookies.request_header(&insecure).unwrap().unwrap(),
            "admin=two"
        );
        let subdomain = url::Url::parse("https://api.example.com/admin/next").unwrap();
        assert_eq!(
            restored
                .cookies
                .request_header(&subdomain)
                .unwrap()
                .unwrap(),
            "shared=one"
        );
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let request = request("https://example.com");
        let mut encoded = serde_json::to_value(Snapshot::try_from(request).unwrap()).unwrap();
        encoded["kind"] = Value::from("code");

        assert!(serde_json::from_value::<Snapshot>(encoded).is_err());
    }

    #[test]
    fn snapshot_rejects_url_credentials() {
        let mut request = request("https://example.com");
        request.url = "https://user:password@example.com/private".to_string();

        assert!(Snapshot::try_from(request).is_err());
    }

    #[test]
    fn debug_redacts_snapshot_content_and_url_credentials() {
        let mut request = request("https://example.com/private?api_key=url-secret")
            .with_header("authorization", "header-secret")
            .unwrap()
            .with_cookie("session", "cookie-secret")
            .unwrap()
            .with_body(net::Body::Text("body-secret".to_string()))
            .with_val("token", "vals-secret")
            .with_kwarg("api_key", "kwargs-secret");
        request.proxy = Some(net::ProxyConfig {
            url: "http://proxy-user:proxy-password@proxy.example:8080".to_string(),
        });
        let base = Snapshot::try_from(request).unwrap();
        let mut encoded = serde_json::to_value(base).unwrap();
        encoded["url"] = Value::from(
            "https://request-user:request-password@example.com/private?api_key=url-secret",
        );
        let snapshot: Snapshot = serde_json::from_value(encoded).unwrap();

        let debug = format!("{snapshot:?}");

        for secret in [
            "request-user",
            "request-password",
            "url-secret",
            "header-secret",
            "cookie-secret",
            "body-secret",
            "vals-secret",
            "kwargs-secret",
            "proxy-user",
            "proxy-password",
        ] {
            assert!(!debug.contains(secret), "Debug exposed {secret}: {debug}");
        }
        assert!(debug.contains("https://example.com"));
        assert!(debug.contains("http://proxy.example:8080"));
    }
}
