use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;

use serde_json::Value;

use crate::config::Error;
use crate::middleware;
use crate::net::{Body, Cookies, Headers, Method, Mode, Request, Resource, Scroll};

use super::{body, template, transport};

#[derive(Clone, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub protocol: Option<String>,
    #[serde(default)]
    pub download_mode: Option<String>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub max_body_bytes: Option<u64>,
    #[serde(default)]
    pub requeue_limit: Option<i32>,
    #[serde(default)]
    pub wait_selector: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_resources: Option<BTreeSet<Resource>>,
    #[serde(default)]
    pub dont_filter: Option<bool>,
    #[serde(default)]
    pub headers: HashMap<String, Value>,
    #[serde(default)]
    pub cookies: HashMap<String, Value>,
    #[serde(default)]
    pub body: Option<Value>,
    #[serde(default)]
    pub proxy: Option<Value>,
    #[serde(default)]
    pub tls: Option<Value>,
    #[serde(default)]
    pub middlewares: Vec<middleware::Spec>,
}

impl fmt::Debug for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Config")
            .field("protocol", &self.protocol)
            .field("download_mode", &self.download_mode)
            .field("method", &self.method)
            .field("timeout", &self.timeout)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("requeue_limit", &self.requeue_limit)
            .field("wait_selector", &self.wait_selector)
            .field("block_resources", &self.block_resources)
            .field("dont_filter", &self.dont_filter)
            .field("headers_len", &self.headers.len())
            .field("cookies_len", &self.cookies.len())
            .field("has_body", &self.body.is_some())
            .field("has_proxy", &self.proxy.is_some())
            .field("has_tls", &self.tls.is_some())
            .field("middlewares_len", &self.middlewares.len())
            .finish()
    }
}

impl Config {
    fn mode(&self) -> Result<Mode, String> {
        match self.download_mode.as_deref() {
            None => Ok(Mode::Http),
            Some(mode) if mode.eq_ignore_ascii_case("http") => Ok(Mode::Http),
            Some(mode) if mode.eq_ignore_ascii_case("browser") => Ok(Mode::Browser),
            Some(mode) => Err(format!("unsupported download_mode: {mode}")),
        }
    }

    fn method(&self) -> Result<Method, String> {
        let method = self.method.as_deref().unwrap_or("GET");
        method
            .parse()
            .map_err(|_| format!("unsupported method: {method}"))
    }

    fn validate(&self, node: &str, scroll: Option<&Scroll>) -> Result<(), Error> {
        if let Some(protocol) = &self.protocol
            && !protocol.eq_ignore_ascii_case("http")
        {
            return Err(Error::Message(format!(
                "node {node} uses unsupported protocol: {protocol}"
            )));
        }
        let invalid = |error| Error::Message(format!("{node}: {error}"));
        let mode = self.mode().map_err(invalid)?;
        mode.validate(
            &self.method().map_err(invalid)?,
            self.body.as_ref().is_some_and(|body| !body.is_null()),
            &self.wait_selector,
            scroll,
            self.block_resources.as_ref(),
        )
        .map_err(invalid)?;
        if mode == Mode::Browser && !cfg!(feature = "browser") {
            return Err(invalid(
                "download_mode: browser requires the `browser` feature".into(),
            ));
        }
        if self.max_body_bytes == Some(0) {
            return Err(Error::Message(format!(
                "node {node} max_body_bytes must be positive"
            )));
        }
        if let Some(requeue_limit) = self.requeue_limit
            && !(0..=super::snapshot::MAX_REQUEUES).contains(&requeue_limit)
        {
            return Err(Error::Message(format!(
                "node {node} requeue_limit must be between 0 and {}",
                super::snapshot::MAX_REQUEUES
            )));
        }
        let mut header_names = HashSet::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            let header_name =
                http::header::HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                    Error::Message(format!(
                        "node {node} has an invalid header name {name}: {error}"
                    ))
                })?;
            if header_name == http::header::COOKIE {
                return Err(Error::Message(format!(
                    "node {node} header {name} is reserved; use cookies instead"
                )));
            }
            if !header_names.insert(header_name) {
                return Err(Error::Message(format!(
                    "node {node} contains duplicate header name: {name}"
                )));
            }
            check_scalar(node, &format!("header {name}"), value)?;
            template::check(node, &format!("header {name}"), value)?;
            check_header_value(node, &format!("header {name}"), value)?;
        }
        for (name, value) in &self.cookies {
            check_scalar(node, &format!("cookie {name}"), value)?;
            template::check(node, &format!("cookie {name}"), value)?;
            check_cookie(node, name, value)?;
        }
        body::check(node, self.body.as_ref())?;
        transport::check_proxy(node, self.proxy.as_ref())?;
        transport::check_tls(node, self.tls.as_ref())?;
        for spec in &self.middlewares {
            middleware::check_request(spec).map_err(|error| {
                Error::Message(format!("node {node} has invalid middleware: {error}"))
            })?;
        }
        Ok(())
    }

    pub(crate) fn validate_with(
        &self,
        node: &str,
        scroll: Option<&Scroll>,
        valid: impl Fn(&str) -> bool,
    ) -> Result<(), Error> {
        self.validate(node, scroll)?;
        for value in self.templates() {
            for reference in template::references(value).map_err(|error| {
                Error::Message(format!(
                    "node {node} has an invalid request template: {error}"
                ))
            })? {
                if !valid(reference) {
                    if !reference.contains('.') {
                        return Err(Error::Message(format!(
                            "node {node} request template variable {{{reference}}} requires an explicit source, e.g. {{vals.{reference}}}"
                        )));
                    }
                    return Err(Error::Message(format!(
                        "node {node} request template contains undefined reference: {reference}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn templates(&self) -> impl Iterator<Item = &Value> {
        self.headers
            .values()
            .chain(self.cookies.values())
            .chain(self.body.iter())
    }

    pub(crate) fn references(&self, mut matches: impl FnMut(&str) -> bool) -> Result<bool, Error> {
        for value in self.templates() {
            if template::references(value)
                .map_err(Error::Message)?
                .into_iter()
                .any(&mut matches)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn apply_with(
        &self,
        request: &mut Request,
        resolve: impl Fn(&str) -> Option<Value>,
    ) -> Result<(), Error> {
        request.method = self.method().map_err(Error::Message)?;
        request.timeout = self.timeout;
        request.max_body_bytes = self.max_body_bytes;
        if let Some(requeue_limit) = self.requeue_limit {
            request.requeue_limit = requeue_limit;
        }
        request.wait_selector.clone_from(&self.wait_selector);
        request.block_resources.clone_from(&self.block_resources);
        request.dont_filter = self.dont_filter.unwrap_or(false);
        if self.download_mode.is_some() {
            request.mode = self.mode().map_err(Error::Message)?;
        }

        let url = url::Url::parse(&request.url)
            .map_err(|error| Error::Message(format!("invalid request URL: {error}")))?;
        request.body = self.render(&url, &mut request.headers, &mut request.cookies, resolve)?;
        request.proxy = transport::proxy(self.proxy.as_ref())?;
        request.tls = transport::tls(self.tls.as_ref())?;
        request.middlewares.clone_from(&self.middlewares);
        Ok(())
    }

    pub(crate) fn render(
        &self,
        url: &url::Url,
        headers: &mut Headers,
        cookies: &mut Cookies,
        resolve: impl Fn(&str) -> Option<Value>,
    ) -> Result<Body, Error> {
        for (key, value) in &self.headers {
            if key.eq_ignore_ascii_case("cookie") {
                return Err(Error::Message(
                    "Cookie header is reserved; use cookies instead".to_string(),
                ));
            }
            let value = template::render(value, &resolve)?;
            let value = template::scalar(&value, &format!("header {key}"))?;
            headers.try_set(key, &value).map_err(|error| {
                Error::Message(format!("invalid request header {key}: {error}"))
            })?;
        }
        for (key, value) in &self.cookies {
            let value = template::render(value, &resolve)?;
            let value = template::scalar(&value, &format!("cookie {key}"))?;
            cookies.insert(url, key, &value).map_err(|error| {
                Error::Message(format!("invalid request cookie {key}: {error}"))
            })?;
        }

        self.body
            .as_ref()
            .map(|body| template::render(body, &resolve))
            .transpose()?
            .as_ref()
            .map_or_else(|| body::build(None), |value| body::build(Some(value)))
    }
}

fn check_scalar(node: &str, name: &str, value: &Value) -> Result<(), Error> {
    if matches!(value, Value::String(_) | Value::Bool(_) | Value::Number(_)) {
        Ok(())
    } else {
        Err(Error::Message(format!(
            "node {node} {name} must be a string, number, or boolean"
        )))
    }
}

fn check_header_value(node: &str, name: &str, value: &Value) -> Result<(), Error> {
    let value = template::render(value, &|_| Some(Value::String("value".to_string())))?;
    let value = template::scalar(&value, name)?;
    http::header::HeaderValue::from_str(&value).map_err(|error| {
        Error::Message(format!("node {node} has an invalid {name} value: {error}"))
    })?;
    Ok(())
}

fn check_cookie(node: &str, name: &str, value: &Value) -> Result<(), Error> {
    let value = template::render(value, &|_| Some(Value::String("value".to_string())))?;
    let value = template::scalar(&value, &format!("cookie {name}"))?;
    crate::net::cookies::validate(name, &value).map_err(|error| {
        Error::Message(format!("node {node} has an invalid cookie {name}: {error}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_fields_during_deserialization() {
        let error = serde_json::from_value::<Config>(serde_json::json!({
            "method": "GET",
            "user_agent": "crawler"
        }))
        .unwrap_err();

        assert!(error.to_string().contains("unknown field `user_agent`"));
    }

    #[test]
    fn debug_redacts_transport_values() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "headers": {"Authorization": "header-secret"},
            "cookies": {"session": "cookie-secret"},
            "body": {"token": "body-secret"},
            "proxy": {"url": "http://proxy-user:proxy-password@localhost:8080"},
            "tls": {"verify": false}
        }))
        .unwrap();

        let debug = format!("{config:?}");

        for secret in [
            "header-secret",
            "cookie-secret",
            "body-secret",
            "proxy-user",
            "proxy-password",
        ] {
            assert!(!debug.contains(secret), "Debug exposed {secret}: {debug}");
        }
        assert!(debug.contains("headers_len: 1"));
        assert!(debug.contains("cookies_len: 1"));
        assert!(debug.contains("has_body: true"));
    }

    #[test]
    fn rejects_invalid_literal_header_and_cookie_values() {
        let header = serde_json::from_value::<Config>(serde_json::json!({
            "headers": {"X-Test": "line one\nline two"}
        }))
        .unwrap();
        assert!(header.validate("index", None).is_err());

        let cookie = serde_json::from_value::<Config>(serde_json::json!({
            "cookies": {"session": "line one\nline two"}
        }))
        .unwrap();
        assert!(cookie.validate("index", None).is_err());
    }

    #[test]
    fn rejects_cookie_header_in_favor_of_the_cookie_store() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "headers": {"COOKIE": "sid=one"}
        }))
        .unwrap();

        let error = config.validate("index", None).unwrap_err();

        assert!(error.to_string().contains("use cookies instead"));
    }

    #[test]
    fn validates_and_applies_the_response_body_limit() {
        let invalid = serde_json::from_value::<Config>(serde_json::json!({
            "max_body_bytes": 0
        }))
        .unwrap();
        assert!(invalid.validate("detail", None).is_err());

        let config = serde_json::from_value::<Config>(serde_json::json!({
            "max_body_bytes": 4_096
        }))
        .unwrap();
        let mut request = Request::new("https://example.com").unwrap();

        config.apply_with(&mut request, |_| None).unwrap();

        assert_eq!(request.max_body_bytes, Some(4_096));
    }

    #[test]
    fn validates_and_applies_the_requeue_limit() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "requeue_limit": 2
        }))
        .unwrap();
        config.validate("detail", None).unwrap();

        let mut request = Request::new("https://example.com").unwrap();
        config.apply_with(&mut request, |_| None).unwrap();

        assert_eq!(request.requeue_limit, 2);

        for limit in [-1, crate::net::request::MAX_REQUEUES + 1] {
            let config = serde_json::from_value::<Config>(serde_json::json!({
                "requeue_limit": limit
            }))
            .unwrap();
            assert!(config.validate("detail", None).is_err());
        }
        for field in ["max_retry_count", "requeue_count"] {
            assert!(serde_json::from_value::<Config>(serde_json::json!({ (field): 1 })).is_err());
        }
    }

    #[test]
    fn validates_header_templates_with_safe_placeholders() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "headers": {"X-Trace": "prefix-{vals.trace_id}"},
            "cookies": {"session": "{vals.session_id}"}
        }))
        .unwrap();

        config.validate("index", None).unwrap();
    }

    #[test]
    fn rejects_case_insensitive_duplicate_header_names() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "headers": {
                "X-Trace": "one",
                "x-trace": "two"
            }
        }))
        .unwrap();

        let error = config.validate("index", None).unwrap_err();

        assert!(error.to_string().contains("duplicate header name"));
    }

    #[test]
    fn request_header_config_overrides_inherited_name_case_insensitively() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "headers": {"authorization": "new"}
        }))
        .unwrap();
        let mut request = Request::new("https://example.com")
            .unwrap()
            .with_header("Authorization", "old")
            .unwrap();

        config.apply_with(&mut request, |_| None).unwrap();

        assert_eq!(request.headers.len(), 1);
        assert_eq!(
            request
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            Some("new")
        );
    }
}
