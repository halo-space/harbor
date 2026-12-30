pub use crate::error::config::Error;

mod validate;

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::graph;
use crate::harbor;
use crate::net::{Cookies, Headers, Request};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub spider: harbor::SpiderConfig,
    pub graph: graph::Config,
    #[serde(default)]
    pub item: Option<crate::item::Config>,
}

impl fmt::Debug for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Config")
            .field("spider", &self.spider.name)
            .field("nodes", &self.graph.nodes.len())
            .field("edges", &self.graph.edges.len())
            .field("has_item", &self.item.is_some())
            .finish()
    }
}

impl Config {
    pub async fn load(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        let content = tokio::fs::read_to_string(path).await?;
        Self::from_yaml(&content)
    }

    pub fn from_yaml(content: &str) -> Result<Self, Error> {
        let config = serde_saphyr::from_str::<Self>(content)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), Error> {
        validate::check(self)
    }

    pub fn next_trace_id(&self) -> String {
        crate::trace::next_id()
    }

    pub fn initial_requests(
        &self,
        task_id: impl Into<String>,
        trace_id: impl Into<String>,
        vals: HashMap<String, Value>,
    ) -> Result<Vec<Request>, Error> {
        self.initial_requests_with_topic(task_id, trace_id, vals, None)
    }

    pub(crate) fn initial_requests_with_topic(
        &self,
        task_id: impl Into<String>,
        trace_id: impl Into<String>,
        vals: HashMap<String, Value>,
        fallback_topic: Option<&str>,
    ) -> Result<Vec<Request>, Error> {
        self.validate()?;

        let task_id = task_id.into();
        let trace_id = trace_id.into();
        let mut requests = Vec::with_capacity(self.spider.start.len());
        for spec in &self.spider.start {
            let Some(url) = allowed_start(spec, &vals)? else {
                continue;
            };
            let mut request =
                Request::new(url.clone()).map_err(|error| Error::Message(error.to_string()))?;
            request.set_node(spec.node.clone());
            request.task_id.clone_from(&task_id);
            request.trace_id.clone_from(&trace_id);
            request.priority = spec.priority.or(self.spider.priority).unwrap_or_default();
            let request_vals = self.start_vals(spec, &vals, fallback_topic)?;
            spec.transport.apply_with(&mut request, |name| {
                resolve_start(name, &url, &spec.node, &request_vals)
            })?;
            request.vals = request_vals;
            request.scroll = spec.scroll.clone();
            requests.push(request);
        }
        Ok(requests)
    }

    pub(crate) fn validate_start(&self, params: &HashMap<String, Value>) -> Result<(), Error> {
        for spec in &self.spider.start {
            let url = start_url(spec, params)?;
            let parsed = Request::parse_url(&url)
                .map_err(|error| Error::Message(format!("invalid spider.start URL: {error}")))?;
            // Only an explicit DSL topic is known before the Worker supplies its fallback.
            let vals = self.start_vals(spec, params, Some("value"))?;
            spec.transport
                .render(&parsed, &mut Headers::new(), &mut Cookies::new(), |name| {
                    resolve_start(name, &url, &spec.node, &vals)
                })?;
        }
        Ok(())
    }

    fn start_vals(
        &self,
        spec: &graph::request::Spec,
        params: &HashMap<String, Value>,
        fallback_topic: Option<&str>,
    ) -> Result<HashMap<String, Value>, Error> {
        let mut vals = params.clone();
        let topic = self
            .spider
            .topic
            .as_deref()
            .or(fallback_topic)
            .unwrap_or(&self.spider.name);
        vals.insert("topic".into(), Value::from(topic));
        for (name, value) in &spec.vals {
            vals.insert(name.clone(), start_value(value, params)?);
        }
        Ok(vals)
    }
}

fn resolve_start(
    name: &str,
    url: &str,
    node: &str,
    vals: &HashMap<String, Value>,
) -> Option<Value> {
    match name {
        "request.url" => Some(Value::from(url)),
        "request.node" => Some(Value::from(node)),
        "idx" | "topic" => vals.get(name).cloned(),
        name => vals.get(name.strip_prefix("vals.")?).cloned(),
    }
}

pub(crate) fn allowed_start(
    spec: &graph::request::Spec,
    params: &HashMap<String, Value>,
) -> Result<Option<String>, Error> {
    let url = start_url(spec, params)?;
    if !spec.allow_url_pattern.is_empty() {
        let parsed = Request::parse_url(&url).map_err(|error| Error::Message(error.to_string()))?;
        if !spec.allows(parsed.as_str()) {
            return Ok(None);
        }
    }
    Ok(Some(url))
}

fn start_url(
    spec: &crate::graph::request::Spec,
    vals: &HashMap<String, Value>,
) -> Result<String, Error> {
    let value = start_value(&spec.url, vals)?;
    match value {
        Value::String(url) if !url.is_empty() => Ok(url),
        _ => Err(Error::Message(
            "spider.start url must be a non-empty string".to_string(),
        )),
    }
}

fn start_value(
    reference: &crate::graph::rules::ValueRef,
    vals: &HashMap<String, Value>,
) -> Result<Value, Error> {
    if let Some(value) = &reference.value {
        return Ok(value.clone());
    }
    let Some(path) = reference.from.as_deref() else {
        return Err(Error::Message(
            "request value requires from or value".to_string(),
        ));
    };
    let name = path
        .strip_prefix("$vals.")
        .ok_or_else(|| Error::Message(format!("unsupported start reference: {path}")))?;
    vals.get(name)
        .cloned()
        .ok_or_else(|| Error::Message(format!("undefined start value: {path}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::{Body, Method};

    const RULES: &str = r#"
spider:
  name: books
  priority: 7
  start:
    - node: index
      url: https://example.com/
      protocol: http
      download_mode: http
      method: POST
      timeout: 30000
      max_body_bytes: 1048576
      dont_filter: true
      headers:
        Accept: text/html
      cookies:
        region: cn
      body:
        kind: json
        data:
          page: 1

graph:
  nodes:
    index:
      binds: {}
  edges: []

item:
  schema:
    fields: {}
"#;

    #[cfg(not(feature = "browser"))]
    #[test]
    fn login_requires_browser_support() {
        let rules = r#"
spider:
  name: books
  login: {login_key: reader, url: https://example.com/login, check: {cookie: session}}
  start: [{node: index, url: https://example.com/}]
graph:
  nodes: {index: {}}
  edges: []
"#;
        let error = Config::from_yaml(rules).unwrap_err().to_string();
        assert!(
            error.contains("spider.login requires the `browser` feature"),
            "{error}"
        );
    }

    #[test]
    #[cfg(feature = "browser")]
    fn scroll_keys_must_exist_on_the_node_that_parses_the_response() {
        let yaml = r#"
spider:
  name: books
  start:
    - {node: index, url: https://example.org, download_mode: browser, scroll: {key: "$fields.urls"}}
graph:
  nodes:
    index:
      fields:
        urls: {selectors: [{kind: css, expr: "a::attr(href)"}]}
    detail:
      fields:
        ids: {selectors: [{kind: css, expr: "div::attr(id)"}]}
      binds:
        keys: {kind: pipeline, from: "$fields.ids", transforms: [{kind: trim}]}
  edges:
    - from: index
      kind: request
      request: {node: detail, url: "/detail", download_mode: browser, scroll: {key: "$binds.keys"}}
"#;
        Config::from_yaml(yaml).unwrap();
        for (path, invalid) in [
            ("$fields.urls", "$fields.ids"),
            ("$binds.keys", "$fields.urls"),
            ("$fields.urls", "$vals.url"),
            ("$fields.urls", ""),
        ] {
            let err = Config::from_yaml(&yaml.replace(path, invalid)).unwrap_err();
            assert!(err.to_string().contains("scroll.key"), "{err}");
        }
    }

    #[test]
    fn download_options_are_checked_on_start_and_follow_up_requests() {
        let rules = r#"
spider:
  name: books
  start: [{node: index, url: https://example.com/, START}]
graph:
  nodes: {index: {}, detail: {}}
  edges:
    - from: index
      kind: request
      request: {node: detail, url: https://example.com/book, NEXT}
"#;
        let browser = "download_mode: Browser, method: get, wait_selector: '.book', scroll: {}, block_resources: [image, font, media, stylesheet]";
        let valid = if cfg!(feature = "browser") {
            browser
        } else {
            for (start, next, location) in [
                (browser, "method: get", "spider.start node index"),
                ("method: get", browser, "request edge from index to detail"),
            ] {
                let error = Config::from_yaml(&rules.replace("START", start).replace("NEXT", next))
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains(location) && error.contains("`browser` feature"),
                    "{error}"
                );
            }
            "method: get"
        };
        Config::from_yaml(&rules.replace("START", valid).replace("NEXT", valid)).unwrap();
        for (invalid, expected) in [
            ("wait_selector: '.book'", "wait_selector"),
            ("download_mode: http, scroll: {}", "scroll"),
            ("block_resources: [image]", "block_resources"),
            (
                "download_mode: http, block_resources: []",
                "block_resources",
            ),
            ("download_mode: browser, method: POST", "only supports GET"),
            ("download_mode: browser, body: {data: 1}", "request.body"),
        ] {
            for (start, next, location) in [
                (invalid, valid, "spider.start node index"),
                (valid, invalid, "request edge from index to detail"),
            ] {
                let error = Config::from_yaml(&rules.replace("START", start).replace("NEXT", next))
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains(location) && error.contains(expected),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn browser_blocks_only_optional_resource_types() {
        let rules = r#"
spider:
  name: books
  start:
    - node: index
      url: https://example.com
      download_mode: browser
      block_resources: [RESOURCE]
graph:
  nodes: {index: {}}
"#;
        for resource in ["document", "script", "xhr", "fetch", "unknown"] {
            let error = Config::from_yaml(&rules.replace("RESOURCE", resource))
                .unwrap_err()
                .to_string();
            assert!(error.contains(resource), "{error}");
        }
    }

    #[test]
    fn unknown_dsl_fields_are_rejected() {
        let rules = RULES.replace("name: books", "name: books\n  allow_domains: [example.com]");

        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("allow_domains"));
    }

    #[test]
    fn fields_accept_only_the_selectors_key() {
        let yaml = RULES.replace(
            "binds: {}",
            "fields: {title: {selectors: [{kind: css, expr: 'h1::text'}]}}",
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let field = &config.graph.nodes["index"].fields["title"];
        assert_eq!(field.selectors[0].expr(), "h1::text");
        let encoded = serde_json::to_value(field).unwrap();
        assert_eq!(encoded["selectors"][0]["kind"], "css");
        assert!(encoded.get("extractors").is_none());

        let old = yaml.replace("selectors:", "extractors:");
        let error = Config::from_yaml(&old).unwrap_err().to_string();
        assert!(
            error.contains("unknown field") && error.contains("extractors"),
            "{error}"
        );
    }

    #[test]
    fn invalid_css_options_are_rejected_during_loading() {
        let rules = r#"
spider:
  name: healing
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index:
      fields:
          title:
            selectors:
              - kind: css
                expr: h1.title::text
                args:
                  healing:
                    min: 1.2
  edges: []
"#;
        let error = Config::from_yaml(rules).unwrap_err();
        assert!(error.to_string().contains("healing min"));

        let unknown = rules.replace("min: 1.2", "min: 0.8\n                    weight: 2");
        let error = Config::from_yaml(&unknown).unwrap_err();
        assert!(error.to_string().contains("unknown field"));
    }

    #[test]
    fn invalid_css_selectors_are_rejected_during_loading() {
        let rules = r#"
spider:
  name: invalid-css
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index:
      fields:
          title:
            selectors:
              - kind: css
                expr: "h1["
  edges: []
"#;

        let error = Config::from_yaml(rules).unwrap_err();
        assert!(error.to_string().contains("invalid css selector"));
    }

    #[test]
    fn ai_selector_only_accepts_a_prompt() {
        let rules = r#"
spider:
  name: ai
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index:
      fields:
          article:
            selectors:
              - kind: ai
                expr: 提取文章并返回 JSON
  edges: []
"#;
        if cfg!(feature = "ai") {
            Config::from_yaml(rules).unwrap();
        } else {
            let error = Config::from_yaml(rules).unwrap_err().to_string();
            assert!(
                error.contains("node index field article") && error.contains("`ai` feature"),
                "{error}"
            );
        }

        let old_args = rules.replace(
            "                expr: 提取文章并返回 JSON",
            "                expr: 提取文章并返回 JSON\n                args:\n                  base_url: https://api.example.com/v1\n                  api_key: env:OPENAI_API_KEY\n                  model_name: model",
        );
        let error = Config::from_yaml(&old_args).unwrap_err();
        let error = error.to_string();
        assert!(error.contains("unknown field"));
        assert!(error.contains("args"));

        for provider_field in [
            "base_url: https://api.example.com/v1",
            "api_key: env:OPENAI_API_KEY",
            "model_name: model",
        ] {
            let rules = rules.replace(
                "                expr: 提取文章并返回 JSON",
                &format!(
                    "                expr: 提取文章并返回 JSON\n                {provider_field}"
                ),
            );
            let error = Config::from_yaml(&rules).unwrap_err();
            assert!(error.to_string().contains("unknown field"));
        }
    }

    #[test]
    fn ai_selector_prompt_cannot_be_empty() {
        let rules = r#"
spider:
  name: ai
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index:
      fields:
          article:
            selectors:
              - kind: ai
                expr: "  "
  edges: []
"#;

        let error = Config::from_yaml(rules).unwrap_err();
        assert!(error.to_string().contains("selector expr is empty"));
    }

    #[cfg(feature = "ai")]
    #[test]
    fn selectors_survive_snapshot_round_trip() {
        let rules = r#"
spider:
  name: selectors
  start: [{node: index, url: https://example.com}]
graph:
  nodes:
    index:
      fields:
          title:
            selectors:
              - kind: css
                expr: h1.title::text
                args:
                  healing:
                    min: 0.7
          article:
            selectors:
              - kind: ai
                expr: 提取文章并返回 JSON
          codes:
            selectors:
              - kind: json
                expr: $.data.diff[*].f12
  edges: []
"#;
        let config = Config::from_yaml(rules).unwrap();
        let encoded = serde_json::to_value(crate::trace::Snapshot::rules("task", config)).unwrap();
        assert!(
            encoded["dsl"]["graph"]["nodes"]["index"]["fields"]["title"]
                .get("required")
                .is_none()
        );
        assert_eq!(
            encoded["dsl"]["graph"]["nodes"]["index"]["fields"]["article"]["selectors"][0],
            serde_json::json!({
                "kind": "ai",
                "expr": "提取文章并返回 JSON",
            })
        );
        let restored = serde_json::from_value::<crate::trace::Snapshot>(encoded)
            .unwrap()
            .dsl
            .unwrap();
        let fields = &restored.graph.nodes["index"].fields;

        let graph::rules::Selector::Css { args, .. } = &fields["title"].selectors[0] else {
            panic!("title selector must remain CSS");
        };
        assert_eq!(args.healing().unwrap().min(), 0.7);

        let graph::rules::Selector::Ai { expr, .. } = &fields["article"].selectors[0] else {
            panic!("article selector must remain AI");
        };
        assert_eq!(expr, "提取文章并返回 JSON");

        let graph::rules::Selector::Json { expr, .. } = &fields["codes"].selectors[0] else {
            panic!("codes selector must remain JSON");
        };
        assert_eq!(expr, "$.data.diff[*].f12");
    }

    #[test]
    fn node_fields_reject_required_even_when_false() {
        for flag in [true, false] {
            let rules = format!(
                r#"
spider:
  name: news
  start: [{{node: index, url: https://example.com}}]
graph:
  nodes:
    index:
      fields:
        title:
          required: {flag}
          selectors: [{{kind: css, expr: "h1::text"}}]
"#
            );
            let error = Config::from_yaml(&rules).unwrap_err().to_string();
            assert!(
                error.contains("unknown field") && error.contains("required"),
                "{error}"
            );
        }
    }

    #[test]
    fn json_selector_is_validated_during_loading() {
        let rules = r#"
spider:
  name: market
  start:
    - node: index
      url: "https://push2.eastmoney.com/api/qt/ulist/get?fltt=2&secids=1.601398,1.600036,1.600030,1.601318,0.300059,1.600705&fields=f12,f14&np=1&pn=1&pz=6"
graph:
  nodes:
    index:
      fields:
          quotes:
            selectors:
              - kind: json
                expr: $.data.diff[*]
          stock_codes:
            selectors:
              - kind: json
                expr: $.data.diff[*].f12
          total:
            selectors:
              - kind: json
                expr: $.data.total
  edges:
    - from: index
      kind: item
      fn: save
      vals:
        quotes: {from: $fields.quotes}
        stock_codes: {from: $fields.stock_codes}
        total: {from: $fields.total}
item:
  schema:
    fields:
      quotes: {type: array}
      stock_codes: {type: array}
      total: {type: int}
"#;

        let config = Config::from_yaml(rules).unwrap();
        assert_eq!(config.graph.edges.len(), 1);
        assert_eq!(config.graph.edges[0].kind, graph::edge::Kind::Item);
        assert_eq!(config.graph.edges[0].function.as_deref(), Some("save"));

        let invalid = rules.replace("$.data.diff[*].f12", "$.data[");
        let error = Config::from_yaml(&invalid).unwrap_err();
        assert!(error.to_string().contains("invalid JSONPath"));

        let empty = rules.replace("$.data.diff[*].f12", "\"  \"");
        let error = Config::from_yaml(&empty).unwrap_err();
        assert!(error.to_string().contains("selector expr is empty"));

        let unknown = rules.replace(
            "                expr: $.data.diff[*].f12",
            "                expr: $.data.diff[*].f12\n                args: {}",
        );
        let error = Config::from_yaml(&unknown).unwrap_err();
        assert!(error.to_string().contains("unknown field"));
    }

    #[test]
    fn start_patterns_are_local_and_survive_snapshot_roundtrips() {
        let config = Config::from_yaml(
            r#"
spider:
  name: books
  start:
    - node: index
      url: {from: "$vals.entry"}
      allow_url_pattern: ['^https://example\.com/books$', '^https://example\.com/detail/\d+\.html\?id=1#info$']
    - node: index
      url: 'https://example.com/detail/2.html?id=1#info'
      allow_url_pattern: ['^https://example\.com/detail/\d+\.html$']
    - node: index
      url: https://example.com/other
      allow_url_pattern: []
graph: {nodes: {index: {}}}
"#,
        ).unwrap();
        let snapshot = crate::trace::Snapshot::rules("books", config);
        let stored = serde_json::to_value(snapshot).unwrap();
        let patterns = &stored["dsl"]["spider"]["start"][0]["allow_url_pattern"];
        assert_eq!(
            patterns[1],
            r"^https://example\.com/detail/\d+\.html\?id=1#info$"
        );
        let restored: crate::trace::Snapshot = serde_json::from_value(stored).unwrap();
        let url = "https://example.com/detail/1.html?id=1#info";
        let requests = restored
            .dsl
            .unwrap()
            .initial_requests(
                "books",
                "trace",
                HashMap::from([("entry".into(), Value::from(url))]),
            )
            .unwrap();
        assert_eq!(
            requests.iter().map(|r| r.url.as_str()).collect::<Vec<_>>(),
            [url, "https://example.com/other"]
        );
    }

    #[test]
    fn invalid_start_and_edge_patterns_are_rejected_while_loading_rules() {
        for (start, child) in [
            ("['ok', '(']", "[]"),
            ("[]", "['ok', '(']"),
            ("['ok', '']", "[]"),
            ("[]", "['ok', '   ']"),
        ] {
            let yaml = format!(
                r#"
spider:
  name: list
  start:
    - node: index
      url: https://example.com/
      allow_url_pattern: {start}
graph:
  nodes: {{index: {{}}, detail: {{}}}}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: /detail/1
        allow_url_pattern: {child}
"#
            );
            let error = Config::from_yaml(&yaml).unwrap_err().to_string();
            assert!(error.contains("allow_url_pattern[1]"), "{error}");
        }
    }

    #[test]
    fn one_start_url_generates_one_initial_request() {
        let config = Config::from_yaml(RULES).unwrap();
        let requests = config
            .initial_requests("task-1", "trace-1", HashMap::new())
            .unwrap();

        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.task_id, "task-1");
        assert_eq!(request.trace_id, "trace-1");
        assert_eq!(request.node_key(), "index");
        assert_eq!(request.priority, 7);
        assert_eq!(request.method, Method::Post);
        assert_eq!(request.timeout, Some(30_000));
        assert_eq!(request.max_body_bytes, Some(1_048_576));
        assert!(request.dont_filter);
        assert_eq!(request.headers.get("Accept").unwrap(), "text/html");
        assert_eq!(
            request
                .cookies
                .get(&url::Url::parse(&request.url).unwrap(), "region"),
            Some("cn")
        );
        assert!(matches!(request.body, Body::Json(_)));
    }

    #[test]
    fn trace_ids_use_uuid_v7() {
        let config = Config::from_yaml(RULES).unwrap();
        let first = config.next_trace_id();
        let second = config.next_trace_id();

        assert_ne!(first, second);
        let uuid = first.strip_prefix("trace_").unwrap();
        let uuid = uuid::Uuid::parse_str(uuid).unwrap();
        assert_eq!(uuid.get_version(), Some(uuid::Version::SortRand));
    }

    #[test]
    fn initial_request_count_matches_start_specs() {
        let rules = RULES.replace(
            "    - node: index\n      url: https://example.com/",
            "    - node: index\n      url: https://example.com/one\n    - node: index\n      url: https://example.com/two",
        );
        let config = Config::from_yaml(&rules).unwrap();
        let requests = config
            .initial_requests("task-1", "trace-1", HashMap::new())
            .unwrap();

        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].trace_id, requests[1].trace_id);
        assert_ne!(requests[0].id, requests[1].id);
        assert_ne!(requests[0].url, requests[1].url);
    }

    #[test]
    fn rules_reject_field_constraints_on_validate_middleware() {
        let rules = RULES.replace(
            "      binds: {}",
            "      middlewares:\n        - {name: validate, hook: before_item, args: {required: [code]}}",
        );
        let error = Config::from_yaml(&rules).unwrap_err().to_string();
        assert!(
            error.contains("validate") && error.contains("item.schema.fields"),
            "{error}"
        );
    }

    #[test]
    fn missing_start_spec_node_is_rejected() {
        let rules = RULES.replace("    - node: index", "    - node: missing");
        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("spider.start node"));
    }

    #[test]
    fn rejects_request_only_item_middleware_on_load() {
        for spec in [
            r#"{name: dedup, args: {key: ["$request.url"]}}"#,
            "{name: rate_limit, args: {qps: 1}}",
        ] {
            let yaml = format!(
                "spider: {{name: test, start: [{{node: index, url: 'https://example.com'}}]}}\n\
                 graph: {{nodes: {{index: {{middlewares: [{spec}]}}}}}}"
            );
            let error = Config::from_yaml(&yaml).unwrap_err().to_string();
            assert!(
                error.contains("node index has invalid Item middleware"),
                "{error}"
            );
        }
    }

    #[test]
    fn item_download_rejects_a_key_on_load_even_when_skipped() {
        for spec in [
            "{name: download, hook: before_item, key: images}",
            "{name: download, key: images, skip: true}",
        ] {
            let yaml = format!(
                "spider: {{name: test, start: [{{node: index, url: 'https://example.com'}}]}}\n\
                 graph: {{nodes: {{index: {{middlewares: [{spec}]}}}}}}"
            );
            let error = Config::from_yaml(&yaml).unwrap_err().to_string();
            assert!(
                error.contains("node index")
                    && error.contains("download")
                    && error.contains("omit key"),
                "{error}"
            );
        }
    }

    #[test]
    fn item_dedup_rejects_unknown_schema_fields() {
        let mut config = Config::from_yaml(RULES).unwrap();
        let node = config.graph.nodes.get_mut("index").unwrap();
        node.middlewares.push(
            crate::middleware::Spec::new("dedup")
                .hook("before_item")
                .args(serde_json::json!({"key": ["$item.tilte"]})),
        );
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("dedup field tilte"));
    }

    #[test]
    fn item_length_validator_requires_a_non_negative_integer() {
        let rules = RULES.replace(
            "    fields: {}",
            "    fields:\n      title:\n        type: string\n        rules:\n          - {len: 1.5}",
        );
        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("invalid item schema"));
    }

    #[test]
    fn media_processing_field_requires_array_schema() {
        let rules = RULES.replace(
            "      binds: {}",
            "      fields:\n        cover:\n          kind: image\n      binds: {}",
        );
        let rules = rules.replace(
            "item:\n  schema:\n    fields: {}",
            "item:\n  schema:\n    fields:\n      cover:\n        type: string",
        );

        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("must use halo-validator type array")
        );
    }

    #[test]
    fn bind_forward_reference_is_evaluated_in_dependency_order() {
        let rules = RULES.replace(
            "      binds: {}",
            "      binds:\n        first:\n          kind: pipeline\n          from: $binds.second\n        second:\n          kind: pipeline\n          from: $response.url",
        );
        let config = Config::from_yaml(&rules).unwrap();
        assert!(
            config.graph.nodes["index"]
                .binds
                .keys()
                .map(String::as_str)
                .eq(["second", "first"])
        );
        let error = Config::from_yaml(&rules.replace("from: $response.url", "from: $binds.first"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("index") && error.contains("first -> second -> first"),
            "{error}"
        );
        let error = Config::from_yaml(&rules.replace("$binds.second", "$binds.first"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("first -> first"), "{error}");
        let error = Config::from_yaml(&rules.replace("$binds.second", "$binds.absent"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("undefined value reference: $binds.absent"),
            "{error}"
        );
    }

    #[test]
    fn binds_follow_template_and_transform_dependencies_after_snapshot_restore() {
        let rules = RULES.replace(
            "      binds: {}",
            r#"
      binds:
        link:
          kind: pipeline
          from: $binds.path
          transforms: [{kind: url_join, base_url: $binds.base}]
        path:
          kind: template
          template: "/list?p={p}&copy={copy}"
          vars: {p: {from: $binds.next_page}, copy: {from: $binds.next_page}}
        next_page:
          kind: pipeline
          from: $vals.page
          transforms: [{kind: add, value: $binds.step}]
        base: {kind: pipeline, from: $response.url}
        step: {kind: pipeline, from: $vals.step}
"#,
        );
        let mut config = Config::from_yaml(&rules).unwrap();
        let node = config.graph.nodes.get_mut("index").unwrap();
        assert!(node.binds.keys().map(String::as_str).eq([
            "step",
            "next_page",
            "path",
            "base",
            "link"
        ]));
        node.binds.reverse();
        config.validate().unwrap();
        let snapshot = crate::trace::Snapshot::rules("books", config);
        let encoded = serde_json::to_value(snapshot).unwrap();
        assert!(encoded["dsl"]["graph"]["nodes"]["index"]["binds"].is_object());
        let restored: crate::trace::Snapshot = serde_json::from_value(encoded).unwrap();
        restored.validate().unwrap();
        let config = restored.dsl.unwrap();
        let binds = &config.graph.nodes["index"].binds;
        for (dependency, dependent) in [
            ("step", "next_page"),
            ("next_page", "path"),
            ("path", "link"),
            ("base", "link"),
        ] {
            assert!(
                binds.get_index_of(dependency).unwrap() < binds.get_index_of(dependent).unwrap()
            );
        }
        for (from, to) in [
            ("$vals.step", "$binds.path"),
            ("$response.url", "$binds.link"),
        ] {
            let error = Config::from_yaml(&rules.replace(from, to))
                .unwrap_err()
                .to_string();
            assert!(error.contains("cyclic binds"), "{error}");
        }
    }

    #[test]
    fn bind_template_is_validated_before_execution() {
        let rules = RULES.replace(
            "      binds: {}",
            "      binds:\n        title:\n          kind: template\n          template: '{missing}'\n          vars: {}",
        );
        let error = Config::from_yaml(&rules).unwrap_err();
        assert!(error.to_string().contains("template variable is undefined"));

        let malformed = rules.replace("'{missing}'", "'{missing'");
        let error = Config::from_yaml(&malformed).unwrap_err();
        assert!(error.to_string().contains("invalid template"));
    }

    #[test]
    fn initial_request_templates_render_from_start_vals() {
        let rules = RULES
            .replace("  name: books", "  name: books\n  topic: x-posts")
            .replace("Accept: text/html", "Accept: \"{vals.content_type}\"")
            .replace("region: cn", "region: \"{vals.region}\"")
            .replace("page: 1", "page: \"{vals.page}\"");
        let config = Config::from_yaml(&rules).unwrap();
        let vals = HashMap::from([
            ("content_type".to_string(), Value::from("application/json")),
            ("region".to_string(), Value::from("cn")),
            ("page".to_string(), Value::from(2)),
        ]);

        let requests = config.initial_requests("task-1", "trace-1", vals).unwrap();

        assert_eq!(requests[0].vals["topic"], "x-posts");

        assert_eq!(
            requests[0].headers.get("Accept").unwrap(),
            "application/json"
        );
        assert_eq!(
            requests[0]
                .cookies
                .get(&url::Url::parse(&requests[0].url).unwrap(), "region"),
            Some("cn")
        );
        let Body::Json(body) = &requests[0].body else {
            panic!("expected a JSON body");
        };
        assert_eq!(body["page"], Value::from(2));
    }

    #[test]
    fn initial_request_topic_prefers_dsl_then_engine_fallback() {
        let config = Config::from_yaml(RULES).unwrap();
        let fallback = config
            .initial_requests_with_topic("task-1", "trace-1", HashMap::new(), Some("engine-topic"))
            .unwrap();
        assert_eq!(fallback[0].vals["topic"], "engine-topic");

        let config =
            Config::from_yaml(&RULES.replace("  name: books", "  name: books\n  topic: dsl-topic"))
                .unwrap();
        let dsl = config
            .initial_requests_with_topic("task-1", "trace-1", HashMap::new(), Some("engine-topic"))
            .unwrap();
        assert_eq!(dsl[0].vals["topic"], "dsl-topic");
    }

    #[test]
    fn invalid_request_template_is_rejected_during_validation() {
        let rules = RULES.replace("Accept: text/html", "Accept: \"{content_type\"");
        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("invalid template"));
    }

    #[test]
    fn transform_arguments_are_validated_before_execution() {
        let rules = RULES.replace(
            "      binds: {}",
            "      binds:\n        url:\n          kind: pipeline\n          from: $response.url\n          transforms:\n            - {kind: trim, unexpected: true}",
        );
        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("does not accept arguments"));
    }

    #[test]
    fn url_join_reference_is_validated_before_execution() {
        let rules = RULES.replace(
            "      binds: {}",
            "      binds:\n        url:\n          kind: pipeline\n          from: $response.url\n          transforms:\n            - {kind: url_join, base_url: $binds.missing}",
        );
        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("$binds.missing"));
    }

    #[test]
    fn url_join_requires_a_usable_literal_base_url() {
        let rules = RULES.replace(
            "      binds: {}",
            "      binds:\n        url:\n          kind: pipeline\n          from: $response.url\n          transforms:\n            - {kind: url_join, base_url: 'mailto:test@example.com'}",
        );

        let error = Config::from_yaml(&rules).unwrap_err();

        assert!(error.to_string().contains("cannot be used as a base URL"));
    }
}
