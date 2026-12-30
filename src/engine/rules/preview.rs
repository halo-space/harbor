use std::sync::Arc;

use futures_util::StreamExt;
use indexmap::IndexMap;
use serde_json::Value;

use super::{Rules, executor};
use crate::middleware::registry::Output;
use crate::{downloader, graph, item, middleware, net, trace};

/// In-memory output of a single Rules node. Requests and responses can contain
/// credentials: inspect only the fields you need instead of logging the whole preview.
#[derive(Default)]
pub struct Preview {
    pub node: String,
    pub response: Option<net::Response>,
    pub fields: IndexMap<String, Value>,
    /// Attempts in execution order, grouped by field. Expressions may include AI prompts.
    pub matches: IndexMap<String, Vec<Match>>,
    pub binds: IndexMap<String, Value>,
    pub edges: Vec<Edge>,
    pub requests: Vec<net::Request>,
    pub items: Vec<item::Values>,
    pub errors: Vec<Error>,
}

#[derive(Debug, serde::Serialize)]
pub struct Match {
    /// Source of the row, for example `$fields.funds`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub each: Option<String>,
    /// One-based input position before conditions and filtering.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row: Option<usize>,
    /// Zero-based position in the field's selectors.
    pub index: usize,
    pub selector: &'static str,
    pub expr: String,
    /// exact, healing, miss, or error (see Preview.errors).
    pub kind: &'static str,
    /// Hits before collapsing the field, excluding empty row placeholders.
    pub count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
}

impl Match {
    pub(super) fn new(index: usize, selector: &graph::rules::Selector) -> Self {
        use graph::rules::Selector;
        Self {
            each: None,
            row: None,
            index,
            selector: match selector {
                Selector::Css { .. } => "css",
                Selector::XPath { .. } => "xpath",
                Selector::Json { .. } => "json",
                Selector::Regex { .. } => "regex",
                Selector::Ai { .. } => "ai",
            },
            expr: selector.expr().to_owned(),
            kind: "miss",
            count: 0,
            score: None,
            min: None,
        }
    }
}

#[derive(Debug)]
pub struct Edge {
    /// Zero-based position in graph.edges, including edges from other nodes.
    pub index: usize,
    pub kind: graph::edge::Kind,
    pub node: Option<String>,
    /// None means that the condition could not be evaluated.
    pub matched: Option<bool>,
    pub count: usize,
    pub filtered: usize,
}

#[derive(Debug)]
pub struct Error {
    pub stage: &'static str,
    /// Source expression of the current edge, including an unresolved `each`.
    pub each: Option<String>,
    /// One-based input position. Not the selector, edge or output index.
    pub row: Option<usize>,
    pub field: Option<String>,
    /// Index in the field's selectors, graph.edges, or items for the relevant stage.
    pub index: Option<usize>,
    pub depends: Option<String>,
    pub message: String,
}

impl Error {
    pub(super) fn new(stage: &'static str, error: impl std::fmt::Display) -> Self {
        Self {
            stage,
            each: None,
            row: None,
            message: error.to_string(),
            field: None,
            index: None,
            depends: None,
        }
    }

    pub(super) fn with_row(mut self, each: Option<&str>, row: Option<usize>) -> Self {
        self.each = each.map(str::to_owned);
        self.row = row;
        self
    }

    pub(super) fn at(
        stage: &'static str,
        field: Option<&str>,
        index: Option<usize>,
        error: crate::Error,
    ) -> Self {
        let mut issue = Self::new(stage, &error);
        issue.index = index;
        issue.field = field.map(str::to_owned);
        if let crate::Error::Graph(graph::Error::Dependency(path)) = error {
            issue.depends = Some(path);
        }
        issue
    }
}

impl Preview {
    fn step<T>(
        &mut self,
        hook: &'static str,
        result: Result<Output<T>, middleware::Error>,
    ) -> Option<T> {
        match result {
            Ok(Output::Continue(value)) => Some(value),
            Ok(Output::Skip { middleware }) => {
                self.errors
                    .push(Error::new(hook, format!("skipped by {middleware}")));
                None
            }
            Err(error) => {
                self.errors.push(Error::new(hook, error));
                None
            }
        }
    }
}

impl<S, D: downloader::Download, P, O> Rules<S, D, P, O> {
    /// Fetch one request without starting the runtime or following its output.
    /// Invalid inputs return Err. Inspect Preview.errors for execution failures.
    pub async fn preview(&mut self, mut request: net::Request) -> Result<Preview, crate::Error> {
        self.prepare(&mut request)?;
        request.validate_initial().map_err(crate::Error::message)?;
        let registry = self.engine.registry.for_preview();
        let mut output = Preview {
            node: request.node_key().to_owned(),
            ..Preview::default()
        };
        let (result, feedback) =
            middleware::rate_limit::Feedback::collect(registry.before_download(request)).await;
        let Some(mut request) = output.step("before_download", result) else {
            return Ok(output);
        };
        let node = &self.config.graph.nodes[&output.node];
        request.set_allowed_domains(
            node.allowed_domains
                .as_ref()
                .unwrap_or(&self.config.spider.allowed_domains)
                .clone(),
        );
        if !crate::engine::request::is_allowed(&request) {
            output
                .errors
                .push(Error::new("before_download", "URL outside allowed_domains"));
            return Ok(output);
        }
        request
            .mode
            .validate_request(&request)
            .map_err(crate::Error::message)?;

        let downloader = &self.engine.downloader;
        match downloader.open().await {
            Ok(()) => {
                let mut feedback = Some(feedback);
                let mut progress = crate::engine::request::Progress::default();
                let mut responses = std::pin::pin!(downloader.fetch(request.clone()));
                while let Some(result) = responses.next().await {
                    if let Some(feedback) = feedback.take() {
                        feedback.report(&result).await;
                    }
                    let response = match result {
                        Ok(response) => response,
                        Err(error) => {
                            output.errors.push(Error::new("download", error));
                            break;
                        }
                    };
                    // A preview describes one render: retain only the last inspected one.
                    output = Preview {
                        node: output.node,
                        ..Preview::default()
                    };
                    self.inspect(&registry, &request, response, &mut output)
                        .await;
                    if !output.errors.is_empty() {
                        break;
                    }
                    match executor::scroll_keys(&request, &output.fields, &output.binds) {
                        Ok(keys) => {
                            if progress.finished(&request, keys) {
                                break;
                            }
                        }
                        Err(error) => {
                            output.errors.push(Error::new("scroll", error));
                            break;
                        }
                    }
                }
                if feedback.is_some() {
                    output
                        .errors
                        .push(Error::new("download", "downloader returned no response"));
                }
            }
            Err(error) => output.errors.push(Error::new("download", error)),
        }
        if let Err(error) = downloader.close().await {
            output.errors.push(Error::new("close", error));
        }
        Ok(output)
    }
}

impl<S, D, P, O> Rules<S, D, P, O> {
    /// Inspect a raw response without opening the Downloader or making a page request.
    pub async fn preview_response(
        &self,
        mut response: net::Response,
    ) -> Result<Preview, crate::Error> {
        self.prepare(&mut response.request)?;
        let request = response.request.clone();
        if let Some(topic) = request.vals.get("topic") {
            response.vals.insert("topic".into(), topic.clone());
        }
        let mut output = Preview {
            node: request.node_key().to_owned(),
            ..Preview::default()
        };
        let registry = self.engine.registry.for_preview();
        self.inspect(&registry, &request, response, &mut output)
            .await;
        Ok(output)
    }

    fn prepare(&self, request: &mut net::Request) -> Result<(), crate::Error> {
        self.config.validate()?;
        if !self.config.graph.nodes.contains_key(request.node_key()) {
            return Err(crate::Error::message(format!(
                "rules node does not exist: {}",
                request.node_key()
            )));
        }
        if let Some(scroll) = &request.scroll {
            scroll
                .check_node(&self.config.graph.nodes[request.node_key()])
                .map_err(crate::Error::message)?;
        }
        let config = &self.config;
        if request.task_id.is_empty() {
            request.task_id.clone_from(&config.spider.name);
        }
        if request.trace_id.is_empty() {
            request.trace_id = config.next_trace_id();
        }
        let topic = config
            .spider
            .topic
            .as_ref()
            .or(self.engine.topic.as_ref())
            .unwrap_or(&config.spider.name);
        request
            .vals
            .insert("topic".into(), Value::from(topic.clone()));
        let mut snapshot = trace::Snapshot::rules(request.task_id.clone(), config.clone());
        snapshot.sort_binds().map_err(crate::Error::message)?;
        request.set_snapshot(Arc::new(snapshot));
        Ok(())
    }

    async fn inspect(
        &self,
        registry: &middleware::Registry,
        request: &net::Request,
        response: net::Response,
        output: &mut Preview,
    ) {
        output.response = Some(response.clone());
        if response.vals.get("topic") != request.vals.get("topic") {
            output.errors.push(Error::new(
                "download",
                "downloader must preserve vals.topic",
            ));
            return;
        }
        let Some(response) = output.step("after_download", registry.after_download(response).await)
        else {
            return;
        };
        let Some(response) = output.step("before_parse", registry.before_parse(response).await)
        else {
            return;
        };
        #[cfg(feature = "ai")]
        let response = {
            let mut response = response;
            response.attach_ai(self.engine.ai.clone());
            response
        };
        let Some(config) = request
            .snapshot()
            .and_then(|snapshot| snapshot.dsl.as_ref())
        else {
            output
                .errors
                .push(Error::new("parse", "missing rules snapshot"));
            return;
        };
        executor::inspect(config, registry, request, &response, output).await;
        output.response = Some(response);
    }
}
