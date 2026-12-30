use indexmap::IndexMap;
use serde_json::Value;

use super::value::{self, Context};
use crate::{config, graph, item, net};

pub(super) fn target(
    spec: &graph::request::Spec,
    context: &Context<'_>,
) -> Result<Option<net::Request>, crate::Error> {
    let source = value::resolve(&spec.url, context)?;
    let Some(url) = url(&source)? else {
        return Ok(None);
    };
    context
        .response
        .follow(url)
        .map(Some)
        .map_err(|error| crate::Error::message(error.to_string()))
}

pub(super) fn request(
    mut request: net::Request,
    config: &config::Config,
    spec: &graph::request::Spec,
    context: &Context<'_>,
) -> Result<net::Request, crate::Error> {
    if context.preview.is_some() {
        let mut missing = None;
        spec.transport.references(|name| {
            if context.unavailable(name) {
                missing = Some(format!("${name}"));
            }
            missing.is_some()
        })?;
        if let Some(path) = missing {
            return Err(graph::Error::Dependency(path).into());
        }
    }
    request.set_node(spec.node.as_str());
    if let Some(snapshot) = context.request.snapshot().cloned() {
        request.set_snapshot(snapshot);
    }
    request.task_id.clone_from(&context.request.task_id);
    request.trace_id.clone_from(&context.request.trace_id);
    for (name, spec) in &spec.vals {
        let value = value::resolve(spec, context)?;
        request.vals.insert(name.clone(), value);
    }
    if let Some(row) = context.item {
        request.vals.insert("idx".into(), Value::from(row.index));
    }
    request.priority = spec.priority.or(config.spider.priority).unwrap_or_default();
    let request_url = request.url.clone();
    let request_node_key = request.node_key().to_string();
    let request_vals = request.vals.clone();
    spec.transport
        .apply_with(&mut request, |name| match name {
            "request.url" => Some(Value::String(request_url.clone())),
            "request.node" => Some(Value::String(request_node_key.clone())),
            "response.url" => Some(Value::String(context.response.url.clone())),
            "response.status" => Some(Value::from(context.response.status.0)),
            name @ ("idx" | "topic") => request_vals.get(name).cloned(),
            name => name
                .strip_prefix("binds.")
                .and_then(|name| context.binds.get(name).cloned())
                .or_else(|| {
                    name.strip_prefix("fields.")
                        .and_then(|name| context.fields.get(name).cloned())
                })
                .or_else(|| {
                    name.strip_prefix("vals.")
                        .and_then(|name| request_vals.get(name).cloned())
                }),
        })
        .map_err(crate::Error::Config)?;
    request.scroll = spec.scroll.clone();
    Ok(request)
}

pub(super) struct Items<'a> {
    node: &'a graph::node::Config,
    config: &'a item::Config,
    schema: std::sync::Arc<item::schema::Prepared>,
    downloads: Vec<&'a String>,
    validate: bool,
}

impl<'a> Items<'a> {
    pub fn new(
        node: &'a graph::node::Config,
        config: &'a item::Config,
        schemas: &item::schema::Store,
    ) -> Result<Self, crate::Error> {
        let schema = schemas.get(&config.schema).map_err(crate::Error::Item)?;
        let downloads = node
            .fields
            .iter()
            .filter(|(_, f)| f.download)
            .map(|(name, _)| name)
            .collect();
        let validate = crate::middleware::registry::validates_items(&node.middlewares)
            .map_err(crate::Error::Middleware)?;
        Ok(Self {
            node,
            config,
            schema,
            downloads,
            validate,
        })
    }

    pub async fn make<I: item::Item>(
        &self,
        edge: &graph::edge::Spec,
        row: &Context<'_>,
    ) -> Result<Option<I>, crate::Error> {
        let values = || item(&self.node.fields, self.config, edge, row);
        let mut candidate = match I::from_values(values()?) {
            Ok(candidate) => candidate,
            Err(error) if self.validate => {
                // Rebuild only rejected rows: from_values consumes the fields.
                let raw = Value::Object(values()?.into_iter().collect());
                match self
                    .schema
                    .validate(&raw)
                    .await
                    .map_err(crate::Error::Item)?
                {
                    item::schema::Output::Invalid(_) => return Ok(None),
                    item::schema::Output::Valid => return Err(crate::Error::Item(error)),
                }
            }
            Err(error) => return Err(crate::Error::Item(error)),
        };
        let state = candidate.state_mut();
        state
            .middlewares_mut()
            .extend_from_slice(&self.node.middlewares);
        state.set_download_fields(self.downloads.iter().copied());
        state.set_schema(Some(self.schema.key));
        state.prepared = Some(self.schema.clone());
        Ok(Some(candidate))
    }
}

/// 根据 item edge 构造候选 Item，最终校验和提交仍走统一 Item 链。
pub(super) fn item(
    fields_config: &graph::rules::Fields,
    config: &item::Config,
    edge: &graph::edge::Spec,
    context: &Context<'_>,
) -> Result<item::Values, crate::Error> {
    item_with(fields_config, config, edge, context, |_, error| Err(error))
}

pub(super) fn item_with(
    fields_config: &graph::rules::Fields,
    config: &item::Config,
    edge: &graph::edge::Spec,
    context: &Context<'_>,
    mut on_error: impl FnMut(&str, crate::Error) -> Result<(), crate::Error>,
) -> Result<item::Values, crate::Error> {
    let mut fields = IndexMap::new();
    let schema_fields = config.schema_fields().map_err(crate::Error::Item)?;
    for name in schema_fields.keys() {
        let resolved = match edge.vals.get(name) {
            Some(source) => value::resolve_optional(source, context),
            None if context
                .preview
                .is_some_and(|node| node.binds.contains_key(name)) =>
            {
                value::resolve_optional_path(&format!("$binds.{name}"), context)
            }
            None if context
                .preview
                .is_some_and(|node| node.fields.contains_key(name)) =>
            {
                value::resolve_optional_path(&format!("$fields.{name}"), context)
            }
            None => Ok(context
                .binds
                .get(name)
                .or_else(|| context.fields.get(name))
                .cloned()),
        };
        let value = match resolved {
            Ok(value) => value,
            Err(error) => {
                on_error(name, error)?;
                continue;
            }
        };
        let Some(value) = value.filter(|v| !v.is_null()) else {
            continue;
        };
        let kind = fields_config
            .get(name)
            .map(|field| field.kind)
            .unwrap_or(item::config::Kind::Text);
        let value = crate::item::media::normalize(value, kind, &context.response.url);
        fields.insert(name.clone(), value);
    }
    Ok(fields)
}

pub(super) fn url(value: &Value) -> Result<Option<&str>, crate::Error> {
    if value::blank(value) {
        return Ok(None);
    }
    let Some(link) = value.as_str() else {
        return Err(crate::Error::message(
            "request.url must resolve to one string or null; use each for multiple requests",
        ));
    };
    if link.contains(':')
        && let Ok(url) = url::Url::parse(link)
        && !matches!(url.scheme(), "http" | "https")
    {
        return Ok(None);
    }
    Ok(Some(link))
}
