use indexmap::IndexMap;
use serde_json::Value;

use super::value::{self, Context};
use crate::{config, graph, item, net};

/// Return the accepted requests and the number of links rejected by this edge.
pub(super) fn requests(
    config: &config::Config,
    edge: &graph::edge::Spec,
    context: &Context<'_>,
) -> Result<(Vec<net::Request>, usize), crate::Error> {
    let spec = edge
        .request
        .as_ref()
        .ok_or_else(|| crate::Error::message("request edge requires request"))?;
    let target = spec.node.as_str();
    if !config.graph.nodes.contains_key(target) {
        return Err(crate::Error::message(format!(
            "request edge target does not exist: {target}"
        )));
    }
    let source = value::resolve(&spec.url, context)?;
    let urls = extract_urls(&source)?;
    if urls.is_empty() {
        return Ok((Vec::new(), 0));
    }

    // A single CSS or regex match is scalar. Number it only when a dynamic
    // request explicitly references idx, after URL template variables are resolved.
    let row_count = if let Some(rows) = source.as_array() {
        Some(rows.len())
    } else if spec
        .url
        .from
        .as_deref()
        .is_some_and(|path| path.starts_with("$fields.") || path.starts_with("$binds."))
        && spec
            .transport
            .references(|name| matches!(name, "idx" | "vals.idx"))
            .map_err(crate::Error::Config)?
    {
        Some(1)
    } else {
        None
    };

    let vals = spec
        .vals
        .iter()
        .map(|(name, value_ref)| value::resolve(value_ref, context).map(|value| (name, value)))
        .collect::<Result<Vec<_>, _>>()?;

    for (name, value) in &vals {
        let Some(values) = value.as_array() else {
            continue;
        };
        let Some(count) = row_count else {
            return Err(crate::Error::message(format!(
                "request edge val {name} is an array but url is scalar"
            )));
        };
        if values.len() != count {
            return Err(crate::Error::message(format!(
                "request edge val {name} has {} values but url has {count}",
                values.len()
            )));
        }
    }

    let mut requests = Vec::with_capacity(urls.len());
    let mut filtered = 0;
    for (index, url) in urls {
        let mut request = context
            .response
            .follow(url)
            .map_err(|error| crate::Error::message(error.to_string()))?;
        if !spec.allows(&request.url) {
            filtered += 1;
            continue;
        }
        if context.preview.is_some() && requests.is_empty() {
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
        request.set_node(target);
        if let Some(snapshot) = context.request.snapshot().cloned() {
            request.set_snapshot(snapshot);
        }
        request.task_id.clone_from(&context.request.task_id);
        request.trace_id.clone_from(&context.request.trace_id);
        for (name, value) in &vals {
            let value = value
                .as_array()
                .map_or_else(|| value.clone(), |values| values[index].clone());
            request.vals.insert((*name).clone(), value);
        }
        if row_count.is_some() {
            request
                .vals
                .insert("idx".to_string(), Value::from(index + 1));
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
        requests.push(request);
    }
    Ok((requests, filtered))
}

pub(super) async fn items<I: item::Item>(
    node: &graph::node::Config,
    config: &item::Config,
    edge: &graph::edge::Spec,
    context: &Context<'_>,
    schemas: &item::schema::Store,
) -> Result<(Vec<I>, usize), crate::Error> {
    let schema = schemas.get(&config.schema).map_err(crate::Error::Item)?;
    let source = edge
        .each
        .as_deref()
        .map(|path| value::resolve_path(path, context))
        .transpose()?;
    let rows = source.as_ref().map(value::each);
    let paths = item_paths(edge)?;
    let count = rows.map_or(1, <[Value]>::len);
    let mut items = Vec::with_capacity(count);
    let downloads = node
        .fields
        .iter()
        .filter(|(_, field)| field.download)
        .map(|(name, _)| name)
        .collect::<Vec<_>>();
    let validate = crate::middleware::registry::validates_items(&node.middlewares)
        .map_err(crate::Error::Middleware)?;
    for index in 0..count {
        let row = Context {
            item: rows.map(|rows| (&rows[index], &paths)),
            ..*context
        };
        let values = || item(&node.fields, config, edge, &row);
        let mut candidate = match I::from_values(values()?) {
            Ok(candidate) => candidate,
            Err(error) if validate => {
                // from_values takes ownership. Rebuild only rejected rows, never clone a full page.
                let raw = Value::Object(values()?.into_iter().collect());
                match schema.validate(&raw).await.map_err(crate::Error::Item)? {
                    item::schema::Output::Invalid(_) => continue,
                    item::schema::Output::Valid => return Err(crate::Error::Item(error)),
                }
            }
            Err(error) => return Err(crate::Error::Item(error)),
        };
        let state = candidate.state_mut();
        state.middlewares_mut().extend_from_slice(&node.middlewares);
        state.set_download_fields(downloads.iter().copied());
        state.set_schema(Some(schema.key));
        state.prepared = Some(schema.clone());
        items.push(candidate);
    }
    let invalid = count - items.len();
    Ok((items, invalid))
}

pub(super) fn item_paths(edge: &graph::edge::Spec) -> Result<value::ItemPaths<'_>, crate::Error> {
    let mut paths = value::ItemPaths::new();
    for source in edge.vals.values() {
        if let Some(path) = source.from.as_deref()
            && path.starts_with("$item")
            && !paths.contains_key(path)
        {
            paths.insert(path, crate::selector::json::item_path(path)?);
        }
    }
    Ok(paths)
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

pub(super) fn extract_urls(value: &Value) -> Result<Vec<(usize, &str)>, crate::Error> {
    let rows = match value {
        Value::Array(rows) => rows.as_slice(),
        scalar => std::slice::from_ref(scalar),
    };
    // Skip rows without renumbering: vals and idx both refer to the original row.
    let mut urls = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        match row {
            row if value::blank(row) => {}
            Value::String(link) => {
                // Relative links and malformed HTTP URLs still go through Response::follow.
                if link.contains(':')
                    && let Ok(url) = url::Url::parse(link)
                    && !matches!(url.scheme(), "http" | "https")
                {
                    continue;
                }
                urls.push((index, link.as_str()));
            }
            _ => {
                return Err(crate::Error::message(format!(
                    "request edge url at row {} must be a string or null",
                    index + 1
                )));
            }
        }
    }
    Ok(urls)
}
