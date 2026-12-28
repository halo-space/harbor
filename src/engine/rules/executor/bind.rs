use indexmap::IndexMap;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

use super::value::{self, Context};
use crate::graph::rules::{Bind, Transform, ValueRef};
use crate::utils::template::{self, Part};
use crate::{graph, net};

/// 使用加载配置时排好的依赖顺序，同一页的每个 bind 只计算一次。
pub(super) fn evaluate(
    node: &graph::node::Config,
    request: &net::Request,
    response: &net::Response,
    fields: &IndexMap<String, Value>,
    url_templates: &HashSet<&str>,
) -> Result<IndexMap<String, Value>, crate::Error> {
    let mut bind = IndexMap::new();
    for (name, spec) in &node.binds {
        let context = Context {
            request,
            response,
            fields,
            binds: &bind,
            preview: None,
            item: None,
        };
        let value = compute(spec, &context, url_templates.contains(name.as_str()))?;
        bind.insert(name.clone(), value);
    }
    Ok(bind)
}

pub(super) fn compute(
    spec: &Bind,
    context: &Context<'_>,
    is_url: bool,
) -> Result<Value, crate::Error> {
    match spec {
        Bind::Pipeline { from, transforms } => {
            let mut value = value::resolve_path(from, context)?;
            for transform in transforms {
                value = apply(value, transform, context)?;
            }
            Ok(value)
        }
        Bind::Template { template, vars } => render(template, vars, context, is_url),
    }
}

fn apply(
    value: Value,
    transform: &Transform,
    context: &Context<'_>,
) -> Result<Value, crate::Error> {
    if let Value::Array(items) = value {
        return items
            .into_iter()
            .map(|item| apply(item, transform, context))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array);
    }
    if value.is_null() {
        return Ok(Value::Null);
    }
    if matches!(transform.kind.as_str(), "url_join" | "url_normalize") {
        let Some(url) = value.as_str() else {
            return Err(crate::Error::message(
                "URL transform requires a string or null",
            ));
        };
        // Joining a blank reference would turn it into the current page's URL.
        if url.trim().is_empty() {
            return Ok(Value::Null);
        }
    }
    if transform.kind == "add" {
        let argument = transform
            .args
            .get("value")
            .ok_or_else(|| crate::Error::message("add requires value"))?;
        let argument = resolve_argument(argument, context)?;
        let left = value
            .as_i64()
            .ok_or_else(|| crate::Error::message("add input must be an integer"))?;
        let right = argument
            .as_i64()
            .ok_or_else(|| crate::Error::message("add value must be an integer"))?;
        let result = left
            .checked_add(right)
            .ok_or_else(|| crate::Error::message("add result overflows an integer"))?;
        return Ok(Value::from(result));
    }
    let text = value::scalar(&value)?;
    match transform.kind.as_str() {
        "trim" => Ok(Value::String(text.trim().to_string())),
        "normalize_space" => Ok(Value::String(
            text.split_whitespace().collect::<Vec<_>>().join(" "),
        )),
        "lowercase" => Ok(Value::String(text.to_lowercase())),
        "uppercase" => Ok(Value::String(text.to_uppercase())),
        "url_join" => {
            let base = transform
                .args
                .get("base_url")
                .map(|value| resolve_argument(value, context))
                .transpose()?
                .unwrap_or_else(|| Value::String(context.response.url.clone()));
            let base = value::scalar(&base)?;
            let base =
                url::Url::parse(&base).map_err(|error| crate::Error::message(error.to_string()))?;
            Ok(Value::String(
                base.join(&text)
                    .map_err(|error| crate::Error::message(error.to_string()))?
                    .to_string(),
            ))
        }
        "url_normalize" => Ok(Value::String(
            url::Url::parse(&text)
                .map_err(|error| crate::Error::message(error.to_string()))?
                .to_string(),
        )),
        kind => Err(crate::Error::message(format!(
            "unsupported transform: {kind}"
        ))),
    }
}

pub(super) fn render(
    template: &str,
    vars: &IndexMap<String, ValueRef>,
    context: &Context<'_>,
    is_url: bool,
) -> Result<Value, crate::Error> {
    let parts = template::parse(template)
        .map_err(|error| crate::Error::message(format!("invalid template: {error}")))?;
    let mut values = HashMap::with_capacity(vars.len());
    let mut array_len = None;
    for &part in &parts {
        let Part::Variable(name) = part else { continue };
        if values.contains_key(name) {
            continue;
        }
        let value_ref = vars.get(name).ok_or_else(|| {
            crate::Error::message(format!("template contains undeclared variable: {name}"))
        })?;
        let value = value::resolve(value_ref, context)?;
        if value.is_null() {
            return Ok(Value::Null);
        }
        if value.is_object() {
            return Err(crate::Error::message(format!(
                "template variable {name} must be scalar or array"
            )));
        }
        if let Some(items) = value.as_array() {
            let len = *array_len.get_or_insert(items.len());
            if items.len() != len {
                return Err(crate::Error::message(format!(
                    "template variable {name} has {} values but another variable has {len}",
                    items.len()
                )));
            }
        }
        values.insert(name, value);
    }

    let render_row = |index: usize| -> Result<Value, crate::Error> {
        let mut rendered = String::with_capacity(template.len());
        for &part in &parts {
            match part {
                Part::Text(text) => rendered.push_str(text),
                Part::Variable(name) => {
                    let value = &values[name];
                    let row = value.as_array().map_or(value, |rows| &rows[index]);
                    if is_url && value::blank(row) {
                        // Keep the slot so URL filtering preserves the original vals and idx.
                        return Ok(Value::Null);
                    }
                    rendered.push_str(&value::scalar(row)?);
                }
            }
        }
        Ok(Value::String(rendered))
    };

    match array_len {
        Some(len) => (0..len)
            .map(render_row)
            .collect::<Result<_, _>>()
            .map(Value::Array),
        None => render_row(0),
    }
}

fn resolve_argument(value: &Value, context: &Context<'_>) -> Result<Value, crate::Error> {
    value
        .as_str()
        .filter(|value| value.starts_with('$'))
        .map(|path| value::resolve_path(path, context))
        .unwrap_or_else(|| Ok(value.clone()))
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, json};

    use super::*;

    #[test]
    fn add_supports_literal_and_reference_integers() {
        let request = net::Request::new("https://example.com").unwrap();
        let response = net::Response::new(request.clone(), net::StatusCode(200), String::new());
        let fields = IndexMap::new();
        let binds = IndexMap::from([(String::from("step"), json!(20))]);
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &binds,
            preview: None,
            item: None,
        };

        let literal = Transform {
            kind: "add".to_string(),
            args: Map::from_iter([(String::from("value"), json!(1))]),
        };
        assert_eq!(apply(json!(1), &literal, &context).unwrap(), json!(2));

        let reference = Transform {
            kind: "add".to_string(),
            args: Map::from_iter([(String::from("value"), json!("$binds.step"))]),
        };
        assert_eq!(apply(json!(2), &reference, &context).unwrap(), json!(22));
    }
}
