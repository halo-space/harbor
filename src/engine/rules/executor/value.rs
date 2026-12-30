use indexmap::IndexMap;
use serde_json::Value;

use crate::graph::rules::ValueRef;
use crate::net;

pub(super) type ItemPaths = IndexMap<String, serde_json_path::JsonPath>;

#[derive(Clone, Copy)]
pub(super) struct Row<'a> {
    pub each: &'a str,
    pub index: usize,
    pub item: &'a Value,
    pub paths: &'a ItemPaths,
}

impl<'a> Row<'a> {
    pub fn get(self, path: &str) -> Option<&'a Value> {
        if path == "$item" {
            return Some(self.item);
        }
        self.paths.get(path)?.query(self.item).first()
    }
}

pub(super) struct Context<'a> {
    pub(super) request: &'a net::Request,
    pub(super) response: &'a net::Response,
    pub(super) fields: &'a IndexMap<String, Value>,
    pub(super) binds: &'a IndexMap<String, Value>,
    pub(super) preview: Option<&'a crate::graph::node::Config>,
    pub(super) item: Option<Row<'a>>,
}

impl Context<'_> {
    // Even a selector miss produces an entry (default or null). Only a failed
    // computation leaves a declared field or bind absent during preview.
    pub(super) fn unavailable(&self, path: &str) -> bool {
        let Some(node) = self.preview else {
            return false;
        };
        match path.trim_start_matches('$').split_once('.') {
            Some(("fields", name)) => {
                node.fields.contains_key(name) && !self.fields.contains_key(name)
            }
            Some(("binds", name)) => {
                node.binds.contains_key(name) && !self.binds.contains_key(name)
            }
            _ => false,
        }
    }
}

pub(super) fn resolve(value_ref: &ValueRef, context: &Context<'_>) -> Result<Value, crate::Error> {
    if let (Some(path), None) = (&value_ref.from, &value_ref.value) {
        return resolve_path(path, context);
    }
    resolve_optional(value_ref, context)?
        .ok_or_else(|| crate::Error::message("value reference resolved to a missing runtime value"))
}

pub(super) fn resolve_optional(
    value_ref: &ValueRef,
    context: &Context<'_>,
) -> Result<Option<Value>, crate::Error> {
    match (&value_ref.from, &value_ref.value) {
        (Some(from), None) => resolve_optional_path(from, context),
        (None, Some(value)) => Ok(Some(value.clone())),
        (Some(_), Some(_)) => Err(crate::Error::message(
            "value reference cannot define both from and value",
        )),
        (None, None) => Err(crate::Error::message(
            "value reference requires from or value",
        )),
    }
}

pub(super) fn resolve_path(path: &str, context: &Context<'_>) -> Result<Value, crate::Error> {
    match resolve_optional_path(path, context)? {
        Some(value) => Ok(value),
        // Optional properties of a sparse row behave like an explicit JSON null.
        None if context.item.is_some() && path.starts_with("$item") => Ok(Value::Null),
        None => Err(crate::Error::message(format!(
            "undefined value reference: {path}"
        ))),
    }
}

pub(super) fn resolve_optional_path(
    path: &str,
    context: &Context<'_>,
) -> Result<Option<Value>, crate::Error> {
    if context.unavailable(path) {
        return Err(crate::error::graph::Error::Dependency(path.to_string()).into());
    }
    if let Some(row) = context.item
        && path.starts_with("$item")
    {
        return Ok(row.get(path).cloned());
    }
    let (root, name) = path
        .strip_prefix('$')
        .and_then(|path| path.split_once('.'))
        .ok_or_else(|| crate::Error::message(format!("invalid value reference: {path}")))?;
    let value = match root {
        "fields" => context.fields.get(name).cloned(),
        "binds" => context.binds.get(name).cloned(),
        "vals" => context.response.vals.get(name).cloned(),
        "response" => match name {
            "url" => Some(Value::String(context.response.url.clone())),
            "status" => Some(Value::from(context.response.status.0)),
            _ => None,
        },
        "request" => match name {
            "url" => Some(Value::String(context.request.url.clone())),
            "node" => Some(Value::String(context.request.node_key().to_string())),
            _ => None,
        },
        _ => None,
    };
    Ok(value)
}

pub(super) fn scalar(value: &Value) -> Result<String, crate::Error> {
    match value {
        Value::String(value) => Ok(value.clone()),
        Value::Number(value) => Ok(value.to_string()),
        Value::Bool(value) => Ok(value.to_string()),
        Value::Null | Value::Array(_) | Value::Object(_) => {
            Err(crate::Error::message("value must be scalar"))
        }
    }
}

/// A selector returns a single value for one match, not a one-element array.
pub(super) fn each(value: &Value) -> &[Value] {
    match value {
        Value::Array(values) => values,
        value if is_empty(value) => &[],
        value => std::slice::from_ref(value),
    }
}

pub(super) fn blank(value: &Value) -> bool {
    value.is_null() || value.as_str().is_some_and(|text| text.trim().is_empty())
}

pub(super) fn is_empty(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(value) => value.is_empty(),
        Value::Array(value) => value.is_empty(),
        Value::Object(value) => value.is_empty(),
        Value::Bool(_) | Value::Number(_) => false,
    }
}
