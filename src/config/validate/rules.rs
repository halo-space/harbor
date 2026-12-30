use std::collections::HashSet;

use crate::{config::Error, graph};

pub(super) fn check(
    config: &graph::Config,
    item: Option<&crate::item::Config>,
) -> Result<(), Error> {
    for (name, node) in &config.nodes {
        check_node(name, node)?;
        let scope = node.scope(name).map_err(Error::Message)?;
        let mut has_each = false;
        for edge in config.edges.iter().filter(|edge| &edge.from == name) {
            if let Some(each) = &edge.each {
                if scope.is_row(each) {
                    return Err(Error::Message(format!(
                        "node {name} each must use a page value: {each}"
                    )));
                }
                has_each = true;
            } else if let Some(path) = edge
                .condition_inputs()
                .into_iter()
                .chain(edge.url_input())
                .chain(edge.output_inputs(node, item)?.iter().map(String::as_str))
                .find(|p| scope.is_row(p))
            {
                return Err(Error::Message(format!(
                    "node {name} reference {path} requires each"
                )));
            }
        }
        if !has_each && scope.has_rows() {
            return Err(Error::Message(format!(
                "node {name} uses $item but has no each edge"
            )));
        }
    }

    for edge in &config.edges {
        let source = config
            .nodes
            .get(&edge.from)
            .ok_or_else(|| Error::Message(format!("edge source does not exist: {}", edge.from)))?;
        if let Some(each) = &edge.each {
            check_reference(
                &edge.from,
                each,
                &source.fields,
                &source.binds.keys().map(String::as_str).collect(),
            )?;
        }
        if let Some(request) = &edge.request {
            check_value(&edge.from, &request.url, source)?;
            for value_ref in request.vals.values() {
                check_value(&edge.from, value_ref, source)?;
            }
        }
        for value_ref in edge.vals.values() {
            check_value(&edge.from, value_ref, source)?;
        }
        if let Some(when) = &edge.when {
            check_condition(
                &edge.from,
                when,
                source,
                &source.binds.keys().map(String::as_str).collect(),
            )?;
        }
    }

    Ok(())
}

fn check_condition(
    node: &str,
    condition: &graph::edge::Condition,
    source: &graph::node::Config,
    binds: &HashSet<&str>,
) -> Result<(), Error> {
    match condition {
        graph::edge::Condition::Predicate(predicate) => {
            check_reference(node, &predicate.from, &source.fields, binds)?;
            match predicate.op {
                graph::edge::ConditionOp::Present | graph::edge::ConditionOp::Absent => {
                    if predicate.value.is_some() {
                        return Err(Error::Message(format!(
                            "edge from {node} {:#?} does not accept value",
                            predicate.op
                        )));
                    }
                }
                _ => {
                    let value = predicate.value.as_ref().ok_or_else(|| {
                        Error::Message(format!("edge from {node} condition requires value"))
                    })?;
                    check_value(node, value, source)?;
                }
            }
        }
        graph::edge::Condition::All(group) => {
            if group.all.is_empty() {
                return Err(Error::Message(format!(
                    "edge from {node} when.all must not be empty"
                )));
            }
            for condition in &group.all {
                check_condition(node, condition, source, binds)?;
            }
        }
        graph::edge::Condition::Any(group) => {
            if group.any.is_empty() {
                return Err(Error::Message(format!(
                    "edge from {node} when.any must not be empty"
                )));
            }
            for condition in &group.any {
                check_condition(node, condition, source, binds)?;
            }
        }
    }
    Ok(())
}

fn check_node(name: &str, node: &graph::node::Config) -> Result<(), Error> {
    for (field_name, field) in &node.fields {
        for selector in &field.selectors {
            if let Some(path) = selector.from() {
                if !path.starts_with("$fields.") && !path.starts_with("$item") {
                    return Err(Error::Message(format!(
                        "node {name} field {field_name}: selector.from must reference $fields or $item: {path}"
                    )));
                }
                check_reference(name, path, &node.fields, &HashSet::new())?;
            }
            if selector.expr().trim().is_empty() {
                return Err(Error::Message(format!(
                    "node {name} field {field_name} selector expr is empty"
                )));
            }
            match selector {
                graph::rules::Selector::Css { expr, .. } => {
                    let (selector, _) = graph::rules::parse_css_output(expr).map_err(|error| {
                        Error::Message(format!(
                            "node {name} field {field_name} invalid css output: {error}"
                        ))
                    })?;
                    scrape_core::CompiledSelector::compile(selector).map_err(|error| {
                        Error::Message(format!(
                            "node {name} field {field_name} invalid css selector: {error}"
                        ))
                    })?;
                }
                graph::rules::Selector::XPath { expr, .. } => {
                    crate::selector::xpath::compile(expr).map_err(|error| {
                        Error::Message(format!("node {name} field {field_name} {error}"))
                    })?;
                }
                graph::rules::Selector::Regex { expr, .. } => {
                    regex::Regex::new(expr).map_err(|error| {
                        Error::Message(format!(
                            "node {name} field {field_name} invalid regex: {error}"
                        ))
                    })?;
                }
                graph::rules::Selector::Json { expr, .. } => {
                    crate::selector::json::compile(expr).map_err(|error| {
                        Error::Message(format!("node {name} field {field_name} {error}"))
                    })?;
                }
                graph::rules::Selector::Ai { .. } => {
                    if !cfg!(feature = "ai") {
                        return Err(Error::Message(format!(
                            "node {name} field {field_name}: AI selector requires the `ai` feature"
                        )));
                    }
                }
            }
        }
    }

    // Rust callers can also construct or edit a graph without deserializing it.
    let available_bind = node.binds.keys().map(String::as_str).collect();
    for (bind_name, bind) in &node.binds {
        match bind {
            graph::rules::Bind::Pipeline { from, transforms } => {
                check_reference(name, from, &node.fields, &available_bind)?;
                for step in transforms {
                    if !matches!(
                        step.kind.as_str(),
                        "trim"
                            | "normalize_space"
                            | "lowercase"
                            | "uppercase"
                            | "url_join"
                            | "url_normalize"
                            | "add"
                    ) {
                        return Err(Error::Message(format!(
                            "node {name} bind {bind_name} uses unsupported transform: {}",
                            step.kind
                        )));
                    }
                    check_transform(name, bind_name, step, &node.fields, &available_bind)?;
                }
            }
            graph::rules::Bind::Template { template, vars } => {
                if template.is_empty() {
                    return Err(Error::Message(format!(
                        "node {name} bind {bind_name} template is empty"
                    )));
                }
                let template_value = serde_json::Value::String(template.clone());
                let references = crate::net::request::template_references(&template_value)
                    .map_err(|error| {
                        Error::Message(format!(
                            "node {name} bind {bind_name} has an invalid template: {error}"
                        ))
                    })?;
                if let Some(reference) = references
                    .into_iter()
                    .find(|reference| !vars.contains_key(*reference))
                {
                    return Err(Error::Message(format!(
                        "node {name} bind {bind_name} template variable is undefined: {reference}"
                    )));
                }
                for value in vars.values() {
                    let from = value.from.as_deref().ok_or_else(|| {
                        Error::Message(format!(
                            "node {name} bind {bind_name} template variable requires from"
                        ))
                    })?;
                    check_reference(name, from, &node.fields, &available_bind)?;
                }
            }
        }
    }
    Ok(())
}

fn check_transform(
    node: &str,
    bind_name: &str,
    transform: &graph::rules::Transform,
    fields: &graph::rules::Fields,
    available_bind: &HashSet<&str>,
) -> Result<(), Error> {
    match transform.kind.as_str() {
        "add" => {
            if transform.args.keys().any(|name| name != "value")
                || !transform.args.contains_key("value")
            {
                return Err(Error::Message(format!(
                    "node {node} bind {bind_name} add requires only value"
                )));
            }
            let value = transform.args.get("value").expect("checked above");
            if let Some(path) = value.as_str().filter(|value| value.starts_with('$')) {
                check_reference(node, path, fields, available_bind)?;
            } else if !value.is_i64() {
                return Err(Error::Message(format!(
                    "node {node} bind {bind_name} add.value must be an integer or reference"
                )));
            }
        }
        "url_join" => {
            if transform.args.keys().any(|name| name != "base_url") {
                return Err(Error::Message(format!(
                    "node {node} bind {bind_name} url_join only supports base_url"
                )));
            }
            if let Some(base_url) = transform.args.get("base_url") {
                let base_url = base_url.as_str().ok_or_else(|| {
                    Error::Message(format!(
                        "node {node} bind {bind_name} url_join.base_url must be a string"
                    ))
                })?;
                if base_url.starts_with('$') {
                    check_reference(node, base_url, fields, available_bind)?;
                } else {
                    let base = url::Url::parse(base_url).map_err(|error| {
                        Error::Message(format!(
                            "node {node} bind {bind_name} url_join.base_url is invalid: {error}"
                        ))
                    })?;
                    if base.cannot_be_a_base() {
                        return Err(Error::Message(format!(
                            "node {node} bind {bind_name} url_join.base_url cannot be used as a base URL"
                        )));
                    }
                }
            }
        }
        "trim" | "normalize_space" | "lowercase" | "uppercase" | "url_normalize"
            if !transform.args.is_empty() =>
        {
            return Err(Error::Message(format!(
                "node {node} bind {bind_name} transform {} does not accept arguments",
                transform.kind
            )));
        }
        _ => {}
    }
    Ok(())
}

fn check_reference<'a>(
    node: &str,
    path: &'a str,
    fields: &graph::rules::Fields,
    binds: &HashSet<&'a str>,
) -> Result<(), Error> {
    if path.starts_with("$item") {
        return crate::selector::json::item_path(path)
            .map(|_| ())
            .map_err(|error| {
                Error::Message(format!(
                    "node {node} contains invalid item value reference: {path}: {error}"
                ))
            });
    }
    let Some((root, name)) = path.strip_prefix('$').and_then(|path| path.split_once('.')) else {
        return Err(Error::Message(format!(
            "node {node} contains invalid value reference: {path}"
        )));
    };
    let valid = match root {
        "fields" => fields.contains_key(name),
        "binds" => binds.contains(name),
        "vals" => !name.is_empty(),
        "response" => matches!(name, "url" | "status"),
        "request" => matches!(name, "url" | "node"),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(Error::Message(format!(
            "node {node} contains undefined value reference: {path}"
        )))
    }
}

fn check_value(
    node: &str,
    value: &graph::rules::ValueRef,
    source: &graph::node::Config,
) -> Result<(), Error> {
    match (&value.from, &value.value) {
        (Some(from), None) => check_reference(
            node,
            from,
            &source.fields,
            &source.binds.keys().map(String::as_str).collect(),
        ),
        (None, Some(_)) => Ok(()),
        (Some(_), Some(_)) => Err(Error::Message(format!(
            "node {node} value reference cannot define both from and value"
        ))),
        (None, None) => Err(Error::Message(format!(
            "node {node} value reference requires from or value"
        ))),
    }
}
