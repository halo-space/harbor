use crate::engine::rules::preview::{Edge, Error, Preview};
use crate::item::Item;
use crate::middleware::registry::{Output, validates_items};
use crate::{config, graph, item, middleware, net};

use super::{
    bind, build, condition, field,
    value::{self, Context},
};

pub(in crate::engine::rules) async fn inspect(
    config: &config::Config,
    registry: &middleware::Registry,
    request: &net::Request,
    response: &net::Response,
    output: &mut Preview,
) {
    let node = &config.graph.nodes[request.node_key()];
    let edges = config
        .graph
        .edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| edge.from == request.node_key());
    let (url_fields, templates) = field::url_sources(
        node,
        edges.clone().filter_map(|(_, edge)| edge.request.as_ref()),
    );
    let fields = match field::parse_with(&node.fields, response, &url_fields, Some(output)).await {
        Ok(fields) => fields,
        Err(error) => {
            output.errors.push(Error::at("fields", None, None, error));
            return;
        }
    };

    let mut binds = indexmap::IndexMap::new();
    for (name, spec) in &node.binds {
        let context = Context {
            request,
            response,
            fields: &fields,
            binds: &binds,
            preview: Some(node),
            item: None,
        };
        match bind::compute(spec, &context, templates.contains(name.as_str())) {
            Ok(value) => {
                binds.insert(name.clone(), value);
            }
            Err(error) => output
                .errors
                .push(Error::at("binds", Some(name), None, error)),
        }
    }

    let context = Context {
        request,
        response,
        fields: &fields,
        binds: &binds,
        preview: Some(node),
        item: None,
    };
    for (index, edge) in edges {
        let mut report = Edge {
            index,
            kind: edge.kind,
            node: edge.request.as_ref().map(|spec| spec.node.clone()),
            matched: None,
            count: 0,
            filtered: 0,
        };
        let result = match condition::matches(edge.when.as_ref(), &context) {
            Err(error) => Err(error),
            Ok(matched) => {
                report.matched = Some(matched);
                match edge.kind {
                    _ if !matched => Ok(()),
                    graph::edge::Kind::Request => {
                        requests(config, edge, &context, registry, output, &mut report).await
                    }
                    graph::edge::Kind::Item => {
                        items(config, edge, &context, registry, output, &mut report).await
                    }
                }
            }
        };
        if let Err(error) = result {
            output
                .errors
                .push(Error::at("edges", None, Some(index), error));
        }
        output.edges.push(report);
    }
    output.fields = fields;
    output.binds = binds;
}

async fn requests(
    config: &config::Config,
    edge: &graph::edge::Spec,
    context: &Context<'_>,
    registry: &middleware::Registry,
    output: &mut Preview,
    report: &mut Edge,
) -> Result<(), crate::Error> {
    let (batch, filtered) = build::requests(config, edge, context)?;
    report.filtered = filtered;
    for request in batch {
        match registry.before_scheduler(request).await {
            Ok(Output::Continue(request)) => {
                output.requests.push(request);
                report.count += 1;
            }
            Ok(Output::Skip { .. }) => report.filtered += 1,
            Err(error) => output.errors.push(Error::at(
                "before_scheduler",
                None,
                Some(report.index),
                error.into(),
            )),
        }
    }
    Ok(())
}

async fn items(
    config: &config::Config,
    edge: &graph::edge::Spec,
    context: &Context<'_>,
    registry: &middleware::Registry,
    output: &mut Preview,
    report: &mut Edge,
) -> Result<(), crate::Error> {
    let node = &config.graph.nodes[&edge.from];
    let spec = config
        .item
        .as_ref()
        .ok_or_else(|| crate::Error::message("item edge requires top-level item config"))?;
    let prepared = registry.schemas.get(&spec.schema)?;
    let validate = validates_items(&node.middlewares)?;
    let source = edge
        .each
        .as_deref()
        .map(|path| value::resolve_path(path, context))
        .transpose()?;
    let rows = source.as_ref().map(value::each);
    let paths = build::item_paths(edge)?;
    for index in 0..rows.map_or(1, <[_]>::len) {
        let row = Context {
            item: rows.map(|values| (&values[index], &paths)),
            ..*context
        };
        let position = output.items.len();
        let mut errors = Vec::new();
        let values = build::item_with(&node.fields, spec, edge, &row, |field, error| {
            errors.push(Error::at("items", Some(field), Some(position), error));
            Ok(())
        })?;

        // Use the DSL values, not the Spider's Rust type: an incomplete row must
        // remain inspectable even if the application type cannot deserialize it.
        let mut candidate = item::Map::new(values.clone());
        candidate
            .middlewares_mut()
            .extend_from_slice(&node.middlewares);
        candidate
            .state_mut()
            .set_scope(&context.request.task_id, context.request.node_key());
        candidate.state_mut().set_schema(Some(prepared.key));
        let (values, validate) = match registry.before_item(Box::new(candidate), None).await {
            Ok(Output::Continue(item)) => (item.values()?, validate),
            Ok(Output::Skip { middleware }) => {
                report.filtered += 1;
                errors.push(Error::at(
                    "before_item",
                    None,
                    Some(position),
                    crate::Error::message(format!("skipped by {middleware}")),
                ));
                (values, false)
            }
            Err(error) => {
                errors.push(Error::at("before_item", None, Some(position), error.into()));
                (values, false)
            }
        };
        if validate {
            let data = serde_json::to_value(&values)
                .map_err(|error| crate::Error::message(error.to_string()))?;
            if let item::schema::Output::Invalid(violations) = prepared.validate(&data).await? {
                for violation in violations {
                    if errors.iter().any(|err| {
                        err.depends.is_some() && err.field.as_deref() == Some(violation.field())
                    }) {
                        continue;
                    }
                    errors.push(Error {
                        stage: "validate",
                        index: Some(position),
                        field: Some(violation.field().to_owned()),
                        message: violation.rule().to_owned(),
                        depends: None,
                    });
                }
            }
        }
        output.errors.extend(errors);
        output.items.push(values);
        report.count += 1;
    }
    Ok(())
}
