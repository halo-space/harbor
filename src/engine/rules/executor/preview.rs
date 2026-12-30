use super::Batch;
use crate::engine::rules::preview::{Error, Preview};
use crate::item::Item;
use crate::middleware::registry::{Output, validates_items};
use crate::{config, graph, item, middleware, net};

pub(in crate::engine::rules) async fn inspect(
    config: &config::Config,
    registry: &middleware::Registry,
    request: &net::Request,
    response: &net::Response,
    output: &mut Preview,
) {
    let batches = match super::collect::<item::Map>(
        config,
        request,
        response,
        &registry.schemas,
        Some(output),
    )
    .await
    {
        Ok((batches, _)) => batches,
        Err(err) => {
            output.errors.push(Error::at("fields", None, None, err));
            return;
        }
    };
    for (index, mut batch) in batches {
        let edge = &config.graph.edges[index];
        requests(&mut batch, registry, output, edge).await;
        if !batch.items.is_empty()
            && let Err(err) = items(config, edge, &mut batch, registry, output, request).await
        {
            output
                .errors
                .push(Error::at("edges", None, Some(index), err).with_row(
                    edge.each.as_deref(),
                    batch.rows.get(output.items.len()).copied(),
                ));
        }
        output.edges.push(batch.report);
    }
}

async fn requests(
    batch: &mut Batch<item::Map>,
    registry: &middleware::Registry,
    output: &mut Preview,
    edge: &graph::edge::Spec,
) {
    let report = &mut batch.report;
    for (i, request) in batch.requests.drain(..).enumerate() {
        match registry.before_scheduler(request).await {
            Ok(Output::Continue(request)) => {
                output.requests.push(request);
                report.count += 1;
            }
            Ok(Output::Skip { .. }) => report.filtered += 1,
            Err(error) => output.errors.push(
                Error::at("before_scheduler", None, Some(report.index), error.into())
                    .with_row(edge.each.as_deref(), batch.rows.get(i).copied()),
            ),
        }
    }
}

async fn items(
    config: &config::Config,
    edge: &graph::edge::Spec,
    batch: &mut Batch<item::Map>,
    registry: &middleware::Registry,
    output: &mut Preview,
    request: &net::Request,
) -> Result<(), crate::Error> {
    let node = &config.graph.nodes[&edge.from];
    let spec = config
        .item
        .as_ref()
        .ok_or_else(|| crate::Error::message("item edge requires top-level item config"))?;
    let prepared = registry.schemas.get(&spec.schema)?;
    let validate = validates_items(&node.middlewares)?;
    let report = &mut batch.report;
    for (i, mut candidate) in batch.items.drain(..).enumerate() {
        let position = output.items.len();
        let mut errors = Vec::new();
        let values = candidate.values()?;
        candidate
            .middlewares_mut()
            .extend_from_slice(&node.middlewares);
        candidate
            .state_mut()
            .set_scope(&request.task_id, request.node_key());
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
                    if output.errors.iter().any(|err| {
                        err.stage == "items" && err.index == Some(position) && {
                            err.depends.is_some() && err.field.as_deref() == Some(violation.field())
                        }
                    }) {
                        continue;
                    }
                    errors.push(Error {
                        stage: "validate",
                        each: None,
                        row: None,
                        index: Some(position),
                        field: Some(violation.field().to_owned()),
                        message: violation.rule().to_owned(),
                        depends: None,
                    });
                }
            }
        }
        output.errors.extend(
            errors
                .into_iter()
                .map(|error| error.with_row(edge.each.as_deref(), batch.rows.get(i).copied())),
        );
        output.items.push(values);
        report.count += 1;
    }
    Ok(())
}
