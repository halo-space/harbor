use std::sync::Arc;

use crate::harbor::tx::Context;
use crate::{item, middleware, payload};

pub(super) async fn handle<O>(
    items: Vec<Box<dyn crate::item::Item>>,
    context: Option<&Context>,
    store: Arc<O>,
    registry: Arc<middleware::Registry>,
) -> Result<(), crate::Error>
where
    O: item::Store + Send,
{
    if let Some(stats) = context.and_then(Context::stats) {
        stats.total("items", items.len());
    }

    let tracking = context.filter(|context| context.tracks_outputs());
    let mut accepted_ids = Vec::new();
    let mut dedup = middleware::dedup::Batch::default();
    let ready = crate::trace::operation(
        "middleware.before_item",
        None,
        async {
            let mut ready = Vec::with_capacity(items.len());
            for item in items {
                // A middleware may replace the Item. Replay uses the original output ID.
                let id = tracking.map(|_| item.id().to_owned());
                let mut item = item;
                if let Some(context) = context {
                    crate::item::Item::state_mut(item.as_mut()).set_scope(
                        context.task_id(),
                        if context.node().is_empty() {
                            "items"
                        } else {
                            context.node()
                        },
                    );
                }
                let item = match dedup
                    .check(registry.before_item(item, context.and_then(Context::attachment)))
                    .await
                    .map_err(crate::Error::Middleware)?
                {
                    middleware::registry::Output::Continue(item) => item,
                    middleware::registry::Output::Skip { middleware } => {
                        #[cfg(feature = "runtime-tracing")]
                        crate::trace::data::event(
                            "item.skip",
                            [("middleware", middleware.clone())],
                        );
                        if let Some(context) = context
                            && let Some(stats) = context.stats()
                        {
                            stats.skip("items", &middleware);
                        }
                        continue;
                    }
                };

                if let Some(id) = id {
                    accepted_ids.push(id);
                }
                ready.push(item);
            }
            Ok(ready)
        },
        crate::trace::error_class,
    )
    .await?;

    if ready.is_empty() {
        return Ok(());
    }

    let payload = context
        .map(Context::payload)
        .unwrap_or_default()
        .items(ready);
    let retry = retry_policy(&payload)?;
    let mut attempt = 0;
    loop {
        match crate::trace::operation(
            "item_store.submit",
            Some(attempt + 1),
            async {
                #[cfg(feature = "runtime-tracing")]
                for item in &payload.items {
                    crate::trace::data::item(item.as_ref());
                }
                store.submit(&payload).await
            },
            |_| "item_store",
        )
        .await
        {
            Ok(()) => {
                break;
            }
            Err(error) => {
                let submit_error = error.to_string();
                if let Some(delay) = retry.delay(attempt) {
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                    continue;
                }
                for item in &payload.items {
                    if let Err(callback_error) = crate::trace::operation(
                        "middleware.error_item",
                        None,
                        registry.error_item(item.as_ref(), &submit_error),
                        |_| "middleware",
                    )
                    .await
                    {
                        tracing::error!(
                            item_id = %item.id(),
                            store_error = %submit_error,
                            error = %callback_error,
                            "failed to run Item error middleware"
                        );
                    }
                }
                return Err(crate::Error::Item(error));
            }
        }
    }

    if let Some(context) = tracking {
        context.mark_items(accepted_ids);
    }
    dedup.commit().await;
    if let Some(stats) = context.and_then(Context::stats) {
        stats.done("items", payload.items.len());
    }

    Ok(())
}

fn retry_policy(
    payload: &payload::Payload,
) -> Result<crate::middleware::retry::Policy, crate::Error> {
    let mut policies = payload.items.iter().map(|item| {
        middleware::Registry::retry_policy(
            &crate::item::middleware_specs(item.as_ref()),
            "error_item",
        )
    });
    let Some(first) = policies
        .next()
        .transpose()
        .map_err(crate::Error::Middleware)?
    else {
        return Ok(crate::middleware::retry::Policy::default());
    };
    for policy in policies {
        let policy = policy.map_err(crate::Error::Middleware)?;
        if policy != first {
            return Err(crate::Error::Middleware(
                crate::middleware::Error::InvalidConfig {
                    name: "retry".to_string(),
                    message: "all Items in one payload must use the same error_item retry policy"
                        .to_string(),
                },
            ));
        }
    }
    Ok(first)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::item::{Item, Store};
    use crate::middleware::Spec;
    use serde_json::json;

    fn article(title: &str, schema: item::SchemaKey) -> Box<dyn Item> {
        let mut article = item::Map::new(item::Values::from([
            ("code".into(), json!(42)),
            ("title".into(), json!(title)),
        ]));
        *article.id_mut() = uuid::Uuid::now_v7().to_string();
        article.state_mut().set_schema(Some(schema));
        article.middlewares_mut().push(
            Spec::new("dedup")
                .hook("before_item")
                .args(json!({"key": ["$item.code"]})),
        );
        Box::new(article)
    }

    #[tokio::test]
    async fn item_dedup_only_commits_stored_items() {
        let dir = std::env::temp_dir().join(format!("harbor-{}", uuid::Uuid::now_v7()));
        let store = Arc::new(item::Jsonl::with_dir(&dir));
        let schemas = Arc::new(item::schema::Store::new());
        let schema = schemas
            .register(&json!({"fields": {
                "title": {"type":"string", "rules":["required"]},
                "code": {"type":"int"}
            }}))
            .unwrap();
        let article = |title: &str| article(title, schema);
        let registry = Arc::new(middleware::Registry::with_schemas(schemas));
        let context = Context::trace("task", "trace");
        let submit = |items| handle(items, Some(&context), store.clone(), registry.clone());
        // A closed Store rejects the whole batch without committing its fingerprints.
        let error = submit(vec![article("rejected")]).await.unwrap_err();
        assert!(error.to_string().contains("not open"), "{error}");
        store.open().await.unwrap();
        submit(vec![
            article(""),
            article("corrected"),
            article("duplicate"),
        ])
        .await
        .unwrap();
        submit(vec![article("later")]).await.unwrap();
        store.close().await.unwrap();
        let output = dir
            .join("data/items/output")
            .join(crate::utils::path::segment("task"));
        let mut rows = Vec::new();
        for path in std::fs::read_dir(output).unwrap() {
            let contents = std::fs::read_to_string(path.unwrap().path()).unwrap();
            rows.extend(
                contents
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()),
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["data"]["title"], "corrected");
    }
}
