use std::sync::Arc;

use crate::harbor::tx::Kind;
use crate::{middleware, scheduler, trace};

mod item;
mod request;

/// 处理 Spider Tx 发出的 Request 或 Item。
pub(crate) async fn handle<S, O>(
    event: Kind,
    trace_context: Option<trace::RuntimeContext>,
    scheduler: Arc<S>,
    store: Arc<O>,
    registry: Arc<middleware::Registry>,
) -> Result<(), crate::Error>
where
    S: scheduler::Scheduler + Send,
    O: crate::item::Store + Send,
{
    let (name, count) = event.output();
    trace::output(
        name,
        count,
        trace_context,
        async move {
            match event {
                Kind::Requests { requests, context } => {
                    request::handle(requests, context.as_ref(), scheduler, registry).await
                }
                Kind::Items { items, context } => {
                    item::handle(items, context.as_ref(), store, registry).await
                }
            }
        },
        trace::error_class,
    )
    .await
}
