use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use crate::{item, net, payload, stats};

use super::{Trace, identity};

tokio::task_local! {
    static CURRENT: Context;
}

/// The first parse attempt that successfully submitted each output of this parent.
#[derive(Default)]
pub(crate) struct Submitted {
    requests: HashMap<String, (usize, Option<[u8; 32]>)>,
    items: HashMap<String, usize>,
}

#[derive(Clone)]
pub(crate) struct Context {
    pub(crate) trace: Trace,
    id: String,
    output_parent: Option<String>,
    version: i64,
    worker_id: String,
    node: String,
    attachment: Option<crate::item::attachment::Config>,
    stats: Option<Arc<stats::Delta>>,
    occurrences: identity::Occurrences,
    item_occurrences: identity::Occurrences,
    submitted: Option<Arc<Mutex<Submitted>>>,
    attempt: usize,
}

impl Context {
    fn new(
        request: &net::Request,
        response: &net::Response,
        stats: Arc<stats::Delta>,
        submitted: Option<Arc<Mutex<Submitted>>>,
        attempt: usize,
        response_index: usize,
    ) -> Self {
        Self {
            trace: Trace {
                task_id: request.task_id.clone(),
                trace_id: request.trace_id.clone(),
                parent_span_id: request.parent_span_id,
                #[cfg(feature = "runtime-tracing")]
                runtime: crate::trace::current_context(),
                vals: response.vals.clone(),
            },
            id: request.id.clone(),
            // Preserve first-response IDs. Later renders have independent occurrence
            // counters, but retries of the same render must replay identical IDs.
            output_parent: (response_index != 0)
                .then(|| format!("{}\0{response_index}", request.id)),
            version: request.version,
            worker_id: request.leased_by.clone(),
            node: request.node_key().to_string(),
            attachment: request.snapshot().and_then(|snapshot| match &snapshot.dsl {
                Some(dsl) => dsl.spider.attachment.clone(),
                None => snapshot
                    .attachment
                    .as_ref()
                    .and_then(|value| serde_json::from_value(value.clone()).ok()),
            }),
            stats: Some(stats),
            occurrences: Default::default(),
            item_occurrences: Default::default(),
            submitted,
            attempt,
        }
    }

    #[cfg(test)]
    pub(crate) fn trace(task_id: impl Into<String>, trace_id: impl Into<String>) -> Self {
        Self::trace_with_vals(task_id, trace_id, HashMap::new())
    }

    #[cfg(test)]
    pub(crate) fn trace_with_vals(
        task_id: impl Into<String>,
        trace_id: impl Into<String>,
        vals: HashMap<String, serde_json::Value>,
    ) -> Self {
        Self::from_trace(Trace {
            task_id: task_id.into(),
            trace_id: trace_id.into(),
            parent_span_id: None,
            #[cfg(feature = "runtime-tracing")]
            runtime: None,
            vals,
        })
    }

    pub(super) fn from_trace(trace: Trace) -> Self {
        Self {
            trace,
            id: String::new(),
            output_parent: None,
            version: 0,
            worker_id: String::new(),
            node: String::new(),
            attachment: None,
            stats: None,
            occurrences: Default::default(),
            item_occurrences: Default::default(),
            submitted: None,
            attempt: 0,
        }
    }

    pub(crate) fn payload(&self) -> payload::Payload {
        payload::Payload {
            id: self.id.clone(),
            task_id: self.trace.task_id.clone(),
            trace_id: self.trace.trace_id.clone(),
            version: self.version,
            worker_id: self.worker_id.clone(),
            node: self.node.clone(),
            vals: payload::routing_vals(&self.trace.vals),
            ..payload::Payload::new()
        }
    }

    pub(crate) fn stats(&self) -> Option<&stats::Delta> {
        self.stats.as_deref()
    }

    pub(crate) fn attachment(&self) -> Option<&crate::item::attachment::Config> {
        self.attachment.as_ref()
    }

    pub(crate) fn task_id(&self) -> &str {
        &self.trace.task_id
    }

    pub(crate) fn trace_id(&self) -> &str {
        &self.trace.trace_id
    }

    pub(crate) fn node(&self) -> &str {
        &self.node
    }

    pub(crate) fn assign_ids(
        &self,
        requests: &mut [net::Request],
    ) -> Result<identity::Reservation, crate::Error> {
        identity::assign(
            requests,
            self.output_parent.as_deref().unwrap_or(&self.id),
            &self.occurrences,
        )
    }

    pub(crate) fn assign_item_ids(
        &self,
        items: &mut [Box<dyn item::Item>],
    ) -> Result<identity::Reservation, crate::Error> {
        identity::assign_items(
            items,
            self.output_parent.as_deref().unwrap_or(&self.id),
            &self.item_occurrences,
        )
    }

    fn submitted(&self) -> Option<std::sync::MutexGuard<'_, Submitted>> {
        self.submitted.as_ref().map(|outputs| {
            outputs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        })
    }

    // Generated IDs already encode the initial request. User-provided IDs do not.
    pub(crate) fn explicit_ids(
        &self,
        requests: &[net::Request],
    ) -> Result<HashMap<String, [u8; 32]>, crate::Error> {
        let mut explicit = HashMap::new();
        for request in requests
            .iter()
            .filter(|request| !request.has_unassigned_id())
        {
            let fingerprint = identity::fingerprint(request)?;
            if explicit
                .insert(request.id.clone(), fingerprint)
                .is_some_and(|first| first != fingerprint)
            {
                return Err(crate::Error::message(format!(
                    "conflicting Request id in batch: {}",
                    request.id
                )));
            }
        }
        Ok(explicit)
    }

    pub(crate) fn retain_requests(
        &self,
        requests: &mut Vec<net::Request>,
        explicit: &HashMap<String, [u8; 32]>,
    ) {
        if self.attempt > 0
            && let Some(submitted) = self.submitted()
        {
            requests.retain(|request| {
                submitted
                    .requests
                    .get(&request.id)
                    .is_none_or(|(attempt, fingerprint)| {
                        *attempt >= self.attempt
                            || fingerprint.as_ref() != explicit.get(&request.id)
                    })
            });
        }
    }

    pub(crate) fn mark_requests(&self, ids: Vec<String>, mut explicit: HashMap<String, [u8; 32]>) {
        if let Some(stats) = self.stats() {
            stats.submitted(ids.iter().map(|id| (id.clone(), explicit.get(id).copied())));
        }
        if let Some(mut submitted) = self.submitted() {
            for id in ids {
                let fingerprint = explicit.remove(&id);
                submitted
                    .requests
                    .entry(id)
                    .or_insert((self.attempt, fingerprint));
            }
        }
    }

    pub(super) fn retain_items(&self, items: &mut Vec<Box<dyn item::Item>>) {
        if self.attempt > 0
            && let Some(submitted) = self.submitted()
        {
            items.retain(|item| {
                submitted
                    .items
                    .get(item.id())
                    .is_none_or(|&n| n >= self.attempt)
            });
        }
    }

    pub(crate) fn mark_items(&self, ids: Vec<String>) {
        if let Some(mut submitted) = self.submitted() {
            for id in ids {
                submitted.items.entry(id).or_insert(self.attempt);
            }
        }
    }

    pub(crate) fn tracks_outputs(&self) -> bool {
        self.submitted.is_some()
    }
}

/// Keep the claim identity, but inherit business values after response middleware.
pub(crate) async fn scope<T>(
    request: &net::Request,
    response: &net::Response,
    stats: Arc<stats::Delta>,
    submitted: Option<Arc<Mutex<Submitted>>>,
    attempt: usize,
    response_index: usize,
    execution: impl Future<Output = T>,
) -> T {
    CURRENT
        .scope(
            Context::new(request, response, stats, submitted, attempt, response_index),
            execution,
        )
        .await
}

pub(super) fn current() -> Option<Context> {
    CURRENT.try_with(Clone::clone).ok()
}
