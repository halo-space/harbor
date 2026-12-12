use std::future::Future;
use std::pin::Pin;

use serde::{Deserialize, Serialize};

use crate::trace;

/// One crawler configuration consumed by a Worker.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Message {
    pub task_id: String,
    pub trace_id: String,
    pub snapshot: trace::Snapshot,
}

impl Message {
    pub fn new(
        task_id: impl Into<String>,
        trace_id: impl Into<String>,
        snapshot: trace::Snapshot,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            trace_id: trace_id.into(),
            snapshot,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        if self.task_id.is_empty() {
            return Err(Error::Message("task_id must not be empty".to_string()));
        }
        if self.trace_id.is_empty() {
            return Err(Error::Message("trace_id must not be empty".to_string()));
        }
        if self.snapshot.task_id != self.task_id {
            return Err(Error::Message(
                "task_id does not match the configuration snapshot".to_string(),
            ));
        }
        if self.snapshot.dsl.is_none() {
            return Err(Error::Message(
                "task configuration must contain DSL".to_string(),
            ));
        }
        self.snapshot.validate().map_err(Error::Message)
    }
}

/// Loads one complete crawler configuration for a Worker.
///
/// A successful load consumes the configuration from the backing queue. The runtime records
/// validation and initialization failures; it does not reinsert a consumed configuration.
/// Wait while the queue is empty. Return `Ok(None)` only when the source is exhausted;
/// the Worker stops loading but continues processing scheduled requests. Return `Err` for
/// temporary failures. A pending read may be cancelled on shutdown.
pub trait Load: Send + Sync {
    fn load<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Message>, Error>> + Send + 'a>>;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("load error: {0}")]
    Message(String),
}
