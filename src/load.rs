use async_trait::async_trait;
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
        self.config()?
            .validate_start(&self.snapshot.params)
            .map_err(|error| Error::Message(error.to_string()))
    }

    pub(crate) fn config(&self) -> Result<&crate::config::Config, Error> {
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
        self.snapshot.validate().map_err(Error::Message)?;
        self.snapshot
            .dsl
            .as_ref()
            .ok_or_else(|| Error::Message("task configuration must contain DSL".to_string()))
    }
}

/// Loads one complete crawler configuration for a Worker.
///
/// A successful load consumes the configuration from the backing queue. The runtime records
/// validation and initialization failures; it does not reinsert a consumed configuration.
/// Wait while the queue is empty. Return `Ok(None)` only when the source is exhausted;
/// the Worker stops loading but continues processing scheduled requests. Return `Err` for
/// temporary failures. A pending read may be cancelled on shutdown.
///
/// ```
/// use halo::harbor::async_trait;
/// use halo::harbor::load::{Error, Load, Message};
/// use tokio::sync::{Mutex, mpsc};
///
/// struct Queue(Mutex<mpsc::Receiver<Message>>);
///
/// #[async_trait]
/// impl Load for Queue {
///     async fn load(&self) -> Result<Option<Message>, Error> {
///         // Wait for a message or for all senders to close.
///         Ok(self.0.lock().await.recv().await)
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Error> {
/// let (sender, receiver) = mpsc::channel(16);
/// let source: Box<dyn Load> = Box::new(Queue(Mutex::new(receiver)));
/// drop(sender);
/// assert!(source.load().await?.is_none());
/// # Ok(())
/// # }
/// ```
#[async_trait]
pub trait Load: Send + Sync {
    async fn load(&self) -> Result<Option<Message>, Error>;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("load error: {0}")]
    Message(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_an_explicit_topic_can_be_checked_before_worker_start() {
        let config = crate::config::Config::from_yaml(
            r#"
spider:
  name: "book prices"
  start:
    - node: index
      url: https://example.com/books
      cookies: {category: "{topic}"}
graph: {nodes: {index: {}}}
"#,
        )
        .unwrap();
        let mut message = Message::new("books", "trace", trace::Snapshot::rules("books", config));
        message.validate().unwrap();
        let config = message.snapshot.dsl.as_mut().unwrap();
        config
            .initial_requests_with_topic("books", "trace", Default::default(), Some("prices"))
            .unwrap();
        config.spider.topic = Some("invalid cookie".into());
        assert!(message.validate().is_err());
    }

    #[test]
    fn validates_all_start_bindings_without_changing_the_message() {
        let config = crate::config::Config::from_yaml(
            r#"
spider:
  name: books
  start:
    - {node: index, url: "https://example.com"}
    - node: index
      url: {from: "$vals.entry"}
      vals: {region: {from: "$vals.area"}}
      headers: {Accept: "{vals.content}", X-Node: "{request.node}", X-Topic: "{topic}"}
      cookies: {locale: "{vals.region}", session: "{vals.session}"}
      method: POST
      body: {kind: json, data: {page: "{vals.page}", url: "{request.url}"}}
graph: {nodes: {index: {}}}
"#,
        )
        .unwrap();
        let mut message = Message::new("books", "trace", trace::Snapshot::rules("books", config));
        for (name, value) in [
            ("entry", json!("https://example.com/books")),
            ("area", json!("cn")),
            ("content", json!("application/json")),
            ("session", json!("test")),
            ("page", json!(0)),
        ] {
            let error = message.validate().unwrap_err().to_string();
            assert!(error.contains(name), "{error}");
            message.snapshot.params.insert(name.into(), value);
        }
        message.validate().unwrap();
        assert!(!message.snapshot.params.contains_key("topic"));
        assert!(!message.snapshot.params.contains_key("region"));
        for (name, value) in [
            ("entry", json!("not-an-absolute-url")),
            ("entry", json!(null)),
            ("content", json!(["text/plain"])),
            ("content", json!("text/plain\r\nBad: value")),
        ] {
            let mut invalid = message.clone();
            invalid.snapshot.params.insert(name.into(), value);
            assert!(invalid.validate().is_err());
        }
    }
}
