use std::cell::RefCell;

use futures_util::future::BoxFuture;
use indexmap::IndexMap;

use super::Fingerprint;
use crate::middleware::{Error, registry::Output};
use crate::net::Request;

type Writes = IndexMap<Fingerprint, BoxFuture<'static, Result<(), Error>>>;

tokio::task_local! {
    static WRITES: RefCell<Writes>;
}

/// Stage a fingerprint for the current Scheduler push. A direct middleware call
/// outside the Engine is read-only. Returns false for a duplicate in this batch.
pub fn defer(
    fingerprint: Fingerprint,
    write: impl Future<Output = Result<(), Error>> + Send + 'static,
) -> bool {
    WRITES
        .try_with(|writes| {
            let mut writes = writes.borrow_mut();
            match writes.entry(fingerprint) {
                indexmap::map::Entry::Occupied(_) => false,
                indexmap::map::Entry::Vacant(entry) => {
                    entry.insert(Box::pin(write));
                    true
                }
            }
        })
        .unwrap_or(true)
}

#[derive(Default)]
pub(crate) struct Batch(Writes);

impl Batch {
    pub(crate) async fn check(
        &mut self,
        run: impl Future<Output = Result<Output<Request>, Error>>,
    ) -> Result<Output<Request>, Error> {
        let start = self.0.len();
        WRITES
            .scope(RefCell::new(std::mem::take(&mut self.0)), async {
                let result = run.await;
                self.0 = WRITES.with(RefCell::take);
                // A later middleware may skip this Request after one or more Dedup rules.
                if !matches!(result, Ok(Output::Continue(_))) {
                    self.0.truncate(start);
                }
                result
            })
            .await
    }

    pub(crate) async fn commit(self) {
        for (fingerprint, write) in self.0 {
            if let Err(error) = write.await {
                tracing::warn!(task_id = fingerprint.task_id(), node = fingerprint.node(), %error,
                    "request queued but dedup fingerprint write failed");
            }
        }
    }
}
