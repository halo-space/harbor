use std::cell::RefCell;
use std::time::Duration;

use futures_util::future::BoxFuture;

use crate::downloader::Error as DownloadError;
use crate::middleware::{Error, retry};
use crate::net::Response;

type Update =
    Box<dyn FnOnce(u16, Option<Duration>) -> BoxFuture<'static, Result<(), Error>> + Send>;

#[derive(Default)]
pub(crate) struct Feedback(Vec<Update>);

tokio::task_local! {
    static CURRENT: RefCell<Feedback>;
}

/// Register feedback for this attempt only. Capture the group and round at admission,
/// never on the Request. Outside the Engine, a direct hook call only acquires a slot.
pub fn on_response<F, Fut>(update: F)
where
    F: FnOnce(u16, Option<Duration>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + Send + 'static,
{
    let _ = CURRENT.try_with(|current| {
        current.borrow_mut().0.push(Box::new(move |status, delay| {
            Box::pin(update(status, delay))
        }));
    });
}

impl Feedback {
    pub(crate) async fn collect<T>(run: impl Future<Output = T>) -> (T, Self) {
        CURRENT
            .scope(RefCell::default(), async {
                let result = run.await;
                (result, CURRENT.with(RefCell::take))
            })
            .await
    }

    pub(crate) async fn report(self, result: &Result<Response, DownloadError>) {
        if self.0.is_empty() {
            return;
        }
        let (status, delay) = match result {
            Ok(response) => (
                response.status.0,
                response
                    .headers
                    .get(http::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(retry::retry_after),
            ),
            Err(DownloadError::HttpStatus {
                status,
                retry_after,
            }) => (*status, *retry_after),
            _ => return,
        };
        let pause = match status {
            200..400 => None,
            429 => delay.filter(|delay| !delay.is_zero()),
            503 if delay.is_some_and(|d| !d.is_zero()) => delay,
            _ => return,
        };
        for update in self.0 {
            if let Err(error) = update(status, pause).await {
                // A feedback failure must not replay a completed HTTP operation.
                tracing::warn!(%error, "failed to update adaptive rate limit");
            }
        }
    }
}
