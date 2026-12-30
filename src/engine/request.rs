use std::collections::HashSet;
use std::sync::Arc;

use futures_util::{Stream, StreamExt};
use serde_json::Value;

use crate::engine::contract::Execute;
use crate::error::spider::Error as SpiderError;
use crate::harbor::tx;
use crate::middleware::rate_limit::Feedback;
use crate::{downloader, middleware, net, scheduler, stats};

pub(super) mod task;

/// Tracks only business keys, never DOMs or middleware deduplication state.
#[derive(Default)]
pub(super) struct Progress {
    seen: HashSet<Value>,
    stable: u32,
    started: bool,
}

impl Progress {
    pub(super) fn finished(&mut self, request: &net::Request, keys: Vec<Value>) -> bool {
        let Some(scroll) = request.scroll.as_ref().filter(|s| s.key.is_some()) else {
            return false;
        };
        let previous = self.seen.len();
        self.seen.extend(keys);
        if self.started && previous == self.seen.len() {
            self.stable += 1;
        } else {
            self.stable = 0;
        }
        self.started = true;
        self.stable >= scroll.stable_rounds
    }
}

async fn download(
    request: &net::Request,
    responses: &mut (impl Stream<Item = Result<net::Response, downloader::Error>> + Unpin),
    registry: &middleware::Registry,
    feedback: &mut Option<Feedback>,
    attempt: usize,
    _index: usize,
) -> Result<Option<middleware::registry::Output<net::Response>>, crate::Error> {
    let fetch = async {
        crate::trace::record_http_method(&request.method);
        #[cfg(feature = "runtime-tracing")]
        if _index == 0 {
            crate::trace::data::request(request);
        }
        let Some(result) = responses.next().await else {
            return Ok(None);
        };
        // Scrolling is not another network admission.
        if let Some(feedback) = feedback.take() {
            feedback.report(&result).await;
        }
        let response = result?;
        crate::trace::record_http_status(response.status);
        #[cfg(feature = "runtime-tracing")]
        crate::trace::data::response(&response, _index + 1);
        if response.vals.get("topic") != request.vals.get("topic") {
            return Err(downloader::Error::InvalidConfig(
                "downloader must preserve vals.topic".to_string(),
            ));
        }
        Ok(Some(response))
    };
    let Some(response) = crate::trace::fetch(attempt, fetch).await? else {
        return Ok(None);
    };
    let after_download = async {
        registry
            .after_download(response)
            .await
            .map_err(|error| match error {
                middleware::Error::Download(error) => crate::Error::Download(error),
                other => crate::Error::Middleware(other),
            })
    };
    crate::trace::operation(
        "middleware.after_download",
        Some(attempt),
        after_download,
        crate::trace::error_class,
    )
    .await
    .map(Some)
}

/// 执行一条已领取 Request 的完整下载与解析生命周期。
pub(crate) async fn execute<E, D>(
    claimed: &net::Request,
    downloader: Arc<D>,
    executor: Arc<E>,
    registry: Arc<middleware::Registry>,
    stats: Arc<stats::Delta>,
) -> Result<(), crate::Error>
where
    D: downloader::Download + Sync,
    E: Execute + 'static,
{
    require_snapshot(claimed)?;
    executor.validate(claimed)?;

    let mut download_attempt = 0;
    loop {
        // Each attempt acquires its own rate limit without stacking transport changes.
        let before_download = async {
            registry
                .before_download(claimed.clone())
                .await
                .map_err(crate::Error::Middleware)
        };
        let (result, feedback) = Feedback::collect(crate::trace::operation(
            "middleware.before_download",
            Some(download_attempt + 1),
            before_download,
            crate::trace::error_class,
        ))
        .await;
        let mut request = match result? {
            middleware::registry::Output::Continue(request) => request,
            middleware::registry::Output::Skip { middleware: _name } => {
                #[cfg(feature = "runtime-tracing")]
                crate::trace::data::event("request.skip", [("middleware", _name)]);
                stats.filter(claimed.node_key(), 1);
                return Ok(());
            }
        };
        require_snapshot(&request)?;

        let allowed_domains = executor.allowed_domains(&request).await?;
        request.set_allowed_domains(allowed_domains);
        if !is_allowed(&request) {
            #[cfg(feature = "runtime-tracing")]
            crate::trace::data::event("request.skip", [("reason", "allowed_domains".into())]);
            stats.filter(claimed.node_key(), 1);
            return Ok(());
        }

        let download_retry = registry.download_retry(&request)?;
        let error = {
            let mut feedback = Some(feedback);
            let mut responses = std::pin::pin!(downloader.fetch(request.clone()));
            let mut progress = Progress::default();
            let mut parsed = false;
            let mut index = 0;
            loop {
                let response = match download(
                    &request,
                    &mut responses,
                    &registry,
                    &mut feedback,
                    download_attempt + 1,
                    index,
                )
                .await
                {
                    Ok(Some(middleware::registry::Output::Continue(response))) => response,
                    Ok(Some(middleware::registry::Output::Skip { middleware: _name })) => {
                        #[cfg(feature = "runtime-tracing")]
                        crate::trace::data::event(
                            "response.skip",
                            [
                                ("middleware", _name),
                                ("response.index", (index + 1).to_string()),
                            ],
                        );
                        index += 1;
                        continue;
                    }
                    Ok(None) if index == 0 => {
                        break downloader::Error::InvalidConfig(
                            "downloader returned no response".into(),
                        );
                    }
                    Ok(None) => {
                        if parsed {
                            stats.done(claimed.node_key(), 1);
                        } else {
                            stats.filter(claimed.node_key(), 1);
                        }
                        return Ok(());
                    }
                    Err(crate::Error::Download(downloader::Error::DisallowedRedirect(_))) => {
                        stats.filter(claimed.node_key(), 1);
                        return Ok(());
                    }
                    Err(error @ crate::Error::Download(downloader::Error::UnsupportedMode(_))) => {
                        return Err(error);
                    }
                    Err(crate::Error::Download(error)) => break error,
                    Err(error) => return Err(error),
                };
                let keys = parse(
                    claimed,
                    &request,
                    response,
                    index,
                    executor.as_ref(),
                    &registry,
                    &stats,
                )
                .await?;
                index += 1;
                if let Some(keys) = keys {
                    parsed = true;
                    if progress.finished(&request, keys) {
                        stats.done(claimed.node_key(), 1);
                        return Ok(());
                    }
                }
            }
        };
        if let Some(delay) = download_retry.download_delay(download_attempt, &error) {
            download_attempt += 1;
            #[cfg(feature = "runtime-tracing")]
            crate::trace::data::event(
                "download.retry",
                [
                    ("delay_ms", delay.as_millis().to_string()),
                    ("attempt", download_attempt.to_string()),
                ],
            );
            tracing::warn!(request_id = %claimed.id, attempt = download_attempt,
                delay_ms = delay.as_millis(), %error, "retrying download");
            tokio::time::sleep(delay).await;
            continue;
        }
        stats.download(claimed.node_key(), 1);
        let message = error.to_string();
        if let Err(callback_error) = crate::trace::operation(
            "middleware.error_download",
            None,
            registry.error_download(&request, &message),
            |_| "middleware",
        )
        .await
        {
            tracing::error!(request_id = %claimed.id, %callback_error,
                "failed to run download error middleware");
        }
        return Err(crate::Error::Download(error));
    }
}

async fn parse(
    claimed: &net::Request,
    request: &net::Request,
    response: net::Response,
    index: usize,
    executor: &impl Execute,
    registry: &middleware::Registry,
    stats: &Arc<stats::Delta>,
) -> Result<Option<Vec<Value>>, crate::Error> {
    let before_parse = async {
        registry
            .before_parse(response)
            .await
            .map_err(crate::Error::Middleware)
    };
    let response = match crate::trace::operation(
        "middleware.before_parse",
        None,
        before_parse,
        crate::trace::error_class,
    )
    .await?
    {
        middleware::registry::Output::Continue(response) => response,
        middleware::registry::Output::Skip { middleware: _name } => {
            #[cfg(feature = "runtime-tracing")]
            crate::trace::data::event(
                "response.skip",
                [
                    ("middleware", _name),
                    ("response.index", (index + 1).to_string()),
                ],
            );
            return Ok(None);
        }
    };

    let parse_retry = middleware::Registry::retry_policy(&response.middlewares, "error_parse")
        .map_err(crate::Error::Middleware)?;
    let submitted = parse_retry.delay(0).map(|_| Arc::default());
    let mut parse_attempt = 0;
    loop {
        let parsing = crate::trace::operation(
            "executor.parse",
            Some(parse_attempt + 1),
            tx::scope(
                claimed,
                &response,
                stats.clone(),
                submitted.clone(),
                parse_attempt,
                index,
                async {
                    #[cfg(feature = "runtime-tracing")]
                    fastrace::prelude::LocalSpan::add_property(|| {
                        ("response.index", (index + 1).to_string())
                    });
                    executor.parse(request.clone(), response.clone()).await
                },
            ),
            crate::trace::error_class,
        )
        .await;

        match parsing {
            Ok(keys) => return Ok(Some(keys)),
            Err(crate::Error::Spider(SpiderError::RequestRejected(message))) => {
                return Err(crate::Error::Scheduler(scheduler::Error::Message(message)));
            }
            Err(crate::Error::Spider(SpiderError::ItemRejected(message))) => {
                return Err(crate::Error::Item(crate::item::Error::Message(message)));
            }
            Err(crate::Error::Spider(SpiderError::EngineStopped)) => {
                return Err(crate::Error::message(
                    SpiderError::EngineStopped.to_string(),
                ));
            }
            Err(error @ crate::Error::Graph(crate::error::graph::Error::Selector { .. })) => {
                // The selector has already used its budget. Do not replay the entire response.
                let message = error.to_string();
                if let Err(callback_error) = crate::trace::operation(
                    "middleware.error_selector",
                    None,
                    registry.error_selector(&response, &message),
                    |_| "middleware",
                )
                .await
                {
                    tracing::error!(request_id = %claimed.id, %callback_error,
                        "failed to run selector error middleware");
                }
                return Err(error);
            }
            Err(error) if is_parse_error(&error) => {
                if let Some(delay) = parse_retry.delay(parse_attempt) {
                    parse_attempt += 1;
                    tokio::time::sleep(delay).await;
                    continue;
                }
                let message = error.to_string();
                if let Err(callback_error) = crate::trace::operation(
                    "middleware.error_parse",
                    None,
                    registry.error_parse(&response, &message),
                    |_| "middleware",
                )
                .await
                {
                    tracing::error!(request_id = %claimed.id, %callback_error,
                        "failed to run parse error middleware");
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
}

fn is_parse_error(error: &crate::Error) -> bool {
    matches!(
        error,
        crate::Error::Selector(_)
            | crate::Error::Graph(_)
            | crate::Error::Item(_)
            | crate::Error::Spider(SpiderError::Message(_))
            | crate::Error::Message(_)
    )
}

pub(super) fn is_allowed(request: &net::Request) -> bool {
    let Ok(url) = url::Url::parse(&request.url) else {
        return false;
    };
    request.allows(&url)
}

fn require_snapshot(request: &net::Request) -> Result<(), crate::Error> {
    if request.snapshot().is_none() {
        return Err(crate::Error::message(format!(
            "Request is missing Trace Snapshot: {}",
            request.id
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use super::*;

    struct DisallowedDownload {
        calls: AtomicUsize,
    }

    impl downloader::Download for DisallowedDownload {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        fn fetch(
            &self,
            _request: net::Request,
        ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
        {
            futures_util::stream::once(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(downloader::Error::DisallowedRedirect(
                    "https://outside.example".to_string(),
                ))
            })
        }
    }

    struct Executor {
        parses: AtomicUsize,
    }

    struct ResponseDownload {
        calls: AtomicUsize,
    }

    impl downloader::Download for ResponseDownload {
        async fn open(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        async fn close(&self) -> Result<(), downloader::Error> {
            Ok(())
        }

        fn fetch(
            &self,
            request: net::Request,
        ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
        {
            futures_util::stream::once(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let mut response = net::Response::new(
                    request,
                    net::StatusCode(200),
                    bytes::Bytes::from_static(b"<h1>book</h1>"),
                );
                response.reason = Some("OK".to_string());
                Ok(response)
            })
        }
    }

    struct TypedErrorExecutor {
        parses: AtomicUsize,
    }

    struct UnknownNodeExecutor {
        allowed_domain_calls: AtomicUsize,
    }

    struct ReplaceRequest;

    #[async_trait]
    impl middleware::Middleware for ReplaceRequest {
        async fn before_download(
            &self,
            request: net::Request,
            _spec: &middleware::Spec,
        ) -> Result<middleware::Next<net::Request>, middleware::Error> {
            let node = request.node_key().to_string();
            let mut replacement = net::Request::new(request.url.clone())
                .unwrap()
                .with_id(request.id)
                .with_node(node);
            replacement.task_id = request.task_id;
            replacement.trace_id = request.trace_id;
            Ok(middleware::Next::Continue(replacement))
        }
    }

    impl super::Execute for TypedErrorExecutor {
        async fn allowed_domains(
            &self,
            _request: &net::Request,
        ) -> Result<Vec<String>, crate::Error> {
            Ok(Vec::new())
        }

        fn validate(&self, _request: &net::Request) -> Result<(), crate::Error> {
            Ok(())
        }

        async fn parse(
            &self,
            _request: net::Request,
            _response: net::Response,
        ) -> Result<Vec<serde_json::Value>, crate::Error> {
            let attempt = self.parses.fetch_add(1, Ordering::SeqCst);
            if attempt < 2 {
                Err(crate::selector::Error::Css("temporary".to_string()).into())
            } else {
                Ok(Vec::new())
            }
        }
    }

    impl super::Execute for Executor {
        async fn allowed_domains(
            &self,
            _request: &net::Request,
        ) -> Result<Vec<String>, crate::Error> {
            Ok(vec!["example.com".to_string()])
        }

        fn validate(&self, _request: &net::Request) -> Result<(), crate::Error> {
            Ok(())
        }

        async fn parse(
            &self,
            _request: net::Request,
            _response: net::Response,
        ) -> Result<Vec<serde_json::Value>, crate::Error> {
            self.parses.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }
    }

    impl super::Execute for UnknownNodeExecutor {
        async fn allowed_domains(
            &self,
            _request: &net::Request,
        ) -> Result<Vec<String>, crate::Error> {
            self.allowed_domain_calls.fetch_add(1, Ordering::SeqCst);
            Ok(vec!["example.com".to_string()])
        }

        fn validate(&self, request: &net::Request) -> Result<(), crate::Error> {
            Err(crate::Error::message(format!(
                "rules node does not exist: {}",
                request.node_key()
            )))
        }

        async fn parse(
            &self,
            _request: net::Request,
            _response: net::Response,
        ) -> Result<Vec<serde_json::Value>, crate::Error> {
            unreachable!()
        }
    }

    #[test]
    fn allowed_domains_are_ascii_case_insensitive() {
        let request = net::Request::new("https://News.Example.com/article").unwrap();
        let mut request = request;
        request.set_allowed_domains(vec!["Example.COM".to_string()]);

        assert!(is_allowed(&request));
    }

    fn claimed(url: &str) -> net::Request {
        let mut request = net::Request::new(url).unwrap();
        request.task_id = "task-1".to_string();
        request.trace_id = "trace-1".to_string();
        request.set_snapshot(Arc::new(crate::trace::Snapshot::code("task-1")));
        request
    }

    #[tokio::test]
    async fn a_late_download_error_retries_the_visit_but_skip_only_filters_one_render() {
        struct Pages(AtomicUsize);
        impl downloader::Download for Pages {
            async fn open(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            async fn close(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            fn fetch(
                &self,
                request: net::Request,
            ) -> impl Stream<Item = Result<net::Response, downloader::Error>> + Send {
                let status = if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    503
                } else {
                    200
                };
                futures_util::stream::iter(
                    [(200, "skip"), (200, "keep"), (status, "last")]
                        .into_iter()
                        .map(move |(status, body)| {
                            Ok(net::Response::new(
                                request.clone(),
                                net::StatusCode(status),
                                body,
                            ))
                        }),
                )
            }
        }
        struct Skip;
        #[async_trait]
        impl middleware::Middleware for Skip {
            async fn before_parse(
                &self,
                response: net::Response,
                _: &middleware::Spec,
            ) -> Result<middleware::Next<net::Response>, middleware::Error> {
                Ok(if response.body().as_ref() == b"skip" {
                    middleware::Next::Skip
                } else {
                    middleware::Next::Continue(response)
                })
            }
        }
        let registry = Arc::new(middleware::Registry::new());
        registry.register("omit", Skip);
        for (budget, attempts, parses, done) in [(0, 1, 1, false), (1, 2, 3, true)] {
            let request = claimed("https://example.com")
                .with_middleware(middleware::Spec::new("omit").hook("before_parse"))
                .with_retry(budget, [0]);
            let pages = Arc::new(Pages(AtomicUsize::new(0)));
            let executor = Arc::new(Executor {
                parses: AtomicUsize::new(0),
            });
            let stats = Arc::new(stats::Delta::default());
            let result = execute(
                &request,
                pages.clone(),
                executor.clone(),
                registry.clone(),
                stats.clone(),
            )
            .await;
            assert_eq!(result.is_ok(), done);
            assert_eq!(pages.0.load(Ordering::SeqCst), attempts);
            assert_eq!(executor.parses.load(Ordering::SeqCst), parses);
            let stats = stats.snapshot();
            assert_eq!(stats["index"]["done"], i64::from(done));
            assert_eq!(stats["index"]["download"], i64::from(!done));
            assert_eq!(stats["index"]["filter"], 0);
        }
    }

    #[tokio::test]
    async fn retries_reacquire_rate_limit_from_the_original_request() {
        struct Mark(Arc<AtomicUsize>);
        #[async_trait]
        impl middleware::Middleware for Mark {
            async fn before_download(
                &self,
                request: net::Request,
                _: &middleware::Spec,
            ) -> Result<middleware::Next<net::Request>, middleware::Error> {
                assert!(!request.vals.contains_key("attempt"));
                let attempt = self.0.fetch_add(1, Ordering::SeqCst);
                Ok(middleware::Next::Continue(
                    request.with_val("attempt", attempt),
                ))
            }
        }

        struct Busy;
        impl downloader::Download for Busy {
            async fn open(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            async fn close(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            fn fetch(
                &self,
                request: net::Request,
            ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
            {
                futures_util::stream::once(async move {
                    let code = if request.vals["attempt"] == 0 {
                        503
                    } else {
                        200
                    };
                    Ok(net::Response::new(request, net::StatusCode(code), "body"))
                })
            }
        }

        let registry = Arc::new(middleware::Registry::new());
        let attempts = Arc::new(AtomicUsize::new(0));
        registry.register("mark", Mark(attempts.clone()));
        let request = claimed("https://example.com")
            .with_middleware(middleware::Spec::new("mark").hook("before_download"))
            .with_middleware(
                middleware::Spec::new("rate_limit")
                    .hook("before_download")
                    .args(serde_json::json!({"group": "api", "qps": 10})),
            )
            .with_retry(1, [0]);
        let executor = Arc::new(Executor {
            parses: AtomicUsize::new(0),
        });
        let start = std::time::Instant::now();
        execute(
            &request,
            Arc::new(Busy),
            executor.clone(),
            registry,
            Arc::default(),
        )
        .await
        .unwrap();
        assert!(start.elapsed() >= std::time::Duration::from_millis(100));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(executor.parses.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn http_retries_only_parse_success_and_only_report_terminal_failure() {
        struct Responses {
            calls: AtomicUsize,
            codes: &'static [u16],
        }

        impl downloader::Download for Responses {
            async fn open(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            async fn close(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            fn fetch(
                &self,
                request: net::Request,
            ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
            {
                futures_util::stream::once(async move {
                    let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
                    let code = self.codes[attempt];
                    Ok(net::Response::new(request, net::StatusCode(code), "body"))
                })
            }
        }

        struct Report(Arc<AtomicUsize>);
        #[async_trait]
        impl middleware::Middleware for Report {
            async fn error_download(
                &self,
                _: &net::Request,
                message: &str,
                _: &middleware::Spec,
            ) -> Result<(), middleware::Error> {
                assert!(message.contains("HTTP response status"));
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let request = claimed("https://example.com")
            .with_middleware(middleware::Spec::new("report").hook("error_download"));
        let custom = middleware::Spec::new("retry")
            .hook("error_download")
            .args(serde_json::json!({"count":1,"backoff":[],"statuses":[404]}));
        for (request, codes, success) in [
            (request.clone(), &[514_u16, 200] as &[u16], true),
            (request.clone(), &[404], false),
            (request.clone().with_retry(2, [0]), &[503, 514, 429], false),
            (request.clone().with_retry(0, []), &[503], false),
            (
                request.clone().with_middleware(custom.clone()),
                &[404, 200],
                true,
            ),
            (request.clone().with_middleware(custom), &[503], false),
            (
                request.with_middleware(
                    middleware::Spec::new("validate")
                        .hook("after_download")
                        .skip(),
                ),
                &[404],
                true,
            ),
        ] {
            let reports = Arc::new(AtomicUsize::new(0));
            let registry = Arc::new(middleware::Registry::new());
            registry.register("report", Report(reports.clone()));
            let downloader = Arc::new(Responses {
                calls: AtomicUsize::new(0),
                codes,
            });
            let executor = Arc::new(Executor {
                parses: AtomicUsize::new(0),
            });
            let stats = Arc::new(stats::Delta::default());
            let result = execute(
                &request,
                downloader.clone(),
                executor.clone(),
                registry,
                stats.clone(),
            )
            .await;
            if success {
                result.unwrap();
            } else {
                assert!(
                    matches!(result,Err(crate::Error::Download(downloader::Error::HttpStatus{status,..})) if status == *codes.last().unwrap())
                );
            }
            assert_eq!(downloader.calls.load(Ordering::SeqCst), codes.len());
            assert_eq!(reports.load(Ordering::SeqCst), usize::from(!success));
            assert_eq!(executor.parses.load(Ordering::SeqCst), usize::from(success));
            let counters = stats.snapshot();
            assert_eq!(counters["index"]["download"], usize::from(!success));
            assert_eq!(counters["index"]["filter"], 0);
            assert_eq!(counters["index"]["done"], usize::from(success));
        }
    }

    #[tokio::test]
    async fn downloader_cannot_replace_the_claimed_topic() {
        struct Reroute;

        impl downloader::Download for Reroute {
            async fn open(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            async fn close(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            fn fetch(
                &self,
                request: net::Request,
            ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
            {
                futures_util::stream::once(async move {
                    let request = request.with_val("topic", "untrusted");
                    Ok(net::Response::new(request, net::StatusCode(200), "ok"))
                })
            }
        }

        let request = claimed("https://example.com")
            .with_val("topic", "original")
            .with_retry(0, []);
        let executor = Arc::new(Executor {
            parses: AtomicUsize::new(0),
        });
        let error = execute(
            &request,
            Arc::new(Reroute),
            executor.clone(),
            Arc::new(middleware::Registry::new()),
            Arc::new(stats::Delta::default()),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, crate::Error::Download(downloader::Error::InvalidConfig(message))
            if message == "downloader must preserve vals.topic")
        );
        assert_eq!(executor.parses.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn disallowed_redirect_is_filtered_without_download_retry() {
        let request = claimed("https://example.com").with_retry(3, [0]);
        let download = Arc::new(DisallowedDownload {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(Executor {
            parses: AtomicUsize::new(0),
        });
        let delta = Arc::new(stats::Delta::default());

        execute(
            &request,
            download.clone(),
            executor.clone(),
            Arc::new(middleware::Registry::new()),
            delta.clone(),
        )
        .await
        .unwrap();

        assert_eq!(download.calls.load(Ordering::SeqCst), 1);
        assert_eq!(executor.parses.load(Ordering::SeqCst), 0);
        assert_eq!(delta.snapshot()["index"]["filter"], 1);
        assert_eq!(delta.snapshot()["index"]["download"], 0);
    }

    #[tokio::test]
    async fn callback_errors_do_not_replace_download_or_parse_failures() {
        struct Timeout;
        impl downloader::Download for Timeout {
            async fn open(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            async fn close(&self) -> Result<(), downloader::Error> {
                Ok(())
            }
            fn fetch(
                &self,
                _: net::Request,
            ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send
            {
                futures_util::stream::once(async move { Err(downloader::Error::Timeout) })
            }
        }
        let request = claimed("https://example.com")
            .with_retry(1, [0])
            .with_middleware(middleware::Spec::new("missing").hook("error_download"))
            .with_middleware(middleware::Spec::new("missing").hook("error_parse"));
        let executor = Arc::new(TypedErrorExecutor {
            parses: AtomicUsize::new(0),
        });
        let registry = Arc::new(middleware::Registry::new());
        let delta = Arc::new(stats::Delta::default());
        let error = execute(
            &request,
            Arc::new(Timeout),
            executor.clone(),
            registry.clone(),
            delta.clone(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            crate::Error::Download(downloader::Error::Timeout)
        ));
        assert_eq!(delta.snapshot()["index"]["download"], 1);

        let download = Arc::new(ResponseDownload {
            calls: AtomicUsize::new(0),
        });
        let error = execute(&request, download, executor, registry, delta)
            .await
            .unwrap_err();
        assert!(matches!(error, crate::Error::Selector(_)));
    }

    #[tokio::test]
    async fn typed_parse_errors_retry_the_same_downloaded_response() {
        let request = claimed("https://example.com").with_retry(2, [0]);
        let download = Arc::new(ResponseDownload {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(TypedErrorExecutor {
            parses: AtomicUsize::new(0),
        });

        execute(
            &request,
            download.clone(),
            executor.clone(),
            Arc::new(middleware::Registry::new()),
            Arc::new(stats::Delta::default()),
        )
        .await
        .unwrap();

        assert_eq!(download.calls.load(Ordering::SeqCst), 1);
        assert_eq!(executor.parses.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn missing_trace_snapshot_is_rejected_before_download() {
        let request = net::Request::new("https://example.com").unwrap();
        let download = Arc::new(ResponseDownload {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(Executor {
            parses: AtomicUsize::new(0),
        });

        let error = execute(
            &request,
            download.clone(),
            executor.clone(),
            Arc::new(middleware::Registry::new()),
            Arc::new(stats::Delta::default()),
        )
        .await
        .unwrap_err();

        assert!(error.to_string().contains("missing Trace Snapshot"));
        assert_eq!(download.calls.load(Ordering::SeqCst), 0);
        assert_eq!(executor.parses.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn unknown_node_is_rejected_before_domain_resolution_and_download() {
        let request = claimed("https://outside.example/article").with_node("missing");
        let download = Arc::new(ResponseDownload {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(UnknownNodeExecutor {
            allowed_domain_calls: AtomicUsize::new(0),
        });

        let error = execute(
            &request,
            download.clone(),
            executor.clone(),
            Arc::new(middleware::Registry::new()),
            Arc::new(stats::Delta::default()),
        )
        .await
        .unwrap_err();

        assert!(matches!(
            error,
            crate::Error::Message(message) if message == "rules node does not exist: missing"
        ));
        assert_eq!(executor.allowed_domain_calls.load(Ordering::SeqCst), 0);
        assert_eq!(download.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn middleware_cannot_replace_a_claimed_request_without_its_trace_snapshot() {
        let request = claimed("https://example.com")
            .with_middleware(middleware::Spec::new("replace").hook("before_download"));
        let download = Arc::new(ResponseDownload {
            calls: AtomicUsize::new(0),
        });
        let executor = Arc::new(Executor {
            parses: AtomicUsize::new(0),
        });
        let registry = Arc::new(middleware::Registry::new());
        registry.register("replace", ReplaceRequest);

        let error = execute(
            &request,
            download.clone(),
            executor.clone(),
            registry,
            Arc::new(stats::Delta::default()),
        )
        .await
        .unwrap_err();

        assert!(error.to_string().contains("missing Trace Snapshot"));
        assert_eq!(download.calls.load(Ordering::SeqCst), 0);
        assert_eq!(executor.parses.load(Ordering::SeqCst), 0);
    }
}
