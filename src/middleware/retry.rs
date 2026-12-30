use std::time::{Duration, Instant, SystemTime};

use crate::downloader::Error as DownloadError;
use crate::middleware::{Middleware, Spec};

#[derive(Default)]
pub struct Retry;

impl Middleware for Retry {
    fn order(&self, _hook: &str) -> i32 {
        100
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Policy {
    schedules: Vec<Schedule>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Schedule {
    count: usize,
    backoff: Vec<Duration>,
    statuses: Option<Vec<u16>>,
}

impl Policy {
    pub(crate) fn from_spec(spec: &Spec, hook: &str) -> Result<Self, crate::middleware::Error> {
        let download = hook == "error_download";
        let count = match spec.args.get("count") {
            Some(value) => value
                .as_u64()
                .ok_or_else(|| invalid_config("count must be a non-negative integer"))?,
            None if download => 3,
            None => 0,
        };
        let count = usize::try_from(count).map_err(|_| invalid_config("count is too large"))?;
        let backoff = match spec.args.get("backoff") {
            Some(value) => {
                let values = value
                    .as_array()
                    .ok_or_else(|| invalid_config("backoff must be an array"))?;
                values
                    .iter()
                    .map(|value| {
                        value.as_u64().ok_or_else(|| {
                            invalid_config("backoff must contain non-negative milliseconds")
                        })
                    })
                    .map(|value| value.map(Duration::from_millis))
                    .collect::<Result<Vec<_>, _>>()
            }
            None if download => Ok([1, 3, 5].map(Duration::from_secs).to_vec()),
            None => Ok(Vec::new()),
        }?;
        let now = Instant::now();
        if backoff
            .iter()
            .any(|delay| now.checked_add(*delay).is_none())
        {
            return Err(invalid_config("backoff exceeds the runtime clock range"));
        }

        let statuses = spec
            .args
            .get("statuses")
            .map(|value| {
                value
                    .as_array()
                    .ok_or_else(|| invalid_config("statuses must be an array"))?
                    .iter()
                    .map(|status| {
                        status
                            .as_u64()
                            .filter(|code| (400..=599).contains(code))
                            .map(|code| code as u16)
                            .ok_or_else(|| {
                                invalid_config("statuses must contain HTTP error codes (400..599)")
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        Ok(Self {
            schedules: vec![Schedule {
                count,
                backoff,
                statuses,
            }],
        })
    }

    pub(crate) fn download_delay(&self, attempt: usize, error: &DownloadError) -> Option<Duration> {
        match error {
            DownloadError::HttpStatus {
                status,
                retry_after,
            } => {
                let delay = self
                    .delay_for(attempt, Some(*status))?
                    .max(retry_after.unwrap_or_default());
                Instant::now().checked_add(delay).map(|_| delay)
            }
            DownloadError::Timeout
            | DownloadError::Browser(_)
            | DownloadError::SessionLimitReached { .. } => self.delay(attempt),
            DownloadError::Http(error)
                if !error.is_builder() && !error.is_redirect() && !error.is_status() =>
            {
                self.delay(attempt)
            }
            _ => None,
        }
    }

    pub(crate) fn delay(&self, attempt: usize) -> Option<Duration> {
        self.delay_for(attempt, None)
    }

    fn delay_for(&self, mut attempt: usize, status: Option<u16>) -> Option<Duration> {
        for schedule in &self.schedules {
            if let Some(status) = status {
                let retry = match &schedule.statuses {
                    Some(statuses) => statuses.contains(&status),
                    None => matches!(status, 408 | 429 | 500 | 502..=504 | 509 | 512..=599),
                };
                if !retry {
                    continue;
                }
            }
            if attempt < schedule.count {
                return Some(
                    schedule
                        .backoff
                        .get(attempt)
                        .or_else(|| schedule.backoff.last())
                        .copied()
                        .unwrap_or_default(),
                );
            }
            attempt -= schedule.count;
        }
        None
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.schedules.extend(other.schedules);
    }
}

pub(super) fn retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    let date = httpdate::parse_http_date(value).ok()?;
    Some(date.duration_since(SystemTime::now()).unwrap_or_default())
}

pub(super) fn check(spec: &Spec) -> Result<(), crate::middleware::Error> {
    if spec.hook.as_deref().is_some_and(|hook| {
        !matches!(
            hook,
            "error_download" | "error_selector" | "error_parse" | "error_item"
        )
    }) {
        return Err(invalid_config(
            "hook must be error_download, error_selector, error_parse, or error_item",
        ));
    }
    if spec.skip {
        return Ok(());
    }
    if spec
        .args
        .as_object()
        .into_iter()
        .flatten()
        .any(|(name, _)| !matches!(name.as_str(), "count" | "backoff" | "statuses"))
    {
        return Err(invalid_config(
            "only count, backoff and statuses are supported",
        ));
    }
    let hook = spec.hook.as_deref().unwrap_or("error_download");
    if hook != "error_download" && spec.args.get("statuses").is_some() {
        return Err(invalid_config("statuses only applies to error_download"));
    }
    Policy::from_spec(spec, hook).map(|_| ())
}

fn invalid_config(message: &str) -> crate::middleware::Error {
    crate::middleware::Error::InvalidConfig {
        name: "retry".to_string(),
        message: message.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(status: u16) -> DownloadError {
        DownloadError::HttpStatus {
            status,
            retry_after: None,
        }
    }

    #[test]
    fn implicit_retries_are_limited_to_idempotent_downloads() {
        use crate::net::{Method, Request};
        let registry = crate::middleware::Registry::new();
        let mut request = Request::new("https://example.com").unwrap();
        for method in [
            Method::Get,
            Method::Head,
            Method::Put,
            Method::Delete,
            Method::Options,
        ] {
            request.method = method;
            let policy = registry.download_retry(&request).unwrap();
            for (attempt, secs) in [1, 3, 5].into_iter().enumerate() {
                assert_eq!(
                    policy.download_delay(attempt, &DownloadError::Timeout),
                    Some(Duration::from_secs(secs))
                );
            }
            assert_eq!(policy.download_delay(3, &DownloadError::Timeout), None);
            assert_eq!(
                policy.download_delay(0, &DownloadError::BodyTooLarge { limit: 1 }),
                None
            );
        }
        for method in [Method::Post, Method::Patch] {
            request.method = method;
            assert_eq!(
                registry
                    .download_retry(&request)
                    .unwrap()
                    .download_delay(0, &status(503)),
                None
            );
            let explicit = request.clone().with_retry(1, [5]);
            assert_eq!(
                registry
                    .download_retry(&explicit)
                    .unwrap()
                    .download_delay(0, &status(503)),
                Some(Duration::from_millis(5))
            );
        }
        request.method = Method::Get;
        let spec = Spec::new("retry").hook("error_download");
        for disabled in [
            spec.clone().skip(),
            spec.args(serde_json::json!({"count":0})),
        ] {
            request.middlewares = vec![disabled];
            assert_eq!(
                registry
                    .download_retry(&request)
                    .unwrap()
                    .download_delay(0, &status(514)),
                None
            );
        }
        request.middlewares = vec![Spec::new("retry").hook("error_parse").skip()];
        assert!(
            registry
                .download_retry(&request)
                .unwrap()
                .download_delay(0, &status(514))
                .is_some()
        );
        for hook in ["error_selector", "error_parse", "error_item"] {
            assert_eq!(
                crate::middleware::Registry::retry_policy(&[], hook)
                    .unwrap()
                    .delay(0),
                None
            );
        }
    }

    #[test]
    fn selector_retry_honors_request_scope_and_overrides() {
        use crate::middleware::{Registry, check_item, check_request};
        let spec = Spec::new("retry").hook("error_selector");
        assert!(check_request(&spec).is_ok());
        assert!(check_item(&spec).is_err());
        for bad in [
            serde_json::json!({"statuses": [503]}),
            serde_json::json!({"count": -1}),
            serde_json::json!({"backoff": [-1]}),
        ] {
            assert!(check_request(&spec.clone().args(bad)).is_err());
        }
        let shared = Spec::new("retry").args(serde_json::json!({"count": 2, "backoff": [5]}));
        let local = spec
            .clone()
            .args(serde_json::json!({"count": 1, "backoff": [3]}));
        let mut specs = vec![shared, local];
        let policy = Registry::retry_policy(&specs, "error_selector").unwrap();
        assert_eq!(policy.delay(0), Some(Duration::from_millis(3)));
        assert_eq!(policy.delay(1), None);
        specs.push(spec.skip());
        assert_eq!(
            Registry::retry_policy(&specs, "error_selector")
                .unwrap()
                .delay(0),
            None
        );
        assert_eq!(
            Registry::retry_policy(&specs, "error_parse")
                .unwrap()
                .delay(1),
            Some(Duration::from_millis(5))
        );
    }

    #[test]
    fn status_allowlist_replaces_the_builtin_set_but_not_transport_retries() {
        let spec = Spec::new("retry");
        let policy = Policy::from_spec(&spec, "error_download").unwrap();
        for code in [408, 429, 500, 502, 503, 504, 509, 512, 514, 599] {
            assert_eq!(
                policy.download_delay(0, &status(code)),
                Some(Duration::from_secs(1)),
                "{code}"
            );
        }
        for code in [400, 401, 403, 404, 501, 505, 506, 507, 508, 510, 511] {
            assert_eq!(policy.download_delay(0, &status(code)), None, "{code}");
        }
        for statuses in [vec![404], vec![]] {
            let custom = spec.clone().args(serde_json::json!({"statuses":statuses}));
            let policy = Policy::from_spec(&custom, "error_download").unwrap();
            assert_eq!(
                policy.download_delay(0, &status(404)).is_some(),
                !statuses.is_empty()
            );
            assert_eq!(policy.download_delay(0, &status(514)), None);
            assert_eq!(
                policy.download_delay(0, &DownloadError::Timeout),
                Some(Duration::from_secs(1))
            );
        }
        for statuses in serde_json::json!([500, null, ["429"], [399], [600], [500.5]])
            .as_array()
            .unwrap()
        {
            assert!(check(&spec.clone().args(serde_json::json!({"statuses":statuses}))).is_err());
        }
        assert!(
            check(
                &spec
                    .hook("error_item")
                    .args(serde_json::json!({"statuses":[503]}))
            )
            .is_err()
        );
    }

    #[test]
    fn retry_after_can_only_increase_the_wait() {
        let policy = Policy::from_spec(&Spec::new("retry"), "error_download").unwrap();
        let error = DownloadError::HttpStatus {
            status: 429,
            retry_after: retry_after(" 4 "),
        };
        assert_eq!(
            policy.download_delay(0, &error),
            Some(Duration::from_secs(4))
        );
        assert_eq!(
            policy.download_delay(2, &error),
            Some(Duration::from_secs(5))
        );
        assert_eq!(policy.download_delay(3, &error), None);
        assert_eq!(
            retry_after("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(Duration::ZERO)
        );
        let date = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(60));
        assert!((58..=60).contains(&retry_after(&date).unwrap().as_secs()));
        assert_eq!(retry_after("not a date"), None);
        let huge = DownloadError::HttpStatus {
            status: 503,
            retry_after: retry_after("9999999999999999999999"),
        };
        assert_eq!(policy.download_delay(0, &huge), None);
    }

    #[test]
    fn repeats_last_backoff_value() {
        let spec = Spec::new("retry").args(serde_json::json!({"count": 3, "backoff": [10, 20]}));
        let policy = Policy::from_spec(&spec, "error_download").unwrap();

        assert_eq!(policy.delay(0), Some(Duration::from_millis(10)));
        assert_eq!(policy.delay(1), Some(Duration::from_millis(20)));
        assert_eq!(policy.delay(2), Some(Duration::from_millis(20)));
        assert_eq!(policy.delay(3), None);
    }

    #[test]
    fn large_count_does_not_allocate_per_attempt() {
        let count = 1_000_000_000_000_u64;
        let spec = Spec::new("retry").args(serde_json::json!({
            "count": count,
            "backoff": [7]
        }));
        let policy = Policy::from_spec(&spec, "error_download").unwrap();

        assert_eq!(policy.schedules.len(), 1);
        assert_eq!(
            policy.delay(999_999_999_999),
            Some(Duration::from_millis(7))
        );
        assert_eq!(policy.delay(1_000_000_000_000), None);
    }

    #[test]
    fn rejects_non_array_backoff() {
        let spec = Spec::new("retry").args(serde_json::json!({
            "count": 1,
            "backoff": 100
        }));

        assert!(Policy::from_spec(&spec, "error_download").is_err());
        assert!(check(&spec).is_err());
    }

    #[test]
    fn checks_backoff_against_the_runtime_clock_range() {
        let delay = Duration::from_millis(u64::MAX);
        let overflows = Instant::now().checked_add(delay).is_none();
        let spec = Spec::new("retry").args(serde_json::json!({
            "count": 1,
            "backoff": [u64::MAX]
        }));

        let result = Policy::from_spec(&spec, "error_download");

        assert_eq!(result.is_err(), overflows);
    }
}
