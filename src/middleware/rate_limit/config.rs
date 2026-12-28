use std::time::{Duration, Instant};

use crate::middleware::Spec;

use super::invalid;

#[derive(Clone, Debug)]
pub struct Config {
    group: Option<String>,
    qps: f64,
    min_qps: Option<f64>,
    interval: Duration,
}

impl Config {
    pub fn from_spec(spec: &Spec) -> Result<Self, crate::middleware::Error> {
        if spec
            .hook
            .as_deref()
            .is_some_and(|hook| hook != "before_download")
        {
            return Err(invalid("hook must be before_download"));
        }
        let args = spec
            .args
            .as_object()
            .ok_or_else(|| invalid("args must be an object"))?;
        if args
            .keys()
            .any(|name| !matches!(name.as_str(), "qps" | "group" | "adaptive" | "min_qps"))
        {
            return Err(invalid(
                "only qps, group, adaptive and min_qps are supported",
            ));
        }
        let qps = args
            .get("qps")
            .and_then(serde_json::Value::as_f64)
            .filter(|qps| qps.is_finite() && *qps > 0.0)
            .ok_or_else(|| invalid("qps must be greater than zero"))?;
        let interval = spacing(qps)?;
        let adaptive = match args.get("adaptive") {
            None => false,
            Some(serde_json::Value::Bool(value)) => *value,
            _ => return Err(invalid("adaptive must be a boolean")),
        };
        let min_qps = match (adaptive, args.get("min_qps")) {
            (false, None) => None,
            (false, Some(_)) => return Err(invalid("min_qps requires adaptive: true")),
            (true, value) => {
                let min = match value {
                    None => qps / 10.0,
                    Some(value) => value
                        .as_f64()
                        .filter(|min| *min > 0.0 && *min <= qps)
                        .ok_or_else(|| {
                            invalid("min_qps must be positive and no greater than qps")
                        })?,
                };
                spacing(min)?;
                Some(min)
            }
        };
        let group = args
            .get("group")
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .map(ToOwned::to_owned)
                    .ok_or_else(|| invalid("group must be a non-empty string"))
            })
            .transpose()?;
        Ok(Self {
            group,
            qps,
            min_qps,
            interval,
        })
    }

    pub fn group(&self, request: &crate::net::Request) -> Result<String, crate::middleware::Error> {
        self.group
            .clone()
            .or_else(|| {
                url::Url::parse(&request.url)
                    .ok()?
                    .host_str()
                    .map(ToOwned::to_owned)
            })
            .ok_or_else(|| invalid("group is missing and URL has no host"))
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }

    pub fn qps(&self) -> f64 {
        self.qps
    }

    /// The effective lower bound, or None for a fixed-rate group.
    pub fn min_qps(&self) -> Option<f64> {
        self.min_qps
    }
}

pub(super) fn spacing(qps: f64) -> Result<Duration, crate::middleware::Error> {
    let interval = Duration::try_from_secs_f64(1.0 / qps)
        .map_err(|_| invalid("qps is outside the supported duration range"))?;
    if interval.is_zero() {
        return Err(invalid("qps exceeds the supported timer precision"));
    }
    if Instant::now().checked_add(interval).is_none() {
        return Err(invalid("qps exceeds the runtime clock range"));
    }
    Ok(interval)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_limits_are_explicit_and_bounded() {
        use serde_json::json;
        let parse = |args| Config::from_spec(&Spec::new("rate_limit").args(args));
        assert_eq!(parse(json!({"qps": 5})).unwrap().min_qps(), None);
        assert_eq!(
            parse(json!({"qps": 5, "adaptive": true}))
                .unwrap()
                .min_qps(),
            Some(0.5)
        );
        for args in [
            json!({"qps": 5, "adaptive": "true"}),
            json!({"qps": 5, "min_qps": 1}),
            json!({"qps": 5, "adaptive": false, "min_qps": 1}),
            json!({"qps": 5, "adaptive": true, "min_qps": 0}),
            json!({"qps": 5, "adaptive": true, "min_qps": 6}),
            json!({"qps": 5, "adaptive": true, "min_qps": "1"}),
            json!({"qps": 5, "adaptive": true, "decrease": 0.6}),
        ] {
            assert!(parse(args).is_err());
        }
    }

    #[test]
    fn parses_group_and_interval() {
        let config = Config::from_spec(&Spec::new("rate_limit").args(serde_json::json!({
            "group": "api",
            "qps": 2.0
        })))
        .unwrap();
        assert_eq!(config.interval(), Duration::from_millis(500));
        assert_eq!(
            config
                .group(&crate::net::Request::new("https://example.com").unwrap())
                .unwrap(),
            "api"
        );
    }

    #[test]
    fn falls_back_to_url_host() {
        let config =
            Config::from_spec(&Spec::new("rate_limit").args(serde_json::json!({"qps": 1.0})))
                .unwrap();
        assert_eq!(
            config
                .group(&crate::net::Request::new("https://EXAMPLE.com/path").unwrap())
                .unwrap(),
            "example.com"
        );
    }
}
