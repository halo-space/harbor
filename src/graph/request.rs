use indexmap::IndexMap;
use regex::Regex;

use crate::graph::rules::ValueRef;

/// A complete declarative Request description.
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub node: String,
    pub url: ValueRef,
    /// Match the resolved URL, including its query and fragment, before deduplication.
    #[serde(default, with = "patterns", skip_serializing_if = "Vec::is_empty")]
    pub allow_url_pattern: Vec<Regex>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(flatten)]
    pub transport: crate::net::request::Config,
    #[serde(default)]
    pub scroll: Option<crate::net::Scroll>,
    #[serde(default)]
    pub vals: IndexMap<String, ValueRef>,
}

impl Spec {
    pub(crate) fn allows(&self, url: &str) -> bool {
        self.allow_url_pattern.is_empty()
            || self
                .allow_url_pattern
                .iter()
                .any(|pattern| pattern.is_match(url))
    }
}

// Compile once when loading the DSL. Trace snapshots contain only the original strings.
mod patterns {
    use regex::Regex;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Regex>, D::Error> {
        Vec::<String>::deserialize(input)?
            .iter()
            .enumerate()
            .map(|(index, expr)| {
                if expr.trim().is_empty() {
                    return Err(D::Error::custom(format!(
                        "invalid allow_url_pattern[{index}]: pattern cannot be blank"
                    )));
                }
                Regex::new(expr).map_err(|error| {
                    D::Error::custom(format!("invalid allow_url_pattern[{index}]: {error}"))
                })
            })
            .collect()
    }

    pub(super) fn serialize<S: Serializer>(
        patterns: &[Regex],
        output: S,
    ) -> Result<S::Ok, S::Error> {
        output.collect_seq(patterns.iter().map(Regex::as_str))
    }
}
