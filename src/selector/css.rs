use serde::{Deserialize, Deserializer, Serialize};

use crate::{net, selector};

pub mod healing;
mod position;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Config {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    healing: Option<healing::Config>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default)]
    healing: Option<healing::Config>,
}

impl<'de> Deserialize<'de> for Config {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Option::<RawConfig>::deserialize(deserializer)?.unwrap_or_default();
        Ok(Self {
            healing: raw.healing,
        })
    }
}

impl Config {
    pub fn with_healing(mut self, config: healing::Config) -> Self {
        self.healing = Some(config);
        self
    }

    pub fn healing(&self) -> Option<&healing::Config> {
        self.healing.as_ref()
    }
}

pub(crate) fn parse(response: &net::Response) -> Result<scrape_core::Soup, net::Error> {
    response.text().map(|html| scrape_core::Soup::parse(&html))
}

pub fn select<'a>(
    soup: &'a scrape_core::Soup,
    expr: &str,
    config: &Config,
) -> Result<Vec<scrape_core::Tag<'a>>, selector::Error> {
    select_with_score(soup, expr, config).map(|(nodes, _)| nodes)
}

/// Only a Healing attempt has a score, including candidates below the threshold.
pub(crate) fn select_with_score<'a>(
    soup: &'a scrape_core::Soup,
    expr: &str,
    config: &Config,
) -> Result<(Vec<scrape_core::Tag<'a>>, Option<f64>), selector::Error> {
    let compiled = scrape_core::CompiledSelector::compile(expr)
        .map_err(|error| selector::Error::Css(error.to_string()))?;
    let exact = position::select(soup, &compiled);
    if !exact.is_empty() {
        return Ok((exact, None));
    }
    let Some(config) = config.healing() else {
        return Ok((exact, None));
    };
    let (nodes, score) = healing::recover(soup, &compiled, config)?;
    Ok((nodes, Some(score)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn position_checks_do_not_reuse_other_elements_indices() {
        let soup = scrape_core::Soup::parse(
            "<table><tr><th>A</th><td>1</td><th>B</th><td>2</td></tr>
                    <tr><th>C</th><td>3</td><th>D</th><td>4</td></tr></table>",
        );
        let values = |expr| {
            select(&soup, expr, &Config::default())
                .unwrap()
                .iter()
                .map(|tag| tag.text())
                .collect::<Vec<_>>()
        };
        for expr in [
            "td:first-of-type",
            "td:nth-child(2)",
            "td:not(:nth-of-type(2))",
        ] {
            assert_eq!(values(expr), ["1", "3"], "{expr}");
        }
        assert_eq!(values("td:last-of-type"), ["2", "4"]);
        assert_eq!(values("tr:nth-child(even) > td:nth-child(2)"), ["3"]);
        assert_eq!(
            values("td:first-of-type, td:last-child"),
            ["1", "2", "3", "4"]
        );
        assert_eq!(values("html:first-child").len(), 1);
    }

    #[test]
    fn exact_selection_without_healing_returns_empty_on_miss() {
        let soup = scrape_core::Soup::parse("<h1 class='titles'>Title</h1>");
        let nodes = select(&soup, "h1.title", &Config::default()).unwrap();

        assert!(nodes.is_empty());
    }

    #[test]
    fn config_deserializes_healing_and_rejects_unknown_fields() {
        let config = serde_json::from_value::<Config>(serde_json::json!({
            "healing": {"min": 0.7}
        }))
        .unwrap();
        assert_eq!(config.healing().unwrap().min(), 0.7);
        assert!(
            serde_json::from_value::<Config>(serde_json::Value::Null)
                .unwrap()
                .healing()
                .is_none()
        );

        let error =
            serde_json::from_value::<Config>(serde_json::json!({"fallback": true})).unwrap_err();
        assert!(error.to_string().contains("unknown field"));
    }
}
