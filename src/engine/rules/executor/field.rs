use indexmap::IndexMap;
use serde_json::Value;

use super::value;
use crate::{graph, net, selector};

pub(super) fn url_field<'a>(
    node: &'a graph::node::Config,
    url: &'a graph::rules::ValueRef,
) -> Option<&'a str> {
    let mut source = url.from.as_deref()?;
    // Validation only permits references to earlier binds.
    while let Some(name) = source.strip_prefix("$binds.") {
        let graph::rules::Bind::Pipeline { from, .. } = node.binds.get(name)? else {
            return None;
        };
        source = from;
    }
    source.strip_prefix("$fields.")
}

/// 按字段声明依次尝试 extractor，并生成当前 node 的字段值。
pub(super) async fn parse(
    fields_config: &graph::rules::Fields,
    response: &net::Response,
    url_fields: &[&str],
) -> Result<IndexMap<String, Value>, crate::Error> {
    let mut soup = None;
    let mut document = None;
    let mut fields = IndexMap::new();
    for (name, field) in fields_config {
        let is_url = url_fields.contains(&name.as_str());
        let mut field_value = None;
        let mut empty_rows = None;
        for extractor in &field.extractors {
            let selection = match extractor {
                graph::rules::Extractor::Css { expr, args } => {
                    if soup.is_none() {
                        soup = Some(response.css()?);
                    }
                    let (expr, output) =
                        graph::rules::parse_css_output(expr).map_err(selector::Error::Css)?;
                    selector::css::select(
                        soup.as_ref().expect("CSS document initialized above"),
                        expr,
                        args,
                    )
                    .map(|nodes| {
                        // Align by matched node, not by the number of non-empty values.
                        if nodes.len() > 1
                            && (is_url || field.kind == crate::item::config::Kind::Text)
                        {
                            let missing = if is_url { Value::Null } else { Value::from("") };
                            let rows: Vec<_> = nodes
                                .into_iter()
                                .map(|node| {
                                    css_value(node, output).unwrap_or_else(|| missing.clone())
                                })
                                .collect();
                            if !is_url && rows.iter().all(value::is_empty) {
                                // Try other extractors before using the empty row placeholders.
                                empty_rows.get_or_insert(Value::Array(rows));
                                return Vec::new();
                            }
                            return rows;
                        }
                        nodes
                            .into_iter()
                            .filter_map(|node| css_value(node, output))
                            .filter(|value| !value::is_empty(value))
                            .collect()
                    })
                }
                graph::rules::Extractor::Regex { expr, .. } => {
                    selector::regex::select(response, expr)
                        .map(|values| values.into_iter().map(Value::String).collect::<Vec<_>>())
                }
                graph::rules::Extractor::Json { expr } => {
                    if document.is_none() {
                        document = Some(response.json::<Value>()?);
                    }
                    selector::json::select(
                        document.as_ref().expect("JSON document initialized above"),
                        expr,
                    )
                    .map(|values| values.into_iter().cloned().collect())
                }
                graph::rules::Extractor::Ai { expr } => response.ai(expr).await.map(|value| {
                    if !is_url && value::is_empty(&value) {
                        Vec::new()
                    } else {
                        vec![value]
                    }
                }),
            };
            match selection {
                Ok(values) if !values.is_empty() => {
                    let selected = collapse(values, field.default.as_ref());
                    let empty = if is_url {
                        empty_urls(&selected)
                    } else {
                        value::is_empty(&selected)
                    };
                    if empty {
                        continue;
                    }
                    field_value = Some(selected);
                    break;
                }
                Ok(_) => {}
                Err(error) => return Err(crate::Error::Selector(error)),
            }
        }

        let value = match field_value {
            Some(value) => value,
            _ if field.required => {
                return Err(crate::Error::message(format!(
                    "required field is empty: {name}"
                )));
            }
            _ => field.default.clone().or(empty_rows).unwrap_or(Value::Null),
        };
        fields.insert(name.clone(), value);
    }
    Ok(fields)
}

fn empty_urls(value: &Value) -> bool {
    let rows = match value {
        Value::Array(rows) => rows.as_slice(),
        scalar => std::slice::from_ref(scalar),
    };
    rows.iter()
        .all(|row| row.is_null() || row.as_str().is_some_and(|url| url.trim().is_empty()))
}

fn css_value(node: scrape_core::Tag<'_>, output: graph::rules::CssOutput<'_>) -> Option<Value> {
    match output {
        graph::rules::CssOutput::Element => Some(serde_json::json!({
            "html": node.outer_html(),
            "text": node.text(),
            "attrs": node.attrs().cloned().unwrap_or_default(),
        })),
        graph::rules::CssOutput::Text => Some(Value::String(node.text())),
        graph::rules::CssOutput::Attribute(name) => {
            node.get(name).map(|value| Value::String(value.to_string()))
        }
    }
}

fn collapse(mut values: Vec<Value>, default: Option<&Value>) -> Value {
    match values.len() {
        0 => Value::Null,
        1 => {
            let value = values.pop().unwrap_or(Value::Null);
            if default.is_some_and(Value::is_array) && !value.is_array() {
                Value::Array(vec![value])
            } else {
                value
            }
        }
        _ => Value::Array(values),
    }
}
#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn response(body: &str) -> net::Response {
        net::Response {
            request: net::Request::new("https://example.com").unwrap(),
            url: "https://example.com".to_string(),
            status: net::StatusCode(200),
            reason: None,
            version: net::HttpVersion::Http11,
            redirects: Vec::new(),
            headers: net::Headers::new(),
            cookies: net::Cookies::new(),
            body: Bytes::from(body.to_string()),
            vals: Default::default(),
            kwargs: Default::default(),
            middlewares: Vec::new(),
            ai: None,
        }
    }

    fn response_with_ai(body: &str, output: &str) -> net::Response {
        let (base_url, _) = crate::ai::server::start(Some(output));
        let openai = crate::ai::OpenAI::new(base_url, "secret", "test-model").unwrap();
        let mut response = response(body);
        response.attach_ai(Some(std::sync::Arc::new(openai)));
        response
    }

    fn healing(min: f64) -> selector::css::Config {
        selector::css::Config::default()
            .with_healing(selector::css::healing::Config::new(min).unwrap())
    }

    fn eastmoney() -> net::Response {
        response(
            r#"{
                "rc": 0,
                "empty": null,
                "mixed": [null, "", "601398", []],
                "data": {
                    "total": 3,
                    "diff": [
                        {"f2": 6.61, "f12": "601398", "f14": "工商银行"},
                        {"f2": 46.15, "f12": "600036", "f14": "招商银行"},
                        {"f2": 6.36, "f12": "600030", "f14": "中信证券"}
                    ]
                }
            }"#,
        )
    }

    #[test]
    fn parses_compatible_css_outputs() {
        assert!(matches!(
            graph::rules::parse_css_output("article").unwrap(),
            ("article", graph::rules::CssOutput::Element)
        ));
        assert!(matches!(
            graph::rules::parse_css_output("article h2::text").unwrap(),
            ("article h2", graph::rules::CssOutput::Text)
        ));
        assert!(matches!(
            graph::rules::parse_css_output("a::attr(href)").unwrap(),
            ("a", graph::rules::CssOutput::Attribute("href"))
        ));
    }

    #[tokio::test]
    async fn css_attributes_do_not_broadcast_one_surviving_value() {
        let fields = serde_json::from_value(serde_json::json!({
            "codes": {"extractors": [{"kind":"css", "expr":"a::attr(data-code)"}]}
        }))
        .unwrap();
        let page = response(r#"<a>One</a><a data-code="B">Two</a>"#);
        let selected = parse(&fields, &page, &[]).await.unwrap();
        assert_eq!(selected["codes"], serde_json::json!(["", "B"]));
    }

    #[tokio::test]
    async fn empty_css_rows_preserve_fallbacks_defaults_and_required_checks() {
        let mut fields: graph::rules::Fields = serde_json::from_value(serde_json::json!({
            "codes": {"extractors": [{"kind":"css", "expr":"a::attr(data-code)"}]},
            "category": {
                "default":"other",
                "extractors": [{"kind":"css", "expr":"a::attr(data-category)"}]
            },
            "labels": {"extractors": [
                {"kind":"css", "expr":"a::attr(title)"},
                {"kind":"css", "expr":"a::text"}
            ]}
        }))
        .unwrap();
        let page = response("<a>One</a><a>Two</a>");
        let selected = parse(&fields, &page, &[]).await.unwrap();
        assert_eq!(selected["codes"], serde_json::json!(["", ""]));
        assert_eq!(selected["category"], "other");
        assert_eq!(selected["labels"], serde_json::json!(["One", "Two"]));
        fields["codes"].required = true;
        let error = parse(&fields, &page, &[]).await.unwrap_err();
        assert!(error.to_string().contains("required field is empty: codes"));
    }

    #[tokio::test]
    async fn url_fallback_only_replaces_an_entirely_blank_selection() {
        let fields = serde_json::from_value(serde_json::json!({
            "links": {"required": true, "extractors": [
                {"kind":"css", "expr":"a::attr(href)"},
                {"kind":"css", "expr":"a::attr(data-id)"}
            ]}
        }))
        .unwrap();
        let blank = response(r#"<a data-id="a">A</a><a data-id="b" href=" ">B</a>"#);
        let selected = parse(&fields, &blank, &["links"]).await.unwrap();
        assert_eq!(selected["links"], serde_json::json!(["a", "b"]));
        let sparse = response(r#"<a data-id="a">A</a><a data-id="b" href="/b">B</a>"#);
        let selected = parse(&fields, &sparse, &["links"]).await.unwrap();
        assert_eq!(selected["links"], serde_json::json!([null, "/b"]));
        let missing = response("<a>A</a><a>B</a>");
        assert!(parse(&fields, &missing, &["links"]).await.is_err());
    }

    #[tokio::test]
    async fn url_fallback_respects_json_types_and_non_url_fields() {
        let fields = serde_json::from_value(serde_json::json!({
            "links": {"default": ["fallback"], "extractors": [{"kind":"json", "expr":"$.links"}]}
        }))
        .unwrap();
        let blank = response(r#"{"links":[null," "]}"#);
        let selected = parse(&fields, &blank, &["links"]).await.unwrap();
        assert_eq!(selected["links"], serde_json::json!(["fallback"]));
        let ordinary = parse(&fields, &blank, &[]).await.unwrap();
        assert_eq!(ordinary["links"], serde_json::json!([null, " "]));
        let invalid = response(r#"{"links":[null,0]}"#);
        let selected = parse(&fields, &invalid, &["links"]).await.unwrap();
        assert!(super::super::build::extract_urls(&selected["links"]).is_err());
    }

    #[tokio::test]
    async fn rules_css_uses_public_healing_and_preserves_output_semantics() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![graph::rules::Extractor::css("h2.title::text", healing(0.7))],
                },
            )]),
        };
        let fields = parse(
            &spec.fields,
            &response("<h2 class='titles'>Recovered</h2>"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(fields["title"], Value::from("Recovered"));
    }

    #[tokio::test]
    async fn array_defaults_preserve_array_shape_for_one_match() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "codes".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: false,
                    default: Some(Value::Array(Vec::new())),
                    extractors: vec![graph::rules::Extractor::regex(r"([0-9]{6})")],
                },
            )]),
        };
        let fields = parse(&spec.fields, &response("002910"), &[]).await.unwrap();

        assert_eq!(fields["codes"], serde_json::json!(["002910"]));
    }

    #[tokio::test]
    async fn rules_healing_preserves_attribute_and_element_outputs() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([
                (
                    "href".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        required: true,
                        default: None,
                        extractors: vec![graph::rules::Extractor::css(
                            "a.entry::attr(href)",
                            healing(0.7),
                        )],
                    },
                ),
                (
                    "node".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        required: true,
                        default: None,
                        extractors: vec![graph::rules::Extractor::css("a.entry", healing(0.7))],
                    },
                ),
            ]),
        };
        let fields = parse(
            &spec.fields,
            &response("<a class='entries' href='/one'>One</a>"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(fields["href"], Value::from("/one"));
        assert_eq!(fields["node"]["text"], Value::from("One"));
        assert_eq!(fields["node"]["attrs"]["href"], Value::from("/one"));
    }

    #[tokio::test]
    async fn below_min_healing_continues_to_next_extractor() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![
                        graph::rules::Extractor::css("article#target.title::text", healing(1.0)),
                        graph::rules::Extractor::regex("<h2>(.*?)</h2>"),
                    ],
                },
            )]),
        };
        let fields = parse(&spec.fields, &response("<h2>Fallback</h2>"), &[])
            .await
            .unwrap();
        assert_eq!(fields["title"], Value::from("Fallback"));
    }

    #[tokio::test]
    async fn rules_json_preserves_scalar_object_and_multiple_values() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([
                (
                    "total".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        required: true,
                        default: None,
                        extractors: vec![graph::rules::Extractor::json("$.data.total")],
                    },
                ),
                (
                    "first".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        required: true,
                        default: None,
                        extractors: vec![graph::rules::Extractor::json("$.data.diff[0]")],
                    },
                ),
                (
                    "codes".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        required: true,
                        default: None,
                        extractors: vec![graph::rules::Extractor::json("$.data.diff[*].f12")],
                    },
                ),
                (
                    "mixed".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        required: true,
                        default: None,
                        extractors: vec![graph::rules::Extractor::json("$.mixed[*]")],
                    },
                ),
            ]),
        };

        let fields = parse(&spec.fields, &eastmoney(), &[]).await.unwrap();

        assert_eq!(fields["total"], Value::from(3));
        assert_eq!(fields["first"]["f14"], Value::from("工商银行"));
        assert_eq!(
            fields["codes"],
            serde_json::json!(["601398", "600036", "600030"])
        );
        assert_eq!(fields["mixed"], serde_json::json!([null, "", "601398", []]));
    }

    #[tokio::test]
    async fn empty_json_selection_continues_to_next_extractor() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "code".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![
                        graph::rules::Extractor::json("$.empty"),
                        graph::rules::Extractor::json("$.data.diff[0].f12"),
                    ],
                },
            )]),
        };

        let fields = parse(&spec.fields, &eastmoney(), &[]).await.unwrap();

        assert_eq!(fields["code"], Value::from("601398"));
    }

    #[tokio::test]
    async fn invalid_json_body_and_path_return_typed_errors() {
        let valid_path = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "code".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![graph::rules::Extractor::json("$.data.diff[0].f12")],
                },
            )]),
        };
        let invalid_path = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "code".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![graph::rules::Extractor::json("$.data[")],
                },
            )]),
        };

        assert!(matches!(
            parse(&valid_path.fields, &response("not-json"), &[])
                .await
                .unwrap_err(),
            crate::Error::Net(net::Error::Json(_))
        ));
        assert!(matches!(
            parse(&invalid_path.fields, &eastmoney(), &[])
                .await
                .unwrap_err(),
            crate::Error::Selector(selector::Error::Json(_))
        ));
    }

    #[tokio::test]
    async fn rules_ai_uses_response_selector_and_preserves_json() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "article".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![graph::rules::Extractor::ai("提取文章并返回 JSON")],
                },
            )]),
        };
        let response = response_with_ai(
            "<article>Rust</article>",
            r#"{"title":"Rust","author":"Ferris"}"#,
        );
        let fields = parse(&spec.fields, &response, &[]).await.unwrap();
        assert_eq!(fields["article"]["title"], Value::from("Rust"));
        assert_eq!(fields["article"]["author"], Value::from("Ferris"));
    }

    #[tokio::test]
    async fn empty_ai_json_continues_to_non_css_extractor() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![
                        graph::rules::Extractor::ai("提取标题并返回 JSON"),
                        graph::rules::Extractor::regex("<h1>(.*?)</h1>"),
                    ],
                },
            )]),
        };
        let response = response_with_ai("<h1>Fallback</h1>", "{}");
        let fields = parse(&spec.fields, &response, &[]).await.unwrap();
        assert_eq!(fields["title"], Value::from("Fallback"));
    }

    #[tokio::test]
    async fn ai_extractor_without_provider_returns_an_explicit_error() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    required: true,
                    default: None,
                    extractors: vec![graph::rules::Extractor::ai("提取标题并返回 JSON")],
                },
            )]),
        };

        let error = parse(&spec.fields, &response("<h1>Rust</h1>"), &[])
            .await
            .unwrap_err();

        assert!(error.to_string().contains("AI provider is not configured"));
    }

    #[test]
    fn rejects_invalid_compatible_css_outputs() {
        for expr in ["::text", "article::attr()", "article::attr(href"] {
            assert!(graph::rules::parse_css_output(expr).is_err());
        }
    }
}
