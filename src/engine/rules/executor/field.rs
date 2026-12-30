use std::collections::HashSet;
use std::sync::OnceLock;

use indexmap::IndexMap;
use serde_json::Value;

use super::value;
use crate::engine::rules::preview::{self, Match, Preview};
use crate::{graph, net, selector};

#[cfg(test)]
pub(super) async fn parse(
    fields_config: &graph::rules::Fields,
    response: &net::Response,
    url_fields: &HashSet<&str>,
) -> Result<IndexMap<String, Value>, crate::Error> {
    parse_with(fields_config, response, url_fields, None).await
}

#[cfg(test)]
async fn parse_with(
    fields_config: &graph::rules::Fields,
    response: &net::Response,
    url_fields: &HashSet<&str>,
    preview: Option<&mut Preview>,
) -> Result<IndexMap<String, Value>, crate::Error> {
    let soup = OnceLock::new();
    let row_fields = HashSet::new();
    let mut fields = Fields::new(response, &soup, &row_fields);
    let names = fields_config.keys().map(String::as_str).collect::<Vec<_>>();
    fields
        .fill(fields_config, &names, url_fields, None, preview)
        .await?;
    Ok(fields.values)
}

// Keep the cursor when suspending a field for a dependency. Never retry a selector
// (especially an AI call) merely because a later fallback needs another field.
#[derive(Default)]
struct Cursor {
    index: usize,
    retries: usize,
    empty_rows: Option<Value>,
}

enum Step {
    Need(String),
    Ready(Value),
}

pub(super) struct Fields<'a> {
    pub values: IndexMap<String, Value>,
    pub retry: crate::middleware::retry::Policy,
    failed: HashSet<String>,
    row_fields: &'a HashSet<&'a str>,
    row_html: OnceLock<scrape_core::Soup>,
    patterns: std::collections::HashMap<String, regex::Regex>,
    response: &'a net::Response,
    soup: &'a OnceLock<scrape_core::Soup>,
    xpath: Option<selector::xpath::Document<'a>>,
    document: Option<Value>,
}

impl<'a> Fields<'a> {
    pub fn new(
        response: &'a net::Response,
        soup: &'a OnceLock<scrape_core::Soup>,
        row_fields: &'a HashSet<&'a str>,
    ) -> Self {
        Self {
            values: IndexMap::new(),
            retry: Default::default(),
            failed: HashSet::new(),
            row_fields,
            response,
            soup,
            xpath: None,
            document: None,
            row_html: OnceLock::new(),
            patterns: Default::default(),
        }
    }

    pub fn clear_row(&mut self) {
        for &name in self.row_fields {
            self.values.shift_remove(name);
            self.failed.remove(name);
        }
        self.row_html.take();
    }

    pub async fn fill(
        &mut self,
        fields: &graph::rules::Fields,
        names: &[&str],
        urls: &HashSet<&str>,
        row: Option<value::Row<'_>>,
        mut preview: Option<&mut Preview>,
    ) -> Result<(), crate::Error> {
        let mut stack = Vec::new();
        for &root in names {
            if self.values.contains_key(root) || self.failed.contains(root) {
                continue;
            }
            stack.push((root.to_owned(), Cursor::default()));
            while let Some((name, mut cursor)) = stack.pop() {
                let field = &fields[&name];
                // A page-level fallback may be evaluated for the first time inside a row.
                let row = row.filter(|_| self.row_fields.contains(name.as_str()));
                let attempts = preview
                    .as_deref_mut()
                    .filter(|_| !field.selectors.is_empty())
                    .map(|p| p.matches.entry(name.clone()).or_default());
                match self
                    .advance(
                        field,
                        urls.contains(name.as_str()),
                        row,
                        &mut cursor,
                        attempts,
                    )
                    .await
                {
                    Ok(Step::Need(dependency)) => {
                        // Configuration validation has already ruled out cycles and missing fields.
                        stack.push((name, cursor));
                        stack.push((dependency, Cursor::default()));
                    }
                    Ok(Step::Ready(v)) => {
                        #[cfg(feature = "runtime-tracing")]
                        crate::trace::data::field("fields", &name, row.map(|r| r.index), &v);
                        self.values.insert(name, v);
                    }
                    Err(error @ (crate::Error::Selector(_) | crate::Error::Net(_)))
                        if preview.is_none() =>
                    {
                        let Some(delay) = self.retry.delay(cursor.retries) else {
                            return Err(crate::error::graph::Error::Selector {
                                each: row.map(|r| r.each.to_owned()),
                                row: row.map(|r| r.index),
                                field: name,
                                index: cursor.index,
                                source: Box::new(error),
                            }
                            .into());
                        };
                        cursor.retries += 1;
                        #[cfg(feature = "runtime-tracing")]
                        crate::trace::data::event(
                            "selector.retry",
                            [
                                ("field", name.clone()),
                                ("selector", cursor.index.to_string()),
                                ("row", row.map(|r| r.index.to_string()).unwrap_or_default()),
                                ("attempt", cursor.retries.to_string()),
                            ],
                        );
                        tokio::time::sleep(delay).await;
                        stack.push((name, cursor));
                    }
                    Err(error) => {
                        let Some(output) = preview.as_deref_mut() else {
                            return Err(error);
                        };
                        let index = output
                            .matches
                            .get_mut(&name)
                            .and_then(|v| v.last_mut())
                            .map(|attempt| {
                                attempt.kind = "error";
                                attempt.index
                            });
                        output.errors.push(
                            preview::Error::at("fields", Some(&name), index, error)
                                .with_row(row.map(|r| r.each), row.map(|r| r.index)),
                        );
                        self.failed.insert(name);
                    }
                }
            }
        }
        Ok(())
    }

    async fn advance(
        &mut self,
        field: &graph::rules::Field,
        is_url: bool,
        row: Option<value::Row<'_>>,
        cursor: &mut Cursor,
        mut attempts: Option<&mut Vec<Match>>,
    ) -> Result<Step, crate::Error> {
        let response = self.response;
        let soup = self.soup;
        let document = &mut self.document;
        let xpath = &mut self.xpath;
        let empty_rows = &mut cursor.empty_rows;
        // Parse on the first HTML selector, even if a previous selector was JSON or AI.
        let html = || -> Result<_, net::Error> {
            if let Some(doc) = soup.get() {
                return Ok(doc);
            }
            let doc = response.css()?;
            Ok(soup.get_or_init(|| doc))
        };
        let empty_list = matches!(&field.default, Some(Value::Array(values)) if values.is_empty());
        let mut field_value = None;
        // Keep the cursor on the current selector until it misses, including across retries.
        for (index, selector) in field.selectors.iter().enumerate().skip(cursor.index) {
            if index != cursor.index {
                cursor.index = index;
                cursor.retries = 0;
            }
            let path = selector.from();
            let dependency = path.and_then(|p| p.strip_prefix("$fields."));
            if let Some(key) = dependency
                && !self.values.contains_key(key)
                && !self.failed.contains(key)
            {
                return Ok(Step::Need(key.to_owned()));
            }
            let mut attempt = attempts.as_deref_mut().and_then(|log| {
                let mut entry = Match::new(index, selector);
                if let Some(row) = row {
                    entry.each = Some(row.each.to_owned());
                    entry.row = Some(row.index);
                }
                log.push(entry);
                log.last_mut()
            });
            let input = match path {
                None => None,
                Some(path) => {
                    let value = if let Some(name) = dependency {
                        self.values.get(name).ok_or_else(|| {
                            crate::error::graph::Error::Dependency(path.to_owned())
                        })?
                    } else {
                        let row = row.ok_or_else(|| {
                            crate::Error::message(format!("{path} requires each"))
                        })?;
                        let Some(v) = row.get(path) else {
                            continue;
                        };
                        v
                    };
                    if value::is_empty(value) {
                        continue;
                    }
                    Some(value)
                }
            };
            let local = OnceLock::new();
            let fragment = || {
                let cache = if path == Some("$item") {
                    &self.row_html
                } else {
                    &local
                };
                cache.get_or_init(|| fragment(input.expect("scoped selector")))
            };
            let selection = match selector {
                graph::rules::Selector::Css { expr, args, .. } => {
                    let (expr, output) =
                        graph::rules::parse_css_output(expr).map_err(selector::Error::Css)?;
                    let document = if input.is_some() { fragment() } else { html()? };
                    selector::css::select_with_score(document, expr, args).map(|(nodes, score)| {
                        if let (Some(report), Some(score)) = (&mut attempt, score) {
                            report.score = Some(score);
                            report.min = args.healing().map(|config| config.min());
                        }
                        // Align by matched node, not by the number of non-empty values.
                        if (nodes.len() > 1 || (empty_list && nodes.len() == 1))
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
                                // Try other selectors before using the empty row placeholders.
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
                graph::rules::Selector::XPath { expr, .. } => {
                    let scoped;
                    let doc = if input.is_some() {
                        scoped = selector::xpath::Document::new(fragment())?;
                        &scoped
                    } else {
                        match xpath {
                            Some(doc) => doc,
                            None => xpath.insert(selector::xpath::Document::new(html()?)?),
                        }
                    };
                    let rows = doc.select(expr)?;
                    if !is_url && !rows.is_empty() && rows.iter().all(value::is_empty) {
                        if rows.len() > 1 || empty_list {
                            empty_rows.get_or_insert(Value::Array(rows));
                        }
                        continue;
                    }
                    Ok(rows)
                }
                graph::rules::Selector::Regex { expr, .. } => match input {
                    Some(v) => {
                        let pattern = if let Some(compiled) = self.patterns.get(expr) {
                            compiled
                        } else {
                            self.patterns
                                .entry(expr.clone())
                                .or_insert(selector::regex::compile(expr)?)
                        };
                        Ok(selector::regex::captures(&as_text(v), pattern))
                    }
                    None => selector::regex::select(response, expr),
                }
                .map(|values| values.into_iter().map(Value::String).collect::<Vec<_>>()),
                graph::rules::Selector::Json { expr, .. } => {
                    let doc = match input {
                        Some(v) => v,
                        None => {
                            if document.is_none() {
                                *document = Some(response.json::<Value>()?);
                            }
                            document.as_ref().expect("JSON document initialized above")
                        }
                    };
                    if let Some((rows, column)) = selector::json::rows(expr)
                        && !column.is_empty()
                    {
                        let path = selector::json::compile(&format!("${column}"))?;
                        let rows = selector::json::select(doc, rows)?;
                        // Query each row separately: a missing property otherwise shifts all
                        // following values and can turn a single match into a shared scalar.
                        let values: Vec<_> = rows
                            .into_iter()
                            .map(|row| {
                                path.query(row)
                                    .first()
                                    .filter(|v| !v.is_null())
                                    .cloned()
                                    .unwrap_or_else(|| Value::from(""))
                            })
                            .collect();
                        if !is_url && !values.is_empty() && values.iter().all(value::is_empty) {
                            empty_rows
                                .get_or_insert_with(|| collapse(values, field.default.as_ref()));
                            continue;
                        }
                        Ok(values)
                    } else {
                        selector::json::select(doc, expr)
                            .map(|values| values.into_iter().cloned().collect())
                    }
                }
                #[cfg(not(feature = "ai"))]
                graph::rules::Selector::Ai { .. } => {
                    return Err(crate::Error::message(
                        "AI selector requires the `ai` feature",
                    ));
                }
                #[cfg(feature = "ai")]
                graph::rules::Selector::Ai { expr, .. } => match input {
                    Some(v) => {
                        let client = response.ai.as_deref().ok_or_else(|| {
                            selector::Error::Ai("AI provider is not configured".into())
                        })?;
                        selector::ai::select_text(client, expr, &as_text(v)).await
                    }
                    None => response.ai(expr).await,
                }
                .map(|value| {
                    if !is_url && value::is_empty(&value) {
                        Vec::new()
                    } else {
                        vec![value]
                    }
                }),
            };
            match selection {
                Ok(values) if !values.is_empty() => {
                    let count = attempt.as_ref().map(|_| {
                        values
                            .iter()
                            .filter(|value| {
                                if is_url {
                                    !value::blank(value)
                                } else {
                                    !value::is_empty(value)
                                }
                            })
                            .count()
                    });
                    let selected = collapse(values, field.default.as_ref());
                    let empty = if is_url {
                        empty_urls(&selected)
                    } else {
                        value::is_empty(&selected)
                    };
                    if empty {
                        continue;
                    }
                    if let (Some(report), Some(count)) = (attempt, count) {
                        report.kind = if report.score.is_some() {
                            "healing"
                        } else {
                            "exact"
                        };
                        report.count = count;
                    }
                    field_value = Some(selected);
                    break;
                }
                Ok(_) => {}
                Err(error) => return Err(crate::Error::Selector(error)),
            }
        }

        Ok(Step::Ready(match (field_value, empty_rows.take()) {
            (Some(value), _) => value,
            // An empty list means no rows, not a matched column of missing values.
            (None, Some(rows)) if empty_list => rows,
            (None, rows) => field.default.clone().or(rows).unwrap_or(Value::Null),
        }))
    }
}

fn as_text(value: &Value) -> std::borrow::Cow<'_, str> {
    match value {
        Value::String(text) => text.as_str().into(),
        other => other.to_string().into(),
    }
}

// Parsing a standalone tr/td in a body context would discard the table tags.
fn fragment(input: &Value) -> scrape_core::Soup {
    let html = as_text(
        input
            .get("html")
            .filter(|html| html.is_string())
            .unwrap_or(input),
    );
    let tag = html
        .trim_start()
        .strip_prefix('<')
        .unwrap_or("")
        .split([' ', '>', '\n', '\t', '\r'])
        .next()
        .unwrap_or("");
    let parent = match tag.to_ascii_lowercase().as_str() {
        "tr" => "tbody",
        "td" | "th" => "tr",
        "thead" | "tbody" | "tfoot" | "caption" | "colgroup" => "table",
        "col" => "colgroup",
        _ => "body",
    };
    scrape_core::Soup::parse_fragment_with_context(&html, parent)
}

fn empty_urls(value: &Value) -> bool {
    let rows = match value {
        Value::Array(rows) => rows.as_slice(),
        scalar => std::slice::from_ref(scalar),
    };
    rows.iter().all(value::blank)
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

    async fn parse(
        fields: &graph::rules::Fields,
        response: &net::Response,
        urls: &[&str],
    ) -> Result<IndexMap<String, Value>, crate::Error> {
        let urls = urls.iter().copied().collect();
        super::parse(fields, response, &urls).await
    }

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
            #[cfg(feature = "ai")]
            ai: None,
        }
    }

    #[cfg(feature = "ai")]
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
            "codes": {"selectors": [{"kind":"css", "expr":"a::attr(data-code)"}]}
        }))
        .unwrap();
        let page = response(r#"<a>One</a><a data-code="B">Two</a>"#);
        let selected = parse(&fields, &page, &[]).await.unwrap();
        assert_eq!(selected["codes"], serde_json::json!(["", "B"]));
    }

    #[tokio::test]
    async fn empty_css_rows_preserve_fallbacks_and_defaults() {
        let fields: graph::rules::Fields = serde_json::from_value(serde_json::json!({
            "codes": {"selectors": [{"kind":"css", "expr":"a::attr(data-code)"}]},
            "category": {
                "default":"other",
                "selectors": [{"kind":"css", "expr":"a::attr(data-category)"}]
            },
            "labels": {"selectors": [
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
    }

    #[tokio::test]
    async fn empty_list_default_preserves_matched_json_and_css_rows() {
        use serde_json::json;

        for (kind, expr, fallback, none, one, all, partial) in [
            (
                "json",
                "$[*].title",
                "$[*].code",
                "[]",
                "[{}]",
                r#"[{"code":"001"},{"code":"002","title":null},{"code":"003"}]"#,
                r#"[{"title":"A"},{},{"title":"C"}]"#,
            ),
            (
                "css",
                "a::attr(title)",
                "a::text",
                "<p>none</p>",
                "<a></a>",
                "<a>001</a><a>002</a><a>003</a>",
                r#"<a title="A"></a><a></a><a title="C"></a>"#,
            ),
        ] {
            let mut fields: graph::rules::Fields = serde_json::from_value(json!({
                "titles": {"default": [], "selectors": [{"kind":kind, "expr":expr}]}
            }))
            .unwrap();
            for (body, expected) in [
                (none, json!([])),
                (one, json!([""])),
                (all, json!(["", "", ""])),
                (partial, json!(["A", "", "C"])),
            ] {
                let selected = parse(&fields, &response(body), &[]).await.unwrap();
                assert_eq!(selected["titles"], expected, "{kind}: {body}");
            }

            fields["titles"].selectors.push(
                serde_json::from_value(json!({
                    "kind":kind, "expr":fallback
                }))
                .unwrap(),
            );
            let selected = parse(&fields, &response(all), &[]).await.unwrap();
            assert_eq!(selected["titles"], json!(["001", "002", "003"]));
        }
    }

    #[tokio::test]
    async fn url_fallback_only_replaces_an_entirely_blank_selection() {
        let fields = serde_json::from_value(serde_json::json!({
            "links": {"selectors": [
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
        let selected = parse(&fields, &missing, &["links"]).await.unwrap();
        assert!(selected["links"].is_null());
    }

    #[tokio::test]
    async fn url_fallback_respects_json_types_and_non_url_fields() {
        let fields = serde_json::from_value(serde_json::json!({
            "links": {"default": ["fallback"], "selectors": [{"kind":"json", "expr":"$.links"}]}
        }))
        .unwrap();
        let blank = response(r#"{"links":[null," "]}"#);
        let selected = parse(&fields, &blank, &["links"]).await.unwrap();
        assert_eq!(selected["links"], serde_json::json!(["fallback"]));
        let ordinary = parse(&fields, &blank, &[]).await.unwrap();
        assert_eq!(ordinary["links"], serde_json::json!([null, " "]));
        let invalid = response(r#"{"links":[null,0]}"#);
        let selected = parse(&fields, &invalid, &["links"]).await.unwrap();
        assert_eq!(selected["links"], serde_json::json!([null, 0]));
        assert!(super::super::build::url(&selected["links"][1]).is_err());
    }

    #[tokio::test]
    async fn rules_css_uses_public_healing_and_preserves_output_semantics() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![graph::rules::Selector::css("h2.title::text", healing(0.7))],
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
                    default: Some(Value::Array(Vec::new())),
                    selectors: vec![graph::rules::Selector::regex(r"([0-9]{6})")],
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
                        default: None,
                        selectors: vec![graph::rules::Selector::css(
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
                        default: None,
                        selectors: vec![graph::rules::Selector::css("a.entry", healing(0.7))],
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
    async fn below_min_healing_continues_to_next_selector() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![
                        graph::rules::Selector::css("article#target.title::text", healing(1.0)),
                        graph::rules::Selector::regex("<h2>(.*?)</h2>"),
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
    async fn single_match_shape_is_independent_of_url_usage() {
        let fields = serde_json::from_value(serde_json::json!({
            "links": {"selectors": [
                {"kind":"json", "expr":"$.links[*]"},
                {"kind":"json", "expr":"$.next"}
            ]},
            "label": {"selectors": [{"kind":"json", "expr":"$.labels[*]"}]}
        }))
        .unwrap();
        let page = response(r#"{"links":["/book"], "labels":["one"]}"#);
        let selected = parse(&fields, &page, &["links"]).await.unwrap();
        assert_eq!(selected["links"], "/book");
        assert_eq!(selected["label"], "one");
        let page = response(r#"{"links":[" "], "next":"/next"}"#);
        let selected = parse(&fields, &page, &["links"]).await.unwrap();
        assert_eq!(selected["links"], "/next");
    }

    #[tokio::test]
    async fn json_columns_preserve_missing_titles_and_scalar_types() {
        let fields = serde_json::from_value(serde_json::json!({
            "codes": {"selectors": [{"kind":"json","expr":"$[*].code"}]},
            "titles": {"selectors": [{"kind":"json","expr":"$[*].title"}]},
            "values": {"selectors": [{"kind":"json","expr":"$[*].info.value"}]},
            "selected": {"selectors": [{"kind":"json","expr":"$[?@.keep].title"}]},
            "single": {"selectors": [{"kind":"json","expr":"$[0].title"}]}
        }))
        .unwrap();
        let page = response(
            r#"[
            {"code":"001","title":"基金A","info":{"value":0}},
            {"code":"002","keep":true},
            {"code":"003","title":"基金C","info":{"value":false},"keep":true}
        ]"#,
        );
        let selected = parse(&fields, &page, &[]).await.unwrap();
        assert_eq!(selected["codes"], serde_json::json!(["001", "002", "003"]));
        assert_eq!(
            selected["titles"],
            serde_json::json!(["基金A", "", "基金C"])
        );
        assert_eq!(selected["values"], serde_json::json!([0, "", false]));
        assert_eq!(selected["selected"], serde_json::json!(["", "基金C"]));
        assert_eq!(selected["single"], "基金A");
    }

    #[tokio::test]
    async fn empty_json_columns_preserve_fallbacks_and_defaults() {
        let fields: graph::rules::Fields = serde_json::from_value(serde_json::json!({
            "titles": {"selectors": [{"kind":"json", "expr":"$.rows[*].title"}]},
            "category": {"default":"other", "selectors":[{"kind":"json","expr":"$.rows[*].category"}]},
            "labels": {"selectors": [
                {"kind":"json","expr":"$.rows[*].title"},
                {"kind":"json","expr":"$.rows[*].label"}
            ]},
            "urls": {"selectors": [
                {"kind":"json","expr":"$.rows[*].href"},
                {"kind":"json","expr":"$.rows[*].url"}
            ]}
        })).unwrap();
        let page = response(r#"{"rows":[{"title":null,"label":"A"},{"label":"B","url":"/b"},{}]}"#);
        let selected = parse(&fields, &page, &["urls"]).await.unwrap();
        assert_eq!(selected["titles"], serde_json::json!(["", "", ""]));
        assert_eq!(selected["category"], "other");
        assert_eq!(selected["labels"], serde_json::json!(["A", "B", ""]));
        assert_eq!(selected["urls"], serde_json::json!(["", "/b", ""]));
    }

    #[tokio::test]
    async fn json_from_queries_css_text_as_a_string_not_a_document() {
        let spec: graph::rules::FieldsConfig = serde_json::from_value(serde_json::json!({
            "fields": {
                "raw": {"selectors": [{"kind": "css", "expr": "script::text"}]},
                "text": {"selectors": [{"kind": "json", "from": "$fields.raw", "expr": "$"}]},
                "nested": {
                    "default": "not an object",
                    "selectors": [{"kind": "json", "from": "$fields.raw", "expr": "$.name"}]
                }
            }
        }))
        .unwrap();
        for text in [
            "001234",
            "123.45",
            "false",
            "null",
            "基金A",
            r#"{"name":"基金B"}"#,
            r#"[{"name":"基金C"}]"#,
        ] {
            let page = response(&format!("<script>{text}</script>"));
            let fields = parse(&spec.fields, &page, &[]).await.unwrap();
            assert_eq!(fields["text"], text);
            assert_eq!(fields["nested"], "not an object");
        }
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
                        default: None,
                        selectors: vec![graph::rules::Selector::json("$.data.total")],
                    },
                ),
                (
                    "first".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        default: None,
                        selectors: vec![graph::rules::Selector::json("$.data.diff[0]")],
                    },
                ),
                (
                    "codes".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        default: None,
                        selectors: vec![graph::rules::Selector::json("$.data.diff[*].f12")],
                    },
                ),
                (
                    "mixed".to_string(),
                    graph::rules::Field {
                        kind: crate::item::config::Kind::Text,
                        download: false,
                        default: None,
                        selectors: vec![graph::rules::Selector::json("$.mixed[*]")],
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
    async fn empty_json_selection_continues_to_next_selector() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "code".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![
                        graph::rules::Selector::json("$.empty"),
                        graph::rules::Selector::json("$.data.diff[0].f12"),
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
                    default: None,
                    selectors: vec![graph::rules::Selector::json("$.data.diff[0].f12")],
                },
            )]),
        };
        let invalid_path = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "code".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![graph::rules::Selector::json("$.data[")],
                },
            )]),
        };

        assert!(matches!(
            parse(&valid_path.fields, &response("not-json"), &[])
                .await
                .unwrap_err(),
            crate::Error::Graph(crate::error::graph::Error::Selector { source, .. })
                if matches!(*source, crate::Error::Net(net::Error::Json(_)))
        ));
        assert!(matches!(
            parse(&invalid_path.fields, &eastmoney(), &[])
                .await
                .unwrap_err(),
            crate::Error::Graph(crate::error::graph::Error::Selector { source, .. })
                if matches!(*source, crate::Error::Selector(selector::Error::Json(_)))
        ));
    }

    #[cfg(feature = "ai")]
    #[tokio::test]
    async fn rules_ai_uses_response_selector_and_preserves_json() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "article".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![graph::rules::Selector::ai("提取文章并返回 JSON")],
                },
            )]),
        };
        let response = response_with_ai(
            "<article>Rust</article>",
            r#"{"title":"Rust","author":"Ferris"}"#,
        );
        let mut preview = Preview::default();
        let fields = parse_with(&spec.fields, &response, &HashSet::new(), Some(&mut preview))
            .await
            .unwrap();
        let hit = &preview.matches["article"][0];
        assert_eq!((hit.selector, hit.kind, hit.count), ("ai", "exact", 1));
        assert_eq!((hit.score, hit.min), (None, None));
        assert_eq!(fields["article"]["title"], Value::from("Rust"));
        assert_eq!(fields["article"]["author"], Value::from("Ferris"));
    }

    #[cfg(feature = "ai")]
    #[tokio::test]
    async fn empty_ai_json_continues_to_non_css_selector() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![
                        graph::rules::Selector::ai("提取标题并返回 JSON"),
                        graph::rules::Selector::regex("<h1>(.*?)</h1>"),
                    ],
                },
            )]),
        };
        let response = response_with_ai("<h1>Fallback</h1>", "{}");
        let mut preview = Preview::default();
        let fields = parse_with(&spec.fields, &response, &HashSet::new(), Some(&mut preview))
            .await
            .unwrap();
        let attempts = &preview.matches["title"];
        assert_eq!(
            (attempts[0].selector, attempts[0].kind, attempts[0].count),
            ("ai", "miss", 0)
        );
        assert_eq!(
            (attempts[1].selector, attempts[1].kind, attempts[1].count),
            ("regex", "exact", 1)
        );
        assert_eq!(fields["title"], Value::from("Fallback"));
    }

    #[cfg(feature = "ai")]
    #[tokio::test]
    async fn ai_selector_without_provider_returns_an_explicit_error() {
        let spec = graph::rules::FieldsConfig {
            fields: IndexMap::from([(
                "title".to_string(),
                graph::rules::Field {
                    kind: crate::item::config::Kind::Text,
                    download: false,
                    default: None,
                    selectors: vec![graph::rules::Selector::ai("提取标题并返回 JSON")],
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
