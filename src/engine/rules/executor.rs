use std::sync::Arc;

use crate::{config, harbor, net};

mod bind;
mod build;
mod condition;
mod field;
mod preview;
mod value;

pub(super) use preview::inspect;

/// 解释执行当前 Rules node，并把产物送回统一 Spider/Tx 链路。
pub(crate) async fn execute<P>(
    spider: &P,
    schemas: Arc<crate::item::schema::Store>,
    config: &config::Config,
    request: &net::Request,
    response: &net::Response,
) -> Result<Vec<serde_json::Value>, crate::Error>
where
    P: harbor::Spider,
{
    let node_key = request.node_key();
    let node =
        config.graph.nodes.get(node_key).ok_or_else(|| {
            crate::Error::message(format!("rules node does not exist: {node_key}"))
        })?;

    let edges = config
        .graph
        .edges
        .iter()
        .filter(|edge| edge.from == node_key);
    let (url_fields, url_templates) =
        field::url_sources(node, edges.clone().filter_map(|edge| edge.request.as_ref()));
    let fields = field::parse(&node.fields, response, &url_fields).await?;
    let bind = bind::evaluate(node, request, response, &fields, &url_templates)?;
    let context = value::Context {
        request,
        response,
        fields: &fields,
        binds: &bind,
        preview: None,
        item: None,
    };

    let keys = scroll_keys(request, &fields, &bind)?;
    let mut requests = Vec::new();
    let mut filtered = Vec::new();
    let mut invalid = 0;
    let mut handler = None;
    for edge in edges {
        if !condition::matches(edge.when.as_ref(), &context)? {
            continue;
        }
        match edge.kind {
            crate::graph::edge::Kind::Request => {
                let (batch, count) = build::requests(config, edge, &context)?;
                requests.extend(batch);
                if count > 0
                    && let Some(spec) = &edge.request
                {
                    filtered.push((spec.node.as_str(), count));
                }
            }
            crate::graph::edge::Kind::Item => {
                let item = config.item.as_ref().ok_or_else(|| {
                    crate::Error::message("item edge requires top-level item config")
                })?;
                if handler.is_some() {
                    return Err(crate::Error::message(format!(
                        "rules node {node_key} has more than one item edge"
                    )));
                }
                let (items, count) =
                    build::items::<P::Item>(node, item, edge, &context, &schemas).await?;
                invalid = count;
                handler = Some((edge.function.as_deref().unwrap_or("item"), items));
            }
        }
    }

    if !requests.is_empty() {
        spider.tx().request(requests).await?;
    }
    if let Some((name, items)) = handler
        && !items.is_empty()
    {
        let function = spider.item_fn(name).ok_or_else(|| {
            crate::Error::message(format!(
                "Rules item function is not registered by current Spider: {name}"
            ))
        })?;
        function.call_many(spider, items).await?;
    }
    // Rows skipped before middleware count only after the whole parse succeeds.
    if (invalid != 0 || !filtered.is_empty())
        && let Some(context) = spider.tx().context()
        && let Some(stats) = context.stats()
    {
        for (target, count) in filtered {
            stats.total(target, count);
            stats.filter(target, count);
        }
        if invalid != 0 {
            stats.total("items", invalid);
            stats.validate("items", invalid);
        }
    }
    Ok(keys)
}

pub(super) fn scroll_keys(
    request: &net::Request,
    fields: &indexmap::IndexMap<String, serde_json::Value>,
    binds: &indexmap::IndexMap<String, serde_json::Value>,
) -> Result<Vec<serde_json::Value>, crate::Error> {
    use serde_json::Value;
    let Some(key) = request.scroll.as_ref().and_then(|s| s.key.as_deref()) else {
        return Ok(Vec::new());
    };
    let value = key
        .strip_prefix("$fields.")
        .and_then(|name| fields.get(name))
        .or_else(|| key.strip_prefix("$binds.").and_then(|name| binds.get(name)))
        .ok_or_else(|| crate::Error::message(format!("undefined scroll.key: {key}")))?;
    let rows = match value {
        Value::Array(rows) => rows.as_slice(),
        one => std::slice::from_ref(one),
    };
    let mut keys = Vec::with_capacity(rows.len());
    for row in rows {
        match row {
            Value::Null => continue,
            Value::String(s) if s.trim().is_empty() => continue,
            Value::Object(_) | Value::Array(_) => {
                return Err(crate::Error::message(format!(
                    "scroll.key {key} must yield scalar keys, not rows"
                )));
            }
            _ => keys.push(row.clone()),
        }
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use indexmap::IndexMap;
    use serde_json::Value;

    use super::value::Context;
    use super::*;
    use crate::graph::rules::ValueRef;

    fn response(body: &str) -> net::Response {
        let request = net::Request::new("https://example.com/books").unwrap();
        let mut response = net::Response::new(request, net::StatusCode(200), body.to_string());
        response.reason = Some("OK".to_string());
        response
    }

    #[test]
    fn url_edges_reject_wrong_types_even_between_valid_links() {
        use serde_json::json;

        for invalid in [
            json!(2),
            json!(false),
            json!({"url": "/two"}),
            json!([["/two"]]),
        ] {
            assert!(build::extract_urls(&invalid).is_err());
            let input = json!(["/one", invalid, "/three"]);
            let error = build::extract_urls(&input).unwrap_err();
            assert!(error.to_string().contains("row 2 must be a string or null"));
        }
    }

    #[test]
    fn url_edges_skip_non_web_schemes_without_filtering_relative_paths() {
        use serde_json::json;

        for links in [
            json!(" mailto:editor@example.com "),
            json!([
                "JaVaScRiPt:void(0)",
                "tel:123",
                "data:text/plain,x",
                "ftp://example.com/a",
                "app:open"
            ]),
        ] {
            assert!(build::extract_urls(&links).unwrap().is_empty());
        }
        let links = json!([
            "http://example.com/a",
            "mailto:editor@example.com",
            "https://example.com/b",
            "//example.com/c",
            "../d",
            "/e?next=mailto:editor@example.com",
            "?at=12:34"
        ]);
        assert_eq!(
            build::extract_urls(&links).unwrap(),
            [
                (0, "http://example.com/a"),
                (2, "https://example.com/b"),
                (3, "//example.com/c"),
                (4, "../d"),
                (5, "/e?next=mailto:editor@example.com"),
                (6, "?at=12:34")
            ]
        );
    }

    #[test]
    fn url_edges_skip_blank_scalars_and_empty_rows() {
        use serde_json::json;

        for empty in [
            Value::Null,
            json!(""),
            json!("  \t"),
            json!([]),
            json!([null, "", " "]),
        ] {
            assert!(build::extract_urls(&empty).unwrap().is_empty());
        }
        let input = json!([null, "/two", " ", "", "/five"]);
        assert_eq!(
            build::extract_urls(&input).unwrap(),
            [(1, "/two"), (4, "/five")]
        );
    }

    #[tokio::test]
    async fn list_urls_keep_their_index_on_the_last_page_but_next_links_are_scalar() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: funds
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        links: {extractors: [{kind: json, expr: "$.rows[*].url"}]}
        codes: {extractors: [{kind: json, expr: "$.rows[*].code"}]}
        next: {extractors: [{kind: json, expr: "$.next_url"}]}
      binds:
        urls:
          kind: pipeline
          from: $fields.links
          transforms: [{kind: url_join, base_url: $response.url}]
        pages:
          kind: template
          template: "https://example.com/{code}"
          vars: {code: {from: $fields.codes}}
    detail: {}
  edges:
    - from: list
      kind: request
      request:
        node: detail
        url: {from: $binds.urls}
        vals: {code: {from: $fields.codes}}
        headers: {X-Row: "{idx}:{vals.code}"}
    - from: list
      kind: request
      request: {node: detail, url: {from: $binds.pages}}
    - from: list
      kind: request
      request: {node: list, url: {from: $fields.next}}
"#,
        )
        .unwrap();
        let node = &config.graph.nodes["list"];
        let (sources, templates) = field::url_sources(
            node,
            config.graph.edges.iter().filter_map(|e| e.request.as_ref()),
        );
        for count in [0, 1, 3] {
            let rows: Vec<_> = (1..=count)
                .map(|n| serde_json::json!({"code": format!("{n:03}"), "url": format!("/{n:03}")}))
                .collect();
            let page =
                response(&serde_json::json!({"rows": rows, "next_url": "/next"}).to_string());
            let fields = field::parse(&node.fields, &page, &sources).await.unwrap();
            let binds = bind::evaluate(node, &page.request, &page, &fields, &templates).unwrap();
            let context = Context {
                request: &page.request,
                response: &page,
                fields: &fields,
                binds: &binds,
                preview: None,
                item: None,
            };
            for (edge_index, edge) in config.graph.edges[..2].iter().enumerate() {
                let (requests, _) = build::requests(&config, edge, &context).unwrap();
                assert_eq!(requests.len(), count);
                for (i, request) in requests.iter().enumerate() {
                    let idx = i + 1;
                    assert_eq!(request.vals["idx"], idx);
                    assert_eq!(request.url, format!("https://example.com/{idx:03}"));
                    if edge_index == 0 {
                        assert_eq!(request.vals["code"], format!("{idx:03}"));
                        assert_eq!(
                            request.headers.get("X-Row").unwrap().to_str().unwrap(),
                            format!("{idx}:{idx:03}")
                        );
                    }
                }
            }
            let (next, _) = build::requests(&config, &config.graph.edges[2], &context).unwrap();
            assert_eq!(next.len(), 1);
            assert!(!next[0].vals.contains_key("idx"));
        }
    }

    #[tokio::test]
    async fn url_templates_skip_only_incomplete_rows_without_shifting_vals() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: funds
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        codes: {extractors: [{kind: json, expr: "$.rows[*].code"}]}
        titles: {extractors: [{kind: json, expr: "$.rows[*].title"}]}
      binds:
        detail:
          kind: template
          template: "/detail/{code}.html"
          vars: {code: {from: $fields.codes}}
        urls:
          kind: pipeline
          from: $binds.detail
          transforms: [{kind: url_join}]
        label:
          kind: template
          template: "{title} ({code})"
          vars: {code: {from: $fields.codes}, title: {from: $fields.titles}}
    detail: {}
  edges:
    - from: list
      kind: request
      request:
        node: detail
        url: {from: $binds.urls}
        vals: {title: {from: $fields.titles}}
        headers: {X-Row: "{idx}"}
"#,
        )
        .unwrap();
        let node = &config.graph.nodes["list"];
        let edge = &config.graph.edges[0];
        let (sources, templates) = field::url_sources(node, edge.request.iter());
        let page = response(
            r#"{"rows":[
            {"code":"001","title":"A"},
            {"code":"","title":"B"},
            {"code":"003","title":"C"}
        ]}"#,
        );
        let fields = field::parse(&node.fields, &page, &sources).await.unwrap();
        let binds = bind::evaluate(node, &page.request, &page, &fields, &templates).unwrap();
        assert_eq!(binds["label"][1], "B ()");
        let context = Context {
            request: &page.request,
            response: &page,
            fields: &fields,
            binds: &binds,
            preview: None,
            item: None,
        };
        let (requests, _) = build::requests(&config, edge, &context).unwrap();
        assert_eq!(requests.len(), 2);
        for (request, (idx, title)) in requests.iter().zip([(1, "A"), (3, "C")]) {
            assert_eq!(
                request.url,
                format!("https://example.com/detail/{idx:03}.html")
            );
            assert_eq!(request.vals["idx"], idx);
            assert_eq!(request.vals["title"], title);
            assert_eq!(
                request.headers.get("X-Row").unwrap().to_str().unwrap(),
                idx.to_string()
            );
        }
    }

    #[tokio::test]
    async fn reserved_short_template_names_are_not_shadowed_by_fields_or_binds() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: values
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        links: {extractors: [{kind: json, expr: "$.rows[*].url"}]}
        idx: {extractors: [{kind: json, expr: "$.rows[*].field_idx"}]}
        topic: {extractors: [{kind: json, expr: "$.rows[*].field_topic"}]}
      binds:
        urls: {kind: pipeline, from: $fields.links}
        idx: {kind: pipeline, from: $fields.idx}
        topic: {kind: pipeline, from: $fields.topic}
    detail: {}
  edges:
    - from: list
      kind: request
      request:
        node: detail
        url: {from: $binds.urls}
        headers:
          X-Values: "{idx}|{topic}|{fields.idx}|{binds.idx}|{fields.topic}|{binds.topic}"
"#,
        )
        .unwrap();
        let node = &config.graph.nodes["list"];
        let edge = &config.graph.edges[0];
        let (sources, templates) = field::url_sources(node, edge.request.iter());
        let mut page = response(
            r#"{"rows":[
                {"url":"/one","field_idx":"field-one","field_topic":"field-topic"}
            ]}"#,
        );
        page.vals
            .insert("topic".to_string(), Value::from("request-topic"));
        let fields = field::parse(&node.fields, &page, &sources).await.unwrap();
        let binds = bind::evaluate(node, &page.request, &page, &fields, &templates).unwrap();
        let context = Context {
            request: &page.request,
            response: &page,
            fields: &fields,
            binds: &binds,
            preview: None,
            item: None,
        };
        let (requests, _) = build::requests(&config, edge, &context).unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers.get("X-Values").unwrap(),
            "1|request-topic|field-one|field-one|field-topic|field-topic"
        );
    }

    #[tokio::test]
    async fn indexed_html_links_keep_a_single_row_without_numbering_next_links() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: books
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        links:
          extractors:
            - {kind: css, expr: "a.detail::attr(href)"}
            - {kind: regex, expr: "link=(/[a-z]+)"}
        host: {extractors: [{kind: css, expr: "span::text"}]}
        next: {extractors: [{kind: css, expr: "a.next::attr(href)"}]}
      binds:
        pages:
          kind: template
          template: "https://{host}{link}"
          vars:
            host: {from: $fields.host}
            link: {from: $fields.links}
    detail: {}
  edges:
    - from: list
      kind: request
      request:
        node: detail
        url: {from: $binds.pages}
        headers: {X-Row: "{vals.idx}"}
    - from: list
      kind: request
      request: {node: list, url: {from: $fields.next}}
"#,
        )
        .unwrap();
        let node = &config.graph.nodes["list"];
        let (sources, templates) = field::url_sources(
            node,
            config.graph.edges.iter().filter_map(|e| e.request.as_ref()),
        );
        for (html, count) in [
            ("<a class='detail' href='/book'>Book</a>", 1),
            ("link=/book", 1),
            ("link=/book link=/other", 2),
        ] {
            let page = response(&format!(
                "<span>example.com</span>{html}<a class='next' href='/next'>Next</a>"
            ));
            let fields = field::parse(&node.fields, &page, &sources).await.unwrap();
            let binds = bind::evaluate(node, &page.request, &page, &fields, &templates).unwrap();
            let context = Context {
                request: &page.request,
                response: &page,
                fields: &fields,
                binds: &binds,
                preview: None,
                item: None,
            };
            let (detail, _) = build::requests(&config, &config.graph.edges[0], &context).unwrap();
            assert_eq!(detail.len(), count);
            assert_eq!(detail[0].url, "https://example.com/book");
            assert_eq!(detail[0].vals["idx"], 1);
            assert_eq!(detail[0].headers.get("X-Row").unwrap(), "1");
            let (next, _) = build::requests(&config, &config.graph.edges[1], &context).unwrap();
            assert_eq!(next.len(), 1);
            assert!(!next[0].vals.contains_key("idx"));
        }
    }

    #[tokio::test]
    async fn sparse_json_details_keep_their_own_values_and_original_positions() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: articles
  start: [{node: list, url: https://example.com/}]
graph:
  nodes:
    list:
      fields:
        links:
          extractors: [{kind: json, expr: "$.rows[1:4].url"}]
        titles:
          extractors: [{kind: json, expr: "$.rows[1:4].info.title"}]
        nicknames:
          default: []
          extractors: [{kind: json, expr: "$.rows[1:4].nickname"}]
        section:
          extractors: [{kind: json, expr: "$.section"}]
    detail: {}
  edges:
    - from: list
      kind: request
      request:
        node: detail
        url: {from: $fields.links}
        vals:
          title: {from: $fields.titles}
          nickname: {from: $fields.nicknames}
          section: {from: $fields.section}
"#,
        )
        .unwrap();
        let page = response(
            r#"{"section":"news","rows":[
            {"url":"/ignored"},
            {"url":"/one","info":{"title":"First"}},
            {},
            {"url":"/three"}
        ]}"#,
        );
        let node = &config.graph.nodes["list"];
        let (sources, _) = field::url_sources(
            node,
            config.graph.edges.iter().filter_map(|e| e.request.as_ref()),
        );
        let fields = field::parse(&node.fields, &page, &sources).await.unwrap();
        let context = Context {
            request: &page.request,
            response: &page,
            fields: &fields,
            binds: &IndexMap::new(),
            preview: None,
            item: None,
        };
        let (requests, _) = build::requests(&config, &config.graph.edges[0], &context).unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].vals["title"], "First");
        assert_eq!(requests[1].url, "https://example.com/three");
        assert_eq!(requests[1].vals["title"], "");
        assert_eq!(requests[1].vals["idx"], 3);
        assert!(requests.iter().all(|r| r.vals["section"] == "news"));
        assert!(requests.iter().all(|r| r.vals["nickname"] == ""));
    }

    #[tokio::test]
    async fn sparse_url_rows_keep_original_vals_and_template_positions() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: funds
  start: [{node: list, url: https://example.com/list}]
graph:
  nodes:
    list:
      fields:
        urls:
          extractors: [{kind: json, expr: "$.data[*].url"}]
        codes:
          extractors: [{kind: json, expr: "$.data[*].code"}]
    detail: {}
  edges:
    - from: list
      kind: request
      when: {from: $fields.urls, op: present}
      request:
        node: detail
        url: {from: $fields.urls}
        allow_url_pattern:
          - '^https://example\.com/\d+\.html$'
          - '^https://example\.com/\d+\.html\?tab=nav#history$'
        vals:
          code: {from: $fields.codes}
          source: {from: $response.url}
        headers:
          X-Row: "{idx}:{vals.code}"
"#,
        )
        .unwrap();
        let node = &config.graph.nodes["list"];
        let edge = &config.graph.edges[0];
        let response = response(
            r#"{"data":[
            {"code":"000001","url":"/000001.html"},
            {"code":"000002","url":"/000002.html"},
            {"code":"000003","url":""},
            {"code":"000004","url":"mailto:editor@example.com"},
            {"code":"000005","url":"/preview/000005.html"},
            {"code":"000006","url":"../000006.html?tab=nav#history"},
            {"code":"000007","url":"//example.com/000007.html?tab=nav#other"}
        ]}"#,
        );
        let (sources, _) = field::url_sources(node, edge.request.iter());
        let fields = field::parse(&node.fields, &response, &sources)
            .await
            .unwrap();
        let context = Context {
            request: &response.request,
            response: &response,
            fields: &fields,
            binds: &IndexMap::new(),
            preview: None,
            item: None,
        };
        assert!(condition::matches(edge.when.as_ref(), &context).unwrap());
        assert_eq!(fields["urls"][3], "mailto:editor@example.com");
        let (requests, filtered) = build::requests(&config, edge, &context).unwrap();
        assert_eq!(filtered, 2);
        assert_eq!(requests.len(), 3);
        for (request, idx) in requests.iter().zip([1, 2, 6]) {
            let code = format!("{idx:06}");
            let suffix = if idx == 6 { "?tab=nav#history" } else { "" };
            assert_eq!(
                request.url,
                format!("https://example.com/{code}.html{suffix}")
            );
            assert_eq!(request.vals["idx"], idx);
            assert_eq!(request.vals["code"], code);
            assert_eq!(request.vals["source"], response.url);
            assert_eq!(
                request.headers.get("X-Row").unwrap().to_str().unwrap(),
                format!("{idx}:{code}")
            );
        }
    }

    #[test]
    fn request_array_aligns_vals_and_broadcasts_scalars() {
        let config = Arc::new(
            config::Config::from_yaml(
                r#"
spider:
  name: books
  start: [{node: index, url: https://example.com/books}]
graph:
  nodes:
    index:
      fields:
          links: {}
          titles: {}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $fields.links}
        vals:
          title: {from: $fields.titles}
          source: {from: $response.url}
"#,
            )
            .unwrap(),
        );
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::from([
            (
                "links".to_string(),
                serde_json::json!(["https://example.com/one", "https://example.com/two"]),
            ),
            ("titles".to_string(), serde_json::json!(["One", "Two"])),
        ]);
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let (requests, _) = build::requests(&config, &config.graph.edges[0], &context).unwrap();

        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].vals["idx"], Value::from(1));
        assert_eq!(requests[0].vals["title"], Value::from("One"));
        assert_eq!(
            requests[0].vals["source"],
            Value::from(response.url.clone())
        );
        assert_eq!(requests[1].vals["idx"], Value::from(2));
        assert_eq!(requests[1].vals["title"], Value::from("Two"));
        assert_eq!(requests[1].vals["source"], Value::from(response.url));
    }

    #[test]
    fn rules_descendants_receive_independent_cookie_snapshots() {
        let config = Arc::new(
            config::Config::from_yaml(
                r#"
spider:
  name: books
  start: [{node: index, url: https://example.com/books}]
graph:
  nodes:
    index:
      fields:
          links: {}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $fields.links}
"#,
            )
            .unwrap(),
        );
        let request = net::Request::new("https://example.com/books").unwrap();
        let mut response = response("");
        let response_url = url::Url::parse(&response.url).unwrap();
        response
            .cookies
            .insert(&response_url, "sid", "shared")
            .unwrap();
        let fields = IndexMap::from([(
            "links".to_string(),
            serde_json::json!(["https://example.com/one", "https://example.com/two"]),
        )]);
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let (mut requests, _) = build::requests(&config, &config.graph.edges[0], &context).unwrap();
        let first_url = url::Url::parse(&requests[0].url).unwrap();
        let second_url = url::Url::parse(&requests[1].url).unwrap();
        assert_eq!(requests[0].cookies.get(&first_url, "sid"), Some("shared"));
        assert_eq!(requests[1].cookies.get(&second_url, "sid"), Some("shared"));

        requests[0]
            .cookies
            .insert(&first_url, "sid", "changed")
            .unwrap();
        assert_eq!(requests[0].cookies.get(&first_url, "sid"), Some("changed"));
        assert_eq!(requests[1].cookies.get(&second_url, "sid"), Some("shared"));
    }

    #[test]
    fn request_array_renders_target_templates_after_alignment() {
        let config = Arc::new(
            config::Config::from_yaml(
                r#"
spider:
  name: books
  start: [{node: index, url: https://example.com/books}]
graph:
  nodes:
    index:
      fields:
          links: {}
          title: {}
      binds:
        title: {kind: pipeline, from: $fields.title}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $fields.links}
        headers:
          X-Row: "{idx}:{vals.title}"
        cookies: {title: "{vals.title}"}
        method: POST
        body:
          kind: json
          data:
            position: "{idx}"
            title: "{vals.title}"
            all: "{fields.title}"
            bound: "{binds.title}"
        vals:
          title: {from: $fields.title}
"#,
            )
            .unwrap(),
        );
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::from([
            (
                "links".to_string(),
                serde_json::json!(["https://example.com/one", "https://example.com/two"]),
            ),
            ("title".to_string(), serde_json::json!(["One", "Two"])),
        ]);
        let bind = IndexMap::from([("title".to_string(), serde_json::json!(["A", "B"]))]);
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let (requests, _) = build::requests(&config, &config.graph.edges[0], &context).unwrap();

        assert_eq!(requests[0].headers.get("X-Row").unwrap(), "1:One");
        assert_eq!(requests[1].headers.get("X-Row").unwrap(), "2:Two");
        assert_eq!(requests.len(), 2);
        for (index, request) in requests.iter().enumerate() {
            let title = ["One", "Two"][index];
            let url = url::Url::parse(&request.url).unwrap();
            assert_eq!(request.cookies.get(&url, "title"), Some(title));
            let net::Body::Json(body) = &request.body else {
                panic!("expected a JSON body");
            };
            assert_eq!(body["position"], index + 1);
            assert_eq!(body["title"], title);
            assert_eq!(body["all"], serde_json::json!(["One", "Two"]));
            assert_eq!(body["bound"], serde_json::json!(["A", "B"]));
        }
    }

    #[test]
    fn request_array_rejects_misaligned_vals() {
        let config = Arc::new(
            config::Config::from_yaml(
                r#"
spider:
  name: books
  start: [{node: index, url: https://example.com/books}]
graph:
  nodes:
    index:
      fields:
          links: {}
          titles: {}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $fields.links}
        vals:
          title: {from: $fields.titles}
"#,
            )
            .unwrap(),
        );
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::from([
            (
                "links".to_string(),
                serde_json::json!(["https://example.com/one", null]),
            ),
            ("titles".to_string(), serde_json::json!(["One"])),
        ]);
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let error = build::requests(&config, &config.graph.edges[0], &context).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("title has 1 values but url has 2")
        );
    }

    #[test]
    fn scalar_request_does_not_add_idx() {
        let config = Arc::new(
            config::Config::from_yaml(
                r#"
spider:
  name: books
  start: [{node: index, url: https://example.com/books}]
graph:
  nodes:
    index:
      fields:
          link: {}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: {from: $fields.link}
"#,
            )
            .unwrap(),
        );
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::from([("link".to_string(), Value::from("https://example.com/one"))]);
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let (requests, _) = build::requests(&config, &config.graph.edges[0], &context).unwrap();

        assert_eq!(requests.len(), 1);
        assert!(!requests[0].vals.contains_key("idx"));
    }

    #[test]
    fn each_rejects_invalid_or_multi_value_item_paths_at_load_time() {
        let yaml = r#"
spider: {name: versions, start: [{node: index, url: https://example.com/}]}
graph:
  nodes: {index: {fields: {rows: {default: []}}}}
  edges:
    - from: index
      kind: item
      each: $fields.rows
      vals: {login: {from: "$item.login"}}
item: {schema: {fields: {login: {type: string}}}}
"#;
        crate::config::Config::from_yaml(yaml).unwrap();
        for invalid in [
            "$item",
            "$item.",
            "$item.user[",
            "$item.*",
            "$item..login",
            "$item.users[*].login",
            "$item[0:1]",
            "$item[0,1]",
            "$item['login','name']",
            "$item.users[?@.active].login",
        ] {
            let error = crate::config::Config::from_yaml(&yaml.replace("$item.login", invalid))
                .unwrap_err();
            assert!(error.to_string().contains(invalid), "{error}");
        }
        let without_each = yaml.replace("      each: $fields.rows", "");
        assert!(crate::config::Config::from_yaml(&without_each).is_err());
        assert!(
            crate::config::Config::from_yaml(&without_each.replace("$item.login", "$item['a.b']"))
                .is_err()
        );
    }

    #[tokio::test]
    async fn pending_items_keep_their_validator_after_schema_eviction() {
        use crate::item::Item;
        use crate::middleware::{Middleware, Next, Spec, validate::Validate};

        let config = crate::config::Config::from_yaml(
            r#"
spider: {name: books, start: [{node: index, url: https://example.com/}]}
graph:
  nodes: {index: {fields: {rows: {default: []}}}}
  edges:
    - from: index
      kind: item
      each: $fields.rows
      vals: {title: {from: $item.title}}
item: {schema: {fields: {title: {type: string, rules: [required]}}}}
"#,
        )
        .unwrap();
        let fields = IndexMap::from([(
            "rows".into(),
            serde_json::json!([
                {"title":"Harbor"}, {"title":""}
            ]),
        )]);
        let context = Context {
            request: &net::Request::new("https://example.com/").unwrap(),
            response: &response(""),
            fields: &fields,
            binds: &IndexMap::new(),
            preview: None,
            item: None,
        };
        let store = Arc::new(crate::item::schema::Store::new());
        let (mut items, invalid) = build::items::<crate::item::Map>(
            &config.graph.nodes["index"],
            config.item.as_ref().unwrap(),
            &config.graph.edges[0],
            &context,
            &store,
        )
        .await
        .unwrap();
        assert_eq!((items.len(), invalid), (2, 0));
        let key = items[0].schema().unwrap();
        let pending = Arc::downgrade(items[0].state().prepared.as_ref().unwrap());
        for n in 0..256 {
            store
                .register(&serde_json::json!({"fields": {
                    format!("field_{n}"): {"type":"string"}
                }}))
                .unwrap();
        }
        assert!(store.validate(key, &serde_json::json!({})).await.is_err());
        let validate = Validate::new(store);
        let spec = Spec::new("validate");
        let invalid = validate
            .before_item(Box::new(items.pop().unwrap()), &spec)
            .await
            .unwrap();
        assert!(matches!(invalid, Next::Skip));
        let valid = validate
            .before_item(Box::new(items.pop().unwrap()), &spec)
            .await
            .unwrap();
        assert!(matches!(valid, Next::Continue(_)));
        drop(valid);
        assert!(pending.upgrade().is_none());
    }

    #[tokio::test]
    async fn each_reads_nested_paths_from_its_own_row_after_snapshot_restore() {
        let config = crate::config::Config::from_yaml(
            r#"
spider: {name: versions, start: [{node: index, url: https://example.com/}]}
graph:
  nodes: {index: {fields: {rows: {default: []}, login: {default: page}}}}
  edges:
    - from: index
      kind: item
      each: $fields.rows
      vals:
        login: {from: $item.published_by.login}
        author: {from: "$item.authors[0].name"}
        literal: {from: "$item['published_by.login']"}
        count: {from: $item.stats.count}
item:
  schema:
    fields:
      login: {type: string}
      author: {type: string}
      literal: {type: string}
      count: {type: int}
"#,
        )
        .unwrap();
        let snapshot = crate::trace::Snapshot::rules("versions", config);
        let restored: crate::trace::Snapshot =
            serde_json::from_value(serde_json::to_value(snapshot).unwrap()).unwrap();
        restored.validate().unwrap();
        let config = restored.dsl.unwrap();
        let fields = IndexMap::from([
            ("login".to_string(), Value::from("page")),
            (
                "rows".to_string(),
                serde_json::json!([
                    {"published_by": {"login": "first"}, "published_by.login": "literal", "authors": [{"name":"one"}, {"name":"two"}], "stats":{"count":0}},
                    {"published_by": {"login": null}, "authors": [], "published_by.login": "second"},
                    {"published_by": {}, "authors": [{"name":""}]}
                ]),
            ),
        ]);
        let context = Context {
            request: &net::Request::new("https://example.com/").unwrap(),
            response: &response(""),
            fields: &fields,
            binds: &IndexMap::new(),
            preview: None,
            item: None,
        };
        let (items, invalid) = build::items::<crate::item::Map>(
            &config.graph.nodes["index"],
            config.item.as_ref().unwrap(),
            &config.graph.edges[0],
            &context,
            &crate::item::schema::Store::new(),
        )
        .await
        .unwrap();
        assert_eq!(invalid, 0);
        assert_eq!(
            serde_json::to_value(items).unwrap(),
            serde_json::json!([
                {"login":"first", "author":"one", "literal":"literal", "count":0},
                {"literal":"second"},
                {"author":""}
            ])
        );
    }

    #[test]
    fn explicit_item_vals_never_fall_back_to_page_values() {
        let config = serde_json::from_value::<crate::item::Config>(serde_json::json!({
            "schema": {
                "fields": {
                    "null_value": {},
                    "empty_string": {},
                    "empty_array": {},
                    "empty_object": {},
                    "from_bind": {},
                    "from_field": {}
                }
            }
        }))
        .unwrap();
        let edge = serde_json::from_value::<crate::graph::edge::Spec>(serde_json::json!({
            "from": "detail",
            "kind": "item",
            "vals": {
                "null_value": null,
                "empty_string": "",
                "empty_array": [],
                "empty_object": {}
            }
        }))
        .unwrap();
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::from([
            ("null_value".to_string(), Value::from("parsed-null")),
            ("empty_string".to_string(), Value::from("parsed-string")),
            ("empty_array".to_string(), Value::from("parsed-array")),
            ("empty_object".to_string(), Value::from("parsed-object")),
            ("from_bind".to_string(), Value::from("parsed-bind")),
            ("from_field".to_string(), Value::from("parsed-field")),
        ]);
        let bind = IndexMap::from([
            ("null_value".to_string(), Value::from("bound-null")),
            ("empty_string".to_string(), Value::from("bound-string")),
            ("empty_array".to_string(), Value::from("bound-array")),
            ("empty_object".to_string(), Value::from("bound-object")),
            ("from_bind".to_string(), Value::from("bound-value")),
        ]);
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let values = build::item(&IndexMap::new(), &config, &edge, &context).unwrap();

        assert!(!values.contains_key("null_value"));
        assert_eq!(values["empty_string"], "");
        assert_eq!(values["empty_array"], serde_json::json!([]));
        assert_eq!(values["empty_object"], serde_json::json!({}));
        assert_eq!(values["from_bind"], "bound-value");
        assert_eq!(values["from_field"], Value::from("parsed-field"));

        let restored = serde_json::from_value(serde_json::to_value(&edge).unwrap()).unwrap();
        assert_eq!(
            build::item(&IndexMap::new(), &config, &restored, &context).unwrap(),
            values
        );
    }

    #[test]
    fn zero_and_false_item_vals_override_base_values() {
        let config = serde_json::from_value::<crate::item::Config>(serde_json::json!({
            "schema": {
                "fields": {
                    "count": {},
                    "enabled": {}
                }
            }
        }))
        .unwrap();
        let edge = serde_json::from_value::<crate::graph::edge::Spec>(serde_json::json!({
            "from": "detail",
            "kind": "item",
            "vals": {
                "count": 0,
                "enabled": false
            }
        }))
        .unwrap();
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::new();
        let bind = IndexMap::from([
            ("count".to_string(), Value::from(7)),
            ("enabled".to_string(), Value::from(true)),
        ]);
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };

        let values = build::item(&IndexMap::new(), &config, &edge, &context).unwrap();

        assert_eq!(values["count"], Value::from(0));
        assert_eq!(values["enabled"], Value::from(false));
    }

    #[tokio::test]
    async fn extractor_fallback_uses_the_first_non_empty_result() {
        let parse =
            serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
                "fields": {
                    "title": {
                        "extractors": [
                            {"kind": "css", "expr": "h2::text"},
                            {"kind": "css", "expr": "h1::text"}
                        ]
                    }
                }
            }))
            .unwrap();

        let fields = field::parse(
            &parse.fields,
            &response("<h1>Rust Book</h1>"),
            &IndexMap::new(),
        )
        .await
        .unwrap();

        assert_eq!(fields["title"], Value::String("Rust Book".to_string()));
    }

    #[tokio::test]
    async fn extractor_errors_are_not_treated_as_empty_results() {
        let parse =
            serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
                "fields": {
                    "title": {
                        "extractors": [
                            {"kind": "css", "expr": "h1["},
                            {"kind": "css", "expr": "h1::text"}
                        ]
                    }
                }
            }))
            .unwrap();

        let error = field::parse(
            &parse.fields,
            &response("<h1>Rust Book</h1>"),
            &IndexMap::new(),
        )
        .await
        .unwrap_err();

        assert!(matches!(error, crate::Error::Selector(_)));
    }

    #[tokio::test]
    async fn each_handles_empty_single_and_multiple_matches_without_a_field_default() {
        let spec = serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
            "fields": {"rows": {"extractors": [{"kind": "css", "expr": "li"}]}}
        }))
        .unwrap();
        for (html, expected) in [
            ("<ul></ul>", vec![]),
            ("<li>A</li>", vec!["A"]),
            ("<li>A</li><li>B</li>", vec!["A", "B"]),
        ] {
            let fields = field::parse(&spec.fields, &response(html), &IndexMap::new())
                .await
                .unwrap();
            let rows = super::value::each(&fields["rows"]);
            let titles: Vec<_> = rows
                .iter()
                .map(|row| row["text"].as_str().unwrap())
                .collect();
            assert_eq!(titles, expected);
        }
    }

    #[tokio::test]
    async fn parse_preserves_element_nodes_and_uses_match_cardinality() {
        let parse =
            serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
                "fields": {
                    "images": {
                        "extractors": [{"kind": "css", "expr": "img"}]
                    },
                    "title": {
                        "extractors": [{"kind": "css", "expr": "h1::text"}]
                    }
                }
            }))
            .unwrap();
        let response =
            response(r#"<h1>Book</h1><img src="/a.jpg" alt="A"><img src="/b.jpg" alt="B">"#);

        let fields = field::parse(&parse.fields, &response, &IndexMap::new())
            .await
            .unwrap();

        assert_eq!(fields["title"], Value::String("Book".to_string()));
        assert_eq!(fields["images"].as_array().unwrap().len(), 2);
        assert_eq!(fields["images"][0]["attrs"]["src"], "/a.jpg");
        assert!(fields["images"][0]["html"].as_str().is_some());
        assert!(fields["images"][0]["text"].as_str().is_some());
    }

    #[test]
    fn template_renders_declared_field_and_current_response_values() {
        let request = net::Request::new("https://example.com/books")
            .unwrap()
            .with_val("edition", 1);
        let mut response = net::Response::new(request.clone(), net::StatusCode(200), "");
        response.vals.insert("edition".to_string(), Value::from(2));
        let fields = IndexMap::from([("slug".to_string(), Value::String("rust-book".to_string()))]);
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };
        let vars = serde_json::from_value::<IndexMap<String, ValueRef>>(serde_json::json!({
            "slug": {"from": "$fields.slug"},
            "edition": {"from": "$vals.edition"}
        }))
        .unwrap();

        let rendered = bind::render("{slug}-v{edition}", &vars, &context, false).unwrap();

        assert_eq!(rendered, Value::String("rust-book-v2".to_string()));
    }

    #[test]
    fn template_expands_array_values_for_batched_requests() {
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields =
            IndexMap::from([("code".to_string(), serde_json::json!(["002910", "003000"]))]);
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };
        let vars = serde_json::from_value::<IndexMap<String, ValueRef>>(serde_json::json!({
            "code": {"from": "$fields.code"}
        }))
        .unwrap();

        let rendered = bind::render(
            "https://example.com/detail/{code}.html",
            &vars,
            &context,
            true,
        )
        .unwrap();

        assert_eq!(
            rendered,
            serde_json::json!([
                "https://example.com/detail/002910.html",
                "https://example.com/detail/003000.html"
            ])
        );
    }

    #[test]
    fn url_templates_check_every_referenced_variable_but_keep_zero_and_false() {
        use serde_json::json;

        let page = response("");
        let fields = IndexMap::new();
        let binds = IndexMap::new();
        let context = Context {
            request: &page.request,
            response: &page,
            fields: &fields,
            binds: &binds,
            preview: None,
            item: None,
        };
        let render = |code: Value, market: Value| {
            let vars = serde_json::from_value(json!({
                "code": {"value": code},
                "market": {"value": market},
                "unused": {"value": ""}
            }))
            .unwrap();
            bind::render("/{market}/{code}", &vars, &context, true)
        };
        let urls = render(
            json!(["001", null, "  ", 0, false]),
            json!(["", "x", "x", "x", "x"]),
        )
        .unwrap();
        assert_eq!(
            build::extract_urls(&urls).unwrap(),
            [(3, "/x/0"), (4, "/x/false")]
        );
        for urls in [
            render(json!(""), json!("x")).unwrap(),
            render(json!(["001", "002"]), json!(" \t")).unwrap(),
            render(json!(["", null, "   "]), json!("x")).unwrap(),
        ] {
            assert!(build::extract_urls(&urls).unwrap().is_empty());
        }
        assert!(render(json!(["001"]), json!(["x", "y"])).is_err());
        assert!(render(json!([{"code": 1}]), json!("x")).is_err());
    }

    #[test]
    fn template_does_not_reinterpret_resolved_braces() {
        let request = net::Request::new("https://example.com/books").unwrap();
        let response = response("");
        let fields = IndexMap::new();
        let bind = IndexMap::new();
        let context = Context {
            request: &request,
            response: &response,
            fields: &fields,
            binds: &bind,
            preview: None,
            item: None,
        };
        let vars = serde_json::from_value::<IndexMap<String, ValueRef>>(serde_json::json!({
            "first": {"value": "{second}"},
            "second": {"value": "value"}
        }))
        .unwrap();

        let rendered = bind::render("{first}-{second}", &vars, &context, false).unwrap();

        assert_eq!(rendered, Value::String("{second}-value".to_string()));
    }
}
