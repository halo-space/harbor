use indexmap::IndexMap;
use std::sync::{Arc, OnceLock};

use self::value::Context;
use super::preview::{Edge, Error, Preview};
use crate::{config, graph, harbor, item, net};

mod bind;
mod build;
mod condition;
mod eval;
mod field;
mod plan;
mod preview;
mod value;

pub(super) use preview::inspect;

struct Batch<I> {
    report: Edge,
    requests: Vec<net::Request>,
    items: Vec<I>,
    // Only preview needs the original positions after filtering and before middleware.
    rows: Vec<usize>,
    invalid: usize,
}

type Batches<I> = IndexMap<usize, Batch<I>>;

pub(crate) async fn execute<P: harbor::Spider>(
    spider: &P,
    schemas: Arc<item::schema::Store>,
    config: &config::Config,
    request: &net::Request,
    response: &net::Response,
) -> Result<Vec<serde_json::Value>, crate::Error> {
    let (batches, keys) = collect::<P::Item>(config, request, response, &schemas, None).await?;
    let mut requests = Vec::new();
    let mut handler = None;
    let mut filtered = Vec::new();
    let mut invalid = 0;
    for (index, batch) in batches {
        if batch.report.filtered > 0
            && let Some(node) = batch.report.node
        {
            filtered.push((node, batch.report.filtered));
        }
        requests.extend(batch.requests);
        invalid += batch.invalid;
        if !batch.items.is_empty() {
            let name = config.graph.edges[index]
                .function
                .as_deref()
                .unwrap_or("item");
            handler = Some((name, batch.items));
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
            stats.total(&target, count);
            stats.filter(&target, count);
        }
        if invalid != 0 {
            stats.total("items", invalid);
            stats.validate("items", invalid);
        }
    }
    Ok(keys)
}

async fn collect<I: item::Item>(
    config: &config::Config,
    request: &net::Request,
    response: &net::Response,
    schemas: &item::schema::Store,
    mut preview: Option<&mut Preview>,
) -> Result<(Batches<I>, Vec<serde_json::Value>), crate::Error> {
    let name = request.node_key();
    let node = config
        .graph
        .nodes
        .get(name)
        .ok_or_else(|| crate::Error::message(format!("rules node does not exist: {name}")))?;
    let edges = config
        .graph
        .edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| edge.from == name);
    let plan = plan::Plan::new(config, request)?;
    let mut batches = Batches::new();
    let mut items = None;
    for (index, edge) in edges {
        if edge.kind == graph::edge::Kind::Item {
            let spec = config
                .item
                .as_ref()
                .ok_or_else(|| crate::Error::message("item edge requires top-level item config"))?;
            items = Some(build::Items::new(node, spec, schemas)?);
        }
        let report = Edge {
            index,
            kind: edge.kind,
            node: edge.request.as_ref().map(|r| r.node.clone()),
            matched: Some(false),
            count: 0,
            filtered: 0,
        };
        batches.insert(
            index,
            Batch {
                report,
                requests: Vec::new(),
                items: Vec::new(),
                rows: Vec::new(),
                invalid: 0,
            },
        );
    }
    let soup = OnceLock::new();
    let mut eval = eval::Eval::new(node, request, response, &plan, &soup, preview.is_some());
    if preview.is_none() {
        eval.fields.retry =
            crate::middleware::Registry::retry_policy(&response.middlewares, "error_selector")?;
    }
    for path in &plan.page {
        eval.require(path, None, preview.as_deref_mut()).await?;
    }

    // The batch indexes preserve declaration order across non-adjacent edges.
    for (&each, branches) in &plan.groups {
        let source = match each
            .map(|path| value::resolve_path(path, &eval.context(None)))
            .transpose()
        {
            Ok(source) => source,
            Err(err) => {
                let Some(out) = preview.as_deref_mut() else {
                    return Err(err);
                };
                for branch in branches {
                    let index = branch.index;
                    batches[&index].report.matched = None;
                    let mut issue = Error::new("edges", &err).with_row(each, None);
                    issue.index = Some(index);
                    if let crate::Error::Graph(graph::Error::Dependency(path)) = &err {
                        issue.depends = Some(path.clone());
                    }
                    out.errors.push(issue);
                }
                continue;
            }
        };
        let rows = each.zip(source.as_ref().map(value::each));
        for i in 0..rows.map_or(1, |(_, rows)| rows.len()) {
            let row = rows.map(|(each, rows)| value::Row {
                each,
                index: i + 1,
                item: &rows[i],
                paths: &plan.paths,
            });
            for branch in branches {
                let index = branch.index;
                let batch = &mut batches[&index];
                let result = batch
                    .emit(
                        config,
                        branch,
                        &mut eval,
                        row,
                        items.as_ref(),
                        preview.as_deref_mut(),
                    )
                    .await;
                if let Err(err) = result {
                    let Some(out) = preview.as_deref_mut() else {
                        return Err(err);
                    };
                    if batch.report.matched != Some(true) {
                        batch.report.matched = None;
                    }
                    out.errors.push(
                        Error::at("edges", None, Some(index), err)
                            .with_row(each, row.map(|r| r.index)),
                    );
                }
            }
            if row.is_some() {
                eval.clear_row();
            }
        }
    }
    let keys = if let Some(out) = preview {
        out.fields = eval.fields.values;
        out.binds = eval.binds;
        Vec::new()
    } else {
        scroll_keys(request, &eval.fields.values, &eval.binds)?
    };
    Ok((batches, keys))
}

impl<I: item::Item> Batch<I> {
    async fn emit(
        &mut self,
        config: &config::Config,
        branch: &plan::Branch,
        eval: &mut eval::Eval<'_>,
        row: Option<value::Row<'_>>,
        items: Option<&build::Items<'_>>,
        mut preview: Option<&mut Preview>,
    ) -> Result<(), crate::Error> {
        let edge = &config.graph.edges[branch.index];
        let matched =
            condition::matches(edge.when.as_ref(), eval, row, preview.as_deref_mut()).await?;
        #[cfg(feature = "runtime-tracing")]
        crate::trace::data::event(
            "when",
            [
                ("edge", branch.index.to_string()),
                ("row", row.map(|r| r.index.to_string()).unwrap_or_default()),
                ("matched", matched.to_string()),
            ],
        );
        if !matched {
            return Ok(());
        }
        self.report.matched = Some(true);
        let target = if let Some(spec) = &edge.request {
            if let Some(path) = edge.url_input() {
                eval.require(path, row, preview.as_deref_mut()).await?;
                if eval.incomplete_url(path) {
                    #[cfg(feature = "runtime-tracing")]
                    crate::trace::data::event(
                        "request.skip",
                        [
                            ("reason", "incomplete_url".into()),
                            ("edge", branch.index.to_string()),
                        ],
                    );
                    return Ok(());
                }
            }
            let Some(request) = build::target(spec, &eval.context(row))? else {
                #[cfg(feature = "runtime-tracing")]
                crate::trace::data::event(
                    "request.skip",
                    [
                        ("reason", "empty_url".into()),
                        ("edge", branch.index.to_string()),
                    ],
                );
                return Ok(());
            };
            if !spec.allows(&request.url) {
                #[cfg(feature = "runtime-tracing")]
                crate::trace::data::event(
                    "request.skip",
                    [
                        ("reason", "allow_url_pattern".into()),
                        ("edge", branch.index.to_string()),
                    ],
                );
                self.report.filtered += 1;
                return Ok(());
            }
            Some((spec, request))
        } else {
            None
        };
        for path in &branch.outputs {
            eval.require(path, row, preview.as_deref_mut()).await?;
        }
        let context = &eval.context(row);
        if let Some((spec, request)) = target {
            let request = build::request(request, config, spec, context)?;
            if preview.is_some()
                && let Some(row) = row
            {
                self.rows.push(row.index);
            }
            self.requests.push(request);
        } else if let Some(out) = preview {
            // Preview keeps incomplete rows without deserializing the user's Rust type.
            let fields = &config.graph.nodes[&edge.from].fields;
            let item = config.item.as_ref().expect("checked item edge");
            let values = build::item_with(fields, item, edge, context, |field, err| {
                out.errors.push(
                    Error::at("items", Some(field), Some(self.items.len()), err)
                        .with_row(edge.each.as_deref(), context.item.map(|r| r.index)),
                );
                Ok(())
            })?;
            self.items.push(I::from_values(values)?);
            if let Some(row) = context.item {
                self.rows.push(row.index);
            }
        } else if let Some(item) = items
            .expect("checked item edge")
            .make(edge, context)
            .await?
        {
            self.items.push(item);
        } else {
            self.invalid += 1;
            #[cfg(feature = "runtime-tracing")]
            crate::trace::data::event(
                "item.skip",
                [
                    ("reason", "validate".into()),
                    ("edge", branch.index.to_string()),
                ],
            );
        }
        Ok(())
    }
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

    async fn run(config: &config::Config, page: &net::Response) -> Batches<item::Map> {
        let request = page
            .request
            .clone()
            .with_node(config.graph.edges[0].from.clone());
        collect(config, &request, page, &item::schema::Store::new(), None)
            .await
            .unwrap()
            .0
    }

    #[tokio::test]
    async fn skipped_details_do_not_parse_their_output_or_block_items_and_pagination() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: funds
  start: [{node: index, url: https://example.com/list}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        enabled: {selectors: [{kind: json, from: $item, expr: "$.enabled"}]}
        detail: {selectors: [{kind: json, from: $item.meta, expr: "$.path"}]}
        next: {selectors: [{kind: json, expr: "$.next"}]}
      binds:
        url: {kind: template, template: "/{path}", vars: {path: {from: $binds.path}}}
        path: {kind: pipeline, from: $fields.detail, transforms: [{kind: trim}]}
        code: {kind: pipeline, from: $item.code}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when:
        all:
          - {from: $fields.enabled, op: eq, value: true}
          - {from: $binds.code, op: eq, value: {from: $item.code}}
      request: {node: detail, url: {from: $binds.url}}
    - from: index
      kind: item
      each: $fields.rows
      vals: {title: {from: $item.title}}
    - from: index
      kind: request
      when: {from: $fields.next, op: present}
      request: {node: index, url: {from: $fields.next}}
item:
  schema:
    fields:
      code: {type: string}
      title: {type: string}
"#,
        )
        .unwrap();
        let page = response(
            r#"{"rows":[
          {"code":"001","title":"基金A","enabled":true,"meta":{"path":"a"}},
          {"code":"002","title":"基金B","enabled":false,"meta":{"path":{"bad":true}}},
          {"code":"003","title":"基金C","enabled":true,"meta":{"path":"c"}}
        ],"next":"/page2"}"#,
        );
        let output = run(&config, &page).await;
        let details = &output[&0].requests;
        assert_eq!(details.len(), 2);
        assert_eq!(details[0].url, "https://example.com/a");
        assert_eq!(details[1].url, "https://example.com/c");
        assert_eq!(details[1].vals["idx"], 3);
        assert_eq!(output[&1].items.len(), 3);
        assert_eq!(output[&1].items[1].fields()["code"], "002");
        assert_eq!(output[&1].items[1].fields()["title"], "基金B");
        assert_eq!(output[&2].requests[0].url, "https://example.com/page2");

        let invalid =
            response(r#"{"rows":[{"enabled":true,"code":"002","meta":{"path":{"bad":true}}}]}"#);
        assert!(
            collect::<item::Map>(
                &config,
                &invalid.request,
                &invalid,
                &item::schema::Store::new(),
                None
            )
            .await
            .is_err()
        );
    }

    #[cfg(feature = "ai")]
    #[tokio::test]
    async fn shared_ai_is_lazy_and_scoped_to_one_response_or_one_row() {
        use crate::ai::{
            OpenAI,
            server::{Reply, start_with},
        };
        let yaml = r#"
spider:
  name: articles
  start: [{node: index, url: https://example.com/}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: css, expr: article}]}
        title:
          selectors:
            - {kind: css, from: $item, expr: "h1::text"}
            - {kind: json, from: $fields.article, expr: "$.title"}
        author:
          selectors:
            - {kind: css, from: $item, expr: "b::text"}
            - {kind: json, from: $fields.article, expr: "$.author"}
        page: {default: context}
        article: {selectors: [{kind: ai, from: $item.text, expr: "extract title and author"}]}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $item.text, op: ne, value: skip}
      request:
        node: index
        url: /a
        vals: {title: {from: $fields.title}, author: {from: $fields.author}}
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $item.text, op: ne, value: skip}
      request: {node: index, url: /b, vals: {title: {from: $fields.title}}}
"#;
        for (source, count) in [("$item.text", 2), ("$fields.page", 1)] {
            let yaml = yaml.replacen("$item.text", source, 1);
            let spec = config::Config::from_yaml(&yaml).unwrap();
            let server = start_with(vec![
                Reply::completion(Some(r#"{"title":"Second","author":"Amy"}"#)),
                Reply::completion(Some(r#"{"title":"Third","author":"Sam"}"#)),
            ]);
            let client = Arc::new(OpenAI::new(server.base_url(), "test", "test-model").unwrap());
            let mut first =
                response("<article>skip</article><article><h1>One</h1><b>Bob</b></article>");
            first.attach_ai(Some(client.clone()));
            let output = run(&spec, &first).await;
            assert_eq!(output[&0].requests.len(), 1);
            assert_eq!(output[&1].requests.len(), 1);
            assert_eq!(output[&0].requests[0].vals["idx"], 2);
            assert_eq!(output[&0].requests[0].vals["title"], "One");
            assert_eq!(server.request_count(), 0);

            let mut page = response(
                "<article><h1>One</h1><b>Bob</b></article><article>second</article><article>skip</article><article>third</article>",
            );
            page.attach_ai(Some(client));
            let output = run(&spec, &page).await;
            assert_eq!(server.request_count(), count);
            assert_eq!(output[&1].requests[2].vals["idx"], 4);
            assert_eq!(output[&0].requests[1].vals["title"], "Second");
            assert_eq!(output[&0].requests[1].vals["author"], "Amy");
            assert_eq!(
                output[&1].requests[2].vals["title"],
                if count == 2 { "Third" } else { "Second" }
            );
        }
    }

    #[cfg(feature = "ai")]
    #[tokio::test]
    async fn selector_retry_is_per_row_and_fallback_and_disabled_in_preview() {
        use crate::ai::{
            OpenAI,
            server::{Reply, start_with},
        };
        let config = config::Config::from_yaml(
            r#"
spider:
  name: funds
  start: [{node: index, url: https://example.com/}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        article:
          selectors:
            - {kind: ai, from: $item.title, expr: "first choice"}
            - {kind: ai, from: $item.title, expr: "second choice"}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      request: {node: index, url: /detail, vals: {article: {from: $fields.article}}}
"#,
        )
        .unwrap();
        // The first choice recovers with an empty object. Only the fallback may run next.
        let replies = [
            "invalid",
            "{}",
            "invalid",
            r#"{"code":"001"}"#,
            "invalid",
            "{}",
            "invalid",
            r#"{"code":"002"}"#,
            "invalid",
            r#"{"code":"unexpected"}"#,
        ];
        let server = start_with(
            replies
                .into_iter()
                .map(|s| Reply::completion(Some(s)))
                .collect(),
        );
        let mut page = response(r#"{"rows":[{"title":"A"},{"title":"B"}]}"#);
        page.request = page.request.with_node("index");
        page.middlewares.push(
            crate::middleware::Spec::new("retry")
                .hook("error_selector")
                .args(serde_json::json!({"count": 1, "backoff": [0]})),
        );
        page.attach_ai(Some(Arc::new(
            OpenAI::new(server.base_url(), "test", "test-model").unwrap(),
        )));
        let output = run(&config, &page).await;
        assert_eq!(output[&0].requests[0].vals["article"]["code"], "001");
        assert_eq!(output[&0].requests[1].vals["article"]["code"], "002");
        assert_eq!(server.request_count(), 8);
        for _ in 0..2 {
            for expr in [
                "first choice",
                "first choice",
                "second choice",
                "second choice",
            ] {
                let request = server.request(std::time::Duration::from_secs(1)).unwrap();
                assert!(request.contains(expr));
            }
        }
        let mut preview = Preview::default();
        page.body = r#"{"rows":[{"title":"C"}]}"#.into();
        collect::<item::Map>(
            &config,
            &page.request,
            &page,
            &item::schema::Store::new(),
            Some(&mut preview),
        )
        .await
        .unwrap();
        assert_eq!(server.request_count(), 9);
        assert_eq!(preview.matches["article"][0].kind, "error");
        assert_eq!(preview.matches["article"][0].row, Some(1));
    }

    fn valid_links(value: &Value) -> Vec<(usize, &str)> {
        value::each(value)
            .iter()
            .enumerate()
            .filter_map(|(idx, link)| build::url(link).unwrap().map(|url| (idx, url)))
            .collect()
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
            assert!(build::url(&invalid).is_err());
            let input = json!(["/one", invalid, "/three"]);
            let error = build::url(&input).unwrap_err();
            assert!(error.to_string().contains("use each"));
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
            assert!(valid_links(&links).is_empty());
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
            valid_links(&links),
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
            assert!(valid_links(&empty).is_empty());
        }
        let input = json!([null, "/two", " ", "", "/five"]);
        assert_eq!(valid_links(&input), [(1, "/two"), (4, "/five")]);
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
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        links: {selectors: [{kind: json, from: $item, expr: "$.url"}]}
        codes: {selectors: [{kind: json, from: $item, expr: "$.code"}]}
        next: {selectors: [{kind: json, expr: "$.next_url"}]}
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
      each: $fields.rows
      request:
        node: detail
        url: {from: $binds.urls}
        vals: {code: {from: $fields.codes}}
        headers: {X-Row: "{idx}:{vals.code}"}
    - from: list
      kind: request
      each: $fields.rows
      request: {node: detail, url: {from: $binds.pages}}
    - from: list
      kind: request
      request: {node: list, url: {from: $fields.next}}
"#,
        )
        .unwrap();
        for count in [0, 1, 3] {
            let rows: Vec<_> = (1..=count)
                .map(|n| serde_json::json!({"code": format!("{n:03}"), "url": format!("/{n:03}")}))
                .collect();
            let page =
                response(&serde_json::json!({"rows": rows, "next_url": "/next"}).to_string());
            let result = run(&config, &page).await;
            for edge_index in 0..2 {
                let requests = &result[&edge_index].requests;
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
            let next = &result[&2].requests;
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
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        codes: {selectors: [{kind: json, from: $item, expr: "$.code"}]}
        titles: {selectors: [{kind: json, from: $item, expr: "$.title"}]}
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
      each: $fields.rows
      request:
        node: detail
        url: {from: $binds.urls}
        vals: {title: {from: $fields.titles}}
        headers: {X-Row: "{idx}"}
"#,
        )
        .unwrap();
        let page = response(
            r#"{"rows":[
            {"code":"001","title":"A"},
            {"code":"","title":"B"},
            {"code":"003","title":"C"}
        ]}"#,
        );
        let requests = run(&config, &page).await.swap_remove(&0).unwrap().requests;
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
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        links: {selectors: [{kind: json, from: $item, expr: "$.url"}]}
        idx: {selectors: [{kind: json, from: $item, expr: "$.field_idx"}]}
        topic: {selectors: [{kind: json, from: $item, expr: "$.field_topic"}]}
      binds:
        urls: {kind: pipeline, from: $fields.links}
        idx: {kind: pipeline, from: $fields.idx}
        topic: {kind: pipeline, from: $fields.topic}
    detail: {}
  edges:
    - from: list
      kind: request
      each: $fields.rows
      request:
        node: detail
        url: {from: $binds.urls}
        headers:
          X-Values: "{idx}|{topic}|{fields.idx}|{binds.idx}|{fields.topic}|{binds.topic}"
"#,
        )
        .unwrap();
        let mut page = response(
            r#"{"rows":[
                {"url":"/one","field_idx":"field-one","field_topic":"field-topic"}
            ]}"#,
        );
        page.vals
            .insert("topic".to_string(), Value::from("request-topic"));
        let requests = run(&config, &page).await.swap_remove(&0).unwrap().requests;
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
          selectors:
            - {kind: css, expr: "a.detail::attr(href)"}
            - {kind: regex, expr: "link=(/[a-z]+)"}
        host: {selectors: [{kind: css, expr: "span::text"}]}
        next: {selectors: [{kind: css, expr: "a.next::attr(href)"}]}
      binds:
        pages:
          kind: template
          template: "https://{host}{link}"
          vars:
            host: {from: $fields.host}
            link: {from: $item}
    detail: {}
  edges:
    - from: list
      kind: request
      each: $fields.links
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
        for (html, count) in [
            ("<a class='detail' href='/book'>Book</a>", 1),
            ("link=/book", 1),
            ("link=/book link=/other", 2),
        ] {
            let page = response(&format!(
                "<span>example.com</span>{html}<a class='next' href='/next'>Next</a>"
            ));
            let result = run(&config, &page).await;
            let detail = &result[&0].requests;
            assert_eq!(detail.len(), count);
            assert_eq!(detail[0].url, "https://example.com/book");
            assert_eq!(detail[0].vals["idx"], 1);
            assert_eq!(detail[0].headers.get("X-Row").unwrap(), "1");
            let next = &result[&1].requests;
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
        rows: {selectors: [{kind: json, expr: "$.rows[1:4]"}]}
        titles: {default: "", selectors: [{kind: json, from: $item, expr: "$.info.title"}]}
        nicknames: {default: "", selectors: [{kind: json, from: $item, expr: "$.nickname"}]}
        section:
          selectors: [{kind: json, expr: "$.section"}]
    detail: {}
  edges:
    - from: list
      kind: request
      each: $fields.rows
      request:
        node: detail
        url: {from: $item.url}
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
        let requests = run(&config, &page).await.swap_remove(&0).unwrap().requests;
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
        rows: {selectors: [{kind: json, expr: "$.data"}]}
        urls:
          selectors: [{kind: json, from: $item, expr: "$.url"}]
        codes:
          selectors: [{kind: json, from: $item, expr: "$.code"}]
    detail: {}
  edges:
    - from: list
      kind: request
      each: $fields.rows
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
        let batch = run(&config, &response).await.swap_remove(&0).unwrap();
        let requests = batch.requests;
        let filtered = batch.report.filtered;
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

    #[tokio::test]
    async fn each_broadcasts_page_values_without_zipping_array_params() {
        let config = config::Config::from_yaml(
            r#"
spider: {name: books, start: [{node: index, url: https://example.com/books}]}
graph:
  nodes:
    index:
      fields:
        books: {selectors: [{kind: json, expr: "$"}]}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.books
      request:
        node: detail
        url: {from: $item.url}
        vals:
          title: {from: $item.title}
          source: {from: $response.url}
          tags: {value: ["a","b","c"]}
"#,
        )
        .unwrap();
        let page = response(r#"[{"url":"/a","title":"One"},{"url":"/b","title":"Two"}]"#);
        let result = run(&config, &page).await;
        let requests = &result[&0].requests;
        assert_eq!(requests.len(), 2);
        for (i, title) in ["One", "Two"].iter().enumerate() {
            assert_eq!(requests[i].vals["idx"], i + 1);
            assert_eq!(requests[i].vals["title"], *title);
            assert_eq!(requests[i].vals["source"], page.url);
            assert_eq!(requests[i].vals["tags"], serde_json::json!(["a", "b", "c"]));
        }
    }

    #[tokio::test]
    async fn rules_descendants_receive_independent_cookie_snapshots() {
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
          links: {selectors: [{kind: json, expr: "$"}]}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.links
      request:
        node: detail
        url: {from: $item}
"#,
            )
            .unwrap(),
        );
        let mut page = response(r#"["/one","/two"]"#);
        let response_url = url::Url::parse(&page.url).unwrap();
        page.cookies.insert(&response_url, "sid", "shared").unwrap();
        let mut requests = run(&config, &page).await.swap_remove(&0).unwrap().requests;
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

    #[tokio::test]
    async fn each_renders_target_templates_with_explicit_paths() {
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
          books: {selectors: [{kind: json, expr: "$"}]}
          title: {default: ["One", "Two"]}
          label: {default: ["A", "B"]}
      binds:
        title: {kind: pipeline, from: $fields.label}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.books
      request:
        node: detail
        url: {from: $item.url}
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
          title: {from: $item.title}
"#,
            )
            .unwrap(),
        );
        let page = response(r#"[{"url":"/a","title":"One"},{"url":"/b","title":"Two"}]"#);
        let requests = run(&config, &page).await.swap_remove(&0).unwrap().requests;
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

    #[tokio::test]
    async fn rejects_implicit_array_expansion() {
        let yaml = r#"
spider: {name: books, start: [{node: index, url: https://example.com/books}]}
graph:
  nodes:
    index:
      fields: {links: {default: ["/a","/b"]}}
    detail: {}
  edges:
    - from: index
      kind: request
      request: {node: detail, url: {from: $fields.links}}
"#;
        let literal = yaml.replace("{from: $fields.links}", "{value: [/a, /b]}");
        assert!(
            config::Config::from_yaml(&literal)
                .unwrap_err()
                .to_string()
                .contains("each")
        );
        let config = config::Config::from_yaml(yaml).unwrap();
        let page = response("");
        let result = collect::<item::Map>(
            &config,
            &page.request,
            &page,
            &item::schema::Store::new(),
            None,
        )
        .await;
        assert!(result.err().unwrap().to_string().contains("use each"));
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

        let spec = config.graph.edges[0].request.as_ref().unwrap();
        let target = build::target(spec, &context).unwrap().unwrap();
        let request = build::request(target, &config, spec, &context).unwrap();

        assert!(!request.vals.contains_key("idx"));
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
  nodes: {index: {fields: {rows: {selectors: [{kind: json, expr: "$"}]}}}}
  edges:
    - from: index
      kind: item
      each: $fields.rows
      vals: {title: {from: $item.title}}
item: {schema: {fields: {title: {type: string, rules: [required]}}}}
"#,
        )
        .unwrap();
        let page = response(r#"[{"title":"Harbor"},{"title":""}]"#);
        let store = Arc::new(crate::item::schema::Store::new());
        let batch = collect::<item::Map>(&config, &page.request, &page, &store, None)
            .await
            .unwrap()
            .0
            .swap_remove(&0)
            .unwrap();
        let mut items = batch.items;
        let invalid = batch.invalid;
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
  nodes: {index: {fields: {rows: {selectors: [{kind: json, expr: "$"}]}, login: {default: page}}}}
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
        let page = response(
            r#"[
                    {"published_by": {"login": "first"}, "published_by.login": "literal", "authors": [{"name":"one"}, {"name":"two"}], "stats":{"count":0}},
                    {"published_by": {"login": null}, "authors": [], "published_by.login": "second"},
                    {"published_by": {}, "authors": [{"name":""}]}
                ]"#,
        );
        let batch = run(&config, &page).await.swap_remove(&0).unwrap();
        let items = batch.items;
        let invalid = batch.invalid;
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
    async fn selector_fallback_uses_the_first_non_empty_result() {
        let parse =
            serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
                "fields": {
                    "title": {
                        "selectors": [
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
            &Default::default(),
        )
        .await
        .unwrap();

        assert_eq!(fields["title"], Value::String("Rust Book".to_string()));
    }

    #[tokio::test]
    async fn selector_errors_are_not_treated_as_empty_results() {
        let parse =
            serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
                "fields": {
                    "title": {
                        "selectors": [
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
            &Default::default(),
        )
        .await
        .unwrap_err();

        assert!(matches!(error,
            crate::Error::Graph(crate::error::graph::Error::Selector {
                each: None, row: None, field, index: 0, source
            })
                if field == "title" && matches!(*source, crate::Error::Selector(_))
        ));
    }

    #[tokio::test]
    async fn each_handles_empty_single_and_multiple_matches_without_a_field_default() {
        let spec = serde_json::from_value::<crate::graph::rules::FieldsConfig>(serde_json::json!({
            "fields": {"rows": {"selectors": [{"kind": "css", "expr": "li"}]}}
        }))
        .unwrap();
        for (html, expected) in [
            ("<ul></ul>", vec![]),
            ("<li>A</li>", vec!["A"]),
            ("<li>A</li><li>B</li>", vec!["A", "B"]),
        ] {
            let fields = field::parse(&spec.fields, &response(html), &Default::default())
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
                        "selectors": [{"kind": "css", "expr": "img"}]
                    },
                    "title": {
                        "selectors": [{"kind": "css", "expr": "h1::text"}]
                    }
                }
            }))
            .unwrap();
        let response =
            response(r#"<h1>Book</h1><img src="/a.jpg" alt="A"><img src="/b.jpg" alt="B">"#);

        let fields = field::parse(&parse.fields, &response, &Default::default())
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

        let (rendered, _) = bind::render("{slug}-v{edition}", &vars, &context).unwrap();

        assert_eq!(rendered, Value::String("rust-book-v2".to_string()));
    }

    #[test]
    fn templates_reject_collections_instead_of_expanding_them() {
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
        for value in [
            serde_json::json!([]),
            serde_json::json!([{"code":"001"}]),
            serde_json::json!([{"code":"001"}, {"code":"003"}]),
            serde_json::json!({"code":"001"}),
        ] {
            let vars =
                serde_json::from_value(serde_json::json!({"code": {"value": value}})).unwrap();
            let err = bind::render("/detail/{code}", &vars, &context).unwrap_err();
            let message = err.to_string();
            assert!(
                message.contains("code") && message.contains("each"),
                "{message}"
            );
        }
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
            bind::render("/{market}/{code}", &vars, &context).unwrap()
        };
        assert_eq!(render(json!(0), json!("x")), (json!("/x/0"), false));
        assert_eq!(render(json!(false), json!("x")), (json!("/x/false"), false));
        for blank in [Value::Null, json!(""), json!(" \t")] {
            assert!(render(blank.clone(), json!("x")).1);
            assert!(render(json!("001"), blank).1);
        }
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

        let (rendered, _) = bind::render("{first}-{second}", &vars, &context).unwrap();

        assert_eq!(rendered, Value::String("{second}-value".to_string()));
    }
}
