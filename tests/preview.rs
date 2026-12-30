use halo::harbor::{
    Request, Response, async_trait,
    config::Config,
    downloader,
    engine::Engine,
    middleware::{self, Middleware, Next, Spec},
    net::StatusCode,
};
use serde_json::json;
use std::sync::{Arc, Mutex};

fn page(body: &'static str) -> Response {
    Response::new(
        Request::new("https://example.org/").unwrap(),
        StatusCode(200),
        body,
    )
}

#[tokio::test]
#[cfg(feature = "browser")]
async fn browser_resource_filters_are_local_to_each_request() {
    use halo::harbor::net::Resource;
    use std::collections::BTreeSet;

    let config = Config::from_yaml(r#"
spider:
  name: pages
  start:
    - {node: index, url: https://example.org/, download_mode: browser, block_resources: [image]}
graph:
  nodes: {index: {}, detail: {}}
  edges:
    - from: index
      kind: request
      request: {node: detail, url: "/one", download_mode: browser, block_resources: [font, media, stylesheet]}
    - from: index
      kind: request
      request: {node: detail, url: "/two", download_mode: browser}
"#).unwrap();
    let start = config
        .initial_requests("pages", config.next_trace_id(), Default::default())
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        start.block_resources,
        Some(BTreeSet::from([Resource::Image]))
    );
    let result = Engine::new()
        .with_rules(config)
        .preview_response(Response::new(start, StatusCode(200), "ready"))
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.requests.len(), 2);
    assert_eq!(
        result.requests[0].block_resources,
        Some(BTreeSet::from([
            Resource::Font,
            Resource::Media,
            Resource::Stylesheet
        ]))
    );
    assert_eq!(result.requests[1].block_resources, None);
}

#[tokio::test]
async fn inactive_request_cannot_change_shared_fields() {
    let yaml = r#"
spider: {name: funds, start: [{node: index, url: https://example.org/}]}
graph:
  nodes:
    index:
      fields:
        code: {selectors: [{kind: json, expr: "$.rows[0:1].code"}]}
        codes: {default: [], selectors: [{kind: json, expr: "$.rows[*].code"}]}
        label: {selectors: [{kind: json, expr: "$.label"}, {kind: json, expr: "$.other"}]}
      binds:
        link: {kind: template, template: "/detail/{id}", vars: {id: {from: $fields.code}}}
    detail: {}
  edges:
    - from: index
      kind: item
    - from: index
      kind: request
      when: {from: $response.status, op: eq, value: 404}
      request: {node: detail, url: {from: URL}}
item:
  schema:
    fields:
      code: {type: string}
      codes: {type: array}
      label: {type: string}
"#;
    for source in ["$fields.code", "$binds.link", "$fields.label"] {
        let cfg = Config::from_yaml(&yaml.replace("URL", source)).unwrap();
        let out = Engine::new()
            .with_rules(cfg)
            .preview_response(page(
                r#"{"rows":[{"code":"001"}],"label":" ","other":"wrong"}"#,
            ))
            .await
            .unwrap();
        assert!(out.errors.is_empty(), "{source}: {:?}", out.errors);
        assert!(out.requests.is_empty());
        assert_eq!(
            json!(out.items[0]),
            json!({"code":"001","codes":["001"],"label":" "})
        );
    }
}

#[tokio::test]
async fn only_accepted_urls_need_request_payloads() {
    let cfg = Config::from_yaml(
        r#"
spider: {name: funds, start: [{node: index, url: https://example.org/}]}
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        link: {selectors: [{kind: json, from: $item, expr: "$.link"}]}
      binds:
        offset: {kind: pipeline, from: $item.number, transforms: [{kind: add, value: 1}]}
        header: {kind: pipeline, from: $item.number, transforms: [{kind: add, value: 2}]}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      request:
        node: detail
        url: {from: $fields.link}
        allow_url_pattern: ["^https://example[.]org/detail/"]
        vals: {offset: {from: $binds.offset}}
        headers: {X-Row: "{idx}:{binds.header}"}
    - from: index
      kind: item
      each: $fields.rows
      vals: {code: {from: $item.code}}
item: {schema: {fields: {code: {type: string}}}}
"#,
    )
    .unwrap();
    let output = Engine::new()
        .with_rules(cfg)
        .preview_response(page(
            r#"{"rows":[
        {"code":"001","link":" ","number":"bad"},
        {"code":"002","link":"/preview/2","number":"bad"},
        {"code":"003","link":"/detail/3","number":3},
        {"code":"004","link":"mailto:editor@example.org","number":"bad"}
    ]}"#,
        ))
        .await
        .unwrap();
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    assert_eq!(output.items.len(), 4);
    assert_eq!(output.edges[0].filtered, 1);
    assert_eq!(output.requests.len(), 1);
    assert_eq!(output.requests[0].vals["offset"], 4);
    assert_eq!(output.requests[0].headers.get("X-Row").unwrap(), "3:5");
}

#[tokio::test]
async fn incomplete_link_skips_navigation_but_keeps_shared_label() {
    let cfg = Config::from_yaml(
        r#"
spider: {name: funds, start: [{node: index, url: https://example.org/}]}
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
      binds:
        link: {kind: template, template: "/detail/{id}", vars: {id: {from: $item.code}}}
        clean: {kind: pipeline, from: $binds.link, transforms: [{kind: trim}]}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      request: {node: detail, url: {from: $binds.clean}}
    - from: index
      kind: item
      each: $fields.rows
      vals: {label: {from: $binds.link}}
item: {schema: {fields: {label: {type: string, rules: [required]}}}}
"#,
    )
    .unwrap();
    let output = Engine::new()
        .with_rules(cfg)
        .preview_response(page(r#"{"rows":[{"code":""},{"code":"001"}]}"#))
        .await
        .unwrap();
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    assert_eq!(output.items.len(), 2);
    assert_eq!(output.items[0]["label"], "/detail/");
    assert_eq!(output.items[1]["label"], "/detail/001");
    assert_eq!(output.requests.len(), 1);
    assert_eq!(output.requests[0].url, "https://example.org/detail/001");
    assert_eq!(output.requests[0].vals["idx"], 2);
}

const FUND_ROWS: &str = r#"
spider:
  name: funds
  start: [{node: index, url: "https://example.org/funds"}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        code: {selectors: [{kind: json, from: $item, expr: "$.code"}]}
        title:
          default: ""
          selectors:
            - {kind: json, from: $item, expr: "$.title"}
            - {kind: json, from: $item, expr: "$.name"}
        price: {selectors: [{kind: json, from: $item, expr: "$.price"}]}
        enabled: {selectors: [{kind: json, from: $item, expr: "$.enabled"}]}
        next: {selectors: [{kind: json, expr: "$.next"}]}
      binds:
        link:
          kind: template
          template: "/detail/{id}"
          vars: {id: {from: $fields.code}}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $fields.enabled, op: eq, value: true}
      request:
        node: detail
        url: {from: $binds.link}
        vals: {code: {from: $fields.code}, title: {from: $fields.title}}
    - from: index
      kind: item
      each: $fields.rows
    - from: index
      kind: request
      when: {from: $fields.next, op: present}
      request: {node: index, url: {from: $fields.next}}
item:
  schema:
    fields:
      code: {type: string}
      title: {type: string}
      price: {type: float}
      enabled: {type: boolean}
"#;

#[test]
fn invalid_sources_and_scope_leaks_fail_before_fetch() {
    for (from, replacement, issue) in [
        ("from: $item,", "from: $fields.missing,", "undefined"),
        ("from: $item,", "from: $binds.link,", "selector.from"),
        ("from: $item,", "from: $fields.code,", "cyclic fields"),
        ("each: $fields.rows", "each: $binds.link", "page value"),
        ("      each: $fields.rows\n", "", "requires each"),
        (
            "from: $fields.next, op",
            "from: $binds.link, op",
            "requires each",
        ),
    ] {
        let error = Config::from_yaml(&FUND_ROWS.replacen(from, replacement, 1)).unwrap_err();
        assert!(error.to_string().contains(issue), "{error}");
    }
    let cycle = FUND_ROWS
        .replace(
            "from: $item, expr: \"$.name\"",
            "from: $fields.code, expr: \"$.name\"",
        )
        .replace(
            "from: $item, expr: \"$.code\"",
            "from: $fields.title, expr: \"$.code\"",
        );
    let error = Config::from_yaml(&cycle).unwrap_err();
    assert!(error.to_string().contains("cyclic fields"), "{error}");
}

#[tokio::test]
async fn sparse_row_variables_never_mask_missing_task_parameters() {
    let yaml = FUND_ROWS.replace("id: {from: $fields.code}", "id: {from: $item.code}");
    let body = r#"{"rows":[{"enabled":true},{"code":"002","enabled":true}]}"#;
    let preview = Engine::new()
        .with_rules(Config::from_yaml(&yaml).unwrap())
        .preview_response(page(body))
        .await
        .unwrap();
    assert!(preview.errors.is_empty(), "{:?}", preview.errors);
    assert_eq!(preview.requests.len(), 1);
    assert_eq!(preview.requests[0].vals["idx"], 2);
    assert!(preview.requests[0].url.ends_with("/detail/002"));

    let yaml = yaml.replace(
        "title: {from: $fields.title}",
        "account: {from: $vals.account}",
    );
    let preview = Engine::new()
        .with_rules(Config::from_yaml(&yaml).unwrap())
        .preview_response(page(body))
        .await
        .unwrap();
    assert!(preview.requests.is_empty());
    assert!(
        preview
            .errors
            .iter()
            .any(|err| err.message.contains("$vals.account"))
    );
}

#[tokio::test]
async fn json_from_preserves_row_and_field_values_without_decoding_strings() {
    let config = Config::from_yaml(
        r#"
spider:
  name: funds
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        raw_code: {selectors: [{kind: json, from: $item, expr: "$.code"}]}
        code: {selectors: [{kind: json, from: $fields.raw_code, expr: "$"}]}
        serial: {selectors: [{kind: json, from: $item.serial, expr: "$"}]}
        note: {selectors: [{kind: json, from: $item.note, expr: "$"}]}
        price: {selectors: [{kind: json, from: $item.price, expr: "$"}]}
        enabled: {selectors: [{kind: json, from: $item.enabled, expr: "$"}]}
        data: {selectors: [{kind: json, from: $item.data, expr: "$"}]}
        title:
          selectors:
            - {kind: json, from: $fields.data, expr: "$.title"}
            - {kind: json, from: $item, expr: "$.title"}
  edges:
    - {from: index, kind: item, each: $fields.rows}
item:
  schema:
    fields:
      code: {type: string}
      serial: {type: string}
      note: {type: string}
      price: {type: float}
      enabled: {type: boolean}
      data: {type: string}
      title: {type: string}
"#,
    )
    .unwrap();
    let preview = Engine::new().with_rules(config).preview_response(page(
        r#"{"rows":[{"code":"001234","serial":"123","note":"false","price":123.45,"enabled":false,"data":"{\"title\":\"embedded\"}","title":"基金A"}]}"#,
    )).await.unwrap();
    assert!(preview.errors.is_empty(), "{:?}", preview.errors);
    assert_eq!(json!(preview.items), preview.fields["rows"]);
    assert_eq!(preview.matches["title"][0].kind, "miss");
    assert_eq!(preview.matches["title"][1].kind, "exact");
}

#[tokio::test]
async fn one_row_supplies_both_edges_without_mixing_types_or_fallbacks() {
    let config = Config::from_yaml(FUND_ROWS).unwrap();
    let result = Engine::new()
        .with_rules(config)
        .preview_response(page(
            r#"{
        "rows":[
            {"code":"001","title":"基金A","price":123.45,"enabled":true},
            {"code":"002","price":0.0,"enabled":false},
            {"code":"003","name":"基金C","price":3.0,"enabled":true}
        ], "next":"/page2"
    }"#,
        ))
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.items.len(), 3);
    assert_eq!(result.items[0]["price"], 123.45);
    assert_eq!(
        json!(result.items[1]),
        json!({"code":"002","title":"","price":0.0,"enabled":false})
    );
    assert_eq!(result.items[2]["title"], "基金C");
    assert_eq!(result.requests.len(), 3);
    assert_eq!(result.requests[1].vals["idx"], 3);
    assert_eq!(result.requests[1].vals["title"], "基金C");
    assert!(result.requests[1].url.ends_with("/detail/003"));
    assert!(result.requests[2].url.ends_with("/page2"));
    assert!(!result.requests[2].vals.contains_key("idx"));
    assert_eq!(result.matches["title"].len(), 5);
    for (attempt, row) in result.matches["title"].iter().zip([1, 2, 2, 3, 3]) {
        assert_eq!(attempt.each.as_deref(), Some("$fields.rows"));
        assert_eq!(attempt.row, Some(row));
    }
    for field in ["next", "rows"] {
        assert_eq!(result.matches[field][0].each, None);
        assert_eq!(result.matches[field][0].row, None);
    }
}

#[tokio::test]
async fn row_diagnostics_follow_the_source_after_skipped_outputs() {
    struct Reject;
    #[async_trait]
    impl Middleware for Reject {
        fn preview(&self, _: &str, _: &Spec) -> bool {
            true
        }

        async fn before_scheduler(
            &self,
            _: Request,
            _: &Spec,
        ) -> Result<Next<Request>, middleware::Error> {
            Err(middleware::Error::Message("rejected".into()))
        }
    }

    let config = Config::from_yaml(
        r#"
spider:
  name: funds
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        shared: {selectors: [{kind: json, expr: "$.shared"}]}
        price: {selectors: [{kind: xpath, from: $item.price_html, expr: "number(//span)"}]}
        title:
          default: ""
          selectors:
            - {kind: json, from: $item.meta, expr: "$.title"}
            - {kind: json, from: $fields.shared, expr: "$.title"}
      binds:
        link: {kind: template, template: "/{code}", vars: {code: {from: $item.code}}}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $item.enabled, op: eq, value: true}
      request:
        node: detail
        url: {from: $binds.link}
        middlewares: [{name: reject, hook: before_scheduler}]
    - from: index
      kind: item
      each: $fields.rows
      when: {from: $item.enabled, op: eq, value: true}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
      price: {type: float}
"#,
    )
    .unwrap();
    let result = Engine::new()
        .with_middleware("reject", Reject)
        .with_rules(config)
        .preview_response(page(
            r#"{
          "shared": {},
          "rows": [
            {"code":"001","meta":{"title":"基金A"},"enabled":false},
            {"code":{},"meta":{"title":"基金B"},"price_html":"<span>invalid</span>","enabled":true},
            {"code":"003","meta":{},"enabled":true}
          ]
        }"#,
        ))
        .await
        .unwrap();
    assert_eq!(result.matches["shared"][0].row, None);
    assert_eq!(result.matches["shared"][0].each, None);
    for (stage, row) in [
        ("fields", 2),
        ("binds", 2),
        ("edges", 2),
        ("items", 2),
        ("validate", 3),
        ("before_scheduler", 3),
    ] {
        let error = result
            .errors
            .iter()
            .find(|e| e.stage == stage)
            .unwrap_or_else(|| panic!("missing {stage}: {:?}", result.errors));
        assert_eq!(error.row, Some(row), "{error:?}");
        assert_eq!(error.each.as_deref(), Some("$fields.rows"));
        if stage == "validate" {
            assert_eq!(error.index, Some(1));
        }
    }
}

#[tokio::test]
async fn xpath_and_css_use_the_same_rows_and_fallback_order() {
    let yaml = r#"
spider:
  name: funds
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        codes: {selectors: [{kind: xpath, expr: "//tr/td[1]"}]}
        prices:
          selectors:
            - {kind: xpath, expr: "//tr/td[3]"}
            - {kind: css, expr: "tr > td:nth-of-type(2)::text"}
        rows: {selectors: [{kind: css, expr: "tr"}]}
        row_price: {default: "", selectors: [{kind: css, from: $item, expr: "td:nth-child(2)::text"}]}
        url: {selectors: [{kind: xpath, from: $item, expr: "//td[1]/a/@href"}]}
        empty: {default: [], selectors: [{kind: xpath, expr: "//missing"}]}
        flag: {default: true, selectors: [{kind: xpath, expr: "boolean(//missing)"}]}
        blank:
          selectors:
            - {kind: xpath, expr: "//em"}
            - {kind: css, expr: "h1::text"}
    detail: {}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      request:
        node: detail
        url: {from: "$fields.url"}
        vals: {price: {from: "$fields.row_price"}}
"#;
    let config = Config::from_yaml(yaml).unwrap();
    let result = Engine::new()
        .with_rules(config)
        .preview_response(page(
            "<h1>Funds</h1><em></em><em></em><table>
             <tr><td><a href='/1'>001</a></td><td>10</td></tr>
             <tr><td><a href='/2'>002</a></td><td></td></tr>
             <tr><td><a href='/3'>003</a></td><td>30</td></tr></table>",
        ))
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.fields["codes"], json!(["001", "002", "003"]));
    assert_eq!(result.fields["prices"], json!(["10", "", "30"]));
    assert_eq!(result.fields["empty"], json!([]));
    assert_eq!(result.fields["flag"], false);
    assert_eq!(result.fields["blank"], "Funds");
    assert_eq!(result.matches["prices"][0].kind, "miss");
    assert_eq!(result.matches["prices"][1].kind, "exact");
    assert_eq!(result.matches["codes"][0].selector, "xpath");
    assert_eq!(result.matches["codes"][0].count, 3);
    assert_eq!(result.requests.len(), 3);
    assert_eq!(result.requests[1].vals["price"], "");
    assert_eq!(result.requests[2].vals["price"], "30");
    let error = Config::from_yaml(&yaml.replace("//tr/td[1]", "//[")).unwrap_err();
    assert!(
        error.to_string().contains("node index field codes"),
        "{error}"
    );
}

#[tokio::test]
async fn css_scores_are_only_reported_for_actual_healing_attempts() {
    let config = Config::from_yaml(
        r#"
spider:
  name: prices
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        title:
          selectors:
            - {kind: css, expr: "h1::text", args: {healing: {min: 0.8}}}
            - {kind: json, expr: "$.never"}
        prices:
          selectors:
            - {kind: css, expr: "span.nav::text", args: {healing: {min: 0.8}}}
        fallback:
          selectors:
            - {kind: css, expr: "span.nav::text", args: {healing: {min: 0.9}}}
            - {kind: css, expr: "span::attr(data-missing)"}
            - {kind: regex, expr: ">([0-9]+)</span>"}
        missing: {default: "none", selectors: [{kind: css, expr: ".absent"}]}
        fixed: {default: "constant"}
"#,
    )
    .unwrap();
    let result = Engine::new()
        .with_rules(config)
        .preview_response(page(
            "<h1>Value</h1><span class='nav2'>12</span><span class='nav2'>34</span>",
        ))
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        json!(result.matches["title"]),
        json!([{
            "index": 0, "selector": "css", "expr": "h1::text", "kind": "exact", "count": 1
        }])
    );
    let hit = &result.matches["prices"][0];
    assert_eq!(
        (hit.kind, hit.count, hit.score, hit.min),
        ("healing", 2, Some(0.875), Some(0.8))
    );
    assert_eq!(result.fields["prices"], json!(["12", "34"]));
    let attempts = &result.matches["fallback"];
    assert_eq!(attempts.len(), 3);
    assert_eq!((attempts[0].kind, attempts[0].count), ("miss", 0));
    assert_eq!((attempts[0].score, attempts[0].min), (hit.score, Some(0.9)));
    assert_eq!(
        (attempts[1].kind, attempts[1].score, attempts[1].min),
        ("miss", None, None)
    );
    assert_eq!(
        json!(attempts[2]),
        json!({
            "index": 2, "selector": "regex", "expr": ">([0-9]+)</span>", "kind": "exact", "count": 2
        })
    );
    assert_eq!(result.fields["fallback"], result.fields["prices"]);
    assert_eq!(result.fields["missing"], "none");
    assert_eq!(result.matches["missing"][0].kind, "miss");
    assert!(!result.matches.contains_key("fixed"));
}

#[tokio::test]
async fn preview_counts_json_hits_not_placeholders_or_array_contents() {
    let config = Config::from_yaml(
        r#"
spider:
  name: rows
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        codes:
          selectors:
            - {kind: json, expr: "$.rows[*].missing"}
            - {kind: json, expr: "$.rows[*].code"}
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
"#,
    )
    .unwrap();
    let result = Engine::new()
        .with_rules(config)
        .preview_response(page(r#"{"rows":[{"code":0},{},{"code":false}]}"#))
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let attempts = &result.matches["codes"];
    assert_eq!((attempts[0].kind, attempts[0].count), ("miss", 0));
    assert_eq!((attempts[1].kind, attempts[1].count), ("exact", 2));
    assert_eq!(attempts[1].selector, "json");
    assert_eq!(result.fields["codes"], json!([0, "", false]));
    assert_eq!(result.matches["rows"][0].count, 1);
}

#[tokio::test]
async fn partial_rows_keep_valid_fields_and_distinguish_misses_from_failures() {
    let config = Config::from_yaml(
        r#"
spider:
  name: articles
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        title: {selectors: [{kind: css, expr: "h1::text"}]}
        names: {selectors: [{kind: css, expr: "li"}]}
        raw: {default: "not a fallback for errors", selectors: [{kind: json, expr: "$.data"}]}
        price: {default: "do not use this instead of the failed bind"}
        missing: {default: "", selectors: [{kind: css, expr: "h2::text"}]}
      binds:
        price: {kind: pipeline, from: "$binds.cost", transforms: [{kind: trim}]}
        cost: {kind: pipeline, from: "$fields.raw", transforms: [{kind: trim}]}
        label: {kind: pipeline, from: "$fields.title", transforms: [{kind: uppercase}]}
  edges:
    - from: index
      kind: item
      each: "$fields.names"
      fn: save
      vals:
        code: {from: "$item.text"}
        source: {from: "$fields.raw"}
item:
  schema:
    fields:
      code: {type: string}
      price: {type: string, rules: [required]}
      source: {type: string, rules: [required]}
      label: {type: string}
      missing: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let rules = Engine::new().with_rules(config);
    let result = rules
        .preview_response(page("<h1>Books</h1><li>A</li><li>B</li>"))
        .await
        .unwrap();
    assert!(!result.fields.contains_key("raw"));
    assert_eq!(result.matches["raw"][0].kind, "error");
    assert!(
        result.errors.iter().any(|e| e.stage == "fields"
            && e.field.as_deref() == Some("raw")
            && e.index == Some(0))
    );
    assert_eq!(result.fields["missing"], "");
    assert_eq!(result.binds["label"], "BOOKS");
    assert!(!result.binds.contains_key("price"));
    assert_eq!(result.edges[0].count, 2);
    assert_eq!(
        result.errors.iter().filter(|e| e.stage == "fields").count(),
        1
    );
    assert!(
        result
            .errors
            .iter()
            .any(|e| e.field.as_deref() == Some("cost")
                && e.depends.as_deref() == Some("$fields.raw"))
    );
    assert!(
        result
            .errors
            .iter()
            .any(|e| e.stage == "binds" && e.depends.as_deref() == Some("$binds.cost"))
    );
    for (index, code) in ["A", "B"].iter().enumerate() {
        assert_eq!(
            json!(result.items[index]),
            json!({"code": code, "label": "BOOKS", "missing":""})
        );
        let row = result
            .errors
            .iter()
            .filter(|e| e.index == Some(index))
            .collect::<Vec<_>>();
        assert_eq!(
            row.iter().filter(|e| e.depends.is_some()).count(),
            2,
            "{row:?}"
        );
        let failures = row
            .iter()
            .filter(|e| e.stage == "validate")
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), 1, "{row:?}");
        assert_eq!(failures[0].field.as_deref(), Some("missing"));
        assert_eq!(failures[0].message, "required");
        assert_eq!(failures[0].row, Some(index + 1));
        assert_eq!(failures[0].each.as_deref(), Some("$fields.names"));
    }
}

#[tokio::test]
async fn when_evaluates_only_decisive_predicates_and_matched_outputs() {
    let config = Config::from_yaml(
        r#"
spider:
  name: gated
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        rows: {selectors: [{kind: json, expr: "$.rows"}]}
        payload: {selectors: [{kind: json, expr: "$.payload"}]}
        page_only: {selectors: [{kind: json, from: $fields.payload, expr: "$.title"}]}
        meta: {selectors: [{kind: json, from: $item.raw, expr: "$.title"}]}
        skipped: {selectors: [{kind: json, from: $item.raw, expr: "$.id"}]}
      binds:
        label: {kind: pipeline, from: $fields.meta, transforms: [{kind: trim}]}
        header: {kind: pipeline, from: $fields.page_only}
  edges:
    - from: index
      kind: request
      each: $fields.rows
      when:
        all:
          - {from: $item.enabled, op: eq, value: true}
          - {from: $fields.skipped, op: present}
      request: {node: index, url: /skip, headers: {X-Label: "{binds.header}"}}
    - from: index
      kind: request
      each: $fields.rows
      when:
        any:
          - {from: $item.enabled, op: eq, value: false}
          - {from: $fields.skipped, op: present}
      request: {node: index, url: /allow}
    - from: index
      kind: request
      each: $fields.rows
      when: {from: $item.title, op: eq, value: {from: $binds.label}}
      request: {node: index, url: /match, vals: {title: {from: $binds.label}}}
"#,
    )
    .unwrap();
    let result = Engine::new()
        .with_rules(config)
        .preview_response(page(
            r#"{
        "rows":[
            {"enabled":false,"raw":"invalid"},
            {"enabled":false,"title":"B","raw":{"title":" B "}}
        ],
        "payload":"invalid"
    }"#,
        ))
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.edges[0].matched, Some(false));
    assert_eq!(result.edges[1].count, 2);
    assert_eq!(result.edges[2].count, 1);
    assert_eq!(result.requests[2].vals["title"], "B");
    assert_eq!(result.requests[2].vals["idx"], 2);
    for key in ["payload", "page_only", "skipped"] {
        assert!(!result.matches.contains_key(key), "{key}");
    }
    assert!(!result.binds.contains_key("header"));
    assert_eq!(result.matches["meta"].len(), 1);
    assert_eq!(result.matches["meta"][0].row, Some(2));
}

#[tokio::test]
async fn unresolved_predicates_are_not_absent_and_do_not_block_decidable_groups() {
    let config = Config::from_yaml(r#"
spider:
  name: conditions
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        broken: {selectors: [{kind: json, expr: "$.broken"}]}
        title: {default: "Books"}
        empty: {default: ""}
  edges:
    - from: index
      kind: request
      when: {any: [{from: $fields.broken, op: absent}, {from: $fields.title, op: present}]}
      request: {node: index, url: "/one"}
    - from: index
      kind: request
      when: {all: [{from: $fields.broken, op: present}, {from: $fields.empty, op: present}]}
      request: {node: index, url: "/two"}
    - from: index
      kind: request
      when: {from: $fields.broken, op: absent}
      request: {node: index, url: "/three"}
    - from: index
      kind: request
      when: {any: [{from: $fields.empty, op: present}, {from: $fields.broken, op: present}]}
      request: {node: index, url: "/four"}
    - from: index
      kind: request
      when: {all: [{from: $fields.title, op: present}, {from: $fields.title, op: eq, value: {from: $fields.broken}}]}
      request: {node: index, url: "/five"}
    - from: index
      kind: request
      request: {node: index, url: "/six", headers: {X-Price: "{fields.broken}"}}
    - from: index
      kind: request
      request: {node: index, url: "/seven", vals: {price: {from: $fields.broken}}}
    - from: index
      kind: request
      when: {from: $fields.empty, op: absent}
      request: {node: index, url: "/eight"}
"#).unwrap();
    let rules = Engine::new().with_rules(config);
    let result = rules.preview_response(page("<html></html>")).await.unwrap();
    assert_eq!(
        result
            .edges
            .iter()
            .map(|edge| edge.matched)
            .collect::<Vec<_>>(),
        [
            Some(true),
            Some(false),
            None,
            None,
            None,
            Some(true),
            Some(true),
            Some(true)
        ]
    );
    assert_eq!(result.requests.len(), 2, "{:?}", result.errors);
    assert_eq!(result.requests[0].url, "https://example.org/one");
    assert_eq!(result.requests[1].url, "https://example.org/eight");
    assert_eq!(
        result
            .errors
            .iter()
            .filter(|e| e.depends.as_deref() == Some("$fields.broken"))
            .count(),
        5
    );
}

struct Fetch(Arc<Mutex<Vec<String>>>);

impl downloader::Download for Fetch {
    async fn open(&self) -> Result<(), downloader::Error> {
        self.0.lock().unwrap().push("open".into());
        Ok(())
    }
    async fn close(&self) -> Result<(), downloader::Error> {
        self.0.lock().unwrap().push("close".into());
        Ok(())
    }
    fn fetch(
        &self,
        request: Request,
    ) -> impl futures_util::Stream<Item = Result<Response, downloader::Error>> + Send {
        futures_util::stream::once(async move {
            self.0.lock().unwrap().push(request.node_key().into());
            let body = match request.node_key() {
                "index" => r#"<a href="/detail">001</a><a href="/skip">002</a>"#,
                _ => "<h1>Fund</h1>",
            };
            Ok(Response::new(request, StatusCode(200), body))
        })
    }
}

struct Edit;
#[async_trait]
impl Middleware for Edit {
    fn preview(&self, hook: &str, spec: &Spec) -> bool {
        hook == "before_parse" && spec.key.as_deref() == Some("enabled")
    }

    async fn before_parse(
        &self,
        mut response: Response,
        spec: &Spec,
    ) -> Result<Next<Response>, middleware::Error> {
        assert_eq!(spec.key.as_deref(), Some("enabled"));
        response.vals.insert("source".into(), json!("preview"));
        Ok(Next::Continue(response))
    }
}

struct Production;
#[async_trait]
impl Middleware for Production {
    async fn before_download(
        &self,
        _: Request,
        _: &Spec,
    ) -> Result<Next<Request>, middleware::Error> {
        panic!("production middleware must not run")
    }
}

#[tokio::test]
async fn one_fetch_per_preview_without_queue_dedup_or_store() {
    let config = Config::from_yaml(
        r#"
spider:
  name: funds
  allowed_domains: [example.org]
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        links: {selectors: [{kind: css, expr: "a"}]}
    detail:
      fields:
        title: {selectors: [{kind: css, expr: "h1::text"}]}
  edges:
    - from: index
      kind: request
      each: $fields.links
      request:
        node: detail
        url: {from: $item.attrs.href}
        allow_url_pattern: ["/detail$"]
        vals:
          code: {from: $item.text}
        middlewares:
          - {name: dedup, hook: before_scheduler, args: {key: ["$request.url"]}}
    - from: detail
      kind: item
      vals:
        code: {from: $vals.code}
        source: {from: $vals.source}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
      code: {type: string}
      source: {type: string}
"#,
    )
    .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut rules = Engine::new()
        .with_rules(config)
        .with_store(())
        .with_scheduler(())
        .with_middleware("production", Production)
        .with_middleware("edit", Edit)
        .with_downloader(Fetch(calls.clone()));
    let request = Request::new("https://example.org/")
        .unwrap()
        .with_middleware(Spec::new("production").hook("before_download"))
        .with_middleware(Spec::new("edit").hook("before_parse").key("enabled"))
        .with_middleware(Spec::new("edit").hook("before_parse").key("disabled"));
    for _ in 0..2 {
        let mut list = rules.preview(request.clone()).await.unwrap();
        assert!(list.errors.is_empty(), "{:?}", list.errors);
        assert_eq!(list.matches["links"][0].count, 2);
        assert_eq!((list.edges[0].count, list.edges[0].filtered), (1, 1));
        let detail = rules.preview(list.requests.pop().unwrap()).await.unwrap();
        assert!(detail.errors.is_empty(), "{:?}", detail.errors);
        assert_eq!(
            json!(detail.items[0]),
            json!({"code":"001","source":"preview","title":"Fund"})
        );
    }
    assert_eq!(
        *calls.lock().unwrap(),
        ["open", "index", "close", "open", "detail", "close"].repeat(2)
    );
    let denied = rules
        .preview(Request::new("https://elsewhere.org/").unwrap())
        .await
        .unwrap();
    assert!(denied.response.is_none());
    assert_eq!(calls.lock().unwrap().len(), 12);
    let raw = Response::new(request, StatusCode(503), "unavailable");
    let result = rules.preview_response(raw).await.unwrap();
    assert_eq!(result.response.unwrap().status, StatusCode(503));
    assert_eq!(result.errors[0].stage, "after_download");
    assert!(result.matches.is_empty());
    assert!(result.edges.is_empty());
    assert_eq!(calls.lock().unwrap().len(), 12);
}

#[macros::harbor]
struct RulesSpider;

#[macros::harbor]
impl RulesSpider {
    fn name(&self) -> &str {
        "rules"
    }
}

struct Count(Arc<std::sync::atomic::AtomicUsize>);

#[async_trait]
impl Middleware for Count {
    async fn before_download(
        &self,
        request: Request,
        _: &Spec,
    ) -> Result<Next<Request>, middleware::Error> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Next::Continue(request))
    }
}

#[tokio::test]
async fn preview_does_not_claim_urls_or_change_the_production_registry() {
    let config = Config::from_yaml(
        r#"
spider:
  name: rules
  topic: funds
  start:
    - node: index
      url: https://example.org/
      middlewares: [{name: count, hook: before_download}]
graph:
  nodes:
    index: {}
    detail: {}
  edges:
    - from: index
      kind: request
      request:
        node: detail
        url: "/detail"
        middlewares:
          - {name: dedup, hook: before_scheduler, args: {key: ["$request.url"]}}
"#,
    )
    .unwrap();
    let mut start = config
        .initial_requests("demo", config.next_trace_id(), Default::default())
        .unwrap()
        .remove(0);
    start.vals.insert("topic".into(), json!("stale"));
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut rules = Engine::new()
        .with_rules(config)
        .with_topic("fallback")
        .with_middleware("count", Count(count.clone()))
        .with_downloader(Fetch(calls.clone()))
        .with_spider(RulesSpider::new());
    let preview = rules.preview(start).await.unwrap();
    assert!(preview.errors.is_empty(), "{:?}", preview.errors);
    assert_eq!(preview.requests[0].vals["topic"], "funds");
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(*calls.lock().unwrap(), ["open", "index", "close"]);

    let mut engine = rules.build();
    engine.idle().await.unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(engine.scheduler().done_len(), 2);
    assert_eq!(
        *calls.lock().unwrap(),
        ["open", "index", "close", "open", "index", "detail", "close"]
    );
}

#[tokio::test]
async fn failed_each_does_not_create_a_row_or_block_an_independent_request() {
    let config = Config::from_yaml(
        r#"
spider:
  name: rows
  start: [{node: index, url: https://example.org/}]
graph:
  nodes:
    index:
      fields:
        broken: {selectors: [{kind: json, expr: "$.rows"}]}
        title: {default: ""}
      middlewares: [{name: validate, hook: before_item, skip: true}]
  edges:
    - {from: index, kind: item, each: "$fields.broken"}
    - {from: index, kind: request, request: {node: index, url: "/next"}}
item:
  schema:
    fields:
      title: {type: string, rules: [required]}
"#,
    )
    .unwrap();
    let rules = Engine::new().with_rules(config).with_downloader(());
    let preview = rules.preview_response(page("<html></html>")).await.unwrap();
    assert!(preview.items.is_empty());
    assert_eq!(preview.requests.len(), 1);
    assert_eq!((preview.edges[0].count, preview.edges[1].count), (0, 1));
    assert_eq!(preview.errors.len(), 2, "{:?}", preview.errors);
    assert_eq!(preview.errors[1].depends.as_deref(), Some("$fields.broken"));
    assert_eq!(preview.errors[1].each.as_deref(), Some("$fields.broken"));
    assert_eq!(preview.errors[1].row, None);

    // A valid row is retained without required errors when validation is skipped.
    let preview = rules
        .preview_response(page(r#"{"rows":[{"id":1}]}"#))
        .await
        .unwrap();
    assert!(preview.errors.is_empty(), "{:?}", preview.errors);
    assert_eq!(preview.items.len(), 1);
    assert_eq!(preview.items[0]["title"], "");
}
