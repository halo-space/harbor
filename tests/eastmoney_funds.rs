use futures_util::StreamExt;
#[cfg(feature = "browser")]
use std::collections::HashMap;
#[cfg(feature = "browser")]
use std::path::PathBuf;

use halo::harbor::downloader::{Download, http::Http};
use halo::harbor::net::{Body, Method, Request};
#[cfg(feature = "browser")]
use halo::harbor::{
    Error, Memory, Spider, Tx,
    config::Config,
    downloader::{Downloader, browser::Browser},
    engine,
    item::{Jsonl, Map},
    net::Mode,
    selector,
};
use serde_json::Value;

#[tokio::test]
#[ignore = "requires the public EastMoney service"]
async fn eastmoney_css_and_xpath_match_the_same_fund_rows() {
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: fund_profile
  start: [{node: index, url: "https://fundf10.eastmoney.com/jbgk_002910.html"}]
graph:
  nodes:
    index:
      fields:
        css: {selectors: [{kind: css, expr: "table.info tr > td:first-of-type::text"}]}
        xpath: {selectors: [{kind: xpath, expr: "//table[contains(@class,'info')]//tr/td[1]"}]}
        manager: {selectors: [{kind: xpath, expr: "//th[normalize-space(.)='基金经理人']/following-sibling::td[1]/a/@href"}]}
"#,
    )
    .unwrap();
    let request = config
        .initial_requests("funds", config.next_trace_id(), Default::default())
        .unwrap()
        .remove(0);
    let result = halo::harbor::engine::Engine::new()
        .with_rules(config)
        .preview(request)
        .await
        .unwrap();
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let response = result.response.unwrap();
    assert_eq!(response.status.0, 200);
    // Use the actual row structure as the reference, not a fixed row count.
    let soup = response.css().unwrap();
    let expected: Vec<_> = soup
        .select("table.info tr")
        .unwrap()
        .into_iter()
        .filter_map(|row| {
            row.children()
                .find(|c| c.name() == Some("td"))
                .map(|c| c.text())
        })
        .collect();
    assert!(expected.len() > 1);
    assert_eq!(result.fields["css"], serde_json::json!(expected));
    assert_eq!(result.fields["xpath"], result.fields["css"]);
    assert!(
        result.fields["manager"]
            .as_str()
            .is_some_and(|url| url.contains("/manager/"))
    );
}

#[cfg(feature = "browser")]
struct EastMoneySpider {
    tx: Tx,
}

#[cfg(feature = "browser")]
impl Spider for EastMoneySpider {
    type Item = Map;

    fn name(&self) -> &str {
        "eastmoney-fund-daily-test"
    }

    fn tx(&self) -> &Tx {
        &self.tx
    }

    async fn index(&self, _response: halo::harbor::net::Response) -> Result<(), Error> {
        Ok(())
    }

    async fn item(&self, item: Map) -> Result<(), Error> {
        self.tx.item(vec![item]).await
    }
}

#[cfg(feature = "browser")]
#[tokio::test]
#[ignore = "requires the public EastMoney service"]
async fn eastmoney_fund_rules_fetch_ranking_and_overview() {
    let rules_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/rules-eastmoney-funds-daily.yaml");
    let rules = Config::load(rules_path).await.unwrap();
    let mut requests = rules
        .initial_requests("eastmoney-test", "eastmoney-trace", HashMap::new())
        .unwrap();
    let ranking_request = requests.remove(0);

    let http = Http::new();
    http.open().await.unwrap();

    let ranking_response = http
        .fetch(ranking_request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ranking_response.status.0, 200);
    assert!(ranking_response.text().unwrap().contains("rankData"));

    let codes = selector::regex::select(&ranking_response, r"([0-9]{6}),").unwrap();
    assert!(
        !codes.is_empty(),
        "ranking response did not contain fund codes"
    );

    verify_daily_runs(&rules, ranking_response.text().unwrap().as_ref()).await;
    let preview = engine::Engine::new()
        .with_rules(rules)
        .preview_response(ranking_response)
        .await
        .unwrap();
    assert!(preview.errors.is_empty(), "{:?}", preview.errors);
    let rows = preview.fields["funds"].as_array().unwrap();
    assert!(!rows.is_empty());
    assert_eq!(preview.items.len(), rows.len());
    assert_eq!(preview.requests.len(), 1 + rows.len() * 3);
    assert_eq!(preview.requests[0].vals["page"], 2);
    assert!(!preview.requests[0].vals.contains_key("idx"));
    for (index, (row, item)) in rows.iter().zip(&preview.items).enumerate() {
        let code_match = &preview.matches["fund_code"][index];
        assert_eq!(code_match.each.as_deref(), Some("$fields.funds"));
        assert_eq!(code_match.row, Some(index + 1));
        let mut cols = row.as_str().unwrap().split(',');
        let code = cols.next().unwrap();
        assert_eq!(item["fund_code"], code);
        assert_eq!(item["fund_name"], cols.next().unwrap());
        for (branch, prefix) in ["jbgk", "ccmx", "hytz"].iter().enumerate() {
            let request = &preview.requests[1 + branch * rows.len() + index];
            assert_eq!(request.vals["idx"], index + 1);
            assert_eq!(request.vals["fund_code"], code);
            assert!(request.url.ends_with(&format!("/{prefix}_{code}.html")));
        }
    }
    let overview_url = &preview.requests[1].url;
    let overview_response = http
        .fetch(Request::new(overview_url.clone()).unwrap())
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(overview_response.status.0, 200);
    assert!(overview_response.text().unwrap().contains("基金全称"));

    http.close().await.unwrap();
}

#[cfg(feature = "browser")]
async fn verify_daily_runs(rules: &Config, body: &str) {
    use halo::harbor::{
        middleware::{Spec, dedup},
        net::{Response, StatusCode},
    };
    let key = dedup::Config::from_spec(
        &Spec::new("dedup")
            .hook("before_scheduler")
            .args(serde_json::json!({"key": ["$vals.business_date", "$request.url"], "ttl": -1})),
    )
    .unwrap();
    let engine = engine::Engine::new().with_rules(rules.clone());
    let mut first = HashMap::new();
    for (trace, date) in [
        ("first", "2026-11-06"),
        ("rerun", "2026-11-06"),
        ("next", "2026-11-07"),
    ] {
        let params = HashMap::from([("business_date".to_owned(), Value::from(date))]);
        let request = rules
            .initial_requests("daily", trace, params)
            .unwrap()
            .remove(0);
        let result = engine
            .preview_response(Response::new(request, StatusCode(200), body.to_owned()))
            .await
            .unwrap();
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        assert!(!result.items.is_empty());
        let details = &result.requests[1..];
        assert_eq!(details.len(), result.items.len() * 3);
        for detail in details {
            assert_eq!(detail.vals["business_date"], date);
            assert!(detail.middlewares.iter().all(|m| m.name != "dedup"));
            let fingerprint = key.fingerprint(detail).unwrap().unwrap();
            if trace == "first" {
                first.insert(detail.url.clone(), fingerprint);
            } else {
                assert_eq!(first[&detail.url] == fingerprint, trace == "rerun");
            }
        }
        assert_eq!(first.len(), details.len());
    }
}

#[cfg(feature = "browser")]
#[tokio::test]
async fn daily_details_can_be_collected_again_on_the_next_business_day() {
    let rules =
        Config::from_yaml(include_str!("../examples/rules-eastmoney-funds-daily.yaml")).unwrap();
    verify_daily_runs(
        &rules,
        r#"var rankData = {datas:["002910,基金A,","021179,基金B,"]};"#,
    )
    .await;
}

#[cfg(feature = "browser")]
#[tokio::test]
async fn history_emits_one_item_per_date_and_paginates_only_the_list() {
    use halo::harbor::net::{Response, StatusCode};
    let rules = Config::from_yaml(include_str!(
        "../examples/rules-eastmoney-funds-history.yaml"
    ))
    .unwrap();
    let request = rules
        .initial_requests("eastmoney", "history", Default::default())
        .unwrap()
        .remove(0);
    let engine = engine::Engine::new().with_rules(rules);
    let list = engine
        .preview_response(Response::new(
            request,
            StatusCode(200),
            r#"var rankData = {datas:["002910,基金A,","021179,基金B,"]};"#,
        ))
        .await
        .unwrap();
    assert!(list.errors.is_empty(), "{:?}", list.errors);
    assert_eq!(list.requests.len(), 3);
    assert_eq!(list.requests[0].vals["page"], 2);
    assert!(list.requests[1].url.ends_with("jjjz_002910.html"));
    assert!(list.requests[2].url.ends_with("jjjz_021179.html"));
    let detail = engine
        .preview_response(Response::new(
            list.requests[1].clone(),
            StatusCode(200),
            r#"<div id="jztable"><table class="lsjz"><tbody>
          <tr><td> 2026-05-04 </td><td>1.25
          </td><td> 1.3 </td><td>  2% </td></tr>
          <tr><td>2026-05-03</td><td></td><td>1.2</td></tr>
          <tr><td>2026-05-02</td><td>1.15</td></tr>
        </tbody></table></div>"#,
        ))
        .await
        .unwrap();
    assert!(detail.errors.is_empty(), "{:?}", detail.errors);
    assert_eq!(detail.items.len(), 3);
    assert_eq!(detail.items[0]["nav_date"], "2026-05-04");
    assert_eq!(detail.items[0]["unit_nav"], "1.25");
    assert_eq!(detail.items[0]["cumulative_nav"], "1.3");
    assert_eq!(detail.items[0]["daily_growth"], "2%");
    assert_eq!(detail.items[1]["unit_nav"], "");
    assert_eq!(detail.items[1]["cumulative_nav"], "1.2");
    assert_eq!(detail.items[2]["unit_nav"], "1.15");
    assert!(detail.items.iter().all(|row| row["fund_code"] == "002910"));
}

#[cfg(feature = "browser")]
#[tokio::test]
#[ignore = "requires the public EastMoney service and a local Chrome/Chromium"]
async fn eastmoney_fund_rules_run_full_graph() {
    let rules_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/rules-eastmoney-funds-daily.yaml");
    let rules = tokio::fs::read_to_string(rules_path).await.unwrap();
    let mut config = Config::from_yaml(&rules.replace("pn=50", "pn=1")).unwrap();
    // Bound the live crawl to two ranking pages even if the example changes.
    let mut pagers = 0;
    for edge in &mut config.graph.edges {
        let Some(request) = &mut edge.request else {
            continue;
        };
        if request.node == "ranking" {
            pagers += 1;
            edge.when = Some(
                serde_json::from_value(serde_json::json!({
                    "all": [edge.when.take().unwrap(), {"from":"$vals.page","op":"lte","value":1}]
                }))
                .unwrap(),
            );
        } else {
            request.transport.timeout = Some(15000);
        }
    }
    assert_eq!(pagers, 1);
    config.validate().unwrap();
    let output_dir =
        std::env::temp_dir().join(format!("harbor-eastmoney-full-{}", std::process::id()));
    let webdriver_url = std::env::var("WEBDRIVER_URL")
        .expect("WEBDRIVER_URL must point to a ChromeDriver for the Browser graph test");
    let browser = Browser::new().with_webdriver_url(webdriver_url);
    let downloader = Downloader::new().with_browser(browser);

    let mut engine = engine::Engine::new()
        .with_scheduler(
            Memory::new()
                .with_modes([Mode::Http, Mode::Browser])
                .unwrap(),
        )
        .with_downloader(downloader)
        .with_rules(config)
        .with_spider(|tx| EastMoneySpider { tx })
        .with_store(Jsonl::with_dir(&output_dir))
        .build()
        .with_concurrency(4);

    engine.idle().await.unwrap();

    assert_eq!(
        engine.scheduler().failed_len(),
        0,
        "{:?}",
        engine.scheduler().errors()
    );
    let trace_id = engine.scheduler().trace_ids().into_iter().next().unwrap();
    let stats = engine.scheduler().trace_stats(&trace_id);

    let ranking = stats
        .get("ranking")
        .unwrap_or_else(|| panic!("ranking stats missing: {stats:?}"));
    assert!(
        ranking.total >= 2,
        "pagination did not produce a second ranking Request: {stats:?}"
    );
    for node in ["ranking", "overview", "holdings", "industry"] {
        let counter = stats
            .get(node)
            .unwrap_or_else(|| panic!("node {node} stats missing: {stats:?}"));
        assert!(
            counter.total > 0,
            "node {node} produced no Request: {stats:?}"
        );
        assert_eq!(
            counter.done, counter.total,
            "node {node} did not finish: {stats:?}"
        );
    }
    let items = stats
        .get("items")
        .unwrap_or_else(|| panic!("items stats missing: {stats:?}"));
    assert!(
        items.done >= 8,
        "ranking and detail nodes did not all produce Items: {stats:?}"
    );

    tokio::fs::remove_dir_all(output_dir).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the public httpbin service"]
async fn real_http_keyword_post_round_trip() {
    let request = Request::new("https://httpbin.org/post")
        .unwrap()
        .with_method(Method::Post)
        .with_header("Content-Type", "application/json")
        .unwrap()
        .with_body(Body::Json(serde_json::json!({"query": "Rust"})));
    let response = Http::new()
        .fetch(request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status.0, 200);

    let document: Value = response.json().unwrap();
    assert_eq!(document["json"]["query"], "Rust");
    println!("real POST response: {}", document["json"]);
}
