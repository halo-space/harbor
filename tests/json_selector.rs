use futures_util::StreamExt;
use std::collections::HashSet;

use halo::harbor::downloader::{Download, http::Http};
use halo::harbor::{net, selector};
use serde_json::Value;

const EASTMONEY_URL: &str = concat!(
    "https://push2.eastmoney.com/api/qt/ulist/get?fltt=2",
    "&secids=1.601398,1.600036,1.600030,1.601318,0.300059,1.600705",
    "&fields=f12,f14&np=1&pn=1&pz=6",
);

#[tokio::test]
#[ignore = "requires the public EastMoney service"]
async fn eastmoney_json_selector_smoke() {
    let mut request = net::Request::new(EASTMONEY_URL)
        .unwrap()
        .with_max_body_bytes(1024 * 1024);
    request.timeout = Some(10_000);
    let response = Http::new()
        .fetch(request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();

    assert!((200..300).contains(&response.status.0));
    assert!(
        response
            .headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("application/json"))
    );

    let document: Value = response.json().unwrap();
    assert_eq!(document["rc"], Value::from(0));

    let rows = selector::json::select(&document, "$.data.diff[*]").unwrap();
    assert!(!rows.is_empty());
    assert_eq!(document["data"]["total"], Value::from(rows.len()));
    assert!(rows.iter().all(|row| {
        row["f12"].as_str().is_some_and(|value| !value.is_empty())
            && row["f14"].as_str().is_some_and(|value| !value.is_empty())
    }));

    let codes = selector::json::select(&document, "$.data.diff[*].f12")
        .unwrap()
        .into_iter()
        .filter_map(Value::as_str)
        .collect::<HashSet<_>>();
    let expected = HashSet::from(["601398", "600036", "600030", "601318", "300059", "600705"]);
    assert_eq!(codes, expected);
    assert_eq!(rows.len(), expected.len());
    println!(
        "EastMoney HTTP {}: {} quotes",
        response.status.0,
        rows.len()
    );
    for row in rows {
        println!("{} {}", row["f12"], row["f14"]);
    }
}
