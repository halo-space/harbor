use halo::harbor::item::{Item as _, Values};
use halo::harbor::net::StatusCode;
use halo::harbor::{Payload, Request, Response};

#[test]
fn page_links_resolve_against_the_final_url_and_follow_inherits_context() {
    let mut request = Request::new("https://example.com/")
        .unwrap()
        .with_val("source", "list");
    request.task_id = "books".into();
    request.trace_id = "trace-1".into();
    let mut response = Response::new(request, StatusCode(200), "");
    response.url = "https://example.com/books/list/".into();

    let link = "../detail/1";
    assert!(Request::new(link).is_err());
    let url = response.url_join(link).unwrap();
    assert_eq!(url, "https://example.com/books/detail/1");
    let independent = Request::new(&url).unwrap();
    assert!(independent.task_id.is_empty());
    assert!(independent.trace_id.is_empty());
    assert!(independent.vals.is_empty());

    let next = response.follow(link).unwrap();
    assert_eq!(next.url, url);
    assert_eq!(next.task_id, "books");
    assert_eq!(next.trace_id, "trace-1");
    assert_eq!(next.vals["source"], "list");
    let payload = Payload::new().requests(vec![next]);
    assert_eq!(payload.requests[0].url, url);
}

#[test]
fn follow_omits_range_and_conditions_but_keeps_same_origin_headers() {
    let headers = [
        ("Range", "bytes=0-31"),
        ("If-Range", "etag"),
        ("If-Match", "*"),
        ("If-None-Match", "etag"),
        ("If-Modified-Since", "Wed, 21 Oct 2015 07:28:00 GMT"),
        ("If-Unmodified-Since", "Wed, 21 Oct 2015 07:28:00 GMT"),
    ];
    let mut request = Request::new("https://example.com/list")
        .unwrap()
        .with_header("Accept-Language", "zh-CN")
        .unwrap();
    for (name, value) in headers {
        request = request.with_header(name, value).unwrap();
    }
    let response = Response::new(request, StatusCode(206), "");
    let detail = response.follow("/detail").unwrap();
    for (name, value) in headers {
        assert_eq!(response.request.headers.get(name).unwrap(), value);
        assert!(detail.headers.get(name).is_none());
    }
    assert_eq!(detail.headers.get("accept-language").unwrap(), "zh-CN");
    let partial = detail.with_header("range", "bytes=32-63").unwrap();
    assert_eq!(partial.headers.get("range").unwrap(), "bytes=32-63");
}

#[derive(Debug, serde::Deserialize, serde::Serialize, macros::Item)]
#[serde(deny_unknown_fields)]
struct Article {
    title: String,
    #[serde(skip)]
    state: halo::harbor::item::State,
}

#[test]
fn public_api_supports_the_item_macro_contract() {
    let mut item = Article::from_values(Values::from([(
        "title".to_string(),
        serde_json::Value::from("Rust"),
    )]))
    .unwrap();

    assert_eq!(item.title, "Rust");
    assert_eq!(item.state().id(), "");
    *item.id_mut() = "item-1".to_string();
    assert_eq!(item.id(), "item-1");
}
