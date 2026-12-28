use futures_util::StreamExt;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use halo::harbor::downloader::Download;
use halo::harbor::downloader::Downloader;
use halo::harbor::downloader::browser::Browser;
use halo::harbor::net::{Mode, Request, Resource, Response, Scroll};
use halo::harbor::{Error, engine};
use macros::harbor;

fn browser() -> Browser {
    let browser = Browser::new();
    match std::env::var("WEBDRIVER_URL") {
        Ok(url) => browser.with_webdriver_url(url),
        Err(_) => browser,
    }
}

fn local_page() -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut request = [0_u8; 4096];
        let _ = stream.read(&mut request);
        let body = r#"<!doctype html>
<html><body><div id="app">loading</div>
<script>setTimeout(() => document.querySelector('#app').textContent = 'rendered', 25)</script>
</body></html>"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
    });
    (format!("http://{address}/"), handle)
}

fn scroll_page() -> (String, thread::JoinHandle<()>) {
    serve_page(
        r#"<!doctype html>
<html><body><div style="height: 2000px"></div>
<script>
window.addEventListener('scroll', () => {
  if (!document.querySelector('#loaded')) {
    const node = document.createElement('div');
    node.id = 'loaded';
    node.textContent = 'loaded-after-scroll';
    document.body.appendChild(node);
  }
});
</script></body></html>"#,
    )
}

fn serve_page(body: &'static str) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut request = [0_u8; 4096];
        let _ = stream.read(&mut request);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
    });
    (format!("http://{address}/"), handle)
}

fn hybrid_pages() -> (String, String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).unwrap_or_default();
            let request = String::from_utf8_lossy(&request[..size]);
            let (content_type, body) = if request.starts_with("GET /browser ") {
                (
                    "text/html",
                    r#"<!doctype html>
<html><body><div id="app">loading</div>
<script>document.querySelector('#app').textContent = 'browser-rendered'</script>
</body></html>"#,
                )
            } else {
                ("text/plain", "http-response")
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (
        format!("http://{address}/http"),
        format!("http://{address}/browser"),
        handle,
    )
}

fn cookie_page() -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let mut cookie_requests = 0;
        while cookie_requests < 2 {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).unwrap_or_default();
            let request = String::from_utf8_lossy(&request[..size]);
            if !request.starts_with("GET /cookie ") {
                let response =
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(response.as_bytes());
                continue;
            }
            let index = cookie_requests;
            cookie_requests += 1;
            let cookie_reused = request
                .lines()
                .any(|line| line.eq_ignore_ascii_case("Cookie: session=one"));
            let (headers, body) = if index == 0 {
                ("Set-Cookie: session=one; Path=/\r\n", "cookie-set")
            } else if cookie_reused {
                ("", "cookie-reused")
            } else {
                ("", "cookie-missing")
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (format!("http://{address}/cookie"), handle)
}

type TestPages = (
    String,
    Arc<Mutex<Vec<String>>>,
    mpsc::Sender<()>,
    thread::JoinHandle<()>,
);

const RESOURCES: &str = r#"<!doctype html><html><head>
<link rel="stylesheet" href="/assets/style">
</head><body><script src="/assets/script"></script></body></html>"#;

// Wait for actual network completion or a blocked resource, not an arbitrary sleep.
const SCRIPT: &str = r#"
const image = new Image();
image.src = '/assets/picture';
const font = new FontFace('test', 'url(/assets/font)');
const audio = new Audio();
const media = new Promise(resolve => {
    audio.onloadedmetadata = audio.onerror = resolve;
    audio.preload = 'auto';
    audio.src = '/assets/sound';
});
const xhr = new Promise(resolve => {
    const req = new XMLHttpRequest();
    req.onload = () => resolve(req.responseText);
    req.open('GET', '/assets/xhr');
    req.send();
});
Promise.all([
    fetch('/assets/data.png').then(r => r.text()), xhr,
    image.decode().catch(() => {}), font.load().catch(() => {}), media
]).then(([data, text]) => {
    sessionStorage.visits = Number(sessionStorage.visits || 0) + 1;
    document.body.textContent = data + '-' + text + '-' + sessionStorage.visits;
    document.body.id = 'ready';
});
"#;

fn test_pages() -> TestPages {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = requests.clone();
    let (stop, stopped) = mpsc::channel();
    let handle = thread::spawn(move || {
        loop {
            if !matches!(stopped.try_recv(), Err(mpsc::TryRecvError::Empty)) {
                return;
            }
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            let mut request = [0_u8; 4096];
            let size = stream.read(&mut request).unwrap_or_default();
            if size == 0 {
                continue;
            }
            let request = String::from_utf8_lossy(&request[..size]).into_owned();
            let path = request.split_whitespace().nth(1).unwrap_or_default();
            if path.starts_with("/assets/") {
                captured.lock().unwrap().push(request.clone());
            }
            let reply = match path {
                "/assets/page" => Some(("200 OK", "Content-Type: text/html", RESOURCES)),
                "/assets/script" => Some(("200 OK", "Content-Type: text/javascript", SCRIPT)),
                "/assets/data.png" => Some(("200 OK", "Content-Type: text/plain", "fetch")),
                "/assets/xhr" => Some(("200 OK", "Content-Type: text/plain", "xhr")),
                "/assets/style" => {
                    Some(("200 OK", "Content-Type: text/css", "body { color: red }"))
                }
                "/assets/picture" => Some((
                    "200 OK",
                    "Content-Type: image/svg+xml",
                    r#"<svg xmlns="http://www.w3.org/2000/svg" width="1" height="1"/>"#,
                )),
                "/assets/font" | "/assets/sound" => Some((
                    "204 No Content",
                    "Content-Type: application/octet-stream",
                    "",
                )),
                "/session" => Some((
                    "200 OK",
                    "Set-Cookie: saved=original; Path=/; HttpOnly",
                    "ready",
                )),
                "/start" => Some(("302 Found", "Location: /middle", "")),
                "/middle" => Some(("302 Found", "Location: /main", "")),
                "/main" => Some((
                    "200 OK",
                    "X-Document: main\r\nContent-Type: text/html; charset=gbk",
                    "<h1>&#20013;&#25991;</h1><iframe src='/frame'></iframe>",
                )),
                "/frame" => Some(("404 Not Found", "X-Document: frame", "frame")),
                _ => None,
            };
            if let Some((status, headers, body)) = reply {
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\n{headers}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                continue;
            }
            let is_page = request.starts_with("GET /cookie");
            captured.lock().unwrap().push(request);
            let (status, body) = if is_page {
                ("200 OK", "cookie-isolated")
            } else {
                ("404 Not Found", "")
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (format!("http://{address}/cookie"), requests, stop, handle)
}

fn cross_origin_redirect_pages() -> (String, TcpListener, thread::JoinHandle<()>) {
    let target_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let target_address = target_listener.local_addr().unwrap();
    target_listener.set_nonblocking(true).unwrap();
    let source_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let source_address = source_listener.local_addr().unwrap();
    let target_url = format!("http://{target_address}/target");
    let source = thread::spawn(move || {
        let Ok((mut stream, _)) = source_listener.accept() else {
            return;
        };
        let mut request = [0_u8; 4096];
        let _ = stream.read(&mut request);
        let response = format!(
            "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let _ = stream.write_all(response.as_bytes());
    });
    (
        format!("http://{source_address}/source"),
        target_listener,
        source,
    )
}

#[harbor]
struct HybridSpider {
    http_url: String,
    browser_url: String,
    responses: Arc<Mutex<Vec<(Mode, u16, String)>>>,
}

#[harbor]
impl HybridSpider {
    fn name(&self) -> &str {
        "browser-hybrid"
    }

    async fn start(&self) -> Result<(), Error> {
        let http = Request::new(self.http_url.clone())
            .map_err(Error::Net)?
            .with_mode(Mode::Http)
            .with_node(Self::index);
        let browser = Request::new(self.browser_url.clone())
            .map_err(Error::Net)?
            .with_mode(Mode::Browser)
            .with_wait_selector("#app")
            .with_node(Self::index);
        self.tx.request(vec![http, browser]).await
    }

    async fn index(&self, response: Response) -> Result<(), Error> {
        self.responses.lock().unwrap().push((
            response.request.mode.clone(),
            response.status.0,
            String::from_utf8_lossy(response.body()).into_owned(),
        ));
        Ok(())
    }
}

#[tokio::test]
async fn browser_returns_rendered_dom_when_enabled() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }

    let (url, server) = local_page();
    let browser = browser();
    browser.open().await.unwrap();

    let request = Request::new(url.clone())
        .unwrap()
        .with_mode(Mode::Browser)
        .with_wait_selector("#app");
    let response = browser
        .fetch(request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();

    assert_eq!(response.status.0, 200);
    assert!(
        response
            .body()
            .windows(b"rendered".len())
            .any(|window| window == b"rendered")
    );

    browser.close().await.unwrap();
    let error = browser
        .fetch(Request::new(url).unwrap().with_mode(Mode::Browser))
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error,
        halo::harbor::downloader::Error::InvalidConfig(message) if message.contains("not open")
    ));
    server.join().unwrap();
}

#[tokio::test]
async fn browser_scrolls_until_the_page_stops_growing() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }

    let (url, server) = scroll_page();
    let browser = browser();
    browser.open().await.unwrap();

    let request = Request::new(url)
        .unwrap()
        .with_mode(Mode::Browser)
        .with_scroll(Scroll {
            key: None,
            max_rounds: 4,
            wait_ms: 100,
            stable_rounds: 2,
        });
    let mut pages = browser.fetch(request).boxed();
    let initial = pages.next().await.unwrap().unwrap();
    assert!(initial.css().unwrap().find("#loaded").unwrap().is_none());
    // The first scroll grows the page. Both stable renders are still delivered.
    for _ in 0..3 {
        let response = pages.next().await.unwrap().unwrap();
        assert_eq!(
            response
                .css()
                .unwrap()
                .find("#loaded")
                .unwrap()
                .unwrap()
                .text(),
            "loaded-after-scroll"
        );
    }
    assert!(pages.next().await.is_none());
    drop(pages);
    browser.close().await.unwrap();
    server.join().unwrap();
}

#[tokio::test]
async fn browser_preview_stops_on_seen_keys_not_height_or_unrelated_dom_changes() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }
    // Reuse a single DOM node at fixed document height. The counter changes every round.
    let (url, server) = serve_page(
        r#"<!doctype html>
<body style="height:3000px"><article>A</article><span>0</span>
<script>
let round = 0;
const rows = ['A', 'B', 'A', 'C', 'B', 'A', 'too far'];
window.addEventListener('scroll', () => {
  if (window.scrollY === 0) return;
  document.querySelector('article').textContent = rows[++round];
  document.querySelector('span').textContent = round;
  window.scrollTo(0, 0);
});
</script></body>"#,
    );
    let config = halo::harbor::config::Config::from_yaml(
        r#"
spider:
  name: feeds
  start:
    - node: index
      url: https://example.org
      download_mode: browser
      scroll: {key: "$binds.ids", wait_ms: 150, stable_rounds: 2, max_rounds: 8}
graph:
  nodes:
    index:
      fields:
        code: {extractors: [{kind: css, expr: "article::text"}]}
        round: {extractors: [{kind: css, expr: "span::text"}]}
      binds:
        ids: {kind: pipeline, from: "$fields.code", transforms: [{kind: trim}]}
  edges: []
"#,
    )
    .unwrap();
    let mut start = config
        .initial_requests("feeds", config.next_trace_id(), Default::default())
        .unwrap()
        .pop()
        .unwrap();
    start.url = url;
    let preview = engine::Engine::new()
        .with_rules(config)
        .with_downloader(browser())
        .preview(start)
        .await
        .unwrap();
    server.join().unwrap();
    assert!(preview.errors.is_empty(), "{:?}", preview.errors);
    assert_eq!(preview.fields["round"], "5");
    assert_eq!(preview.binds["ids"], "A");
}

#[tokio::test]
async fn engine_routes_http_and_browser_requests_together() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }

    let (http_url, browser_url, server) = hybrid_pages();
    let responses = Arc::new(Mutex::new(Vec::new()));
    let browser = browser()
        .with_idle_timeout(Duration::from_secs(30))
        .unwrap();
    let downloader = Downloader::new().with_browser(browser);
    let scheduler = halo::harbor::Memory::new()
        .with_modes([Mode::Http, Mode::Browser])
        .unwrap();
    let mut engine = engine::Engine::new()
        .with_scheduler(scheduler)
        .with_downloader(downloader)
        .with_spider(HybridSpider::new(http_url, browser_url, responses.clone()))
        .build();

    engine.idle().await.unwrap();
    server.join().unwrap();

    let mut responses = responses.lock().unwrap().clone();
    responses.sort_by_key(|(mode, _, _)| matches!(mode, Mode::Browser));
    assert_eq!(responses.len(), 2);
    assert_eq!(responses[0].0, Mode::Http);
    assert_eq!(responses[0].1, 200);
    assert!(responses[0].2.contains("http-response"));
    assert_eq!(responses[1].0, Mode::Browser);
    assert_eq!(responses[1].1, 200);
    assert!(responses[1].2.contains("browser-rendered"));
}

#[tokio::test]
async fn browser_reuses_session_cookies_between_requests() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }

    let (url, server) = cookie_page();
    let browser = browser();
    browser.open().await.unwrap();

    let mut first = Request::new(url.clone()).unwrap().with_mode(Mode::Browser);
    first.task_id = "cookie-task".to_string();
    first.trace_id = "cookie-trace".to_string();
    let first_response = browser.fetch(first).boxed().next().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(first_response.body()).contains("cookie-set"));

    let mut second = Request::new(url).unwrap().with_mode(Mode::Browser);
    second.task_id = "cookie-task".to_string();
    second.trace_id = "cookie-trace".to_string();
    let response = browser.fetch(second).boxed().next().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(response.body()).contains("cookie-reused"));

    browser.close().await.unwrap();
    server.join().unwrap();
}

#[tokio::test]
async fn browser_request_cookie_does_not_persist_in_session() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }

    let (url, requests, stop, server) = test_pages();
    let browser = browser();
    browser.open().await.unwrap();

    let first = Request::new(url.clone())
        .unwrap()
        .with_mode(Mode::Browser)
        .with_cookie("request_only", "one")
        .unwrap();
    browser.fetch(first).boxed().next().await.unwrap().unwrap();

    let mut second = Request::new(url.replacen("/cookie", "/cookie2", 1))
        .unwrap()
        .with_mode(Mode::Browser);
    second.headers.try_set("Cache-Control", "no-cache").unwrap();
    browser.fetch(second).boxed().next().await.unwrap().unwrap();

    browser.close().await.unwrap();
    stop.send(()).unwrap();
    server.join().unwrap();

    let requests = requests.lock().unwrap().clone();
    let page_requests = requests
        .iter()
        .filter(|request| request.starts_with("GET /cookie"))
        .collect::<Vec<_>>();
    assert_eq!(page_requests.len(), 2, "requests: {requests:?}");
    assert!(page_requests[0].contains("Cookie: request_only=one"));
    let last = page_requests.last().unwrap();
    assert!(
        !last.contains("Cookie: request_only=one"),
        "all_requests: {requests:?}, page_requests: {page_requests:?}"
    );
}

#[tokio::test]
async fn explicit_cookie_temporarily_overrides_an_existing_session_cookie() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }
    let (url, requests, stop, server) = test_pages();
    let browser = browser();
    browser.open().await.unwrap();
    let start = Request::new(url.replace("/cookie", "/session"))
        .unwrap()
        .with_mode(Mode::Browser);
    browser.fetch(start).boxed().next().await.unwrap().unwrap();
    let page = || Request::new(url.clone()).unwrap().with_mode(Mode::Browser);
    let temporary = page()
        .with_cookie("saved", "temporary")
        .unwrap()
        .with_scroll(Scroll {
            wait_ms: 10_000,
            ..Scroll::default()
        });
    let mut pages = browser.fetch(temporary).boxed();
    pages.next().await.unwrap().unwrap();
    // Stop on the initial render. No next scroll or wait should be started.
    drop(pages);
    browser
        .fetch(page().with_timeout(3000))
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();
    browser.close().await.unwrap();
    stop.send(()).unwrap();
    server.join().unwrap();
    let requests = requests.lock().unwrap();
    let cookies: Vec<_> = requests
        .iter()
        .filter(|request| request.starts_with("GET /cookie"))
        .filter_map(|request| {
            request
                .lines()
                .find_map(|line| line.strip_prefix("Cookie: "))
        })
        .collect();
    assert_eq!(cookies, ["saved=temporary", "saved=original"]);
}

#[tokio::test]
async fn resource_filters_are_scoped_to_one_navigation_in_a_shared_session() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }
    let (url, requests, stop, server) = test_pages();
    let browser = browser();
    browser.open().await.unwrap();
    let page = Request::new(url.replace("/cookie", "/assets/page"))
        .unwrap()
        .with_mode(Mode::Browser)
        .with_wait_selector("#ready")
        .with_timeout(15_000);
    let mut visits = Vec::new();
    for request in [
        page.clone().with_block_resources([
            Resource::Image,
            Resource::Font,
            Resource::Media,
            Resource::Stylesheet,
        ]),
        page.clone().with_block_resources([Resource::Image]),
        page,
    ] {
        let response = browser.fetch(request).boxed().next().await.unwrap();
        let paths: Vec<_> = requests
            .lock()
            .unwrap()
            .drain(..)
            .filter_map(|request| {
                request
                    .split_whitespace()
                    .nth(1)?
                    .strip_prefix("/assets/")
                    .map(str::to_owned)
            })
            .collect();
        visits.push((response, paths));
    }
    browser.close().await.unwrap();
    stop.send(()).unwrap();
    server.join().unwrap();

    for (i, (response, paths)) in visits.into_iter().enumerate() {
        let response = response.unwrap_or_else(|error| panic!("visit {i}: {error}; {paths:?}"));
        assert_eq!(response.status.0, 200);
        assert_eq!(
            response
                .css()
                .unwrap()
                .find("#ready")
                .unwrap()
                .unwrap()
                .text(),
            format!("fetch-xhr-{}", i + 1)
        );
        for required in ["page", "script", "data.png", "xhr"] {
            assert_eq!(
                paths.iter().filter(|path| *path == required).count(),
                1,
                "{paths:?}"
            );
        }
        for optional in ["picture", "font", "sound", "style"] {
            let expected = if optional == "picture" {
                i == 2
            } else {
                i != 0
            };
            assert_eq!(
                paths.iter().any(|path| path == optional),
                expected,
                "visit {i}: {optional} in {paths:?}"
            );
        }
    }
}

#[tokio::test]
async fn main_document_owns_the_redirects_headers_status_and_rendered_dom() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }
    let (url, _, stop, server) = test_pages();
    let origin = url.strip_suffix("/cookie").unwrap();
    let browser = browser();
    browser.open().await.unwrap();
    let request = Request::new(format!("{origin}/start"))
        .unwrap()
        .with_mode(Mode::Browser)
        .with_timeout(15_000);
    let response = browser
        .fetch(request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap();
    browser.close().await.unwrap();
    stop.send(()).unwrap();
    server.join().unwrap();
    assert_eq!(
        response.redirects,
        [format!("{origin}/middle"), format!("{origin}/main")]
    );
    assert_eq!(response.status.0, 200);
    assert_eq!(response.headers.get("x-document").unwrap(), "main");
    assert_eq!(
        response.css().unwrap().find("h1").unwrap().unwrap().text(),
        "中文"
    );
}

#[tokio::test]
async fn dropping_a_queued_stream_prevents_late_navigation() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }
    let (url, requests, stop, server) = test_pages();
    let browser = browser().with_max_sessions(1).unwrap();
    browser.open().await.unwrap();
    let page = || Request::new(url.clone()).unwrap().with_mode(Mode::Browser);
    // Hold the session between renders. The second visit cannot navigate yet.
    let mut active = browser.fetch(page().with_scroll(Scroll::default())).boxed();
    active.next().await.unwrap().unwrap();
    let mut queued = browser.fetch(page()).boxed();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), queued.next())
            .await
            .is_err()
    );
    drop(queued);
    drop(active);
    browser.fetch(page()).boxed().next().await.unwrap().unwrap();
    browser.close().await.unwrap();
    stop.send(()).unwrap();
    server.join().unwrap();
    let visits = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with("GET /cookie"))
        .count();
    assert_eq!(visits, 2, "cancelled stream must not start a third visit");
}

#[tokio::test]
async fn queued_timeout_does_not_cancel_the_active_page_and_a_failed_session_is_replaced() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }
    let (url, requests, stop, server) = test_pages();
    let browser = browser().with_max_sessions(1).unwrap();
    browser.open().await.unwrap();
    let page = || Request::new(url.clone()).unwrap().with_mode(Mode::Browser);
    browser.fetch(page()).boxed().next().await.unwrap().unwrap();
    let active = page().with_wait_selector("#missing").with_timeout(1_500);
    let next = async {
        while requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.starts_with("GET /cookie"))
            .count()
            < 2
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        browser
            .fetch(page().with_timeout(100))
            .boxed()
            .next()
            .await
            .unwrap()
    };
    let (first, second) = tokio::join!(
        async { browser.fetch(active).boxed().next().await.unwrap() },
        tokio::time::timeout(Duration::from_secs(1), next)
    );
    assert!(matches!(
        first,
        Err(halo::harbor::downloader::Error::Timeout)
    ));
    assert!(matches!(
        second.unwrap(),
        Err(halo::harbor::downloader::Error::Timeout)
    ));
    assert_eq!(
        browser
            .fetch(page())
            .boxed()
            .next()
            .await
            .unwrap()
            .unwrap()
            .status
            .0,
        200
    );
    browser.close().await.unwrap();
    stop.send(()).unwrap();
    server.join().unwrap();
}

#[tokio::test]
async fn browser_does_not_forward_request_cookie_to_cross_origin_redirect() {
    if std::env::var_os("BROWSER_TESTS").is_none() {
        return;
    }

    let (source_url, target, source) = cross_origin_redirect_pages();
    let browser = browser();
    browser.open().await.unwrap();
    let request = Request::new(source_url)
        .unwrap()
        .with_mode(Mode::Browser)
        .with_cookie("session", "secret")
        .unwrap();
    let error = browser
        .fetch(request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap_err();

    assert!(matches!(
        error,
        halo::harbor::downloader::Error::InvalidConfig(message)
            if message.contains("cross-origin redirect")
    ));
    browser.close().await.unwrap();
    source.join().unwrap();
    assert_eq!(
        target.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
