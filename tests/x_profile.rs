use std::path::PathBuf;

use halo::harbor::config::Config;
use halo::harbor::downloader::{Downloader, browser::Browser};
use halo::harbor::item::{Jsonl, Map};
use halo::harbor::net::Mode;
use halo::harbor::{Error, Memory, Spider, Tx, engine};

struct XProfileSpider {
    tx: Tx,
}

impl Spider for XProfileSpider {
    type Item = Map;

    fn name(&self) -> &str {
        "x-profile-test"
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

#[tokio::test]
async fn profiles_use_their_own_scroll_keys_and_deduplicate_detail_requests() {
    let config = Config::from_yaml(include_str!("../examples/rules-x-profile.yaml")).unwrap();
    let starts = config
        .initial_requests("profiles", "run", Default::default())
        .unwrap();
    assert_eq!(starts.len(), 3);
    let rules = engine::Engine::new().with_rules(config);
    for start in starts {
        assert_eq!(
            start.scroll.as_ref().unwrap().key.as_deref(),
            Some("$binds.post_urls")
        );
        let account = start.vals["account"].clone();
        let html = r#"<article><a href="/alice/status/1">post</a>
            <a href="/alice/status/1/photo/1">photo</a></article>
            <article><a href="/bob/status/2">second post</a></article>"#;
        let output = rules
            .preview_response(halo::harbor::net::Response::new(
                start,
                halo::harbor::net::StatusCode(200),
                html,
            ))
            .await
            .unwrap();
        assert!(output.errors.is_empty(), "{:?}", output.errors);
        assert_eq!(output.requests.len(), 2);
        for (index, request) in output.requests.iter().enumerate() {
            assert_eq!(request.vals["account"], account);
            assert_eq!(request.vals["idx"], index + 1);
            assert_eq!(request.url, output.binds["post_urls"][index]);
        }
        assert!(
            output.requests[0]
                .middlewares
                .iter()
                .any(|spec| spec.name == "dedup")
        );
    }
}

#[tokio::test]
#[ignore = "requires a compatible visible ChromeDriver and the public X page"]
async fn x_profile_rules_fetch_posts_and_items() {
    let webdriver_url = std::env::var("WEBDRIVER_URL")
        .expect("WEBDRIVER_URL must point to a compatible ChromeDriver");
    let rules_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples/rules-x-profile.yaml");
    let config = Config::load(rules_path).await.unwrap();
    let output_dir = std::env::temp_dir().join(format!("harbor-x-profile-{}", std::process::id()));
    let browser = Browser::new()
        .with_webdriver_url(webdriver_url)
        .with_headless(false);
    let downloader = Downloader::new().with_browser(browser);

    let mut engine = engine::Engine::new()
        .with_scheduler(Memory::new().with_modes([Mode::Browser]).unwrap())
        .with_downloader(downloader)
        .with_rules(config)
        .with_spider(|tx| XProfileSpider { tx })
        .with_store(Jsonl::with_dir(&output_dir))
        .build()
        .with_concurrency(2);

    engine.idle().await.unwrap();
    assert_eq!(
        engine.scheduler().failed_len(),
        0,
        "scheduler errors: {:?}",
        engine.scheduler().errors()
    );

    let trace_id = engine.scheduler().trace_ids().into_iter().next().unwrap();
    let stats = engine.scheduler().trace_stats(&trace_id);
    assert_eq!(stats["profile"].done, 3);
    assert!(stats["post"].done > 0, "post stats: {stats:?}");
    assert!(stats["items"].done > 0, "item stats: {stats:?}");

    tokio::fs::remove_dir_all(output_dir).await.unwrap();
}
