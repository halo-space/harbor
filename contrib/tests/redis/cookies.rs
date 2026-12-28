use futures_util::StreamExt;
use std::time::Duration;

use halo_harbor_contrib::browser::RedisCookieStore;
use harbor::downloader::browser::{Browser, Cookie, CookieStore};
use harbor::downloader::{Download, Downloader};

use super::server::{Handle, namespace};

#[tokio::test]
async fn mixed_downloader_accepts_a_redis_cookie_store() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let browser = Browser::new().with_cookie_store(RedisCookieStore::new(server.url()).unwrap());
    let downloader = Downloader::new().with_browser(browser);
    downloader.open().await.unwrap();
    let request = harbor::net::Request::new("https://example.com/")
        .unwrap()
        .with_mode(harbor::net::Mode::Browser)
        .with_method(harbor::net::Method::Post);
    let error = downloader
        .fetch(request)
        .boxed()
        .next()
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("only supports GET"));
    downloader.close().await.unwrap();
}

#[tokio::test]
async fn cookies_are_shared_only_for_the_same_login_and_origin() {
    let Some(server) = Handle::connect().await else {
        return;
    };
    let namespace = namespace("cookies");
    let store = || {
        RedisCookieStore::new(server.url())
            .unwrap()
            .with_namespace(&namespace)
            .unwrap()
    };
    let origin = "https://example.com";
    store()
        .save(
            "books",
            origin,
            vec![Cookie::new("session", "test")],
            Duration::from_secs(60),
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    let reader = store();
    let cookies = reader.load("books", origin).await.unwrap().unwrap();
    assert_eq!(cookies.len(), 1);
    assert_eq!(cookies[0].name, "session");
    assert_eq!(cookies[0].value, "test");
    assert!(reader.load("news", origin).await.unwrap().is_none());
    assert!(
        reader
            .load("books", "https://other.example.com")
            .await
            .unwrap()
            .is_none()
    );
    server.clear(&namespace).await;
}
