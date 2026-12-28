#[cfg(feature = "browser")]
use crate::downloader::browser::{Browser, CookieStore, MemoryCookieStore};
use crate::downloader::{self, http::Http};
use crate::net;
#[cfg(feature = "browser")]
use crate::net::Mode;

#[cfg(feature = "browser")]
pub struct Downloader<C = MemoryCookieStore> {
    http: Http,
    browser: Browser<C>,
}

#[cfg(not(feature = "browser"))]
#[derive(Default)]
pub struct Downloader {
    http: Http,
}

impl Downloader {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(not(feature = "browser"))]
    pub fn with_http(self, http: Http) -> Self {
        Self { http }
    }
}

#[cfg(feature = "browser")]
impl<C: CookieStore> Downloader<C> {
    pub fn with_http(mut self, http: Http) -> Self {
        self.http = http;
        self
    }

    pub fn with_browser<Next: CookieStore>(self, browser: Browser<Next>) -> Downloader<Next> {
        Downloader {
            http: self.http,
            browser,
        }
    }
}

#[cfg(feature = "browser")]
impl Default for Downloader {
    fn default() -> Self {
        Self {
            http: Http::new(),
            browser: Browser::default(),
        }
    }
}

#[cfg(not(feature = "browser"))]
impl downloader::Download for Downloader {
    async fn open(&self) -> Result<(), downloader::Error> {
        self.http.open().await
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        self.http.close().await
    }

    fn fetch(
        &self,
        request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        self.http.fetch(request)
    }
}

#[cfg(feature = "browser")]
impl<C: CookieStore> downloader::Download for Downloader<C> {
    async fn open(&self) -> Result<(), downloader::Error> {
        if let Err(error) = self.http.open().await {
            let _ = self.http.close().await;
            return Err(error);
        }
        if let Err(error) = self.browser.open().await {
            let _ = self.browser.close().await;
            let _ = self.http.close().await;
            return Err(error);
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        let browser_result = self.browser.close().await;
        let http_result = self.http.close().await;
        browser_result.and(http_result)
    }

    fn fetch(
        &self,
        request: net::Request,
    ) -> impl futures_util::Stream<Item = Result<net::Response, downloader::Error>> + Send {
        use futures_util::StreamExt;
        match request.mode {
            Mode::Http => self.http.fetch(request).left_stream(),
            Mode::Browser => self.browser.fetch(request).right_stream(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::Download;
    use crate::net::Mode;
    use futures_util::StreamExt;

    #[cfg(not(feature = "browser"))]
    #[tokio::test]
    async fn browser_requests_never_fall_back_to_http() {
        let request = net::Request::new("https://example.com")
            .unwrap()
            .with_mode(Mode::Browser);
        let downloader = Downloader::new().with_http(Http::new());
        let err = downloader
            .fetch(request)
            .boxed()
            .next()
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(err, downloader::Error::UnsupportedMode(message) if message.contains("`browser` feature"))
        );
    }

    #[cfg(feature = "browser")]
    #[tokio::test]
    async fn browser_rejects_http_before_starting_a_session() {
        let request = net::Request::new("https://example.com").unwrap();
        let error = Browser::default()
            .fetch(request)
            .boxed()
            .next()
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, downloader::Error::UnsupportedMode(_)));
    }

    #[cfg(feature = "browser")]
    #[tokio::test]
    async fn rejects_non_get_browser_requests_before_starting_a_session() {
        let request = net::Request::new("https://example.com")
            .unwrap()
            .with_mode(Mode::Browser)
            .with_method(net::Method::Post);

        let downloader = Downloader::new();
        downloader.open().await.unwrap();
        let error = downloader
            .fetch(request)
            .boxed()
            .next()
            .await
            .unwrap()
            .unwrap_err();

        assert!(
            matches!(error, downloader::Error::InvalidConfig(message) if message.contains("only supports GET"))
        );
    }
}
