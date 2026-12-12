use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use thirtyfour::cdp::CdpSession;
use tokio::sync::Mutex;
use url::Url;

use super::{Cookie, driver_error};
use crate::{downloader, net};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct CookieKey {
    login_key: String,
    origin: String,
}

struct StoredCookies {
    saved_at: Instant,
    ttl: Duration,
    refresh_after: Duration,
    cookies: Vec<Cookie>,
}

pub type CookieLoadFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Vec<Cookie>>, downloader::Error>> + Send + 'a>>;
pub type CookieSaveFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), downloader::Error>> + Send + 'a>>;

pub trait CookieStore: Send + Sync + 'static {
    fn load<'a>(&'a self, login_key: &'a str, origin: &'a str) -> CookieLoadFuture<'a>;

    fn save<'a>(
        &'a self,
        login_key: &'a str,
        origin: &'a str,
        cookies: Vec<Cookie>,
        ttl: Duration,
        refresh_after: Duration,
    ) -> CookieSaveFuture<'a>;
}

#[derive(Default)]
pub struct MemoryCookieStore {
    values: Mutex<HashMap<CookieKey, StoredCookies>>,
}

impl MemoryCookieStore {
    async fn load_key(&self, key: &CookieKey) -> Option<Vec<Cookie>> {
        let mut values = self.values.lock().await;
        let expired = values
            .get(key)
            .is_some_and(|value| value.saved_at.elapsed() >= value.ttl);
        if expired {
            values.remove(key);
            return None;
        }
        let refresh = values
            .get(key)
            .is_some_and(|value| value.saved_at.elapsed() >= value.refresh_after);
        if refresh {
            return None;
        }
        values.get(key).map(|value| value.cookies.clone())
    }

    async fn save_key(
        &self,
        key: CookieKey,
        cookies: Vec<Cookie>,
        ttl: Duration,
        refresh_after: Duration,
    ) {
        self.values.lock().await.insert(
            key,
            StoredCookies {
                saved_at: Instant::now(),
                ttl,
                refresh_after,
                cookies,
            },
        );
    }
}

impl CookieStore for MemoryCookieStore {
    fn load<'a>(&'a self, login_key: &'a str, origin: &'a str) -> CookieLoadFuture<'a> {
        Box::pin(async move {
            Ok(self
                .load_key(&CookieKey {
                    login_key: login_key.to_string(),
                    origin: origin.to_string(),
                })
                .await)
        })
    }

    fn save<'a>(
        &'a self,
        login_key: &'a str,
        origin: &'a str,
        cookies: Vec<Cookie>,
        ttl: Duration,
        refresh_after: Duration,
    ) -> CookieSaveFuture<'a> {
        Box::pin(async move {
            self.save_key(
                CookieKey {
                    login_key: login_key.to_string(),
                    origin: origin.to_string(),
                },
                cookies,
                ttl,
                refresh_after,
            )
            .await;
            Ok(())
        })
    }
}

pub(super) struct Overrides {
    names: Vec<String>,
    previous: Vec<Value>,
}

impl Overrides {
    pub(super) async fn apply(
        cdp: &CdpSession,
        request: &net::Request,
        url: &Url,
    ) -> Result<Option<Self>, downloader::Error> {
        let values = request_cookie_values(request, url)?;
        if values.is_empty() {
            return Ok(None);
        }
        let names = values
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        let mut previous = read(cdp, url).await?;
        previous.retain(|cookie| names.iter().any(|name| cookie["name"] == *name));
        for cookie in &mut previous {
            if cookie["session"] == true
                && let Some(fields) = cookie.as_object_mut()
            {
                fields.remove("expires");
            }
            // A more specific path must not shadow the explicit Request cookie.
            delete(cdp, cookie).await?;
        }
        let cookies = values
            .into_iter()
            .map(|(name, value)| {
                json!({"name": name, "value": value, "url": url.as_str(), "path": "/",
                "secure": url.scheme() == "https"})
            })
            .collect::<Vec<_>>();
        cdp.send_raw("Network.setCookies", json!({"cookies":cookies}))
            .await
            .map_err(driver_error)?;
        Ok(Some(Self { names, previous }))
    }

    pub(super) async fn restore(
        self,
        cdp: &CdpSession,
        url: &Url,
    ) -> Result<(), downloader::Error> {
        for name in self.names {
            cdp.send_raw(
                "Network.deleteCookies",
                json!({"name":name,"url":url.as_str(),"path":"/"}),
            )
            .await
            .map_err(driver_error)?;
        }
        if !self.previous.is_empty() {
            cdp.send_raw("Network.setCookies", json!({"cookies":self.previous}))
                .await
                .map_err(driver_error)?;
        }
        Ok(())
    }
}

async fn delete(cdp: &CdpSession, cookie: &Value) -> Result<(), downloader::Error> {
    cdp.send_raw(
        "Network.deleteCookies",
        json!({
            "name":cookie["name"], "domain":cookie["domain"], "path":cookie["path"]
        }),
    )
    .await
    .map_err(driver_error)?;
    Ok(())
}

async fn read(cdp: &CdpSession, url: &Url) -> Result<Vec<Value>, downloader::Error> {
    let mut data = cdp
        .send_raw("Network.getCookies", json!({"urls":[url.as_str()]}))
        .await
        .map_err(driver_error)?;
    serde_json::from_value(data["cookies"].take()).map_err(driver_error)
}

pub(super) async fn response(
    cdp: &CdpSession,
    url: &Url,
) -> Result<net::Cookies, downloader::Error> {
    let mut result = net::Cookies::new();
    for cookie in read(cdp, url).await? {
        if let (Some(name), Some(value)) = (cookie["name"].as_str(), cookie["value"].as_str()) {
            let _ = result.insert(url, name, value);
        }
    }
    Ok(result)
}

fn request_cookie_values(
    request: &net::Request,
    url: &Url,
) -> Result<Vec<(String, String)>, downloader::Error> {
    let Some(header) = request.cookies.request_header(url).map_err(|error| {
        downloader::Error::InvalidConfig(format!("invalid Request cookies: {error}"))
    })?
    else {
        return Ok(Vec::new());
    };
    let value = header.to_str().map_err(|error| {
        downloader::Error::InvalidConfig(format!("invalid Request cookies: {error}"))
    })?;
    Ok(value
        .split(';')
        .filter_map(|pair| pair.trim().split_once('='))
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect())
}
