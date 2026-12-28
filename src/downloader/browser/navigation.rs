use std::collections::HashMap;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};
use thirtyfour::cdp::CdpSession;
use thirtyfour::prelude::{By, ElementQueryable, WebDriver};
use tokio::sync::{mpsc, oneshot};
use url::Url;

use super::{SELECTOR_POLL_INTERVAL, cookies, driver_error};
use crate::{downloader, net};

#[derive(Default)]
struct Document {
    status: Option<u16>,
    headers: net::Headers,
    redirects: Vec<String>,
}

impl Document {
    fn received(&mut self, response: &Value) -> Result<(), downloader::Error> {
        let status = response["status"]
            .as_u64()
            .and_then(|value| u16::try_from(value).ok())
            .ok_or_else(|| driver_error("missing main document status"))?;
        self.status = Some(status);
        self.headers = net::Headers::new();
        if let Some(headers) = response["headers"].as_object() {
            for (name, value) in headers {
                if let Some(value) = value.as_str() {
                    let _ = self.headers.try_set(name, value);
                }
            }
        }
        Ok(())
    }
}

pub(super) async fn fetch(
    driver: &WebDriver,
    request: net::Request,
    timeout: Duration,
    frames: &mpsc::Sender<super::Frame>,
) -> Result<Option<net::Response>, downloader::Error> {
    let url = Url::parse(&request.url)
        .map_err(|error| downloader::Error::InvalidRedirect(error.to_string()))?;
    let headers = headers(driver, &request).await?;
    let cdp = driver.cdp().connect().await.map_err(driver_error)?;
    let tree = cdp
        .send_raw("Page.getFrameTree", json!({}))
        .await
        .map_err(driver_error)?;
    let frame = tree["frameTree"]["frame"]["id"]
        .as_str()
        .ok_or_else(|| driver_error("missing main frame"))?;
    let overrides = cookies::Overrides::apply(&cdp, &request, &url).await?;
    let mut events = cdp.subscribe_all();
    cdp.send_raw("Network.enable", json!({}))
        .await
        .map_err(driver_error)?;
    cdp.send_raw("Network.setExtraHTTPHeaders", json!({"headers":headers}))
        .await
        .map_err(driver_error)?;
    let blocked = blocked_types(&request);
    let patterns: Vec<_> = std::iter::once("Document")
        .chain(blocked.iter().copied())
        .map(|kind| json!({"resourceType":kind,"requestStage":"Request"}))
        .collect();
    cdp.send_raw("Fetch.enable", json!({"patterns":patterns}))
        .await
        .map_err(driver_error)?;

    // Keep servicing paused navigations while WebDriver waits for the page and its frames.
    let mut document = Document::default();
    let mut demand = None;
    let mut previous_height = None;
    let mut stable = 0;
    let mut rounds = 0;
    let last = loop {
        let page = {
            let mut page = std::pin::pin!(render(driver, &request, timeout, demand.take()));
            loop {
                tokio::select! {
                    biased;
                    event = events.next() => {
                        let event = event.ok_or_else(|| driver_error("browser event stream ended"))?;
                        let data = &event.params;
                        let main = data["frameId"] == frame;
                        if event.method == "Fetch.requestPaused" {
                            // Subresources share the main frame ID but are not navigations.
                            if data["resourceType"].as_str().is_some_and(|kind| blocked.contains(&kind)) {
                                block(&cdp, &data["requestId"]).await?;
                                continue;
                            }
                            let check = if main {
                                validate_target(&request, &url, overrides.is_some(), &data["request"]["url"])
                            } else {
                                Ok(())
                            };
                            resume(&cdp, &data["requestId"], check).await?;
                        } else if main && data["type"] == "Document" {
                            match event.method.as_str() {
                                "Network.requestWillBeSent" => {
                                    if data["redirectResponse"].is_object()
                                        && let Some(target) = data["request"]["url"].as_str() {
                                        document.redirects.push(target.to_owned());
                                    }
                                    document.status = None;
                                }
                                "Network.responseReceived" => document.received(&data["response"])?,
                                _ => {}
                            }
                        }
                    }
                    result = &mut page => break result?,
                }
            }
        };
        let Some((body, final_url)) = page else {
            break None;
        };
        let status = document
            .status
            .ok_or_else(|| driver_error("missing main document response"))?;
        let mut response = net::Response::new(request.clone(), net::StatusCode(status), body);
        response.url = final_url.to_string();
        response.cookies = cookies::response(&cdp, &final_url).await?;
        response.headers = document.headers.clone();
        response.redirects = document.redirects.clone();

        let Some(scroll) = &request.scroll else {
            break Some(response);
        };
        if scroll.key.is_none() {
            let height = document_height(driver).await?;
            if previous_height.is_some_and(|previous| height <= previous) {
                stable += 1;
            } else {
                stable = 0;
            }
            previous_height = Some(height);
        }
        if rounds >= scroll.max_rounds || stable >= scroll.stable_rounds {
            break Some(response);
        }
        let (next, ready) = oneshot::channel();
        if frames.send((response, next)).await.is_err() {
            break None;
        }
        demand = Some(ready);
        rounds += 1;
    };

    cdp.send_raw("Fetch.disable", json!({}))
        .await
        .map_err(driver_error)?;
    cdp.send_raw("Network.setExtraHTTPHeaders", json!({"headers":{}}))
        .await
        .map_err(driver_error)?;
    if let Some(overrides) = overrides {
        overrides.restore(&cdp, &url).await?;
    }
    Ok(last)
}

fn blocked_types(request: &net::Request) -> Vec<&'static str> {
    request
        .block_resources
        .iter()
        .flatten()
        .map(|resource| match resource {
            net::Resource::Image => "Image",
            net::Resource::Font => "Font",
            net::Resource::Media => "Media",
            net::Resource::Stylesheet => "Stylesheet",
        })
        .collect()
}

fn validate_target(
    request: &net::Request,
    start: &Url,
    explicit_cookies: bool,
    target: &Value,
) -> Result<(), downloader::Error> {
    let url = Url::parse(target.as_str().unwrap_or_default())
        .map_err(|error| downloader::Error::InvalidRedirect(error.to_string()))?;
    if !request.allows(&url) {
        return Err(downloader::Error::DisallowedRedirect(url.to_string()));
    }
    if explicit_cookies && start.origin() != url.origin() {
        return Err(downloader::Error::InvalidConfig(
            "Browser Request cookies cannot follow a cross-origin redirect".into(),
        ));
    }
    Ok(())
}

async fn block(cdp: &CdpSession, id: &Value) -> Result<(), downloader::Error> {
    cdp.send_raw(
        "Fetch.failRequest",
        json!({"requestId":id,"errorReason":"BlockedByClient"}),
    )
    .await
    .map_err(driver_error)?;
    Ok(())
}

async fn resume(
    cdp: &CdpSession,
    id: &Value,
    check: Result<(), downloader::Error>,
) -> Result<(), downloader::Error> {
    if check.is_err() {
        let _ = block(cdp, id).await;
        return check;
    }
    cdp.send_raw("Fetch.continueRequest", json!({"requestId":id}))
        .await
        .map_err(driver_error)?;
    Ok(())
}

async fn headers(
    driver: &WebDriver,
    request: &net::Request,
) -> Result<HashMap<String, String>, downloader::Error> {
    let agent = if request.headers.get(http::header::USER_AGENT).is_none() {
        let value = driver
            .execute("return navigator.userAgent", Vec::new())
            .await
            .map_err(driver_error)?;
        Some(
            value
                .json()
                .as_str()
                .ok_or_else(|| driver_error("missing user agent"))?
                .to_owned(),
        )
    } else {
        None
    };
    Ok(browser_headers(request, agent.as_deref()))
}

async fn render(
    driver: &WebDriver,
    request: &net::Request,
    timeout: Duration,
    resume: Option<oneshot::Receiver<()>>,
) -> Result<Option<(Vec<u8>, Url)>, downloader::Error> {
    if let Some(resume) = resume {
        // A dropped consumer (e.g. stable business keys) ends the visit cleanly.
        if resume.await.is_err() {
            return Ok(None);
        }
        let Some(scroll) = &request.scroll else {
            return Ok(None);
        };
        driver
            .execute(
                "window.scrollTo(0, document.documentElement.scrollHeight);",
                Vec::new(),
            )
            .await
            .map_err(driver_error)?;
        tokio::time::sleep(Duration::from_millis(scroll.wait_ms)).await;
    } else {
        driver.goto(&request.url).await.map_err(driver_error)?;
        if !request.wait_selector.is_empty() {
            driver
                .query(By::Css(request.wait_selector.as_str()))
                .wait(timeout, SELECTOR_POLL_INTERVAL)
                .first()
                .await
                .map_err(driver_error)?;
        }
    }

    let limit = request.max_body_bytes.unwrap_or(64 * 1024 * 1024);
    let rendered_size = driver
        .execute(
            "return new TextEncoder().encode(document.documentElement.outerHTML).length;",
            Vec::new(),
        )
        .await
        .map_err(driver_error)?;
    let rendered_size = rendered_size.json().as_u64().ok_or_else(|| {
        downloader::Error::Browser("Browser returned an invalid rendered document size".to_string())
    })?;
    if rendered_size > limit {
        return Err(downloader::Error::BodyTooLarge { limit });
    }

    let source = driver.source().await.map_err(driver_error)?;
    let body = source.into_bytes();
    if body.len() as u64 > limit {
        return Err(downloader::Error::BodyTooLarge { limit });
    }

    let final_url = driver.current_url().await.map_err(driver_error)?;
    if !request.allows(&final_url) {
        return Err(downloader::Error::DisallowedRedirect(final_url.to_string()));
    }

    Ok(Some((body, final_url)))
}

async fn document_height(driver: &WebDriver) -> Result<u64, downloader::Error> {
    let value = driver
        .execute("return document.documentElement.scrollHeight;", Vec::new())
        .await
        .map_err(driver_error)?;
    value.json().as_u64().ok_or_else(|| {
        downloader::Error::Browser("Browser returned an invalid document height".to_string())
    })
}

pub(super) fn reject_sensitive_headers(request: &net::Request) -> Result<(), downloader::Error> {
    for name in request.headers.as_map().keys() {
        let safe = matches!(
            name,
            &http::header::ACCEPT
                | &http::header::ACCEPT_LANGUAGE
                | &http::header::CACHE_CONTROL
                | &http::header::IF_MODIFIED_SINCE
                | &http::header::IF_NONE_MATCH
                | &http::header::USER_AGENT
        );
        if !safe {
            return Err(downloader::Error::InvalidConfig(format!(
                "Browser Request header {name} is not supported because it could leak across a redirect"
            )));
        }
    }
    Ok(())
}

pub(super) fn browser_headers(
    request: &net::Request,
    actual_user_agent: Option<&str>,
) -> HashMap<String, String> {
    let mut headers = request
        .headers
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_string(), value.to_string()))
        })
        .collect::<HashMap<_, _>>();
    if !headers.contains_key("user-agent") {
        let user_agent = actual_user_agent
            .map(randomized_user_agent)
            .unwrap_or_else(|| "Mozilla/5.0".to_string());
        headers.insert("user-agent".to_string(), user_agent);
    }
    headers
}

fn randomized_user_agent(actual: &str) -> String {
    for marker in ["HeadlessChrome/", "Chrome/"] {
        let Some(start) = actual.find(marker) else {
            continue;
        };
        let version_start = start + marker.len();
        let version_end = actual[version_start..]
            .find(|character: char| character.is_ascii_whitespace())
            .map_or(actual.len(), |offset| version_start + offset);
        let version = &actual[version_start..version_end];
        let Some(major) = version.split('.').next().filter(|value| !value.is_empty()) else {
            continue;
        };
        let build = fastrand::u32(1000..10000);
        return format!(
            "{}{}.0.{}.0{}",
            &actual[..version_start],
            major,
            build,
            &actual[version_end..]
        );
    }
    actual.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_main_frame_target_must_be_allowed() {
        let start = Url::parse("https://example.com/start").unwrap();
        let mut request = net::Request::new(start.as_str()).unwrap();
        request.set_allowed_domains(vec!["example.com".to_owned()]);
        assert!(
            validate_target(&request, &start, false, &json!("https://example.com/next")).is_ok()
        );
        assert!(matches!(
            validate_target(&request, &start, false, &json!("https://other.test/next")),
            Err(downloader::Error::DisallowedRedirect(_))
        ));
    }
}
