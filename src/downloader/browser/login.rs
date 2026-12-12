use std::collections::HashMap;
use std::time::{Duration, Instant};

use thirtyfour::prelude::{By, ElementQueryable, WebDriver};
use tokio::sync::Mutex;
use url::Url;

use super::{Cookie, CookieStore, SELECTOR_POLL_INTERVAL, driver_error};
use crate::downloader;

pub(super) async fn ensure_login(
    driver: &WebDriver,
    authenticated: &Mutex<HashMap<String, Instant>>,
    cookies: &impl CookieStore,
    vals: &HashMap<String, serde_json::Value>,
    config: &crate::harbor::login::Config,
) -> Result<(), downloader::Error> {
    let login_url = Url::parse(&config.url)
        .map_err(|error| downloader::Error::InvalidConfig(format!("invalid login URL: {error}")))?;
    let origin = login_url.origin().ascii_serialization();
    let key = format!("{}|{origin}", config.login_key);
    {
        let mut state = authenticated.lock().await;
        if state
            .get(&key)
            .is_some_and(|saved_at| saved_at.elapsed() < config.refresh_after_duration())
        {
            return Ok(());
        }
        state.remove(&key);
    }

    driver
        .goto(config.url.clone())
        .await
        .map_err(driver_error)?;
    if let Some(saved) = cookies.load(&config.login_key, &origin).await? {
        for cookie in saved {
            if cookie_applies_to_host(&cookie, login_url.host_str().unwrap_or_default()) {
                driver.add_cookie(cookie).await.map_err(driver_error)?;
            }
        }
        driver
            .goto(config.url.clone())
            .await
            .map_err(driver_error)?;
    } else {
        driver.delete_all_cookies().await.map_err(driver_error)?;
        driver
            .goto(config.url.clone())
            .await
            .map_err(driver_error)?;
    }

    if !login_check(driver, &config.check).await? {
        for action in &config.actions {
            run_login_action(driver, vals, action).await?;
        }
        if !login_check(driver, &config.check).await? {
            return Err(downloader::Error::InvalidConfig(
                "Browser login check failed after login actions".to_string(),
            ));
        }
    }

    let current = driver
        .get_all_cookies()
        .await
        .map_err(driver_error)?
        .into_iter()
        .filter(|cookie| cookie_applies_to_host(cookie, login_url.host_str().unwrap_or_default()))
        .collect();
    cookies
        .save(
            &config.login_key,
            &origin,
            current,
            config.ttl_duration(),
            config.refresh_after_duration(),
        )
        .await?;
    authenticated.lock().await.insert(key, Instant::now());
    Ok(())
}

async fn login_check(
    driver: &WebDriver,
    check: &crate::harbor::login::Check,
) -> Result<bool, downloader::Error> {
    if !check.selector.is_empty()
        && driver
            .query(By::Css(check.selector.as_str()))
            .first()
            .await
            .is_err()
    {
        return Ok(false);
    }
    if !check.url.is_empty() {
        let expected = crate::harbor::login::parse_match_url(&check.url, "spider.login.check.url")
            .map_err(downloader::Error::InvalidConfig)?;
        let current = driver.current_url().await.map_err(driver_error)?;
        if !crate::harbor::login::matches_url(&expected, &current) {
            return Ok(false);
        }
    }
    if !check.cookie.is_empty() {
        let found = driver
            .get_all_cookies()
            .await
            .map_err(driver_error)?
            .iter()
            .any(|cookie| cookie.name == check.cookie);
        if !found {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn run_login_action(
    driver: &WebDriver,
    vals: &HashMap<String, serde_json::Value>,
    action: &crate::harbor::login::Action,
) -> Result<(), downloader::Error> {
    match action {
        crate::harbor::login::Action::Fill { selector, value } => {
            let value = resolve_login_value(value, vals)?;
            let element = driver
                .query(By::Css(selector.as_str()))
                .first()
                .await
                .map_err(driver_error)?;
            element.clear().await.map_err(driver_error)?;
            element.send_keys(value).await.map_err(driver_error)?;
        }
        crate::harbor::login::Action::Click { selector } => {
            driver
                .query(By::Css(selector.as_str()))
                .first()
                .await
                .map_err(driver_error)?
                .click()
                .await
                .map_err(driver_error)?;
        }
        crate::harbor::login::Action::Wait {
            selector,
            url,
            timeout,
        } => {
            wait_login_condition(driver, selector, url, *timeout).await?;
        }
        crate::harbor::login::Action::Manual { timeout } => {
            tokio::time::sleep(Duration::from_millis(*timeout)).await;
        }
    }
    Ok(())
}

async fn wait_login_condition(
    driver: &WebDriver,
    selector: &str,
    url: &str,
    timeout: u64,
) -> Result<(), downloader::Error> {
    let expected = if url.is_empty() {
        None
    } else {
        Some(
            crate::harbor::login::parse_match_url(url, "spider.login.actions.wait.url")
                .map_err(downloader::Error::InvalidConfig)?,
        )
    };
    let deadline = Instant::now() + Duration::from_millis(timeout);
    loop {
        if !selector.is_empty() && driver.query(By::Css(selector)).first().await.is_ok() {
            return Ok(());
        }
        if let Some(expected) = &expected {
            let current = driver.current_url().await.map_err(driver_error)?;
            if crate::harbor::login::matches_url(expected, &current) {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(downloader::Error::Timeout);
        }
        tokio::time::sleep(SELECTOR_POLL_INTERVAL).await;
    }
}

pub(super) fn resolve_login_value(
    value: &str,
    vals: &HashMap<String, serde_json::Value>,
) -> Result<String, downloader::Error> {
    let Some(name) = value.strip_prefix("$vals.") else {
        if value.starts_with("env:") {
            return Err(downloader::Error::InvalidConfig(
                "login action values must use $vals.<name>, not env:".to_string(),
            ));
        }
        return Ok(value.to_string());
    };
    let value = vals.get(name).ok_or_else(|| {
        downloader::Error::InvalidConfig(format!(
            "login action references missing Request.vals value: {name}"
        ))
    })?;
    value.as_str().map(str::to_string).ok_or_else(|| {
        downloader::Error::InvalidConfig(format!(
            "login action Request.vals value must be a string: {name}"
        ))
    })
}

fn cookie_applies_to_host(cookie: &Cookie, host: &str) -> bool {
    cookie.domain.as_deref().is_none_or(|domain| {
        let domain = domain.trim_start_matches('.');
        host.eq_ignore_ascii_case(domain) || host.ends_with(&format!(".{domain}"))
    })
}
