use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{Stream, StreamExt, stream};
pub use thirtyfour::Cookie;
use thirtyfour::Proxy;
use thirtyfour::prelude::{
    CapabilitiesHelper, ChromiumLikeCapabilities, DesiredCapabilities, WebDriver,
};
use tokio::sync::{Mutex, OwnedSemaphorePermit, RwLock, Semaphore, mpsc, oneshot};
use tokio::time::timeout_at;
use url::Url;

use crate::{downloader, net};

const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_SESSIONS: usize = 64;
const SELECTOR_POLL_INTERVAL: Duration = Duration::from_millis(100);

mod cookies;
mod login;
mod navigation;

pub use cookies::{CookieStore, MemoryCookieStore};

// The renderer waits for this acknowledgement before moving the page.
type Frame = (net::Response, oneshot::Sender<()>);

struct Session {
    driver: Mutex<Option<WebDriver>>,
    last_used: Mutex<Instant>,
    authenticated: Mutex<HashMap<String, Instant>>,
    _slot: OwnedSemaphorePermit,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SessionKey {
    task_id: String,
    trace_id: String,
    origin: String,
    proxy: String,
    tls: bool,
    webdriver_url: Option<String>,
    binary: Option<String>,
    login_key: Option<String>,
}

pub struct Browser<C = MemoryCookieStore> {
    webdriver_url: Option<String>,
    binary: Option<String>,
    headless: bool,
    idle_timeout: Duration,
    max_sessions: usize,
    session_slots: Arc<Semaphore>,
    sessions: Arc<RwLock<HashMap<SessionKey, Arc<Session>>>>,
    cookies: Arc<C>,
    opened: Arc<Mutex<bool>>,
}

impl Default for Browser<MemoryCookieStore> {
    fn default() -> Self {
        Self {
            webdriver_url: None,
            binary: None,
            headless: true,
            idle_timeout: IDLE_TIMEOUT,
            max_sessions: MAX_SESSIONS,
            session_slots: Arc::new(Semaphore::new(MAX_SESSIONS)),
            sessions: Arc::default(),
            cookies: Arc::new(MemoryCookieStore::default()),
            opened: Arc::default(),
        }
    }
}

impl Browser<MemoryCookieStore> {
    pub fn new() -> Self {
        Self::default()
    }
}

impl<C: CookieStore> Browser<C> {
    pub fn with_cookie_store<Next>(self, cookie_store: Next) -> Browser<Next>
    where
        Next: CookieStore,
    {
        Browser {
            webdriver_url: self.webdriver_url,
            binary: self.binary,
            headless: self.headless,
            idle_timeout: self.idle_timeout,
            max_sessions: self.max_sessions,
            session_slots: self.session_slots,
            sessions: self.sessions,
            cookies: Arc::new(cookie_store),
            opened: self.opened,
        }
    }

    pub fn with_webdriver_url(mut self, url: impl Into<String>) -> Self {
        self.webdriver_url = Some(url.into());
        self
    }

    pub fn with_binary(mut self, path: impl Into<String>) -> Self {
        self.binary = Some(path.into());
        self
    }

    pub fn with_headless(mut self, headless: bool) -> Self {
        self.headless = headless;
        self
    }

    pub fn with_idle_timeout(mut self, timeout: Duration) -> Result<Self, downloader::Error> {
        if timeout.is_zero() {
            return Err(downloader::Error::InvalidConfig(
                "browser session idle timeout must be positive".to_string(),
            ));
        }
        self.idle_timeout = timeout;
        Ok(self)
    }

    pub fn with_max_sessions(mut self, max_sessions: usize) -> Result<Self, downloader::Error> {
        if max_sessions == 0 {
            return Err(downloader::Error::InvalidConfig(
                "browser max sessions must be positive".to_string(),
            ));
        }
        self.max_sessions = max_sessions;
        self.session_slots = Arc::new(Semaphore::new(max_sessions));
        Ok(self)
    }

    async fn session(&self, key: &SessionKey) -> Result<Arc<Session>, downloader::Error> {
        self.reap_idle().await;
        let opened = self.opened.lock().await;
        if !*opened {
            return Err(downloader::Error::InvalidConfig(
                "Browser Downloader is not open".to_string(),
            ));
        }
        let mut sessions = self.sessions.write().await;
        if let Some(session) = sessions.get(key) {
            return Ok(Arc::clone(session));
        }
        // Reserve before starting WebDriver so concurrent requests share the same startup.
        let session = Arc::new(Session {
            driver: Mutex::new(None),
            last_used: Mutex::new(Instant::now()),
            authenticated: Mutex::new(HashMap::new()),
            _slot: self.reserve_session_slot()?,
        });
        sessions.insert(key.clone(), Arc::clone(&session));
        Ok(session)
    }

    fn reserve_session_slot(&self) -> Result<OwnedSemaphorePermit, downloader::Error> {
        Arc::clone(&self.session_slots)
            .try_acquire_owned()
            .map_err(|_| downloader::Error::SessionLimitReached {
                limit: self.max_sessions,
            })
    }

    async fn create_driver(&self, request: &net::Request) -> Result<WebDriver, downloader::Error> {
        let mut caps = DesiredCapabilities::chrome();
        if self.headless {
            caps.add_arg("--headless=new").map_err(driver_error)?;
        }
        caps.add_arg("--disable-gpu").map_err(driver_error)?;
        if let Some(binary) = &self.binary {
            caps.set_binary(binary).map_err(driver_error)?;
        }
        if request
            .tls
            .as_ref()
            .is_some_and(|tls| tls.accept_invalid_certs)
        {
            caps.accept_insecure_certs(true).map_err(driver_error)?;
        }
        if let Some(proxy) = &request.proxy {
            caps.set_proxy(Proxy::Manual {
                ftp_proxy: None,
                http_proxy: Some(proxy.url.clone()),
                ssl_proxy: Some(proxy.url.clone()),
                socks_proxy: None,
                socks_version: None,
                socks_username: None,
                socks_password: None,
                no_proxy: None,
            })
            .map_err(driver_error)?;
        }

        match &self.webdriver_url {
            Some(url) => WebDriver::new(url, caps).await.map_err(driver_error),
            None => WebDriver::managed(caps).await.map_err(driver_error),
        }
    }

    async fn fetch_in_session(
        &self,
        session: &Session,
        driver: &mut Option<WebDriver>,
        request: net::Request,
        timeout: Duration,
        frames: &mpsc::Sender<Frame>,
    ) -> Result<Option<net::Response>, downloader::Error> {
        let driver = match driver {
            Some(driver) => driver,
            None => driver.insert(self.create_driver(&request).await?),
        };
        if let Some(login) = request
            .snapshot()
            .and_then(|trace| trace.dsl.as_ref())
            .and_then(|config| config.spider.login.as_ref())
        {
            login::ensure_login(
                driver,
                &session.authenticated,
                self.cookies.as_ref(),
                &request.vals,
                login,
            )
            .await?;
        }
        navigation::fetch(driver, request, timeout, frames).await
    }

    async fn reap_idle(&self) {
        let expired = {
            let mut sessions = self.sessions.write().await;
            sessions
                .extract_if(|_, session| {
                    Arc::strong_count(session) == 1
                        && session
                            .last_used
                            .try_lock()
                            .is_ok_and(|last| last.elapsed() >= self.idle_timeout)
                })
                .map(|(_, session)| session)
                .collect::<Vec<_>>()
        };
        for session in expired {
            if let Some(driver) = session.driver.lock().await.take() {
                let _ = driver.quit().await;
            }
        }
    }
}

impl<C: CookieStore> downloader::Download for Browser<C> {
    async fn open(&self) -> Result<(), downloader::Error> {
        let mut opened = self.opened.lock().await;
        if *opened {
            return Ok(());
        }
        if let Some(url) = &self.webdriver_url {
            Url::parse(url).map_err(|error| {
                downloader::Error::InvalidConfig(format!("invalid WebDriver URL: {error}"))
            })?;
        }
        *opened = true;
        Ok(())
    }

    async fn close(&self) -> Result<(), downloader::Error> {
        let mut opened = self.opened.lock().await;
        *opened = false;
        let sessions = std::mem::take(&mut *self.sessions.write().await);
        for session in sessions.into_values() {
            if let Some(driver) = session.driver.lock().await.take() {
                let _ = driver.quit().await;
            }
        }
        Ok(())
    }

    fn fetch(
        &self,
        request: net::Request,
    ) -> impl Stream<Item = Result<net::Response, downloader::Error>> + Send {
        stream::once(async move {
            // CDP must keep handling paused requests even while the engine parses a DOM.
            let browser = self.handle();
            let (tx, rx) = mpsc::channel(1);
            let task = tokio::spawn(async move { browser.navigate(request, tx).await });
            stream::unfold(
                Some((rx, task, None::<oneshot::Sender<()>>)),
                |state| async move {
                    let (mut rx, task, resume) = state?;
                    if let Some(resume) = resume {
                        let _ = resume.send(());
                    }
                    if let Some((response, resume)) = rx.recv().await {
                        return Some((Ok(response), Some((rx, task, Some(resume)))));
                    }
                    // The last render is returned only after restoring cookies and releasing the session.
                    task.await
                        .unwrap_or_else(|err| Err(driver_error(err)))
                        .transpose()
                        .map(|result| (result, None))
                },
            )
        })
        .flatten()
    }
}

impl<C: CookieStore> Browser<C> {
    fn handle(&self) -> Self {
        Self {
            webdriver_url: self.webdriver_url.clone(),
            binary: self.binary.clone(),
            headless: self.headless,
            idle_timeout: self.idle_timeout,
            max_sessions: self.max_sessions,
            session_slots: self.session_slots.clone(),
            sessions: self.sessions.clone(),
            cookies: self.cookies.clone(),
            opened: self.opened.clone(),
        }
    }

    async fn navigate(
        &self,
        request: net::Request,
        frames: mpsc::Sender<Frame>,
    ) -> Result<Option<net::Response>, downloader::Error> {
        if request.mode != net::Mode::Browser {
            return Err(downloader::Error::UnsupportedMode(
                "Browser cannot handle an HTTP request; use Http or the mixed Downloader".into(),
            ));
        }
        let timeout = Duration::from_millis(request.timeout.unwrap_or(net::TIMEOUT_MILLIS));
        let deadline = tokio::time::Instant::now() + timeout;
        net::Mode::Browser
            .validate_request(&request)
            .map_err(downloader::Error::InvalidConfig)?;
        navigation::reject_sensitive_headers(&request)?;
        let key = SessionKey::from_request(
            &request,
            self.webdriver_url.as_deref(),
            self.binary.as_deref(),
        )?;
        loop {
            let session = timeout_at(deadline, self.session(&key))
                .await
                .map_err(|_| downloader::Error::Timeout)??;
            // A cancelled waiter must not navigate once the active visit releases the page.
            let mut driver = tokio::select! {
                biased;
                _ = frames.closed() => return Ok(None),
                result = timeout_at(deadline, session.driver.lock()) => {
                    result.map_err(|_| downloader::Error::Timeout)?
                }
            };
            // A failed request may have retired this session while we were waiting.
            if !self
                .sessions
                .read()
                .await
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &session))
            {
                continue;
            }
            if frames.is_closed() {
                return Ok(None);
            }
            let result = timeout_at(
                deadline,
                self.fetch_in_session(&session, &mut driver, request, timeout, &frames),
            )
            .await
            .unwrap_or(Err(downloader::Error::Timeout));
            *session.last_used.lock().await = Instant::now();
            if result.is_err() {
                {
                    let mut sessions = self.sessions.write().await;
                    if sessions
                        .get(&key)
                        .is_some_and(|current| Arc::ptr_eq(current, &session))
                    {
                        sessions.remove(&key);
                    }
                }
                if let Some(driver) = driver.take() {
                    // A timed-out page must not delay its caller while Chrome exits.
                    let _ = timeout_at(deadline, tokio::spawn(driver.quit())).await;
                }
            }
            return result;
        }
    }
}

impl SessionKey {
    fn from_request(
        request: &net::Request,
        webdriver_url: Option<&str>,
        binary: Option<&str>,
    ) -> Result<Self, downloader::Error> {
        let url = Url::parse(&request.url)
            .map_err(|error| downloader::Error::InvalidRedirect(error.to_string()))?;
        let login_key = request
            .snapshot()
            .and_then(|snapshot| snapshot.dsl.as_ref())
            .and_then(|config| config.spider.login.as_ref())
            .map(|config| config.login_key.clone());
        Ok(Self {
            task_id: request.task_id.clone(),
            trace_id: request.trace_id.clone(),
            origin: url.origin().ascii_serialization(),
            proxy: request
                .proxy
                .as_ref()
                .map(|proxy| proxy.url.clone())
                .unwrap_or_default(),
            tls: request
                .tls
                .as_ref()
                .is_some_and(|tls| tls.accept_invalid_certs),
            webdriver_url: webdriver_url.map(str::to_string),
            binary: binary.map(str::to_string),
            login_key,
        })
    }
}

fn driver_error(error: impl std::fmt::Display) -> downloader::Error {
    downloader::Error::Browser(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::login::resolve_login_value;
    use super::navigation::browser_headers;
    use super::*;

    #[test]
    fn browser_uses_a_default_user_agent_only_when_request_does_not_specify_one() {
        let request = net::Request::new("https://example.com").unwrap();
        let actual = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/157.0.8103.38 Safari/537.36";
        let headers = browser_headers(&request, Some(actual));
        assert!(headers["user-agent"].contains("HeadlessChrome/157.0."));
        assert!(headers["user-agent"].contains("Macintosh"));

        let mut request = request;
        request
            .headers
            .try_set("User-Agent", "custom-agent")
            .unwrap();
        let headers = browser_headers(&request, Some(actual));
        assert_eq!(headers["user-agent"], "custom-agent");
    }

    #[test]
    fn session_key_uses_origin_not_path() {
        let mut first = net::Request::new("https://example.com/index").unwrap();
        first.task_id = "task".to_string();
        first.trace_id = "trace".to_string();
        let mut second = net::Request::new("https://example.com/detail").unwrap();
        second.task_id = first.task_id.clone();
        second.trace_id = first.trace_id.clone();

        assert_eq!(
            SessionKey::from_request(&first, None, None).unwrap(),
            SessionKey::from_request(&second, None, None).unwrap()
        );
    }

    #[test]
    fn session_key_separates_trace_and_origin() {
        let mut first = net::Request::new("https://example.com/index").unwrap();
        first.task_id = "task".to_string();
        first.trace_id = "trace-a".to_string();

        let mut different_trace = first.clone();
        different_trace.trace_id = "trace-b".to_string();

        let mut different_origin = first.clone();
        different_origin.url = "https://other.example.com/index".to_string();

        let first = SessionKey::from_request(&first, None, None).unwrap();
        let different_trace = SessionKey::from_request(&different_trace, None, None).unwrap();
        let different_origin = SessionKey::from_request(&different_origin, None, None).unwrap();

        assert_ne!(first, different_trace);
        assert_ne!(first, different_origin);
    }

    #[test]
    fn session_key_separates_login_keys_from_the_trace_snapshot() {
        let config = crate::config::Config::from_yaml(
            r#"
spider:
  name: books
  login:
    login_key: account_a
    url: https://example.com/login
    check:
      cookie: sid
  start:
    - node: index
      url: https://example.com
graph:
  nodes:
    index: {}
  edges: []
"#,
        )
        .unwrap();
        let snapshot = Arc::new(crate::trace::Snapshot::rules("task", config));
        let mut request = net::Request::new("https://example.com").unwrap();
        request.task_id = "task".to_string();
        request.trace_id = "trace".to_string();
        request.set_snapshot(snapshot);

        let key = SessionKey::from_request(&request, None, None).unwrap();

        assert_eq!(key.login_key.as_deref(), Some("account_a"));
    }

    #[test]
    fn login_values_resolve_from_request_vals() {
        let vals = HashMap::from([(
            "username".to_string(),
            serde_json::Value::String("alice".to_string()),
        )]);
        assert_eq!(
            resolve_login_value("$vals.username", &vals).unwrap(),
            "alice"
        );
        assert!(resolve_login_value("$vals.password", &vals).is_err());
        assert!(resolve_login_value("env:JD_PASSWORD", &vals).is_err());
        assert_eq!(
            resolve_login_value("public-label", &vals).unwrap(),
            "public-label"
        );
    }

    #[tokio::test]
    async fn browser_session_limit_is_hard_when_all_slots_are_occupied() {
        let browser = Browser::new().with_max_sessions(1).unwrap();
        let slot = browser.reserve_session_slot().unwrap();

        let error = browser.reserve_session_slot().unwrap_err();
        assert!(matches!(
            error,
            downloader::Error::SessionLimitReached { limit: 1 }
        ));

        drop(slot);
        assert!(browser.reserve_session_slot().is_ok());
    }
}
