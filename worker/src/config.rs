use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum number of Requests executing at once. The Scheduler sets the per-claim limit.
    pub concurrency: usize,
    pub store_dir: PathBuf,
    #[cfg(feature = "browser")]
    pub browser: BrowserConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            concurrency: 5,
            store_dir: PathBuf::from("."),
            #[cfg(feature = "browser")]
            browser: BrowserConfig::default(),
        }
    }
}

#[cfg(feature = "browser")]
#[derive(Clone, Debug)]
pub struct BrowserConfig {
    pub webdriver_url: Option<String>,
    pub binary: Option<String>,
    pub headless: bool,
}

#[cfg(feature = "browser")]
impl Default for BrowserConfig {
    fn default() -> Self {
        Self {
            webdriver_url: None,
            binary: None,
            headless: true,
        }
    }
}
