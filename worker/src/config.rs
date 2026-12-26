use std::path::PathBuf;

use harbor::net::Mode;

#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum number of Requests executing at once. The Scheduler sets the per-claim limit.
    pub concurrency: usize,
    pub store_dir: PathBuf,
    pub download_modes: Vec<Mode>,
    #[cfg(feature = "browser")]
    pub browser: BrowserConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            concurrency: 5,
            store_dir: PathBuf::from("."),
            download_modes: vec![Mode::Http],
            #[cfg(feature = "browser")]
            browser: BrowserConfig::default(),
        }
    }
}

impl Config {
    /// Sets the modes for the built-in Memory scheduler. Custom schedulers set their own.
    pub fn with_modes(mut self, modes: impl IntoIterator<Item = Mode>) -> Self {
        self.download_modes.clear();
        for mode in modes {
            if !self.download_modes.contains(&mode) {
                self.download_modes.push(mode);
            }
        }
        self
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_worker_supports_http_only() {
        assert_eq!(Config::default().download_modes, [Mode::Http]);
    }

    #[test]
    fn download_modes_are_explicit_and_unique() {
        let config = Config::default().with_modes([Mode::Browser, Mode::Http, Mode::Browser]);

        assert_eq!(config.download_modes, [Mode::Browser, Mode::Http]);
    }
}
