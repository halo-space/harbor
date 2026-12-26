use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    /// The Worker cannot serve this capture mode. The engine stops claiming
    /// work and releases the Request without charging either retry budget.
    #[error("unsupported capture mode: {0}")]
    UnsupportedMode(String),

    #[error("http request failed: {0}")]
    Http(#[source] reqwest::Error),

    #[error("HTTP response status {status}")]
    HttpStatus {
        status: u16,
        retry_after: Option<std::time::Duration>,
    },

    #[error("invalid downloader configuration: {0}")]
    InvalidConfig(String),

    #[error("browser session limit reached ({limit}); no reusable session is available")]
    SessionLimitReached { limit: usize },

    #[error("browser operation failed: {0}")]
    Browser(String),

    #[error("download timed out")]
    Timeout,

    #[error("decoded response body exceeds the {limit}-byte limit")]
    BodyTooLarge { limit: u64 },

    #[error("invalid header value: {0}")]
    InvalidHeaderValue(#[from] reqwest::header::InvalidHeaderValue),

    #[error("redirect target is outside allowed domains: {0}")]
    DisallowedRedirect(String),

    #[error("invalid redirect target: {0}")]
    InvalidRedirect(String),

    #[error("too many redirects")]
    TooManyRedirects,
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}
