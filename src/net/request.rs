mod body;
pub mod config;
mod contract;
pub mod hash;
pub mod snapshot;
mod template;
mod transport;

pub use config::Config;
pub use contract::{Mode, ProxyConfig, Request, Scroll, State, TlsConfig};
pub use snapshot::{MAX_RETRY_COUNT, Snapshot};
pub(crate) use template::references as template_references;

/// Default total execution timeout for one Request attempt, in milliseconds.
pub const DEFAULT_TIMEOUT_MILLIS: u64 = 600_000;
