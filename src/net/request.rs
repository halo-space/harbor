mod body;
pub mod config;
mod contract;
pub mod hash;
pub mod snapshot;
mod template;
mod transport;

pub use config::Config;
pub use contract::{Mode, ProxyConfig, Request, Resource, Scroll, State, TlsConfig};
pub use snapshot::{MAX_REQUEUES, Snapshot};

pub(crate) fn check_node(node: &str) -> Result<(), String> {
    if node == "items" {
        return Err("Request node must not use the reserved name: items".to_string());
    }
    Ok(())
}
pub(crate) use template::references as template_references;

/// Default total execution timeout for one Request attempt, in milliseconds.
pub const TIMEOUT_MILLIS: u64 = 600_000;
