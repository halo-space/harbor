mod contract;
pub mod init;
mod lease;
pub mod memory;

pub use crate::error::scheduler::Error;
pub use contract::Scheduler;
pub use init::Init;
pub use lease::Lease;
pub use memory::Memory;

/// Maximum Requests per claim when no scheduler-specific limit is configured.
pub const LIMIT: usize = 5;
