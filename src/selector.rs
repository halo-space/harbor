#[cfg(feature = "ai")]
pub(crate) mod ai;
pub mod css;
pub mod json;
pub mod regex;
pub mod xpath;

pub use crate::error::selector::Error;
