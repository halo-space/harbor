use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("dependency failed: {0}")]
    Dependency(String),

    #[error("graph error: {0}")]
    Message(String),
}
