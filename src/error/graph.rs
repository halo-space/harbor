use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("{}field={field} selectors[{index}] failed: {source}", match (.each, .row) {
        (Some(each), Some(row)) => format!("each={each} row={row} "),
        _ => String::new(),
    })]
    Selector {
        each: Option<String>,
        row: Option<usize>,
        field: String,
        index: usize,
        #[source]
        source: Box<crate::Error>,
    },

    #[error("dependency failed: {0}")]
    Dependency(String),

    #[error("graph error: {0}")]
    Message(String),
}
