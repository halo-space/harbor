#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "redis")]
pub mod redis;
mod worker;

const NAMESPACE: &str = "crawler";
const MAX_NAMESPACE_LEN: usize = 128;

fn namespace(namespace: impl Into<String>) -> Result<String, harbor::scheduler::Error> {
    let namespace = namespace.into();
    if namespace.trim().is_empty() {
        return Err(harbor::scheduler::Error::Message(
            "Scheduler namespace must not be empty".to_string(),
        ));
    }
    if namespace.len() > MAX_NAMESPACE_LEN {
        return Err(harbor::scheduler::Error::Message(format!(
            "Scheduler namespace must not exceed {MAX_NAMESPACE_LEN} bytes"
        )));
    }
    if namespace.chars().any(char::is_control) {
        return Err(harbor::scheduler::Error::Message(
            "Scheduler namespace must not contain control characters".to_string(),
        ));
    }
    Ok(namespace)
}
