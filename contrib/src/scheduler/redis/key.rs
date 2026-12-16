use base64::Engine as _;

#[derive(Clone, Debug)]
pub(super) struct Keys {
    namespace: String,
}

impl Keys {
    pub(super) fn new(namespace: impl Into<String>) -> Result<Self, harbor::scheduler::Error> {
        Ok(Self {
            namespace: crate::scheduler::namespace(namespace)?,
        })
    }

    pub(super) fn namespace(&self) -> &str {
        &self.namespace
    }

    pub(super) fn prefix(&self) -> String {
        format!("{}:", self.namespace)
    }

    pub(super) fn meta(&self) -> String {
        self.key("meta")
    }

    pub(super) fn traces(&self) -> String {
        self.key("traces")
    }

    pub(super) fn trace_tasks(&self) -> String {
        self.key("trace_tasks")
    }

    pub(super) fn request(&self, id: &str) -> String {
        self.request_segment(&segment(id))
    }

    pub(super) fn request_segment(&self, segment: &str) -> String {
        self.key(&format!("request:{segment}"))
    }

    pub(super) fn completion(&self, id: &str, version: i64) -> String {
        format!("{}:completion:{version}", self.request(id))
    }

    pub(super) fn stats(&self, trace_id: &str) -> String {
        self.key(&format!("trace:{}:stats", segment(trace_id)))
    }

    pub(super) fn worker(&self, worker_id: &str) -> String {
        self.key(&format!("worker:{}", segment(worker_id)))
    }

    pub(super) fn processing(&self, mode: &str) -> String {
        self.key(&format!("processing:{mode}"))
    }

    fn key(&self, suffix: &str) -> String {
        format!("{}:{suffix}", self.namespace)
    }
}

pub(super) fn segment(value: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_ids_are_encoded_as_opaque_key_segments() {
        let keys = Keys::new("crawler").unwrap();
        assert_eq!(keys.request("a:b/中"), "crawler:request:YTpiL-S4rQ");
    }

    #[test]
    fn namespace_validation_rejects_ambiguous_values() {
        assert!(Keys::new(" ").is_err());
        assert!(Keys::new("x\n").is_err());
        assert!(Keys::new("x".repeat(crate::scheduler::MAX_NAMESPACE_LEN + 1)).is_err());
    }
}
