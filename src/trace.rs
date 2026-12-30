use std::collections::HashMap;
use std::fmt;

use serde_json::Value;

use crate::config;

#[cfg(feature = "runtime-tracing")]
pub(crate) mod data;
#[cfg(feature = "runtime-tracing")]
mod reporter;
mod tracing;

pub use tracing::Tracing;
pub(crate) use tracing::{
    RuntimeContext, current_context, error_class, fetch, operation, output, record_http_method,
    record_http_status, record_result, scheduler_error_class,
};

pub fn next_id() -> String {
    format!("trace_{}", uuid::Uuid::now_v7())
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub task_id: String,
    #[serde(default)]
    pub params: HashMap<String, Value>,
    #[serde(default)]
    pub attachment: Option<Value>,
    pub priority: i32,
    #[serde(default)]
    pub dsl: Option<config::Config>,
    // Only for Init::init; middleware outcomes are not part of the persisted DSL.
    #[serde(skip)]
    pub(crate) skipped: HashMap<String, crate::stats::Counter>,
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Snapshot")
            .field("task_id", &self.task_id)
            .field("params_len", &self.params.len())
            .field("has_attachment", &self.attachment.is_some())
            .field("priority", &self.priority)
            .field("has_dsl", &self.dsl.is_some())
            .finish()
    }
}

impl Snapshot {
    pub fn rules(task_id: impl Into<String>, dsl: config::Config) -> Self {
        let priority = dsl.spider.priority.unwrap_or_default();
        Self {
            task_id: task_id.into(),
            params: HashMap::new(),
            attachment: None,
            priority,
            dsl: Some(dsl),
            skipped: HashMap::new(),
        }
    }

    pub fn code(task_id: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            params: HashMap::new(),
            attachment: None,
            priority: 0,
            dsl: None,
            skipped: HashMap::new(),
        }
    }

    /// 汇总 URL 规则和 before_scheduler 跳过的起始请求，仅在创建 Trace 时计数一次。
    pub fn initial_stats(&self) -> Result<Vec<(String, crate::stats::Counter)>, String> {
        let Some(dsl) = &self.dsl else {
            return Ok(Vec::new());
        };
        let mut stats = std::collections::BTreeMap::from_iter(self.skipped.clone());
        for spec in &dsl.spider.start {
            if spec.allow_url_pattern.is_empty() {
                continue;
            }
            if config::allowed_start(spec, &self.params)
                .map_err(|error| error.to_string())?
                .is_none()
            {
                let counter = stats.entry(spec.node.clone()).or_default();
                counter.total += 1;
                counter.filter += 1;
            }
        }
        Ok(stats.into_iter().collect())
    }

    // A Rust caller may have constructed or edited the configuration after loading it.
    pub(crate) fn sort_binds(&mut self) -> Result<(), String> {
        if let Some(config) = &mut self.dsl {
            for (name, node) in &mut config.graph.nodes {
                node.sort_binds(name)?;
            }
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.task_id.is_empty() {
            return Err("Trace Snapshot task_id must not be empty".to_string());
        }
        if let Some(dsl) = &self.dsl {
            if self.attachment.is_some() {
                return Err(
                    "Rules snapshots must use only spider.attachment in the DSL".to_string()
                );
            }
            dsl.validate().map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_snapshot_has_no_dsl() {
        let snapshot = Snapshot::code("task-1");

        assert!(snapshot.dsl.is_none());
        snapshot.validate().unwrap();
    }

    #[test]
    fn generated_id_is_opaque_and_fixed_length() {
        let id = next_id();

        assert!(id.starts_with("trace_"));
        assert_eq!(id.len(), "trace_".len() + 36);
    }

    #[test]
    fn final_shape_omits_speculative_metadata() {
        let snapshot = Snapshot::code("task-1");
        let encoded = serde_json::to_value(snapshot).unwrap();

        assert!(encoded.get("schema_version").is_none());
        assert!(encoded.get("task_version").is_none());
        assert!(encoded.get("download_mode").is_none());
        assert!(encoded.get("persister_id").is_none());
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let mut encoded = serde_json::to_value(Snapshot::code("task-1")).unwrap();
        encoded["schema_version"] = Value::from(1);

        assert!(serde_json::from_value::<Snapshot>(encoded).is_err());
    }

    #[test]
    fn debug_redacts_params_attachments_and_dsl() {
        let config = config::Config::from_yaml(
            r#"
spider:
  name: books
  start:
    - node: index
      url: https://example.com
      headers:
        Authorization: dsl-header-secret
      cookies:
        session: dsl-cookie-secret
graph:
  nodes:
    index: {}
  edges: []
"#,
        )
        .unwrap();
        let mut snapshot = Snapshot::rules("task-1", config);
        snapshot
            .params
            .insert("token".to_string(), Value::from("params-secret"));
        snapshot.attachment = Some(serde_json::json!({"token": "attachment-secret"}));

        let debug = format!("{snapshot:?}");

        assert!(!debug.contains("params-secret"));
        assert!(!debug.contains("attachment-secret"));
        assert!(!debug.contains("dsl-header-secret"));
        assert!(!debug.contains("dsl-cookie-secret"));
        assert!(debug.contains("params_len: 1"));
        assert!(debug.contains("has_attachment: true"));
    }
}
