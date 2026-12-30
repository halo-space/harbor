use indexmap::IndexMap;

use crate::graph::rules::ValueRef;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Request,
    Item,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionOp {
    Present,
    Absent,
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Predicate {
    pub from: String,
    pub op: ConditionOp,
    #[serde(default)]
    pub value: Option<ValueRef>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct All {
    pub all: Vec<Condition>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Any {
    pub any: Vec<Condition>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
pub enum Condition {
    Predicate(Predicate),
    All(All),
    Any(Any),
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub from: String,
    pub kind: Kind,
    #[serde(default)]
    pub each: Option<String>,
    #[serde(default)]
    pub request: Option<crate::graph::request::Spec>,
    #[serde(default)]
    pub vals: IndexMap<String, crate::graph::rules::ValueRef>,
    #[serde(default)]
    pub when: Option<Condition>,
    #[serde(default, rename = "fn")]
    pub function: Option<String>,
}

impl Spec {
    pub(crate) fn condition_inputs(&self) -> Vec<&str> {
        let mut paths = Vec::new();
        let mut conditions = self.when.iter().collect::<Vec<_>>();
        while let Some(condition) = conditions.pop() {
            match condition {
                Condition::All(group) => conditions.extend(&group.all),
                Condition::Any(group) => conditions.extend(&group.any),
                Condition::Predicate(p) => {
                    paths.push(p.from.as_str());
                    paths.extend(p.value.iter().filter_map(|value| value.from.as_deref()));
                }
            }
        }
        paths
    }

    pub(crate) fn url_input(&self) -> Option<&str> {
        self.request.as_ref()?.url.from.as_deref()
    }

    /// Payload inputs are needed only after the condition and URL checks pass.
    pub(crate) fn output_inputs(
        &self,
        node: &crate::graph::node::Config,
        item: Option<&crate::item::Config>,
    ) -> Result<Vec<String>, crate::config::Error> {
        let mut paths = Vec::new();
        if let Some(request) = &self.request {
            paths.extend(request.vals.values().filter_map(|v| v.from.clone()));
            request.transport.references(|name| {
                if name.starts_with("fields.") || name.starts_with("binds.") {
                    paths.push(format!("${name}"));
                }
                false
            })?;
        } else if let Some(item) = item {
            paths.extend(self.vals.values().filter_map(|v| v.from.clone()));
            let fields = item
                .schema_fields()
                .map_err(|e| crate::config::Error::Message(e.to_string()))?;
            for name in fields.keys().filter(|key| !self.vals.contains_key(*key)) {
                if node.binds.contains_key(name) {
                    paths.push(format!("$binds.{name}"));
                } else if node.fields.contains_key(name) {
                    paths.push(format!("$fields.{name}"));
                }
            }
        }
        Ok(paths)
    }
}
