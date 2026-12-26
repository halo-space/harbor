use serde::{Deserialize, Deserializer, de::Error};
use std::collections::HashMap;

use crate::graph;

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(deserialize_with = "nodes")]
    pub nodes: HashMap<String, graph::node::Config>,
    #[serde(default)]
    pub edges: Vec<graph::edge::Spec>,
}

// JSON objects in persisted snapshots do not necessarily preserve declaration order.
fn nodes<'de, D: Deserializer<'de>>(
    input: D,
) -> Result<HashMap<String, graph::node::Config>, D::Error> {
    let mut nodes = HashMap::<String, graph::node::Config>::deserialize(input)?;
    for (name, node) in &mut nodes {
        node.sort_binds(name).map_err(D::Error::custom)?;
    }
    Ok(nodes)
}
