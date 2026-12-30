use std::collections::HashSet;

use indexmap::IndexMap;

use super::value::ItemPaths;
use crate::{config, graph::rules::Bind, net};

pub(super) struct Branch {
    pub index: usize,
    pub outputs: Vec<String>,
}

// Edges with the same source share one evaluation per row, not one eager set of inputs.
#[derive(Default)]
pub(super) struct Plan<'a> {
    pub page: Vec<String>,
    pub groups: IndexMap<Option<&'a str>, Vec<Branch>>,
    pub paths: ItemPaths,
    pub row_fields: HashSet<&'a str>,
    pub row_binds: HashSet<&'a str>,
    pub urls: HashSet<&'a str>,
}

impl<'a> Plan<'a> {
    pub fn new(config: &'a config::Config, request: &net::Request) -> Result<Self, crate::Error> {
        let mut plan = Self::default();
        let name = request.node_key();
        let node = &config.graph.nodes[name];
        let scope = node.scope(name).map_err(crate::Error::message)?;
        let mut referenced = HashSet::new();
        let mut track =
            |path: &str, referenced: &mut HashSet<String>| -> Result<(), crate::Error> {
                if path.starts_with("$item") && path != "$item" && !plan.paths.contains_key(path) {
                    plan.paths
                        .insert(path.to_owned(), crate::selector::json::item_path(path)?);
                }
                referenced.insert(path.to_owned());
                Ok(())
            };

        plan.groups.insert(None, Vec::new());
        let edges = config
            .graph
            .edges
            .iter()
            .enumerate()
            .filter(|(_, e)| e.from == name);
        let mut targets = HashSet::new();
        for (index, edge) in edges {
            if let Some(path) = edge.url_input() {
                targets.insert(path);
            }
            let outputs = edge.output_inputs(node, config.item.as_ref())?;
            for path in edge
                .condition_inputs()
                .into_iter()
                .chain(outputs.iter().map(String::as_str))
            {
                track(path, &mut referenced)?;
            }
            plan.groups
                .entry(edge.each.as_deref())
                .or_default()
                .push(Branch { index, outputs });
        }
        for source in plan
            .groups
            .keys()
            .flatten()
            .copied()
            .chain(request.scroll.as_ref().and_then(|s| s.key.as_deref()))
        {
            track(source, &mut referenced)?;
            plan.page.push(source.to_owned());
        }
        for selector in node.fields.values().flat_map(|field| &field.selectors) {
            if let Some(path) = selector.from() {
                track(path, &mut referenced)?;
            }
        }
        // Only an exclusive link source needs URL-specific blank fallback. A template's
        // variables, and fields shared with any other consumer, keep their original values.
        for (name, bind) in node.binds.iter().rev() {
            let mut inputs = bind.references();
            if let Bind::Pipeline { from, .. } = bind {
                let key = format!("$binds.{name}");
                if targets.contains(key.as_str()) && !referenced.contains(&key) {
                    targets.insert(from);
                    // The pipeline source is a link; transform arguments are ordinary inputs.
                    inputs.next();
                }
            }
            for path in inputs {
                track(path, &mut referenced)?;
            }
        }
        for path in targets {
            if let Some(name) = path.strip_prefix("$fields.")
                && !referenced.contains(path)
            {
                plan.urls.insert(name);
            }
            track(path, &mut referenced)?;
        }
        // A standalone page field or bind is itself an output, even on a terminal node.
        // Referenced values are resolved by their consumers, including selector fallbacks.
        for key in node.fields.keys() {
            let path = format!("$fields.{key}");
            if scope.is_row(&path) {
                plan.row_fields.insert(key);
            } else if !referenced.contains(&path) {
                plan.page.push(path);
            }
        }
        for key in node.binds.keys() {
            let path = format!("$binds.{key}");
            if scope.is_row(&path) {
                plan.row_binds.insert(key);
            } else if !referenced.contains(&path) {
                plan.page.push(path);
            }
        }
        Ok(plan)
    }
}
