use indexmap::IndexMap;
use std::collections::HashSet;

#[derive(Default)]
pub(crate) struct Scope {
    rows: HashSet<String>,
}

impl Scope {
    pub(crate) fn is_row(&self, path: &str) -> bool {
        path == "$item"
            || path.starts_with("$item.")
            || path.starts_with("$item[")
            || self.rows.contains(path)
    }

    pub(crate) fn has_rows(&self) -> bool {
        !self.rows.is_empty()
    }
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub allowed_domains: Option<Vec<String>>,
    #[serde(default)]
    pub fields: IndexMap<String, crate::graph::rules::Field>,
    #[serde(default)]
    pub binds: IndexMap<String, crate::graph::rules::Bind>,
    #[serde(default)]
    pub middlewares: Vec<crate::middleware::Spec>,
}

impl Config {
    // A fallback selector still determines scope, even when an earlier selector wins.
    pub(crate) fn scope(&self, node: &str) -> Result<Scope, String> {
        let mut scope = Scope::default();
        let fields = self.field_order(node)?;
        for i in 0..self.fields.len() {
            let at = fields.as_ref().map_or(i, |order| order[i]);
            let (name, field) = self.fields.get_index(at).expect("validated field order");
            if field
                .selectors
                .iter()
                .filter_map(|s| s.from())
                .any(|p| scope.is_row(p))
            {
                scope.rows.insert(format!("$fields.{name}"));
            }
        }
        let binds = self.bind_order(node)?;
        for i in 0..self.binds.len() {
            let at = binds.as_ref().map_or(i, |order| order[i]);
            let (name, bind) = self.binds.get_index(at).expect("validated bind order");
            if bind.references().any(|p| scope.is_row(p)) {
                scope.rows.insert(format!("$binds.{name}"));
            }
        }
        Ok(scope)
    }

    fn field_order(&self, node: &str) -> Result<Option<Vec<usize>>, String> {
        order(node, "fields", &self.fields, |field| {
            field
                .selectors
                .iter()
                .filter_map(|s| s.from()?.strip_prefix("$fields."))
        })
    }

    pub(crate) fn bind_order(&self, node: &str) -> Result<Option<Vec<usize>>, String> {
        order(
            node,
            "binds",
            &self.binds,
            crate::graph::rules::Bind::dependencies,
        )
    }

    pub(crate) fn sort_binds(&mut self, node: &str) -> Result<(), String> {
        if let Some(order) = self.bind_order(node)? {
            // Move each entry to its new position without cloning its pipeline or template.
            let mut positions = vec![0; order.len()];
            for (to, from) in order.into_iter().enumerate() {
                positions[from] = to;
            }
            for i in 0..positions.len() {
                while positions[i] != i {
                    let to = positions[i];
                    self.binds.swap_indices(i, to);
                    positions.swap(i, to);
                }
            }
        }
        Ok(())
    }
}

// Iterative traversal also handles long, user-defined chains without recursive calls.
fn order<'a, T, I: Iterator<Item = &'a str>>(
    node: &str,
    group: &str,
    entries: &'a IndexMap<String, T>,
    references: impl Fn(&'a T) -> I,
) -> Result<Option<Vec<usize>>, String> {
    if entries.values().enumerate().all(|(index, bind)| {
        references(bind).all(|key| entries.get_index_of(key).is_some_and(|dep| dep < index))
    }) {
        return Ok(None);
    }

    // Walk dependencies without recursing on the depth of a user-provided graph.
    let mut done = vec![false; entries.len()];
    let mut active = vec![false; entries.len()];
    let mut stack = Vec::new();
    let mut order = Vec::with_capacity(entries.len());
    for start in 0..entries.len() {
        if done[start] {
            continue;
        }
        active[start] = true;
        stack.push((start, references(&entries[start])));
        while let Some((index, dependencies)) = stack.last_mut() {
            let current = *index;
            let Some(key) = dependencies.next() else {
                active[current] = false;
                done[current] = true;
                order.push(current);
                stack.pop();
                continue;
            };
            let Some(dep) = entries.get_index_of(key) else {
                return Err(format!(
                    "node {node} contains undefined value reference: ${group}.{key}"
                ));
            };
            if active[dep] {
                let mut cycle = stack
                    .iter()
                    .skip_while(|(i, _)| *i != dep)
                    .filter_map(|(i, _)| entries.get_index(*i).map(|(key, _)| key.as_str()))
                    .collect::<Vec<_>>();
                cycle.push(key);
                return Err(format!(
                    "node {node} has cyclic {group}: {}",
                    cycle.join(" -> ")
                ));
            }
            if !done[dep] {
                active[dep] = true;
                stack.push((dep, references(&entries[dep])));
            }
        }
    }
    Ok(Some(order))
}
