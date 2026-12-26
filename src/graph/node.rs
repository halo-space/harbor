use indexmap::IndexMap;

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
    // Normalized nodes need no scratch space on subsequent validation.
    pub(crate) fn bind_order(&self, node: &str) -> Result<Option<Vec<usize>>, String> {
        let binds = &self.binds;
        if binds.values().enumerate().all(|(index, bind)| {
            bind.dependencies()
                .all(|key| binds.get_index_of(key).is_some_and(|dep| dep < index))
        }) {
            return Ok(None);
        }

        // Walk dependencies without recursing on the depth of a user-provided graph.
        let mut done = vec![false; binds.len()];
        let mut active = vec![false; binds.len()];
        let mut stack = Vec::new();
        let mut order = Vec::with_capacity(binds.len());
        for start in 0..binds.len() {
            if done[start] {
                continue;
            }
            active[start] = true;
            stack.push((start, binds[start].dependencies()));
            while let Some((index, dependencies)) = stack.last_mut() {
                let current = *index;
                let Some(key) = dependencies.next() else {
                    active[current] = false;
                    done[current] = true;
                    order.push(current);
                    stack.pop();
                    continue;
                };
                let Some(dep) = binds.get_index_of(key) else {
                    return Err(format!(
                        "node {node} contains undefined value reference: $binds.{key}"
                    ));
                };
                if active[dep] {
                    let mut cycle = stack
                        .iter()
                        .skip_while(|(i, _)| *i != dep)
                        .filter_map(|(i, _)| binds.get_index(*i).map(|(key, _)| key.as_str()))
                        .collect::<Vec<_>>();
                    cycle.push(key);
                    return Err(format!(
                        "node {node} has cyclic binds: {}",
                        cycle.join(" -> ")
                    ));
                }
                if !done[dep] {
                    active[dep] = true;
                    stack.push((dep, binds[dep].dependencies()));
                }
            }
        }
        Ok(Some(order))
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
