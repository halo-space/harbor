use std::collections::HashSet;

use indexmap::IndexMap;
use serde_json::Value;

use super::{Context, Error, Preview, bind, field, plan::Plan, value::Row};
use crate::{graph, net};

pub(super) struct Eval<'a> {
    node: &'a graph::node::Config,
    request: &'a net::Request,
    response: &'a net::Response,
    plan: &'a Plan<'a>,
    preview: bool,
    failed: HashSet<&'a str>,
    incomplete: HashSet<&'a str>,
    pub fields: field::Fields<'a>,
    pub binds: IndexMap<String, Value>,
}

impl<'a> Eval<'a> {
    pub fn new(
        node: &'a graph::node::Config,
        request: &'a net::Request,
        response: &'a net::Response,
        plan: &'a Plan<'a>,
        soup: &'a std::sync::OnceLock<scrape_core::Soup>,
        preview: bool,
    ) -> Self {
        Self {
            node,
            request,
            response,
            plan,
            preview,
            fields: field::Fields::new(response, soup, &plan.row_fields),
            binds: IndexMap::new(),
            failed: HashSet::new(),
            incomplete: HashSet::new(),
        }
    }

    pub fn context<'b>(&'b self, row: Option<Row<'b>>) -> Context<'b> {
        Context {
            request: self.request,
            response: self.response,
            fields: &self.fields.values,
            binds: &self.binds,
            item: row,
            preview: self.preview.then_some(self.node),
        }
    }

    pub fn clear_row(&mut self) {
        self.fields.clear_row();
        for &key in &self.plan.row_binds {
            self.binds.shift_remove(key);
            self.failed.remove(key);
            self.incomplete.remove(key);
        }
    }

    pub fn incomplete_url(&self, path: &str) -> bool {
        path.strip_prefix("$binds.")
            .is_some_and(|key| self.incomplete.contains(key))
    }

    pub async fn require(
        &mut self,
        path: &str,
        row: Option<Row<'_>>,
        mut preview: Option<&mut Preview>,
    ) -> Result<(), crate::Error> {
        if let Some(name) = path.strip_prefix("$fields.") {
            return self
                .fields
                .fill(&self.node.fields, &[name], &self.plan.urls, row, preview)
                .await;
        }
        let Some(root) = path.strip_prefix("$binds.") else {
            return Ok(());
        };
        if self.binds.contains_key(root) || self.failed.contains(root) {
            return Ok(());
        }

        // Walk only this bind's dependencies. Configuration validation rejects cycles.
        let mut stack = vec![(path, false)];
        while let Some((current, ready)) = stack.pop() {
            if let Some(key) = current.strip_prefix("$fields.") {
                self.fields
                    .fill(
                        &self.node.fields,
                        &[key],
                        &self.plan.urls,
                        row,
                        preview.as_deref_mut(),
                    )
                    .await?;
                continue;
            }
            let Some(key) = current.strip_prefix("$binds.") else {
                continue;
            };
            if self.binds.contains_key(key) || self.failed.contains(key) {
                continue;
            }
            let (name, spec) = self
                .node
                .binds
                .get_key_value(key)
                .ok_or_else(|| crate::Error::message(format!("undefined bind: {key}")))?;
            if !ready {
                stack.push((current, true));
                let start = stack.len();
                stack.extend(spec.references().map(|path| (path, false)));
                stack[start..].reverse();
                continue;
            }
            let scope = row.filter(|_| self.plan.row_binds.contains(key));
            match bind::compute(spec, &self.context(scope)) {
                Ok((value, incomplete)) => {
                    #[cfg(feature = "runtime-tracing")]
                    crate::trace::data::field("binds", name, scope.map(|r| r.index), &value);
                    if incomplete
                        || matches!(spec, graph::rules::Bind::Pipeline { from, .. } if self.incomplete_url(from))
                    {
                        self.incomplete.insert(name);
                    }
                    self.binds.insert(name.clone(), value);
                }
                Err(err) => {
                    let Some(out) = preview.as_deref_mut() else {
                        return Err(err);
                    };
                    self.failed.insert(name);
                    out.errors.push(
                        Error::at("binds", Some(name), None, err)
                            .with_row(scope.map(|r| r.each), scope.map(|r| r.index)),
                    );
                }
            }
        }
        Ok(())
    }
}
