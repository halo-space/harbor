use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use serde_json::Value;

use crate::stats::Counter;

#[derive(Default)]
pub(crate) struct Delta {
    counts: Mutex<Counts>,
}

type Output = (String, Option<[u8; 32]>);

#[derive(Default)]
struct Counts {
    counters: HashMap<String, Counter>,
    // Only retryable parses defer skipped children. A later push may supersede a skip.
    skipped: HashMap<Output, (String, String)>,
}

impl Counts {
    fn totals(&self) -> Cow<'_, HashMap<String, Counter>> {
        let mut totals = Cow::Borrowed(&self.counters);
        for (node, middleware) in self.skipped.values() {
            let counter = totals.to_mut().entry(node.clone()).or_default();
            counter.total += 1;
            skip(counter, middleware);
        }
        totals
    }
}

fn skip(counter: &mut Counter, middleware: &str) {
    match middleware {
        "dedup" => counter.dedup += 1,
        "validate" => counter.validate += 1,
        _ => counter.filter += 1,
    }
}

impl Delta {
    pub(crate) fn total(&self, name: &str, count: usize) {
        self.update(name, |counter| counter.total += count as i64);
    }

    pub(crate) fn done(&self, name: &str, count: usize) {
        self.update(name, |counter| counter.done += count as i64);
    }

    pub(crate) fn filter(&self, name: &str, count: usize) {
        self.update(name, |counter| counter.filter += count as i64);
    }

    pub(crate) fn skip(&self, name: &str, middleware: &str) {
        self.update(name, |counter| skip(counter, middleware));
    }

    pub(crate) fn skip_request(&self, node: String, middleware: String, output: Option<Output>) {
        let mut counts = self.lock();
        if let Some(output) = output {
            counts.skipped.insert(output, (node, middleware));
        } else {
            let counter = counts.counters.entry(node).or_default();
            counter.total += 1;
            skip(counter, &middleware);
        }
    }

    pub(crate) fn submitted(&self, outputs: impl Iterator<Item = Output>) {
        let mut counts = self.lock();
        for output in outputs {
            if counts.skipped.is_empty() {
                break;
            }
            counts.skipped.remove(&output);
        }
    }

    pub(crate) fn into_counters(self) -> HashMap<String, Counter> {
        let counts = self
            .counts
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if counts.skipped.is_empty() {
            counts.counters
        } else {
            counts.totals().into_owned()
        }
    }

    pub(crate) fn validate(&self, name: &str, count: usize) {
        self.update(name, |counter| counter.validate += count as i64);
    }

    pub(crate) fn download(&self, name: &str, count: usize) {
        self.update(name, |counter| counter.download += count as i64);
    }

    pub(crate) fn snapshot(&self) -> HashMap<String, Value> {
        self.lock()
            .totals()
            .iter()
            .filter(|(_, counter)| !counter.is_empty())
            .filter_map(|(name, counter)| {
                serde_json::to_value(counter)
                    .ok()
                    .map(|value| (name.clone(), value))
            })
            .collect()
    }

    fn update(&self, name: &str, update: impl FnOnce(&mut Counter)) {
        let mut counts = self.lock();
        update(counts.counters.entry(name.to_string()).or_default());
    }

    fn lock(&self) -> MutexGuard<'_, Counts> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accumulates_and_serializes_counters() {
        let delta = Delta::default();
        delta.total("detail", 2);
        delta.done("detail", 1);
        delta.validate("detail", 1);

        assert_eq!(
            delta.snapshot()["detail"],
            serde_json::json!({
                "total": 2,
                "done": 1,
                "filter": 0,
                "dedup": 0,
                "validate": 1,
                "download": 0
            })
        );
    }
}
