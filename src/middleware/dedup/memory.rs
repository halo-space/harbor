use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use async_trait::async_trait;

use crate::item::Item;
use crate::middleware::{Error, Middleware, Next, Spec};
use crate::net::Request;

use super::{Config, Fingerprint, Ttl, invalid};

#[derive(Clone, Default)]
pub struct Memory {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    values: HashMap<Fingerprint, Option<Instant>>,
    expirations: BinaryHeap<Reverse<(Instant, Fingerprint)>>,
}

#[async_trait]
impl Middleware for Memory {
    fn order(&self, hook: &str) -> i32 {
        if hook == "before_item" { 100 } else { 400 }
    }

    async fn before_scheduler(
        &self,
        request: Request,
        spec: &Spec,
    ) -> Result<Next<Request>, Error> {
        if request.dont_filter {
            return Ok(Next::Continue(request));
        }
        let config = Config::from_spec(spec)?;
        let Some(fingerprint) = config.fingerprint(&request)? else {
            return Ok(Next::Continue(request));
        };
        self.check(request, fingerprint, config.ttl())
    }

    async fn before_item(
        &self,
        item: Box<dyn Item>,
        spec: &Spec,
    ) -> Result<Next<Box<dyn Item>>, Error> {
        let config = Config::from_spec(spec)?;
        let Some(fingerprint) = config.fingerprint_item(item.as_ref())? else {
            return Ok(Next::Continue(item));
        };
        self.check(item, fingerprint, config.ttl())
    }
}

impl Memory {
    fn check<T>(&self, value: T, fingerprint: Fingerprint, ttl: Ttl) -> Result<Next<T>, Error> {
        let now = Instant::now();
        expires(now, ttl)?;
        {
            let mut state = self.state();
            state.remove_expired(now);
            if state.values.contains_key(&fingerprint) {
                return Ok(Next::Skip);
            }
        }
        let memory = self.clone();
        if super::defer(fingerprint.clone(), async move {
            memory.contains_or_insert(fingerprint, ttl).map(|_| ())
        }) {
            Ok(Next::Continue(value))
        } else {
            Ok(Next::Skip)
        }
    }

    fn contains_or_insert(&self, fingerprint: Fingerprint, ttl: Ttl) -> Result<bool, Error> {
        let now = Instant::now();
        if ttl == Ttl::Disabled {
            return Ok(false);
        }
        let expires = expires(now, ttl)?;
        let mut state = self.state();
        state.remove_expired(now);
        if state.values.contains_key(&fingerprint) {
            return Ok(true);
        }
        state.values.insert(fingerprint.clone(), expires);
        if let Some(expires) = expires {
            state.expirations.push(Reverse((expires, fingerprint)));
        }
        Ok(false)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn expires(now: Instant, ttl: Ttl) -> Result<Option<Instant>, Error> {
    match ttl {
        Ttl::Finite(duration) => now
            .checked_add(duration)
            .map(Some)
            .ok_or_else(|| invalid("ttl exceeds the runtime clock range; use -1 for permanent")),
        Ttl::Disabled | Ttl::Permanent => Ok(None),
    }
}

impl State {
    fn remove_expired(&mut self, now: Instant) {
        while self
            .expirations
            .peek()
            .is_some_and(|Reverse((expires, _))| *expires <= now)
        {
            let Some(Reverse((expires, fingerprint))) = self.expirations.pop() else {
                break;
            };
            if self.values.get(&fingerprint) == Some(&Some(expires)) {
                self.values.remove(&fingerprint);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    async fn enqueue(memory: &Memory, mut request: Request, spec: &Spec) -> Next<Request> {
        use crate::middleware::registry::Output;
        let registry = crate::middleware::Registry::new();
        registry.register("dedup", memory.clone());
        request.middlewares.push(spec.clone());
        let mut batch = crate::middleware::dedup::Batch::default();
        let result = batch
            .check(registry.before_scheduler(request))
            .await
            .unwrap();
        batch.commit().await;
        match result {
            Output::Continue(value) => Next::Continue(value),
            Output::Skip { .. } => Next::Skip,
        }
    }

    fn spec(ttl: serde_json::Value) -> Spec {
        Spec::new("dedup").args(serde_json::json!({
            "key": ["$request.url"],
            "ttl": ttl
        }))
    }

    fn request(task: &str, node: &str, url: &str) -> Request {
        let mut request = Request::new(url).unwrap().with_node(node);
        request.task_id = task.to_string();
        request
    }

    #[tokio::test]
    async fn url_fragments_follow_download_mode_unless_normalization_is_disabled() {
        use crate::net::Mode;

        let base = "https://fund.eastmoney.com/data/fundranking.html";
        let raw = Spec::new("dedup").args(serde_json::json!({
            "key": ["$request.url"], "normalize": {"enabled": false}
        }));
        let normalized = spec((-1).into());
        for (mode, rule, distinct) in [
            (Mode::Http, &normalized, false),
            (Mode::Browser, &normalized, true),
            (Mode::Http, &raw, true),
            (Mode::Browser, &raw, true),
        ] {
            let memory = Memory::default();
            let page = |order: &str| {
                request(
                    "fund",
                    "rank",
                    &format!("{base}#tall;c0;r;s1nzf;pn50;{order}"),
                )
                .with_mode(mode.clone())
            };
            let first = page("ddesc");
            let original = first.url.clone();
            let Next::Continue(accepted) = enqueue(&memory, first, rule).await else {
                panic!("first request must be admitted");
            };
            assert_eq!(accepted.url, original);
            assert_eq!(
                matches!(
                    enqueue(&memory, page("dasc"), rule).await,
                    Next::Continue(_)
                ),
                distinct,
                "{mode:?} {rule:?}"
            );
            assert!(matches!(
                enqueue(&memory, page("ddesc"), rule).await,
                Next::Skip
            ));
        }
    }

    #[tokio::test]
    async fn shares_task_node_membership_across_traces() {
        let memory = Memory::default();
        let mut first = request("task", "detail", "https://example.com/article");
        first.trace_id = "trace-a".to_string();
        let mut second = first.clone();
        second.trace_id = "trace-b".to_string();

        assert!(matches!(
            enqueue(&memory, first, &spec((-1).into())).await,
            Next::Continue(_)
        ));
        assert!(matches!(
            memory
                .before_scheduler(second, &spec((-1).into()))
                .await
                .unwrap(),
            Next::Skip
        ));
    }

    #[tokio::test]
    async fn isolates_tasks_and_nodes() {
        let memory = Memory::default();
        for request in [
            request("task-a", "detail", "https://example.com/article"),
            request("task-b", "detail", "https://example.com/article"),
            request("task-a", "page", "https://example.com/article"),
        ] {
            assert!(matches!(
                enqueue(&memory, request, &spec((-1).into())).await,
                Next::Continue(_)
            ));
        }
    }

    #[tokio::test]
    async fn spec_key_isolates_membership_for_the_same_paths() {
        let memory = Memory::default();
        let first = spec((-1).into()).key("first");
        let second = spec((-1).into()).key("second");
        let page = || request("task", "detail", "https://example.com/article");

        for rule in [&first, &second] {
            assert!(matches!(
                enqueue(&memory, page(), rule).await,
                Next::Continue(_)
            ));
            assert!(matches!(enqueue(&memory, page(), rule).await, Next::Skip));
        }
    }

    #[tokio::test]
    async fn item_rules_are_independent_within_and_across_batches() {
        use crate::item::{Item, Map, Values};
        use crate::middleware::{Registry, dedup::Batch, registry::Output};

        let registry = Registry::new();
        let check = |title: &str, code: &str| {
            let mut item = Map::new(Values::from([
                ("title".into(), title.into()),
                ("code".into(), code.into()),
            ]));
            item.state_mut().set_scope("task", "detail");
            for field in ["title", "code"] {
                item.middlewares_mut().push(
                    Spec::new("dedup")
                        .key(field)
                        .hook("before_item")
                        .args(serde_json::json!({"key": [format!("$item.{field}")]})),
                );
            }
            registry.before_item(Box::new(item), None)
        };

        let mut batch = Batch::default();
        for (title, code) in [("A", "X"), ("B", "A")] {
            assert!(matches!(
                batch.check(check(title, code)).await.unwrap(),
                Output::Continue(_)
            ));
        }
        batch.commit().await;
        for (title, code) in [("A", "Y"), ("C", "A")] {
            assert!(matches!(
                check(title, code).await.unwrap(),
                Output::Skip { .. }
            ));
        }
        assert!(matches!(
            check("X", "B").await.unwrap(),
            Output::Continue(_)
        ));
    }

    #[tokio::test]
    async fn zero_ttl_and_dont_filter_bypass_lookup_and_validation() {
        let memory = Memory::default();
        let zero = spec(0.into());
        for _ in 0..2 {
            assert!(matches!(
                memory
                    .before_scheduler(
                        request("task", "detail", "https://example.com/article"),
                        &zero,
                    )
                    .await
                    .unwrap(),
                Next::Continue(_)
            ));
        }
        assert!(memory.state().values.is_empty());

        let mut bypass = request("", "detail", "https://example.com/article");
        bypass.dont_filter = true;
        let missing = Spec::new("dedup").args(serde_json::json!({
            "key": ["$vals.missing"]
        }));
        assert!(matches!(
            memory.before_scheduler(bypass, &missing).await.unwrap(),
            Next::Continue(_)
        ));
    }

    #[tokio::test]
    async fn finite_ttl_expires() {
        let memory = Memory::default();
        let ttl = spec(10.into());
        let value = || request("task", "detail", "https://example.com/article");

        assert!(matches!(
            enqueue(&memory, value(), &ttl).await,
            Next::Continue(_)
        ));
        assert!(matches!(
            memory.before_scheduler(value(), &ttl).await.unwrap(),
            Next::Skip
        ));
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(matches!(
            memory.before_scheduler(value(), &ttl).await.unwrap(),
            Next::Continue(_)
        ));
    }

    #[test]
    fn deadline_overflow_does_not_mutate_state() {
        if Instant::now().checked_add(Duration::MAX).is_some() {
            return;
        }
        let memory = Memory::default();
        let fingerprint = Config::from_spec(&spec((-1).into()))
            .unwrap()
            .fingerprint(&request("task", "detail", "https://example.com/article"))
            .unwrap()
            .unwrap();

        assert!(
            memory
                .contains_or_insert(fingerprint, Ttl::Finite(Duration::MAX))
                .is_err()
        );
        let state = memory.state();
        assert!(state.values.is_empty());
        assert!(state.expirations.is_empty());
    }

    #[tokio::test]
    async fn concurrent_checks_are_read_only_until_a_push_succeeds() {
        let memory = Memory::default();
        let spec = spec((-1).into());
        let value = || request("task", "detail", "https://example.com/article");
        let (a, b) = tokio::join!(
            memory.before_scheduler(value(), &spec),
            memory.before_scheduler(value(), &spec)
        );
        assert!(matches!(a.unwrap(), Next::Continue(_)));
        assert!(matches!(b.unwrap(), Next::Continue(_)));
        assert!(memory.state().values.is_empty());
        assert!(matches!(
            enqueue(&memory, value(), &spec).await,
            Next::Continue(_)
        ));
        assert!(matches!(
            memory.before_scheduler(value(), &spec).await.unwrap(),
            Next::Skip
        ));
    }

    #[tokio::test]
    async fn queued_url_does_not_filter_its_item() {
        use crate::item::{Item, Map, Values};

        let memory = Memory::default();
        let url = "https://example.com/article";
        let page = request("task", "detail", url);
        let rule = spec((-1).into());
        assert!(matches!(
            enqueue(&memory, page.clone(), &rule).await,
            Next::Continue(_)
        ));
        assert!(matches!(enqueue(&memory, page, &rule).await, Next::Skip));
        let mut article = Map::new(Values::from([("url".into(), url.into())]));
        article.state_mut().set_scope("task", "detail");
        let rule = Spec::new("dedup")
            .hook("before_item")
            .args(serde_json::json!({"key": ["$item.url"]}));
        assert!(matches!(
            memory.before_item(Box::new(article), &rule).await.unwrap(),
            Next::Continue(_)
        ));
    }

    #[tokio::test]
    async fn item_checks_outside_a_submission_are_read_only() {
        let memory = Memory::default();
        let spec = Spec::new("dedup")
            .hook("before_item")
            .args(serde_json::json!({
                "key": ["$item.title"],
                "ttl": -1
            }));
        let item = || {
            let mut item = crate::item::Map::new(indexmap::IndexMap::from([(
                "title".to_string(),
                serde_json::json!("same"),
            )]));
            crate::item::Item::state_mut(&mut item).set_scope("task", "detail");
            Box::new(item) as Box<dyn crate::item::Item>
        };

        assert!(matches!(
            memory.before_item(item(), &spec).await.unwrap(),
            Next::Continue(_)
        ));
        assert!(matches!(
            memory.before_item(item(), &spec).await.unwrap(),
            Next::Continue(_)
        ));
    }
}
