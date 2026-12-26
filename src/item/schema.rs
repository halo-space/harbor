use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard};

use halo_validator::validator::{Schema, Validator};
use lru::LruCache;
use serde_json::Value;
use sha2::{Digest, Sha256};

const CAPACITY: NonZeroUsize = NonZeroUsize::new(256).unwrap();

tokio::task_local! {
    // Scheduler implementations validate snapshots without an Engine argument.
    static CURRENT: Arc<Store>;
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SchemaKey([u8; 32]);

impl SchemaKey {
    fn new(schema: &Value) -> Result<Self, crate::item::Error> {
        let mut schema = schema.clone();
        schema.sort_all_objects();
        let bytes = serde_json::to_vec(&schema).map_err(crate::item::Error::from)?;
        Ok(Self(Sha256::digest(bytes).into()))
    }

    pub fn as_hex(self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

pub enum Output {
    Valid,
    Invalid(Vec<halo_validator::validator::FieldError>),
}

pub(crate) struct Prepared {
    pub(crate) key: SchemaKey,
    validator: Validator,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.key.fmt(f)
    }
}

fn prepare(schema: &Value) -> Result<Validator, crate::item::Error> {
    let schema = Schema::from_json(schema.to_string())
        .map_err(|error| crate::item::Error::Message(error.to_string()))?;
    let validator = Validator::with_schema(schema);
    validator
        .prepare()
        .map_err(|error| crate::item::Error::Message(error.to_string()))?;
    Ok(validator)
}

pub(crate) fn check(schema: &Value) -> Result<(), crate::item::Error> {
    CURRENT
        .try_with(|store| store.register(schema).map(drop))
        .unwrap_or_else(|_| prepare(schema).map(drop))
}

impl Prepared {
    pub(crate) async fn validate(&self, value: &Value) -> Result<Output, crate::item::Error> {
        match self.validator.check_map(value).await {
            Ok(()) => Ok(Output::Valid),
            Err(error) if error.is_failed() => {
                Ok(Output::Invalid(error.into_fields().unwrap_or_default()))
            }
            Err(error) => Err(crate::item::Error::Message(error.to_string())),
        }
    }
}

/// Engine-local LRU of the 256 most recently used Item schemas.
pub struct Store {
    validators: Mutex<LruCache<SchemaKey, Arc<Prepared>>>,
}

impl Default for Store {
    fn default() -> Self {
        Self {
            validators: Mutex::new(LruCache::new(CAPACITY)),
        }
    }
}

impl Store {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) async fn scope<T>(self: Arc<Self>, future: impl Future<Output = T>) -> T {
        CURRENT.scope(self, future).await
    }

    /// Register or refresh a schema. A key alone does not pin an entry after eviction.
    pub fn register(&self, schema: &Value) -> Result<SchemaKey, crate::item::Error> {
        self.get(schema).map(|prepared| prepared.key)
    }

    pub(crate) fn get(&self, schema: &Value) -> Result<Arc<Prepared>, crate::item::Error> {
        let key = SchemaKey::new(schema)?;
        self.lock()
            .try_get_or_insert(key, || {
                let validator = prepare(schema)?;
                Ok(Arc::new(Prepared { key, validator }))
            })
            .cloned()
    }

    pub async fn validate(
        &self,
        key: SchemaKey,
        value: &Value,
    ) -> Result<Output, crate::item::Error> {
        let prepared = self.lock().get(&key).cloned().ok_or_else(|| {
            crate::item::Error::Message(format!("item schema is not registered: {}", key.as_hex()))
        })?;
        prepared.validate(value).await
    }

    fn lock(&self) -> MutexGuard<'_, LruCache<SchemaKey, Arc<Prepared>>> {
        self.validators
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(n: usize) -> Value {
        json!({"fields": {format!("field_{n}"): {"type": "string"}}})
    }

    #[tokio::test]
    async fn cache_evicts_the_least_recently_used_schema_and_rebuilds_on_demand() {
        let store = Store::new();
        let hot = store.get(&schema(0)).unwrap();
        let cold = store.get(&schema(1)).unwrap();
        for n in 2..256 {
            store.register(&schema(n)).unwrap();
        }
        store.validate(hot.key, &json!({})).await.unwrap();
        store.register(&schema(256)).unwrap();
        assert_eq!(store.lock().len(), 256);
        assert!(!store.lock().contains(&cold.key));
        assert!(Arc::ptr_eq(&hot, &store.get(&schema(0)).unwrap()));
        let rebuilt = store.get(&schema(1)).unwrap();
        assert_eq!(cold.key, rebuilt.key);
        assert!(!Arc::ptr_eq(&cold, &rebuilt));
        assert_eq!(store.lock().len(), 256);
    }

    #[test]
    fn concurrent_registration_shares_one_validator() {
        let store = Store::new();
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        store.get(&schema(1)).unwrap()
                    })
                })
                .collect();
            let validators: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
            assert!(validators.iter().all(|v| Arc::ptr_eq(v, &validators[0])));
        });
        assert_eq!(store.lock().len(), 1);
    }

    #[tokio::test]
    async fn restored_snapshots_reuse_only_the_current_engine_cache() {
        let config = crate::config::Config::from_yaml(
            r#"
spider: {name: books, start: [{node: index, url: https://example.com/}]}
graph: {nodes: {index: {}}, edges: [{from: index, kind: item, vals: {}}]}
item: {schema: {fields: {title: {type: string, rules: [required]}}}}
"#,
        )
        .unwrap();
        let encoded = serde_json::to_vec(&crate::trace::Snapshot::rules("books", config)).unwrap();
        let first = Arc::new(Store::new());
        let second = Arc::new(Store::new());
        let restore = async |store: Arc<Store>| {
            let snapshot: crate::trace::Snapshot = serde_json::from_slice(&encoded).unwrap();
            store
                .clone()
                .scope(async { snapshot.validate().unwrap() })
                .await;
            let schema = &snapshot.dsl.as_ref().unwrap().item.as_ref().unwrap().schema;
            let key = SchemaKey::new(schema).unwrap();
            let prepared = store.lock().peek(&key).unwrap().clone();
            assert!(Arc::ptr_eq(&prepared, &store.get(schema).unwrap()));
            prepared
        };
        let validator = restore(first.clone()).await;
        assert!(second.lock().is_empty());
        assert!(Arc::ptr_eq(&validator, &restore(first).await));
        assert!(!Arc::ptr_eq(&validator, &restore(second).await));
    }

    #[test]
    fn registration_rejects_unknown_rules_before_caching() {
        let store = Store::new();
        let schema = json!({"fields": {
            "title": {"type": "string", "rules": ["unknown_rule"]}
        }});

        assert!(store.register(&schema).is_err());
        assert!(store.lock().is_empty());
    }

    #[tokio::test]
    async fn required_fields_are_checked_on_items_not_during_registration() {
        let store = Store::new();
        let schema = json!({"fields": {
            "title": {"type": "string", "rules": ["required"]}
        }});
        let key = store.register(&schema).unwrap();
        assert_eq!(store.register(&schema).unwrap(), key);

        let Output::Invalid(fields) = store.validate(key, &json!({})).await.unwrap() else {
            panic!("missing title must fail validation");
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].field(), "title");
        assert!(matches!(
            store
                .validate(key, &json!({"title": "Harbor"}))
                .await
                .unwrap(),
            Output::Valid
        ));
    }
}
