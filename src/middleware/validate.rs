use std::sync::Arc;

use async_trait::async_trait;

use crate::middleware::{Error, Middleware, Next, Spec};
use crate::net::{Protocol, Request, Response};

pub struct Validate {
    schemas: Arc<crate::item::schema::Store>,
}

impl Default for Validate {
    fn default() -> Self {
        Self::new(Arc::new(crate::item::schema::Store::new()))
    }
}

impl Validate {
    pub(crate) fn new(schemas: Arc<crate::item::schema::Store>) -> Self {
        Self { schemas }
    }
}

#[async_trait]
impl Middleware for Validate {
    fn preview(&self, hook: &str, _spec: &Spec) -> bool {
        // The preview reports individual schema violations instead of dropping the Item.
        hook != "before_item"
    }

    fn order(&self, hook: &str) -> i32 {
        if hook == "before_item" { 200 } else { 100 }
    }

    async fn before_scheduler(
        &self,
        request: Request,
        _spec: &Spec,
    ) -> Result<Next<Request>, Error> {
        if request_url_is_valid(&request) {
            Ok(Next::Continue(request))
        } else {
            Ok(Next::Skip)
        }
    }

    async fn before_download(
        &self,
        request: Request,
        _spec: &Spec,
    ) -> Result<Next<Request>, Error> {
        if !request_url_is_valid(&request) {
            return Err(Error::Message(format!(
                "request {} at node {} is not executable",
                request.id,
                request.node_key()
            )));
        }
        if request.protocol != Protocol::Http {
            return Err(Error::Message(format!(
                "request protocol is not enabled: {:?}",
                request.protocol
            )));
        }

        Ok(Next::Continue(request))
    }

    async fn after_download(
        &self,
        response: Response,
        _spec: &Spec,
    ) -> Result<Next<Response>, Error> {
        if !http_url_is_valid(&response.url)
            || http::StatusCode::from_u16(response.status.0).is_err()
        {
            return Err(Error::Message(
                "downloader returned an invalid response".to_string(),
            ));
        }

        if !(200..400).contains(&response.status.0) {
            let retry_after = response
                .headers
                .get(http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(super::retry::retry_after);
            return Err(crate::downloader::Error::HttpStatus {
                status: response.status.0,
                retry_after,
            }
            .into());
        }
        Ok(Next::Continue(response))
    }

    async fn before_item(
        &self,
        item: Box<dyn crate::item::Item>,
        _spec: &Spec,
    ) -> Result<Next<Box<dyn crate::item::Item>>, Error> {
        let Some(key) = item.state().schema() else {
            return Ok(Next::Continue(item));
        };
        let value = serde_json::to_value(item.as_ref())
            .map_err(|error| Error::Message(format!("item cannot be serialized: {error}")))?;
        let result = match &item.state().prepared {
            Some(schema) => schema.validate(&value).await,
            None => self.schemas.validate(key, &value).await,
        };
        match result.map_err(|error| Error::Message(error.to_string()))? {
            crate::item::schema::Output::Valid => Ok(Next::Continue(item)),
            crate::item::schema::Output::Invalid(_) => Ok(Next::Skip),
        }
    }
}

pub(super) fn check(spec: &Spec) -> Result<(), Error> {
    if spec.hook.as_deref().is_some_and(|hook| {
        !matches!(
            hook,
            "before_scheduler"
                | "before_download"
                | "after_download"
                | "before_parse"
                | "before_item"
        )
    }) {
        return Err(invalid_config(
            "hook must be before_scheduler, before_download, after_download, before_parse, or before_item",
        ));
    }
    if !spec.args.is_null() && !spec.args.as_object().is_some_and(|args| args.is_empty()) {
        return Err(invalid_config(
            "validate accepts no arguments; define Item rules in item.schema.fields",
        ));
    }
    Ok(())
}

fn invalid_config(message: &str) -> Error {
    Error::InvalidConfig {
        name: "validate".to_string(),
        message: message.to_string(),
    }
}

fn request_url_is_valid(request: &Request) -> bool {
    http_url_is_valid(&request.url)
}

fn http_url_is_valid(value: &str) -> bool {
    url::Url::parse(value)
        .ok()
        .is_some_and(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
}

#[cfg(test)]
mod tests {

    use bytes::Bytes;
    use serde_json::Value;

    use super::*;

    #[derive(serde::Serialize)]
    struct TestItem {
        #[serde(skip)]
        state: crate::item::State,
        value: Option<String>,
    }

    impl crate::item::Item for TestItem {
        fn from_values(mut values: crate::item::Values) -> Result<Self, crate::item::Error> {
            Ok(Self {
                state: crate::item::State::default(),
                value: values
                    .shift_remove("value")
                    .and_then(|value| value.as_str().map(str::to_string)),
            })
        }

        fn state(&self) -> &crate::item::State {
            &self.state
        }

        fn state_mut(&mut self) -> &mut crate::item::State {
            &mut self.state
        }
    }

    fn response(url: &str, status: u16) -> Response {
        let mut response = Response::new(
            Request::new("https://example.com/article").unwrap(),
            crate::net::StatusCode(status),
            Bytes::new(),
        );
        response.url = url.to_string();
        response
    }

    #[test]
    fn accepts_implemented_hooks_and_an_unspecified_hook() {
        check(&Spec::new("validate")).unwrap();
        for hook in [
            "before_scheduler",
            "before_download",
            "after_download",
            "before_parse",
            "before_item",
        ] {
            check(&Spec::new("validate").hook(hook)).unwrap();
        }
    }

    #[test]
    fn rejects_error_and_lifecycle_hooks() {
        for hook in [
            "before_spider",
            "after_spider",
            "error_download",
            "error_selector",
            "error_parse",
            "error_item",
        ] {
            let error = check(&Spec::new("validate").hook(hook)).unwrap_err();
            assert!(error.to_string().contains("hook must be"));
        }
    }

    #[test]
    fn validate_takes_no_field_rules_on_any_hook() {
        let spec = Spec::new("validate");
        check(&spec.clone().args(serde_json::json!({}))).unwrap();
        check(&spec.clone().skip()).unwrap();
        for hook in [
            "before_scheduler",
            "before_download",
            "after_download",
            "before_parse",
            "before_item",
        ] {
            let invalid = spec
                .clone()
                .hook(hook)
                .args(serde_json::json!({"required": ["value"]}));
            assert!(
                check(&invalid)
                    .unwrap_err()
                    .to_string()
                    .contains("item.schema.fields")
            );
            assert!(check(&invalid.skip()).is_err());
        }
    }

    #[tokio::test]
    async fn item_without_schema_passes_through() {
        let item = Box::new(TestItem {
            state: crate::item::State::default(),
            value: None,
        });
        let spec = Spec::new("validate");

        let next = Validate::default().before_item(item, &spec).await.unwrap();

        assert!(matches!(next, Next::Continue(_)));
    }

    #[tokio::test]
    async fn after_download_rejects_invalid_response_urls() {
        let validate = Validate::default();
        let spec = Spec::new("validate");

        for url in [
            "/relative",
            "file:///tmp/article",
            "custom:/article",
            "https://",
        ] {
            let error = validate
                .after_download(response(url, 200), &spec)
                .await
                .unwrap_err();

            assert!(error.to_string().contains("invalid response"), "{url}");
        }
    }

    #[tokio::test]
    async fn after_download_rejects_invalid_http_status_codes() {
        let validate = Validate::default();
        let spec = Spec::new("validate");

        for status in [0, 99, 1_000, u16::MAX] {
            let error = validate
                .after_download(response("https://example.com/article", status), &spec)
                .await
                .unwrap_err();

            assert!(error.to_string().contains("invalid response"), "{status}");
        }
    }

    #[tokio::test]
    async fn http_status_is_checked_after_download_not_before_parse() {
        let validate = Validate::default();
        let spec = Spec::new("validate");
        let mut response = response("https://example.com/missing", 429);
        response.headers.try_set("Retry-After", "12").unwrap();
        assert!(matches!(
            validate.after_download(response.clone(), &spec).await,
            Err(Error::Download(crate::downloader::Error::HttpStatus {status: 429, retry_after: Some(delay)}))
                if delay == std::time::Duration::from_secs(12)
        ));
        assert!(matches!(
            validate.before_parse(response, &spec).await.unwrap(),
            Next::Continue(_)
        ));
    }

    #[tokio::test]
    async fn skips_rules_item_when_field_config_does_not_match() {
        let schema = serde_json::json!({"fields": {
            "title": {"type": "string", "rules": ["required", {"min": 2}]},
            "url": {"type": "string", "rules": ["required", "url"]}
        }});
        let store = Arc::new(crate::item::schema::Store::new());
        let key = store.register(&schema).unwrap();
        let mut item = crate::item::Map::new(indexmap::IndexMap::from([
            ("title".to_string(), Value::from("x")),
            ("url".to_string(), Value::from("not-a-url")),
        ]));
        crate::item::Item::state_mut(&mut item).set_schema(Some(key));
        let item = Box::new(item);
        let spec = Spec::new("validate");

        let next = Validate::new(store).before_item(item, &spec).await.unwrap();

        assert!(matches!(next, Next::Skip));
    }

    #[tokio::test]
    async fn accepts_rules_item_when_all_field_rules_match() {
        let schema = serde_json::json!({"fields": {
            "title": {"type": "string", "rules": ["required", {"min": 2}]},
            "url": {"type": "string", "rules": ["required", "url"]}
        }});
        let store = Arc::new(crate::item::schema::Store::new());
        let key = store.register(&schema).unwrap();
        let mut item = crate::item::Map::new(indexmap::IndexMap::from([
            ("title".to_string(), Value::from("Rust")),
            ("url".to_string(), Value::from("https://example.com/rust")),
        ]));
        crate::item::Item::state_mut(&mut item).set_schema(Some(key));
        let item = Box::new(item);
        let spec = Spec::new("validate");

        let next = Validate::new(store).before_item(item, &spec).await.unwrap();

        assert!(matches!(next, Next::Continue(_)));
    }
}
