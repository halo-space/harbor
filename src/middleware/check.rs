use super::{Error, Spec};

pub(crate) const SPIDER_HOOKS: &[&str] = &["before_spider", "after_spider"];
pub(crate) const ITEM_HOOKS: &[&str] = &["before_item", "error_item"];
pub(crate) const REQUEST_HOOKS: &[&str] = &[
    "before_scheduler",
    "before_download",
    "after_download",
    "before_parse",
    "error_download",
    "error_selector",
    "error_parse",
];

/// Validates one middleware specification without executing a crawler task.
pub fn check(spec: &Spec) -> Result<(), Error> {
    if spec.name.trim().is_empty() {
        return Err(Error::InvalidConfig {
            name: spec.name.clone(),
            message: "name must not be empty".to_string(),
        });
    }
    if let Some(hook) = spec.hook.as_deref()
        && ![SPIDER_HOOKS, ITEM_HOOKS, REQUEST_HOOKS]
            .iter()
            .any(|hooks| hooks.contains(&hook))
    {
        return Err(invalid(spec, &format!("unsupported hook: {hook}")));
    }
    if !spec.skip && !spec.args.is_null() && !spec.args.is_object() {
        return Err(invalid(spec, "args must be an object"));
    }

    match spec.name.as_str() {
        "dedup" => super::dedup::check(spec),
        "rate_limit" => super::rate_limit::check(spec),
        "retry" => super::retry::check(spec),
        "validate" => super::validate::check(spec),
        "download" => {
            if spec.key.is_some() {
                return Err(invalid(spec, "download is a single instance; omit key"));
            }
            if spec
                .hook
                .as_deref()
                .is_some_and(|hook| hook != "before_item")
            {
                Err(invalid(spec, "hook must be before_item"))
            } else {
                Ok(())
            }
        }
        _ => Ok(()),
    }
}

pub(crate) fn check_spider(spec: &Spec) -> Result<(), Error> {
    check(spec)?;
    if let Some(hook) = spec.hook.as_deref()
        && !SPIDER_HOOKS.contains(&hook)
    {
        return Err(invalid(spec, &format!("Spider cannot use hook: {hook}")));
    }
    Ok(())
}

pub(crate) fn check_item(spec: &Spec) -> Result<(), Error> {
    if let Some(hook) = spec.hook.as_deref()
        && !ITEM_HOOKS.contains(&hook)
    {
        return Err(invalid(spec, &format!("Item cannot use hook: {hook}")));
    }
    match spec.name.as_str() {
        "rate_limit" => Err(invalid(spec, "rate_limit requires a Request")),
        "dedup" if spec.hook.is_none() && !spec.skip => Err(invalid(
            spec,
            "Item dedup requires hook before_item and $item fields",
        )),
        _ => check(spec),
    }
}

pub(crate) fn check_request(spec: &Spec) -> Result<(), Error> {
    check(spec)?;
    if let Some(hook) = spec.hook.as_deref()
        && !REQUEST_HOOKS.contains(&hook)
    {
        return Err(invalid(spec, &format!("Request cannot use hook: {hook}")));
    }
    if spec.name == "download" {
        return Err(invalid(spec, "download requires an Item"));
    }
    Ok(())
}

fn invalid(spec: &Spec, message: &str) -> Error {
    Error::InvalidConfig {
        name: spec.name.clone(),
        message: message.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spider_specs_accept_implicit_or_explicit_lifecycle_hooks() {
        let spec = Spec::new("custom");
        assert!(check_spider(&spec).is_ok());
        for hook in ["before_spider", "after_spider"] {
            assert!(check_spider(&spec.clone().hook(hook)).is_ok());
        }
        assert!(check_spider(&spec.clone().hook("after_spider").skip()).is_ok());
    }

    #[test]
    fn request_hooks_exclude_spider_and_item_hooks() {
        for hook in ["before_spider", "after_spider", "before_item", "error_item"] {
            assert!(check_request(&Spec::new("custom").hook(hook)).is_err());
        }
        assert!(check_request(&Spec::new("download")).is_err());
        assert!(check_request(&Spec::new("custom").hook("before_parse")).is_ok());
    }

    #[test]
    fn item_hooks_reject_request_only_specs_even_without_an_explicit_hook() {
        let spec = Spec::new("dedup").args(serde_json::json!({"key": ["$request.url"]}));
        assert!(check_request(&spec).is_ok());
        assert!(check_item(&spec).is_err());
        assert!(check_item(&spec.hook("before_item")).is_err());
        assert!(check_item(&Spec::new("rate_limit").args(serde_json::json!({"qps": 1}))).is_err());
        assert!(check_item(&Spec::new("custom").hook("before_download")).is_err());
        assert!(check_item(&Spec::new("custom")).is_ok());
        assert!(check_item(&Spec::new("dedup").skip()).is_ok());
        assert!(
            check_item(
                &Spec::new("dedup")
                    .hook("before_item")
                    .args(serde_json::json!({"key": ["$item.code"]}))
            )
            .is_ok()
        );
    }

    #[test]
    fn validates_builtin_specs_for_api_callers() {
        check(&Spec::new("dedup").args(serde_json::json!({
            "key": ["$request.url"],
            "ttl": -1
        })))
        .unwrap();
        check(&Spec::new("rate_limit").args(serde_json::json!({"qps": 2.5}))).unwrap();
        check(&Spec::new("retry").args(serde_json::json!({
            "count": 2,
            "backoff": [100, 200]
        })))
        .unwrap();
    }

    #[test]
    fn rejects_invalid_builtin_specs() {
        assert!(check(&Spec::new("retry").args(serde_json::json!({"count": "2"}))).is_err());
        assert!(check(&Spec::new("rate_limit").args(serde_json::json!({"qps": 0}))).is_err());
        assert!(check(&Spec::new("dedup").args(serde_json::json!({"key": []}))).is_err());
    }

    #[test]
    fn skip_spec_does_not_require_middleware_args() {
        let mut spec = Spec::new("rate_limit").skip();
        spec.args = serde_json::json!("ignored");

        check(&spec).unwrap();
    }

    #[test]
    fn skip_spec_still_requires_a_supported_builtin_hook() {
        for mut spec in [
            Spec::new("validate").hook("error_parse"),
            Spec::new("dedup").hook("before_download"),
            Spec::new("rate_limit").hook("before_scheduler"),
        ] {
            spec.skip = true;
            let error = check(&spec).unwrap_err();
            assert!(error.to_string().contains("hook must be"));
        }
    }
}
