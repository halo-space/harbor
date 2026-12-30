use serde::de::DeserializeOwned;
use serde_json::Value;
use serde_json_path::JsonPath;

use crate::{net, selector};

pub(crate) fn parse<T>(response: &net::Response) -> Result<T, net::Error>
where
    T: DeserializeOwned,
{
    serde_json::from_str(&response.text()?).map_err(net::Error::from)
}

pub fn select<'a>(value: &'a Value, expr: &str) -> Result<Vec<&'a Value>, selector::Error> {
    Ok(compile(expr)?.query(value).all())
}

pub(crate) fn compile(expr: &str) -> Result<JsonPath, selector::Error> {
    JsonPath::parse(expr).map_err(|error| selector::Error::Json(error.to_string()))
}

/// An Item mapping reads at most one value from its current row, regardless of the input data.
pub(crate) fn item_path(reference: &str) -> Result<JsonPath, selector::Error> {
    let suffix = reference
        .strip_prefix("$item")
        .filter(|path| path.is_empty() || path.starts_with(['.', '[']))
        .ok_or_else(|| selector::Error::Json(format!("invalid Item path: {reference}")))?;
    let path = compile(&format!("${suffix}"))?;
    let (list, descendant) = selections(suffix);
    if list.is_some() || descendant {
        return Err(selector::Error::Json(format!(
            "Item path must select a single value: {reference}"
        )));
    }
    Ok(path)
}

/// Split a Rules path at its last list selection. An empty suffix selects the rows themselves.
pub(crate) fn rows(expr: &str) -> Option<(&str, &str)> {
    let (end, _) = selections(expr);
    let (rows, field) = expr.split_at(end?);
    let field = field.trim_start();
    (field.is_empty() || field.starts_with(['.', '['])).then_some((rows, field))
}

// JSONPath handles syntax and evaluation. Ignore punctuation in quoted keys and nested filters.
fn selections(expr: &str) -> (Option<usize>, bool) {
    let mut end = None;
    let mut descendant = false;
    let mut depth = 0usize;
    let mut multiple = false;
    let mut bytes = expr.bytes().enumerate();
    while let Some((i, byte)) = bytes.next() {
        match byte {
            b'\'' | b'"' => {
                while let Some((_, ch)) = bytes.next() {
                    if ch == byte {
                        break;
                    }
                    if ch == b'\\' {
                        bytes.next();
                    }
                }
            }
            b'[' => {
                if depth == 0 {
                    multiple = false;
                }
                depth += 1;
            }
            b'*' | b':' | b',' | b'?' if depth == 1 => multiple = true,
            b']' => {
                let Some(parent) = depth.checked_sub(1) else {
                    return (None, false);
                };
                depth = parent;
                if depth == 0 && multiple {
                    end = Some(i + 1);
                }
            }
            b'*' if depth == 0 => end = Some(i + 1),
            // A descendant search is not a single field per row.
            b'.' if depth == 0 && expr[i..].starts_with("..") => {
                end = None;
                descendant = true;
            }
            _ => {}
        }
    }
    (end, descendant)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eastmoney() -> Value {
        serde_json::json!({
            "rc": 0,
            "full": true,
            "dsc": null,
            "data": {
                "total": 3,
                "diff": [
                    {"f2": 6.61, "f12": "601398", "f14": "工商银行"},
                    {"f2": 46.15, "f12": "600036", "f14": "招商银行"},
                    {"f2": 6.36, "f12": "600030", "f14": "中信证券"}
                ]
            }
        })
    }

    #[test]
    fn item_paths_distinguish_selectors_from_quoted_keys() {
        let row = serde_json::json!({"a..b[*]": {"x,y": [false]}, "a": {"b": 0}});
        let flag = item_path(r#"$item['a..b[*]']["x,y"][0]"#).unwrap();
        assert_eq!(flag.query(&row).first(), Some(&Value::Bool(false)));
        assert_eq!(
            item_path("$item.a.b").unwrap().query(&row).first(),
            Some(&Value::from(0))
        );
    }

    #[test]
    fn split_only_the_final_row_projection() {
        assert_eq!(
            rows("$.rows[*].info.title"),
            Some(("$.rows[*]", ".info.title"))
        );
        assert_eq!(
            rows(r#"$.rows[?@.fields[0] == "[*]"]["a.b:*"][0]"#),
            Some((r#"$.rows[?@.fields[0] == "[*]"]"#, r#"["a.b:*"][0]"#))
        );
        assert_eq!(rows("$.rows[0,2].title"), Some(("$.rows[0,2]", ".title")));
        assert_eq!(rows("$.rows.*.title"), Some(("$.rows.*", ".title")));
        assert_eq!(rows("$.links[*]"), Some(("$.links[*]", "")));
        for expr in ["$.rows[0].name", "$['a:b'].name", "$.rows[*]..name"] {
            assert_eq!(rows(expr), None, "{expr}");
        }
    }

    #[test]
    fn selects_nested_values_in_document_order() {
        let value = eastmoney();
        let values = select(&value, "$.data.diff[*].f12").unwrap();

        assert_eq!(
            values.into_iter().cloned().collect::<Vec<_>>(),
            vec![
                Value::from("601398"),
                Value::from("600036"),
                Value::from("600030")
            ]
        );
    }

    #[test]
    fn preserves_objects_numbers_and_filter_results() {
        let value = eastmoney();
        let rows = select(&value, "$.data.diff[?@.f2 > 10]").unwrap();
        let total = select(&value, "$.data.total").unwrap();
        let full = select(&value, "$.full").unwrap();
        let dsc = select(&value, "$.dsc").unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["f12"], Value::from("600036"));
        assert_eq!(total, vec![&value["data"]["total"]]);
        assert_eq!(full, vec![&value["full"]]);
        assert_eq!(dsc, vec![&value["dsc"]]);
    }

    #[test]
    fn returns_empty_for_a_valid_miss() {
        let value = eastmoney();

        assert!(select(&value, "$.data.missing").unwrap().is_empty());
    }

    #[test]
    fn rejects_invalid_paths() {
        let error = select(&eastmoney(), "$.data[").unwrap_err();

        assert!(matches!(error, selector::Error::Json(_)));
    }
}
