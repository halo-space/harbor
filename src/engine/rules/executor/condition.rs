use std::cmp::Ordering;

use serde_json::Value;

use crate::graph::edge::{Condition, ConditionOp, Predicate};

use super::{Preview, eval::Eval, value};

pub(super) async fn matches(
    condition: Option<&Condition>,
    eval: &mut Eval<'_>,
    row: Option<value::Row<'_>>,
    preview: Option<&mut Preview>,
) -> Result<bool, crate::Error> {
    let Some(condition) = condition else {
        return Ok(true);
    };

    match condition {
        Condition::Predicate(predicate) => predicate_matches(predicate, eval, row, preview).await,
        Condition::All(group) => {
            Box::pin(group_matches(&group.all, true, eval, row, preview)).await
        }
        Condition::Any(group) => {
            Box::pin(group_matches(&group.any, false, eval, row, preview)).await
        }
    }
}

async fn group_matches(
    group: &[Condition],
    all: bool,
    eval: &mut Eval<'_>,
    row: Option<value::Row<'_>>,
    mut preview: Option<&mut Preview>,
) -> Result<bool, crate::Error> {
    // A failed dependency is not false: a later false (all) or true (any)
    // can still decide the group without it.
    let mut unresolved = None;
    for condition in group {
        match matches(Some(condition), eval, row, preview.as_deref_mut()).await {
            Ok(value) if value != all => return Ok(value),
            Ok(_) => {}
            Err(error @ crate::Error::Graph(crate::error::graph::Error::Dependency(_))) => {
                unresolved.get_or_insert(error);
            }
            Err(error) => return Err(error),
        }
    }
    unresolved.map_or(Ok(all), Err)
}

async fn predicate_matches(
    predicate: &Predicate,
    eval: &mut Eval<'_>,
    row: Option<value::Row<'_>>,
    mut preview: Option<&mut Preview>,
) -> Result<bool, crate::Error> {
    eval.require(&predicate.from, row, preview.as_deref_mut())
        .await?;
    let left = value::resolve_optional_path(&predicate.from, &eval.context(row))?;
    match predicate.op {
        ConditionOp::Present => return Ok(left.is_some_and(|value| !value::is_empty(&value))),
        ConditionOp::Absent => return Ok(left.is_none_or(|value| value::is_empty(&value))),
        _ => {}
    }

    let Some(left) = left else {
        return Ok(false);
    };
    let Some(reference) = &predicate.value else {
        return Ok(false);
    };
    if let Some(path) = &reference.from {
        eval.require(path, row, preview).await?;
    }
    let Some(right) = value::resolve_optional(reference, &eval.context(row))? else {
        return Ok(false);
    };

    match predicate.op {
        ConditionOp::Eq => Ok(left == right),
        ConditionOp::Ne => Ok(left != right),
        ConditionOp::Gt | ConditionOp::Gte | ConditionOp::Lt | ConditionOp::Lte => {
            let Some(order) = numeric_order(&left, &right) else {
                return Ok(false);
            };
            Ok(match predicate.op {
                ConditionOp::Gt => order.is_gt(),
                ConditionOp::Gte => order.is_ge(),
                ConditionOp::Lt => order.is_lt(),
                ConditionOp::Lte => order.is_le(),
                _ => unreachable!(),
            })
        }
        ConditionOp::Present | ConditionOp::Absent => unreachable!(),
    }
}

fn numeric_order(left: &Value, right: &Value) -> Option<Ordering> {
    let (Value::Number(left), Value::Number(right)) = (left, right) else {
        return None;
    };
    // i128 covers both signed and unsigned JSON integers without rounding large IDs.
    match (left.as_i128(), right.as_i128()) {
        (Some(a), Some(b)) => Some(a.cmp(&b)),
        (Some(a), None) => integer_float_order(a, right.as_f64()?),
        (None, Some(b)) => integer_float_order(b, left.as_f64()?).map(Ordering::reverse),
        (None, None) => left.as_f64()?.partial_cmp(&right.as_f64()?),
    }
}

fn integer_float_order(integer: i128, float: f64) -> Option<Ordering> {
    // A float cast truncates towards zero. Its fraction breaks ties in either direction.
    match integer.cmp(&(float as i128)) {
        Ordering::Equal => 0.0_f64.partial_cmp(&float.fract()),
        order => Some(order),
    }
}

#[cfg(test)]
mod tests {
    use indexmap::IndexMap;
    use serde_json::json;

    use super::value::Context;
    use super::*;

    async fn matches(
        condition: Option<&Condition>,
        context: &Context<'_>,
    ) -> Result<bool, crate::Error> {
        let node = crate::graph::node::Config::default();
        let soup = std::sync::OnceLock::new();
        let plan = super::super::plan::Plan::default();
        let mut eval = Eval::new(
            &node,
            context.request,
            context.response,
            &plan,
            &soup,
            false,
        );
        eval.fields.values = context.fields.clone();
        eval.binds = context.binds.clone();
        super::matches(condition, &mut eval, None, None).await
    }

    fn context<'a>(
        request: &'a crate::net::Request,
        response: &'a crate::net::Response,
        fields: &'a IndexMap<String, serde_json::Value>,
        binds: &'a IndexMap<String, serde_json::Value>,
    ) -> Context<'a> {
        Context {
            request,
            response,
            fields,
            binds,
            preview: None,
            item: None,
        }
    }

    #[tokio::test]
    async fn present_accepts_false_and_zero_but_rejects_empty_values() {
        let request = crate::net::Request::new("https://example.com").unwrap();
        let response =
            crate::net::Response::new(request.clone(), crate::net::StatusCode(200), String::new());
        let binds = IndexMap::new();

        for value in [json!(false), json!(0), json!("value"), json!([1])] {
            let fields = IndexMap::from([(String::from("value"), value)]);
            let condition: Condition = serde_json::from_value(json!({
                "from": "$fields.value",
                "op": "present"
            }))
            .unwrap();
            assert!(
                matches(
                    Some(&condition),
                    &context(&request, &response, &fields, &binds)
                )
                .await
                .unwrap()
            );
        }

        for value in [json!(null), json!(""), json!([]), json!({})] {
            let fields = IndexMap::from([(String::from("value"), value)]);
            let condition: Condition = serde_json::from_value(json!({
                "from": "$fields.value",
                "op": "present"
            }))
            .unwrap();
            assert!(
                !matches(
                    Some(&condition),
                    &context(&request, &response, &fields, &binds)
                )
                .await
                .unwrap()
            );
        }
    }

    #[tokio::test]
    async fn comparisons_preserve_integer_precision_and_numeric_order() {
        let request = crate::net::Request::new("https://example.com").unwrap();
        let response =
            crate::net::Response::new(request.clone(), crate::net::StatusCode(200), String::new());
        let binds = IndexMap::new();
        for (low, high) in [
            (
                json!(9_007_199_254_740_992_u64),
                json!(9_007_199_254_740_993_u64),
            ),
            (json!(i64::MIN), json!(i64::MIN + 1)),
            (json!(u64::MAX - 1), json!(u64::MAX)),
            (json!(i64::MAX), json!(i64::MAX as u64 + 1)),
            (json!(-1), json!(u64::MAX)),
            (json!(-1.5), json!(-1)),
            (
                json!(9_007_199_254_740_992.0_f64),
                json!(9_007_199_254_740_993_u64),
            ),
            (json!(u64::MAX), json!(18_446_744_073_709_551_616.0_f64)),
            (json!(1), json!(1.25)),
            (json!(1.25), json!(1.5)),
        ] {
            for (op, expected) in [("gt", true), ("gte", true), ("lt", false), ("lte", false)] {
                let fields = IndexMap::from([("latest".to_string(), high.clone())]);
                let condition: Condition = serde_json::from_value(json!({
                    "from": "$fields.latest", "op": op, "value": low
                }))
                .unwrap();
                assert_eq!(
                    matches(
                        Some(&condition),
                        &context(&request, &response, &fields, &binds)
                    )
                    .await
                    .unwrap(),
                    expected,
                    "{high} {op} {low}"
                );
            }
        }
    }

    #[tokio::test]
    async fn comparisons_are_strict_and_groups_short_circuit() {
        let request = crate::net::Request::new("https://example.com").unwrap();
        let response =
            crate::net::Response::new(request.clone(), crate::net::StatusCode(200), String::new());
        let fields = IndexMap::from([
            (String::from("missing"), Value::Null),
            (String::from("has_more"), json!(true)),
            (String::from("page"), json!(2)),
        ]);
        let binds = IndexMap::new();
        let context = context(&request, &response, &fields, &binds);

        let all: Condition = serde_json::from_value(json!({
            "all": [
                {"from": "$fields.has_more", "op": "eq", "value": true},
                {"from": "$fields.page", "op": "lt", "value": 3}
            ]
        }))
        .unwrap();
        assert!(matches(Some(&all), &context).await.unwrap());

        let wrong_type: Condition = serde_json::from_value(json!({
            "from": "$fields.page", "op": "eq", "value": "2"
        }))
        .unwrap();
        assert!(!matches(Some(&wrong_type), &context).await.unwrap());

        let any: Condition = serde_json::from_value(json!({
            "any": [
                {"from": "$fields.missing", "op": "present"},
                {"from": "$fields.has_more", "op": "eq", "value": true}
            ]
        }))
        .unwrap();
        assert!(matches(Some(&any), &context).await.unwrap());
    }
}
