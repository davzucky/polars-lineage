//! Match explicit empty slices in the DSL to empty scans in the visitor IR.

use std::collections::BTreeMap;

use pyo3::prelude::*;

use super::{
    attr, item, kind,
    plan_json::{PlanWriter, ShapeNode},
    preflight::DSL_BYTE_BUDGET,
    NodeId, Walker,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanOrigin {
    Slice,
    DataFrame,
}

impl Walker<'_, '_> {
    pub(super) fn zero_slice_scans(&self) -> PyResult<BTreeMap<NodeId, ScanOrigin>> {
        if !self.frame.hasattr("_ldf")? {
            return Ok(BTreeMap::new());
        }
        let py = self.nt.py();
        let writer = Py::new(py, PlanWriter::for_plan_shape(DSL_BYTE_BUDGET))?;
        if !self.serialize_preflighted_plan_json(writer.bind(py), DSL_BYTE_BUDGET)? {
            return Ok(BTreeMap::new());
        }
        let mut writer = writer.borrow_mut(py);
        let Some(dsl) = writer.plan_shape() else {
            return Ok(BTreeMap::new());
        };
        let mut scans = BTreeMap::new();
        let mut stack = vec![(self.root, Some(dsl.root()))];
        while let Some((id, dsl)) = stack.pop() {
            let shape = dsl.and_then(ShapeNode::variant);
            if let Some(("IR", body)) = shape {
                stack.push((id, body.get("dsl")));
                continue;
            }
            self.nt.call_method1("set_node", (id,))?;
            let node = self.current_node()?;
            let ir_inputs = self.occurrence_inputs(&node)?;
            let Ok(node) = node else {
                stack.extend(ir_inputs.into_iter().map(|id| (id, None)));
                continue;
            };
            let ir = kind(&node)?;
            let zero = shape.is_some_and(|(name, body)| {
                (name == "Slice" && zero_slice(body))
                    || (name == "SQL"
                        && body
                            .get("query")
                            .and_then(ShapeNode::as_str)
                            .is_some_and(sql_limit_zero))
            });
            if ir == "DataFrameScan" {
                let origin = if zero {
                    Some(ScanOrigin::Slice)
                } else if matches!(shape, Some(("DataFrameScan", _))) {
                    Some(ScanOrigin::DataFrame)
                } else {
                    None
                };
                scans
                    .entry(id)
                    .and_modify(|prior| {
                        if *prior != origin {
                            *prior = None;
                        }
                    })
                    .or_insert(origin);
                continue;
            }
            let Some((name, body)) = shape else {
                stack.extend(ir_inputs.into_iter().map(|id| (id, None)));
                continue;
            };
            if name == "Join"
                && ir == "Filter"
                && body
                    .get("condition")
                    .and_then(|v| v.get("NonEqui"))
                    .is_some_and(|v| !v.is_null())
            {
                let input: NodeId = attr(&node, "input")?;
                self.nt.call_method1("set_node", (input,))?;
                let join = self.nt.call_method0("view_current_node")?;
                if kind(&join)? == "Join"
                    && item::<String>(&join.getattr("options")?, 0)? == "Cross"
                {
                    stack.push((input, dsl));
                    continue;
                }
            }
            let consistent = ir == name
                || matches!(
                    (name, ir.as_str()),
                    ("Select", "SimpleProjection")
                        | ("Select", "Reduce")
                        | ("MapFunction", "Select")
                        | ("MapFunction", "SimpleProjection")
                );
            let dsl_inputs = if consistent && !zero {
                match name {
                    "Join" | "MergeSorted" => vec![body.get("input_left"), body.get("input_right")],
                    "Gather" => vec![body.get("input"), body.get("idxs")],
                    "Union" | "HConcat" | "ExtContext" => body
                        .get("inputs")
                        .and_then(ShapeNode::items)
                        .into_iter()
                        .flatten()
                        .map(Some)
                        .collect(),
                    _ => body.get("input").map(Some).into_iter().collect(),
                }
            } else {
                Vec::new()
            };
            if dsl_inputs.len() == ir_inputs.len() {
                stack.extend(ir_inputs.into_iter().zip(dsl_inputs));
            } else {
                // An unresolved branch must not invalidate positionally matched siblings.
                stack.extend(ir_inputs.into_iter().map(|id| (id, None)));
            }
        }
        Ok(scans
            .into_iter()
            .filter_map(|(id, zero)| zero.map(|zero| (id, zero)))
            .collect())
    }
}

fn zero_slice(body: ShapeNode<'_>) -> bool {
    // Polars 2.1 used flat length and offset fields. Polars 2.2
    // distinguishes positive and negative offsets in a tagged slice.
    let zero = |node: ShapeNode<'_>| node.get("len").and_then(ShapeNode::as_u64) == Some(0);
    zero(body)
        || body.get("slice").is_some_and(|slice| {
            ["Positive", "Negative"]
                .iter()
                .any(|kind| slice.get(kind).is_some_and(zero))
        })
}

// Inspect only a top-level LIMIT clause on a simple SELECT. Quote contents
// cannot supply keywords, and nested queries or comments remain ambiguous.
fn sql_limit_zero(query: &str) -> bool {
    let mut quote = None;
    let mut unquoted = String::with_capacity(query.len());
    for ch in query.trim().trim_end_matches(';').chars() {
        match quote {
            Some(end) if ch == end => quote = None,
            Some(_) => {}
            None if matches!(ch, '"' | '\'' | '`') => {
                quote = Some(ch);
                unquoted.push('_');
            }
            None if ch.is_ascii_alphanumeric()
                || ch.is_ascii_whitespace()
                || "_.*,".contains(ch) =>
            {
                unquoted.push(ch);
            }
            None => return false,
        }
    }
    if quote.is_some() {
        return false;
    }
    let mut words = unquoted.split_ascii_whitespace();
    if !words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("select"))
    {
        return false;
    }
    let mut last = words.next_back();
    if last.is_some_and(|word| word.bytes().all(|byte| byte.is_ascii_digit())) {
        let clause = words.next_back();
        if clause.is_some_and(|word| word.eq_ignore_ascii_case("offset")) {
            last = words.next_back();
        } else {
            return last == Some("0")
                && clause.is_some_and(|word| word.eq_ignore_ascii_case("limit"));
        }
    }
    last == Some("0")
        && words
            .next_back()
            .is_some_and(|word| word.eq_ignore_ascii_case("limit"))
}

#[cfg(test)]
mod tests {
    use super::super::plan_json::PlanShape;
    use super::*;

    #[test]
    fn empty_slice_requires_a_native_slice_length() {
        for (json, expected) in [
            (r#"{"offset":7,"len":0}"#, true),
            (r#"{"slice":{"Positive":{"offset":9,"len":0}}}"#, true),
            (
                r#"{"slice":{"Negative":{"offset_from_end":0,"len":0}}}"#,
                true,
            ),
            (r#"{"slice":{"Positive":{"offset":0,"len":1}}}"#, false),
            (r#"{"slice":{"Positive":{"offset":0,"len":"0"}}}"#, false),
        ] {
            assert_eq!(
                zero_slice(PlanShape::parse(json.as_bytes()).unwrap().root()),
                expected
            );
        }
    }

    #[test]
    fn sql_limit_zero_must_be_a_clause() {
        assert!(sql_limit_zero("SELECT x FROM self LIMIT 0;"));
        assert!(sql_limit_zero(
            r#"SELECT "limit 2" FROM self LIMIT 0 OFFSET 1"#
        ));
        assert!(!sql_limit_zero(r#"SELECT "x LIMIT 0" FROM self"#));
        assert!(!sql_limit_zero("SELECT x FROM self -- LIMIT 0"));
        assert!(!sql_limit_zero("SELECT ' LIMIT 0' FROM self"));
        assert!(!sql_limit_zero(
            "SELECT * FROM (SELECT x FROM self LIMIT 0)"
        ));
        assert!(!sql_limit_zero("SELECT x FROM self LIMIT 10"));
    }
}
