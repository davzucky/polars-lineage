//! Match explicit empty slices in the DSL to empty scans in the visitor IR.

use std::collections::{BTreeMap, BTreeSet};

use pyo3::prelude::*;
use serde_json::Value;

use super::{attr, item, kind, plan_json::PlanWriter, NodeId, Walker};

const DSL_BYTE_BUDGET: usize = 2 * 1024 * 1024;

impl Walker<'_, '_> {
    pub(super) fn zero_slice_scans(&self) -> PyResult<BTreeSet<NodeId>> {
        // The visitor exposes the same DataFrameScan for an ordinary empty
        // input as for a folded Slice. Only the original DSL can prove which
        // it was. Serialization never drives an extra plan conversion.
        if !self.frame.hasattr("_ldf")?
            || !self.plan_serialization_preflight(false, None, DSL_BYTE_BUDGET, |_, _| Ok(()))?
        {
            return Ok(BTreeSet::new());
        }
        let py = self.nt.py();
        let ldf = self.frame.getattr("_ldf")?;
        let writer = Py::new(py, PlanWriter::for_plan_shape(DSL_BYTE_BUDGET))?;
        if ldf
            .call_method1("serialize_json", (writer.bind(py),))
            .is_err()
        {
            return Ok(BTreeSet::new());
        }
        let Some(dsl) = writer.borrow(py).buffered_json() else {
            return Ok(BTreeSet::new());
        };
        let mut scans = BTreeMap::new();
        let mut stack = vec![(self.root, &dsl)];
        while let Some((id, dsl)) = stack.pop() {
            let Some((name, body)) = dsl
                .as_object()
                .and_then(|fields| (fields.len() == 1).then(|| fields.iter().next()).flatten())
            else {
                return Ok(BTreeSet::new());
            };
            if name == "IR" {
                // Polars caches the IR after schema inference and serializes
                // the original DSL beneath this wrapper.
                stack.push((id, &body["dsl"]));
                continue;
            }
            self.nt.call_method1("set_node", (id,))?;
            let Ok(node) = self.nt.call_method0("view_current_node") else {
                return Ok(BTreeSet::new());
            };
            let ir = kind(&node)?;
            let zero = (name == "Slice" && zero_slice(body))
                || (name == "SQL" && body["query"].as_str().is_some_and(sql_limit_zero));
            if ir == "DataFrameScan" && (zero || name == "DataFrameScan") {
                let empty = zero
                    && node
                        .getattr("df")?
                        .call_method0("height")?
                        .extract::<usize>()?
                        == 0;
                scans
                    .entry(id)
                    .and_modify(|prior| *prior &= empty)
                    .or_insert(empty);
                if zero && !empty {
                    return Ok(BTreeSet::new());
                }
                continue;
            }
            if name == "Join" && ir == "Filter" && !body["condition"]["NonEqui"].is_null() {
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
            let consistent = ir == *name
                || matches!(
                    (name.as_str(), ir.as_str()),
                    ("Select", "SimpleProjection")
                        | ("Select", "Reduce")
                        | ("MapFunction", "Select")
                        | ("MapFunction", "SimpleProjection")
                );
            if !consistent || zero {
                return Ok(BTreeSet::new());
            }
            let dsl_inputs = match (name.as_str(), body) {
                ("Join" | "MergeSorted", _) => vec![&body["input_left"], &body["input_right"]],
                ("Union" | "HConcat" | "ExtContext", _) => {
                    let Some(inputs) = body["inputs"].as_array() else {
                        return Ok(BTreeSet::new());
                    };
                    inputs.iter().collect()
                }
                (_, Value::Object(body)) => body.get("input").into_iter().collect(),
                _ => return Ok(BTreeSet::new()),
            };
            let ir_inputs = self.occurrence_inputs(&Ok(node))?;
            if dsl_inputs.len() != ir_inputs.len() {
                return Ok(BTreeSet::new());
            }
            stack.extend(ir_inputs.into_iter().zip(dsl_inputs));
        }
        Ok(scans
            .into_iter()
            .filter_map(|(id, zero)| zero.then_some(id))
            .collect())
    }
}

fn zero_slice(body: &Value) -> bool {
    // Polars 2.1 used flat length and offset fields. Polars 2.2
    // distinguishes positive and negative offsets in a tagged slice.
    body["len"].as_u64() == Some(0)
        || ["Positive", "Negative"]
            .iter()
            .any(|kind| body["slice"][kind]["len"].as_u64() == Some(0))
}

// Polars stores SQL text, not the resolved SQL plan. Recognize simple LIMIT 0
// statements only, excluding quoted identifiers, literals, comments and nesting.
fn sql_limit_zero(query: &str) -> bool {
    let query = query.trim().trim_end_matches(';').trim_end();
    if !query
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || c.is_ascii_whitespace() || b"_.*,".contains(&c))
    {
        return false;
    }
    let mut words = query.split_ascii_whitespace();
    words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("select"))
        && words.next_back() == Some("0")
        && words
            .next_back()
            .is_some_and(|word| word.eq_ignore_ascii_case("limit"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn empty_slice_requires_a_native_slice_length() {
        assert!(zero_slice(&json!({"offset": 7, "len": 0})));
        assert!(zero_slice(
            &json!({"slice": {"Positive": {"offset": 9, "len": 0}}})
        ));
        assert!(zero_slice(
            &json!({"slice": {"Negative": {"offset_from_end": 0, "len": 0}}})
        ));
        assert!(!zero_slice(
            &json!({"slice": {"Positive": {"offset": 0, "len": 1}}})
        ));
        assert!(!zero_slice(
            &json!({"slice": {"Positive": {"offset": 0, "len": "0"}}})
        ));
    }

    #[test]
    fn sql_limit_zero_must_be_a_clause() {
        assert!(sql_limit_zero("SELECT x FROM self LIMIT 0;"));
        assert!(!sql_limit_zero("SELECT x FROM self -- LIMIT 0"));
        assert!(!sql_limit_zero("SELECT ' LIMIT 0' FROM self"));
        assert!(!sql_limit_zero(
            "SELECT * FROM (SELECT x FROM self LIMIT 0)"
        ));
        assert!(!sql_limit_zero("SELECT x FROM self LIMIT 10"));
    }
}
