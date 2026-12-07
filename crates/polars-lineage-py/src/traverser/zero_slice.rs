//! Match explicit empty slices in the DSL to empty scans in the visitor IR.

use std::collections::BTreeMap;

use pyo3::prelude::*;

use super::{
    attr, item,
    join_validation::{charge_dictionaries, charge_literal},
    kind,
    plan_json::{PlanWriter, ShapeNode},
    ExprId, NodeId, Walker,
};

const DSL_BYTE_BUDGET: usize = 2 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanOrigin {
    Slice,
    DataFrame,
}

impl Walker<'_, '_> {
    pub(super) fn zero_slice_scans(&self) -> PyResult<BTreeMap<NodeId, ScanOrigin>> {
        if !self.frame.hasattr("_ldf")? || !self.zero_slice_preflight()? {
            return Ok(BTreeMap::new());
        }
        let py = self.nt.py();
        // Folded slices hide their input from the visitor. The binary DSL
        // keeps shared plans in tables, so its size and expanded work can be
        // checked before the JSON serializer expands the hidden input.
        let binary = Py::new(py, PlanWriter::for_shape_preflight(DSL_BYTE_BUDGET))?;
        match self.serialize_plan("serialize_binary", binary.bind(py)) {
            Ok(()) if binary.borrow(py).binary_fits_budget() => {}
            // The binary table is incomplete when pickling is blocked. The
            // bounded JSON stream can still recover siblings before the callback.
            Err(error) if skips_pickling(&error) => {}
            _ => return Ok(BTreeMap::new()),
        }
        let writer = Py::new(py, PlanWriter::for_plan_shape(DSL_BYTE_BUDGET))?;
        let partial = match self.serialize_plan("serialize_json", writer.bind(py)) {
            Ok(()) => false,
            Err(error) if skips_pickling(&error) => true,
            Err(_) => return Ok(BTreeMap::new()),
        };
        let writer = writer.borrow(py);
        let Some(dsl) = (if partial {
            writer.shape_prefix()
        } else {
            writer.plan_shape()
        }) else {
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
            let node = self.nt.call_method0("view_current_node");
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
            if dsl_inputs.len() == ir_inputs.len()
                || (partial
                    && matches!(name, "Union" | "HConcat")
                    && dsl_inputs.len() < ir_inputs.len())
            {
                let shapes = dsl_inputs.into_iter().chain(std::iter::repeat(None));
                stack.extend(ir_inputs.into_iter().zip(shapes));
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

    fn zero_slice_preflight(&self) -> PyResult<bool> {
        // Conversion allocates the input before replacing a zero slice with
        // an empty scan. Include disconnected arena entries in the budget.
        const MAX_NODES: usize = 100_000;
        let mut last = self.root;
        if !self.visit_plan_occurrences(self.root, |id, _, _| {
            last = last.max(id);
            Ok(last < MAX_NODES)
        })? {
            return Ok(false);
        }
        let mut frame_bytes = 0usize;
        let mut last_expr: Option<ExprId> = None;
        for id in 0..=last {
            self.nt.call_method1("set_node", (id,))?;
            for expr in self.nt.call_method0("get_exprs")?.try_iter()? {
                let id = attr(&expr?, "node")?;
                last_expr = last_expr.max(Some(id));
            }
            if let Ok(node) = self.nt.call_method0("view_current_node") {
                match kind(&node)?.as_str() {
                    "DataFrameScan" => {
                        let frame = node.getattr("df")?;
                        let size: usize = frame.call_method0("estimated_size")?.extract()?;
                        let width: usize = frame.call_method0("width")?.extract()?;
                        frame_bytes = frame_bytes
                            .saturating_add(size)
                            .saturating_add(width.saturating_add(1).saturating_mul(4096));
                        if frame_bytes > DSL_BYTE_BUDGET
                            || !charge_dictionaries(
                                frame.call_method0("dtypes")?.extract::<Vec<_>>()?,
                                &mut frame_bytes,
                                DSL_BYTE_BUDGET,
                                true,
                            )?
                        {
                            return Ok(false);
                        }
                    }
                    "Join" => {
                        let predicate = node.getattr("predicate")?;
                        if !predicate.is_none() {
                            last_expr = last_expr.max(Some(attr(&predicate, "node")?));
                        }
                    }
                    _ => {}
                }
            }
        }
        // Literals under an opaque expression are still allocated before
        // its root. Charge their payloads before the serializer makes a copy.
        if let Some(last_expr) = last_expr {
            if last_expr >= MAX_NODES {
                return Ok(false);
            }
            let mut literal_bytes = 0usize;
            for id in 0..=last_expr {
                if let Ok(expr) = self.nt.call_method1("view_expression", (id,)) {
                    let kind = kind(&expr)?;
                    if matches!(kind.as_str(), "Literal" | "Cast")
                        && !charge_dictionaries(
                            [expr.getattr("dtype")?],
                            &mut frame_bytes,
                            DSL_BYTE_BUDGET,
                            true,
                        )?
                    {
                        return Ok(false);
                    }
                    if kind == "Literal"
                        && !charge_literal(expr.getattr("value")?, &mut literal_bytes)?
                    {
                        return Ok(false);
                    }
                    if frame_bytes.saturating_add(literal_bytes) > DSL_BYTE_BUDGET {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}

fn skips_pickling(error: &PyErr) -> bool {
    error
        .to_string()
        .contains("plan metadata recovery skips Python pickling")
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
