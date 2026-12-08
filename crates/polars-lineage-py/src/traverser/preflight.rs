//! Bound work hidden by folding before expanding a plan to JSON.

use std::collections::BTreeSet;

use pyo3::{prelude::*, types::PyString};

use super::{
    attr,
    join_validation::{
        charge_dictionaries, charge_frame_payload, charge_literal, charge_metadata,
        charge_node_metadata, json_string_bytes,
    },
    kind,
    plan_json::PlanWriter,
    ExprId, Walker,
};

pub(super) const DSL_BYTE_BUDGET: usize = 2 * 1024 * 1024;

impl Walker<'_, '_> {
    pub(super) fn serialize_preflighted_plan_json(
        &self,
        writer: &Bound<'_, PlanWriter>,
        budget: usize,
    ) -> PyResult<bool> {
        let frame_scale = if writer.borrow().skips_frame_payloads() {
            1
        } else {
            4
        };
        if !self.folded_plan_ir_fits(budget, frame_scale)? {
            return Ok(false);
        }
        // Folded slices hide their inputs from the visitor. The binary DSL
        // keeps shared plans in tables, so check expanded work before JSON.
        // An incomplete binary stream (including a blocked callback) cannot
        // establish a bound on the JSON serializer's work.
        let py = self.nt.py();
        let binary = Py::new(py, PlanWriter::for_shape_preflight(budget))?;
        if self
            .serialize_plan("serialize_binary", binary.bind(py))
            .is_err()
            || !binary.borrow(py).binary_fits_budget(frame_scale)
        {
            return Ok(false);
        }
        Ok(self.serialize_plan("serialize_json", writer).is_ok())
    }

    pub(super) fn folded_plan_ir_fits(&self, budget: usize, frame_scale: usize) -> PyResult<bool> {
        // Conversion allocates the input before replacing a zero slice with
        // an empty scan. Include disconnected arena entries in the budget.
        const MAX_NODES: usize = 100_000;
        let mut last = self.root;
        let mut reachable = BTreeSet::new();
        // Shape recovery on an untagged empty join input can serialize the
        // same DSL before join validation runs. Apply the join guard there too.
        let mut guard_selectors = budget <= super::join_validation::SCAN_BYTE_BUDGET;
        if !self.visit_plan_occurrences(self.root, |id, node, _| {
            if !guard_selectors {
                if let Ok(node) = node {
                    guard_selectors = kind(node)? == "Join";
                }
            }
            last = last.max(id);
            reachable.insert(id);
            Ok(last < MAX_NODES)
        })? {
            return Ok(false);
        }
        let mut frame_bytes = self.explain_plan.as_deref().map_or(0, json_string_bytes);
        if frame_bytes > budget {
            return Ok(false);
        }
        let mut last_expr: Option<ExprId> = None;
        for id in 0..=last {
            self.nt.call_method1("set_node", (id,))?;
            for expr in self.nt.call_method0("get_exprs")?.try_iter()? {
                let expr = expr?;
                let id = attr(&expr, "node")?;
                last_expr = last_expr.max(Some(id));
                // Aliases live on expression roots even when absent from the final schema.
                let name = expr.getattr("output_name")?.cast_into::<PyString>()?;
                frame_bytes = frame_bytes.saturating_add(json_string_bytes(name.to_str()?));
                if frame_bytes > budget {
                    return Ok(false);
                }
            }
            let node = match self.nt.call_method0("view_current_node") {
                Ok(node) => node,
                Err(error) => {
                    frame_bytes = frame_bytes.saturating_add(json_string_bytes(
                        error.value(self.nt.py()).str()?.to_str()?,
                    ));
                    if frame_bytes > budget {
                        return Ok(false);
                    }
                    continue;
                }
            };
            if !charge_node_metadata(&node, &mut frame_bytes, budget)? {
                return Ok(false);
            }
            match kind(&node)?.as_str() {
                "DataFrameScan" => {
                    let frame = node.getattr("df")?;
                    let names = frame.call_method0("columns")?;
                    frame_bytes = frame_bytes
                        .saturating_add(names.len()?.saturating_add(1).saturating_mul(4096));
                    for name in names.try_iter()? {
                        let name = name?.cast_into::<PyString>()?;
                        frame_bytes =
                            frame_bytes.saturating_add(name.to_str()?.len().saturating_mul(6));
                    }
                    if frame_bytes > budget {
                        return Ok(false);
                    }
                    // The binary estimate can size reachable frames. Charge the
                    // hidden rows before Polars serializes their folded inputs,
                    // and budget four JSON bytes per byte of the IPC payload.
                    let mut payload = 0;
                    if !charge_frame_payload(
                        &frame,
                        &mut payload,
                        budget.saturating_sub(frame_bytes) / frame_scale,
                        !reachable.contains(&id),
                    )? {
                        return Ok(false);
                    }
                    frame_bytes = frame_bytes.saturating_add(payload.saturating_mul(frame_scale));
                    if !charge_dictionaries(
                        frame.call_method0("dtypes")?.extract::<Vec<_>>()?,
                        &mut frame_bytes,
                        budget,
                        true,
                    )? {
                        return Ok(false);
                    }
                }
                // Resolution expands selectors and discards their original text.
                // A folded projection or distinct subset can therefore conceal
                // an arbitrarily large DSL string even on a one-column frame.
                "Select" | "SimpleProjection" | "Distinct" | "HStack"
                    if guard_selectors && !reachable.contains(&id) =>
                {
                    return Ok(false);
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
                            budget,
                            true,
                        )?
                    {
                        return Ok(false);
                    }
                    if matches!(kind.as_str(), "Alias" | "Column") {
                        let name = expr.getattr("name")?.cast_into::<PyString>()?;
                        literal_bytes =
                            literal_bytes.saturating_add(json_string_bytes(name.to_str()?));
                    }
                    if kind == "Function"
                        && !charge_metadata(
                            expr.getattr("function_data")?,
                            &mut literal_bytes,
                            budget,
                        )?
                    {
                        return Ok(false);
                    }
                    if kind == "Literal"
                        && !charge_literal(expr.getattr("value")?, &mut literal_bytes, budget)?
                    {
                        return Ok(false);
                    }
                    if frame_bytes.saturating_add(literal_bytes) > budget {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }
}
