//! Bound work hidden by folding before expanding a plan to JSON.

use std::collections::BTreeSet;

use pyo3::{
    prelude::*,
    types::{PyDict, PyString},
};

use super::{
    attr,
    join_validation::{
        charge_attrs, charge_dictionaries, charge_frame, charge_literal, charge_node_metadata,
        json_string_bytes, DtypeBudget,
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
        match writer
            .borrow_mut()
            .read_large_frame_shape(&binary.borrow(py))
        {
            Some(true) => return Ok(true),
            None => return Ok(false),
            Some(false) => {}
        }
        Ok(self.serialize_plan("serialize_json", writer).is_ok())
    }

    fn charge_schema_fields(
        &self,
        id: usize,
        node_kind: Option<&str>,
        node: &PyResult<super::Object<'_>>,
        bytes: &mut usize,
        budget: usize,
    ) -> PyResult<bool> {
        if matches!(
            node_kind,
            Some("Filter" | "Slice" | "Sort" | "Distinct" | "Cache")
        ) {
            return Ok(true);
        }
        // get_schema materializes a fresh dict. Remove fields already charged on an
        // input, but charge each independent source (including opaque IPC) in full.
        let fields = self.nt.call_method0("get_schema")?.cast_into::<PyDict>()?;
        if matches!(
            node_kind,
            Some(
                "Join"
                    | "GroupBy"
                    | "Select"
                    | "Reduce"
                    | "HStack"
                    | "Union"
                    | "HConcat"
                    | "SimpleProjection"
                    | "MergeSorted"
            )
        ) {
            for input in self.occurrence_inputs(node)? {
                self.nt.call_method1("set_node", (input,))?;
                let inherited = self.nt.call_method0("get_schema")?.cast_into::<PyDict>()?;
                for (name, dtype) in inherited.iter() {
                    if let Some(output) = fields.get_item(&name)? {
                        if output.eq(dtype)? {
                            fields.del_item(name)?;
                        }
                    }
                }
                if fields.is_empty() {
                    break;
                }
            }
            self.nt.call_method1("set_node", (id,))?;
        }
        for (name, dtype) in fields.iter() {
            let name = name.cast_into::<PyString>()?;
            *bytes = bytes.saturating_add(json_string_bytes(name.to_str()?));
            if *bytes > budget
                || !charge_dictionaries([dtype], bytes, budget, DtypeBudget::ArenaSchema)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn folded_plan_ir_fits(&self, budget: usize, frame_scale: usize) -> PyResult<bool> {
        // Conversion allocates the input before replacing a zero slice with
        // an empty scan. Include disconnected arena entries in the budget.
        const MAX_NODES: usize = 100_000;
        let mut last = self.root;
        let mut reachable = BTreeSet::new();
        // Polars lowers selectors before visit, describe_plan, or to_dot.
        // An excluded name of any length can resolve to the same column as
        // select("k"). Charge observable IR here and raw DSL in the writer.
        if !self.visit_plan_occurrences(self.root, |id, _, _| {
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
            let view = self.nt.call_method0("view_current_node");
            let node_kind = view.as_ref().ok().map(kind).transpose()?;
            if !self.charge_schema_fields(
                id,
                node_kind.as_deref(),
                &view,
                &mut frame_bytes,
                budget,
            )? {
                return Ok(false);
            }
            // Opaque IPC scans expose a schema, but describe_plan abbreviates their
            // path list after the first entry. The bounded binary writer checks it.
            let node = match view {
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
                    if !charge_frame(
                        &node.getattr("df")?,
                        &mut frame_bytes,
                        budget,
                        frame_scale,
                        !reachable.contains(&id),
                    )? {
                        return Ok(false);
                    }
                }
                "PythonScan" => return Ok(false), // Serializing the callback can invoke pickling.
                "Scan" => {
                    if !charge_attrs(
                        &node,
                        &[
                            "paths",
                            "scan_type",
                            "file_info",
                            "hive_parts",
                            "source_sizes",
                        ],
                        &mut frame_bytes,
                        budget,
                    )? || !charge_attrs(
                        &node.getattr("file_options")?,
                        &[
                            "hive_options",
                            "row_index",
                            "include_file_paths",
                            "with_columns",
                            "column_mapping",
                            "default_values",
                            "deletion_files",
                            "table_statistics",
                        ],
                        &mut frame_bytes,
                        budget,
                    )? {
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
        // Literals under an opaque expression are still allocated before
        // its root. Charge their payloads before the serializer makes a copy.
        if let Some(last_expr) = last_expr {
            if last_expr >= MAX_NODES {
                return Ok(false);
            }
            let mut literal_bytes = 0usize;
            for id in 0..=last_expr {
                let expr = match self.nt.call_method1("view_expression", (id,)) {
                    Ok(expr) => expr,
                    Err(error) => {
                        let message = error.value(self.nt.py()).str()?;
                        literal_bytes =
                            literal_bytes.saturating_add(json_string_bytes(message.to_str()?));
                        if frame_bytes.saturating_add(literal_bytes) > budget {
                            return Ok(false);
                        }
                        continue;
                    }
                };
                let kind = kind(&expr)?;
                if matches!(kind.as_str(), "Literal" | "Cast")
                    && !charge_dictionaries(
                        [expr.getattr("dtype")?],
                        &mut frame_bytes,
                        budget,
                        DtypeBudget::OwnedSchema,
                    )?
                {
                    return Ok(false);
                }
                if matches!(kind.as_str(), "Alias" | "Column") {
                    let name = expr.getattr("name")?.cast_into::<PyString>()?;
                    literal_bytes = literal_bytes.saturating_add(json_string_bytes(name.to_str()?));
                }
                let attrs: &[&str] = match kind.as_str() {
                    "Function" => &["function_data", "options"],
                    "SortBy" => &["sort_options", "by"],
                    "Agg" => &["name", "options"],
                    _ => &[],
                };
                if !charge_attrs(&expr, attrs, &mut literal_bytes, budget)? {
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
        Ok(true)
    }
}
