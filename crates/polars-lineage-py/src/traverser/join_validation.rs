use std::collections::BTreeMap;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use super::{
    attr,
    expr::{read_expr, visit_children},
    item, kind,
    plan_json::PlanWriter,
    string, visitor_result, ExprId, JoinValidation, NodeId, Object, Walker,
};

pub(super) const SCAN_BYTE_BUDGET: usize = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct JoinOptions {
    pub how: String,
    pub suffix: String,
}

impl Walker<'_, '_> {
    pub(super) fn join_validation(&mut self, id: NodeId) -> PyResult<JoinValidation> {
        if self.join_validations.is_none() {
            self.join_validations = Some(self.read_join_validations()?);
            self.nt.call_method1("set_node", (id,))?;
        }
        Ok(self
            .join_validations
            .as_ref()
            .unwrap()
            .get(&id)
            .copied()
            .unwrap_or(JoinValidation::Unknown))
    }

    fn read_join_validations(&self) -> PyResult<BTreeMap<NodeId, JoinValidation>> {
        // Polars 2.1 and 2.2 omit validation from the Join visitor's options.
        let mut edges = BTreeMap::new();
        let mut options = BTreeMap::new();
        let complete = self.plan_serialization_preflight(
            false,
            None,
            SCAN_BYTE_BUDGET,
            |id, node, inputs| {
                edges.insert(id, inputs.to_vec());
                if let Ok(node) = node {
                    if kind(node)? == "Join" {
                        let opts = node.getattr("options")?;
                        let how = opts.get_item(0)?;
                        if !how.is_instance_of::<PyTuple>() {
                            let how: String = how.extract()?;
                            if matches!(how.as_str(), "Left" | "Right") {
                                options.insert(
                                    id,
                                    JoinOptions {
                                        how,
                                        suffix: item(&opts, 3)?,
                                    },
                                );
                            }
                        }
                    }
                }
                Ok(())
            },
        )?;
        if complete != super::SerializationStatus::Complete || options.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut pending = vec![self.root];
        let mut outer_joins = Vec::new();
        while let Some(id) = pending.pop() {
            if let Some(opts) = options.get(&id) {
                outer_joins.push((id, opts));
            }
            pending.extend(edges[&id].iter().rev());
        }

        let py = self.nt.py();
        let writer = Py::new(py, PlanWriter::default())?;
        if !self.serialize_preflighted_plan_json(writer.bind(py), SCAN_BYTE_BUDGET)? {
            return Ok(BTreeMap::new());
        }
        let Some(joins) = writer.borrow_mut(py).take_joins() else {
            return Ok(BTreeMap::new());
        };
        if outer_joins.len() != joins.len() {
            return Ok(BTreeMap::new());
        }
        let mut result = BTreeMap::new();
        for ((id, ir), (dsl, validation)) in outer_joins.into_iter().zip(joins) {
            if *ir != dsl {
                return Ok(BTreeMap::new());
            }
            result
                .entry(id)
                .and_modify(|previous| {
                    if *previous != validation {
                        *previous = JoinValidation::Unknown;
                    }
                })
                .or_insert(validation);
        }
        Ok(result)
    }

    pub(super) fn plan_serialization_preflight(
        &self,
        ipc_recovery: bool,
        allowed_opaque_expr: Option<&str>,
        byte_budget: usize,
        mut visit: impl FnMut(NodeId, &PyResult<Object<'_>>, &[NodeId]) -> PyResult<()>,
    ) -> PyResult<super::SerializationStatus> {
        let mut bytes = 0usize;
        let mut frame_bytes = 0usize;
        let mut has_ipc = false;
        let mut has_unresolved_field = false;
        let complete =
            self.visit_plan_occurrences(self.root, |id, node, inputs, occurrences| {
                let before = (bytes, frame_bytes);
                let fits = (|| {
                    visit(id, node, inputs)?;
                    match node {
                        Ok(node) => {
                            if !charge_node_metadata(node, &mut bytes, byte_budget)? {
                                return Ok(false);
                            }
                            match kind(node)?.as_str() {
                                "DataFrameScan" => {
                                    let frame = node.getattr("df")?;
                                    if !charge_frame_payload(
                                        &frame,
                                        &mut frame_bytes,
                                        byte_budget.saturating_sub(bytes),
                                        true,
                                    )? || !charge_dtype_payloads(
                                        frame.call_method0("dtypes")?.extract::<Vec<_>>()?,
                                        &mut bytes,
                                    )? {
                                        return Ok(false);
                                    }
                                }
                                // Serializing an IO plugin would invoke Python pickling.
                                "PythonScan" => return Ok(false),
                                "Scan" => {
                                    // Scan options include overrides but no footer schema.
                                    let options = node.getattr("scan_type")?.get_item(1)?;
                                    bytes = bytes.saturating_add(options.len()?);
                                    if frame_bytes.saturating_add(bytes) > byte_budget {
                                        return Ok(false);
                                    }
                                    let hive =
                                        node.getattr("file_options")?.getattr("hive_options")?;
                                    if !hive.is_none() {
                                        let schema = hive.get_item("schema")?;
                                        if let Ok(schema) = schema.cast::<PyDict>() {
                                            if !charge_dtype_payloads(
                                                schema.iter().map(|(_, dtype)| dtype),
                                                &mut bytes,
                                            )? {
                                                return Ok(false);
                                            }
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                        // Byte-backed and other opaque leaves cannot be sized by the visitor.
                        Err(error) if inputs.is_empty() => {
                            if error.value(self.nt.py()).str()?.to_str()? != "ipc scan" {
                                return Ok(false);
                            }
                            has_ipc = true;
                        }
                        Err(error) => {
                            let description = error.value(self.nt.py()).str()?;
                            let description = description.to_str()?;
                            bytes = bytes.saturating_add(json_string_bytes(description));
                            if description.contains("opaque python mapfunction")
                                || description.starts_with("apply inside GroupBy")
                            {
                                return Ok(false);
                            }
                        }
                    }
                    if let Ok(node) = node {
                        if kind(node)? == "Join" {
                            let predicate = node.getattr("predicate")?;
                            if !predicate.is_none()
                                && !self.charge_exprs(
                                    vec![attr(&predicate, "node")?],
                                    None,
                                    &mut bytes,
                                    &mut has_unresolved_field,
                                    allowed_opaque_expr,
                                )?
                            {
                                return Ok(false);
                            }
                            for side in ["left_on", "right_on"] {
                                let roots = expression_roots(&node.getattr(side)?)?;
                                if !self.charge_exprs(
                                    roots,
                                    None,
                                    &mut bytes,
                                    &mut has_unresolved_field,
                                    allowed_opaque_expr,
                                )? {
                                    return Ok(false);
                                }
                            }
                            return Ok(true);
                        }
                    }
                    let roots = expression_roots(&self.nt.call_method0("get_exprs")?)?;
                    let projection_schema = if let (Ok(node), [input]) = (node, inputs) {
                        let kind = kind(node)?;
                        let overwrite = kind == "HStack";
                        // In Polars 2.1/2.2, a cast simplified to a bare Select column
                        // leaves a gap between roots. Plain columns allocate one ID each.
                        let gap = roots
                            .windows(2)
                            .any(|ids| ids[1] > ids[0].saturating_add(1));
                        if overwrite || (kind == "Select" && gap) {
                            self.nt.call_method1("set_node", (input,))?;
                            Some((
                                self.nt.call_method0("get_schema")?.cast_into::<PyDict>()?,
                                overwrite,
                            ))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    self.charge_exprs(
                        roots,
                        projection_schema.as_ref(),
                        &mut bytes,
                        &mut has_unresolved_field,
                        allowed_opaque_expr,
                    )
                })()?;
                bytes = bytes.saturating_add((bytes - before.0).saturating_mul(occurrences - 1));
                frame_bytes = frame_bytes
                    .saturating_add((frame_bytes - before.1).saturating_mul(occurrences - 1));
                Ok(fits && bytes.saturating_add(frame_bytes) <= byte_budget)
            })?;
        if !complete || frame_bytes.saturating_add(bytes) > byte_budget {
            return Ok(super::SerializationStatus::Unavailable);
        }
        if !has_ipc {
            if has_unresolved_field && !self.folded_plan_ir_fits(byte_budget, 4)? {
                return Ok(super::SerializationStatus::Unavailable);
            }
            return Ok(super::SerializationStatus::Complete);
        }
        if !self.folded_plan_ir_fits(byte_budget, 4)? {
            return Ok(super::SerializationStatus::Unavailable);
        }
        // IPC's visitor hides scan options. An unused hive override can be large
        // even when absent from the output schema. Footer dictionaries add no
        // bytes to the serialized plan. Serializing the DSL runs no callbacks.
        let py = self.nt.py();
        let writer = Py::new(py, PlanWriter::buffered(ipc_recovery))?;
        let status = self.serialize_plan_status("serialize_binary", writer.bind(py))?;
        if status == super::SerializationStatus::Complete
            && !writer.borrow(py).binary_fits_budget(4)
        {
            return Ok(super::SerializationStatus::Unavailable);
        }
        Ok(status)
    }

    fn charge_exprs(
        &self,
        roots: Vec<ExprId>,
        projection_schema: Option<&(Bound<'_, PyDict>, bool)>,
        bytes: &mut usize,
        has_unresolved_field: &mut bool,
        allowed_opaque_expr: Option<&str>,
    ) -> PyResult<bool> {
        let mut previous = None::<ExprId>;
        let mut pending: Vec<_> = roots
            .into_iter()
            .map(|id| {
                let gap = previous
                    .replace(id)
                    .is_some_and(|prev| id > prev.saturating_add(1));
                (
                    id,
                    projection_schema.is_some_and(|(_, overwrite)| *overwrite || gap),
                )
            })
            .collect();
        while let Some((id, guarded_column)) = pending.pop() {
            // Count shared expressions per occurrence, even without a payload.
            *bytes = bytes.saturating_add(1);
            if *bytes > SCAN_BYTE_BUDGET {
                return Ok(false);
            }
            let expr =
                match visitor_result(self.nt.call_method1("view_expression", (id,)), self.nt.py())?
                {
                    Ok(expr) => expr,
                    Err(error) => {
                        let display = error.value(self.nt.py()).str()?;
                        let display = display.to_str()?;
                        if display == "field" {
                            if let Some(name) = self.field_name(id)? {
                                *bytes = bytes.saturating_add(json_string_bytes(&name));
                                if *bytes <= SCAN_BYTE_BUDGET {
                                    continue;
                                }
                                return Ok(false);
                            }
                            // Polars 2.1 omits field names from get_dtype errors.
                            // `folded_plan_ir_fits` bounds unresolved fields after the walk.
                            *has_unresolved_field = true;
                            *bytes = bytes.saturating_add(64);
                            if *bytes <= SCAN_BYTE_BUDGET {
                                continue;
                            }
                            return Ok(false);
                        }
                        if let Some(allowed) = allowed_opaque_expr {
                            *bytes = bytes.saturating_add(json_string_bytes(display));
                            if display == allowed && *bytes <= SCAN_BYTE_BUDGET {
                                continue;
                            }
                        }
                        // An opaque expression can hide a nested cast or literal.
                        return Ok(false);
                    }
                };
            match kind(&expr)?.as_str() {
                "Column" if guarded_column => {
                    if let Some((schema, _)) = projection_schema {
                        if let Some(dtype) = schema.get_item(expr.getattr("name")?)? {
                            if !charge_dtype_payloads([dtype], bytes)? {
                                return Ok(false);
                            }
                        }
                    }
                }
                "Cast" => {
                    if !charge_dtype_payloads([expr.getattr("dtype")?], bytes)? {
                        return Ok(false);
                    }
                }
                "Literal" => {
                    if !charge_dtype_payloads([expr.getattr("dtype")?], bytes)?
                        || !charge_literal(expr.getattr("value")?, bytes, SCAN_BYTE_BUDGET)?
                    {
                        return Ok(false);
                    }
                    continue;
                }
                "Function"
                    if !charge_metadata(
                        expr.getattr("function_data")?,
                        bytes,
                        SCAN_BYTE_BUDGET,
                    )? =>
                {
                    return Ok(false);
                }
                "StructEval" => {
                    for item in expr.getattr("evaluation")?.try_iter()? {
                        let name = item?.getattr("output_name")?.cast_into::<PyString>()?;
                        *bytes = bytes.saturating_add(json_string_bytes(name.to_str()?));
                        if *bytes > SCAN_BYTE_BUDGET {
                            return Ok(false);
                        }
                    }
                    if !charge_attrs(&expr, &["variant"], bytes, SCAN_BYTE_BUDGET)? {
                        return Ok(false);
                    }
                }
                _ => {}
            }
            let Some(mut typed) = read_expr(&expr)? else {
                return Ok(false);
            };
            visit_children(&mut typed, |child| pending.push((*child, false)));
        }
        Ok(true)
    }
}

fn expression_roots(exprs: &Object<'_>) -> PyResult<Vec<ExprId>> {
    exprs.try_iter()?.map(|expr| attr(&expr?, "node")).collect()
}

pub(super) fn charge_node_metadata(
    node: &Object<'_>,
    bytes: &mut usize,
    budget: usize,
) -> PyResult<bool> {
    let attrs: &[&str] = match kind(node)?.as_str() {
        "Join" | "Distinct" | "HConcat" => &["options"],
        "Sort" => &["sort_options"],
        "MergeSorted" => &["key"],
        "Sink" => &["payload"],
        "MapFunction" => &["function"],
        _ => return Ok(true),
    };
    charge_attrs(node, attrs, bytes, budget)
}

pub(super) fn charge_attrs(
    node: &Object<'_>,
    attrs: &[&str],
    bytes: &mut usize,
    budget: usize,
) -> PyResult<bool> {
    for &attr in attrs {
        if let Some(value) = node.getattr_opt(attr)? {
            if !charge_metadata(value, bytes, budget)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn charge_metadata(
    item: Object<'_>,
    bytes: &mut usize,
    budget: usize,
) -> PyResult<bool> {
    let mut pending = vec![item];
    while let Some(item) = pending.pop() {
        // Metadata tags, including options and array entries, take space too.
        *bytes = bytes.saturating_add(1);
        let remaining = budget.saturating_sub(bytes.saturating_add(pending.len()));
        if let Ok(value) = item.cast::<PyString>() {
            *bytes = bytes.saturating_add(json_string_bytes(value.to_str()?));
        } else if let Ok(value) = item.cast::<PyBytes>() {
            *bytes = bytes.saturating_add(value.as_bytes().len().saturating_mul(4));
        } else if item.is_instance_of::<PyTuple>() || item.is_instance_of::<PyList>() {
            if item.len()? > remaining {
                return Ok(false);
            }
            for entry in item.try_iter()? {
                pending.push(entry?);
            }
        } else if let Ok(dict) = item.cast::<PyDict>() {
            if dict.len().saturating_mul(2) > remaining {
                return Ok(false);
            }
            for (key, value) in dict.iter() {
                pending.extend([key, value]);
            }
        } else if item.is_instance_of::<PyInt>() || item.is_instance_of::<PyFloat>() {
            *bytes = bytes.saturating_add(json_string_bytes(item.str()?.to_str()?));
        } else if kind(&item)? == "PyDataFrame" {
            if !charge_frame(&item, bytes, budget, 4, true)? {
                return Ok(false);
            }
        } else if matches!(kind(&item)?.as_str(), "PySeries" | "Series") {
            if !charge_literal(item, bytes, budget)? {
                return Ok(false);
            }
        } else if item.hasattr("base_type")?
            && !charge_dictionaries([item], bytes, budget, DtypeBudget::OwnedSchema)?
        {
            return Ok(false);
        }
        if *bytes > budget {
            return Ok(false);
        }
    }
    Ok(true)
}

fn charge_dtype_payloads<'py>(
    dtypes: impl IntoIterator<Item = Object<'py>>,
    bytes: &mut usize,
) -> PyResult<bool> {
    // The join and IPC preflight charges categorical column payloads separately.
    charge_dictionaries(dtypes, bytes, SCAN_BYTE_BUDGET, DtypeBudget::Payload)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DtypeBudget {
    Payload,
    OwnedSchema,
    // The IR also reports inferred and inherited dictionaries. Explicit labels
    // are charged at their owners (frames, literals, casts and scan options).
    ArenaSchema,
}

pub(super) fn charge_dictionaries<'py>(
    dtypes: impl IntoIterator<Item = Object<'py>>,
    bytes: &mut usize,
    budget: usize,
    mode: DtypeBudget,
) -> PyResult<bool> {
    let mut dtypes: Vec<_> = dtypes.into_iter().collect();
    while let Some(dtype) = dtypes.pop() {
        if mode != DtypeBudget::Payload {
            if !dtype.hasattr("base_type")? {
                continue;
            }
            // Account for the dtype tag and container metadata even when
            // there are no values, as with nested fields of an empty frame.
            *bytes = bytes.saturating_add(16);
            if *bytes > budget {
                return Ok(false);
            }
        }
        match string(&dtype.call_method0("base_type")?)?.as_str() {
            "Enum" if mode != DtypeBudget::ArenaSchema => {
                let categories = dtype.getattr("categories")?;
                let size: usize = categories.call_method0("estimated_size")?.extract()?;
                let size = size.max(categories.len()?.saturating_mul(16));
                // Polars writes the labels at each dtype occurrence.
                *bytes = bytes.saturating_add(size);
                if *bytes > budget {
                    return Ok(false);
                }
                // The dictionary gets embedded in JSON, including its escaped labels.
                for label in categories.try_iter()? {
                    let label = label?.cast_into::<PyString>()?;
                    let raw = label.to_str()?;
                    *bytes = bytes.saturating_add(json_string_bytes(raw) - raw.len());
                    if *bytes > budget {
                        return Ok(false);
                    }
                }
            }
            "Categorical" => {
                // IPC carries the column's used labels. The dtype only names its registry.
                let registry = dtype.getattr("categories")?;
                for method in ["name", "namespace"] {
                    let label = registry.call_method0(method)?.cast_into::<PyString>()?;
                    *bytes = bytes.saturating_add(json_string_bytes(label.to_str()?));
                }
            }
            "Extension" => {
                for attr in ["_name", "_metadata"] {
                    let value = dtype.getattr(attr)?;
                    if !value.is_none() {
                        let label = value.cast_into::<PyString>()?;
                        *bytes = bytes.saturating_add(json_string_bytes(label.to_str()?));
                    }
                }
                dtypes.push(dtype.getattr("_storage")?);
            }
            "List" | "Array" => dtypes.push(dtype.getattr("inner")?),
            "Struct" => {
                for field in dtype.getattr("fields")?.try_iter()? {
                    let field = field?;
                    if mode != DtypeBudget::Payload {
                        let name = field.getattr("name")?.cast_into::<PyString>()?;
                        *bytes = bytes.saturating_add(name.to_str()?.len().saturating_mul(6));
                        if *bytes > budget {
                            return Ok(false);
                        }
                    }
                    dtypes.push(field.getattr("dtype")?);
                }
            }
            "Map" => dtypes.extend([dtype.getattr("key")?, dtype.getattr("value")?]),
            _ => {}
        }
        if *bytes > budget {
            return Ok(false);
        }
    }
    Ok(true)
}

// JSON escapes ASCII control bytes and string delimiters. UTF-8 itself is copied.
pub(super) fn json_string_bytes(value: &str) -> usize {
    value.bytes().fold(0usize, |size, byte| {
        size.saturating_add(match byte {
            b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
            0..=31 => 6,
            _ => 1,
        })
    })
}

// Charge frame metadata and the expanded IPC payload separately. Reachable
// scans get their row-slot estimate from the subsequent binary preflight.
pub(super) fn charge_frame(
    frame: &Object<'_>,
    bytes: &mut usize,
    budget: usize,
    frame_scale: usize,
    charge_row_slots: bool,
) -> PyResult<bool> {
    let names = frame.call_method0("columns")?;
    *bytes = bytes.saturating_add(names.len()?.saturating_add(1).saturating_mul(4096));
    for name in names.try_iter()? {
        let name = name?.cast_into::<PyString>()?;
        *bytes = bytes.saturating_add(name.to_str()?.len().saturating_mul(6));
    }
    let mut payload = 0;
    if *bytes > budget
        || !charge_frame_payload(
            frame,
            &mut payload,
            budget.saturating_sub(*bytes) / frame_scale,
            charge_row_slots,
        )?
    {
        return Ok(false);
    }
    *bytes = bytes.saturating_add(payload.saturating_mul(frame_scale));
    charge_dictionaries(
        frame.call_method0("dtypes")?.extract::<Vec<_>>()?,
        bytes,
        budget,
        DtypeBudget::OwnedSchema,
    )
}

pub(super) fn charge_frame_payload(
    frame: &Object<'_>,
    bytes: &mut usize,
    budget: usize,
    charge_row_slots: bool,
) -> PyResult<bool> {
    let size: usize = frame.call_method0("estimated_size")?.extract()?;
    let height: usize = frame.call_method0("height")?.extract()?;
    let width: usize = frame.call_method0("width")?.extract()?;
    // Serialized rows have overhead even when their values are empty.
    let floor = if charge_row_slots {
        height.saturating_mul(width.max(1)).saturating_mul(16)
    } else {
        0
    };
    *bytes = bytes.saturating_add(size.max(floor));
    Ok(*bytes <= budget
        && charge_nested_columns(frame.call_method0("get_columns")?.extract()?, bytes, budget)?)
}

pub(super) fn charge_literal(
    value: Object<'_>,
    bytes: &mut usize,
    budget: usize,
) -> PyResult<bool> {
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        let size = if let Ok(value) = value.cast::<PyString>() {
            value.to_str()?.len().saturating_mul(6)
        } else if let Ok(value) = value.cast::<PyBytes>() {
            value.as_bytes().len().saturating_mul(4)
        } else if let value_kind @ ("PySeries" | "Series") = kind(&value)?.as_str() {
            let column = if value_kind == "PySeries" {
                value
            } else {
                value.getattr("_s")?
            };
            let size: usize = column.call_method0("estimated_size")?.extract()?;
            let len: usize = column.call_method0("len")?.extract()?;
            *bytes = bytes.saturating_add(size.max(len.saturating_mul(16)));
            if *bytes > budget || !charge_nested_columns(vec![column], bytes, budget)? {
                return Ok(false);
            }
            continue;
        } else if let Ok(items) = value.cast::<PyList>() {
            let size = items.len().saturating_mul(16);
            if bytes.saturating_add(size) <= budget {
                pending.extend(items.iter());
            }
            size
        } else if let Ok(fields) = value.cast::<PyDict>() {
            let size = fields.len().saturating_mul(16);
            if bytes.saturating_add(size) <= budget {
                pending.extend(fields.iter().flat_map(|(key, value)| [key, value]));
            }
            size
        } else {
            0
        };
        *bytes = bytes.saturating_add(size);
        if *bytes > budget {
            return Ok(false);
        }
    }
    Ok(true)
}

fn charge_nested_columns(
    mut columns: Vec<Object<'_>>,
    bytes: &mut usize,
    budget: usize,
) -> PyResult<bool> {
    let Some(first) = columns.first() else {
        return Ok(true);
    };
    let polars = first.py().import("polars")?;
    while let Some(column) = columns.pop() {
        let height: usize = column.call_method0("len")?.extract()?;
        let dtype = column.call_method0("dtype")?;
        let base = string(&dtype.call_method0("base_type")?)?;
        if height == 0 {
            if !is_plain_dtype(&base)
                && !matches!(
                    base.as_str(),
                    "List" | "Array" | "Struct" | "Map" | "Categorical" | "Extension"
                )
            {
                return Ok(false);
            }
            continue;
        }
        let count = match base.as_str() {
            "Categorical" => {
                // The schema names the registry. Only categories used by the
                // frame contribute dictionary strings to the IPC payload.
                let labels = polars
                    .getattr("Series")?
                    .call_method1("_from_pyseries", (&column,))?
                    .call_method0("unique")?
                    .call_method1("cast", (polars.getattr("String")?,))?;
                let size: usize = labels.call_method0("estimated_size")?.extract()?;
                *bytes = bytes.saturating_add(size);
                if *bytes > budget {
                    return Ok(false);
                }
                continue;
            }
            "Struct" => {
                let width = dtype.getattr("fields")?.len()?;
                *bytes = bytes.saturating_add(height.saturating_mul(width).saturating_mul(16));
                if *bytes > budget {
                    return Ok(false);
                }
                let fields: Vec<Object<'_>> = column
                    .call_method0("struct_unnest")?
                    .call_method0("get_columns")?
                    .extract()?;
                columns.extend(fields);
                continue;
            }
            "Array" => height.saturating_mul(dtype.getattr("size")?.extract()?),
            "Map" => {
                // Keep the logical key/value dtypes so nested categorical
                // labels remain visible to the payload check.
                let entries = polars
                    .getattr("Series")?
                    .call_method1("_from_pyseries", (&column,))?
                    .getattr("map")?
                    .call_method0("entries")?;
                columns.push(entries.getattr("_s")?);
                continue;
            }
            "List" => {
                // list.len reads the Arrow offsets without visiting the child values.
                polars
                    .getattr("Series")?
                    .call_method1("_from_pyseries", (&column,))?
                    .getattr("list")?
                    .call_method0("len")?
                    .call_method1("cast", (polars.getattr("UInt64")?,))?
                    .call_method0("sum")?
                    .extract()?
            }
            "Extension" => {
                columns.push(column.call_method0("ext_storage")?);
                continue;
            }
            base if is_plain_dtype(base) => continue,
            _ => return Ok(false),
        };
        *bytes = bytes.saturating_add(count.saturating_mul(16));
        if *bytes > budget {
            return Ok(false);
        }
        if count == 0 {
            continue;
        }
        let inner = string(&dtype.getattr("inner")?.call_method0("base_type")?)?;
        match inner.as_str() {
            "List" | "Array" | "Struct" | "Map" | "Categorical" | "Extension" => {
                // Nested scalars come back as Series backed by slices of the child arrays.
                for index in (0..height).rev() {
                    let child = column.call_method1("get_index", (index,))?;
                    if !child.is_none() {
                        columns.push(child.getattr("_s")?);
                    }
                }
            }
            inner if is_plain_dtype(inner) => {}
            _ => return Ok(false),
        }
    }
    Ok(true)
}

fn is_plain_dtype(base: &str) -> bool {
    matches!(
        base,
        "Null"
            | "Boolean"
            | "Int8"
            | "Int16"
            | "Int32"
            | "Int64"
            | "Int128"
            | "UInt8"
            | "UInt16"
            | "UInt32"
            | "UInt64"
            | "UInt128"
            | "Float16"
            | "Float32"
            | "Float64"
            | "String"
            | "Binary"
            | "Date"
            | "Datetime"
            | "Time"
            | "Duration"
            | "Decimal"
            | "Enum"
    )
}
