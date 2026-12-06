use std::collections::BTreeMap;

use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::{item, kind, plan_json::PlanWriter, string, JoinValidation, NodeId, Object, Walker};

const SCAN_BYTE_BUDGET: usize = 256 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct JoinOptions {
    pub how: String,
    pub suffix: String,
}

impl Walker<'_, '_> {
    pub(super) fn join_validation(&mut self, id: NodeId) -> PyResult<JoinValidation> {
        if self.join_validations.is_none() {
            self.join_validations = Some(self.read_join_validations().unwrap_or_default());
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
        let mut outer_joins = Vec::new();
        let mut bytes = 0usize;
        let complete = self.visit_plan_occurrences(self.root, |id, node, inputs| {
            let schema = self.nt.call_method0("get_schema")?.cast_into::<PyDict>()?;
            if !charge_enum_dictionaries(schema.iter().map(|(_, dtype)| dtype), &mut bytes)? {
                return Ok(false);
            }
            match node {
                Ok(node) => match kind(node)?.as_str() {
                    "DataFrameScan" => {
                        let df = node.getattr("df")?;
                        let size: usize = df.call_method0("estimated_size")?.extract()?;
                        let height: usize = df.call_method0("height")?.extract()?;
                        let width: usize = df.call_method0("width")?.extract()?;
                        // Serialized rows have overhead even when their values are empty.
                        let floor = height.saturating_mul(width.max(1)).saturating_mul(16);
                        bytes = bytes.saturating_add(size.max(floor));
                        // The frame IPC payload can contain the Enum dictionary
                        // as well as the serialized schema.
                        if bytes > SCAN_BYTE_BUDGET
                            || !charge_enum_dictionaries(
                                df.call_method0("dtypes")?.extract::<Vec<_>>()?,
                                &mut bytes,
                            )?
                            || (height != 0 && !charge_nested_columns(&df, &mut bytes)?)
                        {
                            return Ok(false);
                        }
                    }
                    "Join" => {
                        let options = node.getattr("options")?;
                        if let Ok(how) = item::<String>(&options, 0) {
                            if matches!(how.as_str(), "Left" | "Right") {
                                let suffix = item(&options, 3)?;
                                outer_joins.push((id, JoinOptions { how, suffix }));
                            }
                        }
                    }
                    _ => {}
                },
                // Path-backed IPC scans have no data payload. Byte-backed or other
                // opaque leaves cannot be safely sized using the visitor.
                Err(error) if inputs.is_empty() => {
                    if error.value(self.nt.py()).str()?.to_str()? != "ipc scan" {
                        return Ok(false);
                    }
                }
                Err(_) => {}
            }
            Ok(true)
        })?;
        if !complete || outer_joins.is_empty() {
            return Ok(BTreeMap::new());
        }

        let py = self.nt.py();
        let writer = Py::new(py, PlanWriter::default())?;
        self.frame
            .getattr("_ldf")?
            .call_method1("serialize_json", (writer.bind(py),))?;
        let Some(joins) = writer.borrow_mut(py).take_joins() else {
            return Ok(BTreeMap::new());
        };
        if outer_joins.len() != joins.len() {
            return Ok(BTreeMap::new());
        }
        let mut result = BTreeMap::new();
        for ((id, ir), (dsl, validation)) in outer_joins.into_iter().zip(joins) {
            if ir != dsl {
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
}

fn charge_enum_dictionaries<'py>(
    dtypes: impl IntoIterator<Item = Object<'py>>,
    bytes: &mut usize,
) -> PyResult<bool> {
    let mut dtypes: Vec<_> = dtypes.into_iter().collect();
    while let Some(dtype) = dtypes.pop() {
        match string(&dtype.call_method0("base_type")?)?.as_str() {
            "Enum" => {
                let categories = dtype.getattr("categories")?;
                let size: usize = categories.call_method0("estimated_size")?.extract()?;
                *bytes = bytes.saturating_add(size.max(categories.len()?.saturating_mul(16)));
                if *bytes > SCAN_BYTE_BUDGET {
                    return Ok(false);
                }
            }
            "List" | "Array" => dtypes.push(dtype.getattr("inner")?),
            "Struct" => {
                for field in dtype.getattr("fields")?.try_iter()? {
                    dtypes.push(field?.getattr("dtype")?);
                }
            }
            _ => {}
        }
    }
    Ok(true)
}

fn charge_nested_columns(df: &Object<'_>, bytes: &mut usize) -> PyResult<bool> {
    let polars = df.py().import("polars")?;
    let mut columns: Vec<Object<'_>> = df.call_method0("get_columns")?.extract()?;
    while let Some(column) = columns.pop() {
        let height: usize = column.call_method0("len")?.extract()?;
        if height == 0 {
            continue;
        }
        let dtype = column.call_method0("dtype")?;
        let base = string(&dtype.call_method0("base_type")?)?;
        let count = match base.as_str() {
            "Object" | "Unknown" => return Ok(false),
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
                if *bytes > SCAN_BYTE_BUDGET {
                    return Ok(false);
                }
                continue;
            }
            "Struct" => {
                let width = dtype.getattr("fields")?.len()?;
                *bytes = bytes.saturating_add(height.saturating_mul(width).saturating_mul(16));
                if *bytes > SCAN_BYTE_BUDGET {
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
            _ => continue,
        };
        *bytes = bytes.saturating_add(count.saturating_mul(16));
        if *bytes > SCAN_BYTE_BUDGET {
            return Ok(false);
        }
        if count == 0 {
            continue;
        }
        let inner = string(&dtype.getattr("inner")?.call_method0("base_type")?)?;
        match inner.as_str() {
            "Object" | "Unknown" => return Ok(false),
            "List" | "Array" | "Struct" | "Categorical" => {
                // Nested scalars come back as Series backed by slices of the child arrays.
                for index in (0..height).rev() {
                    let child = column.call_method1("get_index", (index,))?;
                    if !child.is_none() {
                        columns.push(child.getattr("_s")?);
                    }
                }
            }
            _ => {}
        }
    }
    Ok(true)
}
