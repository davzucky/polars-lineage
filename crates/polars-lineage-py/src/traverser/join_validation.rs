use std::collections::BTreeMap;

use pyo3::prelude::*;

use super::{item, kind, plan_json::PlanWriter, JoinValidation, NodeId, Walker};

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
            .unwrap_or_default())
    }

    fn read_join_validations(&self) -> PyResult<BTreeMap<NodeId, JoinValidation>> {
        // Polars 2.1 and 2.2 omit validation from the Join visitor's options.
        let mut outer_joins = Vec::new();
        let mut bytes = 0usize;
        let complete = self.visit_plan_occurrences(self.root, |id, node, inputs| {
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
                        if bytes > SCAN_BYTE_BUDGET {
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
                        *previous = JoinValidation::ManyToMany;
                    }
                })
                .or_insert(validation);
        }
        Ok(result)
    }
}
