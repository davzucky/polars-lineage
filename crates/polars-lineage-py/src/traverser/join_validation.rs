mod json;

use std::collections::{BTreeMap, BTreeSet};

use pyo3::prelude::*;

use super::{attr, item, kind, JoinValidation, NodeId, Walker};
use json::JoinWriter;

const SCAN_BYTE_BUDGET: usize = 256 * 1024;

#[derive(Debug, PartialEq, Eq)]
struct JoinOptions {
    how: String,
    suffix: String,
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
        let Some(outer_joins) = self.inspect_serializable_ir()? else {
            return Ok(BTreeMap::new());
        };
        if outer_joins.is_empty() {
            return Ok(BTreeMap::new());
        }
        let py = self.nt.py();
        let writer = Py::new(py, JoinWriter::default())?;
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
            result.insert(id, validation);
        }
        Ok(result)
    }

    fn inspect_serializable_ir(&self) -> PyResult<Option<Vec<(NodeId, JoinOptions)>>> {
        let mut joins = Vec::new();
        let mut bytes = 0usize;
        let mut pending = vec![(self.root, false)];
        let mut visiting = BTreeSet::new();
        let mut visited: BTreeSet<NodeId> = BTreeSet::new();
        while let Some((id, leaving)) = pending.pop() {
            if leaving {
                visiting.remove(&id);
                visited.insert(id);
                continue;
            }
            if visited.contains(&id) {
                continue;
            }
            if !visiting.insert(id) {
                return Ok(None);
            }
            self.nt.call_method1("set_node", (id,))?;
            pending.push((id, true));

            if let Ok(node) = self.nt.call_method0("view_current_node") {
                match kind(&node)?.as_str() {
                    "DataFrameScan" => {
                        let size: usize = node
                            .getattr("df")?
                            .call_method0("estimated_size")?
                            .extract()?;
                        bytes = bytes.saturating_add(size);
                        if bytes > SCAN_BYTE_BUDGET {
                            return Ok(None);
                        }
                    }
                    "Join" => {
                        let options = node.getattr("options")?;
                        if let Ok(how) = item::<String>(&options, 0) {
                            if matches!(how.as_str(), "Left" | "Right") {
                                let suffix = item(&options, 3)?;
                                joins.push((id, JoinOptions { how, suffix }));
                            }
                        }
                        // Use the same explicit left-to-right order as the DSL.
                        pending.push((attr(&node, "input_right")?, false));
                        pending.push((attr(&node, "input_left")?, false));
                        continue;
                    }
                    _ => {}
                }
            }
            // Include inputs below tagged caches in the byte budget and ordering.
            let inputs: Vec<NodeId> = self.nt.call_method0("get_inputs")?.extract()?;
            pending.extend(inputs.into_iter().rev().map(|id| (id, false)));
        }
        Ok(Some(joins))
    }

    pub(super) fn within_serialization_budget(&self) -> PyResult<bool> {
        self.inspect_serializable_ir().map(|ir| ir.is_some())
    }
}
