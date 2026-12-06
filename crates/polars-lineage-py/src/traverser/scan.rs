use std::collections::BTreeMap;

use pyo3::exceptions::PyNotImplementedError;
use pyo3::prelude::*;

use super::{plan_json::PlanWriter, FieldSchema, NodeId, PlanNode, Walker};

pub(super) struct IpcScan {
    pub paths: Vec<String>,
    pub row_index: Option<String>,
    pub include_file_paths: Option<String>,
}

impl Walker<'_, '_> {
    pub(super) fn opaque_node(
        &mut self,
        root: NodeId,
        id: NodeId,
        error: &PyErr,
        inputs: Vec<NodeId>,
        schema: Vec<FieldSchema>,
    ) -> PyResult<PlanNode> {
        let description = error.value(self.nt.py()).str()?.to_str()?.to_owned();
        if description == "ipc scan" {
            if self.ipc_scans.is_none() {
                self.ipc_scans = Some(self.read_ipc_scans(root).unwrap_or_default());
                self.nt.call_method1("set_node", (id,))?;
            }
            if let Some(scan) = self.ipc_scans.as_mut().and_then(|scans| scans.remove(&id)) {
                return Ok(PlanNode::Scan {
                    paths: scan.paths,
                    scan_type: "ipc".into(),
                    schema,
                    predicate: None,
                    row_index: scan.row_index,
                    include_file_paths: scan.include_file_paths,
                });
            }
        }
        if let (true, [input]) = (
            description.contains("in-memory sink target"),
            inputs.as_slice(),
        ) {
            // Polars cannot serialize the Python file object in Sink.payload.
            return Ok(PlanNode::Sink {
                input: *input,
                target_uri: None,
                format: None,
                schema: self.input_schema(&inputs),
            });
        }
        let description = if description.contains("opaque python mapfunction") {
            "opaque_udf:map_batches".into()
        } else if description.starts_with("apply inside GroupBy") {
            "opaque_udf:map_groups".into()
        } else {
            description
        };
        Ok(PlanNode::Opaque {
            inputs,
            description,
            schema,
        })
    }

    fn read_ipc_scans(&self, root: NodeId) -> PyResult<BTreeMap<NodeId, IpcScan>> {
        // The visitor resolves IPC schemas but omits the scan options. Recover
        // the paths in DSL order, independently of the join validation budget.
        let mut visits = Vec::new();
        let complete = self.visit_plan_occurrences(root, |id, node, _| {
            if let Err(error) = node {
                if error.is_instance_of::<PyNotImplementedError>(self.nt.py())
                    && error.value(self.nt.py()).str()?.to_str()? == "ipc scan"
                {
                    visits.push(id);
                }
            }
            Ok(true)
        })?;
        if !complete {
            return Ok(BTreeMap::new());
        }

        let py = self.nt.py();
        let writer = Py::new(py, PlanWriter::for_ipc())?;
        self.frame
            .getattr("_ldf")?
            .call_method1("serialize_json", (writer.bind(py),))?;
        let Some(scans) = writer.borrow_mut(py).take_ipc_scans() else {
            return Ok(BTreeMap::new());
        };
        // A DSL rewrite can change the number of scan occurrences. In that case
        // leave the opaque scan in place rather than attaching an unrelated path.
        if visits.len() != scans.len() {
            return Ok(BTreeMap::new());
        }
        Ok(visits.into_iter().zip(scans).collect())
    }
}
