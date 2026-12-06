use std::collections::BTreeMap;

use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use serde_json::Value;

use super::{FieldSchema, NodeId, PlanNode, Walker};

pub(super) struct IpcScan {
    paths: Vec<String>,
    row_index: Option<String>,
    include_file_paths: Option<String>,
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
        // Polars 2.2 resolves IPC schemas but its node visitor rejects the scan type.
        // Read the original scan options from the DSL. Pair scans in plan traversal
        // order, including occurrences below source tags and shared cache nodes.
        let buffer = self.nt.py().import("io")?.getattr("BytesIO")?.call0()?;
        self.frame
            .getattr("_ldf")?
            .call_method1("serialize_json", (&buffer,))?;
        let bytes = buffer.call_method0("getvalue")?;
        let plan: Value = serde_json::from_slice(bytes.extract()?)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let mut scans = Vec::new();
        let mut pending = vec![&plan];
        while let Some(plan) = pending.pop() {
            let Some((kind, node)) = plan.as_object().and_then(|plan| plan.iter().next()) else {
                continue;
            };
            if kind == "PipeWithSchema" {
                // The callback can reorder or replace inputs during IR conversion.
                return Ok(BTreeMap::new());
            }
            if kind == "Scan"
                && node["scan_type"].get("Ipc").is_some()
                && node["sources"]["Paths"].is_array()
            {
                scans.push(node);
            }
            for key in [
                "contexts",
                "inputs",
                "input_right",
                "input_left",
                "input",
                "dsl",
            ] {
                match &node[key] {
                    Value::Array(inputs) => pending.extend(inputs.iter().rev()),
                    input if input.is_object() => pending.push(input),
                    _ => {}
                }
            }
        }

        let mut visits = Vec::new();
        let mut pending = vec![root];
        while let Some(id) = pending.pop() {
            self.nt.call_method1("set_node", (id,))?;
            if let Err(error) = self.nt.call_method0("view_current_node") {
                if error.is_instance_of::<PyNotImplementedError>(self.nt.py())
                    && error.value(self.nt.py()).str()?.to_str()? == "ipc scan"
                {
                    visits.push(id);
                }
            }
            let inputs: Vec<NodeId> = self.nt.call_method0("get_inputs")?.extract()?;
            pending.extend(inputs.into_iter().rev());
        }

        // A DSL rewrite can change the number of scan occurrences. In that case
        // leave the opaque scan in place rather than attaching an unrelated path.
        if visits.len() != scans.len() {
            return Ok(BTreeMap::new());
        }
        Ok(visits
            .into_iter()
            .zip(scans)
            .filter_map(|(id, scan)| {
                let paths = scan["sources"]["Paths"]
                    .as_array()?
                    .iter()
                    .map(|path| path["inner"].as_str().map(str::to_owned))
                    .collect::<Option<_>>()?;
                let options = &scan["unified_scan_args"];
                Some((
                    id,
                    IpcScan {
                        paths,
                        row_index: options["row_index"]["name"].as_str().map(str::to_owned),
                        include_file_paths: options["include_file_paths"]
                            .as_str()
                            .map(str::to_owned),
                    },
                ))
            })
            .collect())
    }
}
