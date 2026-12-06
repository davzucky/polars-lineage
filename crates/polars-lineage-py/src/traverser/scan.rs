use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
use std::sync::Arc;

use pyo3::exceptions::PyNotImplementedError;
use pyo3::prelude::*;

use super::{
    attr, kind, plan_json::PlanWriter, FieldSchema, NodeId, PendingNode, PlanNode, Walker,
};

const MAX_IPC_OCCURRENCES: usize = 100_000;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct IpcScan {
    pub paths: Vec<String>,
    pub row_index: Option<String>,
    pub include_file_paths: Option<String>,
}

enum IpcBranch {
    Scan,
    Node {
        kind: &'static str,
        inputs: Vec<Option<NodeId>>,
    },
}

#[derive(PartialEq, Eq, Hash)]
pub(super) enum DslIpcNode {
    Scan(IpcScan),
    Branch {
        kind: &'static str,
        children: Vec<Option<usize>>,
    },
}

pub(super) fn ipc_branch_kind(name: &str) -> Option<&'static str> {
    match name {
        "Cache" => Some("Cache"),
        "HConcat" => Some("HConcat"),
        "Join" => Some("Join"),
        "MergeSorted" => Some("MergeSorted"),
        "Union" => Some("Union"),
        _ => None,
    }
}

impl<'py> Walker<'_, 'py> {
    pub(super) fn opaque_node(
        &mut self,
        id: NodeId,
        error: &PyErr,
        inputs: Vec<NodeId>,
        schema: Vec<FieldSchema>,
    ) -> PyResult<PlanNode> {
        let description = error.value(self.nt.py()).str()?.to_str()?.to_owned();
        if description == "ipc scan" {
            if let Some(scan) = self.ipc_scans.remove(&id) {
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

    pub(super) fn read_ipc_scans(
        &self,
        root: NodeId,
        postorder: &[PendingNode<'py>],
    ) -> PyResult<BTreeMap<NodeId, IpcScan>> {
        let py = self.nt.py();
        let is_ipc = |node: &PendingNode<'py>| {
            node.node.as_ref().is_err_and(|error| {
                error.is_instance_of::<PyNotImplementedError>(py)
                    && error
                        .value(py)
                        .str()
                        .and_then(|value| Ok(value.to_str()? == "ipc scan"))
                        .unwrap_or(false)
            })
        };
        if !postorder.iter().any(is_ipc) {
            return Ok(BTreeMap::new());
        }

        // Tagged caches were pruned by the walker. Retain branch positions,
        // including unresolved children, and skip over unary wrappers.
        let mut branches = BTreeMap::new();
        let mut shapes = BTreeMap::<NodeId, (NodeId, usize)>::new();
        for pending in postorder {
            let id = pending.id;
            if is_ipc(pending) {
                branches.insert(id, IpcBranch::Scan);
                shapes.insert(id, (id, 1));
                continue;
            }
            let branch = match &pending.node {
                Ok(node) => ipc_branch_kind(&kind(node)?),
                Err(_) => None,
            };
            let Some(branch) = branch else {
                if let [input] = pending.inputs.as_slice() {
                    if let Some(&shape) = shapes.get(input) {
                        shapes.insert(id, shape);
                    }
                }
                continue;
            };
            let pair;
            let inputs = if matches!(branch, "Join" | "MergeSorted") {
                let node = pending.node.as_ref().expect("branch node");
                pair = [attr(node, "input_left")?, attr(node, "input_right")?];
                pair.as_slice()
            } else {
                pending.inputs.as_slice()
            };
            let mut cost = 1usize;
            let inputs: Vec<_> = inputs
                .iter()
                .map(|input| {
                    shapes.get(input).map(|&(shape, child_cost)| {
                        cost = cost.saturating_add(child_cost);
                        shape
                    })
                })
                .collect();
            if cost != 1 && (branch != "Cache" || cost <= MAX_IPC_OCCURRENCES) {
                shapes.insert(id, (id, cost));
                branches.insert(
                    id,
                    IpcBranch::Node {
                        kind: branch,
                        inputs,
                    },
                );
            }
        }
        let Some(&(root, _)) = shapes.get(&root) else {
            return Ok(BTreeMap::new());
        };
        let writer = Py::new(py, PlanWriter::for_ipc())?;
        self.frame
            .getattr("_ldf")?
            .call_method1("serialize_json", (writer.bind(py),))?;
        let Some((dsl_root, dsl_nodes)) = writer.borrow_mut(py).take_ipc_plan() else {
            return Ok(BTreeMap::new());
        };
        Ok(match_ipc_scans(root, &branches, dsl_root, &dsl_nodes))
    }
}

fn match_ipc_scans(
    root: NodeId,
    ir: &BTreeMap<NodeId, IpcBranch>,
    dsl_root: usize,
    dsl: &[Arc<DslIpcNode>],
) -> BTreeMap<NodeId, IpcScan> {
    let mut scans = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut pending = vec![(root, dsl_root)];
    while let Some((id, plan)) = pending.pop() {
        if !seen.insert((id, plan)) {
            continue;
        }
        match (&ir[&id], dsl[plan].as_ref()) {
            (IpcBranch::Scan, DslIpcNode::Scan(scan)) => match scans.entry(id) {
                Entry::Vacant(entry) => {
                    entry.insert(Some(scan));
                }
                Entry::Occupied(mut entry) if *entry.get() != Some(scan) => {
                    entry.insert(None);
                }
                _ => {}
            },
            (
                IpcBranch::Node { kind, inputs },
                DslIpcNode::Branch {
                    kind: dsl_kind,
                    children,
                },
            ) if kind == dsl_kind => {
                let flattened;
                let children = if children.len() == inputs.len() {
                    children
                } else if *kind == "Union" {
                    // Polars can flatten adjacent unions when building the IR.
                    let Some(children) = flatten_union(children, inputs.len(), dsl) else {
                        continue;
                    };
                    flattened = children;
                    &flattened
                } else {
                    continue;
                };
                pending.extend(
                    inputs
                        .iter()
                        .zip(children)
                        .filter_map(|(&id, &plan)| Some((id?, plan?))),
                );
            }
            _ => {}
        }
    }
    scans
        .into_iter()
        .filter_map(|(id, scan)| Some((id, scan?.clone())))
        .collect()
}

fn flatten_union(
    children: &[Option<usize>],
    count: usize,
    dsl: &[Arc<DslIpcNode>],
) -> Option<Vec<Option<usize>>> {
    let mut flattened = Vec::new();
    let mut pending: Vec<_> = children.iter().rev().copied().collect();
    while let Some(child) = pending.pop() {
        match child.map(|id| dsl[id].as_ref()) {
            Some(DslIpcNode::Branch {
                kind: "Union",
                children,
            }) => {
                pending.extend(children.iter().rev().copied());
            }
            _ => flattened.push(child),
        }
        if flattened.len() + pending.len() > count {
            return None;
        }
    }
    (flattened.len() == count).then_some(flattened)
}
