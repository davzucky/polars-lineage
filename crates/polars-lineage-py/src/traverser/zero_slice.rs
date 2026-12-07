//! Recover a literal zero slice when Polars has replaced it with an empty scan.

use std::collections::{BTreeMap, BTreeSet};

use polars_lineage_core::ir::{NodeId, PlanNode};
use pyo3::prelude::*;

use super::{plan_json::PlanWriter, Walker};

impl Walker<'_, '_> {
    pub(super) fn recover_zero_slices(&mut self, empty_scans: &BTreeSet<NodeId>) {
        let matches = self.match_empty_scans(empty_scans).unwrap_or_default();
        for &id in empty_scans {
            let schema = self.nodes[&id].schema().to_vec();
            match matches.get(&id) {
                Some(true) => {
                    self.nodes.insert(
                        id,
                        PlanNode::EmptySliceScan {
                            scan_id: id,
                            schema,
                        },
                    );
                }
                Some(false) => {}
                None => {
                    let scan = self.synthetic_node(self.nodes[&id].clone());
                    self.nodes.insert(
                        id,
                        PlanNode::Opaque {
                            inputs: vec![scan],
                            description: "unresolved empty scan origin".into(),
                            schema,
                        },
                    );
                }
            }
        }
    }

    fn match_empty_scans(&self, empty_scans: &BTreeSet<NodeId>) -> Option<BTreeMap<NodeId, bool>> {
        let py = self.frame.py();
        let writer = Py::new(py, PlanWriter::for_plan_shape()).ok()?;
        let serialize = self
            .frame
            .getattr("_ldf")
            .ok()?
            .getattr("serialize_binary")
            .ok()?;
        py.import("polars_lineage._plan_shape")
            .ok()?
            .call_method1("_serialize_plan_shape", (serialize, writer.bind(py)))
            .ok()?;
        let writer = writer.borrow(py);
        let (root, plan) = writer.plan_shape()?;

        // Traverse corresponding edges so a real empty DataFrameScan in a
        // sibling arm remains a source. Plan table references can share nodes.
        let mut pending = vec![(self.root, root)];
        let mut visited = BTreeSet::new();
        let mut matches = BTreeMap::new();
        while let Some((id, dsl)) = pending.pop() {
            if !visited.insert((id, dsl)) {
                continue;
            }
            let shape = plan.get(dsl)?;
            if shape.kind == b"IR" {
                if let [child] = shape.inputs.as_slice() {
                    pending.push((id, *child));
                }
                continue;
            }
            if empty_scans.contains(&id) {
                if shape.zero_slice || shape.kind == b"DataFrameScan" {
                    matches
                        .entry(id)
                        .and_modify(|folded| *folded &= shape.zero_slice)
                        .or_insert(shape.zero_slice);
                }
                continue;
            }
            use PlanNode::*;
            let (kind, inputs): (&[u8], &[NodeId]) = match self.nodes.get(&id)? {
                Select { input, .. } | SimpleProjection { input, .. } => (
                    if shape.rename {
                        b"MapFunction"
                    } else {
                        b"Select"
                    },
                    std::slice::from_ref(input),
                ),
                Reduce { input, .. } => (b"Select", std::slice::from_ref(input)),
                HStack { input, .. } => (b"HStack", std::slice::from_ref(input)),
                Filter { input, .. } => (b"Filter", std::slice::from_ref(input)),
                Sort { input, .. } => (b"Sort", std::slice::from_ref(input)),
                Slice { input, .. } => (b"Slice", std::slice::from_ref(input)),
                GroupBy { input, .. } => (b"GroupBy", std::slice::from_ref(input)),
                Distinct { input, .. } => (b"Distinct", std::slice::from_ref(input)),
                MapFunction { input, .. } => (b"MapFunction", std::slice::from_ref(input)),
                Opaque {
                    description,
                    inputs,
                    ..
                } if description == "opaque_udf:map_batches" => (b"MapFunction", inputs),
                Sink { input, .. } => (b"Sink", std::slice::from_ref(input)),
                Cache {
                    input, cache_id, ..
                } if !self.source_tags.contains_key(cache_id) => {
                    (b"Cache", std::slice::from_ref(input))
                }
                Join {
                    input_left,
                    input_right,
                    ..
                }
                | MergeSorted {
                    input_left,
                    input_right,
                    ..
                } => {
                    let kind = if matches!(self.nodes[&id], Join { .. }) {
                        b"Join".as_slice()
                    } else {
                        b"MergeSorted"
                    };
                    if shape.kind == kind {
                        if let [left, right] = shape.inputs.as_slice() {
                            pending.extend([(*input_left, *left), (*input_right, *right)]);
                        }
                    }
                    continue;
                }
                Union { inputs, .. } => (b"Union", inputs),
                HConcat { inputs, .. } => (b"HConcat", inputs),
                _ => continue,
            };
            if shape.kind == kind && shape.inputs.len() == inputs.len() {
                pending.extend(inputs.iter().copied().zip(shape.inputs.iter().copied()));
            }
        }
        Some(matches)
    }
}
