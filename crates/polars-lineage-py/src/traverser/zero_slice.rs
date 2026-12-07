//! Recover a literal zero slice when Polars has replaced it with an empty scan.

use std::collections::BTreeSet;

use polars_lineage_core::ir::{NodeId, PlanNode};
use pyo3::prelude::*;
use serde_json::Value;

use super::{plan_json::PlanWriter, Walker};

impl Walker<'_, '_> {
    pub(super) fn recover_zero_slices(&mut self, empty_scans: &BTreeSet<NodeId>) {
        if let Some(ids) = self.folded_zero_slices(empty_scans) {
            for id in ids {
                let schema = self.nodes[&id].schema().to_vec();
                self.nodes.insert(
                    id,
                    PlanNode::EmptySliceScan {
                        scan_id: id,
                        schema,
                    },
                );
            }
        }
    }

    fn folded_zero_slices(&self, empty_scans: &BTreeSet<NodeId>) -> Option<BTreeSet<NodeId>> {
        if !self
            .plan_serialization_preflight(false, None, |_, _| Ok(()))
            .ok()?
        {
            return None;
        }
        let py = self.frame.py();
        let ldf = self.frame.getattr("_ldf").ok()?;
        let binary = Py::new(py, PlanWriter::buffered(false)).ok()?;
        ldf.call_method1("serialize_binary", (binary.bind(py),))
            .ok()?;
        if !binary.borrow(py).binary_fits_budget() {
            return None;
        }
        let writer = Py::new(py, PlanWriter::buffered(false)).ok()?;
        ldf.call_method1("serialize_json", (writer.bind(py),))
            .ok()?;
        let plan = writer.borrow(py).buffered_json()?;

        // Match corresponding plan edges. An unrelated empty DataFrameScan, even
        // one in a sibling branch of a zero slice, still represents source rows.
        let mut pending = vec![(self.root, &plan)];
        let mut folded = BTreeSet::new();
        let mut other_occurrences = BTreeSet::new();
        while let Some((id, dsl)) = pending.pop() {
            if empty_scans.contains(&id) {
                // Polars 2.1 stores the bounds directly. 2.2 separates positive
                // and negative offsets in the serialized slice.
                let is_zero = [
                    "/Slice/len",
                    "/Slice/slice/Positive/len",
                    "/Slice/slice/Negative/len",
                ]
                .into_iter()
                .any(|ptr| dsl.pointer(ptr).and_then(Value::as_u64) == Some(0));
                if is_zero {
                    folded.insert(id);
                } else {
                    other_occurrences.insert(id);
                }
                continue;
            }
            use PlanNode::*;
            let (name, input) = match self.nodes.get(&id)? {
                Select { input, .. } | SimpleProjection { input, .. } => ("Select", input),
                HStack { input, .. } => ("HStack", input),
                Filter { input, .. } => ("Filter", input),
                Sort { input, .. } => ("Sort", input),
                Slice { input, .. } => ("Slice", input),
                GroupBy { input, .. } => ("GroupBy", input),
                Distinct { input, .. } => ("Distinct", input),
                MapFunction { input, .. } => ("MapFunction", input),
                Sink { input, .. } => ("Sink", input),
                Cache {
                    input, cache_id, ..
                } if !self.source_tags.contains_key(cache_id) => ("Cache", input),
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
                    let name = if matches!(self.nodes[&id], Join { .. }) {
                        "Join"
                    } else {
                        "MergeSorted"
                    };
                    if let Some(node) = dsl.get(name) {
                        if let (Some(left), Some(right)) =
                            (node.get("input_left"), node.get("input_right"))
                        {
                            pending.extend([(*input_left, left), (*input_right, right)]);
                        }
                    }
                    continue;
                }
                Union { inputs, .. } | HConcat { inputs, .. } => {
                    let name = if matches!(self.nodes[&id], Union { .. }) {
                        "Union"
                    } else {
                        "HConcat"
                    };
                    if let Some(children) = dsl
                        .get(name)
                        .and_then(|node| node.get("inputs"))
                        .and_then(Value::as_array)
                    {
                        if children.len() == inputs.len() {
                            pending.extend(inputs.iter().copied().zip(children));
                        }
                    }
                    continue;
                }
                _ => continue,
            };
            if let Some(child) = dsl.get(name).and_then(|node| node.get("input")) {
                pending.push((*input, child));
            }
        }
        folded.retain(|id| !other_occurrences.contains(id));
        Some(folded)
    }
}
