//! Recover a literal zero slice when Polars has replaced it with an empty scan.

use std::collections::{BTreeMap, BTreeSet};

use polars_lineage_core::ir::{NodeId, PlanNode};
use pyo3::prelude::*;

use super::{attr, kind, Object, Walker};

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
        let probe = self
            .frame
            .py()
            .import("polars_lineage._plan_shape")
            .ok()?
            .call_method1("_scan_identity_probe", (self.frame,))
            .ok()?;
        let [left, right] = inputs(&probe)?.try_into().ok()?;
        let [left] = probe_node(&probe, left)?.1.try_into().ok()?;
        let [right] = probe_node(&probe, right)?.1.try_into().ok()?;

        // Polars' common-subplan pass compares DataFrame scans by Arc identity.
        // A literal zero slice allocates a new scan each time it is lowered.
        let mut pending = vec![(self.root, left, right)];
        let mut visited = BTreeSet::new();
        let mut matches = BTreeMap::new();
        while let Some((id, left, right)) = pending.pop() {
            if !visited.insert((id, left, right)) {
                continue;
            }
            self.nt.call_method1("set_node", (id,)).ok()?;
            let source = self.nt.call_method0("view_current_node");
            if let Ok(node) = &source {
                if kind(node).ok()? == "Cache"
                    && self.source_tags.contains_key(&attr(node, "id_").ok()?)
                {
                    continue;
                }
            }
            let source_kind = source.as_ref().ok().and_then(|node| kind(node).ok());
            let source_inputs = self.occurrence_inputs(&source).ok()?;
            let (left, left_kind, left_inputs) = probe_matching_node(&probe, left, &source_kind)?;
            let (right, right_kind, right_inputs) =
                probe_matching_node(&probe, right, &source_kind)?;
            if source_kind != left_kind
                || source_kind != right_kind
                || source_inputs.len() != left_inputs.len()
                || source_inputs.len() != right_inputs.len()
            {
                continue;
            }
            if empty_scans.contains(&id) {
                if ![left, right]
                    .into_iter()
                    .all(|scan| probe_scan_is_empty(&probe, scan))
                {
                    continue;
                }
                let folded = left != right;
                matches
                    .entry(id)
                    .and_modify(|known| *known &= folded)
                    .or_insert(folded);
            }
            pending.extend(
                source_inputs
                    .into_iter()
                    .zip(left_inputs)
                    .zip(right_inputs)
                    .map(|((id, left), right)| (id, left, right)),
            );
        }
        Some(matches)
    }
}

fn inputs(probe: &Object<'_>) -> Option<Vec<NodeId>> {
    probe.call_method0("get_inputs").ok()?.extract().ok()
}

fn probe_node(probe: &Object<'_>, id: NodeId) -> Option<(Option<String>, Vec<NodeId>)> {
    probe.call_method1("set_node", (id,)).ok()?;
    let node = probe.call_method0("view_current_node");
    let kind = node.as_ref().ok().and_then(|node| kind(node).ok());
    let inputs = match (kind.as_deref(), node.ok()) {
        (Some("Join" | "MergeSorted"), Some(node)) => {
            vec![
                attr(&node, "input_left").ok()?,
                attr(&node, "input_right").ok()?,
            ]
        }
        _ => inputs(probe)?,
    };
    Some((kind, inputs))
}

fn probe_matching_node(
    probe: &Object<'_>,
    mut id: NodeId,
    expected: &Option<String>,
) -> Option<(NodeId, Option<String>, Vec<NodeId>)> {
    loop {
        let (kind, children) = probe_node(probe, id)?;
        if kind.as_deref() != Some("Cache") || &kind == expected {
            return Some((id, kind, children));
        }
        [id] = children.try_into().ok()?;
    }
}

fn probe_scan_is_empty(probe: &Object<'_>, id: NodeId) -> bool {
    probe
        .call_method1("set_node", (id,))
        .and_then(|_| probe.call_method0("view_current_node"))
        .and_then(|node| node.getattr("df"))
        .and_then(|df| df.call_method0("height"))
        .and_then(|height| height.extract::<usize>())
        .ok()
        == Some(0)
}
