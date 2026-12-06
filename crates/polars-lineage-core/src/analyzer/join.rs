use std::collections::BTreeSet;

use crate::ir::{ExprNode, JoinKind, NodeId, PlanNode};
use crate::model::TransformationSubtype::Join;
use crate::LineageError;

use super::provenance::Provenance;
use super::{Analyzer, NodeLineage};

impl Analyzer<'_> {
    pub(super) fn join(
        &mut self,
        id: NodeId,
        node: &PlanNode,
    ) -> Result<NodeLineage, LineageError> {
        let PlanNode::Join {
            input_left,
            input_right,
            left_on,
            right_on,
            join_type,
            suffix,
            predicate,
            coalesce,
            ..
        } = node
        else {
            unreachable!("called for a join node")
        };

        let left = self.get(*input_left);
        let right = self.get(*input_right);
        let key_deps = self
            .expressions(id, &left)
            .named(left_on)?
            .into_iter()
            .chain(self.expressions(id, &right).named(right_on)?)
            .map(|(_, value)| value);

        let plain_keys = left_on
            .iter()
            .chain(right_on)
            .all(|key| matches!(self.plan.exprs.get(&key.expr), Some(ExprNode::Column(_))));
        let coalesce = plain_keys
            && coalesce.unwrap_or(matches!(
                join_type,
                JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::AsOf
            ));
        let left_only = matches!(join_type, JoinKind::Semi | JoinKind::Anti);

        let mut value = NodeLineage {
            columns: left.columns.clone(),
            ..NodeLineage::default()
        };
        let mut dropped_right = BTreeSet::new();
        for (index, (left_key, right_key)) in left_on.iter().zip(right_on).enumerate() {
            let (Some(ExprNode::Column(l)), Some(ExprNode::Column(r))) = (
                self.plan.exprs.get(&left_key.expr),
                self.plan.exprs.get(&right_key.expr),
            ) else {
                continue;
            };
            match join_type {
                JoinKind::AsOf if index > 0 || (coalesce && l == r) => {
                    // The primary key comes first. Remaining pairs are the as-of "by" keys.
                    dropped_right.insert(r);
                }
                JoinKind::Right if coalesce => {
                    value.columns.remove(l);
                }
                JoinKind::Inner | JoinKind::Left | JoinKind::Full if coalesce => {
                    dropped_right.insert(r);
                    if matches!(join_type, JoinKind::Full) {
                        value.columns.insert(
                            l.clone(),
                            Provenance::merge([left.columns[l].clone(), right.columns[r].clone()]),
                        );
                    }
                }
                _ => {}
            }
        }

        let retained_left: BTreeSet<_> = value.columns.keys().cloned().collect();
        if !left_only {
            for (name, source) in &right.columns {
                if dropped_right.contains(name) {
                    continue;
                }
                let output_name = if retained_left.contains(name) {
                    format!("{name}{suffix}")
                } else {
                    name.clone()
                };
                if value
                    .columns
                    .insert(output_name.clone(), source.clone())
                    .is_some()
                {
                    return Err(LineageError::AmbiguousColumn {
                        node: id,
                        column: output_name,
                    });
                }
            }
        }

        value.add_dataset_lineage(Provenance::merge(key_deps), Join, "join key");
        if let Some(predicate) = predicate {
            // Predicates refer to names in the joined scope, including right-side suffixes.
            // Pre-coalescing keys and keys from a semi/anti join can also be referenced.
            let mut columns = value.columns.clone();
            for (name, source) in &right.columns {
                if left.columns.contains_key(name) {
                    columns
                        .entry(format!("{name}{suffix}"))
                        .or_insert_with(|| source.clone());
                }
                columns
                    .entry(name.clone())
                    .or_insert_with(|| source.clone());
            }
            for (name, source) in &left.columns {
                columns
                    .entry(name.clone())
                    .or_insert_with(|| source.clone());
            }
            let scope = NodeLineage {
                columns,
                row_sources: left
                    .row_sources
                    .union(&right.row_sources)
                    .cloned()
                    .collect(),
                ..NodeLineage::default()
            };
            let deps = self.expressions(id, &scope).value(predicate.expr)?;
            value.add_dataset_lineage(deps, Join, "join predicate");
        }
        value.inherit(&[left, right]);
        Ok(value)
    }
}
