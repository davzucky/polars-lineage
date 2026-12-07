use std::borrow::Cow;
use std::collections::BTreeSet;
use std::rc::Rc;

use crate::ir::{ExprId, ExprNode, JoinKind, JoinValidation, NodeId, PlanNode};
use crate::model::TransformationSubtype::Join;
use crate::LineageError;

use super::provenance::{Columns, Provenance};
use super::{Analyzer, NodeLineage, RowSources};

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
            validation,
            suffix,
            predicate,
            coalesce,
            schema,
        } = node
        else {
            unreachable!("called for a join node")
        };

        let left = self.get(*input_left);
        let right = self.get(*input_right);
        let mut left_exprs = self.expressions(id, &left);
        let mut right_exprs = self.expressions(id, &right);
        let key_deps = Provenance::merge(
            left_exprs
                .named(left_on)?
                .into_iter()
                .chain(right_exprs.named(right_on)?)
                .map(|(_, value)| value.into_list_value()),
        );
        let key_rows = [
            left_exprs.referenced_rows(left_on.iter().map(|key| key.expr))?,
            right_exprs.referenced_rows(right_on.iter().map(|key| key.expr))?,
        ];
        let key_input_rows = Provenance::merge(
            [left.as_ref(), right.as_ref()]
                .into_iter()
                .zip(key_rows.iter())
                .enumerate()
                .filter_map(|(index, (input, rows))| {
                    let rows = rows.as_ref()?;
                    if index == 1 && matches!(join_type, JoinKind::Semi | JoinKind::Anti) {
                        return Some(rows.presence.clone());
                    }
                    let order = rows.branch_order.values().cloned().chain(
                        std::iter::once(input.rows.frame_scope())
                            .chain(
                                input
                                    .rows
                                    .column_rows
                                    .values()
                                    .map(|other| other.frame_scope()),
                            )
                            .filter_map(|other| RowSources::paired_order([rows, &other])),
                    );
                    Some(Provenance::merge(std::iter::once(rows.all()).chain(order)))
                }),
        );

        let keys: Vec<_> = left_on
            .iter()
            .zip(right_on)
            .map(|(l, r)| Ok(self.join_column(l.expr)?.zip(self.join_column(r.expr)?)))
            .collect::<Result<_, LineageError>>()?;
        let left_only = matches!(join_type, JoinKind::Semi | JoinKind::Anti);

        let mut value = NodeLineage {
            columns: left.columns.clone(),
            ..NodeLineage::default()
        };
        let mut dropped_left = BTreeSet::new();
        let mut dropped_right = BTreeSet::new();
        let mut coalesced_full_keys = BTreeSet::new();
        if *join_type == JoinKind::AsOf {
            // The primary key comes first. Remaining pairs are the as-of "by" keys.
            dropped_right.extend(keys.iter().skip(1).flatten().map(|&(_, r)| r));
        }
        let coalesce = coalesce.unwrap_or(matches!(
            join_type,
            JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::AsOf
        ));
        if coalesce
            && !keys.is_empty()
            && left_on.len() == right_on.len()
            && keys.iter().all(Option::is_some)
        {
            let mut coalesced_right = dropped_right.clone();
            let mut coalesced_left = BTreeSet::new();
            match join_type {
                JoinKind::Right => coalesced_left.extend(keys.iter().flatten().map(|&(l, _)| l)),
                JoinKind::Inner | JoinKind::Left | JoinKind::Full => {
                    coalesced_right.extend(keys.iter().flatten().map(|&(_, r)| r));
                }
                JoinKind::AsOf => {
                    coalesced_right.extend(keys.first().and_then(|key| key.map(|(_, r)| r)));
                }
                _ => {}
            }
            // A cast can also be a user-authored key. The output schema confirms
            // whether Polars actually coalesced the keys and how it resolved collisions.
            let retained_left = left
                .columns
                .keys()
                .filter(|name| !coalesced_left.contains(name.as_str()))
                .map(|name| Cow::Borrowed(name.as_str()));
            let retained_right = right
                .columns
                .keys()
                .filter(|name| !coalesced_right.contains(name.as_str()))
                .map(|name| right_output_name(name, suffix, &left.columns, &coalesced_left));
            let mut output_names: BTreeSet<_> =
                schema.iter().map(|field| field.name.as_str()).collect();
            if retained_left
                .chain(retained_right)
                .all(|name| output_names.remove(name.as_ref()))
                && output_names.is_empty()
            {
                dropped_right = coalesced_right;
                dropped_left = coalesced_left;
                for &name in &dropped_left {
                    value.columns.remove(name);
                }
                if *join_type == JoinKind::Full {
                    for &(l, r) in keys.iter().flatten() {
                        let source = value.columns.get_mut(l).expect("resolved left key");
                        *source = Provenance::merge_choices([
                            std::mem::take(source),
                            right.columns[r].clone(),
                        ]);
                        coalesced_full_keys.insert(l);
                    }
                }
            }
        }

        if !left_only {
            for (name, source) in &right.columns {
                if dropped_right.contains(name.as_str()) {
                    continue;
                }
                let output_name =
                    right_output_name(name, suffix, &left.columns, &dropped_left).into_owned();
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

        value.inherit(&[left.clone(), right.clone()]);
        if left_only {
            // Right-side duplicates cannot change whether a key exists.
            value.rows.multiplicity = left.rows.multiplicity.clone();
        }
        let preserved_rows = match (join_type, validation) {
            (JoinKind::AsOf, _)
            | (JoinKind::Left, JoinValidation::ManyToOne | JoinValidation::OneToOne) => {
                Some(&left.rows)
            }
            (JoinKind::Right, JoinValidation::OneToMany | JoinValidation::OneToOne) => {
                Some(&right.rows)
            }
            _ => None,
        };
        if let Some(rows) = preserved_rows {
            value.rows = rows.clone();
            if predicate.is_some() {
                for rows in &key_rows {
                    value.rows.activate(rows.clone(), &value.columns);
                }
            }
        }
        if preserved_rows.is_none() || predicate.is_some() {
            value.add_row_dependencies(key_deps.clone(), Join, "join key");
            value.add_row_dependencies(key_input_rows.clone(), Join, "join key input rows");
        } else {
            value.add_dataset_lineage(key_deps.clone(), Join, "join key");
        }
        if matches!(join_type, JoinKind::Left | JoinKind::Right)
            && *validation == JoinValidation::Unknown
        {
            value.rows.presence.inferred = true;
        }
        let mut match_controls = vec![
            key_deps.indirect(Join, "join key"),
            key_input_rows.indirect(Join, "join key input rows"),
        ];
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
                rows: RowSources {
                    presence: Provenance::merge([left.rows.all(), right.rows.all()]),
                    ..RowSources::default()
                },
                ..NodeLineage::default()
            };
            let deps = self.expressions(id, &scope).value(predicate.expr)?;
            value.add_row_dependencies(deps.clone(), Join, "join predicate");
            match_controls.push(deps.indirect(Join, "join predicate"));
        }
        if matches!(
            join_type,
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::AsOf
        ) {
            let matches = Provenance::merge(match_controls);
            let controls = |rows: &RowSources| {
                Rc::new(Provenance::merge([
                    matches.clone(),
                    rows.presence.clone().indirect(Join, "join input rows"),
                ]))
            };
            if matches!(join_type, JoinKind::Right | JoinKind::Full) {
                let control = controls(&left.rows);
                for name in left.columns.keys() {
                    if !dropped_left.contains(name.as_str())
                        && !coalesced_full_keys.contains(name.as_str())
                    {
                        let source = value.columns.get_mut(name).expect("retained left column");
                        *source = std::mem::take(source).with_nullability(&control);
                    }
                }
            }
            if matches!(join_type, JoinKind::Left | JoinKind::Full | JoinKind::AsOf) {
                let control = controls(&right.rows);
                for name in right.columns.keys() {
                    if !dropped_right.contains(name.as_str()) {
                        let output = right_output_name(name, suffix, &left.columns, &dropped_left);
                        let source = value
                            .columns
                            .get_mut(output.as_ref())
                            .expect("retained right column");
                        *source = std::mem::take(source).with_nullability(&control);
                    }
                }
            }
        }
        Ok(value)
    }

    fn join_column(&self, mut expr: ExprId) -> Result<Option<&str>, LineageError> {
        let mut visited = BTreeSet::new();
        loop {
            if !visited.insert(expr) {
                return Err(LineageError::ExpressionCycle(expr));
            }
            match self
                .plan
                .exprs
                .get(&expr)
                .ok_or(LineageError::MissingExpression(expr))?
            {
                ExprNode::Column(name) => return Ok(Some(name)),
                ExprNode::Cast { expr: inner, .. } => expr = *inner,
                _ => return Ok(None),
            }
        }
    }
}

fn right_output_name<'a>(
    name: &'a str,
    suffix: &str,
    left: &Columns,
    dropped_left: &BTreeSet<&str>,
) -> Cow<'a, str> {
    if left.contains_key(name) && !dropped_left.contains(name) {
        Cow::Owned(format!("{name}{suffix}"))
    } else {
        Cow::Borrowed(name)
    }
}
