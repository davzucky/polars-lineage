use std::borrow::Cow;
use std::collections::BTreeSet;
use std::rc::Rc;

use crate::ir::{ExprId, ExprNode, JoinKind, JoinOrder, JoinValidation, NodeId, PlanNode};
use crate::model::TransformationSubtype::Join;
use crate::LineageError;

use super::provenance::{Columns, Provenance};
use super::{is_provably_empty, Analyzer, NodeLineage, OrderEpoch, RowSources};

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
            maintain_order,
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
        let left_only = matches!(join_type, JoinKind::Semi | JoinKind::Anti);
        let cartesian = *join_type == JoinKind::Cross;
        let unique_right_in_left_order = *join_type == JoinKind::Left
            && matches!(
                validation,
                JoinValidation::ManyToOne | JoinValidation::OneToOne
            )
            && !matches!(maintain_order, JoinOrder::Right | JoinOrder::RightLeft)
            && predicate.is_none();
        let membership = left_only && predicate.is_none();
        let composite = left_on.len() > 1
            && predicate.is_none()
            && matches!(
                join_type,
                JoinKind::Inner
                    | JoinKind::Left
                    | JoinKind::Right
                    | JoinKind::Full
                    | JoinKind::Semi
                    | JoinKind::Anti
            );
        let key_values = [left_exprs.named(left_on)?, right_exprs.named(right_on)?];
        let key_deps =
            Provenance::merge(key_values.iter().enumerate().flat_map(|(side, values)| {
                values.iter().map(move |(_, value)| {
                    let value = value.clone().into_list_value();
                    if composite
                        || membership
                        || (side == 1 && (left_only || unique_right_in_left_order))
                    {
                        value.without_row_order()
                    } else {
                        value
                    }
                })
            }));
        let key_rows = [
            left_exprs.referenced_rows(left_on.iter().map(|key| key.expr))?,
            right_exprs.referenced_rows(right_on.iter().map(|key| key.expr))?,
        ];
        // A shared permutation preserves the key tuples. Pairing the keys
        // with the payload of a particular output column is tracked below.
        let key_alignment = [
            if composite {
                left_exprs.paired_control(left_on.iter().map(|key| key.expr), false)?
            } else {
                Provenance::default()
            },
            if composite || left_only {
                right_exprs.paired_control(right_on.iter().map(|key| key.expr), false)?
            } else {
                Provenance::default()
            },
        ];
        let key_input_rows = Provenance::merge(
            [left.as_ref(), right.as_ref()]
                .into_iter()
                .zip(key_rows.iter())
                .enumerate()
                .filter_map(|(index, (input, rows))| {
                    let rows = rows.as_ref()?;
                    if index == 1 && left_only {
                        return Some(rows.presence.clone());
                    }
                    if composite || membership || (index == 1 && unique_right_in_left_order) {
                        return Some(rows.all());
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
                })
                .chain(key_alignment),
        );

        let keys: Vec<_> = left_on
            .iter()
            .zip(right_on)
            .map(|(l, r)| Ok(self.join_column(l.expr)?.zip(self.join_column(r.expr)?)))
            .collect::<Result<_, LineageError>>()?;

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
                let mut source = source.clone();
                if unique_right_in_left_order {
                    source.clear_row_order();
                }
                if value.columns.insert(output_name.clone(), source).is_some() {
                    return Err(LineageError::AmbiguousColumn {
                        node: id,
                        column: output_name,
                    });
                }
            }
        }

        let empty_left = is_provably_empty(&left);
        let empty_right = is_provably_empty(&right);
        let predicate_deps = if let Some(predicate) = predicate
            .as_ref()
            .filter(|_| !cartesian || empty_left || empty_right)
        {
            // Predicates refer to names in the joined scope, including right-side suffixes.
            // Pre-coalescing keys and keys from a semi/anti join can also be referenced.
            let mut columns: Columns = value
                .columns
                .iter()
                .map(|(name, value)| (name.clone(), value.clone().expose_null_padding()))
                .collect();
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
            self.expressions(id, &scope).value(predicate.expr)?
        } else {
            Provenance::default()
        };

        let empty_output = match join_type {
            JoinKind::Inner | JoinKind::Semi | JoinKind::Cross | JoinKind::IeJoin => {
                empty_left || empty_right
            }
            JoinKind::Left | JoinKind::Anti | JoinKind::AsOf => empty_left,
            JoinKind::Right => empty_right,
            JoinKind::Full => empty_left && empty_right,
            JoinKind::Other(_) => false,
        };
        if empty_output {
            value.exact_height = Some(0);
            value.inherit(&[left.clone(), right.clone()]);
            value.rows = RowSources::default();
            value.add_dataset_lineage(key_deps, Join, "join key");
            value.add_dataset_lineage(predicate_deps, Join, "join predicate");
            return Ok(value);
        }
        {
            let preserved = match join_type {
                JoinKind::Left | JoinKind::Full | JoinKind::Anti | JoinKind::AsOf
                    if empty_right =>
                {
                    Some((&left, &dropped_left, false))
                }
                JoinKind::Right | JoinKind::Full if empty_left => {
                    Some((&right, &dropped_right, true))
                }
                _ => None,
            };
            if let Some((input, dropped, is_right)) = preserved {
                let mut result = input.as_ref().clone();
                result.columns = schema
                    .iter()
                    .map(|field| (field.name.clone(), Provenance::all_null()))
                    .collect();
                result.rows.column_rows.clear();
                result.collected_heights.clear();
                for (name, source) in &input.columns {
                    let coalesced = (is_right && *join_type == JoinKind::Full)
                        .then(|| {
                            keys.iter().flatten().find_map(|&(l, r)| {
                                (r == name && coalesced_full_keys.contains(l)).then_some(l)
                            })
                        })
                        .flatten();
                    let output = if let Some(key) = coalesced {
                        Cow::Borrowed(key)
                    } else if dropped.contains(name.as_str()) {
                        continue;
                    } else if is_right {
                        right_output_name(name, suffix, &left.columns, &dropped_left)
                    } else {
                        Cow::Borrowed(name.as_str())
                    };
                    result.columns.insert(output.to_string(), source.clone());
                    if let Some(scope) = input.rows.column_rows.get(name) {
                        result
                            .rows
                            .column_rows
                            .insert(output.to_string(), Rc::clone(scope));
                    }
                    if let Some(height) = input.collected_heights.get(name) {
                        result
                            .collected_heights
                            .insert(output.into_owned(), height.clone());
                    }
                }
                result.dataset_lineage = left
                    .dataset_lineage
                    .iter()
                    .chain(&right.dataset_lineage)
                    .cloned()
                    .collect();
                result.add_dataset_lineage(key_deps, Join, "join key");
                result.add_dataset_lineage(predicate_deps, Join, "join predicate");
                return Ok(result);
            }
        }

        for column in value.columns.values_mut() {
            *column = std::mem::take(column).expose_null_padding();
            column.value_set_rows = None;
        }
        value.inherit(&[left.clone(), right.clone()]);
        if cartesian {
            value.exact_height = match (left.exact_height, right.exact_height) {
                (Some(0), _) | (_, Some(0)) => Some(0),
                (Some(left), Some(right)) => left.checked_mul(right),
                _ => None,
            };
        } else {
            // Key matches depend on membership even when each input has a fixed size.
            value.rows.height = None;
        }
        // Other join types can remove rows from either input.
        value.rows.emptiness_deps = None;
        if left_only {
            // Right-side duplicates cannot change whether a key exists.
            value.rows.multiplicity = left.rows.multiplicity.clone();
        }
        let (preserved_rows, preserves_left, preserves_right) = match (join_type, validation) {
            (JoinKind::AsOf, _)
            | (JoinKind::Left, JoinValidation::ManyToOne | JoinValidation::OneToOne) => {
                (Some(&left.rows), true, false)
            }
            (JoinKind::Right, JoinValidation::OneToMany | JoinValidation::OneToOne) => {
                (Some(&right.rows), false, true)
            }
            _ => (None, false, false),
        };
        if let Some(rows) = preserved_rows {
            value.rows = rows.clone();
            if predicate.is_some() {
                for rows in &key_rows {
                    value.rows.activate(rows.clone(), &value.columns);
                }
            } else {
                value.exact_height = if preserves_left {
                    left.exact_height
                } else {
                    right.exact_height
                };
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
        if !cartesian {
            value.add_row_dependencies(predicate_deps.clone(), Join, "join predicate");
            match_controls.push(predicate_deps.indirect(Join, "join predicate"));
        }
        let matches = Provenance::merge(match_controls);
        if matches!(
            join_type,
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::AsOf
        ) {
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
        if let Some(preserved) = match join_type {
            JoinKind::Left | JoinKind::AsOf => Some(&left),
            JoinKind::Right => Some(&right),
            _ => None,
        } {
            value.rows.set_emptiness(preserved.rows.emptiness());
            value.nonempty = preserved.has_rows();
        } else if *join_type == JoinKind::Full {
            value.nonempty = left.has_rows() || right.has_rows();
            value.rows.set_emptiness(if value.nonempty {
                Provenance::default()
            } else {
                Provenance::merge([left.rows.emptiness(), right.rows.emptiness()])
            });
        }
        // A join changes which rows survive or repeat. Keep the input alignment
        // of each carried column while using the joined rows for its height.
        if preserves_right {
            let epochs = |epochs: &mut super::OrderEpochs| {
                *epochs = std::mem::take(epochs)
                    .into_iter()
                    .map(|(epoch, order)| (OrderEpoch::JoinRight(id, Box::new(epoch)), order))
                    .collect();
            };
            epochs(&mut value.rows.epochs);
            epochs(&mut value.rows.position_epochs);
        }
        if *maintain_order != JoinOrder::None {
            value.rows.ordering = match maintain_order {
                JoinOrder::Left => left.rows.ordering.clone(),
                JoinOrder::LeftRight if preserves_left => left.rows.ordering.clone(),
                JoinOrder::Right => right.rows.ordering.clone(),
                JoinOrder::RightLeft if preserves_right => right.rows.ordering.clone(),
                JoinOrder::LeftRight | JoinOrder::RightLeft => {
                    Provenance::merge([left.rows.ordering.clone(), right.rows.ordering.clone()])
                }
                JoinOrder::None => unreachable!(),
            };
            let order_uses_matches = match maintain_order {
                JoinOrder::Right | JoinOrder::RightLeft => !preserves_right,
                JoinOrder::LeftRight => !preserves_left,
                JoinOrder::Left | JoinOrder::None => false,
            };
            if order_uses_matches {
                value.rows.add_ordering(Provenance::merge([
                    value.rows.ordering.clone(),
                    matches.indirect(Join, "join order keys"),
                ]));
            }
            if matches!(maintain_order, JoinOrder::Right | JoinOrder::RightLeft) {
                value.rows.add_ordering(
                    right
                        .rows
                        .all()
                        .without_row_counts()
                        .indirect(Join, "right input row order"),
                );
            }
        }
        if composite {
            // Order-sensitive consumers can still observe the key sequence.
            let ordered_left = (!preserves_left
                || matches!(maintain_order, JoinOrder::Right | JoinOrder::RightLeft))
                && (!preserves_right
                    || matches!(maintain_order, JoinOrder::Left | JoinOrder::LeftRight));
            let ordered_right = !left_only
                && (!preserves_right
                    || matches!(maintain_order, JoinOrder::Left | JoinOrder::LeftRight))
                && !unique_right_in_left_order;
            let sequence = Provenance::merge(
                key_values
                    .iter()
                    .zip([ordered_left, ordered_right])
                    .filter(|(_, observed)| *observed)
                    .flat_map(|(values, _)| {
                        values
                            .iter()
                            .filter_map(|(_, value)| value.row_order.as_deref().cloned())
                    }),
            );
            value.rows.add_ordering(sequence);
            if preserves_left && !matches!(maintain_order, JoinOrder::Left | JoinOrder::LeftRight) {
                if let Some(keys) = &key_rows[0] {
                    // The join can emit rows in the order implied by the left key sequence.
                    value.rows.add_ordering(Provenance::merge(
                        std::iter::once(keys.ordering.clone()).chain(keys.epochs.values().cloned()),
                    ));
                }
            }
        }
        if *maintain_order != JoinOrder::None {
            value.rows.record_position_order(id);
        }
        value.rows.cartesian_sides.clear();
        let frame = value.rows.frame_scope();
        let preserved_columns = std::mem::take(&mut value.rows.column_rows);
        let input_frames = [left.rows.frame_scope(), right.rows.frame_scope()];
        let matched_to_left =
            matches!(join_type, JoinKind::Inner | JoinKind::Left | JoinKind::Full)
                .then(|| key_rows[0].as_ref().unwrap_or(&input_frames[0]))
                .filter(|_| !left_on.is_empty());
        let mut carry = |input: &NodeLineage, name: &str, output: &str, is_right: bool| {
            let input_scope = input.rows.column_scope(name, &input.rows);
            let preserves_input = if is_right {
                preserves_right
            } else {
                preserves_left
            };
            let preserved_scope = preserves_input
                .then(|| preserved_columns.get(name))
                .flatten()
                .map_or(&frame, Rc::as_ref);
            let side = usize::from(is_right);
            let keys = key_rows[side].as_ref().unwrap_or(&input_frames[side]);
            let matched_keys = if is_right { matched_to_left } else { None };
            let follows_left_order =
                matches!(maintain_order, JoinOrder::Left | JoinOrder::LeftRight);
            // A validated outer join carries each preserved row exactly once.
            let matches_payload = !preserves_input || *join_type == JoinKind::AsOf;
            let (rows, alignment) = input_scope.join_scope(&JoinScope {
                node: id,
                is_right,
                cartesian_opposite: cartesian.then_some(&input_frames[1 - side]),
                input: &input.rows,
                output: preserved_scope,
                payload_keys: (matches_payload && !left_on.is_empty()).then_some(keys),
                matched_keys,
                skip_input_order: is_right && unique_right_in_left_order,
                follows_left_order,
            });
            // Matching consumes the input permutation, so later expressions
            // can see identical joined epochs even when the values changed.
            if !left_only {
                if let Some(control) = &alignment {
                    let payload = value.columns.get_mut(output).expect("retained join column");
                    *payload = std::mem::take(payload).with_control(control);
                }
            }
            if matches!(
                (join_type, is_right),
                (JoinKind::Left, false) | (JoinKind::Right, true)
            ) {
                // Matching can repeat a preserved-side value, but cannot remove
                // it or introduce an additional value to this column.
                value
                    .columns
                    .get_mut(output)
                    .expect("retained join column")
                    .value_set_rows = Some(
                    input.columns[name]
                        .value_set_rows
                        .clone()
                        .unwrap_or_else(|| Rc::new(input_scope.presence.clone())),
                );
            }
            if let Some(previous) = value.rows.column_rows.get_mut(output) {
                let scopes = [(previous.as_ref(), true), (&rows, true)];
                *previous = Rc::new(RowSources::union_scopes(id, &scopes).expect("join scopes"));
            } else if cartesian
                || (follows_left_order
                    && matched_keys.is_some_and(|keys| !keys.ordering.is_empty()))
                || alignment.is_some()
                || input.rows.column_rows.contains_key(name)
                || !rows.epochs.is_empty()
                || !rows.branch_order.is_empty()
                || !rows.column_rows.is_empty()
                || !frame.epochs.is_empty()
                || !frame.branch_order.is_empty()
                || !std::ptr::eq(preserved_scope, &frame)
                || coalesced_full_keys.contains(output)
            {
                value.rows.column_rows.insert(output.into(), Rc::new(rows));
            }
        };
        for name in left
            .columns
            .keys()
            .filter(|name| !dropped_left.contains(name.as_str()))
        {
            carry(&left, name, name, false);
        }
        if !left_only {
            for name in right
                .columns
                .keys()
                .filter(|name| !dropped_right.contains(name.as_str()))
            {
                let output = right_output_name(name, suffix, &left.columns, &dropped_left);
                carry(&right, name, &output, true);
            }
            for &(l, r) in keys
                .iter()
                .flatten()
                .filter(|(l, _)| coalesced_full_keys.contains(l))
            {
                carry(&right, r, l, true);
            }
        }
        if *maintain_order != JoinOrder::None && !cartesian && !value.rows.ordering.is_empty() {
            // All carried columns move together through the join's output order.
            let order = value.rows.ordering.clone();
            value.rows.add_epoch(&OrderEpoch::OrderedJoin(id), &order);
        }
        if let Some(predicate) = predicate.as_ref().filter(|_| cartesian) {
            // Polars can fold a filter into a cross join.
            self.filter_rows(id, &mut value, predicate, Join, "join predicate")?;
        }
        if value.exact_height.is_some() {
            value.rows.clear_height();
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

struct JoinScope<'a> {
    node: NodeId,
    is_right: bool,
    cartesian_opposite: Option<&'a RowSources>,
    input: &'a RowSources,
    output: &'a RowSources,
    payload_keys: Option<&'a RowSources>,
    matched_keys: Option<&'a RowSources>,
    skip_input_order: bool,
    follows_left_order: bool,
}

impl RowSources {
    fn join_scope(&self, join: &JoinScope<'_>) -> (Self, Option<Provenance>) {
        let JoinScope {
            node,
            is_right,
            cartesian_opposite,
            input,
            output,
            payload_keys,
            matched_keys,
            skip_input_order,
            follows_left_order,
        } = *join;
        let cartesian = cartesian_opposite.is_some();
        let mut scope = output.frame_scope();
        if let Some(keys) = matched_keys {
            // Right values are matched at the positions of the left keys.
            scope.epochs.clone_from(&keys.epochs);
            scope.branch_order.clone_from(&keys.branch_order);
        } else {
            // A shared input can occur on both sides and match different rows.
            scope.epochs = self
                .epochs
                .iter()
                .map(|(epoch, order)| {
                    let epoch = if cartesian {
                        OrderEpoch::CartesianSide(node, is_right, Box::new(epoch.clone()))
                    } else if is_right {
                        OrderEpoch::JoinRight(node, Box::new(epoch.clone()))
                    } else {
                        epoch.clone()
                    };
                    (epoch, order.clone())
                })
                .collect();
            scope.branch_order = self.branch_order.clone();
        }
        if let Some(opposite) = cartesian_opposite {
            scope.cartesian_sides = self.cartesian_sides.clone();
            scope.cartesian_sides.insert((node, is_right));
            let (presence, multiplicity) = opposite.height_parts();
            scope.presence = Provenance::merge([self.presence.clone(), presence.clone()]);
            scope.multiplicity =
                Provenance::merge([self.multiplicity.clone(), multiplicity.clone()]);
        } else {
            scope.presence = Provenance::merge([
                scope.presence,
                self.presence
                    .clone()
                    .without_covered_row_counts(&input.presence),
            ]);
            scope.multiplicity = Provenance::merge([
                scope.multiplicity,
                self.multiplicity
                    .clone()
                    .without_covered_row_counts(&input.multiplicity),
            ]);
        }
        let alignment = payload_keys
            .and_then(|keys| Self::paired_order([keys, self]))
            .map(|order| order.indirect(Join, "join payload alignment"));
        if let Some(alignment) = &alignment {
            scope.add_presence(alignment.clone());
        }
        if cartesian {
            // Each factor has its own sequence of values.
            scope.ordering = self.ordering.clone();
        } else {
            if !skip_input_order {
                scope.add_ordering(
                    self.ordering
                        .clone()
                        .without_covered_row_counts(&input.ordering),
                );
            }
            if follows_left_order {
                if let Some(keys) = matched_keys {
                    scope.add_ordering(keys.ordering.clone());
                }
            }
        }
        scope.column_rows = self
            .column_rows
            .iter()
            .map(|(name, rows)| {
                let output = output.column_rows.get(name).map_or(output, Rc::as_ref);
                (
                    name.clone(),
                    Rc::new(rows.join_scope(&JoinScope { output, ..*join }).0),
                )
            })
            .collect();
        (scope, alignment)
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
