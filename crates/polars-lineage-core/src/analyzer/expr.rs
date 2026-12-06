use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::{ExprId, ExprNode, FunctionHeight, NamedExpr, NodeId};
use crate::model::TransformationSubtype::{Filter as FilterEffect, *};
use crate::LineageError;

use super::provenance::{Columns, Provenance};
use super::{postorder, RowSources};

#[derive(Default)]
pub(super) struct ProjectionHeight {
    inherits_input: bool,
    inherits_presence: bool,
    may_drop_rows: bool,
    has_series_literal: bool,
    pub effects: RowSources,
    // These controls are already reported on the projected value.
    pub value_controls: Provenance,
}

impl ProjectionHeight {
    fn is_fixed(&self) -> bool {
        !self.inherits_input
            && !self.inherits_presence
            && !self.may_drop_rows
            && self.effects.multiplicity.is_empty()
    }

    pub fn rows(&self, input: &RowSources) -> RowSources {
        let mut rows = if self.inherits_input {
            input.clone()
        } else if self.inherits_presence {
            RowSources {
                presence: input.presence.clone(),
                ..RowSources::default()
            }
        } else {
            RowSources::default()
        };
        rows.add_presence(self.effects.presence.clone());
        rows.add_presence(self.value_controls.clone());
        rows.multiplicity =
            Provenance::merge([rows.multiplicity, self.effects.multiplicity.clone()]);
        if self.may_drop_rows {
            rows.include_multiplicity_in_presence();
        }
        rows
    }
}

/// Expressions are scoped to a node's inputs. A shared expression ID can
/// resolve to different columns when evaluated against another input.
pub(super) struct Expressions<'a> {
    pub arena: &'a BTreeMap<ExprId, ExprNode>,
    pub columns: &'a Columns,
    pub node: NodeId,
    row_sources: &'a RowSources,
    window_heights: BTreeMap<ExprId, ProjectionHeight>,
    memo: BTreeMap<ExprId, Rc<Provenance>>,
}

impl<'a> Expressions<'a> {
    pub fn new(
        arena: &'a BTreeMap<ExprId, ExprNode>,
        columns: &'a Columns,
        row_sources: &'a RowSources,
        node: NodeId,
    ) -> Self {
        Self {
            arena,
            columns,
            node,
            row_sources,
            window_heights: BTreeMap::new(),
            memo: BTreeMap::new(),
        }
    }

    pub fn named(
        &mut self,
        exprs: &[NamedExpr],
    ) -> Result<Vec<(String, Provenance)>, LineageError> {
        exprs
            .iter()
            .map(|expr| Ok((expr.output_name.clone(), self.value(expr.expr)?)))
            .collect()
    }

    pub fn value(&mut self, id: ExprId) -> Result<Provenance, LineageError> {
        let order = postorder(
            id,
            |id| self.memo.contains_key(&id),
            |id| self.children(id),
            LineageError::ExpressionCycle,
        )?;
        for expr in order {
            if let ExprNode::Window { function, .. } = self.arena[&expr] {
                let height = self.projection_height([function])?;
                self.window_heights.insert(expr, height);
            }
            let value = self.evaluate(expr)?;
            self.memo.insert(expr, value);
        }
        Ok(self.get(id))
    }

    pub fn projection_height(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
    ) -> Result<ProjectionHeight, LineageError> {
        use ExprNode::*;

        let mut height = ProjectionHeight::default();
        let mut presence = Vec::new();
        let mut multiplicity = Vec::new();
        let mut value_controls = Vec::new();
        let mut visited = BTreeSet::new();
        let mut pending: Vec<_> = roots.into_iter().collect();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            match &self.arena[&id] {
                // Reductions have a fixed height even when their value depends on input rows.
                Literal { is_series, .. } => height.has_series_literal |= is_series,
                Len | Agg { .. } | MinMaxBy { .. } => {}
                Column(_) => height.inherits_input = true,
                Window {
                    partition_by,
                    order_by,
                    explode_mapping,
                    ..
                } => {
                    if *explode_mapping {
                        let inner = &self.window_heights[&id];
                        if inner.is_fixed() {
                            // Each group contributes a fixed number of rows, even if
                            // upstream operations duplicated rows inside that group.
                            height.inherits_presence = true;
                        } else {
                            height.inherits_input = true;
                            presence.push(inner.effects.all());
                            value_controls.push(inner.value_controls.clone());
                            presence.push(self.many(order_by).indirect(
                                crate::model::TransformationSubtype::Window,
                                "window ordering",
                            ));
                        }
                        presence.push(self.many(partition_by).indirect(
                            crate::model::TransformationSubtype::Window,
                            "window partition",
                        ));
                    } else {
                        height.inherits_input = true;
                    }
                    height.may_drop_rows |= explode_mapping;
                }
                Explode {
                    expr,
                    preserves_rows,
                } => {
                    pending.push(*expr);
                    let operand = self
                        .get(*expr)
                        .list_length()
                        .indirect(None, "explode row cardinality");
                    if *preserves_rows {
                        multiplicity.push(operand);
                    } else {
                        height.may_drop_rows = true;
                        presence.push(operand);
                    }
                }
                Gather { scalar: true, .. } => {}
                Gather { idx, .. } => {
                    pending.push(*idx);
                    height.may_drop_rows = true;
                }
                SortBy { expr, .. } => pending.push(*expr),
                TopKBy { expr, k, .. } => {
                    pending.push(*expr);
                    height.may_drop_rows = true;
                    presence.push(self.get(*k).indirect(FilterEffect, "top k limit"));
                }
                Filter { input, by } => {
                    pending.push(*input);
                    height.may_drop_rows = true;
                    value_controls.push(self.get(*by).indirect(FilterEffect, "filter predicate"));
                }
                Slice {
                    input,
                    offset,
                    length,
                } => {
                    pending.push(*input);
                    height.may_drop_rows = true;
                    value_controls.push(
                        self.many(&[*offset, *length])
                            .indirect(FilterEffect, "slice bounds"),
                    );
                }
                Function {
                    name,
                    args,
                    height: behavior,
                } => {
                    if *behavior != FunctionHeight::Generating {
                        pending.extend(args);
                    }
                    if !matches!(
                        behavior,
                        FunctionHeight::Elementwise | FunctionHeight::Preserving
                    ) {
                        height.may_drop_rows = true;
                        let controls = match (name.as_str(), args.as_slice()) {
                            ("repeat" | "RangeFunction.LinearSpace", [.., count]) => {
                                self.get(*count)
                            }
                            _ => self.many(args),
                        };
                        presence.push(
                            controls.indirect(FilterEffect, &format!("{name} row cardinality")),
                        );
                    }
                }
                Opaque { .. } => {
                    height.inherits_input = true;
                    height.may_drop_rows = true;
                }
                Alias { .. }
                | BinaryExpr { .. }
                | Cast { .. }
                | Ternary { .. }
                | Sort { .. }
                | Struct { .. }
                | StructField { .. } => pending.extend(self.children(id)?),
            }
        }
        height.effects = RowSources {
            presence: Provenance::merge(presence),
            multiplicity: Provenance::merge(multiplicity),
        };
        height.value_controls = Provenance::merge(value_controls);
        Ok(height)
    }

    // Call after evaluating the predicate or keys in a fresh expression scope.
    pub fn evaluated_elementwise(&self) -> bool {
        self.memo.keys().all(|id| match &self.arena[id] {
            ExprNode::Column(_)
            | ExprNode::Literal { .. }
            | ExprNode::Alias { .. }
            | ExprNode::Cast { .. }
            | ExprNode::BinaryExpr { .. }
            | ExprNode::Ternary { .. }
            | ExprNode::Struct { .. }
            | ExprNode::StructField { .. } => true,
            ExprNode::Function { height, .. } => *height == FunctionHeight::Elementwise,
            _ => false,
        })
    }

    fn get(&self, id: ExprId) -> Provenance {
        self.memo[&id].as_ref().clone()
    }

    fn many(&self, ids: &[ExprId]) -> Provenance {
        Provenance::merge(ids.iter().map(|&id| self.get(id)))
    }

    fn with_operand_height(
        &self,
        values: Provenance,
        name: &str,
        args: &[ExprId],
        counts_duplicates: bool,
    ) -> Result<Provenance, LineageError> {
        let height = self.projection_height(args.iter().copied())?;
        let mut rows = height.rows(self.row_sources);
        let controls = if counts_duplicates {
            rows.all()
        } else {
            if name == "n_unique" {
                rows.presence = rows.presence.without_covered_row_counts(&values);
            }
            rows.presence
        };
        Ok(Provenance::merge([
            values,
            controls.indirect(Aggregation, &format!("{name} input row count")),
        ]))
    }

    fn select_values(&self, expr: ExprId, description: &str, control: Provenance) -> Provenance {
        let value = self.get(expr);
        let length = value
            .list_length
            .as_deref()
            .map(|length| Provenance::merge([length.clone(), control.clone()]));
        Provenance::merge([value.direct(Transformation, description, false), control])
            .with_list_length(length)
    }

    fn children(&self, id: ExprId) -> Result<Vec<ExprId>, LineageError> {
        use ExprNode::*;

        let expr = self
            .arena
            .get(&id)
            .ok_or(LineageError::MissingExpression(id))?;
        Ok(match expr {
            Column(_) | Literal { .. } | Len | Opaque { .. } => vec![],
            Alias { expr, .. }
            | Cast { expr, .. }
            | StructField { expr, .. }
            | Sort { expr }
            | Explode { expr, .. } => vec![*expr],
            Agg { args, .. } | Function { args, .. } => args.clone(),
            MinMaxBy { expr, by, .. } => vec![*expr, *by],
            Struct { fields } => fields.iter().map(|field| field.expr).collect(),
            BinaryExpr { left, right, .. } => vec![*left, *right],
            Ternary {
                predicate,
                truthy,
                falsy,
            } => vec![*predicate, *truthy, *falsy],
            Window {
                function,
                partition_by,
                order_by,
                ..
            } => std::iter::once(function)
                .chain(partition_by)
                .chain(order_by)
                .copied()
                .collect(),
            SortBy { expr, by } => std::iter::once(expr).chain(by).copied().collect(),
            TopKBy { expr, k, by } => [*expr, *k].into_iter().chain(by.iter().copied()).collect(),
            Filter { input, by } => vec![*input, *by],
            Gather { expr, idx, .. } => vec![*expr, *idx],
            Slice {
                input,
                offset,
                length,
            } => vec![*input, *offset, *length],
        })
    }

    fn evaluate(&self, id: ExprId) -> Result<Rc<Provenance>, LineageError> {
        let expr = &self.arena[&id];
        let result = match expr {
            ExprNode::Column(name) => column(self.columns, self.node, name)?.clone(),
            ExprNode::Literal { .. } => Provenance::default(),
            ExprNode::Len => self.row_sources.all(),
            ExprNode::Alias { expr, .. } => return Ok(Rc::clone(&self.memo[expr])),
            ExprNode::BinaryExpr { left, op, right } => {
                self.many(&[*left, *right])
                    .direct(Transformation, op, false)
            }
            ExprNode::Cast { expr, dtype } => {
                self.get(*expr)
                    .direct(Transformation, &format!("cast to {dtype}"), false)
            }
            ExprNode::Function { name, args, .. } => {
                if let ("ListFunction.Length", [expr]) = (name.as_str(), args.as_slice()) {
                    self.get(*expr)
                        .list_length()
                        .direct(Transformation, name, false)
                } else {
                    let values =
                        Provenance::merge(args.iter().map(|&arg| self.get(arg).into_list_value()))
                            .direct(Transformation, name, is_masking(name));
                    if name == "cum_count" {
                        self.with_operand_height(values, name, args, true)?
                    } else {
                        values
                    }
                }
            }
            ExprNode::Struct { fields } => {
                let fields: Columns = fields
                    .iter()
                    .map(|field| {
                        (
                            field.output_name.clone(),
                            self.get(field.expr).transform_struct("as_struct"),
                        )
                    })
                    .collect();
                let mut value = Provenance::merge(fields.values().cloned());
                value.members = Some(Rc::new(fields));
                value
            }
            ExprNode::StructField { expr, name } => self
                .get(*expr)
                .struct_field(name, &format!("StructFunction.FieldByName({name})")),
            ExprNode::Agg { name, args } => {
                let values = self.many(args).direct(Aggregation, name, is_masking(name));
                if name == "implode" {
                    let height = self.projection_height(args.iter().copied())?;
                    let size = height
                        .rows(self.row_sources)
                        .all()
                        .indirect(None, "implode list length");
                    values.with_list_length(Some(size))
                } else if let ("first" | "last", [expr]) = (name.as_str(), args.as_slice()) {
                    values.with_list_length(self.get(*expr).list_length.as_deref().cloned())
                } else if matches!(
                    name.as_str(),
                    "count" | "null_count" | "BooleanFunction.IsEmpty" | "n_unique"
                ) {
                    let counts_duplicates = matches!(name.as_str(), "count" | "null_count");
                    self.with_operand_height(values, name, args, counts_duplicates)?
                } else {
                    values
                }
            }
            ExprNode::MinMaxBy { name, expr, by } => Provenance::merge([
                self.get(*expr).direct(Aggregation, name, false),
                self.get(*by).indirect(Sort, name),
            ]),
            ExprNode::Ternary {
                predicate,
                truthy,
                falsy,
            } => Provenance::merge([
                self.many(&[*truthy, *falsy])
                    .direct(Transformation, "conditional value", false),
                self.get(*predicate)
                    .indirect(Conditional, "conditional predicate"),
            ]),
            ExprNode::Window {
                function,
                partition_by,
                order_by,
                join_mapping,
                ..
            } => {
                let mut value = self.get(*function);
                let partition = self.many(partition_by).indirect(Window, "window partition");
                let ordering = self.many(order_by).indirect(Window, "window ordering");
                let height = &self.window_heights[&id];
                let length =
                    if *join_mapping && (!height.is_fixed() || height.has_series_literal) {
                        Some(
                            height
                                .rows(self.row_sources)
                                .all()
                                .indirect(None, "window list length"),
                        )
                    } else {
                        value.list_length.as_deref().cloned()
                    }
                    .map(|length| Provenance::merge([length, partition.clone(), ordering.clone()]));

                if value.has_identity() {
                    value = value.direct(Transformation, "window function", false);
                }
                Provenance::merge([value, partition, ordering]).with_list_length(length)
            }
            ExprNode::Sort { expr } => {
                let value = self.get(*expr);
                let length = value.list_length.as_deref().cloned();
                value
                    .direct(Transformation, "sort", false)
                    .with_list_length(length)
            }
            ExprNode::SortBy { expr, by } => {
                self.select_values(*expr, "sort by", self.many(by).indirect(Sort, "sort by"))
            }
            ExprNode::TopKBy { expr, k, by } => Provenance::merge([
                self.get(*expr).direct(
                    Transformation,
                    if by.is_empty() { "top_k" } else { "top k by" },
                    false,
                ),
                self.get(*k).indirect(Filter, "top k limit"),
                self.many(by).indirect(Sort, "top k ranking"),
            ]),
            ExprNode::Filter { input, by } => self.select_values(
                *input,
                "filter values",
                self.get(*by).indirect(Filter, "filter predicate"),
            ),
            ExprNode::Gather { expr, idx, .. } => self.select_values(
                *expr,
                "gather",
                self.get(*idx).indirect(Filter, "gather indices"),
            ),
            ExprNode::Slice {
                input,
                offset,
                length,
            } => self.select_values(
                *input,
                "slice",
                self.many(&[*offset, *length])
                    .indirect(Filter, "slice bounds"),
            ),
            ExprNode::Explode { expr, .. } => {
                self.get(*expr).direct(Transformation, "explode", false)
            }
            ExprNode::Opaque {
                description,
                referenced_columns,
            } => {
                let parts = referenced_columns
                    .iter()
                    .map(|name| column(self.columns, self.node, name).cloned())
                    .collect::<Result<Vec<_>, _>>()?;
                let mut value = Provenance::merge(
                    parts.into_iter().map(Provenance::into_list_value),
                )
                .direct(Transformation, &format!("inferred: {description}"), false);
                value.inferred = true;
                value
            }
        };
        Ok(Rc::new(result))
    }
}

pub(super) fn column<'a>(
    columns: &'a Columns,
    node: NodeId,
    name: &str,
) -> Result<&'a Provenance, LineageError> {
    columns
        .get(name)
        .ok_or_else(|| LineageError::MissingColumn {
            node,
            column: name.to_owned(),
        })
}

fn is_masking(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "hash" | "n_unique" | "count" | "len" | "null_count" | "approx_n_unique"
    )
}
