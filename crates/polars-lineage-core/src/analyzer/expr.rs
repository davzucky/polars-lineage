use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::{ExprId, ExprNode, NamedExpr, NodeId};
use crate::model::TransformationSubtype::{Filter as FilterEffect, *};
use crate::LineageError;

use super::provenance::{Columns, Provenance};
use super::{postorder, RowSources};

#[derive(Default)]
pub(super) struct ProjectionHeight {
    pub inherits_input: bool,
    pub may_drop_rows: bool,
    pub effects: RowSources,
    // These controls are already reported on the projected value.
    pub value_controls: Provenance,
}

/// Expressions are scoped to a node's inputs. A shared expression ID can
/// resolve to different columns when evaluated against another input.
pub(super) struct Expressions<'a> {
    pub arena: &'a BTreeMap<ExprId, ExprNode>,
    pub columns: &'a Columns,
    pub node: NodeId,
    row_sources: Provenance,
    grouped: bool,
    memo: BTreeMap<ExprId, Rc<Provenance>>,
}

impl<'a> Expressions<'a> {
    pub fn new(
        arena: &'a BTreeMap<ExprId, ExprNode>,
        columns: &'a Columns,
        row_sources: Provenance,
        node: NodeId,
    ) -> Self {
        Self {
            arena,
            columns,
            node,
            row_sources,
            grouped: false,
            memo: BTreeMap::new(),
        }
    }

    pub fn grouped(mut self) -> Self {
        self.grouped = true;
        self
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
                Literal { .. } | Len | Agg { .. } | MinMaxBy { .. } => {}
                Column(_) => height.inherits_input = true,
                Window {
                    function,
                    partition_by,
                    order_by,
                    explode_mapping,
                } => {
                    height.inherits_input = true;
                    if *explode_mapping {
                        pending.push(*function);
                        height.may_drop_rows = true;
                        presence.push(self.many(partition_by).indirect(
                            crate::model::TransformationSubtype::Window,
                            "window partition",
                        ));
                        presence.push(self.many(order_by).indirect(
                            crate::model::TransformationSubtype::Window,
                            "window ordering",
                        ));
                    }
                }
                Explode {
                    expr,
                    preserves_rows,
                } => {
                    pending.push(*expr);
                    let operand = self.get(*expr).indirect(None, "explode row cardinality");
                    if *preserves_rows {
                        multiplicity.push(operand);
                    } else {
                        height.may_drop_rows = true;
                        presence.push(operand);
                    }
                }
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
                Function { name, args } => {
                    pending.extend(args);
                    if !is_elementwise(name) {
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
            ExprNode::Function { name, .. } => is_elementwise(name),
            _ => false,
        })
    }

    fn get(&self, id: ExprId) -> Provenance {
        self.memo[&id].as_ref().clone()
    }

    fn many(&self, ids: &[ExprId]) -> Provenance {
        Provenance::merge(ids.iter().map(|&id| self.get(id)))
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
            Gather { expr, idx } => vec![*expr, *idx],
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
            ExprNode::Len => self.row_sources.clone(),
            ExprNode::Alias { expr, .. } => return Ok(Rc::clone(&self.memo[expr])),
            ExprNode::BinaryExpr { left, op, right } => {
                self.many(&[*left, *right])
                    .direct(Transformation, op, false)
            }
            ExprNode::Cast { expr, dtype } => {
                self.get(*expr)
                    .direct(Transformation, &format!("cast to {dtype}"), false)
            }
            ExprNode::Function { name, args } => {
                self.many(args)
                    .direct(Transformation, name, is_masking(name))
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
                    let rows = height.inherits_input.then(|| self.row_sources.clone());
                    let mut size = Provenance::merge(
                        rows.into_iter()
                            .chain([height.effects.all(), height.value_controls]),
                    );
                    if self.grouped && !values.is_empty() {
                        // Polars also inserts implode for ordinary grouped column expressions.
                        // Their value paths already identify the rows collected into each list.
                        size = size.without_covered_row_counts(&values);
                    }
                    Provenance::merge([values, size.indirect(None, "implode list length")])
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
                ..
            } => {
                let mut value = self.get(*function);
                if value.has_identity() {
                    value = value.direct(Transformation, "window function", false);
                }
                Provenance::merge([
                    value,
                    self.many(partition_by).indirect(Window, "window partition"),
                    self.many(order_by).indirect(Window, "window ordering"),
                ])
            }
            ExprNode::Sort { expr } => self.get(*expr).direct(Transformation, "sort", false),
            ExprNode::SortBy { expr, by } => Provenance::merge([
                self.get(*expr).direct(Transformation, "sort by", false),
                self.many(by).indirect(Sort, "sort by"),
            ]),
            ExprNode::TopKBy { expr, k, by } => Provenance::merge([
                self.get(*expr).direct(
                    Transformation,
                    if by.is_empty() { "top_k" } else { "top k by" },
                    false,
                ),
                self.get(*k).indirect(Filter, "top k limit"),
                self.many(by).indirect(Sort, "top k ranking"),
            ]),
            ExprNode::Filter { input, by } => Provenance::merge([
                self.get(*input)
                    .direct(Transformation, "filter values", false),
                self.get(*by).indirect(Filter, "filter predicate"),
            ]),
            ExprNode::Gather { expr, idx } => Provenance::merge([
                self.get(*expr).direct(Transformation, "gather", false),
                self.get(*idx).indirect(Filter, "gather indices"),
            ]),
            ExprNode::Slice {
                input,
                offset,
                length,
            } => Provenance::merge([
                self.get(*input).direct(Transformation, "slice", false),
                self.many(&[*offset, *length])
                    .indirect(Filter, "slice bounds"),
            ]),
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
                let mut value = Provenance::merge(parts).direct(
                    Transformation,
                    &format!("inferred: {description}"),
                    false,
                );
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

fn is_elementwise(name: &str) -> bool {
    // Array explode and vertical string concat are decoded as dedicated expressions.
    // The other operations in these families work within each outer row.
    if let Some((namespace, _)) = name.split_once('.') {
        if matches!(
            namespace,
            "ArrayFunction" | "ListFunction" | "StringFunction" | "BinaryFunction"
        ) {
            return !matches!(
                name,
                "ArrayFunction.Explode" | "StringFunction.ConcatVertical"
            );
        }
    }
    matches!(
        name,
        "abs" | "negate" | "sign" | "sqrt" | "cbrt" | "exp" | "log" | "log1p" | "log10"
            | "floor" | "ceil" | "round" | "round_sig_figs" | "clip" | "hash"
            | "BooleanFunction.Not" | "BooleanFunction.IsNull" | "BooleanFunction.IsNotNull"
            | "BooleanFunction.IsFinite" | "BooleanFunction.IsInfinite"
            | "BooleanFunction.IsNan" | "BooleanFunction.IsNotNan"
            | "sin" | "cos" | "tan" | "arcsin" | "arccos" | "arctan" | "arctan2"
            | "sinh" | "cosh" | "tanh" | "arcsinh" | "arccosh" | "arctanh"
            | "coalesce" | "fill_null" | "sum_horizontal" | "mean_horizontal"
            | "min_horizontal" | "max_horizontal"
            | "BooleanFunction.IsBetween" | "BooleanFunction.IsIn" | "BooleanFunction.IsClose"
            | "BooleanFunction.AllHorizontal" | "BooleanFunction.AnyHorizontal"
            | "pow" | "repeat_by" | "as_list" | "as_struct" | "to_physical" | "truncate"
            // Plural ranges emit one list per broadcast element. Explode reads the list values.
            | "RangeFunction.IntRanges" | "RangeFunction.DateRanges"
            | "RangeFunction.DatetimeRanges" | "RangeFunction.TimeRanges"
            | "RangeFunction.LinearSpaces"
    )
}
