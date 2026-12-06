use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::{ExprId, ExprNode, NamedExpr, NodeId};
use crate::model::{
    DatasetId, InputFieldDep, Transformation as Step, TransformationSubtype::*,
    TransformationType::Direct,
};
use crate::LineageError;

use super::postorder;
use super::provenance::{Columns, Provenance};

/// Expressions are scoped to a node's inputs. A shared expression ID can
/// resolve to different columns when evaluated against another input.
pub(super) struct Expressions<'a> {
    pub arena: &'a BTreeMap<ExprId, ExprNode>,
    pub columns: &'a Columns,
    pub node: NodeId,
    row_sources: &'a BTreeSet<DatasetId>,
    memo: BTreeMap<ExprId, Rc<Provenance>>,
}

impl<'a> Expressions<'a> {
    pub fn new(
        arena: &'a BTreeMap<ExprId, ExprNode>,
        columns: &'a Columns,
        row_sources: &'a BTreeSet<DatasetId>,
        node: NodeId,
    ) -> Self {
        Self {
            arena,
            columns,
            node,
            row_sources,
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
            let value = self.evaluate(expr)?;
            self.memo.insert(expr, value);
        }
        Ok(self.get(id))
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
            | Explode { expr } => vec![*expr],
            Agg { args, .. } | Function { args, .. } => args.clone(),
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
            } => std::iter::once(function)
                .chain(partition_by)
                .chain(order_by)
                .copied()
                .collect(),
            SortBy { expr, by } => std::iter::once(expr).chain(by).copied().collect(),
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
            ExprNode::Len => Provenance {
                // Row counts read the dataset's rows without reading any particular field.
                deps: self
                    .row_sources
                    .iter()
                    .map(|dataset| InputFieldDep {
                        dataset: dataset.clone(),
                        field: "*".into(),
                        transformations: vec![Step {
                            r#type: Direct,
                            subtype: Aggregation,
                            description: "len".into(),
                            masking: true,
                        }],
                    })
                    .collect(),
                ..Provenance::default()
            },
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
                self.many(args).direct(Aggregation, name, is_masking(name))
            }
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
            } => {
                let mut value = self.get(*function);
                if value
                    .deps
                    .iter()
                    .flat_map(|dep| &dep.transformations)
                    .any(|step| step.r#type == Direct && step.subtype == Identity)
                {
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
            ExprNode::Explode { expr } => self.get(*expr).direct(Transformation, "explode", false),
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
