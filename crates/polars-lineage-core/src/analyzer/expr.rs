use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::{
    ExprId, ExprNode, FieldSchema, FunctionHeight, NamedExpr, NodeId, StableSortOptions,
    WindowOrderOptions,
};
use crate::model::TransformationSubtype::{Filter as FilterEffect, *};
use crate::LineageError;

use super::provenance::{
    Columns, DistinctEnds, DistinctFlags, NullPadPosition, Provenance, StructEndpoint,
    UnionNullCounts,
};
use super::{
    broadcast_height, multiplied_height, postorder, slice_height, sliced_height, CollectedHeight,
    CollectedHeights, ElementOrder, OrderEpoch, ReverseDomain, RowSources, SortDomain,
};

pub(super) const MAX_COLLECTION_SLOTS: usize = 4096;

#[derive(Clone, Default)]
pub(super) struct ProjectionHeight {
    pub(super) inherits_input: bool,
    pub(super) exact: Option<usize>,
    inherits_presence: bool,
    may_drop_rows: bool,
    changes_input_height: bool,
    order_sensitive: bool,
    has_series_literal: bool,
    has_struct_height_controls: bool,
    scopes: Vec<Rc<RowSources>>,
    uses_frame_rows: bool,
    materializes_padding: bool,
    pub effects: RowSources,
    // These controls are already reported on the projected value.
    pub value_controls: Provenance,
    // A sibling's scalar exploded window can vary the row count without
    // removing its last row when the input is nonempty.
    sibling_counts: Option<(Provenance, Provenance)>,
    derived_height: Option<Provenance>,
}

impl ProjectionHeight {
    fn is_fixed(&self) -> bool {
        !self.inherits_input
            && !self.inherits_presence
            && !self.may_drop_rows
            && self.effects.presence.is_empty()
            && self.effects.multiplicity.is_empty()
    }

    pub(super) fn preserves_input_height(&self) -> bool {
        self.inherits_input
            && !self.may_drop_rows
            && !self.changes_input_height
            && !self.has_series_literal
            && !self.has_struct_height_controls
            && self.effects.presence.is_empty()
            && self.effects.multiplicity.is_empty()
            && self.value_controls.is_empty()
    }

    pub(super) fn sibling_height(&self) -> Option<(Provenance, Provenance)> {
        let (presence, multiplicity) = self.sibling_counts.as_ref().map_or(
            (&self.effects.presence, &self.effects.multiplicity),
            |(a, b)| (a, b),
        );
        let presence = Provenance::merge([presence.clone(), self.value_controls.clone()]);
        (!presence.is_empty() || !multiplicity.is_empty()).then(|| (presence, multiplicity.clone()))
    }

    fn ignores_input_multiplicity(&self) -> bool {
        !self.inherits_input && !self.may_drop_rows && self.effects.multiplicity.is_empty()
    }

    pub fn rows(&self, input: &RowSources) -> RowSources {
        let mut rows = if self.inherits_input && !self.uses_frame_rows && self.scopes.is_empty() {
            input.height_scope()
        } else if self.inherits_input {
            input.frame_scope()
        } else if self.has_series_literal {
            RowSources {
                position_epochs: input.position_epochs.clone(),
                ..input.positional_scope()
            }
        } else if self.inherits_presence {
            RowSources {
                presence: input.presence.clone(),
                height: input
                    .height
                    .as_ref()
                    .map(|(presence, _)| (presence.clone(), Provenance::default())),
                ..RowSources::default()
            }
        } else {
            RowSources::default()
        };
        let preserves_emptiness = self.inherits_input
            && !self.may_drop_rows
            && !self.has_series_literal
            && self.effects.presence.is_empty()
            && self.value_controls.is_empty();
        if !preserves_emptiness {
            rows.emptiness_deps = None;
        } else if !self.effects.multiplicity.is_empty() {
            rows.set_emptiness(rows.emptiness());
        }
        rows.materialized_padding |= self.materializes_padding;
        rows.add_presence(self.effects.presence.clone());
        rows.add_presence(self.value_controls.clone());
        rows.add_ordering(self.effects.ordering.clone());
        rows.add_multiplicity(self.effects.multiplicity.clone());
        if self.may_drop_rows {
            rows.include_multiplicity_in_presence();
        }
        if self.order_sensitive && self.may_drop_rows {
            rows.add_presence(input.ordering.clone());
        }
        if self.exact.is_some() {
            rows.clear_height();
        } else if let Some(height) = &self.derived_height {
            rows.set_height(height.clone(), Provenance::default());
        }
        rows
    }

    fn scoped_rows(&self) -> Option<RowSources> {
        if self.uses_frame_rows || !self.inherits_input {
            return None;
        }
        RowSources::combine_scopes(self.scopes.iter().map(Rc::as_ref)).map(|rows| self.rows(&rows))
    }

    fn operand_rows(&self, input: &RowSources) -> RowSources {
        self.scoped_rows().unwrap_or_else(|| self.rows(input))
    }
}

// Expression analysis records whether it ran on a nonempty group.
type ScopedExpr = (ExprId, bool);

#[derive(Clone)]
struct ListElement<'a> {
    value: Provenance,
    exact: ExactDtypes,
    dtypes: Vec<DtypeSource<'a>>,
    struct_fields: Option<StructLayout<'a>>,
}

type ExactDtypes = Vec<BTreeSet<ExactDtype>>;

struct ListAggregation<'a> {
    fixed_result: bool,
    exact: ExactDtypes,
    broadcast_height: Option<Provenance>,
    element_dtypes: Vec<DtypeSource<'a>>,
    element_struct_fields: Option<StructLayout<'a>>,
}

struct WindowBody {
    height: ProjectionHeight,
    value: Provenance,
    exact: ExactDtypes,
    ordered_rows: Option<RowSources>,
    uses_order: bool,
    has_known_permutation: bool,
    row_local: bool,
    alignment: Option<RowSources>,
    group_inputs: GroupInputs,
    scatter_order: Option<ScatterOrder>,
    shift_mask: Option<i128>,
    constant_scalar: bool,
}

#[derive(Default)]
pub(super) struct GroupInputs {
    rows: Vec<Rc<RowSources>>,
    observes_membership: bool,
}

enum RowReferences {
    Scoped,
    Aligned,
    Values,
}

impl GroupInputs {
    pub(super) fn alignment(&self, keys: &[RowSources]) -> Option<Provenance> {
        let mut observes_membership = self.observes_membership;
        let mut orders = Vec::new();
        for rows in &self.rows {
            for key in keys {
                // A permutation can change group membership even if it
                // depends on no input fields, as with a literal series.
                let different_epochs = rows.epochs.keys().ne(key.epochs.keys());
                if different_epochs || rows.branch_order.keys().ne(key.branch_order.keys()) {
                    let order = RowSources::paired_order([rows.as_ref(), key]);
                    observes_membership |= different_epochs || order.is_some();
                    orders.extend(order);
                }
            }
        }
        observes_membership.then(|| Provenance::merge(orders))
    }
}

pub(super) struct GroupCollection {
    pub element: Provenance,
    pub filter: Option<Provenance>,
    pub multiset: bool,
    pub element_order: Option<ElementOrder>,
}

#[derive(Clone)]
struct StructRows {
    rows: Rc<RowSources>,
    height_controls: Option<RowSources>,
}

#[derive(Clone)]
struct StructScope<'a> {
    receiver: Provenance,
    receiver_rows: Option<Rc<RowSources>>,
    receiver_struct_rows: Option<StructRows>,
    field_dtypes: BTreeMap<String, Vec<DtypeSource<'a>>>,
    field_exact_dtypes: BTreeMap<String, ExactDtypes>,
}

impl<'a> StructScope<'a> {
    fn field_scope(&self, name: &str) -> Option<Rc<RowSources>> {
        self.receiver_rows
            .as_ref()
            .and_then(|rows| rows.member_scope(name))
            .or_else(|| self.receiver_rows.clone())
    }
}

#[derive(Clone, Default)]
struct GroupEvalSummary {
    column_paths: BTreeSet<(String, Vec<String>)>,
    rows: Vec<Rc<RowSources>>,
    uses_receiver: bool,
    observes_membership: bool,
}

struct StructEvalSummary<'a> {
    exact_height: Option<usize>,
    height: ProjectionHeight,
    field_dtypes: Option<StructLayout<'a>>,
    field_exact_dtypes: BTreeMap<String, ExactDtypes>,
    fields_complete: bool,
    group_evals: [GroupEvalSummary; 4],
    elementwise: bool,
    frame_constant_scalar: bool,
    order_independent_shape: bool,
    row_local: bool,
    uses_row_order: bool,
    has_positional_operand: bool,
    has_outer_col: bool,
}

type EnteredScope<'a> = (Box<Expressions<'a>>, Vec<ScopedExpr>, ScopedEval);

enum ScopedEval {
    ListAgg {
        expr: ExprId,
        function: ExprId,
    },
    ListEval {
        expr: ExprId,
        function: ExprId,
    },
    Window {
        expr: ExprId,
        function: ExprId,
    },
    StructEval {
        expr: ExprId,
        receiver: ExprId,
        with_fields: bool,
        has_outer_col: bool,
    },
}

struct SortRows {
    rows: Option<Rc<RowSources>>,
    height_keys: Vec<ExprId>,
    preserves_input_height: bool,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SortScope {
    epochs: Vec<OrderEpoch>,
    branches: Vec<(NodeId, Option<usize>)>,
    cartesian_sides: Vec<(NodeId, bool)>,
}

impl From<&RowSources> for SortScope {
    fn from(rows: &RowSources) -> Self {
        Self {
            epochs: rows.epochs.keys().cloned().collect(),
            branches: rows.branch_order.keys().copied().collect(),
            cartesian_sides: rows.cartesian_sides.iter().copied().collect(),
        }
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct StablePermutation {
    base: NodeId,
    group_node: Option<NodeId>,
    receiver: SortScope,
    keys: Vec<CanonicalOrderKey>,
    options: StableSortOptions,
}

type CanonicalOrderKey = (usize, Option<SortScope>);

#[derive(PartialEq, Eq)]
struct ShiftMask {
    amount: i128,
    keys: Vec<CanonicalOrderKey>,
    partitions: usize,
    order_options: Option<WindowOrderOptions>,
}

#[derive(PartialEq, Eq)]
pub(super) struct MaskIdentity {
    node: NodeId,
    grouped: bool,
    origin: MaskOrigin,
}

#[derive(PartialEq, Eq)]
enum MaskOrigin {
    Expression(ExprId),
    Shift(ShiftMask),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ExactDtype {
    Integer,
    Float,
    Summable,
    Ordered,
    ScalarOrder,
    TieSafeOrder,
}

#[derive(Clone, Copy)]
enum DtypeSource<'a> {
    Expr(ExprId),
    Field(&'a FieldSchema),
    Display(&'a str),
}

type StructLayout<'a> = Vec<(String, Vec<DtypeSource<'a>>)>;

enum StructSortSource {
    Inline { sorted: ExprId, receiver: ExprId },
    Projected(StructEndpoint),
}

struct StructSort<'a> {
    source: StructSortSource,
    path: Vec<&'a str>,
}

impl StructSort<'_> {
    fn extracts_field(&self) -> bool {
        !self.path.is_empty()
            || matches!(&self.source, StructSortSource::Projected(p) if p.extracted_field)
    }
}

struct StructRank<'a> {
    scope: Option<Rc<RowSources>>,
    preceding: &'a [Rc<RowSources>],
    prefix: Provenance,
    full_order: Provenance,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum WindowBodyOrder {
    Scalar,
    Rows(Vec<OrderEpoch>),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ExplodedWindowPermutation {
    node: NodeId,
    grouped: bool,
    partitions: Vec<CanonicalOrderKey>,
    order_by: Vec<CanonicalOrderKey>,
    order_options: Option<WindowOrderOptions>,
    frame: SortScope,
    body_order: WindowBodyOrder,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum ScatterOrder {
    Reversed(Rc<SortScope>),
    Sorted { descending: bool, nulls_last: bool },
    StableSort(usize),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ScatteredWindowPermutation {
    domain: ReverseDomain,
    partitions: Vec<CanonicalOrderKey>,
    order: ScatterOrder,
}

#[derive(Default)]
pub(super) struct SortInterner {
    permutations: BTreeMap<StablePermutation, usize>,
    shapes: BTreeMap<(Option<NodeId>, ExprNode), usize>,
}

/// Expressions are scoped to a node's inputs. A shared expression ID can
/// resolve to different columns when evaluated against another input.
pub(super) struct Expressions<'a> {
    pub arena: &'a BTreeMap<ExprId, ExprNode>,
    pub columns: &'a Columns,
    pub input_projection: &'a [crate::ir::NamedExpr],
    schema: &'a [crate::ir::FieldSchema],
    pub node: NodeId,
    row_sources: Cow<'a, RowSources>,
    row_layout: NodeId,
    input_height: Option<usize>,
    input_nonempty: bool,
    collected_heights: Option<&'a CollectedHeights>,
    exact_heights: BTreeMap<ScopedExpr, Option<usize>>,
    integer_dtypes: BTreeMap<ExprId, &'a str>,
    element: Option<ListElement<'a>>,
    struct_scope: Option<Rc<StructScope<'a>>>,
    nonempty_group: bool,
    scoped_rows: bool,
    window_heights: BTreeMap<ScopedExpr, ProjectionHeight>,
    window_exact: BTreeMap<ScopedExpr, ExactDtypes>,
    window_rows: BTreeMap<ScopedExpr, Rc<RowSources>>,
    list_aggregations: BTreeMap<ScopedExpr, ListAggregation<'a>>,
    struct_evals: BTreeMap<ScopedExpr, StructEvalSummary<'a>>,
    struct_rows: BTreeMap<ScopedExpr, StructRows>,
    distinct_rows: BTreeMap<ScopedExpr, (Provenance, bool, bool)>,
    memo: BTreeMap<ScopedExpr, Rc<Provenance>>,
    sort_rows: BTreeMap<ScopedExpr, SortRows>,
    permutation_rows: BTreeMap<ScopedExpr, Rc<RowSources>>,
    sort_domain: &'a SortDomain,
    sort_interner: &'a RefCell<SortInterner>,
    canonical_keys: BTreeMap<ExprId, Option<usize>>,
}

impl<'a> Expressions<'a> {
    pub fn new(
        arena: &'a BTreeMap<ExprId, ExprNode>,
        columns: &'a Columns,
        schema: &'a [crate::ir::FieldSchema],
        row_sources: &'a RowSources,
        node: NodeId,
        sort_domain: &'a SortDomain,
        sort_interner: &'a RefCell<SortInterner>,
    ) -> Self {
        Self::with_rows(
            arena,
            columns,
            schema,
            Cow::Borrowed(row_sources),
            node,
            sort_domain,
            sort_interner,
        )
    }

    fn with_rows(
        arena: &'a BTreeMap<ExprId, ExprNode>,
        columns: &'a Columns,
        schema: &'a [FieldSchema],
        row_sources: Cow<'a, RowSources>,
        node: NodeId,
        sort_domain: &'a SortDomain,
        sort_interner: &'a RefCell<SortInterner>,
    ) -> Self {
        Self {
            arena,
            columns,
            schema,
            node,
            row_sources,
            input_projection: &[],
            row_layout: node,
            input_height: None,
            input_nonempty: false,
            collected_heights: None,
            exact_heights: BTreeMap::new(),
            integer_dtypes: BTreeMap::new(),
            element: None,
            struct_scope: None,
            nonempty_group: false,
            scoped_rows: false,
            window_heights: BTreeMap::new(),
            window_exact: BTreeMap::new(),
            window_rows: BTreeMap::new(),
            list_aggregations: BTreeMap::new(),
            struct_evals: BTreeMap::new(),
            struct_rows: BTreeMap::new(),
            distinct_rows: BTreeMap::new(),
            memo: BTreeMap::new(),
            sort_rows: BTreeMap::new(),
            permutation_rows: BTreeMap::new(),
            sort_domain,
            sort_interner,
            canonical_keys: BTreeMap::new(),
        }
    }

    pub fn with_input_height(mut self, height: Option<usize>, nonempty: bool) -> Self {
        self.input_height = height;
        self.input_nonempty = nonempty;
        self
    }

    pub fn with_row_layout(mut self, layout: NodeId) -> Self {
        self.row_layout = layout;
        self
    }

    pub fn with_collected_heights(mut self, heights: &'a CollectedHeights) -> Self {
        self.collected_heights = Some(heights);
        self
    }

    fn collected_height(&self, id: ExprId) -> Option<&CollectedHeight> {
        let ExprNode::Column(name) = self.unaliased(id).ok()? else {
            return None;
        };
        self.collected_heights?.get(name)
    }

    fn exploded_collection(
        &self,
        id: ExprId,
        options: Option<(bool, bool)>,
    ) -> Option<&CollectedHeight> {
        self.collected_height(id)
            .filter(|collected| collected.can_explode(options))
    }

    pub fn set_nonempty_group(&mut self, nonempty: bool) {
        self.nonempty_group = nonempty;
        self.scoped_rows = true;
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

    pub fn referenced_rows(
        &self,
        exprs: impl IntoIterator<Item = ExprId>,
    ) -> Result<Option<RowSources>, LineageError> {
        self.collect_referenced_rows(exprs, RowReferences::Scoped)
    }

    fn collect_referenced_rows(
        &self,
        exprs: impl IntoIterator<Item = ExprId>,
        references: RowReferences,
    ) -> Result<Option<RowSources>, LineageError> {
        let mut scopes = Vec::new();
        let mut visited = BTreeSet::new();
        let mut pending: Vec<_> = exprs.into_iter().collect();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            if let (Some(scope), _) = self.inherited_scope(id)? {
                scopes.push(scope);
                continue;
            }
            match self.expression(id)? {
                ExprNode::Column(_) | ExprNode::Field(_) | ExprNode::Element
                    if matches!(references, RowReferences::Aligned) =>
                {
                    scopes.push(Rc::new(self.row_sources.frame_scope()));
                }
                ExprNode::Agg { .. }
                | ExprNode::MinMaxBy { .. }
                | ExprNode::Gather { scalar: true, .. }
                    if matches!(references, RowReferences::Values) =>
                {
                    // Reductions already recorded the rows their scalar
                    // value reads. In particular, len reads only height.
                }
                ExprNode::Opaque {
                    referenced_columns, ..
                } => {
                    scopes.extend(
                        referenced_columns
                            .iter()
                            .filter_map(|name| self.row_sources.column_rows.get(name).cloned()),
                    );
                }
                _ => pending.extend(self.children(id)?),
            }
        }
        Ok(RowSources::combine_scopes(scopes.iter().map(Rc::as_ref)))
    }

    fn inherited_scope(
        &self,
        id: ExprId,
    ) -> Result<(Option<Rc<RowSources>>, Option<&StructRows>), LineageError> {
        self.inherited_scope_in(id, &self.row_sources)
    }

    fn inherited_scope_in(
        &self,
        mut id: ExprId,
        input_rows: &RowSources,
    ) -> Result<(Option<Rc<RowSources>>, Option<&StructRows>), LineageError> {
        let mut visited = BTreeSet::new();
        let mut members = Vec::new();
        let (mut scope, structure) = loop {
            if !visited.insert(id) {
                return Err(LineageError::ExpressionCycle(id));
            }
            if let Some(rows) = self.permutation_rows.get(&(id, self.nonempty_group)) {
                break (Some(Rc::clone(rows)), None);
            }
            match self.expression(id)? {
                ExprNode::Alias { expr, .. }
                | ExprNode::Inferred { expr, .. }
                | ExprNode::Cast { expr, .. } => id = *expr,
                ExprNode::Column(name) => break (input_rows.column_rows.get(name).cloned(), None),
                ExprNode::Field(name) => {
                    break match self.struct_scope.as_ref() {
                        Some(scope) => {
                            (scope.field_scope(name), scope.receiver_struct_rows.as_ref())
                        }
                        None => (None, None),
                    };
                }
                ExprNode::StructField { expr, name } => {
                    members.push(name);
                    id = *expr;
                }
                ExprNode::Sort { .. } | ExprNode::SortBy { .. } => {
                    break (
                        self.sort_rows
                            .get(&(id, self.nonempty_group))
                            .and_then(|sort| sort.rows.clone()),
                        None,
                    );
                }
                ExprNode::Window {
                    explode_mapping: false,
                    ..
                } => {
                    break (
                        self.window_rows.get(&(id, self.nonempty_group)).cloned(),
                        None,
                    );
                }
                ExprNode::Struct { .. } | ExprNode::StructEval { .. } => {
                    break self
                        .struct_rows
                        .get(&(id, self.nonempty_group))
                        .map_or((None, None), |structure| {
                            (Some(Rc::clone(&structure.rows)), Some(structure))
                        })
                }
                _ => break (None, None),
            }
        };
        for name in members.into_iter().rev() {
            scope = scope.and_then(|rows| rows.member_scope(name));
        }
        Ok((scope, structure))
    }

    pub fn projected_rows(&self, id: ExprId) -> Result<Option<RowSources>, LineageError> {
        self.projection_scope(id, false)
    }

    pub fn alignment_scope(&self, id: ExprId) -> Result<Option<RowSources>, LineageError> {
        self.projection_scope(id, true)
    }

    fn projection_scope(
        &self,
        id: ExprId,
        include_frame: bool,
    ) -> Result<Option<RowSources>, LineageError> {
        if let (Some(scope), _) = self.inherited_scope(id)? {
            return Ok(Some(scope.as_ref().clone()));
        }
        let height = self.projection_height([id])?;
        if !height.inherits_input
            && (height.has_series_literal || self.has_positional_operand(id)?)
        {
            let mut rows = height.rows(&self.row_sources);
            let position = self.row_sources.positional_scope();
            rows.epochs = position.epochs;
            rows.epochs.extend(height.effects.epochs);
            rows.branch_order = position.branch_order;
            return Ok(Some(rows));
        }
        let mut rows = height.scoped_rows().or_else(|| {
            (include_frame && height.inherits_input).then(|| height.rows(&self.row_sources))
        });
        if let Some(keys) = self.window_rows.get(&(id, self.nonempty_group)) {
            let rows = rows.get_or_insert_with(|| height.rows(&self.row_sources));
            rows.epochs.clone_from(&keys.epochs);
            rows.branch_order.clone_from(&keys.branch_order);
        }
        if !height.effects.epochs.is_empty() {
            let scope = rows.get_or_insert_with(|| height.rows(&self.row_sources));
            scope.epochs.extend(height.effects.epochs);
        }
        if let Some(scope) = &mut rows {
            if !scope.cartesian_sides.is_empty()
                && (height.has_series_literal || !self.permutation_equivariant([id])?)
            {
                // Positional values are computed over the joined rows.
                scope.clear_cartesian_sides();
                scope
                    .epochs
                    .extend(self.row_sources.position_epochs.clone());
            }
        }
        Ok(rows)
    }

    fn permutation_identity(rows: &RowSources) -> Option<Rc<SortScope>> {
        // Self-sorts of different values can share a positional epoch without
        // applying the same permutation to their original rows.
        let mut canonical = false;
        for epoch in rows.epochs.keys() {
            match epoch {
                OrderEpoch::StableExprSort(_) | OrderEpoch::Reversed(..) => canonical = true,
                OrderEpoch::IndependentSeries { .. } | OrderEpoch::ExprPermutation(..) => {
                    return None;
                }
                _ => {}
            }
        }
        canonical.then(|| Rc::new(SortScope::from(rows)))
    }

    fn struct_rows(&self, id: ExprId, fields: &[NamedExpr]) -> Result<StructRows, LineageError> {
        let height = self.projection_height([id])?;
        let mut rows = height.operand_rows(&self.row_sources);
        let mut members = Vec::new();
        let mut height_controls = Vec::new();
        let mut multiplicity = Vec::new();
        for field in fields {
            let height = self.projection_height([field.expr])?;
            let scope = self.alignment_scope(field.expr)?;
            if !height.preserves_input_height() && !height.is_fixed() {
                let controls = height.operand_rows(&self.row_sources);
                height_controls.push(controls.presence);
                multiplicity.push(controls.multiplicity);
            }
            members.push((field.output_name.clone(), scope));
        }
        // A common member permutation also permutes the complete struct.
        // Different permutations belong to their respective members.
        let mut scopes = members.iter().filter_map(|(_, scope)| scope.as_ref());
        let common = scopes.next().filter(|first| {
            let first = SortScope::from(*first);
            scopes.all(|scope| SortScope::from(scope) == first)
        });
        if let Some(scope) =
            common.or_else(|| height.preserves_input_height().then_some(&self.row_sources))
        {
            rows.epochs.clone_from(&scope.epochs);
            rows.cartesian_sides.clone_from(&scope.cartesian_sides);
            rows.branch_order.clone_from(&scope.branch_order);
        }
        let height_controls = Provenance::merge(height_controls);
        let multiplicity = Provenance::merge(multiplicity);
        for (name, scope) in members {
            if scope.is_some() || !height_controls.is_empty() || !multiplicity.is_empty() {
                let mut scope = scope.unwrap_or_else(|| rows.frame_scope());
                scope.add_presence(height_controls.clone());
                scope.add_multiplicity(multiplicity.clone());
                rows.column_rows.insert(name, Rc::new(scope));
            }
        }
        let height_controls =
            (!height.preserves_input_height() && !height.is_fixed()).then_some(RowSources {
                presence: height_controls,
                multiplicity,
                ..RowSources::default()
            });
        Ok(StructRows {
            rows: Rc::new(rows),
            height_controls,
        })
    }

    fn evaluation_order(&self, id: ExprId) -> Result<Vec<ScopedExpr>, LineageError> {
        self.evaluation_order_many([id])
    }

    fn evaluation_order_many(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
    ) -> Result<Vec<ScopedExpr>, LineageError> {
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        for root in roots {
            let chunk = postorder(
                (root, self.nonempty_group),
                |id| self.memo.contains_key(&id) || seen.contains(&id),
                |(id, grouped)| {
                    if let ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } =
                        self.expression(id)?
                    {
                        return Ok(vec![(*input, grouped)]);
                    }
                    if let ExprNode::StructEval { expr, .. } = self.expression(id)? {
                        return Ok(vec![(*expr, grouped)]);
                    }
                    let children = self.children(id)?;
                    let skip_body =
                        usize::from(matches!(self.expression(id)?, ExprNode::Window { .. }));
                    Ok(children
                        .into_iter()
                        .skip(skip_body)
                        .map(|child| (child, grouped))
                        .collect())
                },
                |(id, _)| LineageError::ExpressionCycle(id),
            )?;
            for item in chunk {
                if seen.insert(item) {
                    out.push(item);
                }
            }
        }
        Ok(out)
    }

    fn references_outer_column(&self, evaluation: &[NamedExpr]) -> Result<bool, LineageError> {
        let mut pending: Vec<ExprId> = evaluation.iter().map(|e| e.expr).collect();
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            match self.expression(id)? {
                ExprNode::Column(_) | ExprNode::Opaque { .. } => return Ok(true),
                ExprNode::Field(_) | ExprNode::Element => {}
                _ => pending.extend(self.children(id)?),
            }
        }
        Ok(false)
    }

    fn struct_eval_scope(
        &self,
        receiver_expr: ExprId,
        has_outer_col: bool,
    ) -> Result<(RowSources, Option<usize>, StructScope<'a>), LineageError> {
        let receiver = self.get(receiver_expr);
        let receiver_exact = self.exact_height(receiver_expr);
        let receiver_height = self.projection_height([receiver_expr])?;
        let (inherited_rows, inherited_struct_rows) = self.inherited_scope(receiver_expr)?;
        let receiver_rows = inherited_rows.or(self.alignment_scope(receiver_expr)?.map(Rc::new));
        let mut field_dtypes = BTreeMap::new();
        let mut field_exact_dtypes = BTreeMap::new();
        if let Some(layout) = self.struct_dtype_fields(vec![DtypeSource::Expr(receiver_expr)]) {
            for (name, sources) in layout {
                let mut resolved_exact: Option<ExactDtypes> = None;
                for source in &sources {
                    let exact = match source {
                        DtypeSource::Expr(e) => self.exact_dtypes_with_float(*e, 0),
                        DtypeSource::Field(f) => field_exact_dtypes_vec(f),
                        DtypeSource::Display(d) => display_exact_dtypes_vec(d),
                    };
                    resolved_exact = Some(match resolved_exact {
                        None => exact,
                        Some(prev) => intersect_exact_dtypes(prev, exact),
                    });
                }
                field_exact_dtypes.insert(name.clone(), resolved_exact.unwrap_or_default());
                // Keep only scope-independent sources (or Expr when not nested in a struct_scope).
                let safe_sources: Vec<_> = sources
                    .into_iter()
                    .filter(|s| self.struct_scope.is_none() || !matches!(s, DtypeSource::Expr(_)))
                    .collect();
                if !safe_sources.is_empty() {
                    field_dtypes.insert(name, safe_sources);
                }
            }
        }
        if let Ok(unaliased) = self.unaliased_id(receiver_expr) {
            if let Some(summary) = self.struct_evals.get(&(unaliased, self.nonempty_group)) {
                for (name, exact) in &summary.field_exact_dtypes {
                    field_exact_dtypes
                        .entry(name.clone())
                        .or_insert_with(|| exact.clone());
                }
            }
        }
        let (rows, input_height) = if has_outer_col {
            let input_height = broadcast_height([receiver_exact, self.input_height]);
            let mut rows = self.row_sources.as_ref().clone();
            if !receiver_height.preserves_input_height() && receiver_exact != Some(1) {
                let recv_rows = receiver_height.operand_rows(&self.row_sources);
                rows.add_presence(recv_rows.presence);
                rows.add_multiplicity(recv_rows.multiplicity);
            }
            if input_height.is_some() && receiver_height.is_fixed() && self.input_height.is_some() {
                rows.clear_height();
            }
            (rows, input_height)
        } else {
            let mut rows = receiver_height.operand_rows(&self.row_sources);
            if let Some(scope) = &receiver_rows {
                if rows.ordering.is_empty() {
                    rows.ordering.clone_from(&scope.ordering);
                }
            }
            if receiver_exact.is_some() && receiver_height.is_fixed() {
                rows.clear_height();
            }
            (rows, receiver_exact)
        };
        let scope = StructScope {
            receiver,
            receiver_rows,
            receiver_struct_rows: inherited_struct_rows.cloned(),
            field_dtypes,
            field_exact_dtypes,
        };
        Ok((rows, input_height, scope))
    }

    fn finish_struct_eval(
        &mut self,
        id: ExprId,
        receiver_expr: ExprId,
        with_fields: bool,
        has_outer_col: bool,
        inner: Expressions<'a>,
    ) -> Result<(), LineageError> {
        let ExprNode::StructEval { evaluation, .. } = self.expression(id)? else {
            unreachable!();
        };
        let receiver = self.get(receiver_expr);
        let receiver_exact = self.exact_height(receiver_expr);
        let receiver_height = self.projection_height([receiver_expr])?;
        let inner_height = inner.projection_height(evaluation.iter().map(|e| e.expr))?;
        let exact_height = broadcast_height(
            std::iter::once(receiver_exact)
                .chain(has_outer_col.then_some(self.input_height))
                .chain(evaluation.iter().map(|e| inner.exact_height(e.expr))),
        );

        let mut height = receiver_height.clone();
        height.exact = exact_height;
        if has_outer_col {
            height.inherits_input = true;
            height.uses_frame_rows |= inner_height.uses_frame_rows;
        }
        height.inherits_presence |= inner_height.inherits_presence
            && (has_outer_col
                || receiver_height.inherits_input
                || receiver_height.inherits_presence);
        height.has_series_literal |= inner_height.has_series_literal;
        height.may_drop_rows |= inner_height.may_drop_rows;
        height.changes_input_height |= inner_height.changes_input_height;
        height.order_sensitive |= inner_height.order_sensitive;
        height.materializes_padding |= inner_height.materializes_padding;
        height.has_struct_height_controls |= inner_height.has_struct_height_controls;
        height.scopes.extend(inner_height.scopes.iter().cloned());
        if has_outer_col || !receiver_height.is_fixed() || !inner_height.is_fixed() {
            if height.sibling_counts.is_some() || inner_height.sibling_counts.is_some() {
                let (lp, lm) = height.sibling_counts.take().unwrap_or_else(|| {
                    (
                        height.effects.presence.clone(),
                        height.effects.multiplicity.clone(),
                    )
                });
                let (rp, rm) = inner_height.sibling_counts.as_ref().map_or_else(
                    || {
                        (
                            inner_height.effects.presence.clone(),
                            inner_height.effects.multiplicity.clone(),
                        )
                    },
                    |(p, m)| (p.clone(), m.clone()),
                );
                height.sibling_counts =
                    Some((Provenance::merge([lp, rp]), Provenance::merge([lm, rm])));
            }
            height.effects.presence = Provenance::merge([
                height.effects.presence,
                inner_height.effects.presence.clone(),
            ]);
            height.effects.multiplicity = Provenance::merge([
                height.effects.multiplicity,
                inner_height.effects.multiplicity.clone(),
            ]);
            height.effects.ordering = Provenance::merge([
                height.effects.ordering,
                inner_height.effects.ordering.clone(),
            ]);
            height
                .effects
                .epochs
                .extend(inner_height.effects.epochs.clone());
            height.value_controls =
                Provenance::merge([height.value_controls, inner_height.value_controls.clone()]);
        }

        // Build StructRows when alignment or variable height needs per-member tracking.
        let (recv_inherited_rows, _) = self.inherited_scope(receiver_expr)?;
        let recv_scope = recv_inherited_rows.or(self.alignment_scope(receiver_expr)?.map(Rc::new));
        if (!height.is_fixed() || height.has_series_literal)
            && (!height.preserves_input_height()
                || self.tracks_alignment()
                || inner.tracks_alignment()
                || recv_scope.is_some())
        {
            let mut rows = height.operand_rows(&self.row_sources);
            let mut member_scopes: BTreeMap<String, Option<RowSources>> = BTreeMap::new();
            if with_fields {
                if let Some(members) = &receiver.members {
                    for name in members.keys() {
                        let scope = recv_scope
                            .as_ref()
                            .and_then(|r| r.member_scope(name))
                            .or_else(|| recv_scope.clone())
                            .map(|r| r.as_ref().clone());
                        member_scopes.insert(name.clone(), scope);
                    }
                }
            }
            let mut height_controls = Vec::new();
            let mut multiplicity = Vec::new();
            for field in evaluation {
                let fh = inner.projection_height([field.expr])?;
                let scope = inner.alignment_scope(field.expr)?;
                if !fh.preserves_input_height() && !fh.is_fixed() {
                    let controls = fh.operand_rows(&inner.row_sources);
                    height_controls.push(controls.presence);
                    multiplicity.push(controls.multiplicity);
                }
                member_scopes.insert(field.output_name.clone(), scope);
            }
            let mut scopes = member_scopes.values().filter_map(|s| s.as_ref());
            let common = scopes.next().filter(|first| {
                let first = SortScope::from(*first);
                scopes.all(|scope| SortScope::from(scope) == first)
            });
            if let Some(scope) =
                common.or_else(|| height.preserves_input_height().then_some(&self.row_sources))
            {
                rows.epochs.clone_from(&scope.epochs);
                rows.cartesian_sides.clone_from(&scope.cartesian_sides);
                rows.branch_order.clone_from(&scope.branch_order);
            }
            let height_controls = Provenance::merge(height_controls);
            let multiplicity = Provenance::merge(multiplicity);
            for (name, scope) in member_scopes {
                if scope.is_some() || !height_controls.is_empty() || !multiplicity.is_empty() {
                    let mut scope = scope.unwrap_or_else(|| rows.frame_scope());
                    scope.add_presence(height_controls.clone());
                    scope.add_multiplicity(multiplicity.clone());
                    rows.column_rows.insert(name, Rc::new(scope));
                }
            }
            let height_controls = (!height.preserves_input_height() && !height.is_fixed())
                .then_some(RowSources {
                    presence: height_controls,
                    multiplicity,
                    ..RowSources::default()
                });
            self.struct_rows.insert(
                (id, self.nonempty_group),
                StructRows {
                    rows: Rc::new(rows),
                    height_controls,
                },
            );
        }

        // Field dtypes and exact dtypes for downstream StructField consumers.
        let mut field_exact_dtypes = BTreeMap::new();
        let mut layout_map: Vec<(String, Vec<DtypeSource<'a>>)> = Vec::new();
        let mut layout_complete = true;
        let mut fields_complete = true;
        if with_fields {
            if let Some(scope) = &inner.struct_scope {
                field_exact_dtypes = scope.field_exact_dtypes.clone();
            }
            if let Some(base) = self.struct_dtype_fields(vec![DtypeSource::Expr(receiver_expr)]) {
                layout_map = base;
            } else {
                layout_complete = false;
                fields_complete = false;
            }
        }
        for field in evaluation {
            let exact = inner.exact_dtypes_with_float(field.expr, 0);
            field_exact_dtypes.insert(field.output_name.clone(), exact);
            let sources = inner
                .dtype_sources(vec![DtypeSource::Expr(field.expr)], inner.nonempty_group)
                .map(|srcs| {
                    srcs.into_iter()
                        .filter(|s| !matches!(s, DtypeSource::Expr(_)))
                        .collect::<Vec<_>>()
                })
                .filter(|srcs| !srcs.is_empty());
            if let Some(sources) = sources {
                if let Some(existing) = layout_map
                    .iter_mut()
                    .find(|(name, _)| name == &field.output_name)
                {
                    existing.1 = sources;
                } else {
                    layout_map.push((field.output_name.clone(), sources));
                }
            } else {
                layout_map.retain(|(name, _)| name != &field.output_name);
                layout_complete = false;
            }
        }
        let field_dtypes = (layout_complete && !layout_map.is_empty()).then_some(layout_map);

        // Compute behavioral summaries inside inner while inner's memo is live.
        let eval_ids: Vec<ExprId> = evaluation.iter().map(|e| e.expr).collect();
        let group_evals = [
            inner.summarize_group_inputs(&eval_ids, false, false)?,
            inner.summarize_group_inputs(&eval_ids, false, true)?,
            inner.summarize_group_inputs(&eval_ids, true, false)?,
            inner.summarize_group_inputs(&eval_ids, true, true)?,
        ];
        let elementwise = inner.evaluated_elementwise()?;
        let frame_constant_scalar = !has_outer_col
            && self.is_frame_constant_scalar(receiver_expr)?
            && eval_ids
                .iter()
                .all(|&e| inner.is_frame_constant_scalar(e).unwrap_or(false));
        let order_independent_shape =
            inner.order_independent_shape(eval_ids.iter().copied(), false)?;
        let row_local = eval_ids
            .iter()
            .all(|&e| inner.window_body_is_row_local(e).unwrap_or(false));
        let mut uses_row_order = false;
        let mut has_positional_operand = false;
        for &e in &eval_ids {
            if inner.uses_row_order(e)? {
                uses_row_order = true;
            }
            if inner.has_positional_operand(e)? {
                has_positional_operand = true;
            }
        }

        // Build output Provenance.
        let mut value = if receiver.outer_all_null {
            let mut members = Columns::new();
            if with_fields {
                if let Some(base) = &receiver.members {
                    for name in base.keys() {
                        members.insert(name.clone(), Provenance::all_null());
                    }
                }
            }
            for field in evaluation {
                members.insert(field.output_name.clone(), Provenance::all_null());
            }
            let mut out = Provenance::from_members(members);
            out.outer_non_null = false;
            out.outer_all_null = true;
            out.inferred = receiver.inferred;
            out.struct_container_inferred = receiver.struct_container_inferred;
            out
        } else {
            let explicit_outer_nulls = receiver.struct_outer_null_mask();

            let mut members = if with_fields {
                receiver.members.as_deref().cloned().unwrap_or_default()
            } else {
                Columns::new()
            };
            for field in evaluation {
                let mut val = inner.get(field.expr).project_value("StructEval");
                val.is_frame_constant_scalar = receiver.outer_non_null
                    && matches!(
                        inner.unaliased(field.expr)?,
                        ExprNode::Literal {
                            is_series: false,
                            ..
                        }
                    );
                let eval_scope = inner.alignment_scope(field.expr)?;
                if let Some(order) = &mut val.row_order {
                    if let Some(rows) = &eval_scope {
                        Rc::make_mut(order).order_identity = Self::permutation_identity(rows);
                    }
                }
                if let Some(outer_mask) = &explicit_outer_nulls {
                    let mask = if !inner.is_frame_constant_scalar(field.expr)?
                        && !val.outer_all_null
                    {
                        if let (Some(recv_rows), Some(eval_rows)) =
                            (recv_scope.as_deref(), eval_scope.as_ref())
                        {
                            let alignment =
                                Self::paired_scope_control(&[recv_rows.clone(), eval_rows.clone()]);
                            if alignment.is_empty() {
                                outer_mask.clone()
                            } else {
                                outer_mask.clone().with_control(&alignment)
                            }
                        } else {
                            outer_mask.clone()
                        }
                    } else {
                        outer_mask.clone()
                    };
                    val = val.nullable_selection(&mask);
                    val.zero_or_one = None;
                    val.is_frame_constant_scalar = false;
                }
                members.insert(field.output_name.clone(), val);
            }

            let mut out = Provenance::from_members(members);
            if with_fields {
                if receiver.members.is_none() {
                    let mut fallback = receiver.clone();
                    fallback.outer_non_null = false;
                    fallback.inferred |= !receiver.is_empty() || receiver.has_deferred_nulls();
                    out.inferred |= fallback.inferred;
                    out.struct_container_inferred |= fallback.inferred;
                    out.with_value_control(receiver.value_paths());
                    out.opaque_members = Some(Rc::new(fallback));
                } else if let Some(opaque) = &receiver.opaque_members {
                    out.inferred |= opaque.inferred;
                    out.with_value_control(opaque.value_paths());
                    out.opaque_members = Some(Rc::clone(opaque));
                }
            }
            out = out.apply_container_validity(&receiver);

            // Pairing control across evaluation items and (for with_fields) receiver fields.
            if eval_ids.len() > 1 {
                let control = inner.paired_control(eval_ids.iter().copied(), false)?;
                out.with_value_control(control);
            }
            if with_fields && !eval_ids.is_empty() {
                if let Some(recv_rows) = &recv_scope {
                    let mut scopes = vec![recv_rows.as_ref().clone()];
                    for &e in &eval_ids {
                        if let Some(s) = inner.alignment_scope(e)? {
                            scopes.push(s);
                        }
                    }
                    if scopes.len() > 1 {
                        let control = Self::paired_scope_control(&scopes);
                        if !control.is_empty() {
                            out.with_value_control(control);
                        }
                    }
                }
            }
            out
        };

        let key = (id, self.nonempty_group);
        self.struct_evals.insert(
            key,
            StructEvalSummary {
                exact_height,
                height,
                field_dtypes,
                field_exact_dtypes,
                fields_complete,
                group_evals,
                elementwise,
                frame_constant_scalar,
                order_independent_shape,
                row_local,
                uses_row_order,
                has_positional_operand,
                has_outer_col,
            },
        );
        self.exact_heights.insert(key, exact_height);
        if value.has_positional_null_mask && value.mask_identity.is_none() && !self.scoped_rows {
            value.mask_identity = Some(Rc::new(MaskIdentity {
                node: self.node,
                grouped: self.nonempty_group,
                origin: MaskOrigin::Expression(id),
            }));
        }
        self.memo.insert(key, Rc::new(value));
        self.record_alignment(id)?;
        Ok(())
    }

    fn enter_scoped_eval(&self, expr: ExprId) -> Result<Option<EnteredScope<'a>>, LineageError> {
        match self.expression(expr)? {
            ExprNode::ListAgg { input, function } | ExprNode::ListEval { input, function } => {
                let is_eval = matches!(self.expression(expr)?, ExprNode::ListEval { .. });
                let (input, function) = (*input, *function);
                let (rows, element) = self.list_agg_scope(expr, input);
                let mut inner = Box::new(Self::with_rows(
                    self.arena,
                    self.columns,
                    self.schema,
                    Cow::Owned(rows),
                    self.node,
                    self.sort_domain,
                    self.sort_interner,
                ));
                inner.element = element;
                inner.scoped_rows = true;
                inner.nonempty_group = false;
                let inner_order = inner.evaluation_order(function)?;
                let scope = if is_eval {
                    ScopedEval::ListEval { expr, function }
                } else {
                    ScopedEval::ListAgg { expr, function }
                };
                Ok(Some((inner, inner_order, scope)))
            }
            ExprNode::Window {
                function, rolling, ..
            } => {
                let (function, rolling) = (*function, *rolling);
                let rows = self.window_scope(expr, function)?;
                let mut inner = Box::new(Self::with_rows(
                    self.arena,
                    self.columns,
                    self.schema,
                    Cow::Owned(rows),
                    self.node,
                    self.sort_domain,
                    self.sort_interner,
                ));
                inner.element = self.element.clone();
                inner.struct_scope = self.struct_scope.clone();
                inner.scoped_rows = true;
                inner.nonempty_group = !rolling;
                let inner_order = inner.evaluation_order(function)?;
                Ok(Some((
                    inner,
                    inner_order,
                    ScopedEval::Window { expr, function },
                )))
            }
            ExprNode::StructEval {
                expr: receiver,
                evaluation,
                with_fields,
            } => {
                let (receiver, with_fields) = (*receiver, *with_fields);
                let eval_roots: Vec<ExprId> = evaluation.iter().map(|e| e.expr).collect();
                let has_outer_col = self.references_outer_column(evaluation)?;
                let receiver_exact = self.exact_height(receiver);
                let receiver_height = self.projection_height([receiver])?;
                let preserves_nonempty = receiver_exact.is_some_and(|n| n > 0)
                    || (receiver_exact != Some(0) && receiver_height.preserves_input_height());
                let effective_preserves = if has_outer_col {
                    receiver_exact == Some(1) || preserves_nonempty
                } else {
                    preserves_nonempty
                };
                let (rows, input_height, scope) =
                    self.struct_eval_scope(receiver, has_outer_col)?;
                let mut inner = Box::new(Self::with_rows(
                    self.arena,
                    self.columns,
                    self.schema,
                    Cow::Owned(rows),
                    self.node,
                    self.sort_domain,
                    self.sort_interner,
                ));
                inner.input_projection = self.input_projection;
                inner.row_layout = self.row_layout;
                inner.input_height = input_height;
                inner.input_nonempty = if input_height.is_some_and(|n| n > 0) {
                    true
                } else if effective_preserves {
                    self.input_nonempty
                } else {
                    false
                };
                inner.collected_heights = self.collected_heights;
                inner.element = self.element.clone();
                inner.struct_scope = Some(Rc::new(scope));
                inner.scoped_rows = self.scoped_rows;
                inner.nonempty_group = effective_preserves && self.nonempty_group;
                let inner_order = inner.evaluation_order_many(eval_roots)?;
                Ok(Some((
                    inner,
                    inner_order,
                    ScopedEval::StructEval {
                        expr,
                        receiver,
                        with_fields,
                        has_outer_col,
                    },
                )))
            }
            _ => Ok(None),
        }
    }

    fn exit_scoped_eval(
        &mut self,
        scope: ScopedEval,
        mut inner: Box<Self>,
    ) -> Result<ExprId, LineageError> {
        match scope {
            ScopedEval::ListAgg { expr, function } => {
                let ExprNode::ListAgg { input, .. } = *self.expression(expr)? else {
                    unreachable!();
                };
                let receiver = self.get(input);
                let (general, mut aggregation) =
                    inner.list_agg_result(function, receiver.clone())?;
                let fixed = inner.fixed_list_body(function, &receiver, false)?;
                aggregation.fixed_result = fixed.is_some()
                    || (receiver.list_elements.is_some()
                        && matches!(inner.expression(function)?, ExprNode::Agg { name, args }
                        if matches!(name.as_str(), "sum" | "min" | "max" | "mean")
                        && matches!(args.as_slice(), [arg] if matches!(inner.expression(*arg)?, ExprNode::Element))));
                let value = fixed.unwrap_or(general);
                let key = (expr, self.nonempty_group);
                self.list_aggregations.insert(key, aggregation);
                self.record_exact_height(expr)?;
                self.memo.insert(key, Rc::new(value));
                self.record_alignment(expr)?;
                Ok(expr)
            }
            ScopedEval::ListEval { expr, function } => {
                let ExprNode::ListEval { input, .. } = *self.expression(expr)? else {
                    unreachable!();
                };
                let receiver = self.get(input);
                let (general, mut aggregation) =
                    inner.list_eval_result(function, receiver.clone())?;
                let fixed = inner.fixed_list_body(function, &receiver, true)?;
                aggregation.fixed_result = fixed.is_some();
                let value = fixed.unwrap_or(general);
                let key = (expr, self.nonempty_group);
                self.list_aggregations.insert(key, aggregation);
                self.record_exact_height(expr)?;
                self.memo.insert(key, Rc::new(value));
                self.record_alignment(expr)?;
                Ok(expr)
            }
            ScopedEval::Window { expr, function } => {
                let body = inner.window_body(
                    function,
                    self.has_ordered_window_scope(expr)?,
                    &self.row_sources,
                )?;
                self.record_value(expr, Some(body))?;
                Ok(expr)
            }
            ScopedEval::StructEval {
                expr,
                receiver,
                with_fields,
                has_outer_col,
            } => {
                self.finish_struct_eval(expr, receiver, with_fields, has_outer_col, *inner)?;
                Ok(expr)
            }
        }
    }

    pub fn value(&mut self, id: ExprId) -> Result<Provenance, LineageError> {
        let grouped = self.nonempty_group;
        let mut order = self.evaluation_order(id)?.into_iter();
        // Keep the outer evaluation suspended while a window, list body, or
        // struct evaluation uses local rows/fields. Expression IDs can appear in both scopes.
        let mut parents: Vec<(Box<Self>, std::vec::IntoIter<ScopedExpr>, ScopedEval)> = Vec::new();
        let mut active_scopes = BTreeSet::new();
        let result = (|| loop {
            if let Some((expr, grouped)) = order.next() {
                self.nonempty_group = grouped;
                if let Some((inner, inner_order, scope)) = self.enter_scoped_eval(expr)? {
                    if !active_scopes.insert(expr) {
                        return Err(LineageError::ExpressionCycle(expr));
                    }
                    let parent = Box::new(std::mem::replace(self, *inner));
                    parents.push((parent, order, scope));
                    order = inner_order.into_iter();
                } else {
                    self.record_value(expr, None)?;
                }
            } else if let Some((parent, remaining, scope)) = parents.pop() {
                let inner = Box::new(std::mem::replace(self, *parent));
                let expr = self.exit_scoped_eval(scope, inner)?;
                active_scopes.remove(&expr);
                order = remaining;
            } else {
                return Ok(());
            }
        })();
        if let Some((outer, ..)) = parents.into_iter().next() {
            *self = *outer;
        }
        self.nonempty_group = grouped;
        result?;
        Ok(self.get(id))
    }

    fn record_value(&mut self, expr: ExprId, body: Option<WindowBody>) -> Result<(), LineageError> {
        self.record_exact_height(expr)?;
        if let Some(dtype) = self.infer_integer_dtype(expr) {
            self.integer_dtypes.insert(expr, dtype);
        }
        let mut value = self.evaluate(expr, body)?;
        if value.has_positional_null_mask && value.mask_identity.is_none() && !self.scoped_rows {
            Rc::make_mut(&mut value).mask_identity = Some(Rc::new(MaskIdentity {
                node: self.node,
                grouped: self.nonempty_group,
                origin: MaskOrigin::Expression(expr),
            }));
        }
        self.memo.insert((expr, self.nonempty_group), value);
        self.record_alignment(expr)?;
        Ok(())
    }

    fn list_agg_scope(&self, id: ExprId, input: ExprId) -> (RowSources, Option<ListElement<'a>>) {
        let exact = self.exact_dtypes(input, 1);
        let (dtypes, struct_fields) = self.element_dtype_info(input);
        let mut value = self.get(input);
        let length = value.list_length().observe_nulls().without_row_order();
        let ordering = if value.list_order.is_empty() {
            Provenance::default()
        } else {
            value.list_order.remove(0).as_ref().clone()
        };
        let mut rows = RowSources {
            presence: length.clone(),
            ordering: ordering.clone(),
            reverse_domain: ReverseDomain::Expression(self.node, id),
            ..RowSources::default()
        };
        rows.add_epoch(
            &OrderEpoch::ScopedInput(self.node, id, self.nonempty_group),
            &ordering,
        );
        let elem_value = if let Some(elem) = value.element.take() {
            let mut elem = elem.as_ref().clone().without_row_order();
            elem.invalidate_positional_nulls();
            elem.mask_identity = None;
            elem.is_frame_constant_scalar = false;
            if elem.list_order.is_empty() && !value.list_order.is_empty() {
                elem.list_order = std::mem::take(&mut value.list_order);
            }
            if value.inferred {
                elem.mark_inferred();
            }
            elem
        } else {
            // The outer list's null mask and permutation belong to the receiver.
            // An element can be null even when every outer list is present.
            value = value
                .with_list_length(None)
                .without_row_order()
                .with_control(&length);
            value.element = None;
            value.list_elements = None;
            value.alternative_slots = None;
            value.fixed_list_len = None;
            value.max_known_len = None;
            value.shift_padding = 0;
            value.invalidate_positional_nulls();
            value.outer_non_null = false;
            value.outer_nulls = None;
            value
        };
        (
            rows,
            Some(ListElement {
                value: elem_value,
                exact,
                dtypes,
                struct_fields,
            }),
        )
    }

    fn scope_independent_dtypes(
        &self,
        sources: Vec<DtypeSource<'a>>,
    ) -> Option<Vec<DtypeSource<'a>>> {
        let resolved = self.dtype_sources(sources, self.nonempty_group)?;
        if resolved.is_empty() {
            return None;
        }
        let all_independent = resolved.iter().all(|src| match src {
            DtypeSource::Display(_) | DtypeSource::Field(_) => true,
            DtypeSource::Expr(id) => matches!(
                self.unaliased(*id),
                Ok(ExprNode::Column(_) | ExprNode::Literal { .. } | ExprNode::Cast { .. })
            ),
        });
        all_independent.then_some(resolved)
    }

    fn resolved_struct_layout(&self, root: ExprId) -> Option<StructLayout<'a>> {
        let layout = self.struct_dtype_fields(vec![DtypeSource::Expr(root)])?;
        let mut resolved = Vec::with_capacity(layout.len());
        for (name, srcs) in layout {
            let safe = self.scope_independent_dtypes(srcs)?;
            resolved.push((name, safe));
        }
        Some(resolved)
    }

    fn element_dtype_info(
        &self,
        input: ExprId,
    ) -> (Vec<DtypeSource<'a>>, Option<StructLayout<'a>>) {
        let mut dtypes = Vec::new();
        let mut dtypes_failed = false;
        let mut layout: Option<StructLayout<'a>> = None;
        let mut layout_failed = false;
        let Some(sources) = self.dtype_sources(vec![DtypeSource::Expr(input)], self.nonempty_group)
        else {
            return (Vec::new(), None);
        };
        let mut pending = sources;
        let mut visited = BTreeSet::new();
        while let Some(source) = pending.pop() {
            match source {
                DtypeSource::Field(field) => {
                    if let Some(inner) = container_inner(&field.dtype) {
                        dtypes.push(DtypeSource::Display(inner));
                        if !layout_failed {
                            if let Some(fields) =
                                self.struct_dtype_fields(vec![DtypeSource::Display(inner)])
                            {
                                merge_struct_layout(&mut layout, fields, &mut layout_failed);
                            } else {
                                layout_failed = true;
                            }
                        }
                    } else {
                        dtypes_failed = true;
                        layout_failed = true;
                    }
                }
                DtypeSource::Display(dtype) => {
                    if let Some(inner) = container_inner(dtype) {
                        dtypes.push(DtypeSource::Display(inner));
                        if !layout_failed {
                            if let Some(fields) =
                                self.struct_dtype_fields(vec![DtypeSource::Display(inner)])
                            {
                                merge_struct_layout(&mut layout, fields, &mut layout_failed);
                            } else {
                                layout_failed = true;
                            }
                        }
                    } else {
                        dtypes_failed = true;
                        layout_failed = true;
                    }
                }
                DtypeSource::Expr(id) => {
                    let Ok(base) = self.unaliased_id(id) else {
                        dtypes_failed = true;
                        layout_failed = true;
                        continue;
                    };
                    if !visited.insert(base) {
                        continue;
                    }
                    let Ok(node) = self.expression(base) else {
                        dtypes_failed = true;
                        layout_failed = true;
                        continue;
                    };
                    match node {
                        ExprNode::Literal {
                            dtype,
                            known_len: Some(0),
                            is_series: false,
                            ..
                        } if dtype == "List(Null)" => {
                            // Empty list literals contribute no element types.
                        }
                        ExprNode::Cast { dtype, .. } | ExprNode::Literal { dtype, .. } => {
                            if let Some(inner) = container_inner(dtype) {
                                dtypes.push(DtypeSource::Display(inner));
                                if !layout_failed {
                                    if let Some(fields) =
                                        self.struct_dtype_fields(vec![DtypeSource::Display(inner)])
                                    {
                                        merge_struct_layout(
                                            &mut layout,
                                            fields,
                                            &mut layout_failed,
                                        );
                                    } else {
                                        layout_failed = true;
                                    }
                                }
                            } else {
                                dtypes_failed = true;
                                layout_failed = true;
                            }
                        }
                        ExprNode::ConcatList { args, length_args } => {
                            for &arg in args {
                                if length_args.contains(&arg) {
                                    if let Some(nested) = self.dtype_sources(
                                        vec![DtypeSource::Expr(arg)],
                                        self.nonempty_group,
                                    ) {
                                        pending.extend(nested);
                                    } else {
                                        dtypes_failed = true;
                                        layout_failed = true;
                                    }
                                } else {
                                    if !dtypes_failed {
                                        if let Some(resolved) = self
                                            .scope_independent_dtypes(vec![DtypeSource::Expr(arg)])
                                        {
                                            dtypes.extend(resolved);
                                        } else {
                                            dtypes_failed = true;
                                        }
                                    }
                                    if !layout_failed {
                                        if let Some(fields) = self.resolved_struct_layout(arg) {
                                            merge_struct_layout(
                                                &mut layout,
                                                fields,
                                                &mut layout_failed,
                                            );
                                        } else {
                                            layout_failed = true;
                                        }
                                    }
                                }
                            }
                        }
                        ExprNode::ConcatArray { args, array_args } => {
                            for &arg in args {
                                if array_args.contains(&arg) {
                                    if let Some(nested) = self.dtype_sources(
                                        vec![DtypeSource::Expr(arg)],
                                        self.nonempty_group,
                                    ) {
                                        pending.extend(nested);
                                    } else {
                                        dtypes_failed = true;
                                        layout_failed = true;
                                    }
                                } else {
                                    if !dtypes_failed {
                                        if let Some(resolved) = self
                                            .scope_independent_dtypes(vec![DtypeSource::Expr(arg)])
                                        {
                                            dtypes.extend(resolved);
                                        } else {
                                            dtypes_failed = true;
                                        }
                                    }
                                    if !layout_failed {
                                        if let Some(fields) = self.resolved_struct_layout(arg) {
                                            merge_struct_layout(
                                                &mut layout,
                                                fields,
                                                &mut layout_failed,
                                            );
                                        } else {
                                            layout_failed = true;
                                        }
                                    }
                                }
                            }
                        }
                        ExprNode::ListEval { .. } | ExprNode::ListAgg { .. } => {
                            if let Some(agg) =
                                self.list_aggregations.get(&(base, self.nonempty_group))
                            {
                                if agg.element_dtypes.is_empty() {
                                    dtypes_failed = true;
                                } else {
                                    dtypes.extend(agg.element_dtypes.iter().copied());
                                }
                                if !layout_failed {
                                    if let Some(fields) = &agg.element_struct_fields {
                                        merge_struct_layout(
                                            &mut layout,
                                            fields.clone(),
                                            &mut layout_failed,
                                        );
                                    } else {
                                        layout_failed = true;
                                    }
                                }
                            } else {
                                dtypes_failed = true;
                                layout_failed = true;
                            }
                        }
                        ExprNode::Function { name, args, .. }
                            if list_transform_preserves_outer_nulls(name) && !args.is_empty() =>
                        {
                            if let Some(nested) = self.dtype_sources(
                                vec![DtypeSource::Expr(args[0])],
                                self.nonempty_group,
                            ) {
                                pending.extend(nested);
                            } else {
                                dtypes_failed = true;
                                layout_failed = true;
                            }
                        }
                        _ => {
                            dtypes_failed = true;
                            layout_failed = true;
                        }
                    }
                }
            }
        }
        (
            if dtypes_failed { Vec::new() } else { dtypes },
            (!layout_failed).then_some(layout).flatten(),
        )
    }

    // For a fixed collection, only bodies whose output position is known may
    // reuse one slot. Changing-height or ordering-sensitive bodies use the full scope.
    fn fixed_list_body(
        &mut self,
        function: ExprId,
        receiver: &Provenance,
        wrap_scalar: bool,
    ) -> Result<Option<Provenance>, LineageError> {
        if let ExprNode::Function { name, args, .. } = self.expression(function)? {
            if name == "reverse"
                && receiver.alternative_slots.is_some()
                && matches!(args.as_slice(), [arg] if matches!(self.expression(*arg)?, ExprNode::Element))
            {
                return Ok(Some(receiver.clone().reverse_fixed_list()));
            }
        }
        let node = self.expression(function)?.clone();
        let index = match &node {
            ExprNode::Gather {
                expr,
                idx,
                scalar: true,
            } if matches!(self.expression(*expr)?, ExprNode::Element) => {
                self.integer_literal(*idx)?.map(|k| (k, "get"))
            }
            ExprNode::Agg { name, args }
                if matches!(name.as_str(), "first" | "last")
                    && matches!(args.as_slice(),[arg] if matches!(self.expression(*arg)?,ExprNode::Element)) =>
            {
                Some((if name == "first" { 0 } else { -1 }, name.as_str()))
            }
            _ => None,
        };
        if let Some((k, op)) = index {
            if let Some(item) = receiver.known_element(k, &Provenance::default()) {
                let item = if op == "get" {
                    item.project_value(op)
                } else {
                    item.project_with_subtype(crate::model::TransformationSubtype::Aggregation, op)
                };
                if wrap_scalar {
                    let outer_nulls = receiver.outer_null_sources().without_row_order();
                    let value_nulls = outer_nulls.clone().with_aggregated_null_paths(&item);
                    let mut wrapped = Provenance::default()
                        .replace_container_value(item.output_value(), item.clone());
                    wrapped.list_elements = Some(Rc::new(vec![item]));
                    wrapped.fixed_list_len = Some(1);
                    wrapped.min_list_len = 1;
                    wrapped.max_known_len = Some(1);
                    wrapped.outer_non_null = receiver.outer_non_null;
                    wrapped.outer_all_null = receiver.outer_all_null;
                    let keep_length = receiver.outer_non_null
                        || receiver.list_length.is_some()
                        || !wrapped.covers_provenance(&outer_nulls);
                    wrapped = wrapped
                        .with_list_length(keep_length.then_some(outer_nulls.clone()))
                        .with_list_null_control(&value_nulls, "list nullability");
                    wrapped.outer_nulls = Some(Rc::new(outer_nulls));
                    wrapped.row_order = receiver.row_order.clone();
                    return Ok(Some(wrapped));
                }
                return Ok(Some(item));
            }
        }
        if let ExprNode::Function { name, args, .. } = &node {
            if name == "ListFunction.Length"
                && matches!(args.as_slice(), [id] if matches!(self.expression(*id)?,ExprNode::Element))
            {
                if let Some(item) = &receiver.element {
                    if item.outer_non_null && item.fixed_list_len.is_some() {
                        let value = Provenance::default().with_non_null_outer();
                        let mut mapped = receiver
                            .clone()
                            .replace_container_value(receiver.list_length(), value.clone());
                        mapped.list_elements = receiver
                            .list_elements
                            .as_ref()
                            .map(|s| Rc::new(vec![value.clone(); s.len()]));
                        mapped.shift_padding = 0;
                        return Ok(Some(mapped));
                    }
                }
            }
        }
        if receiver.list_elements.is_none() && receiver.alternative_slots.is_none() {
            return Ok(None);
        }
        let arg = match &node {
            ExprNode::Element => return Ok(Some(receiver.clone())),
            ExprNode::Function { name, args, .. }
                if name == "reverse"
                    && args.len() == 1
                    && matches!(self.expression(args[0])?, ExprNode::Element) =>
            {
                return Ok(Some(receiver.clone().reverse_fixed_list()))
            }
            ExprNode::Function { name, args, .. }
                if name == "ArrayFunction.Get"
                    && args.len() == 2
                    && self.integer_literal(args[1])?.is_some() =>
            {
                args[0]
            }
            ExprNode::ConcatList { args, .. }
                if args.len() >= 2
                    && args[1..].iter().all(|&id| {
                        matches!(
                            self.expression(id),
                            Ok(ExprNode::Literal {
                                is_series: false,
                                ..
                            })
                        )
                    }) =>
            {
                args[0]
            }
            node if node.is_scalar_element_operation() => function,
            _ => return Ok(None),
        };
        let order = postorder(
            function,
            |_| false,
            |id| self.children(id),
            LineageError::ExpressionCycle,
        )?;
        // Replay only pointwise expression trees. Even a height-preserving
        // reduction broadcast or permutation can read other positions.
        if arg == function
            && !order
                .iter()
                .any(|id| matches!(self.expression(*id), Ok(ExprNode::Element)))
        {
            return Ok(None);
        }
        if arg == function
            && !order.iter().all(|id| {
                self.expression(*id)
                    .is_ok_and(ExprNode::is_scalar_element_operation)
            })
        {
            return Ok(None);
        }
        if arg != function && !matches!(self.expression(arg)?, ExprNode::Element) {
            return Ok(None);
        }
        let mut map = |item: Provenance| -> Result<Provenance, LineageError> {
            for &id in &order {
                if matches!(self.expression(id)?, ExprNode::Element) {
                    self.memo
                        .insert((id, self.nonempty_group), Rc::new(item.clone()));
                } else {
                    self.record_value(id, None)?;
                }
            }
            Ok(self.get(function))
        };
        let Some(base) = &receiver.element else {
            return Ok(None);
        };
        let element = map(base.as_ref().clone())?;
        let flat = element.output_value().with_control(&receiver.list_length());
        let mut value = receiver.clone().replace_container_value(flat, element);
        value.shift_padding = 0;
        if let Some(slots) = &receiver.list_elements {
            value.list_elements = Some(Rc::new(
                slots
                    .iter()
                    .cloned()
                    .map(&mut map)
                    .collect::<Result<_, _>>()?,
            ));
        }
        if let Some(slots) = &receiver.alternative_slots {
            value.alternative_slots = Some(Rc::new(
                slots
                    .iter()
                    .map(|(&k, v)| {
                        let mut mapped = map(v.clone())?;
                        let presence = v.slot_presence.clone().or_else(|| {
                            collection_slot(k.into(), receiver.min_list_len)
                                .is_none()
                                .then(|| Rc::new(receiver.list_length()))
                        });
                        if let Some(presence) = &presence {
                            mapped = mapped.nullable_selection(presence);
                            mapped.slot_presence = Some(presence.clone());
                        }
                        Ok((k, mapped))
                    })
                    .collect::<Result<_, LineageError>>()?,
            ));
        }
        Ok(Some(value))
    }

    fn list_agg_result(
        &self,
        function: ExprId,
        receiver: Provenance,
    ) -> Result<(Provenance, ListAggregation<'a>), LineageError> {
        let height = self.projection_height([function])?;
        let broadcasts = !self.list_body_preserves_height(function)?;
        let uncertain = matches!(self.unaliased(function)?, ExprNode::Opaque { .. });
        let collects = !height.is_fixed() || height.has_series_literal;
        let mut value = self.get(function);
        let broadcast_height = broadcasts.then(|| {
            Provenance::merge([receiver.list_length(), receiver.outer_null_sources()])
                .observe_nulls()
                .without_row_order()
                .with_control(&value)
                .indirect(None, "list aggregation broadcast row count")
        });
        let mut exact = self.exact_dtypes(function, 0);
        let (element_dtypes, element_struct_fields) = if collects && !uncertain {
            (
                self.scope_independent_dtypes(vec![DtypeSource::Expr(function)])
                    .unwrap_or_default(),
                self.resolved_struct_layout(function),
            )
        } else {
            (Vec::new(), None)
        };
        if collects {
            let rows = self.ordered_body_rows(function, &height)?;
            let order = Provenance::merge(
                std::iter::once(rows.ordering.clone())
                    .chain(value.row_order.take().as_deref().cloned()),
            );
            let mut elem = value;
            elem.invalidate_positional_nulls();
            let elem_list_order = elem.list_order.clone();
            // The body describes one output element. Its width, slots and
            // validity do not describe the list that collects those elements.
            value = elem.output_value();
            value.list_elements = None;
            value.alternative_slots = None;
            value.element = (!uncertain).then(|| Rc::new(elem));
            value.fixed_list_len = None;
            value.max_known_len = None;
            value.min_list_len = 0;
            value.shift_padding = 0;
            value.outer_all_null = receiver.outer_all_null && !uncertain;
            value.list_order = elem_list_order;
            value.list_order.insert(0, Rc::new(order));
            let length = rows.all();
            let keep_length = receiver.list_length.is_some()
                || uncertain
                || !height.inherits_input
                || !value.covers_provenance(&length);
            value = value.with_list_length(keep_length.then_some(length));
            if !exact.is_empty() {
                exact.insert(0, BTreeSet::from([ExactDtype::Ordered]));
            }
        }
        let outer_nulls = receiver.outer_null_sources().without_row_order();
        let nulls = outer_nulls.clone().with_aggregated_null_paths(&value);
        let final_outer_nulls = if collects && !uncertain {
            value.invalidate_positional_nulls();
            value.set_outer_non_null(receiver.outer_non_null);
            Some(Rc::new(outer_nulls))
        } else {
            // Polars can emit a null placeholder when broadcasting over a null list.
            let next_nulls = if !receiver.outer_non_null {
                if value.outer_non_null {
                    Some(Rc::new(outer_nulls))
                } else {
                    Some(Rc::new(Provenance::merge([
                        value.outer_null_sources(),
                        outer_nulls,
                    ])))
                }
            } else {
                value.outer_nulls.clone()
            };
            value.outer_non_null &= receiver.outer_non_null;
            value.outer_all_null |= receiver.outer_all_null && !uncertain && !broadcasts;
            next_nulls
        };
        value = value.with_list_null_control(&nulls, "list nullability");
        value.outer_nulls = final_outer_nulls;
        value.row_order = receiver.row_order;
        Ok((
            value,
            ListAggregation {
                fixed_result: false,
                exact,
                broadcast_height,
                element_dtypes,
                element_struct_fields,
            },
        ))
    }

    fn list_eval_result(
        &self,
        function: ExprId,
        receiver: Provenance,
    ) -> Result<(Provenance, ListAggregation<'a>), LineageError> {
        let height = self.projection_height([function])?;
        let anchored = self.list_body_preserves_height(function)?;
        let uncertain = matches!(self.unaliased(function)?, ExprNode::Opaque { .. });
        let body = self.get(function);
        let mut exact = self.exact_dtypes(function, 0);
        if !exact.is_empty() {
            exact.insert(0, BTreeSet::from([ExactDtype::Ordered]));
        }
        let (element_dtypes, element_struct_fields) = if !uncertain {
            (
                self.scope_independent_dtypes(vec![DtypeSource::Expr(function)])
                    .unwrap_or_default(),
                self.resolved_struct_layout(function),
            )
        } else {
            (Vec::new(), None)
        };
        let outer_nulls = receiver.outer_null_sources().without_row_order();
        let nulls = outer_nulls.clone().with_aggregated_null_paths(&body);
        let mut value = if !uncertain && height.is_fixed() && !height.has_series_literal {
            let mut item = body;
            item.row_order = None;
            item.invalidate_positional_nulls();
            let elem_list_order = item.list_order.clone();
            if anchored {
                // Fixed-height reduction (sum/first/len): 1-element list per non-null input list.
                let mut value = item.output_value();
                value.element = Some(Rc::new(item.clone()));
                value.list_elements = Some(Rc::new(vec![item]));
                value.fixed_list_len = Some(1);
                value.min_list_len = 1;
                value.max_known_len = Some(1);
                value.list_order = elem_list_order;
                value.list_order.insert(0, Rc::new(Provenance::default()));
                value.outer_all_null = receiver.outer_all_null;
                value.set_outer_non_null(receiver.outer_non_null);
                value.outer_nulls = Some(Rc::new(outer_nulls.clone()));
                let keep_length = receiver.outer_non_null
                    || receiver.list_length.is_some()
                    || !value.covers_provenance(&outer_nulls);
                value.with_list_length(keep_length.then_some(outer_nulls.clone()))
            } else {
                // Unanchored scalar literal: broadcast to each input list's length.
                let length = Provenance::merge([
                    receiver.list_length().observe_nulls().without_row_order(),
                    outer_nulls.clone(),
                ]);
                let length_control = length.clone().direct_as_control(None, "list length");
                let mut value = item.output_value().with_control(&length_control);
                value.element = Some(Rc::new(item));
                value.list_elements =
                    (receiver.fixed_list_len == Some(0)).then(|| Rc::new(Vec::new()));
                value.fixed_list_len = receiver.fixed_list_len;
                value.min_list_len = receiver.min_list_len;
                value.max_known_len = receiver.max_known_len;
                value.list_order = elem_list_order;
                value.list_order.insert(0, Rc::new(Provenance::default()));
                value.outer_all_null = receiver.outer_all_null;
                value.set_outer_non_null(receiver.outer_non_null);
                value.outer_nulls = Some(Rc::new(outer_nulls.clone()));
                value.with_list_length(Some(length))
            }
        } else {
            let rows = self.ordered_body_rows(function, &height)?;
            let mut elem = body;
            let order = Provenance::merge(
                std::iter::once(rows.ordering.clone())
                    .chain(elem.row_order.take().as_deref().cloned()),
            );
            elem.invalidate_positional_nulls();
            let elem_list_order = elem.list_order.clone();
            let mut value = elem.output_value();
            value.list_elements = None;
            value.alternative_slots = None;
            value.element = (!uncertain).then(|| Rc::new(elem));
            value.shift_padding = 0;
            if !uncertain && height.preserves_input_height() {
                value.fixed_list_len = receiver.fixed_list_len;
                value.min_list_len = receiver.min_list_len;
                value.max_known_len = receiver.max_known_len;
            } else if !uncertain && !height.inherits_input && !height.inherits_presence {
                let exact_len = self.exact_height(function);
                value.fixed_list_len = exact_len;
                value.min_list_len = exact_len.unwrap_or(0);
                value.max_known_len = exact_len;
            } else {
                value.fixed_list_len = None;
                value.min_list_len = 0;
                value.max_known_len =
                    (!uncertain && height.may_drop_rows && !height.changes_input_height)
                        .then(|| receiver.width_bound())
                        .flatten();
            }
            value.outer_all_null = receiver.outer_all_null && !uncertain;
            value.list_order = elem_list_order;
            value.list_order.insert(0, Rc::new(order));
            value.invalidate_positional_nulls();
            if !uncertain {
                value.set_outer_non_null(receiver.outer_non_null);
                value.outer_nulls = Some(Rc::new(outer_nulls.clone()));
            } else {
                value.outer_non_null = false;
            }
            let length = rows.all();
            let keep_length = receiver.list_length.is_some()
                || uncertain
                || !height.inherits_input
                || !value.covers_provenance(&length);
            value.with_list_length(keep_length.then_some(length))
        };
        value = value.with_list_null_control(&nulls, "list nullability");
        if !uncertain {
            value.outer_nulls = Some(Rc::new(outer_nulls));
        }
        value.row_order = receiver.row_order;
        Ok((
            value,
            ListAggregation {
                fixed_result: false,
                exact,
                broadcast_height: None,
                element_dtypes,
                element_struct_fields,
            },
        ))
    }

    fn is_element_len(&self, expr: &ExprNode) -> Result<bool, LineageError> {
        if let ExprNode::Agg { name, args } = expr {
            if let [arg] = args.as_slice() {
                return Ok(name == "len" && matches!(self.unaliased(*arg)?, ExprNode::Element));
            }
        }
        Ok(false)
    }

    // An anchor makes Polars emit one value per outer list, even for an empty
    // or null list. A nested broadcast over the current elements can escape
    // even a scalar reducer.
    fn list_body_preserves_height(&self, function: ExprId) -> Result<bool, LineageError> {
        let mut anchored = false;
        let mut pending = vec![(function, true)];
        let mut visited = BTreeSet::new();
        while let Some((id, needs_anchor)) = pending.pop() {
            if !visited.insert((id, needs_anchor)) {
                continue;
            }
            use ExprNode::*;
            let expr = self.expression(id)?;
            let child_needs_anchor = match expr {
                ListAgg { input, .. } => {
                    let nested_broadcast = self
                        .list_aggregations
                        .get(&(id, self.nonempty_group))
                        .is_none_or(|aggregation| aggregation.broadcast_height.is_some());
                    if nested_broadcast && self.references_list_scope(*input)? {
                        return Ok(false);
                    }
                    pending.push((*input, needs_anchor));
                    continue;
                }
                ListEval { input, .. } => {
                    pending.push((*input, needs_anchor));
                    continue;
                }
                StructEval { expr, .. } => {
                    if self
                        .struct_evals
                        .get(&(id, self.nonempty_group))
                        .is_none_or(|summary| summary.has_outer_col)
                    {
                        return Ok(false);
                    }
                    pending.push((*expr, needs_anchor));
                    continue;
                }
                Opaque { .. } => return Ok(false),
                _ if !needs_anchor => false,
                Element
                | Len
                | Agg { .. }
                | Gather { .. }
                | MinMaxBy { .. }
                | Sort { .. }
                | SortBy { .. }
                | TopKBy { .. }
                | Slice { .. }
                | Filter { .. }
                | Explode { .. }
                | Literal {
                    is_series: true, ..
                }
                | Function {
                    height: FunctionHeight::Preserving | FunctionHeight::Changing,
                    ..
                } => {
                    anchored = true;
                    false
                }
                Function {
                    name,
                    args,
                    height: FunctionHeight::Generating,
                    ..
                } if name != "RangeFunction.IntRange"
                    || self.frame_independent(args, false)?
                    || self.references_list_scope(id)? =>
                {
                    anchored = true;
                    false
                }
                Window {
                    function,
                    partition_by,
                    order_by,
                    rolling: false,
                    ..
                } if order_by.is_empty()
                    && self.frame_scalar_partition(partition_by)?
                    && self.frame_independent(&[*function], false)? =>
                {
                    anchored = true;
                    // Window descendants were evaluated in their own scope.
                    continue;
                }
                Column(_) => return Ok(false),
                _ if Self::is_elementwise(expr) => true,
                _ => return Ok(false),
            };
            pending.extend(
                self.children(id)?
                    .into_iter()
                    .map(|child| (child, child_needs_anchor)),
            );
        }
        Ok(anchored)
    }

    fn references_list_scope(&self, input: ExprId) -> Result<bool, LineageError> {
        let mut pending = vec![input];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            match self.expression(id)? {
                ExprNode::Element | ExprNode::Len => return Ok(true),
                // Nested bodies bind their own element, even on a literal receiver.
                ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } => {
                    pending.push(*input)
                }
                _ => pending.extend(self.children(id)?),
            }
        }
        Ok(false)
    }

    fn ordered_body_rows(
        &self,
        function: ExprId,
        height: &ProjectionHeight,
    ) -> Result<RowSources, LineageError> {
        let mut rows = height.operand_rows(&self.row_sources);
        if let Some(scope) = self.referenced_rows([function])? {
            rows.ordering = scope.ordering;
        } else if !height.preserves_input_height() && !self.frame_order_independent(&[function])? {
            // Variable-height results can still emit elements in input order.
            rows.add_ordering(self.row_sources.ordering.clone());
        }
        Ok(rows)
    }

    pub(super) fn has_scalar_order(&self, id: ExprId) -> bool {
        self.has_exact_dtype(id, 0, ExactDtype::ScalarOrder)
    }

    fn canonical_self_sort(&self, id: ExprId, expr: &ExprNode) -> Option<OrderEpoch> {
        let ExprNode::Sort {
            expr,
            descending,
            nulls_last,
        } = expr
        else {
            return None;
        };
        self.has_scalar_order(*expr).then(|| {
            // Even when a display or older plan omits the null placement,
            // sorting equal scalar values still erases their previous order.
            nulls_last.map_or(
                OrderEpoch::ExprPermutation(self.node, id, self.nonempty_group),
                |nulls_last| OrderEpoch::IndependentSeries {
                    descending: *descending,
                    nulls_last,
                },
            )
        })
    }

    fn window_body(
        &self,
        function: ExprId,
        ordered: bool,
        input_rows: &RowSources,
    ) -> Result<WindowBody, LineageError> {
        let height = self.projection_height([function])?;
        let ordered_rows = ordered
            .then(|| self.ordered_body_rows(function, &height))
            .transpose()?;
        let alignment = self.projected_rows(function)?;
        let scatter_order = if !ordered && height.preserves_input_height() {
            self.scatter_order(alignment.as_ref())
        } else {
            None
        };
        let value = self.get(function);
        let shift_mask = match self.unaliased(function)? {
            ExprNode::Function { name, args, .. }
                if name == "shift"
                    && value.positional_shift_nulls
                    && height.preserves_input_height()
                    && matches!(args.as_slice(), [input, _] if self.window_body_is_row_local(*input)?) =>
            {
                self.integer_literal(args[1])?
            }
            _ => None,
        };
        let constant_scalar = height.is_fixed()
            && !height.has_series_literal
            && value.is_empty()
            && value.outer_non_null
            && (matches!(
                self.unaliased(function)?,
                ExprNode::Agg { name, args }
                    if matches!(name.as_str(), "null_count" | "BooleanFunction.HasNulls")
                        && matches!(args.as_slice(), [arg] if self.get(*arg).outer_non_null)
            ) || self.frame_independent(&[function], false)?);
        Ok(WindowBody {
            uses_order: height.order_sensitive || self.uses_row_order(function)?,
            has_known_permutation: self.window_body_has_known_permutation(function)?,
            row_local: self.window_body_is_row_local(function)?,
            alignment,
            group_inputs: self.group_inputs(function, input_rows)?,
            scatter_order,
            shift_mask,
            ordered_rows,
            height,
            value,
            exact: self.exact_dtypes(function, 0),
            constant_scalar,
        })
    }

    fn generator_height(
        &self,
        name: &str,
        args: &[ExprId],
        options: Option<&str>,
    ) -> Result<Option<usize>, LineageError> {
        match (name, args) {
            ("RangeFunction.IntRange", [start, end]) => {
                if self.is_frame_height_range(args, options)? {
                    return Ok(self.input_height);
                }
                let (Some(start), Some(end), Some(step)) = (
                    self.integer_literal(*start)?,
                    self.integer_literal(*end)?,
                    options.and_then(int_range_step),
                ) else {
                    return Ok(None);
                };
                match (start.cmp(&end), step.signum()) {
                    (std::cmp::Ordering::Less, 1) | (std::cmp::Ordering::Greater, -1) => {
                        Ok(usize::try_from(
                            start
                                .abs_diff(end)
                                .div_ceil(u128::from(step.unsigned_abs())),
                        )
                        .ok())
                    }
                    (_, 0) => Ok(None),
                    _ => Ok(Some(0)),
                }
            }
            ("repeat", [_, count]) | ("RangeFunction.LinearSpace", [_, _, count]) => Ok(self
                .integer_literal(*count)?
                .and_then(|n| usize::try_from(n).ok())),
            _ => Ok(None),
        }
    }

    fn exact_height(&self, id: ExprId) -> Option<usize> {
        self.exact_heights
            .get(&(id, self.nonempty_group))
            .copied()
            .flatten()
    }

    fn record_exact_height(&mut self, id: ExprId) -> Result<(), LineageError> {
        use ExprNode::*;

        let exact = match self.expression(id)? {
            Column(_) | Field(_) | Element => self.input_height,
            Literal {
                is_series: true,
                known_len,
                ..
            } => *known_len,
            Literal { .. } | Len | Agg { .. } | MinMaxBy { .. } | Gather { scalar: true, .. } => {
                Some(1)
            }
            Alias { expr, .. } | Cast { expr, .. } | Inferred { expr, .. } | Sort { expr, .. } => {
                self.exact_height(*expr)
            }
            SortBy { expr, by, .. } => broadcast_height(
                std::iter::once(*expr)
                    .chain(by.iter().copied())
                    .map(|id| self.exact_height(id)),
            ),
            Gather { idx, .. } => self.exact_height(*idx),
            ListAgg { input, .. }
                if self.list_aggregations[&(id, self.nonempty_group)]
                    .broadcast_height
                    .is_none() =>
            {
                self.exact_height(*input)
            }
            ListEval { input, .. } => self.exact_height(*input),
            StructEval { .. } => self
                .struct_evals
                .get(&(id, self.nonempty_group))
                .and_then(|summary| summary.exact_height),
            Window {
                explode_mapping: false,
                ..
            } => self.input_height,
            Slice {
                input,
                offset,
                length,
            } => match (
                self.exact_height(*input),
                self.integer_literal(*offset)?,
                self.integer_literal(*length)?
                    .and_then(|n| usize::try_from(n).ok()),
            ) {
                (_, _, Some(0)) => Some(0),
                (height, Some(offset), Some(len)) => sliced_height(height, offset, Some(len)),
                _ => None,
            },
            Explode {
                expr,
                preserves_rows,
                options,
            } => match self.exploded_collection(*expr, *options) {
                Some(collected) => collected.exact,
                None => multiplied_height(
                    self.exact_height(*expr),
                    self.get(*expr).explode_width(*preserves_rows, *options),
                ),
            },
            Function {
                name,
                args,
                height: FunctionHeight::Generating,
                options,
            } => self.generator_height(name, args, options.as_deref())?,
            Function {
                name,
                args,
                height: FunctionHeight::Elementwise | FunctionHeight::Preserving,
                ..
            } => broadcast_height(height_operands(name, args).map(|id| self.exact_height(id))),
            BinaryExpr { .. }
            | Ternary { .. }
            | Struct { .. }
            | StructField { .. }
            | ConcatList { .. }
            | ConcatArray { .. } => broadcast_height(
                self.children(id)?
                    .into_iter()
                    .map(|id| self.exact_height(id)),
            ),
            _ => None,
        };
        self.exact_heights.insert((id, self.nonempty_group), exact);
        Ok(())
    }

    fn integer_literal(&self, id: ExprId) -> Result<Option<i128>, LineageError> {
        let ExprNode::Literal {
            value,
            dtype,
            is_series: false,
            ..
        } = self.unaliased(id)?
        else {
            return Ok(None);
        };
        if dtype.starts_with("Int") || dtype.starts_with("UInt") {
            Ok(value.parse().ok())
        } else {
            Ok(None)
        }
    }

    fn literal_gather_indices(
        &self,
        id: ExprId,
    ) -> Result<Option<Vec<Option<i128>>>, LineageError> {
        if let Some(index) = self.integer_literal(id)? {
            return Ok(Some(vec![Some(index)]));
        }
        let ExprNode::Literal {
            value,
            dtype,
            known_len: Some(width),
            is_series: false,
            ..
        } = self.unaliased(id)?
        else {
            return Ok(None);
        };
        // The typed visitor represents a scalar list by its Python list repr.
        if *width > MAX_COLLECTION_SLOTS
            || !(dtype.starts_with("List(Int")
                || dtype.starts_with("List(UInt")
                || dtype.starts_with("Array(Int")
                || dtype.starts_with("Array(UInt"))
        {
            return Ok(None);
        }
        let items = value
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .and_then(|s| {
                if s.is_empty() {
                    return Some(Vec::new());
                }
                s.split(',')
                    .map(|item| match item.trim() {
                        "None" => Some(None),
                        item => item.parse().ok().map(Some),
                    })
                    .collect::<Option<Vec<_>>>()
            });
        Ok(items.filter(|items| items.len() == *width))
    }

    fn literal_slice_bounds(
        &self,
        offset: ExprId,
        length: ExprId,
    ) -> Result<(Option<i128>, Option<usize>), LineageError> {
        Ok((
            self.integer_literal(offset)?,
            self.integer_literal(length)?
                .and_then(|len| usize::try_from(len).ok()),
        ))
    }

    fn slice_retains_all(&self, input: ExprId, offset: Option<i128>, len: Option<usize>) -> bool {
        self.exact_height(input)
            .zip(offset)
            .zip(len)
            .is_some_and(|((height, offset), len)| {
                slice_height(height, offset, Some(len)) == height
            })
    }

    pub fn projection_height(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
    ) -> Result<ProjectionHeight, LineageError> {
        use ExprNode::*;

        let mut height = ProjectionHeight::default();
        let mut presence = Vec::new();
        let mut multiplicity = Vec::new();
        let mut group_counts = Vec::new();
        let mut value_controls = Vec::new();
        let mut visited = BTreeSet::new();
        let mut pending: Vec<_> = roots.into_iter().map(|id| (id, true)).collect();
        height.exact = broadcast_height(pending.iter().map(|&(id, _)| self.exact_height(id)));
        if let [(id, _)] = pending.as_slice() {
            match self.unaliased(*id)? {
                Explode { expr, options, .. } => {
                    height.derived_height = self
                        .exploded_collection(*expr, *options)
                        .map(|collected| collected.rows.height());
                }
                Function { name, args, .. } if name == "drop_nulls" && args.len() == 1 => {
                    let operand = self.get(args[0]);
                    if operand.has_null_padding() {
                        let mask = operand
                            .without_null_padding()
                            .outer_null_sources()
                            .without_row_order();
                        height.derived_height = Some(self.with_cardinality_rows(mask, [args[0]])?);
                    }
                }
                _ => {}
            }
        }
        let mut operands = Vec::new();
        while let Some((id, track_epochs)) = pending.pop() {
            if !visited.insert((id, track_epochs)) {
                continue;
            }
            let mut child_epochs = track_epochs;
            if track_epochs {
                if let Some(rows) = self.permutation_rows.get(&(id, self.nonempty_group)) {
                    height.effects.epochs.extend(rows.epochs.clone());
                    // A reverse can cancel a permutation from its receiver.
                    child_epochs =
                        !matches!(self.expression(id)?, Function { name, .. } if name == "reverse");
                }
            }
            let expr = self.expression(id)?;
            match expr {
                // Reductions have a fixed height even when their value depends on input rows.
                Literal { is_series, .. } => height.has_series_literal |= is_series,
                Len | Agg { .. } | MinMaxBy { .. } => {}
                Element => {
                    height.inherits_input = true;
                    height.uses_frame_rows = true;
                }
                ListAgg { input, .. } => {
                    operands.push(*input);
                    if let Some(rows) =
                        &self.list_aggregations[&(id, self.nonempty_group)].broadcast_height
                    {
                        height.may_drop_rows = true;
                        presence.push(rows.clone());
                    }
                }
                ListEval { input, .. } => operands.push(*input),
                Column(name) => {
                    height.inherits_input = true;
                    if let Some(scope) = self.row_sources.column_rows.get(name) {
                        height.scopes.push(Rc::clone(scope));
                    } else {
                        height.uses_frame_rows = true;
                    }
                }
                Field(name) => {
                    height.inherits_input = true;
                    if let Some(scope) = self
                        .struct_scope
                        .as_ref()
                        .and_then(|scope| scope.field_scope(name))
                    {
                        height.scopes.push(scope);
                    } else {
                        height.uses_frame_rows = true;
                    }
                }
                StructEval { .. } => {
                    if let Some(summary) = self.struct_evals.get(&(id, self.nonempty_group)) {
                        height.inherits_input |= summary.height.inherits_input;
                        height.inherits_presence |= summary.height.inherits_presence;
                        height.uses_frame_rows |= summary.height.uses_frame_rows;
                        height.has_series_literal |= summary.height.has_series_literal;
                        height.may_drop_rows |= summary.height.may_drop_rows;
                        height.changes_input_height |= summary.height.changes_input_height;
                        height.order_sensitive |= summary.height.order_sensitive;
                        height.materializes_padding |= summary.height.materializes_padding;
                        height.has_struct_height_controls |=
                            summary.height.has_struct_height_controls;
                        height.scopes.extend(summary.height.scopes.iter().cloned());
                        if let Some((sib_p, sib_m)) = &summary.height.sibling_counts {
                            presence.push(sib_p.clone());
                            group_counts.push(sib_m.clone());
                        } else {
                            presence.push(summary.height.effects.presence.clone());
                        }
                        multiplicity.push(summary.height.effects.multiplicity.clone());
                        height.effects.ordering = Provenance::merge([
                            std::mem::take(&mut height.effects.ordering),
                            summary.height.effects.ordering.clone(),
                        ]);
                        height
                            .effects
                            .epochs
                            .extend(summary.height.effects.epochs.clone());
                        value_controls.push(summary.height.value_controls.clone());
                    }
                }
                StructField { expr, .. } => {
                    if let (Some(scope), structure) = self.inherited_scope(id)? {
                        height.inherits_input = true;
                        height.scopes.push(scope);
                        // Sibling height changes also affect the containing projection.
                        if let Some(controls) = structure.and_then(|s| s.height_controls.as_ref()) {
                            height.has_struct_height_controls = true;
                            presence.push(controls.presence.clone());
                            multiplicity.push(controls.multiplicity.clone());
                        }
                    } else {
                        operands.push(*expr);
                    }
                }
                Window {
                    partition_by,
                    order_by,
                    explode_mapping,
                    join_mapping,
                    rolling,
                    ..
                } => {
                    if *explode_mapping {
                        height.uses_frame_rows = true;
                        let inner = &self.window_heights[&(id, self.nonempty_group)];
                        let ordering =
                            if let Some(rows) = self.window_rows.get(&(id, self.nonempty_group)) {
                                if track_epochs {
                                    height.effects.epochs.extend(rows.epochs.clone());
                                }
                                &rows.ordering
                            } else {
                                &self.row_sources.ordering
                            };
                        height.effects.add_ordering(ordering.clone());
                        if !join_mapping && !rolling && inner.preserves_input_height() {
                            height.inherits_input = true;
                            continue;
                        }
                        height.may_drop_rows = true;
                        let partition_by = self.varying_partition_keys(partition_by)?;
                        let mut partition = self.window_partitions(&partition_by)?;
                        partition.inferred |= join_mapping;
                        if inner.is_fixed() && !inner.has_series_literal && !join_mapping {
                            group_counts.push(partition);
                        } else {
                            presence.push(partition);
                        }
                        if inner.ignores_input_multiplicity() {
                            // Scalar and distinct results need the groups and their
                            // values, even when duplicates do not change their length.
                            height.inherits_presence = true;
                        } else {
                            height.inherits_input = true;
                        }
                        presence.push(inner.effects.all());
                        value_controls.push(inner.value_controls.clone());
                        if inner.order_sensitive {
                            presence.push(self.window_order(order_by, true)?);
                        }
                        height.order_sensitive |= inner.order_sensitive
                            || !self.permutation_equivariant(partition_by.iter().copied())?;
                    } else {
                        height.inherits_input = true;
                        height.order_sensitive = true;
                        if let Some(rows) = self.window_rows.get(&(id, self.nonempty_group)) {
                            if track_epochs {
                                height.effects.epochs.extend(rows.epochs.clone());
                            }
                            height.scopes.push(Rc::clone(rows));
                        } else {
                            height.uses_frame_rows = true;
                        }
                    }
                }
                Explode {
                    expr,
                    preserves_rows,
                    options,
                } => {
                    if let Some(collected) = self.exploded_collection(*expr, *options) {
                        // A complete collection recovers the original membership.
                        // Group keys only permute that membership on explode.
                        height.inherits_input = true;
                        height.changes_input_height = true;
                        height
                            .scopes
                            .push(Rc::new(collected.exploded_rows(&self.row_sources)));
                        continue;
                    }
                    operands.push(*expr);
                    height.order_sensitive |= !match self.unaliased(*expr)? {
                        ConcatList { length_args, .. }
                        | ConcatArray {
                            array_args: length_args,
                            ..
                        } => {
                            // Scalar operands can provide rows, but their values and
                            // permutation cannot change a concatenated container's width.
                            self.permutation_equivariant(length_args.iter().copied())?
                        }
                        _ => self.permutation_equivariant([*expr])?,
                    };
                    let list = self.get(*expr);
                    if let Some(width) = list.explode_width(*preserves_rows, *options) {
                        height.changes_input_height |= width != 1;
                        height.may_drop_rows |= width == 0;
                    } else {
                        height.changes_input_height = true;
                        let operand = self
                            .with_cardinality_rows(list.list_length(), [*expr])?
                            .indirect(None, "explode row cardinality");
                        if *preserves_rows {
                            multiplicity.push(operand);
                        } else {
                            height.may_drop_rows = true;
                            presence.push(operand);
                        }
                    }
                }
                Gather { scalar: true, .. } => {}
                Gather { idx, .. } => {
                    // Integer gather emits one value (possibly null) per index.
                    // The index expression's shape supplies the entire height.
                    operands.push(*idx);
                }
                Sort { expr, .. } | SortBy { expr, .. } => {
                    let sort = &self.sort_rows[&(id, self.nonempty_group)];
                    if track_epochs {
                        if let Some(rows) = &sort.rows {
                            height.effects.epochs.extend(rows.epochs.clone());
                        }
                    }
                    if sort.preserves_input_height {
                        height.inherits_input = true;
                        height.scopes.extend(sort.rows.clone());
                    } else {
                        operands.push(*expr);
                        operands.extend(&sort.height_keys);
                    }
                }
                TopKBy { expr, k, by } => {
                    operands.push(*expr);
                    operands.extend(by);
                    height.may_drop_rows = true;
                    height.order_sensitive |= !self.permutation_equivariant([*k])?;
                    presence.push(self.get(*k).indirect(FilterEffect, "top k limit"));
                }
                Filter { input, by } => {
                    operands.extend([*input, *by]);
                    height.may_drop_rows = true;
                    height.order_sensitive |= !self.permutation_equivariant([*input, *by])?;
                    value_controls.push(
                        self.with_cardinality_rows(self.get(*by), [*by])?
                            .indirect(FilterEffect, "filter predicate"),
                    );
                }
                Slice {
                    input,
                    offset,
                    length,
                } => {
                    operands.push(*input);
                    let (start, len) = self.literal_slice_bounds(*offset, *length)?;
                    if !self.slice_retains_all(*input, start, len) {
                        height.may_drop_rows = true;
                        height.changes_input_height = true;
                        height.order_sensitive |=
                            !self.permutation_equivariant([*offset, *length])?;
                        value_controls.push(
                            self.many(&[*offset, *length])
                                .indirect(FilterEffect, "slice bounds"),
                        );
                    }
                }
                Function { name, args, .. } if name == "extend_constant" && args.len() == 3 => {
                    operands.push(args[0]);
                    height.order_sensitive |= !self.permutation_equivariant([args[2]])?;
                    presence.push(
                        self.get(args[2])
                            .indirect(FilterEffect, "extend_constant count"),
                    );
                }
                Function { name, args, .. } if name == "gather_every" && args.len() == 1 => {
                    operands.push(args[0]);
                    height.may_drop_rows = true;
                }
                Function {
                    name,
                    args,
                    height: FunctionHeight::Changing,
                    ..
                } if name == "diff" && !args.is_empty() => {
                    // `diff(n, null_behavior="drop")` drops the first `n` rows regardless
                    // of element values: output height depends only on input height and `n`.
                    operands.push(args[0]);
                    height.may_drop_rows = true;
                    height.changes_input_height = true;
                    if let Some(&lag) = args.get(1) {
                        height.order_sensitive |= !self.permutation_equivariant([lag])?;
                        value_controls.push(self.get(lag).indirect(FilterEffect, "diff lag"));
                    }
                }
                Function { name, .. } if has_distinct_height(name) => {
                    let (rows, order_sensitive, positional) =
                        &self.distinct_rows[&(id, self.nonempty_group)];
                    height.has_series_literal |= positional;
                    height.order_sensitive |= *order_sensitive;
                    presence.push(rows.clone());
                }
                Function {
                    name,
                    args,
                    options,
                    ..
                } if name == "RangeFunction.IntRange"
                    && self.is_frame_height_range(args, options.as_deref())? =>
                {
                    // Positions have a separate alignment even when they match frame height.
                    height.inherits_input = true;
                }
                Function {
                    name,
                    args,
                    height: behavior,
                    ..
                } => {
                    if (matches!(
                        name.as_str(),
                        "coalesce"
                            | "fill_null"
                            | "fill_null_with_strategy"
                            | "BooleanFunction.IsNull"
                            | "BooleanFunction.IsNotNull"
                    ) || is_distinct_mask(name))
                        && args.iter().any(|&arg| self.get(arg).has_null_padding())
                        && !self.get(id).has_null_padding()
                    {
                        height.materializes_padding = true;
                    }
                    let uses_rows = *behavior != FunctionHeight::Generating
                        || matches!(name.as_str(), "argwhere" | "arg_where");
                    if uses_rows {
                        operands.extend(height_operands(name, args));
                    }
                    if !matches!(
                        behavior,
                        FunctionHeight::Elementwise | FunctionHeight::Preserving
                    ) && !matches!((name.as_str(), args.as_slice()),
                        ("drop_nulls", [arg]) if self.get(*arg).outer_non_null)
                    {
                        height.may_drop_rows = true;
                        height.order_sensitive |= uses_rows
                            && !self.frame_order_independent(args)?
                            && (!matches!(name.as_str(), "drop_nulls" | "drop_nans" | "mode")
                                || !self.distinct_operand_multiset_is_order_invariant(args)?);
                        let controls = match (name.as_str(), args.as_slice()) {
                            ("repeat" | "RangeFunction.LinearSpace", [.., count]) => {
                                self.get(*count)
                            }
                            ("drop_nulls", [arg]) => self
                                .get(*arg)
                                .without_null_padding()
                                .outer_null_sources()
                                .without_row_order(),
                            ("drop_nans", _) => self.unordered_values(args),
                            _ => self.many(args),
                        };
                        let controls = if uses_rows {
                            self.with_cardinality_rows(controls, height_operands(name, args))?
                        } else {
                            controls
                        };
                        presence.push(
                            controls.indirect(FilterEffect, &format!("{name} row cardinality")),
                        );
                    }
                    height.order_sensitive |= name == "rle_id";
                }
                Opaque { .. } => {
                    height.uses_frame_rows = true;
                    height.inherits_input = true;
                    height.may_drop_rows = true;
                    height.order_sensitive = true;
                    value_controls.push(
                        self.get(id)
                            .indirect(FilterEffect, "opaque expression row cardinality"),
                    );
                }
                BinaryExpr { left, op, right } if is_missing_comparison(op) => {
                    height.materializes_padding |= [*left, *right]
                        .into_iter()
                        .any(|arg| self.get(arg).has_null_padding());
                    operands.extend([*left, *right]);
                }
                Cast { expr, dtype, .. } if dtype == "Null" => {
                    height.materializes_padding |= self.get(*expr).has_null_padding();
                    operands.push(*expr);
                }
                Ternary {
                    predicate,
                    truthy,
                    falsy,
                } => {
                    let inputs = [*predicate, *truthy, *falsy];
                    height.materializes_padding |=
                        inputs.iter().any(|&arg| self.get(arg).has_null_padding())
                            && !self.get(id).has_null_padding();
                    if self.get(id).has_null_padding()
                        && matches!(self.unaliased(*predicate)?, Column(_))
                        && ((matches!(self.unaliased(*truthy)?, Column(_))
                            && self.same_canonical_key(*truthy, *falsy))
                            || self.same_trailing_padding_mask(*truthy, *falsy))
                    {
                        // Both branches already have the frame's height. The
                        // predicate cannot add rows or change their null mask.
                        operands.extend([*truthy, *falsy]);
                    } else {
                        operands.extend(inputs);
                    }
                }
                Alias { .. }
                | Inferred { .. }
                | BinaryExpr { .. }
                | Cast { .. }
                | Struct { .. }
                | ConcatList { .. }
                | ConcatArray { .. } => operands.extend(self.children(id)?),
            }
            pending.extend(operands.drain(..).map(|id| (id, child_epochs)));
        }
        height.effects.multiplicity = Provenance::merge(multiplicity);
        if !group_counts.is_empty() {
            // The number of groups can change a sibling's output length, but
            // a nonempty partition set cannot make its first row disappear.
            height.sibling_counts = Some((
                Provenance::merge(presence.iter().cloned()),
                Provenance::merge(
                    std::iter::once(height.effects.multiplicity.clone())
                        .chain(group_counts.iter().cloned()),
                ),
            ));
        }
        height.effects.presence = Provenance::merge(presence.into_iter().chain(group_counts));
        height.value_controls = Provenance::merge(value_controls);
        Ok(height)
    }

    // Call after evaluating the predicate or keys in a fresh expression scope.
    pub fn evaluated_elementwise(&self) -> Result<bool, LineageError> {
        for &(id, grouped) in self.memo.keys() {
            let expr = self.expression(id)?;
            if matches!(expr, ExprNode::StructEval { .. }) {
                if !self
                    .struct_evals
                    .get(&(id, grouped))
                    .is_some_and(|summary| summary.elementwise)
                {
                    return Ok(false);
                }
            } else if !Self::is_elementwise(expr) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn is_elementwise(expr: &ExprNode) -> bool {
        match expr {
            ExprNode::Column(_)
            | ExprNode::Field(_)
            | ExprNode::Element
            | ExprNode::ListAgg { .. }
            | ExprNode::ListEval { .. }
            | ExprNode::Literal { .. }
            | ExprNode::Alias { .. }
            | ExprNode::Inferred { .. }
            | ExprNode::Cast { .. }
            | ExprNode::BinaryExpr { .. }
            | ExprNode::Ternary { .. }
            | ExprNode::Struct { .. }
            | ExprNode::StructField { .. }
            | ExprNode::ConcatList { .. }
            | ExprNode::ConcatArray { .. } => true,
            ExprNode::Function { height, .. } => *height == FunctionHeight::Elementwise,
            _ => false,
        }
    }

    // Pointwise operands reorder with the input rows. Position-dependent values,
    // including fixed series literals, can change a filter or distinct count.
    fn permutation_equivariant(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
    ) -> Result<bool, LineageError> {
        self.order_independent_shape(roots, false)
    }

    fn order_independent_shape(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
        ignore_sequence: bool,
    ) -> Result<bool, LineageError> {
        let mut pending: Vec<_> = roots.into_iter().map(|id| (id, ignore_sequence)).collect();
        let mut visited = BTreeSet::new();
        while let Some((id, ignore_sequence)) = pending.pop() {
            if !visited.insert((id, ignore_sequence)) {
                continue;
            }
            let expr = self.expression(id)?;
            if let ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } = expr {
                pending.push((*input, ignore_sequence));
                continue;
            }
            if let ExprNode::StructEval { expr: recv, .. } = expr {
                if self
                    .struct_evals
                    .get(&(id, self.nonempty_group))
                    .is_some_and(|summary| summary.order_independent_shape)
                {
                    pending.push((*recv, ignore_sequence));
                    continue;
                }
                return Ok(false);
            }
            if ignore_sequence {
                match expr {
                    ExprNode::Sort { expr, .. } | ExprNode::SortBy { expr, .. } => {
                        pending.push((*expr, true));
                        continue;
                    }
                    ExprNode::Function { name, args, .. } if defers_sequence_order(name) => {
                        pending.extend(args.iter().map(|&arg| (arg, true)));
                        continue;
                    }
                    ExprNode::Filter { input, by } => {
                        pending.extend([(*input, false), (*by, false)]);
                        continue;
                    }
                    _ => {}
                }
            }
            if !(Self::is_elementwise(expr)
                || matches!(expr, ExprNode::Function { name, .. } if is_equivariant_uniqueness(name)))
                || matches!(
                    expr,
                    ExprNode::Literal {
                        is_series: true,
                        ..
                    }
                )
            {
                return Ok(false);
            }
            let children = self.children(id)?;
            // A pointwise transform can ignore an operand's permutation if
            // every other operand is a scalar literal.
            let mut varying = 0;
            if ignore_sequence {
                for &child in &children {
                    if !self.is_frame_constant_scalar(child)? {
                        varying += 1;
                    }
                }
            }
            let ignore_sequence = ignore_sequence && varying < 2;
            pending.extend(children.into_iter().map(|child| (child, ignore_sequence)));
        }
        Ok(true)
    }

    fn distinct_operand_multiset_is_order_invariant(
        &self,
        args: &[ExprId],
    ) -> Result<bool, LineageError> {
        self.order_independent_shape(args.iter().copied(), true)
    }

    fn uses_row_order(&self, id: ExprId) -> Result<bool, LineageError> {
        let mut pending = vec![id];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            if self.observes_input_order(id)? {
                return Ok(true);
            }
            match self.expression(id)? {
                ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } => {
                    pending.push(*input)
                }
                ExprNode::StructEval { expr, .. } => {
                    if self
                        .struct_evals
                        .get(&(id, self.nonempty_group))
                        .is_some_and(|summary| summary.uses_row_order)
                    {
                        return Ok(true);
                    }
                    pending.push(*expr);
                }
                _ => pending.extend(self.children(id)?),
            }
        }
        Ok(false)
    }

    fn is_order_invariant_reduction(&self, name: &str, args: &[ExprId]) -> bool {
        if self.distinct_multiset(name, args).is_some()
            || self.constant_reduction_operand(name, args).is_some()
            || self.matching_distinct_end(name, args)
            || self.sorted_value_set_endpoint(name, args)
        {
            return true;
        }
        match name {
            "sum" => args
                .first()
                .is_some_and(|&arg| self.has_exact_dtype(arg, 0, ExactDtype::Summable)),
            "product" => args
                .first()
                .is_some_and(|&arg| self.has_exact_dtype(arg, 0, ExactDtype::Integer)),
            "min" | "max" | "nan_min" | "nan_max" | "median" | "quantile" => args
                .first()
                .is_some_and(|&arg| self.has_exact_dtype(arg, 0, ExactDtype::Ordered)),
            // Floating-point statistics can observe order even on integer inputs.
            _ => {
                is_order_invariant_cardinality_or_boolean(name)
                    || matches!(
                        name,
                        "BitwiseFunction.And" | "BitwiseFunction.Or" | "BitwiseFunction.Xor"
                    )
            }
        }
    }

    fn exact_dtypes(&self, id: ExprId, start: usize) -> ExactDtypes {
        (start..)
            .take_while(|&depth| self.has_exact_dtype(id, depth, ExactDtype::Ordered))
            .map(|depth| {
                [
                    ExactDtype::Ordered,
                    ExactDtype::Integer,
                    ExactDtype::Summable,
                    ExactDtype::ScalarOrder,
                    ExactDtype::TieSafeOrder,
                ]
                .into_iter()
                .filter(|&kind| {
                    kind == ExactDtype::Ordered || self.has_exact_dtype(id, depth, kind)
                })
                .collect()
            })
            .collect()
    }

    fn exact_dtypes_with_float(&self, id: ExprId, start: usize) -> ExactDtypes {
        let mut exact = self.exact_dtypes(id, start);
        if start == 0 && self.has_exact_dtype(id, 0, ExactDtype::Float) {
            if exact.is_empty() {
                exact.push(BTreeSet::new());
            }
            exact[0].insert(ExactDtype::Float);
        }
        exact
    }

    fn has_exact_dtype(&self, id: ExprId, depth: usize, kind: ExactDtype) -> bool {
        use ExprNode::*;

        let mut pending = vec![((id, self.nonempty_group), depth, kind)];
        let mut visited = BTreeSet::new();
        while let Some(((id, grouped), depth, kind)) = pending.pop() {
            if !visited.insert(((id, grouped), depth, kind)) {
                continue;
            }
            let child = |id, depth, kind| ((id, grouped), depth, kind);
            match self.arena.get(&id) {
                Some(Element)
                    if self.element.as_ref().is_some_and(|element| {
                        element
                            .exact
                            .get(depth)
                            .is_some_and(|kinds| kinds.contains(&kind))
                    }) => {}
                Some(Field(name))
                    if self
                        .struct_scope
                        .as_ref()
                        .and_then(|scope| scope.field_exact_dtypes.get(name))
                        .and_then(|exact| exact.get(depth))
                        .is_some_and(|kinds| kinds.contains(&kind)) => {}
                Some(ListAgg { .. } | ListEval { .. })
                    if self
                        .list_aggregations
                        .get(&(id, grouped))
                        .and_then(|aggregation| aggregation.exact.get(depth))
                        .is_some_and(|kinds| kinds.contains(&kind)) => {}
                Some(Column(name)) => {
                    if !self.schema.iter().any(|field| {
                        field.name == *name && field_has_exact_dtype(field, depth, kind)
                    }) {
                        return false;
                    }
                }
                Some(Cast { dtype, .. } | Literal { dtype, .. })
                    if dtype_is_exact(dtype, depth, kind) => {}
                Some(Len) if depth == 0 && kind != ExactDtype::Float => {}
                Some(Function { name, .. })
                    if depth == 0
                        && kind != ExactDtype::Float
                        && name == "RangeFunction.IntRange" => {}
                Some(Function { name, .. })
                    if depth == 0 && kind == ExactDtype::Float && returns_float(name) => {}
                Some(
                    Alias { expr, .. }
                    | Inferred { expr, .. }
                    | Sort { expr, .. }
                    | SortBy { expr, .. }
                    | Filter { input: expr, .. },
                ) => pending.push(child(*expr, depth, kind)),
                Some(Explode { expr, .. }) => pending.push(child(*expr, depth + 1, kind)),
                Some(Slice { input, .. } | Gather { expr: input, .. }) => {
                    pending.push(child(*input, depth, kind));
                }
                Some(ConcatList { args, length_args })
                    if depth > 0 || kind == ExactDtype::Ordered =>
                {
                    pending.extend(args.iter().map(|arg| {
                        let depth =
                            depth.saturating_sub(1) + usize::from(length_args.contains(arg));
                        child(*arg, depth, kind)
                    }));
                }
                Some(Struct { fields })
                    if depth == 0
                        && matches!(kind, ExactDtype::Ordered | ExactDtype::TieSafeOrder) =>
                {
                    pending.extend(fields.iter().map(|field| child(field.expr, depth, kind)));
                }
                Some(StructEval { .. })
                    if depth == 0
                        && matches!(kind, ExactDtype::Ordered | ExactDtype::TieSafeOrder)
                        && self
                            .struct_evals
                            .get(&(id, grouped))
                            .is_some_and(|summary| {
                                summary.fields_complete
                                    && !summary.field_exact_dtypes.is_empty()
                                    && summary.field_exact_dtypes.values().all(|exact| {
                                        exact.first().is_some_and(|kinds| kinds.contains(&kind))
                                    })
                            }) => {}
                Some(StructField { expr, name }) => {
                    if let Ok(base_id) = self.unaliased_id(*expr) {
                        if self
                            .struct_evals
                            .get(&(base_id, grouped))
                            .and_then(|summary| summary.field_exact_dtypes.get(name))
                            .and_then(|exact| exact.get(depth))
                            .is_some_and(|kinds| kinds.contains(&kind))
                        {
                            continue;
                        }
                    }
                    let Some(sources) = self.dtype_sources(vec![DtypeSource::Expr(id)], grouped)
                    else {
                        return false;
                    };
                    for source in sources {
                        match source {
                            DtypeSource::Expr(field) => pending.push(child(field, depth, kind)),
                            DtypeSource::Display(dtype) if dtype_is_exact(dtype, depth, kind) => {}
                            DtypeSource::Field(field)
                                if field_has_exact_dtype(field, depth, kind) => {}
                            _ => return false,
                        }
                    }
                }
                Some(Window { .. })
                    if self
                        .window_exact
                        .get(&(id, grouped))
                        .and_then(|exact| exact.get(depth))
                        .is_some_and(|kinds| kinds.contains(&kind)) => {}
                Some(BinaryExpr { op, .. })
                    if depth == 0 && kind != ExactDtype::Float && is_comparison(op) => {}
                Some(BinaryExpr { left, op, right })
                    if depth == 0
                        && kind == ExactDtype::Float
                        && canonical_operator(op) == "TrueDivide" =>
                {
                    for operand in [*left, *right] {
                        if !self.has_exact_dtype(operand, 0, ExactDtype::Integer) {
                            pending.push(child(operand, 0, ExactDtype::Float));
                        }
                    }
                }
                Some(BinaryExpr { left, op, right })
                    if depth == 0 && kind == ExactDtype::Float && is_numeric_arithmetic(op) =>
                {
                    let (left, right) = (*left, *right);
                    if self.integer_literal(left).ok().flatten().is_some() {
                        pending.push(child(right, depth, kind));
                    } else if self.integer_literal(right).ok().flatten().is_some() {
                        pending.push(child(left, depth, kind));
                    } else {
                        pending.extend([child(left, depth, kind), child(right, depth, kind)]);
                    }
                }
                Some(BinaryExpr { left, op, right })
                    if kind != ExactDtype::Float
                        && matches!(
                            canonical_operator(op),
                            "Plus"
                                | "Minus"
                                | "Multiply"
                                | "FloorDivide"
                                | "Modulus"
                                | "And"
                                | "Or"
                                | "Xor"
                        ) =>
                {
                    pending.extend([
                        child(*left, depth, ExactDtype::Integer),
                        child(*right, depth, ExactDtype::Integer),
                    ]);
                }
                Some(Ternary { truthy, falsy, .. }) => {
                    pending.extend([child(*truthy, depth, kind), child(*falsy, depth, kind)]);
                }
                Some(Function { name, options, .. })
                    if depth == 0
                        && kind != ExactDtype::Float
                        && is_exact_function_output(name, options.as_deref(), kind) => {}
                Some(Function { name, args, .. }) if !args.is_empty() => {
                    let next = match list_operation(name) {
                        Some("Get" | "First" | "Last") => (args[0], depth + 1, kind),
                        Some("Sum") if depth == 0 => (
                            args[0],
                            1,
                            if kind == ExactDtype::Float {
                                kind
                            } else {
                                ExactDtype::Summable
                            },
                        ),
                        Some("Min" | "Max") => (args[0], depth + 1, kind),
                        Some("Sort" | "Unique" | "Unique(stable)")
                            if depth > 0 || kind == ExactDtype::Ordered =>
                        {
                            (args[0], depth, kind)
                        }
                        _ if list_preserves_element_order_dependency(name) => {
                            (args[0], depth, kind)
                        }
                        _ if defers_sequence_order(name) => (args[0], depth, kind),
                        _ if matches!(name.as_str(), "fill_null" | "coalesce") => {
                            pending.extend(
                                self.reachable_fallbacks(args, grouped)
                                    .iter()
                                    .map(|&arg| child(arg, depth, kind)),
                            );
                            continue;
                        }
                        _ if kind == ExactDtype::Float
                            && (null_preserving_numeric_unary(name) || name == "clip") =>
                        {
                            (args[0], depth, kind)
                        }
                        _ if matches!(name.as_str(), "negate" | "abs") => (
                            args[0],
                            depth,
                            if kind == ExactDtype::Float {
                                kind
                            } else {
                                ExactDtype::Integer
                            },
                        ),
                        _ if matches!(name.as_str(), "BooleanFunction.Not" | "sign")
                            && kind != ExactDtype::Float =>
                        {
                            (args[0], depth, ExactDtype::Integer)
                        }
                        _ => return false,
                    };
                    pending.push(child(next.0, next.1, next.2));
                }
                Some(Agg { name, .. })
                    if depth == 0
                        && kind == ExactDtype::Ordered
                        && name == "StringFunction.ConcatVertical" => {}
                Some(Agg { name, .. })
                    if depth == 0
                        && kind != ExactDtype::Float
                        && (is_order_invariant_cardinality_or_boolean(name)
                            || matches!(
                                name.as_str(),
                                "arg_min" | "arg_max" | "index_of" | "BooleanFunction.IsSorted"
                            )) => {}
                Some(Agg { name, args }) if args.len() == 1 => {
                    let next = match name.as_str() {
                        "sum" | "product" if depth == 0 && kind == ExactDtype::Float => (0, kind),
                        "sum" if depth == 0 => (0, ExactDtype::Summable),
                        "product" if depth == 0 => (0, ExactDtype::Integer),
                        "min" | "max" | "nan_min" | "nan_max" | "first" | "last"
                        | "first_non_null" | "last_non_null" => (depth, kind),
                        "implode" if depth > 0 || kind == ExactDtype::Ordered => {
                            (depth.saturating_sub(1), kind)
                        }
                        _ => return false,
                    };
                    pending.push(child(args[0], next.0, next.1));
                }
                _ => return false,
            }
        }
        true
    }

    // Length-dependent expressions can be frame-dependent without reading its order.
    fn frame_order_independent(&self, roots: &[ExprId]) -> Result<bool, LineageError> {
        self.frame_independent(roots, true)
    }

    fn frame_independent(&self, roots: &[ExprId], allow_len: bool) -> Result<bool, LineageError> {
        let mut pending = roots.to_vec();
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let expr = self.expression(id)?;
            if matches!(
                expr,
                ExprNode::Column(_)
                    | ExprNode::Field(_)
                    | ExprNode::Element
                    | ExprNode::Opaque { .. }
                    | ExprNode::Inferred { .. }
                    | ExprNode::Window { .. }
                    | ExprNode::Function {
                        height: FunctionHeight::Unknown,
                        ..
                    }
            ) {
                return Ok(false);
            }
            let children = self.children(id)?;
            if children.is_empty()
                && !matches!(expr, ExprNode::Literal { .. })
                && !(allow_len && matches!(expr, ExprNode::Len))
            {
                return Ok(false);
            }
            pending.extend(children);
        }
        Ok(true)
    }

    fn is_frame_height_range(
        &self,
        args: &[ExprId],
        step: Option<&str>,
    ) -> Result<bool, LineageError> {
        let [start, end] = *args else {
            return Ok(false);
        };
        if step.and_then(int_range_step) != Some(1)
            || !matches!(self.unaliased(start)?, ExprNode::Literal { value, is_series: false, .. } if value == "0")
        {
            return Ok(false);
        }
        let end = match self.unaliased(end)? {
            // Narrow range bounds use a strict cast and reject an overflowing length.
            ExprNode::Cast {
                expr,
                dtype,
                options,
                ..
            } if matches!(dtype.as_str(), "Int64" | "UInt64" | "Int128")
                || (*options == Some(0)
                    && matches!(
                        dtype.as_str(),
                        "Int8" | "Int16" | "Int32" | "UInt8" | "UInt16" | "UInt32"
                    )) =>
            {
                self.unaliased(*expr)?
            }
            end => end,
        };
        Ok(matches!(end, ExprNode::Len))
    }

    pub(super) fn is_frame_constant_scalar(&self, root: ExprId) -> Result<bool, LineageError> {
        use ExprNode::*;

        let mut pending = vec![root];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let expr = self.expression(id)?;
            match expr {
                Column(name) if column(self.columns, self.node, name)?.is_frame_constant_scalar => {
                }
                Len
                | Agg { .. }
                | MinMaxBy { .. }
                | Gather { scalar: true, .. }
                | Literal {
                    is_series: false, ..
                } => {}
                ListAgg { input, .. }
                    if self.list_aggregations[&(id, self.nonempty_group)]
                        .broadcast_height
                        .is_none() =>
                {
                    pending.push(*input);
                }
                ListEval { input, .. } => pending.push(*input),
                StructEval { .. }
                    if self
                        .struct_evals
                        .get(&(id, self.nonempty_group))
                        .is_some_and(|summary| summary.frame_constant_scalar) => {}
                _ if Self::is_elementwise(expr)
                    && !matches!(
                        expr,
                        Column(_)
                            | Field(_)
                            | Element
                            | ListAgg { .. }
                            | ListEval { .. }
                            | Literal { .. }
                    ) =>
                {
                    pending.extend(self.children(id)?);
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    fn frame_scalar_partition(&self, keys: &[ExprId]) -> Result<bool, LineageError> {
        for &key in keys {
            if !self.is_frame_constant_scalar(key)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn list_ignores_element_order(&self, name: &str, args: &[ExprId]) -> bool {
        match list_operation(name) {
            Some("Sum") => args
                .first()
                .is_some_and(|&arg| self.has_exact_dtype(arg, 1, ExactDtype::Summable)),
            Some("Min" | "Max" | "Median" | "Sort") => args
                .first()
                .is_some_and(|&arg| self.has_exact_dtype(arg, 1, ExactDtype::Ordered)),
            Some("NUnique" | "CountMatches" | "Contains" | "Any" | "All" | "NullCount") => true,
            _ => false,
        }
    }

    fn window_body_has_known_permutation(&self, id: ExprId) -> Result<bool, LineageError> {
        if let ExprNode::SortBy {
            expr,
            by,
            stable: Some(_),
        } = self.unaliased(id)?
        {
            return self.permutation_equivariant(std::iter::once(*expr).chain(by.iter().copied()));
        }
        self.permutation_equivariant([id])
    }

    fn window_body_is_row_local(&self, id: ExprId) -> Result<bool, LineageError> {
        let mut pending = vec![id];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let expr = self.expression(id)?;
            match expr {
                ExprNode::Literal {
                    is_series: true, ..
                } => return Ok(false),
                ExprNode::ListAgg { input, .. }
                    if self.list_aggregations[&(id, self.nonempty_group)]
                        .broadcast_height
                        .is_none() =>
                {
                    pending.push(*input);
                }
                ExprNode::ListEval { input, .. } => pending.push(*input),
                ExprNode::StructEval { expr: recv, .. }
                    if self
                        .struct_evals
                        .get(&(id, self.nonempty_group))
                        .is_some_and(|summary| summary.row_local) =>
                {
                    pending.push(*recv);
                }
                _ if Self::is_elementwise(expr)
                    && !matches!(expr, ExprNode::ListAgg { .. } | ExprNode::ListEval { .. }) =>
                {
                    pending.extend(self.children(id)?);
                }
                ExprNode::Function { name, args, .. } if is_equivariant_uniqueness(name) => {
                    pending.extend(args);
                }
                _ => {
                    let height = self.projection_height([id])?;
                    if !height.is_fixed() || height.has_series_literal {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    fn scatter_order(&self, rows: Option<&RowSources>) -> Option<ScatterOrder> {
        let mut local_epochs = rows?
            .epochs
            .keys()
            .filter(|epoch| !self.row_sources.epochs.contains_key(*epoch));
        let order = match local_epochs.next()? {
            OrderEpoch::IndependentSeries {
                descending,
                nulls_last,
            } => ScatterOrder::Sorted {
                descending: *descending,
                nulls_last: *nulls_last,
            },
            OrderEpoch::StableExprSort(sort) => ScatterOrder::StableSort(*sort),
            OrderEpoch::Reversed(domain, scope) if *domain == self.row_sources.reverse_domain => {
                // A reversal may act on a staged permutation. The base scope
                // is part of its signature, including those earlier epochs.
                return Some(ScatterOrder::Reversed(Rc::clone(scope)));
            }
            _ => return None,
        };
        local_epochs.next().is_none().then_some(order)
    }

    fn summarize_group_inputs(
        &self,
        roots: &[ExprId],
        in_generator: bool,
        ignores_order: bool,
    ) -> Result<GroupEvalSummary, LineageError> {
        let mut pending: Vec<_> = roots
            .iter()
            .map(|&id| (id, in_generator, ignores_order))
            .collect();
        let mut visited = BTreeSet::new();
        let mut summary = GroupEvalSummary::default();
        while let Some((id, in_generator, ignores_order)) = pending.pop() {
            if !visited.insert((id, in_generator, ignores_order)) {
                continue;
            }
            let expr = self.expression(id)?;
            if matches!(expr, ExprNode::StructField { .. }) {
                let mut cur = id;
                let mut path: Vec<String> = Vec::new();
                let mut seen = BTreeSet::new();
                let mut handled = false;
                loop {
                    if !seen.insert(cur) {
                        return Err(LineageError::ExpressionCycle(cur));
                    }
                    if let Some(rows) = self.permutation_rows.get(&(cur, self.nonempty_group)) {
                        let mut scope = Some(Rc::clone(rows));
                        for member in path.iter().rev() {
                            scope = scope.and_then(|r| r.member_scope(member));
                        }
                        if let Some(rows) = scope {
                            summary.rows.push(rows);
                            handled = true;
                        }
                        break;
                    }
                    match self.expression(cur)? {
                        ExprNode::Alias { expr, .. }
                        | ExprNode::Inferred { expr, .. }
                        | ExprNode::Cast { expr, .. } => cur = *expr,
                        ExprNode::StructField { expr, name } => {
                            path.push(name.clone());
                            cur = *expr;
                        }
                        ExprNode::Column(name) => {
                            path.reverse();
                            summary.column_paths.insert((name.clone(), path));
                            handled = true;
                            break;
                        }
                        ExprNode::Field(_) => {
                            summary.uses_receiver = true;
                            handled = true;
                            break;
                        }
                        ExprNode::Sort { .. } | ExprNode::SortBy { .. } => {
                            let mut scope = self
                                .sort_rows
                                .get(&(cur, self.nonempty_group))
                                .and_then(|sort| sort.rows.clone());
                            for member in path.iter().rev() {
                                scope = scope.and_then(|r| r.member_scope(member));
                            }
                            if let Some(rows) = scope {
                                summary.rows.push(rows);
                                handled = true;
                            }
                            break;
                        }
                        ExprNode::Window {
                            explode_mapping: false,
                            ..
                        } => {
                            let mut scope =
                                self.window_rows.get(&(cur, self.nonempty_group)).cloned();
                            for member in path.iter().rev() {
                                scope = scope.and_then(|r| r.member_scope(member));
                            }
                            if let Some(rows) = scope {
                                summary.rows.push(rows);
                                handled = true;
                            }
                            break;
                        }
                        ExprNode::Struct { .. } | ExprNode::StructEval { .. } => {
                            let mut scope = self
                                .struct_rows
                                .get(&(cur, self.nonempty_group))
                                .map(|s| Rc::clone(&s.rows));
                            for member in path.iter().rev() {
                                scope = scope.and_then(|r| r.member_scope(member));
                            }
                            if let Some(rows) = scope {
                                summary.rows.push(rows);
                                handled = true;
                            }
                            break;
                        }
                        _ => break,
                    }
                }
                if handled {
                    continue;
                }
            }
            match expr {
                ExprNode::Column(name) => {
                    summary.column_paths.insert((name.clone(), Vec::new()));
                }
                ExprNode::Opaque {
                    referenced_columns, ..
                } => {
                    for name in referenced_columns {
                        summary.column_paths.insert((name.clone(), Vec::new()));
                    }
                }
                ExprNode::Field(_) => summary.uses_receiver = true,
                ExprNode::Len => summary.observes_membership |= in_generator,
                ExprNode::Agg { name, args }
                    if matches!(name.as_str(), "null_count" | "BooleanFunction.HasNulls")
                        && args.len() == 1 =>
                {
                    if !self.get(args[0]).outer_non_null {
                        summary.observes_membership |=
                            self.projection_height([args[0]])?.inherits_input;
                        pending.push((args[0], in_generator, true));
                    }
                }
                ExprNode::Agg { name, args }
                    if name == "len"
                        && self
                            .projection_height(args.iter().copied())?
                            .preserves_input_height() =>
                {
                    summary.observes_membership |= in_generator;
                }
                ExprNode::Agg { name, args } if self.is_order_invariant_reduction(name, args) => {
                    if let Some((&receiver, settings)) = args.split_first() {
                        pending.push((receiver, in_generator, true));
                        pending.extend(settings.iter().map(|&arg| (arg, in_generator, false)));
                    }
                }
                ExprNode::Sort { expr, .. } | ExprNode::SortBy { expr, .. } if ignores_order => {
                    pending.push((*expr, in_generator, true));
                    pending.extend(
                        self.sort_rows[&(id, self.nonempty_group)]
                            .height_keys
                            .iter()
                            .map(|&key| (key, in_generator, false)),
                    );
                }
                ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } => {
                    pending.push((*input, in_generator, false))
                }
                ExprNode::StructEval {
                    expr: recv,
                    with_fields,
                    ..
                } => {
                    if let Some(nested) = self.struct_evals.get(&(id, self.nonempty_group)) {
                        let elem = nested.elementwise && !nested.has_outer_col;
                        let eval_ignores_order = ignores_order && elem;
                        let mode =
                            (usize::from(in_generator) << 1) | usize::from(eval_ignores_order);
                        let eval_summary = &nested.group_evals[mode];
                        summary.observes_membership |= eval_summary.observes_membership;
                        summary.rows.extend(eval_summary.rows.iter().cloned());
                        summary
                            .column_paths
                            .extend(eval_summary.column_paths.iter().cloned());
                        if *with_fields
                            || eval_summary.uses_receiver
                            || !self.get(*recv).outer_non_null
                        {
                            pending.push((*recv, in_generator, eval_ignores_order));
                        }
                    } else {
                        pending.push((*recv, in_generator, false));
                    }
                }
                ExprNode::Window { .. } => {}
                _ if ignores_order && Self::is_elementwise(expr) => {
                    let children = self.children(id)?;
                    let mut row_operands = 0;
                    if children.len() > 1 {
                        for &child in &children {
                            if !self.is_frame_constant_scalar(child)? {
                                row_operands += 1;
                                if row_operands == 2 {
                                    break;
                                }
                            }
                        }
                    }
                    pending.extend(
                        children
                            .into_iter()
                            .map(|child| (child, in_generator, row_operands < 2)),
                    );
                }
                _ => {
                    let in_generator = in_generator
                        || matches!(
                            expr,
                            ExprNode::Function {
                                height: FunctionHeight::Generating,
                                ..
                            }
                        );
                    pending.extend(
                        self.children(id)?
                            .into_iter()
                            .map(|child| (child, in_generator, false)),
                    );
                }
            }
        }
        Ok(summary)
    }

    pub(super) fn group_inputs(
        &self,
        root: ExprId,
        input_rows: &RowSources,
    ) -> Result<GroupInputs, LineageError> {
        let mut pending = vec![(root, false, false)];
        let mut visited = BTreeSet::new();
        let mut inputs = GroupInputs::default();
        let frame = Rc::new(input_rows.frame_scope());
        while let Some((id, in_generator, ignores_order)) = pending.pop() {
            if !visited.insert((id, in_generator, ignores_order)) {
                continue;
            }
            let expr = self.expression(id)?;
            if matches!(expr, ExprNode::StructField { .. }) {
                if let (Some(rows), _) = self.inherited_scope_in(id, input_rows)? {
                    inputs.rows.push(rows);
                    continue;
                }
            }
            match expr {
                ExprNode::Column(name) => {
                    inputs.rows.push(Rc::clone(
                        input_rows.column_rows.get(name).unwrap_or(&frame),
                    ));
                }
                ExprNode::Opaque {
                    referenced_columns, ..
                } => {
                    inputs.rows.extend(
                        referenced_columns.iter().map(|name| {
                            Rc::clone(input_rows.column_rows.get(name).unwrap_or(&frame))
                        }),
                    );
                }
                ExprNode::Len => inputs.observes_membership |= in_generator,
                ExprNode::Agg { name, args }
                    if matches!(name.as_str(), "null_count" | "BooleanFunction.HasNulls")
                        && args.len() == 1 =>
                {
                    if !self.get(args[0]).outer_non_null {
                        inputs.observes_membership |=
                            self.projection_height([args[0]])?.inherits_input;
                        pending.push((args[0], in_generator, true));
                    }
                }
                ExprNode::Agg { name, args }
                    if name == "len"
                        && self
                            .projection_height(args.iter().copied())?
                            .preserves_input_height() =>
                {
                    inputs.observes_membership |= in_generator;
                }
                ExprNode::Agg { name, args } if self.is_order_invariant_reduction(name, args) => {
                    if let Some((&receiver, settings)) = args.split_first() {
                        pending.push((receiver, in_generator, true));
                        pending.extend(settings.iter().map(|&arg| (arg, in_generator, false)));
                    }
                }
                ExprNode::Sort { expr, .. } | ExprNode::SortBy { expr, .. } if ignores_order => {
                    pending.push((*expr, in_generator, true));
                    // The reduction ignores the permutation, but a key can
                    // still affect the number of values being reduced.
                    pending.extend(
                        self.sort_rows[&(id, self.nonempty_group)]
                            .height_keys
                            .iter()
                            .map(|&key| (key, in_generator, false)),
                    );
                }
                ExprNode::Field(_) => {}
                ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } => {
                    pending.push((*input, in_generator, false))
                }
                ExprNode::StructEval {
                    expr: recv,
                    with_fields,
                    ..
                } => {
                    if let Some(summary) = self.struct_evals.get(&(id, self.nonempty_group)) {
                        let elem = summary.elementwise && !summary.has_outer_col;
                        let eval_ignores_order = ignores_order && elem;
                        let mode =
                            (usize::from(in_generator) << 1) | usize::from(eval_ignores_order);
                        let eval_summary = &summary.group_evals[mode];
                        inputs.observes_membership |= eval_summary.observes_membership;
                        inputs.rows.extend(eval_summary.rows.iter().cloned());
                        for (col, path) in &eval_summary.column_paths {
                            let mut scope = input_rows.column_rows.get(col).cloned();
                            for member in path {
                                scope = scope.and_then(|rows| rows.member_scope(member));
                            }
                            inputs.rows.push(scope.unwrap_or_else(|| Rc::clone(&frame)));
                        }
                        if *with_fields
                            || eval_summary.uses_receiver
                            || !self.get(*recv).outer_non_null
                        {
                            pending.push((*recv, in_generator, eval_ignores_order));
                        }
                    } else {
                        pending.push((*recv, in_generator, false));
                    }
                }
                ExprNode::Window { .. } => {}
                _ if ignores_order && Self::is_elementwise(expr) => {
                    let children = self.children(id)?;
                    // A permutation can change how two row-varying operands
                    // pair up, even when the final reduction ignores order.
                    let mut row_operands = 0;
                    if children.len() > 1 {
                        for &child in &children {
                            if !self.is_frame_constant_scalar(child)? {
                                row_operands += 1;
                                if row_operands == 2 {
                                    break;
                                }
                            }
                        }
                    }
                    pending.extend(
                        children
                            .into_iter()
                            .map(|child| (child, in_generator, row_operands < 2)),
                    );
                }
                _ => {
                    // Generators run per group. Only their arguments can
                    // read the group's rows or length.
                    let in_generator = in_generator
                        || matches!(
                            expr,
                            ExprNode::Function {
                                height: FunctionHeight::Generating,
                                ..
                            }
                        );
                    pending.extend(
                        self.children(id)?
                            .into_iter()
                            .map(|child| (child, in_generator, false)),
                    );
                }
            }
        }
        Ok(inputs)
    }

    pub fn has_positional_operand(&self, id: ExprId) -> Result<bool, LineageError> {
        let mut pending = vec![id];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let expr = self.expression(id)?;
            match expr {
                ExprNode::Literal {
                    is_series: true, ..
                } => return Ok(true),
                ExprNode::Function {
                    height: FunctionHeight::Generating,
                    name,
                    ..
                } if name.starts_with("RangeFunction.")
                    || matches!(name.as_str(), "argwhere" | "arg_where") =>
                {
                    return Ok(true);
                }
                ExprNode::Function { name, args, .. } if name == "reverse" => {
                    pending.extend(args);
                }
                ExprNode::StructEval { expr: recv, .. } => {
                    if self
                        .struct_evals
                        .get(&(id, self.nonempty_group))
                        .is_some_and(|summary| summary.has_positional_operand)
                    {
                        return Ok(true);
                    }
                    pending.push(*recv);
                }
                _ if Self::is_elementwise(expr) => pending.extend(self.children(id)?),
                _ => {}
            }
        }
        Ok(false)
    }

    fn tracks_alignment(&self) -> bool {
        !self.row_sources.column_rows.is_empty()
            || !self.row_sources.position_epochs.is_empty()
            || !self.row_sources.epochs.is_empty()
            || !self.sort_rows.is_empty()
            || !self.permutation_rows.is_empty()
            || !self.window_rows.is_empty()
            || self.struct_scope.as_ref().is_some_and(|scope| {
                scope.receiver_rows.as_ref().is_some_and(|rows| {
                    !rows.column_rows.is_empty()
                        || !rows.position_epochs.is_empty()
                        || !rows.epochs.is_empty()
                        || !rows.branch_order.is_empty()
                        || !rows.cartesian_sides.is_empty()
                })
            })
    }

    fn canonical_sort_key(&mut self, id: ExprId) -> Result<Option<ExprId>, LineageError> {
        let order = postorder(
            id,
            |id| self.canonical_keys.contains_key(&id),
            |id| self.children(id),
            LineageError::ExpressionCycle,
        )?;
        for expr in order {
            let key = self.canonical_key_shape(expr)?;
            self.canonical_keys.insert(expr, key);
        }
        Ok(self.canonical_keys[&id])
    }

    fn same_canonical_key(&self, left: ExprId, right: ExprId) -> bool {
        self.canonical_keys
            .get(&left)
            .and_then(|key| *key)
            .is_some_and(|left| self.canonical_keys.get(&right).and_then(|key| *key) == Some(left))
    }

    fn canonical_key_shape(&self, id: ExprId) -> Result<Option<usize>, LineageError> {
        use ExprNode::*;

        let mut node = self.expression(id)?.clone();
        let mut binding = None;
        let children: Vec<&mut ExprId> = match &mut node {
            Column(name) => {
                let (node, original_name) = self.sort_domain.binding(name);
                binding = Some(node);
                *name = original_name;
                vec![]
            }
            Literal {
                is_series: false,
                dtype,
                known_len,
                non_null,
                ..
            } if !dtype.is_empty()
                && (!dtype.starts_with("Struct({") || *non_null == Some(false)) =>
            {
                *known_len = None;
                vec![]
            }
            Alias { expr, .. } => return Ok(self.canonical_keys[expr]),
            Cast { expr, dtype, .. } if !dtype.is_empty() => vec![expr],
            BinaryExpr { left, right, .. } => vec![left, right],
            Ternary {
                predicate,
                truthy,
                falsy,
            } => vec![predicate, truthy, falsy],
            Function { name, args, .. } if name == "reverse" && args.len() == 1 => {
                if let Some(key) = self.reversed_row_local_key(args[0])? {
                    return Ok(Some(key));
                }
                args.iter_mut().collect()
            }
            Function {
                name,
                args,
                height,
                options: Some(_),
                ..
            } if *height == FunctionHeight::Elementwise || name == "shift" => {
                args.iter_mut().collect()
            }
            Function { name, args, .. } if matches!(name.as_str(), "shift" | "fill_null") => {
                args.iter_mut().collect()
            }
            Window {
                function,
                partition_by,
                order_by,
                order_options,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            } if order_by.is_empty() || order_options.is_some() => std::iter::once(function)
                .chain(partition_by)
                .chain(order_by)
                .collect(),
            SortBy {
                expr,
                by,
                stable: Some(_),
            } => std::iter::once(expr).chain(by).collect(),
            ConcatList { args, length_args } => args.iter_mut().chain(length_args).collect(),
            ConcatArray { args, array_args } => args.iter_mut().chain(array_args).collect(),
            Struct { fields } => fields.iter_mut().map(|field| &mut field.expr).collect(),
            StructField { expr, .. } => vec![expr],
            _ => return Ok(None),
        };
        for child in children {
            let Some(key) = self.canonical_keys[child] else {
                return Ok(None);
            };
            *child = key;
        }
        Ok(Some(self.intern_key(binding, node)))
    }

    fn intern_key(&self, binding: Option<NodeId>, mut node: ExprNode) -> ExprId {
        if let ExprNode::BinaryExpr { left, op, right } = &mut node {
            *op = canonical_operator(op).to_owned();
            if matches!(
                op.as_str(),
                "And"
                    | "Or"
                    | "LogicalAnd"
                    | "LogicalOr"
                    | "Eq"
                    | "NotEq"
                    | "EqValidity"
                    | "NotEqValidity"
            ) && *left > *right
            {
                std::mem::swap(left, right);
            }
        }
        let mut interner = self.sort_interner.borrow_mut();
        let next = interner.shapes.len();
        *interner.shapes.entry((binding, node)).or_insert(next)
    }

    // Push a reversal through row-local operators. Every non-scalar operand
    // must cancel a reversal before the resulting key can match a plain key.
    fn reversed_row_local_key(&self, id: ExprId) -> Result<Option<ExprId>, LineageError> {
        use ExprNode::*;
        let reversed_inputs = |id| -> Result<Vec<ExprId>, LineageError> {
            Ok(match self.expression(id)? {
                Alias { expr, .. } => vec![*expr],
                Cast { expr, dtype, .. } if !dtype.is_empty() => vec![*expr],
                Function {
                    args,
                    options: Some(_),
                    ..
                } if args.len() == 1 && is_group_row_local_op(self.expression(id)?) => args.clone(),
                BinaryExpr { left, op, right }
                    if is_comparison(op)
                        || is_numeric_arithmetic(op)
                        || boolean_connective(op).is_some() =>
                {
                    vec![*left, *right]
                }
                _ => Vec::new(),
            })
        };
        let order = postorder(
            id,
            |_| false,
            reversed_inputs,
            LineageError::ExpressionCycle,
        )?;
        let mut reversed = BTreeMap::new();
        for id in order {
            let mut node = self.expression(id)?.clone();
            let operands: Vec<&mut ExprId> = match &mut node {
                Literal {
                    is_series: false, ..
                } => {
                    reversed.insert(id, self.canonical_keys[&id]);
                    continue;
                }
                Function { name, args, .. } if name == "reverse" && args.len() == 1 => {
                    reversed.insert(id, self.canonical_keys[&args[0]]);
                    continue;
                }
                Alias { expr, .. } => {
                    reversed.insert(id, reversed[expr]);
                    continue;
                }
                _ if reversed_inputs(id)?.is_empty() => {
                    reversed.insert(id, None);
                    continue;
                }
                Cast { expr, .. } => vec![expr],
                BinaryExpr { left, right, .. } => vec![left, right],
                Function { args, .. } => args.iter_mut().collect(),
                _ => unreachable!("only row-local operands are reversed"),
            };
            let mut complete = true;
            for operand in operands {
                if let Some(key) = reversed[operand] {
                    *operand = key;
                } else {
                    complete = false;
                    break;
                }
            }
            reversed.insert(id, complete.then(|| self.intern_key(None, node)));
        }
        Ok(reversed[&id])
    }

    fn canonical_order_key(
        &mut self,
        id: ExprId,
    ) -> Result<Option<CanonicalOrderKey>, LineageError> {
        let Some(shape) = self.canonical_sort_key(id)? else {
            return Ok(None);
        };
        Ok(Some((
            shape,
            self.alignment_scope(id)?.as_ref().map(SortScope::from),
        )))
    }

    fn stable_sort_epoch(
        &mut self,
        id: ExprId,
        by: &[ExprId],
        options: &StableSortOptions,
        scope: &RowSources,
    ) -> Result<OrderEpoch, LineageError> {
        let mut keys = Vec::with_capacity(by.len());
        for &key in by {
            let Some(key) = self.canonical_order_key(key)? else {
                return Ok(OrderEpoch::ExprPermutation(
                    self.node,
                    id,
                    self.nonempty_group,
                ));
            };
            keys.push(key);
        }
        let permutation = StablePermutation {
            base: self.sort_domain.base,
            group_node: self.nonempty_group.then_some(self.node),
            receiver: scope.into(),
            keys,
            options: options.clone(),
        };
        let mut interner = self.sort_interner.borrow_mut();
        let next = interner.permutations.len();
        Ok(OrderEpoch::StableExprSort(
            *interner.permutations.entry(permutation).or_insert(next),
        ))
    }

    fn exploded_window_epoch(
        &mut self,
        id: ExprId,
        partition_by: &[ExprId],
        order_by: &[ExprId],
        order_options: Option<WindowOrderOptions>,
        body_order: Option<WindowBodyOrder>,
    ) -> Result<OrderEpoch, LineageError> {
        let distinct = OrderEpoch::ExprPermutation(self.node, id, self.nonempty_group);
        let Some(body_order) = body_order else {
            return Ok(distinct);
        };
        if !order_by.is_empty() && order_options.is_none() {
            return Ok(distinct);
        }
        let mut keys = Vec::with_capacity(partition_by.len() + order_by.len());
        for &key in partition_by.iter().chain(order_by) {
            let Some(key) = self.canonical_order_key(key)? else {
                return Ok(distinct);
            };
            keys.push(key);
        }
        let order_by = keys.split_off(partition_by.len());
        Ok(OrderEpoch::ExplodedWindow(Rc::new(
            ExplodedWindowPermutation {
                node: self.node,
                grouped: self.nonempty_group,
                partitions: keys,
                order_by,
                order_options,
                frame: self.row_sources.as_ref().into(),
                body_order,
            },
        )))
    }

    fn scattered_window_epoch(
        &mut self,
        id: ExprId,
        partition_by: &[ExprId],
        order: Option<ScatterOrder>,
    ) -> Result<OrderEpoch, LineageError> {
        let distinct = OrderEpoch::ExprPermutation(self.node, id, self.nonempty_group);
        let Some(order) = order else {
            return Ok(distinct);
        };
        let mut partitions = Vec::with_capacity(partition_by.len());
        for &key in partition_by {
            let Some(key) = self.canonical_order_key(key)? else {
                return Ok(distinct);
            };
            partitions.push(key);
        }
        Ok(OrderEpoch::ScatteredWindow(Rc::new(
            ScatteredWindowPermutation {
                domain: self.row_sources.reverse_domain,
                partitions,
                order,
            },
        )))
    }

    pub(super) fn paired_control(
        &self,
        operands: impl IntoIterator<Item = ExprId>,
        include_aggregates: bool,
    ) -> Result<Provenance, LineageError> {
        if !self.tracks_alignment() {
            return Ok(Provenance::default());
        }
        let mut scopes = Vec::new();
        for operand in operands {
            if !include_aggregates
                && (self.is_frame_constant_scalar(operand)?
                    || self
                        .memo
                        .get(&(operand, self.nonempty_group))
                        .is_some_and(|v| v.outer_all_null))
            {
                continue;
            }
            scopes.extend(if include_aggregates {
                self.collect_referenced_rows([operand], RowReferences::Aligned)?
            } else {
                self.alignment_scope(operand)?
            });
        }
        Ok(Self::paired_scope_control(&scopes))
    }

    fn paired_scope_control(scopes: &[RowSources]) -> Provenance {
        RowSources::paired_order(scopes).map_or_else(Provenance::default, |order| {
            Provenance::merge(
                std::iter::once(order)
                    .chain(scopes.iter().map(|rows| rows.all().without_row_counts())),
            )
        })
    }

    fn observes_input_order(&self, id: ExprId) -> Result<bool, LineageError> {
        let observes = match self.expression(id)? {
            ExprNode::Gather { .. } | ExprNode::MinMaxBy { .. } => true,
            ExprNode::Slice {
                input,
                offset,
                length,
            } => {
                let (start, len) = self.literal_slice_bounds(*offset, *length)?;
                len != Some(0) && !self.slice_retains_all(*input, start, len)
            }
            ExprNode::Agg { name, args } => !self.is_order_invariant_reduction(name, args),
            ExprNode::Function { name, height, .. } => {
                (*height == FunctionHeight::Preserving && !is_equivariant_uniqueness(name))
                    || matches!(
                        name.as_str(),
                        "gather_every"
                            | "rle"
                            | "arg_unique"
                            | "unique"
                            | "unique_stable"
                            | "gather"
                            | "slice"
                            | "head"
                            | "tail"
                            | "diff"
                            | "sample"
                            | "sample_n"
                            | "sample_frac"
                    )
                    || *height == FunctionHeight::Unknown
            }
            ExprNode::TopKBy { by, .. } => !by.is_empty(),
            _ => false,
        };
        Ok(observes && !self.frame_order_independent(&self.children(id)?)?)
    }

    fn window_partitions(&self, keys: &[ExprId]) -> Result<Provenance, LineageError> {
        let mut deps = Provenance::merge(
            keys.iter()
                .map(|&key| self.get(key).into_list_value().without_row_order()),
        )
        .with_control(&self.paired_control(keys.iter().copied(), false)?);
        if let Some(rows) = self.referenced_rows(keys.iter().copied())? {
            let controls = rows.all().without_covered_row_counts(&deps);
            deps = deps.with_control(&controls);
        }
        Ok(deps.indirect(Window, "window partition"))
    }

    pub(super) fn varying_partition_keys(
        &self,
        keys: &[ExprId],
    ) -> Result<Vec<ExprId>, LineageError> {
        let mut varying = Vec::new();
        for &key in keys {
            if !self.is_frame_constant_scalar(key)? {
                varying.push(key);
            }
        }
        Ok(varying)
    }

    fn has_ordered_window_scope(&self, id: ExprId) -> Result<bool, LineageError> {
        Ok(matches!(
            self.expression(id)?,
            ExprNode::Window { order_by, rolling: false, explode_mapping, join_mapping, .. }
                if !order_by.is_empty() && !(*explode_mapping && *join_mapping)
        ))
    }

    fn window_scope(&self, id: ExprId, function: ExprId) -> Result<RowSources, LineageError> {
        let ExprNode::Window {
            partition_by,
            order_by,
            ..
        } = self.expression(id)?
        else {
            unreachable!()
        };
        let mut rows = self.row_sources.as_ref().clone();
        let partition_by = self.varying_partition_keys(partition_by)?;
        let scalar_partition = partition_by.is_empty();
        if !order_by.is_empty() || !scalar_partition {
            rows.reverse_domain = ReverseDomain::Expression(self.node, id);
        }
        if !scalar_partition && rows.height().is_empty() {
            // A fixed-height frame can still have variable-sized partitions.
            rows.add_multiplicity(self.window_partitions(&partition_by)?);
        }
        let group_to_rows = matches!(
            self.expression(id)?,
            ExprNode::Window {
                explode_mapping: false,
                join_mapping: false,
                ..
            }
        );
        if !self.has_ordered_window_scope(id)?
            || (group_to_rows && self.permutation_equivariant([function])?)
        {
            return Ok(rows);
        }
        let order_by = self.varying_partition_keys(order_by)?;
        if order_by.is_empty() {
            return Ok(rows);
        }
        let alignment = self.paired_control(
            std::iter::once(function).chain(partition_by.iter().chain(&order_by).copied()),
            true,
        )?;
        let ordering = self.window_order(&order_by, true)?.with_control(&alignment);
        rows.add_ordering(ordering.clone());
        rows.add_epoch(
            &OrderEpoch::ScopedInput(self.node, id, self.nonempty_group),
            &ordering,
        );
        Ok(rows)
    }

    fn window_order(&self, keys: &[ExprId], observed: bool) -> Result<Provenance, LineageError> {
        let mut deps = self.many(keys);
        if observed {
            if let Some(rows) = self.referenced_rows(keys.iter().copied())? {
                let controls = Provenance::merge(
                    std::iter::once(rows.all().without_covered_row_counts(&deps))
                        .chain(rows.branch_order.into_values()),
                );
                deps = deps.with_control(&controls);
            }
        }
        Ok(deps.indirect(Window, "window ordering"))
    }

    fn get(&self, id: ExprId) -> Provenance {
        self.memo[&(id, self.nonempty_group)].as_ref().clone()
    }

    fn many(&self, ids: &[ExprId]) -> Provenance {
        Provenance::merge(
            ids.iter()
                .map(|&id| self.get(id).into_list_value().expose_zero_padding()),
        )
    }

    fn reduction_operand(&self, id: ExprId, name: &str) -> Provenance {
        let value = self.get(id);
        let can_reorder = self
            .row_sources
            .epochs
            .keys()
            .any(|epoch| matches!(epoch, OrderEpoch::ScopedInput(..)));
        match name {
            "sum" if self.has_exact_dtype(id, 0, ExactDtype::Summable) => {
                value.without_null_padding().without_zero_padding()
            }
            "sum" | "count" | "min" | "max" | "mean" | "median" | "product" | "std" | "var"
            | "quantile" | "first_non_null" | "last_non_null" => value.without_null_padding(),
            "arg_min" | "arg_max" if value.unique_values && !can_reorder => {
                value.without_padding_at(NullPadPosition::Trailing)
            }
            "first" if !can_reorder => value.without_padding_at(NullPadPosition::Trailing),
            "last" if !can_reorder => value.without_padding_at(NullPadPosition::Leading),
            _ => value,
        }
    }

    fn unordered_values(&self, args: &[ExprId]) -> Provenance {
        self.unordered_reduction_values(args, "")
    }

    fn unordered_reduction_values(&self, args: &[ExprId], name: &str) -> Provenance {
        let Some((&receiver, settings)) = args.split_first() else {
            return Provenance::default();
        };
        Provenance::merge(
            std::iter::once({
                let mut value = self.reduction_operand(receiver, name);
                value.row_order = None;
                if value.has_positional_null_mask {
                    // A permutation of the mask cannot change this reduction.
                    if let Some(mask) = &mut value.outer_nulls {
                        Rc::make_mut(mask).row_order = None;
                    }
                }
                value.into_list_value()
            })
            .chain(settings.iter().map(|&id| self.get(id).into_list_value())),
        )
    }

    fn with_cardinality_rows(
        &self,
        values: Provenance,
        operands: impl IntoIterator<Item = ExprId>,
    ) -> Result<Provenance, LineageError> {
        Ok(
            if let Some(rows) = self.collect_referenced_rows(operands, RowReferences::Values)? {
                let membership = rows.all().without_covered_row_counts(&values);
                values.with_control(&membership)
            } else {
                values
            },
        )
    }

    fn with_operand_height(
        &self,
        values: Provenance,
        name: &str,
        operands: impl IntoIterator<Item = ExprId>,
        counts_duplicates: bool,
    ) -> Result<Provenance, LineageError> {
        let operands: Vec<_> = operands.into_iter().collect();
        let height = self.projection_height(operands.iter().copied())?;
        let rows = height.operand_rows(&self.row_sources);
        let value_set_rows = if !counts_duplicates {
            match (name, operands.as_slice()) {
                ("min" | "max" | "n_unique" | "approx_n_unique", [arg]) => {
                    self.get(*arg).value_set_rows.clone()
                }
                (name, [arg]) if self.sorted_value_set_endpoint(name, &[*arg]) => {
                    self.get(*arg).value_set_rows.clone()
                }
                ("sum", [arg]) => self
                    .get(*arg)
                    .distinct_flags
                    .and_then(|flags| flags.value_set_rows),
                _ => None,
            }
        } else {
            None
        };
        let presence = value_set_rows.as_deref().unwrap_or(&rows.presence);
        let nullable = reduction_can_return_null_on_empty(name);
        let null_rows = if !nullable {
            Provenance::default()
        } else if matches!(name, "std" | "var" | "skew" | "kurtosis" | "corr" | "cov") {
            // These statistics can also require more than one input row.
            rows.all()
        } else if !self.nonempty_group
            || height.may_drop_rows
            || !height.effects.presence.is_empty()
        {
            presence.clone()
        } else {
            Provenance::default()
        };
        let members_cover_emptiness = self.sorted_value_set_endpoint(name, &operands)
            && values.members_cover_emptiness(&null_rows);
        let null_rows = Rc::new(null_rows.indirect(Aggregation, "reduction input row count"));
        let outer_nulls = nullable
            .then(|| Provenance::merge([values.outer_null_sources(), null_rows.as_ref().clone()]));
        let controls = match name {
            "len" => rows.height(),
            "BooleanFunction.IsEmpty" => rows.emptiness(),
            _ if counts_duplicates => {
                let ignores_zero_padding = name == "sum"
                    && operands.first().is_some_and(|&id| {
                        self.has_exact_dtype(id, 0, ExactDtype::Summable)
                            && !self.get(id).zero_padding().is_empty()
                    });
                if rows.materialized_padding && !ignores_zero_padding {
                    Provenance::merge([rows.all().without_row_counts(), rows.height()])
                } else {
                    rows.all()
                }
            }
            _ => presence.clone(),
        };
        let values = if matches!(name, "arg_min" | "arg_max")
            && height.inherits_input
            && height.exact.is_none_or(|len| len > 1)
            && !operands.first().is_some_and(|&arg| {
                let operand = self.get(arg);
                operand.unique_values
                    && operand.has_null_padding()
                    && operand.padding_position == NullPadPosition::Trailing
                    && !self
                        .row_sources
                        .epochs
                        .keys()
                        .any(|epoch| matches!(epoch, OrderEpoch::ScopedInput(..)))
            }) {
            values.with_control(&rows.padding_layout)
        } else {
            values
        };
        let mut value = Self::with_row_count(values, name, controls);
        if counts_duplicates && self.distinct_multiset(name, &operands).is_some() {
            // Duplicate-sensitive flag reductions read the height even when
            // the same source already provides the compared values.
            value = value.with_control(
                &rows
                    .height()
                    .indirect(Aggregation, "distinct flags input height"),
            );
        }
        if let Some(nulls) = outer_nulls {
            if !members_cover_emptiness && !null_rows.is_empty() {
                value = value.with_empty_reduction(&null_rows);
            }
            value.outer_nulls = Some(Rc::new(nulls));
        } else if matches!(
            name,
            "len"
                | "count"
                | "n_unique"
                | "approx_n_unique"
                | "sum"
                | "product"
                | "null_count"
                | "BooleanFunction.Any"
                | "BooleanFunction.All"
                | "BooleanFunction.HasNulls"
                | "BooleanFunction.IsEmpty"
                | "BooleanFunction.IsSorted"
                | "entropy"
        ) {
            value = value.with_non_null_outer();
        }
        Ok(value)
    }

    fn with_row_count(values: Provenance, name: &str, mut controls: Provenance) -> Provenance {
        // These count-like outputs already expose the source row count explicitly.
        if !matches!(
            name,
            "count" | "len" | "null_count" | "BooleanFunction.IsEmpty"
        ) {
            controls = controls.without_covered_row_counts(&values);
        }
        values.with_control(&controls.indirect(Aggregation, &format!("{name} input row count")))
    }

    fn is_untyped_null(&self, mut id: ExprId) -> bool {
        loop {
            match self.unaliased(id) {
                Ok(ExprNode::Cast { expr, .. }) => id = *expr,
                Ok(ExprNode::Literal {
                    dtype,
                    is_series: false,
                    ..
                }) => return dtype == "Null",
                _ => return false,
            }
        }
    }

    fn reachable_fallbacks<'b>(&self, args: &'b [ExprId], grouped: bool) -> &'b [ExprId] {
        match args.iter().position(|id| {
            self.memo
                .get(&(*id, grouped))
                .is_some_and(|v| v.outer_non_null)
        }) {
            Some(last) => &args[..=last],
            None => args,
        }
    }

    fn cast_value(
        &self,
        id: Option<ExprId>,
        target: &str,
        mut value: Provenance,
        source: Option<&str>,
        strict: bool,
    ) -> Provenance {
        if target == "Null" || source == Some("Null") {
            return Provenance::all_null();
        }
        let description = format!("cast to {target}");
        let members = self.cast_struct_members(id, target, &value, source, strict);
        let preserves = strict
            || (value.zero_or_one.is_some() && zero_or_one_dtype(target))
            || source.is_some_and(|from| cast_preserves_outer_nulls(from, target))
            || members.is_some();
        let padding = value.padding_is_only_null_source();
        let mask = value.mask_identity.clone();
        let non_null = value.outer_non_null;
        let all_null = value.outer_all_null;
        let nulls = value.outer_nulls.clone();
        let members = members.map(|fields| {
            let validity = value
                .outer_null_sources()
                .direct(Transformation, &description, false);
            let validity = if value.positional_shift_nulls {
                validity.without_covered_row_counts(&Provenance::merge(
                    fields.values().map(Provenance::value_paths),
                ))
            } else {
                validity
            };
            (fields, validity)
        });
        let positional = preserves.then(|| value.take_positional_nulls()).flatten();
        let mut cast = if let Some((fields, validity)) = members {
            value.rebuild_cast_struct(fields, validity)
        } else if let Some((element, (from, to))) = value
            .element
            .clone()
            .zip(
                source
                    .and_then(container_inner)
                    .zip(container_inner(target)),
            )
            .filter(|_| preserves)
        {
            value.list_elements = value.list_elements.take().map(|slots| {
                Rc::new(
                    slots
                        .iter()
                        .cloned()
                        .map(|slot| self.cast_value(None, to, slot, Some(from), strict))
                        .collect(),
                )
            });
            let element = self.cast_value(None, to, (*element).clone(), Some(from), strict);
            let mut shape = value.outer_null_sources();
            if let Some(len) = &value.list_length {
                shape = shape.with_control(len);
            }
            let flat = element
                .output_value()
                .with_control(&shape)
                .transform_struct(&description);
            let slots = value.alternative_slots.take().map(|slots| {
                Rc::new(
                    Rc::unwrap_or_clone(slots)
                        .into_iter()
                        .map(|(k, slot)| (k, self.cast_value(None, to, slot, Some(from), strict)))
                        .collect(),
                )
            });
            let mut result = value.replace_container_value(flat, element);
            result.alternative_slots = slots;
            result
        } else if is_list_dtype(target) {
            value.element = None;
            value.transform_struct(&description)
        } else {
            value
                .into_list_value()
                .direct(Transformation, &description, false)
        };
        cast.outer_all_null = all_null;
        cast.outer_non_null = preserves && non_null;
        cast.outer_nulls = preserves.then_some(nulls).flatten();
        if preserves {
            cast.mask_identity = mask;
            cast.padding_base_non_null = padding;
        }
        cast.restore_positional_nulls(positional);
        if let Some(width) = array_width(target).or_else(|| {
            target
                .starts_with("List(")
                .then(|| source.and_then(array_width))
                .flatten()
        }) {
            cast.fixed_list_len = Some(width);
            if preserves && source.and_then(array_width).is_some() {
                cast.list_length = Some(Rc::new(cast.outer_null_sources()));
            }
        }
        cast
    }

    // Polars matches fields by name and supplies null for each missing target member.
    fn cast_struct_members(
        &self,
        id: Option<ExprId>,
        target: &str,
        source: &Provenance,
        source_dtype: Option<&str>,
        strict: bool,
    ) -> Option<Columns> {
        let mut targets = display_struct_fields(target)?;
        let known = source.members.as_ref();
        let inputs = id.and_then(|id| match self.unaliased(id).ok()? {
            ExprNode::Struct { fields } => Some(
                fields
                    .iter()
                    .map(|f| (f.output_name.as_str(), f.expr))
                    .collect::<BTreeMap<_, _>>(),
            ),
            _ => None,
        });
        let source_fields = source_dtype
            .and_then(display_struct_fields)
            .and_then(|fields| fields.collect::<Option<BTreeMap<_, _>>>());
        if known.is_none() && source_fields.is_none() {
            // Polars wraps a scalar in the single target field. In a LazyFrame
            // a null scalar can also produce an outer null struct.
            let dtype = source_dtype?;
            if dtype.starts_with("Struct") || is_list_dtype(dtype) || dtype.is_empty() {
                return None;
            }
            let (name, target) = targets.next()??;
            return targets.next().is_none().then(|| {
                Columns::from([(
                    name,
                    self.cast_value(id, target, source.clone(), Some(dtype), strict),
                )])
            });
        }
        let mut members = Columns::new();
        for field in targets {
            let (name, dtype) = field?;
            let missing = source_fields
                .as_ref()
                .is_some_and(|fs| !fs.contains_key(&name))
                || (known.is_some_and(|fs| !fs.contains_key(&name))
                    && source.opaque_members.is_none());
            let member = if missing || dtype == "Null" {
                Provenance::all_null()
            } else {
                let inner = inputs
                    .as_ref()
                    .and_then(|fs| fs.get(name.as_str()))
                    .copied();
                let from = source_fields
                    .as_ref()
                    .and_then(|fs| fs.get(&name).copied())
                    .or_else(|| inner.and_then(|id| self.integer_dtype(id)));
                self.cast_value(
                    inner,
                    dtype,
                    source.struct_field(&name, "as_struct").observe_nulls(),
                    from,
                    strict,
                )
            };
            members.insert(name, member);
        }
        Some(members)
    }

    fn dtype_sources(
        &self,
        sources: Vec<DtypeSource<'a>>,
        grouped: bool,
    ) -> Option<Vec<DtypeSource<'a>>> {
        use ExprNode::*;

        let mut pending: Vec<_> = sources.into_iter().map(|s| (s, Vec::new())).collect();
        let mut resolved = Vec::new();
        let mut visited = BTreeSet::new();
        while let Some((source, mut path)) = pending.pop() {
            let mut push_arms = |id, arms: &[ExprId]| {
                // A shared conditional may be reached through different field projections.
                if visited.insert((id, path.clone())) {
                    pending.extend(
                        arms.iter()
                            .filter(|&&arm| !self.is_untyped_null(arm))
                            .map(|&arm| (DtypeSource::Expr(arm), path.clone())),
                    );
                }
            };
            let next = match source {
                DtypeSource::Expr(id) => match self.unaliased(id).ok()? {
                    StructField { expr, name } => {
                        path.push(name.as_str());
                        DtypeSource::Expr(*expr)
                    }
                    Column(name) => {
                        DtypeSource::Field(self.schema.iter().find(|field| field.name == *name)?)
                    }
                    Field(name) => {
                        let sources = self.struct_scope.as_ref()?.field_dtypes.get(name)?;
                        for &src in sources {
                            pending.push((src, path.clone()));
                        }
                        continue;
                    }
                    Element => {
                        let element = self.element.as_ref()?;
                        if !path.is_empty() {
                            if let Some(layout) = &element.struct_fields {
                                let name = path.pop()?;
                                let sources = layout
                                    .iter()
                                    .find(|(k, _)| k == name)
                                    .map(|(_, srcs)| srcs)?;
                                for &src in sources {
                                    pending.push((src, path.clone()));
                                }
                                continue;
                            }
                        }
                        if !element.dtypes.is_empty() {
                            for &src in &element.dtypes {
                                pending.push((src, path.clone()));
                            }
                            continue;
                        }
                        if path.is_empty() {
                            resolved.push(source);
                            continue;
                        }
                        return None;
                    }
                    Sort { expr, .. }
                    | SortBy { expr, .. }
                    | Gather { expr, .. }
                    | Slice { input: expr, .. }
                    | Filter { input: expr, .. } => DtypeSource::Expr(*expr),
                    Agg { name, args } if is_endpoint(name) && args.len() == 1 => {
                        DtypeSource::Expr(args[0])
                    }
                    Ternary { truthy, falsy, .. } => {
                        push_arms(id, &[*truthy, *falsy]);
                        continue;
                    }
                    Function { name, args, .. }
                        if matches!(name.as_str(), "fill_null" | "coalesce") =>
                    {
                        push_arms(id, self.reachable_fallbacks(args, grouped));
                        continue;
                    }
                    // Casts and typed literals expose their complete result layout.
                    Cast { dtype, .. } | Literal { dtype, .. } if dtype.starts_with("Struct({") => {
                        DtypeSource::Display(dtype)
                    }
                    Struct { fields } if !path.is_empty() => {
                        let name = path.pop()?;
                        DtypeSource::Expr(fields.iter().find(|f| f.output_name == name)?.expr)
                    }
                    Function {
                        name,
                        args,
                        options: Some(raw),
                        ..
                    } if matches!(
                        name.as_str(),
                        "ListFunction.ToStruct" | "ArrayFunction.ToStruct"
                    ) && args.len() == 1
                        && !path.is_empty() =>
                    {
                        let fields = parse_to_struct_fields(raw)?;
                        let field_name = path.pop()?;
                        if !fields.iter().any(|f| f == field_name) {
                            return None;
                        }
                        let (elem_dtypes, _) = self.element_dtype_info(args[0]);
                        if elem_dtypes.is_empty() {
                            return None;
                        }
                        for src in elem_dtypes {
                            pending.push((src, path.clone()));
                        }
                        continue;
                    }
                    StructEval {
                        expr,
                        evaluation,
                        with_fields,
                    } if !path.is_empty() => {
                        let name = path.pop()?;
                        let target = self.unaliased_id(id).ok()?;
                        if let Some(sources) = self
                            .struct_evals
                            .get(&(target, grouped))
                            .and_then(|summary| summary.field_dtypes.as_ref())
                            .and_then(|layout| {
                                layout.iter().find(|(k, _)| k == name).map(|(_, srcs)| srcs)
                            })
                        {
                            for &src in sources {
                                pending.push((src, path.clone()));
                            }
                            continue;
                        }
                        if *with_fields && !evaluation.iter().any(|f| f.output_name == name) {
                            path.push(name);
                            DtypeSource::Expr(*expr)
                        } else {
                            return None;
                        }
                    }
                    _ if path.is_empty() => {
                        resolved.push(source);
                        continue;
                    }
                    _ => return None,
                },
                DtypeSource::Display(dtype) => {
                    let Some(name) = path.pop() else {
                        resolved.push(source);
                        continue;
                    };
                    DtypeSource::Display(display_struct_fields(dtype)?.find_map(|field| {
                        let (key, dtype) = field?;
                        (key == name).then_some(dtype)
                    })?)
                }
                DtypeSource::Field(field) => {
                    let Some(name) = path.pop() else {
                        resolved.push(source);
                        continue;
                    };
                    DtypeSource::Field(field.children.iter().find(|f| f.name == name)?)
                }
            };
            pending.push((next, path));
        }
        (!resolved.is_empty()).then_some(resolved)
    }

    fn struct_dtype_fields(&self, sources: Vec<DtypeSource<'a>>) -> Option<StructLayout<'a>> {
        let mut layout: Option<StructLayout> = None;
        for source in self.dtype_sources(sources, self.nonempty_group)? {
            let fields: StructLayout<'a> = match source {
                DtypeSource::Expr(id) => match self.unaliased(id).ok()? {
                    ExprNode::Struct { fields } => fields
                        .iter()
                        .map(|f| (f.output_name.clone(), vec![DtypeSource::Expr(f.expr)]))
                        .collect(),
                    ExprNode::Element => self.element.as_ref()?.struct_fields.clone()?,
                    ExprNode::StructEval { .. } => {
                        let base_id = self.unaliased_id(id).ok()?;
                        self.struct_evals
                            .get(&(base_id, self.nonempty_group))?
                            .field_dtypes
                            .clone()?
                    }
                    ExprNode::Function {
                        name,
                        args,
                        options: Some(raw),
                        ..
                    } if matches!(
                        name.as_str(),
                        "ListFunction.ToStruct" | "ArrayFunction.ToStruct"
                    ) && args.len() == 1 =>
                    {
                        let names = parse_to_struct_fields(raw)?;
                        let (elem_dtypes, _) = self.element_dtype_info(args[0]);
                        if elem_dtypes.is_empty() {
                            return None;
                        }
                        names
                            .into_iter()
                            .map(|name| (name, elem_dtypes.clone()))
                            .collect()
                    }
                    _ => return None,
                },
                DtypeSource::Display(dtype) => display_struct_fields(dtype)?
                    .map(|field| {
                        field.map(|(name, dtype)| (name, vec![DtypeSource::Display(dtype)]))
                    })
                    .collect::<Option<_>>()?,
                DtypeSource::Field(field) if field.dtype == "Struct" => field
                    .children
                    .iter()
                    .map(|f| (f.name.clone(), vec![DtypeSource::Field(f)]))
                    .collect(),
                _ => return None,
            };
            let mut failed = false;
            merge_struct_layout(&mut layout, fields, &mut failed);
            if failed {
                return None;
            }
        }
        layout
    }

    fn struct_sort_receiver(&self, id: ExprId, reduction: &str) -> Option<StructSort<'a>> {
        if !is_endpoint(reduction) {
            return None;
        }
        let mut sorted = id;
        let mut path = Vec::new();
        while let ExprNode::StructField { expr, name } = self.unaliased(sorted).ok()? {
            path.push(name.as_str());
            sorted = *expr;
        }
        let source = match self.unaliased(sorted).ok()? {
            ExprNode::Sort { expr, .. } => {
                self.get(*expr).members.as_ref()?;
                StructSortSource::Inline {
                    sorted,
                    receiver: *expr,
                }
            }
            ExprNode::Column(name) if !self.scoped_rows && !self.nonempty_group => {
                StructSortSource::Projected(self.columns.get(name)?.struct_endpoint.clone()?)
            }
            _ => return None,
        };
        Some(StructSort { source, path })
    }

    fn refine_struct_endpoint(
        &self,
        value: &mut Provenance,
        original: &Provenance,
        fields: StructLayout<'a>,
        rank: StructRank<'_>,
    ) {
        let (Some(members), Some(original_members)) = (&mut value.members, &original.members)
        else {
            return;
        };
        let mut prefix = Provenance::merge([
            rank.prefix,
            original
                .outer_null_sources()
                .without_row_order()
                .indirect(Sort, "sort"),
        ]);
        let mut scopes = rank.preceding.to_vec();
        for (name, dtype) in fields {
            let (Some(member), Some(source)) = (
                Rc::make_mut(members).get_mut(&name),
                original_members.get(&name),
            ) else {
                continue;
            };
            let member_scope = rank
                .scope
                .as_ref()
                .and_then(|rows| rows.member_scope(&name));
            let preceding = scopes.len();
            scopes.extend(member_scope.iter().cloned());
            let nested = self.struct_dtype_fields(dtype.clone()).filter(|fields| {
                member
                    .members
                    .as_ref()
                    .is_some_and(|m| m.len() == fields.len())
                    && source.members.as_ref().is_some_and(|m| {
                        m.len() == fields.len()
                            && fields.iter().all(|(name, _)| m.contains_key(name))
                    })
            });
            let full_order = || {
                Provenance::merge(
                    std::iter::once(rank.full_order.clone())
                        .chain(member.row_order.as_deref().cloned()),
                )
            };
            if let Some(fields) = nested {
                let full_order = full_order();
                self.refine_struct_endpoint(
                    member,
                    source,
                    fields,
                    StructRank {
                        scope: member_scope,
                        preceding: &scopes[..preceding],
                        prefix: prefix.clone(),
                        full_order,
                    },
                );
                member.clear_local_row_order();
                member.defer_row_order(prefix.clone());
            } else {
                let tie_safe = dtype.into_iter().all(|dtype| match dtype {
                    DtypeSource::Expr(id) => self.has_exact_dtype(id, 0, ExactDtype::TieSafeOrder),
                    DtypeSource::Display(dtype) => {
                        dtype_is_exact(dtype, 0, ExactDtype::TieSafeOrder)
                    }
                    DtypeSource::Field(field) => {
                        field_has_exact_dtype(field, 0, ExactDtype::TieSafeOrder)
                    }
                });
                if !tie_safe || source.members.is_some() {
                    // An unrefined nested key retains every member.
                    // The full key can break ties between observably different
                    // representations, including across enclosing structs.
                    member.defer_row_order(full_order());
                } else if !member.is_frame_constant_scalar || !original.outer_non_null {
                    member.clear_local_row_order();
                    let alignment = RowSources::paired_order(scopes.iter().map(Rc::as_ref));
                    member.defer_row_order(Provenance::merge(
                        std::iter::once(prefix.clone()).chain(alignment),
                    ));
                }
            }
            prefix = Provenance::merge([
                prefix,
                source
                    .clone()
                    .without_row_order()
                    .into_list_value()
                    .indirect(Sort, "sort"),
            ]);
        }
    }

    fn sorted_struct_endpoint(&self, sort: StructSort<'_>) -> Result<Provenance, LineageError> {
        let mut value = match sort.source {
            StructSortSource::Inline { sorted, receiver } => {
                let mut value = self.get(sorted);
                let source = self.get(receiver);
                if let Some(fields) = self
                    .struct_dtype_fields(vec![DtypeSource::Expr(receiver)])
                    .filter(|fields| {
                        source.members.as_ref().is_some_and(|m| {
                            m.len() == fields.len()
                                && fields.iter().all(|(name, _)| m.contains_key(name))
                        })
                    })
                {
                    let scope = self.alignment_scope(receiver)?.map(Rc::new);
                    let full_order = Provenance::merge(
                        scope
                            .iter()
                            .map(|rows| rows.ordering.clone())
                            .chain(value.row_order.as_deref().cloned()),
                    );
                    self.refine_struct_endpoint(
                        &mut value,
                        &source,
                        fields,
                        StructRank {
                            scope,
                            preceding: &[],
                            prefix: Provenance::default(),
                            full_order,
                        },
                    );
                }
                value
            }
            StructSortSource::Projected(endpoint) => endpoint.value.as_ref().clone(),
        };
        for name in sort.path.into_iter().rev() {
            value = value.struct_field(name, &format!("StructFunction.FieldByName({name})"));
        }
        Ok(value)
    }

    pub(super) fn projected_struct_endpoint(
        &self,
        id: ExprId,
    ) -> Result<Option<StructEndpoint>, LineageError> {
        self.struct_sort_receiver(id, "first")
            .map(|sort| {
                Ok(StructEndpoint {
                    extracted_field: sort.extracts_field(),
                    value: Rc::new(self.sorted_struct_endpoint(sort)?),
                })
            })
            .transpose()
    }

    fn select_values(
        &self,
        expr: ExprId,
        subtype: crate::model::TransformationSubtype,
        description: &str,
        control: Provenance,
    ) -> Result<Provenance, LineageError> {
        let mut value = if subtype == Aggregation {
            self.reduction_operand(expr, description)
        } else {
            self.get(expr)
        };
        let sorts = matches!(description, "sort" | "sort by");
        if !sorts {
            if let Some(receiver) = self.struct_sort_receiver(expr, description) {
                let extracts_field = receiver.extracts_field();
                value = self.sorted_struct_endpoint(receiver)?;
                if extracts_field {
                    value = value.observe_row_order();
                }
            }
            value.observe_member_order();
        }
        let positional_mask = value.has_positional_null_mask || value.positional_shift_nulls;
        if (positional_mask && !sorts)
            || subtype == Aggregation
            || matches!(description, "gather" | "slice" | "gather_every")
        {
            // Selecting positions can expose where a window scattered its nulls.
            let mask = value.outer_null_sources();
            value.outer_nulls = Some(Rc::new(mask.direct(subtype.clone(), description, false)));
        }
        if description == "gather" {
            value.outer_non_null = false;
        }
        value = if matches!(description, "sort" | "sort by" | "slice") {
            value.with_exposed_join_nullability()
        } else {
            value.with_value_nullability()
        };
        let source = value.clone();
        let mut value = value
            .transform_values(subtype, description)
            .with_control(&control);
        value.null_mask_order = None;
        value.has_positional_null_mask = positional_mask;
        value.positional_shift_nulls = false;
        if matches!(
            description,
            "sort" | "sort by" | "slice" | "gather_every" | "filter values"
        ) {
            value.unique_values = source.unique_values;
            value.integer_bounds = source.integer_bounds;
        }
        Ok(value)
    }

    fn select_positions(
        &self,
        expr: ExprId,
        description: &str,
        control: Provenance,
    ) -> Result<Provenance, LineageError> {
        let values = self.select_values(expr, Transformation, description, control)?;
        self.with_selection_rows(values, [expr], "positional selection input rows")
    }

    fn with_selection_rows(
        &self,
        values: Provenance,
        operands: impl IntoIterator<Item = ExprId>,
        description: &str,
    ) -> Result<Provenance, LineageError> {
        let rows = self
            .projection_height(operands)?
            .operand_rows(&self.row_sources)
            .all()
            .without_covered_row_counts(&values)
            .indirect(Filter, description);
        Ok(values.with_control(&rows))
    }

    fn opaque_inputs(&self, inputs: &[String]) -> Result<Provenance, LineageError> {
        let values = inputs
            .iter()
            .map(|name| column(self.columns, self.node, name).map(Provenance::output_value))
            .collect::<Result<Vec<_>, _>>()?;
        let frame = self.row_sources.frame_scope();
        let alignment = RowSources::paired_order(
            inputs
                .iter()
                .map(|name| self.row_sources.column_scope(name, &frame)),
        );
        Ok(Provenance::merge(
            values.into_iter().chain(alignment).chain([frame.ordering]),
        ))
    }

    fn expression(&self, id: ExprId) -> Result<&'a ExprNode, LineageError> {
        self.arena
            .get(&id)
            .ok_or(LineageError::MissingExpression(id))
    }

    fn unaliased_id(&self, mut id: ExprId) -> Result<ExprId, LineageError> {
        while let ExprNode::Alias { expr, .. } = self.expression(id)? {
            id = *expr;
        }
        Ok(id)
    }

    pub(super) fn group_collection(
        &mut self,
        id: ExprId,
    ) -> Result<Option<GroupCollection>, LineageError> {
        use ExprNode::*;
        let Agg { name, args } = self.unaliased(id)? else {
            return Ok(None);
        };
        let [arg] = args.as_slice() else {
            return Ok(None);
        };
        if name != "implode" {
            return Ok(None);
        }
        let element = self.get(*arg);
        let filter = match self.unaliased(*arg)? {
            Filter { input, by }
                if self.group_row_local([*input], true)?
                    && self.group_row_local([*by], false)? =>
            {
                Some(
                    self.get(*by)
                        .output_value()
                        .indirect(FilterEffect, "filter predicate"),
                )
            }
            Function { name, args, .. }
                if name == "drop_nulls"
                    && args.len() == 1
                    && self.group_row_local([args[0]], true)? =>
            {
                Some(
                    self.get(args[0])
                        .outer_null_sources()
                        .indirect(FilterEffect, "drop_nulls row cardinality"),
                )
            }
            _ => None,
        };
        if filter.is_some() {
            return Ok(Some(GroupCollection {
                element,
                filter,
                multiset: true,
                element_order: Some(match self.unaliased(*arg)? {
                    Filter { by, .. } => self
                        .canonical_sort_key(*by)?
                        .map_or(ElementOrder::Expression(*arg), ElementOrder::Filter),
                    _ => ElementOrder::Expression(*arg),
                }),
            }));
        }
        if !self.projection_height([*arg])?.preserves_input_height()
            || !self.group_collection_shape(*arg, false)?
        {
            return Ok(None);
        }
        let multiset = self.group_collection_shape(*arg, true)?;
        Ok(Some(GroupCollection {
            element,
            filter: None,
            multiset,
            element_order: if multiset && !self.group_row_local([*arg], true)? {
                let rows = self.alignment_scope(*arg)?;
                Some(
                    rows.as_ref()
                        .and_then(Self::permutation_identity)
                        .map_or(ElementOrder::Expression(*arg), ElementOrder::Permutation),
                )
            } else {
                None
            },
        }))
    }

    fn group_collection_shape(&self, id: ExprId, multiset: bool) -> Result<bool, LineageError> {
        use ExprNode::*;
        let mut pending = vec![id];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let expr = self.unaliased(id)?;
            match expr {
                Column(_)
                | Literal {
                    is_series: false, ..
                } => {}
                Sort { expr, .. } => pending.push(*expr),
                SortBy { expr, by, .. } if self.group_row_local(by.iter().copied(), false)? => {
                    pending.push(*expr);
                }
                Function {
                    name,
                    args,
                    height: FunctionHeight::Preserving,
                    ..
                } if args.len() == 1 && name == "reverse" => {
                    pending.push(args[0]);
                }
                Function {
                    name,
                    args,
                    height: FunctionHeight::Preserving | FunctionHeight::Elementwise,
                    ..
                } if !multiset
                    && !args.is_empty()
                    && (is_equivariant_uniqueness(name)
                        || matches!(
                            name.as_str(),
                            "BooleanFunction.IsFirstDistinct" | "BooleanFunction.IsLastDistinct"
                        )
                        || matches!(
                            name.as_str(),
                            "shift"
                                | "shift_and_fill"
                                | "rank"
                                | "diff"
                                | "cum_sum"
                                | "cum_prod"
                                | "cum_min"
                                | "cum_max"
                                | "cum_count"
                                | "fill_null_with_strategy"
                        ))
                    && self.group_row_local(args[1..].iter().copied(), false)? =>
                {
                    pending.push(args[0]);
                }
                _ if is_group_row_local_op(expr) => {
                    let children = self.children(self.unaliased_id(id)?)?;
                    if multiset && !self.aligned_group_operands(&children)? {
                        return Ok(false);
                    }
                    pending.extend(children);
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    fn aligned_group_operands(&self, children: &[ExprId]) -> Result<bool, LineageError> {
        let mut operands = Vec::new();
        for &child in children {
            let child = self.unaliased_id(child)?;
            if !matches!(
                self.expression(child)?,
                ExprNode::Literal {
                    is_series: false,
                    ..
                }
            ) {
                operands.push(child);
            }
        }
        if operands.len() <= 1 {
            return Ok(true);
        }
        let mut alignments = BTreeSet::new();
        for input in operands {
            if !self.projection_height([input])?.inherits_input {
                continue;
            }
            let scope = self.alignment_scope(input)?;
            // A shared rank order is insufficient. Both operands must move the
            // same source rows together for pairing to be group-independent.
            if !self.group_row_local([input], true)?
                && scope
                    .as_ref()
                    .and_then(Self::permutation_identity)
                    .is_none()
            {
                return Ok(false);
            }
            alignments.insert(scope.as_ref().map(SortScope::from));
        }
        Ok(alignments.len() <= 1)
    }

    fn group_row_local(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
        require_column: bool,
    ) -> Result<bool, LineageError> {
        use ExprNode::*;
        let mut pending: Vec<_> = roots.into_iter().map(|id| (id, false)).collect();
        let mut visited = BTreeSet::new();
        let mut reads_column = false;
        while let Some((id, reversed)) = pending.pop() {
            if !visited.insert((id, reversed)) {
                continue;
            }
            match self.expression(id)? {
                Column(_) if !reversed => reads_column = true,
                Literal {
                    is_series: false, ..
                } => {}
                Function { name, args, .. } if name == "reverse" && args.len() == 1 => {
                    pending.push((args[0], !reversed));
                }
                expr if is_group_row_local_op(expr) => {
                    pending.extend(self.children(id)?.into_iter().map(|id| (id, reversed)));
                }
                _ => return Ok(false),
            }
        }
        Ok(!require_column || reads_column)
    }

    fn same_trailing_padding_mask(&self, truthy: ExprId, falsy: ExprId) -> bool {
        let (truthy, falsy) = (self.get(truthy), self.get(falsy));
        truthy.padding_position == NullPadPosition::Trailing
            && falsy.padding_position == NullPadPosition::Trailing
            && truthy.padding_is_only_null_source()
            && falsy.padding_is_only_null_source()
            && truthy.shares_null_padding(&falsy)
    }

    fn same_positional_mask(&mut self, left: ExprId, right: ExprId) -> Result<bool, LineageError> {
        let left = self.unaliased_id(left)?;
        let right = self.unaliased_id(right)?;
        if left == right {
            return Ok(true);
        }
        let a = self.get(left);
        let b = self.get(right);
        // An identity only crosses transforms that preserve the mask's positions.
        if a.mask_identity
            .as_ref()
            .is_some_and(|id| Some(id) == b.mask_identity.as_ref())
        {
            return Ok(true);
        }
        let key = self.canonical_sort_key(left)?;
        Ok(key.is_some() && key == self.canonical_sort_key(right)?)
    }

    fn preserve_mask(&self, source: ExprId, value: &mut Provenance) {
        let mask = self.get(source);
        value.outer_non_null = mask.outer_non_null;
        value.outer_all_null = mask.outer_all_null;
        value.outer_nulls = Some(Rc::new(mask.deferred_outer_null_sources()));
        value.has_positional_null_mask = mask.has_positional_null_mask;
        value.positional_shift_nulls = mask.positional_shift_nulls;
        value.null_mask_order = mask.null_mask_order;
        value.mask_identity = mask.mask_identity;
    }

    fn scalar_concat_args(&self, id: ExprId) -> Result<Option<&[ExprId]>, LineageError> {
        let (ExprNode::ConcatList {
            args,
            length_args: nested,
        }
        | ExprNode::ConcatArray {
            args,
            array_args: nested,
        }) = self.unaliased(id)?
        else {
            return Ok(None);
        };
        Ok(nested.is_empty().then_some(args))
    }

    fn identical_slot(&self, a: ExprId, b: ExprId) -> bool {
        let mut pending = vec![(a, b)];
        let mut visited = BTreeSet::new();
        while let Some((a, b)) = pending.pop() {
            if !visited.insert((a, b)) {
                continue;
            }
            match (self.unaliased(a), self.unaliased(b)) {
                (Ok(ExprNode::Column(a)), Ok(ExprNode::Column(b))) if a == b => {}
                (
                    Ok(
                        a @ ExprNode::Literal {
                            is_series: false,
                            dtype,
                            ..
                        },
                    ),
                    Ok(b),
                ) if a == b
                    && !dtype.is_empty()
                    && !is_list_dtype(dtype)
                    && !dtype.starts_with("Struct") => {}
                (
                    Ok(ExprNode::Cast {
                        expr: a,
                        dtype: ad,
                        options: ao,
                        ..
                    }),
                    Ok(ExprNode::Cast {
                        expr: b,
                        dtype: bd,
                        options: bo,
                        ..
                    }),
                ) if ad == bd && ao == bo => pending.push((*a, *b)),
                (
                    Ok(ExprNode::BinaryExpr {
                        left: a,
                        right: b,
                        op,
                    }),
                    Ok(ExprNode::BinaryExpr {
                        left: c,
                        right: d,
                        op: other,
                    }),
                ) if op == other => pending.extend([(*a, *c), (*b, *d)]),
                (Ok(ExprNode::Struct { fields: a }), Ok(ExprNode::Struct { fields: b }))
                    if a.len() == b.len()
                        && a.iter().zip(b).all(|(x, y)| x.output_name == y.output_name) =>
                {
                    pending.extend(a.iter().zip(b).map(|(x, y)| (x.expr, y.expr)))
                }
                _ => {
                    let (Ok(Some(x)), Ok(Some(y))) =
                        (self.scalar_concat_args(a), self.scalar_concat_args(b))
                    else {
                        return false;
                    };
                    if x.len() != y.len()
                        || std::mem::discriminant(self.unaliased(a).unwrap())
                            != std::mem::discriminant(self.unaliased(b).unwrap())
                    {
                        return false;
                    }
                    pending.extend(x.iter().copied().zip(y.iter().copied()));
                }
            }
        }
        true
    }

    fn restore_common_slots(
        &self,
        value: &mut Provenance,
        arms: &[ExprId],
        projections: &[&str],
    ) -> Result<(), LineageError> {
        if value.list_elements.is_none() && value.alternative_slots.is_none() {
            return Ok(());
        }
        let Some((&first, rest)) = arms.split_first() else {
            return Ok(());
        };
        let Some(a) = self.scalar_concat_args(first)? else {
            return Ok(());
        };
        let mut shared = vec![true; a.len()];
        let mut suffix = shared.clone();
        for &id in rest {
            let Some(b) = self.scalar_concat_args(id)? else {
                return Ok(());
            };
            let same_type = if a.len() == b.len() {
                a.iter().zip(b).all(|(&x, &y)| self.same_slot_dtype(x, y))
            } else {
                // Extra siblings may coerce a shared slot to a different type.
                a.first()
                    .is_some_and(|&x| a.iter().chain(b).all(|&y| self.same_slot_dtype(x, y)))
            };
            if !same_type {
                return Ok(());
            }
            suffix.truncate(b.len());
            for ((same, &x), &y) in suffix.iter_mut().zip(a.iter().rev()).zip(b.iter().rev()) {
                *same &= self.identical_slot(x, y);
            }
            shared.truncate(b.len());
            for ((shared, &a), &b) in shared.iter_mut().zip(a).zip(b) {
                *shared &= self.identical_slot(a, b);
            }
        }
        let source = self.get(first);
        let fixed = value.list_elements.is_some();
        let positions = shared
            .into_iter()
            .enumerate()
            .map(|(i, s)| (i, i as i64, s))
            .chain(
                suffix
                    .into_iter()
                    .enumerate()
                    .filter(|_| !fixed)
                    .map(|(i, s)| (a.len() - 1 - i, -1 - i as i64, s)),
            );
        for (i, key, shared) in positions {
            if shared {
                let mut slot = source.selected_element(Some(i), &Provenance::default(), true);
                for description in projections {
                    slot = slot.project_value(description);
                }
                if let Some(slots) = &mut value.list_elements {
                    Rc::make_mut(slots)[i] = slot;
                } else if let Some(slots) = &mut value.alternative_slots {
                    Rc::make_mut(slots).insert(key, slot);
                }
            }
        }
        Ok(())
    }

    fn restore_common_members(
        &self,
        value: &mut Provenance,
        choices: &[ExprId],
        projection: Option<&str>,
    ) -> Result<(), LineageError> {
        let Some((&first, rest)) = choices.split_first() else {
            return Ok(());
        };
        if !value.outer_non_null {
            return Ok(());
        }
        if choices
            .iter()
            .all(|&id| matches!(self.unaliased(id), Ok(ExprNode::Column(_))))
        {
            let origins = choices
                .iter()
                .map(|&id| {
                    let ExprNode::Column(name) = self.unaliased(id).ok()? else {
                        return None;
                    };
                    self.input_projection
                        .iter()
                        .find(|f| &f.output_name == name)
                        .map(|f| f.expr)
                })
                .collect::<Option<Vec<_>>>();
            if let Some(origins) = origins {
                self.restore_projected_members(value, &self.get(first), &origins, projection)?;
            }
            return Ok(());
        }
        let ExprNode::Struct { fields } = self.unaliased(first)? else {
            return Ok(());
        };
        let source = self.get(first);
        let (Some(members), Some(original)) = (&mut value.members, &source.members) else {
            return Ok(());
        };
        for field in fields {
            let name = &field.output_name;
            let mut children = vec![field.expr];
            for &id in rest {
                let ExprNode::Struct { fields } = self.unaliased(id)? else {
                    break;
                };
                let Some(child) = fields.iter().find(|f| f.output_name == *name) else {
                    break;
                };
                children.push(child.expr);
            }
            if children.len() != choices.len() {
                continue;
            }
            if children
                .iter()
                .all(|&id| self.identical_slot(field.expr, id))
            {
                Rc::make_mut(members).insert(
                    name.clone(),
                    projection.map_or_else(
                        || original[name].clone(),
                        |op| original[name].clone().project_value(op),
                    ),
                );
            } else if let Some(member) = Rc::make_mut(members).get_mut(name) {
                self.restore_common_members(member, &children, projection)?;
                if member.outer_non_null {
                    self.restore_common_slots(
                        member,
                        &children,
                        if projection.is_some() {
                            &["as_struct", "conditional value"]
                        } else {
                            &["as_struct"]
                        },
                    )?;
                }
            }
        }
        Ok(())
    }

    fn restore_projected_members(
        &self,
        value: &mut Provenance,
        source: &Provenance,
        arms: &[ExprId],
        projection: Option<&str>,
    ) -> Result<(), LineageError> {
        let (Some(members), Some(original)) = (&mut value.members, &source.members) else {
            return Ok(());
        };
        if !value.outer_non_null {
            return Ok(());
        }
        for (name, member) in Rc::make_mut(members) {
            let children = arms
                .iter()
                .map(|&id| {
                    let ExprNode::Struct { fields } = self.unaliased(id).ok()? else {
                        return None;
                    };
                    fields
                        .iter()
                        .find(|f| &f.output_name == name)
                        .map(|f| f.expr)
                })
                .collect::<Option<Vec<_>>>();
            let (Some(children), Some(field)) = (children, original.get(name)) else {
                continue;
            };
            if children
                .iter()
                .all(|&id| self.identical_slot(children[0], id))
            {
                *member =
                    projection.map_or_else(|| field.clone(), |op| field.clone().project_value(op));
            } else if member.members.is_some() {
                self.restore_projected_members(member, field, &children, projection)?;
            }
        }
        Ok(())
    }

    fn same_slot_dtype(&self, a: ExprId, b: ExprId) -> bool {
        self.identical_slot(a, b)
            || self
                .integer_dtype(a)
                .zip(self.integer_dtype(b))
                .is_some_and(|(a, b)| !a.is_empty() && a == b)
    }

    // A masked non-null value is selected only on rows where its mask passes.
    fn present_fallback(&self, id: ExprId) -> Result<ExprId, LineageError> {
        if let ExprNode::Ternary { truthy, falsy, .. } = self.unaliased(id)? {
            for (arm, other) in [(*truthy, *falsy), (*falsy, *truthy)] {
                if self.is_null_literal(other) && self.get(arm).outer_non_null {
                    return Ok(arm);
                }
            }
        }
        Ok(id)
    }

    fn singleton_concat_input(
        &self,
        id: ExprId,
        get: &str,
    ) -> Result<Option<ExprId>, LineageError> {
        Ok(match (get, self.unaliased(id)?) {
            ("ListFunction.Get", ExprNode::ConcatList { args, length_args })
                if args.len() == 1 && length_args.is_empty() =>
            {
                Some(args[0])
            }
            ("ArrayFunction.Get", ExprNode::ConcatArray { args, array_args })
                if args.len() == 1 && array_args.is_empty() =>
            {
                Some(args[0])
            }
            _ => None,
        })
    }

    fn conditional_non_null(
        &mut self,
        predicate: ExprId,
        truthy: ExprId,
        falsy: ExprId,
    ) -> Result<bool, LineageError> {
        let true_non_null = self.get(truthy).outer_non_null;
        let false_non_null = self.get(falsy).outer_non_null;
        if true_non_null && false_non_null {
            return Ok(true);
        }
        let ExprNode::Function { name, args, .. } = self.unaliased(predicate)? else {
            return Ok(false);
        };
        let ([tested], Some(selected)) = (
            args.as_slice(),
            match name.as_str() {
                "BooleanFunction.IsNotNull" if false_non_null => Some(truthy),
                "BooleanFunction.IsNull" if true_non_null => Some(falsy),
                _ => None,
            },
        ) else {
            return Ok(false);
        };
        let tested = self.canonical_sort_key(*tested)?;
        Ok(tested.is_some() && tested == self.canonical_sort_key(selected)?)
    }

    fn constant_reduction_operand(&self, name: &str, args: &[ExprId]) -> Option<bool> {
        let [arg] = args else { return None };
        let value = self.memo.get(&(*arg, self.nonempty_group))?;
        match name {
            "sum" | "min" | "max" | "product" | "mean" | "median" => value.zero_or_one,
            "first"
            | "last"
            | "first_non_null"
            | "last_non_null"
            | "BooleanFunction.Any"
            | "BooleanFunction.All"
            | "BooleanFunction.Any(ignore_nulls=false)"
            | "BooleanFunction.All(ignore_nulls=false)"
                if value.outer_non_null && !value.inferred =>
            {
                value.zero_or_one
            }
            _ => None,
        }
    }

    fn distinct_multiset(&self, name: &str, args: &[ExprId]) -> Option<&DistinctFlags> {
        let ("sum" | "mean" | "min" | "max", [arg]) = (name, args) else {
            return None;
        };
        self.memo
            .get(&(*arg, self.nonempty_group))?
            .distinct_flags
            .as_ref()
    }

    fn matching_distinct_end(&self, name: &str, args: &[ExprId]) -> bool {
        let [arg] = args else { return false };
        let Some(value) = self.memo.get(&(*arg, self.nonempty_group)) else {
            return false;
        };
        match name {
            "first" | "first_non_null" => value.distinct_ends.first,
            "last" | "last_non_null" => value.distinct_ends.last,
            _ => false,
        }
    }

    fn sorted_value_set_endpoint(&self, name: &str, args: &[ExprId]) -> bool {
        let ("first" | "last" | "first_non_null" | "last_non_null", [arg]) = (name, args) else {
            return false;
        };
        self.memo
            .get(&(*arg, self.nonempty_group))
            .is_some_and(|value| value.sorted_value_set)
    }

    fn is_self_sort(&self, id: ExprId) -> bool {
        match self.unaliased(id) {
            Ok(ExprNode::Sort { .. }) => true,
            Ok(ExprNode::SortBy { expr, by, .. }) => {
                let Some(key) = by.first() else { return false };
                self.same_canonical_key(*expr, *key)
                    || self
                        .unaliased_id(*expr)
                        .is_ok_and(|expr| self.unaliased_id(*key).ok() == Some(expr))
                    || matches!(
                        (self.unaliased(*expr), self.unaliased(*key)),
                        (Ok(ExprNode::Column(left)), Ok(ExprNode::Column(right))) if left == right
                    )
            }
            _ => false,
        }
    }

    fn sorted_null_mask(&self, id: ExprId) -> Result<bool, LineageError> {
        let mut id = id;
        loop {
            let value = self.get(id);
            if !value.has_positional_null_mask {
                return Ok(false);
            }
            if self.is_self_sort(id) {
                return Ok(true);
            }
            if let Some(order) = value.null_mask_order {
                return Ok(self
                    .alignment_scope(id)?
                    .is_some_and(|rows| SortScope::from(&rows) == *order));
            }
            match self.unaliased(id)? {
                ExprNode::Function { name, args, .. } if name == "reverse" && args.len() == 1 => {
                    id = args[0];
                }
                _ => return Ok(false),
            }
        }
    }

    fn set_selection_nulls(
        &self,
        value: &mut Provenance,
        input: ExprId,
        min_rows: u128,
    ) -> Result<(), LineageError> {
        value.null_mask_order = None;
        let height = self.projection_height([input])?;
        if let Some(len) = height.exact {
            value.outer_non_null = len as u128 >= min_rows;
            value.outer_all_null = !value.outer_non_null;
            value.outer_nulls = None;
            value.has_positional_null_mask = false;
        } else if min_rows == 1
            && (self.input_nonempty || self.nonempty_group)
            && height.preserves_input_height()
        {
            value.set_outer_non_null(true);
            value.outer_nulls = None;
            value.has_positional_null_mask = false;
        } else {
            let rows = height.operand_rows(&self.row_sources);
            let nulls = if min_rows == 1 {
                rows.emptiness()
            } else {
                rows.height()
            };
            value.outer_nulls = Some(Rc::new(
                nulls.indirect(Aggregation, "positional input rows"),
            ));
            value.has_positional_null_mask = true;
        }
        Ok(())
    }

    fn padding_preserving_fill(
        &self,
        name: &str,
        args: &[ExprId],
        options: Option<&str>,
    ) -> Option<ExprId> {
        match (name, args) {
            ("fill_null", [receiver, fill]) if self.is_null_literal(*fill) => Some(*receiver),
            ("coalesce", _) => {
                let mut args = args
                    .iter()
                    .copied()
                    .filter(|&arg| !self.is_null_literal(arg));
                let receiver = args.next()?;
                args.next().is_none().then_some(receiver)
            }
            ("fill_null_with_strategy", [arg])
                if options.is_some_and(|opts| {
                    opts.starts_with("('fill_null_with_strategy', 'backward',")
                }) && self.get(*arg).padding_position == NullPadPosition::Trailing =>
            {
                Some(*arg)
            }
            _ => None,
        }
    }

    fn is_null_literal(&self, mut id: ExprId) -> bool {
        loop {
            match self.unaliased(id) {
                Ok(ExprNode::Literal {
                    non_null: Some(false),
                    is_series: false,
                    ..
                }) => return true,
                Ok(ExprNode::Cast { expr, .. }) => id = *expr,
                _ => return false,
            }
        }
    }

    pub(super) fn is_rejected_literal(&self, id: ExprId) -> Result<bool, LineageError> {
        Ok(self.is_null_literal(id)
            || matches!(
                self.unaliased(id)?,
                ExprNode::Literal { dtype, value, non_null: Some(true), is_series: false, .. }
                    if dtype == "Boolean" && matches!(value.as_str(), "False" | "false")
            ))
    }

    fn unique_linear_space(
        &self,
        start: ExprId,
        end: ExprId,
        samples: ExprId,
    ) -> Result<bool, LineageError> {
        let (Some(start), Some(end), Some(samples)) = (
            self.integer_literal(start)?,
            self.integer_literal(end)?,
            self.integer_literal(samples)?,
        ) else {
            return Ok(false);
        };
        // For integer endpoints in this range, even a unit interval has a
        // sample spacing far above Float64 rounding error at either endpoint.
        const LIMIT: u128 = 1 << 20;
        Ok(start != end
            && start.unsigned_abs() <= LIMIT
            && end.unsigned_abs() <= LIMIT
            && (2..=LIMIT as i128).contains(&samples))
    }

    fn integer_dtype(&self, id: ExprId) -> Option<&'a str> {
        self.integer_dtypes.get(&id).copied()
    }

    fn infer_integer_dtype(&self, expr: ExprId) -> Option<&'a str> {
        match self.expression(expr).ok()? {
            ExprNode::Column(name) => self
                .schema
                .iter()
                .find(|field| field.name == *name)
                .map(|field| field.dtype.as_str()),
            ExprNode::Alias { expr, .. }
            | ExprNode::Sort { expr, .. }
            | ExprNode::SortBy { expr, .. } => self.integer_dtype(*expr),
            ExprNode::Cast { dtype, .. } | ExprNode::Literal { dtype, .. } => Some(dtype),
            ExprNode::BinaryExpr { left, op, right }
                if matches!(canonical_operator(op), "Plus" | "Minus" | "Multiply") =>
            {
                let (operand, literal, constant) =
                    self.integer_arithmetic_operands(*left, *right).ok()??;
                let dtype = self.integer_dtype(operand)?;
                let literal_dtype = self.integer_dtype(literal)?;
                let (min, max) = integer_dtype_bounds(dtype)?;
                ((literal_dtype == dtype || literal_dtype == "Int")
                    && (min..=max).contains(&constant))
                .then_some(dtype)
            }
            ExprNode::Function { name, options, .. } if name == "RangeFunction.IntRange" => Some(
                options
                    .as_deref()?
                    .split_once(':')
                    .map_or("Int64", |(_, dtype)| dtype),
            ),
            ExprNode::Function { name, args, .. }
                if matches!(name.as_str(), "reverse" | "negate") && args.len() == 1 =>
            {
                self.integer_dtype(args[0])
            }
            _ => None,
        }
    }

    fn integer_arithmetic_operands(
        &self,
        left: ExprId,
        right: ExprId,
    ) -> Result<Option<(ExprId, ExprId, i128)>, LineageError> {
        if let Some(value) = self.integer_literal(right)? {
            Ok(Some((left, right, value)))
        } else {
            Ok(self
                .integer_literal(left)?
                .map(|value| (right, left, value)))
        }
    }

    fn injective_integer_arithmetic(
        &self,
        left: ExprId,
        op: &str,
        right: ExprId,
    ) -> Result<(bool, Option<(i128, i128)>), LineageError> {
        let op = canonical_operator(op);
        if !matches!(op, "Plus" | "Minus" | "Multiply") {
            return Ok((false, None));
        }
        let Some((operand, literal, constant)) = self.integer_arithmetic_operands(left, right)?
        else {
            return Ok((false, None));
        };
        let constant_on_left = literal == left;
        let source = self.get(operand);
        if !source.unique_values || (op == "Multiply" && constant == 0) {
            return Ok((false, None));
        }
        let Some(dtype) = self.integer_dtype(operand) else {
            return Ok((false, None));
        };
        let Some((min, max)) = integer_dtype_bounds(dtype) else {
            return Ok((false, None));
        };
        let literal_dtype = self.integer_dtype(literal);
        let same_type = (literal_dtype == Some(dtype) || literal_dtype == Some("Int"))
            && (min..=max).contains(&constant);

        let apply = |value: i128| match op {
            "Plus" => value.checked_add(constant),
            "Minus" if constant_on_left => constant.checked_sub(value),
            "Minus" => value.checked_sub(constant),
            "Multiply" => value.checked_mul(constant),
            _ => None,
        };
        let bounds = source.integer_bounds.and_then(|(low, high)| {
            let (a, b) = apply(low).zip(apply(high))?;
            let inputs = [low, high, constant];
            let (low, high) = (a.min(b), a.max(b));
            // A mixed signed/unsigned operation can widen to a float. Use
            // bounds only when the values and result are exactly representable.
            let float_exact = |n: i128| n.unsigned_abs() <= 1 << 53;
            (min <= low
                && high <= max
                && (same_type || inputs.into_iter().chain([low, high]).all(float_exact)))
            .then_some((low, high))
        });
        // Adding a constant, subtracting from a constant, and scaling by an
        // odd constant are injective even with fixed-width integer wraparound.
        let modular = same_type && (op != "Multiply" || constant % 2 != 0);
        Ok((modular || bounds.is_some(), bounds))
    }

    fn injective_integer_cast(&self, input: ExprId, dtype: &str) -> bool {
        (dtype.starts_with("Int") || dtype.starts_with("UInt"))
            && self.has_exact_dtype(input, 0, ExactDtype::Integer)
    }

    fn has_null_dtype(&self, id: ExprId) -> Result<bool, LineageError> {
        Ok(match self.unaliased(id)? {
            ExprNode::Literal { dtype, .. } | ExprNode::Cast { dtype, .. } => dtype == "Null",
            ExprNode::Column(name) => self
                .schema
                .iter()
                .any(|field| &field.name == name && field.dtype == "Null"),
            _ => false,
        })
    }

    fn collected_list_length(&self, id: ExprId) -> Option<&CollectedHeight> {
        match self.unaliased(id).ok()? {
            ExprNode::Function { name, args, .. } if name == "ListFunction.Length" => {
                self.collected_height(*args.first()?)
            }
            _ => None,
        }
    }

    pub(super) fn null_rejecting_columns(
        &self,
        id: ExprId,
    ) -> Result<Vec<(&'a str, bool, bool)>, LineageError> {
        let inputs = |id| -> Result<Vec<ExprId>, LineageError> {
            Ok(match self.expression(id)? {
                ExprNode::Alias { expr, .. } => vec![*expr],
                ExprNode::BinaryExpr { left, op, right } if boolean_connective(op).is_some() => {
                    vec![*left, *right]
                }
                ExprNode::Function { name, args, .. }
                    if name == "BooleanFunction.Not" && args.len() == 1 =>
                {
                    args.clone()
                }
                _ => Vec::new(),
            })
        };
        let order = postorder(id, |_| false, inputs, LineageError::ExpressionCycle)?;
        let leaves = order
            .iter()
            .map(|&id| Ok((id, self.null_predicate_leaf(id)?)))
            .collect::<Result<BTreeMap<_, _>, LineageError>>()?;
        let candidates: BTreeSet<_> = leaves
            .values()
            .flatten()
            .map(|&(name, _, _)| name)
            .collect();
        let mut test_root = id;
        let mut negated = false;
        while let ExprNode::Function { name, args, .. } = self.unaliased(test_root)? {
            if name != "BooleanFunction.Not" || args.len() != 1 {
                break;
            }
            negated = !negated;
            test_root = args[0];
        }
        let connective = matches!(self.unaliased(test_root)?,
            ExprNode::BinaryExpr { op, .. }
                if boolean_connective(op).is_some());
        let strict_leaf = match self.unaliased(test_root)? {
            ExprNode::BinaryExpr { op, .. } => is_comparison(op) && !is_missing_comparison(op),
            ExprNode::Function { name, .. } => name == "BooleanFunction.IsBetween",
            _ => false,
        };
        let mut found = Vec::new();
        for name in candidates {
            let source = &self.columns[name];
            let test = |shared_padding| -> Result<bool, LineageError> {
                let mut values = BTreeMap::<_, PadTruth>::new();
                for &id in &order {
                    let value = match self.expression(id)? {
                        ExprNode::Alias { expr, .. } => values[expr],
                        ExprNode::BinaryExpr { left, op, right }
                            if boolean_connective(op).is_some() =>
                        {
                            values[left].combine(values[right], boolean_connective(op).unwrap())
                        }
                        ExprNode::Function { name, args, .. }
                            if name == "BooleanFunction.Not" && args.len() == 1 =>
                        {
                            values[&args[0]].not()
                        }
                        _ => leaves[&id]
                            .iter()
                            .find(|&&(leaf, _, _)| {
                                leaf == name
                                    || (shared_padding
                                        && self.row_sources.aligned_padding(
                                            self.columns,
                                            name,
                                            leaf,
                                        ))
                            })
                            .map_or(PadTruth::UNKNOWN, |&(_, truth, _)| truth),
                    };
                    values.insert(id, value);
                }
                Ok(values[&id].rejects())
            };
            let rejected_truth = if negated {
                PadTruth::TRUE
            } else {
                PadTruth::FALSE
            };
            let pure = leaves[&test_root].as_slice() == [(name, rejected_truth, true)];
            if !pure
                && !connective
                && !strict_leaf
                && !source.has_null_padding()
                && source.union_null_counts.is_none()
            {
                continue;
            }
            let rejects_null = test(false)?;
            if rejects_null || (source.has_null_padding() && test(true)?) {
                found.push((name, pure, rejects_null));
            }
        }
        Ok(found)
    }

    fn null_predicate_leaf(
        &self,
        id: ExprId,
    ) -> Result<Vec<(&'a str, PadTruth, bool)>, LineageError> {
        let (id, truth, pure_null_check) = match self.unaliased(id)? {
            ExprNode::Column(name) => return Ok(vec![(name, PadTruth::NULL, false)]),
            ExprNode::Function { name, args, .. }
                if matches!(
                    name.as_str(),
                    "BooleanFunction.IsNull" | "BooleanFunction.IsNotNull"
                ) && args.len() == 1 =>
            {
                let truth = if name == "BooleanFunction.IsNull" {
                    PadTruth::TRUE
                } else {
                    PadTruth::FALSE
                };
                (args[0], truth, true)
            }
            ExprNode::Function { name, args, .. }
                if name == "BooleanFunction.IsBetween"
                    && matches!(args.as_slice(), [_, lo, hi]
                        if self.is_frame_constant_scalar(*lo)? && self.is_frame_constant_scalar(*hi)?) =>
            {
                (args[0], PadTruth::NULL, false)
            }
            ExprNode::BinaryExpr { left, op, right }
                if is_comparison(op) && !is_missing_comparison(op) =>
            {
                if !(self.known_scalar(*left)? && self.known_scalar(*right)?) {
                    let mut columns = Vec::new();
                    for operand in [*left, *right] {
                        if let ExprNode::Column(name) = self.unaliased(operand)? {
                            columns.push((name.as_str(), PadTruth::NULL, false));
                        }
                    }
                    return Ok(columns);
                }
                return self.null_propagating_columns([*left, *right], PadTruth::NULL);
            }
            _ => return Ok(Vec::new()),
        };
        if pure_null_check {
            // A compound expression can also become null when its columns are non-null.
            return Ok(match self.unaliased(id)? {
                ExprNode::Column(name) => vec![(name, truth, true)],
                _ => Vec::new(),
            });
        }
        self.null_propagating_columns([id], truth)
    }

    fn null_propagating_columns(
        &self,
        roots: impl IntoIterator<Item = ExprId>,
        truth: PadTruth,
    ) -> Result<Vec<(&'a str, PadTruth, bool)>, LineageError> {
        let mut pending: Vec<_> = roots.into_iter().collect();
        let mut visited = BTreeSet::new();
        let mut columns = Vec::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            match self.unaliased(id)? {
                ExprNode::Column(name) => columns.push((name.as_str(), truth, false)),
                ExprNode::Cast { expr, dtype, .. }
                    if dtype_is_exact(dtype, 0, ExactDtype::ScalarOrder)
                        || dtype_is_exact(dtype, 0, ExactDtype::Float) =>
                {
                    if self.known_scalar(*expr)? {
                        pending.push(*expr);
                    }
                }

                ExprNode::BinaryExpr { left, op, right }
                    if null_propagating_binary(op) && self.known_scalar(id)? =>
                {
                    pending.extend([*left, *right]);
                }
                ExprNode::Function { name, args, .. }
                    if matches!(name.as_str(), "abs" | "negate")
                        && args.len() == 1
                        && self.known_scalar(id)? =>
                {
                    pending.push(args[0]);
                }
                _ => {}
            }
        }
        Ok(columns)
    }

    // Arithmetic on a nested value can broadcast scalar nulls into its
    // children while leaving the outer container valid.
    fn known_scalar(&self, id: ExprId) -> Result<bool, LineageError> {
        let mut pending = vec![id];
        let mut visited = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            match self.unaliased(id)? {
                ExprNode::BinaryExpr { left, op, right }
                    if null_propagating_binary(op)
                        || is_missing_comparison(op)
                        || boolean_connective(op).is_some() =>
                {
                    pending.extend([*left, *right]);
                }
                ExprNode::Function { name, args, .. }
                    if matches!(name.as_str(), "abs" | "negate") && args.len() == 1 =>
                {
                    pending.push(args[0]);
                }
                ExprNode::Literal { dtype, .. } if dtype == "Int" => {}
                _ if self.has_exact_dtype(id, 0, ExactDtype::ScalarOrder)
                    || self.has_exact_dtype(id, 0, ExactDtype::Float) => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    fn padding_masked_shift(&self, plain: ExprId, shifted: ExprId) -> Result<bool, LineageError> {
        let source = self.get(plain);
        let shifted_value = self.get(shifted);
        if !matches!(
            source.padding_position,
            NullPadPosition::Trailing | NullPadPosition::Leading
        ) || !source.shares_null_padding(&shifted_value)
        {
            return Ok(false);
        }
        let (Some(plain), Some(shifted)) =
            (self.alignment_scope(plain)?, self.alignment_scope(shifted)?)
        else {
            return Ok(false);
        };
        let mut shifted = SortScope::from(&shifted);
        let before = shifted.epochs.len();
        shifted
            .epochs
            .retain(|epoch| !matches!(epoch, OrderEpoch::PaddedShift(..)));
        Ok(before == shifted.epochs.len() + 1 && SortScope::from(&plain) == shifted)
    }

    fn padded_pair_conflicts(&self, left: ExprId, right: ExprId) -> Result<bool, LineageError> {
        let a = self.get(left);
        let b = self.get(right);
        if (!a.has_null_padding() && !b.has_null_padding())
            || self.is_frame_constant_scalar(left)?
            || self.is_frame_constant_scalar(right)?
            || self.unaliased_id(left)? == self.unaliased_id(right)?
            || matches!((self.unaliased(left)?, self.unaliased(right)?),
                (ExprNode::Column(a), ExprNode::Column(b)) if a == b)
        {
            return Ok(false);
        }
        if self.padding_masked_shift(left, right)? || self.padding_masked_shift(right, left)? {
            return Ok(false);
        }
        if a.has_null_padding() && b.has_null_padding() && a.padding_position != b.padding_position
        {
            return Ok(true);
        }
        let left = self.alignment_scope(left)?;
        let right = self.alignment_scope(right)?;
        Ok(left.as_ref().map(SortScope::from) != right.as_ref().map(SortScope::from))
    }

    pub(super) fn unaliased(&self, id: ExprId) -> Result<&'a ExprNode, LineageError> {
        self.expression(self.unaliased_id(id)?)
    }

    fn children(&self, id: ExprId) -> Result<Vec<ExprId>, LineageError> {
        use ExprNode::*;

        let expr = self.expression(id)?;
        Ok(match expr {
            Column(_) | Field(_) | Element | Literal { .. } | Len | Opaque { .. } => vec![],
            ListAgg { input, function } | ListEval { input, function } => vec![*input, *function],
            Alias { expr, .. }
            | Inferred { expr, .. }
            | Cast { expr, .. }
            | StructField { expr, .. }
            | Sort { expr, .. }
            | Explode { expr, .. } => vec![*expr],
            Agg { args, .. } | Function { args, .. } => args.clone(),
            ConcatList { args, .. } | ConcatArray { args, .. } => args.clone(),
            MinMaxBy { expr, by, .. } => vec![*expr, *by],
            Struct { fields } => fields.iter().map(|field| field.expr).collect(),
            StructEval {
                expr, evaluation, ..
            } => std::iter::once(*expr)
                .chain(evaluation.iter().map(|field| field.expr))
                .collect(),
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
            SortBy { expr, by, .. } => std::iter::once(expr).chain(by).copied().collect(),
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

    fn concat_collection(
        &self,
        args: &[ExprId],
        length_args: &[ExprId],
        array: bool,
    ) -> Result<Provenance, LineageError> {
        if length_args.iter().any(|&arg| self.get(arg).outer_all_null) {
            return Ok(Provenance::all_null());
        }
        let shape_operands: Vec<_> = length_args
            .iter()
            .copied()
            .filter(|&arg| {
                let value = self.get(arg);
                !value.outer_non_null || (!array && value.fixed_list_len.is_none())
            })
            .collect();
        let length = Provenance::merge(shape_operands.iter().map(|&arg| {
            let value = self.get(arg);
            if array {
                value.outer_null_sources()
            } else {
                value.list_length()
            }
        }))
        .with_control(&self.paired_control(shape_operands, false)?);
        let construction = if array {
            "ArrayFunction.Concat"
        } else {
            "ListFunction.Concat"
        };
        let mut value = Provenance::merge_choices(
            args.iter()
                .map(|&arg| self.get(arg).without_list_length().observe_nulls()),
        )
        .transform_struct(construction)
        .with_list_length(Some(length));
        let elements = args
            .iter()
            .map(|arg| {
                let item = self.get(*arg);
                if length_args.contains(arg) {
                    item.element.as_deref().cloned()
                } else {
                    Some(item)
                }
            })
            .collect::<Option<Vec<_>>>();
        if let Some(items) = elements {
            let mut slots = Vec::new();
            let exact = args.iter().all(|arg| {
                let input = self.get(*arg);
                if length_args.contains(arg) {
                    let Some(nested) = &input.list_elements else {
                        return false;
                    };
                    if slots.len() + nested.len() > MAX_COLLECTION_SLOTS {
                        return false;
                    }
                    slots
                        .extend((0..nested.len()).map(|i| {
                            input.selected_element(Some(i), &Provenance::default(), true)
                        }));
                } else {
                    if slots.len() == MAX_COLLECTION_SLOTS {
                        return false;
                    }
                    slots.push(input);
                }
                true
            });
            value.list_elements = exact.then(|| {
                Rc::new(
                    slots
                        .into_iter()
                        .map(|s| s.project_value(construction))
                        .collect(),
                )
            });
            let element = match (
                items.as_slice(),
                value.list_elements.as_deref().map(Vec::as_slice),
            ) {
                ([_], Some([slot])) if length_args.is_empty() => slot.clone(),
                ([only], _) => only.clone().project_value(construction),
                _ => Provenance::merge_choices(items).project_value(construction),
            };
            value.element = Some(Rc::new(element));
        }
        value.outer_all_null = false;
        value.renew_list_order();
        // A scalar contributes one element even when it is null.
        value.fixed_list_len = args.iter().try_fold(0usize, |width, arg| {
            width.checked_add(if length_args.contains(arg) {
                self.get(*arg).fixed_list_len?
            } else {
                1
            })
        });
        value.min_list_len = args
            .iter()
            .map(|arg| {
                if length_args.contains(arg) {
                    let operand = self.get(*arg);
                    operand.fixed_list_len.unwrap_or(operand.min_list_len)
                } else {
                    1
                }
            })
            .fold(0usize, usize::saturating_add);
        value.max_known_len = args.iter().try_fold(0usize, |width, arg| {
            width.checked_add(if length_args.contains(arg) {
                self.get(*arg).width_bound()?
            } else {
                1
            })
        });
        value.outer_non_null = length_args.iter().all(|arg| self.get(*arg).outer_non_null);
        value.concat_receiver = !value.outer_non_null;
        value.outer_nulls = Some(Rc::new(Provenance::merge(
            length_args
                .iter()
                .map(|arg| self.get(*arg).outer_null_sources()),
        )));
        if value.list_elements.is_none() {
            let mut positions = BTreeMap::new();
            for suffix in [false, true] {
                let mut offset = 0usize;
                for i in 0..args.len() {
                    let arg = args[if suffix { args.len() - 1 - i } else { i }];
                    let operand = self.get(arg);
                    let nested = length_args.contains(&arg);
                    let width = if nested {
                        operand.fixed_list_len
                    } else {
                        Some(1)
                    };
                    // A subsequent operand may fill a missing position of this
                    // varying-width operand. Only the final operand in this
                    // direction has no such competing source.
                    if width.is_none() && i + 1 < args.len() {
                        break;
                    }
                    let limit = width
                        .or(operand.width_bound())
                        .unwrap_or(MAX_COLLECTION_SLOTS)
                        .min(MAX_COLLECTION_SLOTS - offset);
                    for j in 0..limit {
                        let key = |n: usize| if suffix { -1 - n as i64 } else { n as i64 };
                        let slot = if nested {
                            operand.known_element(i128::from(key(j)), &Provenance::default())
                        } else {
                            Some(operand.clone())
                        };
                        let Some(slot) = slot else { break };
                        positions.insert(key(offset + j), slot.project_value(construction));
                    }
                    let Some(width) = width else { break };
                    offset = offset.saturating_add(width);
                    if offset >= MAX_COLLECTION_SLOTS {
                        break;
                    }
                }
            }
            value.alternative_slots = (!positions.is_empty()).then(|| Rc::new(positions));
        }
        Ok(value)
    }

    fn repeat_by(&self, item: ExprId, count: ExprId) -> Result<Provenance, LineageError> {
        let name = "repeat_by";
        let count_value = self.present_fallback(count)?;
        let empty = self.integer_literal(count_value)? == Some(0);
        let element = if empty {
            Provenance::all_null()
        } else {
            self.get(item)
        };
        let size = self.get(count);
        Ok(if size.outer_all_null {
            Provenance::all_null()
        } else {
            let mut list = element
                .output_value()
                .with_control(&size)
                .transform_struct(name)
                .with_list_length(Some(size.clone().project_value(name)));
            list.outer_all_null = false;
            list.outer_non_null = size.outer_non_null;
            list.outer_nulls = Some(Rc::new(size.outer_null_sources()));
            list.fixed_list_len = self
                .integer_literal(count_value)?
                .and_then(|n| usize::try_from(n).ok());
            list.element = Some(Rc::new(element.project_value(name)));
            if list.fixed_list_len.is_none() {
                list.repeat_count = Some(Rc::new(size.clone()));
                list.outer_nulls = Some(Rc::new(
                    size.outer_null_sources()
                        .direct_as_control(Conditional, Provenance::REPEAT_COUNT_VALIDITY),
                ));
            }
            list
        })
    }

    fn positional_list_operation(
        &self,
        name: &str,
        args: &[ExprId],
    ) -> Result<Option<Provenance>, LineageError> {
        let source = self.get(args[0]);
        let shift = name == "ListFunction.Shift";
        let mut offset = self.integer_literal(args[1])?;
        if !shift && offset.is_none() {
            if let ExprNode::BinaryExpr { left, right, op } = self.unaliased(args[1])? {
                if canonical_operator(op) == "Minus" && self.integer_literal(*left)? == Some(0) {
                    offset = self.integer_literal(*right)?.and_then(i128::checked_neg);
                }
            }
        }
        let Some(offset) = offset else {
            return Ok(None);
        };
        let len = if shift || self.is_null_literal(args[2]) {
            i128::MAX
        } else if let Some(n) = self.integer_literal(args[2])?.filter(|n| *n >= 0) {
            n
        } else {
            return Ok(None);
        };
        if shift && offset == 0 {
            return Ok(Some(source.project_value(name)));
        }
        let max = if len == 0 {
            0
        } else if let Some(n) = source.width_bound().filter(|n| *n <= MAX_COLLECTION_SLOTS) {
            n
        } else {
            return Ok(None);
        };
        let range = |width: usize| {
            let w = width as i128;
            let start = if offset < 0 { w + offset } else { offset };
            if shift {
                (0, width)
            } else {
                (
                    start.clamp(0, w) as usize,
                    start.saturating_add(len).clamp(0, w) as usize,
                )
            }
        };
        let (start, end) = range(max);
        let bound = end - start;
        let nulls = source.outer_null_sources();
        let mut slots = Vec::new();
        let mut signed = BTreeMap::new();
        let min = source.min_list_len.min(max);
        let fixed_width = source.fixed_list_len.is_some() || range(min).1 - range(min).0 == bound;
        if !shift && offset == 0 && len >= max as i128 && len != 0 {
            return Ok(Some(source.project_value(name)));
        }
        if source.fixed_list_len.is_some() || bound == 0 {
            for i in start..end {
                let idx = if shift {
                    (i as i128).saturating_sub(offset)
                } else {
                    i as i128
                };
                let item = if idx < 0 || idx >= max as i128 {
                    Provenance::all_null()
                } else if let Some(item) = source.known_element(idx, &Provenance::default()) {
                    item
                } else {
                    return Ok(None);
                };
                slots.push(item);
            }
        } else if source.alternative_slots.is_some() {
            // Keep a branch's width paired with its slots. For example, shifting
            // [u] or [v,w] right cannot move u into the second output slot.
            let mut variants = Vec::new();
            let mut pending = vec![(args[0], Provenance::default())];
            while let Some((id, control)) = pending.pop() {
                let value = self.get(id);
                if value.outer_all_null {
                    continue;
                }
                if let Some(width) = value.fixed_list_len {
                    variants.push((width, value, control));
                } else if let ExprNode::Ternary {
                    predicate,
                    truthy,
                    falsy,
                } = self.unaliased(id)?
                {
                    let control = control.with_control(
                        &self
                            .get(*predicate)
                            .indirect(Conditional, "conditional predicate"),
                    );
                    pending.extend([(*truthy, control.clone()), (*falsy, control)]);
                } else {
                    variants.clear();
                    break;
                }
                if pending.len() + variants.len() > MAX_COLLECTION_SLOTS {
                    variants.clear();
                    break;
                }
            }
            // For an already projected collection only the signed slots may
            // remain. Bound the work of enumerating possible lengths.
            if variants.is_empty() && (max - min + 1).saturating_mul(bound) > MAX_COLLECTION_SLOTS {
                return Ok(None);
            }
            let widths: Vec<_> = if variants.is_empty() {
                (min..=max).map(|w| (w, None)).collect()
            } else {
                variants
                    .iter()
                    .map(|(w, v, c)| (*w, Some((v, c))))
                    .collect()
            };
            for k in -(bound as i64)..bound as i64 {
                let mut keys = BTreeSet::new();
                let mut choices = Vec::new();
                let mut missing = false;
                let mut padding = false;
                for &(w, arm) in &widths {
                    let (lo, hi) = range(w);
                    let Some(pos) = collection_slot(k.into(), hi - lo) else {
                        missing = true;
                        continue;
                    };
                    let i = (lo + pos) as i128;
                    let idx = if shift { i.saturating_sub(offset) } else { i };
                    if idx < 0 || idx >= w as i128 {
                        padding = true;
                        continue;
                    }
                    keys.insert(if (shift && k < 0) || (!shift && offset < 0) {
                        idx - w as i128
                    } else {
                        idx
                    });
                    if let Some((arm, control)) = arm {
                        let Some(value) = arm.known_element(idx, &Provenance::default()) else {
                            return Ok(None);
                        };
                        choices.push(
                            value
                                .project_value("conditional value")
                                .with_control(control),
                        );
                    }
                }
                let mut items = Vec::new();
                if !choices.is_empty() && (keys.len() > 1 || missing || padding) {
                    items = choices;
                } else {
                    for idx in keys {
                        let Some(item) = source.known_element(idx, &Provenance::default()) else {
                            return Ok(None);
                        };
                        items.push(item);
                    }
                }
                let mut item = match items.len() {
                    0 => Provenance::all_null(),
                    1 => items.pop().unwrap(),
                    _ => Provenance::merge_choices(items),
                };
                if missing || padding {
                    let controls = source.list_length();
                    item = item.nullable_selection(&controls);
                    if missing {
                        item.slot_presence = Some(Rc::new(controls));
                    }
                }
                signed.insert(k, item);
            }
        } else {
            return Ok(None);
        }
        let mut element = Provenance::merge_choices(slots.iter().chain(signed.values()).cloned());
        if slots.len() == 1 {
            element = slots[0].clone();
        }
        if fixed_width && !signed.is_empty() {
            slots = (0..bound)
                .map(|i| signed.remove(&(i as i64)).unwrap())
                .collect();
            signed.clear();
        }
        let fixed = signed.is_empty();
        let length = if fixed {
            nulls.clone()
        } else {
            source.list_length()
        };
        let flat = element.output_value().with_control(&length);
        let mut result = source
            .replace_container_value(flat, element)
            .with_list_length(Some(length));
        result.list_elements = fixed.then(|| Rc::new(slots));
        result.alternative_slots = (!fixed).then(|| Rc::new(signed));
        result.fixed_list_len = fixed.then_some(bound);
        result.max_known_len = Some(bound);
        result.min_list_len = range(min).1 - range(min).0;
        result.shift_padding = if shift { offset } else { 0 };
        Ok(Some(result.project_value(name)))
    }

    fn list_operation_bounds(
        &self,
        values: &mut Provenance,
        name: &str,
        args: &[ExprId],
        list_bound: Option<usize>,
    ) -> Result<(), LineageError> {
        let operation = list_operation(name);
        if matches!(
            operation,
            Some("Sort" | "Unique" | "Unique(stable)" | "DropNulls" | "Slice" | "Shift")
        ) {
            // The merged flat value describes one possible output element.
            // Its own nested dimensions are independent of the result list.
            if values.element.is_none() {
                values.element = Some(Rc::new(values.clone().into_list_value()));
            }
            let source = self.get(args[0]);
            if matches!(
                operation,
                Some("Sort" | "DropNulls" | "Unique" | "Unique(stable)")
            ) {
                if let Some(item) = &source.element {
                    if item.outer_non_null && item.fixed_list_len.is_some() {
                        let mut item = item.as_ref().clone().project_value(name);
                        let shape = item.list_length.clone();
                        item = item.with_control(&values.output_value());
                        item.list_length = shape;
                        if source.fixed_list_len.is_some_and(|n| n > 0) {
                            values.alternative_slots = Some(Rc::new(
                                [(-1, item.clone()), (0, item.clone())]
                                    .into_iter()
                                    .collect(),
                            ));
                        }
                        values.element = Some(Rc::new(item));
                        if operation == Some("Sort") || operation == Some("DropNulls") {
                            values.fixed_list_len = source.fixed_list_len;
                        }
                    }
                }
            }
            values.max_known_len = list_bound;
            if let ("ListFunction.Slice", [_, off, len]) = (name, args) {
                if let Some(off) = self.integer_literal(*off)? {
                    values.max_known_len = list_bound.map(|n| {
                        if off >= 0 {
                            n.saturating_sub(usize::try_from(off).unwrap_or(usize::MAX))
                        } else {
                            n.min(usize::try_from(off.unsigned_abs()).unwrap_or(usize::MAX))
                        }
                    });
                }
                if let Some(limit) = self
                    .integer_literal(*len)?
                    .and_then(|n| usize::try_from(n).ok())
                {
                    values.max_known_len = Some(values.max_known_len.unwrap_or(limit).min(limit));
                }
            }
            if let ("ListFunction.Shift", [_, shift]) = (name, args) {
                if let Some(k) = self.integer_literal(*shift)? {
                    values.shift_padding = k;
                }
            }
        }

        Ok(())
    }

    fn evaluate_function(
        &mut self,
        id: ExprId,
        name: &str,
        args: &[ExprId],
        height: FunctionHeight,
        options: Option<&str>,
    ) -> Result<Provenance, LineageError> {
        if matches!(
            (name, args),
            ("ListFunction.Shift", [_, _]) | ("ListFunction.Slice", [_, _, _])
        ) {
            if let Some(result) = self.positional_list_operation(name, args)? {
                return Ok(result);
            }
        }
        Ok(match (name, args) {
            ("ListEvalPointwise", [input, evaluated]) => {
                if self
                    .list_aggregations
                    .get(&(*evaluated, self.nonempty_group))
                    .is_some_and(|agg| agg.fixed_result)
                {
                    self.get(*evaluated)
                } else {
                    let mut fallback = self.get(*input).transform_struct("ListFunction.Eval");
                    fallback.shift_padding = 0;
                    fallback.mark_inferred();
                    fallback
                }
            }
            ("ListEvalBroadcast", [_, literal]) => self.get(*literal),
            ("ListEvalSingleton", [list, item]) => {
                let container = self.get(*list);
                let item = self.get(*item);
                let mut result = Provenance::default()
                    .replace_container_value(item.output_value(), item.clone());
                result.list_elements = Some(Rc::new(vec![item]));
                result.fixed_list_len = Some(1);
                result.outer_non_null = container.outer_non_null;
                result.outer_all_null = container.outer_all_null;
                let nulls = container.outer_null_sources();
                result.outer_nulls = Some(Rc::new(nulls.clone()));
                result.with_list_length(Some(nulls))
            }
            ("ListFunction.ToStruct" | "ArrayFunction.ToStruct", [list])
                if options.and_then(parse_to_struct_fields).is_some() =>
            {
                let fields = options.and_then(parse_to_struct_fields).unwrap();
                let container = self.get(*list);
                if container.outer_all_null {
                    if fields.is_empty() {
                        Provenance::all_null()
                    } else {
                        let members = fields
                            .into_iter()
                            .map(|field| (field, Provenance::all_null()))
                            .collect();
                        let mut out = Provenance::from_members(members);
                        out.outer_all_null = true;
                        out.outer_non_null = false;
                        out.outer_nulls = Some(Rc::new(container.outer_null_sources()));
                        out.row_order = container.row_order;
                        out
                    }
                } else if fields.is_empty() {
                    let mut out = Provenance::from_members(BTreeMap::new())
                        .apply_container_validity(&container);
                    if !container.outer_non_null {
                        out = out.with_control(&container.outer_null_sources());
                    }
                    out
                } else {
                    let members = fields
                        .into_iter()
                        .enumerate()
                        .map(|(index, field_name)| {
                            let member = container
                                .known_element(index as i128, &Provenance::default())
                                .unwrap_or_else(|| {
                                    if container.element.is_some() {
                                        container.selected_element(
                                            None,
                                            &Provenance::default(),
                                            false,
                                        )
                                    } else {
                                        let mut field = container.clone();
                                        if !field.list_order.is_empty() {
                                            let outer_order = field.list_order.remove(0);
                                            field.with_value_control(outer_order.as_ref().clone());
                                        }
                                        let controls = Provenance::merge([
                                            container.selection_nulls(),
                                            container.list_length().output_value(),
                                        ]);
                                        field.list_length = None;
                                        field.fixed_list_len = None;
                                        field.max_known_len = None;
                                        field.min_list_len = 0;
                                        field.shift_padding = 0;
                                        field.element = None;
                                        field.list_elements = None;
                                        field.alternative_slots = None;
                                        field.repeat_count = None;
                                        field.outer_non_null = false;
                                        field.outer_nulls = None;
                                        field.invalidate_positional_nulls();
                                        field.nullable_selection(&controls)
                                    }
                                })
                                .project_value(name);
                            (field_name, member)
                        })
                        .collect();
                    Provenance::from_members(members).apply_container_validity(&container)
                }
            }
            ("ListFunction.Length" | "ArrayFunction.Length", [expr]) => {
                let receiver = self.get(*expr);
                let mut length = receiver.list_length().observe_nulls();
                length = if name == "ListFunction.Length" {
                    length.direct(Aggregation, name, true)
                } else {
                    length.direct(Transformation, name, false)
                };
                length.set_outer_non_null(receiver.outer_non_null);
                length.outer_nulls = Some(Rc::new(receiver.outer_null_sources()));
                length
            }
            ("ListFunction.Get" | "ArrayFunction.Get" | "ListFunction.Gather", [_, index])
                if self.get(*index).outer_all_null || self.get(args[0]).outer_all_null =>
            {
                Provenance::all_null()
            }
            ("ListFunction.Get" | "ArrayFunction.Get", [list, index])
                if matches!(self.integer_literal(*index)?, Some(-1 | 0))
                    && self.singleton_concat_input(*list, name)?.is_some() =>
            {
                let source = self.singleton_concat_input(*list, name)?.unwrap();
                let construction = if name == "ListFunction.Get" {
                    "ListFunction.Concat"
                } else {
                    "ArrayFunction.Concat"
                };
                let mut value = self
                    .get(source)
                    .project_value(construction)
                    .project_value(name);
                self.preserve_mask(source, &mut value);
                value
            }
            ("ListFunction.Get", [list, index])
                if self.integer_literal(*index)? == Some(-1)
                    && matches!(self.unaliased(*list)?, ExprNode::ConcatList {args, length_args} if args.last().is_some_and(|arg| !length_args.contains(arg))) =>
            {
                let ExprNode::ConcatList { args, .. } = self.unaliased(*list)? else {
                    unreachable!()
                };
                let control = self.paired_control(args.iter().copied(), false)?;
                let last = self
                    .get(*args.last().unwrap())
                    .project_value("ListFunction.Concat")
                    .with_control(&control);
                let container = self.get(*list);
                if container.outer_non_null {
                    last.project_value(name)
                } else {
                    last.nullable_selection(&container.selection_nulls())
                        .project_value(name)
                }
            }
            (name, [list, rest @ ..])
                if matches!(list_operation(name), Some("Get" | "First" | "Last"))
                    && (self.get(*list).element.is_some()
                        || self.get(*list).alternative_slots.is_some()) =>
            {
                let container = self.get(*list);
                let position = match rest {
                    [index] => self.integer_literal(*index)?,
                    [] if list_operation(name) == Some("Last") => Some(-1),
                    [] => Some(0),
                    _ => None,
                };
                let index = self.many(rest);
                position
                    .filter(|&k| {
                        rest.is_empty()
                            || options == Some("null_on_oob")
                            || container
                                .width_bound()
                                .is_none_or(|w| collection_slot(k, w).is_some())
                    })
                    .and_then(|k| container.known_element(k, &index))
                    .unwrap_or_else(|| {
                        if container.element.is_some() {
                            container.selected_element(None, &index, false)
                        } else {
                            container.clone().into_list_value().with_control(&index)
                        }
                    })
                    .project_value(name)
            }
            ("ListFunction.Gather", [list, indices])
                if self.get(*list).element.is_some()
                    || self.get(*indices).list_elements.is_some() =>
            {
                // Gather returns a list with the shape of the indices. An invalid
                // index nullifies its element, while a null input list nullifies the result.
                let mut container = self.get(*list);
                if container.element.is_none() {
                    let mut element = container.clone().into_list_value();
                    element.outer_non_null = false;
                    element.outer_nulls = None;
                    container.element = Some(Rc::new(element));
                }
                let empty = container.fixed_list_len == Some(0) && options == Some("null_on_oob");
                let select = |position: Option<i128>, index: &Provenance| {
                    if let Some(slot) = position
                        .filter(|&k| {
                            options == Some("null_on_oob")
                                || container
                                    .width_bound()
                                    .is_none_or(|w| collection_slot(k, w).is_some())
                        })
                        .and_then(|k| container.known_element(k, index))
                    {
                        return slot;
                    }
                    container.selected_element(None, index, false)
                };
                let slots = if let Some(positions) = self.literal_gather_indices(*indices)? {
                    Some(
                        positions
                            .into_iter()
                            .map(|k| match k {
                                Some(_) => select(k, &Provenance::default()),
                                None => Provenance::all_null(),
                            })
                            .collect::<Vec<_>>(),
                    )
                } else {
                    let indices = self.get(*indices);
                    indices.list_elements.as_ref().map(|slots| {
                        (0..slots.len())
                            .map(|i| {
                                let index =
                                    indices.selected_element(Some(i), &Provenance::default(), true);
                                if empty || index.outer_all_null {
                                    Provenance::all_null()
                                } else {
                                    let position = index
                                        .integer_bounds
                                        .filter(|(lo, hi)| lo == hi)
                                        .map(|(lo, _)| lo);
                                    let mut selected = select(position, &index);
                                    if !index.outer_non_null {
                                        selected = selected
                                            .nullable_selection(&index.outer_null_sources());
                                    }
                                    selected
                                }
                            })
                            .collect()
                    })
                };
                let indices = self.get(*indices);
                let element = match slots.as_deref() {
                    Some([only]) => only.clone(),
                    Some(items) => Provenance::merge_choices(items.iter().cloned()),
                    None if empty
                        || indices
                            .element
                            .as_ref()
                            .is_some_and(|item| item.outer_all_null) =>
                    {
                        Provenance::all_null()
                    }
                    None => container.selected_element(None, &indices.output_value(), false),
                };
                let nulls = Provenance::merge([
                    container.outer_null_sources(),
                    indices.outer_null_sources(),
                ]);
                let length = indices.list_length().with_control(&nulls);
                let mut result = element.output_value().with_list_length(Some(length));
                result.with_value_control(nulls.clone());
                result.outer_all_null = false;
                result.element = Some(Rc::new(element));
                result.outer_non_null = container.outer_non_null && indices.outer_non_null;
                result.outer_nulls = Some(Rc::new(nulls));
                result.fixed_list_len = slots.as_ref().map(Vec::len).or(indices.fixed_list_len);
                result.list_elements = slots.map(Rc::new);
                result.project_value(name)
            }
            ("repeat_by", [item, count]) => self.repeat_by(*item, *count)?,
            ("ListFunction.Reverse", [arg])
                if self.get(*arg).list_elements.is_some()
                    || self.get(*arg).alternative_slots.is_some() =>
            {
                self.get(*arg).reverse_fixed_list()
            }
            ("ListFunction.SetOperation", [left, right]) => {
                let left = self.get(*left);
                let mut right = self.get(*right);
                // Difference and intersection consult right membership only.
                // Keep the inner levels because nested elements compare in order.
                if matches!(options, Some("difference" | "intersection")) {
                    if let Some(outer) = right.list_order.first_mut() {
                        *outer = Rc::new(Provenance::default());
                    }
                }
                let values = Provenance::merge([left, right].into_iter().map(|operand| {
                    operand
                        .into_list_value_with_deferred_order()
                        .observe_nulls()
                }));
                let comparisons = Provenance::merge(
                    values
                        .list_order
                        .iter()
                        .skip(1)
                        .map(|order| order.as_ref().clone()),
                );
                values
                    .with_control(&comparisons)
                    .direct(Transformation, name, false)
            }
            (name @ ("fill_null" | "coalesce" | "fill_null_with_strategy"), _)
                if self.padding_preserving_fill(name, args, options).is_some() =>
            {
                let source = self.get(self.padding_preserving_fill(name, args, options).unwrap());
                let mut value = source.clone().transform_struct(name);
                value.padding_base_non_null = source.padding_is_only_null_source();
                if name != "fill_null_with_strategy" {
                    value.unique_values = source.unique_values;
                    value.integer_bounds = source.integer_bounds;
                    value.distinct_ends = source.distinct_ends;
                    value.distinct_flags = source.distinct_flags.map(|mut flags| {
                        flags.multiset = Rc::new(flags.multiset.as_ref().clone().direct(
                            Transformation,
                            name,
                            false,
                        ));
                        flags
                    });
                    value.union_null_counts = source.union_null_counts;
                    value.shifted_union_count = source.shifted_union_count;
                }
                value.outer_all_null = source.outer_all_null;
                value
            }
            ("fill_null", [receiver, fill]) if self.integer_literal(*fill)? == Some(0) => {
                let source = self.get(*receiver);
                Provenance::merge_choices([
                    source.clone().without_null_padding().observe_nulls(),
                    self.get(*fill),
                ])
                .transform_struct(name)
                .with_zero_padding(&source)
                .with_non_null_outer()
            }
            ("coalesce" | "fill_null", _) => {
                let args = self.reachable_fallbacks(args, self.nonempty_group);
                let mut choices = Vec::new();
                for (i, &arg) in args.iter().enumerate() {
                    let operand = self.get(arg);
                    let present = if i + 1 < args.len()
                        && (operand.members.is_some() || operand.element.is_some())
                    {
                        self.present_fallback(arg)?
                    } else {
                        arg
                    };
                    choices.push(present);
                }
                let mut value = Provenance::merge_choices(
                    choices.iter().map(|&arg| self.get(arg).observe_nulls()),
                );
                if let Some((_, earlier)) = args.split_last() {
                    let control = Provenance::merge(
                        earlier
                            .iter()
                            .map(|&arg| self.get(arg).outer_null_sources()),
                    );
                    if value.members.is_some()
                        || value.element.is_some()
                        || value.list_length.is_some()
                    {
                        value = value.with_control(&control);
                    } else if choices != args {
                        value.with_value_control(control);
                    }
                }
                value.set_outer_non_null(args.iter().any(|&arg| self.get(arg).outer_non_null));
                if value.fixed_list_len.is_some() && value.outer_non_null {
                    value.list_length = Some(Rc::default());
                }
                if value.outer_non_null {
                    self.restore_common_slots(&mut value, &choices, &[])?;
                }
                value.restore_constant_members(value.outer_non_null);
                self.restore_common_members(&mut value, &choices, None)?;
                value.project_value(name)
            }
            ("ListFunction.Concat", _) => {
                Provenance::merge_choices(args.iter().map(|&arg| self.get(arg)))
                    .with_value_nullability()
                    .transform_struct(name)
            }
            ("BooleanFunction.IsNotNull", [expr]) => {
                let source = self.get(*expr);
                let mut mask = source
                    .clone()
                    .without_null_padding()
                    .outer_null_sources()
                    .direct(Transformation, name, false)
                    .with_zero_padding(&source)
                    .with_control(&source.zero_padding())
                    .with_non_null_outer();
                mask.zero_or_one = known_null_mask(&source).map(|all_null| !all_null);
                mask
            }
            ("BooleanFunction.IsNull", [expr]) => {
                let source = self.get(*expr);
                let mut mask = source
                    .outer_null_sources()
                    .direct(Transformation, name, false)
                    .with_control(&source.zero_padding())
                    .with_non_null_outer();
                mask.zero_or_one = known_null_mask(&source);
                mask
            }
            (name, [arg]) if is_distinct_mask(name) => {
                let mut value = self
                    .get(*arg)
                    .into_list_value()
                    .observe_nulls()
                    .direct(Transformation, name, false)
                    .with_non_null_outer();
                let multiset = self.unordered_values(&[*arg]).observe_nulls().direct(
                    Transformation,
                    name,
                    false,
                );
                value.distinct_ends = DistinctEnds {
                    first: name == "BooleanFunction.IsFirstDistinct",
                    last: name == "BooleanFunction.IsLastDistinct",
                };
                let source = self.get(*arg);
                if source.unique_values && source.outer_non_null {
                    value.zero_or_one = Some(name != "BooleanFunction.IsDuplicated");
                }
                value.distinct_flags = Some(DistinctFlags {
                    multiset: Rc::new(multiset),
                    ordered: value.distinct_ends.first || value.distinct_ends.last,
                    value_set_rows: source.value_set_rows,
                });
                value
            }
            (name, _) if has_distinct_height(name) => {
                // Sort keys can change the input height without changing the values
                // within the multiset. Only drop the keys from value provenance.
                let height = self.projection_height(args.iter().copied())?;
                let rows = height.operand_rows(&self.row_sources);
                let values = self
                    .many(args)
                    .observe_nulls()
                    .direct(Transformation, name, false);
                let distinct = values.clone().with_control(
                    &rows
                        .presence
                        .clone()
                        .indirect(Filter, "distinct input rows"),
                );
                // Distinct drops the operand's height controls, but an
                // independent series remains a series with an alignment.
                let positional = height.has_series_literal
                    || (!height.inherits_input && !height.effects.epochs.is_empty());
                self.distinct_rows.insert(
                    (id, self.nonempty_group),
                    (
                        self.unordered_values(args)
                            .observe_nulls()
                            .with_control(
                                &rows
                                    .presence
                                    .clone()
                                    .indirect(Filter, "distinct input rows"),
                            )
                            .indirect(FilterEffect, "distinct values"),
                        height.order_sensitive
                            || (!self.frame_order_independent(args)?
                                && !self.distinct_operand_multiset_is_order_invariant(args)?),
                        positional,
                    ),
                );
                if matches!(name, "unique" | "unique_stable") {
                    distinct
                } else {
                    Self::with_row_count(values, name, rows.all())
                }
            }
            ("gather_every", [expr]) => {
                self.select_positions(*expr, name, Provenance::default())?
            }
            ("RangeFunction.IntRange", [start, end])
                if args.iter().all(|&arg| self.get(arg).outer_non_null) =>
            {
                let mut range = self
                    .many(args)
                    .with_value_nullability()
                    .direct(Transformation, name, false)
                    .with_non_null_outer();
                range.unique_values = options
                    .and_then(int_range_step)
                    .is_some_and(|step| step != 0);
                if range.unique_values {
                    if let (Some(start), Some(end)) =
                        (self.integer_literal(*start)?, self.integer_literal(*end)?)
                    {
                        range.integer_bounds = Some((start.min(end), start.max(end)));
                    }
                }
                range
            }
            ("RangeFunction.LinearSpace", [start, end, samples])
                if self.unique_linear_space(*start, *end, *samples)? =>
            {
                let mut range = self
                    .many(args)
                    .direct(Transformation, name, false)
                    .with_non_null_outer();
                range.unique_values = true;
                range
            }
            ("reverse", [expr]) => {
                let source = self.get(*expr);
                let mut value = source.clone().reverse_null_padding().transform_struct(name);
                value.unique_values = source.unique_values;
                value.integer_bounds = source.integer_bounds;
                value.value_set_rows = source.value_set_rows.clone();
                value.padding_base_non_null = source.padding_is_only_null_source();
                value.distinct_ends = DistinctEnds {
                    first: source.distinct_ends.last,
                    last: source.distinct_ends.first,
                };
                value.distinct_flags = source.distinct_flags.map(|mut flags| {
                    flags.multiset =
                        Rc::new(flags.multiset.as_ref().clone().transform_struct(name));
                    flags
                });
                value.union_null_counts = source.union_null_counts.map(|mut counts| {
                    let counts_mut = Rc::make_mut(&mut counts);
                    counts_mut.null_end = counts_mut.null_end.map(|end| match end {
                        NullPadPosition::Leading => NullPadPosition::Trailing,
                        NullPadPosition::Trailing => NullPadPosition::Leading,
                        other => other,
                    });
                    counts
                });
                value.shifted_union_count = source.shifted_union_count;
                value.positional_shift_nulls = source.positional_shift_nulls;
                value.has_positional_null_mask = source.has_positional_null_mask;
                value.outer_all_null = source.outer_all_null;
                value.zero_or_one = source.zero_or_one;
                value
            }
            ("drop_nulls", [expr]) => {
                let source = self.get(*expr);
                let mut value = source
                    .clone()
                    .without_null_padding()
                    .observe_nulls()
                    .transform_struct(name)
                    .with_non_null_outer();
                value.unique_values = source.unique_values;
                value.integer_bounds = source.integer_bounds;
                value
            }
            ("shift" | "shift_and_fill", [input, amount, fill @ ..])
                if self.get(*input).members.is_some() || self.get(*input).element.is_some() =>
            {
                let source = self.get(*input);
                if self.integer_literal(*amount)? == Some(0) {
                    source.project_value(name)
                } else {
                    let rows = self
                        .projection_height([*input])?
                        .operand_rows(&self.row_sources);
                    let controls = rows.height().with_control(&self.get(*amount));
                    let mut shifted = if let [fill] = fill {
                        Provenance::merge_choices([source, self.get(*fill)]).with_control(&controls)
                    } else {
                        let non_null = source.outer_non_null;
                        let mut shifted = source.nullable_selection(&controls);
                        shifted.positional_shift_nulls =
                            non_null && self.integer_literal(*amount)?.is_some();
                        shifted.has_positional_null_mask = shifted.positional_shift_nulls;
                        shifted
                    };
                    shifted = shifted.project_value(name);
                    self.with_operand_height(shifted, name, [*input], true)?
                }
            }
            ("shift", [expr, amount])
                if self.integer_literal(*amount)?.is_some()
                    && (self.get(*expr).has_null_padding() || self.get(*expr).outer_non_null) =>
            {
                let source = self.get(*expr);
                let non_null = source.outer_non_null;
                let mut value = source.into_list_value().expose_zero_padding();
                let amount = self.integer_literal(*amount)?.unwrap_or_default();
                if amount != 0 {
                    // Moving padding toward its own end always discards
                    // the same prefix or suffix of the unpadded values.
                    let toward_padding =
                        value.padding_position == NullPadPosition::sorted(amount < 0);
                    if !toward_padding {
                        value = value.position_null_padding(NullPadPosition::Shifted);
                    }
                    value.invalidate_positional_nulls();
                    value.outer_non_null = false;
                    value.outer_nulls = None;
                }
                let value = value.direct(Transformation, name, false);
                let mut value = self.with_operand_height(value, name, [*expr], true)?;
                if non_null {
                    if amount == 0 {
                        value = value.with_non_null_outer();
                    } else {
                        let rows = self
                            .projection_height([*expr])?
                            .operand_rows(&self.row_sources);
                        value.outer_nulls = Some(Rc::new(rows.height()));
                        value.positional_shift_nulls = true;
                        value.has_positional_null_mask = true;
                    }
                }
                value
            }
            _ => {
                let preserves_padding = (args.len() == 2 && matches!(name, "log" | "pow"))
                    || (args.len() == 1 && null_preserving_numeric_unary(name));
                let mut first = args
                    .first()
                    .map(|&id| {
                        let value = self.get(id);
                        let value = if matches!(name, "negate" | "abs") {
                            value
                        } else {
                            value.expose_zero_padding()
                        };
                        if preserves_padding {
                            value
                        } else {
                            value.expose_null_padding()
                        }
                    })
                    .unwrap_or_default();
                let operation = list_operation(name);
                let list_bound = first.width_bound();
                let list_order = if first.list_order.is_empty() {
                    Vec::new()
                } else if self.list_ignores_element_order(name, args)
                    || matches!(operation, Some("Unique" | "Unique(stable)"))
                {
                    // Comparison observes inner lists in order. The outer
                    // order affects unique's output sequence only.
                    let outer = first.list_order.remove(0);
                    let outer = match operation {
                        Some("Unique" | "Unique(stable)") => Some(outer),
                        Some("Sort") => Some(Rc::new(Provenance::default())),
                        _ => None,
                    };
                    let nested = outer.map_or_else(Vec::new, |outer| {
                        std::iter::once(outer)
                            .chain(first.list_order.iter().cloned())
                            .collect()
                    });
                    first = first.observe_list_order();
                    nested
                } else if list_preserves_element_order_dependency(name) {
                    std::mem::take(&mut first.list_order)
                } else if matches!(operation, Some("Get" | "First" | "Last")) {
                    let outer = first.list_order.remove(0);
                    first.with_value_control(outer.as_ref().clone());
                    std::mem::take(&mut first.list_order)
                } else {
                    first = first.observe_list_order();
                    Vec::new()
                };
                let length = first
                    .list_length
                    .as_deref()
                    .filter(|_| list_length_uses_only_shape(name))
                    .map(|length| {
                        Provenance::merge([
                            length.clone(),
                            if operation == Some("Shift") {
                                self.many(&args[1..])
                                    .indirect(Conditional, "positional shift")
                            } else {
                                self.many(&args[1..]).indirect(Filter, name)
                            },
                        ])
                    });
                let nulls = list_transform_preserves_outer_nulls(name).then(|| {
                    // Null lengths mean “through the end”. A null offset nullifies the list.
                    let null_args = if name == "ListFunction.Slice" && args.len() == 3 {
                        &args[..2]
                    } else {
                        args
                    };
                    let non_null = null_args.iter().all(|&arg| self.get(arg).outer_non_null);
                    let sources = Provenance::merge(null_args.iter().map(|&arg| {
                        let nulls = self.get(arg).outer_null_sources();
                        if operation == Some("Shift") && arg == args[1] {
                            nulls.direct_as_control(Conditional, "positional shift")
                        } else {
                            nulls
                        }
                    }));
                    (non_null, sources)
                });
                let subtype = if matches!(
                    name,
                    "ListFunction.Sum"
                        | "ListFunction.Min"
                        | "ListFunction.Max"
                        | "ListFunction.Mean"
                ) {
                    Aggregation
                } else {
                    Transformation
                };
                let parameters = if operation == Some("Shift") {
                    self.many(&args[1..])
                        .indirect(Conditional, "positional shift")
                } else {
                    self.many(args.get(1..).unwrap_or_default())
                };
                let mut values = if length.is_some() {
                    Provenance::merge([first, parameters])
                } else {
                    Provenance::merge([first.into_list_value(), parameters])
                }
                .direct(subtype, name, is_masking(name))
                .with_list_length(length);
                self.list_operation_bounds(&mut values, name, args, list_bound)?;
                values.list_order = list_order;
                if matches!(operation, Some("Reverse" | "DropNulls")) {
                    values.renew_list_order();
                }
                if let Some((non_null, sources)) = nulls {
                    values.set_outer_non_null(non_null);
                    values.outer_nulls = Some(Rc::new(sources));
                } else if let [arg] = args {
                    let source = self.get(*arg);
                    if matches!(name, "abs" | "negate")
                        || (null_preserving_numeric_unary(name)
                            && (source.has_positional_null_mask
                                || self.has_exact_dtype(*arg, 0, ExactDtype::Float)
                                || self.has_exact_dtype(*arg, 0, ExactDtype::Integer)))
                    {
                        values.outer_non_null = source.outer_non_null;
                        values.outer_all_null = source.outer_all_null;
                        values.outer_nulls = Some(Rc::new(source.deferred_outer_null_sources()));
                        values.has_positional_null_mask = source.has_positional_null_mask;
                        values.positional_shift_nulls = source.positional_shift_nulls;
                        values.null_mask_order = source.null_mask_order.clone();
                        values.mask_identity = source.mask_identity.clone();
                        if matches!(name, "abs" | "negate") {
                            values.padding_base_non_null = source.padding_is_only_null_source();
                        }
                        if name == "abs" {
                            values.zero_or_one = source.zero_or_one;
                        } else if name == "negate" {
                            values.unique_values = source.unique_values;
                            values.integer_bounds =
                                source.integer_bounds.and_then(|(low, high)| {
                                    let (min, max) =
                                        integer_dtype_bounds(self.integer_dtype(*arg)?)?;
                                    let (low, high) = (high.checked_neg()?, low.checked_neg()?);
                                    (min <= low && high <= max).then_some((low, high))
                                });
                        }
                    }
                } else if name == "log" && args.len() == 2 {
                    let sources = args.iter().map(|&arg| self.get(arg));
                    values.set_outer_non_null(sources.clone().all(|value| value.outer_non_null));
                    values.outer_nulls = Some(Rc::new(Provenance::merge(
                        sources.map(|value| value.outer_null_sources()),
                    )));
                }
                let values = if matches!(
                    name,
                    "drop_nulls" | "fill_null_with_strategy" | "interpolate" | "interpolate_by"
                ) {
                    values.observe_nulls()
                } else if preserves_padding {
                    let values = match args {
                        [left, right] if self.padded_pair_conflicts(*left, *right)? => {
                            values.promote_null_padding()
                        }
                        _ => values,
                    };
                    values.with_exposed_join_nullability()
                } else {
                    values.with_value_nullability()
                };
                if height == FunctionHeight::Preserving || matches!(name, "diff" | "mode" | "rle") {
                    self.with_operand_height(values, name, height_operands(name, args), true)?
                } else {
                    values
                }
            }
        })
    }

    fn evaluate(
        &mut self,
        id: ExprId,
        body: Option<WindowBody>,
    ) -> Result<Rc<Provenance>, LineageError> {
        let expr = self.expression(id)?;
        let discards_order = matches!(
            expr,
            ExprNode::Agg { name, args } if self.is_order_invariant_reduction(name, args)
        );
        let selects_sorted_field = matches!(expr, ExprNode::Agg { name, args }
            if matches!(args.as_slice(), [arg] if self.struct_sort_receiver(*arg, name)
                .is_some_and(|sort| sort.extracts_field())));
        let result = match expr {
            ExprNode::Column(name) => {
                let mut value = column(self.columns, self.node, name)?.clone();
                if self.scoped_rows {
                    value.clear_multiset_facts();
                    value.positional_shift_nulls = false;
                    value.padding_base_non_null = false;
                }
                value
            }
            ExprNode::Field(name) => {
                let scope = self
                    .struct_scope
                    .as_ref()
                    .ok_or(LineageError::InvalidNode {
                        node: self.node,
                        reason: "field outside a struct evaluation",
                    })?;
                let mut value = scope.receiver.struct_field(name, &format!("field({name})"));
                if self.scoped_rows {
                    value.clear_multiset_facts();
                    value.positional_shift_nulls = false;
                    value.padding_base_non_null = false;
                }
                value
            }
            ExprNode::Element => self
                .element
                .as_ref()
                .ok_or(LineageError::InvalidNode {
                    node: self.node,
                    reason: "element outside a list aggregation",
                })?
                .value
                .clone(),
            ExprNode::ListAgg { .. } | ExprNode::ListEval { .. } => {
                unreachable!("evaluated in its element scope")
            }
            ExprNode::StructEval { .. } => unreachable!("evaluated in its struct scope"),
            ExprNode::Literal {
                dtype,
                value: literal,
                non_null,
                all_null,
                is_series,
                known_len,
            } => {
                let mut value = Provenance::default()
                    .with_list_length(is_list_dtype(dtype).then(Provenance::default));
                value.outer_non_null = *non_null == Some(true);
                value.outer_all_null = *all_null || (!is_series && *non_null == Some(false));
                if !is_series && *non_null == Some(true) && zero_or_one_dtype(dtype) {
                    value.zero_or_one = match literal.as_str() {
                        "0" | "0.0" | "False" => Some(false),
                        "1" | "1.0" | "True" => Some(true),
                        _ => None,
                    };
                }
                value.integer_bounds = self.integer_literal(id)?.map(|n| (n, n));
                value.fixed_list_len = array_width(dtype).or_else(|| {
                    (!is_series && dtype.starts_with("List("))
                        .then_some(*known_len)
                        .flatten()
                });
                if value.fixed_list_len == Some(0) && value.outer_non_null && !is_series {
                    value.list_elements = Some(Rc::new(Vec::new()));
                    value.element = Some(Rc::new(Provenance::default()));
                }
                value
            }
            ExprNode::Len | ExprNode::Agg { .. }
                if self.element.is_some()
                    && (matches!(expr, ExprNode::Len) || self.is_element_len(expr)?) =>
            {
                self.row_sources
                    .all()
                    .direct(Aggregation, "len", true)
                    .with_non_null_outer()
            }
            ExprNode::Len => self.row_sources.height().with_non_null_outer(),
            ExprNode::Alias { expr, .. } => {
                return Ok(Rc::clone(&self.memo[&(*expr, self.nonempty_group)]));
            }
            ExprNode::Inferred { expr, null_inputs } => {
                let mut value = self.get(*expr);
                if let Some(inputs) = null_inputs {
                    if let ExprNode::ListAgg { input, .. } | ExprNode::ListEval { input, .. } =
                        self.expression(*expr)?
                    {
                        if matches!(self.expression(*input)?, ExprNode::Column(_))
                            && self.list_aggregations[&(*expr, self.nonempty_group)].fixed_result
                        {
                            return Ok(Rc::new(value));
                        }
                    }
                    if let ExprNode::Function { name, args, .. } = self.expression(*expr)? {
                        if name == "ListFunction.Reverse"
                            && args.len() == 1
                            && matches!(self.expression(args[0])?, ExprNode::Column(_))
                            && (value.list_elements.is_some() || value.alternative_slots.is_some())
                        {
                            return Ok(Rc::new(value));
                        }
                    }
                    // Polars also exposes built-ins such as list.reverse as list.eval.
                    // Recovered null-preserving operations already carry their operand's mask.
                    let preserves_nulls = matches!(
                        self.expression(*expr)?,
                        ExprNode::Function { name, .. } if list_transform_preserves_outer_nulls(name)
                    ) || matches!(
                        self.expression(*expr)?,
                        ExprNode::ListAgg { .. } | ExprNode::ListEval { .. }
                    );
                    if !preserves_nulls {
                        value.invalidate_positional_nulls();
                        value.outer_non_null = false;
                        value.outer_nulls = Some(Rc::new(self.opaque_inputs(inputs)?));
                    }
                }
                value.mark_inferred();
                value.value_set_rows = None;
                value.sorted_value_set = false;
                value
            }
            ExprNode::BinaryExpr { left, op, right } => {
                let mut a = self.get(*left).into_list_value();
                let mut b = self.get(*right).into_list_value();
                let preserves_zero = canonical_operator(op) == "Multiply"
                    && self.has_exact_dtype(*left, 0, ExactDtype::Integer)
                    && self.has_exact_dtype(*right, 0, ExactDtype::Integer)
                    && (self.is_frame_constant_scalar(*left)?
                        || self.is_frame_constant_scalar(*right)?
                        || (self.alignment_scope(*left)?.as_ref().map(SortScope::from)
                            == self.alignment_scope(*right)?.as_ref().map(SortScope::from)
                            && !self.padded_pair_conflicts(*left, *right)?));
                if !preserves_zero {
                    a = a.expose_zero_padding();
                    b = b.expose_zero_padding();
                }
                if null_propagating_binary(op) {
                    if self.padding_masked_shift(*left, *right)? {
                        b = b.discard_null_padding();
                    } else if self.padding_masked_shift(*right, *left)? {
                        a = a.discard_null_padding();
                    } else if self.padded_pair_conflicts(*left, *right)? {
                        a = a.promote_null_padding();
                        b = b.promote_null_padding();
                    }
                }
                let values = Provenance::merge([a, b]);
                let values = if is_missing_comparison(op) {
                    values.observe_nulls()
                } else if null_propagating_binary(op) {
                    values.with_exposed_join_nullability()
                } else {
                    values.with_value_nullability()
                };
                let operator = canonical_operator(op);
                let description = if operator == op
                    && (is_comparison(op)
                        || is_numeric_arithmetic(op)
                        || boolean_connective(op).is_some())
                {
                    Cow::Owned(format!("Operator.{operator}"))
                } else {
                    Cow::Borrowed(op.as_str())
                };
                let mut value = values.direct(Transformation, &description, false);
                (value.unique_values, value.integer_bounds) =
                    self.injective_integer_arithmetic(*left, op, *right)?;
                if is_missing_comparison(op) {
                    value.with_non_null_outer()
                } else {
                    value
                }
            }
            ExprNode::Cast { dtype, .. } if dtype == "Null" => Provenance::all_null(),
            ExprNode::Cast {
                expr,
                dtype,
                options,
                source_dtype,
            } => {
                let value = self.get(*expr).with_exposed_join_nullability();
                let value = if dtype_is_exact(dtype, 0, ExactDtype::Summable)
                    || dtype.starts_with("Float")
                {
                    value
                } else {
                    value.expose_zero_padding()
                };
                let constant = value.zero_or_one.filter(|_| zero_or_one_dtype(dtype));
                let unique = value.unique_values
                    && *options == Some(0)
                    && self.injective_integer_cast(*expr, dtype);
                let value_set_rows = self
                    .integer_dtype(*expr)
                    .filter(|source| lossless_numeric_cast(source, dtype))
                    .and(value.value_set_rows.clone());
                let bounds = value.integer_bounds;
                let distinct_ends = value.distinct_ends;
                let distinct_flags = zero_or_one_dtype(dtype)
                    .then(|| value.distinct_flags.clone())
                    .flatten();
                let union_null_counts = (*options == Some(0))
                    .then(|| value.union_null_counts.clone())
                    .flatten();
                let shifted_union_count = (*options == Some(0))
                    .then(|| value.shifted_union_count.clone())
                    .flatten();
                let description = format!("cast to {dtype}");
                let mut cast = self.cast_value(
                    Some(*expr),
                    dtype,
                    value,
                    source_dtype.as_deref(),
                    *options == Some(0),
                );
                // The visitor marks strict and proven infallible casts as option 0.
                cast.zero_or_one = constant;
                cast.unique_values = unique;
                cast.value_set_rows = value_set_rows;
                cast.integer_bounds = bounds.filter(|_| unique);
                if zero_or_one_dtype(dtype) {
                    cast.distinct_ends = distinct_ends;
                }
                cast.distinct_flags = distinct_flags.map(|mut flags| {
                    flags.multiset = Rc::new(flags.multiset.as_ref().clone().direct(
                        Transformation,
                        &description,
                        false,
                    ));
                    flags
                });
                cast.union_null_counts = union_null_counts;
                cast.shifted_union_count = shifted_union_count;
                cast
            }
            ExprNode::ConcatList { args, length_args }
            | ExprNode::ConcatArray {
                args,
                array_args: length_args,
            } => self.concat_collection(
                args,
                length_args,
                matches!(expr, ExprNode::ConcatArray { .. }),
            )?,
            ExprNode::Function {
                name,
                args,
                height,
                options,
            } => self.evaluate_function(id, name, args, *height, options.as_deref())?,
            ExprNode::Struct { fields } => {
                let height = self.projection_height([id])?;
                if (!height.is_fixed() || height.has_series_literal)
                    && (!height.preserves_input_height() || self.tracks_alignment())
                {
                    let rows = self.struct_rows(id, fields)?;
                    self.struct_rows.insert((id, self.nonempty_group), rows);
                }
                let mut members = Columns::new();
                for field in fields {
                    let mut value = self.get(field.expr).project_value("as_struct");
                    value.is_frame_constant_scalar = matches!(
                        self.unaliased(field.expr)?,
                        ExprNode::Literal {
                            is_series: false,
                            ..
                        }
                    );
                    if let Some(order) = &mut value.row_order {
                        if let Some(rows) = self.alignment_scope(field.expr)? {
                            Rc::make_mut(order).order_identity = Self::permutation_identity(&rows);
                        }
                    }
                    members.insert(field.output_name.clone(), value);
                }
                Provenance::from_members(members)
            }
            ExprNode::StructField { expr, name } => self
                .get(*expr)
                .struct_field(name, &format!("StructFunction.FieldByName({name})")),
            ExprNode::Agg { name, args }
                if matches!(name.as_str(), "count" | "null_count")
                    && args.len() == 1
                    && self.get(args[0]).union_null_counts.is_some() =>
            {
                let counts = self.get(args[0]).union_null_counts.unwrap();
                let control = if name == "count" {
                    &counts.non_nulls
                } else {
                    &counts.nulls
                };
                Self::with_row_count(
                    Provenance::default().with_non_null_outer(),
                    name,
                    control.clone(),
                )
            }
            ExprNode::Agg { name, args }
                if name == "count"
                    && args.len() == 1
                    && self.get(args[0]).shifted_union_count.is_some() =>
            {
                let count = self.get(args[0]).shifted_union_count.unwrap();
                Self::with_row_count(
                    Provenance::default().with_non_null_outer(),
                    name,
                    count.as_ref().clone(),
                )
            }
            ExprNode::Agg { name, args }
                if name == "count"
                    && args.len() == 1
                    && (self.get(args[0]).outer_non_null
                        || self.get(args[0]).outer_all_null
                        || self.get(args[0]).positional_shift_nulls
                        || self.get(args[0]).padding_is_only_null_source()) =>
            {
                let mut value = Provenance::default().with_non_null_outer();
                let operand = self.get(args[0]);
                value.inferred = operand.deferred_outer_null_sources().inferred;
                if operand.padding_is_only_null_source() {
                    self.with_operand_height(value, "count", [args[0]], true)?
                } else if operand.outer_non_null || operand.positional_shift_nulls {
                    self.with_operand_height(value, "len", [args[0]], true)?
                } else {
                    value
                }
            }
            ExprNode::Agg { name, args }
                if name == "count"
                    && args.len() == 1
                    && self.get(args[0]).has_positional_null_mask =>
            {
                let values = self
                    .get(args[0])
                    .deferred_outer_null_sources()
                    .without_row_order()
                    .direct(Aggregation, name, true);
                self.with_operand_height(values, name, [args[0]], true)?
            }
            ExprNode::Agg { name, args }
                if matches!(name.as_str(), "null_count" | "BooleanFunction.HasNulls")
                    && args.len() == 1 =>
            {
                let operand = self.get(args[0]);
                if operand.outer_non_null {
                    let mut value = Provenance::default().with_non_null_outer();
                    value.inferred = operand.deferred_outer_null_sources().inferred;
                    value
                } else {
                    let values = operand
                        .deferred_outer_null_sources()
                        .without_row_order()
                        .direct(Aggregation, name, is_masking(name));
                    let rows = self
                        .projection_height([args[0]])?
                        .operand_rows(&self.row_sources);
                    let controls = if name == "null_count"
                        && (operand.outer_all_null || operand.positional_shift_nulls)
                    {
                        rows.height()
                    } else if name == "null_count" {
                        rows.all()
                    } else {
                        rows.presence
                    };
                    let controls = if operand.outer_nulls.is_some() {
                        // These sources already supply the outer null mask for each row.
                        controls.without_covered_row_counts(&values)
                    } else {
                        controls
                    };
                    let mut value = Self::with_row_count(values, name, controls);
                    value = value.with_non_null_outer();
                    value
                }
            }
            ExprNode::Agg { name, args }
                if matches!(name.as_str(), "arg_min" | "arg_max")
                    && args.len() == 1
                    && self.get(args[0]).outer_all_null =>
            {
                Provenance::all_null()
            }
            ExprNode::Agg { name, args }
                if name == "sum" && args.len() == 1 && self.has_null_dtype(args[0])? =>
            {
                Provenance::all_null()
            }
            ExprNode::Agg { name, args } => {
                if matches!(
                    name.as_str(),
                    "first" | "last" | "first_non_null" | "last_non_null"
                ) && matches!(args.as_slice(), [arg] if self.exact_height(*arg) == Some(0))
                {
                    return Ok(Rc::new(Provenance::all_null()));
                }
                if self.matching_distinct_end(name, args)
                    || (matches!(
                        name.as_str(),
                        "max" | "BooleanFunction.Any" | "BooleanFunction.Any(ignore_nulls=false)"
                    ) && matches!(args.as_slice(), [arg] if self.get(*arg).distinct_flags.is_some_and(|flags| flags.ordered)))
                {
                    let height = self.projection_height(args.iter().copied())?;
                    let nullable = reduction_can_return_null_on_empty(name);
                    if height.exact.is_some()
                        || ((self.input_nonempty || self.nonempty_group)
                            && height.preserves_input_height())
                    {
                        if nullable && height.exact == Some(0) {
                            Provenance::all_null()
                        } else {
                            Provenance::default().with_non_null_outer()
                        }
                    } else {
                        let rows = height.operand_rows(&self.row_sources).emptiness();
                        let mut value =
                            Self::with_row_count(Provenance::default(), name, rows.clone());
                        if nullable {
                            value.outer_nulls = Some(Rc::new(rows));
                        } else {
                            value = value.with_non_null_outer();
                        }
                        value
                    }
                } else if let Some(is_one) = self.constant_reduction_operand(name, args) {
                    let value = Provenance::default().with_non_null_outer();
                    if name == "sum" {
                        if is_one {
                            self.with_operand_height(value, "len", args.iter().copied(), true)?
                        } else {
                            value
                        }
                    } else {
                        let height = self.projection_height(args.iter().copied())?;
                        let nonempty = height.exact.is_some_and(|height| height > 0)
                            || ((self.input_nonempty || self.nonempty_group)
                                && height.preserves_input_height());
                        let vacuous = match name.as_str() {
                            "product"
                            | "BooleanFunction.All"
                            | "BooleanFunction.All(ignore_nulls=false)" => is_one,
                            "BooleanFunction.Any" | "BooleanFunction.Any(ignore_nulls=false)" => {
                                !is_one
                            }
                            _ => false,
                        };
                        if nonempty || vacuous {
                            value
                        } else {
                            let rows = height.operand_rows(&self.row_sources);
                            let rows = if matches!(
                                name.as_str(),
                                "min" | "max" | "product" | "mean" | "median"
                            ) {
                                rows.height()
                            } else {
                                rows.emptiness()
                            };
                            let mut value =
                                Self::with_row_count(Provenance::default(), name, rows.clone());
                            if reduction_can_return_null_on_empty(name) {
                                value.outer_nulls = Some(Rc::new(rows));
                            } else {
                                value = value.with_non_null_outer();
                            }
                            value
                        }
                    }
                } else if let Some(flags) = self.distinct_multiset(name, args) {
                    let description = format!("{name} of distinct flags");
                    let values =
                        flags
                            .multiset
                            .as_ref()
                            .clone()
                            .direct(Aggregation, &description, false);
                    self.with_operand_height(
                        values,
                        name,
                        args.iter().copied(),
                        name != "sum" || !flags.ordered,
                    )?
                } else if let Some(collected) = args.first().and_then(|&arg| {
                    (name == "sum")
                        .then(|| self.collected_list_length(arg))
                        .flatten()
                }) {
                    collected
                        .rows
                        .height()
                        .direct(Aggregation, "sum of group lengths", true)
                        .with_non_null_outer()
                } else if matches!(name.as_str(), "len" | "BooleanFunction.IsEmpty") {
                    self.with_operand_height(
                        Provenance::default(),
                        name,
                        args.iter().copied(),
                        name == "len",
                    )?
                } else if name == "implode" {
                    let rows = self
                        .projection_height(args.iter().copied())?
                        .operand_rows(&self.row_sources);
                    let size = rows.height().indirect(None, "implode list length");
                    let mut values = match args.as_slice() {
                        [arg] => self.get(*arg),
                        _ => self.many(args),
                    };
                    let mut order = values.row_order.take().unwrap_or_default();
                    if let [arg] = args.as_slice() {
                        if let Some(rows) = self.alignment_scope(*arg)? {
                            Rc::make_mut(&mut order).order_identity =
                                Self::permutation_identity(&rows);
                        }
                    }
                    let membership = rows
                        .all()
                        .without_covered_row_counts(&values)
                        .indirect(Aggregation, "implode input rows");
                    let element = values.outer_all_null.then(Provenance::all_null);
                    let mut list = values
                        .observe_nulls()
                        .transform_values(Aggregation, name)
                        .with_control(&membership)
                        .with_list_length(Some(size));
                    list.max_known_len = None;
                    list.shift_padding = 0;
                    list.fixed_list_len = args.first().and_then(|&id| self.exact_height(id));
                    list = list.with_non_null_outer();
                    list.outer_nulls = None;
                    list.element = element.map(Rc::new);
                    list.list_elements = None;
                    list.alternative_slots = None;
                    list.list_order.insert(0, order);
                    list
                } else {
                    let operands = if matches!(name.as_str(), "quantile" | "index_of") {
                        // The requested quantile or search value does not supply rows.
                        &args[..args.len().min(1)]
                    } else {
                        args
                    };
                    let values = match (name.as_str(), args.as_slice()) {
                        (
                            "first" | "last" | "first_non_null" | "last_non_null" | "item",
                            [expr],
                        ) => {
                            let mut value = self.select_values(
                                *expr,
                                Aggregation,
                                name,
                                Provenance::default(),
                            )?;
                            if self.sorted_value_set_endpoint(name, args) {
                                value.clear_row_order();
                            }
                            value
                        }
                        ("n_unique" | "approx_n_unique", _) => self
                            .unordered_values(args)
                            .observe_nulls()
                            .direct(Aggregation, name, true),
                        _ => {
                            let values = if discards_order {
                                self.unordered_reduction_values(args, name)
                            } else {
                                Provenance::merge(args.iter().map(|&arg| {
                                    self.reduction_operand(arg, name).into_list_value()
                                }))
                            };
                            values.direct(
                                Aggregation,
                                name.strip_suffix("(ignore_nulls=false)").unwrap_or(name),
                                is_masking(name),
                            )
                        }
                    }
                    .observe_nulls();
                    let counts_duplicates = !matches!(
                        name.as_str(),
                        "min"
                            | "max"
                            | "nan_min"
                            | "nan_max"
                            | "n_unique"
                            | "approx_n_unique"
                            | "first"
                            | "last"
                            | "first_non_null"
                            | "last_non_null"
                            | "BooleanFunction.Any"
                            | "BooleanFunction.All"
                            | "BooleanFunction.Any(ignore_nulls=false)"
                            | "BooleanFunction.All(ignore_nulls=false)"
                            | "BitwiseFunction.And"
                            | "BitwiseFunction.Or"
                    );
                    self.with_operand_height(
                        values,
                        name,
                        operands.iter().copied(),
                        counts_duplicates,
                    )?
                }
            }
            ExprNode::MinMaxBy { name, expr, by } => {
                let key = self.get(*by);
                let key_non_null = key.outer_non_null;
                let mut values =
                    self.select_values(*expr, Aggregation, name, key.clone().indirect(Sort, name))?;
                if !key_non_null {
                    let key_nulls = Rc::new(key.outer_null_sources().indirect(Aggregation, name));
                    let nulls = Provenance::merge([
                        values.outer_null_sources(),
                        key_nulls.as_ref().clone(),
                    ]);
                    values = values.with_empty_reduction(&key_nulls);
                    values.outer_nulls = Some(Rc::new(nulls));
                }
                self.with_operand_height(values, name, [*expr, *by], false)?
            }
            ExprNode::Ternary {
                predicate,
                truthy,
                falsy,
            } => {
                self.canonical_sort_key(*truthy)?;
                self.canonical_sort_key(*falsy)?;
                if self.same_canonical_key(*truthy, *falsy)
                    && (self.is_frame_constant_scalar(*predicate)?
                        || (self.projection_height([*truthy])?.preserves_input_height()
                            && self
                                .projection_height([*predicate])?
                                .preserves_input_height()))
                {
                    let value = self.get(*truthy);
                    return Ok(Rc::new(if value.members.is_some() {
                        value.project_value("conditional value")
                    } else {
                        value
                    }));
                }
                let shared_mask = self.same_trailing_padding_mask(*truthy, *falsy)
                    && self.projection_height([*truthy])?.preserves_input_height()
                    && self.projection_height([*falsy])?.preserves_input_height()
                    && (self.is_frame_constant_scalar(*predicate)?
                        || self
                            .projection_height([*predicate])?
                            .preserves_input_height());
                let choices = Provenance::merge_choices([
                    self.get(*truthy).expose_zero_padding(),
                    self.get(*falsy).expose_zero_padding(),
                ]);
                let mut value = if shared_mask {
                    choices.with_exposed_join_nullability()
                } else {
                    choices.with_value_nullability()
                }
                .project_value("conditional value")
                .with_control(
                    &self
                        .get(*predicate)
                        .indirect(Conditional, "conditional predicate"),
                );
                // A null alternative changes validity but contributes no element values.
                for (arm, other) in [(*truthy, *falsy), (*falsy, *truthy)] {
                    if self.is_null_literal(other) {
                        let source = self.get(arm);
                        if source.members.is_some() {
                            let predicate = self
                                .get(*predicate)
                                .indirect(Conditional, "conditional predicate");
                            value = source
                                .nullable_selection(&predicate)
                                .project_value("conditional value");
                        } else if source.element.is_some() {
                            let predicate = self
                                .get(*predicate)
                                .indirect(Conditional, "conditional predicate");
                            value.outer_nulls = Some(Rc::new(
                                source.outer_null_sources().with_control(&predicate),
                            ));
                            value.fixed_list_len = source.fixed_list_len;
                            value.min_list_len = source.min_list_len;
                            value.max_known_len = source.max_known_len;
                            value.shift_padding = source.shift_padding;
                            value.list_length =
                                Some(Rc::new(source.list_length().with_control(&predicate)));
                            value.element = source.element;
                            value.list_elements = source.list_elements;
                            value.alternative_slots = source.alternative_slots;
                        }
                    }
                }
                let left = self.get(*truthy);
                let right = self.get(*falsy);
                if left.outer_non_null
                    && right.outer_non_null
                    && left.fixed_list_len.is_some()
                    && left.fixed_list_len == right.fixed_list_len
                {
                    value.list_length = Some(Rc::default());
                }
                if left.outer_non_null && right.outer_non_null {
                    self.restore_common_slots(
                        &mut value,
                        &[*truthy, *falsy],
                        &["conditional value"],
                    )?;
                    self.restore_common_members(
                        &mut value,
                        &[*truthy, *falsy],
                        Some("conditional value"),
                    )?;
                }
                value.restore_constant_members(left.outer_non_null && right.outer_non_null);
                if shared_mask {
                    value.padding_base_non_null = true;
                    value.outer_nulls = Some(Rc::new(Provenance::default()));
                }
                if self.conditional_non_null(*predicate, *truthy, *falsy)? {
                    value = value.with_non_null_outer();
                }
                value
            }
            ExprNode::Window {
                function,
                partition_by,
                order_by,
                order_options,
                explode_mapping,
                join_mapping,
                rolling,
            } => {
                let WindowBody {
                    height,
                    mut value,
                    mut exact,
                    ordered_rows,
                    uses_order,
                    has_known_permutation,
                    row_local,
                    alignment: body_rows,
                    group_inputs,
                    scatter_order,
                    shift_mask,
                    constant_scalar,
                } = body.expect("window body evaluated before its mapping");
                if *rolling {
                    value.outer_non_null = false;
                }
                let inferred_mapping = *join_mapping && *explode_mapping;
                let produces_list =
                    *join_mapping && (!height.is_fixed() || height.has_series_literal);
                if !inferred_mapping {
                    if produces_list && !exact.is_empty() {
                        exact.insert(0, BTreeSet::from([ExactDtype::Ordered]));
                    }
                    self.window_exact.insert((id, self.nonempty_group), exact);
                }
                let body_uses_order = uses_order
                    || (!join_mapping
                        && !explode_mapping
                        && !rolling
                        && height.preserves_input_height()
                        && !self.permutation_equivariant([*function])?);
                let one_row_per_group = height.is_fixed() && !height.has_series_literal;
                let constant_element = value.zero_or_one.filter(|_| {
                    value.outer_non_null
                        && !value.inferred
                        && !*rolling
                        && !inferred_mapping
                        && height.preserves_input_height()
                });
                let partition_by = self.varying_partition_keys(partition_by)?;
                let scalar_partition = partition_by.is_empty();
                let identity_column = if scalar_partition
                    && !*rolling
                    && !*join_mapping
                    && order_by.is_empty()
                    && !self.scoped_rows
                {
                    match self.unaliased(*function)? {
                        ExprNode::Column(name) => Some(column(self.columns, self.node, name)?),
                        _ => None,
                    }
                } else {
                    None
                };
                let partitioned_flags = (!scalar_partition
                    && !*rolling
                    && !*join_mapping
                    && height.preserves_input_height())
                .then(|| value.distinct_flags.take())
                .flatten();
                let preserves_distinct_ends = !*rolling
                    && !*join_mapping
                    && (order_by.is_empty() || *explode_mapping)
                    && height.preserves_input_height();
                let distinct_ends = std::mem::take(&mut value.distinct_ends);
                if !scalar_partition || *rolling || *join_mapping || one_row_per_group {
                    value.unique_values = false;
                    value.integer_bounds = None;
                    value.padding_base_non_null = false;
                    value.clear_multiset_facts();
                }
                let positional_mask = (value.positional_shift_nulls
                    && !*rolling
                    && !*join_mapping
                    && !*explode_mapping
                    && !inferred_mapping)
                    .then(|| value.outer_null_sources());
                // Each partition can introduce its own shift nulls.
                if !scalar_partition || *rolling {
                    value.positional_shift_nulls = false;
                }
                let varying_order = self.varying_partition_keys(order_by)?;
                let order_by = varying_order.as_slice();
                let scatters_in_input_order =
                    !*rolling && !*explode_mapping && !*join_mapping && row_local;
                let body_permutation = *explode_mapping
                    && !join_mapping
                    && !body_uses_order
                    && height.preserves_input_height()
                    && has_known_permutation;
                // A scoped body reports ordering only where its operations observe it.
                // List and explode mappings expose their output permutations separately.
                let ordering = if *rolling
                    || (!scatters_in_input_order
                        && !body_permutation
                        && (inferred_mapping || (!one_row_per_group && !produces_list)))
                {
                    self.window_order(order_by, true)?
                } else {
                    Provenance::default()
                };
                let mut alignment = Provenance::default();
                if !scalar_partition || !ordering.is_empty() {
                    let mut scopes: Vec<_> =
                        RowSources::combine_scopes(group_inputs.rows.iter().map(Rc::as_ref))
                            .into_iter()
                            .collect();
                    for &key in partition_by
                        .iter()
                        .chain(order_by.iter().filter(|_| !ordering.is_empty()))
                    {
                        scopes.extend(self.collect_referenced_rows([key], RowReferences::Aligned)?);
                    }
                    alignment = Self::paired_scope_control(&scopes);
                }
                let mut group_alignment = None;
                if !scalar_partition {
                    let keys = partition_by
                        .iter()
                        .map(|&key| self.alignment_scope(key))
                        .collect::<Result<Vec<_>, _>>()?;
                    let keys: Vec<_> = keys.into_iter().flatten().collect();
                    group_alignment = group_inputs.alignment(&keys);
                    if let Some(order) = &group_alignment {
                        alignment = alignment.with_control(order);
                    }
                }
                self.window_heights
                    .insert((id, self.nonempty_group), height);
                let height = &self.window_heights[&(id, self.nonempty_group)];
                if !rolling {
                    let keys = self.referenced_rows(partition_by.iter().copied())?;
                    let scatters_positions = !*join_mapping && !one_row_per_group && !row_local;
                    if scatters_in_input_order && !one_row_per_group {
                        if let Some(mut rows) = body_rows {
                            rows.epochs.remove(&OrderEpoch::ScopedInput(
                                self.node,
                                id,
                                self.nonempty_group,
                            ));
                            self.window_rows
                                .insert((id, self.nonempty_group), Rc::new(rows));
                        }
                    } else if *explode_mapping || scatters_positions || keys.is_some() {
                        let mut rows = self.row_sources.frame_scope();
                        if let Some(keys) = keys {
                            rows.epochs.extend(keys.epochs);
                            rows.branch_order.extend(keys.branch_order);
                            rows.add_ordering(keys.ordering);
                        }
                        if *explode_mapping {
                            let body_epochs: Vec<_> =
                                if !body_uses_order && height.preserves_input_height() {
                                    height
                                        .scoped_rows()
                                        .into_iter()
                                        .flat_map(|scope| scope.epochs.into_keys())
                                        .filter(|epoch| !rows.epochs.contains_key(epoch))
                                        .collect()
                                } else {
                                    Vec::new()
                                };
                            let body_order = if one_row_per_group {
                                Some(WindowBodyOrder::Scalar)
                            } else if body_permutation
                                || (order_by.is_empty() && !body_epochs.is_empty())
                            {
                                Some(WindowBodyOrder::Rows(body_epochs))
                            } else {
                                None
                            };
                            let epoch = self.exploded_window_epoch(
                                id,
                                &partition_by,
                                order_by,
                                *order_options,
                                body_order,
                            )?;
                            let key_scopes = order_by
                                .iter()
                                .map(|&key| self.alignment_scope(key))
                                .collect::<Result<Vec<_>, _>>()?;
                            let key_alignment = RowSources::paired_order(
                                std::iter::once(&rows).chain(key_scopes.iter().flatten()),
                            );
                            rows.add_ordering(Provenance::merge(
                                std::iter::once(self.window_order(order_by, true)?)
                                    .chain(key_alignment),
                            ));
                            let body_order = value
                                .row_order
                                .as_deref()
                                .filter(|_| !one_row_per_group)
                                .cloned();
                            let order = Provenance::merge(
                                std::iter::once(rows.ordering.clone()).chain(body_order),
                            );
                            if body_permutation && !order_by.is_empty() {
                                value.row_order = Some(Rc::new(order.clone()));
                            }
                            rows.epochs.insert(epoch, order);
                        } else if scatters_positions {
                            // The body is scattered to the current group positions.
                            // Reducing it alone need not observe this alignment.
                            let epoch =
                                self.scattered_window_epoch(id, &partition_by, scatter_order)?;
                            let order = Provenance::merge(
                                std::iter::once(rows.ordering.clone())
                                    .chain(body_rows.map(|body| body.ordering))
                                    .chain(value.row_order.as_deref().cloned()),
                            );
                            rows.epochs.insert(epoch, order);
                        }
                        self.window_rows
                            .insert((id, self.nonempty_group), Rc::new(rows));
                    }
                }
                let height = &self.window_heights[&(id, self.nonempty_group)];
                if !rolling
                    && (constant_scalar
                        || (value.is_empty()
                            && value.outer_non_null
                            && one_row_per_group
                            && alignment.is_empty()
                            && group_alignment.is_none()))
                {
                    return Ok(Rc::new(value));
                }
                let partition = self.window_partitions(&partition_by)?;
                if let Some(mut flags) = partitioned_flags {
                    let partition_controls = Provenance::merge(
                        std::iter::once(partition.clone()).chain(group_alignment.as_ref().cloned()),
                    );
                    flags.multiset = Rc::new(
                        flags
                            .multiset
                            .as_ref()
                            .clone()
                            .with_control(&partition_controls),
                    );
                    // Duplicates may land in different partitions.
                    flags.value_set_rows = None;
                    value.distinct_flags = Some(flags);
                }
                let length = if produces_list {
                    let length = height
                        .rows(&self.row_sources)
                        .height()
                        .indirect(None, "window list length");
                    let mut length =
                        Provenance::merge([length, partition.clone(), alignment.clone()]);
                    if height.order_sensitive {
                        let height_order = ordered_rows
                            .as_ref()
                            .map_or(&ordering, |rows| &rows.ordering);
                        length = length.with_control(height_order);
                    }
                    if inferred_mapping {
                        // Recovery cannot distinguish a collected outer list from
                        // an existing list that the window returns unchanged.
                        length = Provenance::merge([length, value.list_length()]);
                    }
                    Some(length)
                } else {
                    value.list_length.as_deref().map(|length| {
                        Provenance::merge([
                            length.clone(),
                            partition.clone(),
                            ordering.clone(),
                            alignment.clone(),
                        ])
                    })
                };

                if let Some(constant) = constant_element {
                    value = Provenance::default().with_non_null_outer();
                    value.zero_or_one = (!produces_list).then_some(constant);
                } else if value.has_identity() {
                    value = value.transform_values(Transformation, "window function");
                }
                let mut value = if produces_list {
                    let rows =
                        ordered_rows.unwrap_or_else(|| height.operand_rows(&self.row_sources));
                    let order = if constant_element.is_some() {
                        // Permuting identical elements cannot change the list.
                        Provenance::default()
                    } else {
                        Provenance::merge(
                            [rows.ordering, ordering.clone()]
                                .into_iter()
                                .chain(value.row_order.take().as_deref().cloned()),
                        )
                    };
                    value.list_order.insert(0, Rc::new(order));
                    let content = Provenance::merge([partition, alignment].into_iter().chain(
                        (body_uses_order && constant_element.is_none()).then_some(ordering.clone()),
                    ));
                    // The display fallback can represent a window that returns the
                    // original nullable list instead of wrapping it in a new list.
                    value.fixed_list_len = None;
                    value.max_known_len = None;
                    value.shift_padding = 0;
                    // The window adds a list level. Slots from its body address the inner level.
                    value.element = None;
                    value.list_elements = None;
                    value.alternative_slots = None;
                    if !inferred_mapping {
                        value = value.with_non_null_outer();
                    }
                    value.with_control(&content)
                } else if constant_element.is_some() {
                    value
                } else {
                    value.with_control(&Provenance::merge([partition, ordering.clone(), alignment]))
                };
                if let Some(mask) = positional_mask {
                    value.mask_identity = None;
                    if let Some(amount) = shift_mask.filter(|_| {
                        !self.scoped_rows && (order_by.is_empty() || order_options.is_some())
                    }) {
                        let mut keys = Vec::new();
                        for &key in partition_by.iter().chain(order_by) {
                            if let Some(key) = self.canonical_order_key(key)? {
                                keys.push(key);
                            }
                        }
                        if keys.len() == partition_by.len() + order_by.len() {
                            value.mask_identity = Some(Rc::new(MaskIdentity {
                                node: self.row_layout,
                                grouped: self.nonempty_group,
                                origin: MaskOrigin::Shift(ShiftMask {
                                    amount,
                                    keys,
                                    partitions: partition_by.len(),
                                    order_options: *order_options,
                                }),
                            }));
                        }
                    }
                    let partition = self.window_partitions(&partition_by)?;
                    let positional =
                        Provenance::merge(std::iter::once(partition).chain(group_alignment));
                    let mut mask = mask.without_row_order().with_control(&positional);
                    mask.defer_row_order(ordering);
                    value.outer_nulls = Some(Rc::new(mask));
                    value.has_positional_null_mask = true;
                }
                // Permuting partition keys can move group results to different
                // positions. Key alignment above already captures changes to
                // the partitions themselves.
                let partition_order = Provenance::merge(
                    partition_by
                        .iter()
                        .filter_map(|&key| self.get(key).row_order.as_deref().cloned()),
                )
                .indirect(Window, "window partition order");
                if !partition_order.is_empty()
                    || (one_row_per_group && matches!(self.unaliased(*function)?, ExprNode::Len))
                {
                    if one_row_per_group
                        && !rolling
                        && !inferred_mapping
                        && value
                            .row_order
                            .as_ref()
                            .is_none_or(|order| order.is_empty())
                    {
                        let mut bindings = Vec::new();
                        for &key in &partition_by {
                            let ExprNode::Column(name) = self.unaliased(key)? else {
                                break;
                            };
                            bindings.push(self.sort_domain.binding(name));
                        }
                        if bindings.len() == partition_by.len() {
                            value.window_order_keys = Some(bindings.into());
                            value.is_window_partition_count = !explode_mapping
                                && !join_mapping
                                && partition_by.len() == 1
                                && self.has_exact_dtype(
                                    partition_by[0],
                                    0,
                                    ExactDtype::ScalarOrder,
                                )
                                && matches!(self.unaliased(*function)?, ExprNode::Len);
                        }
                    }
                    if !partition_order.is_empty() {
                        value.defer_row_order(partition_order);
                    }
                }
                if inferred_mapping {
                    value.mark_inferred();
                }
                value = value.with_list_length(length.map(|mut length| {
                    length.inferred |= inferred_mapping;
                    length
                }));
                if preserves_distinct_ends {
                    value.distinct_ends = distinct_ends;
                }
                if let Some(source) = identity_column {
                    value.distinct_ends = source.distinct_ends;
                    value.distinct_flags = source.distinct_flags.clone();
                    value.value_set_rows = source.value_set_rows.clone();
                    value.sorted_value_set = source.sorted_value_set;
                }
                value
            }
            ExprNode::Sort { expr, .. } | ExprNode::SortBy { expr, .. } => {
                let (name, by, stable) = match self.expression(id)? {
                    ExprNode::SortBy { by, stable, .. } => {
                        ("sort by", by.as_slice(), stable.as_ref())
                    }
                    _ => ("sort", &[][..], None),
                };
                let receiver_height = self.projection_height([*expr])?;
                let mut height_keys = Vec::new();
                for &key in by {
                    if !receiver_height.preserves_input_height()
                        || !self.projection_height([key])?.preserves_input_height()
                    {
                        height_keys.push(key);
                    }
                }
                let operands = std::iter::once(*expr).chain(height_keys.iter().copied());
                let height = self.projection_height(operands.clone())?;
                let position = match self.expression(id)? {
                    ExprNode::Sort {
                        nulls_last: Some(nulls_last),
                        ..
                    } => NullPadPosition::sorted(*nulls_last),
                    _ => NullPadPosition::Arbitrary,
                };
                if let Some(key) = by.first() {
                    self.canonical_sort_key(*expr)?;
                    self.canonical_sort_key(*key)?;
                }
                let self_sort = self.is_self_sort(id);
                let mut values = self
                    .select_values(*expr, Transformation, name, Provenance::default())?
                    .expose_zero_padding()
                    .position_null_padding(position);
                let source = self.get(*expr);
                if self_sort && values.has_positional_null_mask {
                    // A value sort orders the nulls by their count and null placement.
                    if let Some(mask) = &mut values.outer_nulls {
                        Rc::make_mut(mask).row_order = None;
                    }
                }
                let mut values = if height_keys.is_empty() && source.value_set_rows.is_some() {
                    // Multiplicity affects the sorted sequence, but not its value set.
                    let mut values = values;
                    values.defer_row_order(height.operand_rows(&self.row_sources).all());
                    values.value_set_rows = source.value_set_rows.clone();
                    values.sorted_value_set =
                        self_sort && self.has_exact_dtype(*expr, 0, ExactDtype::TieSafeOrder);
                    values
                } else {
                    self.with_operand_height(values, name, operands, true)?
                };
                let key = if by.is_empty() {
                    source
                        .clone()
                        .into_list_value()
                        .without_row_order()
                        .indirect(Sort, name)
                } else {
                    self.many(by).indirect(Sort, name)
                };
                values.defer_member_order(&key);
                if height_keys.is_empty() {
                    values.distinct_flags = source.distinct_flags.map(|mut flags| {
                        flags.multiset =
                            Rc::new(flags.multiset.as_ref().clone().transform_struct(name));
                        flags
                    });
                    values.union_null_counts = source.union_null_counts;
                    values.shifted_union_count = source.shifted_union_count;
                    values.forget_multiset_order();
                }
                let mut rows = None;
                if !height.is_fixed() || height.has_series_literal {
                    let mut scope = height.operand_rows(&self.row_sources);
                    let canonical = self.canonical_self_sort(id, self.expression(id)?);
                    if let Some(receiver) = self.alignment_scope(*expr)? {
                        scope.epochs.extend(receiver.epochs);
                        scope.ordering = receiver.ordering;
                    }
                    if !scope.cartesian_sides.is_empty() {
                        scope.clear_cartesian_sides();
                        scope
                            .epochs
                            .extend(self.row_sources.position_epochs.clone());
                    }
                    let order = if by.is_empty() {
                        // Sorting by value can change alignment even without an explicit key.
                        let key = self.get(*expr).into_list_value();
                        let key = if canonical.is_some() {
                            key.without_row_order().without_null_padding()
                        } else {
                            key
                        };
                        key.indirect(Sort, name)
                    } else {
                        self.many(by).indirect(Sort, name)
                    };
                    let alignment = self
                        .paired_control(std::iter::once(*expr).chain(by.iter().copied()), false)?;
                    let order = Provenance::merge([order, alignment]);
                    let epoch = match stable {
                        Some(options)
                            if receiver_height.preserves_input_height()
                                && height_keys.is_empty() =>
                        {
                            self.stable_sort_epoch(id, by, options, &scope)?
                        }
                        _ => OrderEpoch::ExprPermutation(self.node, id, self.nonempty_group),
                    };
                    if let Some(canonical) = canonical {
                        // Equal scalar values have the same representation.
                        // The sorted sequence is independent of the receiver's order.
                        scope.epochs.clear();
                        scope.epochs.insert(canonical, order.clone());
                        scope.ordering = order.clone();
                        values.clear_row_order();
                    } else {
                        values.defer_member_order(&scope.ordering);
                        let positional_order =
                            Provenance::merge([order.clone(), scope.ordering.clone()]);
                        scope.epochs.insert(epoch, positional_order);
                        scope.add_ordering(order.clone());
                    }
                    rows = Some(Rc::new(scope));
                    if !by.is_empty() {
                        if !self_sort {
                            if let Some(mask) = &mut values.outer_nulls {
                                let mask = Rc::make_mut(mask);
                                mask.row_order = Some(Rc::new(Provenance::merge(
                                    std::iter::once(order.clone())
                                        .chain(mask.row_order.as_deref().cloned()),
                                )));
                            }
                        }
                        values.row_order = Some(Rc::new(Provenance::merge(
                            std::iter::once(order).chain(values.row_order.as_deref().cloned()),
                        )));
                    }
                }
                if self_sort && values.has_positional_null_mask {
                    values.null_mask_order = rows.as_deref().map(|rows| Rc::new(rows.into()));
                }
                self.sort_rows.insert(
                    (id, self.nonempty_group),
                    SortRows {
                        rows,
                        preserves_input_height: receiver_height.preserves_input_height()
                            && height_keys.is_empty(),
                        height_keys,
                    },
                );
                values
            }
            ExprNode::TopKBy { expr, k, by } => {
                let values = self.select_values(
                    *expr,
                    Transformation,
                    if by.is_empty() { "top_k" } else { "top k by" },
                    Provenance::merge([
                        self.get(*k).indirect(Filter, "top k limit"),
                        self.many(by).indirect(Sort, "top k ranking"),
                    ]),
                )?;
                let mut values = self.with_selection_rows(
                    values,
                    std::iter::once(*expr).chain(by.iter().copied()),
                    "top k input rows",
                )?;
                let source = self.get(*expr);
                if by.is_empty() {
                    values.with_member_selection(
                        &source
                            .clone()
                            .into_list_value()
                            .indirect(Sort, "top k ranking"),
                    );
                }
                if by.is_empty() && source.has_positional_null_mask {
                    let rows = self
                        .projection_height([*expr])?
                        .operand_rows(&self.row_sources);
                    let counts = Provenance::merge([
                        source.deferred_outer_null_sources().without_row_order(),
                        self.get(*k).observe_row_order(),
                        rows.height(),
                    ]);
                    values.union_null_counts = Some(Rc::new(UnionNullCounts {
                        nulls: counts.clone(),
                        non_nulls: counts,
                        null_end: None,
                    }));
                }
                values
            }
            ExprNode::Filter { input, by } => {
                let control = self.get(*by).indirect(Filter, "filter predicate");
                let mut value =
                    self.select_values(*input, Transformation, "filter values", control)?;
                if value.has_positional_null_mask {
                    let alignment = self.paired_control([*input, *by], false)?;
                    value = value.with_control(&alignment);
                }
                value
            }
            ExprNode::Gather { expr, idx, scalar } => {
                let mut indices = self.with_cardinality_rows(self.get(*idx), [*idx])?;
                let index_rows = self
                    .projection_height([*idx])?
                    .operand_rows(&self.row_sources);
                let index_order = Provenance::merge(
                    std::iter::once(index_rows.ordering)
                        .chain(indices.row_order.take().as_deref().cloned()),
                );
                let mut value = self
                    .select_positions(*expr, "gather", indices.indirect(Filter, "gather indices"))?
                    .observe_row_order();
                let receiver_rows = self
                    .projection_height([*expr])?
                    .operand_rows(&self.row_sources);
                let mut source = self.get(*expr);
                if self.sorted_null_mask(*expr)? {
                    value.with_value_control(receiver_rows.ordering.clone());
                } else {
                    value = value.with_control(&receiver_rows.ordering);
                }
                if *scalar || !source.outer_non_null {
                    let index_nulls = self
                        .get(*idx)
                        .outer_null_sources()
                        .indirect(Filter, "null gather index");
                    if value.has_positional_null_mask {
                        value.outer_nulls = Some(Rc::new(
                            value.outer_null_sources().with_control(&index_nulls),
                        ));
                    } else {
                        value = value.with_nullability(&Rc::new(index_nulls));
                    }
                }
                value.defer_row_order(index_order);
                if *scalar {
                    if let Some(index) = self
                        .integer_literal(*idx)?
                        .filter(|_| source.outer_non_null)
                    {
                        let min_rows = index.unsigned_abs() + u128::from(index >= 0);
                        self.set_selection_nulls(&mut value, *expr, min_rows)?;
                    } else {
                        value.outer_nulls = Some(Rc::new(Provenance::merge([
                            value.outer_null_sources(),
                            receiver_rows
                                .presence
                                .indirect(Filter, "scalar gather input rows"),
                        ])));
                    }
                } else if source.outer_non_null {
                    // For a successful vector gather each index yields one
                    // element. Only a null index can make that element null.
                    if value.members.is_some() && !self.get(*idx).outer_non_null {
                        let nulls = self
                            .get(*idx)
                            .outer_null_sources()
                            .indirect(Filter, "null gather index");
                        value = value.with_empty_reduction(&Rc::new(nulls));
                    }
                    self.preserve_mask(*idx, &mut value);
                    value.mask_identity = None;
                    value.has_positional_null_mask = !value.outer_non_null && !value.outer_all_null;
                    value.positional_shift_nulls = false;
                } else if source.has_positional_null_mask
                    && self.projection_height([*expr])?.preserves_input_height()
                    && matches!(self.unaliased(*idx)?,
                        ExprNode::Function { name, args, options, .. }
                            if name == "RangeFunction.IntRange"
                                && self.is_frame_height_range(args, options.as_deref())?)
                {
                    value.restore_positional_nulls(source.take_positional_nulls());
                }
                value
            }
            ExprNode::Slice {
                input,
                offset,
                length,
            } => {
                let bounds = self
                    .many(&[*offset, *length])
                    .indirect(Filter, "slice bounds");
                let (start, len) = self.literal_slice_bounds(*offset, *length)?;
                if len == Some(0) {
                    Provenance::default()
                } else if self.slice_retains_all(*input, start, len) {
                    self.get(*input)
                } else {
                    let controls = if start.is_none_or(|start| start < 0) {
                        let height = self.projection_height([*input])?;
                        let input_rows = height.operand_rows(&self.row_sources).height();
                        Provenance::merge([
                            bounds,
                            input_rows.without_covered_row_counts(&self.get(*input)),
                        ])
                    } else {
                        bounds
                    };
                    let controls =
                        Provenance::merge([controls, self.get(*input).sliced_padding(start)]);
                    let mut value = self.select_positions(*input, "slice", controls)?;
                    if let (Some(start), Some(len)) = (start, len) {
                        let ends = self.get(*input).distinct_ends;
                        let keeps_first = start == 0 && ends.first;
                        let keeps_last =
                            start < 0 && start.unsigned_abs() <= len as u128 && ends.last;
                        value.distinct_ends = DistinctEnds {
                            first: keeps_first || (len == 1 && keeps_last),
                            last: keeps_last || (len == 1 && keeps_first),
                        };
                    }
                    value
                }
            }
            ExprNode::Explode { expr, options, .. } => {
                let container = self.get(*expr);
                let value = if container.element.is_some() {
                    container
                        .selected_element(
                            None,
                            &Provenance::default(),
                            container.fixed_list_len.is_some_and(|n| n > 0),
                        )
                        .project_value("explode")
                } else {
                    container.explode()
                };
                if let Some(collected) = self.exploded_collection(*expr, *options) {
                    collected.exploded_value(value)
                } else {
                    value
                }
            }
            ExprNode::Opaque {
                description,
                referenced_columns,
            } => {
                let mut inputs = self.opaque_inputs(referenced_columns)?;
                if let Some(element) = &self.element {
                    // A recovered list expression can reference its anonymous
                    // element as well as any named inputs.
                    inputs = Provenance::merge([inputs, element.value.clone().into_list_value()]);
                }
                if let Some(struct_scope) = &self.struct_scope {
                    // An opaque expression inside struct.eval/with_fields may reference
                    // any field of the receiver struct via pl.field(...).
                    inputs = Provenance::merge([
                        inputs,
                        struct_scope.receiver.clone().into_list_value(),
                    ]);
                }
                // A batch can observe rows contributed by a source even when
                // every column from that source has been projected away.
                let controls = self.row_sources.all().without_covered_row_counts(&inputs);
                let mut value = inputs
                    .direct(Transformation, &format!("inferred: {description}"), false)
                    .with_control(&controls);
                value.outer_non_null = false;
                value.outer_nulls = Some(Rc::new(value.value_paths()));
                value.mark_inferred();
                value
            }
        };
        let mut result = result;
        if let ExprNode::Function { name, args, .. } = expr {
            if let ("shift", [input, amount]) = (name.as_str(), args.as_slice()) {
                if let (Some(amount), Some(counts)) = (
                    self.integer_literal(*amount)?,
                    self.get(*input)
                        .union_null_counts
                        .filter(|_| !self.scoped_rows),
                ) {
                    match (amount.cmp(&0), counts.null_end) {
                        (std::cmp::Ordering::Equal, _) => result.union_null_counts = Some(counts),
                        (std::cmp::Ordering::Greater, Some(NullPadPosition::Leading))
                        | (std::cmp::Ordering::Less, Some(NullPadPosition::Trailing)) => {
                            result.shifted_union_count = Some(Rc::new(counts.non_nulls.clone()));
                        }
                        _ => {}
                    }
                }
            }
        }
        let deferred_order = match expr {
            ExprNode::Filter { .. } => true,
            ExprNode::Function { name, args, .. }
                if matches!(name.as_str(), "unique" | "unique_stable") =>
            {
                // Float uniqueness can choose between equal values with
                // different representations, such as signed zeros.
                args.first()
                    .is_some_and(|&arg| self.has_exact_dtype(arg, 0, ExactDtype::ScalarOrder))
            }
            ExprNode::Function { name, .. } => defers_sequence_order(name),
            _ => false,
        };
        if !matches!(expr, ExprNode::Gather { .. })
            && !selects_sorted_field
            && (deferred_order || self.observes_input_order(id)?)
        {
            let operands = self.children(id)?;
            let scope = self.referenced_rows(operands.iter().copied())?;
            let height = self.projection_height(operands.iter().copied())?;
            let ordering = if height.is_fixed()
                || (height.has_series_literal && self.frame_order_independent(&operands)?)
            {
                Provenance::default()
            } else {
                scope.as_ref().unwrap_or(&self.row_sources).ordering.clone()
            };
            // Inline exploded windows establish their order before any projection.
            let order = [ordering, height.effects.ordering];
            if matches!(expr, ExprNode::Agg { name, .. } if name == "implode") {
                Rc::make_mut(&mut result.list_order[0])
                    .with_value_control(Provenance::merge(order));
            } else {
                let order = Provenance::merge(
                    order
                        .into_iter()
                        .chain(result.row_order.take().as_deref().cloned()),
                );
                if deferred_order {
                    result.row_order = Some(Rc::new(order));
                } else if result.positional_shift_nulls
                    || matches!(expr, ExprNode::Slice { input, .. } if self.sorted_null_mask(*input)?)
                    || matches!(expr, ExprNode::Agg { name, args }
                        if matches!(name.as_str(), "first" | "last" | "first_non_null" | "last_non_null")
                            && matches!(args.as_slice(), [arg]
                                if self.sorted_null_mask(*arg)?
                                    || self.struct_sort_receiver(*arg, name).is_some()))
                {
                    result.with_value_control(order);
                } else {
                    result = result.with_control(&order);
                }
            }
        }
        if let ExprNode::Agg { name, args } = expr {
            if let [arg] = args.as_slice() {
                if matches!(
                    name.as_str(),
                    "first" | "last" | "first_non_null" | "last_non_null"
                ) && self.get(*arg).outer_non_null
                {
                    self.set_selection_nulls(&mut result, *arg, 1)?;
                }
            }
            if discards_order {
                result.row_order = None;
            } else {
                result = result.observe_row_order();
            }
        }
        if matches!(
            expr,
            ExprNode::BinaryExpr { .. }
                | ExprNode::ConcatList { .. }
                | ExprNode::ConcatArray { .. }
                | ExprNode::Ternary { .. }
                | ExprNode::Filter { .. }
                | ExprNode::TopKBy { .. }
                | ExprNode::Agg { .. }
                | ExprNode::MinMaxBy { .. }
                | ExprNode::Function { .. }
                | ExprNode::Struct { .. }
        ) {
            let children = self.children(id)?;
            if children.len() > 1 {
                let control = self.paired_control(children.iter().copied(), false)?;
                if matches!(expr, ExprNode::Struct { .. }) {
                    result.with_value_control(control);
                } else {
                    // Concatenation computes shape separately from scalar element pairing.
                    let concat_length = match expr {
                        ExprNode::ConcatList { .. } | ExprNode::ConcatArray { .. } => {
                            result.list_length.take()
                        }
                        _ => None,
                    };
                    result = result.with_control(&control);
                    if concat_length.is_some() {
                        result.list_length = concat_length;
                    }
                }
            }
            let null_operands = match expr {
                ExprNode::ConcatList { length_args, .. } => Some(length_args.as_slice()),
                ExprNode::ConcatArray { array_args, .. } => Some(array_args.as_slice()),
                ExprNode::Function { name, .. } if name == "ListFunction.SetOperation" => {
                    Some(children.as_slice())
                }
                ExprNode::BinaryExpr { op, .. } if null_propagating_binary(op) => {
                    Some(children.as_slice())
                }
                _ => None,
            };
            if let Some(operands) = null_operands {
                let divisor = match expr {
                    ExprNode::BinaryExpr { op, left, right }
                        if matches!(
                            canonical_operator(op),
                            "Divide" | "FloorDivide" | "Modulus"
                        ) && !self.has_exact_dtype(*left, 0, ExactDtype::Float)
                            && !self.has_exact_dtype(*right, 0, ExactDtype::Float)
                            && !self.integer_literal(*right)?.is_some_and(|n| n != 0) =>
                    {
                        Some(*right)
                    }
                    _ => None,
                };
                let nullable: Vec<_> = operands
                    .iter()
                    .copied()
                    .filter(|&arg| !self.get(arg).outer_non_null)
                    .collect();
                if matches!(expr, ExprNode::BinaryExpr { .. }) && divisor.is_none() {
                    let shared_mask = match nullable.as_slice() {
                        [arg] => self.get(*arg).has_positional_null_mask,
                        [left, right] => {
                            self.get(*left).has_positional_null_mask
                                && self.get(*right).has_positional_null_mask
                                && self.same_positional_mask(*left, *right)?
                        }
                        _ => false,
                    };
                    if shared_mask {
                        self.preserve_mask(nullable[0], &mut result);
                        return Ok(Rc::new(result));
                    }
                }
                let masks: BTreeSet<_> = nullable.iter().copied().chain(divisor).collect();
                let alignment = if masks.len() > 1 {
                    self.paired_control(masks, false)?
                } else {
                    Provenance::default()
                };
                let padding = match expr {
                    ExprNode::BinaryExpr { left, right, .. }
                        if self.padded_pair_conflicts(*left, *right)? =>
                    {
                        Some(Provenance::merge([
                            self.get(*left).null_padding(),
                            self.get(*right).null_padding(),
                        ]))
                    }
                    _ => None,
                };
                let nulls = Provenance::merge(
                    nullable
                        .iter()
                        .map(|&arg| {
                            let value = self.get(arg);
                            if matches!(expr, ExprNode::BinaryExpr { .. }) {
                                value.without_null_padding().outer_null_sources()
                            } else {
                                value.outer_null_sources()
                            }
                        })
                        .chain([alignment])
                        .chain(divisor.map(|arg| self.get(arg).output_value()))
                        .chain(padding),
                );
                result.set_outer_non_null(nullable.is_empty() && divisor.is_none());
                result.outer_nulls = Some(Rc::new(nulls));
            }
        }
        if let ExprNode::Ternary {
            predicate,
            truthy,
            falsy,
        } = expr
        {
            if self.get(*truthy).has_positional_null_mask
                && self.get(*falsy).has_positional_null_mask
                && self.same_positional_mask(*truthy, *falsy)?
                && (self.is_frame_constant_scalar(*predicate)?
                    || self
                        .projection_height([*predicate])?
                        .preserves_input_height())
                && self.projection_height([*truthy])?.preserves_input_height()
                && self.projection_height([*falsy])?.preserves_input_height()
            {
                // Polars takes the false branch for a null predicate.
                self.preserve_mask(*truthy, &mut result);
            }
        }
        if let ExprNode::Function { name, args, .. } = expr {
            if matches!(name.as_str(), "clip" | "clip_min" | "clip_max") {
                if let Some(&source) = args.first() {
                    // Null bounds leave that side open. Alignment with a
                    // bound can change the values without changing validity.
                    self.preserve_mask(source, &mut result);
                }
            }
        }
        Ok(Rc::new(result))
    }

    fn record_alignment(&mut self, id: ExprId) -> Result<(), LineageError> {
        let expr = self.expression(id)?;
        let epoch = OrderEpoch::ExprPermutation(self.node, id, self.nonempty_group);
        // Generated values start at the current positions. Frame order affects
        // their pairing with other rows, even when it cannot change the values.
        if matches!(
            expr,
            ExprNode::Literal {
                is_series: true,
                ..
            }
        ) || matches!(
            expr,
            ExprNode::Function {
                height: FunctionHeight::Generating,
                ..
            }
        ) {
            let height = self.projection_height([id])?.rows(&self.row_sources);
            let mut rows = RowSources {
                presence: height.presence,
                multiplicity: height.multiplicity,
                ..self.row_sources.positional_scope()
            };
            rows.epochs.insert(
                OrderEpoch::GeneratedSeries(self.node, id, self.nonempty_group),
                Provenance::default(),
            );
            self.permutation_rows
                .insert((id, self.nonempty_group), Rc::new(rows));
            return Ok(());
        }
        // A positional transform establishes a new alignment even when it
        // preserves height. Keep the input order available for mismatched pairs.
        if matches!(
            expr,
            ExprNode::Filter { .. }
                | ExprNode::Slice { .. }
                | ExprNode::Gather { scalar: false, .. }
                | ExprNode::TopKBy { .. }
                | ExprNode::Explode { .. }
                | ExprNode::Opaque { .. }
                | ExprNode::Window { rolling: true, .. }
        ) || matches!(expr, ExprNode::Function { name, height, .. }
                if !matches!(height, FunctionHeight::Elementwise | FunctionHeight::Generating)
                    && !is_equivariant_uniqueness(name))
            || matches!(expr, ExprNode::ListAgg { .. })
                && self.list_aggregations[&(id, self.nonempty_group)]
                    .broadcast_height
                    .is_some()
        {
            let height = self.projection_height([id])?;
            if !height.is_fixed() || height.has_series_literal {
                let mut scope = self
                    .projection_scope(id, true)?
                    .unwrap_or_else(|| height.operand_rows(&self.row_sources));
                if let ExprNode::Function { name, args, .. } = expr {
                    if has_distinct_height(name) {
                        if let Some(receiver) = self.referenced_rows(args.iter().copied())? {
                            scope.epochs.extend(receiver.epochs);
                        }
                    }
                }
                let value = &self.memo[&(id, self.nonempty_group)];
                let input_order = if let Some(order) = &value.row_order {
                    order.as_ref().clone()
                } else {
                    let operands = self.children(id)?;
                    if self.frame_order_independent(&operands)? {
                        scope.ordering.clone()
                    } else {
                        self.referenced_rows(operands)?
                            .as_ref()
                            .unwrap_or(&self.row_sources)
                            .ordering
                            .clone()
                    }
                };
                scope.ordering = input_order.clone();
                if matches!(expr, ExprNode::Function { name, .. } if name == "reverse") {
                    let domain = self.row_sources.reverse_domain;
                    let base = SortScope::from(&scope);
                    let previous = scope.epochs.keys().find(|epoch| {
                        let OrderEpoch::Reversed(parent_domain, parent) = epoch else {
                            return false;
                        };
                        *parent_domain == domain
                            && parent.branches == base.branches
                            && parent.cartesian_sides == base.cartesian_sides
                            && parent
                                .epochs
                                .iter()
                                .eq(base.epochs.iter().filter(|key| key != epoch))
                    });
                    if let Some(epoch) = previous.cloned() {
                        scope.epochs.remove(&epoch);
                    } else {
                        scope.add_epoch(&OrderEpoch::Reversed(domain, Rc::new(base)), &input_order);
                    }
                } else {
                    let epoch = if matches!(expr, ExprNode::Function { name, args, .. }
                        if name == "shift" && args.len() == 2
                            && self.integer_literal(args[1])?.is_some_and(|amount| amount != 0))
                        && value.has_null_padding()
                    {
                        OrderEpoch::PaddedShift(self.node, id, self.nonempty_group)
                    } else {
                        epoch
                    };
                    scope.add_epoch(&epoch, &input_order);
                }
                if matches!(expr, ExprNode::Explode { .. }) {
                    scope.restore_member_order(self.node, &[id.to_string()], value);
                }
                if let ExprNode::Function { name, args, .. } = expr {
                    if matches!(args.as_slice(), [arg] if name == "reverse" && self.sorted_null_mask(*arg)?)
                    {
                        let value = self.memo.get_mut(&(id, self.nonempty_group)).unwrap();
                        Rc::make_mut(value).null_mask_order =
                            Some(Rc::new(SortScope::from(&scope)));
                    }
                }
                self.permutation_rows
                    .insert((id, self.nonempty_group), Rc::new(scope));
            }
        }
        Ok(())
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

pub(super) fn collection_slot(index: i128, width: usize) -> Option<usize> {
    let index = if index < 0 {
        width as i128 + index
    } else {
        index
    };
    usize::try_from(index).ok().filter(|&i| i < width)
}

fn int_range_step(options: &str) -> Option<i64> {
    options.split(':').next()?.parse().ok()
}

fn integer_dtype_bounds(dtype: &str) -> Option<(i128, i128)> {
    let unsigned = dtype.starts_with("UInt");
    let bits: u32 = dtype
        .strip_prefix(if unsigned { "UInt" } else { "Int" })?
        .parse()
        .ok()?;
    if !matches!(bits, 8 | 16 | 32 | 64 | 128) || (unsigned && bits == 128) {
        return None;
    }
    Some(if unsigned {
        (0, (1_i128 << bits) - 1)
    } else {
        (i128::MIN >> (128 - bits), i128::MAX >> (128 - bits))
    })
}

fn cast_preserves_outer_nulls(source: &str, target: &str) -> bool {
    source == target
        || lossless_numeric_cast(source, target)
        || ((integer_dtype_bounds(source).is_some()
            || matches!(
                source,
                "UInt128" | "Boolean" | "Float16" | "Float32" | "Float64"
            ))
            && matches!(target, "Float16" | "Float32" | "Float64" | "String"))
        || (matches!(source, "Date" | "Time") && target == "String")
        || (source.starts_with("Datetime(") && matches!(target, "Time" | "String"))
        || (source == "Date" && target == "Datetime(time_unit='ms', time_zone=None)")
        || (source.starts_with("Datetime(") && !source.contains("'ms'") && target == "Date")
        || (array_width(source).is_some() && target.starts_with("List("))
        || (source.starts_with("List(") && target.starts_with("List("))
        || (source.starts_with("Struct({") && target.starts_with("Struct({"))
        || array_width(source)
            .zip(array_width(target))
            .is_some_and(|(from, to)| from == to)
}

fn lossless_numeric_cast(source: &str, target: &str) -> bool {
    let float_precision = |dtype: &str| match dtype {
        "Float16" => Some(11),
        "Float32" => Some(24),
        "Float64" => Some(53),
        _ => None,
    };
    let source_bounds =
        integer_dtype_bounds(source).or_else(|| (source == "Boolean").then_some((0, 1)));
    let target_bounds = integer_dtype_bounds(target);
    if let Some((low, high)) = source_bounds {
        if target == "UInt128" {
            return low >= 0;
        }
        if let Some((min, max)) = target_bounds {
            return min <= low && high <= max;
        }
        return float_precision(target)
            .is_some_and(|bits| low.unsigned_abs().max(high.unsigned_abs()) <= 1_u128 << bits);
    }
    (source == "UInt128" && target == "UInt128")
        || float_precision(source)
            .zip(float_precision(target))
            .is_some_and(|(from, to)| from <= to)
}

fn is_endpoint(name: &str) -> bool {
    matches!(name, "first" | "last" | "first_non_null" | "last_non_null")
}

fn canonical_operator(op: &str) -> &str {
    op.strip_prefix("Operator.").unwrap_or(op)
}

fn is_numeric_arithmetic(op: &str) -> bool {
    matches!(
        canonical_operator(op),
        "Plus" | "Minus" | "Multiply" | "Divide" | "TrueDivide" | "FloorDivide" | "Modulus"
    )
}

fn null_propagating_binary(op: &str) -> bool {
    matches!(
        canonical_operator(op),
        "Plus"
            | "Minus"
            | "Multiply"
            | "Divide"
            | "TrueDivide"
            | "FloorDivide"
            | "Modulus"
            | "Eq"
            | "NotEq"
            | "Lt"
            | "LtEq"
            | "Gt"
            | "GtEq"
            | "Xor"
    )
}

fn is_missing_comparison(op: &str) -> bool {
    matches!(canonical_operator(op), "EqValidity" | "NotEqValidity")
}

fn zero_or_one_dtype(dtype: &str) -> bool {
    dtype != "Null"
        && (dtype_is_exact(dtype, 0, ExactDtype::Integer)
            || dtype_is_exact(dtype, 0, ExactDtype::Float))
}

fn known_null_mask(value: &Provenance) -> Option<bool> {
    if value.outer_all_null {
        Some(true)
    } else {
        value.outer_non_null.then_some(false)
    }
}

// Out-of-domain inputs produce IEEE NaN. These kernels do not introduce nulls.
fn returns_float(name: &str) -> bool {
    matches!(
        name,
        "sqrt"
            | "cbrt"
            | "exp"
            | "log"
            | "log1p"
            | "sin"
            | "cos"
            | "tan"
            | "arcsin"
            | "arccos"
            | "arctan"
            | "sinh"
            | "cosh"
            | "tanh"
            | "arcsinh"
            | "arccosh"
            | "arctanh"
            | "degrees"
            | "radians"
    )
}

fn null_preserving_numeric_unary(name: &str) -> bool {
    returns_float(name)
        || matches!(
            name,
            "abs" | "negate" | "floor" | "ceil" | "round" | "round_sig_figs" | "sign"
        )
}

fn is_ordered_distinct_mask(name: &str) -> bool {
    matches!(
        name,
        "BooleanFunction.IsFirstDistinct" | "BooleanFunction.IsLastDistinct"
    )
}

fn is_distinct_mask(name: &str) -> bool {
    is_ordered_distinct_mask(name) || is_equivariant_uniqueness(name)
}

fn defers_sequence_order(name: &str) -> bool {
    matches!(
        name,
        "reverse" | "shuffle" | "unique" | "unique_stable" | "drop_nulls" | "drop_nans"
    )
}

fn is_equivariant_uniqueness(name: &str) -> bool {
    matches!(
        name,
        "BooleanFunction.IsUnique" | "BooleanFunction.IsDuplicated"
    )
}

fn is_order_invariant_cardinality_or_boolean(name: &str) -> bool {
    matches!(
        name.strip_suffix("(ignore_nulls=false)").unwrap_or(name),
        "count"
            | "len"
            | "null_count"
            | "has_nulls"
            | "BooleanFunction.HasNulls"
            | "BooleanFunction.IsEmpty"
            | "n_unique"
            | "approx_n_unique"
            | "any"
            | "all"
            | "BooleanFunction.Any"
            | "BooleanFunction.All"
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct PadTruth(u8);

impl PadTruth {
    const FALSE: Self = Self(1);
    const TRUE: Self = Self(2);
    const NULL: Self = Self(4);
    const UNKNOWN: Self = Self(7);

    fn rejects(self) -> bool {
        self.0 & Self::TRUE.0 == 0
    }

    fn not(self) -> Self {
        Self((self.0 & 1) << 1 | (self.0 & 2) >> 1 | (self.0 & 4))
    }

    fn combine(self, right: Self, op: BooleanConnective) -> Self {
        use BooleanConnective::*;
        use PadTruth as T;
        let mut result = 0;
        for left in [T::FALSE, T::TRUE, T::NULL] {
            for right in [T::FALSE, T::TRUE, T::NULL]
                .into_iter()
                .filter(|truth| right.0 & truth.0 != 0)
            {
                if self.0 & left.0 != 0 {
                    result |= match (op, left, right) {
                        (And, T::FALSE, _) | (And, _, T::FALSE) => T::FALSE,
                        (Or, T::TRUE, _) | (Or, _, T::TRUE) => T::TRUE,
                        (_, T::NULL, _) | (_, _, T::NULL) => T::NULL,
                        (Xor, a, b) => {
                            if a == b {
                                T::FALSE
                            } else {
                                T::TRUE
                            }
                        }
                        (_, a, _) => a,
                    }
                    .0;
                }
            }
        }
        Self(result)
    }
}

#[derive(Clone, Copy)]
enum BooleanConnective {
    And,
    Or,
    Xor,
}

fn boolean_connective(op: &str) -> Option<BooleanConnective> {
    match canonical_operator(op) {
        "And" | "LogicalAnd" => Some(BooleanConnective::And),
        "Or" | "LogicalOr" => Some(BooleanConnective::Or),
        "Xor" => Some(BooleanConnective::Xor),
        _ => None,
    }
}

fn is_comparison(op: &str) -> bool {
    matches!(
        canonical_operator(op),
        "Eq" | "EqValidity" | "NotEq" | "NotEqValidity" | "Lt" | "LtEq" | "Gt" | "GtEq"
    )
}

fn is_group_row_local_op(expr: &ExprNode) -> bool {
    use ExprNode::*;
    match expr {
        Alias { .. }
        | Cast { .. }
        | BinaryExpr { .. }
        | Ternary { .. }
        | Struct { .. }
        | StructField { .. }
        | ConcatList { .. }
        | ConcatArray { .. } => true,
        Function {
            name,
            height: FunctionHeight::Elementwise,
            options,
            ..
        } => is_row_local_function(name, options.as_deref()),
        _ => false,
    }
}

fn is_row_local_function(name: &str, options: Option<&str>) -> bool {
    (!is_equivariant_uniqueness(name)
        && !matches!(
            name,
            "BooleanFunction.IsFirstDistinct"
                | "BooleanFunction.IsLastDistinct"
                | "BooleanFunction.IsIn"
                | "StringFunction.ContainsAny"
                | "StringFunction.ReplaceMany"
        )
        && is_exact_function_output(name, options, ExactDtype::Ordered))
        || matches!(
            name,
            "abs"
                | "negate"
                | "sign"
                | "round"
                | "round_sig_figs"
                | "floor"
                | "ceil"
                | "sqrt"
                | "cbrt"
                | "pow"
                | "exp"
                | "log"
                | "log1p"
                | "sin"
                | "cos"
                | "tan"
                | "arcsin"
                | "arccos"
                | "arctan"
                | "sinh"
                | "cosh"
                | "tanh"
                | "arcsinh"
                | "arccosh"
                | "arctanh"
                | "degrees"
                | "radians"
                | "fill_null"
                | "coalesce"
                | "clip"
                | "BooleanFunction.Not"
                | "BooleanFunction.AllHorizontal"
                | "BooleanFunction.AnyHorizontal"
        )
}

fn is_exact_function_output(name: &str, options: Option<&str>, kind: ExactDtype) -> bool {
    let ordered = matches!(kind, ExactDtype::Ordered | ExactDtype::ScalarOrder);
    if let Some(operation) = name.strip_prefix("StringFunction.") {
        return matches!(
            operation,
            "Contains"
                | "ContainsAny"
                | "StartsWith"
                | "EndsWith"
                | "LenBytes"
                | "LenChars"
                | "CountMatches"
                | "Find"
                | "ToInteger"
        ) || (ordered
            && matches!(
                operation,
                "Uppercase"
                    | "Lowercase"
                    | "Titlecase"
                    | "StripChars"
                    | "StripCharsStart"
                    | "StripCharsEnd"
                    | "StripPrefix"
                    | "StripSuffix"
                    | "Replace"
                    | "ReplaceMany"
                    | "Slice"
                    | "Head"
                    | "Tail"
                    | "PadStart"
                    | "PadEnd"
                    | "ZFill"
                    | "Reverse"
                    | "Extract"
                    | "Strptime"
                    | "ToDecimal"
                    | "HexEncode"
                    | "Base64Encode"
                    | "HexDecode"
                    | "Base64Decode"
                    | "EscapeRegex"
                    | "Normalize"
                    | "FromCodePoint"
                    | "JsonPathMatch"
            ));
    }
    if let Some(operation) = name.strip_prefix("TemporalFunction.") {
        return matches!(
            operation,
            "Year"
                | "Month"
                | "Day"
                | "Hour"
                | "Minute"
                | "Second"
                | "Millisecond"
                | "Microsecond"
                | "Nanosecond"
                | "OrdinalDay"
                | "WeekDay"
                | "IsoYear"
                | "Week"
                | "Quarter"
                | "Century"
                | "Millennium"
                | "DaysInMonth"
                | "TimeStamp"
                | "IsLeapYear"
        ) || (ordered
            && matches!(
                operation,
                "Date"
                    | "Time"
                    | "Datetime"
                    | "Combine"
                    | "ConvertTimeZone"
                    | "ReplaceTimeZone"
                    | "CastTimeUnit"
                    | "MonthStart"
                    | "MonthEnd"
                    | "OffsetBy"
                    | "Round"
                    | "Truncate"
                    | "ToString"
            ))
            || (kind != ExactDtype::Integer && matches!(operation, "BaseUtcOffset" | "DSTOffset"))
            || (matches!(
                operation,
                "TotalDays"
                    | "TotalHours"
                    | "TotalMinutes"
                    | "TotalSeconds"
                    | "TotalMilliseconds"
                    | "TotalMicroseconds"
                    | "TotalNanoseconds"
            ) && options.is_some_and(|options| options.ends_with(", False)")));
    }
    if let Some(operation) = name.strip_prefix("bin.") {
        return matches!(
            operation,
            "contains" | "starts_with" | "ends_with" | "size" | "size_bytes" | "find" | "get"
        ) || (ordered
            && matches!(
                operation,
                "decode"
                    | "encode"
                    | "hex_decode"
                    | "hex_encode"
                    | "base64_decode"
                    | "base64_encode"
                    | "slice"
                    | "head"
                    | "tail"
            ));
    }
    matches!(
        name,
        "BooleanFunction.IsNull"
            | "BooleanFunction.IsNotNull"
            | "BooleanFunction.IsNan"
            | "BooleanFunction.IsNotNan"
            | "BooleanFunction.IsFinite"
            | "BooleanFunction.IsInfinite"
            | "BooleanFunction.IsIn"
            | "BooleanFunction.IsBetween"
            | "BooleanFunction.IsUnique"
            | "BooleanFunction.IsDuplicated"
            | "BooleanFunction.IsFirstDistinct"
            | "BooleanFunction.IsLastDistinct"
    ) || matches!(
        list_operation(name),
        Some(
            "Length"
                | "NUnique"
                | "CountMatches"
                | "Contains"
                | "Any"
                | "All"
                | "NullCount"
                | "ArgMin"
                | "ArgMax"
        )
    )
}

fn field_exact_dtypes_vec(field: &FieldSchema) -> ExactDtypes {
    let mut exact: ExactDtypes = (0..)
        .take_while(|&depth| field_has_exact_dtype(field, depth, ExactDtype::Ordered))
        .map(|depth| {
            [
                ExactDtype::Ordered,
                ExactDtype::Integer,
                ExactDtype::Summable,
                ExactDtype::ScalarOrder,
                ExactDtype::TieSafeOrder,
            ]
            .into_iter()
            .filter(|&kind| {
                kind == ExactDtype::Ordered || field_has_exact_dtype(field, depth, kind)
            })
            .collect()
        })
        .collect();
    if field_has_exact_dtype(field, 0, ExactDtype::Float) {
        if exact.is_empty() {
            exact.push(BTreeSet::new());
        }
        exact[0].insert(ExactDtype::Float);
    }
    exact
}

fn display_exact_dtypes_vec(dtype: &str) -> ExactDtypes {
    let mut exact: ExactDtypes = (0..)
        .take_while(|&depth| dtype_is_exact(dtype, depth, ExactDtype::Ordered))
        .map(|depth| {
            [
                ExactDtype::Ordered,
                ExactDtype::Integer,
                ExactDtype::Summable,
                ExactDtype::ScalarOrder,
                ExactDtype::TieSafeOrder,
            ]
            .into_iter()
            .filter(|&kind| kind == ExactDtype::Ordered || dtype_is_exact(dtype, depth, kind))
            .collect()
        })
        .collect();
    if dtype_is_exact(dtype, 0, ExactDtype::Float) {
        if exact.is_empty() {
            exact.push(BTreeSet::new());
        }
        exact[0].insert(ExactDtype::Float);
    }
    exact
}

fn intersect_exact_dtypes(a: ExactDtypes, b: ExactDtypes) -> ExactDtypes {
    a.into_iter()
        .zip(b)
        .map(|(x, y)| x.intersection(&y).copied().collect())
        .collect()
}

fn field_has_exact_dtype(field: &FieldSchema, depth: usize, kind: ExactDtype) -> bool {
    if field.dtype == "Struct"
        && depth == 0
        && matches!(kind, ExactDtype::Ordered | ExactDtype::TieSafeOrder)
    {
        return !field.children.is_empty()
            && field
                .children
                .iter()
                .all(|child| field_has_exact_dtype(child, 0, kind));
    }
    dtype_is_exact(&field.dtype, depth, kind)
}

fn dtype_is_exact(mut dtype: &str, mut depth: usize, kind: ExactDtype) -> bool {
    loop {
        let (inner, dimensions) = if let Some(inner) = dtype
            .strip_prefix("List(")
            .and_then(|s| s.strip_suffix(')'))
        {
            (inner, 1)
        } else if let Some(inner) = dtype
            .strip_prefix("Array(")
            .and_then(|s| s.strip_suffix(')'))
        {
            if let Some((inner, shape)) = inner.rsplit_once(", shape=") {
                (
                    inner,
                    shape
                        .split(',')
                        .filter(|part| part.bytes().any(|byte| byte.is_ascii_digit()))
                        .count(),
                )
            } else if let Some((inner, _)) = inner.rsplit_once(", ") {
                (inner, 1)
            } else {
                return false;
            }
        } else {
            break;
        };
        if depth < dimensions && !matches!(kind, ExactDtype::Ordered | ExactDtype::TieSafeOrder) {
            return false;
        }
        depth = depth.saturating_sub(dimensions);
        dtype = inner;
    }
    if depth != 0 {
        return false;
    }
    if kind == ExactDtype::Float {
        return matches!(dtype, "Float16" | "Float32" | "Float64");
    }
    if matches!(
        dtype,
        "Boolean"
            | "Int8"
            | "Int16"
            | "Int32"
            | "Int64"
            | "Int128"
            | "UInt8"
            | "UInt16"
            | "UInt32"
            | "UInt64"
            | "UInt128"
            | "Null"
    ) {
        return true;
    }
    if !matches!(
        kind,
        ExactDtype::Ordered | ExactDtype::ScalarOrder | ExactDtype::TieSafeOrder
    ) {
        return kind == ExactDtype::Summable && dtype.split('(').next() == Some("Duration");
    }
    if let Some(fields) = dtype
        .strip_prefix("Struct({")
        .and_then(|s| s.strip_suffix("})"))
    {
        return kind != ExactDtype::ScalarOrder && struct_dtype_is_exact(fields, kind);
    }
    matches!(
        dtype.split('(').next().unwrap_or(dtype),
        "String"
            | "Binary"
            | "Date"
            | "Datetime"
            | "Duration"
            | "Time"
            | "Categorical"
            | "Enum"
            | "Decimal"
    )
}

// Polars displays a nested struct as Struct({'name': Dtype, ...}).
fn struct_dtype_is_exact(fields: &str, kind: ExactDtype) -> bool {
    if fields.is_empty() {
        return true;
    }
    struct_dtype_parts(fields)
        .all(|field| field.is_some_and(|(_, dtype)| dtype_is_exact(dtype, 0, kind)))
}

pub(super) fn display_struct_fields(
    dtype: &str,
) -> Option<impl Iterator<Item = Option<(String, &str)>>> {
    let fields = dtype.strip_prefix("Struct({")?.strip_suffix("})")?;
    Some(struct_dtype_parts(fields).map(|part| {
        let (quoted, dtype) = part?;
        Some((decode_field_name(quoted)?, dtype))
    }))
}

fn decode_field_name(quoted: &str) -> Option<String> {
    let quote = quoted.chars().next()?;
    let mut chars = quoted.strip_prefix(quote)?.strip_suffix(quote)?.chars();
    let mut result = String::new();
    while let Some(ch) = chars.next() {
        result.push(if ch != '\\' {
            ch
        } else {
            match chars.next()? {
                esc @ ('\\' | '\'' | '"') => esc,
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                '0' => '\0',
                esc @ ('x' | 'u' | 'U') => {
                    let hex = if esc == 'u' && chars.as_str().starts_with('{') {
                        chars.next();
                        let (digits, rest) = chars.as_str().split_once('}')?;
                        chars = rest.chars();
                        digits
                    } else {
                        let len = match esc {
                            'x' => 2,
                            'u' => 4,
                            _ => 8,
                        };
                        let digits = chars.as_str().get(..len)?;
                        chars = chars.as_str()[len..].chars();
                        digits
                    };
                    char::from_u32(u32::from_str_radix(hex, 16).ok()?)?
                }
                _ => return None,
            }
        });
    }
    Some(result)
}

fn struct_dtype_parts(fields: &str) -> impl Iterator<Item = Option<(&str, &str)>> {
    let mut nesting = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut parts = fields.split(move |ch| {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == delimiter {
                quote = None;
            }
        } else {
            match ch {
                '\'' | '"' => quote = Some(ch),
                '(' | '[' | '{' => nesting += 1,
                ')' | ']' | '}' => nesting = nesting.saturating_sub(1),
                ',' | ':' if nesting == 0 => return true,
                _ => {}
            }
        }
        false
    });
    std::iter::from_fn(move || {
        let name = parts.next()?.trim();
        Some(parts.next().and_then(|dtype| {
            name.starts_with(['\'', '"'])
                .then_some((name, dtype.trim()))
        }))
    })
}

fn is_masking(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "hash" | "n_unique" | "count" | "len" | "null_count" | "approx_n_unique"
    )
}

fn reduction_can_return_null_on_empty(name: &str) -> bool {
    matches!(
        name,
        "first"
            | "last"
            | "first_non_null"
            | "last_non_null"
            | "item"
            | "min"
            | "max"
            | "nan_min"
            | "nan_max"
            | "min_by"
            | "max_by"
            | "mean"
            | "median"
            | "quantile"
            | "std"
            | "var"
            | "arg_min"
            | "arg_max"
            | "index_of"
            | "skew"
            | "kurtosis"
            | "corr"
            | "cov"
            | "BitwiseFunction.And"
            | "BitwiseFunction.Or"
            | "BitwiseFunction.Xor"
    )
}

fn list_operation(name: &str) -> Option<&str> {
    name.strip_prefix("ListFunction.")
        .or_else(|| name.strip_prefix("ArrayFunction."))
}

fn list_preserves_element_order_dependency(name: &str) -> bool {
    matches!(
        list_operation(name),
        Some("Reverse" | "DropNulls" | "ToArray" | "ToList")
    )
}

fn list_transform_preserves_outer_nulls(name: &str) -> bool {
    matches!(
        name,
        "ListFunction.Shift"
            | "ListFunction.Sort"
            | "ListFunction.Reverse"
            | "ListFunction.Unique"
            | "ListFunction.Unique(stable)"
            | "ListFunction.DropNulls"
            | "ListFunction.Slice"
            | "ListFunction.GatherEvery"
    )
}

fn has_distinct_height(name: &str) -> bool {
    matches!(
        name,
        "unique" | "unique_stable" | "unique_counts" | "value_counts" | "arg_unique"
    )
}

pub(super) fn array_width(dtype: &str) -> Option<usize> {
    let array = dtype.strip_prefix("Array(")?.strip_suffix(')')?;
    if let Some((_, shape)) = array.rsplit_once(", shape=(") {
        shape.split(',').next()?.parse().ok()
    } else {
        array.rsplit_once(", ")?.1.parse().ok()
    }
}

fn merge_struct_layout<'a>(
    layout: &mut Option<StructLayout<'a>>,
    fields: StructLayout<'a>,
    failed: &mut bool,
) {
    if let Some(existing) = layout {
        if existing.len() != fields.len() {
            *failed = true;
            return;
        }
        for ((name, sources), (other, extra)) in existing.iter_mut().zip(fields) {
            if *name != other {
                *failed = true;
                return;
            }
            sources.extend(extra);
        }
    } else {
        *layout = Some(fields);
    }
}

fn parse_to_struct_fields(raw: &str) -> Option<Vec<String>> {
    let fields: Vec<String> = serde_json::from_str(raw).ok()?;
    let unique: BTreeSet<&str> = fields.iter().map(String::as_str).collect();
    (unique.len() == fields.len()).then_some(fields)
}

pub(super) fn container_inner(dtype: &str) -> Option<&str> {
    if let Some(inner) = dtype.strip_prefix("List(") {
        return inner.strip_suffix(')');
    }
    let inner = dtype.strip_prefix("Array(")?.strip_suffix(')')?;
    if let Some((elem, shape)) = inner.rsplit_once(", shape=(") {
        let dims = shape.strip_suffix(')')?;
        let dim_count = dims
            .split(',')
            .filter(|part| !part.trim().is_empty())
            .count();
        // Multi-dimensional arrays yield an inner Array, not the scalar leaf dtype.
        return (dim_count == 1).then_some(elem);
    }
    inner.rsplit_once(", ").map(|(t, _)| t)
}

fn is_list_dtype(dtype: &str) -> bool {
    dtype.starts_with("List(") || dtype.starts_with("Array(")
}

// Lookup tables and scalar settings do not participate in broadcasting.
fn height_operands<'a>(name: &'a str, args: &'a [ExprId]) -> impl Iterator<Item = ExprId> + 'a {
    args.iter()
        .copied()
        .enumerate()
        .filter_map(move |(index, arg)| {
            let broadcasts = match name {
                "search_sorted" => index != 0,
                "replace_strict" => index == 0 || index >= 3,
                "replace" | "shift" | "shift_and_fill" | "diff" | "pct_change" => index == 0,
                _ => true,
            };
            broadcasts.then_some(arg)
        })
}

fn list_length_uses_only_shape(name: &str) -> bool {
    matches!(
        name,
        "ListFunction.Sort"
            | "ListFunction.Reverse"
            | "ListFunction.Diff"
            | "ListFunction.Diff(drop)"
            | "ListFunction.Shift"
            | "ListFunction.Slice"
            | "ListFunction.Gather"
            | "ListFunction.GatherEvery"
            | "ListFunction.Sample"
            | "ListFunction.ToArray"
            | "ArrayFunction.Sort"
            | "ArrayFunction.Reverse"
            | "ArrayFunction.Shift"
            | "ArrayFunction.ToList"
            | "reverse"
            | "shift"
            | "shift_and_fill"
            | "shuffle"
            | "rechunk"
    )
}
