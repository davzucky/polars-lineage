//! Evaluate the reachable plan DAG and resolve provenance to source datasets.

mod expr;
mod join;
mod map;
mod provenance;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::error::LineageError;
use crate::ir::{
    DatasetSpec, ExprId, ExprNode, FieldSchema, GroupKind, JobSpec, JoinKind, JoinOrder,
    MapFunctionKind, NamedExpr, NodeId, OutputOverrides, PlanGraph, PlanNode,
};
use crate::model::{
    Confidence, DatasetId, DatasetInfo, InputFieldDep, LineageResult, OutputFieldLineage,
    Transformation, TransformationSubtype, TransformationType,
};
use crate::uri::{parse_dataset_uri, parse_polars_path};

use self::expr::{array_width, column, ExplodedWindowPermutation, Expressions, SortInterner};
use self::provenance::{normalize, Columns, NullPadPosition, Provenance};
use TransformationSubtype::{
    Filter as FilterEffect, GroupBy as GroupEffect, Identity, Sort as SortEffect,
    Transformation as Transform,
};

type CollectedHeights = BTreeMap<String, CollectedHeight>;

#[derive(Clone)]
struct CollectedHeight {
    exact: Option<usize>,
    rows: RowSources,
    order: Provenance,
    element: Provenance,
    may_have_empty_lists: bool,
    element_order: Option<ElementOrder>,
    value_controls: Provenance,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum ElementOrder {
    Expression(ExprId),
    Permutation(Rc<expr::SortScope>),
    Filter(usize),
}

impl CollectedHeight {
    fn can_explode(&self, options: Option<(bool, bool)>) -> bool {
        !self.may_have_empty_lists || matches!(options, Some((false, _)))
    }

    fn exploded_value(&self, value: Provenance) -> Provenance {
        let mut value = value
            .with_element_shape(&self.element)
            .with_control(&self.value_controls);
        value.defer_row_order(self.order.clone());
        value
    }

    fn exploded_rows(&self, grouped: &RowSources) -> RowSources {
        let mut rows = self.rows.clone();
        if self.exact.is_some() {
            rows.presence = rows.presence.without_row_counts();
            rows.multiplicity = rows.multiplicity.without_row_counts();
        }
        rows.add_ordering(Provenance::merge([
            self.order.clone(),
            grouped.ordering.clone(),
        ]));
        rows
    }
}

#[derive(Clone, Default)]
struct NodeLineage {
    columns: Columns,
    schema_node: Option<NodeId>,
    dataset_lineage: Vec<InputFieldDep>,
    rows: RowSources,
    exact_height: Option<usize>,
    nonempty: bool,
    // Exploding a complete collection of disjoint groups emits one row per input row.
    collected_heights: CollectedHeights,
    sort_domain: SortDomain,
    row_layout: NodeId,
}

// Non-singleton operands determine the length of a successful broadcast.
fn is_provably_empty(frame: &NodeLineage) -> bool {
    frame.exact_height == Some(0) && frame.rows.height().is_empty()
}

fn broadcast_height(heights: impl IntoIterator<Item = Option<usize>>) -> Option<usize> {
    let mut heights = heights.into_iter().peekable();
    let mut all_singletons = heights.peek().is_some();
    for height in heights {
        match height {
            Some(1) => {}
            Some(n) => return Some(n),
            None => all_singletons = false,
        }
    }
    all_singletons.then_some(1)
}

fn multiplied_height(height: Option<usize>, width: Option<usize>) -> Option<usize> {
    if height == Some(0) || width == Some(0) {
        Some(0)
    } else {
        height?.checked_mul(width?)
    }
}

fn sliced_height(height: Option<usize>, offset: i128, len: Option<usize>) -> Option<usize> {
    if len == Some(0) {
        Some(0)
    } else {
        height.map(|height| slice_height(height, offset, len))
    }
}

fn slice_height(height: usize, offset: i128, len: Option<usize>) -> usize {
    if offset < 0 {
        let from_end = offset.unsigned_abs();
        let start = (height as u128).saturating_sub(from_end) as usize;
        let clipped = from_end.saturating_sub(height as u128);
        let len = len.map_or(usize::MAX, |len| {
            (len as u128).saturating_sub(clipped) as usize
        });
        height.saturating_sub(start).min(len)
    } else {
        height
            .saturating_sub(usize::try_from(offset).unwrap_or(usize::MAX))
            .min(len.unwrap_or(usize::MAX))
    }
}

#[derive(Clone, Default)]
struct SortDomain {
    base: NodeId,
    // Height-preserving projections keep the base but can replace a sort key.
    bindings: BTreeMap<String, (NodeId, String)>,
}

impl SortDomain {
    fn binding(&self, name: &str) -> (NodeId, String) {
        self.bindings
            .get(name)
            .cloned()
            .unwrap_or_else(|| (self.base, name.to_owned()))
    }
}

// A transition is shared by columns that cross the same permutation. A union
// qualifies transitions by arm so comparisons stay within corresponding rows.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum OrderEpoch {
    FrameSort(NodeId),
    OrderedJoin(NodeId),
    ExprPermutation(NodeId, ExprId, bool),
    ExplodedColumn(NodeId, usize),
    ExplodedPermutation(NodeId, Rc<expr::SortScope>),
    StructMember(NodeId, Vec<String>),
    StructMemberPermutation(NodeId, Vec<String>, Rc<expr::SortScope>),
    IndependentSeries { descending: bool, nulls_last: bool },
    PaddedShift(NodeId, ExprId, bool),
    GroupExplode(NodeId),
    GroupElementOrder(NodeId, ElementOrder),
    GeneratedSeries(NodeId, ExprId, bool),
    StableExprSort(usize),
    Reversed(ReverseDomain, Rc<expr::SortScope>),
    ExplodedWindow(Rc<ExplodedWindowPermutation>),
    ScatteredWindow(Rc<expr::ScatteredWindowPermutation>),
    FramePosition(NodeId),
    ScopedInput(NodeId, ExprId, bool),
    CartesianSide(NodeId, bool, Box<Self>),
    JoinRight(NodeId, Box<Self>),
    UnionArms(NodeId, Vec<usize>, Box<Self>),
}

impl OrderEpoch {
    fn relevant_to(&self, rows: &RowSources) -> bool {
        match self {
            Self::CartesianSide(node, right, epoch) => {
                !rows.is_opposite_cartesian_side(*node, *right) && epoch.relevant_to(rows)
            }
            _ => true,
        }
    }
}

type OrderEpochs = BTreeMap<OrderEpoch, Provenance>;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ReverseDomain {
    Frame(NodeId),
    Group(NodeId),
    Expression(NodeId, ExprId),
}

impl Default for ReverseDomain {
    fn default() -> Self {
        Self::Frame(0)
    }
}

#[derive(Clone, Default)]
struct RowSources {
    presence: Provenance,
    // These sources can duplicate an input row, but cannot remove it.
    multiplicity: Provenance,
    // A projection can fix the count while filters or duplication still
    // determine which source rows provide the values.
    height: Option<(Provenance, Provenance)>,
    // Some operators change the count without changing whether any row exists.
    emptiness_deps: Option<Provenance>,
    ordering: Provenance,
    // Horizontal padding can change how a streaming reduction breaks ties.
    padding_layout: Provenance,
    materialized_padding: bool,
    // Reversals cancel only over the same sequence of rows within a scope.
    reverse_domain: ReverseDomain,
    epochs: OrderEpochs,
    // New row indices and series literals start at the frame's current position.
    position_epochs: OrderEpochs,
    // The inputs of a Cartesian product repeat independently of each other.
    cartesian_sides: BTreeSet<(NodeId, bool)>,
    // Orders established before a horizontal concat determine which rows meet.
    branch_order: BTreeMap<(NodeId, Option<usize>), Provenance>,
    // Each column can keep its operand's rows and the scopes of its struct members.
    column_rows: BTreeMap<String, Rc<Self>>,
}

impl RowSources {
    fn all(&self) -> Provenance {
        Provenance::merge([self.presence.clone(), self.multiplicity.clone()])
    }

    fn height_parts(&self) -> (&Provenance, &Provenance) {
        self.height
            .as_ref()
            .map_or((&self.presence, &self.multiplicity), |(p, m)| (p, m))
    }

    fn height(&self) -> Provenance {
        let (presence, multiplicity) = self.height_parts();
        Provenance::merge([presence.clone(), multiplicity.clone()])
    }

    fn emptiness(&self) -> Provenance {
        self.emptiness_deps.clone().unwrap_or_else(|| self.height())
    }

    fn set_emptiness(&mut self, deps: Provenance) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).set_emptiness(deps.clone());
        }
        self.emptiness_deps = Some(deps);
    }

    fn add_presence(&mut self, value: Provenance) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).add_presence(value.clone());
        }
        self.include_presence(value);
    }

    fn add_multiplicity(&mut self, value: Provenance) {
        if let Some((_, multiplicity)) = &mut self.height {
            *multiplicity = Provenance::merge([std::mem::take(multiplicity), value.clone()]);
        }
        for scope in self.column_rows.values_mut() {
            Rc::make_mut(scope).add_multiplicity(value.clone());
        }
        self.multiplicity = Provenance::merge([std::mem::take(&mut self.multiplicity), value]);
    }

    fn include_multiplicity_in_presence(&mut self) {
        self.emptiness_deps = None;
        if let Some((presence, multiplicity)) = &mut self.height {
            *presence = Provenance::merge([std::mem::take(presence), std::mem::take(multiplicity)]);
        }
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).include_multiplicity_in_presence();
        }
        self.presence = Provenance::merge([
            std::mem::take(&mut self.presence),
            std::mem::take(&mut self.multiplicity),
        ]);
    }

    fn add_epoch(&mut self, epoch: &OrderEpoch, order: &Provenance) {
        self.epochs.insert(epoch.clone(), order.clone());
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).add_epoch(epoch, order);
        }
    }

    fn add_ordering(&mut self, sources: Provenance) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).add_ordering(sources.clone());
        }
        self.ordering = Provenance::merge([std::mem::take(&mut self.ordering), sources]);
    }

    fn set_ordering(&mut self, sources: Provenance) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).set_ordering(sources.clone());
        }
        self.ordering = sources;
    }

    fn filter_cartesian_order(&mut self, order: &Provenance, independent: Option<NodeId>) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).filter_cartesian_order(order, independent);
        }
        if !independent.is_some_and(|node| {
            self.is_opposite_cartesian_side(node, true)
                || self.is_opposite_cartesian_side(node, false)
        }) {
            self.ordering = Provenance::merge([std::mem::take(&mut self.ordering), order.clone()]);
        }
        self.cartesian_sides
            .retain(|(node, _)| independent == Some(*node));
    }

    fn sort_order(&mut self, order: &Provenance, keys: &[Self]) {
        // A key from a different epoch selects different rows of this column.
        let alignment = Self::paired_order(std::iter::once(&*self).chain(keys));
        self.ordering = Provenance::merge(
            [std::mem::take(&mut self.ordering), order.clone()]
                .into_iter()
                .chain(alignment),
        );
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).sort_order(order, keys);
        }
    }

    fn record_branch_order(&mut self, branch: (NodeId, Option<usize>)) {
        self.branch_order.insert(branch, self.ordering.clone());
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).record_branch_order(branch);
        }
    }

    fn include_ordering_in_membership(&mut self) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).include_ordering_in_membership();
        }
        self.include_membership(self.ordering.clone());
    }

    fn include_membership(&mut self, control: Provenance) {
        if control.is_empty() {
            return;
        }
        if self.height.is_none() {
            self.height = Some((self.presence.clone(), self.multiplicity.clone()));
        }
        self.presence = Provenance::merge([std::mem::take(&mut self.presence), control]);
    }

    fn add_membership(&mut self, control: Provenance) {
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).add_membership(control.clone());
        }
        self.include_membership(control);
    }

    fn clear_multiplicity(&mut self) {
        self.multiplicity = Provenance::default();
        if let Some((_, multiplicity)) = &mut self.height {
            *multiplicity = Provenance::default();
        }
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).clear_multiplicity();
        }
    }

    fn clear_height(&mut self) {
        self.set_height(Provenance::default(), Provenance::default());
    }

    fn set_height(&mut self, presence: Provenance, multiplicity: Provenance) {
        self.emptiness_deps = None;
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).set_height(presence.clone(), multiplicity.clone());
        }
        self.height = Some((presence, multiplicity));
    }

    fn height_scope(&self) -> Self {
        let (presence, multiplicity) = self.height_parts();
        RowSources {
            presence: presence.clone(),
            multiplicity: multiplicity.clone(),
            ..self.frame_scope()
        }
    }

    fn share_height(&mut self, frame: &Self) {
        self.emptiness_deps.clone_from(&frame.emptiness_deps);
        let (presence, multiplicity) = frame.height_parts();
        self.height = Some((presence.clone(), multiplicity.clone()));
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).share_height(frame);
        }
    }

    fn is_opposite_cartesian_side(&self, node: NodeId, right: bool) -> bool {
        self.cartesian_sides.contains(&(node, !right))
            && !self.cartesian_sides.contains(&(node, right))
    }

    fn clear_cartesian_sides(&mut self) {
        self.cartesian_sides.clear();
        for scope in self.column_rows.values_mut() {
            Rc::make_mut(scope).clear_cartesian_sides();
        }
    }

    fn frame_scope(&self) -> Self {
        Self {
            presence: self.presence.clone(),
            multiplicity: self.multiplicity.clone(),
            height: self.height.clone(),
            emptiness_deps: self.emptiness_deps.clone(),
            ordering: self.ordering.clone(),
            padding_layout: self.padding_layout.clone(),
            materialized_padding: self.materialized_padding,
            reverse_domain: self.reverse_domain,
            epochs: self.epochs.clone(),
            position_epochs: self.position_epochs.clone(),
            cartesian_sides: self.cartesian_sides.clone(),
            branch_order: self.branch_order.clone(),
            ..Self::default()
        }
    }

    fn record_position_order(&mut self, node: NodeId) {
        self.position_epochs.clear();
        if !self.ordering.is_empty() {
            self.position_epochs
                .insert(OrderEpoch::FramePosition(node), self.ordering.clone());
        }
        for rows in self.column_rows.values_mut() {
            Rc::make_mut(rows).record_position_order(node);
        }
    }

    fn positional_scope(&self) -> Self {
        Self {
            epochs: self.position_epochs.clone(),
            branch_order: self.branch_order.clone(),
            ..Self::default()
        }
    }

    fn activate(&mut self, rows: Option<Self>, columns: &Columns) {
        let Some(rows) = rows else { return };
        let frame = self.frame_scope();
        if Self::paired_order([&frame, &rows]).is_some() {
            for name in columns.keys() {
                self.column_rows
                    .entry(name.clone())
                    .or_insert_with(|| Rc::new(frame.clone()));
            }
        }
        let presence = rows.all();
        for scope in self.column_rows.values_mut() {
            Rc::make_mut(scope).activate_rows(&rows, &presence);
        }
        self.include_presence(presence);
    }

    fn include_presence(&mut self, value: Provenance) {
        if !value.is_empty() {
            self.emptiness_deps = None;
        }
        if let Some((presence, _)) = &mut self.height {
            *presence = Provenance::merge([std::mem::take(presence), value.clone()]);
        }
        self.presence = Provenance::merge([std::mem::take(&mut self.presence), value]);
    }

    fn activate_rows(&mut self, rows: &Self, presence: &Provenance) {
        self.include_presence(Provenance::merge(
            std::iter::once(presence.clone()).chain(Self::paired_order([&*self, rows])),
        ));
        for scope in self.column_rows.values_mut() {
            Rc::make_mut(scope).activate_rows(rows, presence);
        }
    }

    fn paired_order<'a>(rows: impl IntoIterator<Item = &'a Self>) -> Option<Provenance> {
        let mut branches = BTreeMap::<NodeId, BTreeMap<Option<usize>, Vec<_>>>::new();
        let rows: Vec<_> = rows.into_iter().collect();
        let mut epochs = BTreeMap::<_, (&Provenance, usize)>::new();
        for &scope in &rows {
            for (&(node, index), order) in &scope.branch_order {
                branches
                    .entry(node)
                    .or_default()
                    .entry(index)
                    .or_default()
                    .push((scope, order));
            }
            for (epoch, order) in &scope.epochs {
                epochs
                    .entry(epoch)
                    .and_modify(|(_, seen)| *seen += 1)
                    .or_insert((order, 1));
            }
        }
        let mut orders = Vec::new();
        for branches in branches.into_values().filter(|branches| branches.len() > 1) {
            for (&index, scopes) in &branches {
                for &(scope, order) in scopes {
                    let competes =
                        branches
                            .iter()
                            .filter(|&(&other, _)| other != index)
                            .any(|(_, others)| {
                                others.iter().any(|(other, _)| {
                                    !scope.cartesian_sides.iter().any(|&(node, right)| {
                                        scope.is_opposite_cartesian_side(node, !right)
                                            && other.is_opposite_cartesian_side(node, right)
                                    })
                                })
                            });
                    if competes {
                        orders.push(order.clone());
                    }
                }
            }
        }
        orders.extend(epochs.into_iter().filter_map(|(epoch, (order, seen))| {
            let mismatch = seen < rows.len()
                && (!matches!(epoch, OrderEpoch::CartesianSide(..))
                    || rows
                        .iter()
                        .any(|rows| !rows.epochs.contains_key(epoch) && epoch.relevant_to(rows)));
            // A distinct epoch can have no source-dependent order to report.
            (mismatch && !order.is_empty()).then(|| order.clone())
        }));
        (!orders.is_empty()).then(|| Provenance::merge(orders))
    }

    fn for_columns(&self, columns: &BTreeSet<String>) -> Option<Self> {
        if columns.is_empty() || self.column_rows.is_empty() {
            return None;
        }
        let frame = self.frame_scope();
        let rows: Vec<_> = columns
            .iter()
            .map(|name| self.column_scope(name, &frame))
            .collect();
        let mut scope = Self::combine_scopes(rows.iter().copied())?;
        if let Some(order) = Self::paired_order(rows) {
            scope.add_presence(order);
        }
        Some(scope)
    }

    fn aligned_padding(&self, columns: &Columns, a: &str, b: &str) -> bool {
        let (left, right) = (&columns[a], &columns[b]);
        (left.shares_padding_group(right) || left.shares_null_padding(right))
            && matches!(
                left.padding_position,
                provenance::NullPadPosition::Trailing | provenance::NullPadPosition::Leading
            )
            && left.padding_position == right.padding_position
            && expr::SortScope::from(self.column_scope(a, self))
                == expr::SortScope::from(self.column_scope(b, self))
    }

    fn column_scope<'a>(&'a self, name: &str, frame: &'a Self) -> &'a Self {
        self.column_rows.get(name).map_or(frame, Rc::as_ref)
    }

    fn restore_member_order(&mut self, node: NodeId, path: &[String], value: &Provenance) {
        let Some(members) = &value.members else {
            return;
        };
        for (name, member) in members.iter() {
            let mut path = path.to_vec();
            path.push(name.clone());
            let mut rows = if let Some(existing) = self.column_rows.get(name) {
                existing.as_ref().clone()
            } else {
                let mut rows = self.frame_scope();
                if let Some(order) = member
                    .row_order
                    .as_deref()
                    .filter(|order| !order.is_empty())
                {
                    let epoch = if let Some(identity) = &order.order_identity {
                        OrderEpoch::StructMemberPermutation(
                            node,
                            path[..path.len() - 1].to_vec(),
                            Rc::clone(identity),
                        )
                    } else {
                        OrderEpoch::StructMember(node, path.clone())
                    };
                    rows.add_epoch(&epoch, order);
                }
                rows
            };
            rows.restore_member_order(node, &path, member);
            self.column_rows.insert(name.clone(), Rc::new(rows));
        }
    }

    fn member_scope(self: &Rc<Self>, name: &str) -> Option<Rc<Self>> {
        if self.column_rows.is_empty() {
            Some(Rc::clone(self))
        } else {
            self.column_rows.get(name).cloned()
        }
    }

    fn combine_scopes<'a>(rows: impl IntoIterator<Item = &'a Self>) -> Option<Self> {
        let rows: Vec<_> = rows.into_iter().collect();
        let first = rows.first()?;
        let mut branch_order = BTreeMap::<_, Provenance>::new();
        for (&branch, order) in rows.iter().flat_map(|rows| &rows.branch_order) {
            branch_order
                .entry(branch)
                .and_modify(|existing| existing.with_value_control(order.clone()))
                .or_insert_with(|| order.clone());
        }
        Some(Self {
            presence: Provenance::merge(rows.iter().map(|rows| rows.presence.clone())),
            multiplicity: Provenance::merge(rows.iter().map(|rows| rows.multiplicity.clone())),
            height: Self::combine_heights(rows.iter().copied()),
            emptiness_deps: Self::combine_emptiness(rows.iter().copied()),
            ordering: Provenance::merge(rows.iter().map(|rows| rows.ordering.clone())),
            padding_layout: Provenance::merge(rows.iter().map(|rows| rows.padding_layout.clone())),
            materialized_padding: rows.iter().any(|rows| rows.materialized_padding),
            epochs: rows.iter().flat_map(|rows| rows.epochs.clone()).collect(),
            position_epochs: rows
                .iter()
                .flat_map(|rows| rows.position_epochs.clone())
                .collect(),
            // Every operand must still be independent of the opposite factor.
            cartesian_sides: first
                .cartesian_sides
                .iter()
                .copied()
                .filter(|side| {
                    rows[1..]
                        .iter()
                        .all(|rows| rows.cartesian_sides.contains(side))
                })
                .collect(),
            branch_order,
            ..Self::default()
        })
    }

    fn combine_emptiness<'a>(rows: impl Iterator<Item = &'a Self> + Clone) -> Option<Provenance> {
        rows.clone()
            .any(|rows| rows.emptiness_deps.is_some())
            .then(|| Provenance::merge(rows.map(Self::emptiness)))
    }

    fn combine_heights<'a>(
        rows: impl Iterator<Item = &'a Self> + Clone,
    ) -> Option<(Provenance, Provenance)> {
        if !rows.clone().any(|rows| rows.height.is_some()) {
            return None;
        }
        Some((
            Provenance::merge(rows.clone().map(|rows| rows.height_parts().0.clone())),
            Provenance::merge(rows.map(|rows| rows.height_parts().1.clone())),
        ))
    }

    fn union_epochs<'a>(
        node: NodeId,
        scopes: impl IntoIterator<Item = &'a OrderEpochs>,
    ) -> OrderEpochs {
        let mut epochs = BTreeMap::<_, (Vec<usize>, &Provenance)>::new();
        let mut arms = 0;
        for scope in scopes {
            for (epoch, order) in scope {
                epochs
                    .entry(epoch)
                    .or_insert((Vec::new(), order))
                    .0
                    .push(arms);
            }
            arms += 1;
        }
        epochs
            .into_iter()
            .map(|(epoch, (indices, order))| {
                let epoch = if indices.len() == arms {
                    epoch.clone()
                } else {
                    OrderEpoch::UnionArms(node, indices, Box::new(epoch.clone()))
                };
                (epoch, order.clone())
            })
            .collect()
    }

    fn union_scopes(node: NodeId, scopes: &[(&Self, bool)]) -> Option<Self> {
        if !scopes.iter().any(|&(_, scoped)| scoped) {
            return None;
        }
        let mut rows = Self::combine_scopes(scopes.iter().map(|&(rows, _)| rows))?;
        rows.epochs = Self::union_epochs(node, scopes.iter().map(|(rows, _)| &rows.epochs));
        rows.position_epochs =
            Self::union_epochs(node, scopes.iter().map(|(rows, _)| &rows.position_epochs));
        let members: BTreeSet<_> = scopes
            .iter()
            .filter(|(_, scoped)| *scoped)
            .flat_map(|(rows, _)| rows.column_rows.keys())
            .collect();
        for name in members {
            let scopes: Vec<_> = scopes
                .iter()
                .map(|&(rows, scoped)| {
                    rows.column_rows
                        .get(name)
                        .filter(|_| scoped)
                        .map_or((rows, false), |member| (member.as_ref(), true))
                })
                .collect();
            if let Some(scope) = Self::union_scopes(node, &scopes) {
                rows.column_rows.insert(name.clone(), Rc::new(scope));
            }
        }
        Some(rows)
    }
}

fn sum_heights(inputs: &[Rc<NodeLineage>]) -> Option<usize> {
    inputs
        .iter()
        .try_fold(0usize, |sum, input| sum.checked_add(input.exact_height?))
}

impl NodeLineage {
    fn has_rows(&self) -> bool {
        self.exact_height.map_or(self.nonempty, |height| height > 0)
    }

    fn inherit(&mut self, inputs: &[Rc<Self>]) {
        self.dataset_lineage.extend(
            inputs
                .iter()
                .flat_map(|s| s.dataset_lineage.iter().cloned()),
        );
        self.rows = RowSources {
            presence: Provenance::merge(inputs.iter().map(|s| s.rows.presence.clone())),
            multiplicity: Provenance::merge(inputs.iter().map(|s| s.rows.multiplicity.clone())),
            height: RowSources::combine_heights(inputs.iter().map(|s| &s.rows)),
            emptiness_deps: RowSources::combine_emptiness(inputs.iter().map(|s| &s.rows)),
            ordering: Provenance::merge(inputs.iter().map(|s| s.rows.ordering.clone())),
            padding_layout: Provenance::merge(inputs.iter().map(|s| s.rows.padding_layout.clone())),
            ..RowSources::default()
        };
    }

    fn add_dataset_lineage(
        &mut self,
        value: Provenance,
        subtype: TransformationSubtype,
        description: &str,
    ) {
        self.dataset_lineage
            .extend(value.indirect(subtype, description).dependencies());
    }

    fn add_row_dependencies(
        &mut self,
        value: Provenance,
        subtype: TransformationSubtype,
        description: &str,
    ) {
        let value = value.indirect(subtype, description);
        self.dataset_lineage.extend(value.dependencies());
        self.rows.add_presence(value);
    }
}

struct Analyzer<'a> {
    plan: &'a PlanGraph,
    memo: BTreeMap<NodeId, Rc<NodeLineage>>,
    inputs: BTreeMap<DatasetId, Vec<FieldSchema>>,
    sinks: BTreeSet<DatasetId>,
    tagged_destinations: BTreeSet<DatasetId>,
    sort_interner: RefCell<SortInterner>,
}

/// Evaluate a canonical plan. Only reachable nodes and expressions are inspected.
pub fn analyze(plan: &PlanGraph) -> Result<LineageResult, LineageError> {
    analyze_with_output(plan, &OutputOverrides::default())
}

/// Evaluate a canonical plan with per-export output overrides.
pub fn analyze_with_output(
    plan: &PlanGraph,
    output: &OutputOverrides,
) -> Result<LineageResult, LineageError> {
    let mut analyzer = Analyzer {
        plan,
        memo: BTreeMap::new(),
        inputs: BTreeMap::new(),
        sinks: BTreeSet::new(),
        tagged_destinations: BTreeSet::new(),
        sort_interner: RefCell::default(),
    };
    let root = analyzer.evaluate(plan.root)?;
    let node = plan
        .nodes
        .get(&plan.root)
        .ok_or(LineageError::MissingNode(plan.root))?;
    let output_id = analyzer.destination(node, output)?;
    let job = plan.job.clone().unwrap_or_else(|| JobSpec {
        namespace: output_id.namespace.clone(),
        name: output_id.name.clone(),
    });
    let schema = match node {
        PlanNode::DataFrameScan {
            projection: Some(projection),
            schema,
            ..
        } => {
            let by_name: BTreeMap<_, _> = schema.iter().map(|f| (f.name.as_str(), f)).collect();
            projection
                .iter()
                .map(|name| {
                    by_name
                        .get(name.as_str())
                        .map(|field| (*field).clone())
                        .ok_or_else(|| missing(plan.root, name))
                })
                .collect::<Result<_, _>>()?
        }
        _ => node.schema().to_vec(),
    };
    Ok(LineageResult {
        inputs: analyzer
            .inputs
            .into_iter()
            .map(|(id, schema)| DatasetInfo { id, schema })
            .collect(),
        output: DatasetInfo {
            id: output_id,
            schema,
        },
        fields: root
            .columns
            .iter()
            .map(|(name, value)| {
                let value = value.output_value();
                let confidence = if value.inferred {
                    Confidence::Inferred
                } else {
                    Confidence::Exact
                };
                (
                    name.clone(),
                    OutputFieldLineage {
                        output_field: name.clone(),
                        input_fields: value.dependencies(),
                        confidence,
                    },
                )
            })
            .collect(),
        dataset_lineage: root.dataset_lineage.clone(),
        job,
    })
}

impl Analyzer<'_> {
    fn evaluate(&mut self, id: NodeId) -> Result<Rc<NodeLineage>, LineageError> {
        let order = postorder(
            id,
            |id| self.memo.contains_key(&id),
            |id| self.children(id),
            LineageError::PlanCycle,
        )?;
        for node in order {
            let mut value = self.evaluate_node(node)?;
            value.schema_node = Some(node);
            self.memo.insert(node, Rc::new(value));
        }
        Ok(self.get(id))
    }

    fn get(&self, id: NodeId) -> Rc<NodeLineage> {
        Rc::clone(&self.memo[&id])
    }

    fn children(&self, id: NodeId) -> Result<Vec<NodeId>, LineageError> {
        use PlanNode::*;

        let node = self
            .plan
            .nodes
            .get(&id)
            .ok_or(LineageError::MissingNode(id))?;
        Ok(match node {
            Scan { .. }
            | UnresolvedIpcScan { .. }
            | DataFrameScan { .. }
            | PythonScan { .. }
            | EmptySliceScan { .. }
            | UnresolvedEmptyScan { .. } => {
                vec![]
            }
            Cache { cache_id, .. } if self.plan.source_tags.contains_key(cache_id) => vec![],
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
                vec![*input_left, *input_right]
            }
            Gather { input, idxs, .. } => vec![*input, *idxs],
            Union { inputs, .. } | HConcat { inputs, .. } | Opaque { inputs, .. } => inputs.clone(),
            Select { input, .. }
            | HStack { input, .. }
            | SimpleProjection { input, .. }
            | Filter { input, .. }
            | GroupBy { input, .. }
            | Distinct { input, .. }
            | Sort { input, .. }
            | Slice { input, .. }
            | Cache { input, .. }
            | MapFunction { input, .. }
            | Reduce { input, .. }
            | Sink { input, .. } => vec![*input],
        })
    }

    fn evaluate_gather(
        &self,
        id: NodeId,
        input: NodeId,
        idxs: NodeId,
        null_on_oob: bool,
    ) -> NodeLineage {
        let upstream = self.get(input);
        let indices = self.get(idxs);
        let idx_col = if indices.columns.len() == 1 {
            indices.columns.values().next().unwrap().clone()
        } else {
            Provenance::merge(indices.columns.values().cloned())
        };
        let idx_value = idx_col.clone().into_list_value().without_row_order();
        let idx_filter = idx_value.clone().indirect(FilterEffect, "gather indices");
        let mut dataset_lineage = upstream.dataset_lineage.clone();
        dataset_lineage.extend(indices.dataset_lineage.iter().cloned());
        dataset_lineage.extend(idx_filter.dependencies());

        if is_provably_empty(&indices) {
            return NodeLineage {
                columns: upstream
                    .columns
                    .keys()
                    .map(|name| (name.clone(), Provenance::default()))
                    .collect(),
                dataset_lineage,
                exact_height: Some(0),
                ..NodeLineage::default()
            };
        }
        if is_provably_empty(&upstream) || idx_col.outer_all_null {
            let mut rows = indices.rows.frame_scope();
            let exact_height = indices.exact_height;
            if exact_height.is_some() {
                rows.clear_height();
            }
            return NodeLineage {
                columns: upstream
                    .columns
                    .keys()
                    .map(|name| (name.clone(), Provenance::all_null()))
                    .collect(),
                dataset_lineage,
                rows,
                exact_height,
                nonempty: indices.has_rows(),
                ..NodeLineage::default()
            };
        }

        let idx_frame = indices.rows.frame_scope();
        let idx_col_scope = if indices.columns.len() == 1 {
            let name = indices.columns.keys().next().unwrap();
            indices.rows.column_scope(name, &idx_frame).clone()
        } else {
            idx_frame.clone()
        };
        let idx_order = Provenance::merge(
            [
                idx_value.clone().indirect(SortEffect, "gather order"),
                indices.rows.ordering.clone(),
                idx_col_scope.ordering.clone(),
            ]
            .into_iter()
            .chain(idx_col.row_order.as_deref().cloned()),
        );

        let mut value = NodeLineage {
            columns: upstream.columns.clone(),
            dataset_lineage,
            rows: upstream.rows.clone(),
            exact_height: indices.exact_height,
            nonempty: indices.has_rows(),
            ..NodeLineage::default()
        };
        let upstream_height = upstream.rows.height();
        value.rows.include_multiplicity_in_presence();
        value.rows.include_ordering_in_membership();
        value.rows.add_membership(upstream_height.clone());

        let needs_nullability = !idx_col.outer_non_null || null_on_oob;
        let null_control = needs_nullability.then(|| {
            let mut parts = Vec::new();
            if !idx_col.outer_non_null {
                parts.push(
                    idx_col
                        .outer_null_sources()
                        .without_row_order()
                        .indirect(FilterEffect, "null gather index"),
                );
            }
            if null_on_oob {
                parts.push(
                    Provenance::merge([idx_value.clone(), upstream_height.clone()])
                        .indirect(FilterEffect, "gather out-of-bounds null"),
                );
            }
            Rc::new(Provenance::merge(parts))
        });

        let frame = value.rows.frame_scope();
        for (name, col) in &mut value.columns {
            let mut next = std::mem::take(col).observe_row_order();
            if next.has_null_padding() {
                let padding = next.null_padding();
                let scope = value
                    .rows
                    .column_rows
                    .entry(name.clone())
                    .or_insert_with(|| Rc::new(frame.clone()));
                Rc::make_mut(scope).add_membership(padding);
                next = next.expose_null_padding();
            }
            if !next.zero_padding().is_empty() {
                next = next.expose_zero_padding();
            }
            if let Some(control) = &null_control {
                if !next.outer_all_null {
                    next = next.with_nullability(control);
                }
            }
            *col = next;
        }

        let selection = Provenance::merge([idx_filter, indices.rows.all(), idx_col_scope.all()]);
        value.rows.add_membership(selection);
        value.rows.set_ordering(idx_order.clone());
        value.rows.record_position_order(id);
        if !idx_order.is_empty() {
            value.rows.add_epoch(&OrderEpoch::FrameSort(id), &idx_order);
        }
        if value.exact_height.is_some() {
            value.rows.clear_height();
        } else {
            let (idx_p, idx_m) = indices.rows.height_parts();
            value.rows.set_height(idx_p.clone(), idx_m.clone());
            value.rows.set_emptiness(indices.rows.emptiness());
        }
        value
    }

    fn evaluate_node(&mut self, id: NodeId) -> Result<NodeLineage, LineageError> {
        use PlanNode::*;

        let node = self
            .plan
            .nodes
            .get(&id)
            .ok_or(LineageError::MissingNode(id))?;
        let schema = node.schema();
        let mut value = match node {
            Scan {
                paths,
                hive_columns,
                physical_schemas,
                schema,
                predicate,
                row_index,
                include_file_paths,
                ..
            } => {
                let datasets = if paths.is_empty() {
                    vec![parse_dataset_uri(None, &format!("scan_{id}"), None)]
                } else {
                    paths
                        .iter()
                        .map(|path| parse_polars_path(path, &format!("scan_{id}")))
                        .collect()
                };
                let generated = row_index
                    .iter()
                    .chain(include_file_paths)
                    .chain(hive_columns)
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                let origin = include_file_paths
                    .as_ref()
                    .filter(|_| !paths.is_empty())
                    .map(|name| (name.clone(), Provenance::file_paths(paths, &datasets)));
                let hive = (!hive_columns.is_empty()).then(|| {
                    Provenance::source(
                        &datasets,
                        "*",
                        Transformation {
                            r#type: TransformationType::Direct,
                            subtype: Some(TransformationSubtype::Transformation),
                            description: "hive partition path".into(),
                            masking: false,
                        },
                    )
                });
                let physical = physical_schemas
                    .iter()
                    .map(|(path, fields)| {
                        (
                            parse_polars_path(path, &format!("scan_{id}")),
                            fields.as_slice(),
                        )
                    })
                    .collect();
                let mut value = self.source(datasets, schema, &generated, &physical);
                if let Some(hive) = hive {
                    value
                        .columns
                        .extend(hive_columns.iter().map(|name| (name.clone(), hive.clone())));
                }
                value.columns.extend(origin);
                self.scan_filter(id, &mut value, predicate.as_ref())?;
                value
            }
            EmptySliceScan { schema, .. } => NodeLineage {
                columns: schema
                    .iter()
                    .map(|field| (field.name.clone(), Provenance::default()))
                    .collect(),
                exact_height: Some(0),
                ..NodeLineage::default()
            },
            UnresolvedEmptyScan { scan_id, schema } => {
                let dataset = parse_dataset_uri(None, &format!("dataframe_{scan_id}"), None);
                let mut value = self.source(vec![dataset], schema, &[], &BTreeMap::new());
                for column in value.columns.values_mut() {
                    column.mark_inferred();
                }
                value.rows.presence.inferred = true;
                value
            }
            DataFrameScan {
                scan_id,
                schema,
                projection,
                selection,
            } => {
                let dataset = parse_dataset_uri(None, &format!("dataframe_{scan_id}"), None);
                let mut value = self.source(vec![dataset], schema, &[], &BTreeMap::new());
                self.scan_filter(id, &mut value, selection.as_ref())?;
                if let Some(projection) = projection {
                    value.columns = project(
                        &mut value.columns,
                        id,
                        projection.iter().map(String::as_str),
                    )?;
                }
                value
            }
            PythonScan {
                source_name,
                schema,
                predicate,
            } => {
                let fallback = format!("scan_{id}");
                let dataset = parse_dataset_uri(
                    None,
                    source_name.as_deref().unwrap_or(&fallback),
                    Some("polars://python"),
                );
                let mut value = self.source(vec![dataset], schema, &[], &BTreeMap::new());
                self.scan_filter(id, &mut value, predicate.as_ref())?;
                value
            }
            Cache { cache_id, .. } if self.plan.source_tags.contains_key(cache_id) => {
                let tag = &self.plan.source_tags[cache_id];
                if let Some(dest) = &tag.destination {
                    self.tagged_destinations.insert(dataset_spec(dest));
                }
                self.source(
                    vec![parse_dataset_uri(
                        tag.uri.as_deref(),
                        &tag.name,
                        tag.namespace.as_deref(),
                    )],
                    schema,
                    &[],
                    &BTreeMap::new(),
                )
            }
            Join { .. } => self.join(id, node)?,
            Opaque {
                inputs,
                description,
                ..
            } if inputs.is_empty() && !schema.is_empty() => {
                // Some scans (for example CSV backed by BytesIO) expose a schema
                // but no inspectable source handle.
                self.opaque_scan(id, schema, description, false, (None, None), false)
            }
            UnresolvedIpcScan {
                predicate,
                possible_hive,
                row_index,
                include_file_paths,
                unknown_options,
                ..
            } => {
                let mut value = self.opaque_scan(
                    id,
                    schema,
                    "ipc scan",
                    *possible_hive,
                    (row_index.as_deref(), include_file_paths.as_deref()),
                    *unknown_options,
                );
                self.scan_filter(id, &mut value, predicate.as_ref())?;
                value
            }
            Opaque {
                inputs,
                description,
                ..
            } => {
                let inputs: Vec<_> = inputs.iter().map(|&input| self.get(input)).collect();
                opaque_node(schema, &inputs, description)
            }
            Union { inputs, .. } | HConcat { inputs, .. } => {
                let mut value = NodeLineage::default();
                let branches: Vec<_> = inputs
                    .iter()
                    .map(|&input| self.get(input))
                    .filter(|branch| {
                        if matches!(node, Union { .. }) && is_provably_empty(branch) {
                            value
                                .dataset_lineage
                                .extend(branch.dataset_lineage.iter().cloned());
                            false
                        } else {
                            true
                        }
                    })
                    .collect();
                value.inherit(&branches);
                if !matches!(node, Union { .. }) {
                    value.rows.include_multiplicity_in_presence();
                }
                match node {
                    Union { .. } => {
                        value.exact_height = sum_heights(&branches);
                        value.nonempty = branches.iter().any(|branch| branch.has_rows());
                        value.columns = union_columns(schema, &branches, true);
                        value.rows.epochs =
                            RowSources::union_epochs(id, branches.iter().map(|b| &b.rows.epochs));
                        value.rows.position_epochs = RowSources::union_epochs(
                            id,
                            branches.iter().map(|b| &b.rows.position_epochs),
                        );
                        for field in schema {
                            // An unscoped arm supplies frame rows without unrelated columns.
                            let rows: Vec<_> = branches
                                .iter()
                                .map(|branch| {
                                    branch
                                        .rows
                                        .column_rows
                                        .get(&field.name)
                                        .map_or((&branch.rows, false), |rows| (rows.as_ref(), true))
                                })
                                .collect();
                            if let Some(rows) = RowSources::union_scopes(id, &rows) {
                                value
                                    .rows
                                    .column_rows
                                    .insert(field.name.clone(), Rc::new(rows));
                            }
                        }
                        if value.exact_height.is_some() {
                            value.rows.clear_height();
                        }
                    }
                    HConcat { strict, .. } => {
                        let mut heights = branches.iter().map(|branch| branch.exact_height);
                        value.exact_height = if *strict {
                            heights
                                .clone()
                                .flatten()
                                .find(|&n| n != 1)
                                .or_else(|| broadcast_height(heights))
                        } else {
                            heights.try_fold(0, |max, height| Some(max.max(height?)))
                        };
                        if value.exact_height.is_some() {
                            value.rows.clear_height();
                        }
                        // Sequences created after the concat align with its output
                        // positions. Compare those positions to each operand's order.
                        value
                            .rows
                            .branch_order
                            .insert((id, None), Provenance::default());
                        let padding: Vec<_> = branches
                            .iter()
                            .map(|branch| {
                                (!strict
                                    && inputs.len() > 1
                                    && !matches!((branch.exact_height, value.exact_height),
                                        (Some(arm), Some(output)) if arm == output))
                                .then(|| {
                                    Rc::new(
                                        value
                                            .rows
                                            .height()
                                            .indirect(None, "horizontal concat padding"),
                                    )
                                })
                            })
                            .collect();
                        value.nonempty = !strict && branches.iter().any(|branch| branch.has_rows());
                        if padding.iter().any(Option::is_some) {
                            value.rows.padding_layout = Provenance::merge([
                                value.rows.padding_layout.clone(),
                                value.rows.height().indirect(
                                    TransformationSubtype::Aggregation,
                                    "horizontal padding can change extrema tie-breaking",
                                ),
                            ]);
                        }
                        let frame = value.rows.frame_scope();
                        let branch_scope = |mut rows: RowSources, index| {
                            if !strict || value.exact_height.is_some() {
                                rows.share_height(&frame);
                            }
                            rows.padding_layout = Provenance::merge([
                                rows.padding_layout,
                                frame.padding_layout.clone(),
                            ]);
                            rows.record_branch_order((id, Some(index)));
                            Rc::new(rows)
                        };
                        let branch_rows: Vec<_> = branches
                            .iter()
                            .enumerate()
                            .map(|(index, branch)| branch_scope(branch.rows.frame_scope(), index))
                            .collect();
                        for field in schema {
                            let mut matches =
                                branches.iter().enumerate().filter_map(|(index, branch)| {
                                    branch
                                        .columns
                                        .get(&field.name)
                                        .map(|source| (index, branch, source))
                                });
                            let (index, branch, source) =
                                matches.next().ok_or_else(|| missing(id, &field.name))?;
                            if matches.next().is_some() {
                                return Err(LineageError::AmbiguousColumn {
                                    node: id,
                                    column: field.name.clone(),
                                });
                            }
                            let source = source.clone();
                            let source = match &padding[index] {
                                Some(control) => source.with_padding(
                                    control,
                                    NullPadPosition::Trailing,
                                    Some((id, index)),
                                ),
                                None => source,
                            };
                            let rows = match branch.rows.column_rows.get(&field.name) {
                                Some(rows) => branch_scope(rows.as_ref().clone(), index),
                                None => Rc::clone(&branch_rows[index]),
                            };
                            value.rows.column_rows.insert(field.name.clone(), rows);
                            value.columns.insert(field.name.clone(), source);
                        }
                    }
                    _ => unreachable!(),
                }
                value
            }
            MergeSorted {
                input_left,
                input_right,
                key,
                ..
            } => {
                let branches = [self.get(*input_left), self.get(*input_right)];
                let keys = branches
                    .iter()
                    .map(|branch| {
                        column(&branch.columns, id, key)
                            .cloned()
                            .map(|key| key.into_list_value().observe_row_order())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let mut value = NodeLineage {
                    columns: union_columns(schema, &branches, false),
                    ..NodeLineage::default()
                };
                value.inherit(&branches);
                value.exact_height = sum_heights(&branches);
                if value.exact_height.is_some() {
                    value.rows.clear_height();
                }
                let key_order = Provenance::merge(keys).indirect(SortEffect, "merge sorted");
                value.dataset_lineage.extend(key_order.dependencies());
                value.rows.add_ordering(key_order);
                value
            }
            Select { input, exprs, .. }
            | HStack { input, exprs, .. }
            | Reduce { input, exprs, .. } => {
                let upstream = self.get(*input);
                let mut expressions = self.expressions(id, &upstream);
                if let crate::ir::PlanNode::Select { exprs, .. }
                | crate::ir::PlanNode::HStack { exprs, .. } = &self.plan.nodes[input]
                {
                    expressions.input_projection = exprs;
                }
                let mut columns = expressions.named(exprs)?;
                let retains_input = matches!(node, HStack { .. });
                let mut value = if retains_input {
                    upstream.as_ref().clone()
                } else {
                    NodeLineage {
                        dataset_lineage: upstream.dataset_lineage.clone(),
                        sort_domain: SortDomain {
                            base: id,
                            ..SortDomain::default()
                        },
                        ..NodeLineage::default()
                    }
                };
                value.row_layout = id;
                let mut sibling_height = None;
                let mut fixed_height = false;
                let mut anchors_frame = retains_input;
                let mut may_broadcast_input = false;
                let carry_input_membership =
                    retains_input && !upstream.rows.all().without_row_counts().is_empty();
                if !matches!(node, Reduce { .. }) {
                    let height =
                        expressions.projection_height(exprs.iter().map(|expr| expr.expr))?;
                    if retains_input {
                        may_broadcast_input = !height.preserves_input_height()
                            && height.exact != Some(1)
                            && upstream.exact_height.is_none_or(|len| len == 1);
                    } else {
                        value.rows = height.rows(&upstream.rows);
                    }
                    value.nonempty = upstream.has_rows()
                        && (height.preserves_input_height()
                            || (retains_input && height.exact == Some(1)));
                    // Any full-height operand anchors a materialized non-singleton.
                    // A one-row input can still broadcast to a longer sibling.
                    anchors_frame |= height.preserves_input_height();
                    if !anchors_frame {
                        for expr in exprs {
                            if expressions
                                .projection_height([expr.expr])?
                                .preserves_input_height()
                            {
                                anchors_frame = true;
                                break;
                            }
                        }
                    }
                    value.exact_height = if retains_input {
                        if exprs.is_empty() {
                            upstream.exact_height
                        } else {
                            broadcast_height([upstream.exact_height, height.exact])
                        }
                    } else {
                        height.exact
                    };
                    fixed_height = value.exact_height.is_some();
                    if fixed_height {
                        // An unscoped column already inherits the frame's row
                        // count. Give it a separate scope when it also carries
                        // source-dependent row selection into the fixed frame.
                        if carry_input_membership {
                            let mut inherited = upstream.rows.frame_scope();
                            inherited.clear_height();
                            let inherited = Rc::new(inherited);
                            for name in upstream.columns.keys() {
                                value
                                    .rows
                                    .column_rows
                                    .entry(name.clone())
                                    .or_insert_with(|| Rc::clone(&inherited));
                            }
                        }
                        value.rows.clear_height();
                    } else {
                        value
                            .dataset_lineage
                            .extend(height.effects.all().dependencies());
                        sibling_height = height.sibling_height();
                        if retains_input {
                            if let Some((presence, multiplicity)) = &sibling_height {
                                value.rows.add_presence(presence.clone());
                                value.rows.add_multiplicity(multiplicity.clone());
                            }
                        }
                    }
                    if !retains_input && !height.effects.ordering.is_empty() {
                        value.rows.record_position_order(id);
                    }
                    if anchors_frame && sibling_height.is_none() {
                        value.sort_domain = upstream.sort_domain.clone();
                    } else {
                        value.rows.reverse_domain = ReverseDomain::Frame(id);
                    }
                    // HStack keeps the original row positions unless its
                    // input can broadcast. A Select must also anchor them.
                    if !may_broadcast_input && (retains_input || height.preserves_input_height()) {
                        value.row_layout = upstream.row_layout;
                    }
                }
                if matches!(node, Reduce { .. }) {
                    value.exact_height = expressions
                        .projection_height(exprs.iter().map(|expr| expr.expr))?
                        .exact;
                }
                if !matches!(node, Reduce { .. }) {
                    for (expr, (_, column)) in exprs.iter().zip(&mut columns) {
                        column.is_frame_constant_scalar =
                            expressions.is_frame_constant_scalar(expr.expr)?;
                        let binding = match expressions.unaliased(expr.expr)? {
                            ExprNode::Column(name)
                                if value.sort_domain.base == upstream.sort_domain.base =>
                            {
                                upstream.sort_domain.binding(name)
                            }
                            _ => (id, expr.output_name.clone()),
                        };
                        if binding.0 == value.sort_domain.base && binding.1 == expr.output_name {
                            value.sort_domain.bindings.remove(&expr.output_name);
                        } else {
                            value
                                .sort_domain
                                .bindings
                                .insert(expr.output_name.clone(), binding);
                        }
                        let height = expressions.projection_height([expr.expr])?;
                        let can_broadcast = (retains_input || exprs.len() > 1)
                            && !height.exact.is_some_and(|len| len > 1)
                            && !(height.preserves_input_height()
                                && sibling_height.is_none()
                                && !may_broadcast_input
                                && (retains_input || value.exact_height == upstream.exact_height));
                        column.struct_endpoint =
                            if !can_broadcast && height.preserves_input_height() {
                                expressions.projected_struct_endpoint(expr.expr)?
                            } else {
                                None
                            };
                        if can_broadcast {
                            column.unique_values = false;
                            column.invalidate_positional_nulls();
                            let ends = column.distinct_ends;
                            column.clear_multiset_facts();
                            // Broadcasting a singleton repeats its value.
                            column.distinct_ends = ends;
                        }
                        let mut rows = expressions.projected_rows(expr.expr)?;
                        let separate_fixed_scope = fixed_height
                            && (!height.inherits_input || !retains_input || carry_input_membership);
                        if rows.is_none()
                            && (separate_fixed_scope
                                || (anchors_frame
                                    && !height.inherits_input
                                    && upstream.rows.height.is_some()))
                        {
                            rows = Some(height.rows(&upstream.rows));
                        }
                        if let Some(mut rows) = rows {
                            // All output columns share the projection's height.
                            if fixed_height {
                                rows.clear_height();
                            } else {
                                if let Some((presence, multiplicity)) = &sibling_height {
                                    rows.add_presence(presence.clone());
                                    rows.add_multiplicity(multiplicity.clone());
                                }
                                if anchors_frame && !height.inherits_input {
                                    let (presence, multiplicity) = upstream.rows.height_parts();
                                    rows.add_presence(presence.clone());
                                    rows.add_multiplicity(multiplicity.clone());
                                    if upstream.rows.height.is_some() {
                                        rows.share_height(&value.rows);
                                    }
                                }
                            }
                            value
                                .rows
                                .column_rows
                                .insert(expr.output_name.clone(), Rc::new(rows));
                        } else {
                            value.rows.column_rows.remove(&expr.output_name);
                        }
                    }
                }
                if anchors_frame
                    && sibling_height.is_none()
                    && !upstream.collected_heights.is_empty()
                {
                    // A fixed-length sibling may broadcast a singleton group frame.
                    let mut preserves_groups = true;
                    for expr in exprs {
                        let height = expressions.projection_height([expr.expr])?;
                        if !height.preserves_input_height() && height.exact != Some(1) {
                            preserves_groups = false;
                            break;
                        }
                    }
                    value.collected_heights.clear();
                    if preserves_groups {
                        if retains_input {
                            value
                                .collected_heights
                                .clone_from(&upstream.collected_heights);
                        }
                        for expr in exprs {
                            let collected = match expressions.unaliased(expr.expr)? {
                                ExprNode::Column(name) => upstream.collected_heights.get(name),
                                _ => None,
                            };
                            if let Some(collected) = collected {
                                value
                                    .collected_heights
                                    .insert(expr.output_name.clone(), collected.clone());
                            } else {
                                value.collected_heights.remove(&expr.output_name);
                            }
                        }
                    }
                } else {
                    value.collected_heights.clear();
                }
                if may_broadcast_input {
                    for column in value.columns.values_mut() {
                        column.struct_endpoint = None;
                        column.unique_values = false;
                        column.invalidate_positional_nulls();
                        column.clear_multiset_facts();
                    }
                }
                value.columns.extend(columns);
                value
            }
            SimpleProjection { input, columns, .. } => {
                let mut value = self.get(*input).as_ref().clone();
                value.columns =
                    project(&mut value.columns, id, columns.iter().map(String::as_str))?;
                value
            }
            PlanNode::Filter {
                input, predicate, ..
            } => {
                let mut value = self.get(*input).as_ref().clone();
                self.scan_filter(id, &mut value, Some(predicate))?;
                value
            }
            PlanNode::Sort {
                input,
                by,
                nulls_last,
                ..
            } => {
                let mut value = self.get(*input).as_ref().clone();
                let mut expressions = self.expressions(id, &value);
                let keys = expressions.named(by)?;
                let varying = expressions
                    .varying_partition_keys(&by.iter().map(|key| key.expr).collect::<Vec<_>>())?;
                if !varying.is_empty() {
                    let mut sort_bindings = Vec::new();
                    for &key in &varying {
                        let ExprNode::Column(name) = expressions.unaliased(key)? else {
                            break;
                        };
                        sort_bindings.push(value.sort_domain.binding(name));
                    }
                    let key_rows = expressions.referenced_rows(varying.iter().copied())?;
                    let key_scopes = varying
                        .iter()
                        .map(|&key| expressions.alignment_scope(key))
                        .collect::<Result<Vec<_>, _>>()?;
                    let key_scopes: Vec<_> = key_scopes.into_iter().flatten().collect();
                    let deps =
                        Provenance::merge(by.iter().zip(keys).filter_map(|(key, (_, dep))| {
                            varying.contains(&key.expr).then(|| dep.into_list_value())
                        }));
                    let first_binding = sort_bindings.first();
                    let canonical_key = expressions.has_scalar_order(varying[0]);
                    let padding_position = nulls_last
                        .filter(|_| by[0].expr == varying[0])
                        .map(NullPadPosition::sorted);
                    let first_key = expressions
                        .value(varying[0])?
                        .into_list_value()
                        .without_row_order();
                    let padding_free_key_order = first_key
                        .clone()
                        .without_null_padding()
                        .indirect(SortEffect, "sort");
                    let partition_order = first_key.indirect(SortEffect, "sort");
                    let fixed_height =
                        value.exact_height.is_some() && value.rows.height().is_empty();
                    value.add_dataset_lineage(deps.clone(), SortEffect, "sort");
                    let order = Provenance::merge(std::iter::once(deps).chain(
                        key_rows.into_iter().flat_map(|rows| {
                            let membership = if fixed_height {
                                rows.all().without_row_counts()
                            } else {
                                rows.all()
                            };
                            [membership, rows.ordering]
                        }),
                    ))
                    .indirect(SortEffect, "sort");
                    // The new positions are reached by sorting the prior sequence.
                    let position_order =
                        Provenance::merge([value.rows.ordering.clone(), order.clone()]);
                    value
                        .rows
                        .position_epochs
                        .insert(OrderEpoch::FramePosition(id), position_order);
                    let frame = value.rows.frame_scope();
                    let mut partition_counts = Vec::new();
                    for (name, column) in &mut value.columns {
                        if let Some(partitions) = column.window_order_keys.take() {
                            if sort_bindings.get(..partitions.len()).is_some_and(|prefix| {
                                partitions.iter().all(|key| prefix.contains(key))
                            }) {
                                column.clear_row_order();
                                if column.is_window_partition_count && partitions.len() == 1 {
                                    partition_counts.push((
                                        name.clone(),
                                        value.rows.column_scope(name, &frame).clone(),
                                    ));
                                }
                            }
                        }
                        let column_binding = value.sort_domain.binding(name);
                        let position = padding_position
                            .filter(|_| first_binding == Some(&column_binding))
                            .unwrap_or(NullPadPosition::Arbitrary);
                        *column = std::mem::take(column).position_null_padding(position);
                    }
                    value.rows.sort_order(&order, &key_scopes);
                    if let Some(key) = first_binding.filter(|_| canonical_key) {
                        for (name, column) in &value.columns {
                            if column.has_null_padding()
                                && padding_position.is_some()
                                && &value.sort_domain.binding(name) == key
                            {
                                let rows = value
                                    .rows
                                    .column_rows
                                    .entry(name.clone())
                                    .or_insert_with(|| Rc::new(frame.clone()));
                                Rc::make_mut(rows).ordering = padding_free_key_order.clone();
                            }
                        }
                    }
                    // A frame sort shifts existing operands together. A series
                    // generated later starts from the new positions instead.
                    value.rows.add_epoch(&OrderEpoch::FrameSort(id), &order);
                    if !partition_counts.is_empty() {
                        for (name, mut rows) in partition_counts {
                            // A count is constant within each key. Sorting it by that same
                            // key needs the key values, regardless of their previous order.
                            rows.ordering = partition_order.clone();
                            rows.position_epochs.clone_from(&value.rows.position_epochs);
                            rows.add_epoch(&OrderEpoch::FrameSort(id), &order);
                            value.rows.column_rows.insert(name, Rc::new(rows));
                        }
                    }
                }
                value
            }
            PlanNode::GroupBy {
                input,
                kind,
                maintain_order,
                keys,
                aggs,
                ..
            } => {
                let upstream = self.get(*input);
                let mut expressions = self.expressions(id, &upstream);
                let key_values = expressions.named(keys)?;
                let key_ids: Vec<_> = keys.iter().map(|key| key.expr).collect();
                let varying = if *kind == GroupKind::Keys {
                    expressions.varying_partition_keys(&key_ids)?
                } else {
                    key_ids
                };
                let key_rows = expressions.referenced_rows(varying.iter().copied())?;
                let key_alignment = expressions
                    .paired_control(varying.iter().copied(), false)?
                    .indirect(GroupEffect, "group by key alignment");
                let key_scopes = varying
                    .iter()
                    .map(|&key| expressions.alignment_scope(key))
                    .collect::<Result<Vec<_>, _>>()?;
                let key_scopes: Vec<_> = key_scopes.into_iter().flatten().collect();
                let drop_multiplicity = expressions.evaluated_elementwise()?;
                let key_order = key_rows.as_ref().map(|rows| rows.ordering.clone());
                let mut rows = upstream.rows.clone();
                rows.activate(key_rows, &upstream.columns);
                rows.reverse_domain = ReverseDomain::Group(id);
                if !key_alignment.is_empty() {
                    rows.add_presence(key_alignment.clone());
                }
                let mut expressions = Expressions::new(
                    &self.plan.exprs,
                    &upstream.columns,
                    self.plan.nodes[input].schema(),
                    &rows,
                    id,
                    &upstream.sort_domain,
                    &self.sort_interner,
                );
                expressions.set_nonempty_group(*kind != GroupKind::Rolling);
                let key_deps = Provenance::merge(
                    keys.iter()
                        .zip(&key_values)
                        .filter(|(key, _)| varying.contains(&key.expr))
                        .map(|(_, (_, value))| value.clone().into_list_value().without_row_order()),
                );
                let mut agg_values = expressions.named(aggs)?;
                if !key_scopes.is_empty() {
                    for (agg, (_, value)) in aggs.iter().zip(&mut agg_values) {
                        let inputs = expressions.group_inputs(agg.expr, &upstream.rows)?;
                        if let Some(alignment) = inputs.alignment(&key_scopes) {
                            value.with_value_control(
                                Provenance::merge([key_deps.clone(), alignment])
                                    .indirect(GroupEffect, "group by input membership"),
                            );
                        }
                    }
                }
                let mut collected_heights = BTreeMap::new();
                if *kind == GroupKind::Keys {
                    for agg in aggs {
                        if let Some(collection) = expressions.group_collection(agg.expr)? {
                            let may_have_empty_lists = collection.filter.is_some();
                            let mut collected_rows = upstream.rows.frame_scope();
                            if let Some(filter) = collection.filter {
                                if upstream.exact_height.is_some() {
                                    collected_rows.presence =
                                        collected_rows.presence.without_row_counts();
                                    collected_rows.multiplicity =
                                        collected_rows.multiplicity.without_row_counts();
                                }
                                collected_rows.height = None;
                                collected_rows.add_presence(filter);
                            }
                            let order =
                                Provenance::merge([key_deps.clone(), key_alignment.clone()])
                                    .indirect(GroupEffect, "group by order");
                            let value_controls = if collection.multiset {
                                Provenance::default()
                            } else {
                                order.clone()
                            };
                            collected_heights.insert(
                                agg.output_name.clone(),
                                CollectedHeight {
                                    exact: if may_have_empty_lists {
                                        None
                                    } else {
                                        upstream.exact_height
                                    },
                                    rows: collected_rows,
                                    order,
                                    element: collection.element,
                                    may_have_empty_lists,
                                    element_order: collection.element_order,
                                    value_controls,
                                },
                            );
                        }
                    }
                }
                let mut value = NodeLineage {
                    collected_heights,
                    columns: key_values
                        .into_iter()
                        .chain(agg_values)
                        .map(|(name, mut column)| {
                            column.is_frame_constant_scalar = false;
                            (name, column)
                        })
                        .collect(),
                    dataset_lineage: upstream.dataset_lineage.clone(),
                    rows,
                    exact_height: is_provably_empty(&upstream).then_some(0),
                    ..NodeLineage::default()
                };
                value.dataset_lineage.extend(key_alignment.dependencies());
                value.rows.column_rows.clear();
                if *maintain_order {
                    if let Some(order) = key_order {
                        value.rows.add_ordering(order);
                    }
                    value.rows.record_position_order(id);
                }
                if *kind == GroupKind::Rolling {
                    value.add_dataset_lineage(key_deps, GroupEffect, "group by");
                } else {
                    if drop_multiplicity {
                        value.rows.clear_multiplicity();
                    } else {
                        value.rows.include_multiplicity_in_presence();
                    }
                    value.add_row_dependencies(key_deps, GroupEffect, "group by");
                }
                value
            }
            Distinct {
                input,
                subset,
                keep,
                ..
            } => {
                let mut value = self.get(*input).as_ref().clone();
                value.exact_height = None;
                value.collected_heights.clear();
                let key_rows = if value.rows.column_rows.is_empty() {
                    None
                } else {
                    let names = match subset {
                        Some(subset) => subset.iter().cloned().collect(),
                        None => value.columns.keys().cloned().collect(),
                    };
                    value.rows.for_columns(&names)
                };
                let keys = match subset {
                    Some(subset) => subset
                        .iter()
                        .map(|name| column(&value.columns, id, name).cloned())
                        .collect::<Result<Vec<_>, _>>()?,
                    None => value.columns.values().cloned().collect(),
                };
                match keep.as_deref() {
                    None | Some("any" | "first" | "last") => {
                        value.rows.clear_multiplicity();
                        if let Some(subset) = subset {
                            for (name, column) in &mut value.columns {
                                if !subset.contains(name) {
                                    *column =
                                        std::mem::take(column).with_control(&value.rows.ordering);
                                }
                            }
                        }
                    }
                    Some(_) => value.rows.include_multiplicity_in_presence(),
                }
                value.rows.activate(key_rows, &value.columns);
                value.add_row_dependencies(
                    Provenance::merge(
                        keys.into_iter()
                            .map(|key| key.into_list_value().without_row_order()),
                    ),
                    FilterEffect,
                    "distinct",
                );
                value
            }
            MapFunction {
                input,
                function: MapFunctionKind::Other { name },
                ..
            } => opaque_node(schema, &[self.get(*input)], name),
            MapFunction {
                input, function, ..
            } => {
                let upstream = self.get(*input);
                let mut rows = upstream.rows.clone();
                let columns = map::map_columns(
                    id,
                    function,
                    schema,
                    self.plan
                        .nodes
                        .get(input)
                        .ok_or(LineageError::MissingNode(*input))?
                        .schema(),
                    &upstream.columns,
                    &mut rows,
                )?;
                let mut value = NodeLineage {
                    columns,
                    dataset_lineage: upstream.dataset_lineage.clone(),
                    rows,
                    exact_height: upstream.exact_height,
                    collected_heights: match function {
                        MapFunctionKind::Explode { .. } | MapFunctionKind::Unpivot { .. } => {
                            BTreeMap::new()
                        }
                        _ => upstream.collected_heights.clone(),
                    },
                    sort_domain: if matches!(function, MapFunctionKind::Hint) {
                        upstream.sort_domain.clone()
                    } else {
                        SortDomain::default()
                    },
                    ..NodeLineage::default()
                };
                if let MapFunctionKind::Explode {
                    columns,
                    preserves_rows,
                    options,
                } = function
                {
                    let exploded = columns
                        .iter()
                        .map(|name| column(&upstream.columns, id, name))
                        .collect::<Result<Vec<_>, _>>()?;
                    let width = exploded
                        .iter()
                        .find_map(|list| list.explode_width(*preserves_rows, *options));
                    // A successful multi-column explode has the same output width for each operand.
                    value.exact_height = multiplied_height(upstream.exact_height, width);
                    let collected = columns.iter().find_map(|name| {
                        upstream
                            .collected_heights
                            .get(name)
                            .filter(|collected| collected.can_explode(*options))
                    });
                    if let Some(collected) = collected {
                        value.exact_height = collected.exact;
                        value
                            .rows
                            .set_height(collected.rows.height(), Provenance::default());
                    } else if width.is_none() && value.exact_height.is_none() {
                        let mut cardinality =
                            Provenance::merge(exploded.into_iter().map(Provenance::list_length));
                        let names = columns.iter().cloned().collect();
                        if let Some(rows) = upstream.rows.for_columns(&names) {
                            let membership = rows.all().without_covered_row_counts(&cardinality);
                            cardinality = cardinality.with_control(&membership);
                        }
                        let cardinality = cardinality.indirect(None, "explode row cardinality");
                        value.dataset_lineage.extend(cardinality.dependencies());
                        if *preserves_rows {
                            value.rows.add_multiplicity(cardinality);
                        } else {
                            value.rows.add_presence(cardinality);
                        }
                    }
                    if *preserves_rows {
                        value.rows.set_emptiness(upstream.rows.emptiness());
                        value.nonempty = upstream.has_rows();
                    } else {
                        value.rows.emptiness_deps = None;
                    }
                    let frame = value.rows.frame_scope();
                    let mut list_orders = BTreeMap::new();
                    for name in columns {
                        let list = column(&upstream.columns, id, name)?;
                        let collected = upstream
                            .collected_heights
                            .get(name)
                            .filter(|collected| collected.can_explode(*options));
                        let order = list.list_order.first().filter(|order| !order.is_empty());
                        let has_members = list.members.is_some();
                        if collected.is_none() && order.is_none() && !has_members {
                            continue;
                        }
                        let existing = value.rows.column_scope(name, &frame);
                        let mut rows = if let Some(collected) = collected {
                            let exploded = value
                                .columns
                                .get_mut(name)
                                .ok_or_else(|| missing(id, name))?;
                            *exploded = collected.exploded_value(std::mem::take(exploded));
                            let mut rows = collected.exploded_rows(existing);
                            rows.add_epoch(&OrderEpoch::GroupExplode(id), &collected.order);
                            if let Some(order) = &collected.element_order {
                                rows.add_epoch(
                                    &OrderEpoch::GroupElementOrder(id, order.clone()),
                                    &collected.order,
                                );
                            }
                            rows
                        } else {
                            existing.clone()
                        };
                        if let Some(order) = order {
                            let epoch = if let Some(identity) = &order.order_identity {
                                OrderEpoch::ExplodedPermutation(id, Rc::clone(identity))
                            } else {
                                // Aliases share the immutable list order.
                                let next_index = list_orders.len();
                                let index =
                                    *list_orders.entry(Rc::as_ptr(order)).or_insert(next_index);
                                OrderEpoch::ExplodedColumn(id, index)
                            };
                            rows.add_epoch(&epoch, order);
                        }
                        rows.restore_member_order(id, std::slice::from_ref(name), list);
                        rows.share_height(&frame);
                        value.rows.column_rows.insert(name.clone(), Rc::new(rows));
                    }
                    if value.exact_height.is_some() {
                        value.rows.clear_height();
                    }
                } else if let MapFunctionKind::RowIndex { name, .. } = function {
                    let (presence, multiplicity) = value.rows.height_parts();
                    let mut rows = RowSources {
                        presence: presence.clone(),
                        multiplicity: multiplicity.clone(),
                        ..value.rows.positional_scope()
                    };
                    rows.add_epoch(
                        &OrderEpoch::GeneratedSeries(id, 0, false),
                        &Provenance::default(),
                    );
                    value.rows.column_rows.insert(name.clone(), Rc::new(rows));
                    if let Some(column) = value.columns.get_mut(name) {
                        column.unique_values = true;
                        column.outer_non_null = true;
                    }
                } else if let MapFunctionKind::Rename {
                    existing,
                    new_names,
                } = function
                {
                    for name in existing {
                        value.rows.column_rows.remove(name);
                        value.collected_heights.remove(name);
                    }
                    for (old, new) in existing.iter().zip(new_names) {
                        if let Some(height) = upstream.collected_heights.get(old) {
                            value.collected_heights.insert(new.clone(), height.clone());
                        }
                        if let Some(rows) = upstream.rows.column_rows.get(old) {
                            value.rows.column_rows.insert(new.clone(), Rc::clone(rows));
                        }
                    }
                } else if let MapFunctionKind::Unpivot { index, on, .. } = function {
                    let width = if on.is_empty() {
                        upstream
                            .columns
                            .keys()
                            .filter(|name| !index.contains(name))
                            .count()
                    } else {
                        on.len()
                    };
                    value.exact_height = upstream
                        .exact_height
                        .and_then(|height| height.checked_mul(width));
                    value.rows.column_rows.clear();
                    if value.exact_height.is_some() {
                        value.rows.clear_height();
                    }
                }
                value
            }
            Sink {
                input,
                target_uri,
                partition_keys,
                ..
            } => {
                if let Some(uri) = target_uri {
                    self.sinks.insert(parse_polars_path(uri, "output"));
                }
                let upstream = self.get(*input);
                let mut value = upstream.as_ref().clone();
                for (name, key) in self.expressions(id, &upstream).named(partition_keys)? {
                    value.add_dataset_lineage(
                        key.clone(),
                        TransformationSubtype::Conditional,
                        "sink partition key",
                    );
                    if schema.iter().any(|f| f.name == name) {
                        value.columns.insert(name, key);
                    }
                }
                value
            }
            Cache { input, .. } => self.get(*input).as_ref().clone(),
            Slice {
                input, offset, len, ..
            } => {
                let mut value = self.get(*input).as_ref().clone();
                let output_height = sliced_height(value.exact_height, i128::from(*offset), *len);
                if output_height.is_none() || output_height != value.exact_height {
                    let input_height = value.rows.height();
                    value.collected_heights.clear();
                    value.rows.include_multiplicity_in_presence();
                    value.rows.include_ordering_in_membership();
                    if *offset < 0 {
                        value.rows.add_membership(input_height);
                    }
                    let frame = value.rows.frame_scope();
                    for (name, column) in &value.columns {
                        let padding = column.sliced_padding(Some(i128::from(*offset)));
                        if !padding.is_empty() {
                            let rows = value
                                .rows
                                .column_rows
                                .entry(name.clone())
                                .or_insert_with(|| Rc::new(frame.clone()));
                            Rc::make_mut(rows).add_membership(padding);
                        }
                    }
                }
                value.exact_height = output_height;
                if value.exact_height.is_some() {
                    value.rows.clear_height();
                }
                value
            }
            Gather {
                input,
                idxs,
                null_on_oob,
                ..
            } => self.evaluate_gather(id, *input, *idxs, *null_on_oob),
        };

        if !matches!(
            node,
            HConcat { .. }
                | Union { .. }
                | Join { .. }
                | Gather { .. }
                | HStack { .. }
                | Select { .. }
                | SimpleProjection { .. }
                | Sort { .. }
                | Cache { .. }
                | Sink { .. }
                | MapFunction {
                    function: MapFunctionKind::Hint
                        | MapFunctionKind::Rename { .. }
                        | MapFunctionKind::RowIndex { .. }
                        | MapFunctionKind::Unnest { .. }
                        | MapFunctionKind::Rechunk
                        | MapFunctionKind::Explode {
                            preserves_rows: true,
                            ..
                        },
                    ..
                }
        ) {
            value.nonempty = false;
        }
        // A projected in-memory scan declares its physical schema plus a separate output projection.
        if !matches!(
            node,
            DataFrameScan {
                projection: Some(_),
                ..
            }
        ) {
            value.columns = project(
                &mut value.columns,
                id,
                schema.iter().map(|f| f.name.as_str()),
            )?;
        }
        match node {
            Select { .. } if value.sort_domain.base != id => {}
            HStack { .. }
            | SimpleProjection { .. }
            | Sort { .. }
            | Filter { .. }
            | Join { .. }
            | Cache { .. }
            | Sink { .. } => {}
            MapFunction {
                function:
                    MapFunctionKind::Unnest { .. }
                    | MapFunctionKind::Rename { .. }
                    | MapFunctionKind::RowIndex { .. }
                    | MapFunctionKind::Rechunk
                    | MapFunctionKind::Hint,
                ..
            } => {}
            // Once an operator can select individual pairs, the remaining rows
            // are no longer guaranteed to be the complete Cartesian product.
            _ => value.rows.clear_cartesian_sides(),
        }
        let preserves_sort_domain = match node {
            HStack { .. } | Select { .. } | SimpleProjection { .. } => true,
            Cache { cache_id, .. } => !self.plan.source_tags.contains_key(cache_id),
            MapFunction {
                function: MapFunctionKind::Hint,
                ..
            } => true,
            _ => false,
        };
        if !preserves_sort_domain {
            value.sort_domain = SortDomain {
                base: id,
                ..SortDomain::default()
            };
        }
        match node {
            HStack { .. } | Select { .. } | SimpleProjection { .. } | Sink { .. } => {}
            Cache { cache_id, .. } if !self.plan.source_tags.contains_key(cache_id) => {}
            MapFunction {
                function:
                    MapFunctionKind::Hint
                    | MapFunctionKind::Rename { .. }
                    | MapFunctionKind::RowIndex { .. }
                    | MapFunctionKind::Unnest { .. }
                    | MapFunctionKind::Rechunk,
                ..
            } => {}
            _ => {
                value.rows.reverse_domain = ReverseDomain::Frame(id);
                value.row_layout = id;
            }
        }
        value
            .sort_domain
            .bindings
            .retain(|name, _| value.columns.contains_key(name));
        value
            .collected_heights
            .retain(|name, _| value.columns.contains_key(name));
        if matches!(node, Slice { .. } | Join { .. }) && is_provably_empty(&value) {
            value.rows = RowSources::default();
            for column in value.columns.values_mut() {
                *column = Provenance::default();
            }
        }
        if matches!(node, Sort { .. }) {
            for column in value.columns.values_mut() {
                column.forget_multiset_order();
                column.sorted_value_set = false;
            }
        }
        // Row selection can change how many shift-created nulls survive.
        // Row multiplication can also repeat previously unique values.
        let preserves_positions = matches!(
            node,
            HStack { .. }
                | Select { .. }
                | SimpleProjection { .. }
                | Sort { .. }
                | Cache { .. }
                | Sink { .. }
                | MapFunction {
                    function: MapFunctionKind::Hint
                        | MapFunctionKind::Rename { .. }
                        | MapFunctionKind::RowIndex { .. }
                        | MapFunctionKind::Unnest { .. }
                        | MapFunctionKind::Rechunk,
                    ..
                }
        );
        if !preserves_positions || matches!(node, Sort { .. }) {
            for column in value.columns.values_mut() {
                column.struct_endpoint = None;
            }
        }
        if !preserves_positions {
            let preserves_unique = matches!(
                node,
                HConcat { strict: false, .. } | Filter { .. } | Slice { .. }
            );
            for column in value.columns.values_mut() {
                column.unique_values &= preserves_unique;
                if !matches!(node, Filter { .. }) {
                    column.invalidate_positional_nulls();
                }
                if !matches!(node, Union { .. } | MergeSorted { .. }) {
                    let value_set_rows = matches!(node, Join { .. })
                        .then(|| column.value_set_rows.take())
                        .flatten();
                    column.clear_multiset_facts();
                    column.value_set_rows = value_set_rows;
                }
            }
        }
        normalize(&mut value.dataset_lineage);
        for field in schema {
            if let (Some(width), Some(column)) = (
                array_width(&field.dtype),
                value.columns.get_mut(&field.name),
            ) {
                column.fixed_list_len = Some(width);
            }
        }
        value
            .rows
            .column_rows
            .retain(|name, _| value.columns.contains_key(name));
        Ok(value)
    }

    fn expressions<'a>(&'a self, id: NodeId, input: &'a NodeLineage) -> Expressions<'a> {
        Expressions::new(
            &self.plan.exprs,
            &input.columns,
            input
                .schema_node
                .map_or(&[], |id| self.plan.nodes[&id].schema()),
            &input.rows,
            id,
            &input.sort_domain,
            &self.sort_interner,
        )
        .with_input_height(input.exact_height, input.nonempty)
        .with_row_layout(input.row_layout)
        .with_collected_heights(&input.collected_heights)
    }

    fn scan_filter(
        &self,
        id: NodeId,
        value: &mut NodeLineage,
        predicate: Option<&NamedExpr>,
    ) -> Result<(), LineageError> {
        if let Some(predicate) = predicate {
            self.filter_rows(id, value, predicate, FilterEffect, "filter predicate")?;
        }
        Ok(())
    }

    fn filter_rows(
        &self,
        id: NodeId,
        value: &mut NodeLineage,
        predicate: &NamedExpr,
        subtype: TransformationSubtype,
        description: &str,
    ) -> Result<(), LineageError> {
        if is_provably_empty(value) {
            return Ok(());
        }
        let mut expressions = self.expressions(id, value);
        let predicate_value = expressions.value(predicate.expr)?;
        if expressions.is_rejected_literal(predicate.expr)? {
            value.exact_height = Some(0);
            value.nonempty = false;
            value.rows = RowSources::default();
            value.collected_heights.clear();
            for column in value.columns.values_mut() {
                *column = Provenance::default();
            }
            return Ok(());
        }
        let rejected_nulls = expressions
            .null_rejecting_columns(predicate.expr)?
            .into_iter()
            .map(|(name, pure, rejects)| (name.to_owned(), pure, rejects))
            .collect::<Vec<_>>();
        let mut height_candidates = rejected_nulls.iter().filter(|(name, _, _)| {
            value.columns[name].has_null_padding()
                || value.columns[name].union_null_counts.is_some()
        });
        let height_candidate = height_candidates.next().filter(|(name, _, _)| {
            // One compatible padding arm can bound the filter height. The
            // individual non-null guarantees do not require a common arm.
            height_candidates
                .all(|(other, _, _)| value.rows.aligned_padding(&value.columns, name, other))
        });
        let rejected_padding_siblings: BTreeSet<_> = rejected_nulls
            .iter()
            .flat_map(|(name, _, _)| {
                value
                    .columns
                    .keys()
                    .filter(move |other| *other != name)
                    .filter(|other| {
                        value.columns[name].shares_padding_group(&value.columns[*other])
                            && value.rows.aligned_padding(&value.columns, name, other)
                    })
                    .cloned()
            })
            .collect();
        let deps = predicate_value.clone().observe_row_order();
        let count_deps = predicate_value
            .clone()
            .without_row_order()
            .indirect(subtype.clone(), description);
        let predicate_rows = if value.rows.column_rows.is_empty() {
            expressions.projected_rows(predicate.expr)?
        } else {
            expressions.alignment_scope(predicate.expr)?
        };
        let elementwise = expressions.evaluated_elementwise()?;
        if !elementwise {
            value.rows.include_multiplicity_in_presence();
        }
        // A predicate confined to either factor preserves the product's
        // independent endpoint orders.
        let independent_join = predicate_rows.as_ref().and_then(|rows| {
            let mut epochs = value.rows.position_epochs.keys();
            let (Some(OrderEpoch::FramePosition(join)), None) = (epochs.next(), epochs.next())
            else {
                return None;
            };
            let PlanNode::Join {
                join_type: JoinKind::Cross,
                maintain_order,
                ..
            } = self.plan.nodes.get(join)?
            else {
                return None;
            };
            if !matches!(maintain_order, JoinOrder::LeftRight | JoinOrder::RightLeft) {
                return None;
            }
            (rows.is_opposite_cartesian_side(*join, true)
                || rows.is_opposite_cartesian_side(*join, false))
            .then_some(*join)
        });
        let (presence, multiplicity) = value.rows.height_parts();
        let (height, multiplicity) = match height_candidate
            .map(|(name, pure, _)| (name.as_str(), *pure))
        {
            Some((name, pure_null_check)) if value.columns[name].has_null_padding() => {
                // Only real rows of this operand can satisfy the predicate.
                let frame = value.rows.frame_scope();
                let scope = value.rows.column_scope(name, &frame);
                let predicate = if pure_null_check {
                    value.columns[name]
                        .clone()
                        .without_null_padding()
                        .outer_null_sources()
                        .without_row_order()
                        .indirect(subtype.clone(), description)
                } else {
                    let predicate_value = if elementwise {
                        // Other operands can still see their own padding in the
                        // rows that survive this column's null check.
                        let mut real_rows = value.clone();
                        for (other, column) in &mut real_rows.columns {
                            if other == name
                                || value.rows.aligned_padding(&value.columns, name, other)
                            {
                                *column = std::mem::take(column).without_filtered_padding();
                            }
                        }
                        self.expressions(id, &real_rows).value(predicate.expr)?
                    } else {
                        predicate_value
                    };
                    predicate_value
                        .without_row_order()
                        .indirect(subtype.clone(), description)
                };
                (
                    Provenance::merge([scope.all(), predicate]),
                    Provenance::default(),
                )
            }
            Some((name, pure_null_check)) if value.columns[name].union_null_counts.is_some() => {
                let counts = value.columns[name].union_null_counts.as_ref().unwrap();
                let height = if pure_null_check {
                    counts.non_nulls.clone()
                } else {
                    Provenance::merge([counts.non_nulls.clone(), count_deps])
                };
                (height, Provenance::default())
            }
            _ => (
                Provenance::merge([
                    presence.clone(),
                    count_deps,
                    predicate_rows.as_ref().unwrap_or(&value.rows).all(),
                ]),
                multiplicity.clone(),
            ),
        };
        value.exact_height = None;
        value.nonempty = false;
        value.collected_heights.clear();
        let frame = value.rows.frame_scope();
        for (name, column) in &mut value.columns {
            if column.positional_shift_nulls || column.has_positional_null_mask {
                let rows = value.rows.column_scope(name, &frame);
                let mut mask = column.outer_null_sources().observe_row_order();
                mask = mask.with_control(&Provenance::merge([
                    frame.ordering.clone(),
                    rows.ordering.clone(),
                ]));
                column.outer_nulls = Some(Rc::new(mask));
                column.positional_shift_nulls = false;
                column.has_positional_null_mask = true;
                column.null_mask_order = None;
                column.mask_identity = None;
            }
        }
        value.rows.activate(predicate_rows, &value.columns);
        if value
            .rows
            .column_rows
            .values()
            .any(|rows| !rows.cartesian_sides.is_empty())
        {
            value
                .rows
                .filter_cartesian_order(&value.rows.ordering.clone(), independent_join);
        } else {
            value.rows.clear_cartesian_sides();
        }
        value.add_row_dependencies(deps, subtype, description);
        value.rows.set_height(height, multiplicity);
        for (name, _, rejects_null) in rejected_nulls {
            let column = value
                .columns
                .get_mut(&name)
                .ok_or_else(|| missing(id, &name))?;
            *column = std::mem::take(column).without_filtered_padding();
            if rejects_null {
                *column = std::mem::take(column).with_non_null_outer();
            }
        }
        for name in rejected_padding_siblings {
            let column = value
                .columns
                .get_mut(&name)
                .expect("aligned padding sibling");
            *column = std::mem::take(column).without_filtered_padding();
        }
        Ok(())
    }

    fn opaque_scan(
        &mut self,
        id: NodeId,
        schema: &[FieldSchema],
        description: &str,
        possible_hive: bool,
        (row_index, include_file_paths): (Option<&str>, Option<&str>),
        unknown_options: bool,
    ) -> NodeLineage {
        let dataset = parse_dataset_uri(None, &format!("scan_{id}"), None);
        let path_origin = |description: &str| {
            Provenance::source(
                [&dataset],
                "*",
                Transformation {
                    r#type: TransformationType::Direct,
                    subtype: Some(Transform),
                    description: description.into(),
                    masking: false,
                },
            )
        };
        let partition = possible_hive.then(|| path_origin("possible hive partition path"));
        let file_path = path_origin("source file path");
        let generated: Vec<_> = row_index.into_iter().chain(include_file_paths).collect();
        let mut value = self.source(vec![dataset], schema, &generated, &BTreeMap::new());
        let description = format!("inferred: {description}");
        for field in schema {
            let column = value.columns.get_mut(&field.name).expect("source schema");
            if row_index == Some(&field.name) {
                continue;
            }
            if include_file_paths == Some(&field.name) {
                *column = file_path.clone();
                column.inferred = true;
                continue;
            }
            // With hidden scan options any String field could be include_file_paths.
            if unknown_options && field.dtype == "String" {
                *column = Provenance::merge([std::mem::take(column), file_path.clone()]);
            }
            let mut origin = std::mem::take(column);
            if let Some(partition) = &partition {
                origin = Provenance::merge([origin, partition.clone()]);
            }
            *column = origin.direct(Transform, &description, false);
            column.inferred = true;
        }
        value
    }

    fn source(
        &mut self,
        datasets: Vec<DatasetId>,
        schema: &[FieldSchema],
        generated: &[&str],
        physical: &BTreeMap<DatasetId, &[FieldSchema]>,
    ) -> NodeLineage {
        let ids: BTreeSet<_> = datasets.into_iter().collect();
        for id in &ids {
            let fields = schema
                .iter()
                .filter(|f| !generated.contains(&f.name.as_str()));
            let stored = self.inputs.entry(id.clone()).or_default();
            if let Some(physical_fields) = physical.get(id) {
                merge_schema(stored, physical_fields.iter());
            } else {
                merge_schema(stored, fields);
            }
        }
        let columns = schema
            .iter()
            .map(|field| {
                let provenance = if generated.contains(&field.name.as_str()) {
                    Provenance::default()
                } else {
                    Provenance::source(
                        ids.iter().filter(|id| {
                            physical
                                .get(id)
                                .is_none_or(|fields| fields.iter().any(|f| f.name == field.name))
                        }),
                        &field.name,
                        Transformation {
                            r#type: TransformationType::Direct,
                            subtype: Some(Identity),
                            description: "identity".into(),
                            masking: false,
                        },
                    )
                    .with_source_members(field)
                };
                (field.name.clone(), provenance)
            })
            .collect();
        NodeLineage {
            columns,
            // A row count always reads the dataset's rows. Operators can add field influences.
            rows: RowSources {
                presence: Provenance::source(
                    &ids,
                    "*",
                    Transformation {
                        r#type: TransformationType::Direct,
                        subtype: Some(TransformationSubtype::Aggregation),
                        description: "len".into(),
                        masking: true,
                    },
                ),
                ..RowSources::default()
            },
            ..NodeLineage::default()
        }
    }

    fn destination(
        &self,
        root: &PlanNode,
        output: &OutputOverrides,
    ) -> Result<DatasetId, LineageError> {
        let mut id = if let Some(uri) = &output.uri {
            let base = self.plan.destination.as_ref();
            parse_dataset_uri(
                Some(uri),
                base.map_or("output", |spec| spec.name.as_str()),
                base.and_then(|spec| spec.namespace.as_deref()),
            )
        } else {
            self.base_destination(root, output)?
        };
        if let Some(name) = &output.name {
            id.name.clone_from(name);
        }
        if let Some(namespace) = &output.namespace {
            id.namespace.clone_from(namespace);
        }
        Ok(id)
    }

    fn base_destination(
        &self,
        root: &PlanNode,
        output: &OutputOverrides,
    ) -> Result<DatasetId, LineageError> {
        if let Some(spec) = &self.plan.destination {
            return Ok(dataset_spec(spec));
        }
        if let PlanNode::Sink {
            target_uri: Some(uri),
            ..
        } = root
        {
            return Ok(parse_polars_path(uri, "output"));
        }
        for candidates in [&self.sinks, &self.tagged_destinations] {
            let mut candidates = candidates.iter();
            let Some(id) = candidates.next() else {
                continue;
            };
            if candidates.any(|candidate| {
                (output.name.is_none() && candidate.name != id.name)
                    || (output.namespace.is_none() && candidate.namespace != id.namespace)
            }) {
                return Err(LineageError::InvalidNode {
                    node: self.plan.root,
                    reason: "multiple implicit destinations; supply a plan destination",
                });
            }
            return Ok(id.clone());
        }
        Ok(parse_dataset_uri(None, "output", None))
    }
}

/// Depth-first traversal with explicit enter/leave frames. Query and expression
/// depth can exceed the host thread's stack size.
fn postorder<Id: Copy + Ord>(
    root: Id,
    memoized: impl Fn(Id) -> bool,
    children: impl Fn(Id) -> Result<Vec<Id>, LineageError>,
    cycle: impl Fn(Id) -> LineageError,
) -> Result<Vec<Id>, LineageError> {
    enum Visit<Id> {
        Enter(Id),
        Leave(Id),
    }
    let mut stack = vec![Visit::Enter(root)];
    let mut active = BTreeSet::new();
    let mut visited = BTreeSet::new();
    let mut order = Vec::new();
    while let Some(frame) = stack.pop() {
        match frame {
            Visit::Enter(id) if memoized(id) || visited.contains(&id) => {}
            Visit::Enter(id) => {
                if !active.insert(id) {
                    return Err(cycle(id));
                }
                stack.push(Visit::Leave(id));
                stack.extend(children(id)?.into_iter().rev().map(Visit::Enter));
            }
            Visit::Leave(id) => {
                active.remove(&id);
                visited.insert(id);
                order.push(id);
            }
        }
    }
    Ok(order)
}

fn dataset_spec(spec: &DatasetSpec) -> DatasetId {
    parse_dataset_uri(spec.uri.as_deref(), &spec.name, spec.namespace.as_deref())
}

fn merge_schema<'a>(
    stored: &mut Vec<FieldSchema>,
    incoming: impl Iterator<Item = &'a FieldSchema>,
) {
    let mut positions: BTreeMap<String, usize> = stored
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name.clone(), index))
        .collect();
    for field in incoming {
        if let Some(&index) = positions.get(&field.name) {
            merge_schema(&mut stored[index].children, field.children.iter());
        } else {
            positions.insert(field.name.clone(), stored.len());
            stored.push(field.clone());
        }
    }
}

fn missing(node: NodeId, name: &str) -> LineageError {
    LineageError::MissingColumn {
        node,
        column: name.into(),
    }
}

fn project<'a>(
    columns: &mut Columns,
    id: NodeId,
    names: impl Iterator<Item = &'a str>,
) -> Result<Columns, LineageError> {
    let mut result = Columns::new();
    for name in names {
        if result.contains_key(name) {
            return Err(LineageError::AmbiguousColumn {
                node: id,
                column: name.into(),
            });
        }
        result.insert(
            name.into(),
            columns.remove(name).ok_or_else(|| missing(id, name))?,
        );
    }
    Ok(result)
}

fn union_columns(schema: &[FieldSchema], branches: &[Rc<NodeLineage>], ordered: bool) -> Columns {
    use provenance::UnionNullCounts;

    schema
        .iter()
        .map(|field| {
            let mut counts = Some([Provenance::default(), Provenance::default()]);
            let mut nulls_first = ordered;
            let mut nulls_last = ordered;
            let mut seen_null = false;
            let mut seen_non_null = false;
            let sources = branches
                .iter()
                .map(|branch| {
                    let mut column = branch.columns.get(&field.name).cloned().unwrap_or_default();
                    if column.outer_all_null {
                        seen_null = true;
                        nulls_first &= !seen_non_null;
                    } else if column.outer_non_null {
                        seen_non_null = true;
                        nulls_last &= !seen_null;
                    } else {
                        nulls_first = false;
                        nulls_last = false;
                    }
                    if let Some(total) = &mut counts {
                        let frame = branch.rows.frame_scope();
                        let rows = branch.rows.column_scope(&field.name, &frame);
                        if let Some(parts) = column.known_null_counts(rows.height()) {
                            for (count, part) in total.iter_mut().zip(parts) {
                                *count = Provenance::merge([std::mem::take(count), part]);
                            }
                        } else {
                            counts = None;
                        }
                    }
                    column = column.position_null_padding(NullPadPosition::Arbitrary);
                    column
                })
                .collect();
            let mut column = Provenance::merge_union(sources);
            column.union_null_counts = counts.map(|[nulls, non_nulls]| {
                let null_end = if nulls_first {
                    Some(NullPadPosition::Leading)
                } else if nulls_last {
                    Some(NullPadPosition::Trailing)
                } else {
                    None
                };
                Rc::new(UnionNullCounts {
                    nulls,
                    non_nulls,
                    null_end,
                })
            });
            (field.name.clone(), column)
        })
        .collect()
}

fn opaque_node(
    schema: &[FieldSchema],
    inputs: &[Rc<NodeLineage>],
    description: &str,
) -> NodeLineage {
    let inferred = format!("inferred: {description}");
    let values = Provenance::merge(
        inputs
            .iter()
            .flat_map(|branch| branch.columns.values().map(Provenance::output_value)),
    );
    let mut controls = Vec::new();
    for input in inputs {
        controls.push(input.rows.height());
        let frame = input.rows.frame_scope();
        let mut rows: Vec<_> = input
            .columns
            .iter()
            .filter(|(_, column)| !column.is_frame_constant_scalar)
            .map(|(name, _)| input.rows.column_scope(name, &frame))
            .collect();
        controls.extend(RowSources::paired_order(rows.iter().copied()));
        while let Some(scope) = rows.pop() {
            controls.extend([scope.all(), scope.ordering.clone()]);
            rows.extend(scope.column_rows.values().map(Rc::as_ref));
        }
    }
    let controls = Provenance::merge(controls);
    let column_controls = controls.clone().without_covered_row_counts(&values);
    let mut column = values
        .clone()
        .direct(Transform, &inferred, false)
        .with_control(&column_controls.indirect(None, &inferred));
    column.inferred = true;

    // Even a fixed-size input can be reordered, duplicated or removed.
    let mut rows = Provenance::merge([values, controls]).indirect(None, &inferred);
    rows.inferred = true;
    NodeLineage {
        columns: schema
            .iter()
            .map(|field| (field.name.clone(), column.clone()))
            .collect(),
        rows: RowSources {
            presence: rows.clone(),
            ordering: rows,
            ..RowSources::default()
        },
        dataset_lineage: inputs
            .iter()
            .flat_map(|input| input.dataset_lineage.iter().cloned())
            .collect(),
        ..NodeLineage::default()
    }
}
