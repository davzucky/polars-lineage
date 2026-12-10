use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::FieldSchema;
use crate::model::{
    ColumnRef, DatasetId, InputFieldDep, Transformation, TransformationSubtype, TransformationType,
};
use TransformationSubtype::{Aggregation, Identity};
use TransformationType::{Direct, Indirect};

pub(super) type Columns = BTreeMap<String, Provenance>;

#[derive(Clone, PartialEq, Eq)]
struct SingleFileOrigin {
    raw: String,
    dataset: DatasetId,
    transforms: Vec<Transformation>,
}

#[derive(Clone, Default, PartialEq, Eq)]
enum FileOrigin {
    #[default]
    None,
    Single(Rc<SingleFileOrigin>),
    Mixed,
}

// The current masking state is independent of earlier steps on the same path.
// Paths with the same source, role, and state can share their transformation history.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Path {
    source: ColumnRef,
    kind: TransformationType,
    masking: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum NullPadPosition {
    #[default]
    Trailing,
    Leading,
    Arbitrary,
    Shifted,
}

impl NullPadPosition {
    pub fn sorted(nulls_last: bool) -> Self {
        if nulls_last {
            Self::Trailing
        } else {
            Self::Leading
        }
    }
}

#[derive(Clone)]
pub(super) struct DistinctFlags {
    pub multiset: Rc<Provenance>,
    pub ordered: bool,
    pub value_set_rows: Option<Rc<Provenance>>,
}

// A nonempty sequence has value one at the specified endpoints.
#[derive(Clone, Copy, Default)]
pub(super) struct DistinctEnds {
    pub first: bool,
    pub last: bool,
}

#[derive(Clone)]
pub(super) struct UnionNullCounts {
    pub nulls: Provenance,
    pub non_nulls: Provenance,
    // Position of all-null arms when adjacent to all-non-null arms.
    pub null_end: Option<NullPadPosition>,
}

#[derive(Clone)]
pub(super) struct StructEndpoint {
    pub value: Rc<Provenance>,
    pub extracted_field: bool,
}

#[derive(Clone, Default)]
pub(super) struct Provenance {
    paths: BTreeMap<Path, Vec<Transformation>>,
    pub inferred: bool,
    // A single-file path is constant until a union combines it with another value.
    file_origin: FileOrigin,
    pub members: Option<Rc<Columns>>,
    pub element: Option<Rc<Self>>,
    pub list_elements: Option<Rc<Vec<Self>>>,
    // Signed positions across alternatives of different fixed widths.
    pub alternative_slots: Option<Rc<BTreeMap<i64, Self>>>,
    // Present only for a signed slot that can be absent on a shorter arm.
    pub slot_presence: Option<Rc<Self>>,
    // A nullable list operand nullifies the entire concatenation.
    pub concat_receiver: bool,
    pub repeat_count: Option<Rc<Self>>,
    // Endpoint provenance for a sorted struct materialized by a projection.
    pub struct_endpoint: Option<StructEndpoint>,
    // Uncertainty about the container can affect any extracted member.
    pub(super) struct_container_inferred: bool,
    // An opaque choice can contribute to any field, even one introduced later.
    pub opaque_members: Option<Rc<Self>>,
    // Some(empty) means the list length is independent of input values.
    pub list_length: Option<Rc<Self>>,
    // Number of elements in a non-null outer container.
    pub fixed_list_len: Option<usize>,
    // Bounds on a present list, and signed null padding from list.shift.
    pub min_list_len: usize,
    pub max_known_len: Option<usize>,
    pub shift_padding: i128,
    // Permutations change positions without changing the multiset.
    pub row_order: Option<Rc<Self>>,
    // Carried on deferred order provenance for a known permutation.
    pub order_identity: Option<Rc<super::expr::SortScope>>,
    // Sorting a scalar window by its partition keys restores the same sequence
    // when the only deferred order comes from assigning values to partitions.
    pub window_order_keys: Option<Rc<[(super::NodeId, String)]>>,
    pub is_window_partition_count: bool,
    // One entry per list level, outermost first.
    pub list_order: Vec<Rc<Self>>,
    // Some(empty) means the value itself cannot nullify the outer container.
    pub outer_nulls: Option<Rc<Self>>,
    // Outer joins can replace these values with nulls. Keep match controls
    // available to null-sensitive expressions and keep plain field mappings direct.
    nullability: Option<Rc<Self>>,
    // Horizontal concat appends nulls. A permutation can move them before
    // real values, but still leaves the non-null multiset unchanged.
    null_padding: Option<Rc<Self>>,
    padding_group: Option<(super::NodeId, usize)>,
    pub(super) padding_position: NullPadPosition,
    pub padding_base_non_null: bool,
    zero_padding: Option<Rc<Self>>,
    // Keep these controls visible when a source-less value is merged with
    // other values, and when a transformation exposes deferred nullability.
    exposed_nullability: Option<Rc<Self>>,
    // A scalar numeric or Boolean value known to be zero or one on every row.
    pub zero_or_one: Option<bool>,
    pub unique_values: bool,
    pub integer_bounds: Option<(i128, i128)>,
    pub distinct_flags: Option<DistinctFlags>,
    pub distinct_ends: DistinctEnds,
    // Row selection controls on the side of an outer join that retains every value.
    pub value_set_rows: Option<Rc<Provenance>>,
    // A self-sort with representation-independent ties exposes value-set endpoints.
    pub sorted_value_set: bool,
    pub union_null_counts: Option<Rc<UnionNullCounts>>,
    pub shifted_union_count: Option<Rc<Self>>,
    // The mask's row_order only affects operations that observe its positions.
    pub has_positional_null_mask: bool,
    // Shift-created validity can survive a projection even when the value changes.
    pub mask_identity: Option<Rc<super::expr::MaskIdentity>>,
    // A value sort groups nulls by count alone in this particular row order.
    pub null_mask_order: Option<Rc<super::expr::SortScope>>,
    pub positional_shift_nulls: bool,
    pub outer_non_null: bool,
    pub outer_all_null: bool,
    pub is_frame_constant_scalar: bool,
}

pub(super) struct PositionalNulls {
    mask: Rc<Provenance>,
    shift: bool,
    order: Option<Rc<super::expr::SortScope>>,
}

impl Provenance {
    pub const REPEAT_COUNT_VALIDITY: &'static str = "count nullness determines outer nullness";

    pub fn is_empty(&self) -> bool {
        self.paths.is_empty() && self.exposed_nullability.is_none() && !self.inferred
    }

    pub fn source<'a>(
        datasets: impl IntoIterator<Item = &'a DatasetId>,
        field: &str,
        step: Transformation,
    ) -> Self {
        let paths = datasets
            .into_iter()
            .map(|dataset| {
                let path = Path {
                    source: ColumnRef {
                        dataset: dataset.clone(),
                        field: field.into(),
                    },
                    kind: step.r#type,
                    masking: step.masking,
                };
                (path, vec![step.clone()])
            })
            .collect();
        Self {
            paths,
            ..Self::default()
        }
    }

    pub fn file_paths(paths: &[String], datasets: &[DatasetId]) -> Self {
        if paths.iter().all(|path| path == &paths[0]) {
            Self {
                file_origin: FileOrigin::Single(Rc::new(SingleFileOrigin {
                    raw: paths[0].clone(),
                    dataset: datasets[0].clone(),
                    transforms: Vec::new(),
                })),
                outer_non_null: true,
                ..Self::default()
            }
        } else {
            let mut value = Self::file_path_source(datasets);
            value.file_origin = FileOrigin::Mixed;
            value.outer_non_null = true;
            value
        }
    }

    fn file_path_source<'a>(datasets: impl IntoIterator<Item = &'a DatasetId>) -> Self {
        Self::source(
            datasets,
            "*",
            Transformation {
                r#type: Direct,
                subtype: Some(TransformationSubtype::Transformation),
                description: "source file path".into(),
                masking: false,
            },
        )
    }

    fn materialize_file_origin(mut self) -> Self {
        if let FileOrigin::Single(origin) = &self.file_origin {
            let mut source = Self::file_path_source([&origin.dataset]);
            for step in &origin.transforms {
                source = source.apply(
                    step.r#type,
                    step.subtype.clone(),
                    &step.description,
                    step.masking,
                );
            }
            self.file_origin = FileOrigin::Mixed;
            self = self.with_control(&source);
        }
        self
    }

    pub fn with_source_members(mut self, field: &FieldSchema) -> Self {
        if field.dtype == "Null" {
            return Self::all_null();
        }
        let children = &field.children;
        if !children.is_empty() {
            // A physical struct is a single input column. Every member reads it.
            self.members = Some(Rc::new(
                children
                    .iter()
                    .map(|field| (field.name.clone(), self.clone().with_source_members(field)))
                    .collect(),
            ));
            return self;
        }
        self.with_source_dtype(&field.dtype)
    }

    fn with_source_dtype(mut self, dtype: &str) -> Self {
        if dtype == "Null" {
            return Self::all_null();
        }
        if let Some(fields) = super::expr::display_struct_fields(dtype) {
            if let Some(fields) = fields.collect::<Option<Vec<_>>>() {
                if !fields.is_empty() {
                    self.members = Some(Rc::new(
                        fields
                            .into_iter()
                            .map(|(name, child_dtype)| {
                                (name, self.clone().with_source_dtype(child_dtype))
                            })
                            .collect(),
                    ));
                    return self;
                }
            }
        }
        if let Some(inner) = super::expr::container_inner(dtype) {
            if inner_dtype_has_struct(inner) {
                let mut elem = self.clone().with_source_dtype(inner);
                elem.outer_non_null = false;
                elem.outer_nulls = None;
                self.element = Some(Rc::new(elem));
            }
        }
        self
    }

    pub fn from_members(fields: Columns) -> Self {
        let mut value = Self::merge(fields.values().map(|field| Self {
            file_origin: FileOrigin::None,
            ..field.value_paths()
        }));
        value.members = Some(Rc::new(fields));
        value.outer_non_null = true;
        value
    }

    pub fn struct_outer_null_mask(&self) -> Option<Self> {
        if self.outer_non_null {
            return None;
        }
        let mut parts = Vec::new();
        if let Some(mask) = &self.outer_nulls {
            let m = if self.has_positional_null_mask {
                mask.as_ref().clone().observe_row_order()
            } else {
                mask.as_ref().clone()
            };
            parts.push(m);
        } else {
            parts.push(
                self.value_paths()
                    .indirect(TransformationSubtype::Conditional, "null struct"),
            );
        }
        if let Some(control) = &self.nullability {
            parts.push(control.as_ref().clone());
        }
        if let Some(control) = &self.exposed_nullability {
            parts.push(control.as_ref().clone());
        }
        let padding = self.null_padding();
        if !padding.is_empty() {
            parts.push(padding);
        }
        Some(Self::merge(parts))
    }

    pub fn apply_container_validity(mut self, receiver: &Self) -> Self {
        self.struct_container_inferred |= receiver.struct_container_inferred;
        self.inferred |= receiver.struct_container_inferred;
        self.outer_non_null = receiver.outer_non_null;
        if !receiver.outer_non_null {
            self.outer_nulls = receiver
                .outer_nulls
                .clone()
                .or_else(|| Some(Rc::new(receiver.value_paths())));
            self.has_positional_null_mask = receiver.has_positional_null_mask;
            self.positional_shift_nulls = receiver.positional_shift_nulls;
            self.null_mask_order = receiver.null_mask_order.clone();
        }
        if let Some(control) = &receiver.nullability {
            self = self.with_nullability(control);
        }
        if let Some(control) = &receiver.null_padding {
            self = self.with_padding(control, receiver.padding_position, receiver.padding_group);
            self.padding_base_non_null = receiver.padding_base_non_null;
        }
        if receiver.exposed_nullability.is_some() {
            self.outer_non_null = false;
            Self::merge_nullability(
                &mut self.exposed_nullability,
                receiver.exposed_nullability.clone(),
            );
        }
        if let Some(order) = &receiver.row_order {
            self.defer_row_order(order.as_ref().clone());
        }
        self
    }

    pub fn has_deferred_nulls(&self) -> bool {
        self.nullability.is_some()
            || self.null_padding.is_some()
            || self.exposed_nullability.is_some()
    }

    // Replace the value paths while retaining the container's deferred validity and order.
    pub fn rebuild_cast_struct(self, fields: Columns, validity: Self) -> Self {
        let members = Self::from_members(fields);
        let flat = Self::merge([members.value_paths(), validity]);
        Self {
            paths: flat.paths,
            file_origin: flat.file_origin,
            inferred: flat.inferred,
            members: members.members,
            struct_container_inferred: self.struct_container_inferred,
            row_order: self.row_order,
            nullability: self.nullability,
            exposed_nullability: self.exposed_nullability,
            null_padding: self.null_padding,
            padding_group: self.padding_group,
            padding_position: self.padding_position,
            ..Self::default()
        }
    }

    pub fn replace_container_value(mut self, flat: Self, element: Self) -> Self {
        self.paths = flat.paths;
        self.inferred = flat.inferred;
        self.file_origin = flat.file_origin;
        self.members = None;
        self.opaque_members = None;
        self.alternative_slots = None;
        self.repeat_count = None;
        self.element = Some(Rc::new(element));
        self
    }

    pub fn selected_element(&self, slot: Option<usize>, index: &Self, in_bounds: bool) -> Self {
        let element = slot
            .and_then(|i| self.list_elements.as_ref()?.get(i))
            .or(self.element.as_deref())
            .expect("selection requires known element provenance")
            .clone();
        self.select_with_outer_controls(element, index, in_bounds, true)
    }

    pub fn width_bound(&self) -> Option<usize> {
        self.fixed_list_len.or(self.max_known_len)
    }

    pub fn known_element(&self, position: i128, index: &Self) -> Option<Self> {
        if let (Some(count), Some(element)) = (&self.repeat_count, &self.element) {
            let role = format!("count determines whether element {position} exists");
            let count = count
                .as_ref()
                .clone()
                .direct_as_control(TransformationSubtype::Conditional, &role);
            let mut controls = self.selection_controls(index, false);
            // Count validity is part of slot availability. Keep any other mask
            // (for instance, an unmatched join row) attached to this container.
            for (path, steps) in &mut controls.paths {
                if !count.paths.contains_key(path) {
                    continue;
                }
                for step in steps {
                    if step.description == Self::REPEAT_COUNT_VALIDITY {
                        step.description.clone_from(&role);
                    }
                }
            }
            return Some(
                element
                    .as_ref()
                    .clone()
                    .nullable_selection(&controls.with_control(&count)),
            );
        }
        if (0..self.shift_padding).contains(&position)
            || (self.shift_padding..0).contains(&position)
        {
            let mut null = Self::all_null();
            null.slot_presence = self
                .alternative_slots
                .as_ref()
                .and_then(|s| s.get(&i64::try_from(position).ok()?))
                .and_then(|v| v.slot_presence.clone());
            return Some(null);
        }
        if let Some(width) = self.width_bound() {
            if super::expr::collection_slot(position, width).is_none() {
                return Some(Self::all_null());
            }
        }
        if let Some(slot) = i64::try_from(position)
            .ok()
            .and_then(|k| self.alternative_element(k, index))
        {
            return Some(slot);
        }
        if let Some(slot) = self
            .fixed_list_len
            .and_then(|n| super::expr::collection_slot(position, n))
        {
            if self.element.is_some() || self.list_elements.is_some() {
                return Some(self.selected_element(Some(slot), index, true));
            }
        }
        None
    }

    pub fn alternative_element(&self, key: i64, index: &Self) -> Option<Self> {
        let element = self.alternative_slots.as_ref()?.get(&key)?;
        // These slots already include width-dependent nulls from shorter arms.
        Some(if element.outer_all_null {
            Self {
                slot_presence: element.slot_presence.clone(),
                ..Self::all_null()
            }
        } else {
            self.select_with_outer_controls(element.clone(), index, true, false)
        })
    }

    pub fn selection_nulls(&self) -> Self {
        let nulls = self.outer_null_sources();
        if self.concat_receiver {
            nulls.direct_as_control(
                TransformationSubtype::Conditional,
                "null receiver nullifies concat",
            )
        } else {
            nulls
        }
    }

    fn select_with_outer_controls(
        &self,
        element: Self,
        index: &Self,
        in_bounds: bool,
        observe_length: bool,
    ) -> Self {
        let controls = self.selection_controls(index, observe_length);
        if self.outer_non_null && in_bounds {
            element.with_control(&controls)
        } else {
            element.nullable_selection(&controls)
        }
    }

    fn selection_controls(&self, index: &Self, observe_length: bool) -> Self {
        let mut controls = self.selection_nulls().with_control(index);
        if observe_length && (self.fixed_list_len.is_none() || self.list_length.is_some()) {
            controls = controls.with_control(&self.list_length().output_value());
        }
        for order in self.list_order.iter().chain(&self.row_order) {
            controls = controls.with_control(order);
        }
        controls
    }

    // A missing position nullifies the entire value, including nested fields.
    pub fn nullable_selection(mut self, controls: &Self) -> Self {
        if self.outer_all_null {
            return Self::all_null();
        }
        let nulls = self.outer_null_sources().with_control(controls);
        self.map_members(|field| field.nullable_selection(controls));
        self.list_length = self
            .list_length
            .map(|length| Rc::new((*length).clone().with_control(controls)));
        self.element = self
            .element
            .map(|element| Rc::new((*element).clone().nullable_selection(controls)));
        if let Some(slots) = &mut self.alternative_slots {
            for slot in Rc::make_mut(slots).values_mut() {
                *slot = std::mem::take(slot).nullable_selection(controls);
            }
        }
        if let Some(slots) = &mut self.list_elements {
            for slot in Rc::make_mut(slots) {
                *slot = std::mem::take(slot).nullable_selection(controls);
            }
        }
        self.with_value_control(controls.clone().without_covered_row_counts(&self));
        self.invalidate_positional_nulls();
        self.outer_non_null = false;
        self.outer_nulls = Some(Rc::new(nulls));
        self
    }

    pub fn value_paths(&self) -> Self {
        Self {
            paths: self.paths.clone(),
            inferred: self.inferred,
            file_origin: self.file_origin.clone(),
            ..Self::default()
        }
    }

    pub fn output_value(&self) -> Self {
        let (mut value, member_nulls) = self.clone().observe_row_order().flatten_value();
        let exposed = value.exposed_nullability.take();
        let padding = value.null_padding.take();
        let zeros = value.zero_padding.take();
        Self::merge(
            [value, member_nulls]
                .into_iter()
                .chain(exposed.as_deref().cloned())
                .chain(padding.as_deref().cloned())
                .chain(zeros.as_deref().cloned()),
        )
    }

    pub fn observe_row_order(mut self) -> Self {
        self.window_order_keys = None;
        if let Some(order) = self.row_order.take() {
            self.with_value_control(order.as_ref().clone());
        }
        self
    }

    pub fn without_row_order(mut self) -> Self {
        self.window_order_keys = None;
        self.row_order = None;
        self
    }

    pub fn clear_local_row_order(&mut self) {
        self.window_order_keys = None;
        self.row_order = None;
        if !self.has_positional_null_mask {
            if let Some(mask) = &mut self.outer_nulls {
                Rc::make_mut(mask).row_order = None;
            }
        }
    }

    pub fn clear_row_order(&mut self) {
        self.clear_local_row_order();
        if let Some(members) = &mut self.members {
            for member in Rc::make_mut(members).values_mut() {
                member.clear_row_order();
            }
        }
        if let Some(member) = &mut self.opaque_members {
            Rc::make_mut(member).clear_row_order();
        }
    }

    pub fn defer_row_order(&mut self, order: Provenance) {
        let order = Some(Rc::new(order));
        Self::merge_nullability(&mut self.row_order, order.clone());
        if let Some(mask) = &mut self.outer_nulls {
            Self::merge_nullability(&mut Rc::make_mut(mask).row_order, order);
        }
    }

    pub fn reverse_fixed_list(mut self) -> Self {
        if let Some(slots) = &mut self.list_elements {
            Rc::make_mut(slots).reverse();
        }
        if let Some(slots) = self.alternative_slots.take() {
            self.alternative_slots = Some(Rc::new(
                Rc::unwrap_or_clone(slots)
                    .into_iter()
                    .map(|(k, v)| (-1 - k, v))
                    .collect(),
            ));
        }
        self.shift_padding = self.shift_padding.saturating_neg();
        self.renew_list_order();
        self.project_value("ListFunction.Reverse")
    }

    pub fn renew_list_order(&mut self) {
        for order in &mut self.list_order {
            let mut renewed = order.as_ref().clone();
            renewed.order_identity = None;
            *order = Rc::new(renewed);
        }
    }

    pub fn observe_list_order(mut self) -> Self {
        for order in std::mem::take(&mut self.list_order) {
            self.with_value_control(order.as_ref().clone());
        }
        self
    }

    fn flatten_value(mut self) -> (Self, Self) {
        self = self.observe_list_order();
        if self.members.is_none() && self.list_length.is_none() {
            return (self, Self::default());
        }
        let mut fields = vec![&self];
        let mut lengths = Vec::new();
        let mut member_nulls = Vec::new();
        while let Some(field) = fields.pop() {
            if !std::ptr::eq(field, &self) {
                lengths.extend(field.row_order.as_deref().cloned());
                lengths.extend(field.list_order.iter().map(|order| order.as_ref().clone()));
                member_nulls.extend(field.nullability.as_deref().cloned());
                member_nulls.extend(field.null_padding.as_deref().cloned());
                member_nulls.extend(field.zero_padding.as_deref().cloned());
                member_nulls.extend(field.exposed_nullability.as_deref().cloned());
            }
            if let Some(length) = &field.list_length {
                lengths.push(
                    length
                        .as_ref()
                        .clone()
                        .direct_as_control(None, "list length"),
                );
            }
            if let Some(members) = &field.members {
                fields.extend(members.values());
            }
        }
        self.flatten_members();
        self.list_length = None;
        (
            Self::merge(std::iter::once(self).chain(lengths)),
            Self::merge(member_nulls),
        )
    }

    fn flatten_members(&mut self) {
        let Some(members) = self.members.take() else {
            return;
        };
        let opaque = self.opaque_members.take();
        let mut pending: Vec<_> = members.values().chain(opaque.as_deref()).collect();
        let mut controls = Vec::new();
        while let Some(field) = pending.pop() {
            controls.extend(field.positional_null_order().cloned());
            if field.file_origin != FileOrigin::None {
                controls.push(Self {
                    file_origin: field.file_origin.clone(),
                    ..Self::default()
                });
            }
            if let Some(members) = &field.members {
                pending.extend(members.values());
            }
            pending.extend(field.opaque_members.as_deref());
        }
        if !controls.is_empty() {
            self.with_value_control(Self::merge(controls));
        }
    }

    pub fn dependencies(&self) -> Vec<InputFieldDep> {
        let mut deps: Vec<_> = self
            .paths
            .iter()
            .map(|(path, steps)| InputFieldDep {
                dataset: path.source.dataset.clone(),
                field: path.source.field.clone(),
                transformations: steps.clone(),
            })
            .collect();
        normalize(&mut deps);
        deps
    }

    pub fn has_identity(&self) -> bool {
        self.paths
            .values()
            .flatten()
            .any(|step| step.r#type == Direct && step.subtype == Some(Identity))
    }

    pub fn without_covered_row_counts(mut self, values: &Self) -> Self {
        let value_datasets: BTreeSet<_> = values
            .paths
            .keys()
            .filter(|path| path.kind == Direct)
            .map(|path| &path.source.dataset)
            .collect();
        self.paths.retain(|path, steps| {
            if path.kind == Direct && path.source.field == "*" {
                return !value_datasets.contains(&path.source.dataset);
            }
            // A predicate inside the operand is already an indirect dependency.
            !values
                .paths
                .get(path)
                .is_some_and(|existing| steps.iter().all(|step| existing.contains(step)))
        });
        self
    }

    pub fn merge(parts: impl IntoIterator<Item = Self>) -> Self {
        Self::merge_values(parts, false)
    }

    fn merge_values(parts: impl IntoIterator<Item = Self>, union: bool) -> Self {
        let mut result = Self::default();
        for mut part in parts {
            part.materialize_positional_null_order();
            match (&mut result.file_origin, &part.file_origin) {
                (_, FileOrigin::None) => {}
                (state @ FileOrigin::None, origin) => *state = origin.clone(),
                (FileOrigin::Mixed, _) => part = part.materialize_file_origin(),
                (_, FileOrigin::Mixed) => result = result.materialize_file_origin(),
                (FileOrigin::Single(previous), FileOrigin::Single(origin))
                    if previous.raw == origin.raw && previous.dataset == origin.dataset =>
                {
                    if previous.transforms != origin.transforms {
                        let previous = Rc::make_mut(previous);
                        append_steps(&mut previous.transforms, origin.transforms.iter().cloned());
                    }
                }
                (FileOrigin::Single(_), FileOrigin::Single(_)) => {
                    result = result.materialize_file_origin();
                    part = part.materialize_file_origin();
                }
            }
            result.members = result.merge_members(&part, union);
            result.struct_container_inferred |= part.struct_container_inferred;
            if result.members.is_some() {
                Self::merge_nullability(&mut result.opaque_members, part.opaque_members);
            } else {
                result.opaque_members = None;
            }
            Self::merge_nullability(&mut result.row_order, part.row_order);
            for (level, order) in part.list_order.into_iter().enumerate() {
                if let Some(existing) = result.list_order.get_mut(level) {
                    if !Rc::ptr_eq(existing, &order) {
                        *existing = Rc::new(Self::merge([
                            existing.as_ref().clone(),
                            order.as_ref().clone(),
                        ]));
                    }
                } else {
                    result.list_order.push(order);
                }
            }
            Self::merge_nullability(&mut result.nullability, part.nullability);
            if let Some(padding) = part.null_padding {
                result.add_null_padding(&padding, part.padding_position, part.padding_group);
            }
            Self::merge_nullability(&mut result.zero_padding, part.zero_padding);
            Self::merge_nullability(&mut result.exposed_nullability, part.exposed_nullability);
            for (path, steps) in part.paths {
                append_steps(result.paths.entry(path).or_default(), steps);
            }
            result.inferred |= part.inferred;
        }
        // Resolving a member origin can add paths that were absent on both containers.
        if let Some(members) = &result.members {
            for field in members.values() {
                result.inferred |= field.inferred;
                for (path, steps) in &field.paths {
                    append_steps(
                        result.paths.entry(path.clone()).or_default(),
                        steps.iter().cloned(),
                    );
                }
            }
        }
        result
    }

    pub fn merge_union(sources: Vec<Self>) -> Self {
        Self::merge_value_choices(sources, true)
    }

    // A value chosen from several inputs can take its length from any choice.
    pub fn merge_choices(parts: impl IntoIterator<Item = Self>) -> Self {
        Self::merge_value_choices(parts.into_iter().collect(), false)
    }

    fn merge_value_choices(mut parts: Vec<Self>, union: bool) -> Self {
        if union
            && parts.first().is_some_and(|first| {
                parts
                    .iter()
                    .any(|part| part.file_origin != first.file_origin)
            })
        {
            for part in &mut parts {
                *part = std::mem::take(part).materialize_file_origin();
            }
        }
        let length = Self::combine_list_length(&parts);
        let width = parts
            .first()
            .and_then(|first| first.fixed_list_len)
            .filter(|&width| parts.iter().all(|part| part.fixed_list_len == Some(width)));
        let outer_nulls = parts
            .iter()
            .any(|part| part.outer_nulls.is_some() || (!union && part.members.is_some()))
            .then(|| Self::merge(parts.iter().map(Self::outer_null_sources)));
        if parts.iter().any(|part| part.members.is_some()) {
            for part in &mut parts {
                if part.members.is_none() {
                    let mut fallback = part.clone();
                    // A valid container may hold a null member.
                    fallback.outer_non_null = false;
                    fallback.inferred |= !part.is_empty() || part.nullability.is_some();
                    part.struct_container_inferred |= fallback.inferred;
                    part.opaque_members = Some(Rc::new(fallback));
                    part.members = Some(Rc::new(Columns::new()));
                }
            }
        }
        let constant = parts
            .first()
            .and_then(|part| part.zero_or_one)
            .filter(|&constant| parts.iter().all(|part| part.zero_or_one == Some(constant)));
        let outer_non_null = !parts.is_empty() && parts.iter().all(|part| part.outer_non_null);
        let outer_all_null = !parts.is_empty() && parts.iter().all(|part| part.outer_all_null);
        // A branch can contribute a different element sequence even when it
        // has no order dependencies of its own.
        let common_order = parts.first().is_none_or(|first| {
            parts.iter().all(|part| {
                part.list_order.len() == first.list_order.len()
                    && part
                        .list_order
                        .iter()
                        .zip(&first.list_order)
                        .all(|(a, b)| Rc::ptr_eq(a, b))
            })
        });
        // Each non-null alternative contributes a value at the same position
        // when all alternatives have fixed slots of the same width.
        let slots = width.and_then(|width| {
            parts
                .iter()
                .all(|part| {
                    part.list_elements
                        .as_ref()
                        .is_some_and(|slots| slots.len() == width)
                })
                .then(|| {
                    Rc::new(
                        (0..width)
                            .map(|i| {
                                Self::merge_choices(parts.iter().map(|part| {
                                    part.selected_element(Some(i), &Self::default(), true)
                                }))
                            })
                            .collect(),
                    )
                })
        });
        // Signed slots cover [-max_width, max_width), including nulls from shorter arms.
        let max_width = |p: &Self| {
            p.alternative_slots
                .as_ref()
                .and_then(|s| {
                    p.width_bound().filter(|n| {
                        *n <= super::expr::MAX_COLLECTION_SLOTS
                            && s.len() == 2 * n
                            && s.keys().all(|k| (-(*n as i64)..*n as i64).contains(k))
                    })
                })
                .or_else(|| {
                    p.list_elements
                        .as_ref()
                        .map(|s| s.len())
                        .filter(|n| Some(*n) == p.fixed_list_len)
                })
        };
        let bound = parts
            .iter()
            .filter(|p| !p.outer_all_null)
            .try_fold(0, |max, p| Some(max.max(p.width_bound()?)));
        let minimum = parts
            .iter()
            .filter(|p| !p.outer_all_null)
            .map(|p| p.fixed_list_len.unwrap_or(p.min_list_len))
            .min()
            .unwrap_or(0);
        let alternatives = if width.is_none()
            && !parts.is_empty()
            && parts.iter().all(|p| max_width(p).is_some())
        {
            let max = parts.iter().filter_map(max_width).max().unwrap_or(0) as i64;
            Some(Rc::new(
                (-max..max)
                    .map(|k| {
                        let choices = parts.iter().map(|p| {
                            if p.alternative_slots.is_some() {
                                return p
                                    .alternative_element(k, &Self::default())
                                    .unwrap_or_else(Self::all_null);
                            }
                            let len = p.fixed_list_len.unwrap() as i64;
                            let i = if k < 0 { len + k } else { k };
                            if (0..len).contains(&i) {
                                p.selected_element(Some(i as usize), &Self::default(), true)
                            } else {
                                Self::all_null()
                            }
                        });
                        let mut slot = Self::merge_choices(choices);
                        let uncertain = parts.iter().any(|p| {
                            p.fixed_list_len.map_or_else(
                                || {
                                    p.alternative_slots
                                        .as_ref()
                                        .and_then(|s| s.get(&k))
                                        .is_none_or(|s| s.slot_presence.is_some())
                                },
                                |n| super::expr::collection_slot(k.into(), n).is_none(),
                            )
                        });
                        if uncertain {
                            slot.slot_presence =
                                Some(Rc::new(Self::merge(parts.iter().map(|p| p.list_length()))));
                        }
                        (k, slot)
                    })
                    .collect(),
            ))
        } else {
            None
        };
        let element = slots
            .as_ref()
            .and_then(|slots: &Rc<Vec<Self>>| match slots.as_slice() {
                [] => None,
                [only] => Some(Rc::new(only.clone())),
                slots => Some(Rc::new(Self::merge_choices(slots.iter().cloned()))),
            });
        let element = element.or_else(|| {
            let has_non_empty = parts
                .iter()
                .any(|p| !p.outer_all_null && p.fixed_list_len != Some(0));
            let mut present = parts
                .iter()
                .filter(|p| !p.outer_all_null && (!has_non_empty || p.fixed_list_len != Some(0)));
            let first = present.next()?.element.as_deref()?.clone();
            let others = present
                .map(|p| p.element.as_deref().cloned())
                .collect::<Option<Vec<_>>>()?;
            Some(Rc::new(if others.is_empty() {
                first
            } else {
                Self::merge_choices(std::iter::once(first).chain(others))
            }))
        });
        let mut value = Self::merge_values(parts, union).with_list_length(length);
        value.alternative_slots = alternatives;
        value.list_elements = slots;
        value.element = element;
        if !common_order {
            value.renew_list_order();
        }
        value.zero_or_one = constant;
        value.outer_non_null = outer_non_null;
        value.outer_all_null = outer_all_null;
        value.fixed_list_len = width;
        value.max_known_len = bound;
        value.min_list_len = minimum;
        value.outer_nulls = outer_nulls.map(Rc::new);
        value
    }

    pub fn combine_list_length(parts: &[Self]) -> Option<Self> {
        parts
            .iter()
            .any(|part| part.list_length.is_some())
            .then(|| Self::merge(parts.iter().map(Self::list_length)))
    }

    pub fn list_length(&self) -> Self {
        if let Some(length) = &self.list_length {
            let mut length = length.as_ref().clone();
            Self::merge_nullability(&mut length.nullability, self.nullability.clone());
            if let Some(padding) = &self.null_padding {
                length.add_null_padding(padding, self.padding_position, self.padding_group);
            }
            Self::merge_nullability(
                &mut length.exposed_nullability,
                self.exposed_nullability.clone(),
            );
            length
        } else {
            let mut value = self.clone();
            value.list_order.clear();
            value
        }
    }

    pub fn with_list_length(mut self, length: Option<Self>) -> Self {
        self.list_length = length.map(Rc::new);
        self
    }

    pub fn without_list_length(mut self) -> Self {
        if let Some(length) = self.list_length.take() {
            // Length controls may also determine which elements are present.
            self = self.with_control(&length);
        }
        self.fixed_list_len = None;
        self.max_known_len = None;
        self.min_list_len = 0;
        self.shift_padding = 0;
        self
    }

    pub fn into_list_value_with_deferred_order(mut self) -> Self {
        let order = std::mem::take(&mut self.list_order);
        let mut value = self.into_list_value();
        value.list_order = order;
        value
    }

    pub fn into_list_value(mut self) -> Self {
        self = self.observe_list_order();
        if self.members.is_some() {
            let (value, member_nulls) = self.flatten_value();
            return value.with_control(&member_nulls);
        }
        match self.list_length.take() {
            Some(length) => Self::merge([self, length.as_ref().clone()]),
            None => self,
        }
    }

    fn merge_members(&self, other: &Self, union: bool) -> Option<Rc<Columns>> {
        let (left, right) = match (&self.members, &other.members) {
            (Some(left), Some(right)) => (left, right),
            (None, _) if self.is_empty() => return other.members.clone(),
            (_, None) if other.is_empty() => return self.members.clone(),
            _ => return None,
        };
        if Rc::ptr_eq(left, right)
            && self.opaque_members.is_none()
            && other.opaque_members.is_none()
        {
            return Some(Rc::clone(left));
        }
        let names: BTreeSet<_> = left.keys().chain(right.keys()).collect();
        Some(Rc::new(
            names
                .into_iter()
                .map(|name| {
                    let value = Self::merge_value_choices(
                        vec![
                            self.member_choice(left, name),
                            other.member_choice(right, name),
                        ],
                        union,
                    );
                    (name.clone(), value)
                })
                .collect(),
        ))
    }

    fn member_choice(&self, fields: &Columns, name: &str) -> Self {
        fields
            .get(name)
            .or(self.opaque_members.as_deref())
            .cloned()
            .unwrap_or_else(|| Self {
                inferred: true,
                ..Self::default()
            })
    }

    pub fn direct(self, subtype: TransformationSubtype, desc: &str, masking: bool) -> Self {
        self.apply(Direct, Some(subtype), desc, masking)
    }

    // Reclassify value suppliers while retaining existing control histories.
    pub fn direct_as_control(
        mut self,
        subtype: impl Into<Option<TransformationSubtype>>,
        desc: &str,
    ) -> Self {
        let mut prior = Self::default();
        self.paths.retain(|path, steps| {
            if path.kind == Indirect {
                prior.paths.insert(path.clone(), steps.clone());
                false
            } else {
                true
            }
        });
        Self::merge([self.indirect(subtype, desc), prior])
    }

    pub fn indirect(self, subtype: impl Into<Option<TransformationSubtype>>, desc: &str) -> Self {
        self.into_list_value()
            .observe_nulls()
            .apply(Indirect, subtype.into(), desc, false)
    }

    pub fn mark_inferred(&mut self) {
        self.inferred = true;
        self.struct_container_inferred = true;
        if let Some(members) = &mut self.members {
            for member in Rc::make_mut(members).values_mut() {
                member.mark_inferred();
            }
        }
        if let Some(member) = &mut self.opaque_members {
            Rc::make_mut(member).mark_inferred();
        }
        if let Some(element) = &mut self.element {
            Rc::make_mut(element).mark_inferred();
        }
    }

    pub fn struct_field(&self, name: &str, description: &str) -> Self {
        let mut value = self
            .members
            .as_ref()
            .and_then(|fields| fields.get(name))
            .or(self.opaque_members.as_deref())
            .cloned()
            .unwrap_or_else(|| Self {
                inferred: !self.is_empty(),
                members: None,
                opaque_members: None,
                list_length: None,
                outer_non_null: false,
                ..self.clone().into_list_value()
            })
            .project_value(description);
        // Making the container null cannot change a member that is already null.
        if value.outer_all_null && value.is_empty() {
            return value;
        }
        if let Some(order) = &self.row_order {
            value.defer_row_order(order.as_ref().clone());
        }
        if let Some(control) = &self.nullability {
            value = value.with_nullability(control);
        }
        if let Some(control) = &self.null_padding {
            value = value.with_padding(control, self.padding_position, self.padding_group);
        }
        if self.exposed_nullability.is_some() {
            value.outer_non_null = false;
            Self::merge_nullability(
                &mut value.exposed_nullability,
                self.exposed_nullability.clone(),
            );
        }
        value.inferred |= self.struct_container_inferred;
        value.struct_container_inferred |= self.struct_container_inferred;
        value.outer_non_null &= self.outer_non_null;
        value
    }

    fn merge_nullability(target: &mut Option<Rc<Self>>, control: Option<Rc<Self>>) {
        if let Some(control) = control {
            *target = Some(match target.take() {
                Some(previous) if !Rc::ptr_eq(&previous, &control) => Rc::new(Self::merge([
                    previous.as_ref().clone(),
                    control.as_ref().clone(),
                ])),
                _ => control,
            });
        }
    }

    pub fn with_nullability(mut self, control: &Rc<Self>) -> Self {
        self.is_frame_constant_scalar = false;
        self.zero_or_one = None;
        self.clear_multiset_facts();
        self.invalidate_positional_nulls();
        self.padding_base_non_null = false;
        if self.outer_non_null {
            self.outer_nulls = Some(Rc::new(Self::default()));
        }
        self.outer_non_null = false;
        if !control.is_empty() {
            let target = if self.paths.is_empty() {
                &mut self.exposed_nullability
            } else {
                &mut self.nullability
            };
            Self::merge_nullability(target, Some(Rc::clone(control)));
        }
        self
    }

    fn add_null_padding(
        &mut self,
        control: &Rc<Self>,
        position: NullPadPosition,
        group: Option<(super::NodeId, usize)>,
    ) {
        self.padding_group = if self.null_padding.is_none() || self.padding_group == group {
            group
        } else {
            None
        };
        self.padding_position = if position == NullPadPosition::Shifted
            || (self.null_padding.is_some() && self.padding_position == NullPadPosition::Shifted)
        {
            NullPadPosition::Shifted
        } else if self.null_padding.is_some() && self.padding_position != position {
            NullPadPosition::Arbitrary
        } else {
            position
        };
        Self::merge_nullability(&mut self.null_padding, Some(Rc::clone(control)));
    }

    pub fn with_padding(
        mut self,
        control: &Rc<Self>,
        position: NullPadPosition,
        group: Option<(super::NodeId, usize)>,
    ) -> Self {
        self.map_members(|field| field.with_padding(control, position, group));
        self.is_frame_constant_scalar = false;
        self.zero_or_one = None;
        self.clear_multiset_facts();
        self.invalidate_positional_nulls();
        self.padding_base_non_null |= self.outer_non_null;
        if self.outer_non_null {
            self.outer_nulls = Some(Rc::new(Self::default()));
        }
        self.outer_non_null = false;
        self.add_null_padding(control, position, group);
        self
    }

    pub fn expose_null_padding(mut self) -> Self {
        Self::merge_nullability(&mut self.exposed_nullability, self.null_padding.take());
        self.map_members(Self::expose_null_padding);
        self
    }

    pub fn promote_null_padding(mut self) -> Self {
        // Misaligned padding can change which non-null values participate.
        let controls = self.null_padding();
        self = self.with_control(&controls);
        self.discard_null_padding()
    }

    pub fn without_null_padding(mut self) -> Self {
        if self.padding_position == NullPadPosition::Shifted {
            return self.expose_null_padding();
        }
        self.null_padding = None;
        self.map_members(Self::without_null_padding);
        self
    }

    pub fn discard_null_padding(mut self) -> Self {
        self.null_padding = None;
        self.map_members(Self::discard_null_padding);
        self
    }

    pub fn without_padding_at(mut self, position: NullPadPosition) -> Self {
        if self.padding_position == position {
            self.null_padding = None;
        }
        self.map_members(|field| field.without_padding_at(position));
        self
    }

    pub fn position_null_padding(mut self, position: NullPadPosition) -> Self {
        if self.padding_position == NullPadPosition::Shifted {
            self = self.expose_null_padding();
        }
        self.padding_position = position;
        // Placing the outer struct's nulls does not sort each member's nulls.
        self.map_members(|field| field.position_null_padding(NullPadPosition::Arbitrary));
        self
    }

    pub fn reverse_null_padding(mut self) -> Self {
        self.padding_position = match self.padding_position {
            NullPadPosition::Trailing => NullPadPosition::Leading,
            NullPadPosition::Leading => NullPadPosition::Trailing,
            other => other,
        };
        self.map_members(Self::reverse_null_padding);
        self
    }

    pub fn has_null_padding(&self) -> bool {
        self.null_padding.is_some()
    }

    pub fn padding_is_only_null_source(&self) -> bool {
        self.padding_base_non_null
            && self.has_null_padding()
            && self.padding_position != NullPadPosition::Shifted
            && self.nullability.is_none()
            && self.exposed_nullability.is_none()
    }

    pub fn shares_null_padding(&self, other: &Self) -> bool {
        self.null_padding
            .as_ref()
            .zip(other.null_padding.as_ref())
            .is_some_and(|(a, b)| Rc::ptr_eq(a, b))
    }

    pub fn shares_padding_group(&self, other: &Self) -> bool {
        self.has_null_padding()
            && other.has_null_padding()
            && self.padding_group.is_some()
            && self.padding_group == other.padding_group
    }

    pub fn without_filtered_padding(mut self) -> Self {
        if self.padding_position == NullPadPosition::Shifted {
            return self.expose_null_padding();
        }
        self.set_outer_non_null(self.outer_non_null || self.padding_is_only_null_source());
        self.null_padding = None;
        if let Some(group) = self.padding_group.take() {
            let position = self.padding_position;
            self.map_members(|field| {
                if field.padding_group == Some(group) && field.padding_position == position {
                    field.without_filtered_padding()
                } else {
                    field
                }
            });
        }
        self
    }

    pub fn null_padding(&self) -> Self {
        self.null_padding.as_deref().cloned().unwrap_or_default()
    }

    pub fn sliced_padding(&self, offset: Option<i128>) -> Self {
        match (offset, self.padding_position) {
            (Some(n), NullPadPosition::Trailing) if n >= 0 => Self::default(),
            (Some(n), NullPadPosition::Leading) if n < 0 => Self::default(),
            _ => self.null_padding(),
        }
    }

    pub fn zero_padding(&self) -> Self {
        self.zero_padding.as_deref().cloned().unwrap_or_default()
    }

    pub fn with_zero_padding(mut self, operand: &Self) -> Self {
        if operand.padding_position != NullPadPosition::Shifted {
            Self::merge_nullability(&mut self.zero_padding, operand.null_padding.clone());
        }
        self
    }

    pub fn without_zero_padding(mut self) -> Self {
        self.zero_padding = None;
        self
    }

    pub fn expose_zero_padding(mut self) -> Self {
        let control = self.zero_padding.take();
        self.map_members(Self::expose_zero_padding);
        if let Some(control) = control {
            self = self.with_control(&control);
        }
        self
    }

    pub fn explode_width(
        &self,
        preserves_rows: bool,
        options: Option<(bool, bool)>,
    ) -> Option<usize> {
        let width = self.fixed_list_len?;
        let (empty_as_null, keep_nulls) = options
            .or(preserves_rows.then_some((true, true)))
            .or_else(|| (width > 0 && self.outer_non_null).then_some((false, false)))?;
        let width = if width == 0 {
            usize::from(empty_as_null)
        } else {
            width
        };
        (self.outer_non_null || width == usize::from(keep_nulls)).then_some(width)
    }

    pub fn with_element_shape(mut self, element: &Self) -> Self {
        self.invalidate_positional_nulls();
        self.fixed_list_len = element.fixed_list_len;
        self.max_known_len = element.max_known_len;
        self.min_list_len = element.min_list_len;
        self.shift_padding = element.shift_padding;
        self.list_length = element.list_length.clone();
        self.outer_non_null = element.outer_non_null;
        self.outer_all_null = element.outer_all_null;
        self.outer_nulls = element.outer_nulls.clone();
        self.has_positional_null_mask = element.has_positional_null_mask;
        self.null_mask_order = element.null_mask_order.clone();
        self
    }

    pub fn explode(mut self) -> Self {
        self.list_length = None;
        self.fixed_list_len = None;
        self.max_known_len = None;
        self.min_list_len = 0;
        self.shift_padding = 0;
        if !self.list_order.is_empty() {
            let order = self.list_order.remove(0);
            self.defer_row_order(order.as_ref().clone());
        }
        // The outer container's null mask does not describe its elements.
        self.outer_non_null = false;
        self.outer_all_null = false;
        self.invalidate_positional_nulls();
        self.outer_nulls = None;
        self.observe_nulls()
            .transform_values(TransformationSubtype::Transformation, "explode")
    }

    pub fn members_cover_emptiness(&self, rows: &Self) -> bool {
        let Some(fields) = &self.members else {
            return false;
        };
        if self.opaque_members.is_some() || self.list_length.is_some() {
            return false;
        }
        let mut pending: Vec<_> = fields.values().collect();
        while let Some(field) = pending.pop() {
            // Preserve emptiness for computed fields with an independent value,
            // shape or validity, such as a constant in a constructed struct.
            if field.outer_non_null
                || field.outer_all_null
                || field.outer_nulls.is_some()
                || field.list_length.is_some()
                || field.opaque_members.is_some()
                || !rows.clone().without_covered_row_counts(field).is_empty()
            {
                return false;
            }
            if let Some(fields) = &field.members {
                pending.extend(fields.values());
            }
        }
        true
    }

    pub fn with_empty_reduction(mut self, control: &Rc<Self>) -> Self {
        self.map_members(|field| field.with_nullability(control));
        self.outer_non_null = false;
        self.list_length = self
            .list_length
            .map(|length| Rc::new(length.as_ref().clone().with_control(control)));
        self
    }

    fn map_members(&mut self, transform: impl Fn(Self) -> Self) {
        if let Some(fields) = self.members.take() {
            self.members = Some(Rc::new(
                fields
                    .iter()
                    .map(|(name, field)| (name.clone(), transform(field.clone())))
                    .collect(),
            ));
        }
        if let Some(opaque) = self.opaque_members.take() {
            self.opaque_members = Some(Rc::new(transform(opaque.as_ref().clone())));
        }
    }

    pub fn set_outer_non_null(&mut self, non_null: bool) {
        self.outer_non_null = non_null;
        self.outer_all_null &= !non_null;
    }

    pub fn with_non_null_outer(mut self) -> Self {
        self.set_outer_non_null(true);
        self
    }

    pub fn invalidate_positional_nulls(&mut self) {
        self.null_mask_order = None;
        self.mask_identity = None;
        if self.has_positional_null_mask {
            self.materialize_positional_null_order();
            self.has_positional_null_mask = false;
            self.positional_shift_nulls = false;
            self.outer_nulls = None;
        }
    }

    fn positional_null_order(&self) -> Option<&Self> {
        self.has_positional_null_mask
            .then(|| self.outer_nulls.as_deref()?.row_order.as_deref())
            .flatten()
    }

    fn materialize_positional_null_order(&mut self) {
        if let Some(order) = self.positional_null_order().cloned() {
            Rc::make_mut(self.outer_nulls.as_mut().unwrap()).row_order = None;
            self.with_value_control(order);
        }
    }

    pub fn take_positional_nulls(&mut self) -> Option<PositionalNulls> {
        if self.has_positional_null_mask {
            self.has_positional_null_mask = false;
            let shift = std::mem::take(&mut self.positional_shift_nulls);
            let order = self.null_mask_order.take();
            return self
                .outer_nulls
                .take()
                .map(|mask| PositionalNulls { mask, shift, order });
        }
        None
    }

    pub fn restore_positional_nulls(&mut self, nulls: Option<PositionalNulls>) {
        if let Some(nulls) = nulls {
            self.outer_nulls = Some(nulls.mask);
            self.has_positional_null_mask = true;
            self.positional_shift_nulls = nulls.shift;
            self.null_mask_order = nulls.order;
        }
    }

    pub fn forget_multiset_order(&mut self) {
        self.distinct_ends = DistinctEnds::default();
        if let Some(counts) = &mut self.union_null_counts {
            Rc::make_mut(counts).null_end = None;
        }
    }

    pub fn clear_multiset_facts(&mut self) {
        self.distinct_ends = DistinctEnds::default();
        self.distinct_flags = None;
        self.value_set_rows = None;
        self.sorted_value_set = false;
        self.union_null_counts = None;
        self.shifted_union_count = None;
    }

    pub fn known_null_counts(&self, height: Self) -> Option<[Self; 2]> {
        if let Some(counts) = &self.union_null_counts {
            Some([counts.nulls.clone(), counts.non_nulls.clone()])
        } else if self.outer_all_null {
            Some([height, Self::default()])
        } else if self.outer_non_null {
            Some([Self::default(), height])
        } else {
            None
        }
    }

    pub fn all_null() -> Self {
        Self {
            outer_all_null: true,
            ..Self::default()
        }
    }

    pub fn outer_null_sources(&self) -> Self {
        let mut nulls = self.deferred_outer_null_sources();
        if self.has_positional_null_mask {
            nulls = nulls.observe_row_order();
        }
        nulls
    }

    pub fn deferred_outer_null_sources(&self) -> Self {
        let inferred = if self.members.is_some() {
            self.struct_container_inferred
        } else {
            self.inferred
        };
        if self.outer_non_null || self.outer_all_null {
            return Self {
                inferred,
                ..Self::default()
            };
        }
        let mut value = self
            .outer_nulls
            .as_deref()
            .cloned()
            .unwrap_or_else(|| Self {
                row_order: self.row_order.clone(),
                ..self.value_paths()
            });
        value.inferred |= inferred;
        value.nullability = self.nullability.clone();
        value.null_padding = self.null_padding.clone();
        value.padding_position = self.padding_position;
        value.exposed_nullability = self.exposed_nullability.clone();
        value.observe_nulls()
    }

    pub fn with_aggregated_null_paths(mut self, value: &Self) -> Self {
        let mut replacements = BTreeMap::new();
        for (path, steps) in &value.paths {
            if path.kind == Direct
                && steps.iter().any(|step| {
                    matches!(
                        step.subtype,
                        Some(Aggregation | TransformationSubtype::Transformation)
                    )
                })
            {
                let unmasked = Path {
                    source: path.source.clone(),
                    kind: Direct,
                    masking: false,
                };
                if let Some(receiver_steps) = self.paths.get(&unmasked).filter(|receiver_steps| {
                    path.masking
                        || receiver_steps
                            .iter()
                            .all(|step| step.subtype == Some(Identity))
                }) {
                    // Keep earlier transformations, but extend only the aggregated path.
                    let mut steps = steps.clone();
                    steps.extend(
                        receiver_steps
                            .iter()
                            .filter(|step| step.subtype != Some(Identity))
                            .cloned(),
                    );
                    replacements.insert(path.clone(), (unmasked, steps));
                }
            }
        }
        for (unmasked, _) in replacements.values() {
            self.paths.remove(unmasked);
        }
        for (path, (_, steps)) in replacements {
            append_steps(self.paths.entry(path).or_default(), steps);
        }
        self
    }

    pub fn covers_provenance(&self, other: &Self) -> bool {
        if (other.inferred && !self.inferred)
            || (other.file_origin != FileOrigin::None && self.file_origin != other.file_origin)
            || other.nullability.is_some()
            || other.exposed_nullability.is_some()
            || other.null_padding.is_some()
            || other.zero_padding.is_some()
        {
            return false;
        }
        other.paths.keys().all(|path| match path.kind {
            Direct => self
                .paths
                .keys()
                .any(|existing| existing.kind == Direct && existing.source == path.source),
            Indirect => self.paths.contains_key(path),
        })
    }

    pub fn with_list_null_control(self, nulls: &Self, desc: &str) -> Self {
        let mut matched = Self::default();
        let mut unmatched = nulls.clone();
        matched.inferred = nulls.inferred;
        matched.file_origin = nulls.file_origin.clone();
        unmatched.paths.retain(|path, steps| {
            if path.kind == Direct
                && self
                    .paths
                    .keys()
                    .any(|existing| existing.kind == Direct && existing.source == path.source)
            {
                matched.paths.insert(path.clone(), steps.clone());
                false
            } else {
                true
            }
        });
        let control = Self::merge([matched, unmatched.direct_as_control(None, desc)]);
        self.with_control(&control)
    }

    pub fn observe_nulls(mut self) -> Self {
        let controls = Self::merge(
            [
                self.nullability.take(),
                self.exposed_nullability.take(),
                self.null_padding.take(),
                self.zero_padding.take(),
            ]
            .into_iter()
            .flatten()
            .map(|control| control.as_ref().clone()),
        );
        self.with_control(&controls)
    }

    pub fn with_value_nullability(mut self) -> Self {
        self = self.with_exposed_join_nullability();
        Self::merge_nullability(&mut self.exposed_nullability, self.null_padding.take());
        self
    }

    pub fn with_exposed_join_nullability(mut self) -> Self {
        Self::merge_nullability(&mut self.exposed_nullability, self.nullability.take());
        self
    }

    // Projecting an existing field or element preserves its own nested element map.
    pub fn project_value(self, description: &str) -> Self {
        self.project_with_subtype(TransformationSubtype::Transformation, description)
    }

    pub fn project_with_subtype(
        mut self,
        subtype: TransformationSubtype,
        description: &str,
    ) -> Self {
        let project = |field: Self| field.project_with_subtype(subtype.clone(), description);
        let alternatives = self.alternative_slots.take().map(|slots| {
            Rc::new(
                slots
                    .iter()
                    .map(|(k, v)| (*k, project(v.clone())))
                    .collect(),
            )
        });
        // Singleton constructors store the same nested slots twice, under the
        // element summary and the positional slot. Project their shared children once.
        let element = self.element.take().map(Rc::unwrap_or_clone);
        let singleton = self
            .list_elements
            .as_deref()
            .and_then(|slots| match slots.as_slice() {
                [s] => Some(s),
                _ => None,
            });
        let shared_slots = element
            .as_ref()
            .and_then(|e| e.list_elements.as_ref())
            .zip(singleton.and_then(|s| s.list_elements.as_ref()))
            .is_some_and(|(a, b)| Rc::ptr_eq(a, b));
        let shared_element = element
            .as_ref()
            .and_then(|e| e.element.as_ref())
            .zip(singleton.and_then(|s| s.element.as_ref()))
            .is_some_and(|(a, b)| Rc::ptr_eq(a, b));
        let slots = self
            .list_elements
            .take()
            .map(|s| Rc::new(s.iter().cloned().map(&project).collect::<Vec<_>>()));
        let element = element.map(|mut e| {
            if shared_slots {
                e.list_elements = None;
            }
            if shared_element {
                e.element = None;
            }
            let mut projected = project(e);
            if let Some(slot) = slots.as_ref().and_then(|s| s.first()) {
                if shared_slots {
                    projected.list_elements = slot.list_elements.clone();
                }
                if shared_element {
                    projected.element = slot.element.clone();
                }
            }
            Rc::new(projected)
        });
        self.map_members(project);
        let members = self.members.take();
        let opaque = self.opaque_members.take();
        let bounds = self.integer_bounds;
        let mut value = self.transform_values(subtype, description);
        value.integer_bounds = bounds;
        value.members = members;
        value.opaque_members = opaque;
        value.alternative_slots = alternatives;
        value.list_elements = slots;
        value.element = element;
        value
    }

    pub fn transform_struct(self, description: &str) -> Self {
        self.transform_values(TransformationSubtype::Transformation, description)
    }

    pub fn transform_values(mut self, subtype: TransformationSubtype, description: &str) -> Self {
        let members = self.members.take();
        let opaque_members = self.opaque_members.take();
        let list_length = self.list_length.take();
        let width = self.fixed_list_len.take();
        let minimum = self.min_list_len;
        let bound = self.max_known_len.take();
        let pad = self.shift_padding;
        let positional_nulls = self.take_positional_nulls();
        let outer_nulls = self.outer_nulls.take();
        let outer_non_null = self.outer_non_null;
        let mut value = self.direct(subtype.clone(), description, false);
        value.outer_non_null = outer_non_null;
        value.members = members.map(|fields| {
            Rc::new(
                fields
                    .iter()
                    .map(|(name, field)| {
                        (
                            name.clone(),
                            field.clone().transform_values(subtype.clone(), description),
                        )
                    })
                    .collect(),
            )
        });
        value.list_length = list_length;
        value.fixed_list_len = width;
        value.max_known_len = bound;
        value.min_list_len = minimum;
        value.shift_padding = pad;
        value.opaque_members = opaque_members.map(|fallback| {
            Rc::new(
                fallback
                    .as_ref()
                    .clone()
                    .transform_values(subtype.clone(), description),
            )
        });
        value.outer_nulls = outer_nulls;
        value.restore_positional_nulls(positional_nulls);
        value
    }

    pub fn with_control(mut self, control: &Self) -> Self {
        if control.is_empty() && control.file_origin == FileOrigin::None {
            return self;
        }
        let alternatives = self.alternative_slots.take();
        let slots = self.list_elements.take();
        let element = self.element.take();
        let members = self.members.take();
        let opaque_members = self.opaque_members.take();
        let length = self.list_length.take();
        let width = self.fixed_list_len.take();
        let minimum = self.min_list_len;
        let bound = self.max_known_len.take();
        let pad = self.shift_padding;
        let outer_nulls = self.outer_nulls.take();
        let outer_non_null = self.outer_non_null;
        let outer_all_null = self.outer_all_null;
        let constant = self.zero_or_one;
        let unique = self.unique_values;
        let integer_bounds = self.integer_bounds;
        let distinct_flags = self.distinct_flags.take();
        let distinct_ends = self.distinct_ends;
        let value_set_rows = self.value_set_rows.take();
        let sorted_value_set = self.sorted_value_set;
        let union_null_counts = self.union_null_counts.take();
        let shifted_union_count = self.shifted_union_count.take();
        let padding_base_non_null = self.padding_base_non_null;
        let shift_nulls = self.positional_shift_nulls;
        let positional_mask = self.has_positional_null_mask;
        let null_mask_order = self.null_mask_order.take();
        let mask_identity = self.mask_identity.take();
        let repeat = self.repeat_count.take();
        let presence = self.slot_presence.take();
        let mut value = Self::merge([self, control.clone()]);
        value.repeat_count = repeat.map(|p| Rc::new((*p).clone().with_control(control)));
        value.slot_presence = presence.map(|p| Rc::new((*p).clone().with_control(control)));
        value.zero_or_one = constant;
        value.unique_values = unique;
        value.integer_bounds = integer_bounds;
        value.distinct_flags = distinct_flags;
        value.distinct_ends = distinct_ends;
        value.value_set_rows = value_set_rows;
        value.sorted_value_set = sorted_value_set;
        value.union_null_counts = union_null_counts;
        value.shifted_union_count = shifted_union_count;
        value.padding_base_non_null = padding_base_non_null;
        value.positional_shift_nulls = shift_nulls;
        value.has_positional_null_mask = positional_mask;
        value.null_mask_order = null_mask_order;
        value.mask_identity = mask_identity;
        value.outer_non_null = outer_non_null;
        value.outer_all_null = outer_all_null;
        value.alternative_slots = alternatives.map(|slots| {
            Rc::new(
                slots
                    .iter()
                    .map(|(k, v)| (*k, v.clone().with_control(control)))
                    .collect(),
            )
        });
        value.list_elements = slots.map(|slots| {
            Rc::new(
                slots
                    .iter()
                    .cloned()
                    .map(|slot| slot.with_control(control))
                    .collect(),
            )
        });
        value.element = element.map(|e| Rc::new((*e).clone().with_control(control)));
        value.members = members.map(|fields| {
            Rc::new(
                fields
                    .iter()
                    .map(|(name, field)| (name.clone(), field.clone().with_control(control)))
                    .collect(),
            )
        });
        value.opaque_members =
            opaque_members.map(|fallback| Rc::new(fallback.as_ref().clone().with_control(control)));
        value.outer_nulls = if outer_non_null {
            outer_nulls
        } else {
            outer_nulls.map(|nulls| Rc::new(Self::merge([nulls.as_ref().clone(), control.clone()])))
        };
        value.fixed_list_len = width;
        value.max_known_len = bound;
        value.min_list_len = minimum;
        value.shift_padding = pad;
        value.with_list_length(
            length.map(|length| Self::merge([length.as_ref().clone(), control.clone()])),
        )
    }

    // Selection between struct constructors cannot affect an always-null
    // leaf or the length of a guaranteed present, fixed-width member.
    pub fn restore_constant_members(&mut self, present: bool) {
        if let Some(fields) = &mut self.members {
            for field in Rc::make_mut(fields).values_mut() {
                if field.outer_all_null {
                    *field = Self::all_null();
                } else {
                    let present = present && field.outer_non_null;
                    if present && field.fixed_list_len.is_some() {
                        field.list_length = Some(Rc::default());
                    }
                    field.restore_constant_members(present);
                }
            }
        }
    }

    // Whole-value dependencies need not affect the shape or individual struct fields.
    pub fn with_value_control(&mut self, control: Self) {
        let value = Self::merge([self.value_paths(), control]);
        self.paths = value.paths;
        self.file_origin = value.file_origin;
        self.inferred = value.inferred;
    }

    pub fn defer_member_order(&mut self, order: &Self) {
        if let Some(members) = &mut self.members {
            for member in Rc::make_mut(members).values_mut() {
                if !member.is_frame_constant_scalar || !self.outer_non_null {
                    member.defer_row_order(order.clone());
                }
            }
        }
        if let Some(member) = &mut self.opaque_members {
            Rc::make_mut(member).defer_row_order(order.clone());
        }
    }

    pub fn observe_member_order(&mut self) {
        self.map_members(|mut member| {
            if let Some(order) = member.row_order.take() {
                member = member.with_control(&order);
            }
            member.observe_member_order();
            member
        });
    }

    pub fn with_member_selection(&mut self, control: &Self) {
        self.select_members(control, !self.outer_non_null);
    }

    fn select_members(&mut self, control: &Self, nullable_container: bool) {
        if let Some(members) = &mut self.members {
            for member in Rc::make_mut(members).values_mut() {
                if nullable_container || !member.is_frame_constant_scalar {
                    // Keep selection separate from a member's own value
                    // paths, and recurse so nested constants stay constant.
                    let mut value = std::mem::take(member);
                    let members = value.members.take();
                    value = value.with_control(control);
                    value.members = members;
                    let nullable_container = nullable_container || !value.outer_non_null;
                    value.select_members(control, nullable_container);
                    *member = value;
                }
            }
        }
        if let Some(member) = &mut self.opaque_members {
            *member = Rc::new(member.as_ref().clone().with_control(control));
        }
    }

    pub fn without_row_counts(mut self) -> Self {
        self.paths
            .retain(|path, _| path.kind != Direct || path.source.field != "*");
        self
    }

    fn apply(
        mut self,
        kind: TransformationType,
        subtype: Option<TransformationSubtype>,
        description: &str,
        masking: bool,
    ) -> Self {
        self.repeat_count = None;
        self.window_order_keys = None;
        self.invalidate_positional_nulls();
        self.alternative_slots = None;
        self.list_elements = None;
        self.element = None;
        self.flatten_members();
        if let FileOrigin::Single(origin) = &mut self.file_origin {
            Rc::make_mut(origin).transforms.push(Transformation {
                r#type: kind,
                subtype: subtype.clone(),
                description: description.into(),
                masking,
            });
        }
        self.list_length = None;
        self.fixed_list_len = None;
        self.max_known_len = None;
        self.min_list_len = 0;
        self.shift_padding = 0;
        self.outer_nulls = None;
        self.outer_non_null = false;
        self.zero_or_one = None;
        self.unique_values = false;
        self.integer_bounds = None;
        self.padding_base_non_null = false;
        self.clear_multiset_facts();
        self.positional_shift_nulls = false;
        self.has_positional_null_mask = false;
        for (mut path, mut steps) in std::mem::take(&mut self.paths) {
            // A later value transformation only changes value paths. Control dependencies
            // inherited from upstream expressions stay indirect.
            if kind == Indirect || path.kind == Direct {
                steps.retain(|step| {
                    step.r#type == Indirect || (kind == Direct && step.subtype != Some(Identity))
                });
                path.kind = kind;
                path.masking |= masking;
                steps.push(Transformation {
                    r#type: kind,
                    subtype: subtype.clone(),
                    description: description.into(),
                    masking: path.masking,
                });
            }
            append_steps(self.paths.entry(path).or_default(), steps);
        }
        self
    }
}

fn append_steps(
    history: &mut Vec<Transformation>,
    steps: impl IntoIterator<Item = Transformation>,
) {
    // Insert new predecessors before their next shared successor. When two
    // paths order shared labels differently, the existing order wins.
    let mut pending = Vec::new();
    let mut cursor = 0;
    for step in steps {
        if let Some(i) = history.iter().position(|s| s == &step) {
            if i >= cursor {
                cursor = i + pending.len() + 1;
                history.splice(i..i, pending.drain(..));
            }
        } else if !pending.contains(&step) {
            pending.push(step);
        }
    }
    history.extend(pending);
}

/// Combine occurrences of the same source field, retaining its distinct roles.
pub(super) fn normalize(deps: &mut Vec<InputFieldDep>) {
    deps.sort_by(|a, b| (&a.dataset, &a.field).cmp(&(&b.dataset, &b.field)));
    deps.dedup_by(|next, first| {
        if next.dataset == first.dataset && next.field == first.field {
            append_steps(&mut first.transformations, next.transformations.drain(..));
            true
        } else {
            false
        }
    });
}

fn inner_dtype_has_struct(dtype: &str) -> bool {
    if dtype.starts_with("Struct({") {
        return true;
    }
    super::expr::container_inner(dtype).is_some_and(inner_dtype_has_struct)
}
