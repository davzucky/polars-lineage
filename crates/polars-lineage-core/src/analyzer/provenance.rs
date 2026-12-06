use std::collections::BTreeMap;
use std::rc::Rc;

use crate::model::{InputFieldDep, Transformation, TransformationSubtype, TransformationType};
use TransformationSubtype::Identity;
use TransformationType::{Direct, Indirect};

pub(super) type Columns = BTreeMap<String, Provenance>;

#[derive(Clone, Default)]
pub(super) struct Provenance {
    pub deps: Vec<InputFieldDep>,
    pub inferred: bool,
    pub members: Option<Rc<Columns>>,
}

impl Provenance {
    pub fn merge(parts: impl IntoIterator<Item = Self>) -> Self {
        let mut result = Self::default();
        for part in parts {
            result.members = result.merge_members(&part);
            result.deps.extend(part.deps);
            result.inferred |= part.inferred;
        }
        normalize(&mut result.deps);
        result
    }

    fn merge_members(&self, other: &Self) -> Option<Rc<Columns>> {
        if self.deps.is_empty() && !self.inferred {
            return other.members.clone();
        }
        if other.deps.is_empty() && !other.inferred {
            return self.members.clone();
        }
        let (left, right) = (self.members.as_ref()?, other.members.as_ref()?);
        if left.keys().ne(right.keys()) {
            return None;
        }
        Some(Rc::new(
            left.iter()
                .map(|(name, field)| {
                    (
                        name.clone(),
                        Self::merge([field.clone(), right[name].clone()]),
                    )
                })
                .collect(),
        ))
    }

    pub fn direct(self, subtype: TransformationSubtype, desc: &str, masking: bool) -> Self {
        self.apply(Direct, subtype, desc, masking)
    }

    pub fn indirect(self, subtype: TransformationSubtype, desc: &str) -> Self {
        self.apply(Indirect, subtype, desc, false)
    }

    pub fn struct_field(&self, name: &str, description: &str) -> Self {
        self.members
            .as_ref()
            .and_then(|fields| fields.get(name))
            .cloned()
            .unwrap_or_else(|| Self {
                members: None,
                ..self.clone()
            })
            .transform_struct(description)
    }

    pub fn transform_struct(mut self, description: &str) -> Self {
        let members = self.members.take();
        let mut value = self.direct(TransformationSubtype::Transformation, description, false);
        value.members = members.map(|fields| {
            Rc::new(
                fields
                    .iter()
                    .map(|(name, field)| {
                        (name.clone(), field.clone().transform_struct(description))
                    })
                    .collect(),
            )
        });
        value
    }

    fn apply(
        mut self,
        kind: TransformationType,
        subtype: TransformationSubtype,
        description: &str,
        masking: bool,
    ) -> Self {
        self.members = None;
        for dep in &mut self.deps {
            let direct_paths = dep
                .transformations
                .iter()
                .filter(|step| step.r#type == Direct);
            let inherited_masking = dep
                .transformations
                .iter()
                .any(|step| step.masking && (kind == Indirect || step.r#type == Direct));
            // A later value transformation only changes value paths. Control dependencies
            // inherited from upstream expressions stay indirect.
            if kind == Indirect || direct_paths.count() > 0 {
                dep.transformations.retain(|step| {
                    step.r#type == Indirect || (kind == Direct && step.subtype != Identity)
                });
                dep.transformations.push(Transformation {
                    r#type: kind,
                    subtype: subtype.clone(),
                    description: description.into(),
                    masking: masking || inherited_masking,
                });
            }
        }
        normalize(&mut self.deps);
        self
    }
}

/// Combine occurrences of the same source field, retaining its distinct roles.
pub(super) fn normalize(deps: &mut Vec<InputFieldDep>) {
    deps.sort_unstable_by(|a, b| (&a.dataset, &a.field).cmp(&(&b.dataset, &b.field)));
    deps.dedup_by(|next, first| {
        if next.dataset == first.dataset && next.field == first.field {
            first.transformations.append(&mut next.transformations);
            true
        } else {
            false
        }
    });
    for dep in deps {
        let transforms = &mut dep.transformations;
        transforms.sort_unstable();
        transforms.dedup_by(|next, first| {
            if (next.r#type, &next.subtype, &next.description)
                == (first.r#type, &first.subtype, &first.description)
            {
                first.masking |= next.masking;
                true
            } else {
                false
            }
        });
    }
}
