use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::{FieldSchema, MapFunctionKind, NodeId};
use crate::model::TransformationSubtype::Transformation;
use crate::LineageError;

use super::expr::column;
use super::provenance::{Columns, Provenance};
use super::{opaque_columns, NodeLineage};

pub(super) fn map_columns(
    id: NodeId,
    function: &MapFunctionKind,
    schema: &[FieldSchema],
    input_schema: &[FieldSchema],
    input: &Rc<NodeLineage>,
) -> Result<Columns, LineageError> {
    let columns = &input.columns;
    let lookup = |name: &str| column(columns, id, name).cloned();
    let mut output = columns.clone();
    match function {
        MapFunctionKind::Unpivot {
            index,
            on,
            variable_name,
            value_name,
        } => {
            let index: BTreeSet<_> = index.iter().collect();
            // An empty "on" selects all non-index columns in Polars.
            let on = if on.is_empty() {
                columns
                    .keys()
                    .filter(|name| !index.contains(name))
                    .collect()
            } else {
                on.iter().collect::<Vec<_>>()
            };
            let values = on
                .into_iter()
                .map(|name| lookup(name))
                .collect::<Result<Vec<_>, _>>()?;
            let length = Provenance::combine_list_length(&values);
            let deps = Provenance::merge(values);
            output = index
                .into_iter()
                .map(|name| Ok((name.clone(), lookup(name)?)))
                .collect::<Result<_, LineageError>>()?;
            output.insert(
                variable_name.clone(),
                deps.clone()
                    .indirect(Transformation, "unpivot column names"),
            );
            output.insert(
                value_name.clone(),
                deps.direct(Transformation, "unpivot values", false)
                    .with_list_length(length),
            );
        }
        MapFunctionKind::Explode {
            columns: exploded, ..
        } => {
            for name in exploded {
                output.insert(
                    name.clone(),
                    lookup(name)?.direct(Transformation, "explode", false),
                );
            }
        }
        MapFunctionKind::Unnest {
            columns: unnested,
            separator,
        } => {
            let mut children: BTreeMap<String, Vec<Provenance>> = BTreeMap::new();
            let mut unspecified = Vec::new();
            for name in unnested {
                let value = lookup(name)?;
                let field = input_schema.iter().find(|field| &field.name == name);
                let prefix = separator
                    .as_ref()
                    .map_or_else(String::new, |separator| format!("{name}{separator}"));
                match field {
                    Some(field) if !field.children.is_empty() => {
                        for child in &field.children {
                            children
                                .entry(format!("{prefix}{}", child.name))
                                .or_default()
                                .push(value.struct_field(&child.name, "unnest"));
                        }
                    }
                    _ => unspecified.push((prefix, value.direct(Transformation, "unnest", false))),
                }
                output.remove(name);
            }
            for field in schema {
                if let Some(values) = children.remove(&field.name) {
                    output.insert(field.name.clone(), Provenance::merge_choices(values));
                } else if !output.contains_key(&field.name) {
                    let mut parents = unspecified
                        .iter()
                        .filter(|(prefix, _)| field.name.starts_with(prefix))
                        .map(|(_, value)| value.clone())
                        .peekable();
                    if parents.peek().is_some() {
                        let mut inferred = Provenance::merge(parents);
                        inferred.inferred = true;
                        output.insert(field.name.clone(), inferred);
                    }
                }
            }
        }
        MapFunctionKind::Rename {
            existing,
            new_names,
        } => {
            if existing.len() != new_names.len() {
                return Err(LineageError::InvalidNode {
                    node: id,
                    reason: "rename lists have different lengths",
                });
            }
            for name in existing {
                output.remove(name);
            }
            for (old, new) in existing.iter().zip(new_names) {
                output.insert(new.clone(), lookup(old)?);
            }
        }
        MapFunctionKind::RowIndex { name, .. } => {
            output.insert(name.clone(), Provenance::default());
        }
        MapFunctionKind::Rechunk | MapFunctionKind::Hint => {}
        MapFunctionKind::Other { name } => {
            return Ok(opaque_columns(schema, std::slice::from_ref(input), name))
        }
    }
    Ok(output)
}
