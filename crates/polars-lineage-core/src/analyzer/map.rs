use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::ir::{FieldSchema, MapFunctionKind, NodeId};
use crate::model::TransformationSubtype::Transformation;
use crate::LineageError;

use super::expr::column;
use super::provenance::{Columns, Provenance};
use super::{opaque_columns, NodeLineage, RowSources};

pub(super) fn map_columns(
    id: NodeId,
    function: &MapFunctionKind,
    schema: &[FieldSchema],
    input_schema: &[FieldSchema],
    input: &Rc<NodeLineage>,
    rows: &mut RowSources,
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
            let labels = Provenance::merge(values.iter().cloned());
            output = index
                .into_iter()
                .map(|name| Ok((name.clone(), lookup(name)?)))
                .collect::<Result<_, LineageError>>()?;
            output.insert(
                variable_name.clone(),
                labels.indirect(Transformation, "unpivot column names"),
            );
            output.insert(
                value_name.clone(),
                Provenance::merge_choices(values)
                    .transform_values(Transformation, "unpivot values"),
            );
        }
        MapFunctionKind::Explode {
            columns: exploded, ..
        } => {
            for name in exploded {
                let mut value = lookup(name)?.direct(Transformation, "explode", false);
                value.is_frame_constant_scalar = false;
                output.insert(name.clone(), value);
            }
        }
        MapFunctionKind::Unnest {
            columns: unnested,
            separator,
        } => {
            let mut children = BTreeMap::<String, Vec<_>>::new();
            let mut unspecified = Vec::new();
            for unnested_name in unnested {
                let value = lookup(unnested_name)?;
                let field = input_schema
                    .iter()
                    .find(|field| &field.name == unnested_name);
                let prefix = separator.as_ref().map_or_else(String::new, |separator| {
                    format!("{unnested_name}{separator}")
                });
                match field {
                    Some(field) if !field.children.is_empty() => {
                        for child in &field.children {
                            let scope = rows
                                .column_rows
                                .get(unnested_name)
                                .and_then(|scope| scope.member_scope(&child.name));
                            children
                                .entry(format!("{prefix}{}", child.name))
                                .or_default()
                                .push((value.struct_field(&child.name, "unnest"), scope));
                        }
                    }
                    _ => unspecified.push((prefix, value.direct(Transformation, "unnest", false))),
                }
                output.remove(unnested_name);
                rows.column_rows.remove(unnested_name);
            }
            for field in schema {
                if let Some(children) = children.remove(&field.name) {
                    let (values, scopes): (Vec<_>, Vec<_>) = children.into_iter().unzip();
                    output.insert(field.name.clone(), Provenance::merge_choices(values));
                    let scope = match scopes.as_slice() {
                        [scope] => scope.clone(),
                        scopes if scopes.iter().all(Option::is_some) => {
                            RowSources::combine_scopes(scopes.iter().filter_map(Option::as_deref))
                                .map(Rc::new)
                        }
                        _ => None,
                    };
                    if let Some(scope) = scope {
                        rows.column_rows.insert(field.name.clone(), scope);
                    }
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
            output.insert(name.clone(), Provenance::default().with_non_null_outer());
        }
        MapFunctionKind::Rechunk | MapFunctionKind::Hint => {}
        MapFunctionKind::Other { name } => {
            return Ok(opaque_columns(schema, std::slice::from_ref(input), name))
        }
    }
    Ok(output)
}
