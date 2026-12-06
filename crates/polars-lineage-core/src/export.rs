//! Deterministic, human-readable exports of the canonical lineage result.

use std::fmt::Write;

use crate::model::{DatasetId, InputFieldDep, LineageResult, TransformationType};
use crate::openlineage::subtype_name;

/// Serialize canonical lineage independently of the OpenLineage event format.
pub fn to_json(result: &LineageResult) -> String {
    // All keys in the serialized model are strings, and all values are serializable.
    let mut result = result.clone();
    result.inputs.sort_by(|a, b| a.id.cmp(&b.id));
    for deps in result
        .fields
        .values_mut()
        .map(|field| &mut field.input_fields)
        .chain(std::iter::once(&mut result.dataset_lineage))
    {
        deps.sort();
        for dep in deps {
            dep.transformations.sort();
        }
    }
    serde_json::to_string_pretty(&result).expect("lineage uses serializable types")
}

/// Show the input/output flow and field-level dependencies in Markdown.
pub fn to_markdown(result: &LineageResult) -> String {
    let mut out = String::from("```mermaid\nflowchart LR\n");
    writeln!(
        out,
        "    output[\"{}\"]",
        mermaid_label(&dataset_label(&result.output.id))
    )
    .unwrap();
    for (i, input) in input_ids(result).into_iter().enumerate() {
        writeln!(
            out,
            "    input{i}[\"{}\"] --> output",
            mermaid_label(&dataset_label(input))
        )
        .unwrap();
    }
    out.push_str("```\n\n## Output Column Lineage\n\n");
    out.push_str("| Output field | Input dataset | Input field | Transformations | Confidence |\n");
    out.push_str("| --- | --- | --- | --- | --- |\n");
    for (name, field) in &result.fields {
        let name = markdown_cell(name);
        let confidence = format!("{:?}", field.confidence);
        if field.input_fields.is_empty() {
            writeln!(out, "| {name} | | | | {confidence} |").unwrap();
        }
        for dep in sorted_deps(&field.input_fields) {
            let (dataset, field, transformations) = dependency_cells(dep);
            writeln!(
                out,
                "| {name} | {dataset} | {field} | {transformations} | {confidence} |"
            )
            .unwrap();
        }
    }
    out.push_str("\n## Dataset-Level Indirect Lineage\n\n");
    out.push_str("| Input dataset | Input field | Transformations |\n| --- | --- | --- |\n");
    for dep in sorted_deps(&result.dataset_lineage) {
        let (dataset, field, transformations) = dependency_cells(dep);
        writeln!(out, "| {dataset} | {field} | {transformations} |").unwrap();
    }
    out
}

/// Show dataset flow as a Graphviz directed graph.
pub fn to_dot(result: &LineageResult) -> String {
    let mut out = String::from("digraph lineage {\n    rankdir=LR;\n");
    writeln!(
        out,
        "    output [label=\"{}\"];",
        dot_label(&dataset_label(&result.output.id))
    )
    .unwrap();
    for (i, input) in input_ids(result).into_iter().enumerate() {
        writeln!(
            out,
            "    input{i} [label=\"{}\"];\n    input{i} -> output;",
            dot_label(&dataset_label(input))
        )
        .unwrap();
    }
    out.push_str("}\n");
    out
}

fn input_ids(result: &LineageResult) -> Vec<&DatasetId> {
    let mut ids: Vec<_> = result.inputs.iter().map(|input| &input.id).collect();
    ids.sort();
    ids.dedup();
    ids
}

fn sorted_deps(deps: &[InputFieldDep]) -> Vec<&InputFieldDep> {
    let mut deps: Vec<_> = deps.iter().collect();
    deps.sort_by_key(|dep| (&dep.dataset, &dep.field));
    deps
}

fn dataset_label(id: &DatasetId) -> String {
    format!("{} / {}", id.namespace, id.name)
}

fn dependency_cells(dep: &InputFieldDep) -> (String, String, String) {
    let mut steps: Vec<_> = dep.transformations.iter().collect();
    steps.sort();
    let steps = steps
        .into_iter()
        .map(|step| {
            let kind = match step.r#type {
                TransformationType::Direct => "DIRECT",
                TransformationType::Indirect => "INDIRECT",
            };
            let masking = if step.masking { " (masked)" } else { "" };
            let subtype = step.subtype.as_ref().map_or_else(String::new, |subtype| {
                format!(" / {}", subtype_name(subtype))
            });
            format!("{kind}{subtype} ({}){masking}", step.description)
        })
        .collect::<Vec<_>>()
        .join(", ");
    (
        markdown_cell(&dataset_label(&dep.dataset)),
        markdown_cell(&dep.field),
        markdown_cell(&steps),
    )
}

fn markdown_cell(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace(['\r', '\n'], " ")
}

fn mermaid_label(value: &str) -> String {
    value
        .replace('#', "#35;")
        .replace('"', "#quot;")
        .replace('<', "#60;")
        .replace('>', "#62;")
        .replace('&', "#38;")
        .replace(['\r', '\n'], " ")
}

fn dot_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}
