mod expressions;
mod frame_height;
mod joins;
mod operators;
mod round53;
mod serialization;

use crate::ir::*;
use crate::model::{InputFieldDep, LineageResult, TransformationSubtype, TransformationType};

fn schema(names: &[&str]) -> Vec<FieldSchema> {
    names
        .iter()
        .map(|&name| FieldSchema {
            name: name.into(),
            dtype: "Int64".into(),
            children: vec![],
        })
        .collect()
}

fn memory(scan_id: usize, names: &[&str]) -> PlanNode {
    PlanNode::DataFrameScan {
        scan_id,
        schema: schema(names),
        projection: None,
        selection: None,
    }
}

fn named(output_name: &str, expr: ExprId) -> NamedExpr {
    NamedExpr {
        output_name: output_name.into(),
        expr,
    }
}

fn col(name: &str) -> ExprNode {
    ExprNode::Column(name.into())
}

fn literal() -> ExprNode {
    ExprNode::Literal {
        value: "1".into(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
    }
}

fn plan<const N: usize, const E: usize>(nodes: [PlanNode; N], exprs: [ExprNode; E]) -> PlanGraph {
    PlanGraph {
        root: N - 1,
        nodes: nodes.into_iter().enumerate().collect(),
        exprs: exprs.into_iter().enumerate().collect(),
        source_tags: Default::default(),
        destination: None,
        job: None,
    }
}

fn refs(deps: &[InputFieldDep]) -> Vec<(&str, &str)> {
    deps.iter()
        .map(|dep| (dep.dataset.name.as_str(), dep.field.as_str()))
        .collect()
}

fn deps<'a>(result: &'a LineageResult, name: &str) -> &'a [InputFieldDep] {
    &result.fields[name].input_fields
}

fn has(dep: &InputFieldDep, kind: TransformationType, subtype: TransformationSubtype) -> bool {
    dep.transformations
        .iter()
        .any(|t| t.r#type == kind && t.subtype.as_ref() == Some(&subtype))
}
