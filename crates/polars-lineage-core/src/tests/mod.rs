mod expressions;
mod frame_height;
mod gather_and_struct_eval;
mod joins;
mod list_eval_and_to_struct;
mod operators;
mod round53;
mod round54;
mod round55;
mod round56;
mod round57;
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
        all_null: false,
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

fn select(input: NodeId, outputs: &[(&str, ExprId)]) -> PlanNode {
    PlanNode::Select {
        input,
        exprs: outputs.iter().map(|&(name, id)| named(name, id)).collect(),
        schema: schema(&outputs.iter().map(|&(name, _)| name).collect::<Vec<_>>()),
    }
}

fn agg(name: &str, arg: ExprId) -> ExprNode {
    ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    }
}

fn function(name: &str, args: Vec<ExprId>, height: FunctionHeight) -> ExprNode {
    ExprNode::Function {
        name: name.into(),
        args,
        height,
        options: None,
    }
}

fn window(
    function: ExprId,
    partition: ExprId,
    order_by: Vec<ExprId>,
    explode_mapping: bool,
) -> ExprNode {
    ExprNode::Window {
        function,
        partition_by: vec![partition],
        order_by,
        order_options: None,
        explode_mapping,
        join_mapping: false,
        rolling: false,
    }
}
