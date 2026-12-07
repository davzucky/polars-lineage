use serde_json::json;

use crate::{analyze, model::Confidence};

use super::*;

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

fn legacy(value: &str, dtype: &str) -> ExprNode {
    serde_json::from_value(json!({"Literal": {"value": value, "dtype": dtype}})).unwrap()
}

#[test]
fn legacy_literals_require_scalar_evidence_for_nullability() {
    for (value, dtype, non_null) in [
        ("<builtins.PySeries object at 0x0>", "Int64", false),
        ("Series: [1]", "Int64", false),
        ("None", "String", false),
        ("null", "Utf8", false),
        ("x", "String", false),
        ("[1]", "List(Int64)", false),
        ("[1]", "Array(Int64, 1)", false),
        ("{1}", "Struct({'x': Int64})", false),
        ("42", "Unknown", false),
        ("dyn int: 1", "Int64", false),
        ("1.5", "Int64", false),
        ("-42", "Int64", true),
        ("42", "UInt64", true),
        ("-42", "UInt64", false),
        ("-1.5e-4", "Float64", true),
        ("NaN", "Float64", true),
        ("inf", "Float32", true),
        ("True", "Boolean", true),
        ("false", "Boolean", true),
        ("TRUE", "Boolean", false),
        ("None", "Boolean", false),
        ("null", "Float64", false),
        ("None", "Int64", false),
        ("None", "Null", false),
    ] {
        let out = analyze(&plan(
            [
                memory(0, &["x"]),
                PlanNode::HStack {
                    input: 0,
                    exprs: vec![named("literal", 0)],
                    schema: schema(&["x", "literal"]),
                },
                select(1, &[("out", 2)]),
            ],
            [legacy(value, dtype), col("literal"), agg("null_count", 1)],
        ))
        .unwrap();
        let expected = if non_null {
            &[][..]
        } else {
            &[("dataframe_0", "*")][..]
        };
        assert_eq!(refs(deps(&out, "out")), expected, "{value} ({dtype})");
    }
}

#[test]
fn selecting_shifted_window_rows_uses_the_mask_and_selection_controls() {
    use FunctionHeight::{Elementwise, Preserving};

    let mut graph = plan(
        [memory(0, &["x", "g", "y"]), select(0, &[("out", 9)])],
        [
            col("x"),
            col("g"),
            col("y"),
            literal(),
            legacy("0", "Int64"),
            function("fill_null", vec![0, 4], Elementwise),
            function("shift", vec![5, 3], Preserving),
            window(6, 1, vec![2], false),
            ExprNode::Gather {
                expr: 7,
                idx: 4,
                scalar: false,
            },
            agg("count", 8),
        ],
    );
    let fields = |graph: &PlanGraph| {
        let out = analyze(graph).unwrap();
        deps(&out, "out")
            .iter()
            .map(|dep| dep.field.clone())
            .collect::<Vec<_>>()
    };
    for reducer in ["count", "null_count"] {
        graph.exprs.insert(9, agg(reducer, 7));
        assert_eq!(fields(&graph), ["*", "g"]);
    }
    for selection in [
        ExprNode::Gather {
            expr: 7,
            idx: 4,
            scalar: true,
        },
        ExprNode::Slice {
            input: 7,
            offset: 4,
            length: 3,
        },
        agg("first", 7),
        agg("last", 7),
        ExprNode::TopKBy {
            expr: 7,
            k: 3,
            by: vec![0],
        },
    ] {
        let observes_payload = matches!(selection, ExprNode::TopKBy { .. });
        graph.exprs.insert(8, selection);
        for reduction in [
            agg("count", 8),
            agg("null_count", 8),
            agg("BooleanFunction.HasNulls", 8),
            function("BooleanFunction.IsNull", vec![8], Elementwise),
            function("BooleanFunction.IsNotNull", vec![8], Elementwise),
        ] {
            graph.exprs.insert(9, reduction);
            let mut expected = vec!["*", "g"];
            if observes_payload {
                expected.push("x");
            }
            expected.push("y");
            assert_eq!(fields(&graph), expected);
        }
    }
}

#[test]
fn struct_members_inherit_container_uncertainty_without_inheriting_siblings() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "y"]),
            select(
                0,
                &[("clean", 4), ("uncertain", 5), ("whole", 3), ("wrapped", 7)],
            ),
        ],
        [
            col("x"),
            col("y"),
            ExprNode::Inferred {
                expr: 1,
                null_inputs: None,
            },
            ExprNode::Struct {
                fields: vec![named("clean", 0), named("uncertain", 2)],
            },
            ExprNode::StructField {
                expr: 3,
                name: "clean".into(),
            },
            ExprNode::StructField {
                expr: 3,
                name: "uncertain".into(),
            },
            ExprNode::Inferred {
                expr: 3,
                null_inputs: None,
            },
            ExprNode::StructField {
                expr: 6,
                name: "clean".into(),
            },
        ],
    ))
    .unwrap();
    assert_eq!(out.fields["clean"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&out, "clean")), [("dataframe_0", "x")]);
    assert_eq!(refs(deps(&out, "uncertain")), [("dataframe_0", "y")]);
    for name in ["uncertain", "whole", "wrapped"] {
        assert_eq!(out.fields[name].confidence, Confidence::Inferred);
    }
}

#[test]
fn partitioned_distinct_flags_expose_endpoints_only_in_partition_order() {
    use FunctionHeight::{Generating, Preserving};

    for explode in [true, false] {
        let out = analyze(&plan(
            [
                memory(0, &["x", "g", "y"]),
                select(0, &[("first", 5), ("range_count", 10)]),
            ],
            [
                col("x"),
                col("g"),
                col("y"),
                function("BooleanFunction.IsFirstDistinct", vec![0], Preserving),
                window(3, 1, vec![2], explode),
                agg("first", 4),
                legacy("0", "Int64"),
                ExprNode::Len,
                ExprNode::Function {
                    name: "RangeFunction.IntRange".into(),
                    args: vec![6, 7],
                    height: Generating,
                    options: Some("1".into()),
                },
                window(11, 1, vec![2], explode),
                agg("sum", 9),
                function("BooleanFunction.IsLastDistinct", vec![8], Preserving),
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&out, "range_count")), [("dataframe_0", "*")]);
        let actual = refs(deps(&out, "first"));
        if explode {
            assert_eq!(actual, [("dataframe_0", "*")]);
        } else {
            for field in ["x", "g", "y"] {
                assert!(actual.contains(&("dataframe_0", field)));
            }
        }
    }
}

#[test]
fn horizontal_padding_rejection_stops_at_the_arm_boundary() {
    let out = analyze(&plan(
        [
            memory(0, &["x"]),
            select(0, &[("r", 2), ("s", 3)]),
            memory(1, &["b"]),
            memory(2, &["c"]),
            PlanNode::HConcat {
                inputs: vec![1, 2, 3],
                strict: false,
                schema: schema(&["r", "s", "b", "c"]),
            },
            PlanNode::Filter {
                input: 4,
                predicate: named("predicate", 5),
                schema: schema(&["r", "s", "b", "c"]),
            },
            select(5, &[("same_arm", 7), ("other_arm", 9)]),
        ],
        [
            legacy("0", "Int64"),
            legacy("3", "Int64"),
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![0, 1],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            ExprNode::BinaryExpr {
                left: 2,
                op: "Operator.Plus".into(),
                right: 1,
            },
            col("r"),
            function(
                "BooleanFunction.IsNotNull",
                vec![4],
                FunctionHeight::Elementwise,
            ),
            col("s"),
            agg("null_count", 6),
            col("c"),
            agg("null_count", 8),
        ],
    ))
    .unwrap();
    assert!(deps(&out, "same_arm").is_empty());
    let other = refs(deps(&out, "other_arm"));
    assert!(other.contains(&("dataframe_2", "c")));
    assert!(other.contains(&("dataframe_2", "*")));
}
