use crate::analyze;

use super::*;

fn binary(left: ExprId, op: &str, right: ExprId) -> ExprNode {
    ExprNode::BinaryExpr {
        left,
        right,
        op: op.into(),
    }
}

fn zero() -> ExprNode {
    ExprNode::Literal {
        value: "0".into(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
    }
}

fn filter(input: NodeId, expr: ExprId, names: &[&str]) -> PlanNode {
    PlanNode::Filter {
        input,
        predicate: named("keep", expr),
        schema: schema(names),
    }
}

fn field(expr: ExprId, name: &str) -> ExprNode {
    ExprNode::StructField {
        expr,
        name: name.into(),
    }
}

fn assert_fields(out: &LineageResult, output: &str, expected: &[&str]) {
    let json: serde_json::Value = serde_json::from_str(&crate::export::to_json(out)).unwrap();
    let event = crate::openlineage::to_run_event(out, &Default::default());
    for fields in [
        &json["fields"][output]["input_fields"],
        &event["outputs"][0]["facets"]["columnLineage"]["fields"][output]["inputFields"],
    ] {
        let actual: Vec<_> = fields
            .as_array()
            .unwrap()
            .iter()
            .map(|dep| dep["field"].as_str().unwrap())
            .collect();
        assert_eq!(actual, expected, "{output}");
    }
}

#[test]
fn filter_comparison_validity_is_independent_of_operator_spelling() {
    let options = crate::openlineage::OpenLineageOptions::default();
    for (operator, rejects_nulls) in [
        ("EqValidity", false),
        ("NotEqValidity", false),
        ("Eq", true),
        ("NotEq", true),
        ("Lt", true),
        ("LtEq", true),
        ("Gt", true),
        ("GtEq", true),
    ] {
        let exports = ["", "Operator."].map(|prefix| {
            let out = analyze(&plan(
                [
                    memory(0, &["r", "s"]),
                    PlanNode::Filter {
                        input: 0,
                        predicate: named("keep", 2),
                        schema: schema(&["r", "s"]),
                    },
                    select(1, &[("nulls", 3), ("compared", 2)]),
                ],
                [
                    col("r"),
                    col("s"),
                    ExprNode::BinaryExpr {
                        left: 0,
                        right: 1,
                        op: format!("{prefix}{operator}"),
                    },
                    agg("null_count", 1),
                ],
            ))
            .unwrap();
            let fields = refs(deps(&out, "nulls"));
            if rejects_nulls {
                assert!(fields.is_empty(), "{prefix}{operator}: {fields:?}");
            } else {
                assert!(
                    fields.contains(&("dataframe_0", "s")),
                    "{prefix}{operator}: {fields:?}"
                );
            }
            (
                crate::export::to_json(&out),
                crate::openlineage::to_run_event(&out, &options),
            )
        });
        assert_eq!(exports[0], exports[1], "{operator}");
    }
}

#[test]
fn nested_struct_endpoints_rank_each_leaf_in_schema_order() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "y", "z", "t"]),
            select(0, &[("first_y", 10), ("last_y", 13), ("sum_y", 14)]),
        ],
        [
            col("x"),
            col("y"),
            col("z"),
            col("t"),
            ExprNode::Struct {
                fields: vec![named("z", 0), named("a", 1)],
            },
            ExprNode::Struct {
                fields: vec![named("b", 4), named("z", 2)],
            },
            ExprNode::Struct {
                fields: vec![named("n", 5), named("t", 3)],
            },
            ExprNode::Sort {
                expr: 6,
                descending: false,
                nulls_last: Some(false),
            },
            field(7, "n"),
            field(8, "b"),
            agg("first", 12),
            agg("last", 7),
            field(9, "a"),
            field(16, "a"),
            agg("sum", 12),
            field(11, "n"),
            field(15, "b"),
        ],
    ))
    .unwrap();
    assert_fields(&out, "first_y", &["x", "y"]);
    assert_fields(&out, "last_y", &["x", "y"]);
    assert_fields(&out, "sum_y", &["y"]);
}

#[test]
fn unknown_and_nested_arithmetic_cannot_prove_scalar_null_rejection() {
    for (dtype, expected) in [
        ("Int64", &[][..]),
        ("List(Int64)", &["*", "x", "y"][..]),
        ("Array(Int64, 2)", &["*", "x", "y"][..]),
        ("Struct", &["*", "x", "y"][..]),
        ("Unknown", &["*", "x", "y"][..]),
    ] {
        let mut scan = memory(0, &["x", "y"]);
        let PlanNode::DataFrameScan { schema, .. } = &mut scan else {
            unreachable!()
        };
        schema[0].dtype = dtype.into();
        for operand in [2, 3] {
            let out = analyze(&plan(
                [
                    scan.clone(),
                    filter(0, 4, &["x", "y"]),
                    select(1, &[("out", 5)]),
                ],
                [
                    col("x"),
                    col("y"),
                    binary(0, "Plus", 1),
                    function("abs", vec![2], FunctionHeight::Elementwise),
                    binary(operand, "Eq", operand),
                    agg("null_count", 1),
                ],
            ))
            .unwrap();
            assert_fields(&out, "out", expected);
        }
    }
}

#[test]
fn disjunction_requires_null_rejection_in_both_branches() {
    for (right, expected) in [(4, &[][..]), (5, &["*", "x", "y"][..])] {
        let out = analyze(&plan(
            [
                memory(0, &["x", "y"]),
                filter(0, 6, &["x", "y"]),
                select(1, &[("out", 7)]),
            ],
            [
                col("x"),
                col("y"),
                binary(0, "Lt", 1),
                col("y"),
                binary(0, "Operator.Gt", 3),
                binary(0, "EqValidity", 1),
                binary(2, "Or", right),
                agg("null_count", 1),
            ],
        ))
        .unwrap();
        assert_fields(&out, "out", expected);
    }
}

#[test]
fn staged_window_masks_match_until_the_frame_rows_change() {
    let fields = ["x", "y", "g", "z", "v", "w"];
    let hstack = |input, name, expr, fields: &[&str]| PlanNode::HStack {
        input,
        exprs: vec![named(name, expr)],
        schema: schema(fields),
    };
    let mut window = window(7, 2, vec![1], false);
    let ExprNode::Window { order_options, .. } = &mut window else {
        unreachable!()
    };
    *order_options = Some(WindowOrderOptions::default());
    let mut graph = plan(
        [
            memory(0, &fields[..4]),
            hstack(0, "v", 8, &fields[..5]),
            hstack(1, "w", 9, &fields),
            select(2, &[("out", 13)]),
        ],
        [
            col("x"),
            col("y"),
            col("g"),
            col("z"),
            zero(),
            literal(),
            function("fill_null", vec![0, 4], FunctionHeight::Elementwise),
            function("shift", vec![6, 5], FunctionHeight::Preserving),
            window,
            function("abs", vec![8], FunctionHeight::Elementwise),
            col("v"),
            col("w"),
            binary(10, "Plus", 11),
            agg("count", 12),
        ],
    );
    assert_fields(&analyze(&graph).unwrap(), "out", &["*", "g"]);
    graph.nodes.insert(
        4,
        PlanNode::Sort {
            input: 1,
            by: vec![named("z", 3)],
            schema: schema(&fields[..5]),
            nulls_last: Some(false),
        },
    );
    graph.nodes.insert(2, hstack(4, "w", 9, &fields));
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "out")).contains(&("dataframe_0", "z")));
}

#[test]
fn projected_singleton_keeps_both_distinct_endpoints() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "g"]),
            select(0, &[("w", 7)]),
            select(1, &[("out", 9)]),
        ],
        [
            col("x"),
            col("g"),
            zero(),
            literal(),
            function(
                "BooleanFunction.IsFirstDistinct",
                vec![0],
                FunctionHeight::Preserving,
            ),
            window(4, 1, vec![], false),
            ExprNode::Slice {
                input: 5,
                offset: 2,
                length: 3,
            },
            ExprNode::Cast {
                expr: 6,
                dtype: "Float16".into(),
                options: Some(0),
            },
            col("w"),
            agg("last", 8),
        ],
    ))
    .unwrap();
    assert_fields(&out, "out", &["*"]);
}
