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
        all_null: false,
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
                source_dtype: None,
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

#[test]
fn negation_uses_kleene_truth_of_the_entire_comparison_tree() {
    for (connective, expected) in [("Or", &[][..]), ("And", &["*", "x", "y", "z"][..])] {
        let out = analyze(&plan(
            [
                memory(0, &["x", "y", "z"]),
                filter(0, 6, &["x", "y", "z"]),
                select(1, &[("out", 7)]),
            ],
            [
                col("x"),
                col("y"),
                col("z"),
                binary(0, "Lt", 1),
                binary(1, "Lt", 2),
                binary(3, connective, 4),
                function("BooleanFunction.Not", vec![5], FunctionHeight::Elementwise),
                agg("null_count", 2),
            ],
        ))
        .unwrap();
        assert_fields(&out, "out", expected);
    }
}

#[test]
fn materialized_struct_endpoints_retain_only_the_lexicographic_prefix() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "y", "z"]),
            select(0, &[("w", 5)]),
            select(1, &[("x", 10), ("y", 11), ("z", 13)]),
        ],
        [
            col("x"),
            col("y"),
            col("z"),
            ExprNode::Struct {
                fields: vec![named("y", 1), named("z", 2)],
            },
            ExprNode::Struct {
                fields: vec![named("x", 0), named("n", 3)],
            },
            ExprNode::Sort {
                expr: 4,
                descending: false,
                nulls_last: Some(false),
            },
            col("w"),
            field(6, "x"),
            field(6, "n"),
            field(8, "y"),
            agg("first", 7),
            agg("last", 9),
            field(8, "z"),
            agg("first", 12),
        ],
    ))
    .unwrap();
    assert_fields(&out, "x", &["x"]);
    assert_fields(&out, "y", &["x", "y"]);
    assert_fields(&out, "z", &["x", "y", "z"]);
}

#[test]
fn nullable_struct_endpoints_preserve_the_condition_and_preceding_keys() {
    let out = analyze(&plan(
        [memory(0, &["p", "x", "y", "z"]), select(0, &[("out", 11)])],
        [
            col("p"),
            col("x"),
            col("y"),
            col("z"),
            ExprNode::Struct {
                fields: vec![named("x", 1), named("y", 2)],
            },
            ExprNode::Literal {
                dtype: "Null".into(),
                value: "null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            },
            ExprNode::Ternary {
                predicate: 0,
                truthy: 4,
                falsy: 5,
            },
            ExprNode::Struct {
                fields: vec![named("n", 6), named("z", 3)],
            },
            ExprNode::Sort {
                expr: 7,
                descending: false,
                nulls_last: Some(true),
            },
            agg("last", 8),
            field(9, "n"),
            field(10, "y"),
        ],
    ))
    .unwrap();
    assert_fields(&out, "out", &["p", "x", "y"]);
}

#[test]
fn strict_nested_comparisons_and_negations_reject_only_outer_nulls() {
    for dtype in ["List(Int64)", "Array(Int64, 2)", "Struct"] {
        let mut scan = memory(0, &["x", "y"]);
        let PlanNode::DataFrameScan { schema, .. } = &mut scan else {
            unreachable!()
        };
        for field in schema {
            field.dtype = dtype.into();
        }
        for (pred, expected) in [
            (2, &[][..]),
            (3, &[][..]),
            (7, &[][..]),
            (8, &[][..]),
            (9, &["*", "x", "y"][..]),
        ] {
            let out = analyze(&plan(
                [
                    scan.clone(),
                    filter(0, pred, &["x", "y"]),
                    select(1, &[("out", 10)]),
                ],
                [
                    col("x"),
                    col("y"),
                    binary(0, "Eq", 1),
                    function("BooleanFunction.Not", vec![2], FunctionHeight::Elementwise),
                    function(
                        "BooleanFunction.IsNotNull",
                        vec![1],
                        FunctionHeight::Elementwise,
                    ),
                    function(
                        "BooleanFunction.IsNotNull",
                        vec![0],
                        FunctionHeight::Elementwise,
                    ),
                    function("BooleanFunction.Not", vec![4], FunctionHeight::Elementwise),
                    function("BooleanFunction.Not", vec![6], FunctionHeight::Elementwise),
                    binary(2, "Xor", 5),
                    binary(4, "Xor", 5),
                    agg("null_count", 1),
                ],
            ))
            .unwrap();
            assert_fields(&out, "out", expected);
        }
    }
}

#[test]
fn split_struct_conditional_endpoint_tracks_both_arms() {
    check_conditional_endpoints(conditional_endpoint_plan());
}

fn conditional_endpoint_plan() -> PlanGraph {
    plan(
        [
            memory(0, &["p", "x", "y", "u", "v", "z"]),
            select(0, &[("w", 10)]),
            select(1, &[("first_field", 13), ("last_field", 14)]),
            select(2, &[("first", 16), ("last", 18)]),
        ],
        [
            col("p"),
            col("x"),
            col("y"),
            col("u"),
            col("v"),
            col("z"),
            ExprNode::Struct {
                fields: vec![named("x", 1), named("y", 2)],
            },
            ExprNode::Struct {
                fields: vec![named("x", 3), named("y", 4)],
            },
            ExprNode::Ternary {
                predicate: 0,
                truthy: 6,
                falsy: 7,
            },
            ExprNode::Struct {
                fields: vec![named("n", 8), named("z", 5)],
            },
            ExprNode::Sort {
                expr: 9,
                descending: false,
                nulls_last: Some(false),
            },
            col("w"),
            field(11, "n"),
            field(12, "x"),
            field(12, "y"),
            col("first_field"),
            agg("first", 15),
            col("last_field"),
            agg("last", 17),
        ],
    )
}

#[test]
fn projected_conditional_field_tracks_each_arm_layout() {
    let mut graph = conditional_endpoint_plan();
    graph.exprs.extend([
        (
            19,
            ExprNode::Struct {
                fields: vec![named("inner", 6)],
            },
        ),
        (
            20,
            ExprNode::Struct {
                fields: vec![named("inner", 7)],
            },
        ),
        (
            21,
            ExprNode::Ternary {
                predicate: 0,
                truthy: 19,
                falsy: 20,
            },
        ),
        (8, field(21, "inner")),
    ]);
    let mut missing = graph.clone();
    let ExprNode::Struct { fields } = missing.exprs.get_mut(&7).unwrap() else {
        unreachable!()
    };
    fields.pop();
    assert_fields(
        &analyze(&missing).unwrap(),
        "first",
        &["p", "u", "x", "y", "z"],
    );
    check_conditional_endpoints(graph);
}

#[test]
fn projected_struct_endpoints_survive_row_preserving_maps() {
    for function in [
        MapFunctionKind::Hint,
        MapFunctionKind::Rechunk,
        MapFunctionKind::RowIndex {
            name: "idx".into(),
            offset: 0,
        },
    ] {
        let mut graph = conditional_endpoint_plan();
        let mut output = schema(&["first_field", "last_field"]);
        if matches!(function, MapFunctionKind::RowIndex { .. }) {
            output.extend(schema(&["idx"]));
        }
        let final_select = select(3, &[("first", 16), ("last", 18)]);
        graph.nodes.insert(
            3,
            PlanNode::MapFunction {
                input: 2,
                function,
                schema: output,
            },
        );
        graph.nodes.insert(4, final_select);
        graph.root = 4;
        let out = analyze(&graph).unwrap();
        assert_fields(&out, "first", &["p", "u", "x"]);
        assert_fields(&out, "last", &["p", "u", "v", "x", "y"]);
    }
}

fn check_conditional_endpoints(graph: PlanGraph) {
    let out = analyze(&graph).unwrap();
    assert_fields(&out, "first", &["p", "u", "x"]);
    assert_fields(&out, "last", &["p", "u", "v", "x", "y"]);

    for dtype in ["Unknown", "Float64"] {
        let mut mixed = graph.clone();
        let PlanNode::DataFrameScan { schema, .. } = mixed.nodes.get_mut(&0).unwrap() else {
            unreachable!();
        };
        schema
            .iter_mut()
            .find(|field| field.name == "u")
            .unwrap()
            .dtype = dtype.into();
        assert_fields(
            &analyze(&mixed).unwrap(),
            "first",
            &["p", "u", "v", "x", "y", "z"],
        );
    }
    let mut reordered = graph;
    let ExprNode::Struct { fields } = reordered.exprs.get_mut(&7).unwrap() else {
        unreachable!();
    };
    fields.reverse();
    assert_fields(
        &analyze(&reordered).unwrap(),
        "first",
        &["p", "u", "v", "x", "y", "z"],
    );
}

#[test]
fn fallback_stops_at_the_first_valid_outer_struct() {
    for op in ["coalesce", "fill_null"] {
        let mut graph = conditional_endpoint_plan();
        graph
            .exprs
            .insert(8, function(op, vec![6, 7], FunctionHeight::Elementwise));
        let out = analyze(&graph).unwrap();
        assert_fields(&out, "first", &["x"]);
        assert_fields(&out, "last", &["x", "y"]);
    }
}

#[test]
fn projected_cast_arm_uses_the_target_field_order_and_types() {
    for (dtype, expected) in [
        ("Int64", vec!["p", "x"]),
        ("Float64", vec!["p", "x", "y", "z"]),
    ] {
        let mut graph = conditional_endpoint_plan();
        graph.exprs.extend([
            (
                19,
                ExprNode::Struct {
                    fields: vec![named("inner", 6)],
                },
            ),
            (
                20,
                ExprNode::Literal {
                    dtype: "Null".into(),
                    value: "null".into(),
                    is_series: false,
                    known_len: None,
                    non_null: Some(false),
                    all_null: false,
                },
            ),
            (
                21,
                ExprNode::Struct {
                    fields: vec![named("inner", 20)],
                },
            ),
            (
                22,
                ExprNode::Cast {
                    source_dtype: None,
                    expr: 21,
                    dtype: format!("Struct({{'inner': Struct({{'x': {dtype}, 'y': Int64}})}})"),
                    options: Some(0),
                },
            ),
            (
                23,
                ExprNode::Ternary {
                    predicate: 0,
                    truthy: 19,
                    falsy: 22,
                },
            ),
            (8, field(23, "inner")),
        ]);
        let out = analyze(&graph).unwrap();
        assert_fields(&out, "first", &expected);
    }
}

#[test]
fn literal_struct_layout_resolves_through_conditional_fields() {
    for (dtype, expected) in [
        ("Int64", vec!["p", "x"]),
        ("Float64", vec!["p", "x", "y", "z"]),
    ] {
        for non_null in [false, true] {
            let mut graph = conditional_endpoint_plan();
            graph.exprs.extend([
                (
                    19,
                    ExprNode::Struct {
                        fields: vec![named("inner", 6)],
                    },
                ),
                (
                    20,
                    ExprNode::Literal {
                        dtype: format!("Struct({{'inner': Struct({{'x': {dtype}, 'y': Int64}})}})"),
                        value: if non_null { "{'inner': None}" } else { "null" }.into(),
                        is_series: false,
                        known_len: None,
                        non_null: Some(non_null),
                        all_null: !non_null,
                    },
                ),
                (
                    21,
                    ExprNode::Ternary {
                        predicate: 0,
                        truthy: 20,
                        falsy: 19,
                    },
                ),
                (8, field(21, "inner")),
            ]);
            assert_fields(&analyze(&graph).unwrap(), "first", &expected);
        }
    }
}

#[test]
fn promoted_null_preserves_only_proven_valid_siblings() {
    for (filled, strict, dtype, expected) in [
        (true, false, "Int64", vec!["u"]),
        (true, false, "Int128", vec!["u"]),
        (true, true, "Int8", vec!["u"]),
        (true, false, "Int8", vec!["u", "v"]),
        (false, true, "Int64", vec!["u", "v"]),
    ] {
        for sibling_dtype in ["Null", "Struct({'k': Int64})"] {
            let graph = plan(
                [memory(0, &["u", "v"]), select(0, &[("out", 9)])],
                [
                    col("u"),
                    col("v"),
                    zero(),
                    ExprNode::Literal {
                        dtype: sibling_dtype.into(),
                        value: "null".into(),
                        is_series: false,
                        known_len: None,
                        non_null: Some(false),
                        all_null: false,
                    },
                    function("fill_null", vec![0, 2], FunctionHeight::Elementwise),
                    ExprNode::Struct {
                        fields: vec![named("n", 3), named("m", if filled { 4 } else { 0 })],
                    },
                    ExprNode::Cast {
                        expr: 5,
                        dtype: format!("Struct({{'n': Struct({{'k': Int64}}), 'm': {dtype}}})"),
                        source_dtype: Some(format!("Struct({{'n': {sibling_dtype}, 'm': Int64}})")),
                        options: Some(if strict { 0 } else { 1 }),
                    },
                    field(6, "m"),
                    field(6, "n"),
                    function("coalesce", vec![7, 1], FunctionHeight::Elementwise),
                ],
            );
            assert_fields(&analyze(&graph).unwrap(), "out", &expected);
        }
    }
}

#[test]
fn struct_cast_routes_nullable_and_missing_members_by_name() {
    let graph = plan(
        [
            memory(0, &["u", "v"]),
            select(0, &[("valid", 8), ("nullable", 9), ("missing", 10)]),
        ],
        [
            col("u"),
            col("v"),
            zero(),
            ExprNode::Struct {
                fields: vec![named("nullable", 0), named("valid", 2)],
            },
            ExprNode::Cast {
                expr: 3,
                dtype: "Struct({'missing': Int64, 'valid': Int128, 'nullable': Int64})".into(),
                source_dtype: Some("Struct({'nullable': Int64, 'valid': Int64})".into()),
                options: Some(1),
            },
            field(4, "valid"),
            field(4, "nullable"),
            field(4, "missing"),
            function("fill_null", vec![5, 1], FunctionHeight::Elementwise),
            function("fill_null", vec![6, 1], FunctionHeight::Elementwise),
            function("fill_null", vec![7, 1], FunctionHeight::Elementwise),
        ],
    );
    let out = analyze(&graph).unwrap();
    assert_fields(&out, "valid", &[]);
    assert_fields(&out, "nullable", &["u", "v"]);
    assert_fields(&out, "missing", &["v"]);
}

#[test]
fn container_cast_coalesce_checks_outer_shape() {
    for (source, target, keep_fallback) in [
        ("List(String)", "List(Int64)", false),
        ("Array(String, shape=(2,))", "List(Int64)", false),
        (
            "Array(String, shape=(2,))",
            "Array(Int64, shape=(2,))",
            false,
        ),
        ("List(Int64)", "Array(Int64, shape=(2,))", true),
        ("Array(Int64, shape=(1,))", "Array(Int64, shape=(2,))", true),
    ] {
        let graph = plan(
            [memory(0, &["u", "v"]), select(0, &[("out", 5)])],
            [
                col("u"),
                col("v"),
                ExprNode::Literal {
                    dtype: source.into(),
                    value: "['1']".into(),
                    is_series: false,
                    known_len: None,
                    non_null: Some(true),
                    all_null: false,
                },
                function("fill_null", vec![0, 2], FunctionHeight::Elementwise),
                ExprNode::Cast {
                    expr: 3,
                    dtype: target.into(),
                    source_dtype: Some(source.into()),
                    options: Some(1),
                },
                function("coalesce", vec![4, 1], FunctionHeight::Elementwise),
            ],
        );
        assert_fields(
            &analyze(&graph).unwrap(),
            "out",
            if keep_fallback { &["u", "v"] } else { &["u"] },
        );
    }
}

#[test]
fn cast_decodes_quoted_names_and_projects_whole_struct() {
    for (repr, name) in [
        (r"'a\\b'", r"a\b"),
        (r#"'a\"b'"#, "a\"b"),
        (r"'a\'b'", "a'b"),
        (r"'\x00\n\r\t\0'", "\0\n\r\t\0"),
        (r"'\u{2603}\u03bb\U0001f63a'", "☃λ😺"),
        ("',:{}[] '", ",:{}[] "),
    ] {
        let graph = plan(
            [
                memory(0, &["u", "n"]),
                select(0, &[("whole", 3), ("member", 4), ("null", 5)]),
            ],
            [
                col("u"),
                col("n"),
                ExprNode::Struct {
                    fields: vec![named(name, 0), named("n", 1)],
                },
                ExprNode::Cast {
                    expr: 2,
                    dtype: format!("Struct({{{repr}: Float32, 'n': Null}})"),
                    source_dtype: Some(format!("Struct({{{repr}: Int64, 'n': Int64}})")),
                    options: Some(1),
                },
                field(3, name),
                field(3, "n"),
            ],
        );
        let out = analyze(&graph).unwrap();
        assert_fields(&out, "whole", &["u"]);
        assert_fields(&out, "member", &["u"]);
        assert_fields(&out, "null", &[]);
    }
}

#[test]
fn projected_member_cast_preserves_only_infallible_outer_validity() {
    for (source, target, expected) in [
        ("UInt128", "Float16", vec!["u"]),
        ("Float64", "Float32", vec!["u"]),
        ("Boolean", "String", vec!["u"]),
        ("Binary", "String", vec!["u", "v"]),
        ("Int64", "Float32", vec!["u"]),
        ("Int64", "Int8", vec!["u", "v"]),
        ("Int64", "UInt64", vec!["u", "v"]),
        ("Float64", "Int64", vec!["u", "v"]),
        ("String", "Int64", vec!["u", "v"]),
        ("Array(String, shape=(2,))", "List(Int64)", vec!["u"]),
        ("List(Int64)", "Array(Int64, shape=(2,))", vec!["u", "v"]),
    ] {
        let graph = plan(
            [
                memory(0, &["u", "v"]),
                select(0, &[("s", 3), ("v", 4)]),
                select(1, &[("out", 8)]),
            ],
            [
                col("u"),
                ExprNode::Literal {
                    dtype: source.into(),
                    value: if source.starts_with("Array") || source.starts_with("List") {
                        "[0, 0]"
                    } else {
                        "0"
                    }
                    .into(),
                    is_series: false,
                    known_len: None,
                    non_null: Some(true),
                    all_null: false,
                },
                function("fill_null", vec![0, 1], FunctionHeight::Elementwise),
                ExprNode::Struct {
                    fields: vec![named("m", 2)],
                },
                col("v"),
                col("s"),
                ExprNode::Cast {
                    expr: 5,
                    dtype: format!("Struct({{'m': {target}}})"),
                    source_dtype: Some(format!("Struct({{'m': {source}}})")),
                    options: Some(1),
                },
                field(6, "m"),
                function("coalesce", vec![7, 4], FunctionHeight::Elementwise),
            ],
        );
        assert_fields(&analyze(&graph).unwrap(), "out", &expected);
    }
}

#[test]
fn scalar_struct_cast_tracks_field_and_container_separately() {
    for (input, inner, target, whole, filled) in [
        (0, "Int64", "Null", vec!["u"], vec!["v"]),
        (2, "Int64", "Null", vec![], vec!["v"]),
        (2, "Int64", "Int128", vec![], vec![]),
        (0, "Null", "Int64", vec![], vec!["v"]),
    ] {
        let graph = plan(
            [
                memory(0, &["u", "v"]),
                select(0, &[("whole", 3), ("filled", 5)]),
            ],
            [
                col("u"),
                col("v"),
                zero(),
                ExprNode::Cast {
                    expr: input,
                    source_dtype: Some(inner.into()),
                    dtype: format!("Struct({{'x': {target}}})"),
                    options: Some(1),
                },
                field(3, "x"),
                function("fill_null", vec![4, 1], FunctionHeight::Elementwise),
            ],
        );
        let out = analyze(&graph).unwrap();
        assert_fields(&out, "whole", &whole);
        assert_fields(&out, "filled", &filled);
    }
}

#[test]
fn list_cast_drops_unselected_struct_fields() {
    let graph = plan(
        [
            memory(0, &["u", "n"]),
            select(0, &[("xs", 4), ("scalar", 6)]),
        ],
        [
            col("u"),
            col("n"),
            ExprNode::Struct {
                fields: vec![named("keep", 0), named("drop", 1)],
            },
            ExprNode::ConcatList {
                args: vec![2],
                length_args: vec![],
            },
            ExprNode::Cast {
                expr: 3,
                source_dtype: Some("List(Struct({'keep': Int64, 'drop': Int64}))".into()),
                dtype: "List(Struct({'keep': Int64}))".into(),
                options: Some(1),
            },
            function("ListFunction.First", vec![4], FunctionHeight::Elementwise),
            field(5, "keep"),
        ],
    );
    let out = analyze(&graph).unwrap();
    for output in ["xs", "scalar"] {
        assert_fields(&out, output, &["u"]);
    }
}

#[test]
fn fixed_struct_slots_select_values_and_dynamic_index_controls_validity() {
    let op = |name, args| function(name, args, FunctionHeight::Elementwise);
    let out = analyze(&plan(
        [
            memory(0, &["u", "v", "i"]),
            select(
                0,
                &[("first", 7), ("last", 9), ("mask", 11), ("dynamic", 12)],
            ),
        ],
        [
            col("u"),
            col("v"),
            col("i"),
            ExprNode::Struct {
                fields: vec![named("keep", 0)],
            },
            ExprNode::Struct {
                fields: vec![named("keep", 1)],
            },
            ExprNode::ConcatList {
                args: vec![3, 4],
                length_args: vec![],
            },
            op("ListFunction.First", vec![5]),
            field(6, "keep"),
            op("ListFunction.Last", vec![5]),
            field(8, "keep"),
            op("ListFunction.Get", vec![5, 2]),
            op("BooleanFunction.IsNull", vec![10]),
            field(10, "keep"),
        ],
    ))
    .unwrap();
    assert_fields(&out, "first", &["u"]);
    assert_fields(&out, "last", &["v"]);
    assert_fields(&out, "mask", &["i"]);
    assert_fields(&out, "dynamic", &["i", "u", "v"]);
}

#[test]
fn singleton_struct_cast_only_needs_a_fill_after_shifting() {
    for (shift, whole, filled) in [
        (false, vec!["u"], vec!["u"]),
        (true, vec!["u"], vec!["u", "v"]),
    ] {
        let out = analyze(&plan(
            [
                memory(0, &["u", "n", "v"]),
                select(0, &[("xs", 8), ("filled", 11)]),
            ],
            [
                col("u"),
                col("n"),
                col("v"),
                literal(),
                function("fill_null", vec![0, 3], FunctionHeight::Elementwise),
                ExprNode::Struct {
                    fields: vec![named("keep", 4), named("drop", 1)],
                },
                function("shift", vec![5, 3], FunctionHeight::Preserving),
                ExprNode::ConcatList {
                    args: vec![if shift { 6 } else { 5 }],
                    length_args: vec![],
                },
                ExprNode::Cast {
                    expr: 7,
                    source_dtype: Some("List(Struct({'keep': Int64, 'drop': Int64}))".into()),
                    dtype: "List(Struct({'keep': Int64}))".into(),
                    options: Some(1),
                },
                function("ListFunction.First", vec![8], FunctionHeight::Elementwise),
                field(9, "keep"),
                function("fill_null", vec![10, 2], FunctionHeight::Elementwise),
            ],
        ))
        .unwrap();
        assert_fields(&out, "xs", &whole);
        assert_fields(&out, "filled", &filled);
    }
}

#[test]
fn nested_list_shape_and_fixed_slot_selection() {
    let op = |name, args| function(name, args, FunctionHeight::Elementwise);
    let concat = |args, length_args| ExprNode::ConcatList { args, length_args };
    let graph = plan(
        [
            memory(0, &["u", "v", "i"]),
            select(
                0,
                &[
                    ("size", 8),
                    ("first", 12),
                    ("gather", 14),
                    ("last", 15),
                    ("null", 17),
                    ("wide", 19),
                ],
            ),
        ],
        [
            col("u"),
            col("v"),
            col("i"),
            concat(vec![0, 1], vec![]),
            ExprNode::Struct {
                fields: vec![named("items", 3)],
            },
            concat(vec![4], vec![]),
            op("ListFunction.Get", vec![5, 2]),
            field(6, "items"),
            op("ListFunction.Length", vec![7]),
            concat(vec![0], vec![]),
            concat(vec![1], vec![]),
            concat(vec![9, 10], vec![9, 10]),
            op("ListFunction.First", vec![11]),
            ExprNode::Literal {
                value: "[-1, None]".into(),
                dtype: "List(Int64)".into(),
                is_series: false,
                known_len: Some(2),
                non_null: Some(true),
                all_null: false,
            },
            op("ListFunction.Gather", vec![3, 13]),
            op("ListFunction.Last", vec![14]),
            ExprNode::Literal {
                value: "None".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            },
            op("ListFunction.Get", vec![3, 16]),
            concat([vec![0], vec![1; 63]].concat(), vec![]),
            op("ListFunction.First", vec![18]),
        ],
    );
    let result = analyze(&graph).unwrap();
    for (name, fields) in [
        ("size", &["i"][..]),
        ("first", &["u"]),
        ("gather", &["v"]),
        ("last", &[]),
        ("null", &[]),
        ("wide", &["u"]),
    ] {
        assert_fields(&result, name, fields);
    }
}

#[test]
fn differing_width_get_preserves_strict_bounds_and_nullable_container() {
    let list = |args| ExprNode::ConcatList {
        args,
        length_args: vec![],
    };
    let choose = |p, t, f| ExprNode::Ternary {
        predicate: p,
        truthy: t,
        falsy: f,
    };
    let get = |expr, null_on_oob: bool| ExprNode::Function {
        name: "ListFunction.Get".into(),
        args: vec![expr, 8],
        height: FunctionHeight::Elementwise,
        options: null_on_oob.then(|| "null_on_oob".into()),
    };
    let out = analyze(&plan(
        [
            memory(0, &["p", "u", "v"]),
            select(0, &[("strict", 9), ("null", 10), ("masked", 11)]),
        ],
        [
            col("p"),
            col("u"),
            col("v"),
            list(vec![1]),
            list(vec![2, 1]),
            choose(0, 3, 4),
            ExprNode::Literal {
                value: "None".into(),
                dtype: "List(Int64)".into(),
                known_len: None,
                is_series: false,
                non_null: Some(false),
                all_null: false,
            },
            choose(0, 5, 6),
            ExprNode::Literal {
                value: "4".into(),
                dtype: "Int64".into(),
                known_len: None,
                is_series: false,
                non_null: Some(true),
                all_null: false,
            },
            get(5, false),
            get(5, true),
            get(7, true),
        ],
    ))
    .unwrap();
    assert_fields(&out, "strict", &["p", "u", "v"]);
    assert_fields(&out, "null", &[]);
    assert_fields(&out, "masked", &[]);
}

#[test]
fn signed_padding_and_length_bounds_survive_list_projection() {
    let literal = |value: i64| ExprNode::Literal {
        value: value.to_string(),
        dtype: "Int64".into(),
        is_series: false,
        non_null: Some(true),
        known_len: None,
        all_null: false,
    };
    let function = |name: &str, args: Vec<usize>| ExprNode::Function {
        name: format!("ListFunction.{name}"),
        args,
        height: FunctionHeight::Elementwise,
        options: (name == "Get").then(|| "null_on_oob".into()),
    };
    let out = analyze(&plan(
        [
            memory(0, &["u", "v"]),
            select(0, &[("padding", 7), ("value", 8), ("oob", 10)]),
        ],
        [
            col("u"),
            col("u"),
            ExprNode::ConcatList {
                args: vec![0, 1],
                length_args: vec![],
            },
            literal(1),
            literal(-1),
            literal(0),
            function("Shift", vec![2, 4]),
            function("Get", vec![6, 4]),
            function("Get", vec![6, 5]),
            function("Slice", vec![2, 3, 3]),
            function("Get", vec![9, 3]),
        ],
    ))
    .unwrap();
    assert_fields(&out, "padding", &[]);
    assert_fields(&out, "value", &["u"]);
    assert_fields(&out, "oob", &[]);
}
