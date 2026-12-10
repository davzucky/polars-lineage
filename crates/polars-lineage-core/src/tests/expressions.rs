use crate::model::{Confidence, TransformationSubtype::*, TransformationType::*};
use crate::{analyze, LineageError};

use super::*;

fn expressions<const N: usize>(exprs: [ExprNode; N]) -> LineageResult {
    analyze(&plan(
        [
            memory(0, &["a", "b", "c"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", N - 1)],
                schema: schema(&["out"]),
            },
        ],
        exprs,
    ))
    .unwrap()
}

#[test]
fn column_and_alias_are_identity() {
    let out = expressions([
        col("b"),
        ExprNode::Alias {
            expr: 0,
            name: "renamed".into(),
        },
    ]);
    let deps = deps(&out, "out");
    assert_eq!(refs(deps), [("dataframe_0", "b")]);
    assert_eq!(deps[0].transformations.len(), 1);
    assert!(has(&deps[0], Direct, Identity));
    assert_eq!(out.fields["out"].confidence, Confidence::Exact);
}

#[test]
fn literals_have_no_inputs_and_len_counts_source_rows() {
    assert!(deps(&expressions([literal()]), "out").is_empty());
    let out = expressions([ExprNode::Len]);
    let rows = deps(&out, "out");
    assert_eq!(refs(rows), [("dataframe_0", "*")]);
    let [step] = rows[0].transformations.as_slice() else {
        panic!("expected a single row count transformation");
    };
    assert_eq!(
        (step.r#type, &step.subtype, step.masking),
        (Direct, &Some(Aggregation), true)
    );
}

#[test]
fn binary_and_cast_resolve_both_columns_without_identity_steps() {
    let out = expressions([
        col("b"),
        col("a"),
        ExprNode::BinaryExpr {
            left: 0,
            op: "+".into(),
            right: 1,
        },
        ExprNode::Cast {
            source_dtype: None,
            options: None,
            expr: 2,
            dtype: "Float64".into(),
        },
    ]);
    let deps = deps(&out, "out");
    assert_eq!(refs(deps), [("dataframe_0", "a"), ("dataframe_0", "b")]);
    for dep in deps {
        assert_eq!(dep.transformations.len(), 2);
        assert!(dep
            .transformations
            .iter()
            .all(|t| t.r#type == Direct && t.subtype == Some(Transformation)));
        assert!(dep
            .transformations
            .iter()
            .any(|t| t.description == "cast to Float64"));
    }
}

#[test]
fn aggregation_masking_is_limited_to_discarding_original_values() {
    for (name, masking) in [
        ("count", true),
        ("n_unique", true),
        ("null_count", true),
        ("approx_n_unique", true),
        ("sum", false),
        ("min", false),
        ("max", false),
        ("mean", false),
        ("first", false),
        ("last", false),
    ] {
        let out = expressions([
            col("a"),
            ExprNode::Agg {
                name: name.into(),
                args: vec![0],
            },
        ]);
        let value = deps(&out, "out")
            .iter()
            .find(|dep| dep.field == "a")
            .unwrap();
        let step = &value.transformations[0];
        assert_eq!(
            (&step.r#type, &step.subtype, step.masking),
            (&Direct, &Some(Aggregation), masking),
            "{name}"
        );
    }
}

#[test]
fn expression_len_masks_row_count() {
    let out = expressions([
        col("a"),
        ExprNode::Agg {
            name: "len".into(),
            args: vec![0],
        },
    ]);
    let [row_count] = deps(&out, "out") else {
        panic!("expected a row count dependency");
    };
    assert_eq!(row_count.field, "*");
    assert!(row_count.transformations.iter().any(|step| {
        step.r#type == Indirect && step.subtype == Some(Aggregation) && step.masking
    }));
}

#[test]
fn masking_carries_into_later_direct_transformations() {
    let out = expressions([
        col("a"),
        col("b"),
        ExprNode::Function {
            options: None,
            name: "hash".into(),
            args: vec![0],
            height: FunctionHeight::Elementwise,
        },
        ExprNode::BinaryExpr {
            left: 2,
            op: "+".into(),
            right: 1,
        },
    ]);
    let deps = deps(&out, "out");
    assert!(deps[0].transformations.iter().all(|t| t.masking));
    assert!(deps[1].transformations.iter().all(|t| !t.masking));
}

#[test]
fn masking_is_inherited_after_an_earlier_unmasked_transformation() {
    let out = expressions([
        col("a"),
        ExprNode::Cast {
            source_dtype: None,
            options: None,
            expr: 0,
            dtype: "UInt64".into(),
        },
        ExprNode::Function {
            options: None,
            name: "hash".into(),
            args: vec![1],
            height: FunctionHeight::Elementwise,
        },
        ExprNode::Cast {
            source_dtype: None,
            options: None,
            expr: 2,
            dtype: "String".into(),
        },
    ]);
    let steps = &deps(&out, "out")[0].transformations;
    assert_eq!(
        steps
            .iter()
            .map(|step| (step.description.as_str(), step.masking))
            .collect::<Vec<_>>(),
        [
            ("cast to UInt64", false),
            ("hash", true),
            ("cast to String", true)
        ]
    );
}

#[test]
fn ternary_keeps_separate_roles_for_a_column_used_in_both() {
    let out = expressions([
        col("a"),
        col("b"),
        ExprNode::Ternary {
            predicate: 0,
            truthy: 1,
            falsy: 0,
        },
    ]);
    let deps = deps(&out, "out");
    assert!(has(&deps[0], Indirect, Conditional));
    assert!(has(&deps[0], Direct, Transformation));
    assert!(!has(&deps[1], Indirect, Conditional));
    assert!(has(&deps[1], Direct, Transformation));
}

#[test]
fn window_retains_aggregation_and_attaches_controls_to_its_field() {
    let out = expressions([
        col("a"),
        col("b"),
        col("c"),
        ExprNode::Agg {
            name: "sum".into(),
            args: vec![0],
        },
        ExprNode::Alias {
            expr: 3,
            name: "total".into(),
        },
        ExprNode::Window {
            function: 4,
            partition_by: vec![1],
            order_by: vec![2],
            order_options: None,
            explode_mapping: false,
            join_mapping: false,
            rolling: false,
        },
    ]);
    let deps = deps(&out, "out");
    assert!(out.dataset_lineage.is_empty());
    assert!(has(&deps[0], Direct, Aggregation));
    assert!(has(&deps[1], Indirect, Window));
    assert_eq!(deps.len(), 2);
    assert!(!has(&deps[1], Direct, Transformation));
}

#[test]
fn a_window_on_a_plain_column_is_a_transformation() {
    let out = expressions([
        col("a"),
        ExprNode::Window {
            function: 0,
            partition_by: vec![0],
            order_by: vec![],
            order_options: None,
            explode_mapping: false,
            join_mapping: false,
            rolling: false,
        },
    ]);
    let dep = &deps(&out, "out")[0];
    assert!(has(dep, Direct, Transformation));
    assert!(has(dep, Indirect, Window));
    assert!(!has(dep, Direct, Identity));
}

#[test]
fn expression_filter_controls_stay_indirect_after_a_cast() {
    let out = expressions([
        col("a"),
        col("b"),
        ExprNode::Filter { input: 0, by: 1 },
        ExprNode::Cast {
            source_dtype: None,
            options: None,
            expr: 2,
            dtype: "UInt64".into(),
        },
    ]);
    let deps = deps(&out, "out");
    assert!(has(&deps[0], Direct, Transformation));
    assert_eq!(deps[1].transformations.len(), 1);
    assert!(has(&deps[1], Indirect, Filter));
}

#[test]
fn sort_sortby_gather_slice_and_explode_separate_values_from_controls() {
    for (expr, expected, indirect) in [
        (
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            "sort",
            None,
        ),
        (
            ExprNode::SortBy {
                expr: 0,
                by: vec![1],
                stable: None,
            },
            "sort by",
            Some(Sort),
        ),
        (
            ExprNode::Gather {
                expr: 0,
                idx: 1,
                scalar: false,
            },
            "gather",
            Some(Filter),
        ),
        (
            ExprNode::Slice {
                input: 0,
                offset: 1,
                length: 2,
            },
            "slice",
            Some(Filter),
        ),
        (
            ExprNode::Explode {
                expr: 0,
                preserves_rows: false,
                options: None,
            },
            "explode",
            None,
        ),
    ] {
        let out = expressions([col("a"), col("b"), literal(), expr]);
        let deps = deps(&out, "out");
        assert!(has(&deps[0], Direct, Transformation));
        assert_eq!(deps[0].transformations[0].description, expected);
        if let Some(subtype) = indirect {
            assert_eq!(deps[1].field, "b");
            assert!(has(&deps[1], Indirect, subtype));
        } else {
            assert_eq!(deps.len(), 1);
        }
    }
}

#[test]
fn opaque_expression_propagates_inferred_confidence() {
    let out = expressions([
        ExprNode::Opaque {
            description: "plugin".into(),
            referenced_columns: vec!["c".into(), "a".into()],
        },
        ExprNode::Cast {
            source_dtype: None,
            options: None,
            expr: 0,
            dtype: "String".into(),
        },
    ]);
    assert_eq!(out.fields["out"].confidence, Confidence::Inferred);
    assert_eq!(
        refs(deps(&out, "out")),
        [("dataframe_0", "a"), ("dataframe_0", "c")]
    );
    assert!(deps(&out, "out")[0]
        .transformations
        .iter()
        .any(|step| step.description == "inferred: plugin"));
}

#[test]
fn shared_expression_dependencies_deduplicate_without_repeated_evaluation() {
    let mut graph = plan(
        [
            memory(0, &["a"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 45)],
                schema: schema(&["out"]),
            },
        ],
        [col("a")],
    );
    for i in 1..=45 {
        graph.exprs.insert(
            i,
            ExprNode::BinaryExpr {
                left: i - 1,
                right: i - 1,
                op: "+".into(),
            },
        );
    }
    let out = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&out, "out")), [("dataframe_0", "a")]);
    assert_eq!(deps(&out, "out")[0].transformations.len(), 1);
}

#[test]
fn missing_and_cyclic_expressions_are_errors() {
    let mut graph = plan(
        [
            memory(0, &["a"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("a", 5)],
                schema: schema(&["a"]),
            },
        ],
        [],
    );
    assert_eq!(analyze(&graph), Err(LineageError::MissingExpression(5)));
    graph.exprs.insert(
        5,
        ExprNode::Alias {
            expr: 5,
            name: "a".into(),
        },
    );
    assert_eq!(analyze(&graph), Err(LineageError::ExpressionCycle(5)));
    graph.exprs.insert(5, col("missing"));
    assert_eq!(
        analyze(&graph),
        Err(LineageError::MissingColumn {
            node: 1,
            column: "missing".into()
        })
    );
}

#[test]
fn window_height_distinguishes_distinct_counts_from_runs() {
    for order_on_exploded in [false, true] {
        for name in ["unique", "rle"] {
            let out = analyze(&plan(
                [
                    memory(0, &["g", "items", "o", "x"]),
                    PlanNode::MapFunction {
                        input: 0,
                        function: MapFunctionKind::Explode {
                            columns: vec!["items".into()],
                            preserves_rows: true,
                            options: None,
                        },
                        schema: schema(&["g", "items", "o", "x"]),
                    },
                    PlanNode::Select {
                        input: usize::from(order_on_exploded),
                        exprs: vec![named("window", 5)],
                        schema: schema(&["window"]),
                    },
                    PlanNode::Select {
                        input: 2,
                        exprs: vec![named("len", 6)],
                        schema: schema(&["len"]),
                    },
                ],
                [
                    col("x"),
                    col("g"),
                    col("o"),
                    ExprNode::Function {
                        options: None,
                        name: "cum_sum".into(),
                        args: vec![2],
                        height: FunctionHeight::Preserving,
                    },
                    ExprNode::Function {
                        options: None,
                        name: name.into(),
                        args: vec![0],
                        height: FunctionHeight::Changing,
                    },
                    ExprNode::Window {
                        function: 4,
                        partition_by: vec![1],
                        order_by: vec![if order_on_exploded { 3 } else { 2 }],
                        order_options: None,
                        explode_mapping: true,
                        join_mapping: false,
                        rolling: false,
                    },
                    ExprNode::Len,
                ],
            ))
            .unwrap();
            let mut fields = vec!["*", "g"];
            if name == "rle" {
                if order_on_exploded {
                    fields.push("items");
                }
                fields.push("o");
            }
            fields.push("x");
            assert_eq!(
                deps(&out, "len")
                    .iter()
                    .map(|dep| dep.field.as_str())
                    .collect::<Vec<_>>(),
                fields
            );
        }
    }
}

#[test]
fn concat_list_null_checks_ignore_length_and_explode_retains_it() {
    let out = analyze(&plan(
        [
            memory(0, &["items", "keep", "y"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("v", 5)],
                schema: schema(&["v"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![
                    named("null", 7),
                    named("count", 8),
                    named("length", 9),
                    named("exploded_count", 11),
                ],
                schema: schema(&["null", "count", "length", "exploded_count"]),
            },
        ],
        [
            col("items"),
            col("keep"),
            col("y"),
            ExprNode::Filter { input: 2, by: 1 },
            ExprNode::Agg {
                name: "implode".into(),
                args: vec![3],
            },
            ExprNode::ConcatList {
                args: vec![0, 4],
                length_args: vec![0, 4],
            },
            col("v"),
            ExprNode::Function {
                options: None,
                name: "BooleanFunction.IsNull".into(),
                args: vec![6],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![6],
            },
            ExprNode::Function {
                options: None,
                name: "ListFunction.Length".into(),
                args: vec![6],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Explode {
                expr: 6,
                preserves_rows: true,
                options: None,
            },
            ExprNode::Agg {
                name: "len".into(),
                args: vec![10],
            },
        ],
    ))
    .unwrap();
    for name in ["null", "count"] {
        assert_eq!(refs(deps(&out, name)), [("dataframe_0", "items")]);
    }
    for name in ["length", "exploded_count"] {
        assert_eq!(
            refs(deps(&out, name)),
            [
                ("dataframe_0", "*"),
                ("dataframe_0", "items"),
                ("dataframe_0", "keep")
            ]
        );
    }
}

#[test]
fn ordered_distinct_window_height_depends_on_the_operand_multiset() {
    for (operand, needs_order) in [
        (
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            false,
        ),
        (
            ExprNode::SortBy {
                expr: 0,
                by: vec![8],
                stable: None,
            },
            false,
        ),
        (
            ExprNode::Function {
                options: None,
                name: "StringFunction.Strptime".into(),
                args: vec![0],
                height: FunctionHeight::Preserving,
            },
            true,
        ),
    ] {
        for join in [false, true] {
            let out = analyze(&plan(
                [
                    memory(0, &["x", "g", "o", "b"]),
                    PlanNode::Select {
                        input: 0,
                        exprs: vec![named("window", 5)],
                        schema: schema(&["window"]),
                    },
                    PlanNode::Select {
                        input: 1,
                        exprs: vec![named("length", 7)],
                        schema: schema(&["length"]),
                    },
                ],
                [
                    col("x"),
                    col("g"),
                    col("o"),
                    operand.clone(),
                    ExprNode::Function {
                        options: None,
                        name: "unique".into(),
                        args: vec![3],
                        height: FunctionHeight::Changing,
                    },
                    ExprNode::Window {
                        function: 4,
                        partition_by: vec![1],
                        order_by: vec![2],
                        order_options: None,
                        explode_mapping: !join,
                        join_mapping: join,
                        rolling: false,
                    },
                    col("window"),
                    if join {
                        ExprNode::Function {
                            options: None,
                            name: "ListFunction.Length".into(),
                            args: vec![6],
                            height: FunctionHeight::Elementwise,
                        }
                    } else {
                        ExprNode::Len
                    },
                    col("b"),
                ],
            ))
            .unwrap();
            let fields = if needs_order {
                &["*", "g", "o", "x"][..]
            } else {
                &["*", "g", "x"]
            };
            assert_eq!(
                deps(&out, "length")
                    .iter()
                    .map(|dep| dep.field.as_str())
                    .collect::<Vec<_>>(),
                fields,
            );
        }
    }
}

#[test]
fn list_null_checks_use_list_nullability_and_scalar_input_presence() {
    let func = |name: &str, arg| ExprNode::Function {
        options: None,
        name: name.into(),
        args: vec![arg],
        height: FunctionHeight::Elementwise,
    };
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let out = analyze(&plan(
        [
            memory(0, &["x", "items", "keep"]),
            PlanNode::Filter {
                input: 0,
                predicate: named("keep", 2),
                schema: schema(&["x", "items", "keep"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![
                    named("sorted", 6),
                    named("nullable", 7),
                    named("first", 9),
                    named("count", 11),
                ],
                schema: schema(&["sorted", "nullable", "first", "count"]),
            },
        ],
        [
            col("x"),
            col("items"),
            col("keep"),
            ExprNode::ConcatList {
                args: vec![0],
                length_args: vec![],
            },
            func("ListFunction.Sort", 3),
            func("ListFunction.Sort", 1),
            func("BooleanFunction.IsNull", 4),
            func("BooleanFunction.IsNull", 5),
            agg("first", 3),
            func("BooleanFunction.IsNull", 8),
            agg("count", 3),
            func("BooleanFunction.IsNull", 10),
        ],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "first")),
        [("dataframe_0", "*"), ("dataframe_0", "keep")]
    );
    assert!(deps(&out, "count").is_empty());
    assert!(deps(&out, "sorted").is_empty());
    assert_eq!(refs(deps(&out, "nullable")), [("dataframe_0", "items")]);
}

#[test]
fn scalar_reductions_keep_operand_and_empty_input_nullability() {
    let function = |name: &str, args| ExprNode::Function {
        options: None,
        name: name.into(),
        args,
        height: FunctionHeight::Elementwise,
    };
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let out = analyze(&plan(
        [
            memory(0, &["x"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![
                    named("size", 5),
                    named("member", 8),
                    named("member_null", 9),
                    named("x_null", 11),
                    named("any", 13),
                    named("all", 15),
                    named("any_kleene", 17),
                    named("all_kleene", 19),
                ],
                schema: schema(&[
                    "size",
                    "member",
                    "member_null",
                    "x_null",
                    "any",
                    "all",
                    "any_kleene",
                    "all_kleene",
                ]),
            },
        ],
        [
            col("x"),
            literal(),
            ExprNode::Struct {
                fields: vec![named("x", 0), named("c", 1)],
            },
            ExprNode::ConcatList {
                args: vec![0],
                length_args: vec![],
            },
            agg("first", 3),
            function("ListFunction.Length", vec![4]),
            agg("first", 2),
            col("x"),
            ExprNode::StructField {
                expr: 6,
                name: "c".into(),
            },
            function("BooleanFunction.IsNull", vec![8]),
            agg("first", 7),
            function("BooleanFunction.IsNull", vec![10]),
            agg("BooleanFunction.Any", 7),
            function("BooleanFunction.IsNull", vec![12]),
            agg("BooleanFunction.All", 7),
            function("BooleanFunction.IsNull", vec![14]),
            agg("BooleanFunction.Any(ignore_nulls=false)", 7),
            function("BooleanFunction.IsNull", vec![16]),
            agg("BooleanFunction.All(ignore_nulls=false)", 7),
            function("BooleanFunction.IsNull", vec![18]),
        ],
    ))
    .unwrap();

    for name in ["size", "member", "member_null"] {
        assert_eq!(refs(deps(&out, name)), [("dataframe_0", "*")]);
        assert!(has(&deps(&out, name)[0], Indirect, Aggregation));
    }
    for name in ["any", "all"] {
        assert!(deps(&out, name).is_empty());
    }
    for name in ["x_null", "any_kleene", "all_kleene"] {
        let operand = deps(&out, name)
            .iter()
            .find(|dep| dep.field == "x")
            .unwrap();
        assert!(has(operand, Direct, Aggregation));
        if name != "x_null" {
            assert_eq!(refs(deps(&out, name)), [("dataframe_0", "x")]);
        }
    }
}

#[test]
fn group_and_window_reductions_distinguish_nonempty_groups_from_filtered_operands() {
    let first = |expr| ExprNode::Agg {
        name: "first".into(),
        args: vec![expr],
    };
    let is_null = |expr| ExprNode::Function {
        options: None,
        name: "BooleanFunction.IsNull".into(),
        args: vec![expr],
        height: FunctionHeight::Elementwise,
    };
    let window = |function| ExprNode::Window {
        function,
        partition_by: vec![1],
        order_by: vec![],
        order_options: None,
        explode_mapping: false,
        join_mapping: false,
        rolling: false,
    };
    for grouped in [true, false] {
        let schema = schema(&["plain", "filtered"]);
        let node = if grouped {
            PlanNode::GroupBy {
                input: 0,
                maintain_order: false,
                kind: GroupKind::Keys,
                keys: vec![named("g", 1)],
                aggs: vec![named("plain", 5), named("filtered", 8)],
                schema: [super::schema(&["g"]), schema].concat(),
            }
        } else {
            PlanNode::Select {
                input: 0,
                exprs: vec![named("plain", 9), named("filtered", 10)],
                schema,
            }
        };
        let out = analyze(&plan(
            [memory(0, &["x", "g", "keep"]), node],
            [
                col("x"),
                col("g"),
                col("keep"),
                ExprNode::ConcatList {
                    args: vec![0],
                    length_args: vec![],
                },
                first(3),
                is_null(4),
                ExprNode::Filter { input: 3, by: 2 },
                first(6),
                is_null(7),
                window(5),
                window(8),
            ],
        ))
        .unwrap();
        assert!(deps(&out, "plain").is_empty());
        assert!(deps(&out, "filtered").iter().any(|dep| dep.field == "keep"));
    }
}

#[test]
fn list_slice_length_does_not_nullify_the_outer_list() {
    for (bound, args) in [("length", vec![3, 2, 1]), ("offset", vec![3, 1, 2])] {
        for (op, expected) in [
            (
                "BooleanFunction.IsNull",
                if bound == "length" { &[][..] } else { &["b"] },
            ),
            ("ListFunction.Length", &["b"][..]),
        ] {
            let out = expressions([
                col("a"),
                col("b"),
                literal(),
                ExprNode::ConcatList {
                    args: vec![0],
                    length_args: vec![],
                },
                ExprNode::Function {
                    options: None,
                    name: "ListFunction.Slice".into(),
                    args: args.clone(),
                    height: FunctionHeight::Elementwise,
                },
                ExprNode::Function {
                    options: None,
                    name: op.into(),
                    args: vec![4],
                    height: FunctionHeight::Elementwise,
                },
            ]);
            assert_eq!(
                deps(&out, "out")
                    .iter()
                    .map(|dep| dep.field.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}

#[test]
fn distinct_counts_use_sort_key_height_without_sort_key_values() {
    for (key, expected) in [
        (1, vec![("dataframe_0", "*"), ("dataframe_0", "a")]),
        (
            3,
            vec![
                ("dataframe_0", "*"),
                ("dataframe_0", "a"),
                ("dataframe_0", "c"),
            ],
        ),
    ] {
        for name in ["len", "n_unique", "approx_n_unique"] {
            let result = expressions([
                col("a"),
                col("b"),
                col("c"),
                ExprNode::Filter { input: 1, by: 2 },
                ExprNode::SortBy {
                    expr: 0,
                    by: vec![key],
                    stable: None,
                },
                ExprNode::Function {
                    options: None,
                    name: "unique".into(),
                    args: vec![4],
                    height: FunctionHeight::Changing,
                },
                ExprNode::Agg {
                    name: name.into(),
                    args: vec![if name == "len" { 5 } else { 4 }],
                },
            ]);
            let expected: Vec<_> = expected
                .iter()
                .copied()
                .filter(|&(_, field)| name == "len" || field != "*")
                .collect();
            assert_eq!(refs(deps(&result, "out")), expected, "{name}, {key}");
        }
    }
}

#[test]
fn list_and_array_lengths_use_receiver_outer_nullability() {
    for (name, receiver, expected) in [
        ("ListFunction.Length", 4, vec![]),
        ("ListFunction.Length", 5, vec![("dataframe_0", "*")]),
        ("ArrayFunction.Length", 0, vec![("dataframe_0", "a")]),
    ] {
        let result = expressions([
            col("a"),
            col("b"),
            literal(),
            ExprNode::ConcatList {
                args: vec![0],
                length_args: vec![],
            },
            ExprNode::Function {
                options: None,
                name: "ListFunction.Slice".into(),
                args: vec![3, 2, 1],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Agg {
                name: "first".into(),
                args: vec![3],
            },
            ExprNode::Function {
                options: None,
                name: name.into(),
                args: vec![receiver],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Function {
                options: None,
                name: "BooleanFunction.IsNull".into(),
                args: vec![6],
                height: FunctionHeight::Elementwise,
            },
        ]);
        assert_eq!(refs(deps(&result, "out")), expected);
    }
}

#[test]
fn ranked_reduction_in_nonempty_groups_can_nullify_lists_and_structs() {
    let window_expr = |function, key| ExprNode::Window {
        function,
        partition_by: vec![key],
        order_by: vec![],
        order_options: None,
        join_mapping: false,
        explode_mapping: false,
        rolling: false,
    };
    for name in ["min_by", "max_by"] {
        for window in [false, true] {
            let output_names = ["missing", "size", "member_missing"];
            let out = analyze(&plan(
                [
                    memory(0, &["x", "g", "k"]),
                    if window {
                        PlanNode::Select {
                            input: 0,
                            exprs: output_names
                                .iter()
                                .enumerate()
                                .map(|(i, name)| named(name, 11 + i))
                                .collect(),
                            schema: schema(&output_names),
                        }
                    } else {
                        PlanNode::GroupBy {
                            input: 0,
                            maintain_order: false,
                            kind: GroupKind::Keys,
                            keys: vec![named("g", 1)],
                            aggs: vec![
                                named("missing", 5),
                                named("size", 6),
                                named("member_missing", 10),
                            ],
                            schema: schema(&["g", "missing", "size", "member_missing"]),
                        }
                    },
                ],
                [
                    col("x"),
                    col("g"),
                    col("k"),
                    ExprNode::ConcatList {
                        args: vec![0],
                        length_args: vec![],
                    },
                    ExprNode::MinMaxBy {
                        name: name.into(),
                        expr: 3,
                        by: 2,
                    },
                    ExprNode::Function {
                        options: None,
                        name: "BooleanFunction.IsNull".into(),
                        args: vec![4],
                        height: FunctionHeight::Elementwise,
                    },
                    ExprNode::Function {
                        options: None,
                        name: "ListFunction.Length".into(),
                        args: vec![4],
                        height: FunctionHeight::Elementwise,
                    },
                    literal(),
                    ExprNode::Struct {
                        fields: vec![named("member", 7)],
                    },
                    ExprNode::MinMaxBy {
                        name: name.into(),
                        expr: 8,
                        by: 2,
                    },
                    ExprNode::Function {
                        options: None,
                        name: "BooleanFunction.IsNull".into(),
                        args: vec![14],
                        height: FunctionHeight::Elementwise,
                    },
                    window_expr(5, 1),
                    window_expr(6, 1),
                    window_expr(10, 1),
                    ExprNode::StructField {
                        expr: 9,
                        name: "member".into(),
                    },
                ],
            ))
            .unwrap();
            for output in output_names {
                let fields = deps(&out, output);
                let mut expected = Vec::new();
                if output == "member_missing" {
                    expected.push(("dataframe_0", "*"));
                }
                if window {
                    expected.push(("dataframe_0", "g"));
                }
                expected.push(("dataframe_0", "k"));
                assert_eq!(refs(fields), expected, "{name}, {window}, {output}");
                assert!(fields
                    .iter()
                    .any(|dep| dep.field == "k" && has(dep, Indirect, Aggregation)));
            }
        }
    }
}

#[test]
fn nonnull_ranked_window_lists_keep_nonnull_lengths() {
    for name in ["min_by", "max_by"] {
        let ranked = |by| ExprNode::MinMaxBy {
            name: name.into(),
            expr: 3,
            by,
        };
        let window = |function| ExprNode::Window {
            function,
            partition_by: vec![1],
            order_by: vec![],
            order_options: None,
            join_mapping: false,
            explode_mapping: false,
            rolling: false,
        };
        let function = |name: &str, arg| ExprNode::Function {
            options: None,
            name: name.into(),
            args: vec![arg],
            height: FunctionHeight::Elementwise,
        };
        let out = analyze(&plan(
            [
                memory(0, &["x", "g", "k"]),
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("nonnull", 9), named("nullable", 13)],
                    schema: schema(&["nonnull", "nullable"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("k"),
                ExprNode::ConcatList {
                    args: vec![0],
                    length_args: vec![],
                },
                function("BooleanFunction.IsNull", 2),
                ranked(4),
                window(5),
                function("ListFunction.Length", 6),
                ranked(2),
                function("BooleanFunction.IsNull", 7),
                window(8),
                function("ListFunction.Length", 10),
                literal(),
                function("BooleanFunction.IsNull", 11),
            ],
        ))
        .unwrap();
        assert!(deps(&out, "nonnull").is_empty());
        assert_eq!(
            refs(deps(&out, "nullable")),
            [("dataframe_0", "g"), ("dataframe_0", "k")]
        );
    }
}

#[test]
fn invariant_reductions_strip_only_permutations_of_their_receiver() {
    for (name, operand) in [
        ("product", 4),
        ("quantile", 4),
        ("sum", 5),
        ("sum", 6),
        ("sum", 7),
    ] {
        for key in [1, 3] {
            let out = expressions([
                col("a"),
                col("b"),
                col("c"),
                ExprNode::Filter { input: 1, by: 2 },
                ExprNode::SortBy {
                    expr: 0,
                    by: vec![key],
                    stable: None,
                },
                ExprNode::Cast {
                    source_dtype: None,
                    options: None,
                    expr: 4,
                    dtype: "Float64".into(),
                },
                ExprNode::BinaryExpr {
                    left: 4,
                    op: "Operator.Multiply".into(),
                    right: 8,
                },
                ExprNode::BinaryExpr {
                    left: 4,
                    op: "Operator.Multiply".into(),
                    right: 2,
                },
                literal(),
                ExprNode::Agg {
                    name: name.into(),
                    args: if name == "quantile" {
                        vec![operand, 8]
                    } else {
                        vec![operand]
                    },
                },
            ]);
            let fields = refs(deps(&out, "out"));
            assert!(fields.contains(&("dataframe_0", "a")), "{fields:?}");
            assert_eq!(
                fields.contains(&("dataframe_0", "b")),
                matches!(operand, 5 | 7),
                "{fields:?}"
            );
            assert_eq!(
                fields.contains(&("dataframe_0", "c")),
                key == 3 || operand == 7,
                "{fields:?}"
            );
        }
    }
}

#[test]
fn scalar_struct_field_has_fixed_projection_height() {
    let mut graph = plan(
        [
            memory(0, &["x"]),
            memory(1, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![0, 1],
                strict: true,
                schema: schema(&["x", "keep"]),
            },
            PlanNode::Filter {
                input: 2,
                predicate: named("keep", 0),
                schema: schema(&["x", "keep"]),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("v", 5)],
                schema: schema(&["v"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![named("len", 6)],
                schema: schema(&["len"]),
            },
        ],
        [
            col("keep"),
            col("x"),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![1],
            },
            literal(),
            ExprNode::Struct {
                fields: vec![named("v", 2), named("literal", 3)],
            },
            ExprNode::StructField {
                expr: 4,
                name: "v".into(),
            },
            ExprNode::Len,
        ],
    );
    assert!(deps(&analyze(&graph).unwrap(), "len").is_empty());
    if let Some(ExprNode::Struct { fields }) = graph.exprs.get_mut(&4) {
        fields.push(named("frame_height", 1));
    }
    assert!(refs(deps(&analyze(&graph).unwrap(), "len")).contains(&("dataframe_1", "keep")));
}

#[test]
fn sorted_struct_and_materialized_column_keep_order_separate_from_values() {
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 3)],
                schema: schema(&["x", "y", "k", "a"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![
                    named("field_sum", 6),
                    named("column_sum", 8),
                    named("weighted", 10),
                    named("first", 11),
                ],
                schema: schema(&["field_sum", "column_sum", "weighted", "first"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            ExprNode::Struct {
                fields: vec![named("a", 3), named("b", 1)],
            },
            ExprNode::StructField {
                expr: 4,
                name: "a".into(),
            },
            agg("sum", 5),
            col("a"),
            agg("sum", 7),
            ExprNode::BinaryExpr {
                left: 7,
                op: "Operator.Multiply".into(),
                right: 1,
            },
            agg("sum", 9),
            agg("first", 7),
        ],
    );
    let out = analyze(&graph).unwrap();
    for (name, expected) in [
        ("field_sum", &["x"][..]),
        ("column_sum", &["x"][..]),
        ("weighted", &["k", "x", "y"][..]),
        ("first", &["k", "x"][..]),
    ] {
        assert_eq!(
            deps(&out, name)
                .iter()
                .map(|dep| dep.field.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn stable_sort_by_shares_permutations_across_equivalent_expression_ids() {
    use crate::ir::StableSortOptions;

    let sort = |expr, key, stable| ExprNode::SortBy {
        expr,
        by: vec![key],
        stable,
    };
    let add_one = |left| ExprNode::BinaryExpr {
        left,
        right: 4,
        op: "Plus".into(),
    };
    let stable = StableSortOptions {
        descending: vec![false],
        nulls_last: vec![false],
    };
    let descending = StableSortOptions {
        descending: vec![true],
        ..stable.clone()
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 6), named("b", 7)],
                schema: schema(&["x", "y", "k", "a", "b"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 11)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            col("k"),
            literal(),
            add_one(2),
            sort(0, 5, Some(stable.clone())),
            sort(1, 12, Some(stable.clone())),
            col("a"),
            col("b"),
            ExprNode::BinaryExpr {
                left: 8,
                right: 9,
                op: "Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![10],
            },
            add_one(3),
        ],
    );
    for (options, depends_on_key) in [
        (Some(stable), false),
        (Some(descending), true),
        (None, true),
    ] {
        graph.exprs.insert(7, sort(1, 12, options));
        assert_eq!(
            refs(deps(&analyze(&graph).unwrap(), "out")).contains(&("dataframe_0", "k")),
            depends_on_key,
        );
    }
}

#[test]
fn stable_sort_by_shares_cast_keys_across_projections() {
    let sort = |expr, by| ExprNode::SortBy {
        expr,
        by: vec![by],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let cast = |expr| ExprNode::Cast {
        source_dtype: None,
        options: None,
        expr,
        dtype: "Float64".into(),
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 5)],
                schema: schema(&["x", "y", "k", "a"]),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("b", 6)],
                schema: schema(&["x", "y", "k", "a", "b"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 10)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            cast(2),
            cast(2),
            sort(0, 3),
            sort(1, 4),
            col("a"),
            col("b"),
            ExprNode::BinaryExpr {
                left: 7,
                right: 8,
                op: "Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![9],
            },
        ],
    );
    let expected = [("dataframe_0", "x"), ("dataframe_0", "y")];
    assert_eq!(refs(deps(&analyze(&graph).unwrap(), "out")), expected);

    graph.exprs.insert(
        9,
        ExprNode::BinaryExpr {
            left: 5,
            right: 6,
            op: "Multiply".into(),
        },
    );
    *graph.nodes.get_mut(&3).unwrap() = PlanNode::Select {
        input: 0,
        exprs: vec![named("out", 10)],
        schema: schema(&["out"]),
    };
    assert_eq!(refs(deps(&analyze(&graph).unwrap(), "out")), expected);
}

#[test]
fn nested_list_comparisons_observe_only_inner_order() {
    let window = |function, order_by| ExprNode::Window {
        function,
        partition_by: vec![1],
        order_by,
        order_options: None,
        join_mapping: true,
        explode_mapping: false,
        rolling: false,
    };
    let function = |name: &str, args| ExprNode::Function {
        options: None,
        name: name.into(),
        args,
        height: FunctionHeight::Elementwise,
    };
    let mut projected_schema = schema(&["x", "g", "k", "w"]);
    projected_schema[3].dtype = "List(Int64)".into();
    let result = analyze(&plan(
        [
            memory(0, &["x", "g", "k"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("w", 3)],
                schema: projected_schema,
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![
                    named("nested_sort", 10),
                    named("nested_count", 11),
                    named("sort", 13),
                    named("count", 14),
                    named("unique_length", 17),
                    named("stable_unique_length", 18),
                    named("contains", 19),
                    named("set_length", 21),
                    named("n_unique", 22),
                ],
                schema: schema(&[
                    "nested_sort",
                    "nested_count",
                    "sort",
                    "count",
                    "unique_length",
                    "stable_unique_length",
                    "contains",
                    "set_length",
                    "n_unique",
                ]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("k"),
            window(0, vec![2]),
            col("w"),
            window(4, vec![]),
            literal(),
            function("ListFunction.Sort", vec![5]),
            function("ListFunction.Get", vec![7, 6]),
            ExprNode::Literal {
                value: "[1, 2]".into(),
                dtype: "List(Int64)".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            function("ListFunction.Get", vec![8, 6]),
            function("ListFunction.CountMatches", vec![5, 9]),
            function("ListFunction.Sort", vec![4]),
            function("ListFunction.Get", vec![12, 6]),
            function("ListFunction.CountMatches", vec![4, 6]),
            function("ListFunction.Unique", vec![5]),
            function("ListFunction.Unique(stable)", vec![5]),
            function("ListFunction.Length", vec![15]),
            function("ListFunction.Length", vec![16]),
            function("ListFunction.Contains", vec![5, 9]),
            function("ListFunction.SetOperation", vec![5, 5]),
            function("ListFunction.Length", vec![20]),
            function("ListFunction.NUnique", vec![5]),
        ],
    ))
    .unwrap();
    for (output, uses_key) in [
        ("nested_sort", true),
        ("nested_count", true),
        ("sort", false),
        ("count", false),
        ("unique_length", true),
        ("stable_unique_length", true),
        ("contains", true),
        ("set_length", true),
        ("n_unique", true),
    ] {
        assert_eq!(
            refs(deps(&result, output)).contains(&("dataframe_0", "k")),
            uses_key,
            "{output}"
        );
    }
}

#[test]
fn exploded_window_order_key_carries_horizontal_branch_order() {
    let result = analyze(&plan(
        [
            memory(0, &["x", "g"]),
            memory(1, &["w", "s"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("s", 0)],
                schema: schema(&["w", "s"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: schema(&["x", "g", "w", "s"]),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("out", 4)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("s"),
            col("x"),
            col("g"),
            col("w"),
            ExprNode::Window {
                function: 1,
                partition_by: vec![2],
                order_by: vec![3],
                order_options: None,
                explode_mapping: true,
                join_mapping: false,
                rolling: false,
            },
        ],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "g"),
            ("dataframe_0", "x"),
            ("dataframe_1", "s"),
            ("dataframe_1", "w")
        ]
    );
}

#[test]
fn stable_sort_keys_keep_identity_only_when_the_ir_captures_it() {
    let sort = |expr, by| ExprNode::SortBy {
        expr,
        by: vec![by],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let generic = || ExprNode::Function {
        name: "StringFunction.ToInteger".into(),
        args: vec![2],
        height: FunctionHeight::Elementwise,
        options: None,
    };
    let fields = &["x", "y", "k", "a"];
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 5)],
                schema: schema(fields),
            },
            PlanNode::Cache {
                input: 1,
                cache_id: 42,
                schema: schema(fields),
            },
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::Hint,
                schema: schema(fields),
            },
            PlanNode::HStack {
                input: 3,
                exprs: vec![named("kk", 2), named("b", 6)],
                schema: schema(&["x", "y", "k", "a", "kk", "b"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![named("out", 10)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            generic(),
            generic(),
            sort(0, 3),
            sort(1, 4),
            col("a"),
            col("b"),
            ExprNode::BinaryExpr {
                left: 7,
                right: 8,
                op: "Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![9],
            },
        ],
    );
    if let PlanNode::HStack { input, .. } = graph.nodes.get_mut(&4).unwrap() {
        *input = 1;
    }
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y")
        ]
    );

    let abs = ExprNode::Function {
        name: "abs".into(),
        args: vec![2],
        height: FunctionHeight::Elementwise,
        options: Some("('abs',)".into()),
    };
    let ternary = ExprNode::Ternary {
        predicate: 12,
        truthy: 11,
        falsy: 2,
    };
    graph.exprs.insert(11, literal());
    graph.exprs.insert(
        12,
        ExprNode::BinaryExpr {
            left: 2,
            right: 11,
            op: "Operator.Gt".into(),
        },
    );
    let log1p = ExprNode::Function {
        name: "log1p".into(),
        args: vec![2],
        height: FunctionHeight::Elementwise,
        options: Some("('log1p',)".into()),
    };
    let function = |name: &str, args, options: &str| ExprNode::Function {
        name: name.into(),
        args,
        height: FunctionHeight::Elementwise,
        options: Some(options.into()),
    };
    let fill_null = function("fill_null", vec![2, 11], "('fill_null',)");
    let strip = function(
        "StringFunction.StripChars",
        vec![2, 11],
        "(StringFunction.StripChars,)",
    );
    let clip = function("clip", vec![2, 11, 13], "('clip', True, True)");
    let other_clip = function("clip", vec![2, 11, 14], "('clip', True, True)");
    let to_integer = |dtype| function("StringFunction.ToInteger", vec![2, 11], dtype);
    let json_decode = |dtype| function("StringFunction.JsonDecode", vec![2], dtype);
    let nanosecond_bins = ExprNode::Function {
        name: "bin_intervals".into(),
        args: vec![2],
        height: FunctionHeight::Elementwise,
        options: None,
    };
    let bound = |value| ExprNode::Literal {
        value,
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
        all_null: false,
    };
    graph.exprs.insert(13, bound("5".into()));
    graph.exprs.insert(14, bound("10".into()));
    for (first, second, depends_on_key) in [
        (abs.clone(), abs, false),
        (log1p.clone(), log1p, false),
        (ternary.clone(), ternary, false),
        (fill_null.clone(), fill_null, false),
        (strip.clone(), strip, false),
        (clip.clone(), clip.clone(), false),
        (clip, other_clip, true),
        (to_integer("Int8"), to_integer("Int8"), false),
        (to_integer("Int8"), to_integer("Int64"), true),
        (json_decode("Int64"), json_decode("Int64"), false),
        (json_decode("Int64"), json_decode("Float64"), true),
        (nanosecond_bins.clone(), nanosecond_bins, true),
    ] {
        graph.exprs.insert(3, first);
        graph.exprs.insert(4, second);
        let result = analyze(&graph).unwrap();
        let fields = refs(deps(&result, "out"));
        assert_eq!(fields.contains(&("dataframe_0", "k")), depends_on_key);
        assert!(fields.contains(&("dataframe_0", "x")));
        assert!(fields.contains(&("dataframe_0", "y")));
    }

    graph.exprs.insert(5, sort(0, 2));
    graph.exprs.insert(6, sort(1, 4));
    graph.exprs.insert(
        4,
        ExprNode::Alias {
            expr: 2,
            name: "renamed".into(),
        },
    );
    let with_alias = PlanNode::HStack {
        input: 3,
        exprs: vec![named("kk", 2)],
        schema: schema(&["x", "y", "k", "a", "kk"]),
    };
    graph.nodes.insert(6, with_alias);
    for input in [2, 3, 6] {
        graph.nodes.insert(
            4,
            PlanNode::HStack {
                input,
                exprs: vec![named("b", 6)],
                schema: schema(&["x", "y", "k", "a", "b"]),
            },
        );
        if input == 6 {
            graph.exprs.insert(4, col("kk"));
        }
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "out")),
            [("dataframe_0", "x"), ("dataframe_0", "y")]
        );
    }
}

#[test]
fn recovered_list_reverse_keeps_selected_outer_null_dependencies() {
    let function = |name: &str, arg| ExprNode::Function {
        name: name.into(),
        args: vec![arg],
        height: FunctionHeight::Elementwise,
        options: None,
    };
    let recovered = |expr, inputs: &[&str]| ExprNode::Inferred {
        expr,
        null_inputs: Some(inputs.iter().map(|name| (*name).into()).collect()),
    };
    let graph = plan(
        [
            memory(0, &["xs", "k", "g"]),
            memory(1, &["w", "s"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("k", 1)],
                schema: schema(&["xs", "k", "g"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("s", 3)],
                schema: schema(&["w", "s"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 3],
                strict: true,
                schema: schema(&["xs", "k", "g", "w", "s"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 7)],
                schema: schema(&["out"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![named("rev", 11)],
                schema: schema(&["rev"]),
            },
            PlanNode::Select {
                input: 6,
                exprs: vec![named("out", 13)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("xs"),
            col("k"),
            col("g"),
            col("s"),
            ExprNode::Agg {
                name: "first".into(),
                args: vec![0],
            },
            function("ListFunction.Reverse", 4),
            recovered(5, &["xs"]),
            function("BooleanFunction.IsNull", 6),
            col("w"),
            ExprNode::Window {
                function: 4,
                partition_by: vec![2],
                order_by: vec![8],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            function("ListFunction.Reverse", 9),
            recovered(10, &["xs", "g", "w"]),
            col("rev"),
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![12],
            },
        ],
    );
    for (root, sort) in [(5, ("dataframe_0", "k")), (7, ("dataframe_1", "s"))] {
        let mut graph = graph.clone();
        graph.root = root;
        let result = analyze(&graph).unwrap();
        let fields = refs(deps(&result, "out"));
        assert!(fields.contains(&("dataframe_0", "xs")));
        assert!(fields.contains(&sort));
    }
}

#[test]
fn list_set_union_preserves_outer_order_from_either_operand() {
    let function = |name: &str, args| ExprNode::Function {
        name: name.into(),
        args,
        height: FunctionHeight::Elementwise,
        options: None,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![
                    named("first", 7),
                    named("last", 8),
                    named("length", 9),
                    named("null", 10),
                ],
                schema: schema(&["first", "last", "length", "null"]),
            },
        ],
        [
            col("x"),
            col("k"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![1],
                stable: None,
            },
            ExprNode::Agg {
                name: "implode".into(),
                args: vec![2],
            },
            ExprNode::Literal {
                value: "[3]".into(),
                dtype: "List(Int64)".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            function("ListFunction.SetOperation", vec![3, 4]),
            function("ListFunction.SetOperation", vec![4, 3]),
            function("ListFunction.First", vec![5]),
            function("ListFunction.Last", vec![6]),
            function("ListFunction.Length", vec![5]),
            function("BooleanFunction.IsNull", vec![5]),
        ],
    );
    let result = analyze(&graph).unwrap();
    for field in ["first", "last", "length"] {
        assert_eq!(
            refs(deps(&result, field)).contains(&("dataframe_0", "k")),
            field != "length",
            "{field}"
        );
    }
    for operation in [
        "union",
        "difference",
        "intersection",
        "symmetric_difference",
    ] {
        for id in [5, 6] {
            let ExprNode::Function { options, .. } = graph.exprs.get_mut(&id).unwrap() else {
                unreachable!()
            };
            *options = Some(operation.into());
        }
        let result = analyze(&graph).unwrap();
        assert!(deps(&result, "null").is_empty());
        assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "k")));
        assert_eq!(
            refs(deps(&result, "last")).contains(&("dataframe_0", "k")),
            matches!(operation, "union" | "symmetric_difference")
        );
    }
}

#[test]
fn list_set_only_pairs_nullable_masks() {
    let mut graph = plan(
        [
            memory(0, &["x", "ys", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 6)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("ys"),
            col("k"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            ExprNode::ConcatList {
                args: vec![3],
                length_args: vec![],
            },
            ExprNode::Function {
                name: "ListFunction.SetOperation".into(),
                args: vec![4, 1],
                height: FunctionHeight::Elementwise,
                options: None,
            },
            ExprNode::Function {
                name: "BooleanFunction.IsNull".into(),
                args: vec![5],
                height: FunctionHeight::Elementwise,
                options: None,
            },
        ],
    );
    for operation in [
        "union",
        "difference",
        "intersection",
        "symmetric_difference",
    ] {
        let ExprNode::Function { options, .. } = graph.exprs.get_mut(&5).unwrap() else {
            unreachable!()
        };
        *options = Some(operation.into());
        let result = analyze(&graph).unwrap();
        assert_eq!(refs(deps(&result, "out")), [("dataframe_0", "ys")]);
    }
    // If the sorted operand is itself nullable, matching the two masks
    // can observe its permutation.
    graph.exprs.insert(4, graph.exprs[&3].clone());
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_0", "ys"),
        ],
    );
}

#[test]
fn opaque_expression_and_its_mask_observe_filtered_rows_after_projection() {
    let result = analyze(&plan(
        [
            memory(0, &["v", "k"]),
            PlanNode::Filter {
                input: 0,
                predicate: named("k", 0),
                schema: schema(&["v", "k"]),
            },
            PlanNode::SimpleProjection {
                input: 1,
                columns: vec!["v".into()],
                schema: schema(&["v"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 1), named("mask", 2)],
                schema: schema(&["out", "mask"]),
            },
        ],
        [
            col("k"),
            ExprNode::Opaque {
                description: "opaque_udf:python expression".into(),
                referenced_columns: vec!["v".into()],
            },
            ExprNode::Function {
                name: "BooleanFunction.IsNull".into(),
                args: vec![1],
                height: FunctionHeight::Elementwise,
                options: None,
            },
        ],
    ))
    .unwrap();
    for field in ["out", "mask"] {
        assert_eq!(result.fields[field].confidence, Confidence::Inferred);
        assert_eq!(
            refs(deps(&result, field)),
            [("dataframe_0", "k"), ("dataframe_0", "v")]
        );
    }
}

#[test]
fn strict_cast_keeps_a_non_null_length_out_of_the_product_null_mask() {
    let function = |name: &str, arg| ExprNode::Function {
        name: name.into(),
        args: vec![arg],
        height: FunctionHeight::Elementwise,
        options: None,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 8)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            ExprNode::ConcatList {
                args: vec![3],
                length_args: vec![],
            },
            function("ListFunction.Length", 4),
            ExprNode::Cast {
                source_dtype: None,
                expr: 5,
                dtype: "Float64".into(),
                options: Some(0),
            },
            ExprNode::BinaryExpr {
                left: 6,
                right: 1,
                op: "Operator.Multiply".into(),
            },
            function("BooleanFunction.IsNull", 7),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "out")), [("dataframe_0", "y")]);

    graph.exprs.insert(
        6,
        ExprNode::Cast {
            source_dtype: None,
            expr: 5,
            dtype: "Int8".into(),
            options: Some(1),
        },
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [("dataframe_0", "k"), ("dataframe_0", "y")]
    );
}

#[test]
fn opaque_batch_observes_projected_away_cross_join_rows() {
    let result = analyze(&plan(
        [
            memory(0, &["x"]),
            memory(1, &["p"]),
            PlanNode::Join {
                input_left: 0,
                input_right: 1,
                left_on: vec![],
                right_on: vec![],
                join_type: JoinKind::Cross,
                validation: JoinValidation::ManyToMany,
                maintain_order: JoinOrder::None,
                suffix: "_right".into(),
                predicate: None,
                coalesce: None,
                schema: schema(&["x", "p"]),
            },
            PlanNode::SimpleProjection {
                input: 2,
                columns: vec!["x".into()],
                schema: schema(&["x"]),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("out", 0)],
                schema: schema(&["out"]),
            },
        ],
        [ExprNode::Opaque {
            description: "opaque_udf:python expression".into(),
            referenced_columns: vec!["x".into()],
        }],
    ))
    .unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Inferred);
    assert_eq!(
        refs(deps(&result, "out")),
        [("dataframe_0", "x"), ("dataframe_1", "*")]
    );
}

#[test]
fn exploded_windows_with_different_partitions_observe_frame_order_when_paired() {
    let window = |key| ExprNode::Window {
        function: 3,
        partition_by: vec![key],
        order_by: vec![],
        order_options: None,
        explode_mapping: true,
        join_mapping: false,
        rolling: false,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("k", 2)],
                schema: schema(&["x", "y", "k"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("n", 4), named("m", 5)],
                schema: schema(&["n", "m"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 9), named("sum", 10), named("len", 11)],
                schema: schema(&["out", "sum", "len"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            ExprNode::Len,
            window(0),
            window(1),
            col("n"),
            col("m"),
            ExprNode::BinaryExpr {
                left: 6,
                right: 7,
                op: "Operator.Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![8],
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![6],
            },
            ExprNode::Agg {
                name: "len".into(),
                args: vec![6],
            },
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "*"),
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y"),
        ]
    );
    for field in ["sum", "len"] {
        assert!(!refs(deps(&result, field)).contains(&("dataframe_0", "k")));
    }

    graph.exprs.insert(5, window(0));
    let result = analyze(&graph).unwrap();
    assert!(!refs(deps(&result, "out")).contains(&("dataframe_0", "k")));
}

#[test]
fn exploded_window_body_sort_is_observed_when_paired() {
    let window = |function| ExprNode::Window {
        function,
        partition_by: vec![2],
        order_by: vec![],
        order_options: None,
        explode_mapping: true,
        join_mapping: false,
        rolling: false,
    };
    let sum = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "g", "w"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("a", 5), named("b", 6)],
                schema: schema(&["a", "b"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 10), named("single", 11)],
                schema: schema(&["out", "single"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("g"),
            col("w"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![3],
                stable: Some(StableSortOptions {
                    descending: vec![false],
                    nulls_last: vec![false],
                }),
            },
            window(4),
            window(1),
            col("a"),
            col("b"),
            ExprNode::BinaryExpr {
                left: 7,
                right: 8,
                op: "Operator.Multiply".into(),
            },
            sum(9),
            sum(7),
        ],
    );
    for projected in [true, false] {
        if !projected {
            graph.nodes.insert(
                2,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("out", 10), named("single", 11)],
                    schema: schema(&["out", "single"]),
                },
            );
            graph.exprs.insert(
                9,
                ExprNode::BinaryExpr {
                    left: 5,
                    right: 6,
                    op: "Operator.Multiply".into(),
                },
            );
            graph.exprs.insert(11, sum(5));
        }
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "out")),
            [
                ("dataframe_0", "g"),
                ("dataframe_0", "w"),
                ("dataframe_0", "x"),
                ("dataframe_0", "y"),
            ],
            "projected={projected}",
        );
        assert_eq!(
            refs(deps(&result, "single")),
            [("dataframe_0", "g"), ("dataframe_0", "x")],
            "projected={projected}",
        );
    }
}

#[test]
fn ordered_scalar_exploded_windows_observe_group_order() {
    let agg = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    let window =
        |function, partition, order_by: Option<(ExprId, WindowOrderOptions)>| ExprNode::Window {
            function,
            partition_by: vec![partition],
            order_by: order_by.map(|(key, _)| key).into_iter().collect(),
            order_options: order_by.map(|(_, options)| options),
            explode_mapping: true,
            join_mapping: false,
            rolling: false,
        };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "g", "w", "k", "other_g"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("k", 4)],
                schema: schema(&["x", "y", "g", "w", "k", "other_g"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("a", 7), named("b", 8)],
                schema: schema(&["a", "b"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![
                    named("out", 12),
                    named("first", 13),
                    named("sum", 14),
                    named("len", 15),
                ],
                schema: schema(&["out", "first", "sum", "len"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("g"),
            col("w"),
            col("k"),
            agg("sum", 0),
            agg("sum", 1),
            window(5, 2, Some((3, WindowOrderOptions::default()))),
            window(6, 2, Some((17, WindowOrderOptions::default()))),
            col("a"),
            col("b"),
            ExprNode::BinaryExpr {
                left: 9,
                right: 10,
                op: "Operator.Multiply".into(),
            },
            agg("sum", 11),
            agg("first", 9),
            agg("sum", 9),
            agg("len", 9),
            col("other_g"),
            col("w"),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "g"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y")
        ],
    );
    assert_eq!(
        refs(deps(&result, "first")),
        [
            ("dataframe_0", "g"),
            ("dataframe_0", "k"),
            ("dataframe_0", "w"),
            ("dataframe_0", "x")
        ],
    );
    for field in ["sum", "len"] {
        let actual = refs(deps(&result, field));
        assert!(!actual.contains(&("dataframe_0", "k")));
        assert!(!actual.contains(&("dataframe_0", "w")));
    }

    let descending = WindowOrderOptions {
        descending: true,
        nulls_last: false,
    };
    let nulls_last = WindowOrderOptions {
        descending: false,
        nulls_last: true,
    };
    for (partition, order_by, partition_name) in [
        (16, Some((17, WindowOrderOptions::default())), "other_g"),
        (2, None, "g"),
        (2, Some((17, descending)), "g"),
        (2, Some((17, nulls_last)), "g"),
    ] {
        graph.exprs.insert(8, window(6, partition, order_by));
        let result = analyze(&graph).unwrap();
        let actual = refs(deps(&result, "out"));
        for field in ["g", partition_name, "k", "w", "x", "y"] {
            assert!(actual.contains(&("dataframe_0", field)), "{actual:?}");
        }
    }
}

#[test]
fn ordered_exploded_window_sum_distinguishes_float_and_exact_inputs() {
    let mut graph = plan(
        [
            memory(0, &["x", "g", "w"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 5)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("w"),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![0],
            },
            ExprNode::Window {
                function: 3,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                explode_mapping: true,
                join_mapping: false,
                rolling: false,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![4],
            },
            ExprNode::Literal {
                value: "1".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::BinaryExpr {
                left: 3,
                right: 6,
                op: "Operator.Plus".into(),
            },
        ],
    );
    for (dtype, observes_order) in [("Int64", false), ("Float64", true), ("Unknown", true)] {
        let PlanNode::DataFrameScan { schema, .. } = graph.nodes.get_mut(&0).unwrap() else {
            unreachable!()
        };
        schema[0].dtype = dtype.into();
        for body in [3, 7] {
            let ExprNode::Window { function, .. } = graph.exprs.get_mut(&4).unwrap() else {
                unreachable!()
            };
            *function = body;
            let result = analyze(&graph).unwrap();
            let actual = refs(deps(&result, "out"));
            assert!(actual.contains(&("dataframe_0", "x")));
            assert_eq!(
                actual.contains(&("dataframe_0", "w")),
                observes_order,
                "{dtype}, body {body}"
            );
        }
    }
}

#[test]
fn exploded_windows_compare_key_epochs_and_body_permutations() {
    let sum = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let window = |function, order_by| ExprNode::Window {
        function,
        partition_by: vec![2],
        order_by,
        order_options: Some(WindowOrderOptions::default()),
        explode_mapping: true,
        join_mapping: false,
        rolling: false,
    };
    let product = |left, right| ExprNode::BinaryExpr {
        left,
        right,
        op: "Operator.Multiply".into(),
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "g", "w", "s", "k"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("key", 8)],
                schema: schema(&["x", "y", "g", "w", "s", "k", "key"]),
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("a", 9), named("b", 10)],
                schema: schema(&["a", "b"]),
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 15)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("g"),
            col("w"),
            col("s"),
            col("k"),
            sum(0),
            sum(1),
            ExprNode::SortBy {
                expr: 3,
                by: vec![4],
                stable: Some(StableSortOptions {
                    descending: vec![false],
                    nulls_last: vec![false],
                }),
            },
            window(6, vec![8]),
            window(7, vec![3]),
            col("a"),
            col("b"),
            col("key"),
            product(9, 10),
            sum(14),
        ],
    );
    for (input, key) in [(0, 8), (2, 8), (1, 13)] {
        let PlanNode::Select { input: parent, .. } = graph.nodes.get_mut(&3).unwrap() else {
            unreachable!()
        };
        *parent = input;
        graph.exprs.insert(9, window(6, vec![key]));
        graph.exprs.insert(
            14,
            if input == 2 {
                product(11, 12)
            } else {
                product(9, 10)
            },
        );
        let result = analyze(&graph).unwrap();
        let actual = refs(deps(&result, "out"));
        for name in ["g", "w", "s", "x", "y"] {
            assert!(
                actual.contains(&("dataframe_0", name)),
                "input {input}: {actual:?}"
            );
        }
    }
    graph.nodes.insert(
        1,
        PlanNode::Sort {
            nulls_last: Some(false),
            input: 0,
            by: vec![named("s", 4)],
            schema: schema(&["x", "y", "g", "w", "s", "k"]),
        },
    );
    for (left, right, keys) in [(0, 1, vec![3]), (0, 1, vec![3, 5]), (6, 7, vec![3, 5])] {
        graph.exprs.insert(9, window(left, keys.clone()));
        graph.exprs.insert(10, window(right, keys));
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "out")),
            [
                ("dataframe_0", "g"),
                ("dataframe_0", "x"),
                ("dataframe_0", "y")
            ]
        );
    }
}

#[test]
fn downstream_window_sum_observes_float_order() {
    let sum = |arg| ExprNode::Agg {
        name: "sum".into(),
        args: vec![arg],
    };
    for (dtype, observes_order) in [("Float64", true), ("Int64", false), ("Unknown", true)] {
        let typed = |names: &[&str]| {
            let mut fields = schema(names);
            fields[0].dtype = dtype.into();
            fields
        };
        let mut source = memory(0, &["x", "g", "w"]);
        let PlanNode::DataFrameScan { schema, .. } = &mut source else {
            unreachable!()
        };
        *schema = typed(&["x", "g", "w"]);
        for projected in [false, true] {
            let graph = plan(
                [
                    source.clone(),
                    PlanNode::Select {
                        input: 0,
                        exprs: vec![named("a", 3)],
                        schema: typed(&["a"]),
                    },
                    PlanNode::Select {
                        input: usize::from(projected),
                        exprs: vec![named("out", 5)],
                        schema: typed(&["out"]),
                    },
                ],
                [
                    col("x"),
                    col("g"),
                    col("w"),
                    ExprNode::Window {
                        function: 0,
                        partition_by: vec![1],
                        order_by: vec![2],
                        order_options: Some(WindowOrderOptions::default()),
                        explode_mapping: true,
                        join_mapping: false,
                        rolling: false,
                    },
                    col("a"),
                    sum(if projected { 4 } else { 3 }),
                ],
            );
            let result = analyze(&graph).unwrap();
            let mut expected = vec![("dataframe_0", "g"), ("dataframe_0", "x")];
            if observes_order {
                expected.insert(1, ("dataframe_0", "w"));
            }
            assert_eq!(
                refs(deps(&result, "out")),
                expected,
                "{dtype}, projected={projected}"
            );
        }
    }
}

#[test]
fn scalar_windows_observe_sorted_key_permutation_only_when_needed() {
    for (explode_mapping, join_mapping) in [(false, false), (false, true), (true, false)] {
        for projected in [false, true] {
            let mut source = memory(0, &["x", "g", "w", "s"]);
            let PlanNode::DataFrameScan { schema: fields, .. } = &mut source else {
                unreachable!()
            };
            fields[0].dtype = "Float64".into();
            let mut projected_schema = fields.clone();
            projected_schema.extend(schema(&["key"]));
            let mut graph = plan(
                [
                    source,
                    PlanNode::HStack {
                        input: 0,
                        exprs: vec![named("key", 4)],
                        schema: projected_schema,
                    },
                    PlanNode::Select {
                        input: usize::from(projected),
                        exprs: vec![named("out", 9)],
                        schema: schema(&["out"]),
                    },
                ],
                [
                    col("x"),
                    col("g"),
                    col("w"),
                    col("s"),
                    ExprNode::SortBy {
                        expr: 2,
                        by: vec![3],
                        stable: None,
                    },
                    col("key"),
                    ExprNode::Agg {
                        name: "sum".into(),
                        args: vec![0],
                    },
                    ExprNode::Window {
                        function: 6,
                        partition_by: vec![1],
                        order_by: vec![if projected { 5 } else { 4 }],
                        order_options: Some(WindowOrderOptions::default()),
                        explode_mapping,
                        join_mapping,
                        rolling: false,
                    },
                    ExprNode::Cast {
                        source_dtype: None,
                        expr: 7,
                        dtype: "Int64".into(),
                        options: None,
                    },
                    ExprNode::Agg {
                        name: "min".into(),
                        args: vec![8],
                    },
                ],
            );
            for (dtype, name, observes_order) in [
                ("Float64", "sum", true),
                ("Int64", "mean", true),
                ("Int64", "first", true),
                ("Int64", "sum", false),
                ("Int64", "count", false),
                ("String", "min", false),
            ] {
                let PlanNode::DataFrameScan { schema: fields, .. } =
                    graph.nodes.get_mut(&0).unwrap()
                else {
                    unreachable!()
                };
                fields[0].dtype = dtype.into();
                let source_fields = fields.clone();
                let PlanNode::HStack { schema: fields, .. } = graph.nodes.get_mut(&1).unwrap()
                else {
                    unreachable!()
                };
                fields[..source_fields.len()].clone_from_slice(&source_fields);
                let ExprNode::Agg {
                    name: reduction, ..
                } = graph.exprs.get_mut(&6).unwrap()
                else {
                    unreachable!()
                };
                *reduction = name.into();
                let result = analyze(&graph).unwrap();
                let mut expected = Vec::new();
                if name == "count" {
                    expected.push(("dataframe_0", "*"));
                }
                expected.push(("dataframe_0", "g"));
                if observes_order {
                    expected.extend([("dataframe_0", "s"), ("dataframe_0", "w")]);
                }
                expected.push(("dataframe_0", "x"));
                assert_eq!(
                    refs(deps(&result, "out")),
                    expected,
                    "{dtype} {name}, explode={explode_mapping}, join={join_mapping}, projected={projected}",
                );
            }
        }
    }
}

#[test]
fn window_reductions_observe_operand_dtype() {
    let binary = |op: &str, right| ExprNode::BinaryExpr {
        left: 0,
        op: op.into(),
        right,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "g", "w"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 8)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("w"),
            literal(),
            ExprNode::Literal {
                value: "1.0".into(),
                dtype: "Float64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            binary("Operator.Plus", 3),
            binary("Operator.Plus", 4),
            binary("Operator.TrueDivide", 3),
            ExprNode::Window {
                function: 9,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                explode_mapping: true,
                join_mapping: false,
                rolling: false,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![0],
            },
        ],
    );
    let cases = ["min", "max", "nan_min", "nan_max"]
        .into_iter()
        .flat_map(|name| {
            [("Int64", false), ("Float64", true)].map(|(dtype, order)| (name, 0, dtype, order))
        })
        .chain([
            ("sum", 5, "Int64", false),
            ("sum", 6, "Int64", true),
            ("sum", 7, "Int64", true),
            ("sum", 10, "Float64", false),
            ("min", 0, "String", false),
            ("max", 0, "Date", false),
            ("min", 0, "Unknown", true),
            ("skew", 0, "Float64", true),
            ("kurtosis", 0, "Float64", true),
            ("entropy", 0, "Float64", true),
            ("median", 0, "Int64", false),
            ("quantile", 0, "UInt64", false),
            ("median", 0, "Float64", true),
            ("quantile", 0, "Float64", true),
            ("sum", 0, "Duration('us')", false),
            ("sum", 11, "String", false),
            ("min", 12, "String", false),
            ("sum", 13, "Duration('us')", false),
            ("sum", 14, "Duration('us')", true),
        ]);
    graph.exprs.insert(10, binary("Operator.Gt", 3));
    for (id, name, options) in [
        (11, "StringFunction.Contains", None),
        (12, "StringFunction.Uppercase", None),
        (
            13,
            "TemporalFunction.TotalSeconds",
            Some("(TemporalFunction.TotalSeconds, False)"),
        ),
        (
            14,
            "TemporalFunction.TotalSeconds",
            Some("(TemporalFunction.TotalSeconds, True)"),
        ),
    ] {
        graph.exprs.insert(
            id,
            ExprNode::Function {
                name: name.into(),
                args: vec![0],
                height: FunctionHeight::Elementwise,
                options: options.map(str::to_owned),
            },
        );
    }
    for (name, arg, dtype, observes_order) in cases {
        let PlanNode::DataFrameScan { schema, .. } = graph.nodes.get_mut(&0).unwrap() else {
            unreachable!()
        };
        schema[0].dtype = dtype.into();
        graph.exprs.insert(
            9,
            ExprNode::Agg {
                name: name.into(),
                args: vec![arg],
            },
        );
        let result = analyze(&graph).unwrap();
        let mut expected = vec![("dataframe_0", "g"), ("dataframe_0", "x")];
        if observes_order {
            expected.insert(1, ("dataframe_0", "w"));
        }
        assert_eq!(
            refs(deps(&result, "out")),
            expected,
            "{name}, {dtype}, arg={arg}"
        );
    }
}

#[test]
fn joined_window_list_reductions_observe_only_relevant_element_order() {
    for projected in [false, true] {
        for (dtype, name, observes_order) in [
            ("Float64", "Sum", true),
            ("Unknown", "Sum", true),
            ("Int64", "Sum", false),
            ("Duration('us')", "Sum", false),
            ("UInt64", "Median", false),
            ("Float64", "Median", true),
            ("Int64", "First", true),
            ("Int64", "Length", false),
            ("Int64", "Mean", true),
            ("Float64", "Min", true),
            ("String", "Max", false),
            ("List(Struct({'x': Int64}))", "Min", false),
            ("List(Struct({'x': Float64}))", "Min", true),
            ("Float64", "NUnique", false),
            ("Int64", "ArgMin", true),
        ] {
            let mut source = memory(0, &["x", "g", "w"]);
            let PlanNode::DataFrameScan { schema: fields, .. } = &mut source else {
                unreachable!()
            };
            fields[0].dtype = dtype.into();
            let mut lists = schema(&["items"]);
            lists[0].dtype = format!("List({dtype})");
            let graph = plan(
                [
                    source,
                    PlanNode::Select {
                        input: 0,
                        exprs: vec![named("items", 3)],
                        schema: lists,
                    },
                    PlanNode::Select {
                        input: usize::from(projected),
                        exprs: vec![named("out", 5)],
                        schema: schema(&["out"]),
                    },
                ],
                [
                    col("x"),
                    col("g"),
                    col("w"),
                    ExprNode::Window {
                        function: 0,
                        partition_by: vec![1],
                        order_by: vec![2],
                        order_options: Some(WindowOrderOptions::default()),
                        explode_mapping: false,
                        join_mapping: true,
                        rolling: false,
                    },
                    col("items"),
                    ExprNode::Function {
                        name: format!("ListFunction.{name}"),
                        args: vec![if projected { 4 } else { 3 }],
                        height: FunctionHeight::Elementwise,
                        options: None,
                    },
                ],
            );
            let result = analyze(&graph).unwrap();
            let mut expected = vec![("dataframe_0", "*"), ("dataframe_0", "g")];
            if observes_order {
                expected.push(("dataframe_0", "w"));
            }
            if name != "Length" {
                expected.push(("dataframe_0", "x"));
            }
            assert_eq!(
                refs(deps(&result, "out")),
                expected,
                "{projected} {dtype} {name}"
            );
        }
    }
}

#[test]
fn float_literal_reductions_do_not_observe_frame_sort() {
    let sum = |arg| ExprNode::Agg {
        name: "sum".into(),
        args: vec![arg],
    };
    let graph = plan(
        [
            memory(0, &["x", "w"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 0)],
                schema: schema(&["x", "w"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![
                    named("constant", 3),
                    named("dependent", 5),
                    named("wrapped", 7),
                    named("series", 9),
                ],
                schema: schema(&["constant", "dependent", "wrapped", "series"]),
            },
        ],
        [
            col("w"),
            col("x"),
            ExprNode::Literal {
                value: "1.5".into(),
                dtype: "Float64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            sum(2),
            ExprNode::BinaryExpr {
                left: 1,
                op: "Operator.Plus".into(),
                right: 2,
            },
            sum(4),
            ExprNode::Agg {
                name: "first".into(),
                args: vec![2],
            },
            sum(6),
            ExprNode::Literal {
                value: "literal series".into(),
                dtype: "Float64".into(),
                is_series: true,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            sum(8),
        ],
    );
    let result = analyze(&graph).unwrap();
    for name in ["constant", "wrapped", "series"] {
        assert!(deps(&result, name).is_empty(), "{name}");
    }
    assert_eq!(
        refs(deps(&result, "dependent")),
        [("dataframe_0", "w"), ("dataframe_0", "x")]
    );
}

#[test]
fn ordered_window_scalar_body_tracks_its_actual_operand_order() {
    let aggregate = |name: &str, args| ExprNode::Agg {
        name: name.into(),
        args,
    };
    for (join_mapping, explode_mapping) in [(false, false), (true, false), (false, true)] {
        let window = |function| ExprNode::Window {
            function,
            partition_by: vec![1],
            order_by: vec![2],
            order_options: Some(WindowOrderOptions::default()),
            explode_mapping,
            join_mapping,
            rolling: false,
        };
        let outputs = ["min", "paired", "first"];
        let graph = plan(
            [
                memory(0, &["x", "g"]),
                memory(1, &["w", "s"]),
                PlanNode::Sort {
                    nulls_last: Some(false),
                    input: 1,
                    by: vec![named("s", 3)],
                    schema: schema(&["w", "s"]),
                },
                PlanNode::HConcat {
                    inputs: vec![0, 2],
                    strict: false,
                    schema: schema(&["x", "g", "w", "s"]),
                },
                PlanNode::Select {
                    input: 3,
                    exprs: vec![named("min", 8), named("paired", 9), named("first", 11)],
                    schema: schema(&outputs),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                col("s"),
                ExprNode::Sort {
                    expr: 0,
                    descending: false,
                    nulls_last: Some(false),
                },
                ExprNode::BinaryExpr {
                    left: 4,
                    op: "Operator.Multiply".into(),
                    right: 0,
                },
                aggregate("min", vec![4]),
                aggregate("sum", vec![5]),
                window(6),
                window(7),
                aggregate("first", vec![4]),
                window(10),
            ],
        );
        let result = analyze(&graph).unwrap();
        let mut expected = vec![
            ("dataframe_0", "*"),
            ("dataframe_0", "g"),
            ("dataframe_0", "x"),
            ("dataframe_1", "*"),
        ];
        assert_eq!(refs(deps(&result, "min")), expected);
        assert_eq!(refs(deps(&result, "first")), expected);
        expected.extend([("dataframe_1", "s"), ("dataframe_1", "w")]);
        assert_eq!(refs(deps(&result, "paired")), expected);
    }
}

#[test]
fn list_unique_keeps_input_order_until_an_exact_sort() {
    let list = |operation, arg| ExprNode::Function {
        name: format!("ListFunction.{operation}"),
        args: vec![arg],
        height: FunctionHeight::Elementwise,
        options: None,
    };
    let graph = plan(
        [
            memory(0, &["x", "g", "w"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("unique", 5), named("sorted", 7)],
                schema: schema(&["unique", "sorted"]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("w"),
            ExprNode::Window {
                function: 0,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                explode_mapping: false,
                join_mapping: true,
                rolling: false,
            },
            list("Unique", 3),
            list("First", 4),
            list("Sort", 4),
            list("First", 6),
        ],
    );
    let result = analyze(&graph).unwrap();
    for (field, order) in [("unique", true), ("sorted", false)] {
        let mut expected = vec![("dataframe_0", "*"), ("dataframe_0", "g")];
        if order {
            expected.push(("dataframe_0", "w"));
        }
        expected.push(("dataframe_0", "x"));
        assert_eq!(refs(deps(&result, field)), expected);
    }
}

#[test]
fn list_aggregation_binds_element_dtype_order_and_length() {
    for dtype in ["Int64", "Float64"] {
        let mut source = memory(0, &["x", "g", "w"]);
        let PlanNode::DataFrameScan { schema: fields, .. } = &mut source else {
            unreachable!()
        };
        fields[0].dtype = dtype.into();
        let list_agg = |function| ExprNode::ListAgg { input: 3, function };
        let agg = |name: &str| ExprNode::Agg {
            name: name.into(),
            args: vec![4],
        };
        let result = analyze(&plan(
            [
                source,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("size", 8), named("min", 9), named("first", 10)],
                    schema: schema(&["size", "min", "first"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                ExprNode::Window {
                    function: 0,
                    partition_by: vec![1],
                    order_by: vec![2],
                    order_options: Some(WindowOrderOptions::default()),
                    explode_mapping: false,
                    join_mapping: true,
                    rolling: false,
                },
                ExprNode::Element,
                ExprNode::Len,
                agg("min"),
                agg("first"),
                list_agg(5),
                list_agg(6),
                list_agg(7),
            ],
        ))
        .unwrap();
        assert_eq!(
            refs(deps(&result, "size")),
            [("dataframe_0", "*"), ("dataframe_0", "g")]
        );
        let mut expected = vec![
            ("dataframe_0", "*"),
            ("dataframe_0", "g"),
            ("dataframe_0", "x"),
        ];
        if dtype == "Float64" {
            expected.insert(2, ("dataframe_0", "w"));
        }
        assert_eq!(refs(deps(&result, "min")), expected);
        if dtype == "Int64" {
            expected.insert(2, ("dataframe_0", "w"));
        }
        assert_eq!(refs(deps(&result, "first")), expected);
    }
}

#[test]
fn joined_window_list_positions_follow_changing_height_and_exact_sorts() {
    let window = |function| ExprNode::Window {
        function,
        partition_by: vec![1],
        order_by: vec![2],
        order_options: Some(WindowOrderOptions::default()),
        explode_mapping: false,
        join_mapping: true,
        rolling: false,
    };
    let first = |input| ExprNode::Function {
        name: "ListFunction.First".into(),
        args: vec![input],
        height: FunctionHeight::Elementwise,
        options: None,
    };
    for (body, observes_order) in [
        ("unique", true),
        ("unique_stable", true),
        ("unique_counts", true),
        ("drop_nulls", true),
        ("sort", false),
    ] {
        let result = expressions([
            col("a"),
            col("b"),
            col("c"),
            if body == "sort" {
                ExprNode::Sort {
                    expr: 0,
                    descending: false,
                    nulls_last: Some(false),
                }
            } else {
                ExprNode::Function {
                    name: body.into(),
                    args: vec![0],
                    height: FunctionHeight::Changing,
                    options: None,
                }
            },
            window(3),
            first(4),
        ]);
        let fields = refs(deps(&result, "out"));
        assert_eq!(
            fields.contains(&("dataframe_0", "c")),
            observes_order,
            "{body}"
        );
    }
}

#[test]
fn joined_window_sort_canonicalizes_distinct_values_only_for_exact_scalars() {
    for (dtype, observes_order) in [
        ("Int64", false),
        ("Float64", true),
        ("List(Int64)", true),
        ("Unknown", true),
    ] {
        let mut source = memory(0, &["x", "g", "w"]);
        let PlanNode::DataFrameScan { schema: fields, .. } = &mut source else {
            unreachable!()
        };
        fields[0].dtype = dtype.into();
        let result = analyze(&plan(
            [
                source,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("out", 7)],
                    schema: schema(&["out"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                ExprNode::Function {
                    name: "reverse".into(),
                    args: vec![0],
                    height: FunctionHeight::Preserving,
                    options: None,
                },
                ExprNode::Function {
                    name: "unique_stable".into(),
                    args: vec![3],
                    height: FunctionHeight::Changing,
                    options: None,
                },
                ExprNode::Sort {
                    expr: 4,
                    descending: false,
                    nulls_last: Some(false),
                },
                ExprNode::Window {
                    function: 5,
                    partition_by: vec![1],
                    order_by: vec![2],
                    order_options: Some(WindowOrderOptions::default()),
                    explode_mapping: false,
                    join_mapping: true,
                    rolling: false,
                },
                ExprNode::Function {
                    name: "ListFunction.First".into(),
                    args: vec![6],
                    height: FunctionHeight::Elementwise,
                    options: None,
                },
            ],
        ))
        .unwrap();
        let fields = refs(deps(&result, "out"));
        assert_eq!(
            fields.contains(&("dataframe_0", "w")),
            observes_order,
            "{dtype}"
        );
    }
}

#[test]
fn collected_list_aggregation_tracks_length_and_first_independently() {
    for (name, height, length_uses_values) in [
        ("reverse", FunctionHeight::Preserving, false),
        ("unique_stable", FunctionHeight::Changing, true),
        ("drop_nulls", FunctionHeight::Changing, true),
    ] {
        let result = analyze(&plan(
            [
                memory(0, &["x", "g", "w"]),
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("size", 7), named("first", 8)],
                    schema: schema(&["size", "first"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                ExprNode::Window {
                    function: 0,
                    partition_by: vec![1],
                    order_by: vec![2],
                    order_options: Some(WindowOrderOptions::default()),
                    explode_mapping: false,
                    join_mapping: true,
                    rolling: false,
                },
                ExprNode::Element,
                ExprNode::Function {
                    name: name.into(),
                    args: vec![4],
                    height,
                    options: None,
                },
                ExprNode::ListAgg {
                    input: 3,
                    function: 5,
                },
                ExprNode::Function {
                    name: "ListFunction.Length".into(),
                    args: vec![6],
                    height: FunctionHeight::Elementwise,
                    options: None,
                },
                ExprNode::Function {
                    name: "ListFunction.First".into(),
                    args: vec![6],
                    height: FunctionHeight::Elementwise,
                    options: None,
                },
            ],
        ))
        .unwrap();
        let mut length = vec![("dataframe_0", "*"), ("dataframe_0", "g")];
        if length_uses_values {
            length.push(("dataframe_0", "x"));
        }
        assert_eq!(refs(deps(&result, "size")), length, "{name}");
        assert_eq!(result.fields["size"].confidence, Confidence::Exact);
        assert_eq!(
            refs(deps(&result, "first")),
            [
                ("dataframe_0", "*"),
                ("dataframe_0", "g"),
                ("dataframe_0", "w"),
                ("dataframe_0", "x")
            ],
            "{name}"
        );
    }
}

#[test]
fn literal_list_aggregation_changes_projection_height_only_when_broadcast() {
    for (body, expected) in [
        (
            ExprNode::Function {
                name: "abs".into(),
                args: vec![3],
                height: FunctionHeight::Elementwise,
                options: None,
            },
            vec![("dataframe_0", "*"), ("dataframe_0", "b")],
        ),
        (
            ExprNode::Agg {
                name: "first".into(),
                args: vec![3],
            },
            vec![("dataframe_0", "*")],
        ),
    ] {
        let result = analyze(&plan(
            [
                memory(0, &["a", "b"]),
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("v", 5)],
                    schema: schema(&["v"]),
                },
                PlanNode::Select {
                    input: 1,
                    exprs: vec![named("out", 6)],
                    schema: schema(&["out"]),
                },
            ],
            [
                col("a"),
                col("b"),
                ExprNode::Window {
                    function: 0,
                    partition_by: vec![1],
                    order_by: vec![],
                    order_options: None,
                    join_mapping: true,
                    explode_mapping: false,
                    rolling: false,
                },
                literal(),
                body,
                ExprNode::ListAgg {
                    input: 2,
                    function: 4,
                },
                ExprNode::Len,
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&result, "out")), expected);
    }
}

#[test]
fn literal_list_aggregation_observes_list_cardinality() {
    let result = expressions([
        col("a"),
        col("b"),
        ExprNode::Window {
            function: 0,
            partition_by: vec![1],
            order_by: vec![],
            order_options: None,
            explode_mapping: false,
            join_mapping: true,
            rolling: false,
        },
        literal(),
        ExprNode::ListAgg {
            input: 2,
            function: 3,
        },
        ExprNode::Agg {
            name: "sum".into(),
            args: vec![4],
        },
    ]);
    assert_eq!(
        refs(deps(&result, "out")),
        [("dataframe_0", "*"), ("dataframe_0", "b")]
    );
}

#[test]
fn unparsed_list_slice_bound_can_observe_elements_and_their_order() {
    let result = expressions([
        col("a"),
        col("b"),
        col("c"),
        ExprNode::Window {
            function: 0,
            partition_by: vec![1],
            order_by: vec![2],
            order_options: Some(WindowOrderOptions::default()),
            explode_mapping: false,
            join_mapping: true,
            rolling: false,
        },
        ExprNode::Element,
        literal(),
        ExprNode::Opaque {
            description: "unrecognized positional argument".into(),
            referenced_columns: vec![],
        },
        ExprNode::Slice {
            input: 4,
            offset: 5,
            length: 6,
        },
        ExprNode::Agg {
            name: "len".into(),
            args: vec![7],
        },
        ExprNode::ListAgg {
            input: 3,
            function: 8,
        },
    ]);
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "*"),
            ("dataframe_0", "a"),
            ("dataframe_0", "b"),
            ("dataframe_0", "c"),
        ]
    );
}

#[test]
fn list_lengths_mask_original_values() {
    for body in [
        ExprNode::Len,
        ExprNode::Agg {
            name: "len".into(),
            args: vec![1],
        },
        ExprNode::Function {
            name: "abs".into(),
            args: vec![2],
            height: FunctionHeight::Elementwise,
            options: None,
        },
        ExprNode::Function {
            name: "abs".into(),
            args: vec![4],
            height: FunctionHeight::Elementwise,
            options: None,
        },
        ExprNode::BinaryExpr {
            left: 2,
            op: "Operator.Plus".into(),
            right: 3,
        },
        ExprNode::Cast {
            source_dtype: None,
            expr: 2,
            dtype: "Int64".into(),
            options: Some(0),
        },
    ] {
        let result = expressions([
            col("a"),
            ExprNode::Element,
            ExprNode::Len,
            literal(),
            ExprNode::Agg {
                name: "len".into(),
                args: vec![1],
            },
            body,
            ExprNode::ListAgg {
                input: 0,
                function: 5,
            },
        ]);
        let deps = deps(&result, "out");
        assert_eq!(refs(deps), [("dataframe_0", "a")]);
        assert!(deps[0].transformations.iter().any(|step| {
            (step.r#type, &step.subtype, step.masking) == (Direct, &Some(Aggregation), true)
        }));
        assert!(deps[0].transformations.iter().all(|step| step.masking));
    }
}

#[test]
fn inline_exact_list_aggregation_and_string_parsing_ignore_window_order() {
    for (dtype, body, observes_order) in [
        ("List(Int64)", "min", false),
        ("List(Float64)", "min", true),
        ("List(Int64)", "mean", true),
        ("List(String)", "min", false),
        ("String", "StringFunction.ToInteger", false),
    ] {
        let mut source = memory(0, &["x", "g", "w"]);
        let PlanNode::DataFrameScan { schema, .. } = &mut source else {
            unreachable!()
        };
        schema[0].dtype = dtype.into();
        let operand = if dtype == "String" {
            ExprNode::Function {
                name: body.into(),
                args: vec![0, 3],
                height: FunctionHeight::Elementwise,
                options: None,
            }
        } else {
            ExprNode::ListAgg {
                input: 0,
                function: 6,
            }
        };
        let result = analyze(&plan(
            [
                source,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("out", 9)],
                    schema: super::schema(&["out"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                literal(),
                ExprNode::Element,
                ExprNode::Function {
                    name: "StringFunction.ToInteger".into(),
                    args: vec![4, 3],
                    height: FunctionHeight::Elementwise,
                    options: None,
                },
                ExprNode::Agg {
                    name: body.into(),
                    args: vec![if dtype == "List(String)" { 5 } else { 4 }],
                },
                operand,
                ExprNode::Agg {
                    name: "sum".into(),
                    args: vec![7],
                },
                ExprNode::Window {
                    function: 8,
                    partition_by: vec![1],
                    order_by: vec![2],
                    order_options: Some(WindowOrderOptions::default()),
                    explode_mapping: false,
                    join_mapping: false,
                    rolling: false,
                },
            ],
        ))
        .unwrap();
        let fields = refs(deps(&result, "out"));
        assert!(fields.contains(&("dataframe_0", "x")));
        assert_eq!(
            fields.contains(&("dataframe_0", "w")),
            observes_order,
            "{dtype} {body}"
        );
    }
}

#[test]
fn list_statistics_aggregate_values_and_observe_element_order() {
    for name in ["skew", "kurtosis", "entropy"] {
        let result = expressions([
            col("a"),
            col("b"),
            col("c"),
            ExprNode::Window {
                function: 0,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                explode_mapping: false,
                join_mapping: true,
                rolling: false,
            },
            ExprNode::Element,
            ExprNode::Agg {
                name: name.into(),
                args: vec![4],
            },
            ExprNode::ListAgg {
                input: 3,
                function: 5,
            },
        ]);
        let fields = deps(&result, "out");
        let input = fields.iter().find(|dep| dep.field == "a").unwrap();
        assert!(has(input, Direct, Aggregation), "{name}");
        assert!(refs(fields).contains(&("dataframe_0", "c")), "{name}");
    }
}

#[test]
fn positional_window_after_sort_observes_order_for_ties_and_row_mapping() {
    for (dtype, by_key, stable, scalar, observes_order) in [
        ("Int64", false, false, true, false),
        ("Float64", false, false, true, true),
        ("Unknown", false, false, true, true),
        ("List(Int64)", false, false, true, true),
        ("Int64", true, true, true, true),
        ("Int64", true, false, true, true),
        ("Int64", false, false, false, true),
    ] {
        let mut source = memory(0, &["x", "g", "w", "y"]);
        let PlanNode::DataFrameScan { schema, .. } = &mut source else {
            unreachable!()
        };
        schema[0].dtype = dtype.into();
        let sort = if by_key {
            ExprNode::SortBy {
                expr: 0,
                by: vec![3],
                stable: stable.then_some(StableSortOptions {
                    descending: vec![false],
                    nulls_last: vec![false],
                }),
            }
        } else {
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            }
        };
        let result = analyze(&plan(
            [
                source,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("out", 6)],
                    schema: super::schema(&["out"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                col("y"),
                sort,
                ExprNode::Agg {
                    name: "first".into(),
                    args: vec![4],
                },
                ExprNode::Window {
                    function: if scalar { 5 } else { 4 },
                    partition_by: vec![1],
                    order_by: vec![2],
                    order_options: Some(WindowOrderOptions::default()),
                    explode_mapping: false,
                    join_mapping: false,
                    rolling: false,
                },
            ],
        ))
        .unwrap();
        let fields = refs(deps(&result, "out"));
        assert!(fields.contains(&("dataframe_0", "x")));
        assert_eq!(
            fields.contains(&("dataframe_0", "w")),
            observes_order,
            "{dtype}, {by_key}, {scalar}"
        );
    }
}

#[test]
fn order_sensitive_pairing_survives_integer_sum_in_windows_and_lists() {
    for name in ["reverse", "shift"] {
        for (list, join, explode) in [
            (false, false, false),
            (false, true, false),
            (false, false, true),
            (true, true, false),
        ] {
            let window = |function| ExprNode::Window {
                function,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                join_mapping: join,
                explode_mapping: explode,
                rolling: false,
            };
            let result = expressions([
                col("a"),
                col("b"),
                col("c"),
                if list { ExprNode::Element } else { col("a") },
                literal(),
                ExprNode::Function {
                    name: name.into(),
                    args: if name == "shift" { vec![3, 4] } else { vec![3] },
                    height: FunctionHeight::Preserving,
                    options: None,
                },
                ExprNode::BinaryExpr {
                    left: 5,
                    op: "Operator.Multiply".into(),
                    right: 3,
                },
                ExprNode::Agg {
                    name: "sum".into(),
                    args: vec![6],
                },
                window(0),
                if list {
                    ExprNode::ListAgg {
                        input: 8,
                        function: 7,
                    }
                } else {
                    window(7)
                },
            ]);
            let mut expected = vec![
                ("dataframe_0", "a"),
                ("dataframe_0", "b"),
                ("dataframe_0", "c"),
            ];
            if list {
                expected.insert(0, ("dataframe_0", "*"));
            }
            assert_eq!(
                refs(deps(&result, "out")),
                expected,
                "{name}, {list}, {join}, {explode}"
            );
            assert_eq!(result.fields["out"].confidence, Confidence::Exact);
        }
    }
}

#[test]
fn list_aggregation_scalar_reducers_preserve_frame_height() {
    for (dtype, name, ordered) in [
        ("Int64", "min", false),
        ("Float64", "min", true),
        ("Int64", "first_non_null", true),
        ("Int64", "last_non_null", true),
        ("Int64", "item", true),
    ] {
        let mut source = memory(0, &["x", "g", "w"]);
        let PlanNode::DataFrameScan { schema: fields, .. } = &mut source else {
            unreachable!()
        };
        fields[0].dtype = dtype.into();
        let result = analyze(&plan(
            [
                source,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("value", 6)],
                    schema: schema(&["value"]),
                },
                PlanNode::MapFunction {
                    input: 1,
                    function: MapFunctionKind::RowIndex {
                        name: "i".into(),
                        offset: 0,
                    },
                    schema: schema(&["i", "value"]),
                },
                PlanNode::Select {
                    input: 2,
                    exprs: vec![named("value", 7), named("height", 9)],
                    schema: schema(&["value", "height"]),
                },
            ],
            [
                col("x"),
                col("g"),
                col("w"),
                ExprNode::Window {
                    function: 0,
                    partition_by: vec![1],
                    order_by: vec![2],
                    order_options: Some(WindowOrderOptions::default()),
                    join_mapping: true,
                    explode_mapping: false,
                    rolling: false,
                },
                ExprNode::Element,
                ExprNode::Agg {
                    name: name.into(),
                    args: vec![4],
                },
                ExprNode::ListAgg {
                    input: 3,
                    function: 5,
                },
                col("value"),
                col("i"),
                ExprNode::Agg {
                    name: "max".into(),
                    args: vec![8],
                },
            ],
        ))
        .unwrap();
        let mut expected = vec![
            ("dataframe_0", "*"),
            ("dataframe_0", "g"),
            ("dataframe_0", "x"),
        ];
        if ordered {
            expected.insert(2, ("dataframe_0", "w"));
        }
        assert_eq!(refs(deps(&result, "value")), expected, "{dtype}, {name}");
        assert_eq!(refs(deps(&result, "height")), [("dataframe_0", "*")]);
    }
}

#[test]
fn nested_list_aggregation_preserves_length_lineage() {
    for (name, expected) in [
        ("reverse", vec![("dataframe_0", "*"), ("dataframe_0", "b")]),
        (
            "unique_stable",
            vec![
                ("dataframe_0", "*"),
                ("dataframe_0", "a"),
                ("dataframe_0", "b"),
            ],
        ),
    ] {
        let result = expressions([
            col("a"),
            col("b"),
            col("c"),
            ExprNode::Window {
                function: 0,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                join_mapping: true,
                explode_mapping: false,
                rolling: false,
            },
            ExprNode::Element,
            ExprNode::Function {
                name: name.into(),
                args: vec![4],
                height: if name == "reverse" {
                    FunctionHeight::Preserving
                } else {
                    FunctionHeight::Changing
                },
                options: None,
            },
            ExprNode::ListAgg {
                input: 3,
                function: 5,
            },
            ExprNode::Function {
                name: "reverse".into(),
                args: vec![4],
                height: FunctionHeight::Preserving,
                options: None,
            },
            ExprNode::ListAgg {
                input: 6,
                function: 7,
            },
            ExprNode::Len,
            ExprNode::ListAgg {
                input: 8,
                function: 9,
            },
        ]);
        assert_eq!(refs(deps(&result, "out")), expected, "{name}");
        assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    }
}

#[test]
fn exact_sort_preserves_order_dependencies_that_change_values() {
    for (body, label) in [
        (
            ExprNode::BinaryExpr {
                left: 3,
                op: "Operator.Multiply".into(),
                right: 0,
            },
            "positional product",
        ),
        (
            ExprNode::Slice {
                input: 0,
                offset: 4,
                length: 4,
            },
            "head",
        ),
    ] {
        let result = expressions([
            col("a"),
            col("b"),
            col("c"),
            ExprNode::Function {
                name: "reverse".into(),
                args: vec![0],
                height: FunctionHeight::Preserving,
                options: None,
            },
            literal(),
            body,
            ExprNode::Sort {
                expr: 5,
                descending: false,
                nulls_last: Some(false),
            },
            ExprNode::Window {
                function: 6,
                partition_by: vec![1],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                join_mapping: true,
                explode_mapping: false,
                rolling: false,
            },
            ExprNode::Function {
                name: "ListFunction.First".into(),
                args: vec![7],
                height: FunctionHeight::Elementwise,
                options: None,
            },
        ]);
        assert_eq!(
            refs(deps(&result, "out")),
            [
                ("dataframe_0", "*"),
                ("dataframe_0", "a"),
                ("dataframe_0", "b"),
                ("dataframe_0", "c")
            ],
            "{label}"
        );
    }
}

#[test]
fn nested_list_broadcast_preserves_frame_height_dependencies() {
    let result = analyze(&plan(
        [
            memory(0, &["x", "g"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("v", 7)],
                schema: schema(&["v"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 8)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("g"),
            ExprNode::Window {
                function: 0,
                partition_by: vec![1],
                order_by: vec![],
                order_options: None,
                join_mapping: true,
                explode_mapping: false,
                rolling: false,
            },
            ExprNode::Element,
            ExprNode::Agg {
                name: "implode".into(),
                args: vec![3],
            },
            literal(),
            ExprNode::ListAgg {
                input: 4,
                function: 5,
            },
            ExprNode::ListAgg {
                input: 2,
                function: 6,
            },
            ExprNode::Len,
        ],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [("dataframe_0", "*"), ("dataframe_0", "g")]
    );
}

#[test]
fn unique_literal_series_keeps_alignment_without_reading_frame_order() {
    let result = expressions([
        ExprNode::Literal {
            value: "[1, 2, 3]".into(),
            dtype: "Int64".into(),
            is_series: true,
            known_len: Some(3),
            non_null: Some(true),
            all_null: false,
        },
        ExprNode::Function {
            name: "unique_stable".into(),
            args: vec![0],
            height: FunctionHeight::Changing,
            options: None,
        },
        col("a"),
        col("b"),
        ExprNode::SortBy {
            expr: 2,
            by: vec![3],
            stable: None,
        },
        ExprNode::BinaryExpr {
            left: 1,
            op: "Operator.Multiply".into(),
            right: 4,
        },
        ExprNode::Agg {
            name: "sum".into(),
            args: vec![5],
        },
    ]);
    assert_eq!(
        refs(deps(&result, "out")),
        [("dataframe_0", "a"), ("dataframe_0", "b")]
    );
}

#[test]
fn reverse_alignment_is_shared_and_reversible() {
    let reverse = |expr| ExprNode::Function {
        name: "reverse".into(),
        args: vec![expr],
        height: FunctionHeight::Preserving,
        options: None,
    };
    for (right, order_dependent) in [(4, false), (0, true), (5, false)] {
        let result = expressions([
            col("a"),
            col("b"),
            col("c"),
            reverse(0),
            reverse(1),
            reverse(3),
            ExprNode::BinaryExpr {
                left: if right == 5 { 0 } else { 3 },
                op: "Operator.Multiply".into(),
                right,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![6],
            },
            ExprNode::Window {
                function: 7,
                partition_by: vec![],
                order_by: vec![2],
                order_options: Some(WindowOrderOptions::default()),
                join_mapping: false,
                explode_mapping: false,
                rolling: false,
            },
        ]);
        assert_eq!(
            refs(deps(&result, "out")).contains(&("dataframe_0", "c")),
            order_dependent
        );
    }
}

#[test]
fn masked_list_aggregation_absorbs_transformed_receiver_null_path() {
    let result = expressions([
        col("a"),
        ExprNode::Cast {
            source_dtype: None,
            expr: 0,
            dtype: "List(Int64)".into(),
            options: None,
        },
        ExprNode::Len,
        ExprNode::ListAgg {
            input: 1,
            function: 2,
        },
        ExprNode::Function {
            name: "abs".into(),
            args: vec![3],
            height: FunctionHeight::Elementwise,
            options: None,
        },
    ]);
    let [dep] = deps(&result, "out") else {
        panic!("expected a single list source");
    };
    let [abs] = dep
        .transformations
        .iter()
        .filter(|step| step.description == "abs")
        .collect::<Vec<_>>()[..]
    else {
        panic!("expected a single abs transformation");
    };
    assert_eq!(
        (abs.r#type, &abs.subtype, abs.masking),
        (Direct, &Some(Transformation), true)
    );
}

#[test]
fn materialized_reverse_respects_row_and_partition_boundaries() {
    let columns = schema(&["x", "y", "w", "g", "keep"]);
    let extended = schema(&["x", "y", "w", "g", "keep", "rx", "ry", "rp", "rl"]);
    let reverse = |arg| ExprNode::Function {
        name: "reverse".into(),
        args: vec![arg],
        height: FunctionHeight::Preserving,
        options: None,
    };
    let multiply = |left, right| ExprNode::BinaryExpr {
        left,
        op: "Operator.Multiply".into(),
        right,
    };
    let sum = |arg| ExprNode::Agg {
        name: "sum".into(),
        args: vec![arg],
    };
    let select = |input, arg| PlanNode::Select {
        input,
        exprs: vec![named("out", arg)],
        schema: schema(&["out"]),
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "w", "g", "keep"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 2)],
                schema: columns,
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![
                    named("rx", 6),
                    named("ry", 7),
                    named("rp", 9),
                    named("rl", 11),
                ],
                schema: extended.clone(),
            },
            PlanNode::GroupBy {
                input: 2,
                kind: GroupKind::Keys,
                maintain_order: false,
                keys: vec![named("g", 3)],
                aggs: vec![named("out", 22)],
                schema: schema(&["g", "out"]),
            },
            select(2, 23),
            PlanNode::Filter {
                input: 2,
                predicate: named("keep", 4),
                schema: extended.clone(),
            },
            select(5, 22),
            PlanNode::Slice {
                input: 2,
                offset: 0,
                len: Some(3),
                schema: extended,
            },
            select(7, 22),
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::RowIndex {
                    name: "i".into(),
                    offset: 0,
                },
                schema: schema(&["i", "x", "y", "w", "g", "keep", "rx", "ry", "rp", "rl"]),
            },
            select(9, 22),
            select(9, 25),
            select(2, 27),
            select(2, 28),
            select(2, 29),
            select(2, 30),
            PlanNode::Select {
                input: 2,
                exprs: vec![named("x", 0), named("rx", 12), named("idx", 32)],
                schema: schema(&["x", "rx", "idx"]),
            },
            select(16, 22),
            select(16, 35),
            select(2, 36),
        ],
        [
            col("x"),
            col("y"),
            col("w"),
            col("g"),
            col("keep"),
            ExprNode::Len,
            reverse(0),
            reverse(1),
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![31, 5],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            reverse(8),
            ExprNode::Literal {
                value: "[1, 2, 3]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(3),
                non_null: Some(true),
                all_null: false,
            },
            reverse(10),
            col("rx"),
            col("ry"),
            col("rp"),
            col("rl"),
            col("i"),
            literal(),
            reverse(12),
            multiply(18, 0),
            multiply(18, 16),
            multiply(12, 13),
            sum(19),
            ExprNode::Window {
                function: 22,
                partition_by: vec![3],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            multiply(12, 14),
            sum(20),
            multiply(12, 15),
            sum(24),
            sum(26),
            sum(21),
            ExprNode::Window {
                function: 22,
                partition_by: vec![17],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![31, 5],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            col("idx"),
            multiply(18, 33),
            sum(34),
            ExprNode::Window {
                function: 22,
                partition_by: vec![17],
                order_by: vec![0],
                order_options: Some(WindowOrderOptions::default()),
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            ExprNode::Agg {
                name: "first".into(),
                args: vec![17],
            },
            ExprNode::Cast {
                source_dtype: None,
                expr: 5,
                dtype: "Int16".into(),
                options: Some(0),
            },
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![31, 38],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
        ],
    );

    for (root, expected) in [
        (3, &["g", "w", "x"][..]),
        (4, &["g", "w", "x"][..]),
        (6, &["keep", "w", "x"][..]),
        (8, &["w", "x"][..]),
        (10, &["x"][..]),
        (11, &["w", "x"][..]),
        (12, &["*", "w", "x"][..]),
        (13, &["w", "x"][..]),
        (14, &["x", "y"][..]),
        (15, &["x"][..]),
        (17, &["x"][..]),
        (18, &["w", "x"][..]),
        (19, &["w", "x"][..]),
    ] {
        graph.root = root;
        let result = analyze(&graph).unwrap();
        let fields: Vec<_> = deps(&result, "out")
            .iter()
            .map(|dep| dep.field.as_str())
            .collect();
        assert_eq!(fields, expected, "root {root}");
    }

    let ExprNode::Window { partition_by, .. } = graph.exprs.get_mut(&30).unwrap() else {
        unreachable!();
    };
    *partition_by = vec![37];
    graph.root = 15;
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "out")), [("dataframe_0", "x")]);

    for (index, used) in [(10, &["w", "x"][..]), (39, &["w", "x"][..])] {
        let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&16).unwrap() else {
            unreachable!();
        };
        exprs[2].expr = index;
        for (root, expected) in [(17, &["x"][..]), (18, used)] {
            graph.root = root;
            let result = analyze(&graph).unwrap();
            let fields: Vec<_> = deps(&result, "out")
                .iter()
                .map(|dep| dep.field.as_str())
                .collect();
            assert_eq!(fields, expected, "root {root}, projected series {index}");
        }
    }
}

#[test]
fn list_aggregation_height_distinguishes_anchored_and_broadcast_bodies() {
    let mut lists = schema(&["x"]);
    lists[0].dtype = "List(Int64)".into();
    let mut graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: lists,
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("v", 9)],
                schema: schema(&["v"]),
            },
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::RowIndex {
                    name: "i".into(),
                    offset: 0,
                },
                schema: schema(&["i", "v"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 11)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            ExprNode::Element,
            ExprNode::Agg {
                name: "implode".into(),
                args: vec![1],
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![1],
            },
            ExprNode::ListAgg {
                input: 2,
                function: 3,
            },
            literal(),
            ExprNode::ListAgg {
                input: 2,
                function: 5,
            },
            ExprNode::Function {
                name: "reverse".into(),
                args: vec![5],
                height: FunctionHeight::Preserving,
                options: None,
            },
            ExprNode::Function {
                name: "abs".into(),
                args: vec![5],
                height: FunctionHeight::Elementwise,
                options: None,
            },
            ExprNode::ListAgg {
                input: 0,
                function: 4,
            },
            col("i"),
            ExprNode::Agg {
                name: "max".into(),
                args: vec![10],
            },
            ExprNode::Literal {
                value: "None".into(),
                dtype: "Null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            },
            ExprNode::Cast {
                source_dtype: None,
                expr: 12,
                dtype: "List(Int64)".into(),
                options: Some(0),
            },
            ExprNode::ListAgg {
                input: 13,
                function: 3,
            },
            ExprNode::Literal {
                value: "[1, 2]".into(),
                dtype: "List(Int64)".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::ListAgg {
                input: 15,
                function: 3,
            },
            ExprNode::Slice {
                input: 5,
                offset: 18,
                length: 5,
            },
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![14],
            },
            ExprNode::Slice {
                input: 13,
                offset: 18,
                length: 5,
            },
            ExprNode::ListAgg {
                input: 20,
                function: 3,
            },
            ExprNode::Function {
                name: "shift_and_fill".into(),
                args: vec![5, 5, 18],
                height: FunctionHeight::Preserving,
                options: None,
            },
            ExprNode::Function {
                name: "gather_every".into(),
                args: vec![5],
                height: FunctionHeight::Changing,
                options: None,
            },
            ExprNode::Filter { input: 5, by: 25 },
            ExprNode::Literal {
                value: "true".into(),
                dtype: "Boolean".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
        ],
    );

    for (function, expected) in [
        (4, &["*"][..]),
        (6, &["*", "x"][..]),
        (7, &["*"][..]),
        (8, &["*", "x"][..]),
        (14, &["*", "x"][..]),
        (16, &["*", "x"][..]),
        (17, &["*"][..]),
        (19, &["*"][..]),
        (21, &["*"][..]),
        (22, &["*"][..]),
        (23, &["*"][..]),
        (24, &["*"][..]),
    ] {
        graph
            .exprs
            .insert(9, ExprNode::ListAgg { input: 0, function });
        let result = analyze(&graph).unwrap();
        let fields: Vec<_> = deps(&result, "out")
            .iter()
            .map(|dep| dep.field.as_str())
            .collect();
        assert_eq!(fields, expected, "list body {function}");
    }
}

#[test]
fn nonlocal_series_keep_alignment_through_projections() {
    let function = |name: &str, args, height| ExprNode::Function {
        name: name.into(),
        args,
        height,
        options: None,
    };
    let window = |function| ExprNode::Window {
        function,
        partition_by: vec![1],
        order_by: vec![],
        order_options: None,
        explode_mapping: false,
        join_mapping: false,
        rolling: false,
    };
    let multiply = |right| ExprNode::BinaryExpr {
        left: 0,
        op: "Operator.Multiply".into(),
        right,
    };
    let sum = |arg| ExprNode::Agg {
        name: "sum".into(),
        args: vec![arg],
    };
    let mut graph = plan(
        [
            memory(0, &["x", "g", "w"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 2)],
                schema: schema(&["x", "g", "w"]),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![],
                schema: schema(&["x", "g", "w", "y"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 24)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("w"),
            ExprNode::Len,
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![4, 3],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            function("reverse", vec![0], FunctionHeight::Preserving),
            function("cum_sum", vec![0], FunctionHeight::Preserving),
            sum(0),
            ExprNode::BinaryExpr {
                left: 0,
                op: "Operator.Plus".into(),
                right: 4,
            },
            window(5),
            window(6),
            window(7),
            window(8),
            window(9),
            window(10),
            function("shift", vec![5, 4], FunctionHeight::Preserving),
            ExprNode::Slice {
                input: 5,
                offset: 4,
                length: 3,
            },
            function("unique_stable", vec![6], FunctionHeight::Changing),
            function("drop_nulls", vec![6], FunctionHeight::Changing),
            ExprNode::Slice {
                input: 6,
                offset: 4,
                length: 4,
            },
            function("reverse", vec![6], FunctionHeight::Preserving),
            multiply(11),
            sum(23),
            col("y"),
            function("cum_count", vec![5], FunctionHeight::Preserving),
            function("unique_stable", vec![5], FunctionHeight::Changing),
        ],
    );
    for (expr, expected) in [
        (11, &["*", "g", "w", "x"][..]),
        (12, &["g", "w", "x"][..]),
        (13, &["g", "w", "x"][..]),
        (14, &["g", "w", "x"][..]),
        (15, &["g", "x"][..]),
        (16, &["g", "x"][..]),
        (17, &["*", "w", "x"][..]),
        (18, &["*", "w", "x"][..]),
        (19, &["*", "w", "x"][..]),
        (20, &["w", "x"][..]),
        (21, &["w", "x"][..]),
        (22, &["w", "x"][..]),
        (26, &["*", "w", "x"][..]),
        (27, &["*", "w", "x"][..]),
    ] {
        for projected in [false, true] {
            let PlanNode::HStack { exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
                unreachable!();
            };
            *exprs = vec![named("y", expr)];
            let PlanNode::Select { input, .. } = graph.nodes.get_mut(&3).unwrap() else {
                unreachable!();
            };
            *input = if projected { 2 } else { 1 };
            graph
                .exprs
                .insert(23, multiply(if projected { 25 } else { expr }));
            let result = analyze(&graph).unwrap();
            let fields: Vec<_> = deps(&result, "out")
                .iter()
                .map(|dep| dep.field.as_str())
                .collect();
            assert_eq!(
                fields, expected,
                "expression {expr}, projected = {projected}"
            );
        }
    }
    for (expr, expected) in [(11, &["*", "g"][..]), (12, &["g", "x"][..])] {
        let PlanNode::Select { input, .. } = graph.nodes.get_mut(&3).unwrap() else {
            unreachable!();
        };
        *input = 1;
        graph.exprs.insert(24, sum(expr));
        let result = analyze(&graph).unwrap();
        let fields: Vec<_> = deps(&result, "out")
            .iter()
            .map(|dep| dep.field.as_str())
            .collect();
        assert_eq!(fields, expected, "standalone window {expr}");
    }
}

#[test]
fn scattered_windows_and_series_selections_preserve_pairing_dependencies() {
    let function = |name: &str, arg, height| ExprNode::Function {
        name: name.into(),
        args: vec![arg],
        height,
        options: None,
    };
    let preserving = |name, arg| function(name, arg, FunctionHeight::Preserving);
    let unique = |arg| function("unique_stable", arg, FunctionHeight::Changing);
    let window = |function, partition| ExprNode::Window {
        function,
        partition_by: vec![partition],
        order_by: vec![],
        order_options: None,
        explode_mapping: false,
        join_mapping: false,
        rolling: false,
    };
    let product = |left, right| ExprNode::BinaryExpr {
        left,
        op: "Operator.Multiply".into(),
        right,
    };
    let columns = ["x", "y", "g", "h", "w"];
    let mut graph = plan(
        [
            memory(0, &columns),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 4)],
                schema: schema(&columns),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("rx", 9), named("i", 10)],
                schema: schema(&["x", "y", "g", "h", "w", "rx", "i"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 38)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("g"),
            col("h"),
            col("w"),
            col("rx"),
            col("i"),
            ExprNode::Len,
            literal(),
            preserving("reverse", 0),
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![39, 7],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            ExprNode::SortBy {
                expr: 0,
                by: vec![4],
                stable: None,
            },
            window(11, 2),
            window(5, 8),
            window(6, 8),
            window(5, 2),
            window(6, 2),
            window(9, 2),
            preserving("reverse", 1),
            window(18, 2),
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            ExprNode::Sort {
                expr: 1,
                descending: false,
                nulls_last: Some(false),
            },
            window(20, 2),
            window(21, 2),
            window(21, 3),
            unique(20),
            unique(21),
            unique(0),
            unique(1),
            preserving("BooleanFunction.IsUnique", 1),
            preserving("BooleanFunction.IsDuplicated", 1),
            preserving("BooleanFunction.IsFirstDistinct", 1),
            preserving("BooleanFunction.IsLastDistinct", 1),
            window(29, 2),
            window(30, 2),
            window(31, 2),
            window(32, 2),
            product(0, 1),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![37],
            },
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
        ],
    );

    for (input, left, right, expected) in [
        (0, 1, 12, &["g", "w", "x", "y"][..]),
        (0, 0, 12, &["g", "w", "x"][..]),
        (2, 0, 13, &["w", "x"][..]),
        (2, 0, 14, &["*", "w", "x"][..]),
        (2, 0, 15, &["g", "w", "x"][..]),
        (2, 0, 16, &["*", "g", "w", "x"][..]),
        (1, 17, 19, &["g", "x", "y"][..]),
        (1, 0, 17, &["g", "w", "x"][..]),
        (1, 22, 23, &["g", "x", "y"][..]),
        (1, 0, 22, &["g", "w", "x"][..]),
        (1, 22, 24, &["g", "h", "w", "x", "y"][..]),
        (1, 25, 26, &["*", "x", "y"][..]),
        (1, 0, 25, &["*", "w", "x"][..]),
        (1, 27, 28, &["*", "w", "x", "y"][..]),
        (1, 0, 33, &["g", "x", "y"][..]),
        (1, 0, 34, &["g", "x", "y"][..]),
        (1, 0, 35, &["g", "w", "x", "y"][..]),
        (1, 0, 36, &["g", "w", "x", "y"][..]),
    ] {
        let PlanNode::Select { input: parent, .. } = graph.nodes.get_mut(&3).unwrap() else {
            unreachable!();
        };
        *parent = input;
        graph.exprs.insert(37, product(left, right));
        let result = analyze(&graph).unwrap();
        let fields: Vec<_> = deps(&result, "out")
            .iter()
            .map(|dep| dep.field.as_str())
            .collect();
        assert_eq!(fields, expected, "operands {left}, {right}");
    }

    for node in [0, 1] {
        let (PlanNode::DataFrameScan { schema, .. } | PlanNode::Sort { schema, .. }) =
            graph.nodes.get_mut(&node).unwrap()
        else {
            unreachable!();
        };
        schema[0].dtype = "Float64".into();
        schema[1].dtype = "Float64".into();
    }
    graph.exprs.insert(37, product(22, 23));
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "g"),
            ("dataframe_0", "w"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y"),
        ]
    );
}

#[test]
fn positional_group_reductions_track_partition_membership() {
    let columns = ["g", "w"];
    let sum = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &columns),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 1)],
                schema: schema(&columns),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("z", 2)],
                schema: schema(&["g", "w", "z"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 5)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("g"),
            col("w"),
            ExprNode::Literal {
                value: "[2, 4, 8]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(3),
                non_null: Some(true),
                all_null: false,
            },
            col("z"),
            sum(3),
            ExprNode::Window {
                function: 4,
                partition_by: vec![0],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            literal(),
            ExprNode::Len,
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![7],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
        ],
    );
    let window = graph.nodes[&3].clone();
    for (arg, expected) in [(3, &["g", "w"][..]), (6, &[][..]), (8, &["g"][..])] {
        graph.exprs.insert(4, sum(arg));
        graph.nodes.insert(3, window.clone());
        assert_output_fields(&graph, expected);
        graph.nodes.insert(
            3,
            PlanNode::GroupBy {
                input: 2,
                kind: GroupKind::Keys,
                maintain_order: true,
                keys: vec![named("g", 0)],
                aggs: vec![named("out", 4)],
                schema: schema(&["g", "out"]),
            },
        );
        assert_output_fields(&graph, expected);
    }
}

#[test]
fn scoped_projected_column_counts_sibling_expansion() {
    let mut graph = plan(
        [
            memory(0, &["x", "n"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("v", 1), named("r", 5)],
                schema: schema(&["v", "r"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 7), named("witness", 9)],
                schema: schema(&["out", "witness"]),
            },
        ],
        [
            col("x"),
            ExprNode::Function {
                name: "reverse".into(),
                args: vec![0],
                height: FunctionHeight::Preserving,
                options: None,
            },
            col("n"),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![2],
            },
            literal(),
            ExprNode::Function {
                name: "repeat".into(),
                args: vec![4, 3],
                height: FunctionHeight::Generating,
                options: None,
            },
            col("v"),
            ExprNode::Agg {
                name: "len".into(),
                args: vec![6],
            },
            col("r"),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![8],
            },
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
        ],
    );
    assert_output_fields(&graph, &["*", "n"]);
    for (expr, expected) in [
        (
            ExprNode::Slice {
                input: 0,
                offset: 10,
                length: 4,
            },
            &["*", "n"][..],
        ),
        (
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![10, 4],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            &["n"][..],
        ),
    ] {
        graph.exprs.insert(1, expr);
        assert_output_fields(&graph, expected);
    }
}

#[test]
fn frame_sorts_preserve_existing_pairs_and_create_new_positions() {
    let cols = ["x", "y", "k", "w"];
    let extended = schema(&["x", "y", "k", "w", "s"]);
    let product = |right| ExprNode::BinaryExpr {
        left: 5,
        op: "Operator.Multiply".into(),
        right,
    };
    let mut graph = plan(
        [
            memory(0, &cols),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("k", 2)],
                schema: schema(&cols),
            },
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("s", 4)],
                schema: extended.clone(),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 2,
                by: vec![named("w", 3)],
                schema: extended,
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("out", 9)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            col("w"),
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            col("s"),
            ExprNode::Len,
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![6],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            product(1),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![8],
            },
        ],
    );
    assert_output_fields(&graph, &["x", "y"]);
    let PlanNode::HStack { input, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    *input = 1;
    assert_output_fields(&graph, &["k", "x", "y"]);
    let PlanNode::HStack { input, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    *input = 0;
    graph.exprs.insert(8, product(7));
    assert_output_fields(&graph, &["*", "w", "x"]);
}

#[test]
fn window_mapping_preserves_or_observes_body_permutations() {
    let cols = ["x", "y", "g", "w"];
    let window = |function, key, ordered: bool, explode_mapping, join_mapping| ExprNode::Window {
        function,
        partition_by: vec![key],
        order_by: if ordered { vec![3] } else { vec![] },
        order_options: ordered.then_some(WindowOrderOptions::default()),
        explode_mapping,
        join_mapping,
        rolling: false,
    };
    let sort_by = |expr| ExprNode::SortBy {
        expr,
        by: vec![3],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let function = |name: &str, expr| ExprNode::Function {
        name: name.into(),
        args: vec![expr],
        height: FunctionHeight::Preserving,
        options: None,
    };
    let product = |left, right| ExprNode::BinaryExpr {
        left,
        op: "Operator.Multiply".into(),
        right,
    };
    let sum = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &cols),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 3)],
                schema: schema(&cols),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("rx", 21)],
                schema: schema(&["x", "y", "g", "w", "rx"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 20)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("g"),
            col("w"),
            sort_by(0),
            sort_by(1),
            window(4, 2, false, false, false),
            window(5, 2, false, false, false),
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            ExprNode::Sort {
                expr: 1,
                descending: false,
                nulls_last: Some(false),
            },
            literal(),
            ExprNode::BinaryExpr {
                left: 8,
                op: "Operator.Plus".into(),
                right: 10,
            },
            window(11, 2, false, false, false),
            window(9, 2, false, false, false),
            function("BooleanFunction.IsUnique", 1),
            function("BooleanFunction.IsFirstDistinct", 1),
            window(14, 2, true, false, false),
            window(15, 2, true, false, false),
            window(14, 2, true, false, true),
            product(6, 7),
            sum(19),
            function("reverse", 0),
            col("rx"),
            function("reverse", 22),
            product(23, 0),
            sum(24),
            ExprNode::Len,
            sum(0),
            window(14, 2, true, true, false),
            ExprNode::Function {
                name: "ListFunction.First".into(),
                args: vec![18],
                height: FunctionHeight::Elementwise,
                options: None,
            },
        ],
    );
    for (left, right, expected) in [
        (6, 7, &["g", "x", "y"][..]),
        (1, 6, &["g", "w", "x", "y"][..]),
        (12, 13, &["g", "x", "y"][..]),
        (0, 16, &["g", "x", "y"][..]),
        (0, 17, &["g", "w", "x", "y"][..]),
    ] {
        graph.exprs.insert(19, product(left, right));
        assert_output_fields(&graph, expected);
    }
    for output in [28, 29] {
        graph.exprs.insert(
            20,
            ExprNode::Alias {
                expr: output,
                name: "out".into(),
            },
        );
        let result = analyze(&graph).unwrap();
        assert!(deps(&result, "out").iter().any(|dep| dep.field == "w"));
    }
    let PlanNode::Select { input, .. } = graph.nodes.get_mut(&3).unwrap() else {
        unreachable!()
    };
    *input = 2;
    for (key, expected) in [(10, &["x"][..]), (26, &["x"][..]), (27, &["x"][..])] {
        graph.exprs.insert(20, window(25, key, false, false, false));
        assert_output_fields(&graph, expected);
    }
}

#[test]
fn literal_list_bodies_distinguish_broadcasts_from_fixed_outer_height() {
    let mut columns = schema(&["x"]);
    columns[0].dtype = "List(Int64)".into();
    let list_agg = |input, function| ExprNode::ListAgg { input, function };
    let range = |end| ExprNode::Function {
        name: "RangeFunction.IntRange".into(),
        args: vec![1, end],
        height: FunctionHeight::Generating,
        options: None,
    };
    let mut graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: columns,
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("v", 10)],
                schema: schema(&["v"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 8)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            literal(),
            ExprNode::Window {
                function: 1,
                partition_by: vec![1],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            ExprNode::Literal {
                value: "[1, 2]".into(),
                dtype: "List(Int64)".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Element,
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![4],
            },
            list_agg(3, 5),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![6],
            },
            ExprNode::Len,
            range(1),
            list_agg(0, 2),
            range(8),
            range(5),
            col("v"),
            ExprNode::Explode {
                expr: 13,
                preserves_rows: true,
                options: None,
            },
            ExprNode::Agg {
                name: "len".into(),
                args: vec![14],
            },
            ExprNode::Function {
                name: "repeat".into(),
                args: vec![1, 8],
                height: FunctionHeight::Generating,
                options: None,
            },
        ],
    );
    for (body, expected) in [
        (2, &["*"][..]),
        (7, &["*"][..]),
        (6, &["*", "x"][..]),
        (9, &["*"][..]),
        (11, &["*"][..]),
        (16, &["*"][..]),
        (12, &["*"][..]),
    ] {
        graph.exprs.insert(10, list_agg(0, body));
        assert_output_fields(&graph, expected);
    }
    let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    exprs[0].expr = 15;
    for body in [11, 12, 16] {
        graph.exprs.insert(10, list_agg(0, body));
        assert_output_fields(&graph, &["*", "x"]);
    }
}

#[track_caller]
fn assert_output_fields(graph: &PlanGraph, expected: &[&str]) {
    let result = analyze(graph).unwrap();
    let fields: Vec<_> = deps(&result, "out")
        .iter()
        .map(|dep| dep.field.as_str())
        .collect();
    assert_eq!(fields, expected);
}

#[test]
fn group_reductions_only_observe_order_that_pairs_payloads_with_keys() {
    let agg = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    let sort_by_w = |expr| ExprNode::SortBy {
        expr,
        by: vec![2],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let range = |end| ExprNode::Function {
        name: "RangeFunction.IntRange".into(),
        args: vec![14, end],
        height: FunctionHeight::Generating,
        options: Some("1".into()),
    };
    let cols = ["x", "g", "w"];
    let mut graph = plan(
        [
            memory(0, &cols),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 2)],
                schema: schema(&cols),
            },
            PlanNode::HStack {
                input: 0,
                exprs: vec![],
                schema: schema(&["x", "g", "w", "z", "key"]),
            },
            PlanNode::GroupBy {
                input: 2,
                kind: GroupKind::Keys,
                maintain_order: false,
                keys: vec![named("key", 4)],
                aggs: vec![named("out", 8)],
                schema: schema(&["key", "out"]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("w"),
            col("z"),
            col("key"),
            sort_by_w(0),
            sort_by_w(1),
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            agg("sum", 3),
            literal(),
            ExprNode::Len,
            range(21),
            range(10),
            ExprNode::Function {
                name: "shift".into(),
                args: vec![3, 9],
                height: FunctionHeight::Preserving,
                options: None,
            },
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
        ],
    );
    graph.exprs.insert(
        21,
        ExprNode::Literal {
            value: "3".into(),
            dtype: "Int64".into(),
            is_series: false,
            known_len: None,
            non_null: Some(true),
            all_null: false,
        },
    );
    for (input_node, payload, key, reduction, arg, expected) in [
        (0, 5, 1, "sum", 3, &["g", "w", "x"][..]),
        (1, 7, 1, "sum", 3, &["g", "w", "x"][..]),
        (1, 0, 1, "sum", 3, &["x"][..]),
        (0, 5, 6, "sum", 3, &["x"][..]),
        (1, 0, 1, "sum", 11, &[][..]),
        (1, 0, 1, "sum", 12, &["*", "g"][..]),
        (1, 11, 1, "sum", 3, &["g", "w"][..]),
        (1, 11, 1, "null_count", 3, &[][..]),
        (1, 11, 1, "BooleanFunction.HasNulls", 3, &[][..]),
        (1, 11, 1, "null_count", 13, &["g", "w"][..]),
        (1, 0, 1, "null_count", 3, &["*", "g", "x"][..]),
    ] {
        let PlanNode::HStack { input, exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
            unreachable!()
        };
        *input = input_node;
        *exprs = vec![named("z", payload), named("key", key)];
        graph.exprs.insert(8, agg(reduction, arg));
        let result = analyze(&graph).unwrap();
        let actual: Vec<_> = deps(&result, "out")
            .iter()
            .map(|dep| dep.field.as_str())
            .collect();
        assert_eq!(
            actual, expected,
            "input {input_node}, payload {payload}, key {key}, {reduction}({arg})"
        );
    }

    for kind in [GroupKind::Dynamic, GroupKind::Rolling] {
        let PlanNode::GroupBy { kind: current, .. } = graph.nodes.get_mut(&3).unwrap() else {
            unreachable!()
        };
        *current = kind;
        for (input_node, payload) in [(0, 5), (1, 7)] {
            let PlanNode::HStack { input, exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
                unreachable!()
            };
            *input = input_node;
            *exprs = vec![named("z", payload), named("key", 1)];
            graph.exprs.insert(8, agg("sum", 3));
            assert_output_fields(&graph, &["g", "w", "x"]);
        }
    }

    let PlanNode::GroupBy { kind, .. } = graph.nodes.get_mut(&3).unwrap() else {
        unreachable!()
    };
    *kind = GroupKind::Keys;
    let PlanNode::HStack { input, exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    *input = 0;
    *exprs = vec![named("z", 5), named("key", 1)];
    graph.exprs.insert(
        16,
        ExprNode::Cast {
            source_dtype: None,
            expr: 0,
            dtype: "Float64".into(),
            options: Some(0),
        },
    );
    for (name, receiver, expected) in [
        ("sum", 0, &["x"][..]),
        ("first", 0, &["g", "w", "x"][..]),
        ("sum", 16, &["g", "w", "x"][..]),
    ] {
        graph.exprs.insert(
            17,
            ExprNode::SortBy {
                expr: receiver,
                by: vec![3],
                stable: None,
            },
        );
        graph.exprs.insert(8, agg(name, 17));
        assert_output_fields(&graph, expected);
    }

    graph.exprs.insert(
        17,
        ExprNode::SortBy {
            expr: 0,
            by: vec![3],
            stable: None,
        },
    );
    for (dtype, name, expected) in [
        ("Int32", "sum", &["x"][..]),
        ("Int128", "sum", &["x"][..]),
        ("Duration('us')", "sum", &["x"][..]),
        ("Float64", "sum", &["g", "w", "x"][..]),
        ("Int32", "first", &["g", "w", "x"][..]),
    ] {
        graph.exprs.insert(
            16,
            ExprNode::Cast {
                source_dtype: None,
                expr: 17,
                dtype: dtype.into(),
                options: Some(0),
            },
        );
        graph.exprs.insert(8, agg(name, 16));
        assert_output_fields(&graph, expected);
    }
    let binary = |right| ExprNode::BinaryExpr {
        left: 17,
        op: "Operator.Multiply".into(),
        right,
    };
    for (right, expected) in [(9, &["x"][..]), (0, &["g", "w", "x"][..])] {
        graph.exprs.insert(16, binary(right));
        graph.exprs.insert(8, agg("sum", 16));
        assert_output_fields(&graph, expected);
    }

    let PlanNode::HStack { input, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    *input = 1;
    graph.nodes.insert(
        4,
        PlanNode::MapFunction {
            input: 2,
            function: MapFunctionKind::RowIndex {
                name: "i".into(),
                offset: 0,
            },
            schema: schema(&["i", "x", "g", "w", "z", "key"]),
        },
    );
    let PlanNode::GroupBy { input, .. } = graph.nodes.get_mut(&3).unwrap() else {
        unreachable!()
    };
    *input = 4;
    graph.exprs.insert(15, col("i"));
    for expr in [15, 10, 9] {
        graph.exprs.insert(8, agg("null_count", expr));
        assert_output_fields(&graph, &[]);
    }

    graph.nodes.insert(
        3,
        PlanNode::Select {
            input: 4,
            exprs: vec![named("out", 18)],
            schema: schema(&["out"]),
        },
    );
    graph.exprs.insert(
        18,
        ExprNode::Window {
            function: 8,
            partition_by: vec![1, 15],
            order_by: vec![],
            order_options: None,
            explode_mapping: false,
            join_mapping: false,
            rolling: false,
        },
    );
    for (name, arg, expected) in [
        ("null_count", 15, &[][..]),
        ("BooleanFunction.HasNulls", 15, &[][..]),
        ("sum", 11, &[][..]),
        ("null_count", 0, &["*", "g", "w", "x"][..]),
    ] {
        graph.exprs.insert(8, agg(name, arg));
        assert_output_fields(&graph, expected);
    }
}

#[test]
fn select_height_broadcasts_singletons_and_is_fixed_by_non_singletons() {
    let agg = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    let range = |end| ExprNode::Function {
        name: "RangeFunction.IntRange".into(),
        args: vec![3, end],
        height: FunctionHeight::Generating,
        options: Some("1".into()),
    };
    let scalar = |value: i64| ExprNode::Literal {
        value: value.to_string(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
        all_null: false,
    };
    let cols = ["x", "keep", "n", "idx", "m", "l"];
    let mut graph = plan(
        [
            memory(0, &cols),
            PlanNode::Filter {
                input: 0,
                predicate: named("keep", 1),
                schema: schema(&cols),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![],
                schema: schema(&["v", "r"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("keep"),
            col("n"),
            scalar(0),
            scalar(1),
            scalar(3),
            range(4),
            range(5),
            range(3),
            ExprNode::Literal {
                value: "[1, 2, 3]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(3),
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![2],
            },
            ExprNode::Function {
                name: "repeat".into(),
                args: vec![3, 10],
                height: FunctionHeight::Generating,
                options: None,
            },
            col("v"),
            ExprNode::Agg {
                name: "len".into(),
                args: vec![12],
            },
            ExprNode::Len,
            ExprNode::Literal {
                value: "Series".into(),
                dtype: String::new(),
                is_series: true,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            },
            ExprNode::Element,
            agg("sum", 16),
            ExprNode::ListAgg {
                input: 15,
                function: 17,
            },
            ExprNode::Function {
                name: "RangeFunction.LinearSpace".into(),
                args: vec![3, 4, 5],
                height: FunctionHeight::Generating,
                options: None,
            },
            ExprNode::Gather {
                expr: 0,
                idx: 9,
                scalar: false,
            },
            ExprNode::Gather {
                expr: 0,
                idx: 7,
                scalar: false,
            },
            ExprNode::SortBy {
                expr: 3,
                by: vec![7],
                stable: None,
            },
            ExprNode::Gather {
                expr: 0,
                idx: 6,
                scalar: false,
            },
            col("idx"),
            ExprNode::Gather {
                expr: 0,
                idx: 24,
                scalar: false,
            },
            col("m"),
            agg("max", 26),
            ExprNode::Function {
                name: "RangeFunction.LinearSpace".into(),
                args: vec![3, 4, 27],
                height: FunctionHeight::Generating,
                options: None,
            },
            ExprNode::Function {
                name: "repeat".into(),
                args: vec![3, 5],
                height: FunctionHeight::Generating,
                options: None,
            },
            agg("sum", 0),
            agg("len", 0),
            ExprNode::Struct {
                fields: vec![named("v", 7), named("q", 3)],
            },
            ExprNode::StructField {
                expr: 32,
                name: "v".into(),
            },
        ],
    );
    for (v, r, expected) in [
        (6, 0, &["*", "keep"][..]),
        (6, 11, &["keep", "n"][..]),
        (0, 11, &["*", "keep", "n"][..]),
        (7, 11, &[][..]),
        (8, 11, &[][..]),
        (9, 11, &[][..]),
        (9, 0, &[][..]),
        (4, 5, &[][..]),
        (18, 11, &["keep", "n"][..]),
        (19, 11, &[][..]),
        (20, 11, &[][..]),
        (21, 11, &[][..]),
        (22, 11, &[][..]),
        (23, 11, &["keep", "n"][..]),
        (25, 11, &["*", "keep", "n"][..]),
        (28, 11, &["keep", "m", "n"][..]),
        (29, 11, &[][..]),
        (33, 11, &[][..]),
    ] {
        let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
            unreachable!()
        };
        *exprs = vec![named("v", v), named("r", r)];
        for count in [13, 14] {
            let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&3).unwrap() else {
                unreachable!()
            };
            *exprs = vec![named("out", count)];
            assert_output_fields(&graph, expected);
        }
    }

    let assert_reduction = |graph: &mut PlanGraph, expr, expected: &[&str]| {
        let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&3).unwrap() else {
            unreachable!()
        };
        exprs[0].expr = expr;
        assert_output_fields(graph, expected);
    };
    graph.nodes.insert(
        2,
        PlanNode::Select {
            input: 1,
            exprs: vec![named("v", 7), named("x", 0)],
            schema: schema(&["v", "x"]),
        },
    );
    assert_reduction(&mut graph, 30, &["keep", "x"]);
    for count in [13, 14, 31] {
        assert_reduction(&mut graph, count, &[]);
    }
    graph.nodes.insert(
        1,
        PlanNode::MapFunction {
            input: 0,
            function: MapFunctionKind::Explode {
                columns: vec!["l".into()],
                preserves_rows: true,
                options: None,
            },
            schema: schema(&cols),
        },
    );
    assert_reduction(&mut graph, 30, &["l", "x"]);
    for count in [13, 14, 31] {
        assert_reduction(&mut graph, count, &[]);
    }
    graph.nodes.insert(
        1,
        PlanNode::Filter {
            input: 0,
            predicate: named("keep", 1),
            schema: schema(&cols),
        },
    );
    let output = schema(&["x", "keep", "n", "idx", "m", "l", "v"]);
    for (v, reduction, expected) in [
        (6, 13, &["*", "keep"][..]),
        (11, 31, &["*", "keep", "n"][..]),
        (7, 30, &["keep", "x"][..]),
        (7, 13, &[][..]),
    ] {
        graph.nodes.insert(
            2,
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("v", v)],
                schema: output.clone(),
            },
        );
        assert_reduction(&mut graph, reduction, expected);
    }
}

#[test]
fn fixed_height_window_count_still_reads_partition_keys() {
    let agg = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    let window = |function, key| ExprNode::Window {
        function,
        partition_by: vec![key],
        order_by: vec![],
        order_options: None,
        explode_mapping: false,
        join_mapping: false,
        rolling: false,
    };
    let mut graph = plan(
        [
            memory(0, &["n"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("g", 2), named("fixed", 1)],
                schema: schema(&["g", "fixed"]),
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 5)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("n"),
            ExprNode::Literal {
                value: "[1, 2, 3, 4]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(4),
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::BinaryExpr {
                left: 1,
                op: "Operator.Modulus".into(),
                right: 6,
            },
            col("g"),
            ExprNode::Len,
            window(4, 3),
            ExprNode::Agg {
                name: "max".into(),
                args: vec![0],
            },
            literal(),
            ExprNode::Agg {
                name: "len".into(),
                args: vec![3],
            },
            agg("first", 3),
            ExprNode::BinaryExpr {
                left: 3,
                op: "Operator.Plus".into(),
                right: 7,
            },
            col("h"),
        ],
    );
    for count in [4, 8] {
        for (key, expected) in [(3, &["n"][..]), (7, &[][..])] {
            graph.exprs.insert(5, window(count, key));
            assert_output_fields(&graph, expected);
        }
    }

    let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&1).unwrap() else {
        unreachable!()
    };
    exprs[0].expr = 6;
    for (body, expected) in [(4, &[][..]), (8, &[][..]), (9, &["n"][..])] {
        graph.exprs.insert(5, window(body, 3));
        assert_output_fields(&graph, expected);
    }

    graph.nodes.insert(
        1,
        PlanNode::HStack {
            input: 0,
            exprs: vec![named("g", 6)],
            schema: schema(&["n", "g"]),
        },
    );
    graph.nodes.insert(
        3,
        PlanNode::HStack {
            input: 1,
            exprs: vec![named("h", 10)],
            schema: schema(&["n", "g", "h"]),
        },
    );
    let PlanNode::Select { input, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    *input = 3;
    graph.exprs.insert(5, window(4, 11));
    assert_output_fields(&graph, &["*"]);
}

#[test]
fn reversing_then_selecting_preserves_the_order_of_operations() {
    let result = expressions([
        col("a"),
        col("b"),
        ExprNode::ConcatList {
            args: vec![0, 1],
            length_args: vec![],
        },
        function("ListFunction.Reverse", vec![2], FunctionHeight::Elementwise),
        ExprNode::Literal {
            value: "0".into(),
            dtype: "Int64".into(),
            is_series: false,
            known_len: None,
            non_null: Some(true),
            all_null: false,
        },
        function("ListFunction.Get", vec![3, 4], FunctionHeight::Elementwise),
    ]);
    let sources = deps(&result, "out");
    assert_eq!(refs(sources), [("dataframe_0", "b")]);
    let history: Vec<_> = sources[0]
        .transformations
        .iter()
        .map(|t| t.description.as_str())
        .collect();
    assert!(history.ends_with(&["ListFunction.Reverse", "ListFunction.Get"]));
}

#[test]
fn shared_consumer_follows_both_branch_producers() {
    let binary = |left, op: &str, right| ExprNode::BinaryExpr {
        left,
        op: op.into(),
        right,
    };
    let out = expressions([
        col("a"),
        literal(),
        binary(0, "Operator.Plus", 1),
        function("abs", vec![2], FunctionHeight::Elementwise),
        binary(0, "Operator.Multiply", 1),
        function("abs", vec![4], FunctionHeight::Elementwise),
        binary(3, "Operator.Minus", 5),
    ]);
    let input = &deps(&out, "out")[0];
    assert_eq!(
        input
            .transformations
            .iter()
            .map(|s| s.description.as_str())
            .collect::<Vec<_>>(),
        [
            "Operator.Plus",
            "Operator.Multiply",
            "abs",
            "Operator.Minus"
        ]
    );
}

#[test]
fn absent_slot_nullifies_a_mapped_struct_even_when_its_member_is_constant() {
    let concat = |args| ExprNode::ConcatList {
        args,
        length_args: vec![],
    };
    let out = analyze(&plan(
        [
            memory(0, &["p", "u", "v", "w"]),
            select(0, &[("constant", 13), ("value", 14)]),
        ],
        [
            col("p"),
            col("u"),
            col("v"),
            col("w"),
            concat(vec![1]),
            concat(vec![2, 3]),
            ExprNode::Ternary {
                predicate: 0,
                truthy: 4,
                falsy: 5,
            },
            ExprNode::Element,
            literal(),
            ExprNode::Struct {
                fields: vec![named("a", 7), named("b", 8)],
            },
            ExprNode::ListAgg {
                input: 6,
                function: 9,
            },
            literal(),
            function(
                "ListFunction.Get",
                vec![10, 11],
                FunctionHeight::Elementwise,
            ),
            ExprNode::StructField {
                expr: 12,
                name: "b".into(),
            },
            ExprNode::StructField {
                expr: 12,
                name: "a".into(),
            },
        ],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "constant")), [("dataframe_0", "p")]);
    assert!(has(
        &deps(&out, "constant")[0],
        TransformationType::Indirect,
        TransformationSubtype::Conditional
    ));
    assert_eq!(
        refs(deps(&out, "value")),
        [("dataframe_0", "p"), ("dataframe_0", "w")]
    );
}
