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
            expr: 0,
            dtype: "UInt64".into(),
        },
        ExprNode::Function {
            name: "hash".into(),
            args: vec![1],
            height: FunctionHeight::Elementwise,
        },
        ExprNode::Cast {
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
            ("cast to String", true),
            ("cast to UInt64", false),
            ("hash", true)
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
            explode_mapping: false,
            join_mapping: false,
        },
    ]);
    let deps = deps(&out, "out");
    assert!(out.dataset_lineage.is_empty());
    assert!(has(&deps[0], Direct, Aggregation));
    assert!(has(&deps[1], Indirect, Window));
    assert!(has(&deps[2], Indirect, Window));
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
            explode_mapping: false,
            join_mapping: false,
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
        (ExprNode::Sort { expr: 0 }, "sort", None),
        (
            ExprNode::SortBy {
                expr: 0,
                by: vec![1],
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
                        name: "cum_sum".into(),
                        args: vec![2],
                        height: FunctionHeight::Preserving,
                    },
                    ExprNode::Function {
                        name: name.into(),
                        args: vec![0],
                        height: FunctionHeight::Changing,
                    },
                    ExprNode::Window {
                        function: 4,
                        partition_by: vec![1],
                        order_by: vec![if order_on_exploded { 3 } else { 2 }],
                        explode_mapping: true,
                        join_mapping: false,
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
                name: "BooleanFunction.IsNull".into(),
                args: vec![6],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![6],
            },
            ExprNode::Function {
                name: "ListFunction.Length".into(),
                args: vec![6],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Explode {
                expr: 6,
                preserves_rows: true,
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
        (ExprNode::Sort { expr: 0 }, false),
        (
            ExprNode::SortBy {
                expr: 0,
                by: vec![0],
            },
            false,
        ),
        (
            ExprNode::Function {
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
                    memory(0, &["x", "g", "o"]),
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
                        name: "unique".into(),
                        args: vec![3],
                        height: FunctionHeight::Changing,
                    },
                    ExprNode::Window {
                        function: 4,
                        partition_by: vec![1],
                        order_by: vec![2],
                        explode_mapping: !join,
                        join_mapping: join,
                    },
                    col("window"),
                    if join {
                        ExprNode::Function {
                            name: "ListFunction.Length".into(),
                            args: vec![6],
                            height: FunctionHeight::Elementwise,
                        }
                    } else {
                        ExprNode::Len
                    },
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
