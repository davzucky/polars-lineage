use crate::analyze;
use crate::model::{TransformationSubtype::Join, TransformationType::Indirect};

use super::*;

fn join(kind: JoinKind, coalesce: Option<bool>, fields: &[&str]) -> PlanNode {
    let keys = if kind == JoinKind::Cross {
        vec![]
    } else {
        vec![named("id", 0)]
    };
    PlanNode::Join {
        input_left: 0,
        input_right: 1,
        left_on: keys.clone(),
        right_on: keys,
        join_type: kind,
        validation: JoinValidation::default(),
        maintain_order: JoinOrder::None,
        suffix: "_r".into(),
        predicate: None,
        coalesce,
        schema: schema(fields),
    }
}

#[test]
fn validated_right_join_count_follows_right_height() {
    for (validation, preserves_height) in [
        (JoinValidation::OneToMany, true),
        (JoinValidation::OneToOne, true),
        (JoinValidation::ManyToMany, false),
        (JoinValidation::ManyToOne, false),
        (JoinValidation::Unknown, false),
    ] {
        let mut join = join(JoinKind::Right, Some(false), &["id", "id_r"]);
        let PlanNode::Join {
            validation: mode, ..
        } = &mut join
        else {
            unreachable!();
        };
        *mode = validation;
        let out = analyze(&plan(
            [
                memory(0, &["id"]),
                memory(1, &["id"]),
                join,
                PlanNode::Select {
                    input: 2,
                    exprs: vec![named("len", 1)],
                    schema: schema(&["len"]),
                },
            ],
            [col("id"), ExprNode::Len],
        ))
        .unwrap();
        let expected = if preserves_height {
            vec![("dataframe_1", "*")]
        } else {
            vec![
                ("dataframe_0", "*"),
                ("dataframe_0", "id"),
                ("dataframe_1", "*"),
                ("dataframe_1", "id"),
            ]
        };
        assert_eq!(refs(deps(&out, "len")), expected);
        assert_eq!(
            out.fields["len"].confidence,
            if validation == JoinValidation::Unknown {
                crate::model::Confidence::Inferred
            } else {
                crate::model::Confidence::Exact
            }
        );
    }
}

fn run(node: PlanNode) -> LineageResult {
    analyze(&plan(
        [
            memory(0, &["id", "value"]),
            memory(1, &["id", "value", "other"]),
            node,
        ],
        [col("id")],
    ))
    .unwrap()
}

#[test]
fn inner_and_left_join_keep_left_key_and_suffix_right_columns() {
    for kind in [JoinKind::Inner, JoinKind::Left] {
        let out = run(join(kind, None, &["id", "value", "value_r", "other"]));
        assert_eq!(refs(deps(&out, "id")), [("dataframe_0", "id")]);
        assert_eq!(refs(deps(&out, "value_r")), [("dataframe_1", "value")]);
        assert_eq!(
            refs(&out.dataset_lineage),
            [("dataframe_0", "id"), ("dataframe_1", "id")]
        );
        assert!(out
            .dataset_lineage
            .iter()
            .all(|dep| has(dep, Indirect, Join)));
    }
}

#[test]
fn right_join_keeps_right_key() {
    let out = run(join(
        JoinKind::Right,
        None,
        &["value", "id", "value_r", "other"],
    ));
    assert_eq!(refs(deps(&out, "id")), [("dataframe_1", "id")]);
    assert_eq!(refs(deps(&out, "value")), [("dataframe_0", "value")]);
}

#[test]
fn right_join_uses_resolved_schema_to_coalesce_cast_keys() {
    for coalesce in [None, Some(true)] {
        let mut node = join(JoinKind::Right, coalesce, &["value", "id", "other"]);
        let PlanNode::Join {
            left_on, right_on, ..
        } = &mut node
        else {
            unreachable!()
        };
        left_on[0].expr = 1;
        right_on[0].expr = 1;
        let out = analyze(&plan(
            [
                memory(0, &["id", "value"]),
                memory(1, &["id", "other"]),
                node,
            ],
            [
                col("id"),
                ExprNode::Cast {
                    source_dtype: None,
                    options: None,
                    expr: 0,
                    dtype: "Int64".into(),
                },
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&out, "id")), [("dataframe_1", "id")]);
        assert_eq!(
            refs(&out.dataset_lineage),
            [("dataframe_0", "id"), ("dataframe_1", "id")]
        );
    }
}

#[test]
fn right_join_suffixes_against_retained_left_fields() {
    let mut node = join(
        JoinKind::Right,
        Some(true),
        &["right_id", "right_id_r", "left_id", "data"],
    );
    let PlanNode::Join { right_on, .. } = &mut node else {
        unreachable!()
    };
    *right_on = vec![named("right_id", 1)];
    let out = analyze(&plan(
        [
            memory(0, &["left_id", "right_id"]),
            memory(1, &["right_id", "left_id", "data"]),
            node,
        ],
        [col("left_id"), col("right_id")],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "right_id_r")),
        [("dataframe_1", "right_id")]
    );
    assert_eq!(refs(deps(&out, "right_id")), [("dataframe_0", "right_id")]);
    assert_eq!(refs(deps(&out, "left_id")), [("dataframe_1", "left_id")]);
}

#[test]
fn full_join_preserves_both_keys_without_coalescing() {
    for coalesce in [None, Some(false)] {
        let out = run(join(
            JoinKind::Full,
            coalesce,
            &["id", "id_r", "value", "value_r", "other"],
        ));
        assert_eq!(refs(deps(&out, "id")), [("dataframe_0", "id")]);
        assert_eq!(refs(deps(&out, "id_r")), [("dataframe_1", "id")]);
    }
}

#[test]
fn coalesced_full_key_gets_values_from_both_sources() {
    let out = run(join(
        JoinKind::Full,
        Some(true),
        &["id", "value", "value_r", "other"],
    ));
    assert_eq!(
        refs(deps(&out, "id")),
        [("dataframe_0", "id"), ("dataframe_1", "id")]
    );
}

#[test]
fn coalesced_full_key_keeps_every_paired_right_source() {
    let mut node = join(JoinKind::Full, Some(true), &["id", "other"]);
    let PlanNode::Join {
        left_on, right_on, ..
    } = &mut node
    else {
        unreachable!()
    };
    left_on.push(named("id", 0));
    right_on.push(named("second_id", 1));
    let out = analyze(&plan(
        [
            memory(0, &["id"]),
            memory(1, &["id", "second_id", "other"]),
            node,
        ],
        [col("id"), col("second_id")],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "id")),
        [
            ("dataframe_0", "id"),
            ("dataframe_1", "id"),
            ("dataframe_1", "second_id"),
        ]
    );
}

#[test]
fn semi_and_anti_joins_keep_right_keys_only_as_indirect_dependencies() {
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let out = run(join(kind, None, &["id", "value"]));
        assert_eq!(out.inputs.len(), 2);
        assert_eq!(out.fields.len(), 2);
        assert_eq!(refs(deps(&out, "id")), [("dataframe_0", "id")]);
        assert!(has(&out.dataset_lineage[1], Indirect, Join));
        assert_eq!(out.dataset_lineage[1].dataset.name, "dataframe_1");
    }
}

#[test]
fn cross_join_has_no_join_key_dependencies() {
    let out = run(join(
        JoinKind::Cross,
        None,
        &["id", "id_r", "value", "value_r", "other"],
    ));
    assert!(out.dataset_lineage.is_empty());
    assert_eq!(refs(deps(&out, "id_r")), [("dataframe_1", "id")]);
}

#[test]
fn asof_only_coalesces_matching_primary_names_and_drops_right_by_keys() {
    let same_name = run(join(
        JoinKind::AsOf,
        None,
        &["id", "value", "value_r", "other"],
    ));
    assert_eq!(refs(deps(&same_name, "id")), [("dataframe_0", "id")]);

    let mut node = join(JoinKind::AsOf, None, &["ts", "group", "right_ts", "other"]);
    let PlanNode::Join {
        left_on, right_on, ..
    } = &mut node
    else {
        unreachable!()
    };
    *left_on = vec![named("ts", 0), named("group", 1)];
    *right_on = vec![named("right_ts", 2), named("right_group", 3)];
    let out = analyze(&plan(
        [
            memory(0, &["ts", "group"]),
            memory(1, &["right_ts", "right_group", "other"]),
            node,
        ],
        [col("ts"), col("group"), col("right_ts"), col("right_group")],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "right_ts")), [("dataframe_1", "right_ts")]);
    assert_eq!(
        refs(&out.dataset_lineage),
        [
            ("dataframe_0", "group"),
            ("dataframe_0", "ts"),
            ("dataframe_1", "right_group"),
            ("dataframe_1", "right_ts"),
        ]
    );
}

#[test]
fn iejoin_predicate_resolves_suffixed_right_column() {
    for kind in [JoinKind::IeJoin, JoinKind::Other("predicate join".into())] {
        let mut node = join(kind, None, &["id", "value", "id_r", "value_r", "other"]);
        let PlanNode::Join {
            left_on,
            right_on,
            predicate,
            ..
        } = &mut node
        else {
            unreachable!()
        };
        left_on.clear();
        right_on.clear();
        *predicate = Some(named("predicate", 2));
        let out = analyze(&plan(
            [
                memory(0, &["id", "value"]),
                memory(1, &["id", "value", "other"]),
                node,
            ],
            [
                col("value"),
                col("value_r"),
                ExprNode::BinaryExpr {
                    left: 0,
                    op: ">".into(),
                    right: 1,
                },
            ],
        ))
        .unwrap();
        assert_eq!(
            refs(&out.dataset_lineage),
            [("dataframe_0", "value"), ("dataframe_1", "value")]
        );
        assert!(out
            .dataset_lineage
            .iter()
            .all(|dep| has(dep, Indirect, Join)));
    }
}

#[test]
fn computed_keys_disable_coalescing_and_keep_their_source_dependencies() {
    let mut node = join(
        JoinKind::Inner,
        Some(true),
        &["id", "id_r", "value", "value_r"],
    );
    let PlanNode::Join { left_on, .. } = &mut node else {
        unreachable!()
    };
    left_on[0].expr = 1;
    let out = analyze(&plan(
        [
            memory(0, &["id", "value"]),
            memory(1, &["id", "value"]),
            node,
        ],
        [
            col("id"),
            ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr: 0,
                dtype: "Int32".into(),
            },
        ],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "id_r")), [("dataframe_1", "id")]);
    assert_eq!(
        refs(&out.dataset_lineage),
        [("dataframe_0", "id"), ("dataframe_1", "id")]
    );
}

#[test]
fn self_join_then_join_a_third_source_uses_correct_scope() {
    let mut first = join(JoinKind::Left, None, &["id", "value", "value_r"]);
    let PlanNode::Join { input_right, .. } = &mut first else {
        unreachable!()
    };
    *input_right = 0;
    let mut second = join(JoinKind::Left, None, &["id", "value", "value_r", "third"]);
    let PlanNode::Join {
        input_left,
        input_right,
        ..
    } = &mut second
    else {
        unreachable!()
    };
    *input_left = 1;
    *input_right = 2;
    let out = analyze(&plan(
        [
            memory(0, &["id", "value"]),
            first,
            memory(2, &["id", "third"]),
            second,
        ],
        [col("id")],
    ))
    .unwrap();
    assert_eq!(out.inputs.len(), 2);
    assert_eq!(refs(deps(&out, "value_r")), [("dataframe_0", "value")]);
    assert_eq!(refs(deps(&out, "third")), [("dataframe_2", "third")]);
    assert_eq!(
        refs(&out.dataset_lineage),
        [("dataframe_0", "id"), ("dataframe_2", "id")]
    );
}

#[test]
fn semi_and_anti_join_height_ignores_right_branch_order() {
    for kind in [JoinKind::Semi, JoinKind::Anti, JoinKind::Inner] {
        let graph = plan(
            [
                memory(0, &["y"]),
                memory(1, &["z"]),
                memory(2, &["y", "k"]),
                PlanNode::Sort {
                    nulls_last: Some(false),
                    input: 2,
                    by: vec![named("k", 0)],
                    schema: schema(&["y", "k"]),
                },
                PlanNode::HConcat {
                    inputs: vec![1, 3],
                    strict: true,
                    schema: schema(&["z", "y", "k"]),
                },
                PlanNode::Join {
                    input_left: 0,
                    input_right: 4,
                    join_type: kind.clone(),
                    validation: JoinValidation::default(),
                    maintain_order: JoinOrder::None,
                    left_on: vec![named("y", 1)],
                    right_on: vec![named("y", 1)],
                    suffix: "_right".into(),
                    predicate: None,
                    coalesce: None,
                    schema: schema(if kind == JoinKind::Inner {
                        &["y", "z", "k"]
                    } else {
                        &["y"]
                    }),
                },
                PlanNode::Select {
                    input: 5,
                    exprs: vec![named("out", 2)],
                    schema: schema(&["out"]),
                },
            ],
            [col("k"), col("y"), ExprNode::Len],
        );
        let out = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&out, "out")).contains(&("dataframe_2", "k")),
            kind == JoinKind::Inner
        );
    }
}

#[test]
fn composite_existence_join_ignores_a_shared_stable_permutation() {
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let mut node = join(kind, None, &["x", "y"]);
        let PlanNode::Join {
            input_right,
            left_on,
            right_on,
            ..
        } = &mut node
        else {
            unreachable!()
        };
        *input_right = 2;
        *left_on = vec![named("x", 0), named("y", 1)];
        *right_on = left_on.clone();
        let sort = |expr| ExprNode::SortBy {
            expr,
            by: vec![2],
            stable: Some(StableSortOptions {
                descending: vec![false],
                nulls_last: vec![false],
            }),
        };
        let result = analyze(&plan(
            [
                memory(0, &["x", "y"]),
                memory(1, &["x", "y", "k"]),
                PlanNode::HStack {
                    input: 1,
                    exprs: vec![named("x", 3), named("y", 4)],
                    schema: schema(&["x", "y", "k"]),
                },
                node,
                PlanNode::Select {
                    input: 3,
                    exprs: vec![named("out", 5)],
                    schema: schema(&["out"]),
                },
            ],
            [
                col("x"),
                col("y"),
                col("k"),
                sort(0),
                sort(1),
                ExprNode::Len,
            ],
        ))
        .unwrap();
        assert_eq!(
            refs(deps(&result, "out")),
            [
                ("dataframe_0", "*"),
                ("dataframe_0", "x"),
                ("dataframe_0", "y"),
                ("dataframe_1", "*"),
                ("dataframe_1", "x"),
                ("dataframe_1", "y")
            ]
        );
    }
}

#[test]
fn cartesian_join_preserves_alignment_and_filtered_column_rows() {
    let mut node = join(JoinKind::Cross, None, &["x", "y", "k", "z", "a"]);
    let PlanNode::Join { input_left, .. } = &mut node else {
        unreachable!()
    };
    *input_left = 2;
    let product = |right| ExprNode::BinaryExpr {
        left: 3,
        right,
        op: "Multiply".into(),
    };
    let sum = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            memory(1, &["z"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 5)],
                schema: schema(&["x", "y", "k", "a"]),
            },
            node,
            PlanNode::Select {
                input: 3,
                exprs: vec![named("across", 8), named("within", 9)],
                schema: schema(&["across", "within"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            col("a"),
            col("z"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            product(4),
            product(1),
            sum(6),
            sum(7),
            sum(3),
            literal(),
            ExprNode::BinaryExpr {
                left: 1,
                right: 11,
                op: "Eq".into(),
            },
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "across")),
        [("dataframe_0", "x"), ("dataframe_1", "z")]
    );
    assert_eq!(
        refs(deps(&result, "within")),
        [
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y"),
            ("dataframe_1", "*")
        ]
    );

    graph.nodes.insert(
        5,
        PlanNode::Filter {
            input: 2,
            predicate: named("y", 12),
            schema: schema(&["x", "y", "k", "a"]),
        },
    );
    let PlanNode::Join { input_left, .. } = graph.nodes.get_mut(&3).unwrap() else {
        unreachable!()
    };
    *input_left = 5;
    graph.nodes.insert(
        4,
        PlanNode::Select {
            input: 3,
            exprs: vec![named("out", 10)],
            schema: schema(&["out"]),
        },
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y"),
            ("dataframe_1", "*")
        ]
    );
}

#[test]
fn ordered_join_drives_positions_on_cross_and_validated_joins() {
    let sort = |input, fields: &[&str]| PlanNode::Sort {
        nulls_last: Some(false),
        input,
        by: vec![named("k", 0)],
        schema: schema(fields),
    };
    let mut cross = join(JoinKind::Cross, None, &["x", "k", "z"]);
    let PlanNode::Join {
        input_left,
        maintain_order,
        ..
    } = &mut cross
    else {
        unreachable!()
    };
    *input_left = 2;
    *maintain_order = JoinOrder::Left;
    let result = analyze(&plan(
        [
            memory(0, &["x", "k"]),
            memory(1, &["z"]),
            sort(0, &["x", "k"]),
            cross,
            PlanNode::MapFunction {
                input: 3,
                function: MapFunctionKind::RowIndex {
                    name: "i".into(),
                    offset: 0,
                },
                schema: schema(&["i", "x", "k", "z"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![named("out", 4)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("k"),
            col("x"),
            col("i"),
            ExprNode::BinaryExpr {
                left: 1,
                right: 2,
                op: "Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![3],
            },
        ],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_1", "*")
        ]
    );

    let mut lookup = join(JoinKind::Left, None, &["x", "k"]);
    let PlanNode::Join {
        input_right,
        left_on,
        right_on,
        validation,
        maintain_order,
        ..
    } = &mut lookup
    else {
        unreachable!()
    };
    *input_right = 2;
    *left_on = vec![named("x", 1)];
    *right_on = left_on.clone();
    *validation = JoinValidation::ManyToOne;
    *maintain_order = JoinOrder::Right;
    let result = analyze(&plan(
        [
            memory(0, &["x"]),
            memory(1, &["x", "k"]),
            sort(1, &["x", "k"]),
            lookup,
            PlanNode::Select {
                input: 3,
                exprs: vec![named("out", 2)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("k"),
            col("x"),
            ExprNode::Agg {
                name: "first".into(),
                args: vec![1],
            },
        ],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        [
            ("dataframe_0", "x"),
            ("dataframe_1", "k"),
            ("dataframe_1", "x")
        ]
    );
}

#[test]
fn cartesian_positions_and_pair_filters_can_observe_another_columns_permutation() {
    let mut cross = join(JoinKind::Cross, None, &["x", "y", "k", "a", "z"]);
    let PlanNode::Join {
        input_left,
        maintain_order,
        ..
    } = &mut cross
    else {
        unreachable!()
    };
    *input_left = 2;
    *maintain_order = JoinOrder::LeftRight;
    let sum = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            memory(1, &["z"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 5)],
                schema: schema(&["x", "y", "k", "a"]),
            },
            cross,
            PlanNode::HStack {
                input: 3,
                exprs: vec![named("w", 6)],
                schema: schema(&["x", "y", "k", "a", "z", "w"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![named("out", 9)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            col("a"),
            col("z"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            ExprNode::Function {
                name: "cum_sum".into(),
                args: vec![4],
                height: FunctionHeight::Preserving,
                options: None,
            },
            col("w"),
            ExprNode::BinaryExpr {
                left: 3,
                right: 7,
                op: "Multiply".into(),
            },
            sum(8),
            ExprNode::BinaryExpr {
                left: 3,
                right: 4,
                op: "Eq".into(),
            },
            sum(1),
        ],
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&out, "out")),
        [
            ("dataframe_0", "*"),
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_1", "z")
        ]
    );

    graph.nodes.insert(
        4,
        PlanNode::Filter {
            input: 3,
            predicate: named("keep", 10),
            schema: schema(&["x", "y", "k", "a", "z"]),
        },
    );
    let PlanNode::Select { exprs, .. } = graph.nodes.get_mut(&5).unwrap() else {
        unreachable!()
    };
    exprs[0].expr = 11;
    let expected = [
        ("dataframe_0", "k"),
        ("dataframe_0", "x"),
        ("dataframe_0", "y"),
        ("dataframe_1", "*"),
        ("dataframe_1", "z"),
    ];
    assert_eq!(refs(deps(&analyze(&graph).unwrap(), "out")), expected);

    let mut filtered_join = graph.nodes[&3].clone();
    let PlanNode::Join { predicate, .. } = &mut filtered_join else {
        unreachable!()
    };
    *predicate = Some(named("keep", 10));
    graph.nodes.insert(4, filtered_join);
    assert_eq!(refs(deps(&analyze(&graph).unwrap(), "out")), expected);
}

#[test]
fn validated_left_join_order_tracks_the_right_side_only_when_observed() {
    let mut graph = plan(
        [
            memory(0, &["id", "y"]),
            memory(1, &["id", "keep", "rk"]),
            PlanNode::Filter {
                input: 1,
                predicate: named("keep", 1),
                schema: schema(&["id", "keep", "rk"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 2,
                by: vec![named("rk", 2)],
                schema: schema(&["id", "keep", "rk"]),
            },
            join(JoinKind::Left, None, &["id", "y", "keep", "rk"]),
            PlanNode::Select {
                input: 4,
                exprs: vec![named("out", 4)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("id"),
            col("keep"),
            col("rk"),
            col("y"),
            ExprNode::Agg {
                name: "first".into(),
                args: vec![3],
            },
        ],
    );
    for (order, validation, observes_order, observes_filter) in [
        (JoinOrder::Right, JoinValidation::ManyToOne, true, true),
        (JoinOrder::RightLeft, JoinValidation::ManyToOne, true, true),
        (
            JoinOrder::LeftRight,
            JoinValidation::ManyToOne,
            false,
            false,
        ),
        (JoinOrder::LeftRight, JoinValidation::OneToOne, false, false),
        (JoinOrder::LeftRight, JoinValidation::ManyToMany, true, true),
        (JoinOrder::LeftRight, JoinValidation::OneToMany, true, true),
        (JoinOrder::LeftRight, JoinValidation::Unknown, true, true),
    ] {
        let PlanNode::Join {
            input_right,
            maintain_order,
            validation: join_validation,
            ..
        } = graph.nodes.get_mut(&4).unwrap()
        else {
            unreachable!()
        };
        *input_right = 3;
        *maintain_order = order;
        *join_validation = validation;
        let result = analyze(&graph).unwrap();
        let fields = refs(deps(&result, "out"));
        assert_eq!(
            fields.contains(&("dataframe_1", "rk")),
            observes_order,
            "{order:?} {validation:?}"
        );
        assert_eq!(
            fields.contains(&("dataframe_1", "keep")),
            observes_filter,
            "{order:?} {validation:?}"
        );
    }
}

#[test]
fn single_side_cartesian_filter_preserves_each_side_order() {
    let fields = &["x", "y", "lk", "z", "rk"];
    let mut cross = join(JoinKind::Cross, None, fields);
    let PlanNode::Join {
        input_left,
        input_right,
        maintain_order,
        ..
    } = &mut cross
    else {
        unreachable!()
    };
    *input_left = 2;
    *input_right = 3;
    *maintain_order = JoinOrder::LeftRight;
    let endpoint = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "lk"]),
            memory(1, &["z", "rk"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("lk", 0)],
                schema: schema(&["x", "y", "lk"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("rk", 1)],
                schema: schema(&["z", "rk"]),
            },
            cross,
            PlanNode::Filter {
                input: 4,
                predicate: named("keep", 2),
                schema: schema(fields),
            },
            PlanNode::Select {
                input: 5,
                exprs: vec![
                    named("left_first", 5),
                    named("right_first", 6),
                    named("right_last", 7),
                ],
                schema: schema(&["left_first", "right_first", "right_last"]),
            },
        ],
        [
            col("lk"),
            col("rk"),
            col("x"),
            col("y"),
            col("z"),
            endpoint("first", 3),
            endpoint("first", 4),
            endpoint("last", 4),
        ],
    );
    for (predicate, expected) in [("x", ("dataframe_0", "x")), ("z", ("dataframe_1", "z"))] {
        graph.exprs.insert(2, col(predicate));
        let result = analyze(&graph).unwrap();
        for (field, uses_right_order) in [
            ("left_first", false),
            ("right_first", true),
            ("right_last", true),
        ] {
            let fields = refs(deps(&result, field));
            assert_eq!(fields.contains(&("dataframe_0", "lk")), !uses_right_order);
            assert!(fields.contains(&expected));
            assert_eq!(fields.contains(&("dataframe_1", "rk")), uses_right_order);
        }
    }
}

#[test]
fn composite_join_aligns_filtered_or_matched_payloads_with_keys() {
    let stable_sort = |expr| ExprNode::SortBy {
        expr,
        by: vec![2],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let left_fields = &["a", "b", "k", "p"];
    let mut node = join(JoinKind::Left, Some(true), &["a", "b", "k", "p", "z"]);
    let PlanNode::Join {
        input_left,
        left_on,
        right_on,
        validation,
        maintain_order,
        ..
    } = &mut node
    else {
        unreachable!()
    };
    *input_left = 2;
    *left_on = vec![named("a", 0), named("b", 1)];
    *right_on = left_on.clone();
    *validation = JoinValidation::ManyToOne;
    *maintain_order = JoinOrder::LeftRight;
    let mut graph = plan(
        [
            memory(0, left_fields),
            memory(1, &["a", "b", "z"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 5), named("b", 6)],
                schema: schema(left_fields),
            },
            node,
            PlanNode::Select {
                input: 3,
                exprs: vec![named("first", 8), named("paired", 10), named("sum", 11)],
                schema: schema(&["first", "paired", "sum"]),
            },
        ],
        [
            col("a"),
            col("b"),
            col("k"),
            col("p"),
            col("z"),
            stable_sort(0),
            stable_sort(1),
            stable_sort(3),
            ExprNode::Agg {
                name: "first".into(),
                args: vec![4],
            },
            ExprNode::BinaryExpr {
                left: 3,
                right: 4,
                op: "Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![9],
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![4],
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![3],
            },
            ExprNode::Len,
        ],
    );
    let result = analyze(&graph).unwrap();
    for (field, observes_order) in [("first", true), ("paired", true), ("sum", false)] {
        assert_eq!(
            refs(deps(&result, field)).contains(&("dataframe_0", "k")),
            observes_order,
            "{field}"
        );
    }

    for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Full] {
        let PlanNode::Join {
            join_type,
            validation,
            maintain_order,
            schema: fields,
            ..
        } = graph.nodes.get_mut(&3).unwrap()
        else {
            unreachable!()
        };
        *join_type = kind;
        *validation = JoinValidation::ManyToMany;
        *maintain_order = JoinOrder::None;
        *fields = if *join_type == JoinKind::Full {
            schema(&["a", "b", "k", "p", "z", "a_r", "b_r"])
        } else {
            schema(&["a", "b", "k", "p", "z"])
        };
        let result = analyze(&graph).unwrap();
        assert!(refs(deps(&result, "paired")).contains(&("dataframe_0", "k")));
    }

    let PlanNode::HStack { exprs, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    *exprs = vec![named("p", 7)];
    let PlanNode::Join {
        join_type,
        validation,
        maintain_order,
        schema: fields,
        ..
    } = graph.nodes.get_mut(&3).unwrap()
    else {
        unreachable!()
    };
    *join_type = JoinKind::Semi;
    *validation = JoinValidation::default();
    *maintain_order = JoinOrder::None;
    *fields = schema(left_fields);
    graph.nodes.insert(
        4,
        PlanNode::Select {
            input: 3,
            exprs: vec![named("sum", 12), named("count", 13)],
            schema: schema(&["sum", "count"]),
        },
    );
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "sum")).contains(&("dataframe_0", "k")));
    assert!(!refs(deps(&result, "count")).contains(&("dataframe_0", "k")));
}

#[test]
fn single_key_membership_count_ignores_permutation_but_payload_observes_it() {
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let mut node = join(kind, None, &["id", "p", "k"]);
        let PlanNode::Join { input_left, .. } = &mut node else {
            unreachable!()
        };
        *input_left = 2;
        let graph = plan(
            [
                memory(0, &["id", "p", "k"]),
                memory(1, &["id"]),
                PlanNode::HStack {
                    input: 0,
                    exprs: vec![named("id", 2)],
                    schema: schema(&["id", "p", "k"]),
                },
                node,
                PlanNode::Select {
                    input: 3,
                    exprs: vec![named("count", 3), named("sum", 5)],
                    schema: schema(&["count", "sum"]),
                },
            ],
            [
                col("id"),
                col("k"),
                ExprNode::SortBy {
                    expr: 0,
                    by: vec![1],
                    stable: None,
                },
                ExprNode::Len,
                col("p"),
                ExprNode::Agg {
                    name: "sum".into(),
                    args: vec![4],
                },
            ],
        );
        let result = analyze(&graph).unwrap();
        assert!(!refs(deps(&result, "count")).contains(&("dataframe_0", "k")));
        assert!(refs(deps(&result, "sum")).contains(&("dataframe_0", "k")));
    }
}

#[test]
fn validated_left_join_tracks_struct_member_alignment_and_skips_complete_right_tuple_order() {
    let sort = |expr, key| ExprNode::SortBy {
        expr,
        by: vec![key],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let mut node = join(JoinKind::Left, None, &["a", "b", "p", "k", "z", "r", "st"]);
    let PlanNode::Join {
        input_left,
        input_right,
        left_on,
        right_on,
        validation,
        maintain_order,
        ..
    } = &mut node
    else {
        unreachable!()
    };
    *input_left = 2;
    *input_right = 3;
    *left_on = vec![named("a", 0), named("b", 1)];
    *right_on = left_on.clone();
    *validation = JoinValidation::ManyToOne;
    *maintain_order = JoinOrder::LeftRight;
    let mut graph = plan(
        [
            memory(0, &["a", "b", "p", "k"]),
            memory(1, &["a", "b", "z", "r"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 6), named("b", 7)],
                schema: schema(&["a", "b", "p", "k"]),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("st", 11)],
                schema: schema(&["a", "b", "z", "r", "st"]),
            },
            node,
            PlanNode::Select {
                input: 4,
                exprs: vec![named("weighted", 15), named("first", 16)],
                schema: schema(&["weighted", "first"]),
            },
        ],
        [
            col("a"),
            col("b"),
            col("p"),
            col("k"),
            col("z"),
            col("r"),
            sort(0, 3),
            sort(1, 3),
            sort(0, 5),
            sort(1, 5),
            sort(4, 5),
            ExprNode::Struct {
                fields: vec![named("member", 10)],
            },
            col("st"),
            ExprNode::StructField {
                expr: 12,
                name: "member".into(),
            },
            ExprNode::BinaryExpr {
                left: 2,
                right: 13,
                op: "Multiply".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![14],
            },
            ExprNode::Agg {
                name: "first".into(),
                args: vec![13],
            },
        ],
    );
    let result = analyze(&graph).unwrap();
    for dep in [("dataframe_0", "k"), ("dataframe_1", "r")] {
        assert!(refs(deps(&result, "weighted")).contains(&dep));
    }

    let PlanNode::HStack { exprs, .. } = graph.nodes.get_mut(&3).unwrap() else {
        unreachable!()
    };
    exprs.extend([named("a", 8), named("b", 9)]);
    let result = analyze(&graph).unwrap();
    let fields = refs(deps(&result, "first"));
    assert!(fields.contains(&("dataframe_1", "z")));
    assert!(fields.contains(&("dataframe_0", "k")));
    assert!(!fields.contains(&("dataframe_1", "r")));
}

#[test]
fn join_payload_keeps_the_alignment_of_its_own_keys() {
    for (kind, validation, sorted_side, key_dataset) in [
        (JoinKind::Left, JoinValidation::ManyToOne, 1, "dataframe_1"),
        (
            JoinKind::Right,
            JoinValidation::ManyToMany,
            0,
            "dataframe_0",
        ),
    ] {
        let mut node = join(kind, Some(true), &["a", "b", "p", "z", "k"]);
        let PlanNode::Join {
            input_left,
            input_right,
            left_on,
            right_on,
            validation: validate,
            maintain_order,
            ..
        } = &mut node
        else {
            unreachable!()
        };
        if sorted_side == 0 {
            *input_left = 2;
        } else {
            *input_right = 2;
        }
        *left_on = vec![named("a", 0), named("b", 1)];
        *right_on = left_on.clone();
        *validate = validation;
        *maintain_order = JoinOrder::LeftRight;
        let payload = if sorted_side == 0 { "p" } else { "z" };
        let sort = |expr| ExprNode::SortBy {
            expr,
            by: vec![2],
            stable: Some(StableSortOptions {
                descending: vec![false],
                nulls_last: vec![false],
            }),
        };
        let result = analyze(&plan(
            [
                memory(0, &["a", "b", "k", "p"]),
                memory(1, &["a", "b", "k", "z"]),
                PlanNode::Select {
                    input: sorted_side,
                    exprs: vec![
                        named("a", 5),
                        named("b", 6),
                        named(payload, 3 + sorted_side),
                    ],
                    schema: schema(&["a", "b", payload]),
                },
                node,
                PlanNode::Select {
                    input: 3,
                    exprs: vec![named("out", 8)],
                    schema: schema(&["out"]),
                },
            ],
            [
                col("a"),
                col("b"),
                col("k"),
                col("p"),
                col("z"),
                sort(0),
                sort(1),
                ExprNode::BinaryExpr {
                    left: 3,
                    right: 4,
                    op: "Multiply".into(),
                },
                ExprNode::Agg {
                    name: "sum".into(),
                    args: vec![7],
                },
            ],
        ))
        .unwrap();
        let fields = refs(deps(&result, "out"));
        assert!(fields.contains(&(key_dataset, "k")));
        assert!(fields.contains(&("dataframe_0", "p")));
        assert!(fields.contains(&("dataframe_1", "z")));
    }
}

#[test]
fn validated_left_join_carries_composite_key_sequence_only_into_observed_order() {
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let sort = |expr, key| ExprNode::SortBy {
        expr,
        by: vec![key],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let mut graph = plan(
        [
            memory(0, &["a", "b", "k"]),
            memory(1, &["a", "b", "z", "j"]),
            memory(2, &["p"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("k", 2)],
                schema: schema(&["a", "b", "k"]),
            },
            PlanNode::HConcat {
                inputs: vec![3, 2],
                strict: false,
                schema: schema(&["a", "b", "k", "p"]),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("a", 9), named("b", 10)],
                schema: schema(&["a", "b", "z", "j"]),
            },
            PlanNode::Join {
                input_left: 4,
                input_right: 1,
                left_on: vec![named("a", 0), named("b", 1)],
                right_on: vec![named("a", 0), named("b", 1)],
                join_type: JoinKind::Left,
                validation: JoinValidation::ManyToOne,
                maintain_order: JoinOrder::Right,
                suffix: "_right".into(),
                predicate: None,
                coalesce: None,
                schema: schema(&["a", "b", "k", "p", "z", "j"]),
            },
            PlanNode::Select {
                input: 6,
                exprs: vec![named("first", 11), named("sum", 12), named("len", 13)],
                schema: schema(&["first", "sum", "len"]),
            },
        ],
        [
            col("a"),
            col("b"),
            col("k"),
            col("p"),
            col("z"),
            col("j"),
            sort(0, 2),
            sort(1, 2),
            agg("first", 4),
            sort(0, 5),
            sort(1, 5),
            agg("first", 3),
            agg("sum", 3),
            ExprNode::Len,
        ],
    );
    for order in [
        JoinOrder::Right,
        JoinOrder::RightLeft,
        JoinOrder::Left,
        JoinOrder::LeftRight,
    ] {
        let PlanNode::Join { maintain_order, .. } = graph.nodes.get_mut(&6).unwrap() else {
            unreachable!()
        };
        *maintain_order = order;
        let result = analyze(&graph).unwrap();
        let left_order = ("dataframe_0", "k");
        assert_eq!(
            refs(deps(&result, "first")).contains(&left_order),
            matches!(order, JoinOrder::Right | JoinOrder::RightLeft),
            "{order:?}",
        );
        for field in ["sum", "len"] {
            assert!(
                !refs(deps(&result, field)).contains(&left_order),
                "{order:?}"
            );
        }
    }
    graph.nodes.insert(
        4,
        PlanNode::HStack {
            input: 0,
            exprs: vec![named("a", 6), named("b", 7)],
            schema: schema(&["a", "b", "k"]),
        },
    );
    graph.nodes.insert(
        6,
        PlanNode::Join {
            input_left: 4,
            input_right: 5,
            left_on: vec![named("a", 0), named("b", 1)],
            right_on: vec![named("a", 0), named("b", 1)],
            join_type: JoinKind::Left,
            validation: JoinValidation::OneToOne,
            maintain_order: JoinOrder::None,
            suffix: "_right".into(),
            predicate: None,
            coalesce: None,
            schema: schema(&["a", "b", "k", "z", "j"]),
        },
    );
    graph.nodes.insert(
        7,
        PlanNode::Select {
            input: 6,
            exprs: vec![named("first", 8)],
            schema: schema(&["first"]),
        },
    );
    let result = analyze(&graph).unwrap();
    let actual = refs(deps(&result, "first"));
    assert!(actual.contains(&("dataframe_0", "k")), "{actual:?}");
    assert!(actual.contains(&("dataframe_1", "z")), "{actual:?}");
}

#[test]
fn freshly_sorted_expression_observes_ordered_join_positions() {
    let fields = ["id", "x", "y", "w"];
    let mut graph = plan(
        [
            memory(0, &["id", "x", "y"]),
            memory(1, &["id", "w"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("w", 1)],
                schema: schema(&["id", "w"]),
            },
            join(JoinKind::Left, None, &fields),
            PlanNode::Select {
                input: 3,
                exprs: vec![named("out", 6)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("id"),
            col("w"),
            col("x"),
            col("y"),
            ExprNode::Sort {
                expr: 2,
                descending: false,
                nulls_last: Some(false),
            },
            ExprNode::BinaryExpr {
                left: 4,
                op: "Operator.Multiply".into(),
                right: 3,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![5],
            },
        ],
    );
    for (order, observes_right_sort) in [
        (JoinOrder::Right, true),
        (JoinOrder::RightLeft, true),
        (JoinOrder::Left, false),
    ] {
        let PlanNode::Join {
            input_right,
            maintain_order,
            ..
        } = graph.nodes.get_mut(&3).unwrap()
        else {
            unreachable!()
        };
        *input_right = 2;
        *maintain_order = order;
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "out")).contains(&("dataframe_1", "w")),
            observes_right_sort,
            "{order:?}",
        );
    }
}

#[test]
fn proved_empty_join_arms_determine_output_height() {
    for (kind, when_left_empty, when_right_empty) in [
        (JoinKind::Inner, None, None),
        (JoinKind::Semi, None, None),
        (JoinKind::Anti, None, Some("dataframe_0")),
        (JoinKind::Left, None, Some("dataframe_0")),
        (JoinKind::Right, Some("dataframe_1"), None),
        (JoinKind::Full, Some("dataframe_1"), Some("dataframe_0")),
        (JoinKind::Cross, None, None),
        (JoinKind::AsOf, None, Some("dataframe_0")),
        (JoinKind::IeJoin, None, None),
    ] {
        for (empty_side, retained) in [(0, when_left_empty), (1, when_right_empty)] {
            let fields = match kind {
                JoinKind::Semi | JoinKind::Anti => vec!["id", "x"],
                JoinKind::Cross => vec!["id", "x", "id_r", "y"],
                _ => vec!["id", "x", "y"],
            };
            let mut graph = plan(
                [
                    memory(0, &["id", "x"]),
                    memory(1, &["id", "y"]),
                    join(
                        kind.clone(),
                        (kind != JoinKind::Cross).then_some(true),
                        &fields,
                    ),
                    PlanNode::Select {
                        input: 2,
                        exprs: vec![named("len", 1)],
                        schema: schema(&["len"]),
                    },
                ],
                [col("id"), ExprNode::Len],
            );
            let original_schema = graph.nodes[&empty_side].schema().to_vec();
            graph.nodes.insert(
                empty_side,
                PlanNode::EmptySliceScan {
                    scan_id: empty_side,
                    schema: original_schema,
                },
            );
            let result = analyze(&graph).unwrap();
            assert_eq!(
                refs(deps(&result, "len")),
                retained
                    .into_iter()
                    .map(|name| (name, "*"))
                    .collect::<Vec<_>>(),
                "{kind:?} {empty_side}"
            );
        }
    }
}

#[test]
fn empty_join_payloads_read_neither_keys_nor_values() {
    let reduce = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    for (kind, empty, null_side) in [
        (JoinKind::Inner, 0, None),
        (JoinKind::Inner, 1, None),
        (JoinKind::Semi, 0, None),
        (JoinKind::Semi, 1, None),
        (JoinKind::Anti, 0, None),
        (JoinKind::Left, 0, None),
        (JoinKind::Left, 1, Some(("y", "dataframe_0"))),
        (JoinKind::Right, 0, Some(("x", "dataframe_1"))),
    ] {
        let left_only = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        let observed = null_side.map_or(
            if left_only || empty == 1 { "x" } else { "y" },
            |(field, _)| field,
        );
        let output = if left_only {
            vec!["id", "x"]
        } else {
            vec!["id", "x", "y"]
        };
        let mut graph = plan(
            [
                memory(0, &["id", "x"]),
                memory(1, &["id", "y"]),
                join(kind, Some(true), &output),
                PlanNode::Select {
                    input: 2,
                    exprs: vec![
                        named("sum", 2),
                        named("count", 3),
                        named("nulls", 4),
                        named("len", 5),
                    ],
                    schema: schema(&["sum", "count", "nulls", "len"]),
                },
            ],
            [
                col("id"),
                col(observed),
                reduce("sum", 1),
                reduce("count", 1),
                reduce("null_count", 1),
                reduce("len", 1),
            ],
        );
        graph.nodes.insert(
            empty,
            PlanNode::EmptySliceScan {
                scan_id: empty,
                schema: graph.nodes[&empty].schema().to_vec(),
            },
        );
        let result = analyze(&graph).unwrap();
        assert!(deps(&result, "count").is_empty());
        if null_side.is_none() {
            assert!(deps(&result, "sum").is_empty());
        }
        for field in ["nulls", "len"] {
            assert_eq!(
                refs(deps(&result, field)),
                null_side
                    .map(|(_, dataset)| (dataset, "*"))
                    .into_iter()
                    .collect::<Vec<_>>(),
                "{field}",
            );
        }
    }
}

#[test]
fn empty_full_join_retains_coalesced_right_key_and_dataset_join_step() {
    let out = analyze(&plan(
        [
            PlanNode::EmptySliceScan {
                scan_id: 0,
                schema: schema(&["id", "x"]),
            },
            memory(1, &["id", "y"]),
            join(JoinKind::Full, Some(true), &["id", "x", "y"]),
            PlanNode::Select {
                input: 2,
                exprs: vec![named("key", 0), named("count", 2), named("nulls", 3)],
                schema: schema(&["key", "count", "nulls"]),
            },
        ],
        [
            col("id"),
            col("x"),
            ExprNode::Agg {
                name: "count".into(),
                args: vec![1],
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![1],
            },
        ],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "key")), [("dataframe_1", "id")]);
    assert!(deps(&out, "count").is_empty());
    assert_eq!(refs(deps(&out, "nulls")), [("dataframe_1", "*")]);
    assert!(out
        .dataset_lineage
        .iter()
        .any(|dep| dep.field == "id" && has(dep, Indirect, Join)));
}

#[test]
fn predicate_join_records_empty_branch_metadata_through_union() {
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Full,
        JoinKind::Cross,
    ] {
        let preserved = matches!(kind, JoinKind::Left | JoinKind::Full);
        let graph = plan(
            [
                memory(0, &["x"]),
                PlanNode::EmptySliceScan {
                    scan_id: 1,
                    schema: schema(&["y"]),
                },
                PlanNode::Join {
                    input_left: 0,
                    input_right: 1,
                    left_on: vec![],
                    right_on: vec![],
                    join_type: kind,
                    validation: JoinValidation::default(),
                    maintain_order: JoinOrder::None,
                    suffix: "_r".into(),
                    predicate: Some(named("predicate", 2)),
                    coalesce: Some(false),
                    schema: schema(&["x", "y"]),
                },
                memory(3, &["x", "y"]),
                PlanNode::Union {
                    inputs: vec![2, 3],
                    schema: schema(&["x", "y"]),
                },
                PlanNode::Select {
                    input: if preserved { 2 } else { 4 },
                    exprs: vec![named("count", 3), named("nulls", 4)],
                    schema: schema(&["count", "nulls"]),
                },
            ],
            [
                col("x"),
                col("y"),
                ExprNode::BinaryExpr {
                    op: "Operator.Lt".into(),
                    left: 0,
                    right: 1,
                },
                ExprNode::Agg {
                    name: "count".into(),
                    args: vec![1],
                },
                ExprNode::Agg {
                    name: "null_count".into(),
                    args: vec![1],
                },
            ],
        );
        let result = analyze(&graph).unwrap();
        assert_eq!(refs(&result.dataset_lineage), [("dataframe_0", "x")]);
        assert!(has(&result.dataset_lineage[0], Indirect, Join));
        if preserved {
            assert!(deps(&result, "count").is_empty());
            assert_eq!(refs(deps(&result, "nulls")), [("dataframe_0", "*")]);
        } else {
            assert_eq!(
                refs(deps(&result, "count")),
                [("dataframe_3", "*"), ("dataframe_3", "y")]
            );
        }
    }
}

#[test]
fn only_the_preserved_outer_side_keeps_its_distinct_values() {
    for (kind, preserved, name, dataset) in [
        (JoinKind::Left, true, "x", "dataframe_0"),
        (JoinKind::Right, true, "y", "dataframe_1"),
        (JoinKind::Full, false, "x", "dataframe_0"),
        (JoinKind::Inner, false, "x", "dataframe_0"),
        (JoinKind::Semi, false, "x", "dataframe_0"),
        (JoinKind::Anti, false, "x", "dataframe_0"),
    ] {
        let fields: &[&str] = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            &["id", "x"]
        } else {
            &["id", "x", "id_r", "y"]
        };
        let agg = |name: &str, arg| ExprNode::Agg {
            name: name.into(),
            args: vec![arg],
        };
        let result = analyze(&plan(
            [
                memory(0, &["id", "x"]),
                memory(1, &["id", "y"]),
                join(kind.clone(), Some(false), fields),
                PlanNode::Select {
                    input: 2,
                    exprs: vec![
                        named("distinct", 3),
                        named("flags", 4),
                        named("min", 5),
                        named("max", 6),
                        named("sum", 7),
                        named("len", 8),
                    ],
                    schema: schema(&["distinct", "flags", "min", "max", "sum", "len"]),
                },
            ],
            [
                col("id"),
                col(name),
                ExprNode::Function {
                    name: "BooleanFunction.IsLastDistinct".into(),
                    args: vec![1],
                    height: FunctionHeight::Preserving,
                    options: None,
                },
                agg("n_unique", 1),
                agg("sum", 2),
                agg("min", 1),
                agg("max", 1),
                agg("sum", 1),
                agg("len", 1),
            ],
        ))
        .unwrap();
        for field in ["distinct", "flags", "min", "max", "sum", "len"] {
            let actual = refs(deps(&result, field));
            if preserved && matches!(field, "distinct" | "flags" | "min" | "max") {
                assert_eq!(actual, [(dataset, name)], "{kind:?} {field}");
            } else {
                for key in [
                    ("dataframe_0", "id"),
                    ("dataframe_1", "id"),
                    (
                        if kind == JoinKind::Right {
                            "dataframe_0"
                        } else {
                            "dataframe_1"
                        },
                        "*",
                    ),
                ] {
                    assert!(actual.contains(&key), "{kind:?} {field}: {actual:?}");
                }
            }
        }
    }
}

#[test]
fn outer_join_distinct_reductions_follow_preserved_rows_through_projection() {
    for (kind, name, dataset, other) in [
        (JoinKind::Left, "x", "dataframe_0", "dataframe_1"),
        (JoinKind::Right, "y", "dataframe_1", "dataframe_0"),
        (JoinKind::Full, "x", "dataframe_0", "dataframe_1"),
    ] {
        let function = |name: &str, arg| ExprNode::Function {
            name: name.into(),
            args: vec![arg],
            height: FunctionHeight::Preserving,
            options: None,
        };
        let agg = |name: &str, arg| ExprNode::Agg {
            name: name.into(),
            args: vec![arg],
        };
        for (permutation, preserves) in [
            (function("reverse", 1), true),
            (
                ExprNode::Sort {
                    expr: 1,
                    descending: false,
                    nulls_last: Some(false),
                },
                true,
            ),
            (
                ExprNode::SortBy {
                    expr: 1,
                    by: vec![0],
                    stable: None,
                },
                true,
            ),
            (
                ExprNode::Cast {
                    source_dtype: None,
                    expr: 1,
                    dtype: "Int128".into(),
                    options: Some(0),
                },
                true,
            ),
            (
                ExprNode::Cast {
                    source_dtype: None,
                    expr: 1,
                    dtype: "Int8".into(),
                    options: Some(2),
                },
                false,
            ),
        ] {
            let output = ["unique", "sum_flags", "max", "sum", "count", "any"];
            let result = analyze(&plan(
                [
                    memory(0, &["id", "x"]),
                    memory(1, &["id", "y"]),
                    join(kind.clone(), Some(false), &["id", "x", "id_r", "y"]),
                    PlanNode::Select {
                        input: 2,
                        exprs: vec![named("v", 2)],
                        schema: schema(&["v"]),
                    },
                    PlanNode::Select {
                        input: 3,
                        exprs: output
                            .iter()
                            .zip(5..)
                            .map(|(name, id)| named(name, id))
                            .collect(),
                        schema: schema(&output),
                    },
                ],
                [
                    col("id"),
                    col(name),
                    permutation,
                    col("v"),
                    function("BooleanFunction.IsFirstDistinct", 3),
                    agg("n_unique", 3),
                    agg("sum", 4),
                    agg("max", 3),
                    agg("sum", 3),
                    agg("count", 3),
                    agg("BooleanFunction.Any", 4),
                ],
            ))
            .unwrap();
            for field in output {
                let actual = refs(deps(&result, field));
                match (field, &kind, preserves) {
                    ("any", JoinKind::Left | JoinKind::Right, _) => {
                        assert_eq!(actual, [(dataset, "*")])
                    }
                    ("any", JoinKind::Full, _) => {
                        assert_eq!(actual, [(dataset, "*"), (other, "*")])
                    }
                    ("unique" | "sum_flags" | "max", JoinKind::Left | JoinKind::Right, true) => {
                        assert_eq!(actual, [(dataset, name)], "{kind:?} {field}")
                    }
                    _ => {
                        for key in [(dataset, "id"), (other, "id"), (other, "*")] {
                            assert!(actual.contains(&key), "{kind:?} {field}: {actual:?}");
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn outer_join_existence_and_value_set_reductions_are_independent() {
    let function = |name: &str, arg| ExprNode::Function {
        name: name.into(),
        args: vec![arg],
        height: FunctionHeight::Preserving,
        options: None,
    };
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    for (kind, dataset, name) in [
        (JoinKind::Left, "dataframe_0", "x"),
        (JoinKind::Right, "dataframe_1", "y"),
        (JoinKind::Full, "dataframe_0", "x"),
    ] {
        for explode_mapping in [false, true] {
            let result = analyze(&plan(
                [
                    memory(0, &["id", "x"]),
                    memory(1, &["id", "y"]),
                    join(kind.clone(), Some(false), &["id", "x", "id_r", "y"]),
                    PlanNode::Select {
                        input: 2,
                        exprs: vec![
                            named("any", 6),
                            named("empty", 7),
                            named("first_flag", 8),
                            named("first_sorted", 9),
                            named("last_sorted", 10),
                            named("unique", 11),
                        ],
                        schema: schema(&[
                            "any",
                            "empty",
                            "first_flag",
                            "first_sorted",
                            "last_sorted",
                            "unique",
                        ]),
                    },
                ],
                [
                    col("id"),
                    col(name),
                    function("BooleanFunction.IsFirstDistinct", 1),
                    ExprNode::Sort {
                        expr: 1,
                        descending: true,
                        nulls_last: Some(false),
                    },
                    literal(),
                    ExprNode::Window {
                        function: 1,
                        partition_by: vec![4],
                        order_by: vec![],
                        order_options: None,
                        explode_mapping,
                        join_mapping: false,
                        rolling: false,
                    },
                    agg("BooleanFunction.Any", 2),
                    agg("BooleanFunction.IsEmpty", 2),
                    agg("first_non_null", 2),
                    agg("first", 3),
                    agg("last", 3),
                    agg("n_unique", 5),
                ],
            ))
            .unwrap();
            for field in ["empty", "any", "first_flag"] {
                let actual = refs(deps(&result, field));
                if kind == JoinKind::Full {
                    assert_eq!(actual, [("dataframe_0", "*"), ("dataframe_1", "*")]);
                } else {
                    assert_eq!(actual, [(dataset, "*")]);
                }
            }
            for field in ["first_sorted", "last_sorted", "unique"] {
                let actual = refs(deps(&result, field));
                if kind == JoinKind::Full {
                    for expected in [
                        (dataset, name),
                        ("dataframe_0", "id"),
                        ("dataframe_1", "id"),
                    ] {
                        assert!(actual.contains(&expected), "{field}: {actual:?}");
                    }
                } else {
                    assert_eq!(actual, [(dataset, name)], "{field}");
                }
            }
        }
    }
}
