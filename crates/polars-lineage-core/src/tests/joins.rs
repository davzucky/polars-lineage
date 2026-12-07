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
