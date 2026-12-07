use super::*;
use crate::{analyze, model::Confidence};

fn select(input: NodeId, fields: &[(&str, ExprId)]) -> PlanNode {
    PlanNode::Select {
        input,
        exprs: fields
            .iter()
            .map(|&(name, expr)| named(name, expr))
            .collect(),
        schema: schema(&fields.iter().map(|&(name, _)| name).collect::<Vec<_>>()),
    }
}

fn filter(input: NodeId, predicate: ExprId, fields: &[&str]) -> PlanNode {
    PlanNode::Filter {
        input,
        predicate: named("keep", predicate),
        schema: schema(fields),
    }
}

fn agg(name: &str, expr: ExprId) -> ExprNode {
    ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    }
}

fn series(len: usize) -> ExprNode {
    ExprNode::Literal {
        value: "series".into(),
        dtype: "Int64".into(),
        is_series: true,
        known_len: Some(len),
        non_null: true,
    }
}

fn binary(op: &str, left: ExprId, right: ExprId) -> ExprNode {
    ExprNode::BinaryExpr {
        op: format!("Operator.{op}"),
        left,
        right,
    }
}

fn window(function: ExprId, partition_by: Vec<ExprId>) -> ExprNode {
    ExprNode::Window {
        function,
        partition_by,
        order_by: vec![],
        order_options: None,
        explode_mapping: false,
        join_mapping: false,
        rolling: false,
    }
}

#[test]
fn fixed_projections_preserve_membership_for_value_dependent_counts() {
    let mut graph = plan(
        [
            memory(0, &["x", "keep", "l"]),
            filter(0, 1, &["x", "keep", "l"]),
            select(1, &[("x", 0), ("l", 2), ("v", 3)]),
            PlanNode::HStack {
                input: 2,
                exprs: vec![named("t", 4), named("r", 16)],
                schema: schema(&["x", "l", "v", "t", "r"]),
            },
            select(
                3,
                &[
                    ("filtered", 7),
                    ("sum", 8),
                    ("lit_sum", 10),
                    ("rank_sum", 18),
                    ("len", 11),
                    ("exploded", 13),
                    ("window_count", 14),
                    ("frame_count", 15),
                ],
            ),
        ],
        [
            col("x"),
            col("keep"),
            col("l"),
            series(2),
            literal(),
            binary("Gt", 0, 4),
            ExprNode::Filter { input: 0, by: 5 },
            agg("len", 6),
            agg("sum", 0),
            col("t"),
            agg("sum", 9),
            agg("len", 0),
            ExprNode::Explode {
                expr: 2,
                preserves_rows: true,
            },
            agg("len", 12),
            window(15, vec![0]),
            ExprNode::Len,
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![19, 15],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            col("r"),
            agg("sum", 17),
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: true,
            },
        ],
    );
    for projection in [
        graph.nodes[&2].clone(),
        PlanNode::HStack {
            input: 1,
            exprs: vec![named("v", 3)],
            schema: schema(&["x", "keep", "l", "v"]),
        },
    ] {
        graph.nodes.insert(2, projection);
        let result = analyze(&graph).unwrap();
        for (field, value) in [
            ("filtered", "x"),
            ("sum", "x"),
            ("exploded", "l"),
            ("window_count", "x"),
        ] {
            let inputs = refs(deps(&result, field));
            assert!(
                inputs.contains(&("dataframe_0", "keep")),
                "{field}: {inputs:?}"
            );
            assert!(
                inputs.contains(&("dataframe_0", value)),
                "{field}: {inputs:?}"
            );
        }
        for field in ["lit_sum", "rank_sum", "len", "frame_count"] {
            assert!(
                deps(&result, field).is_empty(),
                "{field}: {:?}",
                refs(deps(&result, field))
            );
        }
    }

    graph.nodes.insert(4, select(3, &[("out", 15)]));
    for change_height in [
        PlanNode::MapFunction {
            input: 2,
            function: MapFunctionKind::Explode {
                columns: vec!["l".into()],
                preserves_rows: true,
            },
            schema: schema(&["l"]),
        },
        PlanNode::GroupBy {
            input: 2,
            kind: GroupKind::Keys,
            maintain_order: false,
            keys: vec![named("x", 0)],
            aggs: vec![],
            schema: schema(&["x"]),
        },
        PlanNode::Distinct {
            input: 2,
            subset: Some(vec!["x".into()]),
            keep: None,
            schema: schema(&["x"]),
        },
    ] {
        graph.nodes.insert(3, change_height);
        let result = analyze(&graph).unwrap();
        assert!(
            refs(deps(&result, "out")).contains(&("dataframe_0", "keep")),
            "{:?}",
            graph.nodes[&3]
        );
    }
}

#[test]
fn opaque_frame_height_observes_all_input_values() {
    let mut graph = plan(
        [
            memory(0, &["x", "y"]),
            select(0, &[("g", 1), ("h", 3), ("r", 4)]),
            PlanNode::Opaque {
                inputs: vec![1],
                description: "map".into(),
                schema: schema(&["g", "h", "r"]),
            },
            select(2, &[("len", 5), ("col_len", 7)]),
        ],
        [
            col("x"),
            agg("max", 0),
            col("y"),
            agg("max", 2),
            series(2),
            ExprNode::Len,
            col("r"),
            agg("len", 6),
        ],
    );
    for node in [
        graph.nodes[&2].clone(),
        PlanNode::MapFunction {
            input: 1,
            function: MapFunctionKind::Other { name: "map".into() },
            schema: schema(&["g", "h", "r"]),
        },
    ] {
        graph.nodes.insert(2, node);
        let result = analyze(&graph).unwrap();
        for field in ["len", "col_len"] {
            let inputs = refs(deps(&result, field));
            assert!(inputs.contains(&("dataframe_0", "x")));
            assert!(inputs.contains(&("dataframe_0", "y")));
            assert_eq!(result.fields[field].confidence, Confidence::Inferred);
        }
    }
}

#[test]
fn concat_and_cross_join_distinguish_operand_membership_from_height() {
    let mut graph = plan(
        [
            memory(0, &["x", "keep"]),
            filter(0, 1, &["x", "keep"]),
            select(1, &[("x", 0), ("a", 2)]),
            memory(1, &["y", "m"]),
            filter(3, 4, &["y", "m"]),
            select(4, &[("y", 3), ("b", 2)]),
            PlanNode::HConcat {
                inputs: vec![2, 5],
                strict: false,
                schema: schema(&["x", "y", "a", "b"]),
            },
            select(6, &[("x_sum", 5), ("y_sum", 6), ("x_len", 7), ("len", 8)]),
        ],
        [
            col("x"),
            col("keep"),
            series(2),
            col("y"),
            col("m"),
            agg("sum", 0),
            agg("sum", 3),
            agg("len", 0),
            ExprNode::Len,
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "x_sum")),
        [("dataframe_0", "keep"), ("dataframe_0", "x")]
    );
    assert_eq!(
        refs(deps(&result, "y_sum")),
        [("dataframe_1", "m"), ("dataframe_1", "y")]
    );
    for field in ["x_len", "len"] {
        assert!(deps(&result, field).is_empty());
    }

    for (right, schema_right) in [(5, "b"), (4, "m")] {
        graph.nodes.insert(
            6,
            PlanNode::Join {
                input_left: 2,
                input_right: right,
                left_on: vec![],
                right_on: vec![],
                join_type: JoinKind::Cross,
                validation: JoinValidation::Unknown,
                maintain_order: JoinOrder::None,
                suffix: "_right".into(),
                predicate: None,
                coalesce: None,
                schema: schema(&["x", "y", "a", schema_right]),
            },
        );
        let result = analyze(&graph).unwrap();
        let left = refs(deps(&result, "x_sum"));
        let right = refs(deps(&result, "y_sum"));
        assert!(left.contains(&("dataframe_0", "keep")));
        assert!(left.contains(&("dataframe_0", "x")));
        for field in ["m", "*"] {
            assert_eq!(left.contains(&("dataframe_1", field)), schema_right == "m");
        }
        assert_eq!(right, [("dataframe_1", "m"), ("dataframe_1", "y")]);
    }
}

#[test]
fn gather_uses_index_length_and_reads_values_only_when_selected() {
    let gather = |idx| ExprNode::Gather {
        expr: 0,
        idx,
        scalar: false,
    };
    let graph = plan(
        [
            memory(0, &["x", "idx"]),
            select(0, &[("len", 3), ("sum", 4), ("filtered_len", 9)]),
        ],
        [
            col("x"),
            col("idx"),
            gather(1),
            agg("len", 2),
            agg("sum", 2),
            literal(),
            binary("Gt", 1, 5),
            ExprNode::Filter { input: 1, by: 6 },
            gather(7),
            agg("len", 8),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "len")), [("dataframe_0", "*")]);
    assert_eq!(
        refs(deps(&result, "sum")),
        [("dataframe_0", "idx"), ("dataframe_0", "x")]
    );
    assert_eq!(
        refs(deps(&result, "filtered_len")),
        [("dataframe_0", "*"), ("dataframe_0", "idx")]
    );
}

#[test]
fn a_materialized_non_singleton_anchors_a_later_projection() {
    let mut graph = plan(
        [
            memory(0, &["n"]),
            select(0, &[("n", 1), ("i", 2)]),
            PlanNode::Sort {
                input: 1,
                by: vec![named("i", 3)],
                schema: schema(&["n", "i"]),
            },
            select(2, &[("i", 3), ("r", 5)]),
            select(3, &[("out", 6)]),
        ],
        [
            col("n"),
            agg("max", 0),
            series(3),
            col("i"),
            literal(),
            ExprNode::Function {
                name: "repeat".into(),
                args: vec![4, 1],
                height: FunctionHeight::Generating,
                options: None,
            },
            agg("len", 3),
        ],
    );
    for projection in [
        graph.nodes[&3].clone(),
        PlanNode::HStack {
            input: 2,
            exprs: vec![named("r", 5)],
            schema: schema(&["n", "i", "r"]),
        },
    ] {
        graph.nodes.insert(3, projection);
        graph.exprs.insert(2, series(3));
        assert!(deps(&analyze(&graph).unwrap(), "out").is_empty());
        graph.exprs.insert(2, series(1));
        assert_eq!(
            refs(deps(&analyze(&graph).unwrap(), "out")),
            [("dataframe_0", "n")]
        );
    }
}

#[test]
fn invariant_reducers_ignore_permutations_paired_only_with_scalars() {
    let graph = plan(
        [
            memory(0, &["x", "n", "g", "w", "y"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("c", 5)],
                schema: schema(&["x", "n", "g", "w", "y", "c"]),
            },
            PlanNode::GroupBy {
                input: 1,
                kind: GroupKind::Keys,
                maintain_order: false,
                keys: vec![named("g", 2)],
                aggs: vec![named("sum", 9), named("first", 10), named("paired", 12)],
                schema: schema(&["g", "sum", "first", "paired"]),
            },
        ],
        [
            col("x"),
            col("n"),
            col("g"),
            col("w"),
            col("y"),
            agg("max", 1),
            col("c"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![3],
                stable: None,
            },
            binary("Multiply", 7, 6),
            agg("sum", 8),
            agg("first", 8),
            binary("Multiply", 7, 4),
            agg("sum", 11),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "sum")),
        [("dataframe_0", "n"), ("dataframe_0", "x")]
    );
    assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "w")));
    assert!(refs(deps(&result, "paired")).contains(&("dataframe_0", "w")));
}

#[test]
fn mixed_window_keys_ignore_only_the_broadcast_scalar() {
    let graph = plan(
        [
            memory(0, &["n"]),
            select(0, &[("g", 1), ("r", 2)]),
            select(1, &[("constant", 6), ("mixed", 7)]),
        ],
        [
            col("n"),
            agg("max", 0),
            series(4),
            col("g"),
            col("r"),
            ExprNode::Len,
            window(5, vec![3, 4]),
            window(5, vec![8]),
            binary("Modulus", 4, 3),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(deps(&result, "constant").is_empty());
    assert_eq!(refs(deps(&result, "mixed")), [("dataframe_0", "n")]);
}
