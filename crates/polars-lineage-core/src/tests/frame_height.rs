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
        non_null: Some(true),
        all_null: false,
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
                options: None,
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
                non_null: Some(true),
                all_null: false,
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
                options: None,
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
                nulls_last: Some(false),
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

#[test]
fn implode_reads_membership_even_when_its_list_length_is_fixed() {
    let graph = plan(
        [
            memory(0, &["x", "y", "keep"]),
            filter(0, 1, &["x", "y", "keep"]),
            select(1, &[("x", 0), ("y", 2), ("r", 3)]),
            select(2, &[("out", 4), ("r", 5)]),
        ],
        [
            col("x"),
            col("keep"),
            col("y"),
            series(2),
            agg("implode", 0),
            col("r"),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "out")),
        vec![("dataframe_0", "keep"), ("dataframe_0", "x")]
    );
}

#[test]
fn exact_slice_height_is_independent_of_sort_order() {
    let graph = plan(
        [
            memory(0, &["x", "k"]),
            select(0, &[("x", 0), ("k", 1), ("r", 2)]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("k", 1)],
                schema: schema(&["x", "k", "r"]),
            },
            PlanNode::Slice {
                input: 2,
                offset: -2,
                len: Some(2),
                schema: schema(&["x", "k", "r"]),
            },
            select(3, &[("count", 3), ("sum", 4)]),
        ],
        [col("x"), col("k"), series(3), ExprNode::Len, agg("sum", 0)],
    );
    let result = analyze(&graph).unwrap();
    assert!(deps(&result, "count").is_empty());
    assert!(refs(deps(&result, "sum")).contains(&("dataframe_0", "k")));
}

#[test]
fn sorted_partition_keys_change_which_rows_receive_window_results() {
    let sorted = ExprNode::SortBy {
        expr: 0,
        by: vec![1],
        stable: None,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "w"]),
            select(0, &[("x", 0), ("w", 1), ("r", 2)]),
            select(1, &[("x", 0), ("w", 1), ("r", 3), ("k", 4)]),
            select(2, &[("out", 8), ("r", 3)]),
        ],
        [
            col("x"),
            col("w"),
            series(5),
            col("r"),
            sorted,
            col("k"),
            ExprNode::Len,
            literal(),
            window(6, vec![7, 5]),
        ],
    );
    for key in [4, 5] {
        graph.exprs.insert(8, window(6, vec![7, key]));
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "out")),
            [("dataframe_0", "w"), ("dataframe_0", "x")]
        );
    }
}

#[test]
fn imploded_struct_elements_keep_their_own_fields_and_row_membership() {
    let graph = plan(
        [
            memory(0, &["x", "y", "keep"]),
            filter(0, 2, &["x", "y", "keep"]),
            select(1, &[("x", 0), ("y", 1), ("r", 3)]),
            select(2, &[("out", 7)]),
        ],
        [
            col("x"),
            col("y"),
            col("keep"),
            series(2),
            ExprNode::Struct {
                fields: vec![named("x", 0), named("y", 1)],
            },
            agg("implode", 4),
            ExprNode::Explode {
                expr: 5,
                preserves_rows: true,
                options: None,
            },
            ExprNode::StructField {
                expr: 6,
                name: "x".into(),
            },
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "out")),
        [("dataframe_0", "keep"), ("dataframe_0", "x")]
    );
}

#[test]
fn explode_counts_use_fixed_width_only_for_compatible_nulls() {
    let mut graph = plan(
        [
            memory(0, &["x", "a", "keep"]),
            filter(0, 2, &["x", "a", "keep"]),
            select(1, &[("x", 0), ("a", 1), ("r", 3)]),
            select(2, &[("out", 9)]),
        ],
        [
            col("x"),
            col("a"),
            col("keep"),
            series(2),
            ExprNode::ConcatList {
                args: vec![0, 0],
                length_args: vec![],
            },
            ExprNode::ConcatArray {
                args: vec![0],
                array_args: vec![],
            },
            ExprNode::ConcatArray {
                args: vec![1, 0],
                array_args: vec![1],
            },
            ExprNode::ConcatList {
                args: vec![1, 0],
                length_args: vec![1],
            },
            ExprNode::Explode {
                expr: 4,
                preserves_rows: false,
                options: Some((false, true)),
            },
            agg("len", 8),
        ],
    );
    let PlanNode::Select { schema, .. } = graph.nodes.get_mut(&2).unwrap() else {
        unreachable!()
    };
    schema[1].dtype = "Array(Int64, shape=(2,))".into();
    for (expr, fixed) in [(4, true), (5, true), (6, false), (7, false)] {
        graph.exprs.insert(
            8,
            ExprNode::Explode {
                expr,
                preserves_rows: false,
                options: Some((false, true)),
            },
        );
        let result = analyze(&graph).unwrap();
        let inputs = refs(deps(&result, "out"));
        if fixed {
            assert!(inputs.is_empty(), "{expr}: {inputs:?}");
        } else {
            assert!(inputs.contains(&("dataframe_0", "a")), "{expr}: {inputs:?}");
            assert!(
                inputs.contains(&("dataframe_0", "keep")),
                "{expr}: {inputs:?}"
            );
        }
    }
}

#[test]
fn opaque_node_reads_only_the_live_fixed_projection() {
    let mut graph = plan(
        [
            memory(0, &["n", "keep"]),
            filter(0, 1, &["n", "keep"]),
            select(1, &[("r", 2)]),
            PlanNode::Opaque {
                inputs: vec![2],
                description: "map batches".into(),
                schema: schema(&["r"]),
            },
            select(3, &[("out", 3)]),
        ],
        [
            col("n"),
            col("keep"),
            series(2),
            ExprNode::Len,
            agg("max", 0),
            literal(),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(deps(&result, "out").is_empty());
    assert_eq!(result.fields["out"].confidence, Confidence::Inferred);
    graph.nodes.insert(2, select(1, &[("r", 2), ("g", 4)]));
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "out")).contains(&("dataframe_0", "n")));
    assert_eq!(result.fields["out"].confidence, Confidence::Inferred);

    graph
        .nodes
        .insert(5, select(1, &[("n", 0), ("r", 2), ("c", 5)]));
    graph.nodes.insert(
        6,
        PlanNode::Sort {
            nulls_last: Some(false),
            input: 5,
            by: vec![named("n", 0)],
            schema: schema(&["n", "r", "c"]),
        },
    );
    graph.nodes.insert(
        2,
        PlanNode::SimpleProjection {
            input: 6,
            columns: vec!["c".into()],
            schema: schema(&["c"]),
        },
    );
    let result = analyze(&graph).unwrap();
    assert!(deps(&result, "out").is_empty());
    assert_eq!(result.fields["out"].confidence, Confidence::Inferred);
}

#[test]
fn trailing_padding_is_visible_to_null_sensitive_reductions() {
    let graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("x", 0), ("r", 1)]),
            memory(1, &["y", "keep"]),
            filter(2, 2, &["y", "keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["x", "r", "y", "keep"]),
            },
            select(
                4,
                &[
                    ("sum", 3),
                    ("first", 4),
                    ("count", 5),
                    ("last", 6),
                    ("null_count", 7),
                    ("len", 8),
                ],
            ),
        ],
        [
            col("x"),
            series(2),
            col("keep"),
            agg("sum", 0),
            agg("first", 0),
            agg("count", 0),
            agg("last", 0),
            agg("null_count", 0),
            agg("len", 0),
        ],
    );
    let result = analyze(&graph).unwrap();
    for field in ["sum", "first", "count"] {
        let inputs = refs(deps(&result, field));
        assert!(inputs.contains(&("dataframe_0", "x")));
        assert!(inputs.iter().all(|(source, _)| *source == "dataframe_0"));
    }
    for field in ["last", "null_count", "len"] {
        let inputs = refs(deps(&result, field));
        assert!(inputs.contains(&("dataframe_1", "*")));
        assert!(inputs.contains(&("dataframe_1", "keep")));
    }
}

#[test]
fn padding_a_broadcast_scalar_can_create_a_new_partition() {
    let mut graph = plan(
        [
            memory(0, &["n"]),
            select(0, &[("c", 1), ("a", 2)]),
            memory(1, &["z"]),
            select(2, &[("b", 3)]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["c", "a", "b"]),
            },
            PlanNode::GroupBy {
                input: 4,
                kind: GroupKind::Keys,
                maintain_order: false,
                keys: vec![named("c", 4), named("b", 5)],
                aggs: vec![],
                schema: schema(&["c", "b"]),
            },
            select(5, &[("count", 6), ("key", 4)]),
        ],
        [
            col("n"),
            agg("max", 0),
            series(4),
            series(4),
            col("c"),
            col("b"),
            ExprNode::Len,
            window(6, vec![4, 5]),
        ],
    );
    let grouped = graph.nodes[&5].clone();
    for (count, padded) in [(4, false), (2, true)] {
        graph.exprs.insert(2, series(count));
        graph.nodes.insert(5, grouped.clone());
        graph
            .nodes
            .insert(6, select(5, &[("count", 6), ("key", 4)]));
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "count")).contains(&("dataframe_0", "n")),
            padded
        );
        assert!(refs(deps(&result, "key")).contains(&("dataframe_0", "n")));
        graph.nodes.insert(6, select(4, &[("count", 7)]));
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "count")).contains(&("dataframe_0", "n")),
            padded
        );
    }
}

#[test]
fn exact_empty_arm_prevents_any_cross_join_rows() {
    let graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("r", 0)]),
            memory(1, &["y", "keep"]),
            filter(2, 1, &["y", "keep"]),
            PlanNode::Join {
                input_left: 1,
                input_right: 3,
                left_on: vec![],
                right_on: vec![],
                join_type: JoinKind::Cross,
                validation: JoinValidation::Unknown,
                maintain_order: JoinOrder::None,
                suffix: "_right".into(),
                predicate: None,
                coalesce: None,
                schema: schema(&["r", "y", "keep"]),
            },
            select(4, &[("count", 2)]),
        ],
        [series(0), col("keep"), ExprNode::Len],
    );
    assert!(deps(&analyze(&graph).unwrap(), "count").is_empty());
}

#[test]
fn gather_defers_index_permutation_and_observes_receiver_permutation() {
    let sort = |expr, key| ExprNode::SortBy {
        expr,
        by: vec![key],
        stable: None,
    };
    let gather = |expr, idx| ExprNode::Gather {
        expr,
        idx,
        scalar: false,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "i", "w", "u"]),
            select(0, &[("total", 8), ("first", 9), ("receiver_total", 10)]),
        ],
        [
            col("x"),
            col("i"),
            col("w"),
            col("u"),
            sort(1, 2),
            sort(0, 3),
            gather(0, 4),
            gather(5, 1),
            agg("sum", 6),
            agg("first", 6),
            agg("sum", 7),
        ],
    );
    for (dtype, order_sensitive) in [("Int64", false), ("Float64", true)] {
        let PlanNode::DataFrameScan { schema, .. } = graph.nodes.get_mut(&0).unwrap() else {
            unreachable!()
        };
        schema[0].dtype = dtype.into();
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "total")).contains(&("dataframe_0", "w")),
            order_sensitive
        );
        assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "w")));
        assert!(refs(deps(&result, "receiver_total")).contains(&("dataframe_0", "u")));
    }
}

#[test]
fn broadcast_scalars_do_not_rank_rows_or_pair_reverse_positions() {
    let reverse = ExprNode::Function {
        name: "reverse".into(),
        args: vec![0],
        height: FunctionHeight::Preserving,
        options: None,
    };
    let mut ordered = window(9, vec![8]);
    let ExprNode::Window { order_by, .. } = &mut ordered else {
        unreachable!()
    };
    *order_by = vec![6, 10];
    let graph = plan(
        [
            memory(0, &["x", "w", "n"]),
            select(0, &[("x", 0), ("w", 1), ("c", 3), ("r", 4)]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("w", 1)],
                schema: schema(&["x", "w", "c", "r"]),
            },
            select(2, &[("ordered", 11), ("non_null", 15)]),
        ],
        [
            col("x"),
            col("w"),
            col("n"),
            agg("max", 2),
            series(4),
            col("r"),
            col("c"),
            literal(),
            binary("FloorDivide", 5, 7),
            agg("first", 5),
            ExprNode::Function {
                name: "negate".into(),
                args: vec![5],
                height: FunctionHeight::Elementwise,
                options: None,
            },
            ordered,
            reverse,
            binary("Plus", 12, 6),
            ExprNode::Function {
                name: "drop_nulls".into(),
                args: vec![13],
                height: FunctionHeight::Changing,
                options: None,
            },
            agg("len", 14),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(!refs(deps(&result, "ordered")).contains(&("dataframe_0", "n")));
    let non_null = refs(deps(&result, "non_null"));
    assert!(non_null.contains(&("dataframe_0", "x")));
    assert!(non_null.contains(&("dataframe_0", "n")));
    assert!(!non_null.contains(&("dataframe_0", "w")));
}

#[test]
fn slice_and_reverse_distinguish_selected_rows_from_null_padding() {
    let mut graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("x", 0), ("r", 1)]),
            memory(1, &["keep"]),
            filter(2, 2, &["keep"]),
            select(3, &[("c", 3), ("keep", 2)]),
            PlanNode::HConcat {
                inputs: vec![1, 4],
                strict: false,
                schema: schema(&["x", "r", "c", "keep"]),
            },
            select(5, &[("raw", 4), ("sum", 5), ("first", 6), ("count", 7)]),
        ],
        [
            col("x"),
            series(2),
            col("keep"),
            literal(),
            col("c"),
            agg("sum", 0),
            agg("first", 0),
            agg("count", 0),
            ExprNode::Function {
                name: "reverse".into(),
                args: vec![0],
                height: FunctionHeight::Preserving,
                options: None,
            },
            agg("sum", 8),
            agg("first", 8),
            agg("count", 8),
            binary("Plus", 0, 3),
            agg("sum", 12),
            ExprNode::Cast {
                source_dtype: None,
                expr: 0,
                dtype: "Int32".into(),
                options: Some(0),
            },
            agg("product", 14),
            agg("median", 8),
            ExprNode::Function {
                name: "BooleanFunction.IsNotNull".into(),
                args: vec![0],
                height: FunctionHeight::Elementwise,
                options: None,
            },
            agg("sum", 17),
            agg("mean", 17),
        ],
    );
    let from_right = |result: &LineageResult, field| {
        refs(deps(result, field)).contains(&("dataframe_1", "keep"))
    };
    let result = analyze(&graph).unwrap();
    assert!(from_right(&result, "raw"));
    for field in ["sum", "first", "count"] {
        assert!(!from_right(&result, field), "{field}");
    }

    graph
        .nodes
        .insert(6, select(5, &[("sum", 9), ("first", 10), ("count", 11)]));
    let result = analyze(&graph).unwrap();
    assert!(from_right(&result, "first"));
    assert!(!from_right(&result, "sum"));
    assert!(!from_right(&result, "count"));

    graph.nodes.insert(
        6,
        select(
            5,
            &[
                ("sum", 13),
                ("product", 15),
                ("median", 16),
                ("valid", 18),
                ("ratio", 19),
            ],
        ),
    );
    let result = analyze(&graph).unwrap();
    for field in ["sum", "product", "median", "valid"] {
        assert!(refs(deps(&result, field)).contains(&("dataframe_0", "x")));
        assert!(!from_right(&result, field), "{field}");
    }
    assert!(from_right(&result, "ratio"));

    graph.nodes.insert(
        6,
        PlanNode::Slice {
            input: 5,
            offset: -2,
            len: Some(2),
            schema: schema(&["x", "r", "c", "keep"]),
        },
    );
    graph
        .nodes
        .insert(7, select(6, &[("sum", 5), ("first", 6), ("count", 7)]));
    graph.root = 7;
    let result = analyze(&graph).unwrap();
    for field in ["sum", "first", "count"] {
        assert!(from_right(&result, field), "{field}");
    }
}

fn explode(input: NodeId, name: &str, options: (bool, bool), fields: &[&str]) -> PlanNode {
    PlanNode::MapFunction {
        input,
        function: MapFunctionKind::Explode {
            columns: vec![name.into()],
            preserves_rows: options.0 && options.1,
            options: Some(options),
        },
        schema: schema(fields),
    }
}

#[test]
fn window_join_and_disjoint_group_collection_have_different_exploded_counts() {
    let mut graph = plan(
        [
            memory(0, &["g"]),
            select(0, &[("g", 0), ("r", 1)]),
            select(1, &[("v", 4)]),
            explode(2, "v", (true, true), &["v"]),
            select(3, &[("out", 5)]),
        ],
        [
            col("g"),
            series(2),
            col("r"),
            ExprNode::ConcatList {
                args: vec![2, 2],
                length_args: vec![],
            },
            ExprNode::Window {
                function: 3,
                partition_by: vec![0],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: true,
                rolling: false,
            },
            ExprNode::Len,
            col("v"),
            ExprNode::Explode {
                expr: 6,
                preserves_rows: true,
                options: Some((true, true)),
            },
            agg("len", 7),
            agg("implode", 3),
            binary("Gt", 0, 11),
            literal(),
        ],
    );
    graph.nodes.insert(4, select(3, &[("out", 5)]));
    for root in [select(3, &[("out", 5)]), select(2, &[("out", 8)])] {
        graph.nodes.insert(4, root);
        assert_eq!(
            refs(deps(&analyze(&graph).unwrap(), "out")),
            [("dataframe_0", "*"), ("dataframe_0", "g")]
        );
    }
    graph.nodes.insert(4, select(3, &[("out", 5)]));
    graph.nodes.insert(
        2,
        PlanNode::GroupBy {
            input: 1,
            kind: GroupKind::Keys,
            maintain_order: true,
            keys: vec![named("g", 0)],
            aggs: vec![named("v", 9)],
            schema: schema(&["g", "v"]),
        },
    );
    assert!(deps(&analyze(&graph).unwrap(), "out").is_empty());

    graph.nodes.insert(5, filter(2, 10, &["g", "v"]));
    graph
        .nodes
        .insert(3, explode(5, "v", (true, true), &["g", "v"]));
    assert!(refs(deps(&analyze(&graph).unwrap(), "out")).contains(&("dataframe_0", "g")));
}

#[test]
fn zero_width_explode_and_zero_length_slice_ignore_unknown_input_height() {
    let mut graph = plan(
        [
            memory(0, &["x", "keep"]),
            filter(0, 0, &["x", "keep"]),
            select(1, &[("x", 1), ("v", 2)]),
            explode(2, "v", (false, false), &["x", "v"]),
            select(3, &[("out", 3)]),
        ],
        [
            col("keep"),
            col("x"),
            ExprNode::Literal {
                value: "[]".into(),
                dtype: "List(Int64)".into(),
                is_series: false,
                known_len: Some(0),
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Len,
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Slice {
                input: 1,
                offset: 4,
                length: 4,
            },
            agg("len", 5),
        ],
    );
    assert!(deps(&analyze(&graph).unwrap(), "out").is_empty());
    graph
        .nodes
        .insert(3, explode(2, "v", (true, true), &["x", "v"]));
    assert_eq!(
        refs(deps(&analyze(&graph).unwrap(), "out")),
        [("dataframe_0", "*"), ("dataframe_0", "keep"),]
    );
    graph.nodes.insert(4, select(1, &[("out", 6)]));
    assert!(deps(&analyze(&graph).unwrap(), "out").is_empty());
    graph.nodes.insert(
        3,
        PlanNode::Slice {
            input: 1,
            offset: -99,
            len: Some(0),
            schema: schema(&["x", "keep"]),
        },
    );
    graph.nodes.insert(4, select(3, &[("out", 3)]));
    assert!(deps(&analyze(&graph).unwrap(), "out").is_empty());
}

#[test]
fn full_slices_and_mask_counts_drop_only_unobserved_permutations() {
    let sort = |input| PlanNode::Sort {
        nulls_last: Some(false),
        input,
        by: vec![named("k", 1)],
        schema: schema(&["x", "k", "keep", "r"]),
    };
    let root = select(3, &[("count", 4), ("sum", 5), ("first", 6)]);
    let mut graph = plan(
        [
            memory(0, &["x", "k", "keep"]),
            select(0, &[("x", 0), ("k", 1), ("keep", 2), ("r", 3)]),
            sort(1),
            PlanNode::Slice {
                input: 2,
                offset: -3,
                len: Some(3),
                schema: schema(&["x", "k", "keep", "r"]),
            },
            root,
        ],
        [
            col("x"),
            col("k"),
            col("keep"),
            series(3),
            ExprNode::Len,
            agg("sum", 0),
            agg("first", 0),
            ExprNode::SortBy {
                expr: 2,
                by: vec![1],
                stable: None,
            },
            ExprNode::SortBy {
                expr: 0,
                by: vec![1],
                stable: None,
            },
            binary("Gt", 0, 8),
        ],
    );
    let fields = |out: &LineageResult, name| -> Vec<String> {
        deps(out, name)
            .iter()
            .map(|dep| dep.field.clone())
            .collect()
    };
    let out = analyze(&graph).unwrap();
    assert!(fields(&out, "count").is_empty());
    assert_eq!(fields(&out, "sum"), ["x"]);
    assert_eq!(fields(&out, "first"), ["k", "x"]);
    graph.nodes.insert(
        2,
        PlanNode::Sort {
            nulls_last: Some(false),
            input: 0,
            by: vec![named("k", 1)],
            schema: schema(&["x", "k", "keep"]),
        },
    );
    graph.nodes.insert(
        3,
        PlanNode::Slice {
            input: 2,
            offset: 0,
            len: Some(2),
            schema: schema(&["x", "k", "keep"]),
        },
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(fields(&out, "count"), ["*"]);
    assert_eq!(fields(&out, "sum"), ["k", "x"]);
    graph.nodes.insert(5, filter(3, 9, &["x", "k", "keep"]));
    graph.nodes.insert(6, select(5, &[("count", 4)]));
    graph.exprs.insert(9, binary("Gt", 0, 1));
    graph.root = 6;
    assert_eq!(fields(&analyze(&graph).unwrap(), "count"), ["*", "k", "x"]);
    graph.exprs.insert(9, binary("Gt", 0, 8));
    graph.root = 4;
    graph.nodes.insert(3, filter(0, 7, &["x", "k", "keep"]));
    let out = analyze(&graph).unwrap();
    assert_eq!(fields(&out, "count"), ["*", "keep"]);
    assert_eq!(fields(&out, "sum"), ["k", "keep", "x"]);
    graph.nodes.insert(3, filter(0, 9, &["x", "k", "keep"]));
    assert_eq!(fields(&analyze(&graph).unwrap(), "count"), ["*", "k", "x"]);
}

#[test]
fn container_concat_explode_uses_container_shape_and_keeps_struct_members() {
    let mut input = memory(0, &["x", "y", "a"]);
    let PlanNode::DataFrameScan { schema, .. } = &mut input else {
        unreachable!()
    };
    schema[2].dtype = "Array(Int64, shape=(2,))".into();

    let mut graph = plan(
        [
            input,
            select(0, &[("x", 0), ("y", 1), ("a", 2), ("r", 3)]),
            select(1, &[("out", 7), ("member", 11)]),
        ],
        [
            col("x"),
            col("y"),
            col("a"),
            series(2),
            ExprNode::ConcatArray {
                args: vec![2, 0],
                array_args: vec![2],
            },
            ExprNode::Explode {
                expr: 4,
                preserves_rows: true,
                options: Some((true, true)),
            },
            ExprNode::Struct {
                fields: vec![named("x", 0), named("y", 1)],
            },
            agg("len", 5),
            ExprNode::ConcatList {
                args: vec![6],
                length_args: vec![],
            },
            ExprNode::Explode {
                expr: 8,
                preserves_rows: true,
                options: Some((true, true)),
            },
            ExprNode::ConcatArray {
                args: vec![6],
                array_args: vec![],
            },
            ExprNode::StructField {
                expr: 9,
                name: "x".into(),
            },
            ExprNode::ConcatList {
                args: vec![0, 0],
                length_args: vec![],
            },
            col("l"),
        ],
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&out, "out")), [("dataframe_0", "a")]);
    assert_eq!(refs(deps(&out, "member")), [("dataframe_0", "x")]);
    assert_eq!(out.fields["member"].confidence, Confidence::Exact);

    graph.exprs.insert(
        9,
        ExprNode::Explode {
            expr: 10,
            preserves_rows: true,
            options: Some((true, true)),
        },
    );
    assert_eq!(
        refs(deps(&analyze(&graph).unwrap(), "member")),
        [("dataframe_0", "x")]
    );

    graph
        .nodes
        .insert(1, select(0, &[("x", 0), ("r", 3), ("l", 12)]));
    graph.nodes.insert(2, select(1, &[("out", 7)]));
    graph.exprs.insert(
        4,
        ExprNode::ConcatList {
            args: vec![13, 0],
            length_args: vec![13],
        },
    );
    assert!(deps(&analyze(&graph).unwrap(), "out").is_empty());
}

#[test]
fn struct_member_extraction_observes_gather_order_only_for_ordered_consumers() {
    let graph = plan(
        [
            memory(0, &["x", "y", "i", "w"]),
            select(0, &[("raw", 7), ("first", 8), ("sum", 9)]),
        ],
        [
            col("x"),
            col("y"),
            col("i"),
            col("w"),
            ExprNode::Struct {
                fields: vec![named("x", 0), named("y", 1)],
            },
            ExprNode::SortBy {
                expr: 2,
                by: vec![3],
                stable: None,
            },
            ExprNode::Gather {
                expr: 4,
                idx: 5,
                scalar: false,
            },
            ExprNode::StructField {
                expr: 6,
                name: "x".into(),
            },
            agg("first", 7),
            agg("sum", 7),
        ],
    );
    let out = analyze(&graph).unwrap();
    for field in ["raw", "first", "sum"] {
        let sources = refs(deps(&out, field));
        assert!(sources.contains(&("dataframe_0", "x")));
        assert!(sources.contains(&("dataframe_0", "i")));
        assert!(!sources.contains(&("dataframe_0", "y")));
        assert_eq!(sources.contains(&("dataframe_0", "w")), field != "sum");
    }
}

#[test]
fn sorted_partition_counts_ignore_key_order_after_sorting_by_the_same_key() {
    let mut graph = plan(
        [
            memory(0, &["x", "y", "w"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("k", 3)],
                schema: schema(&["x", "y", "w", "k"]),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("n", 6), named("other", 7)],
                schema: schema(&["x", "y", "w", "k", "n", "other"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 2,
                by: vec![named("k", 4), named("y", 1)],
                schema: schema(&["x", "y", "w", "k", "n", "other"]),
            },
            select(3, &[("same", 9), ("different", 11), ("payload", 12)]),
        ],
        [
            col("x"),
            col("y"),
            col("w"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            col("k"),
            ExprNode::Len,
            window(5, vec![4]),
            window(5, vec![1]),
            col("n"),
            agg("first", 8),
            col("other"),
            agg("first", 10),
            agg("first", 1),
        ],
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&out, "same")),
        [("dataframe_0", "*"), ("dataframe_0", "x")]
    );
    for field in ["different", "payload"] {
        assert!(refs(deps(&out, field)).contains(&("dataframe_0", "w")));
    }
    if let PlanNode::Sort { by, .. } = graph.nodes.get_mut(&3).unwrap() {
        by.reverse();
    }
    let out = analyze(&graph).unwrap();
    let sources = refs(deps(&out, "same"));
    assert!(sources.contains(&("dataframe_0", "y")));
    assert!(sources.contains(&("dataframe_0", "w")));
}

#[test]
fn merge_sorted_keys_control_first_but_leave_integer_sum_unchanged() {
    let mut graph = plan(
        [
            memory(0, &["k", "x"]),
            select(0, &[("k", 0), ("x", 1), ("r", 2)]),
            memory(1, &["k", "x"]),
            select(2, &[("k", 0), ("x", 1), ("r", 2)]),
            PlanNode::MergeSorted {
                input_left: 1,
                input_right: 3,
                key: "k".into(),
                schema: schema(&["k", "x", "r"]),
            },
            select(4, &[("first", 3), ("sum", 4)]),
        ],
        [
            col("k"),
            col("x"),
            series(2),
            agg("first", 1),
            agg("sum", 1),
        ],
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&out, "first")),
        [
            ("dataframe_0", "k"),
            ("dataframe_0", "x"),
            ("dataframe_1", "k"),
            ("dataframe_1", "x"),
        ]
    );
    assert_eq!(
        refs(deps(&out, "sum")),
        [("dataframe_0", "x"), ("dataframe_1", "x")]
    );
    for (node, input) in [(6, 1), (7, 3)] {
        graph.nodes.insert(
            node,
            PlanNode::Sort {
                nulls_last: Some(false),
                input,
                by: vec![named("k", 0)],
                schema: schema(&["k", "x", "r"]),
            },
        );
    }
    if let PlanNode::MergeSorted {
        input_left,
        input_right,
        ..
    } = graph.nodes.get_mut(&4).unwrap()
    {
        *input_left = 6;
        *input_right = 7;
    }
    assert_eq!(
        refs(deps(&analyze(&graph).unwrap(), "first")),
        refs(deps(&out, "first")),
    );
}

#[test]
fn imploded_struct_members_keep_sort_order_for_first_only() {
    let member_schema = FieldSchema {
        name: "s".into(),
        dtype: "Struct".into(),
        children: schema(&["x", "y"]),
    };
    let graph = plan(
        [
            memory(0, &["x", "y", "w"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 0,
                by: vec![named("w", 2)],
                schema: schema(&["x", "y", "w"]),
            },
            select(1, &[("s", 4)]),
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::Explode {
                    columns: vec!["s".into()],
                    preserves_rows: true,
                    options: Some((true, true)),
                },
                schema: vec![member_schema],
            },
            PlanNode::MapFunction {
                input: 3,
                function: MapFunctionKind::Unnest {
                    columns: vec!["s".into()],
                    separator: None,
                },
                schema: schema(&["x", "y"]),
            },
            select(4, &[("first", 5), ("sum", 6)]),
        ],
        [
            col("x"),
            col("y"),
            col("w"),
            ExprNode::Struct {
                fields: vec![named("x", 0), named("y", 1)],
            },
            agg("implode", 3),
            agg("first", 0),
            agg("sum", 0),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "first")),
        [("dataframe_0", "w"), ("dataframe_0", "x")]
    );
    let sum = refs(deps(&result, "sum"));
    assert!(sum.contains(&("dataframe_0", "x")));
    assert!(!sum.contains(&("dataframe_0", "w")));
    assert!(!sum.contains(&("dataframe_0", "y")));
}

fn function(name: &str, args: Vec<ExprId>, height: FunctionHeight) -> ExprNode {
    ExprNode::Function {
        name: name.into(),
        args,
        height,
        options: None,
    }
}

#[test]
fn padding_pairs_observe_alignment_and_zero_padding_survives_projection() {
    use FunctionHeight::{Changing, Elementwise, Preserving};
    let mut graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("x", 0), ("r", 1)]),
            memory(1, &["keep"]),
            filter(2, 2, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["x", "r", "keep"]),
            },
            select(
                4,
                &[
                    ("opposed", 6),
                    ("aligned", 7),
                    ("masked_shift", 10),
                    ("shift", 11),
                    ("sorted", 13),
                    ("trailing_argmin", 14),
                    ("leading_argmin", 15),
                    ("leading_last", 16),
                    ("removed", 18),
                    ("zero_sum", 21),
                    ("zero_mean", 22),
                    ("filled_sum", 25),
                    ("null_count", 26),
                ],
            ),
        ],
        [
            col("x"),
            series(2),
            col("keep"),
            function("reverse", vec![0], Preserving),
            binary("Plus", 0, 3),
            binary("Plus", 0, 0),
            agg("sum", 4),
            agg("sum", 5),
            function("shift", vec![0, 23], Preserving),
            binary("Plus", 0, 8),
            agg("sum", 9),
            agg("sum", 8),
            ExprNode::Sort {
                expr: 0,
                descending: false,
                nulls_last: Some(false),
            },
            agg("sum", 12),
            agg("arg_min", 0),
            agg("arg_min", 3),
            agg("last", 3),
            function("drop_nulls", vec![0], Changing),
            agg("len", 17),
            function("BooleanFunction.IsNotNull", vec![0], Elementwise),
            ExprNode::Cast {
                source_dtype: None,
                expr: 19,
                dtype: "Int32".into(),
                options: Some(0),
            },
            agg("sum", 20),
            agg("mean", 20),
            literal(),
            function("fill_null", vec![0, 27], Elementwise),
            agg("sum", 24),
            agg("null_count", 4),
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            col("v"),
            agg("sum", 28),
            agg("count", 28),
        ],
    );
    let result = analyze(&graph).unwrap();
    for (field, keeps_padding) in [
        ("opposed", true),
        ("aligned", false),
        ("masked_shift", false),
        ("shift", true),
        ("sorted", false),
        ("trailing_argmin", true),
        ("leading_argmin", true),
        ("leading_last", false),
        ("removed", false),
        ("zero_sum", false),
        ("zero_mean", true),
        ("filled_sum", false),
        ("null_count", true),
    ] {
        let inputs = refs(deps(&result, field));
        assert!(
            inputs.contains(&("dataframe_0", "x")),
            "{field}: {inputs:?}"
        );
        assert_eq!(
            inputs.contains(&("dataframe_1", "keep")),
            keeps_padding,
            "{field}"
        );
    }

    graph.nodes.insert(5, select(4, &[("v", 20)]));
    graph
        .nodes
        .insert(6, select(5, &[("sum", 29), ("count", 30)]));
    graph.root = 6;
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "sum")), [("dataframe_0", "x")]);
    assert!(refs(deps(&result, "count")).contains(&("dataframe_1", "keep")));

    graph.nodes.insert(5, select(4, &[("x", 3)]));
    graph.nodes.insert(
        6,
        PlanNode::Slice {
            input: 5,
            offset: 0,
            len: Some(2),
            schema: schema(&["x"]),
        },
    );
    graph.nodes.insert(7, select(6, &[("sum", 21)]));
    graph.exprs.insert(21, agg("sum", 0));
    graph.root = 7;
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "sum")).contains(&("dataframe_1", "keep")));
}

#[test]
fn each_group_row_is_collected_once_only_by_row_local_expressions() {
    let group = |expr| PlanNode::GroupBy {
        input: 1,
        kind: GroupKind::Keys,
        maintain_order: true,
        keys: vec![named("g", 0)],
        aggs: vec![named("v", expr)],
        schema: vec![
            schema(&["g"]).remove(0),
            FieldSchema {
                name: "v".into(),
                dtype: "List(Int64)".into(),
                children: vec![],
            },
        ],
    };
    let mut graph = plan(
        [
            memory(0, &["g", "x"]),
            select(0, &[("g", 0), ("x", 1), ("r", 2)]),
            group(4),
            explode(2, "v", (true, true), &["g", "v"]),
            select(3, &[("len", 5), ("sum", 6), ("count", 7), ("first", 8)]),
        ],
        [
            col("g"),
            col("x"),
            series(2),
            col("v"),
            agg("implode", 1),
            ExprNode::Len,
            agg("sum", 3),
            agg("count", 3),
            agg("first", 3),
            function("extend_constant", vec![1, 11, 11], FunctionHeight::Changing),
            agg("implode", 9),
            literal(),
            function("ListFunction.Length", vec![3], FunctionHeight::Elementwise),
            agg("sum", 12),
            ExprNode::ConcatList {
                args: vec![1, 1],
                length_args: vec![],
            },
            agg("implode", 14),
            binary("Eq", 0, 11),
            ExprNode::Explode {
                expr: 3,
                preserves_rows: false,
                options: Some((false, false)),
            },
            agg("sum", 17),
            agg("count", 17),
            agg("first", 17),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(deps(&result, "len").is_empty());
    assert_eq!(refs(deps(&result, "sum")), [("dataframe_0", "x")]);
    assert!(!refs(deps(&result, "count")).contains(&("dataframe_0", "g")));
    assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "g")));

    graph
        .nodes
        .insert(4, select(2, &[("sum", 18), ("count", 19), ("first", 20)]));
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "sum")), [("dataframe_0", "x")]);
    assert!(!refs(deps(&result, "count")).contains(&("dataframe_0", "g")));
    assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "g")));

    graph.nodes.insert(4, select(2, &[("len", 13)]));
    assert!(deps(&analyze(&graph).unwrap(), "len").is_empty());

    graph.nodes.insert(2, group(15));
    graph
        .nodes
        .insert(4, explode(3, "v", (true, true), &["g", "v"]));
    graph.nodes.insert(5, select(4, &[("len", 5)]));
    graph.root = 5;
    assert!(deps(&analyze(&graph).unwrap(), "len").is_empty());

    graph.nodes.insert(2, group(10));
    graph.nodes.insert(4, select(3, &[("len", 5)]));
    graph.root = 4;
    assert!(refs(deps(&analyze(&graph).unwrap(), "len")).contains(&("dataframe_0", "g")));

    graph.nodes.insert(2, group(4));
    graph.nodes.insert(3, filter(2, 16, &["g", "v"]));
    graph
        .nodes
        .insert(4, explode(3, "v", (true, true), &["g", "v"]));
    graph.nodes.insert(5, select(4, &[("sum", 6)]));
    graph.root = 5;
    assert!(refs(deps(&analyze(&graph).unwrap(), "sum")).contains(&("dataframe_0", "g")));
}

#[test]
fn integer_divisors_and_gather_indices_can_nullify_non_null_values() {
    let graph = plan(
        [
            memory(0, &["x", "idx"]),
            select(0, &[("div", 6), ("mod", 7), ("literal", 8), ("member", 14)]),
        ],
        [
            col("x"),
            function(
                "BooleanFunction.IsNotNull",
                vec![0],
                FunctionHeight::Elementwise,
            ),
            ExprNode::Cast {
                source_dtype: None,
                expr: 1,
                dtype: "Int64".into(),
                options: Some(0),
            },
            literal(),
            binary("FloorDivide", 3, 2),
            binary("Modulus", 3, 2),
            agg("null_count", 4),
            agg("null_count", 5),
            agg("null_count", 9),
            binary("FloorDivide", 2, 3),
            ExprNode::ConcatList {
                args: vec![0],
                length_args: vec![],
            },
            ExprNode::Struct {
                fields: vec![named("xs", 10)],
            },
            ExprNode::Gather {
                expr: 11,
                idx: 15,
                scalar: false,
            },
            ExprNode::StructField {
                expr: 12,
                name: "xs".into(),
            },
            agg("null_count", 13),
            col("idx"),
        ],
    );
    let result = analyze(&graph).unwrap();
    for field in ["div", "mod"] {
        assert!(refs(deps(&result, field)).contains(&("dataframe_0", "x")));
    }
    assert!(deps(&result, "literal").is_empty());
    let fields = refs(deps(&result, "member"));
    assert!(fields.contains(&("dataframe_0", "idx")));
    assert!(!fields.contains(&("dataframe_0", "x")));
}

#[test]
fn folded_empty_union_arms_supply_no_values() {
    let mut graph = plan(
        [
            PlanNode::EmptySliceScan {
                scan_id: 0,
                schema: schema(&["x"]),
            },
            memory(1, &["x"]),
            PlanNode::Union {
                inputs: vec![0, 1],
                schema: schema(&["x"]),
            },
            select(2, &[("sum", 1), ("len", 2)]),
        ],
        [col("x"), agg("sum", 0), ExprNode::Len],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "sum")), [("dataframe_1", "x")]);
    assert_eq!(refs(deps(&result, "len")), [("dataframe_1", "*")]);
    graph.nodes.insert(0, memory(0, &["x"]));
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "sum")),
        [("dataframe_0", "x"), ("dataframe_1", "x")]
    );
}

#[test]
fn exploding_two_columns_defers_their_independent_element_orders() {
    let mut graph = plan(
        [
            memory(0, &["x", "y", "w"]),
            select(0, &[("x", 4), ("y", 5)]),
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Explode {
                    columns: vec!["x".into(), "y".into()],
                    preserves_rows: true,
                    options: Some((true, true)),
                },
                schema: schema(&["x", "y"]),
            },
            select(2, &[("sum", 6), ("paired", 8)]),
        ],
        [
            col("x"),
            col("y"),
            col("w"),
            ExprNode::SortBy {
                expr: 1,
                by: vec![2],
                stable: None,
            },
            agg("implode", 0),
            agg("implode", 3),
            agg("sum", 0),
            binary("Multiply", 0, 1),
            agg("sum", 7),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(!refs(deps(&result, "sum")).contains(&("dataframe_0", "w")));
    assert!(refs(deps(&result, "paired")).contains(&("dataframe_0", "w")));

    graph.nodes.insert(1, select(0, &[("x", 5), ("y", 5)]));
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "paired")),
        [("dataframe_0", "*"), ("dataframe_0", "y")]
    );
}

#[test]
fn sorted_padding_and_zero_masks_survive_materialization() {
    let sort = |nulls_last| ExprNode::Sort {
        expr: 0,
        descending: false,
        nulls_last: Some(nulls_last),
    };
    let cast = |expr| ExprNode::Cast {
        source_dtype: None,
        expr,
        dtype: "Int64".into(),
        options: Some(0),
    };
    let int = |value: &str| ExprNode::Literal {
        value: value.into(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
        all_null: false,
    };
    let mut graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("x", 0), ("r", 1)]),
            memory(1, &["keep"]),
            filter(2, 2, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["x", "r", "keep"]),
            },
            select(4, &[("x", 0), ("a", 3), ("b", 4), ("s", 7), ("z", 22)]),
            select(
                5,
                &[
                    ("opposed", 13),
                    ("arg_max", 14),
                    ("shifted_pair", 16),
                    ("shifted_alone", 17),
                    ("leading_shift", 19),
                    ("leading_wrong_shift", 21),
                    ("zero_mask", 28),
                    ("zero_is_null", 30),
                    ("negated_zero", 32),
                    ("absolute_zero", 34),
                    ("multiplied_zero", 36),
                    ("nonzero", 38),
                    ("drop_null_count", 40),
                    ("trailing_shift", 42),
                    ("trailing_wrong_shift", 44),
                    ("zero_count", 46),
                    ("double_fill_mask", 48),
                    ("arithmetic_count", 50),
                ],
            ),
        ],
        [
            col("x"),
            series(2),
            col("keep"),
            sort(true),
            sort(false),
            int("1"),
            int("-1"),
            function("shift", vec![0, 5], FunctionHeight::Preserving),
            col("a"),
            col("b"),
            col("s"),
            col("z"),
            binary("Plus", 8, 9),
            agg("sum", 12),
            agg("arg_max", 8),
            binary("Plus", 0, 10),
            agg("sum", 15),
            agg("sum", 10),
            function("shift", vec![9, 5], FunctionHeight::Preserving),
            agg("sum", 18),
            function("shift", vec![9, 6], FunctionHeight::Preserving),
            agg("sum", 20),
            function("fill_null", vec![0, 23], FunctionHeight::Elementwise),
            int("0"),
            cast(11),
            function(
                "BooleanFunction.IsNotNull",
                vec![24],
                FunctionHeight::Elementwise,
            ),
            cast(25),
            int("2"),
            agg("sum", 26),
            function(
                "BooleanFunction.IsNull",
                vec![24],
                FunctionHeight::Elementwise,
            ),
            agg("sum", 29),
            function("negate", vec![11], FunctionHeight::Elementwise),
            agg("sum", 31),
            function("abs", vec![11], FunctionHeight::Elementwise),
            agg("sum", 33),
            binary("Multiply", 11, 27),
            agg("sum", 35),
            binary("Plus", 11, 5),
            agg("sum", 37),
            function("drop_nulls", vec![0], FunctionHeight::Changing),
            agg("null_count", 39),
            function("shift", vec![8, 6], FunctionHeight::Preserving),
            agg("sum", 41),
            function("shift", vec![8, 5], FunctionHeight::Preserving),
            agg("sum", 43),
            function("fill_null", vec![11, 23], FunctionHeight::Elementwise),
            agg("count", 45),
            function(
                "BooleanFunction.IsNotNull",
                vec![45],
                FunctionHeight::Elementwise,
            ),
            agg("sum", 47),
            binary("Plus", 45, 5),
            agg("count", 49),
        ],
    );
    let result = analyze(&graph).unwrap();
    for field in [
        "opposed",
        "shifted_alone",
        "leading_wrong_shift",
        "trailing_wrong_shift",
        "nonzero",
    ] {
        assert!(
            refs(deps(&result, field)).contains(&("dataframe_1", "keep")),
            "{field}"
        );
    }
    assert!(refs(deps(&result, "arg_max")).contains(&("dataframe_1", "keep")));
    for field in [
        "shifted_pair",
        "leading_shift",
        "trailing_shift",
        "negated_zero",
        "absolute_zero",
        "multiplied_zero",
    ] {
        assert_eq!(
            refs(deps(&result, field)),
            [("dataframe_0", "x")],
            "{field}"
        );
    }
    for field in ["drop_null_count", "zero_is_null"] {
        assert!(deps(&result, field).is_empty(), "{field}");
    }
    for field in [
        "zero_mask",
        "zero_count",
        "double_fill_mask",
        "arithmetic_count",
    ] {
        assert_eq!(
            refs(deps(&result, field)),
            [("dataframe_1", "*"), ("dataframe_1", "keep")],
            "{field}",
        );
    }

    // Older IR did not record where the sort put nulls.
    graph
        .exprs
        .insert(3, serde_json::from_str(r#"{"Sort":{"expr":0}}"#).unwrap());
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "arg_max")).contains(&("dataframe_1", "keep")));
}

#[test]
fn grouped_permutations_and_filters_keep_their_distinct_dependencies() {
    let mut graph = plan(
        [
            memory(0, &["g", "x", "w"]),
            select(0, &[("g", 0), ("x", 1), ("w", 2), ("r", 3)]),
            PlanNode::GroupBy {
                input: 1,
                kind: GroupKind::Keys,
                maintain_order: true,
                keys: vec![named("g", 0)],
                aggs: vec![named("v", 11)],
                schema: vec![
                    schema(&["g"]).remove(0),
                    FieldSchema {
                        name: "v".into(),
                        dtype: "List(Int64)".into(),
                        children: vec![],
                    },
                ],
            },
            explode(2, "v", (false, true), &["g", "v"]),
            PlanNode::MapFunction {
                input: 3,
                function: MapFunctionKind::RowIndex {
                    name: "i".into(),
                    offset: 0,
                },
                schema: schema(&["g", "v", "i"]),
            },
            select(
                4,
                &[("len", 17), ("sum", 18), ("count", 19), ("indexed", 21)],
            ),
        ],
        [
            col("g"),
            col("x"),
            col("w"),
            series(3),
            literal(),
            col("v"),
            ExprNode::SortBy {
                expr: 1,
                by: vec![2],
                stable: None,
            },
            function("shift", vec![1, 4], FunctionHeight::Preserving),
            binary("Gt", 1, 4),
            ExprNode::Filter { input: 1, by: 8 },
            ExprNode::Filter { input: 1, by: 23 },
            agg("implode", 1),
            agg("implode", 6),
            agg("implode", 7),
            agg("implode", 9),
            agg("implode", 10),
            col("i"),
            ExprNode::Len,
            agg("sum", 5),
            agg("count", 5),
            binary("Multiply", 16, 5),
            agg("sum", 20),
            agg("mean", 1),
            binary("Gt", 1, 22),
            function("reverse", vec![1], FunctionHeight::Preserving),
            binary("Plus", 24, 4),
            agg("implode", 25),
            function("cum_sum", vec![1], FunctionHeight::Preserving),
            function("abs", vec![27], FunctionHeight::Elementwise),
            agg("implode", 28),
            function(
                "BooleanFunction.IsDuplicated",
                vec![1],
                FunctionHeight::Preserving,
            ),
            agg("implode", 30),
            function("clip", vec![2, 4, 4], FunctionHeight::Elementwise),
            binary("Gt", 32, 4),
            ExprNode::Filter { input: 1, by: 33 },
            agg("implode", 34),
            function(
                "BooleanFunction.IsFirstDistinct",
                vec![1],
                FunctionHeight::Preserving,
            ),
            agg("implode", 36),
            function(
                "BooleanFunction.IsLastDistinct",
                vec![1],
                FunctionHeight::Preserving,
            ),
            agg("implode", 38),
            function("reverse", vec![24], FunctionHeight::Preserving),
            binary("Multiply", 40, 2),
            agg("implode", 41),
        ],
    );
    for (agg, options, height_deps, value_observes_group) in [
        (11, (false, true), vec![], false),
        (12, (false, true), vec![], false),
        (13, (false, true), vec![], true),
        (26, (false, true), vec![], false),
        (29, (false, true), vec![], true),
        (31, (false, true), vec![], true),
        (35, (false, true), vec![("dataframe_0", "w")], false),
        (37, (false, true), vec![], true),
        (39, (false, true), vec![], true),
        (42, (false, true), vec![], false),
        (14, (false, true), vec![("dataframe_0", "x")], false),
        (
            14,
            (true, true),
            vec![
                ("dataframe_0", "*"),
                ("dataframe_0", "g"),
                ("dataframe_0", "x"),
            ],
            true,
        ),
        (
            15,
            (false, true),
            vec![
                ("dataframe_0", "*"),
                ("dataframe_0", "g"),
                ("dataframe_0", "x"),
            ],
            true,
        ),
    ] {
        let Some(PlanNode::GroupBy { aggs, .. }) = graph.nodes.get_mut(&2) else {
            unreachable!()
        };
        aggs[0].expr = agg;
        graph.nodes.insert(3, explode(2, "v", options, &["g", "v"]));
        let result = analyze(&graph).unwrap();
        assert_eq!(refs(deps(&result, "len")), height_deps, "{agg} {options:?}");
        for name in ["sum", "count"] {
            let actual = refs(deps(&result, name));
            if name == "count" && matches!(agg, 31 | 37 | 39) {
                assert!(actual.is_empty(), "{agg}: {actual:?}");
                continue;
            }
            assert!(actual.contains(&("dataframe_0", "x")), "{agg} {name}");
            assert_eq!(
                actual.contains(&("dataframe_0", "g")),
                value_observes_group,
                "{agg} {name}"
            );
            if matches!(agg, 11 | 12 | 26) {
                assert_eq!(actual, [("dataframe_0", "x")]);
            }
        }
        if agg != 35 {
            assert!(refs(deps(&result, "indexed")).contains(&("dataframe_0", "g")));
        }
    }
}

#[test]
fn integer_zero_masks_are_aligned_with_nullable_numerators() {
    let exprs = [
        col("x"),
        col("y"),
        col("w"),
        ExprNode::SortBy {
            expr: 0,
            by: vec![2],
            stable: None,
        },
        function(
            "BooleanFunction.IsNotNull",
            vec![1],
            FunctionHeight::Elementwise,
        ),
        ExprNode::Cast {
            source_dtype: None,
            expr: 4,
            dtype: "Int64".into(),
            options: Some(0),
        },
        ExprNode::Cast {
            source_dtype: None,
            expr: 4,
            dtype: "Float32".into(),
            options: Some(0),
        },
        binary("Divide", 3, 5),
        binary("FloorDivide", 3, 5),
        binary("Modulus", 3, 5),
        binary("FloorDivide", 3, 6),
        binary("Modulus", 3, 6),
        agg("null_count", 7),
        agg("null_count", 8),
        agg("null_count", 9),
        agg("null_count", 10),
        agg("null_count", 11),
    ];
    let graph = plan(
        [
            memory(0, &["x", "y", "w"]),
            select(
                0,
                &[
                    ("div", 12),
                    ("floor", 13),
                    ("mod", 14),
                    ("float_floor", 15),
                    ("float_mod", 16),
                ],
            ),
        ],
        exprs,
    );
    let result = analyze(&graph).unwrap();
    for field in ["div", "floor", "mod"] {
        assert_eq!(
            refs(deps(&result, field)),
            [
                ("dataframe_0", "w"),
                ("dataframe_0", "x"),
                ("dataframe_0", "y")
            ]
        );
    }
    for field in ["float_floor", "float_mod"] {
        assert_eq!(refs(deps(&result, field)), [("dataframe_0", "x")]);
    }
}

#[test]
fn exploded_struct_fields_keep_their_member_permutations() {
    let field = |name: &str| ExprNode::StructField {
        expr: 6,
        name: name.into(),
    };
    let structure = FieldSchema {
        name: "s".into(),
        dtype: "Struct".into(),
        children: schema(&["x", "y"]),
    };
    let graph = plan(
        [
            memory(0, &["x", "y", "w"]),
            select(0, &[("s", 5)]),
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Explode {
                    columns: vec!["s".into()],
                    preserves_rows: true,
                    options: Some((true, true)),
                },
                schema: vec![structure],
            },
            select(2, &[("sum", 9), ("paired", 11)]),
        ],
        [
            col("x"),
            col("y"),
            col("w"),
            ExprNode::SortBy {
                expr: 1,
                by: vec![2],
                stable: None,
            },
            ExprNode::Struct {
                fields: vec![named("x", 0), named("y", 3)],
            },
            ExprNode::ConcatList {
                args: vec![4, 4],
                length_args: vec![],
            },
            col("s"),
            field("x"),
            field("y"),
            agg("sum", 7),
            binary("Multiply", 7, 8),
            agg("sum", 10),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "sum")), [("dataframe_0", "x")]);
    assert_eq!(
        refs(deps(&result, "paired")),
        [
            ("dataframe_0", "w"),
            ("dataframe_0", "x"),
            ("dataframe_0", "y")
        ]
    );
}

#[test]
fn sorting_on_plain_partition_key_does_not_use_a_tie_breaker_for_count() {
    let mut graph = plan(
        [
            memory(0, &["g", "b"]),
            select(0, &[("g", 0), ("b", 1), ("n", 3)]),
            PlanNode::Sort {
                input: 1,
                by: vec![named("g", 0), named("b", 1)],
                nulls_last: Some(false),
                schema: schema(&["g", "b", "n"]),
            },
            select(2, &[("first", 5)]),
        ],
        [
            col("g"),
            col("b"),
            ExprNode::Len,
            window(2, vec![0]),
            col("n"),
            agg("first", 4),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "first")),
        [("dataframe_0", "*"), ("dataframe_0", "g")]
    );
    let Some(PlanNode::Sort { by, .. }) = graph.nodes.get_mut(&2) else {
        unreachable!()
    };
    by.reverse();
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "b")));
}

#[test]
fn zero_divisors_depend_on_proven_operand_dtype() {
    let cast = |expr, dtype: &str| ExprNode::Cast {
        source_dtype: None,
        expr,
        dtype: dtype.into(),
        options: Some(0),
    };
    for op in ["FloorDivide", "Modulus"] {
        let result = analyze(&plan(
            [
                memory(0, &["x", "y"]),
                select(
                    0,
                    &[("product", 8), ("list", 11), ("abs", 14), ("negated", 17)],
                ),
            ],
            [
                col("x"),
                col("y"),
                literal(),
                function(
                    "BooleanFunction.IsNotNull",
                    vec![1],
                    FunctionHeight::Elementwise,
                ),
                cast(3, "Int64"),
                agg("product", 0),
                binary(op, 2, 5),
                ExprNode::ConcatList {
                    args: vec![2],
                    length_args: vec![],
                },
                agg("null_count", 6),
                function("ListFunction.Sum", vec![7], FunctionHeight::Elementwise),
                binary(op, 9, 4),
                agg("null_count", 10),
                cast(3, "Float32"),
                binary(op, 2, 15),
                agg("null_count", 13),
                function("abs", vec![12], FunctionHeight::Elementwise),
                binary(op, 2, 19),
                agg("null_count", 16),
                cast(12, "Float64"),
                function("negate", vec![18], FunctionHeight::Elementwise),
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&result, "product")), [("dataframe_0", "x")]);
        assert_eq!(refs(deps(&result, "list")), [("dataframe_0", "y")]);
        assert!(deps(&result, "abs").is_empty());
        assert!(deps(&result, "negated").is_empty());
    }
}

#[test]
fn grouped_and_independent_lists_share_only_canonical_permutations() {
    let stable = StableSortOptions {
        descending: vec![false],
        nulls_last: vec![false],
    };
    let sort = |expr, key, stable| ExprNode::SortBy {
        expr,
        by: vec![key],
        stable,
    };
    let mut graph = plan(
        [
            memory(0, &["g", "x", "y", "w"]),
            select(0, &[("a", 8), ("b", 9)]),
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Explode {
                    columns: vec!["a".into(), "b".into()],
                    preserves_rows: false,
                    options: Some((false, true)),
                },
                schema: schema(&["a", "b"]),
            },
            select(2, &[("out", 13)]),
        ],
        [
            col("g"),
            col("x"),
            col("y"),
            col("w"),
            sort(1, 3, Some(stable.clone())),
            // Equivalent keys can have different expression IDs.
            sort(2, 6, Some(stable)),
            col("w"),
            function("reverse", vec![1], FunctionHeight::Preserving),
            agg("implode", 4),
            agg("implode", 5),
            col("a"),
            col("b"),
            binary("Multiply", 10, 11),
            agg("sum", 12),
            function("reverse", vec![2], FunctionHeight::Preserving),
            agg("implode", 7),
            agg("implode", 14),
            agg("implode", 2),
            sort(2, 3, None),
            agg("implode", 18),
        ],
    );
    for grouped in [false, true] {
        for (a, b, needs_w, needs_g) in [
            (8, 9, false, false),
            (15, 16, false, false),
            (15, 17, false, grouped),
            (8, 19, true, grouped),
        ] {
            let aggs = vec![named("a", a), named("b", b)];
            graph.nodes.insert(
                1,
                if grouped {
                    PlanNode::GroupBy {
                        input: 0,
                        kind: GroupKind::Keys,
                        maintain_order: true,
                        keys: vec![named("g", 0)],
                        aggs,
                        schema: schema(&["g", "a", "b"]),
                    }
                } else {
                    PlanNode::Select {
                        input: 0,
                        exprs: aggs,
                        schema: schema(&["a", "b"]),
                    }
                },
            );
            let result = analyze(&graph).unwrap();
            let fields = refs(deps(&result, "out"));
            assert!(fields.contains(&("dataframe_0", "x")));
            assert!(fields.contains(&("dataframe_0", "y")));
            assert_eq!(
                fields.contains(&("dataframe_0", "w")),
                needs_w,
                "{grouped} {a} {b}"
            );
            assert_eq!(
                fields.contains(&("dataframe_0", "g")),
                needs_g,
                "{grouped} {a} {b}"
            );
        }
    }
}

#[test]
fn padded_mask_wrappers_and_tied_extrema_observe_horizontal_height() {
    let out = analyze(&plan(
        [
            memory(0, &["x"]),
            select(0, &[("x", 0), ("index", 1)]),
            memory(2, &["keep"]),
            filter(2, 2, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["x", "index", "keep"]),
            },
            select(
                4,
                &[
                    ("sum", 9),
                    ("count", 11),
                    ("min", 12),
                    ("null_sum", 14),
                    ("argmin", 19),
                    ("raw_sum", 20),
                ],
            ),
        ],
        [
            col("x"),
            series(3),
            col("keep"),
            literal(),
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            function("shift", vec![0, 3], FunctionHeight::Preserving),
            function("fill_null", vec![5, 4], FunctionHeight::Elementwise),
            function(
                "BooleanFunction.IsNotNull",
                vec![6],
                FunctionHeight::Elementwise,
            ),
            function("abs", vec![7], FunctionHeight::Elementwise),
            agg("sum", 8),
            function("shift", vec![7, 3], FunctionHeight::Preserving),
            agg("count", 10),
            agg("min", 7),
            ExprNode::Cast {
                source_dtype: None,
                expr: 7,
                dtype: "Null".into(),
                options: Some(1),
            },
            agg("sum", 13),
            function("reverse", vec![0], FunctionHeight::Preserving),
            function("drop_nulls", vec![15], FunctionHeight::Changing),
            function(
                "BooleanFunction.IsNotNull",
                vec![16],
                FunctionHeight::Elementwise,
            ),
            ExprNode::Cast {
                source_dtype: None,
                expr: 17,
                dtype: "Int64".into(),
                options: Some(0),
            },
            agg("arg_min", 18),
            agg("sum", 0),
        ],
    ))
    .unwrap();
    for name in ["sum", "count", "argmin"] {
        let dependencies = refs(deps(&out, name));
        assert!(
            dependencies.contains(&("dataframe_2", "*")),
            "{name}: {dependencies:?}"
        );
        assert!(
            dependencies.contains(&("dataframe_2", "keep")),
            "{name}: {dependencies:?}"
        );
    }
    assert!(deps(&out, "min").is_empty());
    assert!(deps(&out, "null_sum").is_empty());
    assert_eq!(refs(deps(&out, "raw_sum")), [("dataframe_0", "x")]);
}

#[test]
fn float_functions_keep_divisors_non_null_without_assuming_non_null_inputs() {
    for name in ["floor", "ceil", "round", "sign", "sqrt", "clip"] {
        for nullable in [false, true] {
            let mut args = vec![3];
            if name == "clip" {
                args.extend([1, 1]);
            }
            let graph = plan(
                [memory(0, &["x"]), select(0, &[("div", 7), ("mod", 8)])],
                [
                    col("x"),
                    literal(),
                    function(
                        "BooleanFunction.IsNotNull",
                        vec![0],
                        FunctionHeight::Elementwise,
                    ),
                    ExprNode::Cast {
                        source_dtype: None,
                        expr: if nullable { 0 } else { 2 },
                        dtype: "Float64".into(),
                        options: Some(0),
                    },
                    function(name, args, FunctionHeight::Elementwise),
                    binary("FloorDivide", 1, 4),
                    binary("Modulus", 1, 4),
                    agg("null_count", 5),
                    agg("null_count", 6),
                ],
            );
            let out = analyze(&graph).unwrap();
            for field in ["div", "mod"] {
                let actual = refs(deps(&out, field));
                if nullable {
                    assert!(actual.contains(&("dataframe_0", "x")), "{name}: {actual:?}");
                } else {
                    assert!(actual.is_empty(), "{name}: {actual:?}");
                }
            }
        }
    }
}

#[test]
fn equal_group_filters_preserve_pairing_across_a_joint_explode() {
    let not = |arg| ExprNode::Function {
        name: "BooleanFunction.Not".into(),
        args: vec![arg],
        height: FunctionHeight::Elementwise,
        options: Some("(BooleanFunction.Not,)".into()),
    };
    for (shared, negate) in [(true, false), (false, false), (true, true), (false, true)] {
        let out = analyze(&plan(
            [
                memory(0, &["g", "x", "y", "a", "b"]),
                select(
                    0,
                    &[("g", 0), ("x", 1), ("y", 2), ("a", 3), ("b", 4), ("r", 5)],
                ),
                PlanNode::GroupBy {
                    input: 1,
                    kind: GroupKind::Keys,
                    maintain_order: true,
                    keys: vec![named("g", 0)],
                    aggs: vec![named("xs", 12), named("ys", 13)],
                    schema: ["g", "xs", "ys"]
                        .map(|name| FieldSchema {
                            name: name.into(),
                            dtype: if name == "g" { "Int64" } else { "List(Int64)" }.into(),
                            children: vec![],
                        })
                        .to_vec(),
                },
                PlanNode::MapFunction {
                    input: 2,
                    function: MapFunctionKind::Explode {
                        columns: vec!["xs".into(), "ys".into()],
                        preserves_rows: false,
                        options: Some((false, true)),
                    },
                    schema: schema(&["g", "xs", "ys"]),
                },
                select(3, &[("out", 17)]),
            ],
            [
                col("g"),
                col("x"),
                col("y"),
                col("a"),
                col("b"),
                series(3),
                literal(),
                if negate { not(3) } else { binary("Gt", 3, 6) },
                col(if shared { "a" } else { "b" }),
                if negate {
                    function("reverse", vec![19], FunctionHeight::Preserving)
                } else {
                    binary("Gt", 8, 6)
                },
                ExprNode::Filter { input: 1, by: 7 },
                ExprNode::Filter { input: 2, by: 9 },
                agg("implode", 10),
                agg("implode", 11),
                col("xs"),
                col("ys"),
                binary("Multiply", 14, 15),
                agg("sum", 16),
                function("reverse", vec![8], FunctionHeight::Preserving),
                not(18),
            ],
        ))
        .unwrap();
        let actual = refs(deps(&out, "out"));
        assert_eq!(actual.contains(&("dataframe_0", "g")), !shared);
        for field in ["x", "y", "a"] {
            assert!(actual.contains(&("dataframe_0", field)));
        }
    }
}

#[test]
fn materialized_padding_supplies_null_free_masks_and_constant_reductions() {
    let mut null = literal();
    if let ExprNode::Literal {
        value,
        dtype,
        non_null,
        ..
    } = &mut null
    {
        *value = "None".into();
        *dtype = "Null".into();
        *non_null = Some(false);
    }
    let output = analyze(&plan(
        [
            memory(0, &["x", "alive"]),
            filter(0, 1, &["x", "alive"]),
            memory(2, &["keep"]),
            filter(2, 2, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["x", "alive", "keep"]),
            },
            PlanNode::HStack {
                input: 4,
                exprs: vec![named("v", 10)],
                schema: schema(&["x", "alive", "keep", "v"]),
            },
            select(
                5,
                &[
                    ("count", 13),
                    ("max", 14),
                    ("product", 15),
                    ("null_count", 16),
                    ("missing_count", 18),
                    ("coalesced_count", 20),
                    ("cast_count", 23),
                ],
            ),
        ],
        [
            col("x"),
            col("alive"),
            col("keep"),
            literal(),
            null,
            ExprNode::Function {
                name: "shift".into(),
                args: vec![0, 3],
                height: FunctionHeight::Preserving,
                options: Some("()".into()),
            },
            function(
                "BooleanFunction.IsNotNull",
                vec![5],
                FunctionHeight::Elementwise,
            ),
            ExprNode::Ternary {
                predicate: 6,
                truthy: 5,
                falsy: 3,
            },
            function(
                "BooleanFunction.IsNotNull",
                vec![7],
                FunctionHeight::Elementwise,
            ),
            ExprNode::Cast {
                source_dtype: None,
                expr: 8,
                dtype: "Int64".into(),
                options: Some(0),
            },
            function("abs", vec![9], FunctionHeight::Elementwise),
            col("v"),
            function("shift", vec![11, 3], FunctionHeight::Preserving),
            agg("count", 12),
            agg("max", 11),
            agg("product", 11),
            agg("null_count", 11),
            binary("EqValidity", 5, 4),
            agg("count", 17),
            function("coalesce", vec![5, 3], FunctionHeight::Elementwise),
            agg("count", 19),
            ExprNode::Cast {
                source_dtype: None,
                expr: 0,
                dtype: "Null".into(),
                options: Some(1),
            },
            function(
                "BooleanFunction.IsNull",
                vec![21],
                FunctionHeight::Elementwise,
            ),
            agg("count", 22),
        ],
    ))
    .unwrap();
    for field in [
        "count",
        "max",
        "missing_count",
        "coalesced_count",
        "cast_count",
    ] {
        let actual = refs(deps(&output, field));
        assert!(
            actual.contains(&("dataframe_2", "keep")),
            "{field}: {actual:?}"
        );
        assert!(
            actual.contains(&("dataframe_2", "*")),
            "{field}: {actual:?}"
        );
        assert!(
            !actual.contains(&("dataframe_0", "x")),
            "{field}: {actual:?}"
        );
    }
    for field in ["product", "null_count"] {
        assert!(deps(&output, field).is_empty(), "{field}");
    }
}

#[test]
fn unique_extrema_ignore_trailing_padding_but_observe_leading_padding() {
    let mut stop = literal();
    if let ExprNode::Literal { value, .. } = &mut stop {
        *value = "3".into();
    }
    let output = analyze(&plan(
        [
            memory(0, &["x"]),
            select(0, &[("r", 2)]),
            memory(2, &["keep"]),
            filter(2, 4, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["r", "keep"]),
            },
            select(4, &[("min", 5), ("max", 6), ("reversed", 8)]),
        ],
        [
            literal(),
            stop,
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![0, 1],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            col("r"),
            col("keep"),
            agg("arg_min", 3),
            agg("arg_max", 3),
            function("reverse", vec![3], FunctionHeight::Preserving),
            agg("arg_min", 7),
        ],
    ))
    .unwrap();
    assert!(deps(&output, "min").is_empty());
    assert!(deps(&output, "max").is_empty());
    assert!(refs(deps(&output, "reversed")).contains(&("dataframe_2", "keep")));
}

#[test]
fn distinct_masks_count_rows_without_reading_payloads() {
    for name in [
        "BooleanFunction.IsFirstDistinct",
        "BooleanFunction.IsLastDistinct",
        "BooleanFunction.IsUnique",
        "BooleanFunction.IsDuplicated",
    ] {
        let output = analyze(&plan(
            [
                memory(0, &["x"]),
                select(0, &[("count", 2), ("null_count", 3)]),
            ],
            [
                col("x"),
                function(name, vec![0], FunctionHeight::Preserving),
                agg("count", 1),
                agg("null_count", 1),
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&output, "count")), [("dataframe_0", "*")]);
        assert!(deps(&output, "null_count").is_empty());
    }
}

#[test]
fn false_filter_discards_payload_and_height_but_keeps_join_keys() {
    use TransformationSubtype::Join as JoinEffect;
    use TransformationType::Indirect;

    let mut graph = plan(
        [
            memory(0, &["k"]),
            memory(1, &["k"]),
            PlanNode::Join {
                input_left: 0,
                input_right: 1,
                join_type: JoinKind::Inner,
                validation: JoinValidation::Unknown,
                maintain_order: JoinOrder::None,
                left_on: vec![named("k", 0)],
                right_on: vec![named("k", 0)],
                suffix: "_right".into(),
                predicate: None,
                coalesce: Some(true),
                schema: schema(&["k"]),
            },
            filter(2, 2, &["k"]),
            memory(4, &["k"]),
            PlanNode::Union {
                inputs: vec![3, 4],
                schema: schema(&["k"]),
            },
            select(5, &[("sum", 3), ("len", 4)]),
        ],
        [
            col("k"),
            ExprNode::Literal {
                value: "False".into(),
                dtype: "Boolean".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Alias {
                expr: 1,
                name: "ordinary".into(),
            },
            agg("sum", 0),
            ExprNode::Len,
        ],
    );
    for alias in ["ordinary", "__polars_lineage_zero_slice__"] {
        graph.exprs.insert(
            2,
            ExprNode::Alias {
                expr: 1,
                name: alias.into(),
            },
        );
        let output = analyze(&graph).unwrap();
        assert_eq!(refs(deps(&output, "sum")), [("dataframe_4", "k")]);
        assert_eq!(refs(deps(&output, "len")), [("dataframe_4", "*")]);
        let join_keys: Vec<_> = output
            .dataset_lineage
            .iter()
            .filter(|dep| has(dep, Indirect, JoinEffect))
            .map(|dep| (dep.dataset.name.as_str(), dep.field.as_str()))
            .collect();
        assert_eq!(join_keys, [("dataframe_0", "k"), ("dataframe_1", "k")]);
    }
}

#[test]
fn filters_and_window_partitions_select_shift_null_positions() {
    use FunctionHeight::{Elementwise, Preserving};
    let graph = plan(
        [
            memory(0, &["x", "keep", "g", "y"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("v", 17)],
                schema: schema(&["x", "keep", "g", "y", "v"]),
            },
            filter(1, 5, &["x", "keep", "g", "y", "v"]),
            select(2, &[("count", 7), ("null_count", 8)]),
            select(
                0,
                &[
                    ("partitioned", 13),
                    ("single", 14),
                    ("partition_null_count", 15),
                ],
            ),
        ],
        [
            col("x"),
            literal(),
            function("fill_null", vec![0, 1], Elementwise),
            literal(),
            function("shift", vec![2, 3], Preserving),
            col("keep"),
            col("v"),
            agg("count", 6),
            agg("null_count", 6),
            col("g"),
            ExprNode::Window {
                function: 4,
                partition_by: vec![9],
                order_by: vec![16],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            window(4, vec![1]),
            literal(),
            agg("count", 10),
            agg("count", 11),
            agg("null_count", 10),
            col("y"),
            function("reverse", vec![4], Preserving),
        ],
    );
    let window = analyze(&graph).unwrap();
    for field in ["partitioned", "partition_null_count"] {
        assert_eq!(
            refs(deps(&window, field)),
            [("dataframe_0", "*"), ("dataframe_0", "g")]
        );
    }
    assert_eq!(refs(deps(&window, "single")), [("dataframe_0", "*")]);
    let filtered = analyze(&PlanGraph { root: 3, ..graph }).unwrap();
    for field in ["count", "null_count"] {
        assert_eq!(
            refs(deps(&filtered, field)),
            [("dataframe_0", "*"), ("dataframe_0", "keep")]
        );
    }
}

#[test]
fn union_counts_separate_null_and_non_null_membership() {
    let mut graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("j", 1), ("keep", 7)]),
            memory(2, &["x", "keep"]),
            filter(2, 3, &["x", "keep"]),
            select(3, &[("j", 2), ("keep", 3)]),
            PlanNode::Union {
                inputs: vec![1, 4],
                schema: schema(&["j", "keep"]),
            },
            select(
                5,
                &[
                    ("nulls", 9),
                    ("non_nulls", 10),
                    ("plain_nulls", 5),
                    ("plain_count", 6),
                    ("shift", 13),
                    ("plain_sort", 15),
                    ("filtered_sort", 17),
                ],
            ),
        ],
        [
            col("x"),
            ExprNode::Cast {
                source_dtype: None,
                expr: 0,
                dtype: "Null".into(),
                options: Some(0),
            },
            function(
                "BooleanFunction.IsNotNull",
                vec![0],
                FunctionHeight::Elementwise,
            ),
            col("keep"),
            col("j"),
            agg("null_count", 4),
            agg("count", 4),
            literal(),
            ExprNode::Cast {
                source_dtype: None,
                expr: 4,
                dtype: "Int128".into(),
                options: Some(0),
            },
            agg("null_count", 8),
            agg("count", 8),
            ExprNode::Filter { input: 3, by: 3 },
            function("shift", vec![4, 7], FunctionHeight::Preserving),
            agg("count", 12),
            ExprNode::SortBy {
                expr: 4,
                by: vec![3],
                stable: None,
            },
            agg("count", 14),
            ExprNode::SortBy {
                expr: 4,
                by: vec![11],
                stable: None,
            },
            agg("count", 16),
        ],
    );
    let output = analyze(&graph).unwrap();
    for field in ["nulls", "plain_nulls"] {
        assert_eq!(refs(deps(&output, field)), [("dataframe_0", "*")]);
    }
    for field in ["non_nulls", "plain_count", "shift", "plain_sort"] {
        assert_eq!(
            refs(deps(&output, field)),
            [("dataframe_2", "*"), ("dataframe_2", "keep")],
            "{field}"
        );
    }
    let filtered = refs(deps(&output, "filtered_sort"));
    assert!(filtered.contains(&("dataframe_2", "keep")));
    assert!(filtered.contains(&("dataframe_0", "*")));

    graph.exprs.insert(
        1,
        ExprNode::Literal {
            value: "None".into(),
            dtype: "Int64".into(),
            is_series: false,
            known_len: None,
            non_null: Some(false),
            all_null: false,
        },
    );
    graph.nodes.insert(1, select(0, &[("j", 1), ("keep", 0)]));
    let typed_null = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&typed_null, "plain_nulls")),
        [("dataframe_0", "*")]
    );
    assert_eq!(
        refs(deps(&typed_null, "plain_count")),
        [("dataframe_2", "*"), ("dataframe_2", "keep")]
    );
}

#[test]
fn preserving_trailing_padding_requires_the_original_null_mask() {
    use FunctionHeight::{Elementwise, Generating, Preserving};
    let literal_int = |value: &str| ExprNode::Literal {
        value: value.into(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
        all_null: false,
    };
    let result = analyze(&plan(
        [
            memory(0, &["x"]),
            select(0, &[("r", 2)]),
            memory(2, &["keep"]),
            filter(2, 4, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["r", "keep"]),
            },
            PlanNode::HStack {
                input: 4,
                exprs: vec![named("v", 5)],
                schema: schema(&["r", "keep", "v"]),
            },
            select(
                5,
                &[
                    ("min", 7),
                    ("back", 13),
                    ("forward", 14),
                    ("coalesce", 15),
                    ("fill", 16),
                    ("same", 18),
                    ("coalesce_prefix", 20),
                    ("chained", 23),
                ],
            ),
        ],
        [
            literal_int("0"),
            literal_int("3"),
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![0, 1],
                height: Generating,
                options: Some("1".into()),
            },
            col("r"),
            col("keep"),
            function("negate", vec![3], Elementwise),
            col("v"),
            agg("arg_min", 6),
            ExprNode::Function {
                name: "fill_null_with_strategy".into(),
                args: vec![3],
                height: Preserving,
                options: Some("('fill_null_with_strategy', 'backward', None)".into()),
            },
            ExprNode::Function {
                name: "fill_null_with_strategy".into(),
                args: vec![3],
                height: Preserving,
                options: Some("('fill_null_with_strategy', 'forward', None)".into()),
            },
            ExprNode::Literal {
                value: "null".into(),
                dtype: "Null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            },
            function("coalesce", vec![3, 10], Elementwise),
            function("fill_null", vec![3, 10], Elementwise),
            agg("count", 8),
            agg("count", 9),
            agg("count", 11),
            agg("count", 12),
            ExprNode::Ternary {
                predicate: 4,
                truthy: 3,
                falsy: 3,
            },
            agg("count", 17),
            function("coalesce", vec![10, 3, 10], Elementwise),
            agg("count", 19),
            binary("Plus", 3, 1),
            binary("Multiply", 21, 1),
            agg("arg_max", 22),
        ],
    ))
    .unwrap();
    for field in [
        "min",
        "back",
        "coalesce",
        "fill",
        "same",
        "coalesce_prefix",
        "chained",
    ] {
        assert!(deps(&result, field).is_empty(), "{field}");
    }
    assert_eq!(
        refs(deps(&result, "forward")),
        [("dataframe_2", "*"), ("dataframe_2", "keep")]
    );
}

#[test]
fn grouped_range_extrema_observe_ties_after_padding() {
    let output = analyze(&plan(
        [
            memory(0, &["g"]),
            select(0, &[("r", 4)]),
            memory(2, &["keep"]),
            filter(2, 6, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["r", "keep"]),
            },
            PlanNode::Sort {
                input: 4,
                by: vec![named("r", 5)],
                nulls_last: Some(true),
                schema: schema(&["r", "keep"]),
            },
            select(5, &[("min", 7), ("max", 8)]),
        ],
        [
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::Len,
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![0, 1],
                height: FunctionHeight::Generating,
                options: Some("1".into()),
            },
            col("g"),
            window(2, vec![3]),
            col("r"),
            col("keep"),
            agg("arg_min", 5),
            agg("arg_max", 5),
        ],
    ))
    .unwrap();
    for field in ["min", "max"] {
        let actual = refs(deps(&output, field));
        assert!(actual.contains(&("dataframe_0", "g")));
        assert!(actual.contains(&("dataframe_2", "keep")));
    }
}

#[test]
fn distinct_flag_reductions_ignore_order_only_for_the_complete_multiset_or_matching_end() {
    let graph = plan(
        [
            memory(0, &["x", "y", "keep"]),
            PlanNode::Sort {
                input: 0,
                by: vec![named("y", 1)],
                nulls_last: Some(false),
                schema: schema(&["x", "y", "keep"]),
            },
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("v", 4)],
                schema: schema(&["x", "y", "keep", "v"]),
            },
            filter(2, 2, &["x", "y", "keep", "v"]),
            select(3, &[("subset", 6)]),
            select(
                2,
                &[
                    ("sum", 6),
                    ("first", 7),
                    ("last", 8),
                    ("projected_first", 9),
                    ("mean", 10),
                    ("min", 11),
                    ("max", 12),
                    ("reverse_sum", 15),
                    ("sort_sum", 16),
                ],
            ),
        ],
        [
            col("x"),
            col("y"),
            col("keep"),
            function(
                "BooleanFunction.IsFirstDistinct",
                vec![0],
                FunctionHeight::Preserving,
            ),
            ExprNode::Cast {
                source_dtype: None,
                expr: 3,
                dtype: "Int64".into(),
                options: Some(0),
            },
            col("v"),
            agg("sum", 5),
            agg("first", 3),
            agg("last", 3),
            agg("first", 5),
            agg("mean", 5),
            agg("min", 5),
            agg("max", 5),
            function("reverse", vec![5], FunctionHeight::Preserving),
            ExprNode::Sort {
                expr: 5,
                descending: false,
                nulls_last: Some(false),
            },
            agg("sum", 13),
            agg("sum", 14),
        ],
    );
    let output = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&output, "sum")), [("dataframe_0", "x")]);
    assert_eq!(refs(deps(&output, "first")), [("dataframe_0", "*")]);
    assert_eq!(
        refs(deps(&output, "last")),
        [("dataframe_0", "x"), ("dataframe_0", "y")]
    );
    assert_eq!(
        refs(deps(&output, "projected_first")),
        [("dataframe_0", "*")]
    );
    for field in ["mean", "min"] {
        assert_eq!(
            refs(deps(&output, field)),
            [("dataframe_0", "*"), ("dataframe_0", "x")]
        );
    }
    assert_eq!(refs(deps(&output, "max")), [("dataframe_0", "*")]);
    let history = &deps(&output, "sum")[0].transformations;
    for step in [
        "BooleanFunction.IsFirstDistinct",
        "cast to Int64",
        "sum of distinct flags",
    ] {
        assert!(history
            .iter()
            .any(|transformation| transformation.description == step));
    }
    for (field, step) in [("reverse_sum", "reverse"), ("sort_sum", "sort")] {
        let inputs = deps(&output, field);
        assert_eq!(refs(inputs), [("dataframe_0", "x")]);
        assert!(inputs[0]
            .transformations
            .iter()
            .any(|t| t.description == step));
    }
    let subset = analyze(&PlanGraph { root: 4, ..graph }).unwrap();
    let subset = refs(deps(&subset, "subset"));
    assert!(subset.contains(&("dataframe_0", "y")));
    assert!(subset.contains(&("dataframe_0", "keep")));
}

#[test]
fn non_null_float_arithmetic_can_make_nan_without_making_nulls() {
    let result = analyze(&plan(
        [
            memory(0, &["x"]),
            select(
                0,
                &[
                    ("float_mod", 7),
                    ("float_floor", 8),
                    ("integer_mod", 10),
                    ("ratio_mod", 15),
                    ("integer_floor", 17),
                ],
            ),
        ],
        [
            col("x"),
            function(
                "BooleanFunction.IsNotNull",
                vec![0],
                FunctionHeight::Elementwise,
            ),
            ExprNode::Cast {
                source_dtype: None,
                expr: 1,
                dtype: "Float64".into(),
                options: Some(0),
            },
            ExprNode::Literal {
                value: "1.0".into(),
                dtype: "Float64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            binary("Minus", 2, 3),
            binary("Modulus", 4, 4),
            binary("FloorDivide", 4, 4),
            agg("null_count", 5),
            agg("null_count", 6),
            binary("Modulus", 1, 1),
            agg("null_count", 9),
            ExprNode::Cast {
                source_dtype: None,
                expr: 1,
                dtype: "Int64".into(),
                options: Some(0),
            },
            binary("TrueDivide", 11, 11),
            binary("Modulus", 12, 12),
            binary("Modulus", 11, 11),
            agg("null_count", 13),
            binary("FloorDivide", 11, 11),
            agg("null_count", 16),
        ],
    ))
    .unwrap();
    assert!(deps(&result, "float_mod").is_empty());
    assert!(deps(&result, "float_floor").is_empty());
    assert!(deps(&result, "ratio_mod").is_empty());
    assert!(refs(deps(&result, "integer_mod")).contains(&("dataframe_0", "x")));
    assert!(refs(deps(&result, "integer_floor")).contains(&("dataframe_0", "x")));
}

#[test]
fn null_rejecting_filters_drop_padding_but_null_accepting_filters_keep_it() {
    use FunctionHeight::{Elementwise, Generating};
    let null = ExprNode::Literal {
        value: "None".into(),
        dtype: "Boolean".into(),
        is_series: false,
        known_len: None,
        non_null: Some(false),
        all_null: false,
    };
    let mut graph = plan(
        [
            memory(0, &["x"]),
            select(0, &[("r", 2)]),
            memory(2, &["keep"]),
            filter(2, 3, &["keep"]),
            PlanNode::HConcat {
                inputs: vec![1, 3],
                strict: false,
                schema: schema(&["r", "keep"]),
            },
            filter(4, 5, &["r", "keep"]),
            select(5, &[("len", 6), ("count", 7), ("nulls", 8)]),
        ],
        [
            ExprNode::Literal {
                value: "0".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            literal(),
            ExprNode::Function {
                name: "RangeFunction.IntRange".into(),
                args: vec![0, 1],
                height: Generating,
                options: Some("1".into()),
            },
            col("keep"),
            col("r"),
            binary("Lt", 4, 1),
            ExprNode::Len,
            agg("count", 4),
            agg("null_count", 4),
            function("BooleanFunction.IsNull", vec![4], Elementwise),
            function("fill_null", vec![4, 0], Elementwise),
            binary("Lt", 10, 1),
            ExprNode::Literal {
                value: "None".into(),
                dtype: "Null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            },
            binary("EqValidity", 4, 12),
            null,
            binary("LtEq", 4, 1),
            binary("And", 5, 15),
            binary("Or", 5, 15),
            function("BooleanFunction.Not", vec![5], Elementwise),
            function("BooleanFunction.IsBetween", vec![4, 0, 1], Elementwise),
            binary("And", 5, 9),
            binary("Or", 5, 9),
            function("BooleanFunction.Not", vec![9], Elementwise),
            function("BooleanFunction.IsNotNull", vec![4], Elementwise),
            function("BooleanFunction.Not", vec![23], Elementwise),
            binary("Xor", 5, 15),
            binary("Xor", 9, 9),
        ],
    );
    for predicate in [5, 14, 16, 17, 18, 19, 20, 22, 25, 26] {
        graph.nodes.insert(5, filter(4, predicate, &["r", "keep"]));
        let result = analyze(&graph).unwrap();
        for field in ["len", "count", "nulls"] {
            assert!(
                deps(&result, field).is_empty(),
                "{field}: {:?}",
                refs(deps(&result, field))
            );
        }
    }
    for predicate in [9, 11, 13, 21, 24] {
        graph.nodes.insert(5, filter(4, predicate, &["r", "keep"]));
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "len")),
            [("dataframe_2", "*"), ("dataframe_2", "keep")]
        );
    }
}

#[test]
fn unresolved_empty_scan_marks_retained_sources_inferred() {
    let result = analyze(&plan(
        [
            PlanNode::UnresolvedEmptyScan {
                scan_id: 0,
                schema: schema(&["x"]),
            },
            memory(1, &["x"]),
            PlanNode::Union {
                inputs: vec![0, 1],
                schema: schema(&["x"]),
            },
            select(2, &[("sum", 1), ("len", 2)]),
        ],
        [col("x"), agg("sum", 0), ExprNode::Len],
    ))
    .unwrap();
    for field in ["sum", "len"] {
        assert_eq!(result.fields[field].confidence, Confidence::Inferred);
    }
    assert_eq!(
        refs(deps(&result, "sum")),
        [("dataframe_0", "x"), ("dataframe_1", "x")]
    );
}

#[test]
fn grouped_filters_pair_when_binary_comparison_reversals_cancel() {
    let mut graph = plan(
        [
            memory(0, &["g", "x", "y"]),
            PlanNode::GroupBy {
                input: 0,
                kind: GroupKind::Keys,
                maintain_order: true,
                keys: vec![named("g", 0)],
                aggs: vec![named("a", 11), named("b", 12)],
                schema: schema(&["g", "a", "b"]),
            },
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Explode {
                    columns: vec!["a".into(), "b".into()],
                    preserves_rows: false,
                    options: Some((false, true)),
                },
                schema: schema(&["g", "a", "b"]),
            },
            select(2, &[("sum", 16)]),
        ],
        [
            col("g"),
            col("x"),
            col("y"),
            literal(),
            binary("Lt", 1, 3),
            function("reverse", vec![1], FunctionHeight::Preserving),
            binary("Lt", 5, 3),
            function("reverse", vec![6], FunctionHeight::Preserving),
            ExprNode::Filter { input: 1, by: 4 },
            ExprNode::Filter { input: 2, by: 7 },
            binary("Lt", 5, 2),
            agg("implode", 8),
            agg("implode", 9),
            col("a"),
            col("b"),
            binary("Multiply", 13, 14),
            agg("sum", 15),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&result, "sum")),
        [("dataframe_0", "x"), ("dataframe_0", "y")]
    );
    graph
        .exprs
        .insert(7, function("reverse", vec![10], FunctionHeight::Preserving));
    let control = analyze(&graph).unwrap();
    assert!(refs(deps(&control, "sum")).contains(&("dataframe_0", "g")));

    for op in ["And", "Or"] {
        graph.exprs.extend([
            (17, function("reverse", vec![2], FunctionHeight::Preserving)),
            (18, binary("Gt", 2, 3)),
            (19, binary("Gt", 17, 3)),
            (20, binary(op, 4, 18)),
            (21, binary(op, 6, 19)),
            (
                22,
                function("reverse", vec![21], FunctionHeight::Preserving),
            ),
            (23, binary(op, 6, 18)),
            (
                24,
                function("reverse", vec![23], FunctionHeight::Preserving),
            ),
            (8, ExprNode::Filter { input: 1, by: 20 }),
            (9, ExprNode::Filter { input: 2, by: 22 }),
        ]);
        let result = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&result, "sum")),
            [("dataframe_0", "x"), ("dataframe_0", "y")]
        );
        graph.exprs.insert(9, ExprNode::Filter { input: 2, by: 24 });
        let result = analyze(&graph).unwrap();
        assert!(refs(deps(&result, "sum")).contains(&("dataframe_0", "g")));
    }
}

#[test]
fn filter_cast_cycles_report_an_expression_error() {
    let graph = plan(
        [memory(0, &["x"]), filter(0, 0, &["x"])],
        [ExprNode::Cast {
            source_dtype: None,
            expr: 0,
            dtype: "Boolean".into(),
            options: Some(0),
        }],
    );
    assert!(matches!(
        analyze(&graph),
        Err(crate::LineageError::ExpressionCycle(0))
    ));
}

#[test]
fn distinct_window_endpoints_depend_on_how_flags_are_scattered() {
    for (mask, end) in [
        ("BooleanFunction.IsFirstDistinct", "first"),
        ("BooleanFunction.IsLastDistinct", "last"),
    ] {
        let mut ordered = window(4, vec![3]);
        let ExprNode::Window { order_by, .. } = &mut ordered else {
            unreachable!()
        };
        order_by.push(1);
        let mut exploded = ordered.clone();
        let ExprNode::Window {
            explode_mapping, ..
        } = &mut exploded
        else {
            unreachable!()
        };
        *explode_mapping = true;
        let mut partitioned = window(4, vec![2]);
        let ExprNode::Window { order_by, .. } = &mut partitioned else {
            unreachable!()
        };
        order_by.push(1);
        let result = analyze(&plan(
            [
                memory(0, &["x", "y", "g"]),
                select(
                    0,
                    &[
                        ("ordered", 8),
                        ("partitioned", 9),
                        ("one_partition", 10),
                        ("exploded", 12),
                        ("part_any", 14),
                        ("part_max", 15),
                        ("part_sum", 16),
                    ],
                ),
            ],
            [
                col("x"),
                col("y"),
                col("g"),
                literal(),
                function(mask, vec![0], FunctionHeight::Preserving),
                ordered,
                window(4, vec![2]),
                window(4, vec![3]),
                agg(end, 5),
                agg(end, 6),
                agg(end, 7),
                exploded,
                agg(end, 11),
                partitioned,
                agg("BooleanFunction.Any", 13),
                agg("max", 13),
                agg("sum", 13),
            ],
        ))
        .unwrap();
        assert_eq!(
            refs(deps(&result, "ordered")),
            [("dataframe_0", "x"), ("dataframe_0", "y")]
        );
        for field in [
            "partitioned",
            "one_partition",
            "exploded",
            "part_any",
            "part_max",
        ] {
            assert_eq!(
                refs(deps(&result, field)),
                [("dataframe_0", "*")],
                "{field}"
            );
        }
        assert_eq!(
            refs(deps(&result, "part_sum")),
            [("dataframe_0", "g"), ("dataframe_0", "x")]
        );
    }
}

#[test]
fn explode_changes_distinct_mask_multiplicity_and_height() {
    let mut input = schema(&["x", "items"]);
    input[1].dtype = "List(Int64)".into();
    let mut scan = memory(0, &["x", "items"]);
    let PlanNode::DataFrameScan { schema, .. } = &mut scan else {
        unreachable!()
    };
    *schema = input;
    let reducers = [
        ("BooleanFunction.IsFirstDistinct", "min"),
        ("BooleanFunction.IsLastDistinct", "min"),
        ("BooleanFunction.IsUnique", "min"),
        ("BooleanFunction.IsDuplicated", "max"),
        ("BooleanFunction.IsFirstDistinct", "mean"),
        ("BooleanFunction.IsFirstDistinct", "max"),
    ];
    for options in [(true, true), (false, true), (true, false)] {
        for (mask, reducer) in reducers {
            let result = analyze(&plan(
                [
                    scan.clone(),
                    PlanNode::MapFunction {
                        input: 0,
                        function: MapFunctionKind::Explode {
                            columns: vec!["items".into()],
                            preserves_rows: options.0 && options.1,
                            options: Some(options),
                        },
                        schema: super::schema(&["x", "items"]),
                    },
                    select(1, &[("out", 2)]),
                ],
                [
                    col("x"),
                    function(mask, vec![0], FunctionHeight::Preserving),
                    agg(reducer, 1),
                ],
            ))
            .unwrap();
            let mut expected = vec![("dataframe_0", "*")];
            let only_emptiness = reducer == "max" && mask == "BooleanFunction.IsFirstDistinct";
            if !only_emptiness || options != (true, true) {
                expected.push(("dataframe_0", "items"));
            }
            if !only_emptiness {
                expected.push(("dataframe_0", "x"));
            }
            assert_eq!(
                refs(deps(&result, "out")),
                expected,
                "{reducer} of {mask} with {options:?}"
            );
        }
    }
}

#[test]
fn unresolved_empty_nested_members_stay_inferred_through_union_and_unnest() {
    let mut nested = schema(&["s"]);
    nested[0].dtype = "Struct".into();
    nested[0].children = schema(&["x"]);
    let mut live = memory(1, &[]);
    let PlanNode::DataFrameScan { schema, .. } = &mut live else {
        unreachable!()
    };
    schema.clone_from(&nested);
    let graph = plan(
        [
            PlanNode::UnresolvedEmptyScan {
                scan_id: 0,
                schema: nested.clone(),
            },
            live,
            PlanNode::Union {
                inputs: vec![0, 1],
                schema: nested,
            },
            select(2, &[("out", 1)]),
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::Unnest {
                    columns: vec!["s".into()],
                    separator: None,
                },
                schema: super::schema(&["x"]),
            },
            select(4, &[("out", 2)]),
        ],
        [
            col("s"),
            ExprNode::StructField {
                expr: 0,
                name: "x".into(),
            },
            col("x"),
        ],
    );
    for root in [3, 5] {
        let result = analyze(&PlanGraph {
            root,
            ..graph.clone()
        })
        .unwrap();
        assert_eq!(result.fields["out"].confidence, Confidence::Inferred);
        assert_eq!(
            refs(deps(&result, "out")),
            [("dataframe_0", "s"), ("dataframe_1", "s")]
        );
    }
}

#[test]
fn filtering_a_window_observes_null_positions_without_filled_payloads() {
    let mut shifted = window(8, vec![1]);
    let ExprNode::Window { order_by, .. } = &mut shifted else {
        unreachable!()
    };
    order_by.push(2);
    let mut graph = plan(
        [
            memory(0, &["x", "g", "y", "keep"]),
            select(
                0,
                &[("count", 11), ("null", 12), ("valid", 13), ("gather", 16)],
            ),
        ],
        [
            col("x"),
            col("g"),
            col("y"),
            col("keep"),
            literal(),
            function("fill_null", vec![0, 4], FunctionHeight::Elementwise),
            function("shift", vec![5, 4], FunctionHeight::Preserving),
            function("shift", vec![0, 4], FunctionHeight::Preserving),
            ExprNode::Alias {
                expr: 6,
                name: "shifted".into(),
            },
            shifted,
            ExprNode::Filter { input: 9, by: 3 },
            agg("count", 10),
            function(
                "BooleanFunction.IsNull",
                vec![10],
                FunctionHeight::Elementwise,
            ),
            function(
                "BooleanFunction.IsNotNull",
                vec![10],
                FunctionHeight::Elementwise,
            ),
            serde_json::from_value(serde_json::json!({"Literal": {"value":"0", "dtype":"Int64"}}))
                .unwrap(),
            ExprNode::Gather {
                expr: 10,
                idx: 14,
                scalar: false,
            },
            function(
                "BooleanFunction.IsNull",
                vec![15],
                FunctionHeight::Elementwise,
            ),
        ],
    );
    for fill in [true, false] {
        graph.exprs.insert(
            8,
            ExprNode::Alias {
                expr: if fill { 6 } else { 7 },
                name: "shifted".into(),
            },
        );
        let result = analyze(&graph).unwrap();
        for output in ["count", "null", "valid", "gather"] {
            let actual = refs(deps(&result, output));
            let fields: &[_] = if fill || output == "count" {
                &["*", "g", "keep", "y"]
            } else {
                &["g", "keep", "y"]
            };
            for &field in fields {
                assert!(
                    actual.contains(&("dataframe_0", field)),
                    "{output}: {actual:?}"
                );
            }
            assert_eq!(actual.contains(&("dataframe_0", "x")), !fill, "{output}");
        }
    }
}

#[test]
fn imploded_null_indices_use_filtered_row_count() {
    let graph = plan(
        [
            memory(0, &["x", "keep"]),
            filter(0, 1, &["x", "keep"]),
            select(1, &[("indices", 4), ("size", 5)]),
        ],
        [
            col("x"),
            col("keep"),
            ExprNode::Cast {
                expr: 0,
                dtype: "Null".into(),
                source_dtype: None,
                options: None,
            },
            agg("implode", 2),
            function(
                "BooleanFunction.IsNull",
                vec![3],
                FunctionHeight::Elementwise,
            ),
            function("ListFunction.Length", vec![3], FunctionHeight::Elementwise),
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(deps(&result, "indices").is_empty());
    assert_eq!(
        refs(deps(&result, "size")),
        [("dataframe_0", "*"), ("dataframe_0", "keep")]
    );
}

#[test]
fn collected_list_body_does_not_export_inner_nullness_or_slots_as_outer_facts() {
    let concat = |args, length_args| ExprNode::ConcatList { args, length_args };
    let get = |list| {
        function(
            "ListFunction.Get",
            vec![list, 4],
            FunctionHeight::Elementwise,
        )
    };
    let mut input = memory(0, &["xs", "v"]);
    if let PlanNode::DataFrameScan { schema, .. } = &mut input {
        schema[0].dtype = "List(Int64)".into();
    }
    let graph = plan(
        [input, select(0, &[("width", 7), ("second", 10)])],
        [
            col("xs"),
            col("v"),
            ExprNode::Element,
            ExprNode::Cast {
                expr: 2,
                dtype: "Null".into(),
                source_dtype: None,
                options: None,
            },
            literal(),
            ExprNode::ListAgg {
                input: 0,
                function: 3,
            },
            concat(vec![5, 1], vec![5]),
            function("ListFunction.Length", vec![6], FunctionHeight::Elementwise),
            concat(vec![2, 4], vec![]),
            ExprNode::ListAgg {
                input: 0,
                function: 8,
            },
            get(9),
        ],
    );
    let result = analyze(&graph).unwrap();
    for field in ["width", "second"] {
        assert!(refs(deps(&result, field)).contains(&("dataframe_0", "xs")));
    }
}
