use super::*;
use crate::analyze;
use crate::model::Confidence;
use std::collections::BTreeMap;

fn struct_schema(name: &str, fields: &[(&str, &str)]) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        dtype: "Struct".into(),
        children: fields
            .iter()
            .map(|&(field, dtype)| FieldSchema {
                name: field.into(),
                dtype: dtype.into(),
                children: vec![],
            })
            .collect(),
    }
}

fn non_null_literal_series(len: usize) -> ExprNode {
    ExprNode::Literal {
        value: format!("Series({len})"),
        dtype: "Int64".into(),
        is_series: len != 1,
        known_len: Some(len),
        non_null: Some(true),
        all_null: false,
    }
}

fn nullable_literal_series(len: usize) -> ExprNode {
    ExprNode::Literal {
        value: format!("Series({len})"),
        dtype: "Int64".into(),
        is_series: len != 1,
        known_len: Some(len),
        non_null: Some(false),
        all_null: false,
    }
}

fn null_literal() -> ExprNode {
    ExprNode::Literal {
        value: "None".into(),
        dtype: "Null".into(),
        is_series: false,
        known_len: None,
        non_null: Some(false),
        all_null: false,
    }
}

#[test]
fn gather_preserves_per_column_identity_without_cross_column_pollution() {
    let graph = plan(
        [
            memory(0, &["a", "b"]),
            memory(1, &["idx"]),
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a", "b"]),
            },
        ],
        [],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["a"].confidence, Confidence::Exact);
    assert_eq!(result.fields["b"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "a")), vec![("dataframe_0", "a")]);
    assert_eq!(refs(deps(&result, "b")), vec![("dataframe_0", "b")]);
    assert_eq!(refs(&result.dataset_lineage), vec![("dataframe_1", "idx")]);
    assert!(has(
        &result.dataset_lineage[0],
        TransformationType::Indirect,
        TransformationSubtype::Filter,
    ));
}

#[test]
fn gather_depends_on_upstream_sort_order_and_idxs_order() {
    let graph = plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Sort {
                input: 0,
                by: vec![named("b", 0)],
                nulls_last: None,
                schema: schema(&["a", "b"]),
            },
            memory(1, &["idx", "ord"]),
            PlanNode::Sort {
                input: 2,
                by: vec![named("ord", 1)],
                nulls_last: None,
                schema: schema(&["idx", "ord"]),
            },
            PlanNode::SimpleProjection {
                input: 3,
                columns: vec!["idx".into()],
                schema: schema(&["idx"]),
            },
            PlanNode::Gather {
                input: 1,
                idxs: 4,
                null_on_oob: false,
                schema: schema(&["a", "b"]),
            },
            select(5, &[("first_a", 3), ("sum_a", 4)]),
        ],
        [
            col("b"),
            col("ord"),
            col("a"),
            agg("first", 2),
            agg("sum", 2),
        ],
    );

    let result = analyze(&graph).unwrap();
    // sum(a) depends on upstream sort key `b` (which determines which rows are at
    // gathered positions) and `idx` (which positions are chosen), NOT `ord`
    // (which only reorders the already-selected indices).
    let sum_refs = refs(deps(&result, "sum_a"));
    assert!(sum_refs.contains(&("dataframe_0", "a")));
    assert!(sum_refs.contains(&("dataframe_0", "b")));
    assert!(sum_refs.contains(&("dataframe_1", "idx")));
    assert!(!sum_refs.contains(&("dataframe_1", "ord")));

    // first(a) depends on both `b` and `ord` because `ord` determines which
    // gathered row comes first.
    let first_refs = refs(deps(&result, "first_a"));
    assert!(first_refs.contains(&("dataframe_0", "a")));
    assert!(first_refs.contains(&("dataframe_0", "b")));
    assert!(first_refs.contains(&("dataframe_1", "idx")));
    assert!(first_refs.contains(&("dataframe_1", "ord")));
}

#[test]
fn gather_height_and_empty_indices_govern_downstream_len() {
    // Fixed-length non-empty literal index series -> exact height 2 -> len() has no deps.
    let fixed_len = plan(
        [
            memory(0, &["a"]),
            select(0, &[("idx", 0)]),
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a"]),
            },
            select(2, &[("n", 1)]),
        ],
        [non_null_literal_series(2), ExprNode::Len],
    );
    let fixed = analyze(&fixed_len).unwrap();
    assert_eq!(fixed.fields["n"].confidence, Confidence::Exact);
    assert!(deps(&fixed, "n").is_empty());

    // Empty index series -> exact height 0 -> output cols and len() have no deps.
    let empty_idx = plan(
        [
            memory(0, &["a"]),
            PlanNode::EmptySliceScan {
                scan_id: 1,
                schema: schema(&["idx"]),
            },
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a"]),
            },
            select(2, &[("a", 0), ("n", 1)]),
        ],
        [col("a"), ExprNode::Len],
    );
    let empty = analyze(&empty_idx).unwrap();
    assert!(deps(&empty, "a").is_empty());
    assert!(deps(&empty, "n").is_empty());

    // Dynamic index frame -> len() depends on index frame height only, not upstream.
    let dynamic_idx = plan(
        [
            memory(0, &["a"]),
            memory(1, &["idx"]),
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a"]),
            },
            select(2, &[("n", 0)]),
        ],
        [ExprNode::Len],
    );
    let dynamic = analyze(&dynamic_idx).unwrap();
    assert_eq!(refs(deps(&dynamic, "n")), vec![("dataframe_1", "*")]);
}

#[test]
fn gather_null_on_oob_and_nullable_indices_control_downstream_is_null() {
    // Filter both `a` and `idx` to be non-null first.
    let make_plan = |null_on_oob: bool, filter_idx_non_null: bool| {
        let idx_node = if filter_idx_non_null { 3 } else { 2 };
        plan(
            [
                memory(0, &["a"]),
                PlanNode::Filter {
                    input: 0,
                    predicate: named("p_a", 1),
                    schema: schema(&["a"]),
                },
                memory(1, &["idx"]),
                PlanNode::Filter {
                    input: 2,
                    predicate: named("p_idx", 3),
                    schema: schema(&["idx"]),
                },
                PlanNode::Gather {
                    input: 1,
                    idxs: idx_node,
                    null_on_oob,
                    schema: schema(&["a"]),
                },
                select(4, &[("a_null", 4)]),
            ],
            [
                col("a"),
                function(
                    "BooleanFunction.IsNotNull",
                    vec![0],
                    FunctionHeight::Elementwise,
                ),
                col("idx"),
                function(
                    "BooleanFunction.IsNotNull",
                    vec![2],
                    FunctionHeight::Elementwise,
                ),
                function(
                    "BooleanFunction.IsNull",
                    vec![0],
                    FunctionHeight::Elementwise,
                ),
            ],
        )
    };

    // Non-null `a`, non-null `idx`, null_on_oob=false -> never null -> empty deps.
    let strict_nn = analyze(&make_plan(false, true)).unwrap();
    assert!(deps(&strict_nn, "a_null").is_empty());

    // Non-null `a`, nullable `idx`, null_on_oob=false -> null iff `idx` is null (NOT upstream height).
    let strict_nullable = analyze(&make_plan(false, false)).unwrap();
    assert_eq!(
        refs(deps(&strict_nullable, "a_null")),
        vec![("dataframe_1", "idx")]
    );

    // Non-null `a`, non-null `idx`, null_on_oob=true -> null iff `idx` out of bounds of upstream height.
    let oob_nn = analyze(&make_plan(true, true)).unwrap();
    let oob_refs = refs(deps(&oob_nn, "a_null"));
    assert!(oob_refs.contains(&("dataframe_1", "idx")));
    assert!(oob_refs.contains(&("dataframe_0", "*")));
    assert!(oob_refs.contains(&("dataframe_0", "a")));
}

#[test]
fn gather_all_null_indices_clears_upstream_column_values() {
    let graph = plan(
        [
            memory(0, &["a"]),
            select(0, &[("idx", 0)]),
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a"]),
            },
            select(2, &[("a", 1)]),
        ],
        [null_literal(), col("a")],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["a"].confidence, Confidence::Exact);
    assert!(deps(&result, "a").is_empty());
}

#[test]
fn struct_eval_with_fields_isolates_untouched_and_overwritten_fields() {
    let graph = plan(
        [
            memory(0, &["i", "j", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("s", 6)],
                schema: vec![struct_schema(
                    "s",
                    &[("i", "Int64"), ("j", "Int64"), ("z", "Int64")],
                )],
            },
            select(1, &[("out_i", 7), ("out_j", 8), ("out_z", 9)]),
        ],
        [
            col("i"),
            col("j"),
            col("k"),
            ExprNode::Struct {
                fields: vec![named("i", 0), named("j", 1)],
            },
            ExprNode::Field("i".into()),
            ExprNode::BinaryExpr {
                left: 4,
                op: "+".into(),
                right: 2,
            },
            ExprNode::StructEval {
                expr: 3,
                evaluation: vec![named("z", 5)],
                with_fields: true,
            },
            ExprNode::StructField {
                expr: 10,
                name: "i".into(),
            },
            ExprNode::StructField {
                expr: 10,
                name: "j".into(),
            },
            ExprNode::StructField {
                expr: 10,
                name: "z".into(),
            },
            col("s"),
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out_i"].confidence, Confidence::Exact);
    assert_eq!(result.fields["out_j"].confidence, Confidence::Exact);
    assert_eq!(result.fields["out_z"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "out_i")), vec![("dataframe_0", "i")]);
    assert_eq!(refs(deps(&result, "out_j")), vec![("dataframe_0", "j")]);
    assert_eq!(
        refs(deps(&result, "out_z")),
        vec![("dataframe_0", "i"), ("dataframe_0", "k")]
    );
}

#[test]
fn struct_eval_select_drops_unmentioned_fields_and_propagates_outer_nulls() {
    // when(cond).then(struct(i, j)).otherwise(null).struct.eval(col("k"))
    let graph = plan(
        [
            memory(0, &["cond", "i", "j", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("s", 7)],
                schema: vec![struct_schema("s", &[("k", "Int64")])],
            },
            select(1, &[("out_k", 9), ("s_null", 10)]),
        ],
        [
            col("cond"),
            col("i"),
            col("j"),
            col("k"),
            ExprNode::Struct {
                fields: vec![named("i", 1), named("j", 2)],
            },
            null_literal(),
            ExprNode::Ternary {
                predicate: 0,
                truthy: 4,
                falsy: 5,
            },
            ExprNode::StructEval {
                expr: 6,
                evaluation: vec![named("k", 3)],
                with_fields: false,
            },
            col("s"),
            ExprNode::StructField {
                expr: 8,
                name: "k".into(),
            },
            function(
                "BooleanFunction.IsNull",
                vec![8],
                FunctionHeight::Elementwise,
            ),
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out_k"].confidence, Confidence::Exact);
    assert_eq!(result.fields["s_null"].confidence, Confidence::Exact);
    // out_k depends on k (direct) and cond (outer null masks k), NOT i or j.
    assert_eq!(
        refs(deps(&result, "out_k")),
        vec![("dataframe_0", "cond"), ("dataframe_0", "k")]
    );
    // s.is_null() depends ONLY on cond, NOT k, i, or j.
    assert_eq!(refs(deps(&result, "s_null")), vec![("dataframe_0", "cond")]);
}

#[test]
fn struct_eval_opaque_child_only_marks_evaluated_field_inferred() {
    let graph = plan(
        [
            memory(0, &["i", "j", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("s", 4)],
                schema: vec![struct_schema(
                    "s",
                    &[("i", "Int64"), ("j", "Int64"), ("u", "Int64")],
                )],
            },
            select(1, &[("out_j", 6), ("out_u", 7)]),
        ],
        [
            col("i"),
            col("j"),
            ExprNode::Struct {
                fields: vec![named("i", 0), named("j", 1)],
            },
            ExprNode::Opaque {
                description: "opaque_udf:python expression".into(),
                referenced_columns: vec![],
            },
            ExprNode::StructEval {
                expr: 2,
                evaluation: vec![named("u", 3)],
                with_fields: true,
            },
            col("s"),
            ExprNode::StructField {
                expr: 5,
                name: "j".into(),
            },
            ExprNode::StructField {
                expr: 5,
                name: "u".into(),
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    // Untouched field `j` stays Exact and isolated.
    assert_eq!(result.fields["out_j"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "out_j")), vec![("dataframe_0", "j")]);
    // Opaque evaluated field `u` is Inferred and conservatively merges the receiver struct fields (not unrelated `k`).
    assert_eq!(result.fields["out_u"].confidence, Confidence::Inferred);
    assert_eq!(
        refs(deps(&result, "out_u")),
        vec![("dataframe_0", "i"), ("dataframe_0", "j")]
    );
}

#[test]
fn gather_and_struct_eval_ir_json_roundtrip() {
    let graph = PlanGraph {
        root: 2,
        nodes: BTreeMap::from([
            (0, memory(0, &["a", "b"])),
            (
                1,
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("s", 3)],
                    schema: vec![struct_schema("s", &[("a", "Int64"), ("b", "Int64")])],
                },
            ),
            (
                2,
                PlanNode::Gather {
                    input: 1,
                    idxs: 0,
                    null_on_oob: true,
                    schema: vec![struct_schema("s", &[("a", "Int64"), ("b", "Int64")])],
                },
            ),
        ]),
        exprs: BTreeMap::from([
            (0, col("a")),
            (
                1,
                ExprNode::Struct {
                    fields: vec![named("a", 0)],
                },
            ),
            (2, ExprNode::Field("a".into())),
            (
                3,
                ExprNode::StructEval {
                    expr: 1,
                    evaluation: vec![named("b", 2)],
                    with_fields: true,
                },
            ),
        ]),
        source_tags: BTreeMap::new(),
        destination: None,
        job: None,
    };

    let json = serde_json::to_string(&graph).unwrap();
    let decoded: PlanGraph = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded, graph);

    // Also test nullable_literal_series helper to keep all helpers exercised.
    let _ = nullable_literal_series(2);
}

#[test]
fn struct_eval_inside_group_by_null_count_and_window_sort_does_not_panic() {
    // GroupBy with StructEval containing null_count(field("a"))
    let gb_graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![
                    FieldSchema {
                        name: "g".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    struct_schema("s", &[("a", "Int64")]),
                ],
                projection: None,
                selection: None,
            },
            PlanNode::GroupBy {
                input: 0,
                keys: vec![named("g", 0)],
                aggs: vec![named("out", 4)],
                kind: GroupKind::Keys,
                maintain_order: false,
                schema: vec![
                    FieldSchema {
                        name: "g".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    struct_schema("out", &[("a", "Int64"), ("c", "UInt32")]),
                ],
            },
        ],
        [
            col("g"),
            col("s"),
            ExprNode::Field("a".into()),
            agg("null_count", 2),
            ExprNode::StructEval {
                expr: 1,
                evaluation: vec![named("c", 3)],
                with_fields: true,
            },
        ],
    );
    let gb = analyze(&gb_graph).unwrap();
    assert_eq!(gb.fields["out"].confidence, Confidence::Exact);
    let gb_refs = refs(deps(&gb, "out"));
    assert!(gb_refs.contains(&("dataframe_0", "s")));
    assert!(gb_refs.contains(&("dataframe_0", "g")));

    // Window with StructEval containing sum(sort(field("a")))
    let win_graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![
                    FieldSchema {
                        name: "g".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    struct_schema("s", &[("a", "Int64")]),
                ],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 6)],
                schema: vec![struct_schema("out", &[("a", "Int64"), ("c", "Int64")])],
            },
        ],
        [
            col("g"),
            col("s"),
            ExprNode::Field("a".into()),
            ExprNode::Sort {
                expr: 2,
                descending: false,
                nulls_last: Some(false),
            },
            agg("sum", 3),
            ExprNode::StructEval {
                expr: 1,
                evaluation: vec![named("c", 4)],
                with_fields: true,
            },
            ExprNode::Window {
                function: 5,
                partition_by: vec![0],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
        ],
    );
    let win = analyze(&win_graph).unwrap();
    assert_eq!(win.fields["out"].confidence, Confidence::Exact);
    let win_refs = refs(deps(&win, "out"));
    assert!(win_refs.contains(&("dataframe_0", "s")));
    assert!(win_refs.contains(&("dataframe_0", "g")));
}

#[test]
fn struct_eval_tracks_alignment_between_sorted_and_unsorted_receiver_fields() {
    // pl.struct(a=col("a").sort_by("k"), b=col("b")).struct.with_fields(c=field("a") * field("b")).struct.field("c").sum()
    let graph = plan(
        [memory(0, &["a", "b", "k"]), select(0, &[("out", 10)])],
        [
            col("a"),
            col("b"),
            col("k"),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            ExprNode::Struct {
                fields: vec![named("a", 3), named("b", 1)],
            },
            ExprNode::Field("a".into()),
            ExprNode::Field("b".into()),
            ExprNode::BinaryExpr {
                left: 5,
                op: "*".into(),
                right: 6,
            },
            ExprNode::StructEval {
                expr: 4,
                evaluation: vec![named("c", 7)],
                with_fields: true,
            },
            ExprNode::StructField {
                expr: 8,
                name: "c".into(),
            },
            agg("sum", 9),
        ],
    );
    let result = analyze(&graph).unwrap();
    let out_refs = refs(deps(&result, "out"));
    assert!(out_refs.contains(&("dataframe_0", "a")));
    assert!(out_refs.contains(&("dataframe_0", "b")));
    assert!(out_refs.contains(&("dataframe_0", "k")));
}

#[test]
fn gather_records_idx_order_for_with_row_index_and_hconcat() {
    // Gather -> RowIndex -> a + rn
    let rn_graph = plan(
        [
            memory(0, &["a"]),
            memory(1, &["idx"]),
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a"]),
            },
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::RowIndex {
                    name: "rn".into(),
                    offset: 0,
                },
                schema: schema(&["rn", "a"]),
            },
            select(3, &[("out", 2)]),
        ],
        [
            col("a"),
            col("rn"),
            ExprNode::BinaryExpr {
                left: 0,
                op: "+".into(),
                right: 1,
            },
        ],
    );
    let rn_res = analyze(&rn_graph).unwrap();
    let rn_refs = refs(deps(&rn_res, "out"));
    assert!(rn_refs.contains(&("dataframe_0", "a")));
    assert!(rn_refs.contains(&("dataframe_1", "idx")));

    // HConcat([Gather(input, idx), other]) -> a + b
    let hc_graph = plan(
        [
            memory(0, &["a"]),
            memory(1, &["idx"]),
            PlanNode::Gather {
                input: 0,
                idxs: 1,
                null_on_oob: false,
                schema: schema(&["a"]),
            },
            memory(2, &["b"]),
            PlanNode::HConcat {
                inputs: vec![2, 3],
                strict: true,
                schema: schema(&["a", "b"]),
            },
            select(4, &[("out", 2)]),
        ],
        [
            col("a"),
            col("b"),
            ExprNode::BinaryExpr {
                left: 0,
                op: "+".into(),
                right: 1,
            },
        ],
    );
    let hc_res = analyze(&hc_graph).unwrap();
    let hc_refs = refs(deps(&hc_res, "out"));
    assert!(hc_refs.contains(&("dataframe_0", "a")));
    assert!(hc_refs.contains(&("dataframe_2", "b")));
    assert!(hc_refs.contains(&("dataframe_1", "idx")));
}

#[test]
fn struct_eval_filtered_receiver_preserves_empty_input_null_dependency() {
    // Inside GroupBy (nonempty_group = true), receiver filtered by f, then first(a).is_null():
    // filtering the receiver can empty it even inside a nonempty group, so `f` must be tracked!
    let graph = plan(
        [
            memory(0, &["g", "a", "f"]),
            PlanNode::GroupBy {
                input: 0,
                keys: vec![named("g", 0)],
                aggs: vec![named("out", 9)],
                kind: GroupKind::Keys,
                maintain_order: false,
                schema: schema(&["g", "out"]),
            },
        ],
        [
            col("g"),
            col("a"),
            col("f"),
            ExprNode::Struct {
                fields: vec![named("a", 1)],
            },
            ExprNode::Filter { input: 3, by: 2 },
            ExprNode::Field("a".into()),
            agg("first", 5),
            ExprNode::StructEval {
                expr: 4,
                evaluation: vec![named("m", 6)],
                with_fields: false,
            },
            ExprNode::StructField {
                expr: 7,
                name: "m".into(),
            },
            function(
                "BooleanFunction.IsNull",
                vec![8],
                FunctionHeight::Elementwise,
            ),
        ],
    );
    let result = analyze(&graph).unwrap();
    let out_refs = refs(deps(&result, "out"));
    assert!(out_refs.contains(&("dataframe_0", "f")));
}

#[test]
fn struct_eval_propagates_left_join_and_gather_nullability_to_new_fields() {
    // Left join where right has struct `s`: s.struct.with_fields(c=col("x")).struct.field("c")
    let join_graph = plan(
        [
            memory(0, &["k", "x"]),
            PlanNode::DataFrameScan {
                scan_id: 1,
                schema: vec![
                    FieldSchema {
                        name: "k".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    struct_schema("s", &[("a", "Int64")]),
                ],
                projection: None,
                selection: None,
            },
            PlanNode::Join {
                input_left: 0,
                input_right: 1,
                left_on: vec![named("k", 0)],
                right_on: vec![named("k", 0)],
                predicate: None,
                join_type: JoinKind::Left,
                suffix: "_right".into(),
                coalesce: Some(true),
                maintain_order: JoinOrder::None,
                validation: JoinValidation::ManyToMany,
                schema: vec![
                    FieldSchema {
                        name: "k".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "x".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    struct_schema("s", &[("a", "Int64")]),
                ],
            },
            select(2, &[("out_c", 4)]),
        ],
        [
            col("k"),
            col("s"),
            col("x"),
            ExprNode::StructEval {
                expr: 1,
                evaluation: vec![named("c", 2)],
                with_fields: true,
            },
            ExprNode::StructField {
                expr: 3,
                name: "c".into(),
            },
        ],
    );
    let join_res = analyze(&join_graph).unwrap();
    let join_refs = refs(deps(&join_res, "out_c"));
    assert!(join_refs.contains(&("dataframe_0", "x")));
    assert!(join_refs.contains(&("dataframe_0", "k")));
    assert!(join_refs.contains(&("dataframe_1", "k")));

    // Gather with null_on_oob=true on non-null struct `s`:
    // s.struct.with_fields(c=lit(1)).struct.field("c") depends on idx and upstream height.
    let gather_graph = plan(
        [
            memory(0, &["a"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("s", 1)],
                schema: vec![struct_schema("s", &[("a", "Int64")])],
            },
            memory(1, &["idx"]),
            PlanNode::Gather {
                input: 1,
                idxs: 2,
                null_on_oob: true,
                schema: vec![struct_schema("s", &[("a", "Int64")])],
            },
            select(3, &[("out_c", 5)]),
        ],
        [
            col("a"),
            ExprNode::Struct {
                fields: vec![named("a", 0)],
            },
            col("s"),
            ExprNode::Literal {
                value: "1".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::StructEval {
                expr: 2,
                evaluation: vec![named("c", 3)],
                with_fields: true,
            },
            ExprNode::StructField {
                expr: 4,
                name: "c".into(),
            },
        ],
    );
    let gather_res = analyze(&gather_graph).unwrap();
    let gather_refs = refs(deps(&gather_res, "out_c"));
    assert!(gather_refs.contains(&("dataframe_1", "idx")));
    assert!(gather_refs.contains(&("dataframe_0", "*")));
}

#[test]
fn struct_eval_with_fields_over_unknown_receiver_does_not_claim_tie_safe_order() {
    // Opaque receiver struct `s` (no children in schema -> unknown receiver fields).
    // Sorting frame by `s.struct.with_fields(c=lit(1))` and taking first(v) must NOT drop prior sort key `w`!
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![
                    FieldSchema {
                        name: "s".into(),
                        dtype: "Struct".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "w".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "v".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                ],
                projection: None,
                selection: None,
            },
            PlanNode::Sort {
                input: 0,
                by: vec![named("w", 1)],
                nulls_last: Some(false),
                schema: vec![
                    FieldSchema {
                        name: "s".into(),
                        dtype: "Struct".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "w".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "v".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                ],
            },
            select(1, &[("out", 6)]),
        ],
        [
            col("s"),
            col("w"),
            col("v"),
            ExprNode::Literal {
                value: "1".into(),
                dtype: "Int64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::StructEval {
                expr: 0,
                evaluation: vec![named("c", 3)],
                with_fields: true,
            },
            ExprNode::Sort {
                expr: 4,
                descending: false,
                nulls_last: Some(false),
            },
            agg("first", 5),
        ],
    );
    let result = analyze(&graph).unwrap();
    let out_refs = refs(deps(&result, "out"));
    // Because `s` has unknown fields (might contain Float64 / NaN or ties), sorting by `s.with_fields(c=1)`
    // cannot erase the prior sort key `w`!
    assert!(out_refs.contains(&("dataframe_0", "w")));
}

#[test]
fn aliased_struct_eval_resolves_field_dtypes_in_dtype_sources() {
    // Alias(StructEval(struct(a=Int64), [c=Int64], with_fields=true), "aliased_s").struct.field("c")
    // Self-sorting an integer field from an aliased StructEval should be tie-safe (drops prior sort key `w`).
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![
                    FieldSchema {
                        name: "a".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "w".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                ],
                projection: None,
                selection: None,
            },
            PlanNode::Sort {
                input: 0,
                by: vec![named("w", 1)],
                nulls_last: Some(false),
                schema: vec![
                    FieldSchema {
                        name: "a".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                    FieldSchema {
                        name: "w".into(),
                        dtype: "Int64".into(),
                        children: vec![],
                    },
                ],
            },
            select(1, &[("out", 8)]),
        ],
        [
            col("a"),
            col("w"),
            ExprNode::Struct {
                fields: vec![named("a", 0)],
            },
            ExprNode::Field("a".into()),
            ExprNode::StructEval {
                expr: 2,
                evaluation: vec![named("c", 3)],
                with_fields: true,
            },
            ExprNode::Alias {
                expr: 4,
                name: "aliased_s".into(),
            },
            ExprNode::StructField {
                expr: 5,
                name: "c".into(),
            },
            ExprNode::Sort {
                expr: 6,
                descending: false,
                nulls_last: Some(false),
            },
            agg("first", 7),
        ],
    );
    let result = analyze(&graph).unwrap();
    let out_refs = refs(deps(&result, "out"));
    assert_eq!(out_refs, vec![("dataframe_0", "a")]);
}

#[test]
fn struct_eval_sorted_receiver_null_mask_retains_alignment_key() {
    // r = when(c).then(struct(i)).sort_by(k); r.struct.eval(a=col(v)).struct.field("a").sum()
    let graph = plan(
        [memory(0, &["c", "i", "v", "k"]), select(0, &[("out", 10)])],
        [
            col("c"), // 0
            col("i"), // 1
            ExprNode::Struct {
                fields: vec![named("i", 1)],
            }, // 2
            null_literal(), // 3
            ExprNode::Ternary {
                predicate: 0,
                truthy: 2,
                falsy: 3,
            }, // 4
            col("k"), // 5
            ExprNode::SortBy {
                expr: 4,
                by: vec![5],
                stable: None,
            }, // 6: sorted nullable receiver
            col("v"), // 7: outer column
            ExprNode::StructEval {
                expr: 6,
                evaluation: vec![named("a", 7)],
                with_fields: false,
            }, // 8
            ExprNode::StructField {
                expr: 8,
                name: "a".into(),
            }, // 9
            agg("sum", 9), // 10
        ],
    );
    let result = analyze(&graph).unwrap();
    let out_refs = refs(deps(&result, "out"));
    assert_eq!(
        out_refs,
        vec![
            ("dataframe_0", "c"),
            ("dataframe_0", "k"),
            ("dataframe_0", "v"),
        ]
    );
}

#[test]
fn struct_eval_scalar_receiver_with_reduced_outer_col_keeps_frame_height() {
    // select(struct(i).first().struct.eval(a=col(k).sum())).select(len())
    let graph = plan(
        [
            memory(0, &["i", "k"]),
            select(0, &[("s", 5)]),
            select(1, &[("len", 6)]),
        ],
        [
            col("i"), // 0
            ExprNode::Struct {
                fields: vec![named("i", 0)],
            }, // 1
            agg("first", 1), // 2: scalar receiver
            col("k"), // 3
            agg("sum", 3), // 4: reduced outer col
            ExprNode::StructEval {
                expr: 2,
                evaluation: vec![named("a", 4)],
                with_fields: false,
            }, // 5
            ExprNode::Len, // 6
        ],
    );
    let result = analyze(&graph).unwrap();
    let len_refs = refs(deps(&result, "len"));
    assert_eq!(len_refs, vec![("dataframe_0", "*")]);
}

#[test]
fn gather_all_null_indices_drop_upstream_row_dependencies() {
    // f.filter(ok).gather(all_null_series(2)).select(col(a).sum())
    let graph = plan(
        [
            memory(0, &["a", "ok"]),
            PlanNode::Filter {
                input: 0,
                predicate: named("ok", 0),
                schema: schema(&["a", "ok"]),
            },
            select(0, &[("idx", 1)]),
            PlanNode::Gather {
                input: 1,
                idxs: 2,
                null_on_oob: false,
                schema: schema(&["a", "ok"]),
            },
            select(3, &[("a", 3), ("len", 4)]),
        ],
        [
            col("ok"), // 0
            ExprNode::Literal {
                value: "Series(2)".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(2),
                non_null: Some(false),
                all_null: true,
            }, // 1: 2-null literal series
            col("a"),  // 2
            agg("sum", 2), // 3
            ExprNode::Len, // 4
        ],
    );
    let result = analyze(&graph).unwrap();
    assert!(refs(deps(&result, "a")).is_empty());
    assert!(refs(deps(&result, "len")).is_empty());
}
