use crate::{analyze, model::Confidence};

use super::*;
use FunctionHeight::{Elementwise, Generating, Preserving};

const FRAME: &[(&str, &str)] = &[("dataframe_0", "*")];
const MASK: &[(&str, &str)] = &[("dataframe_0", "*"), ("dataframe_0", "g")];

fn int_range() -> ExprNode {
    ExprNode::Function {
        name: "RangeFunction.IntRange".into(),
        args: vec![3, 8],
        height: Generating,
        options: Some("1".into()),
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

#[test]
fn positioned_window_masks_survive_value_transforms_and_projection() {
    for transform in [
        ExprNode::BinaryExpr {
            left: 6,
            op: "Operator.Plus".into(),
            right: 4,
        },
        ExprNode::Cast {
            source_dtype: None,
            expr: 6,
            dtype: "Int32".into(),
            options: Some(0),
        },
        function("abs", vec![6], Elementwise),
        function("sqrt", vec![6], Elementwise),
        function("fill_null", vec![6, 8], Elementwise),
    ] {
        let out = analyze(&plan(
            [
                memory(0, &["x", "g", "y"]),
                select(0, &[("v", 7)]),
                select(
                    1,
                    &[("first_nulls", 11), ("count", 12), ("gather_count", 14)],
                ),
            ],
            [
                col("x"),
                col("g"),
                col("y"),
                zero(),
                literal(),
                function("shift", vec![9, 4], Preserving),
                window(5, 1, vec![2], false),
                transform,
                ExprNode::Literal {
                    value: "null".into(),
                    dtype: "Null".into(),
                    is_series: false,
                    known_len: None,
                    non_null: Some(false),
                    all_null: false,
                },
                function("fill_null", vec![0, 3], Elementwise),
                agg("first", 15),
                agg("null_count", 10),
                agg("count", 15),
                ExprNode::Gather {
                    expr: 15,
                    idx: 3,
                    scalar: true,
                },
                agg("count", 13),
                col("v"),
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&out, "count")), MASK);
        let ordered = [
            ("dataframe_0", "*"),
            ("dataframe_0", "g"),
            ("dataframe_0", "y"),
        ];
        assert_eq!(refs(deps(&out, "first_nulls")), ordered);
        assert_eq!(refs(deps(&out, "gather_count")), ordered);
    }
}

#[test]
fn complete_gather_and_value_sort_preserve_null_counts() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "g", "y"]),
            select(
                0,
                &[
                    ("gather", 11),
                    ("sort", 13),
                    ("end", 15),
                    ("top", 17),
                    ("permissive", 19),
                    ("flag_first", 22),
                    ("flag_get", 24),
                ],
            ),
        ],
        [
            col("x"),
            col("g"),
            col("y"),
            zero(),
            literal(),
            function("fill_null", vec![0, 3], Elementwise),
            function("shift", vec![5, 4], Preserving),
            window(6, 1, vec![2], false),
            ExprNode::Len,
            int_range(),
            ExprNode::Gather {
                expr: 7,
                idx: 9,
                scalar: false,
            },
            agg("count", 10),
            ExprNode::Sort {
                expr: 7,
                descending: false,
                nulls_last: Some(false),
            },
            agg("count", 12),
            agg("first", 12),
            agg("null_count", 14),
            ExprNode::TopKBy {
                expr: 7,
                k: 4,
                by: vec![],
            },
            agg("count", 16),
            ExprNode::Cast {
                source_dtype: None,
                expr: 7,
                dtype: "Int8".into(),
                options: Some(1),
            },
            agg("null_count", 18),
            function("BooleanFunction.IsNull", vec![7], Elementwise),
            agg("first", 20),
            agg("null_count", 21),
            ExprNode::Gather {
                expr: 20,
                idx: 4,
                scalar: true,
            },
            agg("count", 23),
        ],
    ))
    .unwrap();
    for field in ["gather", "sort", "end", "top"] {
        assert_eq!(refs(deps(&out, field)), MASK, "{field}");
    }
    for field in ["flag_first", "flag_get"] {
        assert_eq!(refs(deps(&out, field)), FRAME, "{field}");
    }
    for field in ["x", "y"] {
        assert!(refs(deps(&out, "permissive")).contains(&("dataframe_0", field)));
    }
}

#[test]
fn struct_validity_is_independent_of_inferred_members() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "y"]),
            select(0, &[("count", 5), ("has", 6), ("mask", 7), ("wrapped", 8)]),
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
            ExprNode::Inferred {
                expr: 3,
                null_inputs: None,
            },
            agg("null_count", 3),
            agg("BooleanFunction.HasNulls", 3),
            function("BooleanFunction.IsNull", vec![3], Elementwise),
            agg("null_count", 4),
        ],
    ))
    .unwrap();
    for field in ["count", "has", "mask"] {
        assert!(deps(&out, field).is_empty());
        assert_eq!(out.fields[field].confidence, Confidence::Exact);
    }
    assert_eq!(out.fields["wrapped"].confidence, Confidence::Inferred);
}

#[test]
fn distinct_and_constant_flags_only_read_partitions_when_needed() {
    let mut joined = window(10, 1, vec![2], false);
    let ExprNode::Window { join_mapping, .. } = &mut joined else {
        unreachable!()
    };
    *join_mapping = true;
    let out = analyze(&plan(
        [
            memory(0, &["x", "g", "y"]),
            select(
                0,
                &[
                    ("plain", 5),
                    ("ordered", 7),
                    ("end", 12),
                    ("all", 13),
                    ("list", 15),
                    ("cast", 17),
                ],
            ),
        ],
        [
            col("x"),
            col("g"),
            col("y"),
            zero(),
            window(18, 1, vec![], false),
            agg("first", 4),
            window(18, 1, vec![2], false),
            agg("first", 6),
            ExprNode::Len,
            int_range(),
            function("BooleanFunction.IsFirstDistinct", vec![9], Preserving),
            window(10, 1, vec![2], true),
            agg("last", 11),
            agg("BooleanFunction.All", 11),
            joined,
            agg("first", 14),
            ExprNode::Cast {
                source_dtype: None,
                expr: 18,
                dtype: "Float16".into(),
                options: Some(0),
            },
            agg("first", 16),
            function("BooleanFunction.IsFirstDistinct", vec![0], Preserving),
        ],
    ))
    .unwrap();
    for field in ["plain", "end", "cast"] {
        assert_eq!(refs(deps(&out, field)), FRAME, "{field}");
    }
    assert!(deps(&out, "all").is_empty());
    assert_eq!(refs(deps(&out, "list")), MASK);
    for field in ["x", "g", "y"] {
        assert!(refs(deps(&out, "ordered")).contains(&("dataframe_0", field)));
    }
}

#[test]
fn preserved_join_side_keeps_sorted_endpoints_across_projections() {
    for (dtype, ties) in [
        ("Int64", false),
        ("List(Struct({'a': Int64}))", false),
        ("Array(Int64, shape=(1,))", false),
        ("Struct({'a': Int64})", false),
        ("Float16", true),
        ("List(Float64)", true),
        ("Struct({'a': Array(Float32, shape=(2,))})", true),
        ("List(Unknown)", true),
    ] {
        let fields = |names: &[&str]| {
            let mut fields = schema(names);
            fields[0].dtype = dtype.into();
            fields
        };
        let mut stored = select(2, &[("s", 2), ("self_sorted", 3)]);
        if let PlanNode::Select { schema, .. } = &mut stored {
            *schema = fields(&["s", "self_sorted"]);
            schema[1].dtype = dtype.into();
        }
        let out = analyze(&plan(
            [
                PlanNode::DataFrameScan {
                    scan_id: 0,
                    schema: fields(&["x", "k"]),
                    projection: None,
                    selection: None,
                },
                memory(1, &["k"]),
                PlanNode::Join {
                    input_left: 0,
                    input_right: 1,
                    left_on: vec![named("k", 1)],
                    right_on: vec![named("k", 1)],
                    join_type: JoinKind::Left,
                    validation: JoinValidation::ManyToMany,
                    maintain_order: JoinOrder::None,
                    suffix: "_r".into(),
                    predicate: None,
                    coalesce: Some(true),
                    schema: fields(&["x", "k"]),
                },
                stored,
                select(3, &[("first", 6), ("last", 7)]),
            ],
            [
                col("x"),
                col("k"),
                ExprNode::Sort {
                    expr: 0,
                    descending: false,
                    nulls_last: Some(false),
                },
                ExprNode::SortBy {
                    expr: 0,
                    by: vec![0],
                    stable: None,
                },
                col("s"),
                col("self_sorted"),
                agg("first", 4),
                agg("last", 5),
            ],
        ))
        .unwrap();
        for field in ["first", "last"] {
            let actual = refs(deps(&out, field));
            if ties {
                for control in [
                    ("dataframe_0", "k"),
                    ("dataframe_1", "*"),
                    ("dataframe_1", "k"),
                ] {
                    assert!(actual.contains(&control), "{dtype} {field}: {actual:?}");
                }
            } else {
                assert_eq!(actual, [("dataframe_0", "x")], "{dtype} {field}");
            }
        }
    }
}

#[test]
fn conjunctive_null_rejection_applies_to_every_column() {
    for (op, guaranteed) in [("Operator.And", true), ("Operator.Or", false)] {
        let out = analyze(&plan(
            [
                memory(0, &["r", "s"]),
                memory(1, &["keep"]),
                PlanNode::HConcat {
                    inputs: vec![0, 1],
                    strict: false,
                    schema: schema(&["r", "s", "keep"]),
                },
                PlanNode::Filter {
                    input: 2,
                    predicate: named("predicate", 4),
                    schema: schema(&["r", "s", "keep"]),
                },
                select(3, &[("r_nulls", 5), ("s_nulls", 6)]),
            ],
            [
                col("r"),
                col("s"),
                function("BooleanFunction.IsNotNull", vec![0], Elementwise),
                function("BooleanFunction.IsNotNull", vec![1], Elementwise),
                ExprNode::BinaryExpr {
                    left: 2,
                    op: op.into(),
                    right: 3,
                },
                agg("null_count", 0),
                agg("null_count", 1),
            ],
        ))
        .unwrap();
        assert_eq!(deps(&out, "r_nulls").is_empty(), guaranteed);
        assert_eq!(deps(&out, "s_nulls").is_empty(), guaranteed);
    }
}
