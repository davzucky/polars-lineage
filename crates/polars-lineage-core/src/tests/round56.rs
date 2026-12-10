use crate::analyze;

use super::*;
use FunctionHeight::{Elementwise, Preserving};

fn integer(value: i32) -> ExprNode {
    ExprNode::Literal {
        value: value.to_string(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
        all_null: false,
    }
}

fn field(expr: ExprId, name: &str) -> ExprNode {
    ExprNode::StructField {
        expr,
        name: name.into(),
    }
}

fn binary(left: ExprId, op: &str, right: ExprId) -> ExprNode {
    ExprNode::BinaryExpr {
        left,
        right,
        op: format!("Operator.{op}"),
    }
}

fn sort(expr: ExprId) -> ExprNode {
    ExprNode::Sort {
        expr,
        descending: false,
        nulls_last: Some(false),
    }
}

fn slice(input: ExprId, offset: ExprId, length: ExprId) -> ExprNode {
    ExprNode::Slice {
        input,
        offset,
        length,
    }
}

fn assert_fields(out: &LineageResult, name: &str, wanted: &[&str]) {
    assert_eq!(
        refs(deps(out, name)),
        wanted
            .iter()
            .map(|&field| ("dataframe_0", field))
            .collect::<Vec<_>>(),
        "{name}"
    );
}

#[test]
fn sorted_struct_endpoints_use_prefixes_for_tie_safe_members() {
    for float in [false, true] {
        let mut scan = memory(0, &["x", "y", "z"]);
        if let PlanNode::DataFrameScan { schema, .. } = &mut scan {
            if float {
                schema[0].dtype = "Float64".into();
            }
        }
        let out = analyze(&plan(
            [
                scan,
                select(0, &[("first_x", 6), ("last_y", 8), ("sum_y", 10)]),
            ],
            [
                col("x"),
                col("y"),
                col("z"),
                ExprNode::Struct {
                    fields: vec![named("x", 0), named("y", 1), named("z", 2)],
                },
                sort(3),
                agg("first", 4),
                field(5, "x"),
                agg("last", 4),
                field(7, "y"),
                field(4, "y"),
                agg("sum", 9),
            ],
        ))
        .unwrap();
        assert_fields(
            &out,
            "first_x",
            if float { &["x", "y", "z"] } else { &["x"] },
        );
        assert_fields(&out, "last_y", &["x", "y"]);
        assert_fields(&out, "sum_y", &["y"]);
    }
}

#[test]
fn projected_mask_identity_does_not_cross_a_different_shift_or_permutation() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "g", "y", "z", "p"]),
            select(
                0,
                &[
                    ("v", 9),
                    ("w", 10),
                    ("other", 12),
                    ("reverse", 13),
                    ("p", 4),
                ],
            ),
            select(
                1,
                &[
                    ("aligned", 20),
                    ("choice", 22),
                    ("offset", 24),
                    ("reordered", 26),
                ],
            ),
        ],
        [
            col("x"),
            col("g"),
            col("y"),
            col("z"),
            col("p"),
            integer(0),
            integer(1),
            function("fill_null", vec![0, 5], Elementwise),
            function("shift", vec![7, 6], Preserving),
            window(8, 1, vec![2], false),
            function("abs", vec![9], Elementwise),
            integer(2),
            window(27, 1, vec![2], false),
            function("reverse", vec![9], Preserving),
            col("v"),
            col("w"),
            col("other"),
            col("reverse"),
            col("p"),
            binary(14, "Plus", 15),
            agg("count", 19),
            ExprNode::Ternary {
                predicate: 18,
                truthy: 14,
                falsy: 15,
            },
            agg("count", 21),
            binary(14, "Plus", 16),
            agg("count", 23),
            binary(14, "Plus", 17),
            agg("count", 25),
            function("shift", vec![7, 11], Preserving),
        ],
    ))
    .unwrap();
    for name in ["aligned", "choice"] {
        assert_fields(&out, name, &["*", "g"]);
    }
    for name in ["offset", "reordered"] {
        assert!(refs(deps(&out, name)).contains(&("dataframe_0", "y")));
    }
}

#[test]
fn self_sort_and_reverse_keep_validity_contiguous() {
    let sort_by = |by| ExprNode::SortBy {
        expr: 8,
        by,
        stable: None,
    };
    let get = |expr| ExprNode::Gather {
        expr,
        idx: 4,
        scalar: true,
    };
    let out = analyze(&plan(
        [
            memory(0, &["x", "g", "y", "z"]),
            select(0, &[("self", 14), ("reverse", 16), ("external", 18)]),
        ],
        [
            col("x"),
            col("g"),
            col("y"),
            col("z"),
            integer(0),
            integer(1),
            function("fill_null", vec![0, 4], Elementwise),
            function("shift", vec![6, 5], Preserving),
            window(7, 1, vec![2], false),
            sort_by(vec![8, 3]),
            sort(8),
            function("reverse", vec![10], Preserving),
            sort_by(vec![3, 8]),
            get(9),
            agg("count", 13),
            get(11),
            agg("count", 15),
            get(12),
            agg("count", 17),
        ],
    ))
    .unwrap();
    assert_fields(&out, "self", &["*", "g"]);
    assert_fields(&out, "reverse", &["*", "g"]);
    assert!(refs(deps(&out, "external")).contains(&("dataframe_0", "z")));
}

#[test]
fn singleton_slice_endpoints_survive_numeric_casts() {
    for dtype in ["Float16", "Float32", "Int64"] {
        let cast = |expr| ExprNode::Cast {
            source_dtype: None,
            expr,
            dtype: dtype.into(),
            options: Some(0),
        };
        let out = analyze(&plan(
            [
                memory(0, &["x", "g"]),
                select(
                    0,
                    &[
                        ("head", 10),
                        ("singleton", 13),
                        ("tail", 16),
                        ("second", 17),
                    ],
                ),
            ],
            [
                col("x"),
                col("g"),
                integer(0),
                integer(1),
                integer(2),
                function("BooleanFunction.IsFirstDistinct", vec![0], Preserving),
                function("BooleanFunction.IsLastDistinct", vec![0], Preserving),
                window(5, 1, vec![], false),
                slice(7, 2, 4),
                cast(8),
                agg("first", 9),
                cast(7),
                slice(11, 2, 3),
                agg("last", 12),
                window(6, 1, vec![], false),
                slice(14, 18, 3),
                agg("first", 19),
                agg("last", 9),
                integer(-1),
                cast(15),
            ],
        ))
        .unwrap();
        for name in ["head", "singleton", "tail"] {
            assert_fields(&out, name, &["*"]);
        }
        assert!(refs(deps(&out, "second")).contains(&("dataframe_0", "x")));
    }
}

#[test]
fn strict_comparisons_refine_compound_operands_but_not_null_filling() {
    for (operand, expected) in [(3, &[][..]), (4, &[][..]), (6, &["y"][..])] {
        let out = analyze(&plan(
            [
                memory(0, &["x", "y", "z"]),
                PlanNode::Filter {
                    input: 0,
                    predicate: named("keep", 7),
                    schema: schema(&["x", "y", "z"]),
                },
                select(1, &[("nulls", 8)]),
            ],
            [
                col("x"),
                col("y"),
                col("z"),
                binary(1, "Plus", 2),
                function("abs", vec![3], Elementwise),
                integer(1),
                function("fill_null", vec![1, 5], Elementwise),
                binary(0, "Lt", operand),
                agg("null_count", 1),
            ],
        ))
        .unwrap();
        if expected.is_empty() {
            assert_fields(&out, "nulls", expected);
        } else {
            assert!(refs(deps(&out, "nulls")).contains(&("dataframe_0", "y")));
        }
    }
}
