use crate::analyze;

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
fn row_selection_on_sorted_structs_keeps_sibling_keys() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "y"]),
            select(
                0,
                &[("first", 7), ("gather", 9), ("external", 12), ("top", 15)],
            ),
        ],
        [
            col("x"),
            col("y"),
            ExprNode::Struct {
                fields: vec![named("x", 0)],
            },
            ExprNode::Struct {
                fields: vec![named("key", 2), named("y", 1)],
            },
            ExprNode::Sort {
                expr: 3,
                descending: false,
                nulls_last: Some(false),
            },
            zero(),
            agg("first", 4),
            ExprNode::StructField {
                expr: 6,
                name: "y".into(),
            },
            ExprNode::Gather {
                expr: 4,
                idx: 5,
                scalar: true,
            },
            ExprNode::StructField {
                expr: 8,
                name: "y".into(),
            },
            ExprNode::SortBy {
                expr: 3,
                by: vec![0],
                stable: None,
            },
            agg("first", 10),
            ExprNode::StructField {
                expr: 11,
                name: "y".into(),
            },
            ExprNode::TopKBy {
                expr: 3,
                k: 16,
                by: vec![],
            },
            agg("first", 13),
            ExprNode::StructField {
                expr: 14,
                name: "y".into(),
            },
            literal(),
        ],
    ))
    .unwrap();
    for name in ["first", "gather", "external", "top"] {
        let fields = deps(&out, name);
        let key = fields.iter().find(|dep| dep.field == "x").unwrap();
        assert!(
            has(
                key,
                TransformationType::Indirect,
                TransformationSubtype::Sort
            ),
            "{name}"
        );
        assert!(fields.iter().any(|dep| dep.field == "y"), "{name}");
    }
}

#[test]
fn shared_window_validity_and_sorted_positions_use_only_mask_inputs() {
    let out = analyze(&plan(
        [
            memory(0, &["x", "g", "y", "p", "idx"]),
            select(
                0,
                &[
                    ("same", 11),
                    ("choose", 13),
                    ("clip", 15),
                    ("list", 18),
                    ("sorted_slice", 21),
                    ("sorted_get", 23),
                    ("gathered", 26),
                    ("divide", 28),
                ],
            ),
        ],
        [
            col("x"),
            col("g"),
            col("y"),
            col("p"),
            col("idx"),
            zero(),
            literal(),
            function("fill_null", vec![0, 5], Elementwise),
            function("shift", vec![7, 6], Preserving),
            window(8, 1, vec![2], false),
            ExprNode::BinaryExpr {
                left: 9,
                op: "Operator.Plus".into(),
                right: 9,
            },
            agg("count", 10),
            ExprNode::Ternary {
                predicate: 3,
                truthy: 9,
                falsy: 10,
            },
            agg("count", 12),
            function("clip", vec![9, 5, 4], Elementwise),
            agg("count", 14),
            ExprNode::ConcatList {
                args: vec![9],
                length_args: vec![],
            },
            function("ListFunction.Get", vec![16, 5], Elementwise),
            agg("count", 17),
            ExprNode::Sort {
                expr: 9,
                descending: false,
                nulls_last: Some(false),
            },
            ExprNode::Slice {
                input: 19,
                offset: 5,
                length: 6,
            },
            agg("null_count", 20),
            ExprNode::Gather {
                expr: 19,
                idx: 5,
                scalar: true,
            },
            agg("count", 22),
            function("BooleanFunction.IsNull", vec![9], Elementwise),
            ExprNode::Gather {
                expr: 24,
                idx: 4,
                scalar: false,
            },
            agg("count", 25),
            ExprNode::BinaryExpr {
                left: 9,
                op: "Operator.FloorDivide".into(),
                right: 9,
            },
            agg("count", 27),
        ],
    ))
    .unwrap();
    for name in [
        "same",
        "choose",
        "clip",
        "list",
        "sorted_slice",
        "sorted_get",
    ] {
        assert_eq!(refs(deps(&out, name)), MASK, "{name}");
    }
    assert_eq!(
        refs(deps(&out, "gathered")),
        [("dataframe_0", "*"), ("dataframe_0", "idx")]
    );
    assert!(refs(deps(&out, "divide")).contains(&("dataframe_0", "x")));
}

#[test]
fn literal_slice_and_exploded_uniqueness_preserve_constant_facts() {
    for step in ["0", "1"] {
        let mut range = int_range();
        let ExprNode::Function { options, .. } = &mut range else {
            unreachable!()
        };
        *options = Some(step.into());
        let out = analyze(&plan(
            [
                memory(0, &["x", "g", "y"]),
                select(
                    0,
                    &[
                        ("first", 13),
                        ("wrong_end", 15),
                        ("unique", 19),
                        ("duplicates", 20),
                    ],
                ),
            ],
            [
                col("x"),
                col("g"),
                col("y"),
                zero(),
                literal(),
                function("BooleanFunction.IsFirstDistinct", vec![0], Preserving),
                window(5, 1, vec![], false),
                ExprNode::Cast {
                    source_dtype: None,
                    expr: 6,
                    dtype: "Float16".into(),
                    options: Some(0),
                },
                ExprNode::Len,
                range,
                function("BooleanFunction.IsUnique", vec![9], Preserving),
                function("BooleanFunction.IsDuplicated", vec![9], Preserving),
                ExprNode::Slice {
                    input: 7,
                    offset: 3,
                    length: 4,
                },
                agg("first", 12),
                ExprNode::Slice {
                    input: 7,
                    offset: 4,
                    length: 4,
                },
                agg("first", 14),
                window(10, 1, vec![2], true),
                window(11, 1, vec![2], true),
                agg("count", 9),
                agg("BooleanFunction.All", 16),
                agg("BooleanFunction.Any", 17),
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&out, "first")), FRAME);
        assert!(refs(deps(&out, "wrong_end")).contains(&("dataframe_0", "x")));
        for name in ["unique", "duplicates"] {
            assert_eq!(deps(&out, name).is_empty(), step == "1", "{name}");
        }
    }
}

#[test]
fn missing_comparisons_do_not_prove_both_inputs_non_null() {
    for (op, rejects_nulls) in [
        ("Operator.Lt", true),
        ("Operator.EqValidity", false),
        ("Operator.NotEqValidity", false),
    ] {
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
                    predicate: named("pred", 4),
                    schema: schema(&["r", "s", "keep"]),
                },
                select(3, &[("s_nulls", 5)]),
            ],
            [
                col("r"),
                col("s"),
                function("BooleanFunction.IsNotNull", vec![0], Elementwise),
                ExprNode::BinaryExpr {
                    left: 0,
                    op: op.into(),
                    right: 1,
                },
                ExprNode::BinaryExpr {
                    left: 2,
                    op: "Operator.And".into(),
                    right: 3,
                },
                agg("null_count", 1),
            ],
        ))
        .unwrap();
        assert_eq!(deps(&out, "s_nulls").is_empty(), rejects_nulls, "{op}");
    }
}
