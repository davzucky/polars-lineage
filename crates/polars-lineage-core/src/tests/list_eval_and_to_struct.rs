use super::*;
use crate::analyze;
use crate::model::Confidence;

fn typed_field(name: &str, dtype: &str) -> FieldSchema {
    FieldSchema {
        name: name.into(),
        dtype: dtype.into(),
        children: vec![],
    }
}

fn int_lit(n: i64) -> ExprNode {
    ExprNode::Literal {
        value: n.to_string(),
        dtype: "Int64".into(),
        is_series: false,
        known_len: None,
        non_null: Some(true),
        all_null: false,
    }
}

fn empty_list_lit() -> ExprNode {
    ExprNode::Literal {
        value: "[]".into(),
        dtype: "List(Null)".into(),
        is_series: false,
        known_len: Some(0),
        non_null: Some(true),
        all_null: false,
    }
}

#[test]
fn list_eval_preserves_struct_field_isolation_through_concat_list() {
    // concat_list(struct(id, secret)).list.eval(element().struct.field("id"))
    let graph = plan(
        [
            memory(0, &["id", "secret"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 6)],
                schema: vec![typed_field("out", "List(Int64)")],
            },
        ],
        [
            col("id"),
            col("secret"),
            ExprNode::Struct {
                fields: vec![named("id", 0), named("secret", 1)],
            },
            ExprNode::ConcatList {
                args: vec![2],
                length_args: vec![],
            },
            ExprNode::Element,
            ExprNode::StructField {
                expr: 4,
                name: "id".into(),
            },
            ExprNode::ListEval {
                input: 3,
                function: 5,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "out")), vec![("dataframe_0", "id")]);
}

#[test]
fn list_eval_broadcast_scalar_literal_tracks_outer_length_and_nulls() {
    // col("xs").list.eval(lit(42)) -> tracks xs as length/null control, exact
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![typed_field("xs", "List(Int64)")],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 2), named("len", 3)],
                schema: vec![
                    typed_field("out", "List(Int64)"),
                    typed_field("len", "UInt32"),
                ],
            },
        ],
        [
            col("xs"),
            int_lit(42),
            ExprNode::ListEval {
                input: 0,
                function: 1,
            },
            ExprNode::Function {
                name: "ListFunction.Length".into(),
                args: vec![2],
                options: None,
                height: FunctionHeight::Elementwise,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "out")), vec![("dataframe_0", "xs")]);
    assert_eq!(result.fields["len"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "len")), vec![("dataframe_0", "xs")]);
}

#[test]
fn list_eval_anchored_reduction_wraps_singleton_list() {
    // concat_list(a, b).list.eval(element().sum()).list.len() -> constant 1, zero deps
    // nullable col("xs").list.eval(element().sum()).list.len() -> depends on xs (outer nulls)
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![
                    typed_field("a", "Int64"),
                    typed_field("b", "Int64"),
                    typed_field("xs", "List(Int64)"),
                ],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![
                    named("fixed_sum", 6),
                    named("fixed_len", 7),
                    named("nullable_sum", 8),
                    named("nullable_len", 9),
                ],
                schema: vec![
                    typed_field("fixed_sum", "List(Int64)"),
                    typed_field("fixed_len", "UInt32"),
                    typed_field("nullable_sum", "List(Int64)"),
                    typed_field("nullable_len", "UInt32"),
                ],
            },
        ],
        [
            col("a"),
            col("b"),
            col("xs"),
            ExprNode::ConcatList {
                args: vec![0, 1],
                length_args: vec![],
            },
            ExprNode::Element,
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![4],
            },
            ExprNode::ListEval {
                input: 3,
                function: 5,
            },
            ExprNode::Function {
                name: "ListFunction.Length".into(),
                args: vec![6],
                options: None,
                height: FunctionHeight::Elementwise,
            },
            ExprNode::ListEval {
                input: 2,
                function: 5,
            },
            ExprNode::Function {
                name: "ListFunction.Length".into(),
                args: vec![8],
                options: None,
                height: FunctionHeight::Elementwise,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["fixed_sum"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "fixed_sum")),
        vec![("dataframe_0", "a"), ("dataframe_0", "b")]
    );
    assert_eq!(result.fields["fixed_len"].confidence, Confidence::Exact);
    assert!(refs(deps(&result, "fixed_len")).is_empty());
    assert_eq!(result.fields["nullable_sum"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "nullable_sum")),
        vec![("dataframe_0", "xs")]
    );
    assert_eq!(result.fields["nullable_len"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "nullable_len")),
        vec![("dataframe_0", "xs")]
    );
}

#[test]
fn list_eval_struct_with_fields_keeps_untouched_sibling_isolated() {
    // concat_list(struct(a, b))
    //   .list.eval(element().struct.with_fields(field("b").fill_null(0)))
    //   .list.eval(element().struct.field("a"))
    // -> depends ONLY on a, never on b
    let graph = plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("only_a", 10)],
                schema: vec![typed_field("only_a", "List(Int64)")],
            },
        ],
        [
            col("a"),
            col("b"),
            ExprNode::Struct {
                fields: vec![named("a", 0), named("b", 1)],
            },
            ExprNode::ConcatList {
                args: vec![2],
                length_args: vec![],
            },
            ExprNode::Element,
            ExprNode::Field("b".into()),
            int_lit(0),
            ExprNode::Function {
                name: "fill_null".into(),
                args: vec![5, 6],
                options: None,
                height: FunctionHeight::Elementwise,
            },
            ExprNode::StructEval {
                expr: 4,
                evaluation: vec![named("b", 7)],
                with_fields: true,
            },
            ExprNode::ListEval {
                input: 3,
                function: 8,
            },
            ExprNode::ListEval {
                input: 9,
                function: 11,
            },
            ExprNode::StructField {
                expr: 4,
                name: "a".into(),
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["only_a"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "only_a")), vec![("dataframe_0", "a")]);
}

#[test]
fn list_eval_filter_tracks_predicate_and_isolates_filtered_struct_field() {
    // concat_list(struct(val, label, unused))
    //   .list.eval(element().struct.field("val").filter(element().struct.field("label") == 1))
    // -> depends on val + label, NOT unused
    let graph = plan(
        [
            memory(0, &["val", "label", "unused"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 11)],
                schema: vec![typed_field("out", "List(Int64)")],
            },
        ],
        [
            col("val"),
            col("label"),
            col("unused"),
            ExprNode::Struct {
                fields: vec![named("val", 0), named("label", 1), named("unused", 2)],
            },
            ExprNode::ConcatList {
                args: vec![3],
                length_args: vec![],
            },
            ExprNode::Element,
            ExprNode::StructField {
                expr: 5,
                name: "val".into(),
            },
            ExprNode::StructField {
                expr: 5,
                name: "label".into(),
            },
            int_lit(1),
            ExprNode::BinaryExpr {
                left: 7,
                op: "Operator.Eq".into(),
                right: 8,
            },
            ExprNode::Filter { input: 6, by: 9 },
            ExprNode::ListEval {
                input: 4,
                function: 10,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "out")),
        vec![("dataframe_0", "label"), ("dataframe_0", "val")]
    );
}

#[test]
fn list_eval_source_list_of_struct_and_fill_null_empty_list_stay_exact() {
    // Source List(Struct({a, b})).fill_null([]).list.eval(element().struct.field("a"))
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![typed_field(
                    "docs",
                    "List(Struct({'a': Int64, 'b': String}))",
                )],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 5)],
                schema: vec![typed_field("out", "List(Int64)")],
            },
        ],
        [
            col("docs"),
            empty_list_lit(),
            ExprNode::Function {
                name: "fill_null".into(),
                args: vec![0, 1],
                options: None,
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Element,
            ExprNode::StructField {
                expr: 3,
                name: "a".into(),
            },
            ExprNode::ListEval {
                input: 2,
                function: 4,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "out")), vec![("dataframe_0", "docs")]);
}

#[test]
fn list_eval_opaque_body_falls_back_to_inferred() {
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![typed_field("xs", "List(Int64)")],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 2)],
                schema: vec![typed_field("out", "List(Int64)")],
            },
        ],
        [
            col("xs"),
            ExprNode::Opaque {
                description: "python_udf".into(),
                referenced_columns: vec![],
            },
            ExprNode::ListEval {
                input: 0,
                function: 1,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Inferred);
    assert_eq!(refs(deps(&result, "out")), vec![("dataframe_0", "xs")]);
}

#[test]
fn list_to_struct_fixed_concat_list_tracks_per_slot_and_oob_all_null() {
    // when(p).then(concat_list(a, b)).list.to_struct(fields=["f0", "f1", "f2"])
    let fields_json = serde_json::to_string(&["f0", "f1", "f2"]).unwrap();
    let graph = plan(
        [
            memory(0, &["a", "b", "p"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![
                    named("f0", 7),
                    named("f1", 8),
                    named("f2", 9),
                    named("outer_null", 10),
                ],
                schema: vec![
                    typed_field("f0", "Int64"),
                    typed_field("f1", "Int64"),
                    typed_field("f2", "Int64"),
                    typed_field("outer_null", "Boolean"),
                ],
            },
        ],
        [
            col("a"),
            col("b"),
            col("p"),
            ExprNode::ConcatList {
                args: vec![0, 1],
                length_args: vec![],
            },
            ExprNode::Literal {
                value: "null".into(),
                dtype: "Null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: true,
            },
            ExprNode::Ternary {
                predicate: 2,
                truthy: 3,
                falsy: 4,
            },
            ExprNode::Function {
                name: "ListFunction.ToStruct".into(),
                args: vec![5],
                options: Some(fields_json),
                height: FunctionHeight::Elementwise,
            },
            ExprNode::StructField {
                expr: 6,
                name: "f0".into(),
            },
            ExprNode::StructField {
                expr: 6,
                name: "f1".into(),
            },
            ExprNode::StructField {
                expr: 6,
                name: "f2".into(),
            },
            ExprNode::Function {
                name: "BooleanFunction.IsNull".into(),
                args: vec![6],
                options: None,
                height: FunctionHeight::Elementwise,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["f0"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "f0")),
        vec![("dataframe_0", "a"), ("dataframe_0", "p")]
    );
    assert_eq!(result.fields["f1"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "f1")),
        vec![("dataframe_0", "b"), ("dataframe_0", "p")]
    );
    assert_eq!(result.fields["f2"].confidence, Confidence::Exact);
    assert!(refs(deps(&result, "f2")).is_empty());
    assert_eq!(result.fields["outer_null"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "outer_null")),
        vec![("dataframe_0", "p")]
    );
}

#[test]
fn list_to_struct_dynamic_list_is_exact_through_unnest() {
    let fields_json = serde_json::to_string(&["p1", "p2"]).unwrap();
    let struct_field = FieldSchema {
        name: "parts".into(),
        dtype: "Struct({'p1': String, 'p2': String})".into(),
        children: vec![typed_field("p1", "String"), typed_field("p2", "String")],
    };
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![typed_field("raw", "List(String)")],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![named("parts", 1)],
                schema: vec![struct_field],
            },
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Unnest {
                    columns: vec!["parts".into()],
                    separator: None,
                },
                schema: vec![typed_field("p1", "String"), typed_field("p2", "String")],
            },
        ],
        [
            col("raw"),
            ExprNode::Function {
                name: "ListFunction.ToStruct".into(),
                args: vec![0],
                options: Some(fields_json),
                height: FunctionHeight::Elementwise,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    for out in ["p1", "p2"] {
        assert_eq!(result.fields[out].confidence, Confidence::Exact);
        assert_eq!(refs(deps(&result, out)), vec![("dataframe_0", "raw")]);
    }
}

#[test]
fn array_to_struct_tracks_fixed_array_slots() {
    let fields_json = serde_json::to_string(&["f0", "f1"]).unwrap();
    let graph = plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("f0", 4), named("f1", 5)],
                schema: vec![typed_field("f0", "Int64"), typed_field("f1", "Int64")],
            },
        ],
        [
            col("a"),
            col("b"),
            ExprNode::ConcatArray {
                args: vec![0, 1],
                array_args: vec![],
            },
            ExprNode::Function {
                name: "ArrayFunction.ToStruct".into(),
                args: vec![2],
                options: Some(fields_json),
                height: FunctionHeight::Elementwise,
            },
            ExprNode::StructField {
                expr: 3,
                name: "f0".into(),
            },
            ExprNode::StructField {
                expr: 3,
                name: "f1".into(),
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["f0"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "f0")), vec![("dataframe_0", "a")]);
    assert_eq!(result.fields["f1"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "f1")), vec![("dataframe_0", "b")]);
}

#[test]
fn list_agg_non_collecting_propagates_outer_nulls() {
    // when(p).then(concat_list(a)).list.agg(element().any_ignore_nulls()).is_null()
    // any_ignore_nulls on non-null input is non-null, so outer null comes only from p!
    let graph = plan(
        [
            memory(0, &["a", "p"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("is_null", 8)],
                schema: vec![typed_field("is_null", "Boolean")],
            },
        ],
        [
            col("a"),
            col("p"),
            ExprNode::ConcatList {
                args: vec![0],
                length_args: vec![],
            },
            ExprNode::Literal {
                value: "null".into(),
                dtype: "Null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: true,
            },
            ExprNode::Ternary {
                predicate: 1,
                truthy: 2,
                falsy: 3,
            },
            ExprNode::Element,
            ExprNode::Agg {
                name: "BooleanFunction.Any".into(),
                args: vec![5],
            },
            ExprNode::ListAgg {
                input: 4,
                function: 6,
            },
            ExprNode::Function {
                name: "BooleanFunction.IsNull".into(),
                args: vec![7],
                options: None,
                height: FunctionHeight::Elementwise,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["is_null"].confidence, Confidence::Exact);
    assert_eq!(refs(deps(&result, "is_null")), vec![("dataframe_0", "p")]);
}

#[test]
fn list_eval_is_in_element_does_not_isolate_single_slot() {
    // concat_list(a, b).list.eval((element() + 1).is_in(element())).list.get(0)
    // is_in compares against all list elements, so slot 0 MUST depend on both a and b.
    let graph = plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("out", 9)],
                schema: vec![typed_field("out", "Boolean")],
            },
        ],
        [
            col("a"),
            col("b"),
            ExprNode::ConcatList {
                args: vec![0, 1],
                length_args: vec![],
            },
            ExprNode::Element,
            int_lit(1),
            ExprNode::BinaryExpr {
                left: 3,
                op: "Operator.Plus".into(),
                right: 4,
            },
            ExprNode::Function {
                name: "BooleanFunction.IsIn".into(),
                args: vec![5, 3],
                options: None,
                height: FunctionHeight::Elementwise,
            },
            ExprNode::ListEval {
                input: 2,
                function: 6,
            },
            int_lit(0),
            ExprNode::Function {
                name: "ListFunction.Get".into(),
                args: vec![7, 8],
                options: Some("null_on_oob".into()),
                height: FunctionHeight::Elementwise,
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "out")),
        vec![("dataframe_0", "a"), ("dataframe_0", "b")]
    );
}

#[test]
fn list_to_struct_with_unresolved_binary_arg_preserves_float_sort_order() {
    // sort(k) -> concat_list(i, f * 1.0).list.to_struct(["f0", "f1"]).struct.field("f1").sum()
    // Must NOT misclassify f1 as Int64 and drop sort key k!
    let fields_json = serde_json::to_string(&["f0", "f1"]).unwrap();
    let graph = plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![
                    typed_field("k", "Int64"),
                    typed_field("i", "Int64"),
                    typed_field("f", "Float64"),
                ],
                projection: None,
                selection: None,
            },
            PlanNode::Sort {
                input: 0,
                by: vec![named("k", 0)],
                nulls_last: Some(false),
                schema: vec![
                    typed_field("k", "Int64"),
                    typed_field("i", "Int64"),
                    typed_field("f", "Float64"),
                ],
            },
            PlanNode::Select {
                input: 1,
                exprs: vec![named("out", 8)],
                schema: vec![typed_field("out", "Float64")],
            },
        ],
        [
            col("k"),
            col("i"),
            col("f"),
            ExprNode::Literal {
                value: "1.0".into(),
                dtype: "Float64".into(),
                is_series: false,
                known_len: None,
                non_null: Some(true),
                all_null: false,
            },
            ExprNode::BinaryExpr {
                left: 2,
                op: "Operator.Multiply".into(),
                right: 3,
            },
            ExprNode::ConcatList {
                args: vec![1, 4],
                length_args: vec![],
            },
            ExprNode::Function {
                name: "ListFunction.ToStruct".into(),
                args: vec![5],
                options: Some(fields_json),
                height: FunctionHeight::Elementwise,
            },
            ExprNode::StructField {
                expr: 6,
                name: "f1".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![7],
            },
        ],
    );

    let result = analyze(&graph).unwrap();
    assert_eq!(result.fields["out"].confidence, Confidence::Exact);
    assert_eq!(
        refs(deps(&result, "out")),
        vec![("dataframe_0", "f"), ("dataframe_0", "k")]
    );
}
