use crate::model::{Confidence, TransformationSubtype::*, TransformationType::*};
use crate::{analyze, LineageError};

use super::*;

#[test]
fn scan_registers_each_unique_path_and_filters_without_sourcing_row_index() {
    let out = analyze(&plan(
        [PlanNode::Scan {
            paths: vec![
                "s3://bucket/z".into(),
                "s3://bucket/a".into(),
                "s3://bucket/z".into(),
            ],
            hive_columns: vec![],
            physical_schemas: Default::default(),
            scan_type: "parquet".into(),
            schema: schema(&["row", "value", "origin"]),
            predicate: Some(named("predicate", 0)),
            row_index: Some("row".into()),
            include_file_paths: Some("origin".into()),
        }],
        [col("value")],
    ))
    .unwrap();
    assert_eq!(out.inputs.len(), 2);
    assert_eq!(out.inputs[0].id.namespace, "s3://bucket");
    assert_eq!(out.inputs[0].schema, schema(&["value"]));
    assert_eq!(refs(deps(&out, "value")), [("a", "value"), ("z", "value")]);
    assert!(deps(&out, "row").is_empty());
    assert_eq!(refs(deps(&out, "origin")), [("a", "*"), ("z", "*")]);
    assert_eq!(refs(&out.dataset_lineage), [("a", "value"), ("z", "value")]);
    assert!(has(&out.dataset_lineage[0], Indirect, Filter));
}

#[test]
fn opaque_node_with_changed_dtype_keeps_possible_sources() {
    let mut output = schema(&["a"]);
    output[0].dtype = "String".into();
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Opaque {
                inputs: vec![0],
                description: "opaque_udf:map_batches".into(),
                schema: output,
            },
        ],
        [],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "a")),
        [("dataframe_0", "a"), ("dataframe_0", "b")]
    );
    assert_eq!(out.fields["a"].confidence, Confidence::Inferred);
}

#[test]
fn opaque_leaf_with_schema_keeps_inferred_source_columns() {
    let out = analyze(&plan(
        [PlanNode::Opaque {
            inputs: vec![],
            description: "scan with BytesIO".into(),
            schema: schema(&["value"]),
        }],
        [],
    ))
    .unwrap();
    assert_eq!(out.inputs[0].id.namespace, "polars://memory");
    assert_eq!(out.inputs[0].schema, schema(&["value"]));
    assert_eq!(refs(deps(&out, "value")), [("scan_0", "value")]);
    assert_eq!(out.fields["value"].confidence, Confidence::Inferred);
    assert!(has(&deps(&out, "value")[0], Direct, Transformation));
}

#[test]
fn dataframe_projection_keeps_physical_schema_and_hidden_selection_columns() {
    let out = analyze(&plan(
        [PlanNode::DataFrameScan {
            scan_id: 19,
            schema: schema(&["a", "b", "c"]),
            projection: Some(vec!["c".into(), "a".into()]),
            selection: Some(named("predicate", 0)),
        }],
        [col("b")],
    ))
    .unwrap();
    assert_eq!(out.inputs[0].id.namespace, "polars://memory");
    assert_eq!(out.inputs[0].id.name, "dataframe_19");
    assert_eq!(out.inputs[0].schema, schema(&["a", "b", "c"]));
    assert_eq!(out.output.schema, schema(&["c", "a"]));
    assert_eq!(refs(&out.dataset_lineage), [("dataframe_19", "b")]);
}

#[test]
fn python_scan_supports_named_and_unnamed_inputs() {
    for (name, expected) in [(Some("connector".into()), "connector"), (None, "scan_0")] {
        let out = analyze(&plan(
            [PlanNode::PythonScan {
                source_name: name,
                schema: schema(&["a"]),
                predicate: Some(named("predicate", 0)),
            }],
            [col("a")],
        ))
        .unwrap();
        assert_eq!(out.inputs[0].id.namespace, "polars://python");
        assert_eq!(out.inputs[0].id.name, expected);
        assert!(has(&out.dataset_lineage[0], Indirect, Filter));
    }
}

#[test]
fn hstack_uses_original_scope_then_projection_and_slice_are_passthrough() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 1), named("copy", 0)],
                schema: schema(&["a", "b", "copy"]),
            },
            PlanNode::SimpleProjection {
                input: 1,
                columns: vec!["copy".into(), "a".into()],
                schema: schema(&["copy", "a"]),
            },
            PlanNode::Slice {
                input: 2,
                offset: -3,
                len: Some(3),
                schema: schema(&["copy", "a"]),
            },
        ],
        [col("a"), col("b")],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "a")), [("dataframe_0", "b")]);
    assert_eq!(refs(deps(&out, "copy")), [("dataframe_0", "a")]);
    assert_eq!(out.fields.len(), 2);
    assert!(out.dataset_lineage.is_empty());
}

#[test]
fn reduce_does_not_keep_other_input_columns() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Reduce {
                input: 0,
                exprs: vec![named("total", 1)],
                schema: schema(&["total"]),
            },
        ],
        [
            col("a"),
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![0],
            },
        ],
    ))
    .unwrap();
    assert_eq!(out.fields.len(), 1);
    assert!(has(&deps(&out, "total")[0], Direct, Aggregation));
}

#[test]
fn filter_sort_distinct_keep_separate_dataset_roles_after_projection() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Filter {
                input: 0,
                predicate: named("predicate", 0),
                schema: schema(&["a", "b"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("key", 0)],
                schema: schema(&["a", "b"]),
            },
            PlanNode::Distinct {
                input: 2,
                keep: None,
                subset: Some(vec!["b".into()]),
                schema: schema(&["a", "b"]),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("b", 1)],
                schema: schema(&["b"]),
            },
        ],
        [col("a"), col("b")],
    ))
    .unwrap();
    assert_eq!(
        refs(&out.dataset_lineage),
        [("dataframe_0", "a"), ("dataframe_0", "b")]
    );
    assert!(has(&out.dataset_lineage[0], Indirect, Filter));
    assert!(has(&out.dataset_lineage[0], Indirect, Sort));
    assert!(has(&out.dataset_lineage[1], Indirect, Filter));
    assert!(has(&deps(&out, "b")[0], Direct, Identity));
}

#[test]
fn distinct_without_subset_depends_on_all_columns() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Distinct {
                input: 0,
                keep: None,
                subset: None,
                schema: schema(&["a", "b"]),
            },
        ],
        [],
    ))
    .unwrap();
    assert_eq!(
        refs(&out.dataset_lineage),
        [("dataframe_0", "a"), ("dataframe_0", "b")]
    );
    assert!(out.dataset_lineage.iter().all(|d| has(d, Indirect, Filter)));
}

#[test]
fn group_by_keeps_direct_keys_and_aggregations_and_indirect_grouping() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b", "c"]),
            PlanNode::GroupBy {
                input: 0,
                maintain_order: false,
                kind: GroupKind::Keys,
                keys: vec![named("a", 0), named("computed", 3)],
                aggs: vec![named("sum", 4)],
                schema: schema(&["a", "computed", "sum"]),
            },
        ],
        [
            col("a"),
            col("b"),
            col("c"),
            ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr: 1,
                dtype: "Int32".into(),
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![2],
            },
        ],
    ))
    .unwrap();
    assert!(has(&deps(&out, "a")[0], Direct, Identity));
    assert!(has(&deps(&out, "computed")[0], Direct, Transformation));
    assert!(has(&deps(&out, "sum")[0], Direct, Aggregation));
    assert_eq!(
        refs(&out.dataset_lineage),
        [("dataframe_0", "a"), ("dataframe_0", "b")]
    );
    assert!(out
        .dataset_lineage
        .iter()
        .all(|dep| has(dep, Indirect, GroupBy)));
}

#[test]
fn diagonal_union_merges_common_fields_and_keeps_branch_specific_fields() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            memory(1, &["a", "c"]),
            PlanNode::Union {
                inputs: vec![1, 0],
                schema: schema(&["a", "b", "c"]),
            },
        ],
        [],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "a")),
        [("dataframe_0", "a"), ("dataframe_1", "a")]
    );
    assert_eq!(refs(deps(&out, "b")), [("dataframe_0", "b")]);
    assert_eq!(refs(deps(&out, "c")), [("dataframe_1", "c")]);
}

#[test]
fn horizontal_concat_maps_columns_and_rejects_ambiguous_names() {
    let mut graph = plan(
        [
            memory(0, &["a"]),
            memory(1, &["b"]),
            PlanNode::HConcat {
                strict: false,
                inputs: vec![1, 0],
                schema: schema(&["b", "a"]),
            },
        ],
        [],
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&out, "a")),
        [
            ("dataframe_0", "*"),
            ("dataframe_0", "a"),
            ("dataframe_1", "*")
        ]
    );
    assert_eq!(
        refs(deps(&out, "b")),
        [
            ("dataframe_0", "*"),
            ("dataframe_1", "*"),
            ("dataframe_1", "b")
        ]
    );
    graph.nodes.insert(1, memory(1, &["a", "b"]));
    assert_eq!(
        analyze(&graph),
        Err(LineageError::AmbiguousColumn {
            node: 2,
            column: "a".into()
        })
    );
}

#[test]
fn merge_sorted_tracks_both_key_sources_and_both_value_sources() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            memory(1, &["a", "b"]),
            PlanNode::MergeSorted {
                input_left: 0,
                input_right: 1,
                key: "a".into(),
                schema: schema(&["a", "b"]),
            },
        ],
        [],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "b")),
        [("dataframe_0", "b"), ("dataframe_1", "b")]
    );
    assert_eq!(
        refs(&out.dataset_lineage),
        [("dataframe_0", "a"), ("dataframe_1", "a")]
    );
    assert!(out
        .dataset_lineage
        .iter()
        .all(|dep| has(dep, Indirect, Sort)));
}

fn tag() -> SourceTag {
    SourceTag {
        name: "fallback".into(),
        uri: Some("postgres://db/app.public.orders".into()),
        namespace: Some("warehouse".into()),
        destination: Some(DatasetSpec {
            namespace: Some("tag".into()),
            name: "implicit".into(),
            uri: None,
        }),
    }
}

#[test]
fn tagged_cache_is_a_leaf_even_with_a_cycle_under_it() {
    let mut graph = plan(
        [PlanNode::Cache {
            input: 0,
            cache_id: u128::MAX,
            schema: schema(&["a"]),
        }],
        [],
    );
    assert_eq!(analyze(&graph), Err(LineageError::PlanCycle(0)));
    graph.source_tags.insert(u128::MAX, tag());
    let out = analyze(&graph).unwrap();
    assert_eq!(out.inputs.len(), 1);
    assert_eq!(out.inputs[0].id.namespace, "warehouse");
    assert_eq!(refs(deps(&out, "a")), [("app.public.orders", "a")]);
    assert_eq!(out.output.id.name, "implicit");
    assert_eq!(out.output.id.namespace, "tag");

    let json = serde_json::to_string(&graph).unwrap();
    assert_eq!(serde_json::from_str::<PlanGraph>(&json).unwrap(), graph);
}

#[test]
fn untagged_caches_share_provenance_across_a_deep_diamond() {
    let mut graph = plan(
        [
            memory(0, &["a"]),
            PlanNode::Filter {
                input: 0,
                predicate: named("a", 0),
                schema: schema(&["a"]),
            },
            PlanNode::Cache {
                input: 1,
                cache_id: 2,
                schema: schema(&["a"]),
            },
        ],
        [col("a")],
    );
    for id in 3..36 {
        graph.nodes.insert(
            id,
            PlanNode::Union {
                inputs: vec![id - 1, id - 1],
                schema: schema(&["a"]),
            },
        );
        graph.root = id;
    }
    let out = analyze(&graph).unwrap();
    assert_eq!(out.inputs.len(), 1);
    assert_eq!(refs(deps(&out, "a")), [("dataframe_0", "a")]);
    assert_eq!(out.dataset_lineage.len(), 1);
    assert_eq!(out.dataset_lineage[0].transformations.len(), 1);
}

#[test]
fn unreachable_bad_nodes_are_ignored_and_missing_reachable_nodes_fail() {
    let mut graph = plan([memory(0, &["a"])], []);
    graph.nodes.insert(
        2,
        PlanNode::Cache {
            input: 1,
            cache_id: 0,
            schema: schema(&["a"]),
        },
    );
    assert!(analyze(&graph).is_ok());
    graph.root = 2;
    assert_eq!(analyze(&graph), Err(LineageError::MissingNode(1)));
}

fn map(function: MapFunctionKind, names: &[&str]) -> PlanNode {
    PlanNode::MapFunction {
        input: 0,
        function,
        schema: schema(names),
    }
}

#[test]
fn unpivot_maps_keys_values_and_variable_names() {
    for on in [vec!["a".into(), "b".into()], vec![]] {
        let out = analyze(&plan(
            [
                memory(0, &["id", "a", "b"]),
                map(
                    MapFunctionKind::Unpivot {
                        index: vec!["id".into()],
                        on,
                        variable_name: "variable".into(),
                        value_name: "value".into(),
                    },
                    &["id", "variable", "value"],
                ),
            ],
            [],
        ))
        .unwrap();
        assert!(has(&deps(&out, "id")[0], Direct, Identity));
        for (name, kind) in [("variable", Indirect), ("value", Direct)] {
            assert_eq!(
                refs(deps(&out, name)),
                [("dataframe_0", "a"), ("dataframe_0", "b")]
            );
            assert!(deps(&out, name)
                .iter()
                .all(|dep| has(dep, kind, Transformation)));
        }
    }
}

#[test]
fn explode_transforms_only_exploded_columns() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            map(
                MapFunctionKind::Explode {
                    columns: vec!["a".into()],
                    preserves_rows: false,
                    options: None,
                },
                &["a", "b"],
            ),
        ],
        [],
    ))
    .unwrap();
    assert!(has(&deps(&out, "a")[0], Direct, Transformation));
    assert!(has(&deps(&out, "b")[0], Direct, Identity));
}

#[test]
fn explode_cardinality_survives_projection_and_reaches_row_count() {
    let out = analyze(&plan(
        [
            memory(0, &["id", "items"]),
            map(
                MapFunctionKind::Explode {
                    columns: vec!["items".into()],
                    preserves_rows: false,
                    options: None,
                },
                &["id", "items"],
            ),
            PlanNode::SimpleProjection {
                input: 1,
                columns: vec!["id".into()],
                schema: schema(&["id"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("len", 0)],
                schema: schema(&["len"]),
            },
        ],
        [ExprNode::Len],
    ))
    .unwrap();
    assert_eq!(refs(&out.dataset_lineage), [("dataframe_0", "items")]);
    let len = deps(&out, "len");
    assert_eq!(refs(len), [("dataframe_0", "*"), ("dataframe_0", "items")]);
    assert!(has(&len[0], Direct, Aggregation));
    assert_eq!(len[1], out.dataset_lineage[0]);
    let [step] = len[1].transformations.as_slice() else {
        panic!("expected one explode cardinality transformation");
    };
    assert_eq!(step.r#type, Indirect);
    assert_eq!(step.subtype, None);
    assert_eq!(step.description, "explode row cardinality");
}

#[test]
fn unnest_maps_each_field_to_its_own_struct() {
    let mut fields = schema(&["struct_a", "struct_b", "keep"]);
    fields[0].children = schema(&["child_a"]);
    fields[1].children = schema(&["child_b"]);
    let out = analyze(&plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: fields,
                projection: None,
                selection: None,
            },
            map(
                MapFunctionKind::Unnest {
                    columns: vec!["struct_a".into(), "struct_b".into()],
                    separator: None,
                },
                &["child_a", "child_b", "keep"],
            ),
        ],
        [],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "child_a")), [("dataframe_0", "struct_a")]);
    assert_eq!(refs(deps(&out, "child_b")), [("dataframe_0", "struct_b")]);
    assert!(has(&deps(&out, "child_a")[0], Direct, Transformation));
    assert!(has(&deps(&out, "keep")[0], Direct, Identity));
    assert_eq!(out.fields["child_a"].confidence, Confidence::Exact);
}

#[test]
fn unnest_without_child_schema_infers_provenance() {
    let out = analyze(&plan(
        [
            memory(0, &["struct"]),
            map(
                MapFunctionKind::Unnest {
                    columns: vec!["struct".into()],
                    separator: None,
                },
                &["child"],
            ),
        ],
        [],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "child")), [("dataframe_0", "struct")]);
    assert_eq!(out.fields["child"].confidence, Confidence::Inferred);
}

#[test]
fn unnest_without_child_schema_uses_separator_to_find_possible_parents() {
    let function = serde_json::from_value(serde_json::json!({
        "Unnest": {"columns": ["s", "s__nested", "t"], "separator": "__"}
    }))
    .unwrap();
    let out = analyze(&plan(
        [
            memory(0, &["s", "s__nested", "t", "keep"]),
            map(function, &["s__nested__a", "t__b", "keep"]),
        ],
        [],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "s__nested__a")),
        [("dataframe_0", "s"), ("dataframe_0", "s__nested")]
    );
    assert_eq!(refs(deps(&out, "t__b")), [("dataframe_0", "t")]);
    assert_eq!(out.fields["t__b"].confidence, Confidence::Inferred);
    assert_eq!(out.fields["keep"].confidence, Confidence::Exact);
}

#[test]
fn unnest_with_child_schema_infers_fields_when_member_provenance_was_lost() {
    let mut fields = schema(&["record"]);
    fields[0].dtype = "Struct".into();
    fields[0].children = schema(&["a", "b"]);
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("record", 3)],
                schema: fields,
            },
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Unnest {
                    columns: vec!["record".into()],
                    separator: None,
                },
                schema: schema(&["a", "b"]),
            },
        ],
        [
            col("a"),
            col("b"),
            ExprNode::Struct {
                fields: vec![named("a", 0), named("b", 1)],
            },
            ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr: 2,
                dtype: "Struct".into(),
            },
        ],
    ))
    .unwrap();
    for name in ["a", "b"] {
        assert_eq!(out.fields[name].confidence, Confidence::Inferred);
        assert_eq!(
            refs(deps(&out, name)),
            [("dataframe_0", "a"), ("dataframe_0", "b")]
        );
    }
}

#[test]
fn rename_can_swap_names_without_clobbering_provenance() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b", "c"]),
            map(
                MapFunctionKind::Rename {
                    existing: vec!["a".into(), "b".into()],
                    new_names: vec!["b".into(), "a".into()],
                },
                &["b", "a", "c"],
            ),
        ],
        [],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "a")), [("dataframe_0", "b")]);
    assert_eq!(refs(deps(&out, "b")), [("dataframe_0", "a")]);
    assert!(has(&deps(&out, "b")[0], Direct, Identity));
}

#[test]
fn row_index_is_generated_and_rechunk_keeps_input_values() {
    let mut rechunk = map(MapFunctionKind::Rechunk, &["row", "a"]);
    let PlanNode::MapFunction { input, .. } = &mut rechunk else {
        unreachable!()
    };
    *input = 1;
    let out = analyze(&plan(
        [
            memory(0, &["a"]),
            map(
                MapFunctionKind::RowIndex {
                    name: "row".into(),
                    offset: 4,
                },
                &["row", "a"],
            ),
            rechunk,
        ],
        [],
    ))
    .unwrap();
    assert!(deps(&out, "row").is_empty());
    assert!(has(&deps(&out, "a")[0], Direct, Identity));
}

#[test]
fn opaque_node_infers_all_sources_even_for_matching_fields() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            memory(1, &["a", "c"]),
            PlanNode::Opaque {
                inputs: vec![0, 1],
                description: "my UDF".into(),
                schema: schema(&["a", "new"]),
            },
        ],
        [],
    ))
    .unwrap();
    for name in ["a", "new"] {
        assert_eq!(
            refs(deps(&out, name)),
            [
                ("dataframe_0", "a"),
                ("dataframe_0", "b"),
                ("dataframe_1", "a"),
                ("dataframe_1", "c"),
            ]
        );
        assert_eq!(out.fields[name].confidence, Confidence::Inferred);
        assert!(deps(&out, name).iter().all(|dep| {
            has(dep, Direct, Transformation)
                && dep.transformations[0].description == "inferred: my UDF"
        }));
    }
}

#[test]
fn unknown_map_uses_opaque_inference() {
    let out = analyze(&plan(
        [
            memory(0, &["original"]),
            map(MapFunctionKind::Other { name: "udf".into() }, &["new"]),
        ],
        [],
    ))
    .unwrap();
    assert_eq!(out.fields["new"].confidence, Confidence::Inferred);
    assert_eq!(refs(deps(&out, "new")), [("dataframe_0", "original")]);
}

#[test]
fn sink_sets_output_and_explicit_destination_overrides_it() {
    let mut graph = plan(
        [
            memory(0, &["a"]),
            PlanNode::Sink {
                input: 0,
                partition_keys: vec![],
                target_uri: Some("gs://out/a.parquet".into()),
                format: Some("Parquet".into()),
                schema: schema(&["a"]),
            },
        ],
        [],
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(out.output.id.namespace, "gs://out");
    assert_eq!(out.output.id.name, "a.parquet");
    assert_eq!(out.job.namespace, out.output.id.namespace);
    assert_eq!(out.job.name, out.output.id.name);
    graph.destination = Some(DatasetSpec {
        namespace: Some("custom".into()),
        name: "output".into(),
        uri: None,
    });
    graph.job = Some(JobSpec {
        namespace: "jobs".into(),
        name: "daily".into(),
    });
    let out = analyze(&graph).unwrap();
    assert_eq!(out.output.id.namespace, "custom");
    assert_eq!(out.output.id.name, "output");
    assert_eq!(out.job.name, "daily");
    assert!(has(&deps(&out, "a")[0], Direct, Identity));
}

#[test]
fn union_keeps_identity_when_another_branch_masks_the_same_source() {
    let out = analyze(&plan(
        [
            memory(0, &["ssn"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("ssn", 1)],
                schema: schema(&["ssn"]),
            },
            PlanNode::Union {
                inputs: vec![0, 1],
                schema: schema(&["ssn"]),
            },
        ],
        [
            col("ssn"),
            ExprNode::Function {
                options: None,
                name: "hash".into(),
                args: vec![0],
                height: FunctionHeight::Elementwise,
            },
        ],
    ))
    .unwrap();
    let dep = &deps(&out, "ssn")[0];
    assert!(dep
        .transformations
        .iter()
        .any(|t| t.subtype == Some(Identity) && !t.masking));
    assert!(dep
        .transformations
        .iter()
        .any(|t| t.subtype == Some(Transformation) && t.masking));
}

#[test]
fn cast_preserves_each_masking_state_after_a_union() {
    let out = analyze(&plan(
        [
            memory(0, &["id"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("id", 1)],
                schema: schema(&["id"]),
            },
            PlanNode::Union {
                inputs: vec![0, 1],
                schema: schema(&["id"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("id", 2)],
                schema: schema(&["id"]),
            },
        ],
        [
            col("id"),
            ExprNode::Function {
                options: None,
                name: "hash".into(),
                args: vec![0],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr: 0,
                dtype: "String".into(),
            },
        ],
    ))
    .unwrap();
    let deps = deps(&out, "id");
    assert_eq!(refs(deps), [("dataframe_0", "id")]);
    assert_eq!(
        deps[0]
            .transformations
            .iter()
            .map(|step| (
                step.r#type,
                &step.subtype,
                step.description.as_str(),
                step.masking
            ))
            .collect::<Vec<_>>(),
        [
            (Direct, &Some(Transformation), "cast to String", false),
            (Direct, &Some(Transformation), "hash", true),
            (Direct, &Some(Transformation), "cast to String", true),
        ]
    );
}

#[test]
fn control_paths_keep_masking_through_a_later_dataset_effect() {
    let out = analyze(&plan(
        [
            memory(0, &["a", "b"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("filtered", 3)],
                schema: schema(&["filtered"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("filtered", 4)],
                schema: schema(&["filtered"]),
            },
        ],
        [
            col("a"),
            col("b"),
            ExprNode::Function {
                options: None,
                name: "hash".into(),
                args: vec![1],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Filter { input: 0, by: 2 },
            col("filtered"),
        ],
    ))
    .unwrap();
    let masked = &out.dataset_lineage[1];
    assert_eq!(masked.field, "b");
    assert!(masked
        .transformations
        .iter()
        .all(|step| step.r#type == Indirect && step.masking));
    assert!(has(masked, Indirect, Filter));
    assert!(has(masked, Indirect, Sort));
}

#[test]
fn unnest_of_a_generated_struct_can_have_inferred_empty_fields() {
    let out = analyze(&plan(
        [
            memory(0, &["a"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("struct", 0)],
                schema: schema(&["struct"]),
            },
            PlanNode::MapFunction {
                input: 1,
                function: MapFunctionKind::Unnest {
                    columns: vec!["struct".into()],
                    separator: None,
                },
                schema: schema(&["child"]),
            },
        ],
        [literal()],
    ))
    .unwrap();
    assert!(deps(&out, "child").is_empty());
    assert_eq!(out.fields["child"].confidence, Confidence::Inferred);
}

#[test]
fn materialized_dynamic_boundaries_resolve_to_the_grouping_index() {
    let out = analyze(&plan(
        [
            memory(0, &["time", "value"]),
            PlanNode::GroupBy {
                input: 0,
                maintain_order: false,
                kind: GroupKind::Keys,
                keys: vec![
                    named("time", 0),
                    named("_lower_boundary", 2),
                    named("_upper_boundary", 3),
                ],
                aggs: vec![named("sum", 4)],
                schema: schema(&["time", "_lower_boundary", "_upper_boundary", "sum"]),
            },
        ],
        [
            col("time"),
            col("value"),
            ExprNode::Function {
                options: None,
                name: "lower boundary".into(),
                args: vec![0],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Function {
                options: None,
                name: "upper boundary".into(),
                args: vec![0],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![1],
            },
        ],
    ))
    .unwrap();
    assert!(has(&deps(&out, "time")[0], Direct, Identity));
    assert_eq!(
        refs(deps(&out, "_upper_boundary")),
        [("dataframe_0", "time")]
    );
    assert!(has(
        &deps(&out, "_lower_boundary")[0],
        Direct,
        Transformation
    ));
    assert_eq!(refs(&out.dataset_lineage), [("dataframe_0", "time")]);
    assert!(has(&out.dataset_lineage[0], Indirect, GroupBy));
}

#[test]
fn deep_plan_and_expression_chains_do_not_use_the_thread_stack() {
    let depth = 2048;
    let mut graph = plan([memory(0, &["a"])], [col("a")]);
    for id in 1..depth {
        graph.nodes.insert(
            id,
            PlanNode::Slice {
                input: id - 1,
                offset: 0,
                len: Some(5),
                schema: schema(&["a"]),
            },
        );
        graph.exprs.insert(
            id,
            ExprNode::Alias {
                expr: id - 1,
                name: "a".into(),
            },
        );
    }
    graph.root = depth;
    graph.nodes.insert(
        depth,
        PlanNode::Select {
            input: depth - 1,
            exprs: vec![named("a", depth - 1)],
            schema: schema(&["a"]),
        },
    );
    let result = analyze(&graph).unwrap();
    assert_eq!(refs(deps(&result, "a")), [("dataframe_0", "a")]);
    assert!(has(&deps(&result, "a")[0], Direct, Identity));
}

#[test]
fn unpivot_keeps_opaque_struct_fallback_for_later_and_unknown_fields() {
    for order in [["a", "b", "c"], ["c", "b", "a"]] {
        let out = analyze(&plan(
            [
                memory(0, &["k", "x", "y"]),
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("a", 3), named("b", 5), named("c", 6)],
                    schema: schema(&["a", "b", "c"]),
                },
                PlanNode::MapFunction {
                    input: 1,
                    function: MapFunctionKind::Unpivot {
                        index: vec![],
                        on: order.map(str::to_owned).to_vec(),
                        variable_name: "variable".into(),
                        value_name: "value".into(),
                    },
                    schema: schema(&["variable", "value"]),
                },
                PlanNode::Select {
                    input: 2,
                    exprs: vec![named("extra", 8), named("missing", 9)],
                    schema: schema(&["extra", "missing"]),
                },
            ],
            [
                col("k"),
                col("x"),
                col("y"),
                ExprNode::Struct {
                    fields: vec![named("k", 0)],
                },
                col("x"),
                ExprNode::Cast {
                    source_dtype: None,
                    options: None,
                    expr: 4,
                    dtype: "Struct({'extra': Int64})".into(),
                },
                ExprNode::Struct {
                    fields: vec![named("extra", 2)],
                },
                col("value"),
                ExprNode::StructField {
                    expr: 7,
                    name: "extra".into(),
                },
                ExprNode::StructField {
                    expr: 7,
                    name: "missing".into(),
                },
            ],
        ))
        .unwrap();
        assert_eq!(
            refs(deps(&out, "extra")),
            [("dataframe_0", "x"), ("dataframe_0", "y")]
        );
        assert_eq!(refs(deps(&out, "missing")), [("dataframe_0", "x")]);
        assert_eq!(out.fields["extra"].confidence, Confidence::Inferred);
        assert_eq!(out.fields["missing"].confidence, Confidence::Inferred);
    }
}

#[test]
fn horizontal_padding_exposes_height_dependencies_to_null_checks() {
    let mut graph = plan(
        [
            memory(0, &["left"]),
            memory(1, &["keep", "x"]),
            PlanNode::Filter {
                input: 1,
                predicate: named("keep", 0),
                schema: schema(&["keep", "x"]),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("s", 2), named("c", 3)],
                schema: schema(&["s", "c"]),
            },
            PlanNode::HConcat {
                strict: false,
                inputs: vec![0, 3],
                schema: schema(&["left", "s", "c"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![
                    named("null", 7),
                    named("count", 8),
                    named("member", 9),
                    named("literal", 10),
                ],
                schema: schema(&["null", "count", "member", "literal"]),
            },
        ],
        [
            col("keep"),
            col("x"),
            ExprNode::Struct {
                fields: vec![named("x", 1)],
            },
            literal(),
            col("s"),
            col("c"),
            ExprNode::StructField {
                expr: 4,
                name: "x".into(),
            },
            ExprNode::Function {
                options: None,
                name: "BooleanFunction.IsNull".into(),
                args: vec![4],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![4],
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![6],
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![5],
            },
        ],
    );
    let out = analyze(&graph).unwrap();
    let padding = [
        ("dataframe_0", "*"),
        ("dataframe_1", "*"),
        ("dataframe_1", "keep"),
    ];
    for name in ["null", "count", "literal"] {
        assert_eq!(refs(deps(&out, name)), padding);
    }
    let mut member = padding.to_vec();
    member.push(("dataframe_1", "x"));
    assert_eq!(refs(deps(&out, "member")), member);

    let PlanNode::HConcat { strict, .. } = graph.nodes.get_mut(&4).unwrap() else {
        unreachable!()
    };
    *strict = true;
    let out = analyze(&graph).unwrap();
    for name in ["null", "count", "literal"] {
        assert!(deps(&out, name).is_empty());
    }
    assert_eq!(refs(deps(&out, "member")), member[1..]);
}

#[test]
fn explicit_file_source_uri_strips_query_and_fragment() {
    let mut graph = plan(
        [
            memory(0, &["x"]),
            PlanNode::Cache {
                input: 0,
                cache_id: 2,
                schema: schema(&["x"]),
            },
        ],
        [],
    );
    graph.source_tags.insert(
        2,
        SourceTag {
            name: "s".into(),
            uri: Some("file:///data/input.parquet?token=demo#v1".into()),
            namespace: None,
            destination: None,
        },
    );
    let out = analyze(&graph).unwrap();
    assert_eq!(out.inputs[0].id.namespace, "file");
    assert_eq!(refs(deps(&out, "x")), [("/data/input.parquet", "x")]);
}

#[test]
fn file_scan_delimiters_and_cached_unions_preserve_file_origins() {
    let scan = |paths: &[&str]| PlanNode::Scan {
        paths: paths.iter().map(|path| (*path).into()).collect(),
        hive_columns: vec![],
        physical_schemas: Default::default(),
        scan_type: "ipc".into(),
        schema: schema(&["value", "origin"]),
        predicate: None,
        row_index: None,
        include_file_paths: Some("origin".into()),
    };
    let paths = ["file:///a/a#1.ipc", "file:///a/a?2.ipc"];
    let expected = [("/a/a#1.ipc", "*"), ("/a/a?2.ipc", "*")];
    let out = analyze(&plan([scan(&paths)], [])).unwrap();
    assert_eq!(refs(deps(&out, "origin")), expected);
    assert_eq!(
        refs(deps(&out, "value")),
        [("/a/a#1.ipc", "value"), ("/a/a?2.ipc", "value")]
    );
    let out = analyze(&plan([scan(&[paths[0], "file:///a/a%231.ipc"])], [])).unwrap();
    assert_eq!(
        refs(deps(&out, "origin")),
        [("/a/a#1.ipc", "*"), ("/a/a%231.ipc", "*")]
    );
    let cache = |input| PlanNode::Cache {
        input,
        cache_id: input as u128,
        schema: schema(&["value", "origin"]),
    };
    let mut graph = plan(
        [
            scan(&paths[..1]),
            scan(&paths[1..]),
            cache(0),
            cache(1),
            PlanNode::Union {
                inputs: vec![2, 3],
                schema: schema(&["value", "origin"]),
            },
        ],
        [],
    );
    for inputs in [vec![2, 3], vec![2, 1], vec![2, 0]] {
        let same_file = inputs[1] == 0;
        graph.nodes.insert(
            4,
            PlanNode::Union {
                inputs,
                schema: schema(&["value", "origin"]),
            },
        );
        let out = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&out, "origin")),
            if same_file { &[][..] } else { &expected }
        );
    }
}

#[test]
fn strict_concat_reduces_each_column_over_its_own_rows() {
    for strict in [true, false] {
        let out = analyze(&plan(
            [
                memory(0, &["x"]),
                memory(1, &["keep"]),
                PlanNode::Filter {
                    input: 1,
                    predicate: named("keep", 1),
                    schema: schema(&["keep"]),
                },
                PlanNode::HConcat {
                    inputs: vec![0, 2],
                    strict,
                    schema: schema(&["x", "keep"]),
                },
                PlanNode::Select {
                    input: 3,
                    exprs: vec![named("x", 2), named("len", 3)],
                    schema: schema(&["x", "len"]),
                },
            ],
            [
                col("x"),
                col("keep"),
                ExprNode::Agg {
                    name: "null_count".into(),
                    args: vec![0],
                },
                ExprNode::Len,
            ],
        ))
        .unwrap();
        let mut expected = vec![("dataframe_0", "*"), ("dataframe_0", "x")];
        if !strict {
            expected.extend([("dataframe_1", "*"), ("dataframe_1", "keep")]);
        }
        assert_eq!(refs(deps(&out, "x")), expected);
        assert_eq!(
            refs(deps(&out, "len")),
            [
                ("dataframe_0", "*"),
                ("dataframe_1", "*"),
                ("dataframe_1", "keep")
            ]
        );
    }
}

#[test]
fn union_of_transformed_origins_compares_raw_paths() {
    for transform in [
        ExprNode::Function {
            options: None,
            name: "StringFunction.Uppercase".into(),
            args: vec![0],
            height: FunctionHeight::Elementwise,
        },
        ExprNode::Function {
            options: None,
            name: "StringFunction.Slice".into(),
            args: vec![0, 2, 2],
            height: FunctionHeight::Elementwise,
        },
        ExprNode::BinaryExpr {
            left: 0,
            op: "Operator.Plus".into(),
            right: 2,
        },
        ExprNode::Ternary {
            predicate: 2,
            truthy: 0,
            falsy: 2,
        },
    ] {
        for (right, expected) in [
            ("/a/b.ipc", vec![("/a/a.ipc", "*"), ("/a/b.ipc", "*")]),
            ("file:///a/a.ipc", vec![("/a/a.ipc", "*")]),
            ("/a/a.ipc", vec![]),
        ] {
            let scan = |path: &str| PlanNode::Scan {
                paths: vec![path.into()],
                hive_columns: vec![],
                physical_schemas: Default::default(),
                scan_type: "ipc".into(),
                schema: schema(&["value", "origin"]),
                predicate: None,
                row_index: None,
                include_file_paths: Some("origin".into()),
            };
            let select = |input| PlanNode::Select {
                input,
                exprs: vec![named("origin", 1)],
                schema: schema(&["origin"]),
            };
            let out = analyze(&plan(
                [
                    scan("/a/a.ipc"),
                    scan(right),
                    select(0),
                    select(1),
                    PlanNode::Union {
                        inputs: vec![2, 3],
                        schema: schema(&["origin"]),
                    },
                ],
                [col("origin"), transform.clone(), literal()],
            ))
            .unwrap();
            assert_eq!(refs(deps(&out, "origin")), expected);
        }
    }
}

#[test]
fn sink_target_keeps_literal_file_path_delimiters() {
    let targets = [
        (
            "file:///data/report%20final#v1?part",
            "/data/report%20final#v1?part",
        ),
        (
            "file://localhost/data/report%20final#v1?part",
            "/data/report%20final#v1?part",
        ),
        #[cfg(windows)]
        (
            "file:///C:/data/report%20final#v1",
            r"C:\data\report%20final#v1",
        ),
    ];
    for (uri, name) in targets {
        let out = analyze(&plan(
            [
                PlanNode::Scan {
                    paths: vec!["/data/a b#c.ipc".into()],
                    hive_columns: vec![],
                    physical_schemas: Default::default(),
                    scan_type: "ipc".into(),
                    schema: schema(&["x"]),
                    predicate: None,
                    row_index: None,
                    include_file_paths: None,
                },
                PlanNode::Sink {
                    input: 0,
                    partition_keys: vec![],
                    target_uri: Some(uri.into()),
                    format: Some("parquet".into()),
                    schema: schema(&["x"]),
                },
            ],
            [],
        ))
        .unwrap();
        assert_eq!(refs(deps(&out, "x")), [("/data/a b#c.ipc", "x")]);
        assert_eq!(out.output.id.namespace, "file");
        assert_eq!(out.output.id.name, name);
    }
}

#[test]
fn strict_concat_reductions_include_rows_used_by_cross_branch_filter() {
    for filtered in [false, true] {
        let out = analyze(&plan(
            [
                memory(0, &["x"]),
                memory(1, &["use", "keep"]),
                PlanNode::Filter {
                    input: 1,
                    predicate: named("keep", 0),
                    schema: schema(&["use", "keep"]),
                },
                PlanNode::HConcat {
                    inputs: vec![0, 2],
                    strict: true,
                    schema: schema(&["x", "use", "keep"]),
                },
                PlanNode::Filter {
                    input: 3,
                    predicate: named("use", 1),
                    schema: schema(&["x", "use", "keep"]),
                },
                PlanNode::Select {
                    input: if filtered { 4 } else { 3 },
                    exprs: vec![named("count", 3), named("get", 6), named("first", 8)],
                    schema: schema(&["count", "get", "first"]),
                },
            ],
            [
                col("keep"),
                col("use"),
                col("x"),
                ExprNode::Agg {
                    name: "null_count".into(),
                    args: vec![2],
                },
                literal(),
                ExprNode::Gather {
                    expr: 2,
                    idx: 4,
                    scalar: true,
                },
                ExprNode::Function {
                    options: None,
                    name: "BooleanFunction.IsNull".into(),
                    args: vec![5],
                    height: FunctionHeight::Elementwise,
                },
                ExprNode::Agg {
                    name: "first".into(),
                    args: vec![2],
                },
                ExprNode::Function {
                    options: None,
                    name: "BooleanFunction.IsNull".into(),
                    args: vec![7],
                    height: FunctionHeight::Elementwise,
                },
            ],
        ))
        .unwrap();
        let mut expected = vec![("dataframe_0", "*"), ("dataframe_0", "x")];
        if filtered {
            expected.extend([
                ("dataframe_1", "*"),
                ("dataframe_1", "keep"),
                ("dataframe_1", "use"),
            ]);
        }
        for name in ["count", "get", "first"] {
            assert_eq!(refs(deps(&out, name)), expected, "{name}, {filtered}");
        }
    }
}

#[test]
fn nested_concat_keeps_all_file_origins() {
    let files = [
        ("a", "/data/a"),
        ("b", "/data/b"),
        ("c", "/data/c"),
        ("d", "/data/d"),
    ];
    for count in [3, 4] {
        let names: Vec<_> = files[..count].iter().map(|(name, _)| *name).collect();
        let scans = files[..count].iter().map(|(name, path)| PlanNode::Scan {
            paths: vec![(*path).into()],
            hive_columns: vec![],
            physical_schemas: Default::default(),
            scan_type: "ipc".into(),
            schema: schema(&[name]),
            predicate: None,
            row_index: None,
            include_file_paths: Some((*name).into()),
        });
        let mut exprs: Vec<_> = names.iter().map(|name| col(name)).collect();
        let mut left = 0;
        for right in 1..count {
            exprs.push(ExprNode::BinaryExpr {
                left,
                op: "Operator.Plus".into(),
                right,
            });
            left = exprs.len() - 1;
        }
        let out = analyze(&PlanGraph {
            root: count + 1,
            nodes: scans
                .chain([
                    PlanNode::HConcat {
                        inputs: (0..count).collect(),
                        strict: true,
                        schema: schema(&names),
                    },
                    PlanNode::Select {
                        input: count,
                        exprs: vec![named("origin", left)],
                        schema: schema(&["origin"]),
                    },
                ])
                .enumerate()
                .collect(),
            exprs: exprs.into_iter().enumerate().collect(),
            source_tags: Default::default(),
            destination: None,
            job: None,
        })
        .unwrap();
        let expected: Vec<_> = files[..count]
            .iter()
            .map(|(_, path)| (*path, "*"))
            .collect();
        assert_eq!(refs(deps(&out, "origin")), expected);
    }
}

#[test]
fn union_resolves_file_origins_only_for_the_struct_member_that_emits_them() {
    let scan = |path: &str| PlanNode::Scan {
        paths: vec![path.into()],
        hive_columns: vec![],
        physical_schemas: Default::default(),
        scan_type: "ipc".into(),
        schema: schema(&["origin", "x"]),
        predicate: None,
        row_index: None,
        include_file_paths: Some("origin".into()),
    };
    let members = schema(&["origin", "x", "two"]);
    let struct_schema = vec![FieldSchema {
        name: "s".into(),
        dtype: "Struct".into(),
        children: members.clone(),
    }];
    let select = |input| PlanNode::Select {
        input,
        exprs: vec![named("s", 3)],
        schema: struct_schema.clone(),
    };
    let cache = |input| PlanNode::Cache {
        input,
        cache_id: input as u128,
        schema: struct_schema.clone(),
    };
    let out = analyze(&plan(
        [
            scan("/data/a"),
            scan("/data/b"),
            select(0),
            select(1),
            cache(2),
            cache(3),
            PlanNode::Union {
                inputs: vec![4, 5],
                schema: struct_schema.clone(),
            },
            PlanNode::MapFunction {
                input: 6,
                function: MapFunctionKind::Unnest {
                    columns: vec!["s".into()],
                    separator: None,
                },
                schema: members,
            },
        ],
        [
            col("origin"),
            col("x"),
            literal(),
            ExprNode::Struct {
                fields: vec![named("origin", 0), named("x", 1), named("two", 2)],
            },
        ],
    ))
    .unwrap();
    assert_eq!(
        refs(deps(&out, "origin")),
        [("/data/a", "*"), ("/data/b", "*")]
    );
    assert_eq!(refs(deps(&out, "x")), [("/data/a", "x"), ("/data/b", "x")]);
    assert!(deps(&out, "two").is_empty());
}

#[test]
fn strict_concat_window_and_filter_track_the_struct_member_branch() {
    let mut branch = schema(&["x", "k", "keep"]);
    let mut stacked = branch.clone();
    stacked.push(FieldSchema {
        name: "s".into(),
        dtype: "Struct".into(),
        children: schema(&["x", "k"]),
    });
    branch.extend(schema(&["s_x", "s_k"]));
    let mut graph = plan(
        [
            memory(0, &["x"]),
            memory(1, &["k", "keep"]),
            PlanNode::Filter {
                input: 1,
                predicate: named("keep", 0),
                schema: schema(&["k", "keep"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: schema(&["x", "k", "keep"]),
            },
            PlanNode::HStack {
                input: 3,
                exprs: vec![named("s", 3)],
                schema: stacked,
            },
            PlanNode::MapFunction {
                input: 4,
                function: MapFunctionKind::Unnest {
                    columns: vec!["s".into()],
                    separator: Some("_".into()),
                },
                schema: branch.clone(),
            },
            PlanNode::Filter {
                input: 5,
                predicate: named("s_k", 6),
                schema: branch,
            },
            PlanNode::Select {
                input: 6,
                exprs: vec![named("filtered", 4)],
                schema: schema(&["filtered"]),
            },
            PlanNode::Select {
                input: 5,
                exprs: vec![named("plain", 7), named("unnested", 8)],
                schema: schema(&["plain", "unnested"]),
            },
        ],
        [
            col("keep"),
            col("x"),
            col("k"),
            ExprNode::Struct {
                fields: vec![named("x", 1), named("k", 2)],
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![1],
            },
            literal(),
            col("s_k"),
            ExprNode::Window {
                function: 4,
                partition_by: vec![2],
                order_by: vec![],
                order_options: None,
                join_mapping: false,
                explode_mapping: false,
                rolling: false,
            },
            ExprNode::Window {
                function: 4,
                partition_by: vec![6],
                order_by: vec![],
                order_options: None,
                join_mapping: false,
                explode_mapping: false,
                rolling: false,
            },
        ],
    );
    let out = analyze(&graph).unwrap();
    for name in ["plain", "unnested"] {
        assert_eq!(
            refs(deps(&out, name)),
            [
                ("dataframe_0", "*"),
                ("dataframe_0", "x"),
                ("dataframe_1", "k"),
                ("dataframe_1", "keep")
            ]
        );
    }
    graph.root = 7;
    let out = analyze(&graph).unwrap();
    assert_eq!(
        refs(deps(&out, "filtered")),
        [
            ("dataframe_0", "*"),
            ("dataframe_0", "x"),
            ("dataframe_1", "*"),
            ("dataframe_1", "k"),
            ("dataframe_1", "keep")
        ]
    );
}

#[test]
fn strict_concat_sorts_only_activate_key_rows_for_order_or_height() {
    let agg = |name: &str, args| ExprNode::Agg {
        name: name.into(),
        args,
    };
    let out_names = [
        "count", "first", "len", "unique", "approx", "filtered", "exploded",
    ];
    let mut graph = plan(
        [
            memory(0, &["x"]),
            memory(1, &["k", "keep", "keep2", "items"]),
            PlanNode::Filter {
                input: 1,
                predicate: named("keep", 0),
                schema: schema(&["k", "keep", "keep2", "items"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: schema(&["x", "k", "keep", "keep2", "items"]),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 3,
                by: vec![named("k", 2)],
                schema: schema(&["x", "k", "keep", "keep2", "items"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![
                    named("count", 3),
                    named("first", 4),
                    named("len", 7),
                    named("unique", 8),
                    named("approx", 9),
                    named("filtered", 13),
                    named("exploded", 17),
                ],
                schema: schema(&out_names),
            },
            PlanNode::Slice {
                input: 4,
                offset: 0,
                len: Some(1),
                schema: schema(&["x", "k", "keep", "keep2", "items"]),
            },
            PlanNode::Select {
                input: 6,
                exprs: vec![named("count", 3)],
                schema: schema(&["count"]),
            },
        ],
        [
            col("keep"),
            col("x"),
            col("k"),
            agg("null_count", vec![1]),
            agg("first", vec![1]),
            ExprNode::SortBy {
                expr: 1,
                by: vec![2],
                stable: None,
            },
            ExprNode::Function {
                options: None,
                name: "unique".into(),
                args: vec![5],
                height: FunctionHeight::Changing,
            },
            agg("len", vec![6]),
            agg("n_unique", vec![5]),
            agg("approx_n_unique", vec![5]),
            col("keep2"),
            ExprNode::Filter { input: 2, by: 10 },
            ExprNode::SortBy {
                expr: 1,
                by: vec![11],
                stable: None,
            },
            agg("n_unique", vec![12]),
            col("items"),
            ExprNode::Explode {
                expr: 14,
                preserves_rows: false,
                options: None,
            },
            ExprNode::SortBy {
                expr: 1,
                by: vec![15],
                stable: None,
            },
            agg("approx_n_unique", vec![16]),
        ],
    );
    graph.root = 5;
    let out = analyze(&graph).unwrap();
    assert!(refs(deps(&out, "count"))
        .iter()
        .all(|(dataset, _)| *dataset == "dataframe_0"));
    for key in ["k", "keep"] {
        assert!(refs(deps(&out, "first")).contains(&("dataframe_1", key)));
    }
    for field in ["len", "unique", "approx"] {
        assert!(refs(deps(&out, field))
            .iter()
            .all(|(dataset, _)| *dataset == "dataframe_0"));
    }
    for (field, control) in [("filtered", "keep2"), ("exploded", "items")] {
        let deps = refs(deps(&out, field));
        for key in [control, "keep"] {
            assert!(deps.contains(&("dataframe_1", key)), "{field}: {deps:?}");
        }
    }
    graph.root = 7;
    let out = analyze(&graph).unwrap();
    for key in ["k", "keep"] {
        assert!(refs(deps(&out, "count")).contains(&("dataframe_1", key)));
    }
}

#[test]
fn union_keeps_origins_of_consumed_structs() {
    let scan = |path: &str| PlanNode::Scan {
        paths: vec![path.into()],
        hive_columns: vec![],
        physical_schemas: Default::default(),
        scan_type: "ipc".into(),
        schema: schema(&["origin"]),
        predicate: None,
        row_index: None,
        include_file_paths: Some("origin".into()),
    };
    let select = |input| PlanNode::Select {
        input,
        exprs: vec![named("json", 2), named("hash", 3), named("cast", 4)],
        schema: schema(&["json", "hash", "cast"]),
    };
    let cache = |input| PlanNode::Cache {
        input,
        cache_id: input as u128,
        schema: schema(&["json", "hash", "cast"]),
    };
    let function = |name: &str| ExprNode::Function {
        options: None,
        name: name.into(),
        args: vec![1],
        height: FunctionHeight::Elementwise,
    };
    let out = analyze(&plan(
        [
            scan("/data/a.ipc"),
            scan("/data/b.ipc"),
            select(0),
            select(1),
            cache(2),
            cache(3),
            PlanNode::Union {
                inputs: vec![4, 5],
                schema: schema(&["json", "hash", "cast"]),
            },
        ],
        [
            col("origin"),
            ExprNode::Struct {
                fields: vec![named("origin", 0)],
            },
            function("StructFunction.JsonEncode"),
            function("hash"),
            ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr: 1,
                dtype: "String".into(),
            },
        ],
    ))
    .unwrap();
    for name in ["json", "hash", "cast"] {
        assert_eq!(
            refs(deps(&out, name)),
            [("/data/a.ipc", "*"), ("/data/b.ipc", "*")],
            "{name}"
        );
    }
}

#[test]
fn strict_concat_struct_extraction_keeps_height_from_filtered_sibling() {
    let struct_schema = vec![FieldSchema {
        name: "s".into(),
        dtype: "Struct".into(),
        children: schema(&["x", "y"]),
    }];
    let count = |input, expr| PlanNode::Select {
        input,
        exprs: vec![named("count", expr)],
        schema: schema(&["count"]),
    };
    let mut graph = plan(
        [
            memory(0, &["x"]),
            memory(1, &["k", "keep"]),
            PlanNode::HConcat {
                inputs: vec![0, 1],
                strict: true,
                schema: schema(&["x", "k", "keep"]),
            },
            count(2, 6),
            PlanNode::Select {
                input: 2,
                exprs: vec![named("s", 4)],
                schema: struct_schema,
            },
            PlanNode::MapFunction {
                input: 4,
                function: MapFunctionKind::Unnest {
                    columns: vec!["s".into()],
                    separator: None,
                },
                schema: schema(&["x", "y"]),
            },
            count(5, 7),
            PlanNode::Select {
                input: 2,
                exprs: vec![named("x", 5)],
                schema: schema(&["x"]),
            },
            count(7, 11),
            count(5, 11),
        ],
        [
            col("x"),
            col("k"),
            col("keep"),
            ExprNode::Filter { input: 1, by: 2 },
            ExprNode::Struct {
                fields: vec![named("x", 0), named("y", 10)],
            },
            ExprNode::StructField {
                expr: 4,
                name: "x".into(),
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![5],
            },
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![0],
            },
            ExprNode::Struct {
                fields: vec![named("k", 3)],
            },
            ExprNode::StructField {
                expr: 8,
                name: "k".into(),
            },
            ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr: 9,
                dtype: "Int64".into(),
            },
            ExprNode::Len,
        ],
    );
    for root in [3, 6, 8, 9] {
        graph.root = root;
        let out = analyze(&graph).unwrap();
        let fields = refs(deps(&out, "count"));
        assert!(fields.contains(&("dataframe_1", "keep")), "{fields:?}");
        assert!(!fields.contains(&("dataframe_1", "k")), "{fields:?}");
    }
}

#[test]
fn strict_concat_uses_branch_order_for_cross_branch_pairing() {
    let right = schema(&["k", "key", "y", "use"]);
    let both = schema(&["x", "k", "key", "y", "use"]);
    let mut graph = plan(
        [
            memory(0, &["x"]),
            memory(1, &["k", "key", "y", "use"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("k", 0)],
                schema: right,
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: both.clone(),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("window", 4), named("dot", 7), named("local", 2)],
                schema: schema(&["window", "dot", "local"]),
            },
            PlanNode::Filter {
                input: 3,
                predicate: named("use", 8),
                schema: both.clone(),
            },
            PlanNode::Select {
                input: 5,
                exprs: vec![named("count", 2)],
                schema: schema(&["count"]),
            },
            PlanNode::GroupBy {
                input: 3,
                maintain_order: false,
                kind: GroupKind::Keys,
                keys: vec![named("key", 3)],
                aggs: vec![named("count", 2)],
                schema: schema(&["key", "count"]),
            },
        ],
        [
            col("k"),
            col("x"),
            ExprNode::Agg {
                name: "null_count".into(),
                args: vec![1],
            },
            col("key"),
            ExprNode::Window {
                function: 2,
                partition_by: vec![3],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: false,
                rolling: false,
            },
            col("y"),
            ExprNode::BinaryExpr {
                left: 1,
                op: "Operator.Multiply".into(),
                right: 5,
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![6],
            },
            col("use"),
        ],
    );
    graph.root = 4;
    let out = analyze(&graph).unwrap();
    for field in ["window", "dot"] {
        assert!(
            refs(deps(&out, field)).contains(&("dataframe_1", "k")),
            "{field}"
        );
    }
    assert_eq!(
        refs(deps(&out, "local")),
        [("dataframe_0", "*"), ("dataframe_0", "x")]
    );
    for root in [6, 7] {
        graph.root = root;
        let out = analyze(&graph).unwrap();
        assert!(
            refs(deps(&out, "count")).contains(&("dataframe_1", "k")),
            "{root}"
        );
    }
}

#[test]
fn frame_sort_keys_affect_distinct_and_positional_pairing_but_not_list_length() {
    let both = schema(&["x", "g", "k", "keep"]);
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let multiply = |right| ExprNode::BinaryExpr {
        left: 2,
        op: "Operator.Multiply".into(),
        right,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "g"]),
            memory(1, &["k", "keep"]),
            PlanNode::Filter {
                input: 1,
                predicate: named("keep", 0),
                schema: schema(&["k", "keep"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: both.clone(),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 3,
                by: vec![named("k", 1)],
                schema: both.clone(),
            },
            PlanNode::Distinct {
                input: 4,
                subset: Some(vec!["g".into()]),
                keep: Some("first".into()),
                schema: both,
            },
            PlanNode::Select {
                input: 5,
                exprs: vec![named("count", 3)],
                schema: schema(&["count"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![
                    named("weighted", 6),
                    named("scalar", 9),
                    named("packed", 10),
                    named("size", 11),
                    named("count", 13),
                    named("sum", 14),
                ],
                schema: schema(&["weighted", "scalar", "packed", "size", "count", "sum"]),
            },
        ],
        [
            col("keep"),
            col("k"),
            col("x"),
            agg("null_count", 2),
            ExprNode::Literal {
                value: "[1, 2]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(2),
                non_null: Some(true),
                all_null: false,
            },
            multiply(4),
            agg("sum", 5),
            literal(),
            multiply(7),
            agg("sum", 8),
            agg("implode", 2),
            ExprNode::Function {
                options: None,
                name: "ListFunction.Length".into(),
                args: vec![10],
                height: FunctionHeight::Elementwise,
            },
            ExprNode::SortBy {
                expr: 2,
                by: vec![1],
                stable: None,
            },
            agg("null_count", 12),
            agg("sum", 12),
        ],
    );
    let out = analyze(&graph).unwrap();
    for field in ["weighted", "packed"] {
        let fields = refs(deps(&out, field));
        for key in ["k", "keep"] {
            assert!(
                fields.contains(&("dataframe_1", key)),
                "{field}: {fields:?}"
            );
        }
    }
    for field in ["scalar", "size", "count", "sum"] {
        assert!(
            refs(deps(&out, field))
                .iter()
                .all(|(dataset, _)| *dataset == "dataframe_0"),
            "{field}: {:?}",
            refs(deps(&out, field))
        );
    }
    graph.root = 6;
    let out = analyze(&graph).unwrap();
    let fields = refs(deps(&out, "count"));
    for key in ["k", "keep"] {
        assert!(fields.contains(&("dataframe_1", key)), "{fields:?}");
    }
}

#[test]
fn strict_concat_group_and_join_keys_report_invalid_expressions() {
    let mut graph = plan(
        [
            memory(0, &["x"]),
            memory(1, &["y"]),
            PlanNode::HConcat {
                inputs: vec![0, 1],
                strict: true,
                schema: schema(&["x", "y"]),
            },
            PlanNode::GroupBy {
                input: 2,
                maintain_order: false,
                kind: GroupKind::Keys,
                keys: vec![named("x", 1)],
                aggs: vec![],
                schema: schema(&["x"]),
            },
            PlanNode::Join {
                input_left: 2,
                input_right: 0,
                left_on: vec![named("x", 1)],
                right_on: vec![named("x", 0)],
                join_type: JoinKind::Inner,
                validation: JoinValidation::Unknown,
                maintain_order: JoinOrder::None,
                suffix: "_right".into(),
                predicate: None,
                coalesce: Some(true),
                schema: schema(&["x", "y"]),
            },
        ],
        [col("x")],
    );
    for root in [3, 4] {
        graph.root = root;
        assert_eq!(analyze(&graph), Err(LineageError::MissingExpression(1)));
    }
    graph.exprs.insert(
        1,
        ExprNode::Alias {
            expr: 1,
            name: "x".into(),
        },
    );
    for root in [3, 4] {
        graph.root = root;
        assert_eq!(analyze(&graph), Err(LineageError::ExpressionCycle(1)));
    }
}

#[test]
fn branch_alignment_survives_union_horizontal_extend_and_joins() {
    let right = schema(&["y", "k"]);
    let both = schema(&["x", "y", "k"]);
    let join = |join_type| PlanNode::Join {
        input_left: 3,
        input_right: 4,
        left_on: vec![named("y", 2)],
        right_on: vec![named("y", 2)],
        join_type,
        validation: JoinValidation::default(),
        maintain_order: JoinOrder::None,
        suffix: "_right".into(),
        predicate: None,
        coalesce: None,
        schema: both.clone(),
    };
    for downstream in [
        PlanNode::Union {
            inputs: vec![3, 3],
            schema: both.clone(),
        },
        PlanNode::HConcat {
            inputs: vec![3, 5],
            strict: false,
            schema: schema(&["x", "y", "k", "z"]),
        },
        join(JoinKind::Semi),
        join(JoinKind::Anti),
        join(JoinKind::Inner),
    ] {
        let joined = matches!(&downstream, PlanNode::Join { .. });
        let out = analyze(&plan(
            [
                memory(0, &["x"]),
                memory(1, &["y", "k"]),
                PlanNode::Sort {
                    nulls_last: Some(false),
                    input: 1,
                    by: vec![named("k", 0)],
                    schema: right.clone(),
                },
                PlanNode::HConcat {
                    inputs: vec![0, 2],
                    strict: true,
                    schema: both.clone(),
                },
                memory(4, &["y"]),
                memory(5, &["z"]),
                downstream,
                PlanNode::Select {
                    input: 6,
                    exprs: vec![named("out", if joined { 4 } else { 5 }), named("local", 4)],
                    schema: schema(&["out", "local"]),
                },
            ],
            [
                col("k"),
                col("x"),
                col("y"),
                ExprNode::BinaryExpr {
                    left: 1,
                    op: "Operator.Multiply".into(),
                    right: 2,
                },
                ExprNode::Agg {
                    name: "sum".into(),
                    args: vec![1],
                },
                ExprNode::Agg {
                    name: "sum".into(),
                    args: vec![3],
                },
            ],
        ))
        .unwrap();
        assert!(refs(deps(&out, "out")).contains(&("dataframe_1", "k")));
        assert_eq!(
            refs(deps(&out, "local")).contains(&("dataframe_1", "k")),
            joined
        );
    }
}

#[test]
fn sorted_frame_position_epochs_and_join_window_list_order() {
    let schema_in = schema(&["x", "g", "k"]);
    let agg = |expr| ExprNode::Agg {
        name: "sum".into(),
        args: vec![expr],
    };
    let multiply = |right| ExprNode::BinaryExpr {
        left: 0,
        op: "Operator.Multiply".into(),
        right,
    };
    let list = |name: &str| ExprNode::Function {
        options: None,
        name: format!("ListFunction.{name}"),
        args: vec![10],
        height: FunctionHeight::Elementwise,
    };
    let mut graph = plan(
        [
            memory(0, &["x", "g"]),
            memory(1, &["k"]),
            PlanNode::HConcat {
                inputs: vec![0, 1],
                strict: true,
                schema: schema_in.clone(),
            },
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 2,
                by: vec![named("k", 2)],
                schema: schema_in.clone(),
            },
            PlanNode::HStack {
                input: 3,
                exprs: vec![named("w", 3)],
                schema: schema(&["x", "g", "k", "w"]),
            },
            PlanNode::MapFunction {
                input: 4,
                function: MapFunctionKind::RowIndex {
                    name: "index".into(),
                    offset: 0,
                },
                schema: schema(&["x", "g", "k", "w", "index"]),
            },
            PlanNode::Filter {
                input: 3,
                predicate: named("mask", 3),
                schema: schema_in.clone(),
            },
            PlanNode::Distinct {
                input: 3,
                keep: Some("first".into()),
                subset: Some(vec!["g".into()]),
                schema: schema_in,
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("g"),
            col("k"),
            ExprNode::Literal {
                value: "[true, false]".into(),
                dtype: "Boolean".into(),
                is_series: true,
                known_len: Some(2),
                non_null: Some(true),
                all_null: false,
            },
            col("w"),
            col("index"),
            multiply(4),
            multiply(5),
            agg(6),
            agg(7),
            ExprNode::Window {
                function: 0,
                partition_by: vec![1],
                order_by: vec![],
                order_options: None,
                explode_mapping: false,
                join_mapping: true,
                rolling: false,
            },
            list("Get"),
            list("Length"),
            agg(0),
            ExprNode::Len,
            list("Sum"),
        ],
    );
    for (input, expr, depends_on_k) in [
        (5, 4, false),
        (5, 5, false),
        (5, 8, true),
        (5, 9, true),
        (3, 11, true),
        (3, 12, false),
        (6, 13, true),
        (7, 14, false),
        (6, 14, false),
        (3, 15, false),
    ] {
        graph.nodes.insert(
            8,
            PlanNode::Select {
                input,
                exprs: vec![named("out", expr)],
                schema: schema(&["out"]),
            },
        );
        let out = analyze(&graph).unwrap();
        assert_eq!(
            refs(deps(&out, "out")).contains(&("dataframe_1", "k")),
            depends_on_k,
            "input {input}, expr {expr}: {:?}",
            refs(deps(&out, "out"))
        );
    }
}

#[test]
fn position_epochs_survive_union_and_do_not_change_standalone_counts() {
    let index = |input, name: &str, fields: &[&str]| PlanNode::MapFunction {
        input,
        function: MapFunctionKind::RowIndex {
            name: name.into(),
            offset: 0,
        },
        schema: schema(fields),
    };
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let mul = |left, right| ExprNode::BinaryExpr {
        left,
        right,
        op: "Operator.Multiply".into(),
    };
    let mut graph = plan(
        [
            memory(0, &["x", "k"]),
            index(0, "i", &["x", "k", "i"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("k", 1)],
                schema: schema(&["x", "k", "i"]),
            },
            index(2, "j", &["x", "k", "i", "j"]),
            PlanNode::Filter {
                input: 3,
                predicate: named("x", 0),
                schema: schema(&["x", "k", "i", "j"]),
            },
            PlanNode::Distinct {
                input: 3,
                subset: Some(vec!["j".into()]),
                keep: Some("first".into()),
                schema: schema(&["x", "k", "i", "j"]),
            },
            PlanNode::HStack {
                input: 2,
                exprs: vec![named("w", 8)],
                schema: schema(&["x", "k", "i", "w"]),
            },
            memory(1, &["x", "w"]),
            PlanNode::Union {
                inputs: vec![6, 7],
                schema: schema(&["x", "w"]),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("k"),
            col("i"),
            col("j"),
            mul(2, 3),
            agg("sum", 4),
            agg("sum", 3),
            agg("n_unique", 3),
            ExprNode::Literal {
                value: "[1, 4]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(2),
                non_null: Some(true),
                all_null: false,
            },
            col("w"),
            mul(0, 9),
            agg("sum", 10),
            agg("sum", 0),
            agg("sum", 9),
            ExprNode::Len,
        ],
    );
    for (input, expr, expected) in [
        (3, 5, vec![("dataframe_0", "*"), ("dataframe_0", "k")]),
        (3, 7, vec![("dataframe_0", "*")]),
        (
            4,
            6,
            vec![
                ("dataframe_0", "*"),
                ("dataframe_0", "k"),
                ("dataframe_0", "x"),
            ],
        ),
        (5, 14, vec![("dataframe_0", "*")]),
        (
            8,
            11,
            vec![
                ("dataframe_0", "k"),
                ("dataframe_0", "x"),
                ("dataframe_1", "w"),
                ("dataframe_1", "x"),
            ],
        ),
        (8, 12, vec![("dataframe_0", "x"), ("dataframe_1", "x")]),
        (8, 13, vec![("dataframe_1", "w")]),
    ] {
        graph.nodes.insert(
            9,
            PlanNode::Select {
                input,
                exprs: vec![named("out", expr)],
                schema: schema(&["out"]),
            },
        );
        assert_eq!(
            refs(deps(&analyze(&graph).unwrap(), "out")),
            expected,
            "input {input}, expr {expr}"
        );
    }
}

#[test]
fn joins_and_successive_sorts_preserve_positional_alignment() {
    let fields = ["x", "y", "k"];
    let weighted = ["x", "y", "k", "w"];
    let indexed = ["x", "y", "k", "i", "w"];
    let sort = |input, name, expr, fields: &[&str]| PlanNode::Sort {
        nulls_last: Some(false),
        input,
        by: vec![named(name, expr)],
        schema: schema(fields),
    };
    let join =
        |input_left, input_right, left_on, right_on, join_type, fields: &[&str]| PlanNode::Join {
            input_left,
            input_right,
            left_on,
            right_on,
            join_type,
            validation: JoinValidation::ManyToMany,
            maintain_order: JoinOrder::None,
            suffix: "_right".into(),
            predicate: None,
            coalesce: None,
            schema: schema(fields),
        };
    let agg = |name: &str, arg| ExprNode::Agg {
        name: name.into(),
        args: vec![arg],
    };
    let mul = |left, right| ExprNode::BinaryExpr {
        left,
        right,
        op: "Multiply".into(),
    };
    let mut graph = plan(
        [
            memory(0, &fields),
            sort(0, "k", 2, &fields),
            PlanNode::HStack {
                input: 1,
                exprs: vec![named("w", 3)],
                schema: schema(&weighted),
            },
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::RowIndex {
                    name: "i".into(),
                    offset: 0,
                },
                schema: schema(&indexed),
            },
            sort(3, "y", 1, &indexed),
            memory(1, &["x", "w"]),
            join(
                2,
                5,
                vec![],
                vec![],
                JoinKind::Cross,
                &["x", "y", "k", "w", "x_right", "w_right"],
            ),
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("a", 10)],
                schema: schema(&["x", "y", "k", "a"]),
            },
            join(
                5,
                7,
                vec![],
                vec![],
                JoinKind::Cross,
                &["x", "w", "x_right", "y", "k", "a"],
            ),
            join(5, 2, vec![], vec![], JoinKind::Semi, &["x", "w"]),
            PlanNode::Select {
                input: 4,
                exprs: vec![],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            ExprNode::Literal {
                value: "[1, 4]".into(),
                dtype: "Int64".into(),
                is_series: true,
                known_len: Some(2),
                non_null: Some(true),
                all_null: false,
            },
            col("w"),
            col("i"),
            agg("first", 4),
            agg("first", 5),
            mul(0, 4),
            agg("sum", 8),
            ExprNode::SortBy {
                expr: 0,
                by: vec![2],
                stable: None,
            },
            mul(12, 1),
            col("a"),
            agg("sum", 11),
            ExprNode::Len,
        ],
    );
    let select = |input, expr| PlanNode::Select {
        input,
        exprs: vec![named("out", expr)],
        schema: schema(&["out"]),
    };
    for (input, expr, expected) in [
        (4, 6, vec![("dataframe_0", "k"), ("dataframe_0", "y")]),
        (4, 7, vec![("dataframe_0", "k"), ("dataframe_0", "y")]),
        (
            6,
            9,
            vec![
                ("dataframe_0", "k"),
                ("dataframe_0", "x"),
                ("dataframe_1", "*"),
            ],
        ),
        (
            8,
            13,
            vec![
                ("dataframe_0", "k"),
                ("dataframe_0", "x"),
                ("dataframe_0", "y"),
                ("dataframe_1", "*"),
            ],
        ),
    ] {
        graph.nodes.insert(10, select(input, expr));
        assert_eq!(refs(deps(&analyze(&graph).unwrap(), "out")), expected);
    }
    graph.nodes.insert(10, select(9, 14));
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        for composite in [false, true] {
            let mut on = vec![named("x", 0)];
            if composite {
                on.push(named("w", 4));
            }
            graph
                .nodes
                .insert(9, join(5, 2, on.clone(), on, kind.clone(), &["x", "w"]));
            let out = analyze(&graph).unwrap();
            let refs = refs(deps(&out, "out"));
            assert!(refs.contains(&("dataframe_0", "x")));
            assert_eq!(refs.contains(&("dataframe_0", "k")), composite);
        }
    }
    graph.nodes.insert(
        9,
        PlanNode::MapFunction {
            input: 4,
            function: MapFunctionKind::RowIndex {
                name: "j".into(),
                offset: 0,
            },
            schema: schema(&["x", "y", "k", "i", "w", "j"]),
        },
    );
    graph
        .exprs
        .extend([(15, col("j")), (16, mul(5, 15)), (17, agg("sum", 16))]);
    graph.nodes.insert(10, select(9, 17));
    assert_eq!(
        refs(deps(&analyze(&graph).unwrap(), "out")),
        [("dataframe_0", "k"), ("dataframe_0", "y")],
    );
}

#[test]
fn nested_list_positions_and_window_order_use_their_sort_keys() {
    let mut graph = plan(
        [
            memory(0, &["x", "g", "k"]),
            memory(1, &["w", "s"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("s", 4)],
                schema: schema(&["w", "s"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: schema(&["x", "g", "k", "w", "s"]),
            },
            PlanNode::HStack {
                input: 0,
                exprs: vec![named("items", 5)],
                schema: schema(&["x", "g", "k", "items"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![],
                schema: schema(&["out"]),
            },
        ],
        {
            let window = |function, order_by, join_mapping| ExprNode::Window {
                function,
                partition_by: vec![1],
                order_by,
                order_options: None,
                explode_mapping: false,
                join_mapping,
                rolling: false,
            };
            let list_func = |name, args| ExprNode::Function {
                options: None,
                name: format!("ListFunction.{name}"),
                args,
                height: FunctionHeight::Elementwise,
            };
            [
                col("x"),
                col("g"),
                col("k"),
                col("w"),
                col("s"),
                window(0, vec![2], true),
                col("items"),
                window(6, vec![], true),
                list_func("Get", vec![7]),
                list_func("Get", vec![8]),
                list_func("Length", vec![7]),
                ExprNode::Sort {
                    expr: 0,
                    descending: false,
                    nulls_last: Some(false),
                },
                window(11, vec![3], false),
                list_func("Length", vec![8]),
            ]
        },
    );
    for (input, expr, key, expected) in [
        (4, 9, ("dataframe_0", "k"), true),
        (4, 10, ("dataframe_0", "k"), false),
        (4, 13, ("dataframe_0", "k"), false),
        (3, 12, ("dataframe_1", "s"), true),
    ] {
        graph.nodes.insert(
            5,
            PlanNode::Select {
                input,
                exprs: vec![named("out", expr)],
                schema: schema(&["out"]),
            },
        );
        assert_eq!(
            refs(deps(&analyze(&graph).unwrap(), "out")).contains(&key),
            expected
        );
    }
}

#[test]
fn composite_group_counts_track_alignment_between_branches() {
    let fields = &["g", "h", "s"];
    let mut graph = plan(
        [
            memory(0, &["g"]),
            memory(1, &["h", "s"]),
            PlanNode::Sort {
                nulls_last: Some(false),
                input: 1,
                by: vec![named("s", 2)],
                schema: schema(&["h", "s"]),
            },
            PlanNode::HConcat {
                inputs: vec![0, 2],
                strict: true,
                schema: schema(fields),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![named("n", 4)],
                schema: schema(&["n"]),
            },
            PlanNode::Select {
                input: 4,
                exprs: vec![named("out", 3)],
                schema: schema(&["out"]),
            },
        ],
        [col("g"), col("h"), col("s"), ExprNode::Len],
    );
    for composite in [true, false] {
        let (names, exprs) = if composite {
            (vec!["g", "h"], vec![0, 1])
        } else {
            (vec!["g"], vec![0])
        };
        graph.exprs.insert(
            4,
            ExprNode::Window {
                function: 3,
                partition_by: exprs.clone(),
                order_by: vec![0],
                order_options: None,
                explode_mapping: true,
                join_mapping: false,
                rolling: false,
            },
        );
        for node in [
            PlanNode::Select {
                input: 3,
                exprs: vec![named("n", 4)],
                schema: schema(&["n"]),
            },
            PlanNode::GroupBy {
                input: 3,
                maintain_order: false,
                kind: GroupKind::default(),
                keys: names
                    .iter()
                    .zip(exprs)
                    .map(|(name, id)| named(name, id))
                    .collect(),
                aggs: vec![],
                schema: schema(&names),
            },
            PlanNode::Distinct {
                input: 3,
                subset: Some(names.iter().map(|name| (*name).into()).collect()),
                keep: None,
                schema: schema(fields),
            },
        ] {
            graph.nodes.insert(4, node);
            let result = analyze(&graph).unwrap();
            let fields = refs(deps(&result, "out"));
            assert!(fields.contains(&("dataframe_0", "g")));
            assert_eq!(fields.contains(&("dataframe_1", "h")), composite);
            assert_eq!(fields.contains(&("dataframe_1", "s")), composite);
        }
    }
}

#[test]
fn composite_key_counts_only_observe_different_permutations() {
    let keys = &["a", "b"];
    let sort = |expr| ExprNode::SortBy {
        expr,
        by: vec![2],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("a", 3), named("b", 4)],
                schema: schema(keys),
            },
            PlanNode::Distinct {
                input: 1,
                subset: None,
                keep: None,
                schema: schema(keys),
            },
            PlanNode::Select {
                input: 2,
                exprs: vec![named("out", 7)],
                schema: schema(&["out"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            sort(0),
            sort(1),
            col("a"),
            col("b"),
            ExprNode::Len,
            ExprNode::Window {
                function: 7,
                partition_by: vec![5, 6],
                order_by: vec![],
                order_options: None,
                explode_mapping: true,
                join_mapping: false,
                rolling: false,
            },
            col("n"),
            ExprNode::Agg {
                name: "first".into(),
                args: vec![9],
            },
            ExprNode::Agg {
                name: "sum".into(),
                args: vec![9],
            },
        ],
    );
    for operator in [
        graph.nodes[&2].clone(),
        PlanNode::GroupBy {
            input: 1,
            maintain_order: true,
            kind: GroupKind::default(),
            keys: vec![named("a", 5), named("b", 6)],
            aggs: vec![named("n", 7)],
            schema: schema(&["a", "b", "n"]),
        },
        PlanNode::Select {
            input: 1,
            exprs: vec![named("n", 8)],
            schema: schema(&["n"]),
        },
    ] {
        graph.nodes.insert(2, operator);
        for shared in [false, true] {
            graph
                .exprs
                .insert(4, if shared { sort(1) } else { col("y") });
            let result = analyze(&graph).unwrap();
            let fields = refs(deps(&result, "out"));
            assert!(fields.contains(&("dataframe_0", "x")));
            assert!(fields.contains(&("dataframe_0", "y")));
            assert_eq!(
                fields.contains(&("dataframe_0", "k")),
                !shared,
                "{:?}",
                graph.nodes[&2]
            );
        }
        if !matches!(graph.nodes[&2], PlanNode::Distinct { .. }) {
            let count = graph.nodes[&3].clone();
            graph.nodes.insert(
                3,
                PlanNode::Select {
                    input: 2,
                    exprs: vec![named("first", 10), named("sum", 11)],
                    schema: schema(&["first", "sum"]),
                },
            );
            let result = analyze(&graph).unwrap();
            assert!(refs(deps(&result, "first")).contains(&("dataframe_0", "k")));
            assert!(!refs(deps(&result, "sum")).contains(&("dataframe_0", "k")));
            graph.nodes.insert(3, count);
        }
    }
}

#[test]
fn grouped_sizes_keep_key_permutation_for_positional_consumers() {
    let sort_by = |expr| ExprNode::SortBy {
        expr,
        by: vec![2],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let agg = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    let mut graph = plan(
        [
            memory(0, &["x", "y", "k"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("a", 3), named("b", 4)],
                schema: schema(&["a", "b"]),
            },
            PlanNode::GroupBy {
                input: 1,
                kind: GroupKind::Keys,
                maintain_order: true,
                keys: vec![named("a", 5), named("b", 6)],
                aggs: vec![named("n", 7)],
                schema: schema(&["a", "b", "n"]),
            },
            PlanNode::MapFunction {
                input: 2,
                function: MapFunctionKind::RowIndex {
                    name: "i".into(),
                    offset: 0,
                },
                schema: schema(&["n", "i"]),
            },
            PlanNode::Select {
                input: 3,
                exprs: vec![
                    named("weighted", 12),
                    named("first", 11),
                    named("total", 13),
                    named("count", 7),
                    named("index", 9),
                ],
                schema: schema(&["weighted", "first", "total", "count", "index"]),
            },
        ],
        [
            col("x"),
            col("y"),
            col("k"),
            sort_by(0),
            sort_by(1),
            col("a"),
            col("b"),
            ExprNode::Len,
            col("n"),
            col("i"),
            ExprNode::BinaryExpr {
                left: 8,
                right: 9,
                op: "Operator.Multiply".into(),
            },
            agg("first", 8),
            agg("sum", 10),
            agg("sum", 8),
        ],
    );
    for mapping in ["group", "explode", "group_to_rows", "join"] {
        if mapping != "group" {
            graph.nodes.insert(
                2,
                PlanNode::Select {
                    input: 1,
                    exprs: vec![named("n", 14)],
                    schema: schema(&["n"]),
                },
            );
            graph.exprs.insert(
                14,
                ExprNode::Window {
                    function: 7,
                    partition_by: vec![5, 6],
                    order_by: vec![],
                    order_options: None,
                    explode_mapping: mapping == "explode",
                    join_mapping: mapping == "join",
                    rolling: false,
                },
            );
        }
        let result = analyze(&graph).unwrap();
        for name in ["weighted", "first", "count", "total", "index"] {
            assert_eq!(
                refs(deps(&result, name)).contains(&("dataframe_0", "k")),
                matches!(name, "weighted" | "first"),
                "{mapping} {name}"
            );
        }
    }
}

#[test]
fn validated_outer_join_preserves_payload_on_the_unique_match_side() {
    let sorted_key = |expr, key| ExprNode::SortBy {
        expr,
        by: vec![key],
        stable: Some(StableSortOptions {
            descending: vec![false],
            nulls_last: vec![false],
        }),
    };
    let agg = |name: &str, expr| ExprNode::Agg {
        name: name.into(),
        args: vec![expr],
    };
    for (kind, validation, order, preserved, matched, dataset, payload, matched_key) in [
        (
            JoinKind::Left,
            JoinValidation::ManyToOne,
            JoinOrder::Left,
            3,
            9,
            "dataframe_0",
            "p",
            ("dataframe_1", "j"),
        ),
        (
            JoinKind::Left,
            JoinValidation::OneToOne,
            JoinOrder::Left,
            3,
            9,
            "dataframe_0",
            "p",
            ("dataframe_1", "j"),
        ),
        (
            JoinKind::Right,
            JoinValidation::OneToMany,
            JoinOrder::Right,
            9,
            3,
            "dataframe_1",
            "z",
            ("dataframe_0", "k"),
        ),
        (
            JoinKind::Right,
            JoinValidation::OneToOne,
            JoinOrder::Right,
            9,
            3,
            "dataframe_1",
            "z",
            ("dataframe_0", "k"),
        ),
    ] {
        let result = analyze(&plan(
            [
                memory(0, &["a", "b", "k", "p"]),
                memory(1, &["c", "d", "j", "z"]),
                PlanNode::Select {
                    input: 0,
                    exprs: vec![named("a", 4), named("b", 5), named("p", 3)],
                    schema: schema(&["a", "b", "p"]),
                },
                PlanNode::Select {
                    input: 1,
                    exprs: vec![named("c", 10), named("d", 11), named("z", 9)],
                    schema: schema(&["c", "d", "z"]),
                },
                PlanNode::Join {
                    input_left: 2,
                    input_right: 3,
                    left_on: vec![named("a", 0), named("b", 1)],
                    right_on: vec![named("c", 6), named("d", 7)],
                    join_type: kind,
                    validation,
                    maintain_order: order,
                    suffix: "_right".into(),
                    predicate: None,
                    coalesce: Some(false),
                    schema: schema(&["a", "b", "p", "c", "d", "z"]),
                },
                PlanNode::Select {
                    input: 4,
                    exprs: vec![
                        named("sum", 12),
                        named("len", 13),
                        named("first", 14),
                        named("matched", 15),
                        named("weighted", 17),
                    ],
                    schema: schema(&["sum", "len", "first", "matched", "weighted"]),
                },
            ],
            [
                col("a"),
                col("b"),
                col("k"),
                col("p"),
                sorted_key(0, 2),
                sorted_key(1, 2),
                col("c"),
                col("d"),
                col("j"),
                col("z"),
                sorted_key(6, 8),
                sorted_key(7, 8),
                agg("sum", preserved),
                agg("len", preserved),
                agg("first", preserved),
                agg("sum", matched),
                ExprNode::BinaryExpr {
                    left: 3,
                    right: 9,
                    op: "Operator.Multiply".into(),
                },
                agg("sum", 16),
            ],
        ))
        .unwrap();
        assert_eq!(refs(deps(&result, "sum")), [(dataset, payload)]);
        assert_eq!(refs(deps(&result, "len")), [(dataset, "*")]);
        assert_eq!(refs(deps(&result, "first")), [(dataset, payload)]);
        assert!(refs(deps(&result, "matched")).contains(&matched_key));
        if order == JoinOrder::Left {
            let weighted = refs(deps(&result, "weighted"));
            for dependency in [("dataframe_0", "k"), ("dataframe_1", "j")] {
                assert!(weighted.contains(&dependency), "{weighted:?}");
            }
        }
    }
}

#[test]
fn hive_values_are_path_derived_even_in_files_with_physical_keys() {
    let paths = vec!["s3://b/a".to_string(), "s3://b/b".to_string()];
    let mut physical = schema(&["year", "x", "price"]);
    physical[0].dtype = "String".into();
    let out = analyze(&plan(
        [PlanNode::Scan {
            physical_schemas: [
                (paths[0].clone(), physical.clone()),
                (paths[1].clone(), schema(&["x"])),
            ]
            .into(),
            paths,
            hive_columns: vec!["year".into()],
            scan_type: "parquet".into(),
            schema: schema(&["x", "year", "price"]),
            predicate: None,
            row_index: None,
            include_file_paths: None,
        }],
        [],
    ))
    .unwrap();
    assert_eq!(refs(deps(&out, "price")), [("a", "price")]);
    assert_eq!(out.inputs[0].schema, physical);
    assert_eq!(out.inputs[1].schema, schema(&["x"]));
    assert_eq!(refs(deps(&out, "year")), [("a", "*"), ("b", "*")]);
}
