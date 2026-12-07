use chrono::DateTime;
use serde_json::json;
use url::Url;
use uuid::Uuid;

use crate::analyze;
use crate::export::{to_dot, to_json, to_markdown};
use crate::openlineage::*;
use crate::uri::parse_dataset_uri;

use super::*;

fn uri(raw: &str, namespace: &str, name: &str) {
    let actual = parse_dataset_uri(Some(raw), "fallback", None);
    assert_eq!(
        (actual.namespace.as_str(), actual.name.as_str()),
        (namespace, name),
        "{raw}"
    );
}

#[test]
fn object_storage_preserves_keys_and_azure_container() {
    uri(
        "s3://bucket/a/../b.parquet?token=ignored",
        "s3://bucket",
        "a/../b.parquet",
    );
    uri("gs://lake/a%20b.parquet", "gs://lake", "a%20b.parquet");
    uri(
        "abfs://container@acct.dfs.core.windows.net/part/data",
        "abfs://container@acct.dfs.core.windows.net",
        "part/data",
    );
    uri(
        "abfss://container@acct.dfs.core.windows.net/part/data",
        "abfss://container@acct.dfs.core.windows.net",
        "part/data",
    );
}

#[test]
fn on_disk_and_distributed_files_keep_paths() {
    uri("/a/b.parquet", "file", "/a/b.parquet");
    uri("file:///a/b%20space.parquet", "file", "/a/b space.parquet");
    uri(
        "file:///data/input.parquet?token=demo#v1",
        "file",
        "/data/input.parquet",
    );
    uri("a/b.parquet", "file", "a/b.parquet");
    uri("file://server/a/b.parquet", "file://server", "/a/b.parquet");
    uri(
        "hdfs://server:9000/a/b.parquet",
        "hdfs://server:9000",
        "/a/b.parquet",
    );
}

#[test]
fn database_uris_normalize_tables_ports_and_credentials() {
    uri(
        "postgres://user:secret@host/db.schema.table",
        "postgres://host:5432",
        "db.schema.table",
    );
    uri(
        "postgresql://host:5435/db/schema/table",
        "postgres://host:5435",
        "db.schema.table",
    );
    uri("mysql://host/db/table", "mysql://host:3306", "db.table");
    uri(
        "snowflake://org-account/db/schema/table",
        "snowflake://org-account",
        "db.schema.table",
    );
    uri(
        "bigquery://project/dataset/table",
        "bigquery",
        "project.dataset.table",
    );
    uri(
        "bigquery://project.dataset.table",
        "bigquery",
        "project.dataset.table",
    );
    uri(
        "bigquery:///project/dataset/table",
        "bigquery",
        "project.dataset.table",
    );
}

#[test]
fn http_memory_and_explicit_namespaces() {
    uri(
        "https://u:p@example.com:8443/report.csv?key=value#section",
        "https://example.com:8443",
        "report.csv",
    );
    uri(
        "http://example.com:80/report.csv",
        "http://example.com",
        "report.csv",
    );
    let id = parse_dataset_uri(None, "dataframe_17", None);
    assert_eq!(id.namespace, "polars://memory");
    assert_eq!(id.name, "dataframe_17");
    let id = parse_dataset_uri(Some("s3://source"), "fallback", Some("configured"));
    assert_eq!(id.namespace, "configured");
    assert_eq!(id.name, "fallback");
}

fn example() -> LineageResult {
    let mut nested = schema(&["payload", "z"]);
    nested[0].dtype = "Struct".into();
    nested[0].children = schema(&["nested", "second"]);
    nested[0].children[0].children = schema(&["deep"]);
    analyze(&plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 5,
                schema: nested.clone(),
                projection: None,
                selection: None,
            },
            PlanNode::Filter {
                input: 0,
                predicate: named("z", 0),
                schema: nested.clone(),
            },
            PlanNode::DataFrameScan {
                scan_id: 1,
                schema: nested.clone(),
                projection: None,
                selection: None,
            },
            PlanNode::Union {
                inputs: vec![1, 2],
                schema: nested,
            },
        ],
        [col("z")],
    ))
    .unwrap()
}

#[test]
fn run_event_uses_options_and_correct_schema_urls() {
    let result = example();
    let options = OpenLineageOptions {
        event_type: EventType::Start,
        event_time: DateTime::parse_from_rfc3339("2026-12-07T00:00:00.123+00:00")
            .unwrap()
            .to_utc(),
        run_id: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap(),
        producer: Url::parse("https://example.org/lineage").unwrap(),
        job_namespace: Some("schedule".into()),
        job_name: Some("extract".into()),
    };
    let event = to_run_event(&result, &options);
    assert_eq!(event, to_run_event(&result, &options));
    assert_eq!(event["schemaURL"], RUN_EVENT_SCHEMA);
    assert_eq!(event["eventType"], "START");
    assert_eq!(event["eventTime"], "2026-12-07T00:00:00.123Z");
    assert_eq!(event["run"]["runId"], options.run_id.to_string());
    assert_eq!(
        event["job"],
        json!({ "namespace": "schedule", "name": "extract" })
    );
    assert_eq!(event["producer"], options.producer.as_str());
    assert_eq!(event["inputs"][0]["name"], "dataframe_1");
    assert_eq!(event["inputs"][1]["name"], "dataframe_5");
    assert_eq!(event["outputs"][0]["namespace"], "polars://memory");
    assert_eq!(
        event["outputs"][0]["facets"]["columnLineage"]["_schemaURL"],
        COLUMN_LINEAGE_FACET_SCHEMA
    );
    assert!(event["inputs"][0]["facets"].get("columnLineage").is_none());
}

#[test]
fn openlineage_schema_facets_preserve_nested_ordinals() {
    let event = to_run_event(&example(), &OpenLineageOptions::default());
    for dataset in [&event["inputs"][0], &event["outputs"][0]] {
        let facet = &dataset["facets"]["schema"];
        assert_eq!(facet["_schemaURL"], SCHEMA_FACET_SCHEMA);
        assert_eq!(facet["_producer"], event["producer"]);
        assert_eq!(facet["fields"][0]["ordinal_position"], 1);
        assert_eq!(facet["fields"][1]["ordinal_position"], 2);
        assert_eq!(facet["fields"][0]["fields"][1]["ordinal_position"], 2);
        assert_eq!(facet["fields"][0]["fields"][0]["fields"][0]["name"], "deep");
        assert!(facet["fields"][1].get("fields").is_none());
    }
}

#[test]
fn standalone_column_facet_has_flat_input_fields_and_optional_dataset_effects() {
    let result = example();
    let mut facet = to_column_lineage_facet(&result, "https://example.org/lineage");
    assert_eq!(facet["_producer"], "https://example.org/lineage");
    assert_eq!(facet["_schemaURL"], COLUMN_LINEAGE_FACET_SCHEMA);
    assert_eq!(
        facet["fields"]["payload"]["inputFields"][0],
        json!({
            "namespace": "polars://memory", "name": "dataframe_1", "field": "payload",
            "transformations": [{ "type": "DIRECT", "subtype": "IDENTITY", "description": "identity", "masking": false }]
        })
    );
    assert_eq!(
        facet["dataset"][0]["transformations"][0]["subtype"],
        "FILTER"
    );
    let result = analyze(&plan(
        [
            memory(0, &["x"]),
            PlanNode::Select {
                input: 0,
                exprs: vec![named("constant", 0)],
                schema: schema(&["constant"]),
            },
        ],
        [literal()],
    ))
    .unwrap();
    facet = to_column_lineage_facet(&result, "https://example.org/lineage");
    assert_eq!(facet["fields"]["constant"]["inputFields"], json!([]));
    assert!(facet.get("dataset").is_none());
}

#[test]
fn exports_are_deterministic_and_show_dataset_effects() {
    let result = example();
    let mut reordered = result.clone();
    reordered.inputs.reverse();
    for field in reordered.fields.values_mut() {
        field.input_fields.reverse();
    }
    let json = to_json(&result);
    assert_eq!(json, to_json(&reordered));
    assert_eq!(
        serde_json::from_str::<LineageResult>(&json).unwrap(),
        result
    );
    let markdown = to_markdown(&result);
    assert_eq!(markdown, to_markdown(&reordered));
    assert!(markdown.contains("flowchart LR"));
    assert!(markdown.contains("## Output Column Lineage"));
    assert!(markdown.contains("## Dataset-Level Indirect Lineage"));
    assert!(markdown.contains("INDIRECT / FILTER"));
    let dot = to_dot(&result);
    assert_eq!(dot, to_dot(&reordered));
    assert!(dot.starts_with("digraph lineage {"));
    assert!(dot.contains("input0 -> output;"));
    let options = OpenLineageOptions::default();
    assert_eq!(
        to_run_event(&result, &options),
        to_run_event(&reordered, &options)
    );
    assert_eq!(options.run_id.get_version_num(), 4);
}

#[test]
fn exporters_escape_identifiers_for_their_output_formats() {
    let mut result = example();
    result.output.id.name = "a][\"|<test>\nline\\end".into();
    let markdown = to_markdown(&result);
    assert!(markdown.contains("#quot;|#60;test#62; line"));
    assert!(to_dot(&result).contains("a][\\\"|<test>\\nline\\\\end"));
    let field = result.fields.remove("z").unwrap();
    result.fields.insert("a|<b>\nc".into(), field);
    assert!(to_markdown(&result).contains(r"a\|&lt;b&gt; c"));
}

#[test]
fn malformed_uri_does_not_surface_credentials_as_a_file_path() {
    uri("postgres://user:secret@host:bad/db", "postgres", "fallback");
}

#[test]
fn local_uri_paths_match_raw_dataset_names() {
    for (encoded, raw) in [
        ("file:///data/report%7C", "/data/report|"),
        ("file:///data/report%7C/", "/data/report|/"),
        ("file:///data/a%20b.ipc", "/data/a b.ipc"),
    ] {
        let resolve = |path| parse_dataset_uri(Some(path), "fallback", None);
        assert_eq!(resolve(encoded), resolve(raw), "{encoded}");
    }
    #[cfg(windows)]
    uri("file:///C:/data/a%20b.ipc", "file", r"C:\data\a b.ipc");
}

#[test]
fn legacy_boolean_literal_filters_preserve_true_rows() {
    for (literal, explicit, live) in [
        ("True", None, true),
        ("False", None, false),
        ("None", None, false),
        ("null", None, false),
        ("false", None, false),
        ("<builtins.PySeries object at 0x0>", None, true),
        ("null", Some(false), false),
        ("True", Some(true), true),
        ("False", Some(true), false),
    ] {
        let field = json!([{"name":"x","dtype":"Int64"}]);
        let mut document = json!({
            "root": 2,
            "nodes": {
                "0": {"DataFrameScan": {"scan_id":0,"schema":field,"projection":null,"selection":null}},
                "1": {"Filter": {"input":0,"predicate":{"expr":0,"output_name":"p"},"schema":field}},
                "2": {"Select": {"input":1,"exprs":[{"expr":2,"output_name":"out"}],
                    "schema":[{"name":"out","dtype":"Int64"}]}}
            },
            "exprs": {
                "0": {"Literal": {"value": literal, "dtype":"Boolean"}},
                "1": {"Column":"x"},
                "2": {"Agg":{"name":"sum","args":[1]}}
            },
            "source_tags":{}, "destination":null, "job":null
        });
        if let Some(non_null) = explicit {
            document["exprs"]["0"]["Literal"]["non_null"] = json!(non_null);
        }
        let plan: PlanGraph = serde_json::from_value(document).unwrap();
        let result = analyze(&plan).unwrap();
        let canonical: serde_json::Value = serde_json::from_str(&to_json(&result)).unwrap();
        let event = to_run_event(&result, &Default::default());
        let deps = canonical["fields"]["out"]["input_fields"]
            .as_array()
            .unwrap();
        let ol_deps = event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]
            ["inputFields"]
            .as_array()
            .unwrap();
        assert_eq!(deps.len(), usize::from(live), "{literal}, {explicit:?}");
        assert_eq!(ol_deps.len(), deps.len());
        if live {
            assert_eq!(deps[0]["field"], "x");
            assert_eq!(ol_deps[0]["field"], "x");
        }
    }
}

#[test]
fn legacy_typed_null_spellings_keep_broadcast_height() {
    for (literal, dtype, explicit, height_dependent) in [
        ("None", "String", None, true),
        ("null", "String", None, true),
        ("None", "Null", None, true),
        ("None", "String", Some(true), false),
        ("None", "String", Some(false), true),
        ("null", "Boolean", None, true),
        ("True", "Boolean", None, false),
        ("False", "Boolean", None, false),
    ] {
        let mut literal = json!({"value":literal, "dtype":dtype});
        if let Some(explicit) = explicit {
            literal["non_null"] = json!(explicit);
        }
        let graph = super::plan(
            [
                super::memory(0, &["x"]),
                PlanNode::HStack {
                    input: 0,
                    exprs: vec![super::named("lit", 0)],
                    schema: vec![
                        super::schema(&["x"]).remove(0),
                        FieldSchema {
                            name: "lit".into(),
                            dtype: dtype.into(),
                            children: vec![],
                        },
                    ],
                },
                PlanNode::Select {
                    input: 1,
                    exprs: vec![super::named("out", 2)],
                    schema: super::schema(&["out"]),
                },
            ],
            [
                serde_json::from_value(json!({"Literal": literal})).unwrap(),
                ExprNode::Column("lit".into()),
                ExprNode::Agg {
                    name: "null_count".into(),
                    args: vec![1],
                },
            ],
        );
        // An ambiguous literal must stay ambiguous across a round trip.
        let graph = serde_json::from_value(serde_json::to_value(&graph).unwrap()).unwrap();
        let result = analyze(&graph).unwrap();
        let canonical: serde_json::Value = serde_json::from_str(&to_json(&result)).unwrap();
        let event = to_run_event(&result, &Default::default());
        let fields = &canonical["fields"]["out"]["input_fields"];
        let ol_fields =
            &event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]["inputFields"];
        let count = usize::from(height_dependent);
        assert_eq!(fields.as_array().unwrap().len(), count, "{literal}");
        assert_eq!(ol_fields.as_array().unwrap().len(), count, "{literal}");
        if height_dependent {
            assert_eq!(fields[0]["dataset"]["name"], "dataframe_0");
            assert_eq!(fields[0]["field"], "*");
            assert_eq!(ol_fields[0]["name"], "dataframe_0");
            assert_eq!(ol_fields[0]["field"], "*");
        }
    }
}

#[test]
fn inferred_struct_member_preserves_container_confidence() {
    let graph = super::plan(
        [
            PlanNode::DataFrameScan {
                scan_id: 0,
                schema: vec![FieldSchema {
                    name: "s".into(),
                    dtype: "Struct({'x': Int64})".into(),
                    children: super::schema(&["x"]),
                }],
                projection: None,
                selection: None,
            },
            PlanNode::Select {
                input: 0,
                exprs: vec![super::named("out", 2)],
                schema: super::schema(&["out"]),
            },
        ],
        [
            ExprNode::Column("s".into()),
            ExprNode::Inferred {
                expr: 0,
                null_inputs: None,
            },
            ExprNode::StructField {
                expr: 1,
                name: "x".into(),
            },
        ],
    );
    let result = analyze(&graph).unwrap();
    let canonical: serde_json::Value = serde_json::from_str(&to_json(&result)).unwrap();
    let event = to_run_event(&result, &Default::default());
    assert_eq!(canonical["fields"]["out"]["confidence"], "inferred");
    assert_eq!(canonical["fields"]["out"]["input_fields"][0]["field"], "s");
    assert_eq!(
        event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]["inputFields"][0]["field"],
        "s"
    );
}
