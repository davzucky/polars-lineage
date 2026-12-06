//! OpenLineage 2-0-2 RunEvents and version 1-2-0 dataset facets.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use url::Url;
use uuid::Uuid;

use crate::ir::FieldSchema;
use crate::model::{DatasetInfo, InputFieldDep, LineageResult, TransformationSubtype};

pub const RUN_EVENT_SCHEMA: &str =
    "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
pub const SCHEMA_FACET_SCHEMA: &str =
    "https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet";
pub const COLUMN_LINEAGE_FACET_SCHEMA: &str = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventType {
    Start,
    Running,
    Complete,
    Abort,
    Fail,
    Other,
}

/// Supply the same run ID across events for a logical run.
#[derive(Debug, Clone)]
pub struct OpenLineageOptions {
    pub event_type: EventType,
    pub event_time: DateTime<Utc>,
    pub run_id: Uuid,
    pub producer: Url,
    pub job_namespace: Option<String>,
    pub job_name: Option<String>,
}

impl Default for OpenLineageOptions {
    fn default() -> Self {
        Self {
            event_type: EventType::Complete,
            event_time: Utc::now(),
            run_id: Uuid::new_v4(),
            producer: Url::parse(concat!(
                "https://github.com/davzucky/polars-lineage/tree/v",
                env!("CARGO_PKG_VERSION")
            ))
            .expect("the package version forms a valid producer URI"),
            job_namespace: None,
            job_name: None,
        }
    }
}

/// Emit one OpenLineage RunEvent. Reuse options for reproducible output.
pub fn to_run_event(result: &LineageResult, options: &OpenLineageOptions) -> Value {
    let producer = options.producer.as_str();
    let mut inputs: Vec<_> = result.inputs.iter().collect();
    inputs.sort_by_key(|input| &input.id);
    let inputs: Vec<_> = inputs
        .into_iter()
        .map(|input| dataset(input, producer))
        .collect();
    let mut output = dataset(&result.output, producer);
    output["facets"]["columnLineage"] = to_column_lineage_facet(result, producer);

    json!({
        "eventType": options.event_type,
        "eventTime": options.event_time.to_rfc3339_opts(SecondsFormat::AutoSi, true),
        "run": { "runId": options.run_id.to_string() },
        "job": {
            "namespace": options.job_namespace.as_deref().unwrap_or(&result.job.namespace),
            "name": options.job_name.as_deref().unwrap_or(&result.job.name),
        },
        "inputs": inputs,
        "outputs": [output],
        "producer": producer,
        "schemaURL": RUN_EVENT_SCHEMA,
    })
}

/// Emit a standalone ColumnLineageDatasetFacet. The producer must be an absolute URI.
pub fn to_column_lineage_facet(result: &LineageResult, producer: &str) -> Value {
    let fields = result
        .fields
        .iter()
        .map(|(name, field)| {
            (
                name.clone(),
                json!({ "inputFields": input_fields(&field.input_fields) }),
            )
        })
        .collect::<serde_json::Map<String, Value>>();
    let mut facet = json!({
        "_producer": producer,
        "_schemaURL": COLUMN_LINEAGE_FACET_SCHEMA,
        "fields": fields,
    });
    if !result.dataset_lineage.is_empty() {
        facet["dataset"] = json!(input_fields(&result.dataset_lineage));
    }
    facet
}

fn dataset(info: &DatasetInfo, producer: &str) -> Value {
    json!({
        "namespace": info.id.namespace,
        "name": info.id.name,
        "facets": {
            "schema": {
                "_producer": producer,
                "_schemaURL": SCHEMA_FACET_SCHEMA,
                "fields": schema_fields(&info.schema),
            },
        },
    })
}

fn schema_fields(fields: &[FieldSchema]) -> Vec<Value> {
    fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let mut value =
                json!({ "name": field.name, "type": field.dtype, "ordinal_position": i + 1 });
            if !field.children.is_empty() {
                value["fields"] = json!(schema_fields(&field.children));
            }
            value
        })
        .collect()
}

fn input_fields(fields: &[InputFieldDep]) -> Vec<Value> {
    let mut fields: Vec<_> = fields.iter().collect();
    fields.sort_by_key(|dep| (&dep.dataset, &dep.field));
    fields
        .into_iter()
        .map(|dep| {
            let mut steps: Vec<_> = dep.transformations.iter().collect();
            steps.sort();
            let transformations: Vec<_> = steps
                .into_iter()
                .map(|step| {
                    let mut value = json!({
                        "type": step.r#type,
                        "description": step.description,
                        "masking": step.masking,
                    });
                    if let Some(subtype) = &step.subtype {
                        value["subtype"] = json!(subtype_name(subtype));
                    }
                    value
                })
                .collect();
            json!({
                "namespace": dep.dataset.namespace,
                "name": dep.dataset.name,
                "field": dep.field,
                "transformations": transformations,
            })
        })
        .collect()
}

pub(crate) fn subtype_name(subtype: &TransformationSubtype) -> &str {
    use TransformationSubtype::*;
    match subtype {
        Identity => "IDENTITY",
        Transformation => "TRANSFORMATION",
        Aggregation => "AGGREGATION",
        Join => "JOIN",
        GroupBy => "GROUP_BY",
        Filter => "FILTER",
        Sort => "SORT",
        Window => "WINDOW",
        Conditional => "CONDITIONAL",
        Other(name) => name,
    }
}
