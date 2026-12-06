mod traverser;

use std::collections::BTreeMap;

use polars_lineage_core::analyzer::analyze_with_output;
use polars_lineage_core::ir::{DatasetSpec, OutputOverrides};
use polars_lineage_core::model::LineageResult;
use polars_lineage_core::openlineage::{EventType, OpenLineageOptions};
use polars_lineage_core::{export, openlineage};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use url::Url;

#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct Destination {
    name: String,
    #[pyo3(default)]
    uri: Option<String>,
    #[pyo3(default)]
    namespace: Option<String>,
}

impl From<Destination> for DatasetSpec {
    fn from(spec: Destination) -> Self {
        Self {
            name: spec.name,
            uri: spec.uri,
            namespace: spec.namespace,
        }
    }
}

type StringOptions = BTreeMap<String, Option<String>>;

fn resolve_options(mut values: StringOptions) -> PyResult<OpenLineageOptions> {
    let mut options = OpenLineageOptions::default();
    if let Some(event_type) = values.remove("event_type").flatten() {
        options.event_type = match event_type.as_str() {
            "START" => EventType::Start,
            "RUNNING" => EventType::Running,
            "COMPLETE" => EventType::Complete,
            "ABORT" => EventType::Abort,
            "FAIL" => EventType::Fail,
            "OTHER" => EventType::Other,
            _ => {
                return Err(PyValueError::new_err(format!(
                    "invalid event_type: {event_type}"
                )))
            }
        };
    }
    if let Some(run_id) = values.remove("run_id").flatten() {
        options.run_id = uuid::Uuid::parse_str(&run_id)
            .map_err(|error| PyValueError::new_err(format!("invalid run_id: {error}")))?;
    }
    if let Some(event_time) = values.remove("event_time").flatten() {
        options.event_time = chrono::DateTime::parse_from_rfc3339(&event_time)
            .map_err(|error| PyValueError::new_err(format!("invalid event_time: {error}")))?
            .to_utc();
    }
    if let Some(producer) = values.remove("producer").flatten() {
        options.producer = producer_url(&producer)?;
    }
    Ok(options)
}

fn producer_url(producer: &str) -> PyResult<Url> {
    Url::parse(producer)
        .map_err(|error| PyValueError::new_err(format!("invalid producer: {error}")))
}

fn lineage(
    traverser: &Bound<'_, PyAny>,
    source_tags: &Bound<'_, PyDict>,
    destination: Option<Destination>,
    job: Option<StringOptions>,
    explain_plan: Option<String>,
    output: Option<StringOptions>,
) -> PyResult<LineageResult> {
    let mut output = output.unwrap_or_default();
    let output = OutputOverrides {
        name: output.remove("name").flatten(),
        uri: output.remove("uri").flatten(),
        namespace: output.remove("namespace").flatten(),
    };
    let plan = traverser::graph(
        traverser,
        source_tags,
        destination.map(Into::into),
        explain_plan,
    )?;
    traverser.py().detach(|| {
        let mut result = analyze_with_output(&plan, &output)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        if let Some(mut job) = job {
            if let Some(namespace) = job.remove("namespace").flatten() {
                result.job.namespace = namespace;
            }
            if let Some(name) = job.remove("name").flatten() {
                result.job.name = name;
            }
        }
        Ok(result)
    })
}

#[pyfunction]
fn core_version() -> &'static str {
    polars_lineage_core::VERSION
}

#[pyfunction]
#[pyo3(signature = (traverser, source_tags, destination=None, job=None, options=None, explain_plan=None, *, output=None))]
fn extract_openlineage_json(
    traverser: &Bound<'_, PyAny>,
    source_tags: &Bound<'_, PyDict>,
    destination: Option<Destination>,
    job: Option<StringOptions>,
    options: Option<StringOptions>,
    explain_plan: Option<String>,
    output: Option<StringOptions>,
) -> PyResult<String> {
    let resolved = options
        .map(resolve_options)
        .transpose()?
        .unwrap_or_default();
    let result = lineage(
        traverser,
        source_tags,
        destination,
        job,
        explain_plan,
        output,
    )?;
    Ok(openlineage::to_run_event(&result, &resolved).to_string())
}

#[pyfunction]
#[pyo3(signature = (traverser, source_tags, destination=None, job=None, producer=None, explain_plan=None, *, output=None))]
fn extract_column_lineage_facet_json(
    traverser: &Bound<'_, PyAny>,
    source_tags: &Bound<'_, PyDict>,
    destination: Option<Destination>,
    job: Option<StringOptions>,
    producer: Option<&str>,
    explain_plan: Option<String>,
    output: Option<StringOptions>,
) -> PyResult<String> {
    let producer = producer
        .map(producer_url)
        .transpose()?
        .unwrap_or_else(|| OpenLineageOptions::default().producer);
    let result = lineage(
        traverser,
        source_tags,
        destination,
        job,
        explain_plan,
        output,
    )?;
    Ok(openlineage::to_column_lineage_facet(&result, producer.as_str()).to_string())
}

#[pyfunction]
#[pyo3(signature = (traverser, source_tags, destination=None, job=None, explain_plan=None, *, output=None))]
fn extract_lineage_json(
    traverser: &Bound<'_, PyAny>,
    source_tags: &Bound<'_, PyDict>,
    destination: Option<Destination>,
    job: Option<StringOptions>,
    explain_plan: Option<String>,
    output: Option<StringOptions>,
) -> PyResult<String> {
    Ok(export::to_json(&lineage(
        traverser,
        source_tags,
        destination,
        job,
        explain_plan,
        output,
    )?))
}

#[pyfunction]
#[pyo3(signature = (traverser, source_tags, destination=None, job=None, explain_plan=None, *, output=None))]
fn extract_markdown(
    traverser: &Bound<'_, PyAny>,
    source_tags: &Bound<'_, PyDict>,
    destination: Option<Destination>,
    job: Option<StringOptions>,
    explain_plan: Option<String>,
    output: Option<StringOptions>,
) -> PyResult<String> {
    Ok(export::to_markdown(&lineage(
        traverser,
        source_tags,
        destination,
        job,
        explain_plan,
        output,
    )?))
}

#[pyfunction]
#[pyo3(signature = (traverser, source_tags, destination=None, job=None, explain_plan=None, *, output=None))]
fn extract_dot(
    traverser: &Bound<'_, PyAny>,
    source_tags: &Bound<'_, PyDict>,
    destination: Option<Destination>,
    job: Option<StringOptions>,
    explain_plan: Option<String>,
    output: Option<StringOptions>,
) -> PyResult<String> {
    Ok(export::to_dot(&lineage(
        traverser,
        source_tags,
        destination,
        job,
        explain_plan,
        output,
    )?))
}

#[pyfunction]
fn read_cache_id(traverser: &Bound<'_, PyAny>) -> PyResult<u128> {
    let node = traverser::traverser(traverser)?.call_method0("view_current_node")?;
    if traverser::kind(&node)? != "Cache" {
        return Err(PyValueError::new_err(
            "expected a Cache at the root of the Polars plan",
        ));
    }
    node.getattr("id_")?.extract()
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_function(wrap_pyfunction!(core_version, module)?)?;
    module.add_function(wrap_pyfunction!(extract_openlineage_json, module)?)?;
    module.add_function(wrap_pyfunction!(extract_column_lineage_facet_json, module)?)?;
    module.add_function(wrap_pyfunction!(extract_lineage_json, module)?)?;
    module.add_function(wrap_pyfunction!(extract_markdown, module)?)?;
    module.add_function(wrap_pyfunction!(extract_dot, module)?)?;
    module.add_function(wrap_pyfunction!(read_cache_id, module)?)?;
    Ok(())
}
