//! Decode Polars' Python traversal API into the core's typed arenas.

mod expr;
mod join_validation;
mod plan_json;
mod preflight;
mod scan;
mod zero_slice;

use self::{plan_json::PlanWriter, scan::IpcScan, zero_slice::ScanOrigin};

use std::collections::{BTreeMap, BTreeSet};

use polars_lineage_core::ir::*;
use pyo3::exceptions::{PyAttributeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyTuple};
use serde_json::Value;

use crate::Destination;

type Object<'py> = Bound<'py, PyAny>;

#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct Source {
    name: String,
    #[pyo3(default)]
    uri: Option<String>,
    #[pyo3(default)]
    namespace: Option<String>,
    #[pyo3(default)]
    destination: Option<Destination>,
}

pub(crate) fn traverser<'py>(frame: &Object<'py>) -> PyResult<Object<'py>> {
    if frame.hasattr("get_node")? {
        return Ok(frame.clone());
    }

    frame
        .py()
        .import("polars_lineage._plan_shape")?
        .call_method1("_visit", (frame,))
}

fn visitor_result<T>(value: PyResult<T>, py: Python<'_>) -> PyResult<PyResult<T>> {
    match value {
        Err(error) if !error.is_instance_of::<pyo3::exceptions::PyNotImplementedError>(py) => {
            Err(error)
        }
        supported_or_rejected => Ok(supported_or_rejected),
    }
}

fn unoptimized_ldf<'py>(frame: &Object<'py>) -> PyResult<Object<'py>> {
    let flags = frame
        .py()
        .import("polars")?
        .getattr("QueryOptFlags")?
        .call_method0("none")?
        .getattr("_pyoptflags")?;
    frame
        .getattr("_ldf")?
        .call_method1("with_optimizations", (flags,))
}

pub(crate) fn graph<'py>(
    frame: &Object<'py>,
    registry: &Bound<'py, PyDict>,
    destination: Option<DatasetSpec>,
    explain_plan: Option<String>,
) -> PyResult<PlanGraph> {
    let (nt, resolved, scan_id_offset) = if frame.hasattr("get_node")? {
        (frame.clone(), None, 0)
    } else {
        let pair = frame
            .py()
            .import("polars_lineage._plan_shape")?
            .call_method1("_visit_resolved", (frame,))?;
        let (nt, resolved, scan_id_offset) = pair.extract()?;
        (nt, Some(resolved), scan_id_offset)
    };
    let root = nt.call_method0("get_node")?.extract()?;
    let mut walker = Walker {
        nt,
        root,
        frame,
        scan_id_offset,
        resolved,
        explain_plan,
        nodes: BTreeMap::new(),
        exprs: BTreeMap::new(),
        next_synthetic_node: usize::MAX,
        explain_scope: ExplainScope::Plan,
        source_tags: BTreeMap::new(),
        ipc_scans: BTreeMap::new(),
        physical_ipc_options: BTreeMap::new(),
        join_validations: None,
        row_encoding_orders: None,
        arena_columns: None,
        display_tokens: None,
        serialized_struct_evals: None,
        serialized_eval_safety: None,
        recovered_field_names: BTreeMap::new(),
    };
    let result = walker.walk(root, registry);
    let reset = walker.nt.call_method1("set_node", (root,));
    result?;
    reset?;
    let mut plan = PlanGraph {
        root,
        nodes: walker.nodes,
        exprs: walker.exprs,
        source_tags: walker.source_tags,
        destination,
        job: None,
    };
    if scan_id_offset != 0 {
        normalize_node_ids(&mut plan, scan_id_offset);
    }
    Ok(plan)
}

// The private schema pipe allocates an arena entry before the original root.
// Remove that offset from both node IDs and edges before the core names sources.
fn normalize_node_ids(plan: &mut PlanGraph, offset: usize) {
    use PlanNode::*;

    plan.root -= offset;
    plan.nodes = std::mem::take(&mut plan.nodes)
        .into_iter()
        .map(|(id, mut node)| {
            match &mut node {
                Scan { .. }
                | UnresolvedIpcScan { .. }
                | DataFrameScan { .. }
                | PythonScan { .. }
                | EmptySliceScan { .. }
                | UnresolvedEmptyScan { .. } => {}
                Join {
                    input_left,
                    input_right,
                    ..
                }
                | MergeSorted {
                    input_left,
                    input_right,
                    ..
                } => {
                    *input_left -= offset;
                    *input_right -= offset;
                }
                Gather { input, idxs, .. } => {
                    *input -= offset;
                    *idxs -= offset;
                }
                Union { inputs, .. } | HConcat { inputs, .. } | Opaque { inputs, .. } => {
                    for input in inputs {
                        *input -= offset;
                    }
                }
                Select { input, .. }
                | HStack { input, .. }
                | SimpleProjection { input, .. }
                | Filter { input, .. }
                | GroupBy { input, .. }
                | Distinct { input, .. }
                | Sort { input, .. }
                | Slice { input, .. }
                | Cache { input, .. }
                | MapFunction { input, .. }
                | Reduce { input, .. }
                | Sink { input, .. } => *input -= offset,
            }
            (id - offset, node)
        })
        .collect();
}

#[derive(Clone, Copy)]
enum ExplainScope {
    Plan,
    Operator {
        label: &'static str,
        ordinal: usize,
        expected: usize,
    },
    // The display prints only the sink target kind, without its partition keys.
    PartitionKey,
}

struct Walker<'a, 'py> {
    nt: Object<'py>,
    root: NodeId,
    frame: &'a Object<'py>,
    resolved: Option<Object<'py>>,
    scan_id_offset: usize,
    explain_plan: Option<String>,
    nodes: BTreeMap<NodeId, PlanNode>,
    exprs: BTreeMap<ExprId, ExprNode>,
    next_synthetic_node: NodeId,
    explain_scope: ExplainScope,
    source_tags: BTreeMap<u128, SourceTag>,
    ipc_scans: BTreeMap<NodeId, IpcScan>,
    physical_ipc_options: BTreeMap<NodeId, scan::PhysicalOptions>,
    join_validations: Option<BTreeMap<NodeId, JoinValidation>>,
    row_encoding_orders: Option<expr::RowEncodingOrders>,
    arena_columns: Option<BTreeSet<String>>,
    display_tokens: Option<Vec<(String, String)>>,
    serialized_struct_evals: Option<Option<Vec<serde_json::Value>>>,
    serialized_eval_safety: Option<expr::SerializedEvalSafety>,
    recovered_field_names: BTreeMap<ExprId, String>,
}

#[derive(PartialEq, Eq)]
enum SerializationStatus {
    Complete,
    Unavailable,
    PickleBlocked,
}

enum Visit<'py> {
    Enter(NodeId),
    Leave(PendingNode<'py>),
}

struct PendingNode<'py> {
    id: NodeId,
    schema: Vec<FieldSchema>,
    node: Result<Object<'py>, PyErr>,
    inputs: Vec<NodeId>,
    explain_scope: Option<(&'static str, usize)>,
}

impl<'py> Walker<'_, 'py> {
    fn current_node(&self) -> PyResult<PyResult<Object<'py>>> {
        let node = self
            .nt
            .py()
            .import("polars_lineage._plan_shape")?
            .call_method1("_metadata_call", (&self.nt, "view_current_node"));
        // Polars 2.1/2.2 serialize the Sink payload inside the visitor. A
        // Python file object has no serialized target but still has an input.
        if let Err(error) = &node {
            if error.is_instance_of::<PyValueError>(self.nt.py())
                && matches!(
                    error.value(self.nt.py()).str()?.to_str()?,
                    r#"Error("cannot serialize in-memory sink target", line: 0, column: 0)"#
                        | r#"Error("python: ImportError: plan metadata recovery skips Python pickling", line: 0, column: 0)"#
                        | r#"Error("python: ModuleNotFoundError: No module named 'cloudpickle'", line: 0, column: 0)"#
                )
            {
                return Ok(node);
            }
        }
        visitor_result(node, self.nt.py())
    }

    fn serialize_plan(&self, method: &str, writer: &Bound<'_, PlanWriter>) -> PyResult<bool> {
        Ok(self.serialize_plan_status(method, writer)? == SerializationStatus::Complete)
    }

    fn serialize_plan_status(
        &self,
        method: &str,
        writer: &Bound<'_, PlanWriter>,
    ) -> PyResult<SerializationStatus> {
        if !self.frame.hasattr("_ldf")? {
            return Ok(SerializationStatus::Unavailable);
        }
        let result = self
            .nt
            .py()
            .import("polars_lineage._plan_shape")?
            .call_method1(
                "_serialize_plan",
                (self.frame.getattr("_ldf")?, method, writer),
            );
        match result {
            Ok(_) => Ok(SerializationStatus::Complete),
            Err(err) => {
                let py = self.nt.py();
                let compute = py.import("polars.exceptions")?.getattr("ComputeError")?;
                let is_compute = err.value(py).is_instance(&compute)?;
                let unsupported = err.is_instance_of::<pyo3::exceptions::PyNotImplementedError>(py);
                if !is_compute && !unsupported && !err.is_instance_of::<PyValueError>(py) {
                    return Err(err);
                }
                let value = err.value(py).str()?;
                let message = value.to_str()?;
                let writer_rejection = writer.borrow().rejected()
                    && (matches!(
                        message,
                        "Polars plan exceeds the serialization byte budget"
                            | "Polars plan shape exceeds the byte budget"
                            | "invalid or unsupported Polars plan JSON"
                            | "invalid plan frame payload"
                    ) || (is_compute
                        && message
                            .starts_with("serialization failed\n\nerror: invalid value write:")));
                if is_compute && matches!(message, "python: ImportError: plan metadata recovery skips Python pickling"
                    | "serialization failed\n\nerror: python: ImportError: plan metadata recovery skips Python pickling") {
                    return Ok(SerializationStatus::PickleBlocked);
                }
                if writer_rejection
                    || (unsupported
                        && message == "serialization not supported for this 'opaque' function")
                    || (is_compute
                        && matches!(
                            message,
                            "cannot serialize in-memory sink target"
                                | "serialization not supported for this 'opaque' function"
                        ))
                {
                    Ok(SerializationStatus::Unavailable)
                } else {
                    Err(err)
                }
            }
        }
    }

    fn occurrence_inputs(&self, node: &PyResult<Object<'py>>) -> PyResult<Vec<NodeId>> {
        match node {
            Ok(node) if matches!(kind(node)?.as_str(), "Join" | "MergeSorted") => {
                Ok(vec![attr(node, "input_left")?, attr(node, "input_right")?])
            }
            Ok(node) if kind(node)?.as_str() == "Gather" => {
                Ok(vec![attr(node, "input")?, attr(node, "idxs")?])
            }
            _ => self.nt.call_method0("get_inputs")?.extract(),
        }
    }

    /// Bound the size of the expanded tree while reading each arena node once.
    fn visit_plan_occurrences(
        &self,
        root: NodeId,
        mut visit: impl FnMut(NodeId, &PyResult<Object<'py>>, &[NodeId], usize) -> PyResult<bool>,
    ) -> PyResult<bool> {
        const MAX_PLAN_VISITS: usize = 100_000;
        let mut pending = vec![(root, false)];
        let mut nodes = BTreeMap::new();
        let mut postorder = Vec::new();
        let mut sizes = BTreeMap::new();
        while let Some((id, leaving)) = pending.pop() {
            if leaving {
                let (_, inputs): &(_, Vec<NodeId>) = &nodes[&id];
                let size = inputs
                    .iter()
                    .fold(1usize, |n, child| n.saturating_add(sizes[child]));
                if size > MAX_PLAN_VISITS {
                    return Ok(false);
                }
                sizes.insert(id, size);
                postorder.push(id);
            } else if !sizes.contains_key(&id) {
                if nodes.contains_key(&id) || nodes.len() >= MAX_PLAN_VISITS {
                    return Ok(false);
                }
                self.nt.call_method1("set_node", (id,))?;
                let node = self.current_node()?;
                let inputs = self.occurrence_inputs(&node)?;
                pending.push((id, true));
                pending.extend(inputs.iter().rev().map(|&child| (child, false)));
                nodes.insert(id, (node, inputs));
            }
        }
        let mut counts = BTreeMap::from([(root, 1usize)]);
        for &id in postorder.iter().rev() {
            let count = counts[&id];
            for child in &nodes[&id].1 {
                *counts.entry(*child).or_default() += count;
            }
        }
        // Preserve first-occurrence order for aligning serialized metadata.
        let mut pending = vec![root];
        while let Some(id) = pending.pop() {
            if let Some((node, inputs)) = nodes.remove(&id) {
                self.nt.call_method1("set_node", (id,))?;
                if !visit(id, &node, &inputs, counts[&id])? {
                    return Ok(false);
                }
                pending.extend(inputs.into_iter().rev());
            }
        }
        Ok(true)
    }

    fn walk(&mut self, root: NodeId, registry: &Bound<'py, PyDict>) -> PyResult<()> {
        let mut stack = vec![Visit::Enter(root)];
        let mut visiting = BTreeSet::new();
        let mut visited = BTreeSet::new();
        let mut postorder = Vec::new();
        let mut occurrences = BTreeMap::new();
        while let Some(visit) = stack.pop() {
            match visit {
                Visit::Enter(id) => {
                    if visited.contains(&id) {
                        continue;
                    }

                    self.nt.call_method1("set_node", (id,))?;
                    let schema = node_schema(&self.nt)?;
                    let node = self.current_node()?;
                    let mut explain_scope = None;
                    if let Ok(node) = &node {
                        let kind = kind(node)?;
                        if kind == "Cache" {
                            let cache_id: u128 = attr(node, "id_")?;
                            if let Some(record) = registry.get_item(cache_id)? {
                                let source: Source = record.extract()?;
                                self.source_tags.insert(
                                    cache_id,
                                    SourceTag {
                                        name: source.name,
                                        uri: source.uri,
                                        namespace: source.namespace,
                                        destination: source.destination.map(Into::into),
                                    },
                                );
                                self.nodes.insert(
                                    id,
                                    PlanNode::Cache {
                                        input: attr(node, "input")?,
                                        cache_id,
                                        schema,
                                    },
                                );
                                visited.insert(id);
                                continue;
                            }
                        }
                        let label = match kind.as_str() {
                            "Select" => Some("SELECT ["),
                            "HStack" => Some("WITH_COLUMNS:"),
                            "GroupBy" => Some("AGGREGATE"),
                            "Filter" => Some("FILTER "),
                            "Sort" => Some("SORT BY ["),
                            _ => None,
                        };
                        if let Some(label) = label {
                            let index = occurrences.entry(label).or_insert(0);
                            explain_scope = Some((label, *index));
                            *index += 1;
                        }
                    }

                    if !visiting.insert(id) {
                        return Err(PyValueError::new_err(format!(
                            "cycle in Polars plan at node {id}"
                        )));
                    }
                    let inputs: Vec<NodeId> = self.nt.call_method0("get_inputs")?.extract()?;
                    stack.push(Visit::Leave(PendingNode {
                        id,
                        schema,
                        node,
                        inputs: inputs.clone(),
                        explain_scope,
                    }));
                    stack.extend(inputs.into_iter().rev().map(Visit::Enter));
                }
                Visit::Leave(node) => {
                    visiting.remove(&node.id);
                    visited.insert(node.id);
                    postorder.push(node);
                }
            }
        }

        // Opaque expressions can refer to the whole explain plan. Find all
        // tagged cache boundaries before matching expressions by position.
        self.ipc_scans = self.read_ipc_scans(root, &postorder)?;
        let mut empty_scans = BTreeSet::new();
        for pending in &postorder {
            if let Ok(node) = &pending.node {
                if kind(node)? == "DataFrameScan"
                    && node
                        .getattr("df")?
                        .call_method0("height")?
                        .extract::<usize>()?
                        == 0
                {
                    empty_scans.insert(pending.id);
                }
            }
        }
        let scan_origins = if empty_scans.is_empty() {
            BTreeMap::new()
        } else {
            self.zero_slice_scans()?
        };
        for PendingNode {
            id,
            schema,
            node,
            inputs,
            explain_scope,
        } in postorder
        {
            self.explain_scope = explain_scope.map_or(ExplainScope::Plan, |(label, ordinal)| {
                ExplainScope::Operator {
                    label,
                    ordinal,
                    expected: occurrences[label],
                }
            });
            self.nt.call_method1("set_node", (id,))?;
            let plan = match node {
                Ok(_)
                    if empty_scans.contains(&id)
                        && scan_origins.get(&id) == Some(&ScanOrigin::Slice) =>
                {
                    PlanNode::EmptySliceScan {
                        scan_id: id - self.scan_id_offset,
                        schema,
                    }
                }
                Ok(_) if empty_scans.contains(&id) && !scan_origins.contains_key(&id) => {
                    PlanNode::UnresolvedEmptyScan {
                        scan_id: id - self.scan_id_offset,
                        schema,
                    }
                }
                Ok(node) => self.plan_node(id, &node, schema, inputs)?,
                Err(error) => self.opaque_node(id, &error, inputs, schema)?,
            };
            self.nodes.insert(id, plan);
        }
        Ok(())
    }

    fn input_schema(&self, inputs: &[NodeId]) -> Vec<FieldSchema> {
        let mut fields = Vec::new();
        for input in inputs {
            let node = &self.nodes[input];
            if let PlanNode::DataFrameScan {
                projection: Some(names),
                schema,
                ..
            } = node
            {
                fields.extend(
                    names
                        .iter()
                        .filter_map(|name| schema.iter().find(|field| &field.name == name))
                        .cloned(),
                );
            } else {
                fields.extend_from_slice(node.schema());
            }
        }
        fields
    }

    fn plan_node(
        &mut self,
        id: NodeId,
        node: &Object<'py>,
        schema: Vec<FieldSchema>,
        inputs: Vec<NodeId>,
    ) -> PyResult<PlanNode> {
        let kind = kind(node)?;
        Ok(match kind.as_str() {
            "Cache" => PlanNode::Cache {
                input: attr(node, "input")?,
                cache_id: attr(node, "id_")?,
                schema,
            },
            "DataFrameScan" => {
                let mut schema = schema;
                let projection: Option<Vec<String>> = opt_attr(node, "projection")?;
                if projection.is_some() {
                    // get_schema reports only projected fields. Selection can still use others.
                    let df = node.getattr("df")?;
                    let names: Vec<String> = df.call_method0("columns")?.extract()?;
                    let dtypes: Vec<Object<'py>> = df.call_method0("dtypes")?.extract()?;
                    let resolved = schema;
                    schema = names
                        .into_iter()
                        .zip(dtypes)
                        .map(|(name, dtype)| {
                            if let Some(field) = resolved.iter().find(|field| field.name == name) {
                                return Ok(field.clone());
                            }
                            let mut field = field_schema(name, &dtype)?;
                            if field.dtype == "Struct" && field.children.is_empty() {
                                // Optimized Polars plans can replace unused physical columns
                                // with empty placeholder structs.
                                field.dtype = "Unknown".into();
                            }
                            Ok(field)
                        })
                        .collect::<PyResult<_>>()?;
                }
                PlanNode::DataFrameScan {
                    scan_id: id - self.scan_id_offset,
                    projection,
                    selection: self.optional_expr(node, "selection", &schema)?,
                    schema,
                }
            }
            "Scan" => {
                let file_options = node.getattr("file_options")?;
                let row_index: Option<(String, u32)> = opt_attr(&file_options, "row_index")?;
                let paths = attr::<Vec<String>>(node, "paths")?;
                let hive_columns = scan::hive_columns(node)?;
                let scan_type: String = item(&node.getattr("scan_type")?, 0)?;
                PlanNode::Scan {
                    physical_schemas: scan::physical_schemas(
                        node.py(),
                        &scan_type,
                        &paths,
                        !hive_columns.is_empty()
                            || opt_attr::<String>(&file_options, "missing_columns_policy")?
                                .as_deref()
                                == Some("insert"),
                    )?,
                    paths,
                    hive_columns,
                    scan_type,
                    predicate: self.optional_expr(node, "predicate", &schema)?,
                    row_index: row_index.map(|(name, _)| name),
                    include_file_paths: opt_attr(&file_options, "include_file_paths")?,
                    schema,
                }
            }
            "PythonScan" => {
                // Polars 2.2 exposes the scan kind and pushed predicate in options.
                let options: Option<Object<'py>> = opt_attr(node, "options")?;
                let source_name = opt_attr(node, "source_name")?;
                let mut predicate = self.optional_expr(node, "predicate", &schema)?;
                if let Some(options) = options {
                    if predicate.is_none() {
                        if let Some(expr) = item::<Option<Object<'py>>>(&options, 3)? {
                            if expr.hasattr("node")? {
                                predicate = Some(self.named_expr(&expr, &schema)?);
                            } else if expr.is_instance_of::<PyTuple>()
                                && item::<String>(&expr, 0)? == "polars"
                            {
                                predicate = Some(self.expression(
                                    item(&expr, 1)?,
                                    String::new(),
                                    &schema,
                                )?);
                            }
                        }
                    }
                }
                PlanNode::PythonScan {
                    source_name,
                    predicate,
                    schema,
                }
            }
            "Select" | "HStack" | "Reduce" => {
                let input = attr(node, "input")?;
                let scope = self.input_schema(&[input]);
                let attr_name = if kind == "HStack" { "exprs" } else { "expr" };
                let exprs = self.named_exprs(&node.getattr(attr_name)?, &scope)?;
                match kind.as_str() {
                    "Select" => PlanNode::Select {
                        input,
                        exprs,
                        schema,
                    },
                    "HStack" => PlanNode::HStack {
                        input,
                        exprs,
                        schema,
                    },
                    _ => PlanNode::Reduce {
                        input,
                        exprs,
                        schema,
                    },
                }
            }
            "SimpleProjection" => PlanNode::SimpleProjection {
                input: attr(node, "input")?,
                columns: schema.iter().map(|field| field.name.clone()).collect(),
                schema,
            },
            "Filter" => self.filter(node, schema)?,
            "Join" => self.join(id, node, schema)?,
            "GroupBy" => self.group_by(node, schema)?,
            "Union" => PlanNode::Union {
                inputs: attr(node, "inputs")?,
                schema,
            },
            "HConcat" => PlanNode::HConcat {
                inputs: attr(node, "inputs")?,
                strict: item(&node.getattr("options")?, 1)?,
                schema,
            },
            "MergeSorted" => {
                let key = node.getattr("key")?;
                if let Ok(key) = key.extract::<String>() {
                    PlanNode::MergeSorted {
                        input_left: attr(node, "input_left")?,
                        input_right: attr(node, "input_right")?,
                        key,
                        schema,
                    }
                } else {
                    let mut keys: Vec<String> = key.extract()?;
                    if keys.len() == 1 {
                        PlanNode::MergeSorted {
                            input_left: attr(node, "input_left")?,
                            input_right: attr(node, "input_right")?,
                            key: keys.remove(0),
                            schema,
                        }
                    } else {
                        // MergeSorted has a single key in the canonical IR. A union
                        // followed by sort preserves its multi-key lineage semantics.
                        let merged = self.synthetic_node(PlanNode::Union {
                            inputs,
                            schema: schema.clone(),
                        });
                        let by = keys.into_iter().map(|key| self.column(key)).collect();
                        PlanNode::Sort {
                            input: merged,
                            nulls_last: None,
                            by,
                            schema,
                        }
                    }
                }
            }
            "Distinct" => PlanNode::Distinct {
                input: attr(node, "input")?,
                subset: item(&node.getattr("options")?, 1)?,
                keep: Some(item(&node.getattr("options")?, 0)?),
                schema,
            },
            "Sort" => {
                let by = match opt_attr::<Object<'py>>(node, "by_column")? {
                    Some(by) => by,
                    None => node.getattr("by")?,
                };
                PlanNode::Sort {
                    input: attr(node, "input")?,
                    by: self.named_exprs(&by, &self.input_schema(&inputs))?,
                    nulls_last: opt_attr::<(bool, Vec<bool>, Vec<bool>)>(node, "sort_options")?
                        .and_then(|(_, flags, _)| flags.first().copied()),
                    schema,
                }
            }
            "Slice" => PlanNode::Slice {
                input: attr(node, "input")?,
                offset: attr(node, "offset")?,
                len: attr(node, "len")?,
                schema,
            },
            "Gather" => PlanNode::Gather {
                input: attr(node, "input")?,
                idxs: attr(node, "idxs")?,
                null_on_oob: attr(node, "null_on_oob")?,
                schema,
            },
            "MapFunction" => self.map_function(node, schema)?,
            "Sink" => self.sink(id, node, schema)?,
            _ => PlanNode::Opaque {
                inputs,
                description: kind,
                schema,
            },
        })
    }

    fn sink(
        &mut self,
        id: NodeId,
        node: &Object<'py>,
        mut schema: Vec<FieldSchema>,
    ) -> PyResult<PlanNode> {
        let input = attr(node, "input")?;
        let mut partition_keys = Vec::new();
        let payload: String = attr(node, "payload")?;
        let payload: Value = serde_json::from_str(&payload).map_err(|error| {
            PyValueError::new_err(format!("invalid Polars sink payload: {error}"))
        })?;
        let (target_uri, format) = sink_target(&payload);
        let input_schema = self.input_schema(&[input]);
        if schema.is_empty() {
            schema.clone_from(&input_schema);
        }

        if let Some(include) =
            payload["Partitioned"]["partition_strategy"]["Keyed"]["include_keys"].as_bool()
        {
            let keys: Vec<Object<'py>> = self.nt.call_method0("get_exprs")?.extract()?;
            self.nt.call_method1("set_node", (input,))?;
            self.explain_scope = ExplainScope::PartitionKey;
            for key in keys {
                let expr = self.named_expr(&key, &input_schema)?;
                if include {
                    let raw: ExprId = attr(&key, "node")?;
                    let dtype = self.nt.call_method1("get_dtype", (raw,))?;
                    let field = field_schema(expr.output_name.clone(), &dtype)?;
                    if let Some(slot) = schema.iter_mut().find(|slot| slot.name == field.name) {
                        *slot = field;
                    } else {
                        schema.push(field);
                    }
                } else {
                    schema.retain(|field| field.name != expr.output_name);
                }
                partition_keys.push(expr);
            }
            self.nt.call_method1("set_node", (id,))?;
        }
        Ok(PlanNode::Sink {
            input,
            target_uri,
            partition_keys,
            format,
            schema,
        })
    }

    fn synthetic_node(&mut self, node: PlanNode) -> NodeId {
        // Polars node handles index an arena. Allocate adapter-only nodes from the far end.
        let id = self.next_synthetic_node;
        self.next_synthetic_node -= 1;
        self.nodes.insert(id, node);
        id
    }

    fn filter(&mut self, node: &Object<'py>, schema: Vec<FieldSchema>) -> PyResult<PlanNode> {
        let input = attr(node, "input")?;
        let predicate =
            self.named_expr(&node.getattr("predicate")?, &self.input_schema(&[input]))?;
        // Unoptimized join_where is represented as a filter on a cross join.
        // A predicate that reads both sides is a join condition.
        if let PlanNode::Join {
            input_left,
            input_right,
            join_type: JoinKind::Cross,
            suffix,
            maintain_order,
            predicate: None,
            ..
        } = &self.nodes[&input]
        {
            let left = self.input_schema(&[*input_left]);
            let right = self.input_schema(&[*input_right]);
            let columns = self.expression_columns(predicate.expr);
            let uses_left = left.iter().any(|field| columns.contains(&field.name));
            let uses_right = right.iter().any(|field| {
                let mut name = field.name.clone();
                if left.iter().any(|left| left.name == name) {
                    name.push_str(suffix);
                }
                columns.contains(&name)
            });
            if uses_left && uses_right {
                return Ok(PlanNode::Join {
                    input_left: *input_left,
                    input_right: *input_right,
                    join_type: JoinKind::Cross,
                    validation: JoinValidation::default(),
                    maintain_order: *maintain_order,
                    left_on: Vec::new(),
                    right_on: Vec::new(),
                    suffix: suffix.clone(),
                    predicate: Some(predicate),
                    coalesce: Some(false),
                    schema,
                });
            }
        }
        Ok(PlanNode::Filter {
            input,
            predicate,
            schema,
        })
    }

    fn join(
        &mut self,
        id: NodeId,
        node: &Object<'py>,
        schema: Vec<FieldSchema>,
    ) -> PyResult<PlanNode> {
        let input_left = attr(node, "input_left")?;
        let input_right = attr(node, "input_right")?;
        let left_schema = self.input_schema(&[input_left]);
        let right_schema = self.input_schema(&[input_right]);
        let mut left_on = self.named_exprs(&node.getattr("left_on")?, &left_schema)?;
        let mut right_on = self.named_exprs(&node.getattr("right_on")?, &right_schema)?;

        let options = node.getattr("options")?;
        let how = options.get_item(0)?;
        let name = if how.is_instance_of::<PyTuple>() {
            item(&how, 0)?
        } else {
            how.extract::<String>()?
        };
        let join_type = match name.as_str() {
            "Inner" => JoinKind::Inner,
            "Left" => JoinKind::Left,
            "Right" => JoinKind::Right,
            "Full" => JoinKind::Full,
            "Semi" => JoinKind::Semi,
            "Anti" => JoinKind::Anti,
            "Cross" => JoinKind::Cross,
            "AsOf" => {
                for (position, keys) in [(4, &mut left_on), (5, &mut right_on)] {
                    if let Some(by) = item::<Option<Vec<String>>>(&how, position)? {
                        keys.extend(by.into_iter().map(|name| self.column(name)));
                    }
                }
                JoinKind::AsOf
            }
            "IEJoin" => JoinKind::IeJoin,
            _ => JoinKind::Other(name),
        };
        let suffix: String = item(&options, 3)?;
        let maintain_order = match item::<String>(&options, 5)?.as_str() {
            "left" => JoinOrder::Left,
            "right" => JoinOrder::Right,
            "left_right" => JoinOrder::LeftRight,
            "right_left" => JoinOrder::RightLeft,
            _ => JoinOrder::None,
        };
        let validation = if matches!(join_type, JoinKind::Left | JoinKind::Right) {
            self.join_validation(id)?
        } else {
            JoinValidation::default()
        };
        let mut scope = left_schema.clone();
        for mut field in right_schema {
            if left_schema.iter().any(|left| left.name == field.name) {
                field.name.push_str(&suffix);
            }
            scope.push(field);
        }

        Ok(PlanNode::Join {
            input_left,
            input_right,
            left_on,
            right_on,
            join_type,
            validation,
            maintain_order,
            suffix,
            predicate: self.optional_expr(node, "predicate", &scope)?,
            coalesce: item(&options, 4)?,
            schema,
        })
    }

    fn group_by(&mut self, node: &Object<'py>, schema: Vec<FieldSchema>) -> PyResult<PlanNode> {
        let input = attr(node, "input")?;
        let scope = self.input_schema(&[input]);
        let mut keys = self.named_exprs(&node.getattr("keys")?, &scope)?;
        let options = node.getattr("options")?;
        let mut kind = GroupKind::Keys;
        for (name, group_kind) in [
            ("dynamic", GroupKind::Dynamic),
            ("rolling", GroupKind::Rolling),
        ] {
            if let Some(options) = opt_attr::<Object<'py>>(&options, name)? {
                kind = group_kind;
                let index: String = attr(&options, "index_column")?;
                if !keys.iter().any(|key| key.output_name == index) {
                    let column = self.column(index.clone());
                    let label = opt_attr::<String>(&options, "label")?;
                    keys.push(match label.as_deref() {
                        Some(label @ ("left" | "right")) => self.transformation(
                            index.clone(),
                            format!("dynamic group {label} boundary"),
                            vec![column.expr],
                        ),
                        _ => column,
                    });
                }
                if opt_attr(&options, "include_boundaries")?.unwrap_or(false) {
                    for name in ["_lower_boundary", "_upper_boundary"] {
                        let column = self.column(index.clone());
                        keys.push(self.transformation(name.into(), name.into(), vec![column.expr]));
                    }
                }
            }
        }
        Ok(PlanNode::GroupBy {
            input,
            kind,
            maintain_order: opt_attr(node, "maintain_order")?.unwrap_or_default(),
            keys,
            aggs: self.named_exprs(&node.getattr("aggs")?, &scope)?,
            schema,
        })
    }

    fn map_function(&self, node: &Object<'py>, schema: Vec<FieldSchema>) -> PyResult<PlanNode> {
        let input = attr(node, "input")?;
        let function = node.getattr("function")?;
        let name: String = item(&function, 0)?;
        let function = match name.as_str() {
            "unpivot" => MapFunctionKind::Unpivot {
                index: item(&function, 1)?,
                on: item(&function, 2)?,
                variable_name: item::<Option<String>>(&function, 3)?
                    .unwrap_or_else(|| "variable".into()),
                value_name: item::<Option<String>>(&function, 4)?.unwrap_or_else(|| "value".into()),
            },
            "explode" => {
                let options = (item::<bool>(&function, 2)?, item::<bool>(&function, 3)?);
                MapFunctionKind::Explode {
                    columns: item(&function, 1)?,
                    preserves_rows: options.0 && options.1,
                    options: Some(options),
                }
            }
            "unnest" => MapFunctionKind::Unnest {
                columns: item(&function, 1)?,
                separator: if function.len()? > 2 {
                    item(&function, 2)?
                } else {
                    None
                },
            },
            "rename" => MapFunctionKind::Rename {
                existing: item(&function, 1)?,
                new_names: item(&function, 2)?,
            },
            "row_index" => MapFunctionKind::RowIndex {
                name: item(&function, 1)?,
                offset: item::<Option<u32>>(&function, 2)?.unwrap_or_default(),
            },
            "rechunk" => MapFunctionKind::Rechunk,
            "hint" | "hint_sorted" => MapFunctionKind::Hint,
            _ => MapFunctionKind::Other { name },
        };
        Ok(PlanNode::MapFunction {
            input,
            function,
            schema,
        })
    }
}

fn sink_target(value: &Value) -> (Option<String>, Option<String>) {
    let sink = value.get("File").or_else(|| value.get("Partitioned"));
    let Some(sink) = sink else {
        return (None, None);
    };
    let target = sink.get("target").or_else(|| sink.get("base_path"));
    let uri = target.and_then(|target| target.as_str().or_else(|| target["inner"].as_str()));
    let format = &sink["file_format"];
    let format = format
        .as_str()
        .or_else(|| format.as_object()?.keys().next().map(String::as_str));
    (uri.map(str::to_owned), format.map(str::to_ascii_lowercase))
}

pub(crate) fn kind(object: &Object<'_>) -> PyResult<String> {
    object.get_type().name()?.extract()
}

fn attr<'py, T: for<'a> FromPyObject<'a, 'py>>(object: &Object<'py>, name: &str) -> PyResult<T> {
    object.getattr(name)?.extract().map_err(Into::into)
}

fn opt_attr<'py, T: for<'a> FromPyObject<'a, 'py>>(
    object: &Object<'py>,
    name: &str,
) -> PyResult<Option<T>> {
    match object.getattr(name) {
        Ok(value) => value.extract().map_err(Into::into),
        Err(error) if error.is_instance_of::<PyAttributeError>(object.py()) => Ok(None),
        Err(error) => Err(error),
    }
}

fn item<'py, T: for<'a> FromPyObject<'a, 'py>>(object: &Object<'py>, index: usize) -> PyResult<T> {
    object.get_item(index)?.extract().map_err(Into::into)
}

fn string(object: &Object<'_>) -> PyResult<String> {
    object.str()?.extract()
}

fn node_schema(nt: &Object<'_>) -> PyResult<Vec<FieldSchema>> {
    nt.call_method0("get_schema")?
        .cast_into::<PyDict>()?
        .iter()
        .map(|(name, dtype)| field_schema(name.extract()?, &dtype))
        .collect()
}

fn field_schema(name: String, dtype: &Object<'_>) -> PyResult<FieldSchema> {
    let dtype_name = string(dtype)?;
    let children = if dtype_name.starts_with("Struct(") {
        let fields: Vec<Object<'_>> = attr(dtype, "fields")?;
        fields
            .iter()
            .map(|field| field_schema(attr(field, "name")?, &field.getattr("dtype")?))
            .collect::<PyResult<_>>()?
    } else {
        Vec::new()
    };
    let dtype = if dtype_name.starts_with("Struct(") {
        "Struct".into()
    } else {
        dtype_name
    };
    Ok(FieldSchema {
        name,
        dtype,
        children,
    })
}
