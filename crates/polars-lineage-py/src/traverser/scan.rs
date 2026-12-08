use std::collections::{hash_map::Entry, BTreeMap, HashMap};
use std::path::Path;

use polars_lineage_core::uri::decode_file_path;
use pyo3::exceptions::PyNotImplementedError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::{
    plan_json::PlanWriter, unoptimized_ldf, FieldSchema, NodeId, PendingNode, PlanNode, Walker,
};

const MAX_EXPANDED_NODES: usize = 4_096;

pub(super) type PhysicalOptions = (Option<String>, Option<String>, bool);

#[derive(Clone, PartialEq, Eq)]
pub(super) struct IpcScan {
    pub paths: Vec<String>,
    pub row_index: Option<String>,
    pub include_file_paths: Option<String>,
    pub glob: bool,
    pub hive_enabled: Option<bool>,
    pub hive_columns: Vec<String>,
}

impl IpcScan {
    fn has_glob_pattern(&self) -> bool {
        self.paths.iter().any(|path| match path.split_once("://") {
            Some((scheme, rest))
                if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
            {
                let authority_path = rest.split(['?', '#']).next().unwrap_or_default();
                authority_path
                    .split_once('/')
                    .is_some_and(|(_, path)| path.contains(['*', '[']))
            }
            _ => path.contains(['*', '?', '[']),
        })
    }

    fn has_object_prefix(&self) -> bool {
        self.paths.iter().any(|path| {
            path.split_once("://").is_some_and(|(scheme, rest)| {
                !["http", "https", "file"]
                    .iter()
                    .any(|s| scheme.eq_ignore_ascii_case(s))
                    && rest.ends_with('/')
            })
        })
    }

    fn has_local_directory(&self) -> bool {
        self.paths.iter().any(|path| match path.split_once("://") {
            None => Path::new(path).is_dir(),
            Some((scheme, _)) if scheme.eq_ignore_ascii_case("file") => {
                local_file_uri_path(path).is_some_and(|path| Path::new(&path).is_dir())
            }
            Some(_) => false,
        })
    }
}

fn is_cloud_uri(path: &str) -> bool {
    path.split_once("://")
        .is_some_and(|(scheme, _)| !scheme.eq_ignore_ascii_case("file"))
}

fn decoded_ipc_path(path: &str) -> String {
    // Polars turns file URIs with percent escapes into plain local paths.
    if path
        .split_once("://")
        .is_some_and(|(scheme, rest)| scheme.eq_ignore_ascii_case("file") && rest.contains('%'))
    {
        if let Some(local) = local_file_uri_path(path) {
            return local;
        }
    }
    path.to_owned()
}

fn local_file_uri_path(uri: &str) -> Option<String> {
    let (scheme, path) = uri.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("file") {
        return None;
    }
    let path = if path.starts_with('/') {
        path
    } else {
        let (host, rest) = path.split_at(path.find('/')?);
        if !host.eq_ignore_ascii_case("localhost") {
            return None;
        }
        rest
    };
    decode_file_path(path)
}

pub(super) fn hive_columns(node: &super::Object<'_>) -> PyResult<Vec<String>> {
    let parts = node.getattr("hive_parts")?;
    if parts.is_none() {
        Ok(Vec::new())
    } else {
        parts.call_method0("columns")?.extract()
    }
}

pub(super) fn physical_schemas(
    py: Python<'_>,
    format: &str,
    paths: &[String],
    inspect_files: bool,
) -> PyResult<BTreeMap<String, Vec<FieldSchema>>> {
    let mut result = BTreeMap::new();
    if !inspect_files || !matches!(format, "parquet" | "ipc") {
        return Ok(result);
    }
    let reader = py
        .import("polars")?
        .getattr(format!("read_{format}_schema"))?;
    for path in paths {
        if is_cloud_uri(path) {
            continue;
        }
        let local = local_file_uri_path(path).unwrap_or_else(|| path.clone());
        if !Path::new(&local).is_file() {
            continue;
        }
        let file = py.import("builtins")?.call_method1("open", (local, "rb"))?;
        let schema = reader.call1((&file,));
        file.call_method0("close")?;
        let schema = schema?.cast_into::<PyDict>()?;
        let fields = schema
            .iter()
            .map(|(name, dtype)| super::field_schema(name.extract()?, &dtype))
            .collect::<PyResult<_>>()?;
        result.insert(path.clone(), fields);
    }
    Ok(result)
}

// The IPC visitor hides its sources. Use the shared Polars scan resolver
// with an explicit empty physical schema so it can expand paths and Hive
// partitions without parsing the IPC files as Parquet.
fn resolve_local_paths(py: Python<'_>, scan: &mut IpcScan) -> PyResult<()> {
    let kwargs = PyDict::new(py);
    kwargs.set_item("schema", PyDict::new(py))?;
    kwargs.set_item("glob", scan.glob)?;
    kwargs.set_item("hive_partitioning", scan.hive_enabled)?;
    let frame = py
        .import("polars")?
        .getattr("scan_parquet")?
        .call((&scan.paths,), Some(&kwargs))?;
    let visitor = unoptimized_ldf(&frame)?.call_method0("visit")?;
    let node = visitor.call_method0("view_current_node")?;
    scan.hive_columns = hive_columns(&node)?;
    scan.paths = node.getattr("paths")?.extract()?;
    Ok(())
}

impl<'py> Walker<'_, 'py> {
    pub(super) fn opaque_node(
        &mut self,
        id: NodeId,
        error: &PyErr,
        inputs: Vec<NodeId>,
        schema: Vec<FieldSchema>,
    ) -> PyResult<PlanNode> {
        let description = error.value(self.nt.py()).str()?.to_str()?.to_owned();
        if description == "ipc scan" {
            let exprs = self.nt.call_method0("get_exprs")?;
            let predicate = exprs
                .try_iter()?
                .next()
                .transpose()?
                .map(|expr| self.named_expr(&expr, &schema))
                .transpose()?;
            let scan = self.ipc_scans.get(&id);
            if let Some(scan) = scan.filter(|s| {
                let cloud = s.paths.iter().any(|p| is_cloud_uri(p));
                !(s.has_object_prefix()
                    || s.has_local_directory()
                    || cloud && (s.hive_enabled == Some(true) || s.glob && s.has_glob_pattern()))
            }) {
                return Ok(PlanNode::Scan {
                    physical_schemas: physical_schemas(
                        self.nt.py(),
                        "ipc",
                        &scan.paths,
                        !scan.hive_columns.is_empty(),
                    )?,
                    paths: scan.paths.clone(),
                    hive_columns: scan.hive_columns.clone(),
                    scan_type: "ipc".into(),
                    schema,
                    predicate,
                    row_index: scan.row_index.clone(),
                    include_file_paths: scan.include_file_paths.clone(),
                });
            }
            let options = if let Some(scan) = scan {
                Some((
                    scan.row_index.clone(),
                    scan.include_file_paths.clone(),
                    scan.hive_enabled != Some(false),
                ))
            } else {
                self.physical_ipc_options.get(&id).cloned()
            };
            let unknown_options = options.is_none();
            let (row_index, include_file_paths, possible_hive) =
                options.unwrap_or((None, None, true));
            return Ok(PlanNode::UnresolvedIpcScan {
                schema,
                predicate,
                possible_hive,
                unknown_options,
                row_index,
                include_file_paths,
            });
        }
        if let (true, [input]) = (
            error.is_instance_of::<pyo3::exceptions::PyValueError>(self.nt.py()),
            inputs.as_slice(),
        ) {
            // The payload can hide a callback or an open file. Partition key
            // expressions are available independently of the sink target.
            let mut target_uri = None;
            let mut format = None;
            if self.resolved.is_some()
                && id == self.root
                && !description.contains("in-memory sink target")
            {
                let budget = super::join_validation::SCAN_BYTE_BUDGET;
                if self.folded_plan_ir_fits(budget, 4)? {
                    let py = self.nt.py();
                    let writer = Py::new(py, PlanWriter::for_shape_preflight(budget))?;
                    self.serialize_plan("serialize_binary", writer.bind(py))?;
                    if let Some((target, kind)) = writer.borrow(py).sink_target_prefix() {
                        target_uri = Some(target);
                        format = kind;
                    };
                }
                self.nt.call_method1("set_node", (id,))?;
            }
            let mut schema = self.input_schema(&inputs);
            let keys = self.nt.call_method0("get_exprs")?;
            self.nt.call_method1("set_node", (*input,))?;
            self.explain_scope = super::ExplainScope::PartitionKey;
            let partition_keys = self.named_exprs(&keys, &schema)?;
            schema.retain(|field| {
                !partition_keys
                    .iter()
                    .any(|key| key.output_name == field.name)
            });
            self.nt.call_method1("set_node", (id,))?;
            return Ok(PlanNode::Sink {
                input: *input,
                target_uri,
                partition_keys,
                format,
                schema,
            });
        }
        let description = if description.contains("opaque python mapfunction") {
            "opaque_udf:map_batches".into()
        } else if description.starts_with("apply inside GroupBy") {
            "opaque_udf:map_groups".into()
        } else {
            description
        };
        Ok(PlanNode::Opaque {
            inputs,
            description,
            schema,
        })
    }

    pub(super) fn read_ipc_scans(
        &mut self,
        root: NodeId,
        postorder: &[PendingNode<'py>],
    ) -> PyResult<BTreeMap<NodeId, IpcScan>> {
        let py = self.nt.py();
        if !postorder.iter().any(|node| is_ipc(&node.node, py)) {
            return Ok(BTreeMap::new());
        }

        // Include tagged cache inputs here: the formatter visits them, and the
        // DSL serializer would expand them even though lineage stops at the tag.
        let mut ids = Vec::new();
        let mut inputs = HashMap::new();
        let mut sizes = HashMap::<NodeId, usize>::new();
        let mut stack = vec![(root, false)];
        while let Some((id, leaving)) = stack.pop() {
            if leaving {
                let mut size = 1usize;
                for child in &inputs[&id] {
                    let Some(child_size) = sizes.get(child) else {
                        return Ok(BTreeMap::new());
                    };
                    size = size.saturating_add(*child_size);
                }
                sizes.insert(id, size);
            } else if inputs.contains_key(&id) && !sizes.contains_key(&id) {
                // An edge back to a pending ancestor is a cycle.
                return Ok(BTreeMap::new());
            } else if let Entry::Vacant(entry) = inputs.entry(id) {
                self.nt.call_method1("set_node", (id,))?;
                let node = self.current_node()?;
                if is_ipc(&node, py) {
                    ids.push(id);
                }
                let children = self.occurrence_inputs(&node)?;
                stack.push((id, true));
                stack.extend(children.iter().rev().map(|&child| (child, false)));
                entry.insert(children);
            }
        }

        if sizes[&root] > MAX_EXPANDED_NODES {
            return Ok(BTreeMap::new());
        }
        let status = self.plan_serialization_preflight(
            true,
            None,
            super::join_validation::SCAN_BYTE_BUDGET,
            |_, _, _| Ok(()),
        )?;
        if status != super::SerializationStatus::Complete {
            if let (super::SerializationStatus::PickleBlocked, Some(resolved)) =
                (status, &self.resolved)
            {
                let mut schemas = BTreeMap::new();
                for id in ids {
                    self.nt.call_method1("set_node", (id,))?;
                    let schema = self.nt.call_method0("get_schema")?.cast_into::<PyDict>()?;
                    schemas.insert(id, schema.keys().extract::<Vec<String>>()?);
                }
                self.physical_ipc_options = py
                    .import("polars_lineage._plan_shape")?
                    .call_method1("_ipc_physical_options", (resolved, schemas))?
                    .extract()?;
            }
            return Ok(BTreeMap::new());
        }
        // Only a clean serialization rules out PipeWithSchema before another
        // plan conversion. Preflight alone sees the IR after callbacks ran.
        let Some(mut serialized) = self.serialized_ipc_scans()? else {
            return Ok(BTreeMap::new());
        };
        // The binary plan can intern shared scans while JSON expands their
        // occurrences. Use cached child edges to match the latter representation.
        let unique_ids = ids.clone();
        if ids.len() != serialized.len() {
            let leaves: std::collections::BTreeSet<_> = ids.drain(..).collect();
            let mut pending = vec![root];
            while let Some(id) = pending.pop() {
                if leaves.contains(&id) {
                    ids.push(id);
                }
                pending.extend(inputs[&id].iter().rev().copied());
            }
        }
        let mut unresolved = std::collections::BTreeSet::new();
        let mut align = ids.len() != serialized.len();
        for (index, scan) in serialized.iter_mut().enumerate() {
            let pattern = scan.has_glob_pattern();
            let directory = scan.has_local_directory();
            align |= pattern || directory;
            if (scan.glob && pattern)
                || directory
                || scan.has_object_prefix()
                || scan.hive_enabled == Some(true)
            {
                if scan.paths.iter().any(|p| is_cloud_uri(p)) {
                    unresolved.insert(index);
                    continue;
                }
                resolve_local_paths(py, scan)?;
            } else {
                scan.paths = scan
                    .paths
                    .iter()
                    .map(|path| decoded_ipc_path(path))
                    .collect();
            }
        }
        if unresolved.len() == serialized.len() && ids.len() != serialized.len() {
            return Ok(BTreeMap::new());
        }
        if (!align && unresolved.is_empty())
            || (unresolved.len() == 1 && serialized.len() == 1 && ids.len() == 1)
        {
            return Ok(consistent_scans(
                ids.into_iter().zip(serialized.into_iter().map(Some)),
            ));
        }

        let ldf = match &self.resolved {
            Some(resolved) => resolved.clone(),
            None => unoptimized_ldf(self.frame)?,
        };
        let plan: String = ldf.call_method0("describe_optimized_plan")?.extract()?;
        let mut scans = described_ipc_scans(&plan);
        if unique_ids.len() == scans.len() {
            ids = unique_ids;
        }
        if ids.len() != scans.len() {
            return Ok(BTreeMap::new());
        }
        for (&id, scan) in ids.iter().zip(&mut scans) {
            if let Some(display) = scan.row_index {
                self.nt.call_method1("set_node", (id,))?;
                let schema = self.nt.call_method0("get_schema")?.cast_into::<PyDict>()?;
                let Some((name, _)) = schema.iter().next() else {
                    return Ok(BTreeMap::new());
                };
                let name: String = name.extract()?;
                let Some(row_index) = verified_row_index(display, &name, scan.indent) else {
                    return Ok(BTreeMap::new());
                };
                scan.row_index = Some(row_index);
            }
        }

        if !unresolved.is_empty() {
            // Consume candidates in display order, including remote Hive leaves.
            // Equal URLs can belong to scans with different Hive settings.
            if let Some(aligned) = align_ipc_scans(&scans, &serialized) {
                return Ok(consistent_scans(
                    ids.into_iter().zip(aligned.into_iter().map(Some)),
                ));
            }
            // A remote pattern or Hive scan can be impossible to expand here.
            // Validate each known peer against its own displayed occurrence.
            let verified = scans.iter().map(|description| {
                if unresolved
                    .iter()
                    .any(|&i| serialized[i].paths.iter().any(|p| p == description.display))
                {
                    let mut matches = serialized.iter().filter(|s| {
                        s.paths.iter().any(|p| p == description.display)
                            && s.row_index.as_deref() == description.row_index
                    });
                    let first = matches.next()?;
                    // A unique occurrence can be identified by its verified index.
                    // Repeated URLs may differ even in options hidden by the visitor.
                    return (matches.next().is_none()
                        && first.paths.len() == 1
                        && description.count.is_none())
                    .then(|| first.clone());
                }
                let mut matches = (0..serialized.len()).filter_map(|start| {
                    let mut candidates = serialized[start..]
                        .iter()
                        .enumerate()
                        .take_while(|(offset, _)| !unresolved.contains(&(start + offset)))
                        .map(|(_, scan)| scan);
                    align_ipc_occurrence(description, &mut candidates)
                });
                let first = matches.next()?;
                matches.next().is_none().then_some(first)
            });
            return Ok(consistent_scans(ids.iter().copied().zip(verified)));
        }
        Ok(align_ipc_scans(&scans, &serialized)
            .map(|aligned| consistent_scans(ids.into_iter().zip(aligned.into_iter().map(Some))))
            .unwrap_or_default())
    }

    fn serialized_ipc_scans(&self) -> PyResult<Option<Vec<IpcScan>>> {
        let py = self.nt.py();
        let writer = Py::new(py, PlanWriter::for_ipc())?;
        if !self.serialize_plan("serialize_json", writer.bind(py))? {
            return Ok(None);
        }
        let scans = writer.borrow_mut(py).take_ipc_scans();
        Ok(scans)
    }
}

fn consistent_scans(
    occurrences: impl Iterator<Item = (NodeId, Option<IpcScan>)>,
) -> BTreeMap<NodeId, IpcScan> {
    let mut result = BTreeMap::new();
    for (id, scan) in occurrences {
        result
            .entry(id)
            .and_modify(|previous| {
                if *previous != scan {
                    *previous = None;
                }
            })
            .or_insert(scan);
    }
    result
        .into_iter()
        .filter_map(|(id, scan)| Some((id, scan?)))
        .collect()
}

pub(super) fn is_ipc(node: &PyResult<super::Object<'_>>, py: Python<'_>) -> bool {
    node.as_ref().is_err_and(|error| {
        error.is_instance_of::<PyNotImplementedError>(py)
            && error
                .value(py)
                .str()
                .and_then(|value| Ok(value.to_str()? == "ipc scan"))
                .unwrap_or(false)
    })
}

struct DescribedScan<'a> {
    display: &'a str,
    row_index: Option<&'a str>,
    count: Option<usize>,
    indent: &'a str,
}

fn described_ipc_scans(mut plan: &str) -> Vec<DescribedScan<'_>> {
    let mut scans = Vec::new();
    while let Some((prefix, rest)) = plan.split_once("Ipc SCAN [") {
        plan = rest;
        let indent = prefix.rsplit('\n').next().unwrap_or_default();
        if !indent.bytes().all(|byte| byte == b' ') {
            continue;
        }
        // The formatter writes literal filenames, including embedded newlines.
        let project = format!("]\n{indent}PROJECT ");
        let Some((display, tail)) = rest.split_once(&project) else {
            continue;
        };
        let row_index = described_row_index(tail, indent);
        let truncated = display.rsplit_once(", ... ").and_then(|(first, rest)| {
            let more: usize = rest.strip_suffix(" other sources")?.parse().ok()?;
            Some((first, more.checked_add(1)?))
        });
        let (display, count) =
            truncated.map_or((display, None), |(first, count)| (first, Some(count)));
        // The visitor reports a different error for buffers and open files.
        if !display.is_empty()
            && !display.split(", ").all(|source| {
                source == "open-file"
                    || source
                        .strip_suffix(" in-mem bytes")
                        .is_some_and(|size| size.parse::<usize>().is_ok())
            })
        {
            scans.push(DescribedScan {
                display,
                row_index,
                count,
                indent,
            });
        }
        // Resume at the closure of this scan to ignore scan-like text in paths.
        plan = tail;
    }
    scans
}

fn described_row_index<'a>(tail: &'a str, indent: &str) -> Option<&'a str> {
    let mut metadata = tail.split_once('\n')?.1;
    loop {
        let line = metadata.strip_prefix(indent)?;
        if let Some(row_index) = line.strip_prefix("ROW_INDEX: ") {
            return Some(row_index);
        }
        if !["PROJECT FIELDS: ", "SELECTION: ", "SLICE: "]
            .iter()
            .any(|prefix| line.starts_with(prefix))
        {
            return None;
        }
        metadata = metadata.split_once('\n')?.1;
    }
}

fn verified_row_index<'a>(display: &'a str, name: &str, indent: &str) -> Option<&'a str> {
    // Consume the schema name before looking for metadata, since a multiline
    // name can itself end with a newline or contain a metadata keyword.
    let tail = display.strip_prefix(name)?;
    let (offset, next) = tail.split_once('\n').unwrap_or((tail, ""));
    let valid_offset = offset.is_empty()
        || offset
            .strip_prefix(" (offset: ")
            .and_then(|offset| offset.strip_suffix(')'))
            .is_some_and(|offset| offset.parse::<u64>().is_ok());
    let end_of_value = next.is_empty()
        || next.strip_prefix(indent).is_none_or(|line| {
            ["ESTIMATED ROWS: ", "SLICE: ", "SELECTION: "]
                .iter()
                .any(|prefix| line.starts_with(prefix))
        });
    (valid_offset && end_of_value).then_some(&display[..name.len()])
}

fn align_ipc_scans(
    described: &[DescribedScan<'_>],
    serialized: &[IpcScan],
) -> Option<Vec<IpcScan>> {
    let mut serialized = serialized.iter();
    let mut aligned = Vec::new();
    for description in described {
        aligned.push(align_ipc_occurrence(description, &mut serialized)?);
    }
    // Only use serialized metadata if the entire sequence agrees with the IR,
    // allowing the coalescing that the display reports for adjacent IPC scans.
    serialized.next().is_none().then_some(aligned)
}

fn align_ipc_occurrence<'a>(
    description: &DescribedScan<'_>,
    serialized: &mut impl Iterator<Item = &'a IpcScan>,
) -> Option<IpcScan> {
    let first = serialized.next()?.clone();
    if first.row_index.as_deref() != description.row_index {
        return None;
    }
    // The IR displays the objects listed beneath a prefix. Keep the original
    // prefix and its options together as one unresolved reader occurrence.
    if let [prefix] = first.paths.as_slice() {
        if first.has_object_prefix()
            && description
                .display
                .split(", ")
                .all(|path| path.starts_with(prefix))
        {
            return Some(first);
        }
    }
    let mut paths = Vec::new();
    let mut next = &first;
    loop {
        paths.extend(next.paths.iter().cloned());
        if let Some(count) = description.count {
            if paths.first()?.as_str() != description.display || paths.len() > count {
                return None;
            }
            if paths.len() == count {
                break;
            }
        } else {
            let joined = paths.join(", ");
            if joined == description.display {
                break;
            }
            if !description.display.strip_prefix(&joined)?.starts_with(", ") {
                return None;
            }
        }
        next = serialized.next()?;
        if next.hive_enabled != first.hive_enabled
            || next.hive_columns != first.hive_columns
            || next.row_index != first.row_index
            || next.include_file_paths != first.include_file_paths
        {
            return None;
        }
    }
    Some(IpcScan {
        paths,
        row_index: first.row_index,
        include_file_paths: first.include_file_paths,
        glob: first.glob,
        hive_enabled: first.hive_enabled,
        hive_columns: first.hive_columns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;

    #[test]
    fn only_object_store_directories_are_prefixes() {
        for (path, prefix) in [
            ("s3://bucket/parts/", true),
            ("gs://bucket/", true),
            ("az://bucket/dir/", true),
            ("abfs://bucket/dir/", true),
            ("hf://bucket/dir/", true),
            ("s3://bucket/file.ipc", false),
            ("https://host/dir/", false),
            ("file:///dir/", false),
        ] {
            let scan = IpcScan {
                paths: vec![path.into()],
                glob: false,
                include_file_paths: None,
                row_index: None,
                hive_enabled: None,
                hive_columns: vec![],
            };
            assert_eq!(scan.has_object_prefix(), prefix, "{path}");
        }
    }

    #[test]
    #[cfg(not(windows))]
    fn ipc_file_uri_decoding_preserves_literal_delimiters() {
        assert_eq!(
            decoded_ipc_path("file:///data/a%20b#c?.ipc"),
            "/data/a b#c?.ipc"
        );
    }

    #[test]
    fn drive_less_file_uri_and_scan_paths_agree() {
        use polars_lineage_core::uri::parse_dataset_uri;

        let uri = "file:///data/a%20b.ipc";
        let scanned = decoded_ipc_path(uri);
        let parse = |path| parse_dataset_uri(Some(path), "fallback", None);
        assert_eq!(scanned, "/data/a b.ipc");
        assert_eq!(parse(uri), parse(&scanned));
    }

    #[test]
    fn file_uri_directories_are_local_and_object_store_globs_are_cloud() {
        let directory = std::env::current_dir().unwrap();
        let uri = Url::from_directory_path(directory).unwrap().to_string();
        let localhost = uri.replacen("file://", "file://localhost", 1);
        for path in [uri, localhost] {
            assert!(!is_cloud_uri(&path));
            let scan = IpcScan {
                paths: vec![path],
                row_index: None,
                include_file_paths: None,
                glob: true,
                hive_enabled: None,
                hive_columns: Vec::new(),
            };
            assert!(scan.has_local_directory());
        }
        for scheme in ["s3", "gs", "az", "abfs", "abfss", "http", "https", "hf"] {
            assert!(is_cloud_uri(&format!("{scheme}://bucket/*.ipc")));
        }
    }
}
