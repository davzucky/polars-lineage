//! Evaluate the reachable plan DAG and resolve provenance to source datasets.

mod expr;
mod join;
mod map;
mod provenance;

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::error::LineageError;
use crate::ir::{
    DatasetSpec, FieldSchema, JobSpec, MapFunctionKind, NamedExpr, NodeId, OutputOverrides,
    PlanGraph, PlanNode,
};
use crate::model::{
    Confidence, DatasetId, DatasetInfo, InputFieldDep, LineageResult, OutputFieldLineage,
    Transformation, TransformationSubtype, TransformationType,
};
use crate::uri::parse_dataset_uri;

use self::expr::{column, Expressions};
use self::provenance::{normalize, Columns, Provenance};
use TransformationSubtype::{
    Filter as FilterEffect, GroupBy as GroupEffect, Identity, Sort as SortEffect,
    Transformation as Transform,
};

#[derive(Clone, Default)]
struct NodeLineage {
    columns: Columns,
    dataset_lineage: Vec<InputFieldDep>,
    // An empty source set also represents a height independent of the inputs.
    row_sources: Provenance,
}

impl NodeLineage {
    fn inherit(&mut self, inputs: &[Rc<Self>]) {
        self.dataset_lineage.extend(
            inputs
                .iter()
                .flat_map(|s| s.dataset_lineage.iter().cloned()),
        );
        self.row_sources = Provenance::merge(inputs.iter().map(|s| s.row_sources.clone()));
    }

    fn add_dataset_lineage(
        &mut self,
        value: Provenance,
        subtype: TransformationSubtype,
        description: &str,
    ) {
        self.dataset_lineage
            .extend(value.indirect(subtype, description).dependencies());
    }

    fn add_explode_cardinality(&mut self, operand: Provenance) {
        if operand.is_empty() {
            return;
        }
        let cardinality = operand.indirect(None, "explode row cardinality");
        self.dataset_lineage.extend(cardinality.dependencies());
        self.row_sources = Provenance::merge([std::mem::take(&mut self.row_sources), cardinality]);
    }
}

struct Analyzer<'a> {
    plan: &'a PlanGraph,
    memo: BTreeMap<NodeId, Rc<NodeLineage>>,
    inputs: BTreeMap<DatasetId, Vec<FieldSchema>>,
    sinks: BTreeSet<DatasetId>,
    tagged_destinations: BTreeSet<DatasetId>,
}

/// Evaluate a canonical plan. Only reachable nodes and expressions are inspected.
pub fn analyze(plan: &PlanGraph) -> Result<LineageResult, LineageError> {
    analyze_with_output(plan, &OutputOverrides::default())
}

/// Evaluate a canonical plan with per-export output overrides.
pub fn analyze_with_output(
    plan: &PlanGraph,
    output: &OutputOverrides,
) -> Result<LineageResult, LineageError> {
    let mut analyzer = Analyzer {
        plan,
        memo: BTreeMap::new(),
        inputs: BTreeMap::new(),
        sinks: BTreeSet::new(),
        tagged_destinations: BTreeSet::new(),
    };
    let root = analyzer.evaluate(plan.root)?;
    let node = &plan.nodes[&plan.root];
    let output_id = analyzer.destination(node, output)?;
    let job = plan.job.clone().unwrap_or_else(|| JobSpec {
        namespace: output_id.namespace.clone(),
        name: output_id.name.clone(),
    });
    let schema = match node {
        PlanNode::DataFrameScan {
            projection: Some(projection),
            schema,
            ..
        } => {
            let by_name: BTreeMap<_, _> = schema.iter().map(|f| (f.name.as_str(), f)).collect();
            projection
                .iter()
                .map(|name| by_name[name.as_str()].clone())
                .collect()
        }
        _ => node.schema().to_vec(),
    };
    Ok(LineageResult {
        inputs: analyzer
            .inputs
            .into_iter()
            .map(|(id, schema)| DatasetInfo { id, schema })
            .collect(),
        output: DatasetInfo {
            id: output_id,
            schema,
        },
        fields: root
            .columns
            .iter()
            .map(|(name, value)| {
                let confidence = if value.inferred {
                    Confidence::Inferred
                } else {
                    Confidence::Exact
                };
                (
                    name.clone(),
                    OutputFieldLineage {
                        output_field: name.clone(),
                        input_fields: value.dependencies(),
                        confidence,
                    },
                )
            })
            .collect(),
        dataset_lineage: root.dataset_lineage.clone(),
        job,
    })
}

impl Analyzer<'_> {
    fn evaluate(&mut self, id: NodeId) -> Result<Rc<NodeLineage>, LineageError> {
        let order = postorder(
            id,
            |id| self.memo.contains_key(&id),
            |id| self.children(id),
            LineageError::PlanCycle,
        )?;
        for node in order {
            let value = self.evaluate_node(node)?;
            self.memo.insert(node, Rc::new(value));
        }
        Ok(self.get(id))
    }

    fn get(&self, id: NodeId) -> Rc<NodeLineage> {
        Rc::clone(&self.memo[&id])
    }

    fn children(&self, id: NodeId) -> Result<Vec<NodeId>, LineageError> {
        use PlanNode::*;

        let node = self
            .plan
            .nodes
            .get(&id)
            .ok_or(LineageError::MissingNode(id))?;
        Ok(match node {
            Scan { .. } | DataFrameScan { .. } | PythonScan { .. } => vec![],
            Cache { cache_id, .. } if self.plan.source_tags.contains_key(cache_id) => vec![],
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
                vec![*input_left, *input_right]
            }
            Union { inputs, .. } | HConcat { inputs, .. } | Opaque { inputs, .. } => inputs.clone(),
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
            | Sink { input, .. } => vec![*input],
        })
    }

    fn evaluate_node(&mut self, id: NodeId) -> Result<NodeLineage, LineageError> {
        use PlanNode::*;

        let node = self
            .plan
            .nodes
            .get(&id)
            .ok_or(LineageError::MissingNode(id))?;
        let schema = node.schema();
        let mut value = match node {
            Scan {
                paths,
                schema,
                predicate,
                row_index,
                include_file_paths,
                ..
            } => {
                let datasets = if paths.is_empty() {
                    vec![parse_dataset_uri(None, &format!("scan_{id}"), None)]
                } else {
                    paths
                        .iter()
                        .map(|path| parse_dataset_uri(Some(path), &format!("scan_{id}"), None))
                        .collect()
                };
                let generated = row_index
                    .iter()
                    .chain(include_file_paths)
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                let mut value = self.source(datasets, schema, &generated);
                self.scan_filter(id, &mut value, predicate.as_ref())?;
                value
            }
            DataFrameScan {
                scan_id,
                schema,
                projection,
                selection,
            } => {
                let dataset = parse_dataset_uri(None, &format!("dataframe_{scan_id}"), None);
                let mut value = self.source(vec![dataset], schema, &[]);
                self.scan_filter(id, &mut value, selection.as_ref())?;
                if let Some(projection) = projection {
                    value.columns = project(
                        &mut value.columns,
                        id,
                        projection.iter().map(String::as_str),
                    )?;
                }
                value
            }
            PythonScan {
                source_name,
                schema,
                predicate,
            } => {
                let fallback = format!("scan_{id}");
                let dataset = parse_dataset_uri(
                    None,
                    source_name.as_deref().unwrap_or(&fallback),
                    Some("polars://python"),
                );
                let mut value = self.source(vec![dataset], schema, &[]);
                self.scan_filter(id, &mut value, predicate.as_ref())?;
                value
            }
            Cache { cache_id, .. } if self.plan.source_tags.contains_key(cache_id) => {
                let tag = &self.plan.source_tags[cache_id];
                if let Some(dest) = &tag.destination {
                    self.tagged_destinations.insert(dataset_spec(dest));
                }
                self.source(
                    vec![parse_dataset_uri(
                        tag.uri.as_deref(),
                        &tag.name,
                        tag.namespace.as_deref(),
                    )],
                    schema,
                    &[],
                )
            }
            Join { .. } => self.join(id, node)?,
            Opaque {
                inputs,
                description,
                ..
            } if inputs.is_empty() && !schema.is_empty() => {
                // Some scans (for example CSV backed by BytesIO) expose a schema
                // but no inspectable source handle.
                let dataset = parse_dataset_uri(None, &format!("scan_{id}"), None);
                let mut value = self.source(vec![dataset], schema, &[]);
                let description = format!("inferred: {description}");
                for column in value.columns.values_mut() {
                    *column = std::mem::take(column).direct(Transform, &description, false);
                    column.inferred = true;
                }
                value
            }
            Union { inputs, .. } | HConcat { inputs, .. } | Opaque { inputs, .. } => {
                let branches: Vec<_> = inputs.iter().map(|&input| self.get(input)).collect();
                let mut value = NodeLineage::default();
                value.inherit(&branches);
                match node {
                    Union { .. } => value.columns = union_columns(schema, &branches),
                    HConcat { .. } => {
                        for field in schema {
                            let mut matches = branches
                                .iter()
                                .filter_map(|branch| branch.columns.get(&field.name));
                            let source = matches.next().ok_or_else(|| missing(id, &field.name))?;
                            if matches.next().is_some() {
                                return Err(LineageError::AmbiguousColumn {
                                    node: id,
                                    column: field.name.clone(),
                                });
                            }
                            value.columns.insert(field.name.clone(), source.clone());
                        }
                    }
                    Opaque { description, .. } => {
                        value.columns = opaque_columns(schema, &branches, description);
                    }
                    _ => unreachable!(),
                }
                value
            }
            MergeSorted {
                input_left,
                input_right,
                key,
                ..
            } => {
                let branches = [self.get(*input_left), self.get(*input_right)];
                let keys = branches
                    .iter()
                    .map(|branch| column(&branch.columns, id, key).cloned())
                    .collect::<Result<Vec<_>, _>>()?;
                let mut value = NodeLineage {
                    columns: union_columns(schema, &branches),
                    ..NodeLineage::default()
                };
                value.inherit(&branches);
                value.add_dataset_lineage(Provenance::merge(keys), SortEffect, "merge sorted");
                value
            }
            Select { input, exprs, .. }
            | HStack { input, exprs, .. }
            | Reduce { input, exprs, .. } => {
                let upstream = self.get(*input);
                let mut expressions = self.expressions(id, &upstream);
                let columns = expressions.named(exprs)?;
                let mut value = if matches!(node, HStack { .. }) {
                    upstream.as_ref().clone()
                } else {
                    NodeLineage {
                        dataset_lineage: upstream.dataset_lineage.clone(),
                        ..NodeLineage::default()
                    }
                };
                if matches!(node, Select { .. }) {
                    let (inherit, exploded) = expressions.projection_height(exprs)?;
                    if inherit {
                        value.row_sources = upstream.row_sources.clone();
                    }
                    value.add_explode_cardinality(exploded);
                }
                value.columns.extend(columns);
                value
            }
            SimpleProjection { input, columns, .. } => {
                let mut value = self.get(*input).as_ref().clone();
                value.columns =
                    project(&mut value.columns, id, columns.iter().map(String::as_str))?;
                value
            }
            PlanNode::Filter {
                input, predicate, ..
            } => {
                let mut value = self.get(*input).as_ref().clone();
                self.scan_filter(id, &mut value, Some(predicate))?;
                value
            }
            PlanNode::Sort { input, by, .. } => {
                let mut value = self.get(*input).as_ref().clone();
                let deps = self
                    .expressions(id, &value)
                    .named(by)?
                    .into_iter()
                    .map(|(_, dep)| dep);
                value.add_dataset_lineage(Provenance::merge(deps), SortEffect, "sort");
                value
            }
            PlanNode::GroupBy {
                input, keys, aggs, ..
            } => {
                let upstream = self.get(*input);
                let mut expressions = self.expressions(id, &upstream);
                let keys = expressions.named(keys)?;
                let aggs = expressions.named(aggs)?;
                let key_deps = Provenance::merge(keys.iter().map(|(_, value)| value.clone()));
                let mut value = NodeLineage {
                    columns: keys.into_iter().chain(aggs).collect(),
                    dataset_lineage: upstream.dataset_lineage.clone(),
                    row_sources: upstream.row_sources.clone(),
                };
                value.add_dataset_lineage(key_deps, GroupEffect, "group by");
                value
            }
            Distinct { input, subset, .. } => {
                let mut value = self.get(*input).as_ref().clone();
                let keys = match subset {
                    Some(subset) => subset
                        .iter()
                        .map(|name| column(&value.columns, id, name).cloned())
                        .collect::<Result<Vec<_>, _>>()?,
                    None => value.columns.values().cloned().collect(),
                };
                value.add_dataset_lineage(Provenance::merge(keys), FilterEffect, "distinct");
                value
            }
            MapFunction {
                input, function, ..
            } => {
                let upstream = self.get(*input);
                let columns = map::map_columns(
                    id,
                    function,
                    schema,
                    self.plan.nodes[input].schema(),
                    &upstream,
                )?;
                let mut value = NodeLineage {
                    columns,
                    dataset_lineage: upstream.dataset_lineage.clone(),
                    row_sources: upstream.row_sources.clone(),
                };
                if let MapFunctionKind::Explode { columns } = function {
                    let exploded = columns
                        .iter()
                        .map(|name| column(&upstream.columns, id, name).cloned())
                        .collect::<Result<Vec<_>, _>>()?;
                    value.add_explode_cardinality(Provenance::merge(exploded));
                }
                value
            }
            Sink {
                input, target_uri, ..
            } => {
                if let Some(uri) = target_uri {
                    self.sinks
                        .insert(parse_dataset_uri(Some(uri), "output", None));
                }
                self.get(*input).as_ref().clone()
            }
            Cache { input, .. } | Slice { input, .. } => self.get(*input).as_ref().clone(),
        };

        // A projected in-memory scan declares its physical schema plus a separate output projection.
        if !matches!(
            node,
            DataFrameScan {
                projection: Some(_),
                ..
            }
        ) {
            value.columns = project(
                &mut value.columns,
                id,
                schema.iter().map(|f| f.name.as_str()),
            )?;
        }
        normalize(&mut value.dataset_lineage);
        Ok(value)
    }

    fn expressions<'a>(&'a self, id: NodeId, input: &'a NodeLineage) -> Expressions<'a> {
        Expressions::new(&self.plan.exprs, &input.columns, &input.row_sources, id)
    }

    fn scan_filter(
        &self,
        id: NodeId,
        value: &mut NodeLineage,
        predicate: Option<&NamedExpr>,
    ) -> Result<(), LineageError> {
        if let Some(predicate) = predicate {
            let deps = self.expressions(id, value).value(predicate.expr)?;
            value.add_dataset_lineage(deps, FilterEffect, "filter predicate");
        }
        Ok(())
    }

    fn source(
        &mut self,
        datasets: Vec<DatasetId>,
        schema: &[FieldSchema],
        generated: &[&str],
    ) -> NodeLineage {
        let ids: BTreeSet<_> = datasets.into_iter().collect();
        for id in &ids {
            let fields = schema
                .iter()
                .filter(|f| !generated.contains(&f.name.as_str()));
            let stored = self.inputs.entry(id.clone()).or_default();
            merge_schema(stored, fields);
        }
        let columns = schema
            .iter()
            .map(|field| {
                let provenance = if generated.contains(&field.name.as_str()) {
                    Provenance::default()
                } else {
                    Provenance::source(
                        &ids,
                        &field.name,
                        Transformation {
                            r#type: TransformationType::Direct,
                            subtype: Some(Identity),
                            description: "identity".into(),
                            masking: false,
                        },
                    )
                    .with_source_members(&field.children)
                };
                (field.name.clone(), provenance)
            })
            .collect();
        NodeLineage {
            columns,
            // A row count always reads the dataset's rows. Operators can add field influences.
            row_sources: Provenance::source(
                &ids,
                "*",
                Transformation {
                    r#type: TransformationType::Direct,
                    subtype: Some(TransformationSubtype::Aggregation),
                    description: "len".into(),
                    masking: true,
                },
            ),
            ..NodeLineage::default()
        }
    }

    fn destination(
        &self,
        root: &PlanNode,
        output: &OutputOverrides,
    ) -> Result<DatasetId, LineageError> {
        let mut id = if let Some(uri) = &output.uri {
            let base = self.plan.destination.as_ref();
            parse_dataset_uri(
                Some(uri),
                base.map_or("output", |spec| spec.name.as_str()),
                base.and_then(|spec| spec.namespace.as_deref()),
            )
        } else {
            self.base_destination(root, output)?
        };
        if let Some(name) = &output.name {
            id.name.clone_from(name);
        }
        if let Some(namespace) = &output.namespace {
            id.namespace.clone_from(namespace);
        }
        Ok(id)
    }

    fn base_destination(
        &self,
        root: &PlanNode,
        output: &OutputOverrides,
    ) -> Result<DatasetId, LineageError> {
        if let Some(spec) = &self.plan.destination {
            return Ok(dataset_spec(spec));
        }
        if let PlanNode::Sink {
            target_uri: Some(uri),
            ..
        } = root
        {
            return Ok(parse_dataset_uri(Some(uri), "output", None));
        }
        for candidates in [&self.sinks, &self.tagged_destinations] {
            let mut candidates = candidates.iter();
            let Some(id) = candidates.next() else {
                continue;
            };
            if candidates.any(|candidate| {
                (output.name.is_none() && candidate.name != id.name)
                    || (output.namespace.is_none() && candidate.namespace != id.namespace)
            }) {
                return Err(LineageError::InvalidNode {
                    node: self.plan.root,
                    reason: "multiple implicit destinations; supply a plan destination",
                });
            }
            return Ok(id.clone());
        }
        Ok(parse_dataset_uri(None, "output", None))
    }
}

/// Depth-first traversal with explicit enter/leave frames. Query and expression
/// depth can exceed the host thread's stack size.
fn postorder(
    root: usize,
    memoized: impl Fn(usize) -> bool,
    children: impl Fn(usize) -> Result<Vec<usize>, LineageError>,
    cycle: impl Fn(usize) -> LineageError,
) -> Result<Vec<usize>, LineageError> {
    enum Visit {
        Enter(usize),
        Leave(usize),
    }
    let mut stack = vec![Visit::Enter(root)];
    let mut active = BTreeSet::new();
    let mut visited = BTreeSet::new();
    let mut order = Vec::new();
    while let Some(frame) = stack.pop() {
        match frame {
            Visit::Enter(id) if memoized(id) || visited.contains(&id) => {}
            Visit::Enter(id) => {
                if !active.insert(id) {
                    return Err(cycle(id));
                }
                stack.push(Visit::Leave(id));
                stack.extend(children(id)?.into_iter().rev().map(Visit::Enter));
            }
            Visit::Leave(id) => {
                active.remove(&id);
                visited.insert(id);
                order.push(id);
            }
        }
    }
    Ok(order)
}

fn dataset_spec(spec: &DatasetSpec) -> DatasetId {
    parse_dataset_uri(spec.uri.as_deref(), &spec.name, spec.namespace.as_deref())
}

fn merge_schema<'a>(
    stored: &mut Vec<FieldSchema>,
    incoming: impl Iterator<Item = &'a FieldSchema>,
) {
    let mut positions: BTreeMap<String, usize> = stored
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name.clone(), index))
        .collect();
    for field in incoming {
        if let Some(&index) = positions.get(&field.name) {
            merge_schema(&mut stored[index].children, field.children.iter());
        } else {
            positions.insert(field.name.clone(), stored.len());
            stored.push(field.clone());
        }
    }
}

fn missing(node: NodeId, name: &str) -> LineageError {
    LineageError::MissingColumn {
        node,
        column: name.into(),
    }
}

fn project<'a>(
    columns: &mut Columns,
    id: NodeId,
    names: impl Iterator<Item = &'a str>,
) -> Result<Columns, LineageError> {
    let mut result = Columns::new();
    for name in names {
        if result.contains_key(name) {
            return Err(LineageError::AmbiguousColumn {
                node: id,
                column: name.into(),
            });
        }
        result.insert(
            name.into(),
            columns.remove(name).ok_or_else(|| missing(id, name))?,
        );
    }
    Ok(result)
}

fn union_columns(schema: &[FieldSchema], branches: &[Rc<NodeLineage>]) -> Columns {
    schema
        .iter()
        .map(|field| {
            let sources = branches
                .iter()
                .filter_map(|branch| branch.columns.get(&field.name).cloned());
            (field.name.clone(), Provenance::merge(sources))
        })
        .collect()
}

fn opaque_columns(
    schema: &[FieldSchema],
    inputs: &[Rc<NodeLineage>],
    description: &str,
) -> Columns {
    let inferred = format!("inferred: {description}");
    // An opaque transformation can replace values while keeping names and types.
    let mut all = Provenance::merge(
        inputs
            .iter()
            .flat_map(|branch| branch.columns.values().cloned()),
    )
    .direct(Transform, &inferred, false);
    all.inferred = true;
    schema
        .iter()
        .map(|field| (field.name.clone(), all.clone()))
        .collect()
}
