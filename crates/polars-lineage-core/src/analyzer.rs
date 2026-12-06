//! Evaluate the reachable plan DAG and resolve provenance to source datasets.

mod expr;
mod join;
mod map;
mod provenance;

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::error::LineageError;
use crate::ir::{DatasetSpec, FieldSchema, JobSpec, NamedExpr, NodeId, PlanGraph, PlanNode};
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
}

impl NodeLineage {
    fn inherit(&mut self, inputs: &[Rc<Self>]) {
        self.dataset_lineage.extend(
            inputs
                .iter()
                .flat_map(|s| s.dataset_lineage.iter().cloned()),
        );
    }

    fn add_dataset_lineage(
        &mut self,
        value: Provenance,
        subtype: TransformationSubtype,
        description: &str,
    ) {
        self.dataset_lineage
            .extend(value.indirect(subtype, description).deps);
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
    let mut analyzer = Analyzer {
        plan,
        memo: BTreeMap::new(),
        inputs: BTreeMap::new(),
        sinks: BTreeSet::new(),
        tagged_destinations: BTreeSet::new(),
    };
    let root = analyzer.evaluate(plan.root)?;
    let node = &plan.nodes[&plan.root];
    let output_id = analyzer.destination(node)?;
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
                        input_fields: value.deps.clone(),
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
                let value = Rc::new(self.source(vec![dataset], schema, &[]));
                NodeLineage {
                    columns: opaque_columns(schema, &[(&value, schema)], description),
                    ..NodeLineage::default()
                }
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
                        let inputs = branches
                            .iter()
                            .zip(inputs)
                            .map(|(branch, input)| {
                                (branch.as_ref(), self.plan.nodes[input].schema())
                            })
                            .collect::<Vec<_>>();
                        value.columns = opaque_columns(schema, &inputs, description);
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
                let exprs = self.expressions(id, &upstream.columns).named(exprs)?;
                let mut value = if matches!(node, HStack { .. }) {
                    upstream.as_ref().clone()
                } else {
                    NodeLineage {
                        columns: Columns::new(),
                        dataset_lineage: upstream.dataset_lineage.clone(),
                    }
                };
                value.columns.extend(exprs);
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
                    .expressions(id, &value.columns)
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
                let mut expressions = self.expressions(id, &upstream.columns);
                let keys = expressions.named(keys)?;
                let aggs = expressions.named(aggs)?;
                let key_deps = Provenance::merge(keys.iter().map(|(_, value)| value.clone()));
                let mut value = NodeLineage {
                    columns: keys.into_iter().chain(aggs).collect(),
                    dataset_lineage: upstream.dataset_lineage.clone(),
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
                NodeLineage {
                    columns,
                    dataset_lineage: upstream.dataset_lineage.clone(),
                }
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

    fn expressions<'a>(&'a self, id: NodeId, columns: &'a Columns) -> Expressions<'a> {
        Expressions::new(&self.plan.exprs, columns, id)
    }

    fn scan_filter(
        &self,
        id: NodeId,
        value: &mut NodeLineage,
        predicate: Option<&NamedExpr>,
    ) -> Result<(), LineageError> {
        if let Some(predicate) = predicate {
            let deps = self.expressions(id, &value.columns).value(predicate.expr)?;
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
                let deps = if generated.contains(&field.name.as_str()) {
                    Vec::new()
                } else {
                    ids.iter()
                        .map(|dataset| InputFieldDep {
                            dataset: dataset.clone(),
                            field: field.name.clone(),
                            transformations: vec![Transformation {
                                r#type: TransformationType::Direct,
                                subtype: Identity,
                                description: "identity".into(),
                                masking: false,
                            }],
                        })
                        .collect()
                };
                (
                    field.name.clone(),
                    Provenance {
                        deps,
                        inferred: false,
                    },
                )
            })
            .collect();
        NodeLineage {
            columns,
            ..NodeLineage::default()
        }
    }

    fn destination(&self, root: &PlanNode) -> Result<DatasetId, LineageError> {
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
            if candidates.len() > 1 {
                return Err(LineageError::InvalidNode {
                    node: self.plan.root,
                    reason: "multiple implicit destinations; supply a plan destination",
                });
            }
            if let Some(id) = candidates.first() {
                return Ok(id.clone());
            }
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
    inputs: &[(&NodeLineage, &[FieldSchema])],
    description: &str,
) -> Columns {
    let inferred = format!("inferred: {description}");
    let all = Provenance::merge(
        inputs
            .iter()
            .flat_map(|(branch, _)| branch.columns.values().cloned()),
    );
    schema
        .iter()
        .map(|field| {
            let matching = inputs
                .iter()
                .filter_map(|(branch, input_schema)| {
                    input_schema
                        .contains(field)
                        .then(|| branch.columns.get(&field.name))
                        .flatten()
                        .cloned()
                })
                .collect::<Vec<_>>();
            let mut value = if matching.is_empty() {
                all.clone()
            } else {
                Provenance::merge(matching)
            }
            .direct(Transform, &inferred, false);
            value.inferred = true;
            (field.name.clone(), value)
        })
        .collect()
}
