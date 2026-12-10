//! Canonical query plan and expression arenas populated by an upstream adapter.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub type NodeId = usize;
pub type ExprId = usize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanGraph {
    pub root: NodeId,
    pub nodes: BTreeMap<NodeId, PlanNode>,
    pub exprs: BTreeMap<ExprId, ExprNode>,
    pub source_tags: BTreeMap<u128, SourceTag>,
    pub destination: Option<DatasetSpec>,
    pub job: Option<JobSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldSchema {
    pub name: String,
    pub dtype: String,
    #[serde(default)]
    pub children: Vec<FieldSchema>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceTag {
    pub name: String,
    pub uri: Option<String>,
    pub namespace: Option<String>,
    pub destination: Option<DatasetSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetSpec {
    pub namespace: Option<String>,
    pub name: String,
    pub uri: Option<String>,
}

/// Per-export output identity overrides.
#[derive(Debug, Default)]
pub struct OutputOverrides {
    pub name: Option<String>,
    pub uri: Option<String>,
    pub namespace: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSpec {
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NamedExpr {
    pub output_name: String,
    pub expr: ExprId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
    Cross,
    AsOf,
    IeJoin,
    Other(String),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinValidation {
    #[default]
    ManyToMany,
    ManyToOne,
    OneToMany,
    OneToOne,
    Unknown,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinOrder {
    #[default]
    None,
    Left,
    Right,
    LeftRight,
    RightLeft,
}

impl JoinOrder {
    fn is_default(&self) -> bool {
        *self == Self::None
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MapFunctionKind {
    Unpivot {
        index: Vec<String>,
        on: Vec<String>,
        variable_name: String,
        value_name: String,
    },
    Explode {
        columns: Vec<String>,
        #[serde(default)]
        preserves_rows: bool,
        // (empty_as_null, keep_nulls), if exposed by the traverser.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        options: Option<(bool, bool)>,
    },
    Unnest {
        columns: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        separator: Option<String>,
    },
    Rename {
        existing: Vec<String>,
        new_names: Vec<String>,
    },
    RowIndex {
        name: String,
        offset: u32,
    },
    Rechunk,
    Hint,
    Other {
        name: String,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupKind {
    #[default]
    Keys,
    Rolling,
    Dynamic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlanNode {
    Scan {
        /// Physical scan paths as emitted by the reader, including literal file names.
        paths: Vec<String>,
        scan_type: String,
        #[serde(default)]
        hive_columns: Vec<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        physical_schemas: BTreeMap<String, Vec<FieldSchema>>,
        schema: Vec<FieldSchema>,
        predicate: Option<NamedExpr>,
        row_index: Option<String>,
        #[serde(default)]
        include_file_paths: Option<String>,
    },
    UnresolvedIpcScan {
        schema: Vec<FieldSchema>,
        predicate: Option<NamedExpr>,
        possible_hive: bool,
        #[serde(default)]
        row_index: Option<String>,
        #[serde(default)]
        include_file_paths: Option<String>,
        #[serde(default)]
        unknown_options: bool,
    },
    /// A literal zero slice lowered to a scan by Polars before traversal.
    EmptySliceScan {
        scan_id: usize,
        schema: Vec<FieldSchema>,
    },
    /// An empty scan whose origin could not be matched against the DSL.
    UnresolvedEmptyScan {
        scan_id: usize,
        schema: Vec<FieldSchema>,
    },
    DataFrameScan {
        scan_id: usize,
        schema: Vec<FieldSchema>,
        projection: Option<Vec<String>>,
        selection: Option<NamedExpr>,
    },
    PythonScan {
        source_name: Option<String>,
        schema: Vec<FieldSchema>,
        predicate: Option<NamedExpr>,
    },
    Select {
        input: NodeId,
        exprs: Vec<NamedExpr>,
        schema: Vec<FieldSchema>,
    },
    HStack {
        input: NodeId,
        exprs: Vec<NamedExpr>,
        schema: Vec<FieldSchema>,
    },
    SimpleProjection {
        input: NodeId,
        columns: Vec<String>,
        schema: Vec<FieldSchema>,
    },
    Filter {
        input: NodeId,
        predicate: NamedExpr,
        schema: Vec<FieldSchema>,
    },
    Join {
        input_left: NodeId,
        input_right: NodeId,
        /// For as-of joins, put the primary key before any "by" keys.
        left_on: Vec<NamedExpr>,
        /// For as-of joins, put the primary key before any "by" keys.
        right_on: Vec<NamedExpr>,
        join_type: JoinKind,
        #[serde(default)]
        validation: JoinValidation,
        #[serde(default, skip_serializing_if = "JoinOrder::is_default")]
        maintain_order: JoinOrder,
        suffix: String,
        predicate: Option<NamedExpr>,
        coalesce: Option<bool>,
        schema: Vec<FieldSchema>,
    },
    GroupBy {
        input: NodeId,
        #[serde(default)]
        kind: GroupKind,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        maintain_order: bool,
        /// Include the index and any boundary expressions materialized by
        /// dynamic and rolling groups, even when Polars omits them from its keys.
        keys: Vec<NamedExpr>,
        aggs: Vec<NamedExpr>,
        schema: Vec<FieldSchema>,
    },
    Union {
        inputs: Vec<NodeId>,
        schema: Vec<FieldSchema>,
    },
    HConcat {
        inputs: Vec<NodeId>,
        #[serde(default)]
        strict: bool,
        schema: Vec<FieldSchema>,
    },
    MergeSorted {
        input_left: NodeId,
        input_right: NodeId,
        key: String,
        schema: Vec<FieldSchema>,
    },
    Distinct {
        input: NodeId,
        #[serde(default)]
        keep: Option<String>,
        subset: Option<Vec<String>>,
        schema: Vec<FieldSchema>,
    },
    Sort {
        input: NodeId,
        by: Vec<NamedExpr>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nulls_last: Option<bool>,
        schema: Vec<FieldSchema>,
    },
    Slice {
        input: NodeId,
        offset: i64,
        len: Option<usize>,
        schema: Vec<FieldSchema>,
    },
    Gather {
        input: NodeId,
        idxs: NodeId,
        #[serde(default)]
        null_on_oob: bool,
        schema: Vec<FieldSchema>,
    },
    Cache {
        input: NodeId,
        cache_id: u128,
        schema: Vec<FieldSchema>,
    },
    MapFunction {
        input: NodeId,
        function: MapFunctionKind,
        schema: Vec<FieldSchema>,
    },
    Reduce {
        input: NodeId,
        exprs: Vec<NamedExpr>,
        schema: Vec<FieldSchema>,
    },
    Sink {
        input: NodeId,
        target_uri: Option<String>,
        #[serde(default)]
        partition_keys: Vec<NamedExpr>,
        format: Option<String>,
        schema: Vec<FieldSchema>,
    },
    Opaque {
        inputs: Vec<NodeId>,
        description: String,
        schema: Vec<FieldSchema>,
    },
}

impl PlanNode {
    /// Declared output schema, except in-memory scans which may also have a projection.
    pub fn schema(&self) -> &[FieldSchema] {
        match self {
            Self::Scan { schema, .. }
            | Self::DataFrameScan { schema, .. }
            | Self::UnresolvedIpcScan { schema, .. }
            | Self::EmptySliceScan { schema, .. }
            | Self::UnresolvedEmptyScan { schema, .. }
            | Self::PythonScan { schema, .. }
            | Self::Select { schema, .. }
            | Self::HStack { schema, .. }
            | Self::SimpleProjection { schema, .. }
            | Self::Filter { schema, .. }
            | Self::Join { schema, .. }
            | Self::GroupBy { schema, .. }
            | Self::Union { schema, .. }
            | Self::HConcat { schema, .. }
            | Self::MergeSorted { schema, .. }
            | Self::Distinct { schema, .. }
            | Self::Sort { schema, .. }
            | Self::Slice { schema, .. }
            | Self::Gather { schema, .. }
            | Self::Cache { schema, .. }
            | Self::MapFunction { schema, .. }
            | Self::Reduce { schema, .. }
            | Self::Sink { schema, .. }
            | Self::Opaque { schema, .. } => schema,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum FunctionHeight {
    Elementwise,
    Preserving,
    Generating,
    Changing,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StableSortOptions {
    pub descending: Vec<bool>,
    pub nulls_last: Vec<bool>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct WindowOrderOptions {
    pub descending: bool,
    pub nulls_last: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ExprNode {
    Column(String),
    Field(String),
    Element,
    ListAgg {
        input: ExprId,
        function: ExprId,
    },
    ListEval {
        input: ExprId,
        function: ExprId,
    },
    #[serde(deserialize_with = "deserialize_literal")]
    Literal {
        value: String,
        dtype: String,
        #[serde(default)]
        is_series: bool,
        // Length of a Series or of the elements in a scalar list literal.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        known_len: Option<usize>,
        #[serde(skip_serializing_if = "Option::is_none")]
        non_null: Option<bool>,
        #[serde(default, skip_serializing_if = "is_false")]
        all_null: bool,
    },
    Alias {
        expr: ExprId,
        name: String,
    },
    BinaryExpr {
        left: ExprId,
        op: String,
        right: ExprId,
    },
    Cast {
        expr: ExprId,
        /// Resolved input dtype when needed for cast validity or container layout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_dtype: Option<String>,
        dtype: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        options: Option<u8>,
    },
    Agg {
        name: String,
        args: Vec<ExprId>,
    },
    MinMaxBy {
        name: String,
        expr: ExprId,
        by: ExprId,
    },
    Ternary {
        predicate: ExprId,
        truthy: ExprId,
        falsy: ExprId,
    },
    Window {
        function: ExprId,
        partition_by: Vec<ExprId>,
        order_by: Vec<ExprId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order_options: Option<WindowOrderOptions>,
        // Both mapping flags are set when recovery cannot disambiguate the display.
        #[serde(default)]
        explode_mapping: bool,
        #[serde(default)]
        join_mapping: bool,
        #[serde(default)]
        rolling: bool,
    },
    Function {
        name: String,
        args: Vec<ExprId>,
        #[serde(default)]
        height: FunctionHeight,
        // Elementwise functions need a complete option signature to share sort keys.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        options: Option<String>,
    },
    ConcatList {
        args: Vec<ExprId>,
        length_args: Vec<ExprId>,
    },
    ConcatArray {
        args: Vec<ExprId>,
        array_args: Vec<ExprId>,
    },
    Struct {
        fields: Vec<NamedExpr>,
    },
    StructField {
        expr: ExprId,
        name: String,
    },
    StructEval {
        expr: ExprId,
        evaluation: Vec<NamedExpr>,
        #[serde(default)]
        with_fields: bool,
    },
    Sort {
        expr: ExprId,
        #[serde(default, skip_serializing_if = "is_false")]
        descending: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nulls_last: Option<bool>,
    },
    SortBy {
        expr: ExprId,
        by: Vec<ExprId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stable: Option<StableSortOptions>,
    },
    TopKBy {
        expr: ExprId,
        k: ExprId,
        by: Vec<ExprId>,
    },
    Filter {
        input: ExprId,
        by: ExprId,
    },
    Gather {
        expr: ExprId,
        idx: ExprId,
        #[serde(default)]
        scalar: bool,
    },
    Slice {
        input: ExprId,
        offset: ExprId,
        length: ExprId,
    },
    Explode {
        expr: ExprId,
        #[serde(default)]
        preserves_rows: bool,
        // (empty_as_null, keep_nulls), if exposed by the traverser.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        options: Option<(bool, bool)>,
    },
    Len,
    Inferred {
        expr: ExprId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        null_inputs: Option<Vec<String>>,
    },
    Opaque {
        description: String,
        referenced_columns: Vec<String>,
    },
}

impl ExprNode {
    /// Whether this node can be replayed on a single list element when every
    /// operand also satisfies this check. Series literals depend on position.
    pub fn is_scalar_element_operation(&self) -> bool {
        match self {
            Self::Element
            | Self::Literal {
                is_series: false, ..
            }
            | Self::Cast { .. }
            | Self::BinaryExpr { .. }
            | Self::Ternary { .. }
            | Self::Struct { .. }
            | Self::StructField { .. }
            | Self::Alias { .. } => true,
            Self::Function {
                name,
                height: FunctionHeight::Elementwise,
                ..
            } => {
                matches!(
                    name.as_str(),
                    "BooleanFunction.IsNull"
                        | "BooleanFunction.IsNotNull"
                        | "BooleanFunction.IsNan"
                        | "BooleanFunction.IsNotNan"
                        | "BooleanFunction.Not"
                        | "ListFunction.Length"
                        | "ArrayFunction.Length"
                        | "ListEvalBroadcast"
                        | "StructFunction.MapFieldNames"
                        | "fill_null"
                        | "coalesce"
                        | "abs"
                        | "negate"
                        | "round"
                        | "clip"
                ) || (name.starts_with("StringFunction.")
                    && !matches!(
                        name.as_str(),
                        "StringFunction.ConcatVertical"
                            | "StringFunction.ContainsAny"
                            | "StringFunction.ReplaceMany"
                    ))
                    || name.starts_with("TemporalFunction.")
            }
            _ => false,
        }
    }
}

fn is_false(value: &bool) -> bool {
    !value
}

type LiteralFields = (String, String, bool, Option<usize>, Option<bool>, bool);

fn deserialize_literal<'de, D>(deserializer: D) -> Result<LiteralFields, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    struct Literal {
        value: String,
        dtype: String,
        #[serde(default)]
        is_series: bool,
        known_len: Option<usize>,
        non_null: Option<bool>,
        #[serde(default)]
        all_null: bool,
    }

    let literal = Literal::deserialize(deserializer)?;
    let non_null = literal.non_null.or_else(|| {
        if literal.is_series {
            return None;
        }
        let value = literal.value.as_str();
        let null = matches!(value, "null" | "None");
        // The old serializer used display strings for scalars and opaque objects.
        match literal.dtype.as_str() {
            "Null" => Some(false),
            "Boolean" => match value {
                "True" | "true" | "False" | "false" => Some(true),
                _ if null => Some(false),
                _ => None,
            },
            "Int8" | "Int16" | "Int32" | "Int64" | "Int128" => {
                if null {
                    Some(false)
                } else {
                    value.parse::<i128>().ok().map(|_| true)
                }
            }
            "UInt8" | "UInt16" | "UInt32" | "UInt64" | "UInt128" => {
                if null {
                    Some(false)
                } else {
                    value.parse::<u128>().ok().map(|_| true)
                }
            }
            "Float16" | "Float32" | "Float64" => {
                if null {
                    Some(false)
                } else {
                    value.parse::<f64>().ok().map(|_| true)
                }
            }
            _ => None,
        }
    });
    Ok((
        literal.value,
        literal.dtype,
        literal.is_series,
        literal.known_len,
        non_null,
        literal.all_null,
    ))
}
