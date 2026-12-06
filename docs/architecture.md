# `polars-lineage` v2 Architecture

`polars-lineage` v2 extracts deterministic, column-level lineage from **any** Polars v2 `LazyFrame` plan—without executing the query, without monkey-patching Polars internals, and without brittle regex parsing of `explain()` text output—and emits spec-compliant [OpenLineage](https://openlineage.io/) `2-0-2` events alongside JSON, Markdown/Mermaid, and Graphviz DOT exports.

---

## 1. System Overview

```mermaid
flowchart LR
    subgraph PyUser["User Code (Polars v2)"]
        LF["pl.LazyFrame DAG<br/>(scans, joins, group_by, SQLContext, sinks)"]
        TAG["lf.lineage.add_source(...)<br/>Zero-monkey-patch Cache(id_) tag"]
        LF --- TAG
    end

    subgraph PyPkg["python/polars_lineage"]
        NS["LazyFrame.lineage Namespace<br/>add_source · set_destination · set_job<br/>extract · to_openlineage · to_markdown · to_dot"]
        REG["Cache-ID Source Registry<br/>cache_id -> SourceMetadata"]
        NS <--> REG
    end

    subgraph PyO3["crates/polars-lineage-py (PyO3 + Maturin)"]
        TRAV["Polars v2 NodeTraverser Bridge<br/>lf._ldf.with_optimizations(QueryOptFlags.none()).visit()"]
        WALK["IR & Expr Walker<br/>19 _ir_nodes + _expr_nodes + UDF fallback"]
        TRAV --> WALK
    end

    subgraph Core["crates/polars-lineage-core (Pure Rust)"]
        IR["Canonical Typed IR<br/>PlanGraph · PlanNode · ExprNode"]
        URI["OpenLineage URI / Dataset Resolver<br/>namespace + name (cloud, DB, file, memory)"]
        DAG["DAG Column Lineage Analyzer<br/>DIRECT & INDIRECT propagation"]
        EMIT["Deterministic Emitters<br/>OpenLineage 2-0-2 · JSON · Markdown · DOT"]
        IR --> DAG
        URI --> DAG
        DAG --> EMIT
    end

    LF --> NS
    NS --> TRAV
    REG -. "cache_id metadata map" .-> WALK
    WALK --> IR
    EMIT --> OUT["OpenLineage RunEvent (2-0-2)<br/>ColumnLineageDatasetFacet (1-2-0)<br/>SchemaDatasetFacet (1-2-0)<br/>JSON · Markdown · DOT"]
```

---

## 2. Crate & Package Architecture

The repository is structured as a Cargo workspace paired with a Maturin-built Python package so that all lineage graph analysis, OpenLineage serialization, and export formatting live in pure, independently testable Rust, while the Python layer remains a thin, ergonomic facade.

| Component | Path | Language / Toolchain | Responsibilities |
| :--- | :--- | :--- | :--- |
| **Core Lineage Engine** | `crates/polars-lineage-core` | Pure Rust (no Python/PyO3 dependency) | Canonical typed IR (`PlanGraph`, `PlanNode`, `ExprNode`), OpenLineage dataset URI naming (`namespace`, `name`), bottom-up/topological DAG column lineage solver (DIRECT & INDIRECT), OpenLineage `2-0-2` + facet `1-2-0` serializers, deterministic JSON / Markdown (Mermaid) / DOT exporters. |
| **PyO3 Bridge** | `crates/polars-lineage-py` | Rust (`pyo3`, `maturin`) | Consumes Polars v2's `NodeTraverser` Python object from `lf._ldf.with_optimizations(QueryOptFlags.none()).visit()`, extracts all 19 IR node variants, resolved output schemas, and expression trees into `polars-lineage-core`'s `PlanGraph`, merges `Cache(id_)` source metadata, and exposes the native `_native` extension module to Python. |
| **Python Package** | `python/polars_lineage` | Python (`>=3.12`, `polars>=2.0.0`) | Registers the `LazyFrame.lineage` namespace (`add_source`, `set_destination`, `set_job`, `extract`, `to_openlineage`, `to_openlineage_json`, `column_lineage_facet`, `to_json`, `to_markdown`, `to_dot`), manages the `Cache(id_)` source metadata registry, and provides typed Python models/helpers over the Rust extension. |

### Design Boundaries

- **`crates/polars-lineage-core` has zero Python dependencies.** Every lineage rule—multi-joins, self-joins, unions, aggregations, windows, pivots, unpivots, masking classification, and OpenLineage formatting—is unit-tested directly with `cargo test` without spinning up a Python interpreter.
- **Deterministic output everywhere.** Maps use `BTreeMap` / sorted keys and deduplicated, canonically ordered lists (`(namespace, name, field, transformation_type, subtype)`) so identical plans always emit byte-identical JSON, Markdown, and DOT outputs.
- **Query execution.** Lineage extraction inspects Polars' logical IR graph and resolved schemas without calling `.collect()`. Polars may sample input for schema inference or invoke expression UDFs with dummy data when `return_dtype` is omitted. Supply scan schemas and declare UDF output types to avoid those inference calls.

---

## 3. Polars v2 `NodeTraverser` Extraction Pipeline

### Why Unoptimized IR Traversal (`QueryOptFlags.none()`)?

Polars v1 relied on stringified `explain()` plans, which drop expression structure, break on multi-joins, and vary across Polars versions. Polars v2 exposes a structured IR inspection interface via `NodeTraverser`:

```python
traverser = lf._ldf.with_optimizations(pl.QueryOptFlags.none()).visit()
```

Disabling optimizer passes with `QueryOptFlags.none()` before calling `.visit()` is essential for accurate lineage:

1. **Preserves `Cache(id_)` source tags.** Polars' CSE/cache-elimination pass strips single-use `Cache` nodes during optimization. Visiting the unoptimized IR guarantees every `Cache(id_)` marker injected by `add_source(...)` is still present at the exact source boundary.
2. **Preserves logical provenance before pushdowns.** Predicate pushdown, projection pushdown, and slice pushdown rewrite filters/projections into scan nodes or reorder operators. Traversing the unoptimized IR retains explicit `Filter`, `Select`, `HStack`, `Join`, and `Sink` boundaries while still benefiting from Polars' full **schema resolution** (wildcards, selectors, `pl.all()`, `pl.exclude()`, struct/dtype resolution, and join suffixes are already resolved in the IR).
3. **Full DAG visibility.** `NodeTraverser` exposes the root IR node handle (`get_node()`), node-level schema lookup (`get_schema()`), IR node inspection (`view_current_node()`), expression inspection (`view_expression()`), and traversal cursor control (`set_node(node_id)`), allowing `polars-lineage-py` to walk the entire DAG once with cycle/shared-node memoization (`HashMap<usize, NodeId>`).

### Complete Coverage of All 19 Polars v2 `_ir_nodes`

`polars-lineage-py` maps every one of Polars v2's 19 `_ir_nodes` into a canonical `PlanNode` in `polars-lineage-core`:

| # | Polars `_ir_nodes` Variant | Semantic Role in `PlanGraph` | Lineage Behavior |
| :-: | :--- | :--- | :--- |
| 1 | `Cache` | Subplan cache node carrying unique `id_` | If `id_` matches a registered `add_source(...)` entry, binds/overrides the logical source dataset metadata (`namespace`, `name`, optional schema); otherwise transparent passthrough (`DIRECT` / `IDENTITY`). |
| 2 | `DataFrameScan` | In-memory `DataFrame` / `LazyFrame` root | Root dataset (`polars://memory` / `dataframe_<id>` unless tagged by `Cache` or `add_source`). Emits source columns from resolved schema. |
| 3 | `Distinct` | Row deduplication (`.unique(subset=...)`) | Output columns pass through (`DIRECT` / `IDENTITY`); `subset` columns (or all input columns if `subset` is omitted) record dataset-level `INDIRECT` / `FILTER`. |
| 4 | `Filter` | Row predicate (`.filter(predicate)`) | All columns pass through (`DIRECT` / `IDENTITY`); columns referenced in `predicate` record dataset-level `INDIRECT` / `FILTER`. |
| 5 | `GroupBy` | Grouped aggregation (`.group_by(...).agg(...)`, dynamic/rolling group-by) | Group keys pass through (`DIRECT` / `IDENTITY`) and are also recorded as `INDIRECT` / `GROUP_BY` dataset dependencies; `agg` expressions propagate `DIRECT` / `AGGREGATION` (with `masking: true` for obfuscating aggs like `count`/`n_unique`). |
| 6 | `HConcat` | Horizontal concatenation (`pl.concat(..., how="horizontal")`) | Combines distinct column lineage maps from each input branch (`DIRECT` / `IDENTITY`), preserving exact per-branch source provenance. |
| 7 | `HStack` | Additive column projection (`.with_columns(...)`) | Retains all unmodified upstream columns (`DIRECT` / `IDENTITY`) and evaluates each added/overwritten expression against the input schema to update or add column lineage entries. |
| 8 | `Join` | Relational join (`.join(...)`, `join_asof`, `join_where`, cross/semi/anti) | Attributes left/right columns with suffix disambiguation (`suffix` / coalesce rules); records `left_on`, `right_on`, and `join_where` predicate columns as dataset-level `INDIRECT` / `JOIN`. |
| 9 | `MapFunction` | Built-in structural transforms & Python map UDFs (`Rename`, `Explode`, `Unpivot`/`Melt`, `Pivot`, `Unnest`, `DropNulls`, `Rechunk`, `OpaquePython`, etc.) | Dispatches known Polars `FunctionIR` variants precisely (e.g., `Rename` -> `IDENTITY`, `Explode`/`Unnest`/`Unpivot`/`Pivot` -> `TRANSFORMATION`, `DropNulls` -> `INDIRECT` / `FILTER`); falls back gracefully for opaque Python callbacks (see below). |
| 10 | `MergeSorted` | Sorted stream merge (`.merge_sorted(other, key=...)`) | Unions per-column provenance from both inputs (like `Union`) and records the merge `key` column as dataset-level `INDIRECT` / `SORT`. |
| 11 | `PythonScan` | Custom Python IO source (`register_io_source`) | Leaf dataset node (`polars://python` / source name unless tagged via `add_source`) with schema-derived source columns. |
| 12 | `Reduce` | Full-frame aggregation without group keys (e.g., `df.select(pl.col("x").sum())` lowered to `Reduce`) | Evaluates reduction expressions with `DIRECT` / `AGGREGATION` (mirroring expression semantics in `GroupBy` without group keys). |
| 13 | `Scan` | File / cloud / catalog scan (`scan_parquet`, `scan_csv`, `scan_ndjson`, `scan_ipc`, `scan_delta`, `scan_iceberg`, S3/GCS/ABFS/local paths) | Auto-detects OpenLineage `namespace` and `name` directly from scan source paths/URIs (e.g., `s3://bucket`, `file`, catalog URI); works on any `LazyFrame` with zero manual registration. |
| 14 | `Select` | Projection (`.select(...)`) | Evaluates each output expression against the upstream schema; replaces the active column set with only the projected columns (`DIRECT` / `IDENTITY`, `TRANSFORMATION`, or `AGGREGATION`, plus expression-scoped `INDIRECT`). |
| 15 | `SimpleProjection` | Pure column subset/reordering (e.g., `.select("a", "b")`, `.drop(...)`) | Retains only listed columns with `DIRECT` / `IDENTITY` lineage from the upstream node. |
| 16 | `Sink` | Lazy output sink (`sink_parquet`, `sink_csv`, `sink_ipc`, `sink_ndjson`, cloud/file destinations) | Automatically sets the OpenLineage output dataset `namespace` and `name` from the sink target URI (unless overridden by `set_destination(...)`) and transparently forwards lineage from its child plan. |
| 17 | `Slice` | Offset/limit slicing (`.slice(...)`, `.head(...)`, `.tail(...)`) | Transparent column passthrough (`DIRECT` / `IDENTITY`); preserves all upstream direct and indirect lineage. |
| 18 | `Sort` | Row ordering (`.sort(...)`, `.top_k(...)`, `.bottom_k(...)`) | Transparent column passthrough (`DIRECT` / `IDENTITY`); records sort key columns as dataset-level `INDIRECT` / `SORT`. |
| 19 | `Union` | Vertical concatenation (`pl.concat` with `how="vertical"`, `"vertical_relaxed"`, `"diagonal"`, `"diagonal_relaxed"`) | Merges per-column lineage across all input branches by column name (deduplicated union of `InputField` dependencies for each output column). |

### Graceful Fallback for Opaque Python UDFs

Polars allows arbitrary Python callables inside both IR-level and expression-level nodes where static inspection of Python bytecode cannot reliably prove which inputs map to which outputs:

- **Plan-level `map_batches` (`MapFunction` / `OpaquePython`)**: When a custom Python function transforms an entire `DataFrame` (or a schema-changing batch) without declared per-column semantics, `polars-lineage` never crashes or drops lineage. Using the resolved input and output schemas from `NodeTraverser`:
  - Output columns whose names match upstream columns inherit conservative `DIRECT` / `TRANSFORMATION` dependencies (annotated with an opaque UDF description, e.g. `opaque_udf:map_batches`).
  - Newly synthesized or schema-rewritten output columns conservatively link to all upstream input columns (or the explicit input subset when available) as `DIRECT` / `TRANSFORMATION` with an explicit opaque-UDF marker so downstream impact analysis remains sound rather than silently incomplete.
- **Expression-level `map_elements` / `map_batches` (`Expr.map_elements`, `Expr.map_batches`)**: Polars' expression AST still exposes the exact input sub-expressions passed into the UDF (e.g., `pl.col("price").map_elements(fn)` or `pl.struct(["a", "b"]).map_elements(fn)`). The walker extracts all referenced columns from the operand sub-expression(s) and classifies the edge as `DIRECT` / `TRANSFORMATION` with `description` noting the opaque Python UDF (`opaque_udf:map_elements` / `opaque_udf:map_batches`).
- **Nested expression evaluation (`list.eval` / `arr.eval`)**: Inside `.list.eval(inner_expr)` (and `.arr.eval(inner_expr)`), Polars binds `pl.element()` (or the anonymous root column `""`) to the enclosing list/array column. The expression walker binds the inner anonymous element reference back to the outer target expression's input column(s) and classifies the result as `DIRECT` / `TRANSFORMATION`, falling back cleanly to the outer expression's input columns if an unknown inner operator is encountered.

---

## 4. Zero-Monkey-Patch `Cache(id_)` Source Tagging Mechanism

In v1, propagating metadata attached via `lf.lineage.add_source(...)` across Polars operations required fragile Python wrapper state or monkey-patching `LazyFrame` methods—which broke whenever a `LazyFrame` passed through `pl.concat`, `SQLContext`, helper functions, self-joins, or multi-joins.

`polars-lineage` v2 eliminates all monkey-patching by leveraging Polars' own native IR node: **`Cache(id_)`**.

### How It Works

1. **Tagging (`add_source`)**:
   When a user calls:
   ```python
   lf_orders = lf.lineage.add_source(name="orders", uri="postgres://warehouse/analytics.raw.orders")
   ```
   `polars_lineage` does the following:
   - Calls `cached = lf.cache()` (which wraps the underlying Rust `_ldf` logical plan in a Polars `IR::Cache { input, id }` node with a unique cache ID).
   - Reads the newly created node's `Cache.id_` via lightweight `NodeTraverser` inspection (`cached._ldf.with_optimizations(QueryOptFlags.none()).visit()`).
   - Stores `cache_id -> SourceMetadata(name, uri, namespace, dataset_name, ...)` in an internal process-local registry.
   - Mutates `lf._ldf = cached._ldf` and returns `lf` so both in-place (`lf.lineage.add_source(...)`) and fluent chained calls embed the `Cache(id_)` node directly inside the underlying Polars plan.

2. **Why It Survives Every Polars Operation**:
   Because the tag lives **inside Polars' own Rust logical plan (`_ldf`)** rather than on a Python wrapper attribute:
   - **Multi-joins**: `a.join(b, ...).join(c, ...)` retains `Cache(id_a)`, `Cache(id_b)`, and `Cache(id_c)` at their exact leaves in the DAG.
   - **Self-joins**: `a.join(a, ...)` retains `Cache(id_a)` on both the left and right branches without losing or colliding branch attribution.
   - **Vertical/Horizontal/Diagonal Concatenation**: `pl.concat([a, b, c])` embeds each child `_ldf` directly into `Union` or `HConcat`, preserving all `Cache(id_)` markers verbatim.
   - **`pl.SQLContext`**: Registering tagged `LazyFrame`s in `SQLContext(orders=lf_orders, accounts=lf_accounts).execute("SELECT ...")` compiles the SQL into a Polars logical plan whose leaves are the exact registered `_ldf` subplans—including their `Cache(id_)` nodes.
   - **Arbitrary helper functions**: Any third-party or user function taking and returning standard `pl.LazyFrame` instances preserves lineage automatically with zero awareness of `polars-lineage`.

3. **Zero Runtime Overhead During `.collect()`**:
   When the user actually executes the query with `.collect()` (or `.sink_*()`), Polars runs its normal optimization pipeline (where `QueryOptFlags` defaults to all optimizations enabled). Polars' optimizer automatically **eliminates redundant / single-reference `Cache` nodes** (and only materializes genuinely shared subplans when beneficial). Thus:
   - During **lineage extraction**, `QueryOptFlags.none()` keeps every `Cache(id_)` intact so `polars-lineage` resolves every tagged source with 100% precision.
   - During **query execution**, `.collect()` optimizes away the single-use `Cache` nodes, incurring **zero runtime memory or CPU overhead**.

4. **Works on Any Untagged `LazyFrame` Too**:
   `add_source(...)` is completely optional. For any untagged `LazyFrame`, `Scan` nodes automatically derive OpenLineage `(namespace, name)` from file/cloud/table paths (`s3://`, `gs://`, `abfs://`, `file://`, local paths), `Sink` nodes derive the destination dataset automatically, and in-memory `DataFrameScan` nodes receive deterministic `polars://memory` identifiers.

---

## 5. OpenLineage `2-0-2` & Facets `1-2-0` Mapping Specification

All OpenLineage outputs are strictly validated against the official JSON Schemas vendored in [`tests/schemas/`](../tests/schemas/README.md):

- **Core Event**: [`OpenLineage.json`](../tests/schemas/OpenLineage.json) — `$id`: `https://openlineage.io/spec/2-0-2/OpenLineage.json`
- **Column Lineage Facet**: [`ColumnLineageDatasetFacet.json`](../tests/schemas/ColumnLineageDatasetFacet.json) — `$id`: `https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json`
- **Schema Facet**: [`SchemaDatasetFacet.json`](../tests/schemas/SchemaDatasetFacet.json) — `$id`: `https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json`

### 5.1 `RunEvent` (`2-0-2`) Structure

| Field | Value / Derivation |
| :--- | :--- |
| `eventType` | Configurable (`"COMPLETE"` by default; supports `"START"`, `"RUNNING"`, `"COMPLETE"`, `"ABORT"`, `"FAIL"`, `"OTHER"`). |
| `eventTime` | ISO-8601 UTC timestamp (`date-time` format); injectable for deterministic snapshot tests. |
| `producer` | URI identifying `polars-lineage` and its version (e.g., `https://github.com/davzucky/polars-lineage/tree/v2.0.0`). |
| `schemaURL` | `https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent` |
| `run.runId` | RFC 4122 UUID (`uuid` format); caller-overridable or deterministically generated. |
| `job.namespace` / `job.name` | Configured via `set_job(namespace=..., name=...)` or derived deterministically from the execution/destination context. |
| `inputs[]` | Deduplicated, sorted array of `InputDataset` objects (`namespace`, `name`, and `facets.schema` using `SchemaDatasetFacet` `1-2-0`). |
| `outputs[]` | Array containing the destination `OutputDataset` (`namespace`, `name`, `facets.schema` using `SchemaDatasetFacet` `1-2-0`, and `facets.columnLineage` using `ColumnLineageDatasetFacet` `1-2-0`). |

### 5.2 `SchemaDatasetFacet` (`1-2-0`)

Attached to both `inputs[*].facets.schema` and `outputs[*].facets.schema`:

- `_producer`: Producer URI matching `RunEvent.producer`.
- `_schemaURL`: `https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet`.
- `fields[]`: Ordered array of resolved Polars schema fields containing:
  - `name`: Column name.
  - `type`: Canonical string representation of the Polars `DataType` (e.g., `Int64`, `Float64`, `String`, `Boolean`, `Date`, `Datetime(Microseconds, None)`, `List(Int64)`, `Struct`).
  - `ordinal_position`: 1-indexed column position in the dataset schema.
  - `fields` *(optional)*: Recursively populated nested fields for `Struct` columns.

### 5.3 `ColumnLineageDatasetFacet` (`1-2-0`)

Attached to `outputs[*].facets.columnLineage`:

- `_producer`: Producer URI matching `RunEvent.producer`.
- `_schemaURL`: `https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet`.
- `fields`: Map of `<output_column_name> -> { "inputFields": [...] }`.
  - Contains all **`DIRECT`** dependencies (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`) that produce the output column's value.
  - Also contains **column-scoped `INDIRECT`** dependencies that specifically govern that output column's value (e.g., `CONDITIONAL` predicates in `pl.when(...).then(...).otherwise(...)` and `WINDOW` partition/order keys in `.over(...)`).
  - Deprecated legacy fields (`transformationDescription`, `transformationType` on the field wrapper) are omitted in favor of `inputFields[*].transformations[]`.
- `dataset`: Array of `InputField` entries for **dataset-wide `INDIRECT`** dependencies (`FILTER`, `JOIN`, `GROUP_BY`, `SORT`). Using the `1-2-0` `dataset` array avoids the legacy Cartesian-product explosion of attaching every filter/join/sort column to every output column.
- `masking`: Boolean flag on each transformation object (`true` when the transformation obfuscates or discards original input values—such as hashing (`hash`), counting (`count`, `n_unique`, `len`), or explicit masking functions; `false` otherwise).

### 5.4 Polars Operator & Expression -> OpenLineage Mapping Table

Every Polars IR operator and expression form maps to canonical OpenLineage `ColumnLineageDatasetFacet` `1-2-0` `type`, `subtype`, placement (`fields` vs. `dataset`), and `masking` semantics:

| Polars Operator / Expression | Facet Placement | `type` | `subtype` | `masking` | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Column passthrough (`select("a")`, `SimpleProjection`, `HStack` unmodified cols, `Slice`, `Cache`, `Sink`) | `fields[out]` | `DIRECT` | `IDENTITY` | `false` | Preserves upstream transformation chain. |
| Column rename / alias (`.alias("b")`, `.rename({"a": "b"})`) | `fields[out]` | `DIRECT` | `IDENTITY` | `false` | Value unchanged; only field identifier changes. |
| Vertical / horizontal concat (`Union`, `HConcat`, `MergeSorted` data cols) | `fields[out]` | `DIRECT` | `IDENTITY` | `false` | `Union` / `MergeSorted` union dependencies across branches by column name. |
| Arithmetic, string, temporal, binary, unary, cast, fill_null, clip, round, struct/list ops | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `false` | Multi-operand expressions emit one `InputField` per contributing source column. |
| Hashing / obfuscation (`.hash()`, `.reinterpret()` when lossy, etc.) | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `true` | Marks original value as obfuscated (`masking: true`). |
| Structural reshapes (`explode`, `unnest`, `unpivot`/`melt`, `pivot` value cols) | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `false` | `unpivot` links melted value column to all `on` value columns; `unnest` links subfield outputs to parent struct column. |
| Opaque Python UDFs (`map_batches`, `map_elements`, `list.eval` / `arr.eval`) | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `false` | Preserves conservative input column edges with `opaque_udf:*` description. |
| Literal-only column (`pl.lit(42).alias("k")`) | `fields[out]` | — | — | — | Emits `"k": {"inputFields": []}` (zero upstream column dependencies). |
| Aggregations (`sum`, `mean`, `min`, `max`, `first`, `last`, `std`, `var`, `median`, `quantile`, `implode`, `str.concat`, `Reduce`, `pivot` aggs) | `fields[out]` | `DIRECT` | `AGGREGATION` | `false` | Multi-row aggregation over source column values. |
| Count / cardinality aggregations (`count`, `n_unique`, `null_count`, `approx_n_unique`) | `fields[out]` | `DIRECT` | `AGGREGATION` | `true` | Original values cannot be recovered from counts (`masking: true`). |
| Conditional branches (`pl.when(cond).then(t).otherwise(o)`, `pl.coalesce(...)`) | `fields[out]` | `DIRECT` (value branches) / `INDIRECT` (condition) | `TRANSFORMATION` (or `IDENTITY`) / `CONDITIONAL` | `false` | Columns in `cond` receive `INDIRECT` / `CONDITIONAL` on `fields[out]`; columns in `t` and `o` receive `DIRECT`. |
| Window functions (`expr.over(partition_by, order_by=...)`) | `fields[out]` | `DIRECT` (target `expr`) / `INDIRECT` (`partition_by`, `order_by`) | `TRANSFORMATION` or `AGGREGATION` / `WINDOW` | `false` | `partition_by` and `order_by` columns attach as `INDIRECT` / `WINDOW` on `fields[out]` (and optionally `dataset` for full-frame windows). |
| Row filtering (`.filter(pred)`, `.drop_nulls(subset)`, `.unique(subset)`) | `dataset` | `INDIRECT` | `FILTER` | `false` | Columns referenced in filter predicate / subset affect row membership of the output dataset. |
| Joins (`.join(on=...)`, `left_on`/`right_on`, `join_asof`, `join_where`) | `dataset` | `INDIRECT` | `JOIN` | `false` | Join key and predicate columns from both sides record dataset-level `INDIRECT` / `JOIN`; projected join key columns also carry their `DIRECT` / `IDENTITY` lineage in `fields`. |
| Grouping keys (`group_by(keys)`, `group_by_dynamic(index_column, group_by=...)`, `rolling(index_column, group_by=...)`, `pivot(index=..., on=...)`) | `dataset` (+ `fields` for key cols) | `INDIRECT` (grouping impact) / `DIRECT` (projected key) | `GROUP_BY` / `IDENTITY` | `false` | Grouping columns determine aggregation buckets across the dataset (`dataset`: `INDIRECT` / `GROUP_BY`) while passing through as `DIRECT` / `IDENTITY` when projected as output columns. |
| Sorting & ordered merges (`.sort(by)`, `.top_k(by)`, `.bottom_k(by)`, `MergeSorted(key)`) | `dataset` | `INDIRECT` | `SORT` | `false` | Sort/merge key columns determine row order (and `top_k`/`bottom_k` row selection). |

### 5.5 Transitive Composition Rules

When composing transformations across multiple stages in a DAG (from source leaf to final output column), `polars-lineage-core` applies deterministic precedence rules:

1. **Directness precedence**: If a column path combines `DIRECT` and `INDIRECT` hops, the composite edge is `INDIRECT` (an input that only filtered or grouped an intermediate table cannot become a `DIRECT` value source downstream).
2. **Direct subtype lattice**: `IDENTITY` < `TRANSFORMATION` < `AGGREGATION` (e.g., `IDENTITY` followed by `TRANSFORMATION` -> `TRANSFORMATION`; `TRANSFORMATION` followed by `AGGREGATION` -> `AGGREGATION`; `AGGREGATION` followed by `TRANSFORMATION` preserves `AGGREGATION` or records both ordered transformation entries).
3. **Masking monotonicity**: `masking` is sticky (`false || true == true`). Once a column passes through a masking transformation (e.g., `hash` or `count`), downstream transformations preserve `masking: true`.
4. **Multi-path deduplication**: When a source column influences an output column along multiple paths (e.g., both `DIRECT` via value calculation and `INDIRECT` via a `when` predicate), distinct `(type, subtype, masking)` transformation entries are preserved in sorted deterministic order on that `InputField`.

---

## 6. OpenLineage Dataset Naming (`namespace` & `name`)

`polars-lineage-core` follows the [OpenLineage Dataset Naming Convention](https://openlineage.io/docs/spec/naming):

| Source Kind | Example Input URI / Path | OpenLineage `namespace` | OpenLineage `name` |
| :--- | :--- | :--- | :--- |
| S3 / GCS / Azure Blob | `s3://analytics-bucket/raw/orders/*.parquet` | `s3://analytics-bucket` | `raw/orders/*.parquet` |
| Relational DB URI | `postgres://db.internal:5432/warehouse/public.orders` | `postgres://db.internal:5432` | `warehouse.public.orders` |
| HTTP / HTTPS | `https://api.example.com/v1/accounts` | `https://api.example.com` | `v1/accounts` |
| Local filesystem | `/data/lake/orders.parquet` or `file:///data/lake/orders.parquet` | `file` | `/data/lake/orders.parquet` |
| In-memory `DataFrameScan` | *(untagged `pl.DataFrame(...).lazy()`)* | `polars://memory` | Deterministic name (e.g., `dataframe_<index>` or `add_source` name) |
| Explicit `add_source` / `set_destination` | `add_source(name="orders", uri="postgres://...")` | Parsed from `uri` (or explicit override) | Parsed from `uri` (falling back to `name`) |

---

## 7. Downstream Roadmap Alignment

This document and the vendored JSON Schemas in [`tests/schemas/`](../tests/schemas/) form the shared contract for the `polars-lineage` v2 workstreams:

- **#24 — Pure Rust Core Engine (`crates/polars-lineage-core`)**: Implements the canonical IR, URI resolver, DAG lineage analyzer, OpenLineage `2-0-2` / `1-2-0` emitters, and JSON/Markdown/DOT exporters described above.
- **#25 — PyO3 Bridge & Python API (`crates/polars-lineage-py`, `python/polars_lineage`)**: Implements the Polars v2 `NodeTraverser` walker for all 19 `_ir_nodes`, UDF fallback, `Cache(id_)` source tagging, and the `LazyFrame.lineage` namespace.
- **#26 — E2E Validation Suite**: Exercises 30+ Polars v2 `LazyFrame` patterns and validates every emitted OpenLineage payload offline against `tests/schemas/OpenLineage.json`, `tests/schemas/ColumnLineageDatasetFacet.json`, and `tests/schemas/SchemaDatasetFacet.json`.
- **#27 — CI/CD, Maturin Release & Docs**: Integrates Rust + Python CI checks, cross-platform Maturin wheel builds, and user-facing documentation referencing this architecture specification.
