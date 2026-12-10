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
        NS["LazyFrame.lineage Namespace & Functions<br/>add_source · set_destination · set_job<br/>extract · to_openlineage · to_openlineage_json<br/>column_lineage_facet · to_json · to_markdown · to_dot"]
        REG["Registries<br/>_sources: cache_id -> SourceTagRecord<br/>_destinations/_jobs: WeakKeyDictionary[Namespace, ...]"]
        NS <--> REG
    end

    subgraph PyO3["crates/polars-lineage-py (PyO3 + Maturin)"]
        TRAV["Polars v2 NodeTraverser Bridge<br/>Resolved, unoptimized IR"]
        WALK["IR & Expr Walker<br/>20 _ir_nodes + 18 _expr_nodes + Opaque UDF fallback"]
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
    REG -. "source_tags + destination + job" .-> WALK
    WALK --> IR
    EMIT --> OUT["OpenLineage RunEvent (2-0-2)<br/>ColumnLineageDatasetFacet (1-2-0)<br/>SchemaDatasetFacet (1-2-0)<br/>JSON · Markdown · DOT"]
```

---

## 2. Crate & Package Architecture

The repository is structured as a Cargo workspace paired with a Maturin-built Python package so that all lineage graph analysis, OpenLineage serialization, and export formatting live in pure, independently testable Rust, while the Python layer remains a thin, ergonomic facade.

| Component | Path | Language / Toolchain | Responsibilities |
| :--- | :--- | :--- | :--- |
| **Core Lineage Engine** | `crates/polars-lineage-core` | Pure Rust (no Python/PyO3 dependency) | Canonical typed IR (`PlanGraph`, `PlanNode`, `ExprNode`), OpenLineage dataset URI naming (`parse_dataset_uri`), iterative postorder DAG column lineage solver (`analyze`), OpenLineage `2-0-2` + facet `1-2-0` serializers (`to_run_event`, `to_column_lineage_facet`), deterministic JSON / Markdown (Mermaid) / DOT exporters (`export`). |
| **PyO3 Bridge** | `crates/polars-lineage-py` | Rust (`pyo3` `abi3-py311`, `maturin`) | Consumes Polars v2's `NodeTraverser` for the resolved, unoptimized IR, extracts all 20 IR node variants (including Polars 2.2 `Gather`) and all 18 expression AST node variants (including `StructEval`, plus `Field` recovery), resolved output schemas, and expression trees into `polars-lineage-core`'s `PlanGraph`, merges `Cache(id_)` source metadata, runs `analyze` with the GIL detached, and exposes `polars_lineage._native`. |
| **Python Package** | `python/polars_lineage` | Python (`>=3.11`, `polars>=2.1.0,<3.0`) | Registers `LazyFrameLineageNamespace` as `LazyFrame.lineage` (`add_source`, `set_destination`, `set_job`, `extract`, `to_openlineage`, `to_openlineage_json`, `column_lineage_facet`, `to_json`, `to_markdown`, `to_dot`), exposes matching top-level functions (`polars_lineage.extract`, etc.), manages the thread-safe `Cache(id_)` source registry (`_sources` + `namespace.clear_registry()`), and stores per-frame destination/job metadata in `WeakKeyDictionary[LazyFrameLineageNamespace, ...]`. |

### Design Boundaries

- **`crates/polars-lineage-core` has zero Python dependencies.** Every lineage rule—multi-joins, self-joins, unions, aggregations, windows, pivots, unpivots, masking classification, and OpenLineage formatting—is unit-tested directly with `cargo test` without spinning up a Python interpreter.
- **Deterministic output everywhere.** Arenas and maps use `BTreeMap` / `BTreeSet` and deduplicated vectors (sorted by `(dataset, field)`, with transformation steps in traversal order) while preserving dataset schema field order (`ordinal_position`), so identical plans emit byte-identical JSON, Markdown, and DOT outputs.
- **Query execution.** Lineage extraction inspects Polars' logical IR graph and resolved schemas without executing the query. Polars may sample input for schema inference or invoke expression UDFs with dummy data when `return_dtype` is omitted. Supply scan schemas and declare UDF output types to avoid those inference calls.

---

## 3. Polars v2 `NodeTraverser` Extraction Pipeline

### Why Unoptimized IR Traversal (`QueryOptFlags.none()`)?

Polars v1 relied on stringified `explain()` plans, which drop expression structure, break on multi-joins, and vary across Polars versions. Polars v2 exposes a structured IR inspection interface via `NodeTraverser`:

```python
traverser, resolved, _ = _visit_resolved(lf)
```

The bridge disables optimizer passes with `QueryOptFlags.none()`. It captures the schema-cached IR through Polars' native post-optimization hook and stops before physical planning.

1. **Preserves `Cache(id_)` source tags.** Polars' CSE/cache-elimination pass strips single-use `Cache` nodes during optimization. Visiting the unoptimized IR guarantees every `Cache(id_)` marker injected by `add_source(...)` is still present at the exact source boundary.
2. **Preserves logical provenance before pushdowns.** Predicate pushdown, projection pushdown, and slice pushdown rewrite filters/projections into scan nodes or reorder operators. Traversing the unoptimized IR retains explicit `Filter`, `Select`, `HStack`, `Join`, and `Sink` boundaries while still benefiting from Polars' full **schema resolution** (wildcards, selectors, `pl.all()`, `pl.exclude()`, struct/dtype resolution, and join suffixes are already resolved in the IR).
3. **Full DAG visibility.** `NodeTraverser` exposes the root IR node handle (`get_node()`), child node IDs (`get_inputs()`), node-level schema lookup (`get_schema()`), IR node inspection (`view_current_node()`), expression inspection (`view_expression()`), and traversal cursor control (`set_node(node_id)`), allowing `polars-lineage-py` to walk the entire DAG iteratively with memoization (`BTreeMap<NodeId, PlanNode>` / `BTreeMap<ExprId, ExprNode>`) and cycle detection (`BTreeSet<NodeId>`).

Polars 2.1 and 2.2 resolve selectors before exposing a plan through `visit`, `describe_plan`, `describe_plan_tree`, or `to_dot`. A long excluded column name can produce exactly the same IR as `select("k")`. The bridge checks visible IR, schema, and payload sizes before serialization. For join validation and empty-slice recovery, the binary writer checks each incoming chunk before retaining it. Polars can pass a hidden selector to the writer in a single oversized chunk. The writer rejects that chunk before copying it into its buffer. Crossing the 256 KiB join-validation budget or the 2 MiB shape budget stops that recovery attempt and leaves the missing metadata unknown. Calling explain again can rerun schema callbacks and still yields resolved column names. When JSON encoding would expand an in-budget frame past the shape limit, the bridge reads the operator links from the bounded binary plan table and skips the frame data.

### Complete Coverage of All 20 Polars v2 `_ir_nodes`

`polars-lineage-py` maps every one of Polars 2.2's 20 visitor IR nodes into a canonical `PlanNode` in `polars-lineage-core`:

| # | Polars `_ir_nodes` Variant | Semantic Role in `PlanGraph` | Lineage Behavior |
| :-: | :--- | :--- | :--- |
| 1 | `Cache` | Subplan cache node carrying unique `u128` `id_` | If `id_` matches a registered `add_source(...)` entry, acts as a logical source boundary (traversal stops here) and binds/overrides dataset metadata (`namespace`, `name`, optional `destination`); otherwise transparent passthrough (`DIRECT` / `IDENTITY`). |
| 2 | `DataFrameScan` | In-memory `DataFrame` / `LazyFrame` root | Root dataset (`polars://memory` / `dataframe_<scan_id>` unless tagged by `Cache` / `add_source`). Emits source columns from resolved schema, handling any attached `projection` or `selection` predicate. |
| 3 | `Distinct` | Row deduplication (`.unique(subset=...)`) | Output columns pass through (`DIRECT` / `IDENTITY`); `subset` columns (or all input columns if `subset` is omitted) record dataset-level `INDIRECT` / `FILTER`. |
| 4 | `Filter` | Row predicate (`.filter(predicate)`) | All columns pass through (`DIRECT` / `IDENTITY`); columns referenced in `predicate` record dataset-level `INDIRECT` / `FILTER`. |
| 5 | `Gather` | Positional row gather (`.gather(idxs, null_on_oob=...)`) | Preserves exact per-column `DIRECT` / `IDENTITY` from `input` without cross-column pollution; observes `input` row order, tracks row height/emptiness/order from `idxs`, records `idxs` values as dataset-level `INDIRECT` / `FILTER`, and propagates nullability from nullable `idxs` or `null_on_oob=True` (including `input` height). |
| 6 | `GroupBy` | Grouped aggregation (`.group_by(...).agg(...)`, dynamic/rolling group-by) | Group keys pass through (`DIRECT` / `IDENTITY`) and are also recorded as `INDIRECT` / `GROUP_BY` dataset dependencies; `agg` expressions propagate `DIRECT` / `AGGREGATION` (with `masking: true` for obfuscating aggs like `count`/`n_unique`). |
| 7 | `HConcat` | Horizontal concatenation (`pl.concat(..., how="horizontal")`) | Combines distinct column lineage maps from each input branch (`DIRECT` / `IDENTITY`), preserving exact per-branch source provenance. |
| 8 | `HStack` | Additive column projection (`.with_columns(...)`) | Retains all unmodified upstream columns (`DIRECT` / `IDENTITY`) and evaluates each added/overwritten expression against the input schema to update or add column lineage entries. |
| 9 | `Join` | Relational join (`.join(...)`, `join_asof`, `join_where`, cross/semi/anti) | Attributes left/right columns with suffix disambiguation (`suffix` / coalesce rules); records `left_on`, `right_on`, and `join_where` predicate columns as dataset-level `INDIRECT` / `JOIN`. |
| 10 | `MapFunction` | Built-in structural transforms (`Rename`, `Explode`, `Unpivot`/`Melt`, `Unnest`, `RowIndex`, `Rechunk`, etc.) | Dispatches known Polars `FunctionIR` variants precisely (`Rename` -> `IDENTITY`, `Explode`/`Unnest`/`Unpivot` -> `TRANSFORMATION`, `RowIndex` -> generated column with no upstream deps); falls back gracefully via `MapFunctionKind::Other` or `PlanNode::Opaque` for unrecognized or opaque Python callbacks. |
| 11 | `MergeSorted` | Sorted stream merge (`.merge_sorted(other, key=...)`) | Unions per-column provenance from both inputs (like `Union`) and records the merge `key` column(s) as dataset-level `INDIRECT` / `SORT`. |
| 12 | `PythonScan` | Custom Python IO source (`register_io_source`) | Leaf dataset node (`polars://python` / `source_name`, falling back to `scan_<node_id>`, unless tagged via `add_source`) with schema-derived source columns and optional pushed predicate. |
| 13 | `Reduce` | Full-frame aggregation without group keys (e.g., `df.select(pl.col("x").sum())` lowered to `Reduce`) | Evaluates reduction expressions with `DIRECT` / `AGGREGATION` (mirroring expression semantics in `GroupBy` without group keys). |
| 14 | `Scan` | File / cloud / catalog scan (`scan_parquet`, `scan_csv`, `scan_ndjson`, `scan_ipc`, `scan_delta`, `scan_iceberg`, S3/GCS/ABFS/local paths) | Auto-detects OpenLineage `namespace` and `name` directly from scan source paths/URIs (e.g., `s3://bucket`, `file`); works on any `LazyFrame` with zero manual registration; handles `row_index`, `include_file_paths`, and pushed predicates. |
| 15 | `Select` | Projection (`.select(...)`) | Evaluates each output expression against the upstream schema; replaces the active column set with only the projected columns (`DIRECT` / `IDENTITY`, `TRANSFORMATION`, or `AGGREGATION`, plus expression-scoped `INDIRECT`). |
| 16 | `SimpleProjection` | Pure column subset/reordering (e.g., `.select("a", "b")`, `.drop(...)`) | Retains only listed columns with `DIRECT` / `IDENTITY` lineage from the upstream node. |
| 17 | `Sink` | Lazy output sink (`sink_parquet`, `sink_csv`, `sink_ipc`, `sink_ndjson`, partitioned/cloud/file destinations) | Automatically sets the OpenLineage output dataset `namespace` and `name` from the sink target URI (unless overridden by `set_destination(...)` or `output_*`) and forwards child lineage. Keyed partition sinks record dataset-level conditional dependencies with either key-inclusion setting. An included key expression supplies the written field’s dependencies. |
| 18 | `Slice` | Offset/limit slicing (`.slice(...)`, `.head(...)`, `.tail(...)`) | Transparent column passthrough (`DIRECT` / `IDENTITY`); preserves all upstream direct and indirect lineage. |
| 19 | `Sort` | Row ordering (`.sort(...)`, `.top_k(...)`, `.bottom_k(...)`) | Transparent column passthrough (`DIRECT` / `IDENTITY`); records sort key columns as dataset-level `INDIRECT` / `SORT`. |
| 20 | `Union` | Vertical concatenation (`pl.concat` with `how="vertical"`, `"vertical_relaxed"`, `"diagonal"`, `"diagonal_relaxed"`) | Merges per-column lineage across all input branches by column name (deduplicated union of `InputField` dependencies for each output column). |

IPC path recovery counts expanded occurrences using memoized subtree sizes and abandons cyclic plans or expansions above 4,096 nodes. The IPC JSON reader accepts up to 1 MiB. Local glob expansion uses Polars path resolution. Hidden buffers, unresolved cloud globs and ambiguous scan alignment can leave the scan opaque. The ordinary unoptimized plan retains filters and projections above the IPC scan.

Hive partition columns use path-derived dataset provenance (`*`). For local IPC and Parquet files the bridge checks the footer for physical fields with the same name. For remote files, Polars 2.1 and 2.2 do not expose a separate physical reader schema in the visitor. For resolved remote Parquet inputs, the input schema facet omits unverified Hive fields without fetching remote footers. An opaque remote IPC input can retain the Hive field in its synthetic schema. Key expressions on `PartitionBy` sinks contribute dataset-level `INDIRECT / CONDITIONAL` dependencies under either key-inclusion setting. Included keys also contribute written column values. When a callback hides the inclusion setting, the output schema omits the unverified key. HTTP(S) names preserve repeated and trailing path slashes after the authority separator.

Projections with provably scalar expressions, including scalar reductions, establish a one-row frame. A subsequent row count has no field dependencies. Polars 2.1 and 2.2 expose a Python expression UDF as an opaque `anonymousfunction`. Its dtype and display omit the `RETURNS_SCALAR` flag, and the visitor supplies no original `Expr` on which to query `meta.is_scalar`. The analyzer conservatively retains operand and row-membership dependencies with inferred confidence for a subsequent count. Extraction never calls or pickles the UDF to determine its height. Full-height projections retain input height and row-membership dependencies. Visitor rejections reported as `NotImplementedError` can produce inferred lineage. Unexpected visitor errors propagate to the caller.

The analyzer treats `set_sorted` as a passthrough hint. Function expressions for `null_count`, `product`, `skew`, `kurtosis`, `arg_min`, `arg_max`, `any` and `all` use aggregation semantics. In `top_k_by` and `bottom_k_by` expressions, ranking keys add field-level `INDIRECT / SORT` dependencies and a varying limit adds `INDIRECT / FILTER`. Frame-level sorting records the keys on the dataset. Exploding a column can make a later row count depend on its list lengths. Unnesting with a separator preserves known struct member provenance. Polars 2.2's `StructEval` expression node (`.struct.with_fields(...)` and `.struct.eval(...)`) is decoded into `ExprNode::StructEval` alongside `ExprNode::Field` (recovered from Polars' `get_dtype` context error when `view_expression` rejects `field` nodes, with sound conservative fallback if unrecoverable). In `with_fields` mode, untouched struct fields retain exact per-field provenance while added or overwritten fields evaluate against both `pl.field(...)` and outer `pl.col(...)` bindings; outer struct nulls propagate into evaluated fields and `select` (`struct.eval`) drops unmentioned fields. When a struct operation discards member information or an evaluation sub-expression is opaque, affected field dependencies carry inferred confidence. Polars v2 `list.eval`, `list.agg`, `list.filter`, `list.any`, `list.all`, and `arr.eval`/`arr.agg` expressions (which `view_expression` rejects with `NotImplementedError`) are recovered by a typed display parser into `ExprNode::ListEval` and `ExprNode::ListAgg` whenever both receiver and body parse unambiguously without Python UDFs or omitted ambiguity-bearing options, preserving per-field struct provenance through lists of structs (`concat_list(pl.struct(...))`, `fill_null([])`, `struct.with_fields`, `pl.struct`, `filter`, and `explode`) and falling back conservatively to `inferred` otherwise. `ListFunction.ToStruct` and `ArrayFunction.ToStruct` populate per-field struct member provenance (with per-slot precision and out-of-bounds all-null tracking for fixed collections, and exact whole-list provenance with outer/inner nullability for dynamic lists) so downstream `struct.field(...)` and `struct.unnest()` remain exact.

### Graceful Fallback for Opaque Python UDFs

Polars allows arbitrary Python callables inside both IR-level and expression-level nodes where static inspection of Python bytecode cannot reliably prove which inputs map to which outputs:

- Plan-level `map_batches` and `map_groups` can change or swap values even when the schema stays the same. Each output conservatively depends on the possible inputs with inferred confidence. File-like sinks are a separate case. Polars raises a specific serialization error for their targets, and the bridge retains their input lineage and written schema.
- For expression-level `map_elements` and `map_batches`, the visitor can omit operands. The bridge matches the expression in its resolved plan scope to recover referenced columns. Ambiguous matches retain conservative dependencies.
- **Nested expression evaluation (`list.eval` / `arr.eval`)**: Inside `.list.eval(inner_expr)` (and `.arr.eval(inner_expr)`), Polars binds `pl.element()` (or the anonymous root column `""`) to the enclosing list/array column. The expression walker binds the inner anonymous element reference back to the outer target expression's input column(s) and classifies the result as `DIRECT` / `TRANSFORMATION`, falling back cleanly to the outer expression's input columns if an unknown inner operator is encountered.

---

## 4. Zero-Monkey-Patch `Cache(id_)` Tagging & Per-Frame Metadata

In v1, propagating metadata attached via `lf.lineage.add_source(...)` across Polars operations required fragile Python wrapper state or monkey-patching `LazyFrame` methods—which broke whenever a `LazyFrame` passed through `pl.concat`, `SQLContext`, helper functions, self-joins, or multi-joins.

`polars-lineage` v2 eliminates all monkey-patching by leveraging Polars' own native IR node: **`Cache(id_)`**.

### How Source Tagging Works (`add_source`)

1. **Tagging**:
   When a user calls:
   ```python
   lf_orders = lf.lineage.add_source(name="orders", uri="postgres://warehouse/analytics.raw.orders")
   ```
   `polars_lineage` does the following under a thread-safe lock (`_lock`):
   - Clones `self._lazyframe` and calls `frame.cache()` (which wraps the underlying Rust `_ldf` logical plan in a Polars `IR::Cache { input, id }` node with a unique `u128` cache ID).
   - Reads the newly created node's `Cache.id_` via `_native.read_cache_id(cached)` (lightweight `NodeTraverser` root inspection).
   - Stores `cache_id -> SourceTagRecord(name, uri, namespace, destination)` in the process-local `_sources: dict[int, SourceTagRecord]` registry (clearable via `polars_lineage.clear_registry()`).
   - Swaps `self._lazyframe._ldf = cached._ldf` (retrying if another thread concurrently updated `_ldf`) and returns `self._lazyframe` so both in-place and fluent chained calls embed the `Cache(id_)` node directly inside the underlying Polars plan.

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

4. **Per-Frame Destination & Job Metadata (`WeakKeyDictionary`)**:
   `set_destination(...)` and `set_job(...)` attach output/job metadata to a specific terminal `LazyFrame` rather than an upstream leaf. Because `pl.LazyFrame` is unhashable in Polars, `_destinations` and `_jobs` in `python/polars_lineage/namespace.py` are `WeakKeyDictionary[LazyFrameLineageNamespace, ...]` maps keyed by the hashable `LazyFrameLineageNamespace` instance that Polars caches per `LazyFrame`. When a `LazyFrame` is garbage-collected, its destination and job entries are automatically released with no memory leak.

5. **Works on Any Untagged `LazyFrame` Too**:
   `add_source(...)`, `set_destination(...)`, and `set_job(...)` are completely optional. For any untagged `LazyFrame`, `Scan` nodes automatically derive OpenLineage `(namespace, name)` from file/cloud/table paths (`s3://`, `gs://`, `abfs://`, `file://`, local paths), `Sink` nodes derive the destination dataset automatically, and in-memory `DataFrameScan` nodes receive deterministic `polars://memory` identifiers.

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
| `eventTime` | ISO-8601 UTC timestamp (`date-time` format); injectable via `event_time` for deterministic snapshot tests. |
| `producer` | URI identifying `polars-lineage` and its version (default: `https://github.com/davzucky/polars-lineage/tree/v<version>`), overridable via `producer`. |
| `schemaURL` | `https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent` |
| `run.runId` | RFC 4122 UUID (`uuid` format); caller-overridable via `run_id` or randomly generated (`Uuid::new_v4()`). |
| `job.namespace` / `job.name` | Configured via `set_job(name=..., namespace=...)` or `job_name` / `job_namespace` kwargs; defaults to the resolved output dataset's `(namespace, name)`. |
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
  - Also contains **column-scoped `INDIRECT`** dependencies that specifically govern that output column's value (e.g., `CONDITIONAL` predicates in `pl.when(...).then(...).otherwise(...)`, `WINDOW` partition/order keys in `.over(...)`, `SORT` keys in `.sort_by(...)`, and expression-level `FILTER` in `.filter(...)` / `.gather(...)` / `.slice(...)`).
  - Deprecated legacy fields (`transformationDescription`, `transformationType` on the field wrapper) are omitted in favor of `inputFields[*].transformations[]`.
- `dataset` *(omitted when empty)*: Array of `InputField` entries for **dataset-wide `INDIRECT`** dependencies (`FILTER`, `JOIN`, `GROUP_BY`, `SORT`). Using the `1-2-0` `dataset` array avoids the legacy Cartesian-product explosion of attaching every filter/join/sort column to every output column.
- `masking`: Boolean flag on each transformation object (`true` when the transformation obfuscates or discards original input values—specifically `hash`, `count`, `n_unique`, `null_count`, `approx_n_unique`, and `len`; `false` otherwise).

### 5.4 Polars Operator & Expression -> OpenLineage Mapping Table

Every Polars IR operator and expression form maps to canonical OpenLineage `ColumnLineageDatasetFacet` `1-2-0` `type`, `subtype`, placement (`fields` vs. `dataset`), and `masking` semantics:

| Polars Operator / Expression | Facet Placement | `type` | `subtype` | `masking` | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Column passthrough (`select("a")`, `SimpleProjection`, `HStack` unmodified cols, `Slice`, untagged `Cache`, unmodified sink fields) | `fields[out]` | `DIRECT` | `IDENTITY` | `false` | Preserves upstream transformation chain. |
| Keyed `PartitionBy` sink | `dataset` | `INDIRECT` | `CONDITIONAL` | `false` | Partition keys govern file placement with either setting of `include_key`. When included, their expressions replace the corresponding output field dependencies. |
| Column rename / alias (`.alias("b")`, `.rename({"a": "b"})`) | `fields[out]` | `DIRECT` | `IDENTITY` | `false` | Value unchanged; only field identifier changes. |
| Vertical / horizontal concat (`Union`, `HConcat`, `MergeSorted` data cols) | `fields[out]` | `DIRECT` | `IDENTITY` | `false` | `Union` / `MergeSorted` union dependencies across branches by column name. |
| Arithmetic, string, temporal, binary, unary, cast, fill_null, clip, round, struct/list ops | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `false` | Multi-operand expressions emit one `InputField` per contributing source column. |
| Hashing (`.hash()`) | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `true` | Marks original value as obfuscated (`masking: true`). |
| Structural reshapes (`explode`, `unnest`, `unpivot`/`melt`) | `fields[out]` | `DIRECT` (`INDIRECT` for `unpivot` variable column) | `TRANSFORMATION` | `false` | `unpivot` links `value_name` as `DIRECT` and `variable_name` as `INDIRECT` to all `on` columns while passing `index` through as `IDENTITY`; `unnest` links subfield outputs to parent struct column. |
| Opaque Python UDFs (`map_batches`, `map_groups`, `map_elements`, `list.eval` / `arr.eval`) | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `false` | Preserves conservative input column edges (`Confidence::Inferred` for opaque plan/expr fallbacks). |
| Explode row cardinality (frame-level explode or an expression that sets projection height) | `dataset` and downstream count fields | `INDIRECT` | Omitted | Inherited | Records the operand with description `explode row cardinality`. |
| Literal / row index (`pl.lit(42)`, `with_row_index`) | `fields[out]` | — | — | — | Emits `"<col>": {"inputFields": []}` (zero upstream column dependencies). |
| File paths (`include_file_paths`) | `fields[out]` | `DIRECT` | `TRANSFORMATION` | `false` | A single-file path is constant and has zero input fields. A multi-file scan or a union of differing file paths cites each physical file's `*` when the file identities are recoverable. Cloud IPC globs with unrecoverable paths fall back to inferred `scan_0` lineage. |
| Aggregations (`sum`, `mean`, `min`, `max`, `first`, `last`, `std`, `var`, `median`, `quantile`, `implode`, `Reduce`) | `fields[out]` | `DIRECT` | `AGGREGATION` | `false` | Multi-row aggregation over source column values. |
| Count / cardinality aggregations (`count`, `n_unique`, `null_count`, `approx_n_unique`, `len`) | `fields[out]` | `DIRECT` | `AGGREGATION` | `true` | Original values cannot be recovered from counts (`masking: true`). |
| Value selected by `min_by` / `max_by` | `fields[out]` | `DIRECT` (value) / `INDIRECT` (selection key) | `AGGREGATION` / `SORT` | `false` | The key determines which value the reduction returns. |
| Conditional branches (`pl.when(cond).then(t).otherwise(o)`) | `fields[out]` | `DIRECT` (value branches) / `INDIRECT` (condition) | `TRANSFORMATION` / `CONDITIONAL` | `false` | Columns in `cond` receive `INDIRECT` / `CONDITIONAL` on `fields[out]`; columns in `t` and `o` receive `DIRECT` / `TRANSFORMATION`. |
| Window functions (`expr.over(partition_by, order_by=...)`) | `fields[out]` | `DIRECT` (target `expr`) / `INDIRECT` (`partition_by`, `order_by`) | `TRANSFORMATION` or `AGGREGATION` / `WINDOW` | `false` | `partition_by` and `order_by` columns attach as `INDIRECT` / `WINDOW` on `fields[out]`. |
| Row filtering (`.filter(pred)`, `.unique(subset)`) | `dataset` | `INDIRECT` | `FILTER` | `false` | Columns referenced in filter predicate / subset affect row membership of the output dataset. |
| Positional gather (`.gather(idxs, null_on_oob=...)`) | `fields[out]` + `dataset` | `DIRECT` (data cols) / `INDIRECT` (indices & order) | `IDENTITY` / `FILTER` (`SORT` when ordered) | `false` | Preserves per-column identity from `input`; records `idxs` values as dataset-level `INDIRECT` / `FILTER` and propagates nullability when `idxs` is nullable or `null_on_oob=True`. |
| Struct evaluation (`.struct.with_fields(...)`, `.struct.eval(...)`, `pl.field(...)`) | `fields[out]` | `DIRECT` (evaluated fields) / `INDIRECT` (nullable outer struct) | `TRANSFORMATION` / `CONDITIONAL` | `false` | Untouched fields in `with_fields` preserve exact per-field provenance; evaluated fields resolve `pl.field(...)` against receiver fields and outer `pl.col(...)` against the enclosing frame; `eval` drops unmentioned fields. |
| Joins (`.join(on=...)`, `left_on`/`right_on`, `join_asof`, `join_where`) | `dataset` | `INDIRECT` | `JOIN` | `false` | Join key and predicate columns from both sides record dataset-level `INDIRECT` / `JOIN`; projected join key columns also carry their `DIRECT` / `IDENTITY` lineage in `fields`. |
| Grouping keys (`group_by(keys)`, `group_by_dynamic(...)`, `rolling(...)`) | `dataset` (+ `fields` for key cols) | `INDIRECT` (grouping impact) / `DIRECT` (projected key) | `GROUP_BY` / `IDENTITY` | `false` | Grouping columns determine aggregation buckets across the dataset (`dataset`: `INDIRECT` / `GROUP_BY`) while passing through as `DIRECT` / `IDENTITY` when projected as output columns. |
| Sorting & ordered merges (`.sort(by)`, `.top_k(by)`, `.bottom_k(by)`, `MergeSorted(key)`) | `dataset` | `INDIRECT` | `SORT` | `false` | Sort/merge key columns determine row order (and `top_k`/`bottom_k` row selection). |

Polars 2.1 and 2.2 lower zero-length frame slices into empty DataFrame scans.
The bridge resolves schema callbacks once in a private plan and reads the same
cached IR for traversal and opaque expression display. When it finds an empty
scan in the private unoptimized visitor, it checks live arena entries, including inputs left behind by folded
slices, before streaming the original DSL. For a caller-supplied visitor the bridge checks only nodes reachable from its root. The writer discards DataFrame
payloads and bounds retained plan metadata. Serialization stops at Python
callbacks without pickling them. The bridge removes empty-slice sources where
the DSL and IR agree and reports unmatched empty scans with inferred confidence.

### 5.5 Transitive Composition Rules

When composing transformations across multiple stages in a DAG (from source leaf to final output column), `polars-lineage-core` (`crates/polars-lineage-core/src/analyzer/provenance.rs`) applies deterministic composition rules:

1. **Directness precedence**: Applying an `INDIRECT` hop to an upstream dependency produces an `INDIRECT` step (preserving any upstream `INDIRECT` control dependencies). Applying a `DIRECT` hop only advances paths that already carry a `DIRECT` step; upstream `INDIRECT` control dependencies remain `INDIRECT` and cannot become `DIRECT` downstream.
2. **Identity replacement & multi-stage preservation**: When a non-identity `DIRECT` step (`TRANSFORMATION` or `AGGREGATION`) is applied over an `IDENTITY` step, `IDENTITY` is replaced by the concrete step. Chained non-identity `DIRECT` steps (for example, `TRANSFORMATION` followed by `AGGREGATION`) retain each distinct transformation entry on the `InputField`.
3. **Masking monotonicity**: Once a path passes through a masking transformation such as `hash` or `count`, later steps on that path inherit `masking: true`. When masked and unmasked paths converge, each keeps its own masking state.
4. **Multi-path deduplication**: `normalize` groups dependencies by `(dataset, field)` and deduplicates transformation steps by `(type, subtype, description, masking)` by inserting new predecessors before their next shared successor. Independent steps keep traversal order. When deduplication makes two paths impose opposite orders on shared steps, the first path determines their order.

---

## 6. OpenLineage Dataset Naming (`namespace` & `name`)

`polars-lineage-core` (`crates/polars-lineage-core/src/uri.rs`) implements the [OpenLineage Dataset Naming Convention](https://openlineage.io/docs/spec/naming):

| Source / Target Kind | Example Input URI / Path | OpenLineage `namespace` | OpenLineage `name` |
| :--- | :--- | :--- | :--- |
| S3 / GCS | `s3://analytics-bucket/raw/orders/*.parquet` | `s3://analytics-bucket` | `raw/orders/*.parquet` |
| Azure Blob (`abfs` / `abfss`) | `abfss://container@acct.dfs.core.windows.net/raw/orders.parquet` | `abfss://container@acct.dfs.core.windows.net` | `raw/orders.parquet` |
| PostgreSQL / MySQL | `postgres://db.internal:5432/warehouse/public.orders` | `postgres://db.internal:5432` *(default ports `5432` / `3306`)* | `warehouse.public.orders` |
| Snowflake | `snowflake://acct/db/schema/table` | `snowflake://acct` | `db.schema.table` |
| BigQuery | `bigquery://project/dataset/table` | `bigquery` | `project.dataset.table` |
| HTTP / HTTPS | `https://api.example.com/v1/accounts` | `https://api.example.com` | `v1/accounts` |
| Local filesystem | `/data/lake/orders.parquet`, `orders.parquet`, or `file:///data/lake/orders.parquet` | `file` | `/data/lake/orders.parquet` *(relative paths stay relative)* |
| In-memory `DataFrameScan` | *(untagged `pl.DataFrame(...).lazy()`)* | `polars://memory` | `dataframe_<scan_id>` |
| Custom `PythonScan` | *(untagged `register_io_source`)* | `polars://python` | `source_name` *(or `scan_<node_id>`)* |
| Explicit `add_source` / `set_destination` | `add_source(name="orders", uri="postgres://...")` or `add_source(name="orders")` | Parsed from `uri` (or `polars://memory` when `uri` is omitted; overridden by explicit `namespace`) | Parsed from `uri` (falling back to `name`) |
| Default output dataset | *(no `Sink`, `set_destination`, `destination_table`, or `output_*` override)* | `polars://memory` | `output` |

---

## 7. Implementation Map

This specification corresponds to the `polars-lineage` v2 workstreams:

- **#24 — Pure Rust Core Engine (`crates/polars-lineage-core`)**: Canonical IR, URI resolver, iterative DAG lineage analyzer, OpenLineage `2-0-2` / `1-2-0` emitters, and JSON/Markdown/DOT exporters.
- **#25 — PyO3 Bridge & Python API (`crates/polars-lineage-py`, `python/polars_lineage`)**: Polars v2 `NodeTraverser` walker for all 20 `_ir_nodes`, opaque UDF fallback, `Cache(id_)` source tagging, `WeakKeyDictionary` per-frame metadata, and the `LazyFrame.lineage` namespace + module-level functions.
- **#26 — E2E Validation Suite (`tests/`)**: End-to-end Polars v2 `LazyFrame` tests validating emitted OpenLineage payloads offline against `tests/schemas/OpenLineage.json`, `tests/schemas/ColumnLineageDatasetFacet.json`, and `tests/schemas/SchemaDatasetFacet.json`.
- **#27 — CI/CD, Maturin Release & Docs (`.github/workflows/`, `mise.toml`, `README.md`, `AGENTS.md`, `docs/architecture.md`)**: Rust + Python CI, cross-platform `abi3` Maturin wheel + sdist release workflow, `mise` task definitions, and v2 user/architecture documentation.
