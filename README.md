# polars-lineage

Rust-powered column-level lineage for **any Polars v2 `LazyFrame`**, emitting spec-compliant **[OpenLineage 2-0-2](https://openlineage.io/)** events (`RunEvent`, `ColumnLineageDatasetFacet` `1-2-0`, `SchemaDatasetFacet` `1-2-0`) alongside deterministic JSON, Markdown/Mermaid, and Graphviz DOT exports.

- **Works on any `LazyFrame` out of the box** — inspects Polars v2's structured logical IR (`NodeTraverser`) directly, with zero manual registration for file scans, lazy sinks, or in-memory frames.
- **No query execution & no monkey-patching** — extracts lineage without running the query, and tags custom sources with native Polars `Cache` nodes that Polars optimizes away at execution time.
- **Full `DIRECT` and `INDIRECT` column provenance** — tracks identity, transformations, aggregations, masking (`hash`, `count`, `n_unique`, `null_count`, `approx_n_unique`, `len`), conditionals, windows, and dataset-level filter/join/group-by/sort dependencies.
- **Pure Rust core** — deterministic, sorted outputs built in [`crates/polars-lineage-core`](crates/polars-lineage-core) and exposed to Python via PyO3 `abi3` wheels.

---

## Installation

Requires **Python >= 3.11** and **Polars >= 2.1.0**.

```sh
pip install polars-lineage
```

Or with [uv](https://docs.astral.sh/uv/):

```sh
uv add polars-lineage
```

---

## Quickstart (Zero Config)

Importing `polars_lineage` registers the `LazyFrame.lineage` namespace. File scans and lazy sinks supply OpenLineage dataset identities automatically, and raw in-memory `DataFrame.lazy()` frames receive deterministic `polars://memory` dataset IDs.

```python
import tempfile
from pathlib import Path

import polars as pl
import polars_lineage  # registers LazyFrame.lineage

with tempfile.TemporaryDirectory() as tmp:
    tmp_dir = Path(tmp)
    orders_path = tmp_dir / "orders.parquet"
    customers_path = tmp_dir / "customers.parquet"
    out_path = tmp_dir / "customer_totals.parquet"

    pl.DataFrame(
        {
            "order_id": [1, 2],
            "customer_id": [10, 20],
            "amount": [100.0, 250.0],
            "status": ["paid", "paid"],
        }
    ).write_parquet(orders_path)
    pl.DataFrame(
        {
            "customer_id": [10, 20],
            "segment": ["enterprise", "smb"],
        }
    ).write_parquet(customers_path)

    # 1. File scans + filter + join + aggregation -> zero manual tagging required
    orders = pl.scan_parquet(orders_path)
    customers = pl.scan_parquet(customers_path)
    report = (
        orders.filter(pl.col("status") == "paid")
        .join(customers, on="customer_id", how="inner")
        .group_by("customer_id", "segment")
        .agg(
            pl.col("amount").sum().alias("total_amount"),
            pl.col("order_id").count().alias("order_count"),
        )
    )
    event = report.lineage.extract(output_uri="s3://analytics-lake/curated/customer_totals.parquet")
    assert event["schemaURL"] == "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
    assert len(event["inputs"]) == 2

    # 2. Lazy sink_parquet automatically sets the output dataset URI
    sink_plan = report.sink_parquet(out_path, lazy=True)
    sink_event = sink_plan.lineage.extract()
    assert sink_event["outputs"][0]["namespace"] == "file"
    assert sink_event["outputs"][0]["name"] == str(out_path)

# 3. Raw in-memory DataFrame.lazy() works with zero registration too
raw = pl.DataFrame({"price": [10.0, 20.0], "qty": [2, 3]}).lazy()
revenue = raw.select((pl.col("price") * pl.col("qty")).alias("revenue"))
mem_event = revenue.lineage.extract()
assert mem_event["inputs"][0]["namespace"] == "polars://memory"
assert sorted(
    dep["field"]
    for dep in mem_event["outputs"][0]["facets"]["columnLineage"]["fields"]["revenue"]["inputFields"]
) == ["price", "qty"]
```

> [!TIP]
> When using Python UDFs (`map_elements`, `map_batches`), declare `return_dtype` or an explicit output `schema` so Polars can resolve the logical schema during lineage extraction without invoking your Python function on dummy data.

---

## Tagging Sources, Destinations, and Jobs

Use `add_source`, `set_destination`, and `set_job` when you want to give in-memory frames logical warehouse/object-store identities or override auto-detected file URIs:

- `lf.lineage.add_source(*, name, uri=None, namespace=None, destination_table=None) -> pl.LazyFrame`
- `lf.lineage.set_destination(*, name, uri=None, namespace=None) -> pl.LazyFrame`
- `lf.lineage.set_job(*, name, namespace="polars-lineage") -> pl.LazyFrame`

### How Zero-Monkey-Patch Tagging Works

`add_source` wraps the frame's internal logical plan in a native Polars `Cache(id_)` node and records the `cache_id -> metadata` mapping in a thread-safe registry. Because the tag lives inside Polars' own logical plan rather than on a monkey-patched Python wrapper:

- Tags survive **multi-joins**, **self-joins**, **`pl.concat`**, **`pl.SQLContext`**, and any third-party helper function that takes and returns a `pl.LazyFrame`.
- During **lineage extraction**, `polars-lineage` visits the unoptimized plan (`QueryOptFlags.none()`), keeping every `Cache(id_)` marker intact.
- During **query execution** (`.collect()` / `.sink_*()`), Polars' optimizer automatically eliminates single-use `Cache` nodes, adding **zero runtime overhead**.

### Multi-Joins, Self-Joins, and `pl.SQLContext`

```python
import polars as pl
import polars_lineage  # registers LazyFrame.lineage

orders = (
    pl.DataFrame(
        {
            "order_id": [1, 2],
            "customer_id": [10, 20],
            "region_id": [100, 200],
            "amount": [100.0, 250.0],
            "status": ["paid", "paid"],
        }
    )
    .lazy()
    .lineage.add_source(name="orders", uri="s3://analytics-lake/raw/orders.parquet")
)

customers = (
    pl.DataFrame({"customer_id": [10, 20], "parent_id": [None, 10], "segment": ["enterprise", "smb"]})
    .lazy()
    .lineage.add_source(
        name="customers",
        uri="postgres://db.internal:5432/warehouse/public.customers",
    )
)

regions = (
    pl.DataFrame({"region_id": [100, 200], "region_name": ["NA", "EMEA"]})
    .lazy()
    .lineage.add_source(name="regions", uri="s3://analytics-lake/ref/regions.parquet")
)

# Multi-join preserving all three source tags
multi_join = (
    orders.filter(pl.col("status") == "paid")
    .join(customers, on="customer_id", how="inner")
    .join(regions, on="region_id", how="left")
    .group_by("customer_id", "segment", "region_name")
    .agg(pl.col("amount").sum().alias("total_amount"))
    .lineage.set_destination(
        name="regional_totals",
        uri="s3://analytics-lake/curated/regional_totals.parquet",
    )
    .lineage.set_job(name="build_regional_totals", namespace="analytics")
)
multi_event = multi_join.lineage.extract()
assert len(multi_event["inputs"]) == 3
assert multi_event["job"] == {"namespace": "analytics", "name": "build_regional_totals"}

# Self-join preserving left and right attribution cleanly
hierarchy = customers.join(
    customers.select(
        pl.col("customer_id").alias("parent_id"),
        pl.col("segment").alias("parent_segment"),
    ),
    on="parent_id",
    how="left",
)
self_facet = hierarchy.lineage.column_lineage_facet()
assert self_facet["fields"]["parent_segment"]["inputFields"][0]["field"] == "segment"

# pl.SQLContext compiles SQL directly over tagged LazyFrames
ctx = pl.SQLContext(orders=orders, customers=customers)
sql_report = ctx.execute(
    """
    SELECT
        c.segment,
        SUM(o.amount) AS revenue
    FROM orders o
    INNER JOIN customers c ON o.customer_id = c.customer_id
    WHERE o.status = 'paid'
    GROUP BY c.segment
    """
).lineage.set_destination(
    name="segment_revenue",
    uri="s3://analytics-lake/curated/segment_revenue.parquet",
)
sql_event = sql_report.lineage.extract()
assert {inp["name"] for inp in sql_event["inputs"]} == {
    "raw/orders.parquet",
    "warehouse.public.customers",
}
```

---

## Reading lineage

File scans use the resolved paths as input datasets. A local IPC glob can contribute several files. When Polars hides an IPC source and the bridge cannot verify its paths, canonical JSON reports inferred lineage. Hive partition fields come from directory names and reference the file dataset through `*`. They appear in the scan output schema. HTTP dataset names retain trailing and repeated path slashes.

A keyed `pl.PartitionBy` sink records the key expression as dataset-level indirect conditional lineage. With `include_key=False`, the key still determines the destination partition. When Polars exposes the sink payload, the output schema describes the columns written. A Python file-path callback can hide the payload. In that case the bridge omits unverified key fields from the written schema, retains their dataset-level placement dependencies, and uses the destination when Polars exposes it before the callback in the bounded plan metadata. When the visitor identifies every expression in a `select` as scalar, a subsequent `pl.len()` has no input fields, even after a filter. Polars 2.1 and 2.2 hide the `returns_scalar` flag of `map_batches` in a resolved plan. A count after that UDF retains possible row dependencies with `inferred` confidence.

For `x.top_k_by("score", k)`, `x` supplies the values, `score` controls their order, and a column used for `k` controls selection. An `explode` can change a downstream row count. A `set_sorted` hint passes column lineage through. Reductions such as `product`, `null_count`, and Boolean `any` and `all` are classified as aggregations.

The bridge inspects Polars' resolved plan. Unsupported visitor nodes and expressions can produce inferred dependencies. Metadata recovery has bounded work and serialization budgets (256 KiB for join validation, 1 MiB for IPC JSON and 2 MiB for plan shape). Use `polars_lineage.clear_registry()` to forget process-wide source tags for future exports.

## Export Formats

Every export method is available both on the `LazyFrame.lineage` namespace (`lf.lineage.<method>(...)`) and as a top-level function (`polars_lineage.<method>(lf, ...)`).

| Method / Function | Return Type | Output Format |
| :--- | :--- | :--- |
| `extract(...)` / `to_openlineage(...)` | `dict[str, Any]` | OpenLineage `2-0-2` `RunEvent` dictionary with `SchemaDatasetFacet` (`1-2-0`) and `ColumnLineageDatasetFacet` (`1-2-0`). |
| `to_openlineage_json(*, indent=2, ...)` | `str` | Pretty-printed (or compact with `indent=None`) OpenLineage `2-0-2` `RunEvent` JSON string. |
| `column_lineage_facet(*, producer=None, ...)` | `dict[str, Any]` | Standalone OpenLineage `ColumnLineageDatasetFacet` (`1-2-0`) dictionary. |
| `to_json(...)` | `str` | Canonical `polars-lineage` JSON containing datasets, column dependencies, transformation steps, and confidence (`exact` / `inferred`). |
| `to_markdown(...)` | `str` | Markdown report with an embedded Mermaid `flowchart LR`, output column lineage table, and dataset-level indirect lineage table. |
| `to_dot(...)` | `str` | Graphviz DOT (`digraph lineage`) dataset graph. |

All export methods accept optional `output_name`, `output_uri`, and `output_namespace` overrides. `extract`, `to_openlineage`, `to_openlineage_json`, `to_json`, `to_markdown`, and `to_dot` also accept `job_name` and `job_namespace`. Event exports (`extract`, `to_openlineage`, `to_openlineage_json`) additionally accept `event_type` (default `"COMPLETE"`), `run_id` (`UUID | str`), `event_time` (`datetime | str`), and `producer` (`str`).

```python
import polars as pl
import polars_lineage

orders = (
    pl.DataFrame(
        {
            "order_id": [1, 2],
            "customer_id": [10, 20],
            "amount": [100.0, 250.0],
            "status": ["paid", "paid"],
        }
    )
    .lazy()
    .lineage.add_source(name="orders", uri="s3://analytics-lake/raw/orders.parquet")
)

customers = (
    pl.DataFrame({"customer_id": [10, 20], "segment": ["enterprise", "smb"]})
    .lazy()
    .lineage.add_source(
        name="customers",
        uri="postgres://db.internal:5432/warehouse/public.customers",
    )
)

report = (
    orders.filter(pl.col("status") == "paid")
    .join(customers, on="customer_id", how="inner")
    .group_by("customer_id", "segment")
    .agg(
        pl.col("amount").sum().alias("total_amount"),
        pl.col("order_id").count().alias("order_count"),
    )
    .lineage.set_destination(
        name="customer_totals",
        uri="s3://analytics-lake/curated/customer_totals.parquet",
    )
    .lineage.set_job(name="daily_customer_totals", namespace="analytics")
)

# Namespace methods and module-level functions are equivalent
event_dict = report.lineage.to_openlineage(
    run_id="0195f1e0-0000-7000-8000-000000000001",
    event_time="2026-01-15T08:00:00Z",
)
event_json = polars_lineage.to_openlineage_json(
    report,
    run_id="0195f1e0-0000-7000-8000-000000000001",
    event_time="2026-01-15T08:00:00Z",
)
facet = report.lineage.column_lineage_facet()
canonical_json = report.lineage.to_json()
markdown_report = report.lineage.to_markdown()
dot_graph = report.lineage.to_dot()

assert event_dict["job"]["name"] == "daily_customer_totals"
assert "ColumnLineageDatasetFacet" in event_json
assert facet["fields"]["order_count"]["inputFields"][0]["transformations"][0]["masking"] is True
assert '"confidence": "exact"' in canonical_json
assert "flowchart LR" in markdown_report
assert "digraph lineage" in dot_graph
```

### Markdown / Mermaid Preview

Calling `report.lineage.to_markdown()` on the example above produces a ready-to-render report:

```mermaid
flowchart LR
    output["s3://analytics-lake / curated/customer_totals.parquet"]
    input0["postgres://db.internal:5432 / warehouse.public.customers"] --> output
    input1["s3://analytics-lake / raw/orders.parquet"] --> output
```

| Output field | Input dataset | Input field | Transformations | Confidence |
| --- | --- | --- | --- | --- |
| `customer_id` | `s3://analytics-lake / raw/orders.parquet` | `customer_id` | `DIRECT / IDENTITY (identity)` | `Exact` |
| `order_count` | `s3://analytics-lake / raw/orders.parquet` | `order_id` | `DIRECT / AGGREGATION (count) (masked)` | `Exact` |
| `segment` | `postgres://db.internal:5432 / warehouse.public.customers` | `segment` | `DIRECT / IDENTITY (identity)` | `Exact` |
| `total_amount` | `s3://analytics-lake / raw/orders.parquet` | `amount` | `DIRECT / AGGREGATION (sum)` | `Exact` |

---

## Sample OpenLineage 2-0-2 Output

Generated directly from `report.lineage.to_openlineage_json(...)` in the example above:

```json
{
  "eventTime": "2026-01-15T08:00:00Z",
  "eventType": "COMPLETE",
  "inputs": [
    {
      "facets": {
        "schema": {
          "_producer": "https://github.com/davzucky/polars-lineage/tree/v2.0.0",
          "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet",
          "fields": [
            {
              "name": "customer_id",
              "ordinal_position": 1,
              "type": "Int64"
            },
            {
              "name": "segment",
              "ordinal_position": 2,
              "type": "String"
            }
          ]
        }
      },
      "name": "warehouse.public.customers",
      "namespace": "postgres://db.internal:5432"
    },
    {
      "facets": {
        "schema": {
          "_producer": "https://github.com/davzucky/polars-lineage/tree/v2.0.0",
          "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet",
          "fields": [
            {
              "name": "order_id",
              "ordinal_position": 1,
              "type": "Int64"
            },
            {
              "name": "customer_id",
              "ordinal_position": 2,
              "type": "Int64"
            },
            {
              "name": "amount",
              "ordinal_position": 3,
              "type": "Float64"
            },
            {
              "name": "status",
              "ordinal_position": 4,
              "type": "String"
            }
          ]
        }
      },
      "name": "raw/orders.parquet",
      "namespace": "s3://analytics-lake"
    }
  ],
  "job": {
    "name": "daily_customer_totals",
    "namespace": "analytics"
  },
  "outputs": [
    {
      "facets": {
        "columnLineage": {
          "_producer": "https://github.com/davzucky/polars-lineage/tree/v2.0.0",
          "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
          "dataset": [
            {
              "field": "customer_id",
              "name": "warehouse.public.customers",
              "namespace": "postgres://db.internal:5432",
              "transformations": [
                {
                  "description": "join key",
                  "masking": false,
                  "subtype": "JOIN",
                  "type": "INDIRECT"
                }
              ]
            },
            {
              "field": "segment",
              "name": "warehouse.public.customers",
              "namespace": "postgres://db.internal:5432",
              "transformations": [
                {
                  "description": "group by",
                  "masking": false,
                  "subtype": "GROUP_BY",
                  "type": "INDIRECT"
                }
              ]
            },
            {
              "field": "customer_id",
              "name": "raw/orders.parquet",
              "namespace": "s3://analytics-lake",
              "transformations": [
                {
                  "description": "join key",
                  "masking": false,
                  "subtype": "JOIN",
                  "type": "INDIRECT"
                },
                {
                  "description": "group by",
                  "masking": false,
                  "subtype": "GROUP_BY",
                  "type": "INDIRECT"
                }
              ]
            },
            {
              "field": "status",
              "name": "raw/orders.parquet",
              "namespace": "s3://analytics-lake",
              "transformations": [
                {
                  "description": "filter predicate",
                  "masking": false,
                  "subtype": "FILTER",
                  "type": "INDIRECT"
                }
              ]
            }
          ],
          "fields": {
            "customer_id": {
              "inputFields": [
                {
                  "field": "customer_id",
                  "name": "raw/orders.parquet",
                  "namespace": "s3://analytics-lake",
                  "transformations": [
                    {
                      "description": "identity",
                      "masking": false,
                      "subtype": "IDENTITY",
                      "type": "DIRECT"
                    }
                  ]
                }
              ]
            },
            "order_count": {
              "inputFields": [
                {
                  "field": "order_id",
                  "name": "raw/orders.parquet",
                  "namespace": "s3://analytics-lake",
                  "transformations": [
                    {
                      "description": "count",
                      "masking": true,
                      "subtype": "AGGREGATION",
                      "type": "DIRECT"
                    }
                  ]
                }
              ]
            },
            "segment": {
              "inputFields": [
                {
                  "field": "segment",
                  "name": "warehouse.public.customers",
                  "namespace": "postgres://db.internal:5432",
                  "transformations": [
                    {
                      "description": "identity",
                      "masking": false,
                      "subtype": "IDENTITY",
                      "type": "DIRECT"
                    }
                  ]
                }
              ]
            },
            "total_amount": {
              "inputFields": [
                {
                  "field": "amount",
                  "name": "raw/orders.parquet",
                  "namespace": "s3://analytics-lake",
                  "transformations": [
                    {
                      "description": "sum",
                      "masking": false,
                      "subtype": "AGGREGATION",
                      "type": "DIRECT"
                    }
                  ]
                }
              ]
            }
          }
        },
        "schema": {
          "_producer": "https://github.com/davzucky/polars-lineage/tree/v2.0.0",
          "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet",
          "fields": [
            {
              "name": "customer_id",
              "ordinal_position": 1,
              "type": "Int64"
            },
            {
              "name": "segment",
              "ordinal_position": 2,
              "type": "String"
            },
            {
              "name": "total_amount",
              "ordinal_position": 3,
              "type": "Float64"
            },
            {
              "name": "order_count",
              "ordinal_position": 4,
              "type": "UInt32"
            }
          ]
        }
      },
      "name": "curated/customer_totals.parquet",
      "namespace": "s3://analytics-lake"
    }
  ],
  "producer": "https://github.com/davzucky/polars-lineage/tree/v2.0.0",
  "run": {
    "runId": "0195f1e0-0000-7000-8000-000000000001"
  },
  "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
}
```

---

## Pure Rust Core Crate

The lineage engine lives in [`crates/polars-lineage-core`](crates/polars-lineage-core) with **zero Python or PyO3 dependencies**:

- `ir`: Canonical typed arenas (`PlanGraph`, `PlanNode`, `ExprNode`, `FieldSchema`, `DatasetSpec`, `SourceTag`).
- `uri`: OpenLineage dataset naming (`parse_dataset_uri` for `s3://`, `gs://`, `abfs://`, `postgres://`, `mysql://`, `snowflake://`, `bigquery://`, `http(s)://`, `file`, and `polars://memory`).
- `analyzer`: Iterative postorder DAG column-lineage solver (`analyze(&plan) -> Result<LineageResult, LineageError>`).
- `openlineage`: Spec-compliant OpenLineage `2-0-2` `RunEvent` and `1-2-0` `ColumnLineageDatasetFacet` / `SchemaDatasetFacet` emitters (`to_run_event`, `to_column_lineage_facet`).
- `export`: Deterministic `to_json`, `to_markdown`, and `to_dot` exporters.

[`crates/polars-lineage-py`](crates/polars-lineage-py) bridges Polars v2's `NodeTraverser` into `PlanGraph` and compiles to `polars_lineage._native` via Maturin. See [`docs/architecture.md`](docs/architecture.md) for the full design specification.

---

## Development

Requires **Rust >= 1.85**, **Python >= 3.11**, and **[uv](https://docs.astral.sh/uv/)**. [mise](https://mise.jdx.dev/) pins the toolchain and defines project tasks in [`mise.toml`](mise.toml):

```sh
mise install
uv sync --dev
mise run check   # runs lint + test for both Rust and Python
mise run build   # builds wheel and sdist via uv/maturin
```

Or run each check directly with `cargo` and `uv`:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

uv sync --dev
uv run ruff check .
uv run mypy
uv run pytest
uv build
```
