# polars-lineage

`polars-lineage-core` analyzes Polars query plans represented as Rust
`PlanGraph` values. It tracks the columns that supply output values and the
columns that influence results through joins, filters, and other operations.
The crate exports OpenLineage 2-0-2 run events with column lineage and schema
facets, plus JSON, Markdown, and Graphviz DOT.

Import `polars_lineage` to register the `LazyFrame.lineage` namespace. It
inspects the plan without executing the query. File scans and lazy sinks supply
dataset names automatically. Use `add_source` to name an in-memory source or
override the identity of a scanned dataset. Declare UDF output types with
`return_dtype` or an output `schema` so Polars can resolve the plan without
calling your function for type inference.

```python
import polars as pl
import polars_lineage

orders = pl.scan_parquet("orders.parquet")
report = orders.group_by("customer_id").agg(pl.col("amount").sum())
event = polars_lineage.extract(report, output_uri="customer_totals.parquet")
```

Use `report.lineage.to_openlineage_json()` for an event as JSON,
`report.lineage.column_lineage_facet()` for a standalone facet, or
`report.lineage.to_json()`, `to_markdown()`, and `to_dot()` for other exports.

## Development

Use Rust 1.85 or newer and Python 3.12 or newer.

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
