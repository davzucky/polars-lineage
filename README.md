# polars-lineage

`polars-lineage-core` analyzes Polars query plans represented as Rust
`PlanGraph` values. It tracks the columns that supply output values and the
columns that influence results through joins, filters, and other operations.
The crate exports OpenLineage 2-0-2 run events with column lineage and schema
facets, plus JSON, Markdown, and Graphviz DOT.

The Python package currently exposes `polars_lineage.__version__` and
`polars_lineage.core_version()`. A subsequent change will connect Polars
`LazyFrame` plans to the Rust analyzer.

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
