# AGENTS

`polars-lineage` extracts deterministic column-level lineage from Polars v2
`LazyFrame` query plans and emits OpenLineage `2-0-2` events and `1-2-0` facets
alongside JSON, Markdown/Mermaid, and Graphviz DOT exports.

## Architecture boundaries

- `crates/polars-lineage-core`: Pure Rust lineage engine (`ir`, `uri`,
  `analyzer`, `openlineage`, `export`). Keep it completely independent of
  Python and PyO3.
- `crates/polars-lineage-py`: PyO3 (`abi3-py311`) bridge that walks Polars v2's
  `NodeTraverser` (`QueryOptFlags.none()._pyoptflags`), translates IR and
  expressions into `PlanGraph`, and exposes `polars_lineage._native`.
- `python/polars_lineage`: Thin Python facade registering
  `LazyFrameLineageNamespace` (`LazyFrame.lineage`) and matching top-level
  functions. Source tags use native Polars `Cache(id_)` nodes; per-frame
  destination/job metadata uses `WeakKeyDictionary[LazyFrameLineageNamespace, ...]`
  (because `pl.LazyFrame` is unhashable).
- Keep `[workspace.package].version` in `Cargo.toml` and `[project].version` in
  `pyproject.toml` identical; the release workflow enforces this invariant.
- See [docs/architecture.md](docs/architecture.md) for the full design spec.

## Core rules

- Create a GitHub issue before starting a feature-sized change.
- Prefer small commits and push frequently.
- Run a review pass (sub-agent or equivalent) for non-trivial diffs.
- Keep exports deterministic. Sort datasets and dependencies by identity and
  preserve field order in dataset schema facets.
- Use test-driven development for behavior changes.

## Toolchain & testing

Toolchain versions and tasks are defined in [mise.toml](mise.toml) (`mise run
lint`, `mise run test`, `mise run check`, `mise run build`). You can also run
the underlying `cargo` and `uv` commands listed in [README.md](README.md). Add
Rust behavior tests through `polars_lineage_core::analyze` or the public
exporters, and validate Python OpenLineage outputs offline against the vendored
schemas in `tests/schemas/`.
