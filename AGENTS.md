# AGENTS

`polars-lineage` extracts column-level lineage from Polars plans and emits
OpenLineage events and facets.

## Core rules

- Create a GitHub issue before starting a feature-sized change.
- Prefer small commits and push frequently.
- Run a review pass (sub-agent or equivalent) for non-trivial diffs.
- Keep exports deterministic. Sort datasets and dependencies by identity and
  preserve field order in dataset schema facets.
- Use test-driven development for behavior changes.

## Testing

Use the commands in [README.md](README.md). Add Rust behavior tests through
`polars_lineage_core::analyze` or the public exporters. The PyO3 crate adapts the
Python package to the core. Keep the core independent of Python.
