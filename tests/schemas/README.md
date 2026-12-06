# OpenLineage JSON Schema Test Fixtures

This directory contains verbatim copies of the official OpenLineage JSON Schemas used by the `polars-lineage` test suite to validate emitted lineage payloads offline and deterministically.

## Included Schemas

| File | Spec Version | Canonical `$id` | Upstream Source |
| :--- | :--- | :--- | :--- |
| `OpenLineage.json` | `2-0-2` | `https://openlineage.io/spec/2-0-2/OpenLineage.json` | <https://raw.githubusercontent.com/OpenLineage/OpenLineage/main/spec/OpenLineage.json> |
| `ColumnLineageDatasetFacet.json` | `1-2-0` | `https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json` | <https://raw.githubusercontent.com/OpenLineage/OpenLineage/main/spec/facets/ColumnLineageDatasetFacet.json> |
| `SchemaDatasetFacet.json` | `1-2-0` | `https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json` | <https://raw.githubusercontent.com/OpenLineage/OpenLineage/main/spec/facets/SchemaDatasetFacet.json> |

## Provenance & Refresh Policy

- These files are committed unmodified from the upstream [`OpenLineage/OpenLineage`](https://github.com/OpenLineage/OpenLineage) repository (`spec/` and `spec/facets/`).
- `ColumnLineageDatasetFacet.json` and `SchemaDatasetFacet.json` reference `https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetFacet` via `$ref`; test validators resolve that `$ref` locally against `OpenLineage.json` so validation requires no network access.
- Do not hand-edit these schemas. When upgrading to a newer OpenLineage spec release, re-download all files from upstream and update the version table above.
