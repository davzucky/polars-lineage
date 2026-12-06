import json
from pathlib import Path

import polars as pl
from jsonschema import Draft202012Validator, FormatChecker
from polars_lineage import extract
from referencing import Registry, Resource


def test_run_event_and_facets_validate_offline() -> None:
    schema_dir = Path(__file__).parents[1] / "schemas"
    documents = {
        name: json.loads((schema_dir / f"{name}.json").read_text())
        for name in ("OpenLineage", "ColumnLineageDatasetFacet", "SchemaDatasetFacet")
    }
    registry = Registry().with_resources(
        (schema["$id"], Resource.from_contents(schema)) for schema in documents.values()
    )

    def validate(payload: dict, name: str, definition: str) -> None:
        expected = f"{documents[name]['$id']}#/$defs/{definition}"
        assert payload.get("schemaURL", payload.get("_schemaURL")) == expected
        Draft202012Validator(
            {"$ref": expected}, registry=registry, format_checker=FormatChecker()
        ).validate(payload)

    orders = pl.LazyFrame({"id": [1], "amount": [2], "mask": [True]})
    orders.lineage.add_source(name="orders", uri="postgres://warehouse/raw/orders")
    accounts = pl.LazyFrame({"id": [1], "details": [{"profile": {"name": "Ada"}}]})
    query = orders.filter("mask").join(accounts, on="id").with_columns(pl.col("amount").hash())
    event = extract(query, output_uri="s3://analytics/report.parquet")
    validate(event, "OpenLineage", "RunEvent")
    for dataset in event["inputs"] + event["outputs"]:
        validate(dataset["facets"]["schema"], "SchemaDatasetFacet", "SchemaDatasetFacet")
    facet = event["outputs"][0]["facets"]["columnLineage"]
    validate(facet, "ColumnLineageDatasetFacet", "ColumnLineageDatasetFacet")
    validate(
        query.lineage.column_lineage_facet(),
        "ColumnLineageDatasetFacet",
        "ColumnLineageDatasetFacet",
    )
    assert facet["dataset"]
    assert facet["fields"]["amount"]["inputFields"][0]["transformations"][0]["masking"]
