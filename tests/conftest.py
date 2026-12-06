"""Validate emitted OpenLineage payloads using only the vendored schemas."""

import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from polars_lineage.namespace import clear_registry
from referencing import Registry, Resource

SCHEMA_DIR = Path(__file__).parent / "schemas"
SPEC = "https://openlineage.io/spec"
DOCUMENTS = {
    "OpenLineage": f"{SPEC}/2-0-2/OpenLineage.json",
    "ColumnLineageDatasetFacet": f"{SPEC}/facets/1-2-0/ColumnLineageDatasetFacet.json",
    "SchemaDatasetFacet": f"{SPEC}/facets/1-2-0/SchemaDatasetFacet.json",
}


def _resource(name: str, uri: str) -> Resource:
    schema = json.loads((SCHEMA_DIR / f"{name}.json").read_text(encoding="utf-8"))
    assert schema["$id"] == uri
    return Resource.from_contents(schema)


# The default registry has no retrieval callback for external references.
REGISTRY = Registry().with_resources((uri, _resource(name, uri)) for name, uri in DOCUMENTS.items())


def _validator(document: str, definition: str) -> Draft202012Validator:
    return Draft202012Validator(
        {"$ref": f"{DOCUMENTS[document]}#/$defs/{definition}"},
        registry=REGISTRY,
        format_checker=FormatChecker(),
    )


RUN_EVENT = _validator("OpenLineage", "RunEvent")
SCHEMA_FACET = _validator("SchemaDatasetFacet", "SchemaDatasetFacet")
COLUMN_FACET = _validator("ColumnLineageDatasetFacet", "ColumnLineageDatasetFacet")


def _validate(payload: dict[str, Any], validator: Draft202012Validator, url_key: str) -> None:
    validator.validate(payload)
    assert payload[url_key] == validator.schema["$ref"]


def assert_valid_openlineage_event(event: dict[str, Any]) -> None:
    _validate(event, RUN_EVENT, "schemaURL")
    for dataset in event["inputs"] + event["outputs"]:
        _validate(dataset["facets"]["schema"], SCHEMA_FACET, "_schemaURL")
    for dataset in event["outputs"]:
        _validate(dataset["facets"]["columnLineage"], COLUMN_FACET, "_schemaURL")


@pytest.fixture(autouse=True)
def isolate_source_registry():
    clear_registry()
    yield
    clear_registry()


@pytest.fixture(scope="session")
def validate_event():
    return assert_valid_openlineage_event


@pytest.fixture(scope="session")
def validate_column_facet():
    def validate(facet: dict[str, Any]) -> None:
        _validate(facet, COLUMN_FACET, "_schemaURL")

    return validate
