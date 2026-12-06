from copy import deepcopy

import polars as pl
import pytest
from jsonschema import ValidationError
from polars_lineage import extract


def test_run_event_and_facets_validate_offline(validate_event, validate_column_facet) -> None:
    orders = pl.LazyFrame({"id": [1], "amount": [2], "mask": [True]})
    orders.lineage.add_source(name="orders", uri="postgres://warehouse/raw/orders")
    accounts = pl.LazyFrame({"id": [1], "details": [{"profile": {"name": "Ada"}}]})
    query = orders.filter("mask").join(accounts, on="id").with_columns(pl.col("amount").hash())
    event = extract(query, output_uri="s3://analytics/report.parquet")
    validate_event(event)
    facet = event["outputs"][0]["facets"]["columnLineage"]
    validate_column_facet(query.lineage.column_lineage_facet())
    assert facet["dataset"]
    assert facet["fields"]["amount"]["inputFields"][0]["transformations"][0]["masking"]


@pytest.mark.parametrize("malformed", ["run", "input_schema", "output_schema", "column_lineage"])
def test_offline_validation_checks_event_and_each_facet(validate_event, malformed) -> None:
    event = extract(pl.LazyFrame({"value": [1]}))
    validate_event(event)
    invalid = deepcopy(event)
    if malformed == "run":
        invalid["run"]["runId"] = "not-a-uuid"
    elif malformed in {"input_schema", "output_schema"}:
        side = "inputs" if malformed == "input_schema" else "outputs"
        invalid[side][0]["facets"]["schema"]["fields"][0]["ordinal_position"] = "first"
    else:
        facet = invalid["outputs"][0]["facets"]["columnLineage"]
        facet["fields"]["value"]["inputFields"][0]["transformations"][0]["masking"] = "false"
    with pytest.raises(ValidationError):
        validate_event(invalid)


@pytest.mark.parametrize(
    ("field", "value"), [("producer", "invalid uri"), ("eventTime", "2026-01-01T25:00:00Z")]
)
def test_offline_validation_rejects_malformed_formats(validate_event, field, value) -> None:
    event = extract(pl.LazyFrame({"value": [1]}))
    event[field] = value

    with pytest.raises(ValidationError) as error:
        validate_event(event)

    assert error.value.validator == "format"
    assert list(error.value.path) == [field]
