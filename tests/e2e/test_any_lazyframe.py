"""End-to-end provenance checks on Polars LazyFrames and their OpenLineage exports."""

import json
from datetime import date
from io import BytesIO

import polars as pl
import polars.selectors as cs
import polars_lineage as lineage
import pytest
from polars.testing import assert_frame_equal

MEMORY = "polars://memory"


@pytest.fixture
def event_for(validate_event):
    def export(query, *, schema=None):
        event = lineage.extract(query)
        validate_event(event)
        (output,) = event["outputs"]
        assert output["facets"]["schema"]["fields"] == schema_fields(
            query.collect_schema() if schema is None else schema
        )
        return event

    return export


def schema_fields(schema):
    fields = []
    for position, (name, dtype) in enumerate(schema.items(), start=1):
        struct = isinstance(dtype, pl.Struct)
        field = {
            "name": name,
            "type": "Struct" if struct else str(dtype),
            "ordinal_position": position,
        }
        if struct and dtype.fields:
            field["fields"] = schema_fields({child.name: child.dtype for child in dtype.fields})
        fields.append(field)
    return fields


def identity(dataset):
    return dataset["namespace"], dataset["name"]


def facet(event):
    return event["outputs"][0]["facets"]["columnLineage"]


def dep(source, field, subtype="IDENTITY", *, kind="DIRECT", masking=False, namespace=MEMORY):
    return namespace, source, field, kind, subtype, masking


def effect(source, field, subtype, *, namespace=MEMORY):
    return dep(source, field, subtype, kind="INDIRECT", namespace=namespace)


def steps(dependencies):
    result = set()
    ids = [(item["namespace"], item["name"], item["field"]) for item in dependencies]
    assert ids == sorted(set(ids))
    for item, key in zip(dependencies, ids, strict=True):
        assert item["transformations"]
        for step in item["transformations"]:
            result.add((*key, step["type"], step.get("subtype"), step["masking"]))
    return result


def assert_lineage(event, fields, *, dataset=()):
    column_facet = facet(event)
    actual = {name: steps(value["inputFields"]) for name, value in column_facet["fields"].items()}
    assert actual == fields
    dataset_steps = steps(column_facet.get("dataset", []))
    assert dataset_steps == set(dataset)
    schemas = {
        identity(item): {field["name"] for field in item["facets"]["schema"]["fields"]}
        for item in event["inputs"]
    }
    assert list(schemas) == sorted(schemas)
    assert len(schemas) == len(event["inputs"])
    for namespace, name, field, *_ in dataset_steps.union(*actual.values()):
        schema = schemas[namespace, name]
        assert field == "*" or field in schema


def source(name, **columns):
    return pl.LazyFrame(columns).lineage.add_source(name=name)


@pytest.mark.parametrize("format", ["parquet", "csv", "ipc", "ndjson"])
def test_file_scans(event_for, tmp_path, format):
    path = tmp_path / f"orders.{format}"
    frame = pl.DataFrame({"id": [1, 2], "amount": [10, 20], "keep": [True, False]})
    getattr(frame, f"write_{format}")(path)
    scan = getattr(pl, f"scan_{format}")(path)
    event = event_for(scan.filter("keep").select("amount", "id"))
    (dataset,) = event["inputs"]
    assert identity(dataset) == ("file", str(path))
    assert dataset["facets"]["schema"]["fields"] == schema_fields(frame.schema)
    assert_lineage(
        event,
        {field: {dep(str(path), field, namespace="file")} for field in ["amount", "id"]},
        dataset={effect(str(path), "keep", "FILTER", namespace="file")},
    )


def test_parquet_glob_with_generated_scan_columns(event_for, tmp_path):
    paths = [tmp_path / "a.parquet", tmp_path / "z.parquet"]
    for index, path in enumerate(reversed(paths)):
        pl.DataFrame({"amount": [index]}).write_parquet(path)
    query = pl.scan_parquet(
        str(tmp_path / "*.parquet"), row_index_name="row", include_file_paths="origin"
    )
    event = event_for(query)
    assert [identity(item) for item in event["inputs"]] == [("file", str(path)) for path in paths]
    for dataset in event["inputs"]:
        assert dataset["facets"]["schema"]["fields"] == schema_fields({"amount": pl.Int64})
    assert_lineage(
        event,
        {
            "amount": {dep(str(path), "amount", namespace="file") for path in paths},
            "row": set(),
            "origin": {dep(str(path), "*", "TRANSFORMATION", namespace="file") for path in paths},
        },
    )


@pytest.mark.parametrize("format", ["parquet", "csv", "ipc", "ndjson"])
def test_lazy_file_sinks(event_for, tmp_path, format):
    path = tmp_path / f"output.{format}"
    query = source("orders", id=[1], amount=[12]).select(
        (pl.col("amount") * 2).alias("total"), "id"
    )
    sink = getattr(query, f"sink_{format}")(path, lazy=True)
    assert isinstance(sink, pl.LazyFrame)
    event = event_for(sink, schema=query.collect_schema())
    assert identity(event["outputs"][0]) == ("file", str(path))
    assert_lineage(
        event,
        {"total": {dep("orders", "amount", "TRANSFORMATION")}, "id": {dep("orders", "id")}},
    )
    assert not path.exists()


def test_untagged_dataframe(event_for):
    frame = pl.DataFrame({"z": [9], "a": ["one"]})
    event = event_for(frame.lazy())
    (dataset,) = event["inputs"]
    assert identity(dataset) == (MEMORY, "dataframe_0")
    assert dataset["facets"]["schema"]["fields"] == schema_fields(frame.schema)
    assert_lineage(event, {field: {dep("dataframe_0", field)} for field in frame.columns})


@pytest.mark.parametrize(
    ("uri", "namespace", "expected"),
    [
        (None, None, (MEMORY, "orders")),
        ("s3://raw/a/orders.parquet", None, ("s3://raw", "a/orders.parquet")),
        ("gs://raw/a/orders.csv", None, ("gs://raw", "a/orders.csv")),
        (
            "postgres://etl:pw@warehouse/sales/raw/orders",
            None,
            ("postgres://warehouse:5432", "sales.raw.orders"),
        ),
        (
            "snowflake://warehouse/sales/raw/orders",
            None,
            ("snowflake://warehouse", "sales.raw.orders"),
        ),
        ("file:///tmp/a%20b.parquet", None, ("file", "/tmp/a b.parquet")),
        (
            "file:///data/report%2520final%23v1%3Fpart?token=demo#section",
            None,
            ("file", "/data/report%20final#v1?part"),
        ),
        ("relative/orders.csv", None, ("file", "relative/orders.csv")),
        ("s3://raw/orders", "warehouse", ("warehouse", "orders")),
    ],
    ids=[
        "logical",
        "s3",
        "gs",
        "postgres",
        "snowflake",
        "file-uri",
        "file-uri-delimiters",
        "local-path",
        "override",
    ],
)
@pytest.mark.parametrize("fluent", [True, False], ids=["fluent", "in-place"])
def test_source_tags_and_dataset_uris(event_for, uri, namespace, expected, fluent):
    frame = pl.DataFrame({"id": [1]}).lazy()
    if fluent:
        query = frame.lineage.add_source(name="orders", uri=uri, namespace=namespace).select("id")
    else:
        assert frame.lineage.add_source(name="orders", uri=uri, namespace=namespace) is frame
        query = frame.select("id")
    event = event_for(query)
    assert [identity(item) for item in event["inputs"]] == [expected]
    assert_lineage(event, {"id": {dep(expected[1], "id", namespace=expected[0])}})


@pytest.mark.parametrize(
    ("how", "coalesce", "key_sources"),
    [
        ("inner", None, ["left"]),
        ("left", None, ["left"]),
        ("right", None, ["right"]),
        ("full", True, ["left", "right"]),
        ("full", False, ["left"]),
        ("semi", None, ["left"]),
        ("anti", None, ["left"]),
        ("cross", None, ["left"]),
    ],
    ids=["inner", "left", "right", "full-coalesced", "full-separate", "semi", "anti", "cross"],
)
def test_equi_and_cross_joins(event_for, how, coalesce, key_sources):
    left = source("left", id=[1, 2], amount=[10, 20])
    right = source("right", id=[2, 3], amount=[30, 40])
    opts = {} if how == "cross" else {"on": "id"}
    query = left.join(right, how=how, coalesce=coalesce, suffix="_rhs", **opts)
    expected = {"id": {dep(name, "id") for name in key_sources}, "amount": {dep("left", "amount")}}
    if how not in {"semi", "anti"}:
        expected["amount_rhs"] = {dep("right", "amount")}
    if how == "cross" or (how == "full" and not coalesce):
        expected["id_rhs"] = {dep("right", "id")}
    dataset = [] if how == "cross" else [effect(name, "id", "JOIN") for name in ["left", "right"]]
    assert_lineage(event_for(query), expected, dataset=dataset)


def test_right_join_coalesces_implicitly_cast_keys(event_for):
    left = source("left", id=pl.Series([1], dtype=pl.Int32), l=[10])
    right = source("right", id=pl.Series([1, 2], dtype=pl.Int64), r=[20, 30])
    query = left.join(right, on="id", how="right")
    assert query.collect().sort("id").to_dict(as_series=False) == {
        "l": [10, None],
        "id": [1, 2],
        "r": [20, 30],
    }
    assert_lineage(
        event_for(query),
        {"l": {dep("left", "l")}, "id": {dep("right", "id")}, "r": {dep("right", "r")}},
        dataset={effect(name, "id", "JOIN") for name in ["left", "right"]},
    )


@pytest.mark.parametrize("key", [pl.col("id").cast(pl.Int64), pl.col("id") + 1])
def test_right_join_keeps_both_keys_with_an_explicit_expression(event_for, key):
    left = source("left", id=pl.Series([1], dtype=pl.Int32))
    right = source("right", id=pl.Series([1, 2], dtype=pl.Int64))
    query = left.join(right, left_on=key, right_on="id", how="right", coalesce=True)
    with pytest.warns(UserWarning, match="turning off key coalescing"):
        event = event_for(query)
    assert_lineage(
        event,
        {"id": {dep("left", "id")}, "id_right": {dep("right", "id")}},
        dataset={effect(name, "id", "JOIN") for name in ["left", "right"]},
    )


def test_full_join_coalesces_repeated_left_key(event_for):
    left = source("left", id=[1])
    right = source("right", first_id=[1, 2], second_id=[1, 3])
    query = left.join(
        right, left_on=["id", "id"], right_on=["first_id", "second_id"], how="full", coalesce=True
    )
    assert_lineage(
        event_for(query),
        {"id": {dep("left", "id"), dep("right", "first_id"), dep("right", "second_id")}},
        dataset={
            effect("left", "id", "JOIN"),
            effect("right", "first_id", "JOIN"),
            effect("right", "second_id", "JOIN"),
        },
    )


def test_asof_preserves_differently_named_primary_key_with_coalescing(event_for):
    left = source("trades", time=[2, 4], quote_time=[2, 4])
    right = source("quotes", quote_time=[1, 3])
    query = left.join_asof(right, left_on="time", right_on="quote_time", coalesce=True)
    assert_lineage(
        event_for(query),
        {
            "time": {dep("trades", "time")},
            "quote_time": {dep("trades", "quote_time")},
            "quote_time_right": {dep("quotes", "quote_time")},
        },
        dataset={effect("trades", "time", "JOIN"), effect("quotes", "quote_time", "JOIN")},
    )


@pytest.mark.parametrize("by", [None, "symbol"], ids=["unpartitioned", "partitioned"])
def test_asof_join(event_for, by):
    left = source("trades", time=[2, 4], symbol=["A", "B"], amount=[10, 20])
    right = source("quotes", time=[1, 3], symbol=["A", "B"], amount=[30, 40])
    query = left.join_asof(right, on="time", by=by, suffix="_quote")
    expected = {field: {dep("trades", field)} for field in ["time", "symbol", "amount"]}
    expected["amount_quote"] = {dep("quotes", "amount")}
    dataset = {effect(name, "time", "JOIN") for name in ["trades", "quotes"]}
    if by:
        dataset |= {effect(name, "symbol", "JOIN") for name in ["trades", "quotes"]}
    else:
        expected["symbol_quote"] = {dep("quotes", "symbol")}
    assert_lineage(event_for(query), expected, dataset=dataset)


@pytest.mark.parametrize("how", ["inner", "left", "right", "full"])
def test_join_where(event_for, how):
    points = source("points", id=[1, 2], value=[10, 25])
    ranges = source("ranges", id=[1, 3], low=[5, 20], high=[15, 30])
    query = points.join_where(
        ranges,
        pl.col("value") >= pl.col("low"),
        pl.col("value") < pl.col("high"),
        how=how,
        suffix="_range",
    )
    assert_lineage(
        event_for(query),
        {
            "id": {dep("points", "id")},
            "value": {dep("points", "value")},
            "id_range": {dep("ranges", "id")},
            "low": {dep("ranges", "low")},
            "high": {dep("ranges", "high")},
        },
        dataset={
            effect("points", "value", "JOIN"),
            effect("ranges", "low", "JOIN"),
            effect("ranges", "high", "JOIN"),
        },
    )


@pytest.mark.parametrize("size", [3, 4])
def test_join_chain_with_colliding_columns(event_for, size):
    names = ["orders", "customers", "cities", "countries"][:size]
    query = source(names[0], id=[1], value=[0])
    for i, name in enumerate(names[1:], start=1):
        query = query.join(source(name, id=[1], value=[i]), on="id", suffix=f"_{name}")
    expected = {"id": {dep("orders", "id")}, "value": {dep("orders", "value")}}
    expected.update({f"value_{name}": {dep(name, "value")} for name in names[1:]})
    assert_lineage(
        event_for(query), expected, dataset={effect(name, "id", "JOIN") for name in names}
    )


def test_same_dataframe_with_distinct_source_tags(event_for):
    frame = pl.DataFrame({"id": [1], "amount": [10]})
    left = frame.lazy().lineage.add_source(name="debits")
    right = frame.lazy().lineage.add_source(name="credits")
    event = event_for(left.join(right, on="id"))
    assert [identity(item) for item in event["inputs"]] == [(MEMORY, "credits"), (MEMORY, "debits")]
    assert_lineage(
        event,
        {
            "id": {dep("debits", "id")},
            "amount": {dep("debits", "amount")},
            "amount_right": {dep("credits", "amount")},
        },
        dataset={effect(name, "id", "JOIN") for name in ["debits", "credits"]},
    )


def test_cached_diamond_keeps_both_paths(event_for):
    cached = source("orders", id=[1], amount=[10], approved=[True]).filter("approved").cache()
    raw = cached.select("id", pl.col("amount").alias("raw"))
    hashed = cached.select("id", pl.col("amount").hash().alias("hashed"))
    event = event_for(raw.join(hashed, on="id"))
    assert [identity(item) for item in event["inputs"]] == [(MEMORY, "orders")]
    assert_lineage(
        event,
        {
            "id": {dep("orders", "id")},
            "raw": {dep("orders", "amount")},
            "hashed": {dep("orders", "amount", "TRANSFORMATION", masking=True)},
        },
        dataset={effect("orders", "id", "JOIN"), effect("orders", "approved", "FILTER")},
    )


@pytest.mark.parametrize("include_raw", [True, False], ids=["raw-and-hashed", "hashed-only"])
def test_masking_across_union_cast_and_filter(event_for, include_raw):
    frame = source("src", id=pl.Series([1, 2], dtype=pl.UInt64))
    hashed = frame.select(pl.col("id").hash())
    first = frame.select("id") if include_raw else hashed
    cast = pl.concat([first, hashed]).select(pl.col("id").cast(pl.String))
    query = cast.filter(pl.col("id") != "")
    masking_states = [False, True] if include_raw else [True]
    assert_lineage(
        event_for(query),
        {"id": {dep("src", "id", "TRANSFORMATION", masking=masking) for masking in masking_states}},
        dataset={dep("src", "id", "FILTER", kind="INDIRECT", masking=m) for m in masking_states},
    )


def test_ipc_paths_and_generated_columns_survive_tagged_branch(event_for, tmp_path):
    paths = [tmp_path / f"{name}.ipc" for name in ["a, data", "b", "c", "tagged"]]
    for path in paths:
        pl.DataFrame({"id": [1]}).write_ipc(path)
    left = pl.scan_ipc(paths[-1]).lineage.add_source(name="tagged")
    right = pl.scan_ipc(paths[:3], row_index_name="row", include_file_paths="path")
    event = event_for(left.join(right, on="id", coalesce=False))
    assert [identity(item) for item in event["inputs"]] == [
        *(("file", str(path)) for path in paths[:3]),
        (MEMORY, "tagged"),
    ]
    assert_lineage(
        event,
        {
            "id": {dep("tagged", "id")},
            "id_right": {dep(str(path), "id", namespace="file") for path in paths[:3]},
            "row": set(),
            "path": {dep(str(path), "*", "TRANSFORMATION", namespace="file") for path in paths[:3]},
        },
        dataset={
            effect("tagged", "id", "JOIN"),
            *(effect(str(path), "id", "JOIN", namespace="file") for path in paths[:3]),
        },
    )


def test_ipc_file_stays_opaque_next_to_unsized_buffer(event_for, tmp_path):
    path = tmp_path / "orders.ipc"
    buffer = BytesIO()
    pl.DataFrame({"id": [1], "amount": [2]}).write_ipc(path)
    pl.DataFrame({"id": [1], "rate": [3]}).write_ipc(buffer)
    buffer.seek(0)
    event = event_for(pl.scan_ipc(path).join(pl.scan_ipc(buffer), on="id"))
    assert len(event["inputs"]) == 2
    assert {item["namespace"] for item in event["inputs"]} == {MEMORY}
    file = next(
        item
        for item in event["inputs"]
        if "amount" in {field["name"] for field in item["facets"]["schema"]["fields"]}
    )
    buffered = next(item for item in event["inputs"] if item != file)
    assert_lineage(
        event,
        {
            "id": {dep(file["name"], "id", "TRANSFORMATION")},
            "amount": {dep(file["name"], "amount", "TRANSFORMATION")},
            "rate": {dep(buffered["name"], "rate", "TRANSFORMATION")},
        },
        dataset={
            effect(file["name"], "id", "JOIN"),
            effect(buffered["name"], "id", "JOIN"),
        },
    )


def test_lazy_buffer_sink_is_transparent(event_for):
    buffer = BytesIO()
    query = source("sales", id=[1], amount=[3])
    sink = query.sink_parquet(buffer, lazy=True)
    assert isinstance(sink, pl.LazyFrame)
    event = event_for(sink, schema=query.collect_schema())
    assert_lineage(event, {"id": {dep("sales", "id")}, "amount": {dep("sales", "amount")}})
    assert buffer.getvalue() == b""


def test_group_by_masks_count_and_hash(event_for):
    query = (
        source("orders", region=["east", "west", "east"], amount=[2, 5, 7])
        .group_by("region")
        .agg(
            pl.col("amount").sum().alias("total"), pl.col("amount").hash().alias("hashed"), pl.len()
        )
    )
    assert_lineage(
        event_for(query),
        {
            "region": {dep("orders", "region")},
            "total": {dep("orders", "amount", "AGGREGATION")},
            "hashed": {
                dep("orders", "*", None, kind="INDIRECT", masking=True),
                dep("orders", "amount", "TRANSFORMATION", masking=True),
                dep("orders", "amount", "AGGREGATION", masking=True),
            },
            "len": {dep("orders", "*", "AGGREGATION", masking=True)},
        },
        dataset={effect("orders", "region", "GROUP_BY")},
    )


def test_row_count_survives_projection_of_only_generated_values(event_for):
    frames = [
        source("a", x=[1, 2]).filter(pl.col("x") > 1),
        source("b", y=[3, 4]),
    ]
    query = pl.concat([frame.select(pl.lit(1).repeat_by(pl.len()).explode()) for frame in frames])
    query = query.select(pl.len().alias("rows"))
    explode_effects = {
        dep(name, "*", None, kind="INDIRECT", masking=True) for name in ["a", "b"]
    } | {effect("a", "x", None)}
    assert_lineage(
        event_for(query),
        {"rows": explode_effects | {effect("a", "x", "FILTER")}},
        dataset={effect("a", "x", "FILTER")} | explode_effects,
    )


@pytest.mark.parametrize("label", ["left", "right", "datapoint", "rolling"])
def test_time_groups_track_bounds_and_index(event_for, label):
    frame = source(
        "orders", day=[date(2026, 1, 2), date(2026, 1, 3)], region=["A", "A"], amount=[2, 5]
    )
    expected = {
        "region": {dep("orders", "region")},
        "amount": {dep("orders", "amount", "AGGREGATION")},
    }
    if label == "rolling":
        group = frame.rolling("day", period="2d", group_by="region")
    else:
        group = frame.group_by_dynamic(
            "day", group_by="region", every="2d", include_boundaries=True, label=label
        )
        for name in ["_lower_boundary", "_upper_boundary"]:
            expected[name] = {dep("orders", "day", "TRANSFORMATION")}
    expected["day"] = {
        dep("orders", "day", "TRANSFORMATION" if label in {"left", "right"} else "IDENTITY")
    }
    assert_lineage(
        event_for(group.agg(pl.col("amount").sum())),
        expected,
        dataset={effect("orders", key, "GROUP_BY") for key in ["day", "region"]},
    )


def test_full_frame_reduce(event_for):
    query = source("orders", amount=[2, 5], unused=["a", "b"]).select(pl.col("amount").sum())
    assert_lineage(event_for(query), {"amount": {dep("orders", "amount", "AGGREGATION")}})


def test_pivot(event_for):
    frame = source("orders", id=[1, 1], metric=["a", "b"], value=[2, 5], unused=[0, 0])
    query = frame.pivot(
        "metric", on_columns=["a", "b"], index="id", values="value", aggregate_function="sum"
    )
    total = {
        dep("orders", "value", "TRANSFORMATION"),
        dep("orders", "value", "AGGREGATION"),
        effect("orders", "metric", "FILTER"),
    }
    assert_lineage(
        event_for(query),
        {"id": {dep("orders", "id")}, "a": total, "b": total},
        dataset={effect("orders", "id", "GROUP_BY")},
    )


def test_unpivot(event_for):
    query = source("wide", id=[1], q1=[2], q2=[3]).unpivot(
        index="id", variable_name="quarter", value_name="total"
    )
    assert_lineage(
        event_for(query),
        {
            "id": {dep("wide", "id")},
            "quarter": {effect("wide", field, "TRANSFORMATION") for field in ["q1", "q2"]},
            "total": {dep("wide", field, "TRANSFORMATION") for field in ["q1", "q2"]},
        },
    )


def test_explode(event_for):
    query = source("orders", id=[1, 2], items=[[2, 3], [4]]).explode("items")
    assert_lineage(
        event_for(query),
        {"id": {dep("orders", "id")}, "items": {dep("orders", "items", "TRANSFORMATION")}},
        dataset={effect("orders", "items", None)},
    )


def test_unnest_with_nested_schema_facets(event_for):
    columns = {"id": [1], "record": [{"meta": {"z": 2, "a": "Ada"}, "amount": 3}]}
    query = source("orders", **columns).unnest("record")
    event = event_for(query)
    (dataset,) = event["inputs"]
    assert dataset["facets"]["schema"]["fields"] == schema_fields(pl.DataFrame(columns).schema)
    assert event["outputs"][0]["facets"]["schema"]["fields"][1] == {
        "name": "meta",
        "type": "Struct",
        "ordinal_position": 2,
        "fields": [
            {"name": "z", "type": "Int64", "ordinal_position": 1},
            {"name": "a", "type": "String", "ordinal_position": 2},
        ],
    }
    assert_lineage(
        event,
        {
            "id": {dep("orders", "id")},
            "meta": {dep("orders", "record", "TRANSFORMATION")},
            "amount": {dep("orders", "record", "TRANSFORMATION")},
        },
    )


@pytest.mark.parametrize(
    ("selector", "fields"),
    [
        (cs.numeric(), ["amt_usd", "units", "amt_eur"]),
        (cs.string(), ["label"]),
        (pl.all(), ["amt_usd", "label", "units", "amt_eur"]),
        (pl.exclude("units"), ["amt_usd", "label", "amt_eur"]),
        (pl.col("^amt.*$"), ["amt_usd", "amt_eur"]),
    ],
    ids=["numeric", "string", "all", "exclude", "regex"],
)
def test_selectors_expand_to_exact_columns(event_for, selector, fields):
    query = source("sales", amt_usd=[5], label=["unit"], units=[2], amt_eur=[4]).select(selector)
    event = event_for(query)
    assert [field["name"] for field in event["outputs"][0]["facets"]["schema"]["fields"]] == fields
    assert_lineage(event, {field: {dep("sales", field)} for field in fields})


def test_conditional_keeps_branches_and_predicate_roles(event_for):
    frame = source("source", flag=[True, False], a=[1, 2], b=[3, 4])
    query = frame.select(
        pl.when("flag").then("a").otherwise("b").alias("choice"),
        pl.when(pl.col("a") > 0).then("a").otherwise(0).alias("positive"),
    )
    assert_lineage(
        event_for(query),
        {
            "choice": {dep("source", field, "TRANSFORMATION") for field in ["a", "b"]}
            | {effect("source", "flag", "CONDITIONAL")},
            "positive": {
                dep("source", "a", "TRANSFORMATION"),
                effect("source", "a", "CONDITIONAL"),
            },
        },
    )


def test_window_partition_and_order(event_for):
    query = source("sales", value=[2, 5], group=["a", "a"], day=[2, 1], time=[4, 3]).select(
        pl.col("value").sum().over("group", order_by=["day", "time"]).alias("total"),
        pl.col("value").shift().over("group").alias("previous"),
    )
    assert_lineage(
        event_for(query),
        {
            "total": {
                dep("sales", "value", "AGGREGATION"),
                effect("sales", "group", "WINDOW"),
            },
            "previous": {
                dep("sales", "value", "TRANSFORMATION"),
                effect("sales", "group", "WINDOW"),
            },
        },
    )


@pytest.mark.parametrize(
    ("expression", "control", "masking"),
    [
        (pl.col("amount").filter("keep"), ("keep", "FILTER"), False),
        (pl.col("amount").sort_by("order"), ("order", "SORT"), False),
        (pl.col("amount").cast(pl.Float64), None, False),
        (pl.col("amount").hash(), None, True),
    ],
    ids=["filter", "sort-by", "cast", "hash"],
)
def test_value_expressions(event_for, expression, control, masking):
    query = source("orders", amount=[2, 5], keep=[True, False], order=[2, 1]).select(
        expression.alias("result")
    )
    expected = {dep("orders", "amount", "TRANSFORMATION", masking=masking)}
    if control:
        expected.add(effect("orders", *control))
    assert_lineage(event_for(query), {"result": expected})


def test_multi_argument_expressions(event_for):
    frame = source("sales", a=[None, 2], b=[3, 5], label=["one", "two"], suffix=["x", "y"])
    query = frame.select(
        pl.coalesce("a", "b").alias("coalesced"),
        pl.concat_str("label", "suffix", separator="-").alias("text"),
        pl.sum_horizontal("a", "b").alias("total"),
        pl.struct("b", "label").alias("record"),
    )
    assert_lineage(
        event_for(query),
        {
            "coalesced": {dep("sales", field, "TRANSFORMATION") for field in ["a", "b"]},
            "text": {dep("sales", field, "TRANSFORMATION") for field in ["label", "suffix"]},
            "total": {dep("sales", field, "TRANSFORMATION") for field in ["a", "b"]},
            "record": {dep("sales", field, "TRANSFORMATION") for field in ["b", "label"]},
        },
    )


@pytest.mark.parametrize("materialized_in_plan", [False, True], ids=["inline", "projected"])
def test_struct_field_selects_only_its_own_sources(event_for, materialized_in_plan):
    frame = source("sales", a=[2], b=[3], label=["one"])
    record = pl.struct((pl.col("a") * 2).alias("amount"), pl.struct("b", "label").alias("details"))
    if materialized_in_plan:
        frame = frame.select(record.alias("record")).cache()
        record = pl.col("record")
    query = frame.select(
        record.struct.field("amount").alias("total"),
        record.struct.field("details").struct.field("label").alias("label"),
    )
    assert_lineage(
        event_for(query),
        {
            "total": {dep("sales", "a", "TRANSFORMATION")},
            "label": {dep("sales", "label", "TRANSFORMATION")},
        },
    )


@pytest.mark.parametrize(
    "how", ["vertical", "vertical_relaxed", "diagonal", "diagonal_relaxed", "horizontal", "align"]
)
def test_concat_strategies(event_for, how):
    left_columns = {"id": [1], "amount": [5]}
    right_columns = {"id": [2.0 if how.endswith("relaxed") else 2], "amount": [8]}
    right_only = how in {"diagonal", "diagonal_relaxed", "horizontal", "align"}
    if right_only:
        right_columns["tax"] = right_columns.pop("amount")
    if how == "horizontal":
        right_columns["key"] = right_columns.pop("id")
    query = pl.concat([source("left", **left_columns), source("right", **right_columns)], how=how)
    expected = {
        "id": {dep("left", "id", "TRANSFORMATION" if how.endswith("relaxed") else "IDENTITY")},
        "amount": {dep("left", "amount")},
    }
    dataset = set()
    if right_only:
        expected["tax"] = {dep("right", "tax")}
    else:
        expected["amount"].add(dep("right", "amount"))
    if how == "horizontal":
        expected["key"] = {dep("right", "key")}
    else:
        expected["id"].add(dep("right", "id"))
    if how == "align":
        dataset = {
            effect(name, "id", role) for name in ["left", "right"] for role in ["JOIN", "SORT"]
        }
    assert_lineage(event_for(query), expected, dataset=dataset)


@pytest.mark.parametrize("keys", ["id", ["id", "amount"]], ids=["one-key", "two-keys"])
def test_merge_sorted(event_for, keys):
    left = source("left", id=[1, 3], amount=[2, 5])
    right = source("right", id=[2, 4], amount=[3, 6])
    query = left.merge_sorted(right, key=keys)
    assert_lineage(
        event_for(query),
        {field: {dep(name, field) for name in ["left", "right"]} for field in ["id", "amount"]},
        dataset={
            effect(name, key, "SORT")
            for name in ["left", "right"]
            for key in ([keys] if isinstance(keys, str) else keys)
        },
    )


def test_sql_cte_join_and_case(event_for):
    orders = source("orders", customer=[7, 8, 7], amount=[12, 5, 3])
    customers = source("customers", customer=[7, 8], region=["east", "west"], active=[True, False])
    with pl.SQLContext(orders=orders, customers=customers) as sql:
        query = sql.execute("""
            WITH big_orders AS (SELECT customer, amount FROM orders WHERE amount > 4)
            SELECT c.region, SUM(CASE WHEN c.active THEN o.amount ELSE 0 END) AS total
            FROM big_orders AS o JOIN customers AS c ON o.customer = c.customer
            WHERE c.region <> 'closed'
            GROUP BY c.region
            ORDER BY c.region
        """)
    assert query.collect().rows() == [("east", 12), ("west", 0)]
    assert_lineage(
        event_for(query),
        {
            "region": {dep("customers", "region")},
            "total": {
                dep("orders", "amount", "AGGREGATION"),
                dep("orders", "amount", "TRANSFORMATION"),
                effect("customers", "active", "CONDITIONAL"),
                *{
                    dep(table, "*", subtype, kind="INDIRECT", masking=True)
                    for table in ("orders", "customers")
                    for subtype in ("AGGREGATION", "CONDITIONAL")
                },
                *{
                    effect(table, field, subtype)
                    for table, field in (("orders", "amount"), ("customers", "region"))
                    for subtype in ("AGGREGATION", "CONDITIONAL", "FILTER")
                },
                *{
                    effect(table, "customer", subtype)
                    for table in ("orders", "customers")
                    for subtype in ("JOIN", "AGGREGATION", "CONDITIONAL")
                },
            },
        },
        dataset={
            effect("customers", "customer", "JOIN"),
            effect("orders", "customer", "JOIN"),
            effect("orders", "amount", "FILTER"),
            effect("customers", "region", "FILTER"),
            effect("customers", "region", "GROUP_BY"),
            effect("customers", "region", "SORT"),
        },
    )


@pytest.mark.parametrize(
    ("operation", "subtype"),
    [
        (lambda q: q.filter(pl.col("amount") > 5), "FILTER"),
        (lambda q: q.sort("amount"), "SORT"),
        (lambda q: q.top_k(1, by="amount"), "SORT"),
        (lambda q: q.bottom_k(1, by="amount"), "SORT"),
        (lambda q: q.unique(subset="amount", maintain_order=True), "FILTER"),
        (lambda q: q.slice(1, 2), None),
        (lambda q: q.head(2), None),
        (lambda q: q.tail(2), None),
    ],
    ids=["filter", "sort", "top-k", "bottom-k", "distinct", "slice", "head", "tail"],
)
def test_row_operations_preserve_values(event_for, operation, subtype):
    frame = source("sales", amount=[2, 5, 5, 8], id=[1, 2, 3, 4])
    assert_lineage(
        event_for(operation(frame)),
        {name: {dep("sales", name)} for name in ["amount", "id"]},
        dataset={effect("sales", "amount", subtype)} if subtype else (),
    )


def test_pipe_rename_drop_and_row_index(event_for):
    def prepare(frame, name):
        return frame.rename({"amount": name}).drop("unused").with_row_index("position", offset=10)

    query = source("sales", id=[1, 2], amount=[2, 5], unused=[True, False]).pipe(prepare, "value")
    assert query.collect().rows() == [(10, 1, 2), (11, 2, 5)]
    assert_lineage(
        event_for(query),
        {"position": set(), "id": {dep("sales", "id")}, "value": {dep("sales", "amount")}},
    )


def never_execute(_):
    raise AssertionError("lineage executed a Python UDF")


def test_opaque_map_batches_preserves_possible_dependencies(event_for):
    frame = source("sales", a=[1, 2], b=[4, 5])
    query = frame.map_batches(never_execute, schema={"total": pl.Int64})
    assert_lineage(
        event_for(query),
        {"total": {dep("sales", field, "TRANSFORMATION") for field in ["a", "b"]}},
    )
    assert json.loads(query.lineage.to_json())["fields"]["total"]["confidence"] == "inferred"


def test_same_schema_map_batches_can_swap_columns(event_for):
    frame = source("sales", a=[1], b=[2])

    def swap(data):
        return data.select(pl.col("b").alias("a"), pl.col("a").alias("b"))

    query = frame.map_batches(swap)
    assert query.collect().rows() == [(2, 1)]
    possible = {dep("sales", field, "TRANSFORMATION") for field in ["a", "b"]}
    assert_lineage(event_for(query), {"a": possible, "b": possible})
    assert all(
        value["confidence"] == "inferred"
        for value in json.loads(query.lineage.to_json())["fields"].values()
    )


@pytest.mark.parametrize("nested", [False, True], ids=["standalone", "nested"])
def test_opaque_map_elements_preserves_its_operand(event_for, nested):
    frame = source("sales", amount=[2, 5], fallback=[10, 11], keep=[True, False], unused=[0, 0])
    expr = pl.col("amount").map_elements(never_execute, return_dtype=pl.Int64)
    expected = {dep("sales", "amount", "TRANSFORMATION")}
    if nested:
        expr = pl.when("keep").then(expr + 1).otherwise("fallback")
        expected |= {
            dep("sales", "fallback", "TRANSFORMATION"),
            effect("sales", "keep", "CONDITIONAL"),
        }
    assert_lineage(event_for(frame.select(expr.alias("result"))), {"result": expected})


def test_list_eval_keeps_its_list_source(event_for):
    query = source("sales", items=[[1, 2], [3]], unused=[0, 0]).select(
        pl.col("items").list.eval(pl.element() * 2).alias("doubled")
    )
    assert_lineage(event_for(query), {"doubled": {dep("sales", "items", "TRANSFORMATION")}})


def test_opaque_udf_aliases_keep_their_own_join_branches(event_for):
    left = source("left", id=[1], a=[2], b=[3]).select(
        "id", pl.col("a").map_elements(never_execute, return_dtype=pl.Int64).alias("result")
    )
    right = source("right", id=[1], a=[4], b=[5]).select(
        "id", pl.col("b").map_elements(never_execute, return_dtype=pl.Int64).alias("result")
    )
    assert_lineage(
        event_for(left.join(right, on="id", suffix="_rhs")),
        {
            "id": {dep("left", "id")},
            "result": {dep("left", "a", "TRANSFORMATION")},
            "result_rhs": {dep("right", "b", "TRANSFORMATION")},
        },
        dataset={effect(name, "id", "JOIN") for name in ["left", "right"]},
    )


def test_source_destination_and_job_tags_preserve_collected_values(event_for):
    def pipeline(orders, rates):
        return (
            orders.filter(pl.col("qty") > 0)
            .join(rates, on="key")
            .group_by("key")
            .agg((pl.col("qty") * pl.col("rate")).sum().alias("total"))
            .sort("key")
        )

    orders = pl.DataFrame({"key": ["a", "b", "a", "b"], "qty": [2, 3, 5, 0]}).lazy()
    rates = pl.DataFrame({"key": ["a", "b"], "rate": [1.5, 2.0]}).lazy()
    untagged = pipeline(orders, rates)
    tagged = pipeline(
        orders.lineage.add_source(name="orders"),
        rates.lineage.add_source(name="rates"),
    ).lineage.set_destination(name="totals", uri="gs://warehouse/rollups/totals.parquet")
    assert tagged.lineage.set_job(name="load-totals", namespace="etl") is tagged
    assert_frame_equal(tagged.collect(), untagged.collect(), check_exact=True)
    event_for(untagged)
    event = event_for(tagged)
    assert identity(event["outputs"][0]) == ("gs://warehouse", "rollups/totals.parquet")
    assert event["job"] == {"name": "load-totals", "namespace": "etl"}
    assert_lineage(
        event,
        {
            "key": {dep("orders", "key")},
            "total": {
                dep(name, field, subtype)
                for name, field in [("orders", "qty"), ("rates", "rate")]
                for subtype in ["TRANSFORMATION", "AGGREGATION"]
            }
            | {effect("orders", "qty", subtype) for subtype in ["FILTER", "AGGREGATION"]}
            | {
                effect(table, "key", subtype)
                for table in ("orders", "rates")
                for subtype in ("JOIN", "AGGREGATION")
            },
        },
        dataset={
            effect("orders", "qty", "FILTER"),
            effect("orders", "key", "JOIN"),
            effect("rates", "key", "JOIN"),
            effect("orders", "key", "GROUP_BY"),
            effect("orders", "key", "SORT"),
        },
    )


def test_exports_are_deterministic_and_ordered(event_for, validate_event, validate_column_facet):
    columns = {"z": [3], "key": [1], "a": [2]}
    frame = pl.concat([source("zebra", **columns), source("ant", **columns)]).filter(
        pl.col("key") > 0
    )
    query = frame.select((pl.col("z") + pl.col("a")).alias("sum"), "key")
    # Run metadata is caller-supplied for byte-identical RunEvents.
    opts = {"run_id": "f3949fb3-4ee4-4cf7-ae9e-2b5c5a0f99a9", "event_time": "2026-01-02T03:04:05Z"}
    exporters = [
        lambda: query.lineage.to_openlineage_json(**opts),
        lambda: json.dumps(query.lineage.column_lineage_facet(), ensure_ascii=False),
        query.lineage.to_json,
        query.lineage.to_markdown,
        query.lineage.to_dot,
    ]
    results = [export() for export in exporters]
    for _ in range(3):
        assert [export().encode("utf-8") for export in exporters] == [
            result.encode("utf-8") for result in results
        ]
    event = json.loads(results[0])
    validate_event(event)
    standalone = json.loads(results[1])
    validate_column_facet(standalone)
    assert standalone == facet(event) == facet(event_for(query))
    assert [identity(item) for item in event["inputs"]] == [(MEMORY, "ant"), (MEMORY, "zebra")]
    for item in event["inputs"]:
        assert item["facets"]["schema"]["fields"] == schema_fields(pl.DataFrame(columns).schema)
    assert [field["name"] for field in event["outputs"][0]["facets"]["schema"]["fields"]] == [
        "sum",
        "key",
    ]
    assert_lineage(
        event,
        {
            "sum": {
                dep(name, field, "TRANSFORMATION")
                for name in ["ant", "zebra"]
                for field in ["a", "z"]
            },
            "key": {dep(name, "key") for name in ["ant", "zebra"]},
        },
        dataset={effect(name, "key", "FILTER") for name in ["ant", "zebra"]},
    )


@pytest.mark.parametrize("separator", [None, "_"], ids=["plain", "prefixed"])
def test_unnest_preserves_constructed_nested_field_provenance(event_for, separator):
    frame = source("source", a=[1], b=[2], unused=[3])
    query = (
        frame.select(pl.struct(pl.struct("a", "b").alias("nested"), "unused").alias("outer"))
        .unnest("outer", separator=separator)
        .select(pl.col("nested" if separator is None else "outer_nested").struct.field("a"))
    )
    assert_lineage(event_for(query), {"a": {dep("source", "a", "TRANSFORMATION")}})


def test_struct_field_after_union_keeps_only_matching_members(event_for):
    left = source("left", a=[1], b=[2]).select(pl.struct("a", "b").alias("record"))
    right = source("right", c=[3], d=[4]).select(
        pl.struct(pl.col("c").alias("a"), pl.col("d").alias("b")).alias("record")
    )
    query = pl.concat([left, right]).select(pl.col("record").struct.field("a"))
    assert_lineage(
        event_for(query),
        {"a": {dep("left", "a", "TRANSFORMATION"), dep("right", "c", "TRANSFORMATION")}},
    )


def test_projected_gather_indices_preserve_constant_slot(event_for):
    frame = pl.LazyFrame({"u": [4, 5], "v": [8, 9], "i": [0, 1]}).lineage.add_source(name="A")
    query = frame.select(
        xs=pl.concat_list("u", "v"),
        indices=pl.concat_list(pl.lit(1), "i"),
    ).select(out=pl.col("xs").list.gather("indices").list.first())
    assert query.collect()["out"].to_list() == [8, 9]
    field = event_for(query)["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]
    assert {(dep["name"], dep["field"]) for dep in field["inputFields"]} == {("A", "v")}


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
def test_collection_projection_history(flags, event_for):
    frame = source("A", u=[1, 2], v=[3, None], w=[4, 5], p=[True, False])
    pair = pl.concat_list("u", "v")
    query = frame.select(
        first=pair.list.agg(pl.element().first()),
        last=pair.list.agg(pl.element().last()),
        reverse=pair.list.reverse().list.first(),
        gathered=pair.list.gather([1]).list.first(),
        empty=pl.col("v").repeat_by(0),
        masked_empty=pl.col("v").repeat_by(pl.when("p").then(0)),
        null_count_arg=pl.col("v").repeat_by(pl.lit(None, dtype=pl.UInt32)),
    )
    assert query.collect(optimizations=flags).to_dict(as_series=False) == {
        "first": [1, 2],
        "last": [3, None],
        "reverse": [3, None],
        "gathered": [3, None],
        "empty": [[], []],
        "masked_empty": [[], None],
        "null_count_arg": [None, None],
    }
    configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
    fields = facet(event_for(configured))["fields"]
    canonical = json.loads(configured.lineage.to_json())["fields"]
    for output, refs in {
        "first": ["u"],
        "last": ["v"],
        "reverse": ["v"],
        "gathered": ["v"],
        "empty": [],
        "masked_empty": ["p"],
        "null_count_arg": [],
    }.items():
        inputs = fields[output]["inputFields"]
        assert [i["field"] for i in inputs] == refs
        assert canonical[output]["confidence"] == "exact"
        assert [i["transformations"] for i in inputs] == [
            i["transformations"] for i in canonical[output]["input_fields"]
        ]
        if output in {"first", "last"}:
            assert inputs[0]["transformations"][-1] == {
                "description": output,
                "type": "DIRECT",
                "subtype": "AGGREGATION",
                "masking": False,
            }
        if output in {"reverse", "gathered"}:
            operation = "Reverse" if output == "reverse" else "Gather"
            assert [s["description"] for s in inputs[0]["transformations"]][-2:] == [
                f"ListFunction.{operation}",
                "ListFunction.Get",
            ]


@pytest.mark.parametrize("reduction", ["sum", "min", "max", "mean"])
def test_fixed_list_reductions_classify_every_value_input(reduction, event_for):
    frame = source("A", a=[1, None], b=[3, 2])
    pair = pl.concat_list("a", "b")
    body = getattr(pl.element(), reduction)()
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        agg = frame.select(out=pair.list.agg(body))
        scalar = agg.collect(optimizations=flags)["out"].to_list()
        assert frame.select(pair.list.eval(body)).collect(
            optimizations=flags
        ).to_series().to_list() == [[value] for value in scalar]
        configured = pl.LazyFrame._from_pyldf(agg._ldf.with_optimizations(flags._pyoptflags))
        canonical = json.loads(configured.lineage.to_json())["fields"]["out"]
        assert canonical["confidence"] == "exact"
        inputs = facet(event_for(configured))["fields"]["out"]["inputFields"]
        assert [i["field"] for i in inputs] == ["a", "b"]
        for item in inputs:
            assert any(
                step["type"] == "DIRECT"
                and step["subtype"] == "AGGREGATION"
                and step["description"] == reduction
                for step in item["transformations"]
            )


@pytest.mark.parametrize("endpoint", ["first", "last"])
def test_eval_endpoint_on_renamed_empty_column(endpoint, event_for):
    frame = source("A", u=[2, None], v=[7, 1]).rename({"u": ""})
    pair = pl.concat_list(pl.col(""), "v")
    singleton = pair.list.eval(getattr(pl.element(), endpoint)())
    data, field = ([2, None], "u") if endpoint == "first" else ([7, 1], "v")
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        assert frame.select(singleton).collect(optimizations=flags).to_series().to_list() == [
            [v] for v in data
        ]
        query = frame.select(out=singleton.list.first())
        query = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        assert query.collect()["out"].to_list() == data
        (dep,) = facet(event_for(query))["fields"]["out"]["inputFields"]
        assert dep["field"] == field
        assert json.loads(query.lineage.to_json())["fields"]["out"]["confidence"] == "exact"
        assert [s["description"] for s in dep["transformations"]] == [
            "ListFunction.Concat",
            endpoint,
            "ListFunction.Get",
        ]
    # A changing-height body uses opaque recovery. Both inputs may affect it.
    query = frame.select(out=pair.list.eval(pl.element().filter(pl.element() > 2)))
    assert {d["field"] for d in facet(event_for(query))["fields"]["out"]["inputFields"]} == {
        "u",
        "v",
    }


@pytest.mark.parametrize("reduction", ["sum", "min", "max", "mean"])
@pytest.mark.parametrize("use_agg", [True, False])
def test_projected_reduction_history(reduction, use_agg, event_for):
    frame = source("A", u=[1], v=[3]).select(xs=pl.concat_list("v", "u"))
    xs = pl.col("xs").list
    expr = xs.agg(getattr(pl.element(), reduction)()) if use_agg else getattr(xs, reduction)()
    query = frame.select(out=expr)
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        assert json.loads(configured.lineage.to_json())["fields"]["out"]["confidence"] == "exact"
        deps = facet(event_for(configured))["fields"]["out"]["inputFields"]
        assert [d["field"] for d in deps] == ["u", "v"]
        for d in deps:
            assert [(s["type"], s["subtype"], s["masking"]) for s in d["transformations"]] == [
                ("DIRECT", "TRANSFORMATION", False),
                ("DIRECT", "AGGREGATION", False),
            ]
            assert [s["description"] for s in d["transformations"]] == [
                "ListFunction.Concat",
                reduction if use_agg else f"ListFunction.{reduction.title()}",
            ]


@pytest.mark.parametrize("double", [False, True])
def test_reverse_chain_history(double, event_for):
    frame = source("A", u=[1], v=[3])
    reversed_pair = pl.concat_list("v", "u").list.reverse()
    result = reversed_pair.list.reverse() if double else reversed_pair.list.gather([0])
    query = frame.select(out=result.list.first())
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        q = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        assert q.collect()["out"].to_list() == ([3] if double else [1])
        assert json.loads(q.lineage.to_json())["fields"]["out"]["confidence"] == "exact"
        (dep,) = facet(event_for(q))["fields"]["out"]["inputFields"]
        assert dep["field"] == ("v" if double else "u")
        expected = ["ListFunction.Concat", "ListFunction.Reverse"]
        if not double:
            expected.append("ListFunction.Gather")
        assert [s["description"] for s in dep["transformations"]] == [*expected, "ListFunction.Get"]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("index", [0, 1, -1, -2, 4, -4])
def test_different_width_alternatives(index, reverse, event_for):
    frame = source("A", p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6])
    choice = pl.when("p").then(pl.concat_list("u")).otherwise(pl.concat_list("v", "w"))
    receiver = choice.list.reverse() if reverse else choice
    query = frame.select(out=receiver.list.get(index, null_on_oob=True))
    fields = [["u"], ["v", "w"]]
    if reverse:
        fields = [branch[::-1] for branch in fields]
    selected = [b[index] if -len(b) <= index < len(b) else None for b in fields]
    expected = set(selected) - {None}
    if len(set(selected)) > 1:
        expected.add("p")
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        q = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        field = json.loads(q.lineage.to_json())["fields"]["out"]
        assert field["confidence"] == "exact"
        deps = facet(event_for(q))["fields"]["out"]["inputFields"]
        assert {d["field"] for d in deps} == expected
        for d in deps:
            if d["field"] == "p":
                assert any(s["subtype"] == "CONDITIONAL" for s in d["transformations"])
            elif reverse:
                assert [s["description"] for s in d["transformations"]][-2:] == [
                    "ListFunction.Reverse",
                    "ListFunction.Get",
                ]


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
def test_collection_projection_controls(flags, event_for):
    frame = source("A", p=[True, False], q=[False, True], u=[1, 2], v=[3, 4], w=[5, 6])
    cat = pl.concat_list
    masked = pl.when("p").then
    pair = cat("u", "v")

    def nested(x):
        return pl.struct(items=pl.struct(items=x))

    def leaf(x):
        return x.struct.field("items").struct.field("items")

    null_item = masked(cat(pl.lit(None, dtype=pl.Int64))).list.eval(pl.element().first())
    cases = [
        (masked(cat("u")).otherwise(cat("v", "u")).list.last(), {"u"}),
        (masked(cat("u")).otherwise(cat("v", pl.col("u") + 1)).list.last(), {"u", "p"}),
        (masked(cat("u")).fill_null(cat("v", "w")).list.get(-4, null_on_oob=True), set()),
        (
            masked(cat("u"))
            .otherwise(pl.when("q").then(pair).otherwise(cat("w", "v", "v")))
            .list.first(),
            {"u", "w", "p", "q"},
        ),
        (
            masked(cat("u")).otherwise(cat("w", "v")).cast(pl.List(pl.Float64)).list.first(),
            {"p", "u", "w"},
        ),
        (leaf(masked(nested(pl.col("v"))).fill_null(nested(pl.col("v")))), {"v"}),
        (leaf(pl.coalesce(masked(nested(pl.col("v"))), nested(pl.col("v") + 1))), {"v", "p"}),
        (pair.list.eval(pl.element().get(-1)), {"v"}),
        (pair.list.agg(pl.element().get(0)), {"u"}),
        (pair.list.eval(pl.element().get(2, null_on_oob=True)).list.first(), set()),
        (pair.list.eval(pl.element().cast(pl.String) + pl.lit("a\nb")), {"u", "v"}),
        (null_item.list.first(), set()),
        (null_item.list.len(), {"p"}),
        (null_item.is_null(), {"p"}),
        (pl.col("u").repeat_by(0).list.len(), set()),
        (pl.col("u").repeat_by(2).list.len(), set()),
        (pl.col("u").repeat_by("v").list.len(), {"v"}),
    ]
    for expr, expected in cases:
        q = frame.select(out=expr)
        q = pl.LazyFrame._from_pyldf(q._ldf.with_optimizations(flags._pyoptflags))
        q.collect(optimizations=flags)
        field = json.loads(q.lineage.to_json())["fields"]["out"]
        assert field["confidence"] == "exact", expr
        deps = facet(event_for(q))["fields"]["out"]["inputFields"]
        assert {d["field"] for d in deps} == expected, expr
        assert [d["transformations"] for d in deps] == [
            d["transformations"] for d in field["input_fields"]
        ]
        if "repeat_by" in str(expr) and expected:
            assert [(s["description"], s["subtype"]) for s in deps[0]["transformations"]] == [
                ("repeat_by", "TRANSFORMATION"),
                ("ListFunction.Length", "AGGREGATION"),
            ]


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
def test_composed_collection_projections(flags, event_for):
    frame = source("A", p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6], xs=[None, [1]])
    cat = pl.concat_list
    choice = pl.when("p").then(cat("u")).otherwise(cat("v", "w"))
    pair = cat("u", "v")
    e = pl.element()

    def nested(y):
        return pl.struct(a=pl.struct(x="v", y=pl.lit(y)), b="u")

    different = pl.when("p").then(nested(1)).otherwise(nested(2)).struct.field("a")
    cases = [
        (choice.list.gather([0, -1]).list.first(), {"p", "u", "v"}),
        (choice.list.gather([4], null_on_oob=True), set()),
        (choice.list.eval(e.get(1, null_on_oob=True)), {"p", "w"}),
        (choice.list.eval(e.get(4, null_on_oob=True)), set()),
        (pair.list.eval(e.cast(pl.String) + '"\n').list.first(), {"u"}),
        (choice.list.eval(e.cast(pl.String) + "a\nb").list.first(), {"u", "v", "p"}),
        (pair.list.eval(e.sort()).list.first(), {"u", "v"}),
        (pair.list.eval((e + 1).abs()).list.last(), {"v"}),
        (pair.list.eval(e - e.sum()).list.first(), {"u", "v"}),
        (different, {"p", "v"}),
        (different.struct.field("x"), {"v"}),
        (choice.list.shift(1).list.first(), set()),
        (choice.list.eval(cat(e, pl.lit(42))).list.get(1, null_on_oob=True).list.last(), {"p"}),
        (choice.list.eval(cat(e, pl.lit(42))).list.get(-2, null_on_oob=True).list.len(), {"p"}),
        (pair.list.shift(1).list.last(), {"u"}),
        (choice.list.slice(1, 1).list.first(), {"p", "w"}),
        (choice.list.shift(-1).list.last(), set()),
        (cat("u", "u").list.shift(1).list.last(), {"u"}),
        (choice.list.concat(cat("w")).list.last(), {"w"}),
        (cat([pl.when("p").then(pl.col("xs")), cat("w")]).list.last(), {"p", "xs", "w"}),
    ]
    for expression, expected in cases:
        query = frame.select(out=expression)
        configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        deps = facet(event_for(configured))["fields"]["out"]["inputFields"]
        assert {d["field"] for d in deps} == expected, expression


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
def test_nested_projection_histories(flags, event_for):
    frame = source("A", p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6], n=[1, 0])
    cat = pl.concat_list
    choose = pl.when("p").then
    width = choose(cat("u")).otherwise(cat("v", "w"))
    concat = "ListFunction.Concat"
    get = "ListFunction.Get"
    condition = "conditional value"
    pair = cat("u", "v")
    inner = pl.struct(x="v")
    same = choose(pl.struct(a=inner, b="u")).otherwise(pl.struct(a=inner, b="w"))
    cases = [
        (same.struct.field("a"), {"v": ["as_struct", condition, "StructFunction.FieldByName(a)"]}),
        (
            pair.list.eval(pl.element().cast(pl.String) + "a\nb").list.first(),
            {"u": [concat, "cast to String", "Operator.Plus", get]},
        ),
        (
            width.cast(pl.List(pl.Float64)).list.reverse().list.first(),
            {
                "p": ["conditional predicate"],
                "u": [concat, condition, "cast to Float64", "ListFunction.Reverse", get],
                "w": [concat, condition, "cast to Float64", "ListFunction.Reverse", get],
            },
        ),
        (
            pl.col("v").repeat_by("n").list.first(),
            {"v": ["repeat_by", get], "n": ["count determines whether element 0 exists"]},
        ),
        (pl.col("v").repeat_by("n").list.len(), {"n": ["repeat_by", "ListFunction.Length"]}),
        (cat([pair, width, cat("w")]).list.first(), {"u": [concat, get]}),
        (cat([pair, width, cat("w")]).list.last(), {"w": [concat, get]}),
    ]
    for op in (
        width.list.drop_nulls(),
        width.list.sort(),
        width.list.unique(maintain_order=True),
        width.list.head(1),
        width.list.tail(1),
        width.list.slice(1, 1),
    ):
        cases.append((op.list.get(2, null_on_oob=True), {}))
    for expression, expected in cases:
        raw = frame.select(out=expression)
        query = pl.LazyFrame._from_pyldf(raw._ldf.with_optimizations(flags._pyoptflags))
        canonical = json.loads(query.lineage.to_json())["fields"]["out"]
        assert canonical["confidence"] == "exact"
        deps = facet(event_for(query))["fields"]["out"]["inputFields"]
        assert {d["field"]: d["transformations"] for d in deps} == {
            d["field"]: d["transformations"] for d in canonical["input_fields"]
        }
        assert {
            d["field"]: [s["description"] for s in d["transformations"]] for d in deps
        } == expected
        for dep in deps:
            for step in dep["transformations"]:
                indirect = step["description"] in (
                    "conditional predicate",
                    "count determines whether element 0 exists",
                )
                subtype = "CONDITIONAL" if indirect else "TRANSFORMATION"
                if step["description"] == "ListFunction.Length":
                    subtype = "AGGREGATION"
                assert (step["type"], step["subtype"], step["masking"]) == (
                    "INDIRECT" if indirect else "DIRECT",
                    subtype,
                    step["description"] == "ListFunction.Length",
                )


@pytest.mark.parametrize("literal", ['"\n', '\\"\n', '\\\\"\n', "x\ny"])
def test_multiline_literal_keeps_adjacent_projection_scope(literal, event_for):
    frame = source("A", u=[1], v=[2], w=[3], n=[4])
    projected = frame.select(
        a=pl.concat_list("u", "v").list.eval(pl.element().cast(pl.String) + literal),
        b=pl.concat_list("w", "n").list.eval(pl.element().last()),
    )
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        for key, expected in [("a", {"u"}), ("b", {"n"})]:
            raw = projected.select(out=pl.col(key).list.first())
            configured = pl.LazyFrame._from_pyldf(raw._ldf.with_optimizations(flags._pyoptflags))
            deps = facet(event_for(configured))["fields"]["out"]["inputFields"]
            assert {d["field"] for d in deps} == expected


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
def test_projected_list_recovery_with_quoted_siblings(flags, event_for):
    frame = source("A", u=[1, 2], v=[3, 4], w=[5, 6]).with_columns(pl.col("v").alias('unused")'))
    xs = pl.concat_list("u", "v")
    e = pl.element()
    for literal in ["\nend\\", '\\""\n']:
        projected = frame.select(
            x=xs.list.eval(e.cast(pl.String) + pl.lit(literal)),
            y=pl.concat_list("w", "u").list.eval(e.last()),
            z=xs,
        )
        for expression, history in [
            (
                pl.col("x").list.first(),
                ["ListFunction.Concat", "cast to String", "Operator.Plus", "ListFunction.Get"],
            ),
            (pl.col("y").list.first(), ["ListFunction.Concat", "last", "ListFunction.Get"]),
            (
                pl.col("z").list.eval(e.abs()).list.first(),
                ["ListFunction.Concat", "abs", "ListFunction.Get"],
            ),
        ]:
            raw = projected.select(out=expression)
            query = pl.LazyFrame._from_pyldf(raw._ldf.with_optimizations(flags._pyoptflags))
            deps = facet(event_for(query))["fields"]["out"]["inputFields"]
            assert {d["field"]: [s["description"] for s in d["transformations"]] for d in deps} == {
                "u": history
            }
    alias = "net.alias(x"
    opaque = frame.select(pl.col("u").map_batches(lambda s: s, return_dtype=pl.Int64).alias(alias))
    assert {d["field"] for d in facet(event_for(opaque))["fields"][alias]["inputFields"]} == {"u"}


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
def test_collection_selection_control_roles(flags, event_for):
    frame = source("A", u=[1, 2], v=[3, 4], w=[5, 6], n=[0, 2], ys=[[7], None])
    xs = pl.concat_list("u", "v", "w")
    repeated = pl.col("v").repeat_by("n")
    for expression, values, control, desc, direct in [
        (xs.list.shift("n").list.get(1), [3, None], "n", "positional shift", {"u", "v", "w"}),
        (
            repeated.list.get(-2, null_on_oob=True),
            [None, 4],
            "n",
            "count determines whether element -2 exists",
            {"v"},
        ),
        (
            repeated.is_null(),
            [False, False],
            "n",
            "count nullness determines outer nullness",
            set(),
        ),
        (
            pl.concat_list("ys", pl.concat_list("v")).list.last(),
            [3, None],
            "ys",
            "null receiver nullifies concat",
            {"v"},
        ),
    ]:
        raw = frame.select(out=expression)
        query = pl.LazyFrame._from_pyldf(raw._ldf.with_optimizations(flags._pyoptflags))
        assert query.collect()["out"].to_list() == values
        deps = facet(event_for(query))["fields"]["out"]["inputFields"]
        assert {d["field"] for d in deps} == direct | {control}
        for dep_ in deps:
            if dep_["field"] == control:
                assert dep_["transformations"] == [
                    {
                        "description": desc,
                        "type": "INDIRECT",
                        "subtype": "CONDITIONAL",
                        "masking": False,
                    }
                ]
            else:
                assert all(step["type"] == "DIRECT" for step in dep_["transformations"])


@pytest.mark.parametrize(
    "predicate",
    [
        lambda x: pl.lit(1) < x,
        lambda x: pl.lit("abc") == x.cast(pl.String),
        lambda x: pl.lit(True) & (x > 0),
    ],
)
def test_literal_first_filter_with_empty_column(event_for, predicate):
    frame = source("A", **{"": [1, 2], "unused": [3, 4]})
    operand = pl.col("").map_batches(never_execute, return_dtype=pl.Int64)
    event = event_for(frame.filter(predicate(operand)).select(""))
    assert_lineage(event, {"": {dep("A", "")}}, dataset={effect("A", "", "FILTER")})


@pytest.mark.parametrize("keep", [False, True])
@pytest.mark.parametrize(
    "projection,scalar",
    [
        ([pl.lit(1)], True),
        ([pl.col("a").sum()], True),
        ([pl.lit(1).alias("x"), pl.lit(2).alias("y")], True),
        ([pl.col("a")], False),
    ],
)
def test_projection_height_after_filter(event_for, keep, projection, scalar):
    frame = source("A", a=[1, 2, 3], p=[keep] * 3)
    count = frame.filter("p").select(projection).select(out=pl.len())
    assert count.collect()["out"].to_list() == [1 if scalar else 3 * keep]
    inputs = facet(event_for(count))["fields"]["out"]["inputFields"]
    assert {item["field"] for item in inputs} == (set() if scalar else {"*", "p"})


def test_optimized_ipc_raw_visitor(tmp_path, validate_event):
    from polars_lineage import _native

    path = tmp_path / "physical.ipc"
    pl.DataFrame({"p": [True], "x": [1]}).write_ipc(path)
    q = pl.scan_ipc(path).filter("p").select("x")
    visitor = q._ldf.with_optimizations(pl.QueryOptFlags()._pyoptflags).visit()
    root = visitor.get_node()
    model = json.loads(_native.extract_lineage_json(visitor, {}))
    assert list(model["fields"]) == ["x"]
    assert visitor.get_node() == root
    event = json.loads(_native.extract_openlineage_json(visitor, {}))
    validate_event(event)
    assert visitor.get_node() == root


def test_remote_ipc_keeps_local_peer(tmp_path, validate_event):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    path = tmp_path / "local.ipc"
    pl.DataFrame({"x": [2]}).write_ipc(path)
    data = path.read_bytes()
    sibling = tmp_path / "second.ipc"
    sibling.write_bytes(data)

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.serve_data(False)

        def do_GET(self):
            self.serve_data(True)

        def serve_data(self, include_body):
            start, stop = 0, len(data)
            byte_range = self.headers.get("Range")
            if byte_range:
                lo, hi = byte_range.removeprefix("bytes=").split("-")
                if lo:
                    start = int(lo)
                    if hi:
                        stop = min(int(hi) + 1, stop)
                else:
                    start = max(0, stop - int(hi))
            self.send_response(206 if byte_range else 200)
            self.send_header("Content-Length", str(stop - start))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", '"ipc"')
            self.send_header("Last-Modified", "Sun, 06 Nov 1994 08:49:37 GMT")
            if byte_range:
                self.send_header("Content-Range", f"bytes {start}-{stop - 1}/{len(data)}")
            self.end_headers()
            if include_body:
                self.wfile.write(data[start:stop])

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            for suffix in ("part.ipc?token=test", "year=2025/part.ipc", "*.ipc"):
                url = f"http://127.0.0.1:{server.server_port}/{suffix}"
                remote = pl.scan_ipc(url, hive_partitioning="year=" in suffix)
                local = pl.concat([pl.scan_ipc(path), pl.scan_ipc(sibling)]).cache()
                q = pl.concat([local, remote.select("x").cache()])
                assert q.collect().rows() == [(2,), (2,), (2,)]
                event = q.lineage.extract()
                validate_event(event)
                assert {str(path), str(sibling)} <= {d["name"] for d in event["inputs"]}
                model = json.loads(q.lineage.to_json())
                assert {str(path), str(sibling)} <= {d["id"]["name"] for d in model["inputs"]}
        finally:
            server.shutdown()
            thread.join()
