import gc
import json
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, tzinfo
from io import BytesIO
from pathlib import Path
from threading import Event
from typing import Any, NoReturn
from uuid import UUID

import polars as pl
import polars_lineage as lineage
import pytest
from polars.io.plugins import register_io_source
from polars.testing import assert_frame_equal
from polars_lineage import _native, namespace

_WINDOWS_FILENAME_SKIP = pytest.mark.skipif(
    sys.platform == "win32", reason="Windows forbids ?, \\, and control characters in filenames"
)


@pytest.fixture(autouse=True)
def reset_source_registry() -> Iterator[None]:
    namespace.clear_registry()
    yield
    namespace.clear_registry()


def test_untagged_frame_preserves_order_and_nested_schema() -> None:
    lf = pl.DataFrame({"z": [1], "a": [{"inner": {"value": "x"}}]}).lazy()
    event = lineage.extract(lf)
    (source,) = event["inputs"]
    assert source["namespace"] == "polars://memory"
    assert source["name"] == "dataframe_0"
    (output,) = event["outputs"]
    schema = output["facets"]["schema"]["fields"]
    assert [field["name"] for field in schema] == ["z", "a"]
    assert schema[1]["fields"][0]["fields"] == [
        {"name": "value", "type": "String", "ordinal_position": 1},
    ]
    (dependency,) = output["facets"]["columnLineage"]["fields"]["a"]["inputFields"]
    assert dependency["field"] == "a"
    assert dependency["transformations"][0]["subtype"] == "IDENTITY"


def test_scans_and_lazy_sinks_resolve_datasets(tmp_path: Path) -> None:
    parquet = tmp_path / "orders.parquet"
    csv = tmp_path / "accounts.csv"
    output = tmp_path / "report.parquet"
    pl.DataFrame({"id": [1], "amount": [20]}).write_parquet(parquet)
    pl.DataFrame({"id": [1], "name": ["Alice"]}).write_csv(csv)
    orders = pl.scan_parquet(parquet, row_index_name="row")
    accounts = pl.scan_csv(csv)
    query = orders.join(accounts, on="id").select("name", "amount", "row")
    sink = query.sink_parquet(output, lazy=True)
    event = sink.lineage.extract()

    assert [(item["namespace"], item["name"]) for item in event["inputs"]] == [
        ("file", str(csv)),
        ("file", str(parquet)),
    ]
    (result,) = event["outputs"]
    assert (result["namespace"], result["name"]) == ("file", str(output))
    assert [f["name"] for f in result["facets"]["schema"]["fields"]] == ["name", "amount", "row"]
    assert [f["name"] for f in event["inputs"][1]["facets"]["schema"]["fields"]] == ["id", "amount"]
    assert result["facets"]["columnLineage"]["fields"]["row"]["inputFields"] == []
    assert not output.exists()

    partitioned = query.sink_parquet(
        pl.PartitionBy(tmp_path / "partitioned", key="name"), lazy=True
    )
    assert partitioned.lineage.extract()["outputs"][0]["name"] == str(tmp_path / "partitioned")
    cloud = query.sink_parquet("s3://reports/daily/summary.parquet", lazy=True)
    assert cloud.lineage.extract()["outputs"][0]["namespace"] == "s3://reports"
    assert cloud.lineage.extract()["outputs"][0]["name"] == "daily/summary.parquet"


@pytest.mark.parametrize("source", ["directory", "uri_glob", "uri_directory"])
def test_ipc_expands_local_directories_and_file_uris(
    source: str, tmp_path: Path, validate_event: Any
) -> None:
    directory = tmp_path / "ipc"
    directory.mkdir()
    paths = [directory / f"{name}.ipc" for name in ("a", "b")]
    for path in paths:
        pl.DataFrame({"k": [1]}).write_ipc(path)
    scan_path = {
        "directory": str(directory),
        "uri_glob": directory.as_uri() + "/*.ipc",
        "uri_directory": directory.as_uri() + "/",
    }[source]
    query = pl.scan_ipc(scan_path, include_file_paths="origin")
    assert query.collect()["origin"].to_list() == [
        str(path) if source == "directory" else path.as_uri() for path in paths
    ]
    event = query.lineage.extract()
    validate_event(event)
    facet = event["outputs"][0]["facets"]["columnLineage"]
    assert {(dep["namespace"], dep["name"]) for dep in facet["fields"]["k"]["inputFields"]} == {
        ("file", str(path)) for path in paths
    }
    assert {
        (dep["namespace"], dep["name"], dep["field"])
        for dep in facet["fields"]["origin"]["inputFields"]
    } == {("file", str(path), "*") for path in paths}
    assert json.loads(query.lineage.to_json())["fields"]["origin"]["confidence"] == "exact"


def test_tagged_sources_survive_joins_concat_and_sql() -> None:
    orders = pl.LazyFrame({"id": [1, 2], "account_id": [4, 5], "amount": [10, 20]})
    accounts = pl.LazyFrame({"account_id": [4, 5], "city_id": [7, 8]})
    cities = pl.LazyFrame({"city_id": [7, 8], "city": ["Tokyo", "Paris"]})

    def join(a: pl.LazyFrame, b: pl.LazyFrame, c: pl.LazyFrame) -> pl.LazyFrame:
        return a.join(b, on="account_id", maintain_order="left").join(
            c, on="city_id", maintain_order="left"
        )

    expected = join(orders, accounts, cities).collect()
    assert orders.lineage.add_source(name="orders", namespace="warehouse") is orders
    tagged_accounts = accounts.lineage.add_source(name="accounts", uri="postgres://db/raw/accounts")
    cities.lineage.add_source(name="cities")
    joined = join(orders, tagged_accounts, cities)
    assert_frame_equal(joined.collect(), expected)
    assert [item["name"] for item in joined.lineage.extract()["inputs"]] == [
        "cities",
        "raw.accounts",
        "orders",
    ]
    assert _dependencies(joined, "city") == {("cities", "city")}
    assert _dependencies(joined, "amount") == {("orders", "amount")}

    self_joined = orders.join(orders, on="id")
    assert [item["name"] for item in self_joined.lineage.extract()["inputs"]] == ["orders"]
    assert _dependencies(self_joined, "amount_right") == {("orders", "amount")}

    archived = pl.LazyFrame({"id": [3], "account_id": [4], "amount": [30]})
    combined = pl.concat([orders, archived.lineage.add_source(name="archived")])
    assert _dependencies(combined, "amount") == {("orders", "amount"), ("archived", "amount")}
    assert combined.collect()["amount"].to_list() == [10, 20, 30]

    with pl.SQLContext(orders=orders, accounts=tagged_accounts) as sql:
        result = sql.execute("SELECT amount, city_id FROM orders JOIN accounts USING (account_id)")
        assert _dependencies(result, "amount") == {("orders", "amount")}
        assert _dependencies(result, "city_id") == {("raw.accounts", "city_id")}
        assert result.sort("amount").collect().rows() == [(10, 7), (20, 8)]


def test_named_exports_and_event_options() -> None:
    lf = pl.LazyFrame({"a": [1]}).lineage.add_source(name="a", destination_table="legacy")
    assert lf.lineage.extract()["outputs"][0]["name"] == "legacy"
    assert lf.lineage.set_destination(name="result", namespace="warehouse") is lf
    assert lf.lineage.set_job(name="load", namespace="etl") is lf
    options = {
        "output_name": "overridden",
        "job_name": "custom",
        "event_type": "START",
        "run_id": UUID("3724f375-a43b-4b84-9d00-41c6e46cc408"),
        "event_time": datetime(2026, 1, 2, 3, 4, tzinfo=UTC),
        "producer": "https://example.org/lineage",
    }
    event = lf.lineage.extract(**options)
    assert event == lineage.to_openlineage(lf, **options)
    assert json.loads(lineage.to_openlineage_json(lf, indent=None, **options)) == event
    assert json.loads(lf.lineage.to_openlineage_json(**options)) == event
    assert event["job"] == {"namespace": "etl", "name": "custom"}
    assert event["run"] == {"runId": str(options["run_id"])}
    assert event["eventType"] == "START"
    assert event["eventTime"] == "2026-01-02T03:04:00Z"
    assert event["outputs"][0]["name"] == "overridden"
    assert event["outputs"][0]["namespace"] == "warehouse"
    assert (
        lineage.column_lineage_facet(lf, producer=options["producer"])
        == (event["outputs"][0]["facets"]["columnLineage"])
    )
    model = json.loads(lineage.to_json(lf))
    assert model["job"] == {"name": "load", "namespace": "etl"}
    assert model["output"]["id"] == {"namespace": "warehouse", "name": "result"}
    assert "`" * 3 + "mermaid" in lineage.to_markdown(lf)
    assert "digraph lineage" in lineage.to_dot(lf)
    assert "warehouse / replaced" in lf.lineage.to_dot(output_name="replaced")


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({}, ("s3://bucket", "old.parquet")),
        ({"output_name": "new_name"}, ("s3://bucket", "new_name")),
        ({"output_namespace": "custom-ns"}, ("custom-ns", "old.parquet")),
        ({"output_uri": "gs://reports/new.parquet"}, ("gs://reports", "new.parquet")),
        (
            {
                "output_uri": "gs://reports/new.parquet",
                "output_name": "new_name",
                "output_namespace": "custom-ns",
            },
            ("custom-ns", "new_name"),
        ),
    ],
)
def test_output_overrides_on_uri_destination(
    options: dict[str, str], expected: tuple[str, str]
) -> None:
    lf = pl.LazyFrame({"a": [1]}).lineage.set_destination(
        name="orig", uri="s3://bucket/old.parquet"
    )
    (output,) = lf.lineage.extract(**options)["outputs"]
    assert (output["namespace"], output["name"]) == expected
    assert json.loads(lf.lineage.to_json(**options))["job"] == {
        "namespace": expected[0],
        "name": expected[1],
    }


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({"output_name": "combined"}, ("polars://memory", "combined")),
        ({"output_name": "combined", "output_namespace": "warehouse"}, ("warehouse", "combined")),
        ({"output_uri": "s3://reports/combined.parquet"}, ("s3://reports", "combined.parquet")),
    ],
)
def test_output_overrides_resolve_conflicting_tagged_destinations(
    options: dict[str, str], expected: tuple[str, str]
) -> None:
    a = pl.LazyFrame({"value": [1]}).lineage.add_source(name="a", destination_table="d1")
    b = pl.LazyFrame({"value": [2]}).lineage.add_source(name="b", destination_table="d2")
    query = pl.concat([a, b])

    (output,) = query.lineage.extract(**options)["outputs"]
    assert (output["namespace"], output["name"]) == expected


def test_output_overrides_preserve_sink_and_tagged_destination_components() -> None:
    lf = pl.LazyFrame({"a": [1]}).lineage.add_source(name="source", destination_table="legacy")
    sink = lf.sink_parquet("s3://bucket/path/out.parquet", lazy=True)
    (output,) = sink.lineage.extract(output_namespace="custom-ns")["outputs"]
    assert (output["namespace"], output["name"]) == ("custom-ns", "path/out.parquet")
    (output,) = sink.lineage.extract(output_name="new_name")["outputs"]
    assert (output["namespace"], output["name"]) == ("s3://bucket", "new_name")
    (output,) = sink.lineage.extract(output_uri="gs://reports/new.parquet")["outputs"]
    assert (output["namespace"], output["name"]) == ("gs://reports", "new.parquet")
    (output,) = lf.lineage.extract(output_namespace="custom-ns")["outputs"]
    assert (output["namespace"], output["name"]) == ("custom-ns", "legacy")

    sink.lineage.set_destination(name="configured", uri="s3://configured/result", namespace="cat")
    (output,) = sink.lineage.extract(output_name="new_name")["outputs"]
    assert (output["namespace"], output["name"]) == ("cat", "new_name")
    (output,) = sink.lineage.extract(output_uri="gs://replacement/new.parquet")["outputs"]
    assert (output["namespace"], output["name"]) == ("cat", "new.parquet")


class NoOffset(tzinfo):
    def utcoffset(self, dt: datetime | None) -> None:
        return None


@pytest.mark.parametrize("tz", [None, NoOffset()])
def test_event_time_rejects_naive_datetime(tz: tzinfo | None) -> None:
    with pytest.raises(ValueError) as exc:
        lineage.extract(pl.LazyFrame({"a": [1]}), event_time=datetime(2026, 1, 1, tzinfo=tz))
    assert str(exc.value) == (
        "event_time datetime must be timezone-aware (e.g. datetime(..., tzinfo=timezone.utc))"
    )


def test_clear_registry_preserves_export_in_progress(monkeypatch: pytest.MonkeyPatch) -> None:
    lf = pl.LazyFrame({"a": [1]}).lineage.add_source(name="old")
    started = Event()
    resume = Event()
    extract = _native.extract_openlineage_json

    def pause_export(*args, **kwargs):
        started.set()
        assert resume.wait(timeout=5)
        return extract(*args, **kwargs)

    monkeypatch.setattr(_native, "extract_openlineage_json", pause_export)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(lineage.extract, lf)
        try:
            assert started.wait(timeout=5)
            lf.lineage.add_source(name="before_clear")
            assert _dependencies(lf, "a") == {("before_clear", "a")}
            lineage.clear_registry()
            assert "clear_registry" in lineage.__all__
            assert json.loads(lineage.to_json(lf))["inputs"][0]["id"]["name"] == "dataframe_0"
            lf.lineage.add_source(name="new")
        finally:
            resume.set()
        assert pending.result(timeout=5)["inputs"][0]["name"] == "old"
    assert lineage.extract(lf)["inputs"][0]["name"] == "new"


def test_export_only_reads_registry_entries_in_the_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    lf = pl.LazyFrame({"a": [1]}).lineage.add_source(name="in_plan")
    sources = namespace._sources
    # Eager deserialization would try to read this unrelated record.
    monkeypatch.setitem(sources, 4096, object())
    extract = _native.extract_openlineage_json

    def check_registry(frame, source_tags, *args, **kwargs):
        result = extract(frame, source_tags, *args, **kwargs)
        assert source_tags is sources
        return result

    monkeypatch.setattr(_native, "extract_openlineage_json", check_registry)
    assert [item["name"] for item in lineage.extract(lf)["inputs"]] == ["in_plan"]
    unrelated = pl.LazyFrame({"b": [2]}).cache()
    assert [item["name"] for item in lineage.extract(unrelated)["inputs"]] == ["dataframe_0"]


@pytest.mark.parametrize("kwargs", [{"name": "  "}, {"uri": ""}, {"namespace": "\n"}])
def test_add_source_rejects_blank_metadata(kwargs: dict[str, str]) -> None:
    lf = pl.LazyFrame({"a": [1]})
    with pytest.raises(ValueError, match="must be non-empty"):
        lf.lineage.add_source(**({"name": "source"} | kwargs))
    assert lf.lineage.extract()["inputs"][0]["name"] == "dataframe_0"


def _dependencies(lf: pl.LazyFrame, output: str) -> set[tuple[str, str]]:
    deps = lf.lineage.column_lineage_facet()["fields"][output]["inputFields"]
    return {(dep["name"], dep["field"]) for dep in deps}


def test_native_accepts_traverser_and_keeps_pushed_python_scan_predicate() -> None:
    def never_read(*args: object) -> NoReturn:
        raise AssertionError("Lineage read a Python IO source")

    scan = register_io_source(never_read, schema={"a": pl.Int64, "b": pl.Int64})
    query = scan.filter(pl.col("b") > 3).select("a")
    traverser = query._ldf.with_optimizations(pl.QueryOptFlags()._pyoptflags).visit()
    root = traverser.get_node()
    model = json.loads(_native.extract_lineage_json(traverser, {}))
    assert model["inputs"][0]["id"]["namespace"] == "polars://python"
    assert model["fields"]["a"]["input_fields"][0]["field"] == "a"
    assert model["dataset_lineage"][0]["field"] == "b"
    assert traverser.get_node() == root


def test_buffer_scan_and_buffer_sink_keep_lineage() -> None:
    scan = pl.scan_csv(BytesIO(b"column\n1\n"))
    result = json.loads(scan.lineage.to_json())
    assert result["fields"]["column"]["confidence"] == "inferred"
    assert result["fields"]["column"]["input_fields"][0]["field"] == "column"
    output = BytesIO()
    sink = scan.sink_parquet(output, lazy=True)
    assert sink.lineage.extract()["outputs"][0]["facets"]["schema"]["fields"][0]["name"] == "column"
    assert output.getvalue() == b""


def test_nested_expression_nodes_and_generated_values() -> None:
    lf = pl.LazyFrame({"a": [9, 7], "key": [1, 0], "keep": [True, False], "items": [[6], [5]]})
    query = lf.select(
        pl.col("a").sort().cast(pl.Float64).alias("sorted"),
        pl.col("a").sort_by("key").alias("sort_by"),
        pl.col("a").gather("key").alias("gathered"),
        pl.col("a").filter("keep").alias("filtered"),
        pl.col("a").slice(0, 1).alias("sliced"),
        pl.col("items").explode(empty_as_null=True).alias("exploded"),
        pl.lit(4).alias("constant"),
        pl.len().alias("number"),
    )
    facet = query.lineage.column_lineage_facet()
    fields = facet["fields"]
    for name in ["sorted", "sort_by", "gathered", "filtered", "sliced"]:
        assert "a" in {dep["field"] for dep in fields[name]["inputFields"]}
    assert {dep["field"] for dep in fields["gathered"]["inputFields"]} == {"a", "key"}
    assert {dep["field"] for dep in fields["filtered"]["inputFields"]} == {"a", "keep"}
    assert fields["exploded"]["inputFields"][0]["field"] == "items"
    assert fields["constant"]["inputFields"] == []
    (rows,) = fields["number"]["inputFields"]
    assert rows["field"] == "*"
    assert rows["transformations"] == [
        {"type": "DIRECT", "subtype": "AGGREGATION", "description": "len", "masking": True}
    ]


def test_tagged_inputs_survive_horizontal_concat_and_original_wrapper_gc() -> None:
    left = pl.LazyFrame({"a": [1]}).lineage.add_source(name="a")
    right = pl.LazyFrame({"b": [2]}).lineage.add_source(name="b")
    combined = pl.concat([left, right], how="horizontal")
    del left, right
    gc.collect()
    assert _dependencies(combined, "a") == {("a", "a")}
    assert _dependencies(combined, "b") == {("b", "b")}


def test_file_path_metadata_is_generated_by_the_scan(tmp_path: Path) -> None:
    path = tmp_path / "source.csv"
    pl.DataFrame({"value": [1]}).write_csv(path)
    scan = pl.scan_csv(path, include_file_paths="origin")
    event = scan.lineage.extract()
    assert [f["name"] for f in event["inputs"][0]["facets"]["schema"]["fields"]] == ["value"]
    assert [f["name"] for f in event["outputs"][0]["facets"]["schema"]["fields"]] == [
        "value",
        "origin",
    ]
    assert _dependencies(scan, "origin") == set()


@pytest.mark.parametrize("fmt", ["parquet", "ipc", "csv", "ndjson"])
@pytest.mark.parametrize(("include_key", "key_name"), [(False, "key"), (True, "partition")])
def test_partitioned_sink_uses_written_schema(
    tmp_path: Path, include_key: bool, key_name: str, fmt: str, validate_event: Any
) -> None:
    lf = pl.LazyFrame({"key": [1], "value": [2]})
    sink = getattr(lf, f"sink_{fmt}")(
        pl.PartitionBy(tmp_path, key=pl.col("key").alias(key_name), include_key=include_key),
        mkdir=True,
        lazy=True,
    )
    event = sink.lineage.extract()
    validate_event(event)
    [dep] = event["outputs"][0]["facets"]["columnLineage"]["dataset"]
    assert dep["field"] == "key"
    assert [(t["type"], t["subtype"]) for t in dep["transformations"]] == [
        ("INDIRECT", "CONDITIONAL")
    ]
    [dependency] = json.loads(sink.lineage.to_json())["dataset_lineage"]
    assert dependency["field"] == "key"
    assert not list(tmp_path.rglob("*"))
    sink.collect()
    (written,) = (path for path in tmp_path.rglob("*") if path.is_file())
    schema = event["outputs"][0]["facets"]["schema"]["fields"]
    assert [f["name"] for f in schema] == getattr(pl, f"read_{fmt}")(written).columns
    if include_key:
        assert schema[-1]["type"] == "Int64"
        assert {field for _, field in _dependencies(sink, "partition")} == {"key"}


@_WINDOWS_FILENAME_SKIP
@pytest.mark.parametrize("file_format", ["ipc", "parquet"])
def test_file_uri_glob_preserves_literal_path_delimiters(
    file_format: str, tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / f"{name}.{file_format}" for name in ("a#1", "a#2", "a%233", "a?4")]
    scan = getattr(pl, f"scan_{file_format}")
    for i, path in enumerate(paths):
        getattr(pl.DataFrame({"value": [i]}), f"write_{file_format}")(path)
    query = scan(tmp_path.as_uri() + f"/*.{file_format}", include_file_paths="origin")
    assert query.collect()["value"].to_list() == list(range(len(paths)))
    validate_event(query.lineage.extract())
    assert _dependencies(query, "value") == {(str(path), "value") for path in paths}
    assert _dependencies(query, "origin") == {(str(path), "*") for path in paths}
    assert _dependencies(scan(paths[0]), "value") == {(str(paths[0]), "value")}
    for path in paths:
        assert _dependencies(scan(path.as_uri()), "value") == {(str(path), "value")}


@pytest.mark.parametrize("cache_right", [False, True])
def test_ipc_union_tracks_file_origins_through_cache(
    cache_right: bool, tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / f"{i}.ipc" for i in (1, 2)]
    for path in paths:
        pl.DataFrame({"value": [1]}).write_ipc(path)
    left, right = [pl.scan_ipc(path, include_file_paths="origin") for path in paths]
    query = pl.concat([left.cache(), right.cache() if cache_right else right])
    assert query.collect()["origin"].to_list() == [str(path) for path in paths]
    validate_event(query.lineage.extract())
    assert _dependencies(query, "origin") == {(str(path), "*") for path in paths}
    assert json.loads(query.lineage.to_json())["fields"]["origin"]["confidence"] == "exact"
    assert _dependencies(pl.concat([left.cache(), left]), "origin") == set()


def test_explicit_file_source_uri_strips_query_and_fragment() -> None:
    query = pl.LazyFrame({"x": [1]}).lineage.add_source(
        name="s", uri="file:///data/input.parquet?token=demo#v1"
    )
    assert _dependencies(query, "x") == {("/data/input.parquet", "x")}


@_WINDOWS_FILENAME_SKIP
@pytest.mark.parametrize("file_format", ["ipc", "parquet"])
def test_file_uri_glob_preserves_posix_backslashes(
    tmp_path: Path, file_format: str, validate_event: Any
) -> None:
    path = tmp_path / f"a\\b.{file_format}"
    getattr(pl.DataFrame({"value": [1]}), f"write_{file_format}")(path)
    scan = getattr(pl, f"scan_{file_format}")
    query = scan(tmp_path.as_uri() + f"/*.{file_format}")
    assert query.collect().item() == 1
    validate_event(query.lineage.extract())
    assert _dependencies(query, "value") == {(str(path), "value")}


@pytest.mark.parametrize("same_file", [False, True])
def test_union_compares_emitted_origin_strings(
    tmp_path: Path, same_file: bool, validate_event: Any
) -> None:
    a, b = tmp_path / "a.ipc", tmp_path / "b.ipc"
    for path in (a, b):
        pl.DataFrame({"value": [1]}).write_ipc(path)
    left = pl.scan_ipc(a, include_file_paths="origin").cache()
    right = pl.scan_ipc(a.as_uri() if same_file else b, include_file_paths="origin")
    upper = pl.col("origin").str.to_uppercase()
    expected = [str(a), a.as_uri() if same_file else str(b)]
    for query, origins in (
        (pl.concat([left.select(upper), right.select(upper)]), [path.upper() for path in expected]),
        (pl.concat([left, right]), expected),
    ):
        assert query.collect()["origin"].to_list() == origins
        validate_event(query.lineage.extract())
        assert _dependencies(query, "origin") == {(str(a), "*"), (str(a if same_file else b), "*")}


@pytest.mark.parametrize(
    "delimiter",
    [
        "#",
        *(
            pytest.param(char, marks=_WINDOWS_FILENAME_SKIP)
            for char in ("?", "\\", "\t", "\n", "\r")
        ),
    ],
)
@pytest.mark.parametrize("glob", [False, True])
def test_ipc_file_uri_decodes_scan_path_and_preserves_delimiter(
    delimiter: str, glob: bool, tmp_path: Path, validate_event: Any
) -> None:
    path = tmp_path / f"a b{delimiter}c.ipc"
    pl.DataFrame({"x": [1]}).write_ipc(path)
    query = pl.scan_ipc(f"{tmp_path.as_uri()}/a%20b{delimiter}c.ipc", glob=glob)
    assert query.collect().item() == 1
    validate_event(query.lineage.extract())
    assert _dependencies(query, "x") == {(str(path), "x")}


@pytest.mark.parametrize(
    "filename",
    [
        "report#final",
        pytest.param("report?final", marks=_WINDOWS_FILENAME_SKIP),
        "report%20final#v1",
    ],
)
def test_lazy_file_uri_sink_uses_written_filename(
    filename: str, tmp_path: Path, validate_event: Any
) -> None:
    query = pl.LazyFrame({"x": [1]}).sink_parquet(f"{tmp_path.as_uri()}/{filename}", lazy=True)
    query.collect()
    assert (tmp_path / filename).is_file()
    event = query.lineage.extract()
    validate_event(event)
    assert (event["outputs"][0]["namespace"], event["outputs"][0]["name"]) == (
        "file",
        str(tmp_path / filename),
    )


def test_explicit_source_file_uri_ignores_query_and_fragment(validate_event: Any) -> None:
    query = pl.LazyFrame({"x": [1]}).lineage.add_source(
        name="s", uri="file:///data/input.parquet?token=demo#v1"
    )
    validate_event(query.lineage.extract())
    assert _dependencies(query, "x") == {("/data/input.parquet", "x")}


@pytest.mark.parametrize("transform", ["slice", "concat"])
def test_ipc_union_tracks_origins_transformed_with_literals(
    transform: str, tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / name for name in ("a.ipc", "b.ipc")]
    for path in paths:
        pl.DataFrame({"x": [1]}).write_ipc(path)
    origin = pl.col("origin")
    expr = origin.str.slice(-5) if transform == "slice" else origin + "_sfx"
    query = pl.concat(
        [pl.scan_ipc(path, include_file_paths="origin").select(expr).cache() for path in paths]
    )
    expected = [path.name if transform == "slice" else f"{path}_sfx" for path in paths]
    assert query.collect()["origin"].to_list() == expected
    validate_event(query.lineage.extract())
    assert _dependencies(query, "origin") == {(str(path), "*") for path in paths}


@pytest.mark.parametrize("same_file", [False, True])
def test_expression_combines_single_file_origins(
    same_file: bool, tmp_path: Path, validate_event: Any
) -> None:
    a, b = tmp_path / "a.ipc", tmp_path / "b.ipc"
    for path in (a, b):
        pl.DataFrame({"x": [1]}).write_ipc(path)
    right = a if same_file else b
    query = pl.concat(
        [
            pl.scan_ipc(a, include_file_paths="a").select("a"),
            pl.scan_ipc(right, include_file_paths="b").select("b"),
        ],
        how="horizontal",
    ).select(origin=pl.col("a") + pl.col("b"))
    assert query.collect().item() == f"{a}{right}"
    validate_event(query.lineage.extract())
    assert _dependencies(query, "origin") == (
        set() if same_file else {(str(a), "*"), (str(b), "*")}
    )


@pytest.mark.parametrize("names", ["abc", "abcd"])
def test_nested_concat_keeps_all_file_origins(
    names: str, tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / f"{name}.ipc" for name in names]
    for path in paths:
        pl.DataFrame({"x": [1]}).write_ipc(path)
    branches = [
        pl.scan_ipc(path, include_file_paths=name).select(name)
        for name, path in zip(names, paths, strict=True)
    ]
    origin = pl.col(names[0])
    for name in names[1:]:
        origin = origin + pl.col(name)
    query = pl.concat(branches, how="horizontal").select(origin=origin)
    assert query.collect().item() == "".join(map(str, paths))
    validate_event(query.lineage.extract())
    assert _dependencies(query, "origin") == {(str(path), "*") for path in paths}


@pytest.mark.parametrize("same_file", [False, True])
def test_ipc_union_resolves_origin_per_struct_member(
    tmp_path: Path, same_file: bool, validate_event: Any
) -> None:
    a, b = tmp_path / "a.ipc", tmp_path / "b.ipc"
    for path in (a, b):
        pl.DataFrame({"x": [1]}).write_ipc(path)
    members = pl.struct("origin", "x", pl.lit(2).alias("two")).alias("s")
    paths = [a, a if same_file else b]
    query = pl.concat(
        [pl.scan_ipc(path, include_file_paths="origin").select(members).cache() for path in paths]
    )
    assert _dependencies(query, "s") == {(str(path), "x") for path in paths} | (
        set() if same_file else {(str(path), "*") for path in paths}
    )
    query = query.unnest("s")
    assert query.collect().rows() == [(str(path), 1, 2) for path in paths]
    validate_event(query.lineage.extract())
    assert _dependencies(query, "two") == set()
    assert _dependencies(query, "x") == {(str(path), "x") for path in paths}
    assert _dependencies(query, "origin") == (
        set() if same_file else {(str(path), "*") for path in paths}
    )


@pytest.mark.parametrize("operation", ["json_encode", "hash", "cast"])
def test_ipc_union_keeps_file_origins_after_struct_consumption(
    operation: str, tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / "a.ipc", tmp_path / "b.ipc"]
    for path in paths:
        pl.DataFrame({"x": [1]}).write_ipc(path)
    struct = pl.struct("origin")
    value = {
        "json_encode": struct.struct.json_encode(),
        "hash": struct.hash(),
        "cast": struct.cast(pl.String),
    }[operation]
    query = pl.concat(
        [
            pl.scan_ipc(path, include_file_paths="origin").select(value.alias("value")).cache()
            for path in paths
        ]
    )
    assert query.collect()["value"].n_unique() == 2
    validate_event(query.lineage.extract())
    assert _dependencies(query, "value") == {(str(path), "*") for path in paths}


@pytest.mark.parametrize(
    "filename", ["a b.ipc", pytest.param("report|", marks=_WINDOWS_FILENAME_SKIP)]
)
def test_ipc_and_explicit_file_uri_have_the_same_identity(
    filename: str, tmp_path: Path, validate_event: Any
) -> None:
    path = tmp_path / filename
    data = pl.DataFrame({"x": [1]})
    data.write_ipc(path)
    for frame in (
        data.lazy().lineage.add_source(name="local", uri=str(path)),
        data.lazy().lineage.add_source(name="local", uri=path.as_uri()),
        pl.scan_ipc(path.as_uri(), glob=False),
    ):
        validate_event(frame.lineage.extract())
        assert _dependencies(frame, "x") == {(str(path), "x")}


@pytest.mark.parametrize("method", ["view_current_node", "view_expression"])
@pytest.mark.parametrize("error", [RuntimeError, TypeError, ValueError, KeyError, AttributeError])
def test_visitor_errors_propagate(method: str, error: type[Exception]) -> None:
    query = pl.LazyFrame({"a": [1]}).select(pl.col("a") + 1)
    visitor = query._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()

    class Visitor:
        def __getattr__(self, name: str) -> Any:
            if name == method:

                def fail(*args: object) -> NoReturn:
                    raise error("visitor failure")

                return fail
            return getattr(visitor, name)

    with pytest.raises(error, match="visitor failure"):
        _native.extract_lineage_json(Visitor(), {})


@pytest.mark.parametrize("fmt", ["parquet", "ipc"])
def test_hive_scan_schema(fmt: str, tmp_path: Path, validate_event: Any) -> None:
    directory = tmp_path / "key=one"
    directory.mkdir()
    path = directory / f"data.{fmt}"
    getattr(pl.DataFrame({"a": [1]}), f"write_{fmt}")(path)
    query = getattr(pl, f"scan_{fmt}")(path, hive_partitioning=True, hive_schema={"key": pl.String})
    assert query.collect()["key"].to_list() == ["one"]
    event = query.lineage.extract()
    validate_event(event)
    assert [f["name"] for f in event["inputs"][0]["facets"]["schema"]["fields"]] == ["a"]
    model = json.loads(query.lineage.to_json())
    assert [f["name"] for f in model["inputs"][0]["schema"]] == ["a"]
    assert [dep["field"] for dep in model["fields"]["key"]["input_fields"]] == ["*"]
    assert _dependencies(query, "key") == {(str(path), "*")}


def test_ipc_metadata_cycle_under_tagged_cache(tmp_path: Path) -> None:
    path = tmp_path / "values.ipc"
    pl.DataFrame({"x": [1]}).write_ipc(path)
    tagged = pl.LazyFrame({"x": [2]}).lineage.add_source(name="tag")
    query = pl.concat([pl.scan_ipc(path), tagged])
    visitor = query._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()
    _, cache = visitor.get_inputs()
    visits = 0

    class Visitor:
        _ldf = query._ldf

        def __getattr__(self, name: str) -> Any:
            return getattr(visitor, name)

        def get_inputs(self) -> list[int]:
            nonlocal visits
            if visitor.get_node() == cache:
                visits += 1
                assert visits == 1
                return [cache]
            return visitor.get_inputs()

    tags = {_native.read_cache_id(tagged): {"name": "tag"}}
    model = json.loads(_native.extract_lineage_json(Visitor(), tags))
    assert visits == 1
    assert model["fields"]["x"]["confidence"] == "inferred"


def test_unsupported_visitor_expression_retains_possible_fields() -> None:
    query = pl.LazyFrame({"input": [1]}).select(pl.col("input").alias("out"))
    visitor = query._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()

    class Visitor:
        def __getattr__(self, name: str) -> Any:
            return getattr(visitor, name)

        def view_expression(self, _expr: int) -> NoReturn:
            raise NotImplementedError("unsupported expression")

    model = json.loads(_native.extract_lineage_json(Visitor(), {}))
    field = model["fields"]["out"]
    assert field["confidence"] == "inferred"
    assert [item["field"] for item in field["input_fields"]] == ["input"]
