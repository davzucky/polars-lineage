import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest


@pytest.mark.parametrize("reverse", [True, False])
def test_same_remote_path_with_opposite_hive_settings(
    http_files: str, reverse: bool, validate_event: Any
) -> None:
    path = f"{http_files}/year=2025/part.ipc"
    branches = [
        pl.scan_ipc(path, hive_partitioning=hive).select("year").cache()
        for hive in [reverse, not reverse]
    ]
    q = pl.concat(branches)
    assert sorted(q.collect()["year"]) == [1999, 2025]
    validate_event(q.lineage.extract())
    field = json.loads(q.lineage.to_json())["fields"]["year"]
    assert {(f["dataset"]["name"], f["field"]) for f in field["input_fields"]} >= {
        ("year=2025/part.ipc", "year")
    }
    assert "*" in {f["field"] for f in field["input_fields"]}


def test_mixed_shared_scans_keep_verified_peers(
    http_files: str, tmp_path: Path, validate_event: Any
) -> None:
    files = [tmp_path / f"{name}.ipc" for name in ("a", "b")]
    for path in files:
        pl.DataFrame({"x": [3]}).write_ipc(path)
    shared = pl.concat([pl.scan_ipc(path) for path in files]).cache()
    q = pl.concat(
        [
            shared.filter(pl.col("x") > 0),
            shared.filter(pl.col("x") > 1),
            pl.scan_ipc(tmp_path / "*.ipc").cache(),
            pl.scan_ipc(f"{http_files}/year=2025/part.ipc", hive_partitioning=True)
            .select("x")
            .cache(),
            pl.scan_ipc(f"{http_files}/plain.ipc?token=test").select("x").cache(),
        ]
    )
    assert q.collect().height == 8
    validate_event(q.lineage.extract())
    field = json.loads(q.lineage.to_json())["fields"]["x"]
    names = {dep["dataset"]["name"] for dep in field["input_fields"] if dep["field"] == "x"}
    assert names >= {str(path) for path in files} | {"plain.ipc"}


def test_remote_parquet_shadowed_field(http_files: str, validate_event: Any) -> None:
    q = pl.scan_parquet(f"{http_files}/year=2025/part.parquet", hive_partitioning=True)
    assert q.collect()["year"].item() == 2025
    event = q.lineage.extract()
    validate_event(event)
    assert [f["name"] for f in event["inputs"][0]["facets"]["schema"]["fields"]] == ["x"]
    fields = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert [f["field"] for f in fields["year"]["inputFields"]] == ["*"]


def prefix_scan(endpoint: str, **kwargs: Any) -> pl.LazyFrame:
    return pl.scan_ipc(
        "s3://bucket/hive/",
        storage_options={
            "aws_access_key_id": "local",
            "aws_secret_access_key": "local",
            "aws_region": "us-east-1",
            "aws_endpoint_url": endpoint,
            "aws_allow_http": "true",
        },
        **kwargs,
    )


@pytest.mark.parametrize("limit", [1, None])
@pytest.mark.parametrize("multiple", [True, False])
def test_prefix_generated_fields(
    http_files: str, limit: int | None, multiple: bool, validate_event: Any
) -> None:
    idx = 'row\n"id'
    scans = [
        prefix_scan(
            http_files,
            row_index_name=idx,
            row_index_offset=offset,
            include_file_paths="origin",
            hive_partitioning=hive,
            n_rows=limit,
        )
        for offset, hive in [(0, None), (5, True)]
    ]
    query = pl.concat(scans) if multiple else scans[0]
    assert query.collect()[idx].to_list() == ([0, 1][:limit] + ([5, 6][:limit] if multiple else []))
    model = json.loads(query.lineage.to_json())
    event = query.lineage.extract()
    validate_event(event)
    inputs = {item["id"]["name"] for item in model["inputs"]}
    assert len(inputs) == (2 if multiple else 1)
    for item in model["inputs"]:
        assert {f["name"] for f in item["schema"]} == {"x", "year", "partition"}
    facet = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    for name, fields in [(idx, set()), ("origin", {"*"}), ("partition", {"partition", "*"})]:
        expected = {(source, field) for source in inputs for field in fields}
        assert {
            (d["dataset"]["name"], d["field"]) for d in model["fields"][name]["input_fields"]
        } == expected
        assert {(d["name"], d["field"]) for d in facet[name]["inputFields"]} == expected


@pytest.mark.parametrize("reverse", [True, False])
def test_same_url_index_and_path(http_files: str, reverse: bool, validate_event: Any) -> None:
    url = f"{http_files}/partition=2024/a.ipc"
    branches = [
        pl.scan_ipc(url, hive_partitioning=True, **opts)
        .select(pl.col("value").cast(pl.String))
        .cache()
        for opts in [{"row_index_name": "value"}, {"include_file_paths": "value"}]
    ]
    if reverse:
        branches.reverse()
    query = pl.concat(
        [
            *branches,
            prefix_scan(http_files, hive_partitioning=False)
            .select(pl.col("x").cast(pl.String).alias("value"))
            .cache(),
        ]
    )
    expected = [url, "0"] if reverse else ["0", url]
    assert query.collect()["value"].to_list() == [*expected, "2", "2"]
    model = json.loads(query.lineage.to_json())
    event = query.lineage.extract()
    validate_event(event)
    deps = {(d["dataset"]["name"], d["field"]) for d in model["fields"]["value"]["input_fields"]}
    facet = event["outputs"][0]["facets"]["columnLineage"]["fields"]["value"]
    assert {(d["name"], d["field"]) for d in facet["inputFields"]} == deps
    assert {field for _, field in deps} == {"*", "x"}
    assert len(deps) == len({source for source, _ in deps}) == 2


def test_prefix_options_belong_to_each_reader(http_files: str, validate_event: Any) -> None:
    branches = [
        prefix_scan(
            http_files,
            row_index_name=index,
            include_file_paths=path,
            hive_partitioning=hive,
            n_rows=limit,
        ).select(pl.col(index).alias("i"), pl.col(path).alias("p"), "x")
        for index, path, hive, limit in [("a", "path_a", False, 1), ("b", "path_b", True, None)]
    ]
    query = pl.concat(branches)
    assert query.collect()["i"].to_list() == [0, 0, 1]
    model = json.loads(query.lineage.to_json())
    event = query.lineage.extract()
    validate_event(event)
    inputs = {item["id"]["name"]: {f["name"] for f in item["schema"]} for item in model["inputs"]}
    assert len(inputs) == 2
    flat, partitioned = sorted(inputs, key=lambda name: len(inputs[name]))
    assert inputs[flat] == {"x", "year"}
    assert inputs[partitioned] == {"x", "year", "partition"}
    facet = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    for name, deps in [
        ("i", set()),
        ("p", {(flat, "*"), (partitioned, "*")}),
        ("x", {(flat, "x"), (partitioned, "x"), (partitioned, "*")}),
    ]:
        assert {
            (d["dataset"]["name"], d["field"]) for d in model["fields"][name]["input_fields"]
        } == deps
        assert {(d["name"], d["field"]) for d in facet[name]["inputFields"]} == deps
