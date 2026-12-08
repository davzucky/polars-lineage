import json
import sys
from pathlib import Path
from typing import Any

import polars as pl
import pytest


def udf(name: str) -> pl.Expr:
    return pl.col(name).map_batches(lambda s: s, return_dtype=pl.Int64, is_elementwise=True)


@pytest.mark.parametrize("callback", [True, False])
def test_partition_key_shadows_projection(
    tmp_path: Path, callback: bool, validate_event: Any
) -> None:
    q = pl.LazyFrame({"a": [0, 0], "b": [1, 2]}).with_columns(k=udf("a"))
    target = pl.PartitionBy(
        tmp_path,
        key=udf("b").alias("k"),
        include_key=False,
        file_path_provider=(lambda ctx: tmp_path / f"{ctx.partition_keys.item()}.parquet")
        if callback
        else None,
    )
    sink = q.sink_parquet(target, mkdir=True, lazy=True)
    sink.collect()
    assert len(list(tmp_path.rglob("*.parquet"))) == 2
    validate_event(sink.lineage.extract())
    model = json.loads(sink.lineage.to_json())
    assert "k" not in model["fields"]
    assert any(
        d["field"] == "b" and any(s["subtype"] == "CONDITIONAL" for s in d["transformations"])
        for d in model["dataset_lineage"]
    )


def test_single_file_inserted_column(tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / "part.parquet"
    pl.DataFrame({"x": [41]}).write_parquet(path)
    q = pl.scan_parquet(path, schema={"x": pl.Int64, "price": pl.Int64}, missing_columns="insert")
    assert q.collect().row(0) == (41, None)
    validate_event(q.lineage.extract())
    model = json.loads(q.lineage.to_json())
    assert [f["name"] for f in model["inputs"][0]["schema"]] == ["x"]
    assert model["fields"]["price"]["input_fields"] == []


@pytest.mark.skipif(sys.platform == "win32", reason="Windows forbids newlines in filenames")
@pytest.mark.parametrize("tag_scan", [False, True])
@pytest.mark.parametrize(
    ("prefix", "suffix"),
    [("part", ""), ("part]", ""), ("part]", "[["), ("part]", '"'), ("part]", "[")],
)
def test_multiline_scan_path_before_filter(
    tmp_path: Path, prefix: str, suffix: str, tag_scan: bool, validate_event: Any
) -> None:
    path = tmp_path / f'{prefix}\nFILTER col("a").python_udf()\n{suffix}end.parquet'
    pl.DataFrame({"z": [9]}).write_parquet(path)
    right = pl.LazyFrame({"a": [0], "b": [1], "z": [2]}).lineage.add_source(name="right")
    scan = pl.scan_parquet(path, glob=False)
    if tag_scan:
        scan = scan.lineage.add_source(name="left")
    q = pl.concat([scan, right.filter(pl.lit(0) < udf("b")).select("z")])
    assert q.collect()["z"].to_list() == [9, 2]
    event = q.lineage.extract()
    validate_event(event)
    deps = json.loads(q.lineage.to_json())["dataset_lineage"]
    assert {d["field"] for d in deps if d["dataset"]["name"] == "right"} == {"a", "b", "z"}
    facet = event["outputs"][0]["facets"]["columnLineage"]
    assert {d["field"] for d in facet["dataset"] if d["name"] == "right"} == {"a", "b", "z"}


@pytest.mark.parametrize("metadata", ["source", "sink"])
def test_carriage_return_disables_display_recovery(metadata: str, tmp_path: Path) -> None:
    name = "source\rname" if metadata == "source" else "source"
    frame = pl.LazyFrame({"a": [0], "b": [1], "z": [2]}).lineage.add_source(name=name)
    query = frame.filter(pl.lit(0) < udf("b")).select("z")
    if metadata == "sink":
        query = query.sink_parquet(tmp_path / "sink\rname.parquet", lazy=True)
    deps = json.loads(query.lineage.to_json())["dataset_lineage"]
    assert {dep["field"] for dep in deps if dep["dataset"]["name"] == name} == {"a", "b", "z"}


@pytest.mark.parametrize("limit", [None, 1])
@pytest.mark.parametrize("partitioned", [True, False])
@pytest.mark.parametrize("hive", [None, True, False])
def test_s3_ipc_prefix(
    http_files: str, hive: bool | None, partitioned: bool, limit: int | None, validate_event: Any
) -> None:
    prefix = "s3://bucket/hive/" if partitioned else "s3://bucket/parts/"
    q = pl.scan_ipc(
        prefix,
        include_file_paths="origin",
        hive_partitioning=hive,
        row_index_name="idx",
        n_rows=limit,
        storage_options={
            "aws_access_key_id": "local",
            "aws_secret_access_key": "local",
            "aws_region": "us-east-1",
            "aws_endpoint_url": http_files,
            "aws_allow_http": "true",
        },
    )
    q = q.filter(pl.col("x") > 0)
    result = q.collect()
    names = ("partition=2024/a", "partition=2025/b") if partitioned else ("a", "b")
    assert sorted(result["origin"]) == [f"{prefix}{name}.ipc" for name in names[:limit]]
    assert result["idx"].to_list() == [0, 1][:limit]
    if partitioned and hive is not False:
        assert sorted(result["partition"]) == [2024, 2025][:limit]
    event = q.lineage.extract()
    validate_event(event)
    model = json.loads(q.lineage.to_json())
    fields = model["fields"]
    physical = set(result.columns) - {"origin", "idx"}
    assert {f["name"] for f in model["inputs"][0]["schema"]} == physical
    # Polars 2.1 hides the DSL behind credential serialization. Its resolved
    # reader reports Hive fields only when the prefix contains partition keys.
    possible_hive = hive is not False and (partitioned or pl.__version__ != "2.1.0")
    expected = {name: {name, "*"} if possible_hive else {name} for name in physical}
    expected.update(origin={"*"}, idx=set())
    facet = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    for name, deps in expected.items():
        assert {d["field"] for d in fields[name]["input_fields"]} == deps
        assert {d["field"] for d in facet[name]["inputFields"]} == deps
        if deps:
            assert fields[name]["confidence"] == "inferred"


@pytest.mark.parametrize("fmt", ["ipc", "parquet"])
def test_hive_reads_literal_footer(tmp_path: Path, fmt: str, validate_event: Any) -> None:
    path = tmp_path / "year=2025" / f"part[1].{fmt}"
    path.parent.mkdir()
    getattr(pl.DataFrame({"price": [41]}), f"write_{fmt}")(path)
    getattr(pl.DataFrame({"decoy": [99]}), f"write_{fmt}")(path.with_name(f"part1.{fmt}"))
    q = getattr(pl, f"scan_{fmt}")(path, hive_partitioning=True, glob=False)
    assert q.collect()["price"].item() == 41
    validate_event(q.lineage.extract())
    model = json.loads(q.lineage.to_json())
    assert [f["name"] for f in model["inputs"][0]["schema"]] == ["price"]
    assert model["fields"]["price"]["confidence"] == "exact"
    assert [d["field"] for d in model["fields"]["price"]["input_fields"]] == ["price"]
