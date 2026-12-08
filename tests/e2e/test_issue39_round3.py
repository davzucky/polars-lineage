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
@pytest.mark.parametrize("prefix", ["part", "part]"])
def test_multiline_scan_path_before_filter(
    tmp_path: Path, prefix: str, validate_event: Any
) -> None:
    path = tmp_path / f'{prefix}\nFILTER col("a").python_udf()\nend.parquet'
    pl.DataFrame({"z": [9]}).write_parquet(path)
    right = pl.LazyFrame({"a": [0], "b": [1], "z": [2]}).lineage.add_source(name="right")
    q = pl.concat([pl.scan_parquet(path), right.filter(pl.lit(0) < udf("b")).select("z")])
    assert q.collect()["z"].to_list() == [9, 2]
    validate_event(q.lineage.extract())
    deps = json.loads(q.lineage.to_json())["dataset_lineage"]
    assert ("right", "b") in {(d["dataset"]["name"], d["field"]) for d in deps}


def test_s3_ipc_prefix(http_files: str, validate_event: Any) -> None:
    q = pl.scan_ipc(
        "s3://bucket/parts/",
        include_file_paths="origin",
        hive_partitioning=False,
        storage_options={
            "aws_access_key_id": "local",
            "aws_secret_access_key": "local",
            "aws_region": "us-east-1",
            "aws_endpoint_url": http_files,
            "aws_allow_http": "true",
        },
    )
    assert sorted(q.collect()["origin"]) == ["s3://bucket/parts/a.ipc", "s3://bucket/parts/b.ipc"]
    validate_event(q.lineage.extract())
    fields = json.loads(q.lineage.to_json())["fields"]
    assert fields["x"]["confidence"] == fields["origin"]["confidence"] == "inferred"
    assert "*" in {d["field"] for d in fields["origin"]["input_fields"]}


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
