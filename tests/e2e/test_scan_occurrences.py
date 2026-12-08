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
