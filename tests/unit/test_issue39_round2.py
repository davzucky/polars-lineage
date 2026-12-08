import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from polars_lineage import _native


@pytest.mark.parametrize("physical", [False, True])
def test_alias_shaped_name_in_opaque_filter(physical: bool, validate_event: Any) -> None:
    name = 'x").alias("y'
    q = pl.LazyFrame({"x": [0, 3], name: [10, 10], "z": ["A", "B"]})
    expr = pl.col(name) if physical else pl.col("x").alias("y")
    q = q.filter(pl.lit(1) < expr.map_batches(lambda s: s, return_dtype=pl.Int64)).select("z")
    assert q.collect()["z"].to_list() == (["A", "B"] if physical else ["B"])
    validate_event(q.lineage.extract())
    assert (name if physical else "x") in {
        dep["field"] for dep in json.loads(q.lineage.to_json())["dataset_lineage"]
    }


@pytest.mark.parametrize("include", [False, True])
def test_callback_sink_hides_expression_key(tmp_path: Path, include: bool, validate_event: Any):
    out = tmp_path / "result.parquet"
    target = pl.PartitionBy(
        tmp_path,
        key=pl.col("x").cast(pl.String).alias("k"),
        include_key=include,
        file_path_provider=lambda _: out,
    )
    q = pl.LazyFrame({"x": [1], "k": [2]}).sink_parquet(target, lazy=True)
    q.collect()
    assert pl.read_parquet_schema(out).get("k") == (pl.String if include else None)
    event = q.lineage.extract()
    validate_event(event)
    assert [f["name"] for f in event["outputs"][0]["facets"]["schema"]["fields"]] == ["x"]
    model = json.loads(q.lineage.to_json())
    assert set(model["fields"]) == {"x"}
    assert [dep["field"] for dep in model["dataset_lineage"]] == ["x"]


@pytest.mark.parametrize("hive", [True, False])
def test_inserted_null_has_no_physical_source(tmp_path: Path, hive: bool, validate_event: Any):
    paths = []
    for i in range(2):
        path = tmp_path / f"year={i}" / "part.parquet"
        path.parent.mkdir()
        pl.DataFrame({"x": [0]} if i else {"x": [0], "price": [10]}).write_parquet(path)
        paths.append(path)
    q = pl.scan_parquet(paths, hive_partitioning=hive, missing_columns="insert")
    assert q.collect()["price"].to_list() == [10, None]
    event = q.lineage.extract()
    validate_event(event)
    fields = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert [dep["name"] for dep in fields["price"]["inputFields"]] == [str(paths[0])]


def test_optimized_ipc_filter(tmp_path: Path, validate_event: Any):
    path = tmp_path / "part.ipc"
    pl.DataFrame({"x": [0, 1], "p": [1, 0]}).write_ipc(path)
    q = pl.scan_ipc(path).filter(pl.col("p") == 1).select("x")

    class Visitor:
        _ldf = q._ldf

        def __init__(self):
            self.visitor = self._ldf.with_optimizations(pl.QueryOptFlags()._pyoptflags).visit()

        def __getattr__(self, name):
            return getattr(self.visitor, name)

    event = json.loads(_native.extract_openlineage_json(Visitor(), {}))
    validate_event(event)
    model = json.loads(_native.extract_lineage_json(Visitor(), {}))
    assert [
        (dep["dataset"]["name"], dep["field"], step["type"], step["subtype"])
        for dep in model["dataset_lineage"]
        for step in dep["transformations"]
    ] == [(str(path), "p", "INDIRECT", "FILTER")]


@pytest.mark.parametrize("export", ["extract_lineage_json", "extract_openlineage_json"])
def test_dtype_adapter_exception(export: str):
    q = pl.LazyFrame({"x": [1]}).select(pl.col("x").cast(pl.String))
    visitor = q._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()

    class Visitor:
        def __getattr__(self, name):
            return getattr(visitor, name)

        def get_dtype(self, expr):
            raise NotImplementedError("dtype adapter failed")

    with pytest.raises(NotImplementedError, match="dtype adapter failed"):
        getattr(_native, export)(Visitor(), {})
