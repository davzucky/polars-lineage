import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest


@pytest.mark.parametrize("fmt", ["ipc", "parquet"])
@pytest.mark.parametrize("explicit", [True, False])
@pytest.mark.parametrize("overlap", [True, False])
def test_physical_partition_schema(tmp_path: Path, fmt: str, explicit: bool, overlap: bool) -> None:
    path = tmp_path / "year=2025" / "month=01" / f"part.{fmt}"
    path.parent.mkdir(parents=True)
    data = pl.DataFrame({"x": [1], "year": [1999]} if overlap else {"x": [1]})
    getattr(data, f"write_{fmt}")(path)
    q = getattr(pl, f"scan_{fmt}")(
        path,
        hive_partitioning=True,
        hive_schema={"year": pl.Int64, "month": pl.Int64} if explicit else None,
    )
    assert q.collect()["year"].item() == 2025
    model = json.loads(q.lineage.to_json())
    assert [f["name"] for f in model["inputs"][0]["schema"]] == data.columns
    for name in ("year", "month"):
        assert [f["field"] for f in model["fields"][name]["input_fields"]] == ["*"]


@pytest.mark.parametrize("fmt", ["ipc", "parquet", "ndjson", "csv"])
@pytest.mark.parametrize("include", [False, True])
def test_partition_callback(tmp_path: Path, fmt: str, include: bool, validate_event: Any) -> None:
    frame = pl.LazyFrame({"k": [1], "x": [2]}).lineage.add_source(name="A")
    target = pl.PartitionBy(
        tmp_path, key="k", include_key=include, file_path_provider=lambda _: "part"
    )
    q = getattr(frame, f"sink_{fmt}")(target, lazy=True)
    event = q.lineage.extract()
    validate_event(event)
    assert event["outputs"][0]["name"] == str(tmp_path)
    model = json.loads(q.lineage.to_json())
    assert model["inputs"][0]["id"]["name"] == "A"
    assert {d["field"] for d in model["dataset_lineage"]} == {"k"}


def test_filter_syntax_in_physical_name() -> None:
    q = pl.LazyFrame({"": [1], "y": [1], '") + col("y': [0]})
    udf = (pl.col("") + pl.col("y")).map_batches(lambda s: s, return_dtype=pl.Int64)
    model = json.loads(q.filter(pl.lit(1) < udf).lineage.to_json())
    assert {d["field"] for d in model["dataset_lineage"]} == {"", "y"}


@pytest.mark.parametrize("method", ["serialize_binary", "serialize_json"])
@pytest.mark.parametrize(
    "error", [TypeError, RuntimeError, KeyError, ValueError, NotImplementedError]
)
def test_serializer_exception_propagates(
    tmp_path: Path, monkeypatch: Any, method: str, error: Any
) -> None:
    from polars_lineage import _plan_shape

    path = tmp_path / "part.ipc"
    pl.DataFrame({"x": [1]}).write_ipc(path)
    serialize = _plan_shape._serialize_plan

    def fail(frame: Any, name: str, writer: Any) -> None:
        if name == method:
            raise error("injected failure")
        serialize(frame, name, writer)

    monkeypatch.setattr(_plan_shape, "_serialize_plan", fail)
    q = pl.scan_ipc(path)
    for export in (q.lineage.to_json, q.lineage.extract):
        with pytest.raises(error, match="injected failure"):
            export()


@pytest.mark.parametrize("scalar", [True, False])
@pytest.mark.parametrize("keep", [True, False])
def test_opaque_udf_count_is_inferred(keep: bool, scalar: bool, validate_event: Any) -> None:
    class NeverRun:
        def __call__(self, _: Any) -> Any:
            raise AssertionError("lineage executed a UDF")

        def __reduce__(self) -> Any:
            raise AssertionError("lineage pickled a UDF")

    q = (
        pl.LazyFrame({"keep": [keep], "x": [1]})
        .filter("keep")
        .select(pl.col("x").map_batches(NeverRun(), return_dtype=pl.Int64, returns_scalar=scalar))
        .select(pl.len())
    )
    field = json.loads(q.lineage.to_json())["fields"]["len"]
    assert field["confidence"] == "inferred"
    assert {f["field"] for f in field["input_fields"]} == {"*", "x", "keep"}
    event = q.lineage.extract()
    validate_event(event)
    lineage = event["outputs"][0]["facets"]["columnLineage"]
    assert {f["field"] for f in lineage["fields"]["len"]["inputFields"]} == {"*", "x", "keep"}


@pytest.mark.parametrize("export", ["extract_lineage_json", "extract_openlineage_json"])
def test_shared_ipc_occurrences_are_bounded(tmp_path: Path, export: str) -> None:
    from polars_lineage import _native

    path = tmp_path / "shared.ipc"
    pl.DataFrame({"x": [1]}).write_ipc(path)
    frame = pl.scan_ipc(path)
    depth = 8
    for _ in range(depth):
        frame = pl.concat([frame, frame])

    class Union:
        def __init__(self, child: int):
            self.inputs = [child, child]

    class Visitor:
        _ldf = frame._ldf
        node = depth
        reads = 0

        def get_node(self) -> int:
            return self.node

        def set_node(self, value: int) -> None:
            self.node = value
            self.reads += 1

        def get_inputs(self) -> list[int]:
            return [self.node - 1] * 2 if self.node else []

        def get_schema(self) -> Any:
            return {"x": pl.Int64}

        def get_exprs(self) -> list[Any]:
            return []

        def view_current_node(self) -> Union:
            if self.node:
                return Union(self.node - 1)
            raise NotImplementedError("ipc scan")

    v = Visitor()
    model = json.loads(getattr(_native, export)(v, {}))
    assert v.reads < 20 * (depth + 1)
    assert len(model["inputs"]) == 1
    dataset = model["inputs"][0]
    assert dataset.get("id", dataset)["name"] == str(path)


@pytest.mark.parametrize("export", ["extract_lineage_json", "extract_openlineage_json"])
def test_join_option_recheck_propagates(export: str) -> None:
    from polars_lineage import _native

    source = pl.LazyFrame({"k": [1]})
    q = source.join(source, on="k", how="left", validate="m:1").select(pl.len())
    native = q._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()
    reads = 0

    class Options(tuple):
        def __getitem__(self, key: Any) -> Any:
            nonlocal reads
            if key == 0:
                reads += 1
                if reads == 2:
                    raise LookupError("second join lookup")
            return super().__getitem__(key)

    class Join:
        def __init__(self, node: Any) -> None:
            self.node = node

        @property
        def options(self) -> Options:
            return Options(self.node.options)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.node, name)

    class Visitor:
        _ldf = q._ldf

        def view_current_node(self) -> Any:
            node = native.view_current_node()
            return Join(node) if type(node).__name__ == "Join" else node

        def __getattr__(self, name: str) -> Any:
            return getattr(native, name)

    with pytest.raises(LookupError, match="second join lookup"):
        getattr(_native, export)(Visitor(), {})


@pytest.mark.parametrize("use_physical", [False, True])
def test_struct_syntax_in_physical_name(use_physical: bool) -> None:
    name = 's").as_struct([col("k'
    q = pl.LazyFrame({"s": [1], "k": [2], name: [0]})
    expr = pl.col(name) if use_physical else pl.struct("s", "k")
    udf = expr.map_batches(lambda _: pl.Series([1]), return_dtype=pl.Int64)
    model = json.loads(q.filter(pl.lit(0) < udf).lineage.to_json())
    assert {d["field"] for d in model["dataset_lineage"]} == (
        {name} if use_physical else {"s", "k"}
    )
