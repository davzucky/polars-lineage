"""Folded file scans and projected struct endpoints."""

from pathlib import Path
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round56 import folded_join, serializer_calls


@pytest.mark.parametrize("format", ["csv", "parquet", "ipc", "ndjson"])
def test_file_scan_schema_budget(format: str, tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / f"scan.{format}"
    for size in [4, 300_000]:
        schema = {"k": pl.Int64, "n" * size: pl.Int64}
        df = pl.DataFrame([(1, 0)], schema=schema, orient="row")
        getattr(df, f"write_{format}")(path)
        # IPC takes the schema from its footer.
        scan = getattr(pl, f"scan_{format}")(
            path, **({} if format == "ipc" else {"schema": schema})
        )
        q = folded_join(scan.select("k"), validate="m:1")
        if size == 4:
            check(q, [0], {"A.*"}, validate_event)
        else:
            for flag in FLAGS:
                assert serializer_calls(configure(q, flag), validate_event) == ([], [])


@pytest.mark.parametrize("wrap", ["otherwise", "nullable", "coalesce", "fill_null"])
def test_extract_conditional_arm_field(wrap: str, validate_event: Any) -> None:
    a = source(x=[2, 1], y=[8, 7], z=[1, 2], p=[True, False], u=[12, 11], v=[4, 5])
    arm = pl.when("p").then(pl.struct(n=pl.struct("x", "y")))
    other = pl.struct(n=pl.struct(x="u", y="v"))
    n = {
        "otherwise": arm.otherwise(other),
        "nullable": arm,
        "coalesce": pl.coalesce(arm, other),
        "fill_null": arm.fill_null(other),
    }[wrap].struct.field("n")
    last = pl.struct(n=n, z="z").sort().last().struct.field("n")
    nullable = wrap == "nullable"
    deps = {"A.p", "A.x"} if nullable else {"A.p", "A.x", "A.u"}
    check(a.select(out=last.struct.field("x")), [2 if nullable else 11], deps, validate_event)
    check(
        a.select(out=last.struct.field("y")),
        [8 if nullable else 5],
        deps | ({"A.y"} if nullable else {"A.y", "A.v"}),
        validate_event,
    )
    if not nullable:
        for key in ["x", "u"]:
            for dtype in [pl.Float16, pl.Float32, pl.Float64]:
                frame = a.with_columns(pl.col(key).cast(dtype))
                check(
                    frame.select(out=last.struct.field("x")),
                    [11.0],
                    deps | {"A.y", "A.v", "A.z"},
                    validate_event,
                    confidence=(
                        "exact"
                        if wrap == "otherwise" or (key == "x" and dtype == pl.Float64)
                        else "inferred"
                    ),
                )


def test_projected_endpoint_across_frame_operations(validate_event: Any) -> None:
    a = source(x=[2, 1], y=[4, 8], z=[5, 7], other=[True, False])
    f = a.select(w=pl.struct("x", "y", "z").sort(), other="other").select(
        v=pl.col("w").struct.field("x"), other="other"
    )
    for frame, name in [
        (f.with_row_index(), "v"),
        (f.set_sorted("v"), "v"),
        (f.rename({"v": "v2"}), "v2"),
        (f.drop("other"), "v"),
        (f.cache(), "v"),
        (f.with_columns(other=pl.lit(1)), "v"),
    ]:
        check(frame.select(out=pl.col(name).first()), [1], {"A.x"}, validate_event)
    check(f.with_row_index().select(out=pl.col("index").first()), [0], {"A.*"}, validate_event)
    check(
        f.with_columns(v="other").select(out=pl.col("v").first()),
        [True],
        {"A.other"},
        validate_event,
    )
    for frame, val, refs in [
        (f.reverse(), 2, set()),
        (f.slice(1, 1), 2, set()),
        (f.filter("other"), 1, {"A.other"}),
        (f.sort("other"), 2, {"A.other"}),
    ]:
        check(
            frame.select(out=pl.col("v").first()),
            [val],
            {"A.x", "A.y", "A.z"} | refs,
            validate_event,
            absent=set(),
        )


def test_file_scan_path_list_budget(tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / ("scan" * 40 + ".csv")
    path.write_text("k\n1\n")
    scan = pl.scan_csv([path] * 2048, schema={"k": pl.Int64}, glob=False)
    q = folded_join(scan, validate="m:1")
    for flag in FLAGS:
        assert serializer_calls(configure(q, flag), validate_event) == ([], [])


def test_scan_statistics_payload_budget(tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / "scan.parquet"
    pl.DataFrame({"k": [1]}).write_parquet(path)
    for size in [4, 300_000]:
        stats = pl.DataFrame({"k": ["s" * size]})
        q = folded_join(pl.scan_parquet(path, _table_statistics=stats), validate="m:1")
        if size == 4:
            check(q, [0], {"A.*"}, validate_event)
        else:
            for flag in FLAGS:
                assert serializer_calls(configure(q, flag), validate_event) == ([], [])
