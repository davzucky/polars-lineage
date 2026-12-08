"""Schema ownership, fallback reachability, and post-cast sort keys."""

from pathlib import Path
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round56 import folded_join, serializer_calls


def test_filter_chain_inherits_scan_schema(tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / "shared.csv"
    pl.DataFrame({"k": [1], **{f"c{i:03}": [0] for i in range(400)}}).write_csv(path)
    scan = pl.scan_csv(path)
    for i in range(18):
        scan = scan.filter(pl.col("k") != i + 2)
    check(folded_join(scan.select("k"), validate="m:1"), [0], {"A.*"}, validate_event)


@pytest.mark.parametrize("fmt", ["csv", "ipc"])
def test_distinct_scans_charge_identical_schemas(
    fmt: str, tmp_path: Path, validate_event: Any
) -> None:
    schema = {"k": pl.Int64, "x" * 150_000: pl.Int64}
    scans = []
    for i in range(2):
        path = tmp_path / f"{i}.{fmt}"
        frame = pl.DataFrame([(1, 0)], schema=schema, orient="row")
        if fmt == "csv":
            frame.write_csv(path)
            scan = pl.scan_csv(path, schema=schema)
        else:
            frame.write_ipc(path)
            scan = pl.scan_ipc(path)
        scans.append(scan.select("k"))
    if fmt == "ipc":
        check(folded_join(scans[0], validate="m:1"), [0], {"A.*"}, validate_event)
    query = folded_join(pl.concat(scans), validate="m:1")
    for flags in FLAGS:
        assert serializer_calls(configure(query, flags), validate_event) == ([], [])


@pytest.mark.parametrize("fill", [False, True])
def test_struct_fallback_reachability(fill: bool, validate_event: Any) -> None:
    a = source(x=[2, 1], y=[4, 3], u=[7, 8], v=[6, 5], z=[9, 8], p=[True, False])
    s = pl.struct("x", "y")
    for first, nullable in [
        (pl.struct(n=pl.when("p").then(s)), False),
        (pl.when("p").then(pl.struct(n=s)), True),
    ]:
        alt = pl.struct(n=pl.struct(x="u", y="v"))
        outer = first.fill_null(alt) if fill else pl.coalesce(first, alt)
        n = outer.struct.field("n")
        refs = {"A.p", "A.x"} | ({"A.u"} if nullable else set())
        check(a.select(out=n.struct.field("x")), [2, 8 if nullable else None], refs, validate_event)
        last = pl.struct(n=n, z="z").sort().last().struct.field("n")
        check(a.select(out=last.struct.field("x")), [8 if nullable else 2], refs, validate_event)


def test_scalar_fallback_reachability(validate_event: Any) -> None:
    a = source(x=[1, None], y=[3, 4], z=[5, 6])
    x, y = pl.col("x"), pl.col("y")
    for expr, values, refs in [
        (x.fill_null(y), [1, 4], {"A.x", "A.y"}),
        (x.fill_null(0).fill_null(y), [1, 0], {"A.x"}),
        (pl.coalesce(x, y.fill_null(0), "z"), [1, 4], {"A.x", "A.y"}),
    ]:
        check(a.select(out=expr), values, refs, validate_event)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("nested", [False, True])
def test_cast_null_member_sort_prefix(reverse: bool, nested: bool, validate_event: Any) -> None:
    a = source(p=[True, False], x=[2, 1], y=[4, 3], z=[9, 8])
    for dtype in [pl.Int64, pl.Float16, pl.Float32, pl.Float64]:
        value = pl.struct(x=pl.col("x").cast(dtype), y="y")
        arm, null = pl.struct(n=value, other="z"), pl.struct(n=pl.lit(None), other="z")
        if nested:
            arm, null = pl.struct(a=arm), pl.struct(a=null)
        expr = pl.when("p").then(null if reverse else arm).otherwise(arm if reverse else null)
        if nested:
            expr = expr.struct.field("a")
        n = expr.struct.field("n")
        last = pl.struct(n=n, z="z").sort().last().struct.field("n")
        refs = {"A.p", "A.x"}
        if dtype != pl.Int64:
            refs |= {"A.y", "A.z"}
        check(a.select(out=last.struct.field("x")), [1 if reverse else 2], refs, validate_event)
        if dtype == pl.Int64:
            check(
                a.select(out=last.struct.field("y")),
                [3 if reverse else 4],
                refs | {"A.y"},
                validate_event,
            )
