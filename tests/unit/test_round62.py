from pathlib import Path
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round56 import folded_join, serializer_calls


@pytest.mark.parametrize("hints", [2, 10])
def test_inherited_map_schemas(hints: int, tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / "wide.csv"
    path.write_text("k," + "w" * 90_000 + "\n1,0\n")
    q = pl.scan_csv(path)
    for _ in range(hints):
        q = q.set_sorted("k")
    q = q.with_row_index().cache().filter(pl.col("k") > 0).sort("k")
    q = pl.concat([q.select("k"), pl.LazyFrame({"k": [2]})], rechunk=True)
    check(folded_join(q.select("k"), validate="m:1"), [0], {"A.*"}, validate_event)


def test_new_schema_fields_exhaust_budget(validate_event: Any) -> None:
    huge = "z" * 300_000
    q = pl.LazyFrame({"k": [1], "old": [2]})
    for frame in [
        q.rename({"old": huge}),
        q.with_row_index(huge),
        q.with_columns(s=pl.struct("old").struct.rename_fields([huge])),
    ]:
        query = folded_join(frame.select("k"), validate="m:1")
        for flags in FLAGS:
            assert serializer_calls(configure(query, flags), validate_event) == ([], [])


@pytest.mark.parametrize("nested", [False, True])
def test_cast_member_nullability(nested: bool, validate_event: Any) -> None:
    a = source(u=[None, 3], s=[None, "3"], v=[10, 20])
    dt = pl.Struct({"k": pl.Int64})
    for m, strict, dtype, values, refs in [
        (pl.col("u").fill_null(0), True, pl.Int64, [0, 3], {"A.u"}),
        (pl.col("u").fill_null(0), False, pl.Int64, [0, 3], {"A.u"}),
        (pl.col("u").fill_null(0), False, pl.Int128, [0, 3], {"A.u"}),
        (pl.col("s").fill_null("bad"), False, pl.Int64, [10, 3], {"A.s", "A.v"}),
        (pl.col("u"), True, pl.Int64, [10, 3], {"A.u", "A.v"}),
    ]:
        value = pl.struct(n=pl.lit(None), m=m)
        target = pl.Struct({"n": dt, "m": dtype})
        if nested:
            value = pl.struct(inner=value).cast(pl.Struct({"inner": target}), strict=strict)
            value = value.struct.field("inner")
        else:
            value = value.cast(target, strict=strict)
        member = value.struct.field("m")
        for expr in [pl.coalesce(member, "v"), member.fill_null(pl.col("v"))]:
            check(a.select(out=expr), values, refs, validate_event)
        n = pl.coalesce(value.struct.field("n"), pl.struct(k="v")).struct.field("k")
        check(a.select(out=n), [10, 20], {"A.v"}, validate_event)


@pytest.mark.parametrize("reverse", [True, False])
@pytest.mark.parametrize("nested", [True, False])
def test_typed_null_sort_prefix(reverse: bool, nested: bool, validate_event: Any) -> None:
    a = source(p=[False, True], x=[3, 4], y=[6, 7], z=[10, 11])
    for dtype in [pl.Int64, pl.Float64]:
        arm = pl.struct(x=pl.col("x").cast(dtype), y="y")
        dt = pl.Struct({"x": dtype, "y": pl.Int64})
        null = pl.lit(None, dtype=pl.Struct({"n": dt}) if nested else dt)
        if nested:
            null = null.struct.field("n")
        n = pl.when("p").then(null if reverse else arm).otherwise(arm if reverse else null)
        last = pl.struct(n=n, z="z").sort().last().struct.field("n")
        refs = {"A.p", "A.x"} if dtype == pl.Int64 else {"A.p", "A.x", "A.y", "A.z"}
        check(a.select(out=last.struct.field("x")), [3 if reverse else 4], refs, validate_event)
        check(
            a.select(out=last.struct.field("y")),
            [6 if reverse else 7],
            {"A.p", "A.x", "A.y"},
            validate_event,
        )


def test_non_null_struct_literal_has_nullable_fields(validate_event: Any) -> None:
    a = source(p=[False, True], x=[3, 4], y=[6, 7], z=[10, 11])
    dt = pl.Struct({"x": pl.Int64, "y": pl.Int64})
    literal = pl.lit({"x": None, "y": 8}, dtype=dt)
    n = pl.when("p").then(pl.struct(x=pl.col("x").fill_null(0), y="y")).otherwise(literal)
    last = pl.struct(n=n, z="z").sort().last().struct.field("n")
    check(a.select(out=last.struct.field("x")), [4], {"A.p", "A.x"}, validate_event)
    check(
        a.select(out=n.struct.field("x").fill_null(pl.col("z"))),
        [10, 4],
        {"A.p", "A.x", "A.z"},
        validate_event,
    )
