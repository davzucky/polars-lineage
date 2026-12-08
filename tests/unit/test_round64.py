from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


@pytest.mark.parametrize("staged", [False, True])
@pytest.mark.parametrize("nullable", [False, True])
def test_cast_struct_projection(staged: bool, nullable: bool, validate_event: Any) -> None:
    a = source(u=[2, 3], n=[4, 5], p=[True, False], v=[8, 9])
    s = pl.struct(n="n", m="u")
    if nullable:
        s = pl.when("p").then(s)
    if staged:
        a = a.with_columns(s=s)
        s = pl.col("s")
    for name, dtype, values, refs in [
        ("m", pl.Float64, [2.0, 3.0], {"A.u"}),
        ("m", pl.Null, [None, None], set()),
        ("extra", pl.Int64, [None, None], set()),
    ]:
        cast = s.cast(pl.Struct({name: dtype}), strict=False)
        frame = a.with_columns(s2=cast)
        whole = [{name: value} for value in values]
        check(
            frame.select(out="s2"),
            [whole[0], None] if nullable else whole,
            refs | ({"A.p"} if nullable else set()),
            validate_event,
        )
        if not refs:
            check(
                frame.select(out=pl.col("s2").struct.field(name).fill_null(pl.col("v"))),
                [8, 9],
                {"A.v"},
                validate_event,
            )
    check(
        a.select(out=pl.col("u").cast(pl.Null, strict=False).fill_null(pl.col("v"))),
        [8, 9],
        {"A.v"},
        validate_event,
    )


@pytest.mark.parametrize("name", ["a\\b", "a'b", 'a"b', ",", ":", "{", "}", "[", "]", " ", "\n"])
def test_cast_sibling_name(name: str, validate_event: Any) -> None:
    a = source(u=[None, 3], n=[4, 5], v=[8, 9])
    s = pl.struct(pl.col("n").alias(name), m=pl.col("u").fill_null(0))
    cast = s.cast(pl.Struct({name: pl.Int128, "m": pl.Int128}), strict=False)
    check(
        a.select(out=cast.struct.field("m").fill_null(pl.col("v"))), [0, 3], {"A.u"}, validate_event
    )
    check(a.select(out=cast.struct.field(name)), [4, 5], {"A.n"}, validate_event)


@pytest.mark.parametrize("nested", [False, True])
def test_cast_shape(nested: bool, validate_event: Any) -> None:
    array = pl.Array(pl.String, 2)
    a = source(u=pl.Series([["bad", "1"], None], dtype=array), v=[8, 9])
    m = pl.col("u").fill_null(pl.lit(["2", "3"], dtype=array))
    for expr, target in [(m, pl.List(pl.Int64)), (pl.concat_list("v", "v"), pl.List(pl.Float64))]:
        for strict in [False] if expr is m else [False, True]:
            cast = (
                pl.struct(m=expr).cast(pl.Struct({"m": target}), strict=strict).struct.field("m")
                if nested
                else expr.cast(target, strict=strict)
            )
            check(a.select(out=cast.list.len()), [2, 2], set(), validate_event)
            if expr is m:
                check(
                    a.select(out=pl.coalesce(cast, pl.concat_list("v", "v"))),
                    [[None, 1], [2, 3]],
                    {"A.u"},
                    validate_event,
                )
                check(
                    a.select(out=cast.list.first().fill_null(pl.col("v"))),
                    [8, 2],
                    {"A.u", "A.v"},
                    validate_event,
                )


@pytest.mark.parametrize("src", [pl.UInt64, pl.Int64, pl.Int128, pl.UInt128])
@pytest.mark.parametrize("dst", [pl.Float16, pl.Float32, pl.Float64])
def test_integer_to_float(src: Any, dst: Any, validate_event: Any) -> None:
    a = source(u=pl.Series([100_000, None], dtype=src), v=[8, 9])
    m = pl.col("u").fill_null(0)
    for cast in [
        m.cast(dst, strict=False),
        pl.struct(m=m).cast(pl.Struct({"m": dst}), strict=False).struct.field("m"),
    ]:
        check(
            a.select(out=cast.fill_null(pl.col("v").cast(dst))),
            [float("inf") if dst == pl.Float16 else 100_000.0, 0.0],
            {"A.u"},
            validate_event,
        )


@pytest.mark.parametrize(
    ("values", "dst", "expected"),
    [
        ([128, None], pl.Int8, [8, 0]),
        ([-1, None], pl.UInt64, [8, 0]),
        ([float("inf"), float("nan")], pl.Int64, [8, 9]),
        (["bad", "1"], pl.Int64, [8, 1]),
    ],
)
def test_fallible_member_cast(
    values: list[Any], dst: Any, expected: list[int], validate_event: Any
) -> None:
    a = source(u=values, v=[8, 9])
    m = pl.col("u").fill_null(pl.lit("0") if isinstance(values[0], str) else 0)
    for cast in [
        m.cast(dst, strict=False),
        pl.struct(m=m).cast(pl.Struct({"m": dst}), strict=False).struct.field("m"),
    ]:
        check(a.select(out=cast.fill_null(pl.col("v"))), expected, {"A.u", "A.v"}, validate_event)


def test_cast_nested_projected_member(validate_event: Any) -> None:
    a = source(u=[None, 3], n=[4, 5], v=[8, 9])
    nested = pl.struct(n="n", m=pl.col("u").fill_null(0))
    a = a.with_columns(s=pl.struct(inner=nested))
    first = pl.col("s").struct.field("inner").cast(pl.Struct({"m": pl.Float64}), strict=False)
    a = a.with_columns(s2=first)
    second = pl.col("s2").cast(pl.Struct({"extra": pl.Int64, "m": pl.Float64}), strict=False)
    check(
        a.select(out=second.struct.field("extra").fill_null(pl.col("v"))),
        [8, 9],
        {"A.v"},
        validate_event,
    )
    check(
        a.select(out=second.struct.field("m").fill_null(pl.col("v"))),
        [0.0, 3.0],
        {"A.u"},
        validate_event,
    )


def test_cast_opaque_projected_struct(validate_event: Any) -> None:
    a = source(u=[1, 3], n=[3, 4])
    dtype = pl.Struct({"a": pl.Int64, "b": pl.Int64})
    opaque = pl.struct(a="u", b="n").map_batches(lambda s: s, return_dtype=dtype)
    cast = pl.col("s").cast(pl.Struct({"a": pl.Int128}), strict=False)
    check(
        a.with_columns(s=opaque).select(out=cast.struct.field("a")),
        [1, 3],
        {"A.u", "A.n"},
        validate_event,
        confidence="inferred",
    )


def test_cast_preserves_join_validity(validate_event: Any) -> None:
    left = source(k=[0, 1], v=[8, 9])
    right = source("B", k=[0], n=[5], m=[2]).select("k", s=pl.struct("n", "m"))
    q = left.join(right, on="k", how="left", maintain_order="left")
    for s in [pl.col("s"), pl.col("s").cast(pl.Struct({"m": pl.Int128}), strict=False)]:
        check(q.select(out=s.is_null()), [False, True], {"A.k", "B.k", "B.*"}, validate_event)

    null = pl.col("s").cast(pl.Struct({"m": pl.Null}), strict=False).struct.field("m")
    check(q.select(out=null.fill_null(pl.col("v"))), [8, 9], {"A.v"}, validate_event)


def test_opaque_struct_null_target(validate_event: Any) -> None:
    a = source(u=[1, 3], n=[3, 4], v=[8, 9])
    s = pl.struct(x="u", y="n").struct.rename_fields(["m", "n"])
    m = s.cast(pl.Struct({"m": pl.Null}), strict=False).struct.field("m")
    check(a.select(out=m.fill_null(pl.col("v"))), [8, 9], {"A.v"}, validate_event)
