"""Round 57 lineage soundness and precision regressions."""

import math
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round55 import MASK, G, V, X, Y
from test_round56 import folded_join, serializer_calls

Z = pl.col("z")


@pytest.mark.parametrize("endpoint", ["first", "last"])
@pytest.mark.parametrize("depth", [2, 3])
@pytest.mark.parametrize("extract_first", [False, True])
def test_nested_struct_integer_rank(
    endpoint: str, depth: int, extract_first: bool, validate_event: Any
) -> None:
    for keys in ([1, 2], [2, 1]):
        a = source(x=keys, y=[9, 3], z=[0, 0], t=[0, 0])
        inner = pl.struct(X, Y)
        tree = (
            pl.struct(n=inner, z=Z)
            if depth == 2
            else pl.struct(m=pl.struct(n=inner, z=Z), t=pl.col("t"))
        )
        expr = tree.sort()
        if not extract_first:
            expr = getattr(expr, endpoint)()
        for name in ["n", "y"] if depth == 2 else ["m", "n", "y"]:
            expr = expr.struct.field(name)
        if extract_first:
            expr = getattr(expr, endpoint)()
        row = keys.index(1 if endpoint == "first" else 2)
        check(a.select(out=expr), [[9, 3][row]], {"A.x", "A.y"}, validate_event)


@pytest.mark.parametrize("endpoint", ["first", "last"])
@pytest.mark.parametrize("depth", [2, 3])
@pytest.mark.parametrize("extract_first", [False, True])
def test_nested_struct_float_rank(
    endpoint: str, depth: int, extract_first: bool, validate_event: Any
) -> None:
    for keys in ([1, 2], [2, 1]):
        a = source(x=[-0.0, 0.0], y=[0, 0], z=keys, t=[0, 0])
        tree = (
            pl.struct(n=pl.struct(X, Y), z=Z)
            if depth == 2
            else pl.struct(m=pl.struct(n=pl.struct(X, Y), t=pl.col("t")), z=Z)
        )
        expr = tree.sort()
        if not extract_first:
            expr = getattr(expr, endpoint)()
        for name in ["n", "x"] if depth == 2 else ["m", "n", "x"]:
            expr = expr.struct.field(name)
        if extract_first:
            expr = getattr(expr, endpoint)()
        q = a.select(out=expr)
        row = keys.index(1 if endpoint == "first" else 2)
        for flags in FLAGS:
            assert math.copysign(1, q.collect(optimizations=flags).item()) == [-1, 1][row]
        deps = {"A.x", "A.y", "A.z"} | ({"A.t"} if depth == 3 else set())
        check(q, [0.0], deps, validate_event)


def test_nested_struct_field_dtype_and_outer_prefix(validate_event: Any) -> None:
    for ys, needed in [([9, 3], {"A.y"}), ([9.0, 3.0], {"A.x", "A.y", "A.z"})]:
        a = source(x=[2, 1], y=ys, z=[8, 7])
        sorted_struct = pl.struct(X, n=pl.struct(Y, Z)).sort()
        y = sorted_struct.struct.field("n").struct.field("y")
        check(a.select(out=y.sum()), [12], needed, validate_event)
        check(
            a.select(out=y.first()),
            [3],
            {"A.x", "A.y"} if isinstance(ys[0], int) else needed,
            validate_event,
        )
        check(a.select(out=sorted_struct.struct.field("x").first()), [1], {"A.x"}, validate_event)


@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        (pl.List(pl.Int64), [[1, 2], [3, 4]]),
        (pl.Array(pl.Int64, 2), [[1, 2], [3, 4]]),
        (pl.Struct({"a": pl.Int64}), [{"a": 1}, {"a": 2}]),
    ],
)
def test_nested_arithmetic_keeps_scalar_nulls(dtype: Any, values: Any, validate_event: Any) -> None:
    e = X + Y
    for ys, count in [([0, 0], 0), ([None, 0], 1)]:
        a = source(x=pl.Series(values, dtype=dtype), y=ys)
        check(
            a.filter(e == e).select(out=Y.null_count()),
            [count],
            {"A.y"},
            validate_event,
            absent=set(),
        )


def test_filter_disjunction_requires_both_branches_to_reject_nulls(validate_event: Any) -> None:
    a = source(x=[None, 1, None], y=[None, 2, 3], p=[True, False, False])
    check(a.filter((X < Y) | (X > Y)).select(out=Y.null_count()), [0], set(), validate_event)
    for pred, count in [((X < Y) | pl.col("p"), 1), ((X < Y) | X.eq_missing(Y), 1)]:
        check(
            a.filter(pred).select(out=Y.null_count()),
            [count],
            {"A.y"},
            validate_event,
            absent=set(),
        )


def test_mask_identity_across_projections_and_row_changes(validate_event: Any) -> None:
    a = source(x=[2, 2, 6], y=[1, 2, 3], z=[3, 2, 1], g=[0, 0, 0])
    v = a.with_columns(v=V)
    out = (pl.col("v") + pl.col("w")).count()
    for q in [v.with_columns(w=V.abs()), v.select("*", w=V.abs())]:
        check(q.select(out=out), [2], MASK, validate_event)
    for q, count, deps in [
        (v.filter(Y > 1), 1, {"A.y"}),
        (v.slice(1), 1, {"A.y"}),
        (v.sort(Z), 2, {"A.y", "A.z"}),
        (v.with_columns(y=Z), 1, {"A.y", "A.z"}),
    ]:
        check(
            q.with_columns(w=V.abs()).select(out=out), [count], deps, validate_event, absent=set()
        )

    tied = source(x=[2, 2, 6], y=[1, 1, 1], z=[3, 2, 1], g=[0, 0, 0]).with_columns(v=V)
    for descending, count in [(True, 2), (False, 1)]:
        q = tied.sort(Z, descending=descending).with_columns(w=V.abs()).select(out=out)
        check(q, [count], {"A.y", "A.z"}, validate_event, absent=set())


@pytest.mark.parametrize("nulls_last", [False, True])
def test_secondary_sort_key_preserves_null_contiguity(
    nulls_last: bool, validate_event: Any
) -> None:
    a = source(x=[2, 2, 6], y=[1, 2, 3], z=[3, 2, 1], g=[0, 0, 0])
    e = V.sort_by(V, Z, nulls_last=nulls_last)
    check(a.select(out=e.get(0).count()), [int(nulls_last)], MASK, validate_event)
    e = V.sort_by(Z, V, nulls_last=nulls_last)
    check(
        a.select(out=e.get(0).count()),
        [1],
        MASK | {"A.x", "A.y", "A.z"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("size", [0, 3])
def test_projected_distinct_endpoints(size: int, validate_event: Any) -> None:
    ints = pl.Series([7] * size, dtype=pl.Int64)
    a = source(x=ints, g=ints, z=ints)
    f = X.is_first_distinct().over(G)
    w = pl.col("w")
    for e, out in [(f.head(2).cast(pl.Float32), w.first()), (f.cast(pl.Float16).head(1), w.last())]:
        check(a.select(w=e).select(out=out), [1 if size else None], {"A.*"}, validate_event)
    check(
        a.with_columns(w=f.cast(pl.Float16)).select(out=w.first()),
        [1 if size else None],
        {"A.*"},
        validate_event,
    )
    check(
        a.select(w=f.head(0).cast(pl.Float32)).select(out=w.first()), [None], set(), validate_event
    )

    if size:
        q = a.with_columns(w=f.head(1).cast(pl.Float16)).select(out=w.last())
        check(q, [1], {"A.*"}, validate_event)


def test_projected_distinct_endpoint_controls(validate_event: Any) -> None:
    a = source(x=[7, 7, 7], g=[0, 0, 0], z=[3, 2, 1])
    f = X.is_first_distinct().over(G)
    w = pl.col("w")
    q = a.select(w=f.head(2).cast(pl.Float32))
    check(q.select(out=w.last()), [0], {"A.x", "A.g"}, validate_event, absent=set())
    ordered = X.is_first_distinct().over(G, order_by=Z).head(1).cast(pl.Float32)
    check(
        a.select(w=ordered).select(out=w.first()),
        [0],
        {"A.x", "A.g", "A.z"},
        validate_event,
        absent=set(),
    )
    q = a.with_columns(w=f.cast(pl.Float32))
    for frame in (q.filter(Z < 3), q.sort(Z), q.slice(1)):
        check(frame.select(out=w.first()), [0], {"A.x", "A.g"}, validate_event, absent=set())


def test_serializer_preflight_charges_join_and_function_metadata(validate_event: Any) -> None:
    a = pl.LazyFrame({"k": [1]})
    big = "\x01" * 50_000
    q = (
        a.head(0)
        .lineage.add_source(name="A")
        .join(source("B", k=[1]), on="k", how="left", validate="m:1", suffix=big)
        .select(out=pl.len())
    )
    renamed = a.with_columns(tmp=pl.struct("k").struct.rename_fields([big])).select("k")
    renamed_column = pl.LazyFrame({"k": [1], "unused": [0]}).rename({"unused": big}).select("k")
    for frame in [q, folded_join(renamed, validate="m:1"), folded_join(renamed_column)]:
        for flags in FLAGS:
            assert frame.collect(optimizations=flags).item() == 0
            assert serializer_calls(configure(frame, flags), validate_event) == ([], [])


def test_small_extension_allows_join_validation(validate_event: Any) -> None:
    ext = pl.Series([1], dtype=pl.Int8).ext.to(pl.Extension("tiny", pl.Int8, "small"))
    for values in (ext, ext.implode()):
        q = folded_join(pl.LazyFrame({"k": [1], "e": values}), validate="m:1")
        check(q, [0], {"A.*"}, validate_event)

    dtype = pl.List(pl.Extension("ext", pl.Int8, "v" * 300_000))
    q = folded_join(pl.LazyFrame(schema={"k": pl.Int64, "e": dtype}), validate="m:1")
    for flags in FLAGS:
        assert q.collect(optimizations=flags).item() == 0
        assert serializer_calls(configure(q, flags), validate_event) == ([], [])
