"""Nullable lexicographic keys, projected endpoints, and folded selector budgets."""

import math
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round56 import folded_join, serializer_calls

X, Y, Z, P, W = map(pl.col, ("x", "y", "z", "p", "w"))


@pytest.mark.parametrize("endpoint", ["first", "last"])
@pytest.mark.parametrize("nulls_last", [False, True])
@pytest.mark.parametrize("case", ["nullable", "otherwise", "projected", "deep"])
def test_conditional_rank(endpoint: str, nulls_last: bool, case: str, validate_event: Any) -> None:
    for keys in ([1, 2, 0], [2, 1, 0]):
        a = source(x=keys, y=[9, 3, 5], p=[True, True, False], z=[0, 0, 0])
        n = pl.when(P).then(pl.struct(X, Y))
        if case == "otherwise":
            n = n.otherwise(pl.struct(x=Z, y=Z))
        if case == "projected":
            a = a.with_columns(n=n)
            n = pl.col("n")
        s = pl.struct(n=n, z=Z)
        if case == "deep":
            s = pl.struct(m=s, z=Z)
        out = getattr(s.sort(nulls_last=nulls_last), endpoint)()
        if case == "deep":
            out = out.struct.field("m")
        q = a.select(out=out.struct.field("n").struct.field("y"))
        expected = (
            (0 if case == "otherwise" else None) if endpoint == "first" else [9, 3][keys.index(2)]
        )
        check(q, [expected], {"A.p", "A.x", "A.y"}, validate_event, absent=set())


def test_conditional_rank_float(validate_event: Any) -> None:
    for zs in ([2, 1], [1, 2]):
        a = source(x=[-0.0, 0.0], p=[True, True], z=zs)
        n = pl.when(P).then(pl.struct(X))
        q = a.select(out=pl.struct(n=n, z=Z).sort().last().struct.field("n").struct.field("x"))
        for flags in FLAGS:
            assert math.copysign(1, q.collect(optimizations=flags).item()) == [-1, 1][zs.index(2)]
        check(q, [0.0], {"A.x", "A.p", "A.z"}, validate_event)


@pytest.mark.parametrize("project", ["select", "with_columns"])
def test_projected_rank(project: str, validate_event: Any) -> None:
    a = source(x=[2, 1], y=[9, 3], z=[8, 7])
    f = getattr(a, project)(w=pl.struct(X, n=pl.struct(Y, Z)).sort())
    n = W.struct.field("n")
    for e, v, deps in [
        (W.struct.field("x"), 1, {"A.x"}),
        (n.struct.field("y"), 3, {"A.x", "A.y"}),
        (n.struct.field("z"), 7, {"A.x", "A.y", "A.z"}),
    ]:
        check(f.select(out=e.first()), [v], deps, validate_event)
    x = W.struct.field("x")
    z = n.struct.field("z")
    for changed in (f.filter(z > 7), f.sort(z, descending=True), f.slice(1)):
        q = changed.select(out=x.first())
        check(q, [2], {"A.x", "A.z"}, validate_event, absent=set())


@pytest.mark.parametrize("pred", [~(X < Y), ~((X < Y) | (X > Y))])
def test_negated_strict(pred: pl.Expr, validate_event: Any) -> None:
    a = source(x=[1, 2, 3], y=[None, 2, 4])
    for e in (X, Y):
        check(a.filter(pred).select(out=e.null_count()), [0], set(), validate_event)


@pytest.mark.parametrize("pred", [~((X < Y) & (Y < Z)), ~X.eq_missing(Z), ~X.ne_missing(Z)])
def test_negated_nullable(pred: pl.Expr, validate_event: Any) -> None:
    a = source(x=[2, None, 1], y=[1, 1, 2], z=[None, None, 3])
    q = a.filter(pred).select(out=Z.null_count())
    count = q.collect().item()
    assert count > 0
    check(q, [count], {"A.z"}, validate_event, absent=set())


def test_folded_selector_budget(validate_event: Any) -> None:
    a = pl.LazyFrame({"k": [1]})
    big = "z" * 300_000
    for f in (
        a.select(pl.exclude(big)),
        a.unique(subset=pl.exclude(big)),
        a.drop(big, strict=False),
        a.select(pl.selectors.by_name("k", big, require_all=False)),
    ):
        binary = "serialize_binary"
        for q, calls in (
            (folded_join(f, validate="m:1"), [binary]),
            # An untagged scan also needs shape recovery. This selector fits
            # the 2 MiB shape budget and exceeds the 256 KiB validation budget.
            (
                f.head(0).join(a, on="k", how="left", validate="m:1").select(out=pl.len()),
                [binary, "serialize_json", binary],
            ),
        ):
            for flags in FLAGS:
                assert q.collect(optimizations=flags).item() == 0
                assert serializer_calls(configure(q, flags), validate_event) == (calls, calls)


@pytest.mark.parametrize(
    "dtype", [pl.List(pl.Int64), pl.Array(pl.Int64, 1), pl.Struct({"a": pl.Int64})]
)
def test_negated_nested_arithmetic(dtype: Any, validate_event: Any) -> None:
    values = [{"a": 1}, {"a": 2}] if isinstance(dtype, pl.Struct) else [[1], [2]]
    a = source(x=pl.Series(values, dtype=dtype), y=[None, 1])
    e = X + Y
    q = a.filter(~(e == e)).select(out=Y.null_count())
    check(q, [0], {"A.y"}, validate_event, absent=set())
