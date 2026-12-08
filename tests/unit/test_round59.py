"""Round 59 selector budgets, struct endpoints, and filter truth tables."""

import operator
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round56 import folded_join, serializer_calls

X, Y, Z, P, W = map(pl.col, ("x", "y", "z", "p", "w"))


def test_selector_budget(validate_event: Any) -> None:
    a = pl.LazyFrame({"k": [1]})
    sel = pl.exclude("z" * 300_000)
    for frame in [
        a.sort(sel),
        a.group_by(sel).agg(),
        a.drop_nulls(sel),
        a.with_columns(sel),
        a.filter(sel > 0),
        a.unique(subset=sel),
        a.select(sel),
    ]:
        for q in (
            folded_join(frame, validate="m:1"),
            a.head(0)
            .lineage.add_source(name="A")
            .join(frame, on="k", how="left", validate="m:1")
            .select(out=pl.len()),
        ):
            for flag in FLAGS:
                calls = serializer_calls(configure(q, flag), validate_event)
                assert calls == (["serialize_binary"], ["serialize_binary"])
    q = a.select(pl.exclude("z" * 3_000_000)).head(0).select(out=pl.len())
    for flag in FLAGS:
        assert serializer_calls(configure(q, flag), validate_event) == (
            ["serialize_binary"],
            ["serialize_binary"],
        )
    check(q, [0], {"dataframe_2.*"}, validate_event, confidence="inferred")
    for small in (a.select("k"), a.sort("k"), a.group_by("k").agg(), a.drop_nulls("k")):
        check(folded_join(small, validate="m:1"), [0], {"A.*"}, validate_event)


@pytest.mark.parametrize("wrap", ["otherwise", "multi", "coalesce", "fill_null"])
def test_conditional_fields(wrap: str, validate_event: Any) -> None:
    a = source(x=[1, 2], y=[11, 12], u=[1, 2], v=[13, 14], p=[True, False], z=[2, 1])
    n = pl.when(P).then(pl.struct(X, Y))
    other = pl.struct(x="u", y="v")
    deps = {"A.p", "A.x", "A.u"}
    if wrap == "multi":
        n = n.when(Z == 1).then(other).otherwise(pl.struct(X, Y))
        deps.add("A.z")
    elif wrap == "otherwise":
        n = n.otherwise(other)
    elif wrap == "coalesce":
        n = pl.coalesce(n, other)
    else:
        n = n.fill_null(other)

    def field(k: str) -> pl.Expr:
        return pl.struct(n=n, z=Z).sort().last().struct.field("n").struct.field(k)

    check(a.select(out=field("x")), [2], deps, validate_event)
    check(a.select(out=field("y")), [14], deps | {"A.y", "A.v"}, validate_event)
    check(
        a.with_columns(pl.col("u").cast(pl.Float64)).select(out=field("x")),
        [2.0],
        deps | {"A.y", "A.v", "A.z"},
        validate_event,
        confidence="exact" if wrap in {"otherwise", "multi"} else "inferred",
    )


@pytest.mark.parametrize("unnest", [False, True])
def test_split_endpoint(unnest: bool, validate_event: Any) -> None:
    a = source(x=[2, 1], y=[9, 3], z=[8, 7], cond=[True, False])
    for frame, floating in [(a, False), (a.with_columns(X.cast(pl.Float64)), True)]:
        f = frame.with_columns(w=pl.struct(X, n=pl.struct(Y, Z)).sort())
        if unnest:
            f = f.select("w", "cond").unnest("w")
            x, n = X, pl.col("n")
        else:
            x, n = W.struct.field("x"), W.struct.field("n")
        for e, val, deps in [
            (x, 1, {"A.x", "A.y", "A.z"} if floating else {"A.x"}),
            (n.struct.field("y"), 3, {"A.x", "A.y"}),
            (n.struct.field("z"), 7, {"A.x", "A.y", "A.z"}),
        ]:
            v = f.select(v=e, cond="cond")
            check(v.select(out=pl.col("v").first()), [val], deps, validate_event)
        v = f.select(v=x, cond="cond")
        check(
            v.filter("cond").select(out=pl.col("v").first()),
            [1],
            {"A.x", "A.y", "A.z", "A.cond"},
            validate_event,
            absent=set(),
        )
        check(v.select(out=pl.col("v").get(1)), [2], {"A.x", "A.y", "A.z"}, validate_event)
        if not floating:
            check(v.select(out=pl.col("v").sum()), [3], {"A.x"}, validate_event)


@pytest.mark.parametrize(
    "dtype,inner",
    [
        (pl.List(pl.Int64), [None, 1]),
        (pl.Array(pl.Int64, 2), [None, 1]),
        (pl.Struct({"s": pl.Int64}), {"s": None}),
    ],
)
def test_nested_comparison(dtype: Any, inner: Any, validate_event: Any) -> None:
    a = source(
        x=pl.Series([None, inner, None, inner], dtype=dtype),
        y=pl.Series([inner, None, None, inner], dtype=dtype),
    )
    for op in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
        p = op(X, Y)
        try:
            values = a.select(p).collect().to_series().to_list()
        except pl.exceptions.InvalidOperationError:
            assert op in (operator.lt, operator.le, operator.gt, operator.ge)
            continue
        assert values[:3] == [None] * 3
        for pred in [p, ~p]:
            for col in (X, Y):
                check(a.filter(pred).select(out=col.null_count()), [0], set(), validate_event)


def test_xor_and_null_checks(validate_event: Any) -> None:
    a = source(x=[1, None, 2], y=[1, None, 1], z=[None, 1, 1])
    for p in [~~Y.is_not_null(), ~~~Y.is_null(), ~((X < Y) ^ (X > Y)), (X < Y) ^ Z.is_not_null()]:
        check(a.filter(p).select(out=Y.null_count()), [0], set(), validate_event)
    for p in [Y.is_not_null() ^ Z.is_not_null(), ~(Y.is_not_null() ^ Z.is_null())]:
        check(
            a.filter(p).select(out=Y.null_count()),
            [1],
            {"A.y", "A.z"},
            validate_event,
            absent=set(),
        )
    mixed = source(x=[0, 2], y=[1, 1], z=[None, 1]).filter((X < Y) ^ Z.is_not_null())
    for col in [X, Y]:
        check(mixed.select(out=col.null_count()), [0], set(), validate_event)
    check(mixed.select(out=Z.null_count()), [1], {"A.z"}, validate_event, absent=set())
    for val in [True, False]:
        null = pl.lit(None, dtype=pl.Boolean)
        assert pl.select(null ^ val, (pl.lit(val) ^ null).alias("right")).row(0) == (None, None)


def test_struct_scalar_coercion_preserves_inner_null(validate_event: Any) -> None:
    a = source(
        x=pl.Series([{"k": None}, {"k": 1}, None], dtype=pl.Struct({"k": pl.Int64})),
        y=[None, 1, None],
    )
    check(
        a.filter(X == pl.struct(k=Y)).select(out=Y.null_count()),
        [1],
        {"A.y"},
        validate_event,
        absent=set(),
    )


def test_split_substruct_endpoint(validate_event: Any) -> None:
    a = source(x=[2, 1], y=[9, 3], z=[8, 7], t=[2, 1])
    s = pl.struct(X, n=pl.struct(Y, Z), t="t").sort()
    f = a.select(w=s).select(v=W.struct.field("n"))
    check(
        f.select(out=pl.col("v").first()),
        [{"y": 3, "z": 7}],
        {"A.x", "A.y", "A.z"},
        validate_event,
        absent={"A.t"},
    )


def test_compact_shape_skips_join_predicate_payload(validate_event: Any) -> None:
    from random import Random

    dead = source(x=[1], v=[b""]).head(0)
    for size in [4, 700_000]:
        b = source("B", x=[2], v=[Random(59).randbytes(size)])
        c = source("C", k=[1])
        live = b.join_where(c, (X > pl.col("k")).fill_null(False)).select("x", "v")
        check(
            pl.concat([dead, live]).select(out=X.sum()), [2], {"B.x", "C.*", "C.k"}, validate_event
        )


def test_list_broadcast_keeps_null_scalar(validate_event: Any) -> None:
    a = source(x=[[1, 2], [3, 4]], y=[None, 0])
    e = X + Y
    for pred in (e == e, ~(e != e)):
        check(a.filter(pred).select(out=Y.null_count()), [1], {"A.y"}, validate_event, absent=set())
