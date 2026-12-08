from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


@pytest.mark.parametrize("array", [False, True])
def test_container_validity(array: bool, validate_event: Any) -> None:
    a = source(i=[1, 0], p=[True, False], u=[4, 5], v=[8, 9])
    n = pl.lit(None, dtype=pl.Int64)
    concat = pl.concat_arr if array else pl.concat_list
    field = pl.concat_list(pl.struct(items=concat(n, n))).list.get("i", null_on_oob=True)
    items = field.struct.field("items")
    check(
        a.select(out=(items.arr if array else items.list).len()), [None, 2], {"A.i"}, validate_event
    )
    check(
        a.select(xs=items).explode("xs").select(out=pl.len()), [3], {"A.*", "A.i"}, validate_event
    )
    check(a.select(out=pl.struct(a=n, b=n).is_null()), [False], set(), validate_event)
    left = pl.when("p").then(concat("u"))
    right = pl.when("p").then(concat("v"))
    for x, y in [(left, "v"), ("u", right), (left, right)]:
        joined = concat(x, y)
        access = joined.arr if array else joined.list
        for expr, vals, refs in [
            (access.first(), [4, None], {"A.p", "A.u"}),
            (access.last(), [8, None], {"A.p", "A.v"}),
            (access.len(), [2, None], {"A.p"}),
            (joined.is_null(), [False, True], {"A.p"}),
        ]:
            check(a.select(out=expr), vals, refs, validate_event)


def test_nullable_gather(validate_event: Any) -> None:
    a = source(p=[True, False], q=[False, True], u=[4, 5], v=[8, 9])
    n = pl.lit(None, dtype=pl.Int64)
    xs = pl.when("p").then(pl.concat_list("u", "v"))
    for idx, vals, refs in [
        ([1], [[8], None], {"A.p", "A.v"}),
        ([-1], [[8], None], {"A.p", "A.v"}),
        ([3], [[None], None], {"A.p"}),
        (pl.concat_list(n), [[None], None], {"A.p"}),
        (pl.when("q").then(pl.concat_list(n)), [None, None], {"A.p", "A.q"}),
        (pl.lit(None, dtype=pl.List(pl.Int64)), [None, None], set()),
    ]:
        check(a.select(out=xs.list.gather(idx, null_on_oob=True)), vals, refs, validate_event)
    g = xs.list.gather([-1])
    for e in [g.list.first(), g.list.get(0)]:
        check(a.select(out=e), [8, None], {"A.p", "A.v"}, validate_event)
    check(a.select(out=g.list.len()), [1, None], {"A.p"}, validate_event)


@pytest.mark.parametrize("masked", [True, False])
def test_recursive_projection(masked: bool, validate_event: Any) -> None:
    a = source(u=[4, 5], v=[8, 9], p=[True, False])
    items = pl.concat_list(pl.struct(x=pl.concat_arr("u", "v")))
    outer = pl.concat_list(pl.struct(items=items))
    if masked:
        outer = pl.when("p").then(outer)
    inner = outer.list.gather([0]).list.first().struct.field("items")
    out = inner.list.last().struct.field("x").arr.first()
    check(
        a.select(out=out),
        [4, None if masked else 5],
        {"A.u", "A.p"} if masked else {"A.u"},
        validate_event,
    )


def test_struct_list_alternatives(validate_event: Any) -> None:
    a = source(u=[4, 5], v=[8, 9], w=[10, 11], p=[True, False])
    s = pl.struct(items=pl.concat_list("u", "v"))
    t = pl.struct(items=pl.concat_list("w", "v"))
    for expr, vals, refs in [
        (s.shift(), [None, 4], {"A.u"}),
        (pl.when("p").then(s), [4, None], {"A.p", "A.u"}),
        (pl.when("p").then(s).otherwise(t), [4, 11], {"A.p", "A.u", "A.w"}),
    ]:
        check(a.select(out=expr.struct.field("items").list.first()), vals, refs, validate_event)


@pytest.mark.parametrize("array", [False, True])
def test_nullable_concat_elements(array: bool, validate_event: Any) -> None:
    a = source(p=[True, False], v=[8, 9], w=[10, 11])
    n = pl.lit(None, dtype=pl.Int64)
    concat = pl.concat_arr if array else pl.concat_list
    dtype = pl.Array(pl.Int64, 1) if array else pl.List(pl.Int64)
    check(a.select(out=concat(pl.lit(None, dtype=dtype), "v")), [None, None], set(), validate_event)
    xs = concat(pl.when("p").then(concat(n)), "v")
    check(a.select(xs=xs).explode("xs").select(out=pl.len()), [3], {"A.*", "A.p"}, validate_event)
    access = xs.arr if array else xs.list
    check(a.select(out=access.first()), [None, None], set(), validate_event)
    check(
        a.select(out=access.get(1).fill_null(pl.col("w"))),
        [8, 11],
        {"A.p", "A.v", "A.w"},
        validate_event,
    )
