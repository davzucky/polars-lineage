from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check

U, V, W, INDEX, P = map(pl.col, ["u", "v", "w", "i", "p"])
S = pl.struct(keep=U.fill_null(0), drop="n")
T = pl.struct(keep=V.fill_null(0), drop="n")
ELEMENT = pl.Struct({"keep": pl.Int64})


@pytest.mark.parametrize("array", [False, True])
def test_fixed_slots(array: bool, validate_event: Any) -> None:
    a = source(u=[4, None], v=[8, 9], n=[2, 1], w=[6, 7], i=[0, 2])
    xs = pl.concat_arr(S, T) if array else pl.concat_list(S, T)
    dtype = pl.Array(ELEMENT, 2) if array else pl.List(ELEMENT)
    a = a.with_columns(xs=xs.cast(dtype, strict=False))
    access = pl.col("xs").arr if array else pl.col("xs").list
    for item, values, refs in [
        (access.first(), [4, 0], {"A.u"}),
        (access.last(), [8, 9], {"A.v"}),
        (access.get(-2), [4, 0], {"A.u"}),
        (access.get(-1), [8, 9], {"A.v"}),
        (access.get(2, null_on_oob=True), [6, 7], {"A.w"}),
        (access.get(INDEX, null_on_oob=True), [4, 7], {"A.i", "A.u", "A.v", "A.w"}),
    ]:
        check(a.select(out=item.struct.field("keep").fill_null(W)), values, refs, validate_event)
    item = access.get(INDEX, null_on_oob=True)
    for expr, values in [
        (item.is_null(), [False, True]),
        (item.struct.field("keep").is_null(), [False, True]),
        (item.has_nulls(), [True]),
        (item.null_count(), [1]),
    ]:
        check(a.select(out=expr), values, {"A.i"}, validate_event)
    check(
        a.select(out=pl.col("xs").explode().struct.field("keep")),
        [4, 8, 0, 9],
        {"A.u", "A.v"},
        validate_event,
    )


def test_nullable_and_variable_lists(validate_event: Any) -> None:
    a = source(u=[4, None], n=[2, 1], w=[6, 7], p=[True, False], x=[[], [2]], y=[[3], []])
    for xs in [pl.when(P).then(pl.concat_list(S)), pl.concat_list(pl.when(P).then(S))]:
        first = xs.cast(pl.List(ELEMENT), strict=False).list.first()
        for expr in [first, first.struct.field("keep")]:
            check(
                a.select(out=expr.is_null()), [False, True], {"A.p"}, validate_event, absent={"A.n"}
            )
        check(
            a.select(out=first.struct.field("keep").fill_null(W)),
            [4, 7],
            {"A.p", "A.u", "A.w"},
            validate_event,
        )
    xs = pl.concat_list("x", "y")
    check(a.select(out=xs.list.first()), [3, 2], {"A.x", "A.y"}, validate_event)
    for item, values in [
        (pl.col("x").list.first(), [True, False]),
        (pl.col("x").list.get(1, null_on_oob=True), [True, True]),
    ]:
        check(a.select(out=item.is_null()), values, {"A.x"}, validate_event)
        check(
            a.select(out=item.fill_null(W)),
            [6, 7 if values[1] else 2],
            {"A.x", "A.w"},
            validate_event,
        )


def test_shifted_struct(validate_event: Any) -> None:
    a = source(u=[4, None], n=[2, 1], v=[8, 9], g=[0, 0], y=[0, 1])
    for s, values, refs in [
        (S.shift(), [[None], [{"keep": 4}]], {"A.u"}),
        (S.shift(0), [[{"keep": 4}], [{"keep": 0}]], {"A.u"}),
        (S.shift().over("g", order_by="y"), [[None], [{"keep": 4}]], {"A.*", "A.g", "A.y", "A.u"}),
        (
            S.shift(
                1,
                fill_value=pl.struct(
                    keep=pl.lit(9, dtype=pl.Int64), drop=pl.lit(1, dtype=pl.Int64)
                ),
            ),
            [[{"keep": 9}], [{"keep": 4}]],
            {"A.u", "A.*"},
        ),
    ]:
        check(
            a.select(out=pl.concat_list(s).cast(pl.List(ELEMENT), strict=False)),
            values,
            refs,
            validate_event,
        )


def test_gather_null_index_and_out_of_bounds(validate_event: Any) -> None:
    a = source(u=[4, 5], v=[8, 9], n=[2, 1], i=[[0], [2]])
    gathered = pl.concat_list(S, T).list.gather(INDEX, null_on_oob=True)
    item = gathered.list.first()
    check(a.select(out=item.is_null()), [False, True], {"A.i"}, validate_event)
    check(a.select(out=item.struct.field("keep")), [4, None], {"A.i", "A.u", "A.v"}, validate_event)


def test_singleton_and_array_to_list(validate_event: Any) -> None:
    a = source(u=[4, None], v=[8, 9], n=[2, 1])
    for xs in [pl.concat_list(S), pl.concat_arr(S, T)]:
        projected = a.select(xs=xs.cast(pl.List(ELEMENT), strict=False), v=V)
        check(
            projected.select(out=pl.col("xs").list.first().struct.field("keep").fill_null(V)),
            [4, 0],
            {"A.u"},
            validate_event,
        )
