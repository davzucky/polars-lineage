from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


def test_imploded_nulls_preserve_collection_shape(validate_event: Any) -> None:
    frame = source(u=[1, 2], v=[8, 9], p=[True, False])
    indices = pl.col("u").cast(pl.Null, strict=False).cast(pl.Int64).implode()
    xs = pl.when("p").then(pl.concat_list("u", "v"))
    result = xs.list.gather(indices, null_on_oob=True)
    for expr, values, refs in [
        (result, [[None, None], None], {"A.*", "A.p"}),
        (result.list.len(), [2, None], {"A.*", "A.p"}),
        (pl.concat_list(indices, "v").list.last(), [8, 9], {"A.v"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)


@pytest.mark.parametrize("array", [False, True])
def test_conditional_fixed_slots(array: bool, validate_event: Any) -> None:
    frame = source(u=[4, 5], v=[8, 9], w=[10, 11], p=[True, False])
    cat = pl.concat_arr if array else pl.concat_list
    v = pl.col("v")
    for a, b, values, refs in [
        (v, v, [8, 9], {"A.v"}),
        (v + 1, v + 1, [9, 10], {"A.v"}),
        (pl.lit(3, dtype=pl.Int64), pl.lit(3, dtype=pl.Int64), [3, 3], set()),
        (v + 1, v + 2, [9, 11], {"A.v", "A.p"}),
    ]:
        expr = pl.when("p").then(cat("u", a)).otherwise(cat("w", b))
        ns = expr.arr if array else expr.list
        check(frame.select(out=ns.last()), values, refs, validate_event)
        check(frame.select(out=ns.len()), [2, 2], set(), validate_event)


def test_length_controls_and_fallback_slots(validate_event: Any) -> None:
    frame = source(p=[True, False], q=[True, False], u=[4, 5], v=[8, 9], w=[10, 11], i=[0, 1])
    xs = pl.concat_list("u", "v")
    masked = pl.when("p").then(xs)
    fallback = pl.concat_list("w", "i")
    nullable = pl.when("q").then(fallback)
    for expr, values, refs in [
        (masked.fill_null(fallback).list.len(), [2, 2], set()),
        (masked.fill_null(fallback).list.first(), [4, 11], {"A.p", "A.u", "A.w"}),
        (masked.fill_null(nullable).list.len(), [2, None], {"A.p", "A.q"}),
        (masked.otherwise(pl.concat_list("w")).list.len(), [2, 1], {"A.p"}),
        (masked.fill_null(pl.concat_list("w")).list.len(), [2, 1], {"A.p"}),
        (masked.otherwise(nullable).list.len(), [2, None], {"A.p", "A.q"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)
    empty = pl.lit([], dtype=pl.List(pl.Int64))
    for expr, values, refs in [
        (pl.concat_list(empty, xs).list.last(), [8, 9], {"A.v"}),
        (pl.concat_list(empty, empty).list.len(), [0], set()),
        (empty.list.len(), [0], set()),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)


@pytest.mark.parametrize("allow_oob", [False, True])
def test_mixed_gather(allow_oob: bool, validate_event: Any) -> None:
    frame = source(u=[4, 5], v=[8, 9], i=[0, 1], p=[True, False])
    xs = pl.when("p").then(pl.concat_list("u", "v"))
    for index, first, refs in [(-1, 8, {"A.v", "A.p"}), (None, None, set()), (3, None, set())]:
        indices = pl.concat_list(pl.lit(index, dtype=pl.Int64), "i")
        gathered = xs.list.gather(indices, null_on_oob=allow_oob)
        query = frame.select(out=gathered.list.first())
        if index == 3 and not allow_oob:
            with pytest.raises(pl.exceptions.OutOfBoundsError):
                query.collect()
            continue
        check(query, [first, None], refs, validate_event)
        check(
            frame.select(out=gathered.list.last()),
            [4, None],
            {"A.i", "A.p", "A.u", "A.v"},
            validate_event,
        )


@pytest.mark.parametrize("op", ["agg", "eval"])
def test_fixed_list_body(op: str, validate_event: Any) -> None:
    frame = source(u=[4, 5], v=[8, 9], p=[True, False])
    xs = pl.concat_list("u", "v")
    nested = pl.concat_list(pl.when("p").then(pl.concat_arr("u", "v")))
    e = pl.element()
    for expr, values, refs in [
        (getattr(xs.list, op)(e).list.first(), [4, 5], {"A.u"}),
        (getattr(xs.list, op)(e.reverse()).list.first(), [8, 9], {"A.v"}),
        (getattr(nested.list, op)(e.arr.last()), [[8], [None]], {"A.p", "A.v"}),
        (getattr(xs.list, op)(pl.concat_list(e, 8)).list.last(), [[8, 8], [9, 8]], {"A.v"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)
    projected = frame.select(xs=nested)
    items = pl.col("xs")
    check(
        projected.select(out=getattr(items.list, op)(e.arr.last())),
        [[8], [None]],
        {"A.v", "A.p"},
        validate_event,
    )
    check(
        frame.select(xs=xs).select(out=items.list.reverse().list.first()),
        [8, 9],
        {"A.v"},
        validate_event,
    )
    check(
        frame.select(xs=nested).explode("xs").select(out=pl.col("xs").arr.first()),
        [4, None],
        {"A.u", "A.p"},
        validate_event,
    )
    check(
        frame.select(out=getattr(xs.list, op)(e.sort()).list.first()),
        [4, 5],
        {"A.u", "A.v"},
        validate_event,
        confidence="inferred",
    )


def test_ambiguous_list_display_keeps_all_possible_columns(validate_event: Any) -> None:
    frame = source(x=[1], a=[2], b=[3], **{'a"), col("b': [4]})
    expr = pl.concat_list("x", "a", "b").list.agg(pl.element().last())
    check(frame.select(out=expr), [3], {"A.b"}, validate_event, confidence="inferred", absent=set())


def test_out_of_bounds_array_projection_uses_fallback(validate_event: Any) -> None:
    frame = source(u=[1], v=[2])
    nested = pl.concat_list(pl.concat_arr("u", "v"))
    expr = nested.list.eval(pl.element().arr.get(5, null_on_oob=True))
    check(
        frame.select(out=expr), [[None]], set(), validate_event, confidence="inferred", absent=set()
    )
