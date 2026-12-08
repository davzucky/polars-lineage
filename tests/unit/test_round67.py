from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


@pytest.mark.parametrize("nested", [False, True])
def test_selected_list_shape(nested: bool, validate_event: Any) -> None:
    a = source(u=[4, 5], v=[8, 9], i=[1, 0], p=[True, False])
    struct = pl.struct(items=pl.concat_list("u", "v"))
    if nested:
        struct = pl.struct(outer=struct)
    one = pl.concat_list(struct)
    for item, lengths, refs in [
        (one.list.get("i", null_on_oob=True), [None, 2], {"A.i"}),
        (pl.when("p").then(one).list.first(), [2, None], {"A.p"}),
        (struct.shift(pl.col("i").first()), [None, 2], {"A.*", "A.i"}),
        (struct.shift(), [None, 2], {"A.*"}),
    ]:
        if nested:
            item = item.struct.field("outer")
        xs = item.struct.field("items")
        check(a.select(out=xs.list.len()), lengths, refs, validate_event)
        check(
            a.select(xs=xs).explode("xs").select(out=pl.len()), [3], refs | {"A.*"}, validate_event
        )


def test_collection_slots(validate_event: Any) -> None:
    a = source(u=[4, 5], v=[8, 9], p=[True, False], i=[[0], [1]], x=[[], [3]], y=[[2], []])
    xs = pl.concat_list("u", "v")
    left, right = pl.concat_list("u"), pl.concat_list("v")
    for width in (33, 64):
        check(
            a.select(out=pl.concat_list(["u"] + ["v"] * (width - 1)).list.first()),
            [4, 5],
            {"A.u"},
            validate_event,
        )
    for expr, vals, refs in [
        (pl.concat_list(left, right).list.first(), [4, 5], {"A.u"}),
        (pl.concat_list("x", "y").list.first(), [2, 3], {"A.x", "A.y"}),
        (pl.concat_list(pl.concat_arr("u", "v")).list.first(), [[4, 8], [5, 9]], {"A.u", "A.v"}),
        (xs.list.gather(pl.lit(None, dtype=pl.List(pl.Int64))), [None, None], set()),
        (xs.list.gather(pl.lit([], dtype=pl.List(pl.Int64))), [[], []], set()),
        (pl.concat_list(pl.concat_arr("u", "v")).list.first().arr.first(), [4, 5], {"A.u"}),
        (xs.list.gather([1]), [[8], [9]], {"A.v"}),
        (xs.list.gather(pl.lit([1, None])).list.first(), [8, 9], {"A.v"}),
        (xs.list.gather([0, -1]).list.last(), [8, 9], {"A.v"}),
        (xs.list.gather([3], null_on_oob=True), [[None], [None]], set()),
        (xs.list.gather(pl.lit([None], dtype=pl.List(pl.Int64))), [[None], [None]], set()),
        (xs.list.gather([1, None]).list.len(), [2, 2], set()),
        (xs.list.gather("i"), [[4], [9]], {"A.i", "A.u", "A.v"}),
        (pl.when("p").then(xs).list.gather([1]), [[8], None], {"A.p", "A.u", "A.v"}),
        (pl.concat_list("x", "y").list.gather([0]), [[2], [3]], {"A.x", "A.y"}),
    ]:
        check(a.select(out=expr), vals, refs, validate_event)
    check(
        a.select(out=pl.concat_list(pl.when("p").then(left), right).list.first()),
        [4, None],
        {"A.p", "A.u"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("array", [False, True])
@pytest.mark.parametrize("null_on_oob", [False, True])
def test_null_get_index(array: bool, null_on_oob: bool, validate_event: Any) -> None:
    a = source(u=[4, 5], v=[8, 9], i=[None, 0], w=[10, 11])
    access = pl.concat_arr("u", "v").arr if array else pl.concat_list("u", "v").list
    for index in (
        pl.lit(None),
        pl.lit(None, dtype=pl.Int64),
        pl.col("u").cast(pl.Null, strict=False),
    ):
        out = access.get(index, null_on_oob=null_on_oob)
        check(a.select(out=out), [None, None], set(), validate_event)
        check(a.select(out=out.fill_null(pl.col("w"))), [10, 11], {"A.w"}, validate_event)
    check(
        a.select(out=access.get("i", null_on_oob=null_on_oob)),
        [None, 5],
        {"A.i", "A.u", "A.v"},
        validate_event,
    )
