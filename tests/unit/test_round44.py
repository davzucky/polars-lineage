from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


@pytest.mark.parametrize("flip", [False, True])
def test_padding_position_and_pairing(flip: bool, validate_event: Any) -> None:
    x, v = pl.col("x"), pl.col("v")
    left = source(x=[11, 13]).select(x, r=pl.int_range(2))
    right = source("B", keep=[True, True, flip]).filter("keep")
    padded = pl.concat([left, right], how="horizontal_extend")
    padding = {"B.*", "B.keep"}
    stable = {"A.x"}
    for query, before, after, refs in [
        (padded.select(out=(x + x.reverse()).sum()), 48, 26, stable | padding),
        (padded.select(out=(x * x.reverse()).sum()), 286, 169, stable | padding),
        (padded.select(out=(x * x.reverse()).count()), 2, 1, stable | padding | {"A.*"}),
        (padded.select(out=(x * x.reverse()).null_count()), 0, 2, stable | padding),
        (padded.select(out=(x + x.sort()).sum()), 48, 24, stable | padding),
        (padded.select(out=x.pow(x.reverse()).count()), 2, 1, stable | padding | {"A.*"}),
        (padded.select(out=(x + x).sum()), 48, 48, stable),
        (padded.select(out=x.shift(1).sum()), 11, 24, stable | padding),
        (padded.select(out=(x + x.shift(1)).sum()), 24, 24, stable),
        (padded.reverse().head(2).select(out=x.sum()), 24, 13, stable | padding),
        (padded.select(out=x.reverse().head(2).sum()), 24, 13, stable | padding),
        (padded.select(out=x.sort().sum()), 24, 24, stable),
        (padded.sort(x).select(out=x.sum()), 24, 24, stable),
        (padded.select(out=x.sort().first()), 11, None, stable | padding),
        (pl.concat([padded.select(x), left.select(x)]).select(out=x.sum()), 48, 48, stable),
        (padded.select(out=x.arg_min()), 0, 0, stable | padding),
        (padded.select(out=x.arg_max()), 1, 1, stable | padding),
        (padded.select(out=x.reverse().arg_max()), 0, 1, stable | padding),
        (padded.select(out=x.drop_nulls().len()), 2, 2, stable),
        (padded.drop_nulls("x").select(out=pl.len()), 2, 2, stable | {"A.*"}),
        (padded.drop_nulls().select(out=pl.len()), 2, 2, stable | padding | {"A.*"}),
        (padded.select(out=x.is_not_null().cast(pl.Int32).sum()), 2, 2, stable),
        (padded.select(v=x.is_not_null()).select(out=v.sum()), 2, 2, stable),
        (padded.select(out=x.fill_null(0).sum()), 24, 24, stable),
        (padded.select(out=x.fill_null(0).count()), 2, 3, padding),
        (padded.with_columns(v=x.fill_null(0)).select(out=v.min()), 11, 0, stable | padding),
        (padded.with_columns(v=x.is_not_null()).select(out=v.len()), 2, 3, padding),
    ]:
        check(query, [after if flip else before], refs, validate_event)


@pytest.mark.parametrize("values", [[], [None, None]])
@pytest.mark.parametrize("extra", [False, True])
def test_arg_reductions_keep_possible_tie_dependencies_on_in_memory_sources(
    values: list[int | None], extra: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    left = source(x=pl.Series(values, dtype=pl.Int64)).select(x, r=pl.int_range(len(values)))
    right = source("B", keep=[True, True, extra]).filter("keep")
    padded = pl.concat([left, right], how="horizontal_extend")
    for arg in [x.arg_min(), x.arg_max()]:
        check(padded.select(out=arg), [None], {"A.x", "B.*", "B.keep"}, validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_filtered_membership_and_partition_sort_prefix(flip: bool, validate_event: Any) -> None:
    x, w, k, b, n = map(pl.col, ["x", "w", "k", "b", "n"])
    frame = source(
        x=[0, 0, 1, 1, 1],
        w=[5, 4, 3, 2, 1] if flip else [1, 2, 3, 4, 5],
        b=[False, True, True, True, True],
    )
    check(
        frame.sort(w).head(2).filter(x == 1).select(out=pl.len()),
        [2 if flip else 0],
        {"A.*", "A.x", "A.w"},
        validate_event,
    )
    check(frame.filter(b.sort_by(w)).select(out=pl.len()), [4], {"A.*", "A.b"}, validate_event)
    win = frame.with_columns(k=x.sort_by(w)).with_columns(n=pl.len().over(k))
    check(win.sort(k, b).select(out=n.first()), [2], {"A.*", "A.x"}, validate_event)
    check(
        win.sort(b, k).select(out=n.first()),
        [3 if flip else 2],
        {"A.*", "A.x", "A.b", "A.w"},
        validate_event,
    )


@pytest.mark.parametrize("flip", [False, True])
def test_group_explode_counts_and_membership(flip: bool, validate_event: Any) -> None:
    g, x, r = map(pl.col, ["g", "x", "r"])
    frame = source(g=[0, 0 if flip else 1], x=[10, 20]).select(g, x, r=pl.int_range(2))
    for pack in [pl.concat_list, pl.concat_arr]:
        grouped = frame.group_by(g).agg(v=pack([r, r]))
        check(grouped.explode("v").explode("v").select(out=pl.len()), [4], set(), validate_event)
        check(grouped.select(out=pl.col("v").list.len().sum()), [2], set(), validate_event)
    extended = frame.group_by(g).agg(v=x.extend_constant(0, 1).implode())
    for q in [
        extended.explode("v").select(out=pl.len()),
        extended.select(out=pl.col("v").explode().len()),
    ]:
        check(q, [3 if flip else 4], {"A.g"}, validate_event, absent=set())
    grouped = frame.group_by(g, maintain_order=True).agg(x)
    for flat, values in [(grouped.explode("x"), x), (grouped, x.explode())]:
        check(flat.select(out=values.sum()), [30], {"A.x"}, validate_event)
        check(flat.select(out=values.count()), [2], {"A.x"}, validate_event)
        check(flat.select(out=values.first()), [10], {"A.g", "A.x"}, validate_event, absent=set())
    for groups in [grouped.filter(g == 0), grouped.sort(g).head(1)]:
        for query in [
            groups.explode("x").select(out=x.sum()),
            groups.select(out=x.explode().sum()),
        ]:
            check(query, [30 if flip else 10], {"A.g", "A.x"}, validate_event, absent=set())


@pytest.mark.parametrize("flip", [False, True])
def test_null_introducing_operators(flip: bool, validate_event: Any) -> None:
    x, idx = pl.col("x"), pl.col("idx")
    frame = source(
        x=[1, None if flip else 2], idx=pl.Series([0, None if flip else 1], dtype=pl.Int64)
    )
    divisor = x.is_not_null().cast(pl.Int64)
    for expr in [pl.lit(7, dtype=pl.Int64) // divisor, pl.lit(7, dtype=pl.Int64) % divisor]:
        check(
            frame.select(out=expr.null_count()), [int(flip)], {"A.x"}, validate_event, absent=set()
        )
    check(
        frame.select(out=(7 // (divisor + 1)).null_count()),
        [0],
        {"A.x"},
        validate_event,
        absent=set(),
    )
    check(frame.select(out=(divisor // 2).null_count()), [0], set(), validate_event)
    gathered = pl.struct(xs=pl.concat_list([x])).gather(idx)
    for q in [
        frame.select(out=gathered.struct.field("xs").null_count()),
        frame.select(s=gathered).unnest("s").select(out=pl.col("xs").null_count()),
    ]:
        check(q, [int(flip)], {"A.idx"}, validate_event, absent={"A.x"})


@pytest.mark.parametrize("flip", [False, True])
def test_null_count_keeps_dependencies_of_fallible_operations(
    flip: bool, validate_event: Any
) -> None:
    frame = source(
        i=[0, 3 if flip else 0],
        text=["12", "missing" if flip else "34"],
        date=["2026-01-01", "missing" if flip else "2026-01-02"],
    )
    i, text, date = map(pl.col, ["i", "text", "date"])
    for expr, fields in [
        (pl.concat_list([pl.lit(1)]).list.get(i, null_on_oob=True), {"A.i"}),
        (pl.concat_arr([pl.lit(1)]).arr.get(i, null_on_oob=True), {"A.i"}),
        (text.str.extract(r"(\d+)"), {"A.text"}),
        (text.cast(pl.Int64, strict=False), {"A.text"}),
        (date.str.strptime(pl.Date, "%Y-%m-%d", strict=False), {"A.date"}),
    ]:
        check(
            frame.select(out=expr.null_count()), [int(flip)], fields, validate_event, absent=set()
        )


@pytest.mark.parametrize("flip", [False, True])
def test_struct_and_explode_order_are_local(flip: bool, validate_event: Any) -> None:
    x, y, w = map(pl.col, ["x", "y", "w"])
    frame = source(x=[1, 2], y=[3, 4], w=[2, 1] if flip else [1, 2])
    xy = pl.struct(x, y.sort_by(w))
    unpacked = frame.select(s=pl.concat_list([xy, xy])).explode("s").unnest("s")
    check(unpacked.select(out=x.sum()), [6], {"A.x"}, validate_event)
    check(
        unpacked.select(out=(x * y).sum()),
        [20 if flip else 22],
        {"A.x", "A.y", "A.w"},
        validate_event,
    )
    check(
        unpacked.select(out=y.first()),
        [4 if flip else 3],
        {"A.y", "A.w"},
        validate_event,
        absent={"A.x"},
    )
    packed = frame.select(x=x.implode(), y=y.sort_by(w).implode()).explode("x", "y")
    check(packed.select(out=x.sum()), [3], {"A.*", "A.x"}, validate_event)
    check(
        packed.select(out=(x * y).sum()),
        [10 if flip else 11],
        {"A.x", "A.y", "A.w"},
        validate_event,
        absent=set(),
    )
    left = frame.select(s=pl.struct(x), r=pl.int_range(2))
    right = source("B", keep=[True, True, flip]).filter("keep")
    padded = pl.concat([left, right], how="horizontal_extend")
    reversed_x = pl.col("s").reverse().struct.field("x")
    check(padded.select(out=reversed_x.last()), [1], {"A.x"}, validate_event)
    check(
        padded.select(out=reversed_x.first()),
        [None if flip else 2],
        {"A.x", "B.*", "B.keep"},
        validate_event,
    )


def test_folded_zero_slices_and_ordinary_empty_union_arms(validate_event: Any) -> None:
    x = pl.col("x")
    zero = source(x=[1, 2], b=[True, False]).head(0)
    for query in [
        zero.rename({"x": "v"}).select(out=pl.len()),
        zero.filter("b").select(out=pl.len()),
        zero.group_by("b").agg(x.sum()).select(out=pl.len()),
        zero.select(out=x.sum()),
    ]:
        check(query, [0], set(), validate_event)
    big = source("B", x=[11], blob=["q" * 300_000]).select(x)
    union = pl.concat([zero.select(x), big])
    check(union.select(out=pl.len()), [1], {"B.*"}, validate_event)
    check(union.select(out=x.sum()), [11], {"B.x"}, validate_event)
    ordinary = pl.LazyFrame(schema={"x": pl.Int64}).lineage.add_source(name="Empty")
    check(pl.concat([ordinary, big]).select(out=x.sum()), [11], {"B.x", "Empty.x"}, validate_event)


def test_merge_sorted_fixed_height_presorts(validate_event: Any) -> None:
    x, k = pl.col("x"), pl.col("k")
    left = source(k=[4, 3], x=[11, 13]).select(k, x, r=pl.int_range(2)).sort(k)
    right = source("B", k=[2, 1], x=[21, 23]).select(k, x, r=pl.int_range(2)).sort(k)
    check(
        left.merge_sorted(right, "k").select(out=x.first()),
        [23],
        {"A.k", "B.k", "A.x", "B.x"},
        validate_event,
    )
