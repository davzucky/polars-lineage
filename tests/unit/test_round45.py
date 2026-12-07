import math
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check

X, Y, G, W, V = map(pl.col, ["x", "y", "g", "w", "v"])
PAD = {"B.*", "B.keep"}


@pytest.mark.parametrize("extra", [False, True])
def test_padding_after_sort_shift_and_zero_fill(extra: bool, validate_event: Any) -> None:
    left = source(x=[11, 13]).select(X, r=pl.int_range(2))
    right = source("B", keep=[True, True, extra]).filter("keep")
    p = pl.concat([left, right], how="horizontal_extend")
    trailing, leading = X.sort(nulls_last=True), X.sort()
    zero = X.fill_null(0)
    for query, expected, refs in [
        (p.select(out=(trailing + leading).sum()), 24 if extra else 48, PAD),
        (p.select(x=trailing, y=leading).select(out=(X + Y).sum()), 24 if extra else 48, PAD),
        (p.select(out=trailing.arg_max()), 1, PAD),
        (p.select(out=trailing.arg_min()), 0, PAD),
        (p.select(out=trailing.head(2).sum()), 24, set()),
        (p.select(out=trailing.tail(2).sum()), 13 if extra else 24, PAD),
        (p.sort("x", nulls_last=True).head(2).select(out=X.sum()), 24, set()),
        (p.select(out=leading.shift(1).sum()), 11, set()),
        (p.select(out=leading.shift(-1).sum()), 24 if extra else 13, PAD),
        (p.with_columns(y=X.shift(1)).select(out=(X + Y).sum()), 24, set()),
        (p.select(out=(X + X.shift(-1)).sum()), 24, set()),
        (p.select(out=(X.reverse() + X.reverse().shift(-1)).sum()), 24, set()),
        (p.select(out=X.shift(1).sum()), 24 if extra else 11, PAD),
        (p.select(out=X.shift(-1).sum()), 13, set()),
        (p.select(out=(-zero).sum()), -24, set()),
        (p.select(out=zero.abs().sum()), 24, set()),
        (p.select(out=(zero * 2).sum()), 48, set()),
        (p.with_columns(y=zero.cast(pl.Int32)).select(out=(Y * X).sum()), 290, set()),
        (p.select(out=(zero + 1).sum()), 27 if extra else 26, PAD),
        (p.select(out=(zero.sort() * X).sum()), 143 if extra else 290, PAD),
    ]:
        check(query, [expected], refs | {"A.x"}, validate_event)
    for z in [zero, zero.cast(pl.Int64)]:
        check(p.select(out=z.is_not_null().sum()), [2 + extra], PAD, validate_event, absent=set())
        check(p.select(out=z.is_null().sum()), [0], set(), validate_event)
    check(p.select(out=X.drop_nulls().null_count()), [0], set(), validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_group_collection_length_membership_and_order(flip: bool, validate_event: Any) -> None:
    a = source(g=[0, 0, 1] if flip else [0, 1, 0], x=[10, 20, 30], w=[2, 1, 3]).select(
        G, X, W, r=pl.int_range(3)
    )
    grouped = a.group_by(G, maintain_order=True).agg(X)
    for flat in [grouped.explode("x"), grouped.select(X.explode())]:
        check(flat.select(out=X.count()), [3], {"A.x"}, validate_event)
        check(flat.select(out=X.sum()), [60], {"A.x"}, validate_event)
        for indexed in [flat.with_row_index("i"), flat.with_columns(i=pl.int_range(pl.len()))]:
            check(
                indexed.select(out=(pl.col("i") * X).sum()),
                [80 if flip else 70],
                {"A.g", "A.x"},
                validate_event,
            )
    for expr in [X.reverse(), X.sort(), X.sort_by(W)]:
        flat = a.group_by(G, maintain_order=True).agg(v=expr).explode("v")
        check(flat.select(out=pl.len()), [3], set(), validate_event)
        check(flat.select(out=V.sum()), [60], {"A.x"}, validate_event)
        check(flat.select(out=V.count()), [3], {"A.x"}, validate_event)
    for expr in [X.shift(), X.rank(), X.cum_sum(), X.diff(), X.forward_fill(), X.backward_fill()]:
        flat = a.group_by(G, maintain_order=True).agg(v=expr).explode("v")
        check(flat.select(out=pl.len()), [3], set(), validate_event)
        check(
            flat.select(out=V.sum()),
            flat.select(V.sum()).collect()["v"].to_list(),
            {"A.g", "A.x"},
            validate_event,
            absent=set(),
        )
    for expr, length, total in [(X.filter(X > 20), 1, 30), (X.drop_nulls(), 3, 60)]:
        groups = a.group_by(G, maintain_order=True).agg(v=expr)
        for flat in [
            groups.explode("v", empty_as_null=False),
            groups.select(V.explode(empty_as_null=False)),
        ]:
            for output, expected in [(pl.len(), length), (V.sum(), total), (V.count(), length)]:
                check(flat.select(out=output), [expected], {"A.x"}, validate_event)
    empty = source(g=[0, 0, 0] if flip else [0, 1, 0], x=[10, 20, 30])
    groups = empty.group_by(G, maintain_order=True).agg(v=X.filter(X > 20))
    for flat in [
        groups.explode("v", empty_as_null=True),
        groups.select(V.explode(empty_as_null=True)),
    ]:
        for output, expected in [(pl.len(), 1 if flip else 2), (V.sum(), 30), (V.count(), 1)]:
            check(
                flat.select(out=output),
                [expected],
                {"A.g", "A.x"},
                validate_event,
                absent=set(),
            )
    dependent = a.group_by(G, maintain_order=True).agg(v=X.filter(X > X.mean()))
    for output, expected in [(pl.len(), 1), (V.sum(), 20 if flip else 30), (V.count(), 1)]:
        check(
            dependent.explode("v", empty_as_null=False).select(out=output),
            [expected],
            {"A.g", "A.x"},
            validate_event,
            absent=set(),
        )


@pytest.mark.parametrize("flip", [False, True])
def test_different_within_group_permutations_observe_membership(
    flip: bool, validate_event: Any
) -> None:
    a = source(g=[0, 1, 0] if flip else [0, 0, 1], x=[30, 10, 20], y=[1, 4, 2])
    flat = a.group_by(G, maintain_order=True).agg(x=X.sort(), y=Y).explode("x", "y")
    check(
        flat.select(out=(X * Y).sum()),
        [120 if flip else 170],
        {"A.g", "A.x", "A.y"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("flip", [False, True])
def test_struct_members_and_exploded_alias_alignment(flip: bool, validate_event: Any) -> None:
    a = source(x=[1, 2], y=[3, 4], w=[2, 1] if flip else [1, 2])
    s = pl.struct(X, Y.sort_by(W))
    for packed, copies in [
        (pl.concat_list([s, s]), 2),
        (pl.concat_arr([s, s]), 2),
        (s.implode(), 1),
    ]:
        flat = a.select(s=packed).explode("s")
        field = pl.col("s").struct.field
        check(
            flat.select(out=(field("x") * field("y")).sum()),
            [(10 if flip else 11) * copies],
            {"A.w", "A.x", "A.y"},
            validate_event,
            absent=set(),
        )
        check(
            flat.select(out=field("x").sum()),
            [3 * copies],
            {"A.x"},
            validate_event,
            absent={"A.w", "A.y"},
        )
    lists = a.select(a=X.sort_by(W).implode(), other=X.implode())
    for rhs, expected, refs in [
        ("a", 5, {"A.*", "A.x"}),
        ("other", 4 if flip else 5, {"A.*", "A.w", "A.x"}),
    ]:
        flat = lists.select("a", b=pl.col(rhs)).explode("a", "b")
        check(flat.select(out=(pl.col("a") * pl.col("b")).sum()), [expected], refs, validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_integer_divisor_mask_order_and_float_zero(flip: bool, validate_event: Any) -> None:
    a = source(x=[None, 7], y=[None, 1], w=[2, 1] if flip else [1, 2])
    n, d = X.sort_by(W), Y.is_not_null().cast(pl.Int64)
    for expr in [n // d, n % d]:
        check(a.select(out=expr.null_count()), [1 + flip], {"A.w", "A.x", "A.y"}, validate_event)
    for dtype in [pl.Float32, pl.Float64]:
        divisor = d.cast(dtype)
        numerator = pl.lit(7, dtype=dtype)
        for expr in [numerator // divisor, numerator % divisor, numerator / divisor]:
            value = a.select(expr.alias("out")).collect()["out"][0]
            assert math.isnan(value) or math.isinf(value)
            check(a.select(out=expr.null_count()), [0], set(), validate_event)


def test_plain_partition_key_sort_prefix(validate_event: Any) -> None:
    a = source(g=[0, 0, 1], b=[3, 2, 1]).with_columns(n=pl.len().over("g"))
    n = pl.col("n")
    check(a.sort("g", "b").select(out=n.first()), [2], {"A.*", "A.g"}, validate_event)
    check(a.sort("b", "g").select(out=n.first()), [1], {"A.*", "A.b", "A.g"}, validate_event)


@pytest.mark.parametrize("empty_side", ["left", "right", "both"])
@pytest.mark.parametrize(
    "how", ["inner", "semi", "left", "anti", "right", "full", "cross", "asof", "where"]
)
def test_empty_join_height(empty_side: str, how: Any, validate_event: Any) -> None:
    a, b = source(x=[1, 2]), source("B", x=[1, 2, 3])
    left_empty, right_empty = empty_side != "right", empty_side != "left"
    left, right = a.head(0) if left_empty else a, b.head(0) if right_empty else b
    left_retained = not left_empty and how in {"left", "anti", "full", "asof"}
    right_retained = not right_empty and how in {"right", "full"}
    if how == "asof":
        joined = left.join_asof(right, on="x", check_sortedness=False)
    elif how == "where":
        joined = left.join_where(right, X < pl.col("x_right"))
    else:
        joined = left.join(right, on=None if how == "cross" else "x", how=how)
    actual = joined.select(out=pl.len())
    check(
        actual,
        [2 * left_retained + 3 * right_retained],
        {"A.*"} if left_retained else {"B.*"} if right_retained else set(),
        validate_event,
    )


@pytest.mark.parametrize("pipe_first", [False, True])
def test_zero_slice_union_beside_identity_schema_pipe_keeps_ambiguous_scan(
    pipe_first: bool, validate_event: Any
) -> None:
    a = source(x=[0]).slice(0, 0)
    b = source("B", x=[11], blob=["q" * 300_000]).select(X)
    piped = b.pipe_with_schema(lambda lf, schema: lf)
    arms = [piped, a] if pipe_first else [a, piped]
    query = pl.concat(arms).select(out=X.sum())
    if pipe_first:
        # Serialization stops at the callback before reaching the empty sibling.
        check(query, [11], {"B.x", "dataframe_5.x"}, validate_event, confidence="inferred")
    else:
        check(query, [11], {"B.x"}, validate_event)
