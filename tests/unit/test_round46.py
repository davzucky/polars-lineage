import pickle
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from typing import Any

import polars as pl
import pytest
from polars_lineage._plan_shape import _serialize_plan_shape
from test_frame_height import source
from test_round43 import check

X, Y, G, W, V = map(pl.col, ["x", "y", "g", "w", "v"])
PAD = {"B.*", "B.keep"}


@pytest.mark.parametrize("flip", [False, True])
def test_integer_zero_and_float_unary_divisors(flip: bool, validate_event: Any) -> None:
    a = source(x=[1, int(flip)], y=[None, 1 if flip else None])
    d = Y.is_not_null().cast(pl.Int64)
    for op in [lambda n, d: n // d, lambda n, d: n % d]:
        product = a.select(q=op(pl.lit(7), X.product()))
        check(product.select(out=pl.col("q").null_count()), [1 - flip], {"A.x"}, validate_event)
        for numerator in [X.product(), pl.concat_list(X).list.sum(), pl.lit(6).product()]:
            check(
                a.select(out=op(numerator, d).null_count()),
                [2 - flip],
                {"A.y"},
                validate_event,
                absent=set(),
            )
        for dtype in [pl.Float32, pl.Float64]:
            f = d.cast(dtype)
            for divisor in [f.abs(), -f, f.cast(pl.Float64), f.product()]:
                check(a.select(out=op(pl.lit(7), divisor).null_count()), [0], set(), validate_event)


@pytest.mark.parametrize("extra", [False, True])
def test_non_null_counts_use_expression_height(extra: bool, validate_event: Any) -> None:
    left = source(x=[11, 13]).select(X, r=pl.int_range(2))
    padded = pl.concat(
        [left, source("B", keep=[True, True, extra]).filter("keep")], how="horizontal_extend"
    )
    z = X.fill_null(0)
    for expr in [
        z,
        z.fill_null(0),
        z.sort(),
        z + 1,
        X.shift(1).fill_null(0),
        X.shift(-1).fill_null(7),
        z.drop_nulls(),
        X.is_not_null(),
        X.is_null(),
        z.cast(pl.Int32),
    ]:
        for op in [
            expr.is_not_null().sum(),
            expr.is_not_null().cast(pl.Int32).sum(),
            expr.count(),
            expr.len(),
        ]:
            check(padded.select(out=op), [2 + extra], PAD, validate_event)
        for op in [expr.is_null().sum(), expr.null_count()]:
            check(padded.select(out=op), [0], set(), validate_event)
    for expr, expected, refs in [
        (X.sort(nulls_last=True).shift(-1), 13, {"A.x"}),
        (X.sort(nulls_last=True).shift(1), 24 if extra else 11, {"A.x"} | PAD),
        (X.sort().shift(-1), 24 if extra else 13, {"A.x"} | PAD),
    ]:
        check(padded.select(out=expr.sum()), [expected], refs, validate_event)

    a = source(x=[1, 2 if extra else None], y=[True, extra])
    for expr, refs in [
        (X.drop_nulls(), {"A.*", "A.x"}),
        (X.fill_null(0).filter(Y), {"A.*", "A.y"}),
    ]:
        check(a.select(out=expr.is_not_null().sum()), [1 + extra], refs, validate_event)
        check(a.select(out=expr.is_null().sum()), [0], set(), validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_group_collection_elementwise_composition(flip: bool, validate_event: Any) -> None:
    a = source(x=[1, 1, 2], g=[0, 0, 1] if flip else [0, 1, 0], y=[-1, 2, 0]).select(
        X, G, Y, r=pl.int_range(3)
    )
    for expr, length, length_refs, total, sum_refs in [
        (X.reverse() + 1, 3, set(), 7, {"A.x"}),
        (X.cum_sum().abs(), 3, set(), 5, {"A.g", "A.x"}),
        (X.is_duplicated(), 3, set(), 2 if flip else 0, {"A.g", "A.x"}),
        (X.filter(Y.clip(0, 1) > 0), 1, {"A.y"}, 1, {"A.x", "A.y"}),
    ]:
        flat = a.group_by(G, maintain_order=True).agg(v=expr).explode("v", empty_as_null=False)
        check(flat.select(out=pl.len()), [length], length_refs, validate_event)
        check(
            flat.select(out=V.sum()),
            [total],
            sum_refs,
            validate_event,
            absent=set() if "A.g" in sum_refs else None,
        )


@pytest.mark.parametrize("flip", [False, True])
def test_exploded_permutations_share_order_only_when_aligned(
    flip: bool, validate_event: Any
) -> None:
    a = source(x=[10, 20, 30], y=[1, 4, 2], w=[2, 1, 3], g=[0, 1, 0] if flip else [0, 0, 1]).select(
        X, Y, W, G, r=pl.int_range(3)
    )
    grouped = a.group_by(G, maintain_order=True)
    product = (pl.col("a") * pl.col("b")).sum()
    for xx, yy, value, refs in [
        (X.reverse(), Y.reverse(), 150, {"A.x", "A.y"}),
        (X.sort_by(W, maintain_order=True), Y.sort_by(W, maintain_order=True), 150, {"A.x", "A.y"}),
        (X.reverse(), Y, 130 if flip else 120, {"A.g", "A.x", "A.y"}),
        (X.sort_by(W), Y.sort_by(W), 150, {"A.g", "A.w", "A.x", "A.y"}),
    ]:
        query = grouped.agg(a=xx, b=yy).explode("a", "b").select(out=product)
        check(query, [value], refs, validate_event)

    a = source(x=[2, 3, 4], y=[5, 6, 8], w=[1, 2, 3] if flip else [2, 3, 1])
    x = X.sort_by(W, maintain_order=True)
    field = pl.col("s").struct.field
    for y, value, refs in [
        (Y.sort_by(W, maintain_order=True), 60, {"A.*", "A.x", "A.y"}),
        (Y, 60 if flip else 56, {"A.*", "A.w", "A.x", "A.y"}),
        (
            Y.sort_by(W, maintain_order=True, descending=True),
            54 if flip else 58,
            {"A.*", "A.w", "A.x", "A.y"},
        ),
        (
            Y.sort_by(W, maintain_order=True).shift(1),
            39 if flip else 31,
            {"A.*", "A.w", "A.x", "A.y"},
        ),
    ]:
        lists = a.select(a=x.implode(), b=y.implode()).explode("a", "b")
        struct = a.select(s=pl.struct(a=x, b=y).implode()).explode("s")
        check(lists.select(out=product), [value], refs, validate_event)
        check(struct.select(out=(field("a") * field("b")).sum()), [value], refs, validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_self_sorted_group_operands_observe_group_membership(
    flip: bool, validate_event: Any
) -> None:
    a = source(x=[10, 20, 30], y=[4, 1, 2], g=[0, 1, 0] if flip else [0, 0, 1])
    x, y = X.sort().reverse(), Y.sort().reverse()
    groups = a.group_by(G, maintain_order=True)
    paired = groups.agg(a=x, b=y).explode("a", "b")
    in_group = groups.agg(v=x * y).explode("v")
    for query in [
        paired.select(out=(pl.col("a") * pl.col("b")).sum()),
        in_group.select(out=V.sum()),
    ]:
        check(query, [160 if flip else 150], {"A.g", "A.x", "A.y"}, validate_event, absent=set())


@pytest.mark.parametrize("flip", [False, True])
def test_empty_join_payloads_and_preserved_side_height(flip: bool, validate_event: Any) -> None:
    a = source(x=[1, 2], k=[1, 2]).head(0)
    b = source("B", v=[10, 11, 20], k=[1, 2, 3], keep=[True, True, flip]).filter("keep")
    for how in ["inner", "semi", "left", "anti"]:
        joined = a.join(b, on="k", how=how)
        for expr in [X.count(), X.null_count(), X.sum(), pl.len()]:
            check(joined.select(out=expr), [0], set(), validate_event)
        if how in ["inner", "left"]:
            for expr in [V.sum(), V.count()]:
                check(joined.select(out=expr), [0], set(), validate_event)

    for joined in [a.join(b, on="k", how="right"), b.join(a, on="k", how="left")]:
        for expr in [X.count(), X.is_not_null().sum()]:
            check(joined.select(out=expr), [0], set(), validate_event)
        for expr in [X.len(), X.null_count()]:
            check(joined.select(out=expr), [2 + flip], PAD, validate_event)
        check(joined.select(out=V.sum()), [21 + 20 * flip], {"B.v", "B.keep"}, validate_event)

    sometimes_empty = source(x=[0, int(flip)], k=[1, 2]).filter(X > 0)
    query = sometimes_empty.join(b, on="k").select(out=V.sum())
    check(query, [11 if flip else 0], {"A.x", "B.k", "B.v"}, validate_event, absent=set())


def test_folded_zero_slice_beneath_opaque_map(validate_event: Any) -> None:
    empty = pl.LazyFrame(schema={"x": pl.Int64})
    folded = source(x=[1]).head(0)
    for a, refs in [(folded, set()), (empty, {"dataframe_0.*", "dataframe_0.x"})]:
        query = a.map_batches(lambda df: pl.DataFrame({"x": [1]}), schema={"x": pl.Int64})
        check(query.select(out=X.sum()), [1], refs, validate_event, confidence="inferred")


def test_shape_serialization_keeps_other_threads_pickling_and_restores_on_error() -> None:
    original = pickle.dumps
    active, resume = Event(), Event()

    def fail(_: None) -> None:
        active.set()
        assert resume.wait(timeout=5)
        assert pickle.dumps(lambda: None) == b""
        raise ValueError("writer failed")

    with ThreadPoolExecutor() as pool:
        serializing = pool.submit(_serialize_plan_shape, fail, None)
        try:
            assert active.wait(timeout=5)
            payload = {"x": [1, 2]}
            assert pickle.loads(pickle.dumps(payload)) == payload
            _serialize_plan_shape(lambda _: pickle.dumps(lambda: None), None)
        finally:
            resume.set()
        with pytest.raises(ValueError, match="writer failed"):
            serializing.result(timeout=5)
    assert pickle.dumps is original
