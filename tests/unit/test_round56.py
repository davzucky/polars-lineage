"""Round 56 precision regressions and controls."""

import json
import math
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure
from test_round55 import MASK, CountSerializers, G, P, S, V, X, Y


def test_struct_sort_uses_lexicographic_prefix(validate_event: Any) -> None:
    a = source(x=[2, 1], y=[10, 20], z=[4, 3]).with_columns(s=pl.struct("x", "y", "z"))
    for select, x, y in [("first", 1, 20), ("last", 2, 10)]:
        row = getattr(S.sort(), select)()
        check(a.select(out=row.struct.field("x")), [x], {"A.x"}, validate_event)
        check(a.select(out=row.struct.field("y")), [y], {"A.x", "A.y"}, validate_event)
    for expr, expected in [
        (S.sort().struct.field("y").sum(), 30),
        (S.sort().struct.field("y").min(), 10),
        (S.sort().struct.field("y").n_unique(), 2),
    ]:
        check(a.select(out=expr), [expected], {"A.y"}, validate_event)
    check(
        a.select(out=S.sort().struct.field("y").first()),
        [20],
        {"A.x", "A.y"},
        validate_event,
        absent=set(),
    )


def test_float_sum_can_observe_struct_sort_order(validate_event: Any) -> None:
    a = source(x=[2, 1], y=[0.25, 0.5]).with_columns(s=pl.struct(X, Y))
    q = a.select(out=S.sort().struct.field("y").sum())
    check(q, [0.75], {"A.x", "A.y"}, validate_event)


@pytest.mark.parametrize("nested", [False, True])
def test_struct_sort_keeps_float_tie_breakers(nested: bool, validate_event: Any) -> None:
    for keys, sign in [([1, 2], -1), ([2, 1], 1)]:
        a = source(x=[-0.0, 0.0], y=keys)
        x = pl.struct(X).alias("x") if nested else X
        a = a.with_columns(s=pl.struct(x, Y))
        out = S.sort().first().struct.field("x")
        if nested:
            out = out.struct.field("x")
        q = a.select(out=out)
        for flags in FLAGS:
            assert math.copysign(1, q.collect(optimizations=flags).item()) == sign
        check(q, [0.0], {"A.x", "A.y"}, validate_event)


def test_projected_masks_keep_identity(validate_event: Any) -> None:
    a = source(x=[2, 4, 6], y=[3, 2, 1], z=[1, 2, 3], g=[0, 0, 0], p=[True, None, False])
    left, right = pl.col("v"), pl.col("w")
    for q in [
        a.with_columns(v=V, w=V.abs()),
        a.select(v=V, w=V.abs(), p=P),
        a.with_columns(v=V).select(v=left, w=left.abs().cast(pl.Int32), p=P),
    ]:
        for expr in [left + right, pl.when(P).then(left).otherwise(right)]:
            check(q.select(out=expr.count()), [2], MASK, validate_event)
    for w, count, required in [
        (X.fill_null(0).shift(2).over(G, order_by=Y), 1, {"A.y"}),
        (X.fill_null(0).shift().over(G, order_by="z"), 1, {"A.y", "A.z"}),
        (V.reverse(), 1, {"A.y"}),
    ]:
        q = a.with_columns(v=V, w=w)
        check(
            q.select(out=(left + right).count()),
            [count],
            MASK | required,
            validate_event,
            absent=set(),
        )

    q = a.select(v=V.filter(Y < 3), w=V.filter(pl.col("z") < 3))
    check(q.select(out=(left + right).count()), [1], {"A.y", "A.z"}, validate_event, absent=set())


@pytest.mark.parametrize("nulls_last", [False, True])
def test_self_sort_and_reverse_keep_contiguous_nulls(nulls_last: bool, validate_event: Any) -> None:
    a = source(x=[2, 4, 6], y=[2, 3, 1], z=[1, 2, 3], g=[0, 0, 0])
    for v in [V.sort_by(V, nulls_last=nulls_last), V.sort(nulls_last=not nulls_last).reverse()]:
        check(a.select(out=v.get(0).count()), [int(nulls_last)], MASK, validate_event)
        q = a.select(v=v).select(out=pl.col("v").get(0).count())
        check(q, [int(nulls_last)], MASK, validate_event)
    q = a.select(out=V.sort_by("z", nulls_last=nulls_last).get(0).count())
    check(q, [1], MASK | {"A.y", "A.z"}, validate_event, absent=set())
    for x, expected in [([None, 4, 6], 0), ([2, 4, 6], 1)]:
        a = source(x=x, y=[1, 2, 3], g=[0, 0, 0])
        v = X.shift().over(G, order_by=Y).sort(nulls_last=nulls_last).reverse()
        check(a.select(out=v.get(1).count()), [expected], {"A.x"}, validate_event, absent=set())


@pytest.mark.parametrize("dtype", [pl.Float16, pl.Float32, pl.Int64])
@pytest.mark.parametrize("size", [0, 3])
def test_sliced_endpoints_survive_casts(dtype: Any, size: int, validate_event: Any) -> None:
    a = source(x=pl.Series([7] * size, dtype=pl.Int64), g=pl.Series([0] * size, dtype=pl.Int64))
    first, last = X.is_first_distinct().over(G), X.is_last_distinct().over(G)
    for expr in [
        first.head(2).cast(dtype).first(),
        first.cast(dtype).head(1).last(),
        first.slice(0, 1).cast(dtype).last(),
        last.tail(1).cast(dtype).first(),
        last.tail(2).cast(dtype).last(),
    ]:
        check(a.select(out=expr), [1 if size else None], {"A.*"}, validate_event)
    for expr in [first.head(2).cast(dtype).last(), last.cast(dtype).tail(2).first()]:
        check(
            a.select(out=expr), [0 if size else None], {"A.x", "A.g"}, validate_event, absent=set()
        )


def test_filter_strict_comparisons_refine_all_operands(validate_event: Any) -> None:
    a = source(x=[1, 1, None, 2], y=[None, 2, 3, 2], z=[1, 1, 1, None], p=[False] * 4)
    z = pl.col("z")
    for p in [X < Y, X <= Y, X > Y, X >= Y, X == Y, X != Y, ~(X >= Y)]:
        check(a.filter(p).select(out=Y.null_count()), [0], set(), validate_event)
    for operand in [Y + z, Y - z, Y * z, Y / z, Y // z, Y % z, Y.abs().cast(pl.Int32) + z]:
        for col in [X, Y, z]:
            check(a.filter(X < operand).select(out=col.null_count()), [0], set(), validate_event)
    for p in [
        X < Y.fill_null(2),
        X.ne_missing(Y),
        X < pl.when(P).then(Y).otherwise(3),
        (X < Y) | X.is_not_null(),
        ~(Y.is_not_null() & (X >= Y)),
    ]:
        check(a.filter(p).select(out=Y.null_count()), [1], {"A.y"}, validate_event, absent=set())


def folded_join(frame: pl.LazyFrame, *, validate: str = "m:m") -> pl.LazyFrame:
    return (
        frame.head(0)
        .lineage.add_source(name="A")
        .join(source("B", k=[1]), on="k", how="left", validate=validate)
        .select(out=pl.len())
    )


def serializer_calls(q: pl.LazyFrame, validate_event: Any) -> tuple[list[str], list[str]]:
    spy = CountSerializers(q._ldf)
    q._ldf = spy  # type: ignore[assignment]
    canonical = json.loads(q.lineage.to_json())
    calls = spy.calls[:]
    spy.calls.clear()
    event = json.loads(q.lineage.to_openlineage_json())
    validate_event(event)
    fields = canonical["fields"]["out"]["input_fields"]
    exported = event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]["inputFields"]
    assert {(f["dataset"]["name"], f["field"]) for f in fields} == {
        (f["name"], f["field"]) for f in exported
    }
    return calls, spy.calls


def test_categorical_preflight_uses_only_referenced_labels(validate_event: Any) -> None:
    dtype = pl.Categorical(pl.Categories("round56-registry"))
    q = folded_join(
        pl.LazyFrame({"k": [1], "unused": pl.Series(["ok"], dtype=dtype)}), validate="m:1"
    )
    check(q, [0], {"A.*"}, validate_event)
    label = "z" * (300 * 1024)
    unrelated = pl.Series([label], dtype=dtype)
    check(q, [0], {"A.*"}, validate_event)
    for payload in [
        unrelated,
        pl.Series([[label]], dtype=pl.List(dtype)),
        pl.Series([{"key": label}], dtype=pl.Map(pl.String, dtype)),
    ]:
        oversized = folded_join(pl.LazyFrame({"k": [1], "used": payload}), validate="m:1")
        for flags in FLAGS:
            assert oversized.collect(optimizations=flags).item() == 0
            assert serializer_calls(configure(oversized, flags), validate_event) == ([], [])


@pytest.mark.parametrize(
    "case", ["escaped-alias", "wide-alias", "categorical", "enum", "extension"]
)
def test_folded_metadata_is_bounded_before_serialization(case: str, validate_event: Any) -> None:
    if case in {"escaped-alias", "wide-alias"}:
        name = ('"\\\x01' * 30_000) if case == "escaped-alias" else "界" * 95_000
        left = pl.LazyFrame({"k": [1]}).with_columns(pl.col("k").alias(name)).select("k")
    else:
        dtype = {
            "categorical": lambda: pl.Struct({"c": pl.Categorical(pl.Categories("n" * 300_000))}),
            "enum": lambda: pl.Enum(["\x01" * 60_000]),
            "extension": lambda: pl.Extension("ext", pl.Int8, "v" * 300_000),
        }[case]()
        left = pl.LazyFrame(schema={"k": pl.Int64, "payload": pl.List(dtype)})
    q = folded_join(left)
    for flags in FLAGS:
        assert q.collect(optimizations=flags).item() == 0
        assert serializer_calls(configure(q, flags), validate_event) == ([], [])
