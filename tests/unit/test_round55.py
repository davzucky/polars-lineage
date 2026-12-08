"""Positional selection and serialization regressions from Round 55."""

import json
import math
from pathlib import Path
from random import Random
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure

X, Y, G, P, S = map(pl.col, ("x", "y", "g", "p", "s"))
V = X.fill_null(0).shift().over(G, order_by=Y)
MASK = {"A.*", "A.g"}


@pytest.mark.parametrize("flip", [False, True])
def test_struct_selection_keeps_ranking_fields(flip: bool, validate_event: Any) -> None:
    a = source(k=[1, 2], x=[1, 0] if flip else [0, 1], y=[10, 20])
    a = a.with_columns(s=pl.struct(key=pl.struct(X), y=Y))
    q = a.join(source("B", k=[1, 1]), on="k", how="left")
    low, high = (20, 10) if flip else (10, 20)
    for selected, expected, exact in [
        (S.sort().first(), low, True),
        (S.sort().last(), high, True),
        (S.sort().get(0), low, False),
        (S.sort().slice(0, 1), low, False),
        (S.sort().head(1), low, False),
        (S.sort().tail(1), high, False),
        (S.sort().gather([0]), low, False),
        (S.sort_by(X).first(), low, False),
        (S.top_k(1).first(), high, False),
        (S.bottom_k_by(X, 1).first(), low, False),
    ]:
        check(
            q.select(out=selected.struct.field("y")),
            [expected],
            {"A.x", "A.y"},
            validate_event,
            absent=None if exact else set(),
        )
    check(
        q.select(S.sort().first()).unnest("s").select(out=Y), [low], {"A.x", "A.y"}, validate_event
    )
    check(
        q.select(out=pl.concat_list(S).sort().first().list.first().struct.field("y")),
        [low],
        {"A.x", "A.y"},
        validate_event,
        confidence="inferred",
        absent=set(),
    )


def test_nested_float_sort_retains_join_controls(validate_event: Any) -> None:
    a = source(x=[0, 0, 0], y=[0.0, -0.0, 0.0], k=[1, 2, 3])
    q = a.with_columns(s=pl.struct(X, nested=pl.struct(Y))).join(
        source("B", k=[1, 1, 2]), on="k", how="left"
    )
    out = q.select(out=S.sort().first().struct.field("nested").struct.field("y"))
    for flags in FLAGS:
        value = out.collect(optimizations=flags).item()
        assert value == 0.0
        assert math.copysign(1, value) in (-1, 1)
    check(out, [0.0], {"A.x", "A.y", "A.k", "B.k", "B.*"}, validate_event, absent=set())


@pytest.mark.parametrize("flip", [False, True])
def test_value_transforms_preserve_a_shared_positional_mask(
    flip: bool, validate_event: Any
) -> None:
    a = source(
        x=[2, 4, 6],
        y=[3, 2, 1] if flip else [1, 2, 3],
        g=[0, 0, 0],
        p=[True, None, False],
        low=[None, 3, 5],
        high=[9, None, 6],
        z=[1, 2, 3],
    )
    for v in [
        V.clip(0, 10),
        V.clip("low", "high"),
        V + V,
        V + V.abs(),
        V + pl.col("z").fill_null(0).shift().over(G, order_by=Y),
        pl.concat_list(V).list.first(),
        pl.concat_arr(V).arr.last(),
        pl.when(P).then(V).otherwise(V + 1),
    ]:
        check(a.select(out=v.count()), [2], MASK, validate_event)
        check(a.select(out=v.get(0).is_null()), [not flip], MASK | {"A.y"}, validate_event)
    other = X.fill_null(0).shift().over(G, order_by="z")
    check(
        a.select(out=(V + other).count()),
        [1 if flip else 2],
        MASK | {"A.y", "A.z"},
        validate_event,
        absent=set(),
    )
    check(
        a.select(out=(V // (V - 2)).count()),
        [1 if not flip else 2],
        {"A.x"},
        validate_event,
        absent=set(),
    )
    check(
        a.select(out=pl.when(P).then(V).count()),
        [int(flip)],
        {"A.p", "A.y"},
        validate_event,
        absent=set(),
    )
    assert a.select(out=pl.when(P).then(V).otherwise(V + 1)).collect()["out"][1] == (
        7 if flip else 3
    )


@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("nulls_last", [False, True])
def test_sorted_mask_depends_on_count_and_height(
    descending: bool, nulls_last: bool, validate_event: Any
) -> None:
    a = source(x=[2, 4, 6], g=[0, 0, 0], y=[2, 3, 1])
    v = V.sort(descending=descending, nulls_last=nulls_last)
    for expr, expected in [
        (v.get(0).count(), int(nulls_last)),
        (v.slice(0, 1).null_count(), int(not nulls_last)),
        (v.head(1).has_nulls(), not nulls_last),
        (v.tail(1).null_count(), int(nulls_last)),
        (v.first().is_null(), not nulls_last),
        (v.last().is_null(), nulls_last),
        (v.gather([0, -1]).count(), 1),
    ]:
        check(a.select(out=expr), [expected], MASK, validate_event)
    check(
        a.select(s=v).select(out=S.head(1).null_count()),
        [int(not nulls_last)],
        MASK,
        validate_event,
    )
    check(
        a.with_columns(s=v).sort("y").select(out=S.get(0).count()),
        [int(not nulls_last)],
        {"A.y"},
        validate_event,
        absent=set(),
    )

    for x, expected in [([2, 4, 6], 0), ([None, 4, 6], 1)]:
        a = source(x=x, g=[0, 0, 0], y=[1, 2, 3])
        nullable = X.shift().over(G, order_by=Y).sort(nulls_last=nulls_last, descending=descending)
        check(
            a.select(out=nullable.slice(1, 1).null_count()),
            [expected],
            {"A.x"},
            validate_event,
            absent=set(),
        )


def test_gather_validity_uses_index_mask(validate_event: Any) -> None:
    for idx, count in [([0, None, 1], 2), ([0, 0, 1], 3)]:
        a = source(x=[7, 11, 13], g=[0, 0, 0], y=[3, 2, 1], idx=idx)
        flags = V.is_null()
        check(a.select(out=flags.gather(0).count()), [1], set(), validate_event)
        check(a.select(out=flags.gather("idx").count()), [count], {"A.*", "A.idx"}, validate_event)
        check(
            a.select(out=flags.gather("idx").null_count()), [3 - count], {"A.idx"}, validate_event
        )
        check(a.select(out=flags.gather(V // 7).count()), [2], MASK, validate_event)
    empty = a.head(0)
    check(
        empty.select(out=flags.gather(pl.Series([None], dtype=pl.Int64)).count()),
        [0],
        set(),
        validate_event,
    )
    for q in [a.select(out=flags.gather([99])), empty.select(out=flags.gather([0]))]:
        for opt in FLAGS:
            with pytest.raises(pl.exceptions.OutOfBoundsError):
                q.collect(optimizations=opt)


@pytest.mark.parametrize("size", [0, 4])
def test_sliced_distinct_endpoints_and_unique_ranges(size: int, validate_event: Any) -> None:
    a = source(
        **{
            name: pl.Series(values[:size], dtype=pl.Int64)
            for name, values in {"x": [7, 7, 7, 7], "g": [0, 0, 1, 1], "y": [3, 2, 1, 0]}.items()
        }
    )
    for dtype in [pl.Float16, pl.Float32]:
        first = X.is_first_distinct().over(G).cast(dtype)
        last = X.is_last_distinct().over(G).cast(dtype)
        for expr in [first.head(2).first(), first.slice(0, 1).first(), last.tail(2).last()]:
            check(a.select(out=expr), [1.0 if size else None], {"A.*"}, validate_event)
        check(a.select(out=first.head(0).first()), [None], set(), validate_event)
        check(
            a.select(out=first.slice(1, 1).first()),
            [0.0 if size else None],
            {"A.x", "A.g"},
            validate_event,
            absent=set(),
        )
        ordered = X.is_first_distinct().over(G, order_by=Y).cast(dtype)
        check(
            a.select(out=ordered.head(1).first()),
            [0.0 if size else None],
            {"A.x", "A.g", "A.y"},
            validate_event,
            absent=set(),
        )
    for field, val in [
        (pl.int_range(pl.len()).is_unique(), True),
        (pl.int_range(pl.len()).is_duplicated(), False),
    ]:
        flags = field.over(G, order_by=Y, mapping_strategy="explode")
        check(a.select(out=flags.all() if val else flags.any()), [val], set(), validate_event)
    if size:
        flags = X.is_unique().over(G, order_by=Y, mapping_strategy="explode")
        check(a.select(out=flags.all()), [False], {"A.x", "A.g"}, validate_event, absent=set())


def test_strict_filter_comparisons_reject_nulls_on_both_sides(validate_event: Any) -> None:
    r, s = pl.col("r"), pl.col("s")
    a = source(r=[None, 1, 2, None], s=[1, 2, None, None])
    b = source("B", keep=[True] * 5).filter("keep")
    q = pl.concat([a, b], how="horizontal_extend")
    for pred in [r < s, r <= s, r > s, r >= s, r == s, r != s, ~(r >= s)]:
        for expr in [r, s]:
            check(
                q.filter(r.is_not_null() & pred).select(out=expr.null_count()),
                [0],
                set(),
                validate_event,
            )
    for pred, nulls in [(r.eq_missing(s), 2), (r.ne_missing(s), 1), (r.is_not_null() | (r < s), 1)]:
        check(
            q.filter(pred).select(out=s.null_count()),
            [nulls],
            {"A.s"},
            validate_event,
            absent=set(),
        )
    check(q.filter(s.is_between(0, 2)).select(out=s.null_count()), [0], set(), validate_event)


class CountSerializers:
    """Observe serialization for just the LazyFrame under test."""

    def __init__(self, ldf: Any, calls: list[str] | None = None) -> None:
        self.ldf = ldf
        self.calls = [] if calls is None else calls

    def clone(self) -> Any:
        return CountSerializers(self.ldf.clone(), self.calls)

    def __getattr__(self, name: str) -> Any:
        original = getattr(self.ldf, name)
        if name not in ("serialize_binary", "serialize_json"):
            return original

        def serialize(*args: Any) -> Any:
            self.calls.append(name)
            return original(*args)

        return serialize


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize(
    "case", ["expanded", "ipc", "wide", "nested-name", "map", "array", "small"]
)
def test_folded_join_budget_precedes_serialization(
    flags: Any, case: str, tmp_path: Path, validate_event: Any
) -> None:
    right = source("B", k=[1])
    if case == "expanded":
        payload: Any = [Random(55).randbytes(128 * 1024)]
    elif case == "ipc":
        path = tmp_path / "right.arrow"
        pl.DataFrame({"k": [1]}).write_ipc(path)
        right = pl.scan_ipc(path)
        payload = [[""] * 140_000]
    elif case == "nested-name":
        payload = [{"n" * 300_000: 1}]
    elif case == "map":
        payload = pl.Series(
            "m", [{"k": [""] * 140_000}], dtype=pl.Map(pl.String, pl.List(pl.String))
        )
    elif case == "array":
        payload = pl.Series("a", [[""] * 140_000], dtype=pl.Array(pl.String, 140_000))
    else:
        payload = [b"a"]
    column = "n" * 300_000 if case == "wide" else "payload"
    folded = pl.LazyFrame({"k": [1], column: payload}).head(0).lineage.add_source(name="A")
    q = configure(folded.join(right, on="k", how="left").select(out=pl.len()), flags)
    assert q.collect(optimizations=flags)["out"].item() == 0
    spy = CountSerializers(q._ldf)
    q._ldf = spy  # type: ignore[assignment]
    canonical = json.loads(q.lineage.to_json())
    event = json.loads(q.lineage.to_openlineage_json())
    validate_event(event)
    actual = canonical["fields"]["out"]["input_fields"]
    exported = event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]["inputFields"]
    assert {(f["dataset"]["name"], f["field"]) for f in actual} == {
        (f["name"], f["field"]) for f in exported
    }
    if case == "small":
        assert spy.calls.count("serialize_json") == 2
    else:
        assert spy.calls == []
