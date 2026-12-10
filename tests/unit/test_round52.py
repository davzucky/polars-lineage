import json
import operator
from io import BytesIO
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure

X, Y, G, K, R, S = map(pl.col, ("x", "y", "g", "keep", "r", "s"))


@pytest.mark.parametrize("select_null", [False, True])
def test_filtered_window_null_mask_keeps_predicate(select_null: bool, validate_event: Any) -> None:
    a = source(x=[2, 3], g=[0, 0], y=[7, 8], keep=[select_null, not select_null])
    v = X.fill_null(0).shift(1).over(G, order_by=Y).filter(K)
    for expr, expected in [
        (v.count(), int(not select_null)),
        (v.is_null(), select_null),
        (v.is_not_null(), not select_null),
        (v.gather(0).is_null(), select_null),
    ]:
        check(a.select(out=expr), [expected], {"A.*", "A.g", "A.y", "A.keep"}, validate_event)


def test_recovered_struct_members_keep_parent_confidence(validate_event: Any) -> None:
    a = source(x=[2, 3], y=[4, 5]).with_columns(s=pl.struct("x", "y"))
    recovered = pl.concat_list("s").list.agg(pl.element().gather_every(1).first())
    for q in [
        a.select(out=recovered.struct.field("x")),
        a.select(s=recovered).unnest("s").select(out=X),
    ]:
        check(q, [2, 3], {"A.x"}, validate_event, confidence="inferred")


@pytest.mark.parametrize("how", ["left", "right"])
@pytest.mark.parametrize("transform", ["reverse", "sort", "sort_by", "cast", "alias"])
def test_preserved_outer_join_value_sets_survive_permutations(
    how: str, transform: str, validate_event: Any
) -> None:
    a = source(x=[1, 2], k=[1, 2])
    b = source("B", k=[1, 1, 3])
    q = a.join(b, on="k", how="left") if how == "left" else b.join(a, on="k", how="right")
    e = {
        "reverse": X.reverse(),
        "sort": X.sort(),
        "sort_by": X.sort_by("k"),
        "cast": X.cast(pl.Int128),
        "alias": X,
    }[transform]
    for frame, expr in [(q, e), (q.select(v=e), pl.col("v"))]:
        for agg, expected in [
            (expr.n_unique(), 2),
            (expr.is_first_distinct().sum(), 2),
            (expr.is_last_distinct().sum(), 2),
            (expr.min(), 1),
            (expr.max(), 2),
        ]:
            check(frame.select(out=agg), [expected], {"A.x"}, validate_event)
        for agg, expected in [(expr.sum(), 4), (expr.count(), 3)]:
            check(
                frame.select(out=agg),
                [expected],
                {"A.x", "A.k", "B.*", "B.k"},
                validate_event,
                absent=set(),
            )


def test_cast_and_full_join_keep_value_set_controls(validate_event: Any) -> None:
    a = source(x=[1, 257], k=[1, 2])
    b = source("B", k=[1, 1, 3])
    controls = {"A.x", "A.k", "B.*", "B.k"}
    for expr, n in [(X.cast(pl.Int8, strict=False), 2), (X.cast(pl.Int8, wrap_numerical=True), 1)]:
        check(
            a.join(b, on="k", how="left").select(out=expr.n_unique()),
            [n],
            controls,
            validate_event,
            absent=set(),
        )
    check(
        a.join(b, on="k", how="full").select(out=X.reverse().n_unique()),
        [3],
        controls,
        validate_event,
        absent=set(),
    )


def test_widening_after_a_permutation_keeps_the_outer_join_value_set(validate_event: Any) -> None:
    a = source(x=pl.Series([1, 2], dtype=pl.Int32), k=[1, 2])
    b = source("B", k=[1, 1, 3])
    q = a.join(b, on="k", how="left")
    for dtype in (pl.Int128, pl.Float64):
        check(
            q.select(v=X.sort_by("k").reverse().cast(dtype)).select(out=pl.col("v").n_unique()),
            [2],
            {"A.x"},
            validate_event,
        )


@pytest.mark.parametrize("last", [False, True])
def test_distinct_existence_uses_outer_join_emptiness(last: bool, validate_event: Any) -> None:
    flag = X.is_last_distinct() if last else X.is_first_distinct()
    end = "last" if last else "first"
    for values in [[], [7], [7, 7]]:
        a = source(x=pl.Series(values, dtype=pl.Int64), k=[1] * len(values))
        a = a.with_columns(pl.col("k").cast(pl.Int64))
        b = source("B", k=[1, 1])
        for q in [a.join(b, on="k", how="left"), b.join(a, on="k", how="right")]:
            for expr in [flag.max(), getattr(flag, end)()]:
                check(q.select(out=expr), [True if values else None], {"A.*"}, validate_event)
            check(q.select(out=flag.any()), [bool(values)], {"A.*"}, validate_event)


@pytest.mark.parametrize("items", [[[]], [None], [[1, 2]]])
@pytest.mark.parametrize("options", [{}, {"empty_as_null": False}, {"keep_nulls": False}])
def test_distinct_existence_observes_explode_row_removal(
    items: list[Any], options: dict[str, bool], validate_event: Any
) -> None:
    explode_options = {"empty_as_null": True, "keep_nulls": True} | options
    q = source(x=[7], items=pl.Series(items, dtype=pl.List(pl.Int64))).explode(
        "items", **explode_options
    )
    nonempty = not (
        ("empty_as_null" in options and items == [[]])
        or ("keep_nulls" in options and items == [None])
    )
    refs = {"A.*", "A.items"} if options else {"A.*"}
    for flag, end in [(X.is_first_distinct(), "first"), (X.is_last_distinct(), "last")]:
        for expr in [flag.max(), getattr(flag, end)()]:
            check(q.select(out=expr), [True if nonempty else None], refs, validate_event)
        check(q.select(out=flag.any()), [nonempty], refs, validate_event)
    if not options:
        check(
            q.select(out=X.is_first_distinct().min()),
            [items != [[1, 2]]],
            {"A.*", "A.items", "A.x"},
            validate_event,
        )


@pytest.mark.parametrize("n", [0, 1, 3])
@pytest.mark.parametrize("mapping", ["group_to_rows", "explode"])
def test_partition_distinct_max_any_and_sum(n: int, mapping: str, validate_event: Any) -> None:
    a = source(
        x=pl.Series([1, 1, 2][:n], dtype=pl.Int64),
        g=pl.Series([0, 0, 1][:n], dtype=pl.Int64),
        y=pl.Series([2, 1, 0][:n], dtype=pl.Int64),
    )
    for flag in [X.is_first_distinct(), X.is_last_distinct()]:
        flags = flag.over(G, order_by=Y, mapping_strategy=mapping)
        check(a.select(out=flags.max()), [True if n else None], {"A.*"}, validate_event)
        check(a.select(out=flags.any()), [bool(n)], {"A.*"}, validate_event)
        check(a.select(out=flags.sum()), [min(n, 2)], {"A.x", "A.g"}, validate_event)


@pytest.mark.parametrize("last", [False, True])
def test_ordered_exploded_window_endpoints(last: bool, validate_event: Any) -> None:
    a = source(x=[7, 7], y=[2, 1])
    flag = X.is_last_distinct() if last else X.is_first_distinct()
    end = "last" if last else "first"
    for key in [pl.lit(0), pl.col("constant")]:
        q = a.with_columns(constant=pl.lit(0))
        check(
            q.select(out=getattr(flag.over(key, order_by=Y, mapping_strategy="explode"), end)()),
            [True],
            {"A.*"},
            validate_event,
        )
        check(
            q.select(out=getattr(flag.over(key, order_by=Y), end)()),
            [False],
            {"A.x", "A.y"},
            validate_event,
        )


@pytest.mark.parametrize("extend", [False, True])
def test_padding_predicates_use_kleene_logic(extend: bool, validate_event: Any) -> None:
    a = source(x=[1]).select(r=pl.int_range(3)).with_columns(s=R + 1)
    b = source("B", keep=[True, True, True, extend]).filter(K)
    q = pl.concat([a, b], how="horizontal_extend")
    pad = {"B.*", "B.keep"}
    for predicate, count, refs in [
        (~R.is_null(), 3, set()),
        (~R.is_not_null(), int(extend), pad),
        (~(R < 2), 1, set()),
        (~R.is_between(0, 1), 1, set()),
        (operator.xor(R < 1, R < 2), 1, set()),
        (operator.xor(R.is_null(), S.is_null()), 0, set()),
        ((R < 2) & (S < 3), 2, set()),
        ((R < 2) | (S < 3), 2, set()),
        ((R < 2) | S.is_null(), 2 + extend, pad),
        ((R < 1) & (pl.len() > 3), int(extend), pad),
    ]:
        check(q.filter(predicate).select(out=pl.len()), [count], refs, validate_event)


def test_rejecting_shared_padding_can_keep_intrinsic_nulls(validate_event: Any) -> None:
    a = source(x=[None, 5]).select(r=X, s=X.fill_null(0)).head(2)
    b = source("B", keep=[True, True, True]).filter(K)
    q = pl.concat([a, b], how="horizontal_extend")
    filtered = q.filter(R.is_not_null() | S.is_not_null())
    check(filtered.select(out=R.count()), [1], {"A.x"}, validate_event, absent=set())
    check(filtered.select(out=R.is_null().sum()), [1], {"A.x"}, validate_event, absent=set())


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
@pytest.mark.parametrize("kind", ["dag", "bytes"])
def test_folded_plan_budgets_cover_hidden_inputs(
    flags: Any, export: str, kind: str, monkeypatch: Any, validate_event: Any
) -> None:
    if kind == "dag":
        a = source(x=[1])
        for _ in range(17):
            shared = a.cache()
            a = pl.concat([shared, shared])
    else:
        a = pl.scan_csv(BytesIO(b"x\n" + b"a" * 2_400_000 + b"\n"))
    q = configure(a.head(0).select(out=pl.len()), flags)
    calls = []

    def serialize(*_: Any) -> None:
        calls.append("serialize_json")
        raise AssertionError("oversized hidden plan reached JSON serialization")

    monkeypatch.setattr(type(q._ldf), "serialize_json", serialize)
    result = json.loads(getattr(q.lineage, export)())
    assert calls == []
    if export == "to_json":
        assert result["fields"]["out"]["confidence"] == "inferred"
    else:
        validate_event(result)


@pytest.mark.parametrize("depth", [120, 200, 1000])
def test_deep_zero_slice_is_exact(depth: int, validate_event: Any) -> None:
    a = source(x=[1])
    for _ in range(depth):
        a = a.select(X)
    check(a.head(0).select(out=X.sum()), [0], set(), validate_event)
