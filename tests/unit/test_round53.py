import json
from io import BytesIO
from typing import Any
from unittest.mock import patch

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure

X, Y, G, R, S = map(pl.col, ("x", "y", "g", "r", "s"))


@pytest.mark.parametrize("flip", [False, True])
def test_selected_window_null_mask_observes_order(flip: bool, validate_event: Any) -> None:
    a = source(x=[2, 3], g=[0, 0], y=[2, 1] if flip else [1, 2], rank=[2, 1])
    v = X.fill_null(0).shift(1).over(G, order_by=Y)
    base = {"A.*", "A.g", "A.y"}
    for agg in [v.null_count(), v.count()]:
        check(a.select(out=agg), [1], base - {"A.y"}, validate_event)
    for selected, is_null, keys in [
        (v.gather(0), not flip, set()),
        (v.get(0), not flip, set()),
        (v.slice(0, 1), not flip, set()),
        (v.head(1), not flip, set()),
        (v.tail(1), flip, set()),
        (v.first(), not flip, set()),
        (v.last(), flip, set()),
        (v.filter(pl.col("rank") == 2), not flip, {"A.rank"}),
        (v.top_k_by("rank", 1), not flip, {"A.rank"}),
        (v.bottom_k_by("rank", 1), flip, {"A.rank"}),
        (v.top_k_by("x", 1), flip, {"A.x"}),
    ]:
        for expr, expected in [
            (selected.null_count(), int(is_null)),
            (selected.has_nulls(), is_null),
            (selected.count(), int(not is_null)),
            (selected.is_null(), is_null),
            (selected.is_not_null(), not is_null),
        ]:
            check(a.select(out=expr), [expected], base | keys, validate_event)


def test_struct_sibling_confidence_is_independent(validate_event: Any) -> None:
    a = source(x=[2, 3], y=[4, 5]).with_columns(s=pl.struct("x", "y"))
    recovered = pl.concat_list("s").list.agg(pl.element().gather_every(1).first())
    packed = pl.struct(clean=X, uncertain=recovered)
    check(
        a.select(out=packed),
        [
            {"clean": 2, "uncertain": {"x": 2, "y": 4}},
            {"clean": 3, "uncertain": {"x": 3, "y": 5}},
        ],
        {"A.x", "A.y"},
        validate_event,
        confidence="inferred",
    )
    for q in [
        a.select(out=packed.struct.field("clean")),
        a.select(s=packed).unnest("s").select(out="clean"),
    ]:
        check(q, [2, 3], {"A.x"}, validate_event)
    check(
        a.select(out=packed.struct.field("uncertain").struct.field("y")),
        [4, 5],
        {"A.y"},
        validate_event,
        confidence="inferred",
    )


@pytest.mark.parametrize("n", [0, 4])
def test_distinct_window_endpoints_and_unique_range(n: int, validate_event: Any) -> None:
    a = source(
        x=pl.Series([1, 1, 2, 5][:n], dtype=pl.Int64),
        g=pl.Series([0, 0, 0, 1][:n], dtype=pl.Int64),
        y=pl.Series([2, 1, 0, 3][:n], dtype=pl.Int64),
    )
    for end, flag in [("first", X.is_first_distinct()), ("last", X.is_last_distinct())]:
        v = flag.over(G, order_by=Y, mapping_strategy="explode")
        check(a.select(out=getattr(v, end)()), [True if n else None], {"A.*"}, validate_event)
        check(
            a.with_columns(f=flag).select(out=getattr(pl.col("f").over(pl.lit(0)), end)()),
            [True if n else None],
            {"A.*"},
            validate_event,
        )
    check(
        a.select(out=X.is_first_distinct().over(G, order_by=Y).first()),
        [False if n else None],
        {"A.x", "A.g", "A.y"},
        validate_event,
        absent=set(),
    )
    for mapping in ["group_to_rows", "explode"]:
        flag = (
            pl.int_range(pl.len()).is_first_distinct().over(G, order_by=Y, mapping_strategy=mapping)
        )
        check(a.select(out=flag.sum()), [n], {"A.*"}, validate_event)


@pytest.mark.parametrize("how", ["left", "right"])
def test_outer_join_existence_and_sorted_value_endpoints(how: str, validate_event: Any) -> None:
    a = source(x=[1, None, 2], k=[1, 2, 3])
    b = source("B", k=[1, 1, 2, 2, 4])
    q = a.join(b, on="k", how="left") if how == "left" else b.join(a, on="k", how="right")
    for expr, expected in [
        (X.is_first_distinct().is_empty(), False),
        (X.is_first_distinct().first(ignore_nulls=True), True),
        (X.is_last_distinct().last(ignore_nulls=True), True),
    ]:
        check(q.select(out=expr), [expected], {"A.*"}, validate_event)
    for descending in [False, True]:
        low, high = (2, 1) if descending else (1, 2)
        for nulls_last in [False, True]:
            sorted_x = X.sort(descending=descending, nulls_last=nulls_last)
            for expr, expected in [
                (sorted_x.first(), low if nulls_last else None),
                (sorted_x.last(), None if nulls_last else high),
            ]:
                check(q.select(out=expr), [expected], {"A.x"}, validate_event)
    for mapping in ["group_to_rows", "explode"]:
        check(
            q.select(out=X.over(pl.lit(0), mapping_strategy=mapping).n_unique()),
            [3],
            {"A.x"},
            validate_event,
        )


def test_full_join_emptiness_and_value_set_controls(validate_event: Any) -> None:
    a = source(x=[1, 2], k=[1, 2])
    b = source("B", k=[1, 3])
    q = a.join(b, on="k", how="full")
    f = X.is_first_distinct()
    for expr, expected in [(f.any(), True), (f.max(), True), (f.is_empty(), False)]:
        check(q.select(out=expr), [expected], {"A.*", "B.*"}, validate_event)
    check(
        q.select(out=X.over(pl.lit(0), mapping_strategy="explode").n_unique()),
        [3],
        {"A.*", "A.x", "A.k", "B.*", "B.k"},
        validate_event,
    )


@pytest.mark.parametrize("short", [False, True])
def test_filter_removes_padding_from_the_rejected_arm(short: bool, validate_event: Any) -> None:
    a = source(x=[1]).select(r=pl.int_range(3)).with_columns(s=R + 1)
    b = source("B", keep=[True] * 4).filter("keep")
    c = (
        source("C", keep_c=[True, True, not short])
        .filter("keep_c")
        .select(c=pl.int_range(pl.len()))
    )
    q = pl.concat([a, b, c], how="horizontal_extend")
    for pred in [R.is_not_null(), R.is_not_null() & S.is_not_null(), (R < 2) | (S < 3)]:
        check(q.filter(pred).select(out=S.null_count()), [0], set(), validate_event)
    check(
        q.filter(R.is_not_null()).select(out=pl.col("c").null_count()),
        [int(short)],
        {"C.*", "C.keep_c"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
@pytest.mark.parametrize("kind", ["bytes-join", "dag-join", "enum-join", "callback-first"])
def test_folded_plan_never_reaches_json_when_preflight_fails(
    flags: Any, export: str, kind: str, validate_event: Any
) -> None:
    a = pl.scan_csv(BytesIO(b"x\n" + b"a" * 2_400_000 + b"\n"), schema={"x": pl.String})
    if kind == "dag-join":
        a = source(x=["a"])
        for _ in range(17):
            shared = a.cache()
            a = pl.concat([shared, shared])
    elif kind == "enum-join":
        dtype = pl.Enum(["z" * 2_400_000])
        a = (
            pl.Series("e", [None], dtype=dtype)
            .to_frame()
            .lazy()
            .select(pl.col("e").cast(pl.String).alias("x"))
        )
    if kind == "callback-first":
        callback = source("C", x=["z"]).map_batches(lambda df: df, schema={"x": pl.String})
        q = pl.concat([callback, a]).head(0)
    else:
        q = a.head(0).join(source("B", x=["a"]), on="x", how="left")
    q = configure(q.select(out=pl.len()), flags)
    with patch.object(type(q._ldf), "serialize_json", side_effect=ValueError("intercepted")) as spy:
        result = json.loads(getattr(q.lineage, export)())
    spy.assert_not_called()
    if export == "to_openlineage_json":
        validate_event(result)


@pytest.mark.parametrize("short", [False, True])
def test_filter_keeps_padding_inside_a_struct(short: bool, validate_event: Any) -> None:
    left = source(x=[1]).select(n=pl.int_range(3))
    c = (
        source("C", keep_c=[True, True, not short])
        .filter("keep_c")
        .select(c=pl.int_range(pl.len()))
    )
    inner = pl.concat([left, c], how="horizontal_extend").select(
        r=pl.int_range(pl.len()), s=pl.struct("c")
    )
    b = source("B", keep=[True] * 4).filter("keep")
    q = pl.concat([inner, b], how="horizontal_extend").filter(R.is_not_null())
    check(
        q.select(out=S.struct.field("c").null_count()),
        [int(short)],
        {"C.*", "C.keep_c"},
        validate_event,
        absent=set(),
    )


def test_bridge_literals_distinguish_null_strings_and_series(validate_event: Any) -> None:
    a = source(x=[1, 2, 3])
    for literal, count, refs in [
        (pl.lit(pl.Series([None], dtype=pl.Int64)), 3, {"A.*"}),
        (pl.lit(None, dtype=pl.String), 3, {"A.*"}),
        (pl.lit("None"), 0, set()),
    ]:
        q = a.with_columns(literal=literal).select(out=pl.col("literal").null_count())
        check(q, [count], refs, validate_event)
    check(
        a.filter(pl.lit(None, dtype=pl.Boolean)).select(out=X.sum()),
        [0],
        set(),
        validate_event,
    )
