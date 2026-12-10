import json
from random import Random
from typing import Any
from unittest.mock import patch

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure

X, Y, G, R, S = map(pl.col, ("x", "y", "g", "r", "s"))
WINDOW_MASK = {"A.*", "A.g"}
V = X.fill_null(0).shift(1).over(G, order_by=Y)


@pytest.mark.parametrize("flip", [False, True])
@pytest.mark.parametrize("transform", ["add", "cast", "abs", "fill", "sqrt", "project"])
def test_preserved_window_mask_keeps_positional_order(
    flip: bool, transform: str, validate_event: Any
) -> None:
    a = source(x=[2, 3], g=[0, 0], y=[2, 1] if flip else [1, 2])
    if transform == "project":
        a = a.with_columns(v=V).select("v")
        v = pl.col("v") + 1
    else:
        v = {
            "add": V + 1,
            "cast": V.cast(pl.Int32),
            "abs": V.abs(),
            "fill": V.fill_null(pl.lit(None)),
            "sqrt": V.sqrt(),
        }[transform]
    for selected, is_null in [
        (v.slice(0, 1), not flip),
        (v.get(0), not flip),
        (v.first(), not flip),
        (v.gather(0), not flip),
        (v.head(1), not flip),
        (v.tail(1), flip),
    ]:
        check(
            a.select(out=selected.null_count()),
            [int(is_null)],
            WINDOW_MASK | {"A.y"},
            validate_event,
        )
    check(a.select(out=v.count()), [1], WINDOW_MASK, validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_window_mask_changes_keep_position_dependencies(flip: bool, validate_event: Any) -> None:
    a = source(x=[300, 1], g=[0, 0], y=[2, 1] if flip else [1, 2], z=[1, 2])
    # A permissive cast can introduce nulls independently of the shift.
    check(
        a.select(out=V.cast(pl.Int8, strict=False).null_count()),
        [1 if flip else 2],
        WINDOW_MASK | {"A.x", "A.y"},
        validate_event,
    )
    # Intersecting two masks makes even a whole-column count order dependent.
    other = X.fill_null(0).shift(1).over(G, order_by="z")
    check(
        a.select(out=(V + other).count()),
        [int(not flip)],
        WINDOW_MASK | {"A.y", "A.z"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("flip", [False, True])
def test_window_mask_counts_ignore_permutation_when_validity_allows(
    flip: bool, validate_event: Any
) -> None:
    a = source(x=[2, 3], g=[0, 0], y=[2, 1] if flip else [1, 2], rank=[2, 1])
    for v in [
        V.sort(),
        V.sort_by("rank"),
        V.gather(pl.int_range(pl.len())),
        V.top_k(1),
        V.bottom_k(1),
    ]:
        check(a.select(out=v.count()), [1], WINDOW_MASK, validate_event)
    for nulls_last in [False, True]:
        sorted_v = V.sort(nulls_last=nulls_last)
        check(
            a.select(out=sorted_v.first().null_count()),
            [int(not nulls_last)],
            WINDOW_MASK,
            validate_event,
        )
        check(
            a.select(out=sorted_v.last().null_count()),
            [int(nulls_last)],
            WINDOW_MASK,
            validate_event,
        )
    check(
        a.select(out=V.sort_by("rank").first().count()),
        [int(not flip)],
        WINDOW_MASK | {"A.y", "A.rank"},
        validate_event,
    )


@pytest.mark.parametrize("n", [0, 3])
def test_nonnull_position_depends_on_availability(n: int, validate_event: Any) -> None:
    a = source(
        x=pl.Series([2, 3, 4][:n], dtype=pl.Int64),
        g=pl.Series([0, 0, 1][:n], dtype=pl.Int64),
        y=pl.Series([1, 2, 0][:n], dtype=pl.Int64),
    )
    flags = V.is_null()
    check(a.select(out=flags.first().null_count()), [int(n == 0)], {"A.*"}, validate_event)
    check(a.select(out=flags.first().count()), [int(n != 0)], {"A.*"}, validate_event)
    for index in [0, 2]:
        q = a.select(out=flags.get(index).count())
        if n:
            check(q, [1], {"A.*"}, validate_event)
        else:
            with pytest.raises(pl.exceptions.OutOfBoundsError):
                q.collect()


def test_nonnull_gather_tracks_height_beyond_the_first_index(validate_event: Any) -> None:
    a = source(x=[2, 3], g=[0, 0], y=[2, 1], k=[1, 2])
    joined = a.join(source("B", k=[1, 1]), on="k", how="left")
    flags = V.is_null()
    for expr in [flags.first().count(), flags.get(0).count()]:
        check(joined.select(out=expr), [1], {"A.*"}, validate_event)
    check(
        joined.select(out=flags.get(2).count()),
        [1],
        {"A.*", "A.k", "B.*", "B.k"},
        validate_event,
    )


def test_struct_validity_uses_container_confidence(validate_event: Any) -> None:
    a = source(x=[2, 3], y=[4, 5]).with_columns(s=pl.struct("x", "y"))
    recovered = pl.concat_list("s").list.agg(pl.element().gather_every(1).first())
    packed = pl.struct(clean=X, uncertain=recovered)
    for query, expected in [
        (a.select(out=packed.null_count()), [0]),
        (a.select(out=packed.has_nulls()), [False]),
        (a.with_columns(p=packed).select(out=pl.col("p").is_null()), [False, False]),
    ]:
        check(query, expected, set(), validate_event)
    check(
        a.select(out=recovered.null_count()),
        [0],
        set(),
        validate_event,
        confidence="inferred",
        absent=set(),
    )


@pytest.mark.parametrize("n", [0, 4])
def test_unordered_distinct_endpoints_and_float16_cast(n: int, validate_event: Any) -> None:
    a = source(
        x=pl.Series([7, None, 7, None][:n], dtype=pl.Int64),
        g=pl.Series([0, 1, 0, 1][:n], dtype=pl.Int64),
        y=pl.Series([3, 2, 1, 0][:n], dtype=pl.Int64),
    )
    for end, flag in [("first", X.is_first_distinct()), ("last", X.is_last_distinct())]:
        check(
            a.select(out=getattr(flag.over(G), end)()),
            [True if n else None],
            {"A.*"},
            validate_event,
        )
        check(
            a.select(out=getattr(flag.cast(pl.Float16), end)()),
            [1.0 if n else None],
            {"A.*"},
            validate_event,
        )
    check(
        a.select(out=X.is_first_distinct().over(G, order_by=Y).first()),
        [False if n else None],
        {"A.x", "A.g", "A.y"},
        validate_event,
    )


@pytest.mark.parametrize("n", [0, 4])
def test_constant_range_flags_in_window_mappings(n: int, validate_event: Any) -> None:
    a = source(
        g=pl.Series([0, 1, 0, 0][:n], dtype=pl.Int64),
        y=pl.Series([3, 2, 1, 0][:n], dtype=pl.Int64),
    )
    body = pl.int_range(pl.len()).is_first_distinct()
    flags = body.over(G, order_by=Y, mapping_strategy="explode")
    check(a.select(out=flags.last()), [True if n else None], {"A.*"}, validate_event)
    check(a.select(out=flags.all()), [True], set(), validate_event)
    if n:
        lists = body.over(G, order_by=Y, mapping_strategy="join")
        check(
            a.select(out=lists),
            [[True, True, True], [True], [True, True, True], [True, True, True]],
            WINDOW_MASK,
            validate_event,
        )
        check(a.select(out=lists.first()), [[True, True, True]], WINDOW_MASK, validate_event)


@pytest.mark.parametrize("how", ["left", "right"])
@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        (pl.Int64, [2, 0, 3]),
        (pl.List(pl.Int64), [[2], [0], [3]]),
        (pl.Array(pl.Int64, 1), [[2], [0], [3]]),
        (pl.Struct({"a": pl.Int64}), [{"a": 2}, {"a": 0}, {"a": 3}]),
        (pl.List(pl.Struct({"a": pl.Int64})), [[{"a": 2}], [{"a": 0}], [{"a": 3}]]),
    ],
)
def test_sorted_value_endpoints_survive_projection(
    how: str, dtype: Any, values: list[Any], validate_event: Any
) -> None:
    a = source(x=pl.Series(values, dtype=dtype), k=[1, 2, 3])
    b = source("B", k=[1, 1, 2, 4])
    joined = a.join(b, on="k", how="left") if how == "left" else b.join(a, on="k", how="right")
    for end, expected in [("first", values[1]), ("last", values[2])]:
        for query in [
            joined.select(out=getattr(X.sort_by(X), end)()),
            joined.select(s=X.sort()).select(out=getattr(S, end)()),
            joined.with_columns(s=X.sort()).select(out=getattr(S, end)()),
        ]:
            check(query, [expected], {"A.x"}, validate_event)


@pytest.mark.parametrize("n", [0, 3])
def test_sorted_constructed_struct_still_observes_emptiness(n: int, validate_event: Any) -> None:
    a = source(
        x=pl.Series([2, 0, 3][:n], dtype=pl.Int64),
        k=pl.Series([1, 2, 3][:n], dtype=pl.Int64),
    ).with_columns(s=pl.struct(X, pl.lit(7).alias("constant")))
    joined = a.join(source("B", k=[1, 1, 2, 4]), on="k", how="left")
    check(
        joined.select(out=S.sort().first().struct.field("constant")),
        [7 if n else None],
        {"A.*"},
        validate_event,
    )


@pytest.mark.parametrize(
    ("dtype", "values"),
    [
        (pl.Float16, [0.0, -0.0, 0.0]),
        (pl.Float64, [0.0, -0.0, 0.0]),
        (pl.List(pl.Float64), [[0.0], [-0.0], [0.0]]),
        (pl.Struct({"a": pl.Float64}), [{"a": 0.0}, {"a": -0.0}, {"a": 0.0}]),
    ],
)
def test_sorted_float_ties_keep_the_join_controls(
    dtype: Any, values: list[Any], validate_event: Any
) -> None:
    a = source(x=pl.Series(values, dtype=dtype), k=[1, 2, 3])
    joined = a.join(source("B", k=[1, 1, 2, 4]), on="k", how="left")
    check(
        joined.select(out=X.sort().first()),
        [values[0]],
        {"A.k", "B.k", "B.*"},
        validate_event,
        absent=set(),
    )


def test_conjunctive_filter_proves_each_null_rejection(validate_event: Any) -> None:
    a = source(r=[None, 1, 2], s=[1, 2, None], t=[3, 3, 3])
    b = source("B", keep=[True] * 4).filter("keep")
    padded = pl.concat([a, b], how="horizontal_extend")
    t = pl.col("t")
    for column in [R, S, t]:
        q = padded.filter(R.is_not_null() & (S.is_not_null() & (t > 0)))
        check(q.select(out=column.null_count()), [0], set(), validate_event)
    for column in [R, S]:
        q = padded.filter(R.is_not_null() | S.is_not_null())
        check(q.select(out=column.null_count()), [1], {"A.r", "A.s"}, validate_event, absent=set())


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
@pytest.mark.parametrize("join", [False, True])
@pytest.mark.parametrize("payload", ["binary", "flat", "nested"])
def test_folded_frame_serializer_budgets(
    flags: Any, export: str, join: bool, payload: str, validate_event: Any
) -> None:
    if payload == "binary":
        frame = pl.LazyFrame({"k": [1], "x": [Random(54).randbytes(512 * 1024)]})
        serializer = "serialize_json"
    elif payload == "flat":
        frame = pl.LazyFrame({"k": [""] * 140_000})
        serializer = "serialize_binary"
    else:
        frame = pl.LazyFrame({"k": [1], "x": [[""] * 140_000]})
        serializer = "serialize_binary"
    folded = frame.head(0).lineage.add_source(name="folded")
    if join:
        right = source("B", k=[""] if payload == "flat" else [1])
        folded = folded.join(right, on="k", how="left")
    q = configure(folded.select(out=pl.len()), flags)
    assert q.collect()["out"].item() == 0
    with patch.object(type(q._ldf), serializer, side_effect=ValueError("intercepted")) as spy:
        result = json.loads(getattr(q.lineage, export)())
    spy.assert_not_called()
    if export == "to_openlineage_json":
        validate_event(result)


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
def test_small_folded_join_reaches_serialization(
    flags: Any, export: str, validate_event: Any
) -> None:
    folded = pl.LazyFrame({"k": [1], "x": [b"a"]}).head(0).lineage.add_source(name="folded")
    q = configure(folded.join(source("B", k=[1]), on="k", how="left").select(out=pl.len()), flags)
    serialize = q._ldf.serialize_json
    with patch.object(type(q._ldf), "serialize_json", wraps=serialize) as spy:
        result = json.loads(getattr(q.lineage, export)())
    spy.assert_called_once()
    if export == "to_openlineage_json":
        validate_event(result)
