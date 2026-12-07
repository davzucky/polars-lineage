import json
from typing import Any

import polars as pl
import pytest
from polars.io.plugins import register_io_source
from test_frame_height import source
from test_round43 import check
from test_round48 import check_join_dataset

X, Y, K, R, V, J = map(pl.col, ["x", "y", "keep", "r", "v", "j"])
PAD = {"B.*", "B.keep"}
FLAGS = [pl.QueryOptFlags(), pl.QueryOptFlags.none()]


def configure(query: pl.LazyFrame, flags: Any) -> pl.LazyFrame:
    return pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
@pytest.mark.parametrize("with_dead_arm", [False, True])
@pytest.mark.parametrize("keep", [False, True])
def test_opaque_filter_uses_the_once_resolved_callback(
    flags: Any, export: str, with_dead_arm: bool, keep: bool, validate_event: Any
) -> None:
    calls = []
    base = source(a=[0], b=[int(keep)])

    def rewrite(frame: pl.LazyFrame, _: pl.Schema) -> pl.LazyFrame:
        calls.append("pipe")
        name = "b" if len(calls) == 1 else "a"
        return frame.filter(
            pl.col(name).map_batches(lambda values: values > 0, return_dtype=pl.Boolean).alias("p")
        )

    query = base.pipe_with_schema(rewrite)
    if with_dead_arm:
        query = pl.concat([base.head(0), query])
    query = query.select(out=pl.len())
    calls.clear()
    assert query.collect(optimizations=flags).item() == int(keep)
    assert calls == ["pipe"]
    calls.clear()
    result = json.loads(getattr(configure(query, flags).lineage, export)())
    assert calls == ["pipe"]
    expected = {"A.*", "A.b"}
    if with_dead_arm:
        expected.add("dataframe_2.*")
    if export == "to_json":
        field = result["fields"]["out"]
        assert field["confidence"] == "inferred"
        assert {f"{d['dataset']['name']}.{d['field']}" for d in field["input_fields"]} == expected
    else:
        validate_event(result)
        facet = result["outputs"][0]["facets"]["columnLineage"]
        assert {
            f"{d['name']}.{d['field']}" for d in facet["fields"]["out"]["inputFields"]
        } == expected


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
def test_folded_callback_and_large_input_preflight(
    flags: Any, export: str, monkeypatch: Any
) -> None:
    calls = []

    class Schema:
        def __call__(self) -> pl.Schema:
            calls.append("schema")
            return pl.Schema({"x": pl.Int64})

        def __reduce__(self) -> Any:
            calls.append("pickle-schema")
            return (dict, ())

    class Identity:
        def __call__(self, frame: pl.DataFrame) -> pl.DataFrame:
            calls.append("map")
            return frame

        def __reduce__(self) -> Any:
            calls.append("pickle-map")
            return (dict, ())

    def reader(*_: Any) -> Any:
        raise AssertionError("lineage executed the reader")

    for frame, expected in [
        (source(x=[1]).map_batches(Identity(), schema={"x": pl.Int64}), []),
        (register_io_source(reader, schema=Schema()), ["schema"]),
    ]:
        calls.clear()
        query = configure(frame.head(0).select(out=pl.len()), flags)
        json.loads(getattr(query.lineage, export)())
        assert calls == expected

    large = pl.DataFrame({"x": range(300_000)})
    assert large.estimated_size() > 2 * 1024 * 1024
    frame = large.lazy().select(X.map_batches(lambda s: s, return_dtype=pl.Int64))
    folded_frame = frame.head(0).select(out=pl.len())
    literal = pl.lit(pl.Series("payload", range(300_000)))
    folded_literal = source(x=[1]).select(literal).head(0).select(out=pl.len())

    def serialize(*_: Any) -> None:
        calls.append("serialize")
        raise AssertionError("oversized DSL reached serialization")

    monkeypatch.setattr(type(frame._ldf), "serialize_json", serialize)
    for folded in (folded_frame, folded_literal):
        calls.clear()
        result = json.loads(getattr(configure(folded, flags).lineage, export)())
        assert calls == []
        if export == "to_json":
            assert result["fields"]["out"]["confidence"] == "inferred"


def test_zero_slice_matches_sql_and_large_siblings(validate_event: Any) -> None:
    dead = source("Dead", x=[99]).head(0)
    live = source("Live", x=[1, 2])
    for zero in [
        dead,
        live.sql('SELECT "x" FROM self LIMIT 0'),
        live.sql("SELECT x FROM self LIMIT 0 OFFSET 1"),
    ]:
        for sibling in [live, live.sql("SELECT x FROM self")]:
            check(pl.concat([zero, sibling]).select(out=X.sum()), [3], {"Live.x"}, validate_event)
    large = source("Live", x=range(140_000))
    check(
        pl.concat([dead, large]).select(out=X.sum()),
        [sum(range(140_000))],
        {"Live.x"},
        validate_event,
    )
    ambiguous = dead.pipe_with_schema(lambda frame, _: frame)
    check(
        pl.concat([ambiguous, live]).select(out=X.sum()),
        [3],
        {"Live.x"},
        validate_event,
        confidence="inferred",
        absent={"Dead.x"},
    )


@pytest.mark.parametrize("keep", [False, True])
def test_sort_keys_that_set_height_invalidate_union_counts(keep: bool, validate_event: Any) -> None:
    dtype = pl.List(pl.Int64)
    a = source(x=[1], items=pl.Series([[7] if keep else []], dtype=dtype))
    b = pl.LazyFrame(schema={"x": pl.Int64, "items": dtype}).lineage.add_source(name="B")
    union = pl.concat([arm.select(j=X.is_not_null(), items="items") for arm in (a, b)])
    sorted_j = J.sort_by(pl.col("items").explode(empty_as_null=False))
    check(
        union.select(out=sorted_j.count()),
        [int(keep)],
        {"A.*", "A.items", "B.*", "B.items"},
        validate_event,
    )
    check(union.select(out=J.count()), [1], {"A.*", "B.*"}, validate_event)

    a = source(x=[4], keep=[keep])
    b = source("B", x=[5], keep=[True]).filter(X < 0)
    for value, reducer in [(X.is_not_null(), "count"), (pl.lit(None), "null_count")]:
        union = pl.concat([arm.with_columns(v=value) for arm in (a, b)])
        key = K.filter(K)
        query = union.select(out=getattr(V.sort_by(key), reducer)())
        check(query, [int(keep)], {"A.keep"}, validate_event, absent=set())
        plain_key = union.select(out=getattr(V.sort_by(K), reducer)())
        check(plain_key, [1], {"A.*", "B.*", "B.x"}, validate_event)


def test_null_boolean_filter_keeps_only_upstream_dataset_lineage(validate_event: Any) -> None:
    joined = source(k=[2]).join(source("B", k=[2]), on="k")
    dead = joined.filter(pl.lit(None, dtype=pl.Boolean))
    query = pl.concat([dead, source("C", k=[1])]).select(out=pl.col("k").sum())
    check(query, [1], {"C.k"}, validate_event)
    check_join_dataset(query, {"A.k", "B.k"}, validate_event)
    check(dead.select(out=pl.len()), [0], set(), validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_positional_null_counts_and_selection(flip: bool, validate_event: Any) -> None:
    a = source(x=[None, 2, 3], y=[1, 2, 3] if flip else [3, 2, 1], g=[0, 0, 1])
    shifted = X.fill_null(0).shift(1).over("g", order_by=Y)
    check(a.select(out=shifted.count()), [1], {"A.*", "A.g"}, validate_event)
    check(a.select(out=shifted.null_count()), [2], {"A.*", "A.g"}, validate_event)
    a = a.with_columns(g=pl.lit(0))
    check(a.select(out=shifted.null_count()), [1], {"A.*"}, validate_event)

    a = source(x=[1, 2], keep=[flip, not flip])
    reversed_mask = a.with_columns(v=X.fill_null(0).shift(1).reverse()).filter(K)
    check(reversed_mask.select(out=V.count()), [int(flip)], {"A.*", "A.keep"}, validate_event)

    a = source(x=[1, 2], g=[0, 0], y=[1, 0] if flip else [0, 1], keep=[True, False])
    selected = a.with_columns(v=shifted).filter(K).select(out=V.count())
    check(selected, [int(flip)], {"A.g", "A.keep", "A.y"}, validate_event, absent={"A.x"})


@pytest.mark.parametrize("extend", [False, True])
def test_padding_precision_and_null_retaining_predicates(extend: bool, validate_event: Any) -> None:
    left = source(x=[1, 2, 3]).select(r=pl.int_range(3))
    right = source("B", keep=[True, True, True, extend]).filter(K)
    frame = pl.concat([left, right], how="horizontal_extend")

    for expr, expected in [
        (((R + 2) * 3).arg_max(), 2),
        (((R * 2) * 3).arg_max(), 2),
        ((-(R - 2) + 1).arg_max(), 0),
        (pl.coalesce(R, pl.lit(None), pl.lit(None)).count(), 3),
        (pl.coalesce(pl.lit(None), R, pl.lit(None)).count(), 3),
    ]:
        check(frame.select(out=expr), [expected], set(), validate_event)
    check(
        frame.with_columns(t=R + 2).select(out=(pl.col("t") * 3).arg_max()),
        [2],
        set(),
        validate_event,
    )
    for reducer, expected in [(pl.len(), 2), (R.count(), 2), (R.null_count(), 0)]:
        check(frame.filter(R < 2).select(out=reducer), [expected], set(), validate_event)
    for predicate, value in [
        (R.is_null(), int(extend)),
        (R.fill_null(0) < 2, 2 + extend),
        (R.eq_missing(None), int(extend)),
    ]:
        check(frame.filter(predicate).select(out=pl.len()), [value], PAD, validate_event)
        check(
            frame.filter(predicate).select(out=R.null_count()), [int(extend)], PAD, validate_event
        )
    check(frame.select(out=pl.coalesce(pl.lit(0), R).count()), [3 + extend], PAD, validate_event)


@pytest.mark.parametrize("keep", [False, True])
def test_union_casts_null_rejection_and_shift_boundaries(keep: bool, validate_event: Any) -> None:
    nulls = source(x=[4, 5]).join_where(source("B", j=[9]).head(0), X < J, how="left").select("j")
    valid = (
        source("C", v=[4, None], keep=[keep] * 2).filter(K).select(j=V.is_not_null().cast(pl.Int64))
    )
    union = pl.concat([nulls, valid])
    c_rows = {"C.*", "C.keep"}
    for frame, expr, expected, refs in [
        (union, J.cast(pl.Int128).null_count(), 2, {"A.*"}),
        (union, J.cast(pl.Int128).count(), 2 * keep, c_rows),
        (union.filter(J.is_not_null()), J.count(), 2 * keep, c_rows),
        (union.filter(J.is_not_null()), pl.len(), 2 * keep, c_rows),
        (union.filter(J.is_not_null()), J.null_count(), 0, set()),
        (union, J.shift(1).count(), int(keep), c_rows),
        (pl.concat([valid, nulls]), J.shift(-1).count(), int(keep), c_rows),
    ]:
        check(frame.select(out=expr), [expected], refs, validate_event)
    check(
        union.select(out=J.shift(-3).count()),
        [int(keep)],
        {"A.*"} | c_rows,
        validate_event,
        absent=set(),
    )
    check(
        union.filter(J.fill_null(0) < 2).select(out=pl.len()),
        [2 + 2 * keep],
        {"A.*"} | c_rows,
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("flip", [False, True])
def test_ordered_window_does_not_assume_union_arm_order(flip: bool, validate_event: Any) -> None:
    a = source(y=[2 if flip else 0]).select(y=Y, j=pl.lit(None, dtype=pl.Int64))
    c = source("C", y=[1]).select(y=Y, j=pl.lit(1, dtype=pl.Int64))
    union = pl.concat([a, c])
    query = union.select(out=J.shift(1).count().over(pl.lit(0), order_by=Y))
    check(query, [int(flip)] * 2, {"A.y", "C.y"}, validate_event, absent=set())


def test_true_integer_division_produces_nan_without_nulls(validate_event: Any) -> None:
    a = source(x=[None, 1, 2])
    mask = X.is_not_null().cast(pl.Int64)
    ratio = mask / mask
    df = a.select(r=ratio).collect()
    assert df.schema["r"] == pl.Float64 and df["r"].is_nan().to_list() == [True, False, False]
    check(a.select(out=(ratio % ratio).null_count()), [0], set(), validate_event)
    for expr in (mask // mask, mask % mask):
        check(a.select(out=expr.null_count()), [1], {"A.x"}, validate_event)


@pytest.mark.parametrize("op,end", [("is_first_distinct", "first"), ("is_last_distinct", "last")])
def test_distinct_flags_keep_end_and_multiset_through_projection_and_cast(
    op: str, end: str, validate_event: Any
) -> None:
    a = source(x=[1, 2, 2], y=[2, 1, 0], keep=[True, True, False]).sort(Y)
    flag = getattr(X, op)()
    for expr, expected in [(flag, True), (flag.cast(pl.Int64), 1)]:
        for projected in [a.select(v=expr), a.with_columns(v=expr)]:
            check(projected.select(out=getattr(V, end)()), [expected], {"A.*"}, validate_event)
            for agg, value, refs in [
                ("mean", 2 / 3, {"A.*", "A.x"}),
                ("min", 0, {"A.*", "A.x"}),
                ("max", 1, {"A.*"}),
            ]:
                check(projected.select(out=getattr(V, agg)()), [value], refs, validate_event)
    for reduced in [a.with_columns(v=flag).filter(K), a.with_columns(v=flag).slice(1, 1)]:
        query = reduced.select(out=V.min())
        check(query, query.collect()["out"].to_list(), {"A.x", "A.y"}, validate_event, absent=set())
    query = a.select(out=flag.cast(pl.Int64).sum())
    check(query, [2], {"A.x"}, validate_event)
    steps = json.loads(query.lineage.to_json())["fields"]["out"]["input_fields"][0][
        "transformations"
    ]
    assert {(s["subtype"], s["description"]) for s in steps} == {
        (
            "TRANSFORMATION",
            "BooleanFunction.IsFirstDistinct"
            if end == "first"
            else "BooleanFunction.IsLastDistinct",
        ),
        ("TRANSFORMATION", "cast to Int64"),
        ("AGGREGATION", "sum of distinct flags"),
    }


def test_grouped_reverse_commutes_only_with_aligned_binary_inputs(validate_event: Any) -> None:
    a = source(x=[-2, 3, -5], y=[7, 11, 13], g=[0, 0, 1])
    for plain, reversed_pred in [
        (X < 0, (X.reverse() < 0).reverse()),
        (X + Y > 0, (X.reverse() + Y.reverse() > 0).reverse()),
    ]:
        group = a.group_by("g", maintain_order=True).agg(
            l=X.filter(plain), r=Y.filter(reversed_pred)
        )
        query = group.explode("l", "r", empty_as_null=False).select(
            out=(pl.col("l") * pl.col("r")).sum()
        )
        check(query, query.collect()["out"].to_list(), {"A.x", "A.y"}, validate_event)

    group = a.group_by("g", maintain_order=True).agg(
        l=X.filter(X + Y > 0), r=Y.filter((X.reverse() + Y > 0).reverse())
    )
    query = group.explode("l", "r", empty_as_null=False).select(
        out=(pl.col("l") * pl.col("r")).sum()
    )
    check(query, [-46], {"A.g", "A.x", "A.y"}, validate_event)


@pytest.mark.parametrize("cached_schema", [False, True])
def test_lazy_sink_keeps_resolved_opaque_filter_without_writing(
    tmp_path: Any, validate_event: Any, cached_schema: bool
) -> None:
    calls = []
    path = tmp_path / "result.parquet"

    def rewrite(frame: pl.LazyFrame, _: pl.Schema) -> pl.LazyFrame:
        calls.append("pipe")
        name = "b" if len(calls) == 1 else "a"
        return frame.filter(pl.col(name).map_batches(lambda s: s > 0, return_dtype=pl.Boolean))

    frame = source(a=[0], b=[1]).pipe_with_schema(rewrite)
    sink = frame.select(out=pl.len()).sink_parquet(path, lazy=True)
    if cached_schema:
        sink.collect_schema()
    for flags in FLAGS:
        query = configure(sink, flags)
        calls.clear()
        row = json.loads(query.lineage.to_json())["fields"]["out"]
        assert calls == ["pipe"]
        assert {f"{d['dataset']['name']}.{d['field']}" for d in row["input_fields"]} == {
            "A.*",
            "A.b",
        }
        calls.clear()
        event = json.loads(query.lineage.to_openlineage_json())
        validate_event(event)
        assert calls == ["pipe"]
        assert not path.exists()


@pytest.mark.parametrize("extend", [False, True])
def test_wrapped_integer_chains_match_projected_extrema(extend: bool, validate_event: Any) -> None:
    left = source(x=[1, 2, 3]).select(r=pl.int_range(3, dtype=pl.Int8))
    right = source("B", keep=[True, True, True, extend]).filter(K)
    frame = pl.concat([left, right], how="horizontal_extend")
    for inner, multiplier, expected_refs in [
        (R * pl.lit(64, dtype=pl.Int8), 2, PAD),
        (R + pl.lit(127, dtype=pl.Int8), 3, set()),
    ]:
        multiplier_expr = pl.lit(multiplier, dtype=pl.Int8)
        check(
            frame.select(out=(inner * multiplier_expr).arg_min()),
            [1],
            expected_refs,
            validate_event,
        )
        projected = frame.with_columns(v=inner).select(out=(V * multiplier_expr).arg_min())
        check(projected, [1], expected_refs, validate_event)
