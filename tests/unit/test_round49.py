import json
from typing import Any

import polars as pl
import pytest
from polars.io.plugins import register_io_source
from test_frame_height import source
from test_round43 import check
from test_round48 import check_join_dataset

X, Y, K, R, V = map(pl.col, ["x", "y", "keep", "r", "v"])
PAD = {"B.*", "B.keep"}


@pytest.mark.parametrize("alias", ["ordinary", "__polars_lineage_zero_slice__"])
def test_false_filter_keeps_join_metadata(alias: str, validate_event: Any) -> None:
    joined = source(k=[2]).join(source("B", k=[2]), on="k")
    dead = joined.filter(pl.lit(False).alias(alias))
    query = pl.concat([dead, source("C", k=[1])]).select(out=pl.col("k").sum())
    check(query, [1], {"C.k"}, validate_event)
    check_join_dataset(query, {"A.k", "B.k"}, validate_event)
    check(dead.select(out=pl.len()), [0], set(), validate_event)


@pytest.mark.parametrize("split", [False, True])
def test_window_shift_counts_nulls_per_partition(split: bool, validate_event: Any) -> None:
    frame = source(x=[4, 5, 6], g=[0, 1, 2] if split else [0, 0, 0])
    shift = X.fill_null(0).shift(1)
    window = shift.over("g")
    check(frame.select(out=window.count()), [0 if split else 2], {"A.*", "A.g"}, validate_event)
    check(
        frame.select(out=window.null_count()), [3 if split else 1], {"A.*", "A.g"}, validate_event
    )
    check(frame.select(out=shift.over(pl.lit(1)).count()), [2], {"A.*"}, validate_event)


@pytest.mark.parametrize("extend", [False, True])
def test_window_ties_keep_padding_dependencies(extend: bool, validate_event: Any) -> None:
    left = source(g=[0, 1, 0, 1]).select(r=pl.int_range(pl.len()).over("g"))
    right = source("B", keep=[True] * 4 + [extend] * 12).filter(K)
    query = pl.concat([left, right], how="horizontal_extend").sort(R, nulls_last=True)
    for agg in [R.arg_min(), R.arg_max()]:
        expr = query.select(out=agg)
        check(expr, expr.collect()["out"].to_list(), PAD | {"A.g"}, validate_event, absent=set())


@pytest.mark.parametrize("extend", [False, True])
def test_projected_unique_extrema_and_padding(extend: bool, validate_event: Any) -> None:
    left = source(x=[4, 5, 6]).select(r=pl.int_range(3))
    right = source("B", keep=[True, True, True, extend]).filter(K)
    frame = pl.concat([left, right], how="horizontal_extend")
    for expr, expected in [
        (R, 2),
        (-R, 0),
        (R + 2, 2),
        (R - 2, 2),
        (R * -3, 0),
        (R.cast(pl.Int128), 2),
    ]:
        for projected in [frame.with_columns(v=expr), frame.select(v=expr)]:
            check(projected.select(out=V.arg_max()), [expected], set(), validate_event)
    for expr in [
        R.backward_fill(),
        pl.coalesce(R, pl.lit(None)),
        R.fill_null(pl.lit(None)),
        pl.when(K).then(R).otherwise(R),
        pl.when(K).then(R).otherwise(-R),
    ]:
        check(frame.select(out=expr.count()), [3], set(), validate_event)
    check(frame.select(out=R.forward_fill().count()), [3 + extend], PAD, validate_event)
    # Clipping produces ties and must keep the padding controls.
    query = frame.with_columns(v=R.clip(upper_bound=1)).select(out=V.arg_max())
    check(query, query.collect()["out"].to_list(), PAD, validate_event, absent=set())


@pytest.mark.parametrize("keep_first", [False, True])
def test_filtered_shift_mask_uses_positions_and_predicate(
    keep_first: bool, validate_event: Any
) -> None:
    frame = source(x=[None, 2], keep=[keep_first, not keep_first])
    shifted = frame.with_columns(v=X.fill_null(0).shift(1))
    check(
        shifted.filter(K).select(out=V.count()),
        [int(not keep_first)],
        {"A.*", "A.keep"},
        validate_event,
    )


@pytest.mark.parametrize("keep", [False, True])
def test_union_counts_use_only_contributing_arms(keep: bool, validate_event: Any) -> None:
    left = (
        source(x=[4, 5])
        .join_where(source("B", j=[9]).head(0), X < pl.col("j"), how="left")
        .select("j")
    )
    right = (
        source("C", v=[4, None], keep=[keep] * 2).filter(K).select(j=V.is_not_null().cast(pl.Int64))
    )
    union = pl.concat([left, right])
    j = pl.col("j")
    check(union.select(out=j.null_count()), [2], {"A.*"}, validate_event)
    check(union.select(out=j.count()), [2 if keep else 0], {"C.*", "C.keep"}, validate_event)
    query = union.filter(j.is_not_null()).select(out=j.null_count())
    check(query, [0], set(), validate_event)


def test_float_arithmetic_keeps_nan_non_null(validate_event: Any) -> None:
    frame = source(x=[1, None, 1])
    d = X.is_not_null().cast(pl.Float64) - 1.0
    for expr in [d % d, d // d, d / d, 7 % (d * d)]:
        check(frame.select(out=expr.null_count()), [0], set(), validate_event)
    divisor = X.is_not_null().cast(pl.Int64)
    check(frame.select(out=(7 % divisor).null_count()), [1], {"A.x"}, validate_event, absent=set())


@pytest.mark.parametrize("op", ["is_first_distinct", "is_last_distinct"])
def test_distinct_flags_preserve_multiset_count(op: str, validate_event: Any) -> None:
    frame = source(x=[1, 1, None], y=[2, 1, 0], keep=[True, False, True]).sort(Y)
    mask = getattr(X, op)()
    for expr in [mask, mask.cast(pl.Int64)]:
        for projected in [frame.select(v=expr), frame.with_columns(v=expr)]:
            check(projected.select(out=V.sum()), [2], {"A.x"}, validate_event)
    check(frame.select(out=mask.cast(pl.Int64).sum()), [2], {"A.x"}, validate_event)
    end = "first" if op == "is_first_distinct" else "last"
    check(frame.select(out=getattr(mask, end)()), [True], {"A.*"}, validate_event)
    other_end = "last" if end == "first" else "first"
    control = frame.select(out=getattr(mask, other_end)())
    check(control, control.collect()["out"].to_list(), {"A.x", "A.y"}, validate_event)
    for reduced in [
        frame.with_columns(v=mask).filter(K),
        frame.with_columns(v=mask).slice(1, 1),
    ]:
        query = reduced.select(out=V.sum())
        check(query, query.collect()["out"].to_list(), {"A.x", "A.y"}, validate_event, absent=set())


def test_group_filter_identity_commutes_reverse_with_not(validate_event: Any) -> None:
    frame = source(x=[-2, 3, -5], y=[7, 11, 13], keep=[True, False, True], g=[0, 1, 0])
    grouped = frame.group_by("g", maintain_order=True).agg(
        a=X.filter(~K), b=Y.filter((~K.reverse()).reverse())
    )
    flat = grouped.explode("a", "b", empty_as_null=False)
    check(
        flat.select(out=(pl.col("a") * pl.col("b")).sum()),
        [33],
        {"A.x", "A.y", "A.keep"},
        validate_event,
    )


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
def test_opaque_recovery_does_not_repeat_schema_callback(flags: Any, export: str) -> None:
    calls = []

    def schema() -> pl.Schema:
        calls.append("schema")
        return pl.Schema({"x": pl.Int64})

    def reader(*args: Any) -> Any:
        raise AssertionError("reader invoked during lineage export")

    custom = register_io_source(reader, schema=schema)
    query = pl.concat([custom, pl.LazyFrame(schema={"x": pl.Int64})]).select(
        out=X.map_batches(lambda s: s, return_dtype=pl.Int64).sum()
    )
    configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
    calls.clear()
    json.loads(getattr(configured.lineage, export)())
    assert calls == ["schema"]


def test_zero_slice_does_not_shift_opaque_filter_scope(validate_event: Any) -> None:
    left = source("B", a=[1], b=[0])
    right = source("C", a=[0], b=[1])

    def pred(expr: pl.Expr) -> pl.Expr:
        return expr.map_batches(lambda s: s > 0, return_dtype=pl.Boolean).alias("p")

    query = pl.concat(
        [
            left.head(0),
            left.filter(pred(pl.col("a"))),
            right.filter(pred(pl.col("b"))),
        ]
    ).select(out=pl.len())
    check(
        query,
        [2],
        {"B.*", "B.a", "C.*", "C.b"},
        validate_event,
        confidence="inferred",
        absent={"C.a"},
    )


def test_folded_zero_slice_is_distinct_from_ordinary_empty_scan(validate_event: Any) -> None:
    left = pl.LazyFrame({"x": [9]})
    live = source("Live", x=[3])
    for arm in [
        left.head(0),
        left.tail(0),
        left.slice(4, 0),
        left.sql("SELECT x FROM self LIMIT 0"),
        left.top_k(0, by="x"),
        left.bottom_k(0, by="x"),
        pl.LazyFrame.deserialize(left.head(0).serialize()),
        left.head(0).cache(),
    ]:
        check(pl.concat([arm, live]).select(out=X.sum()), [3], {"Live.x"}, validate_event)
    for empty in [pl.LazyFrame(schema={"x": pl.Int64}), left.head(0).collect().lazy()]:
        check(
            pl.concat([empty, live]).select(out=X.sum()),
            [3],
            {"dataframe_0.x", "Live.x"},
            validate_event,
        )


def test_schema_pipe_can_replace_a_zero_slice_with_an_ordinary_scan(validate_event: Any) -> None:
    zero = source(x=[9]).head(0)
    # Both callbacks expose an empty scan to the visitor. It cannot establish
    # whether the callback returned the input or manufactured a new scan.
    for callback in [lambda lf, _: lf, lambda *_: pl.LazyFrame(schema={"x": pl.Int64})]:
        arm = zero.pipe_with_schema(callback)
        query = pl.concat([arm, source("Live", x=[3])]).select(out=X.sum())
        dataframes = {"dataframe_2.x", "dataframe_3.x"}
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
            field = json.loads(configured.lineage.to_json())["fields"]["out"]
            assert any(
                f"{dep['dataset']['name']}.{dep['field']}" in dataframes
                for dep in field["input_fields"]
            )
        check(query, [3], {"Live.x"}, validate_event, confidence="inferred", absent={"A.x"})


def test_folded_slice_works_before_import_and_keeps_native_methods() -> None:
    import subprocess
    import sys

    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import inspect
import json
import pickle
import polars as pl

frame = pl.LazyFrame({"x": [9]})
ldf = type(frame._ldf)
methods = (ldf.slice, ldf.tail, pl.LazyFrame.slice, pl.LazyFrame.tail, pickle.dumps)
signatures = [inspect.signature(method) for method in methods]
zero = [frame.head(0), frame.tail(0), frame.slice(4, 0)]
zero.append(pl.LazyFrame.deserialize(zero[0].serialize()))

import polars_lineage

for query in zero:
    reduced = query.select(out=pl.col("x").sum())
    assert not json.loads(reduced.lineage.to_json())["fields"]["out"]["input_fields"]
    facet = json.loads(reduced.lineage.to_openlineage_json())["outputs"][0]["facets"]
    assert not facet["columnLineage"]["fields"]["out"]["inputFields"]
assert methods == (ldf.slice, ldf.tail, pl.LazyFrame.slice, pl.LazyFrame.tail, pickle.dumps)
assert signatures == [inspect.signature(method) for method in methods]
assert pickle.loads(pickle.dumps(pickle.dumps)) is pickle.dumps
assert pickle.loads(pickle.dumps({"key": 1})) == {"key": 1}
""",
        ],
        check=True,
    )
