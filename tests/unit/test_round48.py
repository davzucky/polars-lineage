import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from polars.io.plugins import register_io_source
from test_frame_height import source
from test_round43 import check

X, Y, K, R, V = map(pl.col, ["x", "y", "keep", "r", "v"])
PAD = {"B.*", "B.keep"}


@pytest.mark.parametrize("populated", [False, True])
def test_callback_created_csv_is_a_source(
    populated: bool, tmp_path: Path, validate_event: Any
) -> None:
    path = tmp_path / "input.csv"
    path.write_text("x\n9\n" if populated else "x\n")
    empty = pl.LazyFrame(schema={"x": pl.Int64})
    query = empty.pipe_with_schema(lambda *_: pl.read_csv(path, schema={"x": pl.Int64}).lazy())
    check(
        query.select(out=X.sum()),
        [9 if populated else 0],
        {"dataframe_1.x"},
        validate_event,
        confidence="exact" if populated else "inferred",
    )


def test_cached_zero_slice_and_ordinary_empty_scan(validate_event: Any) -> None:
    live = source("Live", x=[3])
    folded = source(x=[9]).head(0).cache()
    ordinary = pl.LazyFrame(schema={"x": pl.Int64}).cache()
    check(pl.concat([folded, live]).select(out=X.sum()), [3], {"Live.x"}, validate_event)
    query = pl.concat([ordinary, live]).select(out=X.sum())
    check(query, [3], {"dataframe_0.x", "Live.x"}, validate_event)


@pytest.mark.parametrize("flags", [pl.QueryOptFlags(), pl.QueryOptFlags.none()])
@pytest.mark.parametrize("export", ["to_json", "to_openlineage_json"])
def test_empty_scan_sibling_uses_one_schema_callback(flags: Any, export: str) -> None:
    calls = []

    def schema() -> pl.Schema:
        calls.append("schema")
        return pl.Schema({"x": pl.Int64})

    def reader(*args: Any) -> Any:
        raise AssertionError("reader invoked during lineage export")

    custom = register_io_source(reader, schema=schema)
    query = pl.concat([custom, pl.LazyFrame(schema={"x": pl.Int64})])
    configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
    calls.clear()
    json.loads(getattr(configured.lineage, export)())
    assert calls == ["schema"]


@pytest.mark.parametrize("extend", [False, True])
def test_padded_masks_and_shift_use_full_height(extend: bool, validate_event: Any) -> None:
    left = source(x=[4, None, 2]).select(X, r=pl.int_range(3))
    right = source("B", keep=[True] * 3 + [extend] * 2).filter(K)
    padded = pl.concat([left, right], how="horizontal_extend")
    n = 3 + 2 * extend
    coalesced = pl.coalesce(X.shift(1), 0)
    filled = X.shift(1).fill_null(1)
    matched = X.shift(1).eq_missing(None).cast(pl.Int64)
    selected = pl.when(X.shift(1).is_not_null()).then(X.shift(1)).otherwise(0)
    for expr in [coalesced, filled, matched, selected]:
        check(
            padded.select(out=expr.is_not_null().cast(pl.Int64).abs().sum()),
            [n],
            PAD,
            validate_event,
            absent={"A.x"},
        )
        check(
            padded.with_columns(v=expr).select(out=V.shift(1).count()),
            [n - 1],
            PAD,
            validate_event,
            absent={"A.x"},
        )
    check(
        padded.select(out=X.cast(pl.Null, strict=False).is_null().cast(pl.Int64).abs().sum()),
        [n],
        PAD,
        validate_event,
        absent={"A.x"},
    )
    check(
        padded.select(out=X.shift(1).count()),
        [1 if not extend else 2],
        {"A.x"} | PAD,
        validate_event,
        absent=set(),
    )
    for extrema, position in [(R.arg_min(), 0), (R.arg_max(), 2)]:
        check(padded.select(out=extrema), [position], set(), validate_event)


@pytest.mark.parametrize("extend", [False, True])
def test_constant_reduction_uses_actual_nonempty_proof(extend: bool, validate_event: Any) -> None:
    left = source(x=[2], a=[False]).filter("a")
    right = source("B", keep=[extend]).filter(K)
    padded = pl.concat([left, right], how="horizontal_extend")
    mask = X.fill_null(0).is_not_null().cast(pl.Int64)
    zeros = X.fill_null(0).is_null().cast(pl.Int64)
    for expr in [mask.min(), mask.max(), mask.mean(), mask.median()]:
        check(padded.select(out=expr), [1 if extend else None], PAD, validate_event, absent={"A.x"})
    check(
        padded.select(out=zeros.product()), [int(not extend)], PAD, validate_event, absent={"A.x"}
    )

    anchored = pl.concat(
        [source(x=[4, None, 2]).select(X, r=pl.int_range(3)), right],
        how="horizontal_extend",
    )
    for frame in [
        anchored,
        anchored.with_columns(extra=pl.lit(0)),
        pl.concat([anchored, anchored]),
    ]:
        for expr in [mask.abs().min(), mask.abs().product(), mask.cast(pl.Boolean).min()]:
            check(frame.select(out=expr), [1], set(), validate_event)
        for expr in [V.min(), V.abs().product()]:
            check(frame.with_columns(v=mask).select(out=expr), [1], set(), validate_event)


@pytest.mark.parametrize(
    "math_expr",
    [
        lambda d: d.sin(),
        lambda d: d.cos(),
        lambda d: d.tan(),
        lambda d: d.arcsin(),
        lambda d: d.arccos(),
        lambda d: d.arctan(),
        lambda d: d.sinh(),
        lambda d: d.cosh(),
        lambda d: d.tanh(),
        lambda d: d.exp(),
        lambda d: d.log(),
        lambda d: d.log10(),
        lambda d: d.log1p(),
        lambda d: d.sqrt(),
        lambda d: d.cbrt(),
        lambda d: d.abs(),
        lambda d: d.floor(),
        lambda d: d.ceil(),
        lambda d: d.round(),
        lambda d: d.sign(),
    ],
)
def test_numeric_kernels_preserve_null_masks(math_expr: Any, validate_event: Any) -> None:
    frame = source(y=[None, 3, -3])
    divisor = math_expr(Y.is_not_null().cast(pl.Float64))
    check(frame.select(out=(7 // divisor).null_count()), [0], set(), validate_event)
    check(
        frame.select(out=(7 % math_expr(Y.cast(pl.Float64))).null_count()),
        [1],
        {"A.y"},
        validate_event,
        absent=set(),
    )


def test_integer_sqrt_and_nullable_clip_bounds(validate_event: Any) -> None:
    frame = source(y=[None, 3, -3], z=[None, -1, None])
    z = pl.col("z")
    a = Y.is_not_null().cast(pl.Int64).sqrt()
    b = Y.is_not_null().cast(pl.Float64).clip(z, z)
    for divisor in (a, b):
        check(frame.select(out=(7 % divisor).null_count()), [0], set(), validate_event)
    check(
        frame.select(out=(7 // Y.cast(pl.Float64).clip(z, z)).null_count()),
        [1],
        {"A.y"},
        validate_event,
        absent={"A.z"},
    )
    out = pl.select(
        sqrt=pl.lit(-1, dtype=pl.Int64).sqrt(),
        log=pl.lit(-1.0).log(),
        clip=pl.lit(2.0).clip(None, None),
    )
    assert out.schema["sqrt"] == pl.Float64
    assert out.select(pl.col("sqrt").is_nan(), pl.col("log").is_nan(), "clip").row(0) == (
        True,
        True,
        2.0,
    )


@pytest.mark.parametrize(
    "op", ["is_first_distinct", "is_last_distinct", "is_unique", "is_duplicated"]
)
def test_distinct_flags_are_boolean_even_for_nulls(op: str, validate_event: Any) -> None:
    frame = source(x=[None, 3, 3, None], y=[3, 1, 2, 0], g=[1, 1, 2, 2])
    mask = getattr(X, op)()
    check(frame.select(out=mask.null_count()), [0], set(), validate_event)
    check(frame.select(out=mask.count()), [4], {"A.*"}, validate_event)
    flat = frame.group_by("g", maintain_order=True).agg(v=mask).explode("v", empty_as_null=False)
    check(flat.select(out=V.null_count()), [0], set(), validate_event)
    check(flat.select(out=V.count()), [4], {"A.*"}, validate_event)
    if op in ("is_first_distinct", "is_last_distinct"):
        sorted_frame = frame.sort("y")
        check(sorted_frame.select(out=mask.sum()), [2], {"A.x"}, validate_event, absent={"A.y"})
        check(
            sorted_frame.select(out=mask.first()),
            [op == "is_first_distinct"],
            {"A.*"} if op == "is_first_distinct" else {"A.x", "A.y"},
            validate_event,
            absent=set(),
        )


@pytest.mark.parametrize("flip", [False, True])
def test_grouped_row_and_predicate_identities(flip: bool, validate_event: Any) -> None:
    frame = source(
        x=[-2, 3, -5], y=[7, 11, 13], keep=[True, False, True], g=[0, 1, 0] if flip else [0, 0, 1]
    ).select(pl.all(), r=pl.int_range(3))
    groups = frame.group_by("g", maintain_order=True)
    for p1, p2 in [
        (K, K.reverse().reverse()),
        (K & (Y > 0), (Y > 0) & K),
        (K | (Y < 0), (Y < 0) | K),
    ]:
        flat = groups.agg(a=X.filter(p1), b=Y.filter(p2)).explode("a", "b", empty_as_null=False)
        check(
            flat.select(out=(pl.col("a") * pl.col("b")).sum()),
            [-79],
            {"A.x", "A.y", "A.keep"},
            validate_event,
        )
    flat = groups.agg(v=X.reverse().abs().reverse() * Y).explode("v", empty_as_null=False)
    check(flat.select(out=V.sum()), [112], {"A.x", "A.y"}, validate_event)
    control = groups.agg(v=X.reverse().abs() * Y).explode("v", empty_as_null=False)
    check(control.select(out=V.sum()), [94 if flip else 108], {"A.g", "A.x", "A.y"}, validate_event)


def check_join_dataset(query: pl.LazyFrame, refs: set[str], validate_event: Any) -> None:
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        direct = json.loads(configured.lineage.to_json())["dataset_lineage"]
        event = json.loads(configured.lineage.to_openlineage_json())
        validate_event(event)
        facet = event["outputs"][0]["facets"]["columnLineage"]["dataset"]
        for dependencies in (direct, facet):
            assert {
                f"{dep.get('dataset', dep)['name']}.{dep['field']}"
                for dep in dependencies
                if any(
                    t["type"] == "INDIRECT" and t["subtype"] == "JOIN"
                    for t in dep["transformations"]
                )
            } == refs


@pytest.mark.parametrize("how", ["left", "full", "inner"])
def test_empty_predicate_join_retains_join_metadata(how: Any, validate_event: Any) -> None:
    left = source(x=[3, 4])
    right = source("B", j=[5])
    predicate = X < pl.col("j")
    empty = left.join_where(right.head(0), predicate, how=how)
    check(empty.select(out=pl.col("j").count()), [0], set(), validate_event)
    check(
        empty.select(out=pl.col("j").null_count()),
        [0 if how == "inner" else 2],
        set() if how == "inner" else {"A.*"},
        validate_event,
    )
    check_join_dataset(empty.select(out=pl.len()), {"A.x"}, validate_event)

    nonempty = left.join_where(right, predicate, how=how)
    check(
        nonempty.select(out=pl.col("j").count()),
        [2],
        {"A.x", "B.j"},
        validate_event,
        confidence="inferred" if how == "left" else "exact",
        absent=set(),
    )
    check_join_dataset(nonempty.select(out=pl.len()), {"A.x", "B.j"}, validate_event)


def test_union_retains_empty_join_dataset_metadata(validate_event: Any) -> None:
    empty = source(k=[3]).join(source("B", k=[2]).head(0), on="k")
    query = pl.concat([empty, source("Live", k=[8])]).select(out=pl.col("k").sum())
    check(query, [8], {"Live.k"}, validate_event)
    check_join_dataset(query, {"A.k"}, validate_event)


@pytest.mark.parametrize("extend", [False, True])
def test_unique_extrema_and_noninjective_controls(extend: bool, validate_event: Any) -> None:
    left = (
        source(x=[1, 2, 3])
        .select(X, r=pl.int_range(3), t=pl.linear_space(0, 1, 3), s=pl.linear_space(1, 1, 3))
        .with_row_index("i")
    )
    right = source("B", keep=[True] * 3 + [extend] * 2).filter(K)
    padded = pl.concat([left, right], how="horizontal_extend")
    for expr, position in [
        (R.cast(pl.Int32).arg_max(), 2),
        ((-R).arg_min(), 2),
        (pl.col("i").arg_max(), 2),
        (pl.col("t").arg_max(), 2),
    ]:
        check(padded.select(out=expr), [position], set(), validate_event)
    check(padded.select(out=R.reverse().arg_max()), [2 if extend else 0], PAD, validate_event)
    repeated = padded.select(out=pl.col("s").arg_max())
    assert repeated.collect().item() in range(3)
    check(repeated, [repeated.collect().item()], PAD, validate_event, absent=set())


@pytest.mark.parametrize("keep_first", [False, True])
def test_count_after_filtering_a_shift_observes_the_selected_positions(
    keep_first: bool, validate_event: Any
) -> None:
    frame = source(x=[2, 3], keep=[keep_first, not keep_first])
    shifted = frame.with_columns(v=X.fill_null(0).shift(1))
    query = shifted.filter(K).select(out=V.count())
    check(query, [int(not keep_first)], {"A.keep"}, validate_event, absent=set())


def test_literal_zero_slice_through_plan_wrappers(validate_event: Any) -> None:
    left = source(x=[9])
    live = source("Live", x=[3], blob=["a" * 300_000]).select(X)
    zero = left.slice(4, 0)
    arms = [
        left.tail(0),
        zero.cache(),
        zero.rename({"x": "temporary"}).rename({"temporary": "x"}),
        left.with_columns(x=X * 2).head(0),
        zero.filter(X > 0),
        left.group_by("x").agg(pl.len()).select(X).head(0),
    ]
    for arm in arms:
        check(pl.concat([arm, live]).select(out=X.sum()), [3], {"Live.x"}, validate_event)
    # A reduction above a literal empty slice can produce one row.
    reduced = zero.select(X.sum())
    check(pl.concat([reduced, live]).select(out=pl.len()), [2], {"Live.*"}, validate_event)


def test_slice_uses_the_native_integer_length(validate_event: Any) -> None:
    class EqualToZero(int):
        def __eq__(self, other: object) -> bool:
            return True

    query = source(x=[4, 5]).slice(0, EqualToZero(1)).select(out=X.sum())
    check(query, [4], {"A.x"}, validate_event)
