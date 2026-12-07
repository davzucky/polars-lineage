import contextvars
import json
import math
import pickle
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check

X, Y, G, K, V = map(pl.col, ["x", "y", "g", "keep", "v"])
PAD = {"B.*", "B.keep"}


@pytest.mark.parametrize("extra", [False, True])
def test_padded_masks_use_the_materialized_height(extra: bool, validate_event: Any) -> None:
    a = source(x=[4, None, 2]).select(X, r=pl.int_range(3))
    b = source("B", keep=[True, True, True, extra, extra]).filter(K)
    padded = pl.concat([a, b], how="horizontal_extend")
    mask = X.shift(1).fill_null(0).is_not_null().cast(pl.Int64)
    for expr, result in [
        (mask.abs().sum(), 3 + 2 * extra),
        (mask.shift(1).count(), 2 + 2 * extra),
        (mask.cast(pl.Int32).len(), 3 + 2 * extra),
    ]:
        check(padded.select(out=expr), [result], PAD, validate_event, absent=set())
    for expr in [mask.min(), mask.max(), mask.product(), mask.mean(), mask.median()]:
        check(padded.select(out=expr), [1], set(), validate_event)
    check(
        padded.select(out=mask.cast(pl.Null, strict=False).sum()),
        [None],
        set(),
        validate_event,
    )
    check(padded.select(out=X.sum()), [6], {"A.x"}, validate_event, absent=set())


@pytest.mark.parametrize("keep", [False, True])
def test_constant_mask_extrema_on_possibly_empty_input(keep: bool, validate_event: Any) -> None:
    a = source(x=[1], keep=[keep]).filter(K)
    mask = X.fill_null(0).is_not_null().cast(pl.Int64)
    check(a.select(out=mask.min()), [1 if keep else None], {"A.*", "A.keep"}, validate_event)


@pytest.mark.parametrize("extra", [False, True])
def test_tied_arg_extrema_observe_padded_stream(extra: bool, validate_event: Any) -> None:
    a = source(x=[None, 1, 2, 0, None, 2, 0, 1, None])
    b = source("B", keep=[True] * 9 + [extra] * 9).filter(K)
    padded = pl.concat([a, b], how="horizontal_extend")
    mask = X.reverse().drop_nulls().is_not_null().cast(pl.Int64)
    assert padded.select(mask).collect().to_series().to_list() == [1] * 6
    for expr in [mask.arg_min(), mask.arg_max()]:
        query = padded.select(out=expr)
        result = query.collect().item()
        assert result in range(6)
        check(query, [result], {"A.*", "A.x"} | PAD, validate_event, absent=set())


@pytest.mark.parametrize(
    "transform",
    [
        lambda d: d.floor(),
        lambda d: d.ceil(),
        lambda d: d.round(2),
        lambda d: d.sign(),
        lambda d: d.sqrt(),
        lambda d: d.clip(0, 1),
    ],
)
def test_float_unary_operations_keep_non_null_divisors(transform: Any, validate_event: Any) -> None:
    a = source(y=[None, 1])
    divisor = transform(Y.is_not_null().cast(pl.Float64))
    assert math.isnan(pl.select(pl.lit(-1.0).sqrt()).item())
    for expr in [(7 // divisor).null_count(), (7 % divisor).null_count()]:
        check(a.select(out=expr), [0], set(), validate_event)
    for expr in [(7 // transform(Y.cast(pl.Float64))).null_count()]:
        check(a.select(out=expr), [1], {"A.y"}, validate_event, absent=set())


@pytest.mark.parametrize("flip", [False, True])
def test_grouped_row_alignment_and_distinct_mask_lengths(flip: bool, validate_event: Any) -> None:
    a = source(
        x=[1, 1, 2], y=[3, 5, 7], keep=[True, False, True], g=[0, 1, 0] if flip else [0, 0, 1]
    ).select(pl.all(), r=pl.int_range(3))
    group = a.group_by(G, maintain_order=True)
    for expr, total in [
        (X.is_first_distinct(), 3 if flip else 2),
        (X.is_last_distinct(), 3 if flip else 2),
        (X.is_unique(), 3 if flip else 1),
        (X.is_duplicated(), 0 if flip else 2),
    ]:
        query = group.agg(v=expr).explode("v", empty_as_null=False)
        check(query.select(out=pl.len()), [3], set(), validate_event)
        check(query.select(out=V.sum()), [total], {"A.g", "A.x"}, validate_event)
    for expr, total, refs in [
        (X.reverse().reverse() * Y, 22, {"A.x", "A.y"}),
        (X.reverse() * Y, 18 if flip else 22, {"A.g", "A.x", "A.y"}),
    ]:
        query = group.agg(v=expr).explode("v", empty_as_null=False)
        check(query.select(out=V.sum()), [total], refs, validate_event, absent=set())

    # A structural match works even when the two predicate expressions are separate nodes.
    def product(grouped: Any, other: pl.Expr) -> pl.LazyFrame:
        return (
            grouped.agg(a=X.filter(K & pl.lit(True)), b=Y.filter(pl.lit(True) & other))
            .explode("a", "b", empty_as_null=False)
            .select(out=(pl.col("a") * pl.col("b")).sum())
        )

    same = group.agg(a=X.filter(K & pl.lit(True)), b=Y.filter(pl.col("keep") & pl.lit(True)))
    check(
        same.explode("a", "b", empty_as_null=False).select(out=(pl.col("a") * pl.col("b")).sum()),
        [17],
        {"A.keep", "A.x", "A.y"},
        validate_event,
        absent=set(),
    )
    different = source(
        x=[1, 2, 4, 8],
        y=[3, 5, 7, 11],
        keep=[True, False] * 2,
        g=[0, 1, 1, 0] if flip else [0, 0, 1, 1],
    )
    check(
        product(different.group_by(G, maintain_order=True), ~K),
        [31 if flip else 49],
        {"A.g", "A.keep", "A.x", "A.y"},
        validate_event,
        absent=set(),
    )


def test_empty_joins_preserve_payload_metadata_and_report_keys(validate_event: Any) -> None:
    a = source(k=[0, 1, 1], x=[2, 3, 4])
    b = source("B", k=[1], v=[9]).head(0)
    for how in ["left", "full", "anti", "asof"]:
        query = a.sort("k").join_asof(b, on="k") if how == "asof" else a.join(b, on="k", how=how)
        total = query.select(out=X.sum())
        check(total, [9], {"A.x"}, validate_event, absent=set())
        lineage = json.loads(total.lineage.to_openlineage_json())["outputs"][0]["facets"][
            "columnLineage"
        ]
        assert any(
            dep["name"] == "A"
            and dep["field"] == "k"
            and any(
                t["type"] == "INDIRECT" and t["subtype"] == "JOIN" for t in dep["transformations"]
            )
            for dep in lineage["dataset"]
        )
        if how != "anti":
            check(query.select(out=V.count()), [0], set(), validate_event)
            check(query.select(out=V.null_count()), [3], {"A.*"}, validate_event)
    for how in ["left", "full", "anti", "asof"]:
        g = a.group_by("k", maintain_order=True).agg("x")
        q = g.sort("k").join_asof(b, on="k") if how == "asof" else g.join(b, on="k", how=how)
        check(q.explode("x").select(out=pl.len()), [3], {"A.*"}, validate_event)
    for how in ["right", "full"]:
        q = b.join(a, on="k", how=how, coalesce=True, suffix="_a")
        check(q.select(out=pl.col("k").sum()), [2], {"A.k"}, validate_event, absent=set())
        check(q.select(out=V.count()), [0], set(), validate_event)
        check(q.select(out=V.null_count()), [3], {"A.*"}, validate_event)


def test_export_keeps_pickling_intact_during_plan_inspection(validate_event: Any) -> None:
    original = pickle.dumps
    query = (
        source(x=[1])
        .head(0)
        .map_batches(lambda _: pl.DataFrame({"x": [9]}), schema={"x": pl.Int64})
        .select(out=X.sum())
    )
    inspected = []

    def profile(_frame: Any, event: str, arg: Any) -> None:
        if event == "c_call" and getattr(arg, "__name__", None) in {
            "serialize_binary",
            "serialize_json",
            "collect",
            "describe_plan",
            "to_dot",
            "visit",
        }:
            assert pickle.dumps is original
            assert pickle.loads(pickle.dumps({"ordinary": "payload"})) == {"ordinary": "payload"}
            ctx = contextvars.copy_context()

            def worker() -> None:
                assert pickle.loads(pickle.dumps(pickle.dumps)) is original
                assert ctx.run(lambda: pickle.loads(pickle.dumps(11))) == 11

            with ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(worker).result(timeout=5)
            inspected.append(event)

    previous = sys.getprofile()
    sys.setprofile(profile)
    try:
        check(query, [9], {"dataframe_2.*", "dataframe_2.x"}, validate_event, confidence="inferred")
    finally:
        sys.setprofile(previous)
    assert inspected
    assert pickle.dumps is original


@pytest.mark.parametrize("pipe_first", [False, True])
def test_empty_scan_identity_beside_schema_and_runtime_callbacks(
    pipe_first: bool, validate_event: Any
) -> None:
    zero = source(x=[1]).head(0)
    empty = pl.LazyFrame(schema={"x": pl.Int64}).pipe_with_schema(lambda lf, _: lf)
    big = source("B", x=[11], text=["q" * 300_000]).select(X)
    arms = [empty, zero, big] if pipe_first else [zero, big, empty]
    query = pl.concat(arms).map_batches(lambda frame: frame, schema={"x": pl.Int64})
    summary = query.select(out=X.sum())
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        configured = pl.LazyFrame._from_pyldf(summary._ldf.with_optimizations(flags._pyoptflags))
        assert configured.collect().item() == 11
        result = json.loads(configured.lineage.to_json())
        event = json.loads(configured.lineage.to_openlineage_json())
        validate_event(event)
        field = result["fields"]["out"]
        refs = {(d["dataset"]["name"], d["field"]) for d in field["input_fields"]}
        assert refs == {
            (d["name"], d["field"])
            for d in event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]["inputFields"]
        }
        assert field["confidence"] == "inferred"
        assert ("B", "x") in refs
        assert any(name.startswith("dataframe_") and field == "x" for name, field in refs)
        assert all(name == "B" or name.startswith("dataframe_") for name, _ in refs)
        empty_inputs = [
            source for source in result["inputs"] if source["id"]["name"].startswith("dataframe_")
        ]
        assert len(empty_inputs) == 2
