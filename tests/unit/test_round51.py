import json
import operator
from io import BytesIO
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure

X, Y, G, K, R = map(pl.col, ["x", "y", "g", "keep", "r"])
EXPORTS = ("to_json", "to_openlineage_json")


@pytest.mark.parametrize("mask,end", [("is_first_distinct", "first"), ("is_last_distinct", "last")])
def test_distinct_window_endpoints_observe_scattered_positions(
    mask: str, end: str, validate_event: Any
) -> None:
    for x, y, expected in [
        ([7, 7], [1, 2], True),
        ([7, 7], [2, 1], False),
        ([7, 8], [2, 1], True),
    ]:
        a = source(x=x, y=y)
        flag = getattr(X, mask)()
        check(
            a.select(out=getattr(flag.over(pl.lit(0), order_by=Y), end)()),
            [expected],
            {"A.x", "A.y"},
            validate_event,
        )
        check(a.select(out=getattr(flag.over(pl.lit(0)), end)()), [True], {"A.*"}, validate_event)

    a = source(x=[7, 7], g=[0, 0], y=[2, 1])
    check(
        a.select(out=getattr(getattr(X, mask)().over(G, order_by=Y), end)()),
        [False],
        {"A.g", "A.x", "A.y"},
        validate_event,
    )
    check(
        a.select(out=getattr(getattr(X, mask)().over(G), end)()),
        [True],
        {"A.g", "A.x"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("repeat", [False, True])
def test_distinct_reductions_observe_row_multiplicity(repeat: bool, validate_event: Any) -> None:
    a = source(x=[7], items=[[1, 2] if repeat else [1]])
    a = a.explode("items", empty_as_null=True, keep_nulls=True)
    for mask, reducer, expected in [
        ("is_first_distinct", "min", not repeat),
        ("is_last_distinct", "min", not repeat),
        ("is_unique", "min", not repeat),
        ("is_duplicated", "max", repeat),
        ("is_first_distinct", "mean", 0.5 if repeat else 1.0),
    ]:
        check(
            a.select(out=getattr(getattr(X, mask)(), reducer)()),
            [expected],
            {"A.*", "A.items", "A.x"},
            validate_event,
        )


def test_unresolved_scan_confidence_survives_struct_member_extraction(validate_event: Any) -> None:
    dead = source("Dead", s=[{"x": 9}]).head(0).pipe_with_schema(lambda frame, _: frame)
    live = source("Live", s=[{"x": 2}])
    for a, expected, required in [(dead, [], set()), (pl.concat([dead, live]), [2], {"Live.s"})]:
        for q in [a.unnest("s").select(out=X), a.select(out=pl.col("s").struct.field("x"))]:
            check(q, expected, required, validate_event, confidence="inferred", absent={"Dead.s"})
            inputs = json.loads(q.lineage.to_json())["fields"]["out"]["input_fields"]
            assert any(d["dataset"]["name"].startswith("dataframe_") for d in inputs)
    check(live.unnest("s").select(out=X), [2], {"Live.s"}, validate_event)


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", EXPORTS)
@pytest.mark.parametrize(
    "kind", ["enum-frame", "enum-cast", "enum-nested", "categorical-frame", "categorical-cast"]
)
def test_dictionary_payload_preflight(
    flags: Any, export: str, kind: str, monkeypatch: Any, validate_event: Any
) -> None:
    label = "z" * 2_400_000
    enum = pl.Enum([label])
    if kind == "enum-frame":
        a = pl.Series("e", [None], dtype=enum).to_frame().lazy()
    elif kind == "enum-cast":
        a = pl.LazyFrame({"x": [1]}).select(pl.lit(None).cast(enum).alias("e"))
    elif kind == "enum-nested":
        a = pl.Series("e", [None], dtype=pl.Struct({"value": enum})).to_frame().lazy()
    else:
        categories = pl.Series("e", [label], dtype=pl.Categorical(pl.Categories.random()))
        if kind == "categorical-frame":
            a = categories.to_frame().lazy()
        else:
            a = pl.LazyFrame({"x": [1]}).select(pl.lit(None).cast(categories.dtype).alias("e"))
    calls = []

    def serialize(*_: Any) -> None:
        calls.append("serialize")
        raise AssertionError("oversized dictionary reached serialization")

    monkeypatch.setattr(type(a._ldf), "serialize_json", serialize)
    q = configure(a.head(0).select(out=pl.len()), flags)
    result = json.loads(getattr(q.lineage, export)())
    assert calls == []
    if export == "to_json":
        assert result["fields"]["out"]["confidence"] == "inferred"
    else:
        validate_event(result)


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", EXPORTS)
def test_memory_scan_identity_ignores_cached_schema(flags: Any, export: str) -> None:
    scans = [pl.scan_csv(BytesIO(data)) for data in (b"x\n1\n", b"x\n2\n")]
    for q, expected in [
        (scans[0], ["scan_0"]),
        (scans[0].join(scans[1], on="x"), ["scan_0", "scan_1"]),
    ]:
        q = configure(q, flags)

        def names() -> list[str]:
            result = json.loads(getattr(q.lineage, export)())
            return [v.get("id", v)["name"] for v in result["inputs"]]

        assert names() == expected
        q.collect_schema()
        assert names() == expected


def test_deep_zero_slice_preserves_exact_empty_lineage(validate_event: Any) -> None:
    a = source(x=[9])
    for _ in range(80):
        a = a.select("x")
    check(a.head(0).select(out=X.sum()), [0], set(), validate_event)


@pytest.mark.parametrize("flags", FLAGS)
@pytest.mark.parametrize("export", EXPORTS)
def test_opaque_plan_display_respects_expansion_budget(
    flags: Any, export: str, monkeypatch: Any, validate_event: Any
) -> None:
    a = source(x=[1])
    for _ in range(17):
        cached = a.cache()
        a = pl.concat([cached, cached])
    q = configure(
        a.lineage.add_source(name="shared").select(
            out=X.map_batches(lambda s: s, return_dtype=pl.Int64)
        ),
        flags,
    )
    calls = []

    def describe(*_: Any) -> None:
        calls.append("describe")
        raise AssertionError("shared plan reached display")

    monkeypatch.setattr(type(q._ldf), "describe_plan", describe)
    result = json.loads(getattr(q.lineage, export)())
    assert calls == []
    if export == "to_json":
        field = result["fields"]["out"]
        assert field["confidence"] == "inferred"
        assert ("shared", "x") in {
            (d["dataset"]["name"], d["field"]) for d in field["input_fields"]
        }
    else:
        validate_event(result)
        columns = result["outputs"][0]["facets"]["columnLineage"]
        assert ("shared", "x") in {
            (d["name"], d["field"]) for d in columns["fields"]["out"]["inputFields"]
        }


@pytest.mark.parametrize("mask,end", [("is_first_distinct", "first"), ("is_last_distinct", "last")])
def test_distinct_max_and_unnest_sibling_metadata(mask: str, end: str, validate_event: Any) -> None:
    flag = getattr(X, mask)()
    for values, expected in [([], None), ([None], True), ([1, 1], True)]:
        a = source(x=pl.Series(values, dtype=pl.Int64))
        check(a.select(out=flag.max()), [expected], {"A.*"}, validate_event)
    a = source(x=[1, 1]).with_columns(v=flag, s=pl.struct("x")).select("v", "s")
    check(a.unnest("s").select(out=getattr(pl.col("v"), end)()), [True], {"A.*"}, validate_event)
    fixed = source(x=[7]).select(x=pl.int_range(2))
    check(fixed.select(out=flag.max()), [True], set(), validate_event)


@pytest.mark.parametrize("op", ["reverse", "sort"])
def test_distinct_sum_preserves_permutation_history(op: str, validate_event: Any) -> None:
    a = source(x=[1, 1, 2], y=[2, 1, 0]).sort(Y)
    q = a.select(out=getattr(X.is_first_distinct(), op)().sum())
    check(q, [2], {"A.x"}, validate_event)
    for flags in FLAGS:
        lineage = configure(q, flags).lineage
        field = json.loads(lineage.to_json())["fields"]["out"]["input_fields"][0]
        facet = json.loads(lineage.to_openlineage_json())["outputs"][0]["facets"]["columnLineage"]
        steps = field["transformations"]
        assert steps == facet["fields"]["out"]["inputFields"][0]["transformations"]
        assert {s["description"] for s in steps} == {
            "BooleanFunction.IsFirstDistinct",
            op,
            "sum of distinct flags",
        }


@pytest.mark.parametrize("extend", [False, True])
def test_compound_predicates_on_padding(extend: bool, validate_event: Any) -> None:
    a = source(x=[1, 2, 3]).select(r=pl.int_range(3))
    b = source("B", keep=[True, True, True, extend]).filter(K)
    q = pl.concat([a, b], how="horizontal_extend")
    padding = {"B.*", "B.keep"}
    for predicate, expected, refs in [
        ((R < 1) & (R < 2), 1, set()),
        ((R < 1) & R.is_null(), 0, set()),
        ((R < 1) | (R < 2), 2, set()),
        ((R < 1) | R.is_null(), 1 + extend, padding),
        (~(R >= 2), 2, set()),
        (~R.is_null(), 3, padding),
        (~R.is_not_null(), int(extend), padding),
        (R.is_between(0, 1), 2, set()),
    ]:
        check(q.filter(predicate).select(out=pl.len()), [expected], refs, validate_event)


@pytest.mark.parametrize("keep", [False, True])
def test_union_counts_typed_null_literal_rows(keep: bool, validate_event: Any) -> None:
    a = source(x=[1, 2], y=[0, 0]).with_columns(j=pl.lit(None, dtype=pl.Int64))
    c = source("C", x=[1], y=[int(keep)]).filter(Y > 0).with_columns(j=pl.lit(1, dtype=pl.Int64))
    check(pl.concat([a, c]).select(out=pl.col("j").null_count()), [2], {"A.*"}, validate_event)


@pytest.mark.parametrize("op", ["and", "or"])
def test_grouped_boolean_predicate_reverse_identity(op: str, validate_event: Any) -> None:
    a = source(x=[-2, 3, -5], y=[7, 11, 13], g=[0, 0, 1])
    combine = operator.and_ if op == "and" else operator.or_
    check(
        a.group_by("g", maintain_order=True)
        .agg(
            l=X.filter(combine(X < 0, Y > 0)),
            r=Y.filter(combine(X.reverse() < 0, Y.reverse() > 0).reverse()),
        )
        .explode("l", "r", empty_as_null=False)
        .select(out=(pl.col("l") * pl.col("r")).sum()),
        [-79 if op == "and" else -46],
        {"A.x", "A.y"},
        validate_event,
    )


@pytest.mark.parametrize("how", ["left", "right", "inner", "semi", "anti", "full"])
def test_join_distinct_value_set_and_multiplicity(how: str, validate_event: Any) -> None:
    a = source(x=[1, 2], k=[1, 2])
    b = source("B", k=[1, 1, 3])
    q = b.join(a, on="k", how="right") if how == "right" else a.join(b, on="k", how=how)
    rows = {"A.k", "B.*", "B.k"}
    preserves = how in ("left", "right")
    counts = {"left": 2, "right": 2, "inner": 1, "semi": 1, "anti": 1, "full": 3}
    for e in [X.n_unique(), X.is_first_distinct().sum(), X.is_last_distinct().sum()]:
        check(
            q.select(out=e),
            [counts[how]],
            {"A.x"} if preserves else {"A.x"} | rows,
            validate_event,
            absent=None if preserves else set(),
        )
    if preserves:
        for e, expected, refs in [
            (X.min(), 1, {"A.x"}),
            (X.max(), 2, {"A.x"}),
            (X.sum(), 4, {"A.x"} | rows),
            (X.len(), 3, rows),
        ]:
            check(
                q.select(out=e),
                [expected],
                refs,
                validate_event,
                absent=None if expected in (1, 2) else set(),
            )


@pytest.mark.parametrize("fill", [False, True])
@pytest.mark.parametrize("flip", [False, True])
def test_filter_observes_only_selected_window_null_mask(
    fill: bool, flip: bool, validate_event: Any
) -> None:
    a = source(x=[1, None], g=[0, 0], y=[0, 1] if flip else [1, 0], keep=[True, False])
    x = X.fill_null(0) if fill else X
    query = a.select(out=x.shift(1).over(G, order_by=Y).filter(K).count())
    check(
        query,
        [int(fill and not flip)],
        {"A.*", "A.g", "A.y", "A.keep"} | (set() if fill else {"A.x"}),
        validate_event,
    )


@pytest.mark.parametrize("keep", [False, True])
def test_filter_after_outer_join_can_remove_distinct_values(
    keep: bool, validate_event: Any
) -> None:
    a = source(x=[1, 2], k=[1, 2])
    b = source("B", k=[1, 1, 2], keep=[True, True, keep])
    filtered = a.join(b, on="k", how="left").filter(K)
    for expr in (X.n_unique(), X.is_first_distinct().sum()):
        check(
            filtered.select(out=expr),
            [1 + keep],
            {"A.x", "A.k", "B.*", "B.k", "B.keep"},
            validate_event,
            absent=set(),
        )


@pytest.mark.parametrize("flip", [False, True])
def test_unnest_preserves_sibling_positional_null_mask(flip: bool, validate_event: Any) -> None:
    a = source(x=[1, None], y=[0, 1] if flip else [1, 0], g=[0, 0], keep=[True, False])
    a = a.with_columns(v=X.fill_null(0).shift(1).over(G, order_by=Y), s=pl.struct("x"))
    check(
        a.unnest("s", separator="_").select(out=pl.col("v").filter(K).count()),
        [int(not flip)],
        {"A.*", "A.g", "A.y", "A.keep"},
        validate_event,
    )
