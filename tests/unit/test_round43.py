import json
from typing import Any

import polars as pl
import pytest
from test_frame_height import source


def check(
    query: pl.LazyFrame,
    expected: list[Any],
    refs: set[str],
    validate_event: Any,
    *,
    confidence: str = "exact",
    absent: set[str] | None = None,
) -> None:
    signatures = []
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        assert query.collect(optimizations=flags)["out"].to_list() == expected
        configured = pl.LazyFrame._from_pyldf(query._ldf.with_optimizations(flags._pyoptflags))
        field = json.loads(configured.lineage.to_json())["fields"]["out"]
        event = json.loads(configured.lineage.to_openlineage_json())
        validate_event(event)
        facet = event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]
        actual = {f"{d['name']}.{d['field']}" for d in facet["inputFields"]}
        assert actual == {f"{d['dataset']['name']}.{d['field']}" for d in field["input_fields"]}
        if absent is None:
            assert actual == refs
        else:
            assert refs <= actual
            assert not actual & absent
        assert field["confidence"] == confidence
        signatures.append((field, facet))
    assert signatures[0] == signatures[1]


@pytest.mark.parametrize("flip", [False, True])
def test_padding_survives_export_and_positional_selection(flip: bool, validate_event: Any) -> None:
    x = pl.col("x")
    left = source(x=[11, 13]).select(x, r=pl.int_range(2))
    right = source("B", keep=[True, True, flip]).filter("keep")
    padded = pl.concat([left, right], how="horizontal_extend")
    controls = {"B.*", "B.keep"}
    for agg, values in [
        ("sum", [13 if flip else 24]),
        ("first", [13 if flip else 11]),
        ("count", [1 if flip else 2]),
    ]:
        for query in [
            padded.tail(2).select(out=getattr(x, agg)()),
            padded.select(out=getattr(x.tail(2), agg)()),
        ]:
            check(query, values, {"A.x"} | controls, validate_event, absent=set())
    for query in [padded.slice(1, 2).select(out=x.last()), padded.select(out=x.slice(1, 2).last())]:
        check(query, [None if flip else 13], {"A.x"} | controls, validate_event, absent=set())

    short = source("B", keep=[True, flip]).filter("keep").with_columns(c=pl.lit(7))
    padded_constant = pl.concat([left, short], how="horizontal_extend")
    check(padded_constant.select(out="c"), [7, 7 if flip else None], controls, validate_event)
    check(
        padded_constant.select(out=pl.col("c").get(1)),
        [7 if flip else None],
        controls,
        validate_event,
    )


@pytest.mark.parametrize("flip", [False, True])
def test_reductions_read_padding_only_when_it_can_change_the_result(
    flip: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    left = source(x=[11, 13]).select(x, r=pl.int_range(2))
    right = source("B", keep=[True, True, flip]).filter("keep")
    padded = pl.concat([left, right], how="horizontal_extend")
    pad = {"B.*", "B.keep"}
    for expr, values in [
        ((x + 1).sum(), [26]),
        ((x - 1).sum(), [22]),
        ((x * 2).sum(), [48]),
        ((x / 2).sum(), [12.0]),
        (x.cast(pl.Int32).sum(), [24]),
        (x.abs().sum(), [24]),
        (x.pow(2).sum(), [290]),
        (x.product(), [143]),
        (x.min(), [11]),
        (x.max(), [13]),
        (x.mean(), [12.0]),
        (x.median(), [12.0]),
        (x.std(), [2**0.5]),
        (x.var(), [2.0]),
        (x.quantile(0.5), [13.0]),
        (x.is_not_null().sum(), [2]),
        (x.drop_nulls().first(), [11]),
        (x.reverse().drop_nulls().first(), [13]),
        (x.first(), [11]),
    ]:
        check(padded.select(out=expr), values, {"A.x"}, validate_event, absent=pad)
    for agg, values in [("sum", [24]), ("count", [2]), ("product", [143]), ("median", [12.0])]:
        for query in [
            padded.reverse().select(out=getattr(x, agg)()),
            padded.select(out=getattr(x.reverse(), agg)()),
        ]:
            check(query, values, {"A.x"}, validate_event, absent=pad)
    for query, values in [
        (padded.reverse().select(out=x.first()), [None if flip else 13]),
        (padded.select(out=x.reverse().first()), [None if flip else 13]),
        (padded.select(out=x.last()), [None if flip else 13]),
        (padded.select(out=x.is_null().sum()), [int(flip)]),
        (padded.select(out=x.is_not_null().mean()), [2 / 3 if flip else 1.0]),
        (padded.select(out=x.sort().first()), [None if flip else 11]),
        (padded.select(out=x.gather([-1]).first()), [None if flip else 13]),
    ]:
        check(query, values, {"A.x"} | pad, validate_event, absent=set())


@pytest.mark.parametrize("same_key", [False, True])
def test_window_join_and_group_collection_explode_at_different_heights(
    same_key: bool, validate_event: Any
) -> None:
    g, r, v = map(pl.col, ["g", "r", "v"])
    frame = source(g=[0, 0 if same_key else 1]).select(g, r=pl.int_range(2))
    packed = pl.concat_list([r, r])
    window = frame.select(v=packed.over(g, mapping_strategy="join"))
    for query in [window.explode("v").select(out=pl.len()), window.select(out=v.explode().len())]:
        check(query, [4 if same_key else 2], {"A.g"}, validate_event, absent=set())
    grouped = frame.group_by(g).agg(v=packed)
    for query in [grouped.explode("v").select(out=pl.len()), grouped.select(out=v.explode().len())]:
        check(query, [2], set(), validate_event)
    unknown = source(g=[0, 0 if same_key else 1], x=[1, 2]).group_by(g).agg(v=pl.col("x"))
    for query in [unknown.explode("v").select(out=pl.len()), unknown.select(out=v.explode().len())]:
        check(query, [2], {"A.*"}, validate_event)
    for changed in [grouped.filter(g == 0), grouped.sort(g).head(1)]:
        check(
            changed.explode("v").select(out=pl.len()),
            [2 if same_key else 1],
            {"A.g"},
            validate_event,
            absent=set(),
        )
    duplicated = grouped.join(source("B", g=[0, 0]), on="g")
    check(
        duplicated.explode("v").select(out=pl.len()),
        [4 if same_key else 2],
        {"A.g", "B.g"},
        validate_event,
        absent=set(),
    )
    repeated = frame.group_by(g).agg(v=pl.concat_list([r * 0, r * 0]))
    check(
        repeated.unique(subset=["v"]).explode("v").select(out=pl.len()),
        [2 if same_key else 1],
        {"A.g"},
        validate_event,
        absent=set(),
    )
    variable = frame.filter(g == 0).group_by(g).agg(v=packed.filter(r > 0))
    check(
        variable.explode("v", empty_as_null=False).select(out=pl.len()),
        [int(same_key)],
        {"A.g"},
        validate_event,
        absent=set(),
    )


@pytest.mark.parametrize("flip", [False, True])
def test_struct_selection_and_unpacking_preserve_value_and_order(
    flip: bool, validate_event: Any
) -> None:
    x, w, idx = map(pl.col, ["x", "w", "idx"])
    frame = source(x=[10, 20, 30], y=[3, 4, 5], idx=[0, 1, 2], w=[3, 2, 1] if flip else [1, 2, 3])
    packed = pl.struct("x", "y")
    gathered = packed.gather(idx.sort_by(w))
    for query in [
        frame.select(out=gathered.struct.field("x")),
        frame.select(s=gathered).unnest("s").select(out=x),
    ]:
        check(
            query, [30, 20, 10] if flip else [10, 20, 30], {"A.x", "A.idx", "A.w"}, validate_event
        )
    check(
        frame.select(out=gathered.struct.field("x").first()),
        [30 if flip else 10],
        {"A.x", "A.idx", "A.w"},
        validate_event,
    )
    for concat in [pl.concat_list, pl.concat_arr]:
        unpacked = frame.select(v=concat([packed])).explode("v").unnest("v")
        check(unpacked.select(out=x), [10, 20, 30], {"A.x"}, validate_event)
    unpacked = frame.sort(w).select(v=packed.implode()).explode("v").unnest("v")
    check(unpacked.select(out=x.sum()), [60], {"A.x"}, validate_event, absent={"A.w", "A.y"})
    check(
        unpacked.select(out=x.first()),
        [30 if flip else 10],
        {"A.x", "A.w"},
        validate_event,
        absent={"A.y"},
    )


@pytest.mark.parametrize(
    ("left_keys", "right_keys", "first"),
    [
        ([1, 2], [3, 4], 11),
        ([6, 8], [3, 4], 21),
        ([1, 2], [-2, -1], 21),
    ],
)
def test_merge_sorted_uses_both_keys_for_positions(
    left_keys: list[int], right_keys: list[int], first: int, validate_event: Any
) -> None:
    x = pl.col("x")
    left = source(k=left_keys, x=[11, 13]).select("k", "x", r=pl.int_range(2))
    right = source("B", k=right_keys, x=[21, 23]).select("k", "x", r=pl.int_range(2))
    merged = left.merge_sorted(right, key="k")
    check(merged.select(out=x.first()), [first], {"A.x", "B.x", "A.k", "B.k"}, validate_event)
    check(merged.select(out=x.sum()), [68], {"A.x", "B.x"}, validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_zero_width_and_empty_slices(flip: bool, validate_event: Any) -> None:
    frame = source(x=[1, 2, 3], keep=[True, True, flip]).filter("keep")
    x, v = map(pl.col, ["x", "v"])
    for dtype in [pl.List(pl.Int64), pl.Array(pl.Int64, 0)]:
        lists = frame.with_columns(v=pl.lit([], dtype=dtype))
        for empty_as_null in [True, False]:
            for query in [
                lists.explode("v", empty_as_null=empty_as_null).select(out=pl.len()),
                lists.select(out=v.explode(empty_as_null=empty_as_null).len()),
            ]:
                check(
                    query,
                    [2 + flip if empty_as_null else 0],
                    {"A.*", "A.keep"} if empty_as_null else set(),
                    validate_event,
                )
    check(frame.select(out=x.slice(0, 0).len()), [0], set(), validate_event)
    for start in [0, -99]:
        check(frame.sort(x).slice(start, 0).select(out=pl.len()), [0], set(), validate_event)
    empty = pl.LazyFrame(schema={"x": pl.Int64}).lineage.add_source(name="Empty")
    check(empty.select(out=pl.len()), [0], {"Empty.*"}, validate_event)
    union = pl.concat([frame.select(x).slice(0, 0), empty])
    check(union.select(out=pl.len()), [0], {"Empty.*"}, validate_event)


@pytest.mark.parametrize("array", [False, True])
@pytest.mark.parametrize("keep_nulls", [False, True])
@pytest.mark.parametrize("flip", [False, True])
def test_concat_explode_counts_only_variable_width_or_nullable_containers(
    array: bool, keep_nulls: bool, flip: bool, validate_event: Any
) -> None:
    x, v = map(pl.col, ["x", "v"])
    concat = pl.concat_arr if array else pl.concat_list
    dtype = pl.Array(pl.Int64, 2) if array else pl.List(pl.Int64)
    frame = source(
        a=pl.Series([[1, 2], None if flip else [3, 4]], dtype=dtype),
        x=pl.Series([None, 9], dtype=pl.Int64),
        w=[2, 1],
    ).select("a", x, "w", r=pl.int_range(2))
    for scalar in [x, x.sort_by("w")]:
        joined = concat(["a", scalar])
        for query in [
            frame.select(v=joined).explode("v", keep_nulls=keep_nulls).select(out=pl.len()),
            frame.select(out=joined.explode(keep_nulls=keep_nulls).len()),
        ]:
            check(query, [3 + int(keep_nulls) if flip else 6], {"A.a"}, validate_event)
    fixed = frame.with_columns(v=concat([x, x]))
    joined = concat([v, x])
    for query in [
        fixed.select(v=joined).explode("v").select(out=pl.len()),
        fixed.select(out=joined.explode().len()),
    ]:
        check(query, [6], set(), validate_event)


@pytest.mark.parametrize("flip", [False, True])
def test_sort_affects_partial_slice_membership_and_the_first_retained_row(
    flip: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    frame = source(k=[3, 1, 2] if flip else [1, 2, 3], x=[11, 13, 17])
    sorted_frame = frame.sort("k")
    check(sorted_frame.head(2).select(out=pl.len()), [2], {"A.*"}, validate_event)
    check(
        sorted_frame.head(2).select(out=x.sum()),
        [30 if flip else 24],
        {"A.k", "A.x"},
        validate_event,
    )
    fixed = frame.select("k", x, r=pl.int_range(3)).sort("k")
    for out in [fixed.head(4), fixed.tail(4), fixed.slice(-3, 3), fixed.slice(0, 3)]:
        check(out.select(out=x.sum()), [41], {"A.x"}, validate_event, absent={"A.k"})
        check(
            out.select(out=x.first()),
            [13 if flip else 11],
            {"A.k", "A.x"},
            validate_event,
            absent=set(),
        )
    check(fixed.select(out=x.slice(-3, 3).sum()), [41], {"A.x"}, validate_event, absent={"A.k"})


@pytest.mark.parametrize("flip", [False, True])
def test_filter_counts_ignore_mask_permutations_but_observe_pairing(
    flip: bool, validate_event: Any
) -> None:
    x, y, w = map(pl.col, ["x", "y", "w"])
    frame = source(
        x=[10, 20, 30], y=[5, 15, 25], w=[3, 2, 1] if flip else [1, 2, 3], keep=[True, True, False]
    )
    filtered = frame.filter(pl.col("keep").sort_by(w))
    check(filtered.select(out=pl.len()), [2], {"A.*", "A.keep"}, validate_event)
    check(
        filtered.select(out=x.sum()), [50 if flip else 30], {"A.x", "A.w", "A.keep"}, validate_event
    )
    check(
        frame.filter(x > y.sort_by(w)).select(out=pl.len()),
        [2 if flip else 3],
        {"A.*", "A.x", "A.y", "A.w"},
        validate_event,
    )


@pytest.mark.parametrize("flip", [False, True])
def test_sorting_a_partition_count_by_its_own_key_restores_its_sequence(
    flip: bool, validate_event: Any
) -> None:
    x, y, n = map(pl.col, ["x", "y", "n"])
    frame = source(
        x=[0, 0, 1, 1, 1],
        y=[2, 2, 1, 1, 1],
        n=[5, 4, 3, 2, 1],
        w=[5, 4, 3, 2, 1] if flip else [1, 2, 3, 4, 5],
    )
    frame = frame.with_columns(key=x.sort_by("w")).with_columns(count=pl.len().over("key"))
    check(
        frame.sort("key", maintain_order=True).select(out=pl.col("count").first()),
        [2],
        {"A.*", "A.x"},
        validate_event,
        absent={"A.w"},
    )
    check(
        frame.select(out=pl.col("count").first()),
        [3 if flip else 2],
        {"A.w", "A.x"},
        validate_event,
        absent=set(),
    )
    check(
        frame.select(out=pl.col("key").first()),
        [1 if flip else 0],
        {"A.w", "A.x"},
        validate_event,
        absent=set(),
    )
    for expr, a, b in [
        (y.first(), 2, 1),
        (pl.len().over(y).first(), 2, 3),
        (n.first().over("key").first(), 5, 2),
        (n.cum_sum().over("key").first(), 5, 2),
    ]:
        query = frame.sort("key", maintain_order=True).select(out=expr)
        check(query, [b if flip else a], {"A.w", "A.x"}, validate_event, absent=set())


@pytest.mark.parametrize("flip", [False, True])
def test_opaque_height_reads_live_values_and_input_height(flip: bool, validate_event: Any) -> None:
    frame = source(x=[1, 2, 4], keep=[True, not flip, flip], n=[1 + flip] * 3).filter("keep")
    fixed = frame.select("x", "n", r=pl.int_range(2)).with_columns(c=pl.lit(7)).sort("x")
    mapped = fixed.select("c").map_batches(lambda df: df, projection_pushdown=False)
    check(mapped.select(out=pl.len()), [2], set(), validate_event, confidence="inferred")
    mapped = fixed.select(g=pl.col("n").max(), r=pl.int_range(2)).map_batches(
        lambda df: df.filter(pl.col("g") > 1), projection_pushdown=False, predicate_pushdown=False
    )
    check(
        mapped.select(out=pl.len()),
        [2 if flip else 0],
        {"A.n", "A.keep"},
        validate_event,
        confidence="inferred",
        absent={"A.x"},
    )


@pytest.mark.parametrize("flip", [False, True])
def test_multi_column_explode_observes_inner_order_when_pairing_elements(
    flip: bool, validate_event: Any
) -> None:
    x, y = map(pl.col, ["x", "y"])
    frame = source(x=[1, 2], y=[10, 20], w=[2, 1] if flip else [1, 2])
    packed = frame.select(x=x.sort_by("w").implode(), y=y.implode())
    query = packed.explode("x", "y").select(out=(x * y).sum())
    check(query, [40 if flip else 50], {"A.x", "A.y", "A.w"}, validate_event, absent=set())


@pytest.mark.parametrize("array", [False, True])
@pytest.mark.parametrize("flip", [False, True])
def test_concat_explode_observes_alignment_of_nullable_containers(
    array: bool, flip: bool, validate_event: Any
) -> None:
    dtype = pl.Array(pl.Int64, 2) if array else pl.List(pl.Int64)
    concat = pl.concat_arr if array else pl.concat_list
    frame = source(
        a=pl.Series([[1, 2], None], dtype=dtype),
        b=pl.Series([[3, 4], None], dtype=dtype),
        w=[2, 1] if flip else [1, 2],
        x=[9, 10],
    ).select("a", "b", "w", "x", r=pl.int_range(2))
    joined = concat(["a", pl.col("b").sort_by("w"), "x"])
    for query in [
        frame.select(v=joined).explode("v", keep_nulls=False).select(out=pl.len()),
        frame.select(out=joined.explode(keep_nulls=False).len()),
    ]:
        check(query, [0 if flip else 5], {"A.a", "A.b", "A.w"}, validate_event)
