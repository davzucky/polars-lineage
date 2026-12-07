import json
from typing import Any

import polars as pl
import pytest


def source(name: str = "A", **columns: Any) -> pl.LazyFrame:
    return pl.LazyFrame(columns).lineage.add_source(name=name)


def check(
    query: pl.LazyFrame,
    expected: list[Any],
    validate_event: Any,
    *,
    required: set[str],
    exact_refs: bool = True,
    confidence: str = "exact",
) -> None:
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        assert query.collect(optimizations=flags)["out"].to_list() == expected
    field = json.loads(query.lineage.to_json())["fields"]["out"]
    event = json.loads(query.lineage.to_openlineage_json())
    validate_event(event)
    facet = event["outputs"][0]["facets"]["columnLineage"]
    refs = {f"{dep['name']}.{dep['field']}" for dep in facet["fields"]["out"]["inputFields"]}
    assert refs == {f"{dep['dataset']['name']}.{dep['field']}" for dep in field["input_fields"]}
    if exact_refs:
        assert refs == required
    else:
        assert required <= refs
    assert field["confidence"] == confidence


@pytest.mark.parametrize("with_columns", [False, True], ids=["select", "with-columns"])
@pytest.mark.parametrize("flip", [False, True])
def test_fixed_frame_tracks_which_rows_survive(
    with_columns: bool, flip: bool, validate_event: Any
) -> None:
    x, v = pl.col("x"), pl.col("v")
    frame = source(x=[1, 1, 4], keep=[True, not flip, flip]).filter("keep")
    fixed = (
        frame.with_columns(v=pl.int_range(2))
        if with_columns
        else frame.select(x, v=pl.int_range(2))
    )
    for query, values in [
        (fixed.select(out=x.filter(x > 1).len(), witness=v.sum()), [int(flip)]),
        (fixed.select(out=x.unique().len(), witness=v.sum()), [1 + flip]),
        (fixed.unique(subset=["x"]).select(out=pl.len(), witness=v.sum()), [1 + flip]),
        (
            fixed.group_by("x").agg(w=v.sum()).select(out=pl.len(), witness=pl.col("w").sum()),
            [1 + flip],
        ),
        (fixed.select(out=pl.len().over("x"), witness=v), [1 if flip else 2] * 2),
        (fixed.filter(x > 1).select(out=pl.len(), witness=v.sum()), [int(flip)]),
    ]:
        check(query, values, validate_event, required={"A.x", "A.keep"}, exact_refs=False)
    check(
        fixed.select(out=x.sum(), witness=v.sum()),
        [5 if flip else 2],
        validate_event,
        required={"A.x", "A.keep"},
    )
    for expr, value in [(pl.lit(1), 2), (pl.int_range(pl.len()), 1)]:
        query = fixed.with_columns(t=expr).select(out=pl.col("t").sum(), witness=v.sum())
        check(query, [value], validate_event, required=set())
    check(fixed.select(out=x.len(), witness=v.sum()), [2], validate_event, required=set())
    check(
        fixed.select(out=x.filter(x.len() == 2).len(), witness=v.sum()),
        [2],
        validate_event,
        required=set(),
    )


@pytest.mark.parametrize("flip", [False, True])
def test_value_dependent_lengths_read_membership(flip: bool, validate_event: Any) -> None:
    x, lists, r = map(pl.col, ("x", "l", "r"))
    frame = source(x=[1, None, 4], l=[[1], [2, 3], [4, 5, 6, 7]], keep=[True, not flip, flip])
    fixed = frame.filter("keep").select(x, lists, r=pl.int_range(2))
    for query in (
        fixed.explode("l").select(out=pl.len(), witness=r.sum()),
        fixed.select(out=lists.explode().len(), witness=r.sum()),
    ):
        check(
            query, [5 if flip else 3], validate_event, required={"A.l", "A.keep"}, exact_refs=False
        )
    check(
        fixed.select(out=x.drop_nulls().len(), witness=r.sum()),
        [1 + flip],
        validate_event,
        required={"A.x", "A.keep"},
        exact_refs=False,
    )


@pytest.mark.parametrize("n", [5, -1])
def test_opaque_frame_can_change_a_fixed_height(n: int, validate_event: Any) -> None:
    fixed = source(n=[n], other=[11]).select(
        g=pl.col("n").max(), h=pl.col("other").max(), r=pl.int_range(2)
    )
    opaque = fixed.map_batches(
        lambda df: df.filter(pl.col("g") > 0),
        projection_pushdown=False,
        predicate_pushdown=False,
    )
    for count in (pl.len(), pl.col("g").len()):
        check(
            opaque.select(out=count, witness=pl.col("r").sum()),
            [2 if n > 0 else 0],
            validate_event,
            required={"A.n", "A.other"},
            confidence="inferred",
        )


@pytest.mark.parametrize("flip", [False, True])
def test_opaque_values_observe_rows_selected_before_a_fixed_projection(
    flip: bool, validate_event: Any
) -> None:
    frame = source(x=[1, 2, 3], keep=[True, not flip, flip]).filter("keep")
    fixed = frame.select("x", r=pl.int_range(2))
    mapped = fixed.map_batches(
        lambda df: df.with_columns(r=pl.col("x").sum()),
        projection_pushdown=False,
    )
    check(
        mapped.select(out="r"),
        [4 if flip else 3] * 2,
        validate_event,
        required={"A.x", "A.keep"},
        confidence="inferred",
    )


@pytest.mark.parametrize("flip", [False, True])
def test_hconcat_counts_rows_and_keeps_each_columns_membership(
    flip: bool, validate_event: Any
) -> None:
    x, y, v, j = map(pl.col, ("x", "y", "v", "j"))
    left = (
        source(x=[1, 2, 4], keep=[True, not flip, flip]).filter("keep").select(x, v=pl.int_range(2))
    )
    right = (
        source("B", y=[3, 5, 7], m=[True, flip, not flip]).filter("m").select(y, j=pl.int_range(2))
    )
    fixed = pl.concat([left, right], how="horizontal_extend")
    for expr, values, refs in (
        (x.len(), [2], set()),
        (pl.len(), [2], set()),
        (x.sum(), [5 if flip else 3], {"A.x", "A.keep"}),
        (y.sum(), [8 if flip else 10], {"B.y", "B.m"}),
    ):
        check(
            fixed.select(out=expr, witness=v.sum(), witness2=j.sum()),
            values,
            validate_event,
            required=refs,
        )

    # The extending concat can exceed the fixed arm by padding it.
    tall = source("B", y=[0, 1, 2], m=[True, True, flip]).filter("m")
    query = pl.concat([left, tall], how="horizontal_extend").select(
        out=x.len(), witness=v.sum(), w=y.sum()
    )
    check(query, [2 + flip], validate_event, required={"B.*", "B.m"})
    strict = pl.concat([left, right.select(y)], how="horizontal")
    check(strict.select(out=y.len(), witness=v.sum()), [2], validate_event, required=set())


@pytest.mark.parametrize("flip", [False, True])
def test_cross_join_repetition_reads_only_opposite_height(flip: bool, validate_event: Any) -> None:
    x, y, j = map(pl.col, ("x", "y", "j"))
    left = source(x=[11, 13])
    right = source("B", y=[3, 5, 7], m=[True, not flip, flip]).filter("m")
    fixed = left.join(right.select(y, j=pl.int_range(2)), how="cross")
    check(fixed.select(out=x.sum(), witness=j.sum()), [48], validate_event, required={"A.x"})
    check(
        fixed.select(out=y.sum(), witness=j.sum()),
        [20 if flip else 16],
        validate_event,
        required={"A.*", "B.m", "B.y"},
    )
    varying = left.join(source("B", y=[3, 5, 7], m=[True, True, flip]).filter("m"), how="cross")
    check(
        varying.select(out=x.sum()),
        [72 if flip else 48],
        validate_event,
        required={"A.x", "B.*", "B.m"},
    )


@pytest.mark.parametrize("flip", [False, True])
def test_gather_length_reads_index_shape_without_index_values(
    flip: bool, validate_event: Any
) -> None:
    x, idx, v = map(pl.col, ("x", "idx", "v"))
    frame = source(x=[3, 5, 7], idx=pl.Series([2, 2, None] if flip else [0, 1, 2], dtype=pl.Int64))
    gathered = frame.select(v=x.gather(idx))
    check(gathered.select(out=v.len()), [3], validate_event, required={"A.*"})
    check(
        gathered.select(out=v.sum()),
        [14 if flip else 15],
        validate_event,
        required={"A.x", "A.idx"},
    )
    filtered = source(x=[3, 5, 7], idx=[2, int(flip), 0])
    check(
        filtered.select(out=x.gather(idx.filter(idx > 0)).len()),
        [1 + flip],
        validate_event,
        required={"A.*", "A.idx"},
    )
    fixed = source(x=[3, 5, 7], idx=[0, 1, 1], keep=[True, not flip, flip]).filter("keep")
    fixed = fixed.select(x, idx, r=pl.int_range(2))
    check(
        fixed.select(out=x.gather(idx).sum(), witness=pl.col("r").sum()),
        [10 if flip else 8],
        validate_event,
        required={"A.x", "A.idx", "A.keep"},
    )
    with pytest.raises(pl.exceptions.InvalidOperationError):
        frame.select(x.gather(idx > 0)).collect()


@pytest.mark.parametrize("n", [1, 3])
def test_materialized_fixed_height_anchors_later_projections(n: int, validate_event: Any) -> None:
    idx, r = pl.col("idx"), pl.col("r")
    fixed = source(n=[n]).select(n=pl.col("n").max(), idx=pl.int_range(3))
    repeat = pl.repeat(0, pl.col("n").max())
    one = source("B", b=[0]).select(b=pl.int_range(1))
    for frame in (
        fixed,
        fixed.select("n", "idx").sort("idx", descending=True).reverse(),
        fixed.join(one, how="cross"),
    ):
        for projected in (frame.select(idx, r=repeat), frame.with_columns(r=repeat)):
            check(
                projected.select(out=idx.len(), witness=r.sum()),
                [3],
                validate_event,
                required=set(),
            )
    singleton = source(n=[n]).select(n=pl.col("n").max(), idx=pl.int_range(1))
    for projected in (singleton.select(idx, r=repeat), singleton.with_columns(r=repeat)):
        check(
            projected.select(out=idx.len(), witness=r.sum()), [n], validate_event, required={"A.n"}
        )
    filtered = fixed.filter(idx < pl.col("n"))
    check(filtered.select(out=idx.len()), [n], validate_event, required={"A.n"})


@pytest.mark.parametrize("flip", [False, True])
def test_group_integer_reducers_ignore_permutation_against_scalar(
    flip: bool, validate_event: Any
) -> None:
    x, c, y = map(pl.col, ("x", "c", "y"))
    frame = source(
        n=[3, 5, 2], x=[10, 3, 8], g=[0, 0, 1], w=[3, 2, 1] if flip else [1, 2, 3], y=[2, 7, 1]
    )
    frame = frame.with_columns(c=pl.col("n").max())
    z = x.sort_by("w")
    for expr, values, required, exact in (
        ((z * c).sum(), [65, 40], {"A.x", "A.n"}, True),
        ((c * z).abs().sum(), [65, 40], {"A.x", "A.n"}, True),
        ((z * pl.col("n").max()).sum(), [65, 16], {"A.x", "A.n"}, True),
        (pl.when(c > 0).then(z).otherwise(c).sum(), [13, 8], {"A.x", "A.n"}, True),
        ((z * c).first(), [15 if flip else 50, 40], {"A.x", "A.n", "A.w"}, False),
        ((z * y).sum(), [76 if flip else 41, 8], {"A.x", "A.y", "A.w"}, False),
        (
            pl.when(y > 2).then(z).otherwise(c).sum(),
            [15 if flip else 8, 5],
            {"A.x", "A.y", "A.n", "A.w"},
            False,
        ),
    ):
        check(
            frame.group_by("g").agg(out=expr).sort("g"),
            values,
            validate_event,
            required=required,
            exact_refs=exact,
        )

    # Floating point cancellation exposes the permutation under sum.
    floats = source(
        g=[0] * 3, x=[10**16, -(10**16), 1], w=[1, 3, 2] if flip else [1, 2, 3], n=[1, 1, 1]
    ).with_columns(c=pl.col("n").max())
    expr = (x.sort_by("w").cast(pl.Float64) * c).sum()
    check(
        floats.group_by("g").agg(out=expr),
        [0.0 if flip else 1.0],
        validate_event,
        required={"A.x", "A.n", "A.w"},
        exact_refs=False,
    )


@pytest.mark.parametrize("n", [2, None])
def test_window_discards_each_constant_partition_key(n: int | None, validate_event: Any) -> None:
    g, r = pl.col("g"), pl.col("r")
    fixed = source(n=pl.Series([n], dtype=pl.Int64)).select(g=pl.col("n").max(), r=pl.int_range(4))
    for keys in (["g", r // 2], [r // 2]):
        check(
            fixed.select(out=pl.len().over(keys, order_by=-r)),
            [2] * 4,
            validate_event,
            required=set(),
        )
    check(
        fixed.select(out=pl.len().over(r % g)),
        [4 if n is None else 2] * 4,
        validate_event,
        required={"A.n"},
    )

    lhs = source(k=[0, 1, 1])
    rhs = source("B", k=[0], n=pl.Series([n], dtype=pl.Int64)).with_columns(g=pl.col("n").max())
    joined = lhs.join(rhs, on="k", how="left", validate="m:1", maintain_order="left")
    check(
        joined.select(out=pl.len().over("g")),
        [3, 3, 3] if n is None else [1, 2, 2],
        validate_event,
        required={"A.k", "B.k", "B.n"},
        exact_refs=False,
    )


@pytest.mark.parametrize("flip", [False, True])
def test_implode_preserves_membership_and_struct_fields(flip: bool, validate_event: Any) -> None:
    x = pl.col("x")
    fixed = (
        source(x=[1, 2, 4], y=[9, 7, 5], keep=[True, not flip, flip])
        .filter("keep")
        .select(x, "y", r=pl.int_range(2))
    )
    check(
        fixed.select(out=x.implode()),
        [[1, 4 if flip else 2]],
        validate_event,
        required={"A.x", "A.keep"},
    )
    check(
        fixed.select(s=pl.struct("x", "y").implode()).explode("s").unnest("s").select(out="x"),
        [1, 4 if flip else 2],
        validate_event,
        required={"A.x", "A.keep"},
    )
    check(
        source(x=[1, 2], y=[3, 4], w=[2, 1] if flip else [1, 2])
        .sort("w")
        .select(s=pl.struct("x", "y").implode())
        .explode("s")
        .unnest("s")
        .select(out="x"),
        [2, 1] if flip else [1, 2],
        validate_event,
        required={"A.x", "A.w"},
    )


@pytest.mark.parametrize("materialize", [False, True])
@pytest.mark.parametrize("flip", [False, True])
def test_window_scatter_observes_partition_key_order(
    materialize: bool, flip: bool, validate_event: Any
) -> None:
    frame = source(x=[0, 0, 1, 1, 1], w=[5, 4, 3, 2, 1] if flip else [1, 2, 3, 4, 5], n=[1] * 5)
    frame = frame.select("x", "w", g=pl.col("n").max(), r=pl.int_range(5))
    key = pl.col("x").sort_by("w")
    if materialize:
        frame = frame.with_columns(k=key)
        key = pl.col("k")
    window = frame.select(v=pl.len().over(["g", key]), r=pl.col("r"))
    check(
        window.filter(pl.col("r") == 0).select(out="v"),
        [3 if flip else 2],
        validate_event,
        required={"A.x", "A.w"},
    )
    check(
        window.select(out=pl.col("v").sum()),
        [13],
        validate_event,
        required={"A.*", "A.x"},
    )


@pytest.mark.parametrize("flip", [False, True])
def test_fixed_and_variable_explode_and_opaque(flip: bool, validate_event: Any) -> None:
    x, r, lists = map(pl.col, ("x", "r", "l"))
    frame = source(x=[1, 2, 4], l=[[1], [2, 3], [4, 5, 6]], keep=[True, not flip, flip])
    fixed = frame.filter("keep").select(x, lists, r=pl.int_range(2))
    for expr, size, refs in [
        (pl.concat_list([x, x]), 4, set()),
        (pl.concat_arr(x), 2, set()),
        (pl.concat_list([lists, x]), 6 if flip else 5, {"A.l", "A.keep"}),
    ]:
        for query in (
            fixed.select(out=expr.explode().len()),
            fixed.select(values=expr).explode("values").select(out=pl.len()),
        ):
            check(query, [size], validate_event, required=refs, exact_refs=not refs)
    check(
        fixed.select(r).map_batches(lambda df: df, projection_pushdown=False).select(out=pl.len()),
        [2],
        validate_event,
        required=set(),
        confidence="inferred",
    )


@pytest.mark.parametrize("flip", [False, True])
def test_horizontal_padding_reductions(flip: bool, validate_event: Any) -> None:
    x = pl.col("x")
    left = source(x=[11, 13]).select(x, r=pl.int_range(2))
    right = source("B", y=[1, 2, 3], keep=[True, True, flip]).filter("keep")
    frame = pl.concat([left, right], how="horizontal_extend")
    for expr, value, refs in [
        (x.sum(), 24, {"A.x"}),
        (x.first(), 11, {"A.x"}),
        (x.count(), 2, {"A.*", "A.x"}),
        (x.is_not_null().sum(), 2, {"A.x"}),
        (x.max(), 13, {"A.x"}),
        (x.min(), 11, {"A.x"}),
        (x.mean(), 12.0, {"A.x"}),
    ]:
        check(frame.select(out=expr), [value], validate_event, required=refs)
    for expr, value in [
        (x.len(), 2 + flip),
        (x.null_count(), int(flip)),
        (x.last(), None if flip else 13),
        (x.fill_null(1).sum(), 24 + flip),
        (x.n_unique(), 2 + flip),
        (x.is_null().sum(), int(flip)),
        (x.reverse().first(), None if flip else 13),
        (x.implode(), [11, 13, None] if flip else [11, 13]),
    ]:
        check(
            frame.select(out=expr),
            [value],
            validate_event,
            required={"B.*", "B.keep"},
            exact_refs=False,
        )

    empty = source(x=pl.Series([], dtype=pl.Int64)).select(x, r=pl.int_range(0))
    check(
        pl.concat([empty, right], how="horizontal_extend").select(out=x.first()),
        [None],
        validate_event,
        required={"A.x"},
    )
    check(empty.join(right, how="cross").select(out=pl.len()), [0], validate_event, required=set())


@pytest.mark.parametrize("n", [7, None])
def test_broadcast_constant_keys(n: int | None, validate_event: Any) -> None:
    c, r = pl.col("c"), pl.col("r")
    frame = source(n=pl.Series([n], dtype=pl.Int64)).select(c=pl.col("n").max(), r=pl.int_range(4))
    right = source("B", v=[1]).select(idx=pl.int_range(4))
    equal = pl.concat([frame, right], how="horizontal_extend")
    check(equal.select(out=pl.len().over([c, r // 2])), [2] * 4, validate_event, required=set())
    check(
        frame.select(out=r.first().over(r // 2, order_by=["c", -r])),
        [1, 1, 3, 3],
        validate_event,
        required=set(),
    )
    check(frame.group_by(c, r // 2).len().select(out=pl.len()), [2], validate_event, required=set())
    check(frame.group_by(c, r // 2).len().select(out=c), [n, n], validate_event, required={"A.n"})
    short = source(n=pl.Series([n], dtype=pl.Int64)).select(c=pl.col("n").max(), r=pl.int_range(2))
    padded = pl.concat([short, right], how="horizontal_extend")
    check(
        padded.select(out=pl.len().over(c)),
        [4] * 4 if n is None else [2] * 4,
        validate_event,
        required={"A.n"},
    )
    check(
        padded.group_by(c).len().select(out=pl.len()),
        [1 if n is None else 2],
        validate_event,
        required={"A.n"},
    )
    joined = right.join(short, left_on="idx", right_on="r", how="left")
    check(
        joined.group_by(c).len().select(out=pl.len()),
        [1 if n is None else 2],
        validate_event,
        required={"A.n"},
        exact_refs=False,
    )


@pytest.mark.parametrize(
    "which", ["union", "merge", "slice", "explode", "unpivot", "extend-one", "binary"]
)
@pytest.mark.parametrize("flip", [False, True])
def test_exact_height_anchors_siblings(which: str, flip: bool, validate_event: Any) -> None:
    size = 4 if which in {"union", "merge"} else 2
    n, idx = pl.col("n"), pl.col("idx")
    frame = source(n=[size if flip else 1]).select(n=n.max(), idx=pl.int_range(2))
    if which == "union":
        frame = pl.concat([frame, frame])
    elif which == "merge":
        frame = frame.merge_sorted(frame, key="idx")
    elif which == "slice":
        frame = frame.slice(-2, 2)
    elif which == "explode":
        frame = frame.with_columns(l=pl.concat_list(idx)).explode("l")
    elif which == "unpivot":
        frame = frame.unpivot(on=["idx"], index=["n"]).rename({"value": "idx"})
    elif which == "extend-one":
        single = source("B", y=[1]).select(j=pl.int_range(1))
        frame = pl.concat([frame, single], how="horizontal_extend")
    repeat = pl.repeat(0, n.max())
    if which == "binary":
        query = frame.select(v=idx + repeat).select(out=pl.len(), witness=pl.col("v").sum())
    else:
        query = frame.with_columns(r=repeat).select(out=idx.len(), witness=pl.col("r").sum())
    check(query, [size], validate_event, required=set())


@pytest.mark.parametrize("flip", [False, True])
def test_slice_counts_and_multiset_reductions(flip: bool, validate_event: Any) -> None:
    x, w, idx, c = map(pl.col, ("x", "w", "idx", "c"))
    frame = source(k=[2, 0, 1] if flip else [0, 1, 2], x=[11, 13, 17])
    fixed = frame.select("k", x, r=pl.int_range(3)).sort("k").head(2)
    check(fixed.select(out=pl.len()), [2], validate_event, required=set())
    check(
        fixed.select(out=x.sum()),
        [30 if flip else 24],
        validate_event,
        required={"A.*", "A.k", "A.x"},
    )
    frame = source(idx=[0, 1, 1], w=[3, 2, 1] if flip else [1, 2, 3])
    for series, keep_order in [(pl.Series([10, 20]), False), (pl.Series([10.0, 20.0]), True)]:
        vals = pl.lit(series).gather(idx.sort_by(w))
        check(
            frame.select(out=vals.sum()),
            [50],
            validate_event,
            required={"A.*", "A.idx"} | ({"A.w"} if keep_order else set()),
        )
        check(
            frame.select(out=vals.first()),
            [20 if flip else 10],
            validate_event,
            required={"A.*", "A.idx", "A.w"},
        )
    frame = source(x=[10, 20, 30], u=[3, 2, 1] if flip else [1, 2, 3], idx=[0, 1, 1])
    check(
        frame.select(out=x.sort_by("u").gather(idx).sum()),
        [70 if flip else 50],
        validate_event,
        required={"A.x", "A.u", "A.idx"},
        exact_refs=False,
    )
    frame = source(x=[1, None, 4], n=[3] * 3, w=[3, 2, 1] if flip else [1, 2, 3]).sort("w")
    frame = frame.with_columns(c=pl.col("n").max())
    check(
        frame.select(out=(x.reverse() + c).drop_nulls().len()),
        [2],
        validate_event,
        required={"A.*", "A.x", "A.n"},
    )


@pytest.mark.parametrize("flip", [False, True])
def test_window_multiset_reads_alignment_between_varying_partition_keys(
    flip: bool, validate_event: Any
) -> None:
    x, h = pl.col("x"), pl.col("h")
    fixed = source(
        x=[0, 0, 1, 1, 1], h=[0, 0, 0, 1, 1], w=[5, 4, 3, 2, 1] if flip else [1, 2, 3, 4, 5]
    ).select(x, h, "w", r=pl.int_range(5))
    query = fixed.select(v=pl.len().over([h, x.sort_by("w")])).select(out=pl.col("v").sum())
    check(
        query, [13 if flip else 9], validate_event, required={"A.h", "A.x", "A.w"}, exact_refs=False
    )


@pytest.mark.parametrize("flip", [False, True])
def test_explode_distinguishes_empty_values_and_nullable_arrays(
    flip: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    fixed = source(
        a=pl.Series([[1, 2], None if flip else [3, 4]], dtype=pl.Array(pl.Int64, 2))
    ).select("a", r=pl.int_range(2))
    for keep_nulls in (False, True):
        array = pl.concat_arr("a")
        for query in (
            fixed.select(out=array.explode(keep_nulls=keep_nulls).len()),
            fixed.select(v=array).explode("v", keep_nulls=keep_nulls).select(out=pl.len()),
        ):
            check(
                query,
                [2 + keep_nulls if flip else 4],
                validate_event,
                required={"A.a"},
                exact_refs=False,
            )

    for dtype in (pl.List(pl.Int64), pl.Array(pl.Int64, 0)):
        fixed = source(x=[1, 2]).select(x, r=pl.int_range(2))
        fixed = fixed.with_columns(v=pl.lit([], dtype=dtype))
        for empty_as_null in (False, True):
            for query in (
                fixed.select(out=pl.col("v").explode(empty_as_null=empty_as_null).len()),
                fixed.explode("v", empty_as_null=empty_as_null).select(out=pl.len()),
            ):
                check(query, [2 if empty_as_null else 0], validate_event, required=set())


def test_slice_offset_before_first_row_clips_both_bounds(validate_event: Any) -> None:
    frame = source(n=[5]).select(r=pl.int_range(3), n=pl.col("n").max())
    for query in (
        frame.slice(-5, 3).select(out=pl.len()),
        frame.select(out=pl.col("r").slice(-5, 3).len()),
    ):
        check(query, [1], validate_event, required=set())


@pytest.mark.parametrize("null_value", [False, True])
def test_fixed_explode_width_does_not_make_its_elements_non_null(
    null_value: bool, validate_event: Any
) -> None:
    fixed = source(x=[1, None if null_value else 2]).select("x", r=pl.int_range(2))
    values = pl.concat_list([pl.col("x"), pl.col("x")])
    for query in (
        fixed.select(out=values.explode().null_count()),
        fixed.select(v=values).explode("v").select(out=pl.col("v").null_count()),
    ):
        check(query, [2 if null_value else 0], validate_event, required={"A.x"}, exact_refs=False)
