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
