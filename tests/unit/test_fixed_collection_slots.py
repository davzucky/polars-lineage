from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


def test_imploded_nulls_preserve_collection_shape(validate_event: Any) -> None:
    frame = source(u=[1, 2], v=[8, 9], p=[True, False])
    indices = pl.col("u").cast(pl.Null, strict=False).cast(pl.Int64).implode()
    xs = pl.when("p").then(pl.concat_list("u", "v"))
    result = xs.list.gather(indices, null_on_oob=True)
    for expr, values, refs in [
        (result, [[None, None], None], {"A.*", "A.p"}),
        (result.list.len(), [2, None], {"A.*", "A.p"}),
        (pl.concat_list(indices, "v").list.last(), [8, 9], {"A.v"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)


@pytest.mark.parametrize("array", [False, True])
def test_conditional_fixed_slots(array: bool, validate_event: Any) -> None:
    frame = source(u=[4, 5], v=[8, 9], w=[10, 11], p=[True, False])
    cat = pl.concat_arr if array else pl.concat_list
    v = pl.col("v")
    for a, b, values, refs in [
        (v, v, [8, 9], {"A.v"}),
        (v + 1, v + 1, [9, 10], {"A.v"}),
        (pl.lit(3, dtype=pl.Int64), pl.lit(3, dtype=pl.Int64), [3, 3], set()),
        (v + 1, v + 2, [9, 11], {"A.v", "A.p"}),
    ]:
        expr = pl.when("p").then(cat("u", a)).otherwise(cat("w", b))
        ns = expr.arr if array else expr.list
        check(frame.select(out=ns.last()), values, refs, validate_event)
        check(frame.select(out=ns.len()), [2, 2], set(), validate_event)


def test_length_controls_and_fallback_slots(validate_event: Any) -> None:
    frame = source(p=[True, False], q=[True, False], u=[4, 5], v=[8, 9], w=[10, 11], i=[0, 1])
    xs = pl.concat_list("u", "v")
    masked = pl.when("p").then(xs)
    fallback = pl.concat_list("w", "i")
    nullable = pl.when("q").then(fallback)
    for expr, values, refs in [
        (masked.fill_null(fallback).list.len(), [2, 2], set()),
        (masked.fill_null(fallback).list.first(), [4, 11], {"A.p", "A.u", "A.w"}),
        (masked.fill_null(nullable).list.len(), [2, None], {"A.p", "A.q"}),
        (masked.otherwise(pl.concat_list("w")).list.len(), [2, 1], {"A.p"}),
        (masked.fill_null(pl.concat_list("w")).list.len(), [2, 1], {"A.p"}),
        (masked.otherwise(nullable).list.len(), [2, None], {"A.p", "A.q"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)
    empty = pl.lit([], dtype=pl.List(pl.Int64))
    for expr, values, refs in [
        (pl.concat_list(empty, xs).list.last(), [8, 9], {"A.v"}),
        (pl.concat_list(empty, empty).list.len(), [0], set()),
        (empty.list.len(), [0], set()),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)


@pytest.mark.parametrize("allow_oob", [False, True])
def test_mixed_gather(allow_oob: bool, validate_event: Any) -> None:
    frame = source(u=[4, 5], v=[8, 9], i=[0, 1], p=[True, False])
    xs = pl.when("p").then(pl.concat_list("u", "v"))
    for index, first, refs in [(-1, 8, {"A.v", "A.p"}), (None, None, set()), (3, None, set())]:
        indices = pl.concat_list(pl.lit(index, dtype=pl.Int64), "i")
        gathered = xs.list.gather(indices, null_on_oob=allow_oob)
        query = frame.select(out=gathered.list.first())
        if index == 3 and not allow_oob:
            with pytest.raises(pl.exceptions.OutOfBoundsError):
                query.collect()
            continue
        check(query, [first, None], refs, validate_event)
        check(
            frame.select(out=gathered.list.last()),
            [4, None],
            {"A.i", "A.p", "A.u", "A.v"},
            validate_event,
        )


@pytest.mark.parametrize("op", ["agg", "eval"])
def test_fixed_list_body(op: str, validate_event: Any) -> None:
    frame = source(u=[4, 5], v=[8, 9], p=[True, False])
    xs = pl.concat_list("u", "v")
    nested = pl.concat_list(pl.when("p").then(pl.concat_arr("u", "v")))
    e = pl.element()
    for expr, values, refs in [
        (getattr(xs.list, op)(e).list.first(), [4, 5], {"A.u"}),
        (getattr(xs.list, op)(e.reverse()).list.first(), [8, 9], {"A.v"}),
        (getattr(nested.list, op)(e.arr.last()), [[8], [None]], {"A.p", "A.v"}),
        (getattr(xs.list, op)(pl.concat_list(e, 8)).list.last(), [[8, 8], [9, 8]], {"A.v"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)
    projected = frame.select(xs=nested)
    items = pl.col("xs")
    check(
        projected.select(out=getattr(items.list, op)(e.arr.last())),
        [[8], [None]],
        {"A.v", "A.p"},
        validate_event,
    )
    check(
        frame.select(xs=xs).select(out=items.list.reverse().list.first()),
        [8, 9],
        {"A.v"},
        validate_event,
    )
    check(
        frame.select(xs=nested).explode("xs").select(out=pl.col("xs").arr.first()),
        [4, None],
        {"A.u", "A.p"},
        validate_event,
    )
    check(
        frame.select(out=getattr(xs.list, op)(e.sort()).list.first()),
        [4, 5],
        {"A.u", "A.v"},
        validate_event,
        confidence="inferred",
    )


def test_ambiguous_list_display_keeps_all_possible_columns(validate_event: Any) -> None:
    frame = source(x=[1], a=[2], b=[3], **{'a"), col("b': [4]})
    expr = pl.concat_list("x", "a", "b").list.agg(pl.element().last())
    check(frame.select(out=expr), [3], {"A.b"}, validate_event, confidence="inferred", absent=set())


def test_out_of_bounds_array_projection_uses_fallback(validate_event: Any) -> None:
    frame = source(u=[1], v=[2])
    nested = pl.concat_list(pl.concat_arr("u", "v"))
    expr = nested.list.eval(pl.element().arr.get(5, null_on_oob=True))
    check(
        frame.select(out=expr), [[None]], set(), validate_event, confidence="inferred", absent=set()
    )


@pytest.mark.parametrize("escape", ["\n", "\r", "\t", "\\", "'", '"', "雪"])
def test_list_eval_recovers_raw_column_name(escape: str, validate_event: Any) -> None:
    import json

    name = f"a{escape}b"
    other = json.dumps(name, ensure_ascii=True)[1:-1]
    frame = source(**({name: [1], "v": [5]} | ({other: [7]} if other != name else {})))
    expr = pl.concat_list(name, "v").list.eval(pl.element()).list.first()
    check(frame.select(out=expr), [1], {f"A.{name}"}, validate_event)


@pytest.mark.parametrize("op", ["fill", "coalesce"])
def test_masked_fallback_members_and_slots(op: str, validate_event: Any) -> None:
    frame = source(p=[True, False], q=[False, True], v=[5, None], w=[6, 8])

    def fallback(a: pl.Expr, b: pl.Expr) -> pl.Expr:
        mask = pl.when("p").then(a)
        return mask.fill_null(b) if op == "fill" else pl.coalesce(mask, b)

    for a, b, vals, refs, nulls in [
        (pl.lit(None, dtype=pl.Int64), pl.col("v"), [None, None], {"A.p", "A.v"}, {"A.p", "A.v"}),
        (pl.lit(1), pl.lit(2), [1, 2], {"A.p"}, set()),
    ]:
        member = fallback(pl.struct(a=pl.struct(b=a)), pl.struct(a=pl.struct(b=b)))
        expr = member.struct.field("a").struct.field("b")
        check(frame.select(out=expr), vals, refs, validate_event)
        check(frame.select(out=expr.is_null()), [v is None for v in vals], nulls, validate_event)
    for cat, ns in [(pl.concat_arr, "arr"), (pl.concat_list, "list")]:
        a = cat("v", "v")
        b = cat("v", "w")
        for alt, refs in [(b, {"A.v"}), (pl.when("q").then(b), {"A.p", "A.q", "A.v"})]:
            expr = getattr(fallback(a, alt), ns).first()
            check(frame.select(out=expr), [5, None], refs, validate_event)


def test_variable_and_empty_gather(validate_event: Any) -> None:
    frame = source(ys=[[7], None, []], i=[0, 1, None])
    for k, vals, refs in [(0, [7, None, None], {"A.ys"}), (None, [None] * 3, set())]:
        ix = pl.concat_list(pl.lit(k, dtype=pl.Int64), "i")
        gathered = pl.col("ys").list.gather(ix, null_on_oob=True)
        check(frame.select(out=gathered.list.first()), vals, refs, validate_event)
        check(frame.select(out=gathered.list.len()), [2, None, 2], {"A.ys"}, validate_event)
        empty = pl.lit([], dtype=pl.List(pl.Int64)).list.gather(ix, null_on_oob=True)
        check(frame.select(out=empty.list.last()), [None] * 3, set(), validate_event)


def test_explode_fixed_outer_positions(validate_event: Any) -> None:
    frame = source(u=[1, 2], v=[3, 4], w=[5, 6], p=[True, False])
    xs = pl.concat_list(pl.when("p").then(pl.concat_arr("u", "v")), pl.concat_arr("v", "w"))
    query = frame.select(x=xs).explode("x")
    check(
        query.select(out=pl.col("x").arr.first()),
        [1, 3, None, 4],
        {"A.p", "A.u", "A.v"},
        validate_event,
    )


def test_fallback_across_three_nested_collections(validate_event: Any) -> None:
    frame = source(p=[True, False, False], q=[False, True, False], v=[3, 4, 5])

    def member(x: pl.Expr) -> pl.Expr:
        return pl.struct(a=pl.concat_list(pl.struct(b=x)))

    value = pl.coalesce(
        pl.when("p").then(member(pl.lit(None, dtype=pl.Int64))),
        pl.when("q").then(member(pl.lit(1, dtype=pl.Int64))),
        member(pl.col("v")),
    )
    expr = value.struct.field("a").list.first().struct.field("b")
    refs = {"A.p", "A.q", "A.v"}
    check(frame.select(out=expr), [None, 1, 5], refs, validate_event)
    check(frame.select(out=expr.is_null()), [True, False, False], refs, validate_event)


@pytest.mark.parametrize("op", ["cond", "fill", "coalesce"])
def test_collection_slot_equality_includes_casts_and_concat_coercions(
    op: str, validate_event: Any
) -> None:
    frame = source(v=[2**53 + 1] * 2, u=[1, 2], w=[3, 4], p=[True, False], q=[False, True])
    v = pl.col("v")
    for a, b, values, refs in [
        (
            pl.concat_list(v.cast(pl.Float64), "u"),
            pl.concat_list(v.cast(pl.Float64), "w"),
            [float(2**53)] * 2,
            {"A.v"},
        ),
        (
            pl.concat_list(v, pl.lit(1, dtype=pl.Int64)),
            pl.concat_list(v, pl.lit(2, dtype=pl.Int64)),
            [2**53 + 1] * 2,
            {"A.v"},
        ),
        (pl.concat_list(v + 1), pl.concat_list(v + 2), [2**53 + 2, 2**53 + 3], {"A.p", "A.v"}),
        (
            pl.concat_list(pl.when("q").then(v)),
            pl.concat_list(v),
            [None, 2**53 + 1],
            {"A.p", "A.q", "A.v"},
        ),
        (
            pl.concat_list(v.cast(pl.Float64).cast(pl.Int64)),
            pl.concat_list(v),
            [2**53, 2**53 + 1],
            {"A.v", "A.p"},
        ),
    ]:
        mask = pl.when("p").then(a)
        branches = {
            "cond": mask.otherwise(b),
            "fill": mask.fill_null(b),
            "coalesce": pl.coalesce(mask, b),
        }
        check(frame.select(out=branches[op].list.first()), values, refs, validate_event)


def test_empty_gather_preserves_only_outer_shape(validate_event: Any) -> None:
    frame = source(p=[True, False, True], q=[True, True, False], i=[[0, 1], [], [7]])
    empty = pl.lit([], dtype=pl.List(pl.Int64))
    indices = pl.when("q").then(pl.col("i"))
    gathered = pl.when("p").then(empty).list.gather(indices, null_on_oob=True)
    check(
        frame.select(out=gathered),
        [[None, None], None, None],
        {"A.i", "A.p", "A.q"},
        validate_event,
    )
    check(
        frame.select(out=gathered.list.len()),
        [2, None, None],
        {"A.i", "A.p", "A.q"},
        validate_event,
    )
    check(frame.select(out=gathered.list.first()), [None, None, None], set(), validate_event)


def test_different_width_positions(validate_event: Any) -> None:
    frame = source(v=[1, 2], w=[3, 4], i=[5, 6], p=[True, False])
    value = pl.when("p").then(pl.concat_list("v")).otherwise(pl.concat_list("w", "i"))
    for expr, values, fields in [
        (value.list.first(), [1, 4], {"A.p", "A.v", "A.w"}),
        (value.list.last(), [1, 6], {"A.p", "A.v", "A.i"}),
        (value.list.get(1, null_on_oob=True), [None, 6], {"A.p", "A.i"}),
        (value.list.len(), [1, 2], {"A.p"}),
    ]:
        check(frame.select(out=expr), values, fields, validate_event)


@pytest.mark.parametrize("count", [0, 1, 3])
@pytest.mark.parametrize("struct", [True, False])
def test_exploded_repeat_preserves_nested_selection(count, struct, validate_event):
    frame = source(u=[1, 2], v=[3, 4])
    item = pl.struct("u", "v") if struct else pl.concat_list("u", "v")
    x = pl.col("x")
    expr = x.struct.field("u") if struct else x.list.first()
    query = frame.select(x=item.repeat_by(count)).explode("x").select(out=expr)
    check(
        query,
        [1] * count + [2] * count,
        {"A.u"} if count else set(),
        validate_event,
    )


@pytest.mark.parametrize("array", [False, True])
def test_struct_fallback_member_length_and_validity(array, validate_event):
    frame = source(p=[True, False], q=[False, False], u=[2, 3], v=[5, 6])
    pair = pl.concat_arr if array else pl.concat_list
    items = pair("u", "v")
    a = pl.when("p").then(pl.struct(items=items))
    for fallback, expected, deps in [
        (pl.struct(items=pair("v", "u")), [2, 2], set()),
        (pl.when("q").then(pl.struct(items=items)), [2, None], {"A.p", "A.q"}),
        (pl.struct(items=pl.when("q").then(items)), [2, None], {"A.p", "A.q"}),
    ]:
        member = a.fill_null(fallback).struct.field("items")
        check(
            frame.select(out=(member.arr if array else member.list).len()),
            expected,
            deps,
            validate_event,
        )


def test_coalesce_member_requires_agreement_across_every_arm(validate_event):
    frame = source(p=[True, False, False], q=[False, True, False], v=[1, 2, 3])
    v = pl.col("v")
    for middle, expected, deps in [
        (v + 1, [2, 3, 4], {"A.v"}),
        (v + 2, [2, 4, 4], {"A.p", "A.q", "A.v"}),
        (pl.lit(None, dtype=pl.Int64), [2, None, 4], {"A.p", "A.q", "A.v"}),
    ]:
        s = pl.struct(x=v + 1)
        field = pl.coalesce(pl.when("p").then(s), pl.when("q").then(pl.struct(x=middle)), s)
        check(frame.select(out=field.struct.field("x")), expected, deps, validate_event)


def test_recursive_constant_null_projections(validate_event):
    frame = source(p=[True, False], v=[4, 5])
    null = pl.lit(None, dtype=pl.Int64)
    nested = pl.struct(items=pl.struct(x=null))
    missing = pl.struct(items=pl.lit(None, dtype=pl.List(pl.Int64)))
    nulls = pl.struct(items=pl.concat_list(null, null))
    for x in [
        pl.when("p").then(nested).fill_null(nested).struct.field("items").struct.field("x"),
        pl.when("p").then(missing).fill_null(nulls).struct.field("items").list.first(),
    ]:
        check(frame.select(out=x), [None, None], set(), validate_event)
    fallback = pl.struct(items=pl.concat_list("v"))
    x = pl.when("p").then(missing).fill_null(fallback).struct.field("items").list.first()
    check(frame.select(out=x), [None, 5], {"A.v", "A.p"}, validate_event)


def test_explode_different_width_struct_members(validate_event):
    frame = source(v=[2], w=[5], i=[7])
    items = pl.concat_list(
        pl.struct(xs=pl.concat_list("v")), pl.struct(xs=pl.concat_list("w", "i"))
    )
    query = frame.select(x=items).explode("x")
    xs = pl.col("x").struct.field("xs")
    for expr, expected, refs in [
        (xs.list.first(), [2, 5], {"A.v", "A.w"}),
        (xs.list.last(), [2, 7], {"A.v", "A.i"}),
        (xs.list.get(1, null_on_oob=True), [None, 7], {"A.i"}),
    ]:
        check(query.select(out=expr), expected, refs, validate_event)


@pytest.mark.parametrize("fallback", [True, False])
def test_shared_prefix_across_different_widths(fallback, validate_event):
    frame = source(v=[4, 5], p=[True, False])
    a = pl.when("p").then(pl.concat_list("v"))
    b = pl.concat_list("v", "v")
    xs = a.fill_null(b) if fallback else a.otherwise(b)
    check(frame.select(out=xs.list.first()), [4, 5], {"A.v"}, validate_event)
    check(
        frame.select(out=xs.list.get(1, null_on_oob=True)),
        [None, 5],
        {"A.p", "A.v"},
        validate_event,
    )
    check(frame.select(out=xs.list.len()), [1, 2], {"A.p"}, validate_event)


def test_different_width_position_is_null_in_every_arm(validate_event):
    frame = source(v=[1, 2], p=[True, False])
    null = pl.lit(None, dtype=pl.Int64)
    xs = pl.when("p").then(pl.concat_list("v")).otherwise(pl.concat_list("v", null))
    check(frame.select(out=xs.list.get(1, null_on_oob=True)), [None, None], set(), validate_event)


@pytest.mark.parametrize("array", [True, False])
@pytest.mark.parametrize("fallback", ["coalesce", "fill_null", "when"])
def test_nested_constructor_shared_slot(array, fallback, validate_event):
    frame = source(p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6])
    cat = pl.concat_arr if array else pl.concat_list
    left = pl.when("p").then(pl.struct(a=pl.struct(b=cat("u", "v"))))
    right = pl.struct(a=pl.struct(b=cat("w", "v")))
    choice = {
        "when": left.otherwise(right),
        "fill_null": left.fill_null(right),
        "coalesce": pl.coalesce(left, right),
    }[fallback]
    pair = choice.struct.field("a").struct.field("b")
    ns = pair.arr if array else pair.list
    check(frame.select(out=ns.last()), [3, 4], {"A.v"}, validate_event)
    check(frame.select(out=ns.first()), [1, 6], {"A.p", "A.u", "A.w"}, validate_event)


@pytest.mark.parametrize("project", [False, True])
def test_non_strict_cast_retains_slot_and_failed_element_validity(project, validate_event):
    frame = source(p=[True, False], u=["bad", "1"], v=["3", "4"], w=["5", "bad"])
    values = pl.when("p").then(pl.concat_list("u")).otherwise(pl.concat_list("v", "w"))
    if project:
        frame = frame.select(values=values)
        values = pl.col("values")
    first = values.cast(pl.List(pl.Int64), strict=False).list.first()
    check(frame.select(out=first), [None, 4], {"A.p", "A.u", "A.v"}, validate_event)
    check(frame.select(out=first.is_null()), [True, False], {"A.p", "A.u", "A.v"}, validate_event)


def test_eval_get_strict_out_of_bounds():
    frame = source(v=[3, 4])
    expr = pl.concat_list("v").list.eval(pl.element().get(-2, null_on_oob=False))
    with pytest.raises(pl.exceptions.ComputeError, match="out of bounds"):
        frame.select(expr).collect()


@pytest.mark.parametrize("index", [1, -2])
def test_missing_mapped_slot_and_present_null(index, validate_event):
    frame = source(p=[True, False, False], u=[1, 2, 3], v=[None, None, 4], w=[None, None, 5])
    cat = pl.concat_list
    xs = pl.when("p").then(cat("u")).otherwise(cat("v", "w"))
    e = pl.element()
    value = "w" if index == 1 else "v"
    for body, view, expected, refs in [
        (cat(e, pl.lit(42)), lambda x: x.list.last(), [None, 42, 42], {"A.p"}),
        (cat(e, pl.lit(42)), lambda x: x.list.len(), [None, 2, 2], {"A.p"}),
        (pl.struct(a=e, b=pl.lit(42)), lambda x: x.struct.field("b"), [None, 42, 42], {"A.p"}),
        (pl.lit(42), lambda x: x.is_null(), [True, False, False], {"A.p"}),
        (e.is_null(), lambda x: x, [None, True, False], {"A.p", f"A.{value}"}),
    ]:
        slot = xs.list.eval(body).list.get(index, null_on_oob=True)
        check(frame.select(out=view(slot)), expected, refs, validate_event)


def test_slice_clip_and_shift_padding_survive_mapping(validate_event):
    frame = source(p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6])
    xs = pl.concat_list("u", "v", "w")
    choice = pl.when("p").then(pl.concat_list("u")).otherwise(pl.concat_list("v", "w"))
    for expr, values, refs in [
        (xs.list.slice(-5, 2), [[], []], set()),
        (xs.list.slice(-4, 2).list.first(), [1, 2], {"A.u"}),
        (xs.list.shift(-1).list.first(), [3, 4], {"A.v"}),
        (choice.list.shift(1).list.get(1, null_on_oob=True), [None, 4], {"A.p", "A.v"}),
        (choice.list.head(1).list.len(), [1, 1], set()),
        (choice.list.head(2).list.last(), [1, 6], {"A.u", "A.w", "A.p"}),
        (choice.list.tail(1).list.first(), [1, 6], {"A.u", "A.w", "A.p"}),
    ]:
        check(frame.select(out=expr), values, refs, validate_event)
    shifted = choice.list.shift(2)
    prefixed = pl.concat_list("u", shifted)
    mapped = prefixed.list.eval(pl.concat_list(pl.element(), pl.lit(42)))
    check(
        frame.select(out=mapped.list.get(2, null_on_oob=True).list.last()),
        [None, 42],
        {"A.p"},
        validate_event,
    )


@pytest.mark.parametrize("method", ["sum", "mean", "arg_min", "arg_max", "null_count", "len"])
def test_eval_singleton_reductions(method, validate_event):
    frame = source(u=[1, 2], v=[3, None], w=[5, 6])
    result = pl.concat_list("u", "v", "w").list.eval(getattr(pl.element(), method)()).list.first()
    values = {
        "sum": [9, 8],
        "mean": [3, 4],
        "arg_min": [0, 0],
        "arg_max": [2, 2],
        "null_count": [0, 1],
        "len": [3, 3],
    }
    check(
        frame.select(out=result),
        values[method],
        set() if method == "len" else {"A.u", "A.v", "A.w"},
        validate_event,
    )
    for dep in frame.select(out=result).lineage.column_lineage_facet()["fields"]["out"][
        "inputFields"
    ]:
        assert [(s["description"], s["subtype"], s["masking"]) for s in dep["transformations"]] == [
            ("ListFunction.Concat", "TRANSFORMATION", False),
            (method, "AGGREGATION", method == "null_count"),
            ("ListFunction.Get", "TRANSFORMATION", method == "null_count"),
        ]


@pytest.mark.parametrize("fallback", [True, False])
def test_projected_struct_common_and_differing_members(fallback, validate_event):
    frame = source(p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6]).select(
        "p", a=pl.struct(inner=pl.struct(x="v", y="u")), b=pl.struct(inner=pl.struct(x="v", y="w"))
    )
    left = pl.when("p").then(pl.col("a"))
    result = left.fill_null(pl.col("b")) if fallback else left.otherwise(pl.col("b"))
    inner = result.struct.field("inner")
    check(frame.select(out=inner.struct.field("x")), [3, 4], {"A.v"}, validate_event)
    check(frame.select(out=inner.struct.field("y")), [1, 6], {"A.p", "A.u", "A.w"}, validate_event)


def test_sorted_nested_width_and_nullable_padding(validate_event):
    frame = source(p=[True, False], u=[1, 2], v=[3, 4], w=[5, 6], i=[7, 8])
    cat = pl.concat_list
    pairs = cat(cat("u", "v").repeat_by(1), cat("w", "i").repeat_by(1))
    check(
        frame.select(out=pairs.list.sort().list.eval(pl.element().list.len())),
        [[2, 2], [2, 2]],
        set(),
        validate_event,
    )
    check(
        frame.select(out=pairs.list.sort().list.first().list.len()), [2, 2], set(), validate_event
    )
    shifted = pl.when("p").then(cat("u", "v", "w")).list.shift(1)
    check(frame.select(out=shifted.list.gather([0])), [[None], None], {"A.p"}, validate_event)


def test_three_way_slot_presence_after_fill(validate_event):
    frame = source(
        p=[True, False, False], q=[False, True, False], u=[0, 1, 2], v=[3, 4, 5], w=[6, 7, 8]
    )
    cat = pl.concat_list
    choice = (
        pl.when("p")
        .then(cat("u"))
        .fill_null(pl.when("q").then(cat("u", "v")).otherwise(cat("u", "v", "w")))
    )
    selected = choice.list.eval(cat(pl.element(), pl.lit(42))).list.get(-3, null_on_oob=True)
    check(frame.select(out=selected.list.last()), [None, None, 42], {"A.p", "A.q"}, validate_event)


def test_projected_mapping_invalidates_shift_padding(validate_event):
    source_frame = source(xs=[[], [7]])
    mapped = source_frame.select(s=pl.col("xs").list.shift(1)).select(
        m=pl.col("s").list.eval(pl.element().is_null())
    )
    query = mapped.select(out=pl.col("m").list.agg(pl.element().first()))
    check(query, [None, True], {"A.xs"}, validate_event, confidence="inferred")


def test_join_nullability_survives_repeat_selection(validate_event):
    left = source(k=[1, 2])
    right = source("B", key=[1], n=[2]).select("key", r=pl.lit(7).repeat_by("n"))
    joined = left.join(right, left_on="k", right_on="key", how="left", validate="m:1")
    check(
        joined.select(out=pl.col("r").list.get(1, null_on_oob=True).is_null()),
        [False, True],
        {"A.k", "B.*", "B.key", "B.n"},
        validate_event,
    )
