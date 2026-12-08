from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check


def test_scalar_struct(validate_event: Any) -> None:
    a = source(u=[4, None], s=["2", None], v=[8, 9])
    for expr, target, values, refs in [
        (pl.col("u").fill_null(0), pl.Int128, [4, 0], {"A.u"}),
        (pl.col("u").fill_null(0), pl.Null, [8, 9], {"A.v"}),
        (pl.col("u"), pl.Int64, [4, 9], {"A.u", "A.v"}),
        (pl.col("s").fill_null("bad"), pl.Int64, [2, 9], {"A.s", "A.v"}),
    ]:
        cast = expr.cast(pl.Struct({"x": target}), strict=False)
        check(
            a.select(out=cast.struct.field("x").fill_null(pl.col("v"))),
            values,
            refs,
            validate_event,
        )
        if expr.meta.eq(pl.col("u")):
            check(a.select(out=cast.is_null()), [False, True], {"A.u"}, validate_event)
        else:
            check(a.select(out=cast.is_null()), [False, False], set(), validate_event)


@pytest.mark.parametrize("array", [False, True])
@pytest.mark.parametrize("conditional", [False, True])
def test_element_struct(array: bool, conditional: bool, validate_event: Any) -> None:
    a = source(u=[4, None], n=[2, 1], p=[True, False], v=[8, 9])
    s = pl.struct(keep="u", drop="n")
    if conditional:
        s = pl.when("p").then(s)
    xs = pl.concat_arr(s) if array else pl.concat_list(s)
    for dtype in [pl.Int64, pl.Null]:
        elem = pl.Struct({"keep": dtype})
        refs = ({"A.u"} if dtype != pl.Null else set()) | ({"A.p"} if conditional else set())
        for target in [pl.Array(elem, 1), pl.List(elem)] if array else [pl.List(elem)]:
            c = pl.struct(xs=xs).cast(pl.Struct({"xs": target}), strict=False).struct.field("xs")
            first = 4 if dtype != pl.Null else None
            check(
                a.select(out=c),
                [[{"keep": first}], [None if conditional else {"keep": None}]],
                refs,
                validate_event,
            )
            access = c.arr if isinstance(target, pl.Array) else c.list
            for item in [access.first(), access.get(0), c.explode()]:
                check(
                    a.select(out=item.struct.field("keep").fill_null(pl.col("v"))),
                    [first or 8, 9],
                    refs | {"A.v"} if first else {"A.v"},
                    validate_event,
                )


def test_null_member_and_outer_mask(validate_event: Any) -> None:
    a = source(
        s=pl.Series([None, {"m": None}], dtype=pl.Struct({"m": pl.Null})),
        u=[1, 2],
        n=[2, 1],
        v=[8, 9],
        g=[0, 0],
        y=[0, 1],
    )
    for c, values, refs in [
        (pl.col("s").cast(pl.Struct({"m": pl.Int64})), [None, {"m": None}], {"A.s"}),
        (
            pl.struct(m="u").shift().cast(pl.Struct({"m": pl.Null}), strict=False),
            [None, {"m": None}],
            {"A.*"},
        ),
        (
            pl.struct(m="u").shift().sort_by("n").cast(pl.Struct({"m": pl.Null}), strict=False),
            [{"m": None}, None],
            {"A.*", "A.n"},
        ),
        (
            pl.struct(m="u")
            .shift()
            .over("g", order_by="y")
            .cast(pl.Struct({"m": pl.Null}), strict=False),
            [None, {"m": None}],
            {"A.*", "A.g", "A.y"},
        ),
    ]:
        check(a.select(out=c), values, refs, validate_event)
        check(
            a.select(out=c.struct.field("m").fill_null(pl.col("v"))),
            [8, 9],
            {"A.v"},
            validate_event,
        )
    check(
        a.select(out=pl.col("s").struct.field("m").fill_null(pl.col("v"))),
        [8, 9],
        {"A.v"},
        validate_event,
    )


def test_cast_validity_classification(validate_event: Any) -> None:
    import json

    a = source(s=pl.Series([None, {"m": 7}], dtype=pl.Struct({"m": pl.Int64})))
    q = a.select(out=pl.col("s").cast(pl.Struct({"missing": pl.Int64}), strict=False))
    check(q, [None, {"missing": None}], {"A.s"}, validate_event)
    for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
        frame = pl.LazyFrame._from_pyldf(q._ldf.with_optimizations(flags._pyoptflags))
        field = json.loads(frame.lineage.to_json())["fields"]["out"]["input_fields"][0]
        event = json.loads(frame.lineage.to_openlineage_json())
        validate_event(event)
        facet = event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]["inputFields"][0]
        assert field["transformations"] == facet["transformations"]
        assert {(step["type"], step["subtype"]) for step in field["transformations"]} == {
            ("DIRECT", "TRANSFORMATION")
        }


@pytest.mark.parametrize(
    ("values", "src", "dst", "fill", "expected"),
    [
        ([None, 1e100], pl.Float64, pl.Float32, 0.0, [0.0, float("inf")]),
        ([None, False], pl.Boolean, pl.String, True, ["true", "false"]),
    ],
)
def test_total_cast(
    values: list[Any], src: Any, dst: Any, fill: Any, expected: list[Any], validate_event: Any
) -> None:
    a = source(u=pl.Series(values, dtype=src), v=[8, 9])
    value = pl.col("u").fill_null(fill)
    for cast in [
        value.cast(dst, strict=False),
        pl.struct(m=value).cast(pl.Struct({"m": dst}), strict=False).struct.field("m"),
    ]:
        check(
            a.select(out=cast.fill_null(pl.col("v").cast(dst))), expected, {"A.u"}, validate_event
        )


def test_physical_null_column(validate_event: Any) -> None:
    a = source(u=pl.Series([None, None], dtype=pl.Null), v=[8, 9])
    for value in [pl.col("u"), pl.col("u").cast(pl.Int64)]:
        check(a.select(out=value.fill_null(pl.col("v"))), [8, 9], {"A.v"}, validate_event)


def test_nested_container_cast(validate_event: Any) -> None:
    a = source(u=[4, None], n=[2, 1])
    xs = pl.concat_arr(pl.concat_list(pl.struct(keep="u", drop="n")))
    cast = xs.cast(pl.List(pl.List(pl.Struct({"keep": pl.Int64}))), strict=False)
    check(a.select(out=cast), [[[{"keep": 4}]], [[{"keep": None}]]], {"A.u"}, validate_event)
    check(
        a.select(out=cast.list.first().list.first().struct.field("keep")),
        [4, None],
        {"A.u"},
        validate_event,
    )
