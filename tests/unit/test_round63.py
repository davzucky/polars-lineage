import json
from typing import Any

import polars as pl
import pytest
from test_frame_height import source
from test_round43 import check
from test_round50 import FLAGS, configure


@pytest.mark.parametrize("names", ["mn", "xnm", "m", "ab", "am"])
def test_cast_fields_match_by_name(names: str, validate_event: Any) -> None:
    a = source(u=[None, 3], n=[None, 4], v=[8, 9])
    st = pl.struct(n="n", m=pl.col("u").fill_null(0))
    st = st.cast(pl.Struct(dict.fromkeys(names, pl.Int128)), strict=False)
    for name in names:
        values, refs = {
            "m": ([0, 3], {"A.u"}),
            "n": ([8, 4], {"A.n", "A.v"}),
        }.get(name, ([8, 9], {"A.v"}))
        check(
            a.select(out=st.struct.field(name).fill_null(pl.col("v"))), values, refs, validate_event
        )


@pytest.mark.parametrize(
    "dtype", [pl.Int64, pl.Struct({"k": pl.Int64}), pl.List(pl.Int64), pl.Array(pl.Int64, 2)]
)
def test_typed_sibling(dtype: Any, validate_event: Any) -> None:
    a = source(u=[None, 3], v=[8, 9])
    st = pl.struct(n=pl.lit(None, dtype=dtype), m=pl.col("u").fill_null(0))
    st = st.cast(pl.Struct({"n": dtype, "m": pl.Int128}))
    check(
        a.select(out=st.struct.field("m").fill_null(pl.col("v"))), [0, 3], {"A.u"}, validate_event
    )


@pytest.mark.parametrize("array", [False, True])
@pytest.mark.parametrize("depth", [0, 1, 2])
@pytest.mark.parametrize("strict", [False, True])
def test_container_cast_validity(
    array: bool, depth: int, strict: bool, validate_event: Any
) -> None:
    container = (lambda t: pl.Array(t, 1)) if array else pl.List
    u = pl.Series([["1" if strict else "bad"], None], dtype=container(pl.String))
    a = source(u=u, v=[8, 9])
    m = pl.col("u").fill_null(pl.lit(["2"], dtype=container(pl.String)))
    target = container(pl.Int64)
    for _ in range(depth):
        m = pl.struct(m=m)
        target = pl.Struct({"m": target})
    m = m.cast(target, strict=strict)
    for _ in range(depth):
        m = m.struct.field("m")
    fallback = pl.concat_list("v").cast(container(pl.Int64))
    for expr in (pl.coalesce(m, fallback), m.fill_null(fallback)):
        check(a.select(out=expr), [[1 if strict else None], [2]], {"A.u"}, validate_event)
    first = m.arr.first() if array else m.list.first()
    check(
        a.select(out=first.fill_null(pl.col("v"))),
        [1 if strict else 8, 2],
        {"A.u", "A.v"},
        validate_event,
    )


def test_list_to_array_width_check(validate_event: Any) -> None:
    dtype = pl.Array(pl.Int64, 2)
    m = pl.col("u").fill_null(pl.lit([0, 0])).cast(dtype, strict=False)
    expr = m.fill_null(pl.col("v").cast(dtype))
    a = source(u=[[1, 2], None], v=[[8, 8], [9, 9]])
    check(a.select(out=expr), [[1, 2], [0, 0]], {"A.u", "A.v"}, validate_event)
    invalid = source(u=[[1], None], v=[[8, 8], [9, 9]]).select(out=expr)
    for flags in FLAGS:
        with pytest.raises(pl.exceptions.ComputeError, match="specified width"):
            invalid.collect(optimizations=flags)
        configured = configure(invalid, flags)
        field = json.loads(configured.lineage.to_json())["fields"]["out"]
        event = json.loads(configured.lineage.to_openlineage_json())
        validate_event(event)
        ol = event["outputs"][0]["facets"]["columnLineage"]["fields"]["out"]
        assert {dep["field"] for dep in field["input_fields"]} == {"u", "v"}
        assert {dep["field"] for dep in ol["inputFields"]} == {"u", "v"}
