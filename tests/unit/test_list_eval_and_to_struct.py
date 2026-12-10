from __future__ import annotations

import datetime as dt
import json
from typing import Any

import polars as pl
import polars_lineage  # noqa: F401
import pytest


def _lineage(lf: pl.LazyFrame, validate_event: Any) -> dict[str, Any]:
    event = lf.lineage.to_openlineage(
        event_time="2026-01-01T00:00:00Z",
        run_id="00000000-0000-0000-0000-000000000001",
    )
    validate_event(event)
    return json.loads(lf.lineage.to_json())


def _refs(model: dict[str, Any], name: str) -> set[tuple[str, str]]:
    return {(dep["dataset"]["name"], dep["field"]) for dep in model["fields"][name]["input_fields"]}


def _confidence(model: dict[str, Any], name: str) -> str:
    return str(model["fields"][name]["confidence"])


def _sample_frame() -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "id": [1, 2],
            "s": ["x", "y"],
            "x": ["a, b", "c"],
            "primary_codes": [["A 1", "B  2"], None],
            "fallback_codes": [["C 3"], ["D 4"]],
            "strs": [["a", "", "b"], ["c", " "]],
            "nums": [[3, 1, 2], [5, 4]],
            "docs": [[{"a": 1, "b": "hi"}], None],
            "structs": [
                [
                    {
                        "name": "NORTH",
                        "val": 1.0,
                        "label": "x",
                        "flag": True,
                        "a": 1,
                        "b": 2,
                        "added_date": None,
                        "rate_pct": "",
                        "notice_days": "10",
                    }
                ],
                [
                    {
                        "name": "EU",
                        "val": None,
                        "label": "y",
                        "flag": False,
                        "a": 3,
                        "b": 4,
                        "added_date": dt.date(2024, 1, 1),
                        "rate_pct": "0.5",
                        "notice_days": "",
                    }
                ],
            ],
            "dated_value": [
                {"date": dt.date(2024, 1, 1), "value": None},
                {"date": dt.date(2024, 1, 2), "value": 1.5},
            ],
            "has_flag": ["no", "yes"],
            "pair": ["foo-bar", "baz-qux"],
            "p": [True, False],
        },
        schema={
            "id": pl.Int64,
            "s": pl.String,
            "x": pl.String,
            "primary_codes": pl.List(pl.String),
            "fallback_codes": pl.List(pl.String),
            "strs": pl.List(pl.String),
            "nums": pl.List(pl.Int64),
            "docs": pl.List(pl.Struct({"a": pl.Int64, "b": pl.String})),
            "structs": pl.List(
                pl.Struct(
                    {
                        "name": pl.String,
                        "val": pl.Float64,
                        "label": pl.String,
                        "flag": pl.Boolean,
                        "a": pl.Int64,
                        "b": pl.Int64,
                        "added_date": pl.Date,
                        "rate_pct": pl.String,
                        "notice_days": pl.String,
                    }
                )
            ),
            "dated_value": pl.Struct({"date": pl.Date, "value": pl.Float64}),
            "has_flag": pl.String,
            "pair": pl.String,
            "p": pl.Boolean,
        },
    ).lineage.add_source(name="src")


# ---------------------------------------------------------------------------
# 1. list.eval / list.filter / list.any / list.all patterns
# ---------------------------------------------------------------------------


def test_list_eval_struct_field_isolation_no_cross_pollution(validate_event: Any) -> None:
    lf = _sample_frame()

    # concat_list(struct(id, s)).list.eval(element().struct.field("id")) must NOT depend on s
    q1 = lf.select(
        out=pl.concat_list(pl.struct("id", "s")).list.eval(pl.element().struct.field("id"))
    )
    assert q1.collect()["out"].to_list() == [[1], [2]]
    m1 = _lineage(q1, validate_event)
    assert _confidence(m1, "out") == "exact"
    assert _refs(m1, "out") == {("src", "id")}

    # Rebuilding struct inside list.eval and then extracting one field must keep isolation
    rebuilt = pl.concat_list(pl.struct("id", "s")).list.eval(
        pl.struct(
            pl.element().struct.field("id").alias("n"),
            pl.element().struct.field("s").alias("v"),
        )
    )
    q2 = lf.select(out=rebuilt.list.eval(pl.element().struct.field("n")))
    assert q2.collect()["out"].to_list() == [[1], [2]]
    m2 = _lineage(q2, validate_event)
    assert _confidence(m2, "out") == "exact"
    assert _refs(m2, "out") == {("src", "id")}

    q3 = lf.select(xs=rebuilt).explode("xs").select(out=pl.col("xs").struct.field("n"))
    assert q3.collect()["out"].to_list() == [1, 2]
    m3 = _lineage(q3, validate_event)
    assert _confidence(m3, "out") == "exact"
    assert _refs(m3, "out") == {("src", "id")}


def test_list_eval_compound_receivers_and_chained_evals(validate_event: Any) -> None:
    lf = _sample_frame()

    # fill_null([]) on source List(Struct)
    q_docs = lf.select(
        out=pl.col("docs")
        .fill_null([])
        .list.eval(
            pl.struct(
                pl.element().struct.field("a").alias("x"),
                pl.lit(1).alias("one"),
            )
        )
    )
    assert q_docs.collect()["out"].to_list() == [[{"x": 1, "one": 1}], []]
    m_docs = _lineage(q_docs, validate_event)
    assert _confidence(m_docs, "out") == "exact"
    assert _refs(m_docs, "out") == {("src", "docs")}

    # fill_null([]) on conditional concat_list(struct) preserves per-field isolation
    cond_docs = pl.when("p").then(pl.concat_list(pl.struct("id", "s"))).fill_null([])
    q_cond = lf.select(out=cond_docs.list.eval(pl.element().struct.field("id")))
    assert q_cond.collect()["out"].to_list() == [[1], []]
    m_cond = _lineage(q_cond, validate_event)
    assert _confidence(m_cond, "out") == "exact"
    assert _refs(m_cond, "out") == {("src", "id"), ("src", "p")}

    # str.split(",").list.eval(strip_chars())
    q_split = lf.select(out=pl.col("x").str.split(",").list.eval(pl.element().str.strip_chars()))
    assert q_split.collect()["out"].to_list() == [["a", "b"], ["c"]]
    m_split = _lineage(q_split, validate_event)
    assert _confidence(m_split, "out") == "exact"
    assert _refs(m_split, "out") == {("src", "x")}

    # Chained list.eval(...).list.eval(...)
    q_chain = lf.select(
        out=pl.col("strs")
        .list.eval(pl.element().str.strip_chars())
        .list.eval(pl.element().filter(pl.element() != ""))
    )
    assert q_chain.collect()["out"].to_list() == [["a", "b"], ["c"]]
    m_chain = _lineage(q_chain, validate_event)
    assert _confidence(m_chain, "out") == "exact"
    assert _refs(m_chain, "out") == {("src", "strs")}

    # pl.coalesce(...).list.eval(str.replace_all(r"\s+", ""))
    q_coal = lf.select(
        out=pl.coalesce("primary_codes", "fallback_codes").list.eval(
            pl.element().str.replace_all(r"\s+", "")
        )
    )
    assert q_coal.collect()["out"].to_list() == [["A1", "B2"], ["D4"]]
    m_coal = _lineage(q_coal, validate_event)
    assert _confidence(m_coal, "out") == "exact"
    assert _refs(m_coal, "out") == {("src", "primary_codes"), ("src", "fallback_codes")}

    # nums.list.sort().list.eval(element().diff())
    q_diff = lf.select(out=pl.col("nums").list.sort().list.eval(pl.element().diff()))
    assert q_diff.collect()["out"].to_list() == [[None, 1, 1], [None, 1]]
    m_diff = _lineage(q_diff, validate_event)
    assert _confidence(m_diff, "out") == "exact"
    assert _refs(m_diff, "out") == {("src", "nums")}


def test_list_eval_any_all_filter_replace_when(validate_event: Any) -> None:
    lf = _sample_frame()

    # list.eval(field == "NORTH").list.any() / .list.all() + ignore_nulls=False
    q_bool = lf.select(
        any_default=pl.col("structs")
        .list.eval(pl.element().struct.field("name") == "NORTH")
        .list.any(),
        all_default=pl.col("structs")
        .list.eval(pl.element().struct.field("name") == "NORTH")
        .list.all(),
        any_kleene=pl.col("structs")
        .list.eval(pl.element().struct.field("name") == "NORTH")
        .list.any(ignore_nulls=False),
        all_kleene=pl.col("structs")
        .list.eval(pl.element().struct.field("name") == "NORTH")
        .list.all(ignore_nulls=False),
    )
    assert q_bool.collect().to_dict(as_series=False) == {
        "any_default": [True, False],
        "all_default": [True, False],
        "any_kleene": [True, False],
        "all_kleene": [True, False],
    }
    m_bool = _lineage(q_bool, validate_event)
    for col_name in ("any_default", "all_default", "any_kleene", "all_kleene"):
        assert _confidence(m_bool, col_name) == "exact"
        assert _refs(m_bool, col_name) == {("src", "structs")}

    # Outer nullability of list.any() on conditional concat_list depends only on predicate
    q_any_null = lf.select(
        out=pl.when("p").then(pl.concat_list(pl.col("id") > 0)).list.any().is_null()
    )
    assert q_any_null.collect()["out"].to_list() == [False, True]
    m_any_null = _lineage(q_any_null, validate_event)
    assert _confidence(m_any_null, "out") == "exact"
    assert _refs(m_any_null, "out") == {("src", "p")}

    # field.filter(label == "x").list.first()
    q_filt_first = lf.select(
        out=pl.col("structs")
        .list.eval(
            pl.element().struct.field("val").filter(pl.element().struct.field("label") == "x")
        )
        .list.first()
    )
    assert q_filt_first.collect()["out"].to_list() == [1.0, None]
    m_filt_first = _lineage(q_filt_first, validate_event)
    assert _confidence(m_filt_first, "out") == "exact"
    assert _refs(m_filt_first, "out") == {("src", "structs")}

    # when/then/otherwise and when/then without otherwise
    q_when = lf.select(
        with_else=pl.col("structs").list.eval(
            pl.when(pl.element().struct.field("flag"))
            .then(pl.element().struct.field("a"))
            .otherwise(pl.element().struct.field("b"))
        ),
        no_else=pl.col("structs").list.eval(
            pl.when(pl.element().struct.field("flag")).then(pl.element().struct.field("a"))
        ),
    )
    assert q_when.collect().to_dict(as_series=False) == {
        "with_else": [[1], [4]],
        "no_else": [[1], [None]],
    }
    m_when = _lineage(q_when, validate_event)
    for col_name in ("with_else", "no_else"):
        assert _confidence(m_when, col_name) == "exact"
        assert _refs(m_when, col_name) == {("src", "structs")}

    # list.filter(element().is_in([...])) and list.eval(element().replace({...}))
    q_ops = lf.select(
        filtered=pl.col("strs").list.filter(pl.element().is_in(["a", "b"])),
        replaced=pl.col("strs").list.eval(pl.element().replace({"a": "z"})),
    )
    assert q_ops.collect().to_dict(as_series=False) == {
        "filtered": [["a", "b"], []],
        "replaced": [["z", "", "b"], ["c", " "]],
    }
    m_ops = _lineage(q_ops, validate_event)
    for col_name in ("filtered", "replaced"):
        assert _confidence(m_ops, col_name) == "exact"
        assert _refs(m_ops, col_name) == {("src", "strs")}


def test_list_eval_multiple_calls_nested_broadcast_and_reduction(validate_event: Any) -> None:
    lf = pl.LazyFrame(
        {
            "xs": [[1, 2], [3], [], None],
            "ys": [[10], [20, 30], [40], [50]],
            "nested": [[[1, 2], [3]], [[4]], [], None],
            "arr": [[1, 2], [3, 4], [5, 6], None],
        },
        schema={
            "xs": pl.List(pl.Int64),
            "ys": pl.List(pl.Int64),
            "nested": pl.List(pl.List(pl.Int64)),
            "arr": pl.Array(pl.Int64, 2),
        },
    ).lineage.add_source(name="src")

    q = lf.select(
        combined=pl.col("xs").list.eval(pl.element() > 1).list.any()
        & pl.col("ys").list.eval(pl.element() > 15).list.any(),
        nested_eval=pl.col("nested").list.eval(pl.element().list.eval(pl.element() + 1)),
        broadcast=pl.col("xs").list.eval(pl.lit(42)),
        reduced=pl.col("xs").list.eval(pl.element().sum()),
        arr_eval=pl.col("arr").arr.eval(pl.element() * 2),
        arr_as_list=pl.col("arr").arr.eval(pl.element().sum(), as_list=True),
    )
    df = q.collect()
    assert df["combined"].to_list() == [False, True, False, None]
    assert df["nested_eval"].to_list() == [[[2, 3], [4]], [[5]], [], None]
    assert df["broadcast"].to_list() == [[42, 42], [42], [], None]
    assert df["reduced"].to_list() == [[3], [3], [0], None]
    assert df["arr_eval"].to_list() == [[2, 4], [6, 8], [10, 12], None]
    assert df["arr_as_list"].to_list() == [[3], [7], [11], None]

    model = _lineage(q, validate_event)
    assert _confidence(model, "combined") == "exact"
    assert _refs(model, "combined") == {("src", "xs"), ("src", "ys")}
    assert _confidence(model, "nested_eval") == "exact"
    assert _refs(model, "nested_eval") == {("src", "nested")}
    assert _confidence(model, "broadcast") == "exact"
    assert _refs(model, "broadcast") == {("src", "xs")}
    assert _confidence(model, "reduced") == "exact"
    assert _refs(model, "reduced") == {("src", "xs")}
    assert _confidence(model, "arr_eval") == "exact"
    assert _refs(model, "arr_eval") == {("src", "arr")}
    assert _confidence(model, "arr_as_list") == "exact"
    assert _refs(model, "arr_as_list") == {("src", "arr")}


# ---------------------------------------------------------------------------
# 2. list.to_struct(...).struct.unnest() & arr.to_struct(...)
# ---------------------------------------------------------------------------


def test_list_to_struct_dynamic_and_fixed_per_slot_lineage(validate_event: Any) -> None:
    lf = _sample_frame()

    # Dynamic list: str.split("-").list.to_struct(fields=...).struct.unnest()
    q_split = lf.select(
        pl.col("pair").str.split("-").list.to_struct(fields=["p1", "p2"]).struct.unnest()
    )
    assert q_split.collect().to_dict(as_series=False) == {
        "p1": ["foo", "baz"],
        "p2": ["bar", "qux"],
    }
    m_split = _lineage(q_split, validate_event)
    for col_name in ("p1", "p2"):
        assert _confidence(m_split, col_name) == "exact"
        assert _refs(m_split, col_name) == {("src", "pair")}

    # Fixed concat_list -> per-slot provenance and OOB field is all-null (zero deps)
    q_fixed = lf.select(
        pl.concat_list("id", "s").list.to_struct(fields=["p1", "p2", "p3"]).struct.unnest()
    )
    assert q_fixed.collect().to_dict(as_series=False) == {
        "p1": ["1", "2"],
        "p2": ["x", "y"],
        "p3": [None, None],
    }
    m_fixed = _lineage(q_fixed, validate_event)
    assert _confidence(m_fixed, "p1") == "exact"
    assert _refs(m_fixed, "p1") == {("src", "id")}
    assert _confidence(m_fixed, "p2") == "exact"
    assert _refs(m_fixed, "p2") == {("src", "s")}
    assert _confidence(m_fixed, "p3") == "exact"
    assert _refs(m_fixed, "p3") == set()

    # Conditional concat_list outer/inner nullability
    cond_struct = (
        pl.when("p").then(pl.concat_list(pl.lit(1), "id")).list.to_struct(fields=["f0", "f1", "f2"])
    )
    q_nulls = lf.select(
        outer_null=cond_struct.is_null(),
        f0_null=cond_struct.struct.field("f0").is_null(),
        f1_null=cond_struct.struct.field("f1").is_null(),
        f2_null=cond_struct.struct.field("f2").is_null(),
    )
    assert q_nulls.collect().to_dict(as_series=False) == {
        "outer_null": [False, True],
        "f0_null": [False, True],
        "f1_null": [False, True],
        "f2_null": [True, True],
    }
    m_nulls = _lineage(q_nulls, validate_event)
    assert _confidence(m_nulls, "outer_null") == "exact"
    assert _refs(m_nulls, "outer_null") == {("src", "p")}
    assert _confidence(m_nulls, "f0_null") == "exact"
    assert _refs(m_nulls, "f0_null") == {("src", "p")}
    assert _confidence(m_nulls, "f1_null") == "exact"
    assert _refs(m_nulls, "f1_null") == {("src", "id"), ("src", "p")}
    assert _confidence(m_nulls, "f2_null") == "exact"
    assert _refs(m_nulls, "f2_null") == set()


def test_array_to_struct_unnest_lineage(validate_event: Any) -> None:
    lf = pl.LazyFrame(
        {"a": [1, 2], "b": [10, 20], "arr": [[1, 2], [3, 4]]},
        schema={"a": pl.Int64, "b": pl.Int64, "arr": pl.Array(pl.Int64, 2)},
    ).lineage.add_source(name="src")

    q_fixed = lf.select(pl.concat_arr("a", "b").arr.to_struct().struct.unnest())
    assert q_fixed.collect().to_dict(as_series=False) == {"field_0": [1, 2], "field_1": [10, 20]}
    m_fixed = _lineage(q_fixed, validate_event)
    assert _confidence(m_fixed, "field_0") == "exact"
    assert _refs(m_fixed, "field_0") == {("src", "a")}
    assert _confidence(m_fixed, "field_1") == "exact"
    assert _refs(m_fixed, "field_1") == {("src", "b")}

    q_src = lf.select(pl.col("arr").arr.to_struct(fields=["left", "right"]).struct.unnest())
    assert q_src.collect().to_dict(as_series=False) == {"left": [1, 3], "right": [2, 4]}
    m_src = _lineage(q_src, validate_event)
    for col_name in ("left", "right"):
        assert _confidence(m_src, col_name) == "exact"
        assert _refs(m_src, col_name) == {("src", "arr")}


# ---------------------------------------------------------------------------
# 3. StructEval with_fields patterns (top-level and inside list.eval)
# ---------------------------------------------------------------------------


def test_struct_eval_with_fields_patterns(validate_event: Any) -> None:
    lf = _sample_frame()

    # Pattern 1: top-level with_fields; untouched `date`
    # must NOT depend on has_flag
    q_top = lf.select(
        dv=pl.col("dated_value").struct.with_fields(
            pl.coalesce(
                pl.field("value"),
                pl.when(pl.col("has_flag") == "no").then(0.0),
            )
        )
    ).unnest("dv")
    assert q_top.collect().to_dict(as_series=False) == {
        "date": [dt.date(2024, 1, 1), dt.date(2024, 1, 2)],
        "value": [0.0, 1.5],
    }
    m_top = _lineage(q_top, validate_event)
    assert _confidence(m_top, "date") == "exact"
    assert _refs(m_top, "date") == {("src", "dated_value")}
    assert _confidence(m_top, "value") == "exact"
    assert _refs(m_top, "value") == {("src", "dated_value"), ("src", "has_flag")}

    # Pattern 2: inside list.eval single-field fill_null(today)
    today = dt.date(2025, 1, 1)
    q_single = lf.select(
        out=pl.col("structs").list.eval(
            pl.element().struct.with_fields(pl.field("added_date").fill_null(today))
        )
    )
    assert [row[0]["added_date"] for row in q_single.collect()["out"].to_list()] == [
        today,
        dt.date(2024, 1, 1),
    ]
    m_single = _lineage(q_single, validate_event)
    assert _confidence(m_single, "out") == "exact"
    assert _refs(m_single, "out") == {("src", "structs")}

    # And untouched field isolation inside list.eval(struct.with_fields(...))
    q_single_iso = lf.select(
        out=pl.concat_list(pl.struct("id", "s"))
        .list.eval(pl.element().struct.with_fields(pl.field("s").fill_null("fallback")))
        .list.eval(pl.element().struct.field("id"))
    )
    assert q_single_iso.collect()["out"].to_list() == [[1], [2]]
    m_single_iso = _lineage(q_single_iso, validate_event)
    assert _confidence(m_single_iso, "out") == "exact"
    assert _refs(m_single_iso, "out") == {("src", "id")}

    # Pattern 3: inside list.eval multi-field replace + Decimal cast
    q_multi = lf.select(
        out=pl.col("structs").list.eval(
            pl.element().struct.with_fields(
                pl.field(["rate_pct", "notice_days"]).replace("", None).cast(pl.Decimal(30, 10))
            )
        )
    )
    rows = q_multi.collect()["out"].to_list()
    assert rows[0][0]["rate_pct"] is None
    assert str(rows[0][0]["notice_days"]) == "10.0000000000"
    m_multi = _lineage(q_multi, validate_event)
    assert _confidence(m_multi, "out") == "exact"
    assert _refs(m_multi, "out") == {("src", "structs")}


# ---------------------------------------------------------------------------
# 4. Negative & soundness regression tests
# ---------------------------------------------------------------------------


def test_list_eval_soundness_fallbacks(validate_event: Any) -> None:
    lf = _sample_frame()

    # Python UDF inside list.eval must NEVER be executed and MUST stay inferred
    def boom(x: Any) -> Any:
        raise AssertionError("UDF must not run during lineage extraction")

    q_udf = lf.select(
        out=pl.col("nums").list.eval(pl.element().map_elements(boom, return_dtype=pl.Int64))
    )
    m_udf = _lineage(q_udf, validate_event)
    assert _confidence(m_udf, "out") == "inferred"
    assert _refs(m_udf, "out") == {("src", "nums")}

    # map_fields is exact for the whole list, but extracting a field afterward must be inferred
    q_map_whole = lf.select(
        out=pl.col("structs").list.eval(pl.element().name.map_fields(str.lower))
    )
    m_map_whole = _lineage(q_map_whole, validate_event)
    assert _confidence(m_map_whole, "out") == "exact"
    assert _refs(m_map_whole, "out") == {("src", "structs")}

    q_map_field = (
        lf.select(xs=pl.col("structs").list.eval(pl.element().name.map_fields(str.lower)))
        .explode("xs")
        .select(out=pl.col("xs").struct.field("name"))
    )
    m_map_field = _lineage(q_map_field, validate_event)
    assert _confidence(m_map_field, "out") == "inferred"
    assert _refs(m_map_field, "out") == {("src", "structs")}

    # diff(null_behavior="drop") drops the first `n` elements regardless of values:
    # length depends only on input length and lag, so fixed concat_list has zero deps.
    q_diff_drop = lf.select(
        out=pl.concat_list("id", "id").list.eval(pl.element().diff(null_behavior="drop")).list.len()
    )
    assert q_diff_drop.collect()["out"].to_list() == [1, 1]
    m_diff_drop = _lineage(q_diff_drop, validate_event)
    assert _confidence(m_diff_drop, "out") == "exact"
    assert _refs(m_diff_drop, "out") == set()


@pytest.mark.parametrize("bad_field", ["a)b", 'a"b', "a(b"])
def test_ambiguous_struct_field_inside_list_eval_stays_inferred(
    bad_field: str, validate_event: Any
) -> None:
    lf = pl.LazyFrame(
        {"xs": [[{bad_field: 1, "ok": 2}]]},
        schema={"xs": pl.List(pl.Struct({bad_field: pl.Int64, "ok": pl.Int64}))},
    ).lineage.add_source(name="src")
    q = lf.select(out=pl.col("xs").list.eval(pl.element().struct.field(bad_field)))
    assert q.collect()["out"].to_list() == [[1]]
    model = _lineage(q, validate_event)
    assert _confidence(model, "out") == "inferred"
    assert _refs(model, "out") == {("src", "xs")}


# ---------------------------------------------------------------------------
# 5. Adversarial review regression tests
# ---------------------------------------------------------------------------


def test_list_eval_datetime_literal_binary_keeps_element(validate_event: Any) -> None:
    lf = pl.LazyFrame(
        {
            "ts1": [dt.datetime(2024, 1, 2, 0, 0), dt.datetime(2023, 1, 1, 0, 0)],
            "ts2": [dt.datetime(2023, 1, 1, 0, 0), dt.datetime(2024, 6, 1, 0, 0)],
        }
    ).lineage.add_source(name="src")
    q = lf.select(
        out=pl.concat_list(["ts1", "ts2"]).list.eval(
            pl.lit(dt.datetime(2024, 1, 1, 0, 0)) < pl.element()
        )
    )
    assert q.collect()["out"].to_list() == [[True, False], [False, True]]
    model = _lineage(q, validate_event)
    assert _confidence(model, "out") == "exact"
    assert _refs(model, "out") == {("src", "ts1"), ("src", "ts2")}


def test_list_eval_quote_and_backslash_injection_never_drops_deps(validate_event: Any) -> None:
    lf = pl.LazyFrame({"a": ["secret_a"], "b": ["secret_b"]}).lineage.add_source(name="src")

    # Trailing backslash + unescaped quote must not swallow element()
    q_bs = lf.select(
        out=pl.concat_list(["a", "b"]).list.eval(
            pl.concat_str([pl.lit("p"), pl.lit("a\\"), pl.element(), pl.lit(', "c')])
        )
    )
    assert q_bs.collect()["out"].to_list() == [['pa\\secret_a, "c', 'pa\\secret_b, "c']]
    m_bs = _lineage(q_bs, validate_event)
    assert _confidence(m_bs, "out") == "inferred"
    assert _refs(m_bs, "out") == {("src", "a"), ("src", "b")}

    # Quote-only smuggling without backslash must not swallow element()
    q_quote = lf.select(
        out=pl.concat_list(["a", "b"]).list.eval(
            pl.concat_str([pl.lit("p"), pl.lit('a", '), pl.element(), pl.lit(', "d')])
        )
    )
    assert q_quote.collect()["out"].to_list() == [['pa", secret_a, "d', 'pa", secret_b, "d']]
    m_quote = _lineage(q_quote, validate_event)
    assert _confidence(m_quote, "out") == "inferred"
    assert _refs(m_quote, "out") == {("src", "a"), ("src", "b")}

    # Quote injection in replace_strict IPC list literal must fall back conservatively
    q_rep = lf.select(
        out=pl.concat_list(["a", "b"]).list.eval(
            pl.element().replace_strict(
                {"a": 'b", '},
                default=pl.concat_str([pl.element(), pl.lit(', "z')]),
            )
        )
    )
    m_rep = _lineage(q_rep, validate_event)
    assert _confidence(m_rep, "out") == "inferred"
    assert _refs(m_rep, "out") == {("src", "a"), ("src", "b")}

    # Quote injection attempting col("secret") or fake element() must not claim exact
    lf2 = pl.LazyFrame({"a": [["hello", "world"]], "secret": [["s1", "s2"]]}).lineage.add_source(
        name="src"
    )
    q_col = lf2.select(out=pl.col("a").list.eval(pl.element() == 'x" | col("secret") == "y'))
    m_col = _lineage(q_col, validate_event)
    assert _confidence(m_col, "out") == "inferred"

    q_const = lf.select(out=pl.concat_list(["a", "b"]).list.eval(pl.lit('foo" + element() + "bar')))
    m_const = _lineage(q_const, validate_event)
    assert _confidence(m_const, "out") == "inferred"


def test_list_eval_replace_strict_and_arr_unique_dtype_precision(validate_event: Any) -> None:
    # replace_strict returning List inside concat_list must not drop element deps
    lf = pl.LazyFrame({"a": [1, 2], "b": [2, 1]}).lineage.add_source(name="src")
    nested = pl.concat_list(
        [
            pl.element().replace_strict(
                {1: [10, 20]}, default=[30], return_dtype=pl.List(pl.Int64)
            ),
            pl.lit(99),
        ]
    )
    q = lf.select(
        get1=pl.concat_list(["a", "b"]).list.eval(nested.list.get(1)),
        lens=pl.concat_list(["a", "b"]).list.eval(nested.list.len()),
    )
    assert q.collect().to_dict(as_series=False) == {
        "get1": [[20, 99], [99, 20]],
        "lens": [[3, 2], [2, 3]],
    }
    m = _lineage(q, validate_event)
    for col_name in ("get1", "lens"):
        assert _refs(m, col_name) == {("src", "a"), ("src", "b")}

    # arr.unique() (as_list=true) inside concat_list must be typed as List, not Array
    lf_arr = pl.LazyFrame(
        {"a1": pl.Series([[10, 20, 30, 10], [40, 40, 40, 40]], dtype=pl.Array(pl.Int64, 4))}
    ).lineage.add_source(name="src")
    q_arr = lf_arr.select(
        out=pl.concat_list([pl.col("a1")]).list.eval(
            pl.concat_list([pl.element().arr.unique(), pl.lit(99)]).list.get(1)
        ),
        lens=pl.concat_list([pl.col("a1")]).list.eval(
            pl.concat_list([pl.element().arr.unique(), pl.lit(99)]).list.len()
        ),
    )
    assert q_arr.collect().to_dict(as_series=False) == {"out": [[20], [99]], "lens": [[4], [2]]}
    m_arr = _lineage(q_arr, validate_event)
    for col_name in ("out", "lens"):
        assert _confidence(m_arr, col_name) == "exact"
        assert _refs(m_arr, col_name) == {("src", "a1")}


def test_list_eval_series_literal_shadowed_struct_and_dynamic_quoted_field(
    validate_event: Any,
) -> None:
    # Unnamed Series literal inside struct.with_fields overwrites "" (not "literal")
    lf_ser = pl.LazyFrame({"secret": [42, 99]}).lineage.add_source(name="src")
    q_ser = lf_ser.select(
        leaked=pl.concat_list([pl.struct(pl.lit(0).alias(""), pl.col("secret").alias("secret"))])
        .list.eval(pl.element().struct.with_fields(pl.lit(pl.Series([1])) * pl.field("secret")))
        .list.get(0)
        .struct.field("")
    )
    assert q_ser.collect()["leaked"].to_list() == [42, 99]
    m_ser = _lineage(q_ser, validate_event)
    assert _confidence(m_ser, "leaked") == "inferred"
    assert _refs(m_ser, "leaked") == {("src", "secret")}

    # Inner struct.with_fields shadowing outer field name with different dtype must not leak dtype
    lf_st = pl.LazyFrame(
        {"st": [[{"a": 1, "b": [10, None]}], [{"a": 2, "b": [30, 40]}]]}
    ).lineage.add_source(name="src")
    q_st = lf_st.select(
        res_isnull=pl.col("st")
        .fill_null(pl.lit([], dtype=pl.List(pl.Struct({"a": pl.Int64, "b": pl.List(pl.Int64)}))))
        .list.eval(
            pl.struct(pl.element().struct.field("b").alias("a"))
            .struct.with_fields(
                pl.concat_list([pl.field("a"), pl.lit(99)]).list.get(1).alias("out")
            )
            .struct.field("out")
        )
        .list.eval(pl.element().is_null())
    )
    assert q_st.collect()["res_isnull"].to_list() == [[True], [False]]
    m_st = _lineage(q_st, validate_event)
    assert _confidence(m_st, "res_isnull") == "inferred"
    assert _refs(m_st, "res_isnull") == {("src", "st")}

    # Dynamically aliased struct field containing a quote must NEVER drop sibling column deps
    lf_dyn = pl.LazyFrame({"x": [1, 2], "secret": [99, 100]}).lineage.add_source(name="src")
    q_dyn = lf_dyn.select(
        out=pl.concat_list(
            [pl.struct(pl.col("x").alias('a"b'), pl.col("secret").alias("other"))]
        ).list.eval(pl.element().struct.field('a"b') + pl.element().struct.field("other"))
    )
    assert q_dyn.collect()["out"].to_list() == [[100], [102]]
    m_dyn = _lineage(q_dyn, validate_event)
    assert _confidence(m_dyn, "out") == "inferred"
    assert _refs(m_dyn, "out") == {("src", "secret"), ("src", "x")}


def test_list_to_struct_float_binary_operand_preserves_sort_order(validate_event: Any) -> None:
    lf = pl.LazyFrame(
        {
            "k": [1, 2, 3, 4, 5, 6, 7, 8, 9],
            "i": [0] * 9,
            "f": [1e16, -1e16, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0],
        }
    ).lineage.add_source(name="src")
    q = lf.sort("k").select(
        out=pl.concat_list([pl.col("i"), pl.col("f") * 1.0])
        .list.to_struct(fields=["f0", "f1"])
        .struct.field("f1")
        .sum()
    )
    assert q.collect().schema == {"out": pl.Float64}
    model = _lineage(q, validate_event)
    assert _confidence(model, "out") == "exact"
    assert _refs(model, "out") == {("src", "f"), ("src", "k")}


def test_collecting_list_agg_and_multidim_arr_eval_keep_dependencies(validate_event: Any) -> None:
    # Collecting list.agg inside concat_list must not miscount slots
    lf = pl.LazyFrame({"x": [[1, 2], [3], []], "b": [21, 22, 23]}).lineage.add_source(name="src")
    q1 = lf.select(
        out=pl.concat_list(pl.col("x").list.agg(pl.element()), "b")
        .list.eval(pl.element())
        .list.get(2, null_on_oob=True)
    )
    assert q1.collect()["out"].to_list() == [21, None, None]
    m1 = _lineage(q1, validate_event)
    assert _refs(m1, "out") == {("src", "b"), ("src", "x")}

    # Multidimensional Array(Int64, shape=(2, 2)) arr.eval peels one dimension at a time
    lf2 = pl.LazyFrame(
        {"ar": pl.Series([[[1, 2], [3, 4]], None], dtype=pl.Array(pl.Int64, shape=(2, 2)))}
    ).lineage.add_source(name="src")
    q2 = lf2.select(
        z=pl.col("ar").fill_null(pl.lit([[0, 0], [0, 0]], dtype=pl.Array(pl.Int64, shape=(2, 2))))
    ).select(
        out=pl.col("z")
        .arr.eval(pl.concat_arr(pl.element(), pl.lit(99, dtype=pl.Int64)).arr.get(1))
        .arr.first()
    )
    assert q2.collect()["out"].to_list() == [2, 0]
    m2 = _lineage(q2, validate_event)
    assert _refs(m2, "out") == {("src", "ar")}


def test_list_eval_outer_null_no_false_masking_and_no_identity_label(validate_event: Any) -> None:
    lf = pl.LazyFrame(
        {"xs": [None, [], [2, None]]}, schema={"xs": pl.List(pl.Int64)}
    ).lineage.add_source(name="src")

    # xs.list.eval(element().count()).is_null() must match xs.is_null() without masking count
    q_null = lf.select(out=pl.col("xs").list.eval(pl.element().count()).is_null())
    assert q_null.collect()["out"].to_list() == [True, False, False]
    m_null = _lineage(q_null, validate_event)
    assert _confidence(m_null, "out") == "exact"
    steps = m_null["fields"]["out"]["input_fields"][0]["transformations"]
    assert all(not step["masking"] and step["description"] != "count" for step in steps)

    # xs.list.eval(pl.lit(1)) and xs.list.agg((element()+1).len()) must not emit DIRECT/IDENTITY
    for expr in (
        pl.col("xs").list.eval(pl.lit(1)),
        pl.col("xs").list.agg((pl.element() + 1).len()),
    ):
        q = lf.select(out=expr)
        m = _lineage(q, validate_event)
        assert _confidence(m, "out") == "exact"
        steps = m["fields"]["out"]["input_fields"][0]["transformations"]
        assert all(
            not (step["type"] == "DIRECT" and step.get("subtype") == "IDENTITY") for step in steps
        )


def test_list_eval_upcasting_agg_nonstrict_cast_keeps_fallback_dep(validate_event: Any) -> None:
    lf = pl.LazyFrame(
        {"bs": [[True] * 200, [False], [], None], "n": [7, 8, 9, 10]},
        schema={"bs": pl.List(pl.Boolean), "n": pl.Int8},
    ).lineage.add_source(name="src")
    q_fill = lf.select(
        out=pl.col("bs")
        .fill_null([])
        .list.eval(pl.element().sum().cast(pl.Int8, strict=False))
        .list.first()
        .fill_null(pl.col("n"))
    )
    assert q_fill.collect()["out"].to_list() == [7, 0, 0, 0]
    m_fill = _lineage(q_fill, validate_event)
    assert _confidence(m_fill, "out") == "exact"
    assert _refs(m_fill, "out") == {("src", "bs"), ("src", "n")}

    q_isnull = lf.select(
        out=pl.col("bs")
        .fill_null([])
        .list.eval(pl.element().sum().cast(pl.Int8, strict=False))
        .list.first()
        .is_null()
    )
    assert q_isnull.collect()["out"].to_list() == [True, False, False, False]
    m_isnull = _lineage(q_isnull, validate_event)
    assert _confidence(m_isnull, "out") == "exact"
    assert _refs(m_isnull, "out") == {("src", "bs")}


def test_list_eval_per_output_safety_large_is_in_and_struct_scalar(validate_event: Any) -> None:
    lf = pl.LazyFrame({"xs": [[1, 2]], "ss": [["a"]], "y": [9]}).lineage.add_source(name="src")

    # Large string is_in (>4096) stays inferred on `other` without tainting sibling `out` or `y`
    q_large = lf.select(
        out=pl.col("xs").list.eval(pl.element() * 2),
        other=pl.col("ss").list.eval(pl.element().is_in([f"CODE{i}" for i in range(5000)])),
    )
    m_large = _lineage(q_large, validate_event)
    assert _confidence(m_large, "out") == "exact"
    assert _refs(m_large, "out") == {("src", "xs")}
    assert _confidence(m_large, "other") == "inferred"
    assert _refs(m_large, "other") == {("src", "ss")}

    # Sibling with balanced quoted string literal does not taint clean sibling outputs
    lf_sib = pl.LazyFrame({"a": [1], "b": [2], "s": [["x"]]}).lineage.add_source(name="src")
    q_sib = lf_sib.select(
        out=pl.concat_list("a", "b").list.eval(pl.element().first()),
        out_str=pl.col("s").list.eval(pl.element() == "ok"),
        bad=pl.col("s").list.eval(pl.element() == 'a"b"c'),
    )
    m_sib = _lineage(q_sib, validate_event)
    assert _confidence(m_sib, "out") == "exact"
    assert _refs(m_sib, "out") == {("src", "a")}
    assert _confidence(m_sib, "out_str") == "exact"
    assert _refs(m_sib, "out_str") == {("src", "s")}
    assert _confidence(m_sib, "bad") == "inferred"

    # Incremental IPC safety helper rejects oversized categorical without materializing all rows
    import io

    from polars_lineage._plan_shape import _ipc_series_display_safety

    buf = io.BytesIO()
    pl.DataFrame({"c": pl.Series(["ok"] * 5000, dtype=pl.Categorical)}).write_ipc_stream(buf)
    assert _ipc_series_display_safety(buf.getvalue()) == "unverified"

    buf_int = io.BytesIO()
    pl.DataFrame({"n": pl.Series(list(range(10000)), dtype=pl.Int64)}).write_ipc_stream(buf_int)
    assert _ipc_series_display_safety(buf_int.getvalue()) == "safe"
