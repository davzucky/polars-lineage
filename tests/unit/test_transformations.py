import json
import sys
from datetime import date, datetime, time, timedelta
from io import BytesIO
from itertools import permutations
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from polars_lineage import _native, extract


def _steps(facet: dict[str, Any], field: str) -> set[tuple[str, str, str | None, bool]]:
    return {
        (dep["field"], step["type"], step.get("subtype"), step["masking"])
        for dep in facet["fields"][field]["inputFields"]
        for step in dep["transformations"]
    }


def _dataset_steps(facet: dict[str, Any]) -> set[tuple[str, str, str | None]]:
    return {
        (dep["name"], dep["field"], step.get("subtype"))
        for dep in facet.get("dataset", [])
        for step in dep["transformations"]
        if step["type"] == "INDIRECT"
    }


def test_set_sorted_preserves_exact_column_lineage() -> None:
    frame = pl.LazyFrame({"a": [1, 2], "b": [3, 4]}).set_sorted("a")
    facet = frame.lineage.column_lineage_facet()
    assert _steps(facet, "a") == {("a", "DIRECT", "IDENTITY", False)}
    assert _steps(facet, "b") == {("b", "DIRECT", "IDENTITY", False)}
    assert _dataset_steps(facet) == set()
    fields = json.loads(frame.lineage.to_json())["fields"]
    assert {field["confidence"] for field in fields.values()} == {"exact"}


def test_aggregation_row_influences_and_masking() -> None:
    source = pl.LazyFrame(
        {
            "id": [1, 2, 3],
            "group": ["g", "g", "h"],
            "amount": [2, 3, 4],
            "include": [True, True, False],
        }
    ).lineage.add_source(name="orders")
    result = (
        source.filter(pl.col("include"))
        .unique(["id"])
        .group_by("group")
        .agg(pl.col("amount").sum().hash().alias("total"))
        .sort("group")
        .slice(0, 10)
    )
    facet = result.lineage.column_lineage_facet()

    assert _dataset_steps(facet) == {
        ("orders", "include", "FILTER"),
        ("orders", "id", "FILTER"),
        ("orders", "group", "GROUP_BY"),
        ("orders", "group", "SORT"),
    }
    assert _steps(facet, "total") == {
        ("amount", "DIRECT", "AGGREGATION", False),
        ("amount", "DIRECT", "TRANSFORMATION", True),
        ("include", "INDIRECT", "FILTER", False),
        ("include", "INDIRECT", "AGGREGATION", False),
        ("id", "INDIRECT", "FILTER", False),
        ("id", "INDIRECT", "AGGREGATION", False),
    }
    assert _steps(facet, "group") == {("group", "DIRECT", "IDENTITY", False)}


def test_conditional_and_window_influences() -> None:
    lf = pl.LazyFrame({"a": [7], "b": [8], "p": [True], "group": [1], "t": [2]})
    result = lf.select(
        pl.when("p").then("a").otherwise("b").alias("choose"),
        pl.col("a").sum().over("group", order_by=["t", "b"]).alias("ordered"),
        pl.col("b").sum().over("group").alias("unordered"),
    )
    facet = result.lineage.column_lineage_facet()
    assert _steps(facet, "choose") == {
        ("a", "DIRECT", "TRANSFORMATION", False),
        ("b", "DIRECT", "TRANSFORMATION", False),
        ("p", "INDIRECT", "CONDITIONAL", False),
    }
    assert _steps(facet, "ordered") == {
        ("a", "DIRECT", "AGGREGATION", False),
        ("group", "INDIRECT", "WINDOW", False),
    }
    assert _steps(facet, "unordered") == {
        ("b", "DIRECT", "AGGREGATION", False),
        ("group", "INDIRECT", "WINDOW", False),
    }


@pytest.mark.parametrize(
    ("how", "key_sources", "has_right"),
    [
        ("inner", {"left"}, True),
        ("left", {"left"}, True),
        ("right", {"right"}, True),
        ("full", {"left", "right"}, True),
        ("semi", {"left"}, False),
        ("anti", {"left"}, False),
    ],
)
def test_join_keys_and_suffixes(how: Any, key_sources: set[str], has_right: bool) -> None:
    left = pl.LazyFrame({"key": [1], "x": [2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"key": [1], "x": [3]}).lineage.add_source(name="right")
    query = left.join(right, on="key", how=how, suffix="_rhs", coalesce=True)
    facet = query.lineage.column_lineage_facet()
    assert {dep["name"] for dep in facet["fields"]["key"]["inputFields"]} == key_sources
    assert ("x_rhs" in facet["fields"]) is has_right
    if has_right:
        assert facet["fields"]["x_rhs"]["inputFields"][0]["name"] == "right"
    assert _dataset_steps(facet) == {("left", "key", "JOIN"), ("right", "key", "JOIN")}


def test_asof_keys_and_non_equi_join_predicate() -> None:
    left = pl.LazyFrame({"t": [1], "country": ["JP"], "x": [2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"t": [1], "code": ["JP"], "x": [3]}).lineage.add_source(name="right")
    facet = left.join_asof(
        right, on="t", by_left="country", by_right="code"
    ).lineage.column_lineage_facet()
    assert set(facet["fields"]) == {"t", "country", "x", "x_right"}
    assert _dataset_steps(facet) == {
        ("left", "t", "JOIN"),
        ("right", "t", "JOIN"),
        ("left", "country", "JOIN"),
        ("right", "code", "JOIN"),
    }
    facet = left.join_where(right, pl.col("x") < pl.col("x_right")).lineage.column_lineage_facet()
    assert _dataset_steps(facet) == {("left", "x", "JOIN"), ("right", "x", "JOIN")}

    optimized = left.join_where(right, pl.col("x") < pl.col("x_right"))._ldf.visit()
    assert optimized.view_current_node().options[0][0] == "IEJoin"
    # The optimizer strips single-use caches from this externally supplied traverser.
    facet = json.loads(_native.extract_column_lineage_facet_json(optimized, {}))
    assert {item["name"] for item in facet["dataset"]} == {
        facet["fields"][field]["inputFields"][0]["name"] for field in ["x", "x_right"]
    }
    assert len(facet["dataset"]) == 2
    assert {(field, subtype) for _, field, subtype in _dataset_steps(facet)} == {("x", "JOIN")}


def test_dynamic_and_rolling_group_indexes() -> None:
    lf = pl.LazyFrame(
        {
            "time": [date(2026, 1, 1), date(2026, 1, 2)],
            "group": ["g", "g"],
            "amount": [2, 3],
        }
    ).lineage.add_source(name="source")
    dynamic = lf.group_by_dynamic(
        "time", every="1d", include_boundaries=True, group_by="group"
    ).agg(pl.col("amount").sum())
    rolling = lf.rolling("time", period="1d", group_by="group").agg(pl.col("amount").sum())
    for query, time_subtype in [(dynamic, "TRANSFORMATION"), (rolling, "IDENTITY")]:
        facet = query.lineage.column_lineage_facet()
        assert _dataset_steps(facet) == {
            ("source", "group", "GROUP_BY"),
            ("source", "time", "GROUP_BY"),
        }
        assert _steps(facet, "time") == {("time", "DIRECT", time_subtype, False)}
        assert _steps(facet, "amount") == {("amount", "DIRECT", "AGGREGATION", False)}
    facet = dynamic.lineage.column_lineage_facet()
    for boundary in ["_lower_boundary", "_upper_boundary"]:
        assert _steps(facet, boundary) == {("time", "DIRECT", "TRANSFORMATION", False)}


def test_reshapes_keep_value_and_row_dependencies() -> None:
    lf = pl.LazyFrame(
        {
            "id": [1, 1],
            "key": ["a", "b"],
            "val": [2, 3],
            "other": [4, 5],
            "items": [[1, 2], [3]],
            "record": [{"nested": "x"}, {"nested": "y"}],
        }
    )
    melted = lf.unpivot(on=["val", "other"], index="id").lineage.column_lineage_facet()
    assert _steps(melted, "value") == {
        ("val", "DIRECT", "TRANSFORMATION", False),
        ("other", "DIRECT", "TRANSFORMATION", False),
    }
    assert _steps(melted, "variable") == {
        ("val", "INDIRECT", "TRANSFORMATION", False),
        ("other", "INDIRECT", "TRANSFORMATION", False),
    }

    flattened = lf.explode("items").unnest("record").lineage.column_lineage_facet()
    assert _steps(flattened, "items") == {("items", "DIRECT", "TRANSFORMATION", False)}
    assert _steps(flattened, "nested") == {("record", "DIRECT", "TRANSFORMATION", False)}
    prefixed = lf.unnest("record", separator="_").lineage.column_lineage_facet()
    assert _steps(prefixed, "record_nested") == {("record", "DIRECT", "TRANSFORMATION", False)}

    pivoted = lf.pivot(
        "key", on_columns=["a", "b"], index="id", values="val", aggregate_function="first"
    ).lineage.column_lineage_facet()
    assert _steps(pivoted, "a") >= {
        ("val", "DIRECT", "AGGREGATION", False),
        ("key", "INDIRECT", "FILTER", False),
    }
    assert ("dataframe_0", "id", "GROUP_BY") in _dataset_steps(pivoted)


def _validated_facet(query: pl.LazyFrame, validate_event: Any) -> dict[str, Any]:
    event = extract(query)
    validate_event(event)
    return event["outputs"][0]["facets"]["columnLineage"]


@pytest.mark.parametrize("expression", [False, True])
def test_explode_cardinality_is_retained_when_items_are_projected_out(
    expression: bool,
    validate_event: Any,
) -> None:
    frame = pl.LazyFrame({"id": [1, 2], "items": [[1, 2], [3]]}).lineage.add_source(name="orders")
    items = pl.col("items").explode()
    if expression:
        exploded = frame.select(items)
        with_sibling = frame.select(items, id=pl.col("id").first())
    else:
        exploded = frame.explode("items")
        with_sibling = exploded
    count_query = exploded.select(pl.len())
    assert count_query.collect().item() == 3
    count = _validated_facet(count_query, validate_event)
    values = _validated_facet(exploded, validate_event)
    ids = _validated_facet(with_sibling.select("id"), validate_event)
    for facet in (count, values, ids):
        assert _dataset_steps(facet) == {("orders", "items", None)}
        assert facet["dataset"][0]["transformations"] == [
            {"type": "INDIRECT", "description": "explode row cardinality", "masking": False}
        ]
    assert _steps(count, "len") == {
        ("*", "DIRECT", "AGGREGATION", True),
        ("items", "INDIRECT", None, False),
    }
    assert count["fields"]["len"]["inputFields"][1] == count["dataset"][0]
    assert _steps(values, "items") == {("items", "DIRECT", "TRANSFORMATION", False)}
    assert _steps(ids, "id") == {
        ("id", "DIRECT", "AGGREGATION" if expression else "IDENTITY", False)
    }


@pytest.mark.parametrize("expr", [pl.len(), pl.col("items").sum().cast(pl.Int64)])
def test_scalar_reduction_resets_exploded_height(expr: pl.Expr, validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).lineage.add_source(name="orders")
    inner = frame.explode("items").select(expr)
    query = inner.select(pl.len())
    assert query.collect().item() == 1
    facet = _validated_facet(query, validate_event)
    assert _steps(facet, "len") == set()
    assert _dataset_steps(facet) == {("orders", "items", None)}


def test_literal_only_projection_has_fixed_height(validate_event: Any) -> None:
    frame = pl.LazyFrame({"id": [1, 2]})
    query = frame.select(pl.lit(1)).select(pl.len())
    assert query.collect().item() == 1
    assert _steps(_validated_facet(query, validate_event), "len") == set()


def test_scalar_reduction_can_consume_an_explode_without_changing_height(
    validate_event: Any,
) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]})
    query = frame.select(pl.col("items").explode().sum())
    facet = _validated_facet(query, validate_event)
    assert _steps(facet, "items") == {
        ("items", "DIRECT", "TRANSFORMATION", False),
        ("items", "DIRECT", "AGGREGATION", False),
        ("items", "INDIRECT", None, False),
        ("items", "INDIRECT", "AGGREGATION", False),
    }
    assert _dataset_steps(facet) == set()
    assert _steps(_validated_facet(query.select(pl.len()), validate_event), "len") == set()


def test_asof_row_count_follows_left_height(validate_event: Any) -> None:
    left = pl.LazyFrame({"t": [1, 3]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"t": [1, 3], "items": [[1, 2], [3]]}).lineage.add_source(name="right")
    query = left.join_asof(right.explode("items"), on="t").select(pl.len())
    assert query.collect().item() == 2
    facet = _validated_facet(query, validate_event)
    assert [dep["name"] for dep in facet["fields"]["len"]["inputFields"]] == ["left"]
    assert _steps(facet, "len") == {("*", "DIRECT", "AGGREGATION", True)}
    assert _dataset_steps(facet) == {
        ("left", "t", "JOIN"),
        ("right", "t", "JOIN"),
        ("right", "items", None),
    }


@pytest.mark.parametrize("separator", [None, "__"])
def test_unnest_preserves_cast_member_provenance(separator: str | None) -> None:
    frame = pl.LazyFrame({"a": [1], "b": [2], "unused": [3]})
    record = pl.struct("a", "b").cast(pl.Struct({"a": pl.Float64, "b": pl.Float64}))
    query = frame.select(record.alias("record"), "unused").unnest("record", separator=separator)
    fields = json.loads(query.lineage.to_json())["fields"]
    for field in ["a", "b"]:
        name = field if separator is None else f"record{separator}{field}"
        assert fields[name]["confidence"] == "exact"
        assert {dep["field"] for dep in fields[name]["input_fields"]} == {field}
    assert fields["unused"]["confidence"] == "exact"


@pytest.mark.parametrize(
    ("update", "expected"),
    [
        (pl.col("c"), {"record__a": {"record"}, "record__c": {"record", "c"}}),
        (pl.field("a") + 1, {"record__a": {"record"}}),
    ],
)
def test_unnest_of_struct_with_fields_preserves_exact_member_provenance(
    update: pl.Expr, expected: dict[str, set[str]], validate_event: Any
) -> None:
    frame = pl.LazyFrame({"record": [{"a": 1}], "c": [2], "unused": [3]})
    updated = frame.with_columns(pl.col("record").struct.with_fields(update))
    unnested = updated.unnest("record", separator="__")
    selected = updated.select(
        **{name: pl.col("record").struct.field(name.removeprefix("record__")) for name in expected}
    )
    for query in (unnested, selected):
        _validated_facet(query, validate_event)
        fields = json.loads(query.lineage.to_json())["fields"]
        for name, inputs in expected.items():
            assert fields[name]["confidence"] == "exact"
            assert {dep["field"] for dep in fields[name]["input_fields"]} == inputs


def test_unnest_of_opaque_struct_stays_inferred(validate_event: Any) -> None:
    frame = pl.LazyFrame({"record": [{"a": 1}], "c": [2], "unused": [3]})
    updated = frame.with_columns(
        pl.col("record").map_elements(
            lambda x: x, return_dtype=pl.Struct({"a": pl.Int64})
        )
    )
    unnested = updated.unnest("record", separator="__")
    selected = updated.select(record__a=pl.col("record").struct.field("a"))
    for query in (unnested, selected):
        _validated_facet(query, validate_event)
        fields = json.loads(query.lineage.to_json())["fields"]
        assert fields["record__a"]["confidence"] == "inferred"
        assert {dep["field"] for dep in fields["record__a"]["input_fields"]} == {"record"}


def test_literal_struct_field_has_exact_empty_provenance(validate_event: Any) -> None:
    query = pl.LazyFrame({"unused": [1]}).select(pl.lit({"a": 1}).struct.field("a"))
    assert _steps(_validated_facet(query, validate_event), "a") == set()
    field = json.loads(query.lineage.to_json())["fields"]["a"]
    assert field["confidence"] == "exact"
    assert field["input_fields"] == []


def test_struct_members_tolerate_non_struct_dtype_from_visitor() -> None:
    frame = pl.LazyFrame({"a": [1], "b": [2]}).select(pl.struct("a", "b").alias("record"))
    visitor = frame._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()

    class VisitorWithUnexpectedDtype:
        def __getattr__(self, name: str) -> Any:
            return getattr(visitor, name)

        def get_dtype(self, _expr: int) -> type[pl.Int64]:
            return pl.Int64

    model = json.loads(_native.extract_lineage_json(VisitorWithUnexpectedDtype(), {}))
    assert {dep["field"] for dep in model["fields"]["record"]["input_fields"]} == {"a", "b"}


def test_udfs_are_inferred_without_running_them() -> None:
    def cannot_run(_: Any) -> Any:
        raise AssertionError("Lineage executed a Python UDF")

    lf = pl.LazyFrame(
        {
            "a": [3],
            "b": [4],
            "predicate": [True],
            "items": [[1, 2]],
            "array": pl.Series([[3, 4]], dtype=pl.Array(pl.Int64, 2)),
        }
    )
    opaque_plan = lf.map_batches(cannot_run, schema={"result": pl.Int64})
    facet = opaque_plan.lineage.column_lineage_facet()
    assert {dep["field"] for dep in facet["fields"]["result"]["inputFields"]} == {
        "a",
        "b",
        "predicate",
        "items",
        "array",
    }
    assert json.loads(opaque_plan.lineage.to_json())["fields"]["result"]["confidence"] == "inferred"
    opaque_plan.lineage.add_source(name="opaque_source")
    assert _steps(opaque_plan.lineage.column_lineage_facet(), "result") == {
        ("result", "DIRECT", "IDENTITY", False)
    }

    expressions = lf.select(
        pl.when("predicate")
        .then(pl.col("a").map_elements(cannot_run, return_dtype=pl.Int64))
        .otherwise("b")
        .alias("choice"),
        pl.col("items").list.eval(pl.element() + 1).alias("mapped_items"),
        pl.col("array").arr.eval(pl.element() + 1).alias("mapped_array"),
    )
    facet = expressions.lineage.column_lineage_facet()
    assert _steps(facet, "choice") == {
        ("a", "DIRECT", "TRANSFORMATION", False),
        ("b", "DIRECT", "TRANSFORMATION", False),
        ("predicate", "INDIRECT", "CONDITIONAL", False),
    }
    assert _steps(facet, "mapped_items") == {("items", "DIRECT", "TRANSFORMATION", False)}
    assert _steps(facet, "mapped_array") == {("array", "DIRECT", "TRANSFORMATION", False)}


def test_quantile_and_column_count_are_aggregations() -> None:
    frame = pl.LazyFrame({"x": [1, 2], "y": [3, 4]})
    facet = frame.select(
        pl.col("x").quantile(0.5), pl.col("y").count()
    ).lineage.column_lineage_facet()
    assert _steps(facet, "x") == {("x", "DIRECT", "AGGREGATION", False)}
    assert _steps(facet, "y") == {
        ("y", "DIRECT", "AGGREGATION", True),
        ("*", "INDIRECT", "AGGREGATION", True),
    }


def test_function_reductions_are_aggregations() -> None:
    frame = pl.LazyFrame({"x": [1.0, 2.0], "flag": [True, False]})
    x, flag = pl.col("x"), pl.col("flag")
    reductions = {
        "null_count": x.null_count(),
        "product": x.product(),
        "skew": x.skew(),
        "kurtosis": x.kurtosis(),
        "arg_min": x.arg_min(),
        "arg_max": x.arg_max(),
        "entropy": x.entropy(),
        "any": flag.any(),
        "all": flag.all(ignore_nulls=False),
        "n_unique": x.n_unique(),
        "approx_n_unique": x.approx_n_unique(),
        "nan_min": x.nan_min(),
        "nan_max": x.nan_max(),
    }
    facet = frame.select(**reductions).lineage.column_lineage_facet()
    assert {name: _steps(facet, name) for name in reductions} == {
        name: {
            (
                "flag" if name in {"any", "all"} else "x",
                "DIRECT",
                "AGGREGATION",
                name in {"null_count", "n_unique", "approx_n_unique"},
            )
        }
        | ({("*", "INDIRECT", "AGGREGATION", True)} if name == "null_count" else set())
        for name in reductions
    }


def test_scalar_function_and_horizontal_classifications(validate_event: Any) -> None:
    frame = pl.LazyFrame(
        {
            "x": [1, 2],
            "y": [4, 3],
            "a": ["ab", "cd"],
            "b": ["ef", "gh"],
            "p": [True, False],
            "q": [False, True],
        }
    )
    x, y = pl.col("x"), pl.col("y")
    scalar = frame.select(
        corr=pl.corr(x, y),
        cov=pl.cov(x, y),
        joined=pl.col("a").str.join(","),
        bit_and=x.bitwise_and(),
        bit_or=x.bitwise_or(),
        bit_xor=x.bitwise_xor(),
        index=x.index_of(1),
        sorted=x.is_sorted(),
        empty=x.is_empty(),
        has_nulls=x.has_nulls(),
    )
    facet = _validated_facet(scalar, validate_event)
    assert (
        _steps(facet, "corr")
        == _steps(facet, "cov")
        == {(name, "DIRECT", "AGGREGATION", False) for name in ("x", "y")}
    )
    assert _steps(facet, "joined") == {("a", "DIRECT", "AGGREGATION", False)}
    for field in ("bit_and", "bit_or", "bit_xor", "index", "sorted", "empty", "has_nulls"):
        expected = (
            {("*", "INDIRECT", "AGGREGATION", True)}
            if field == "empty"
            else {("x", "DIRECT", "AGGREGATION", False)}
        )
        assert _steps(facet, field) == expected
    assert _steps(_validated_facet(scalar.select(pl.len()), validate_event), "len") == set()

    horizontal = frame.select(
        any_h=pl.any_horizontal("p", "q"),
        all_h=pl.all_horizontal("p", "q"),
        concat=pl.concat_str("a", "b"),
        and_h=x & y,
        or_h=x | y,
        xor_h=x ^ y,
    )
    facet = _validated_facet(horizontal, validate_event)
    for field, sources in [
        ("any_h", "pq"),
        ("all_h", "pq"),
        ("concat", "ab"),
        ("and_h", "xy"),
        ("or_h", "xy"),
        ("xor_h", "xy"),
    ]:
        assert _steps(facet, field) == {
            (name, "DIRECT", "TRANSFORMATION", False) for name in sources
        }


def test_min_and_max_by_keep_selection_key_indirect(validate_event: Any) -> None:
    frame = pl.LazyFrame({"value": [10, 20], "score": [2, 1]})
    value = pl.col("value")
    query = frame.select(minimum=value.min_by("score"), maximum=value.max_by("score"))
    assert query.collect().row(0) == (20, 10)
    facet = _validated_facet(query, validate_event)
    assert (
        _steps(facet, "minimum")
        == _steps(facet, "maximum")
        == {
            ("value", "DIRECT", "AGGREGATION", False),
            ("score", "INDIRECT", "SORT", False),
        }
    )
    assert _steps(_validated_facet(query.select(pl.len()), validate_event), "len") == set()


def test_top_and_bottom_k_by_keep_ranking_keys_indirect() -> None:
    frame = pl.LazyFrame({"x": [10, 20], "score": [2, 1], "tie": [1, 2], "limit": [2, 2]})
    x = pl.col("x")
    facet = frame.select(
        top=x.top_k_by("score", 2),
        bottom=x.bottom_k_by(["score", "tie"], pl.col("limit").first()),
    ).lineage.column_lineage_facet()
    assert _steps(facet, "top") == {
        ("x", "DIRECT", "TRANSFORMATION", False),
        ("score", "INDIRECT", "SORT", False),
    }
    assert _steps(facet, "bottom") == _steps(facet, "top") | {
        ("tie", "INDIRECT", "SORT", False),
        ("limit", "INDIRECT", "FILTER", False),
    }


@pytest.mark.parametrize("method", ["top_k", "bottom_k"])
def test_frame_top_and_bottom_k_keep_dataset_sort_dependency(method: str) -> None:
    frame = pl.LazyFrame({"x": [10, 20], "score": [2, 1]}).lineage.add_source(name="scores")
    facet = getattr(frame, method)(1, by="score").select("x").lineage.column_lineage_facet()
    assert _steps(facet, "x") == {("x", "DIRECT", "IDENTITY", False)}
    assert _dataset_steps(facet) == {("scores", "score", "SORT")}


def test_rolling_expression_has_a_separate_index_dependency() -> None:
    frame = pl.LazyFrame({"value": [1, 2], "time": [2, 3], "unused": [0, 0]})
    facet = frame.select(
        pl.col("value").sum().rolling("time", period="1i")
    ).lineage.column_lineage_facet()
    assert _steps(facet, "value") == {
        ("value", "DIRECT", "AGGREGATION", False),
        ("time", "INDIRECT", "WINDOW", False),
    }


def test_udf_on_quoted_column_does_not_fall_back_to_all_columns() -> None:
    frame = pl.LazyFrame({'price",net': [1, 2], "unused": [3, 4]})
    query = frame.select(
        pl.col('price",net').map_batches(lambda values: values, return_dtype=pl.Int64).alias("net")
    )
    facet = query.lineage.column_lineage_facet()
    assert _steps(facet, "net") == {('price",net', "DIRECT", "TRANSFORMATION", False)}


def test_opaque_expressions_with_the_same_alias_keep_their_own_branch() -> None:
    left = pl.LazyFrame({"a": [1], "b": [2]}).select("a", "b").lineage.add_source(name="left")
    right = pl.LazyFrame({"a": [3], "b": [4]}).select("a", "b").lineage.add_source(name="right")
    query = pl.concat(
        [
            lf.select(
                pl.col(name).map_batches(lambda values: values, return_dtype=pl.Int64).alias("u")
            )
            for lf, name in [(left, "a"), (right, "b")]
        ]
    )
    deps = query.lineage.column_lineage_facet()["fields"]["u"]["inputFields"]
    assert {(dep["name"], dep["field"]) for dep in deps} == {("left", "a"), ("right", "b")}


def test_opaque_plan_same_name_with_changed_type_keeps_possible_sources() -> None:
    lf = pl.LazyFrame({"a": [1], "b": [2]})
    query = lf.map_batches(
        lambda df: df.select(pl.col("b").cast(pl.String).alias("a")), schema={"a": pl.String}
    )
    facet = query.lineage.column_lineage_facet()
    assert _steps(facet, "a") == {
        ("a", "DIRECT", "TRANSFORMATION", False),
        ("b", "DIRECT", "TRANSFORMATION", False),
    }


@pytest.mark.parametrize("mode", ["window", "array"])
def test_projection_counts_window_and_array_explode(mode: str, validate_event: Any) -> None:
    frame = pl.LazyFrame(
        {"g": [1, 1, 2], "items": [[1, 2], [3], [4, 5]], "a": [[1, 2], [3, 4], [5, 6]]},
        schema_overrides={"a": pl.Array(pl.Int64, 2)},
    ).lineage.add_source(name="orders")
    if mode == "window":
        query = frame.select(pl.col("items").explode().over("g", mapping_strategy="explode"))
        field, total = "items", 5
    else:
        query = frame.select(pl.col("a").arr.explode())
        field, total = "a", 6
    assert (field, "DIRECT", "TRANSFORMATION", False) in _steps(
        _validated_facet(query, validate_event), field
    )
    count = query.select(pl.len())
    assert count.collect().item() == total
    facet = _validated_facet(count, validate_event)
    assert (field, "INDIRECT", None, False) in _steps(facet, "len")
    assert ("orders", field, None) in _dataset_steps(facet)


@pytest.mark.parametrize(
    ("expr", "total"),
    [
        (pl.len().abs(), 1),
        (pl.len().degrees(), 1),
        (pl.len().radians(), 1),
        (pl.len().sqrt(), 1),
        (pl.len().reverse().shift().diff().fill_null(0).cum_sum(), 1),
        (pl.len().cast(pl.Date).dt.year(), 1),
        (pl.len().bitwise_count_ones(), 1),
        ((-pl.len().cast(pl.Int64)).abs().alias("wrapped"), 1),
        (pl.when(pl.len().is_null()).then(pl.lit(0)).otherwise(pl.len() + 1), 1),
        (pl.lit([1, 2]).explode(), 2),
    ],
)
def test_fixed_projection_does_not_inherit_input_height(
    expr: pl.Expr, total: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).explode("items")
    query = frame.select(expr).select(pl.len())
    assert query.collect().item() == total
    assert _steps(_validated_facet(query, validate_event), "len") == set()


@pytest.mark.parametrize("method", ["top_k_by", "bottom_k_by", "top_k", "bottom_k"])
@pytest.mark.parametrize("dynamic", [False, True])
def test_top_and_bottom_k_projection_height(
    method: str, dynamic: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 3, 4], "key": [2, 3, 1], "k": [2, 1, 1]}).lineage.add_source(
        name="orders"
    )
    k = pl.col("k").first() if dynamic else pl.lit(2)
    expr = getattr(pl.col("x"), method)(*("key", k) if method.endswith("_by") else (k,))
    query = frame.select(expr).select(pl.len())
    assert query.collect().item() == 2
    facet = _validated_facet(query, validate_event)
    expected: set[tuple[str, str, str | None, bool]] = {("*", "DIRECT", "AGGREGATION", True)}
    if dynamic:
        expected.add(("k", "INDIRECT", "FILTER", False))
    assert _steps(facet, "len") == expected
    assert _dataset_steps(facet) == ({("orders", "k", "FILTER")} if dynamic else set())


@pytest.mark.parametrize(
    ("expr", "subtype"),
    [
        (pl.int_range(0, pl.col("n").first()), "FILTER"),
        (pl.int_ranges(0, pl.col("n").first()).explode(), None),
        (pl.linear_space(0, 1, pl.col("n").first()), "FILTER"),
        (pl.repeat(0, pl.col("n").first()), "FILTER"),
        (pl.col("n").first().repeat_by(pl.col("n").first()).explode(), None),
    ],
)
@pytest.mark.parametrize("items", [[[1, 2], [3]], [[1, 2, 3], [4, 5, 6]]])
def test_height_generating_functions_read_scalar_values(
    expr: pl.Expr, subtype: str | None, items: list[list[int]], validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": items}).lineage.add_source(name="orders")
    query = frame.explode("items").select(n=pl.len()).select(expr).select(pl.len())
    assert query.collect().item() == sum(map(len, items))
    facet = _validated_facet(query, validate_event)
    assert ("items", "INDIRECT", subtype, False) in _steps(facet, "len")
    assert ("orders", "*", subtype) in _dataset_steps(facet)


@pytest.mark.parametrize(
    ("expr", "stop"),
    [
        (pl.date_range(date(2026, 1, 1), pl.col("stop").first()), date(2026, 1, 3)),
        (
            pl.datetime_range(datetime(2026, 1, 1), pl.col("stop").first(), "1d"),
            datetime(2026, 1, 3),
        ),
        (pl.time_range(time(0), pl.col("stop").first()), time(2)),
    ],
)
def test_temporal_range_count_uses_scalar_bound(
    expr: pl.Expr, stop: date | datetime | time, validate_event: Any
) -> None:
    source = pl.LazyFrame({"stop": [stop]}).lineage.add_source(name="orders")
    query = source.select(expr).select(pl.len())
    assert query.collect().item() == 3
    facet = _validated_facet(query, validate_event)
    assert _steps(facet, "len") == {("stop", "INDIRECT", "FILTER", False)}
    assert _dataset_steps(facet) == {("orders", "stop", "FILTER")}


@pytest.mark.parametrize(("value", "total"), [(2, 1), (3, 2)])
def test_unclassified_function_count_can_depend_on_scalar_values(
    value: int, total: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"n": [value]}).lineage.add_source(name="orders")
    expr = pl.concat([pl.col("n").first(), pl.lit(2)]).unique()
    query = frame.select(expr).select(pl.len())
    assert query.collect().item() == total
    facet = _validated_facet(query, validate_event)
    assert _steps(facet, "len") == {("n", "INDIRECT", "FILTER", False)}
    assert ("orders", "n", "FILTER") in _dataset_steps(facet)


def test_implode_preserves_row_provenance_for_explode_and_list_length(validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).lineage.add_source(name="orders")
    imploded = frame.explode("items").with_columns(v=pl.lit(1)).select(pl.col("v").implode())
    for query, name in [
        (imploded.select(pl.col("v").explode()).select(pl.len()), "len"),
        (imploded.select(pl.col("v").list.len()), "v"),
    ]:
        assert query.collect().item() == 3
        facet = _validated_facet(query, validate_event)
        assert ("items", "INDIRECT", None, False) in _steps(facet, name)


@pytest.mark.parametrize("operation", ["group", "distinct"])
@pytest.mark.parametrize(
    ("empty_as_null", "keep_nulls"), [(True, True), (False, True), (True, False)]
)
def test_group_count_tracks_row_presence_after_explode(
    operation: str, empty_as_null: bool, keep_nulls: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame(
        {"g": [1, 2, 3, 4], "items": [[1, 2], [], None, [3]], "keep": [True, True, True, False]}
    ).lineage.add_source(name="orders")
    exploded = frame.filter("keep").explode(
        "items", empty_as_null=empty_as_null, keep_nulls=keep_nulls
    )
    grouped = exploded.group_by("g").agg() if operation == "group" else exploded.unique("g")
    query = grouped.select(pl.len())
    assert query.collect().item() == 1 + empty_as_null + keep_nulls
    facet = _validated_facet(query, validate_event)
    fields = {dep["field"] for dep in facet["fields"]["len"]["inputFields"]}
    assert fields == (
        {"*", "g", "keep"} if empty_as_null and keep_nulls else {"*", "g", "keep", "items"}
    )


@pytest.mark.parametrize(
    ("validation", "fixed_left_height"),
    [("m:1", True), ("1:1", True), ("m:m", False), ("1:m", False)],
)
def test_validated_left_join_count_follows_left_height(
    validation: Any, fixed_left_height: bool, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1, 2], "items": [[1], [3]]}).lineage.add_source(name="right")
    query = left.join(right.explode("items"), on="k", how="left", validate=validation).select(
        pl.len()
    )
    assert query.collect().item() == 2
    facet = _validated_facet(query, validate_event)
    sources = {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]}
    assert sources == (
        {("left", "*")}
        if fixed_left_height
        else {("left", "*"), ("left", "k"), ("right", "*"), ("right", "k"), ("right", "items")}
    )


def test_nested_left_join_validations_stay_with_their_join(validate_event: Any) -> None:
    left = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="left")
    middle = pl.LazyFrame({"k": [1, 2], "items": [[1, 2], [3]]}).lineage.add_source(name="middle")
    right = pl.LazyFrame({"k": [1, 2], "other": [[4], [5]]}).lineage.add_source(name="right")
    inner = left.join(middle.explode("items"), on="k", how="left")
    query = inner.join(right.explode("other"), on="k", how="left", validate="m:1").select(pl.len())
    assert query.collect().item() == 3
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*"),
        ("left", "k"),
        ("middle", "*"),
        ("middle", "items"),
        ("middle", "k"),
    }


@pytest.mark.parametrize("operation", ["top_k_by", "int_range", "repeat"])
@pytest.mark.parametrize("size", [2, 3])
def test_column_count_can_control_output_height(
    operation: str, size: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [list(range(size))]}).explode("items")
    frame = frame.with_columns(v=pl.lit(1))
    k = pl.col("v").count()
    expr = {
        "top_k_by": pl.lit(pl.Series("x", range(5))).top_k_by(
            pl.lit(pl.Series("key", range(5))), k
        ),
        "int_range": pl.int_range(0, k),
        "repeat": pl.repeat(1, k),
    }[operation]
    query = frame.select(expr).select(pl.len())
    assert query.collect().item() == size
    facet = _validated_facet(query, validate_event)
    assert {dep["field"] for dep in facet["fields"]["len"]["inputFields"]} == {"*", "items"}


@pytest.mark.parametrize(
    ("expr", "expected", "fields"),
    [
        (pl.lit(1).count(), 1, set()),
        (pl.lit(None).null_count(), 1, set()),
        (pl.lit(1).n_unique(), 1, set()),
        (pl.lit(1).is_empty(), False, set()),
        (pl.col("v").null_count(), 0, set()),
        (pl.col("v").is_empty(), False, {"*"}),
        (pl.col("v").cum_count().last(), 3, {"*", "items"}),
        (pl.col("v").n_unique(), 1, {"*"}),
    ],
)
def test_count_like_functions_follow_operand_height(
    expr: pl.Expr, expected: int | bool, fields: set[str], validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).explode(
        "items", empty_as_null=True, keep_nulls=True
    )
    query = frame.with_columns(v=pl.lit(1)).select(result=expr)
    assert query.collect().item() == expected
    facet = _validated_facet(query, validate_event)
    deps = facet["fields"]["result"]["inputFields"]
    assert {dep["field"] for dep in deps} == fields
    assert all(step["type"] == "INDIRECT" for dep in deps for step in dep["transformations"])


def test_is_empty_tracks_row_removal_in_its_operand(validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[], []]}).explode("items", empty_as_null=False, keep_nulls=True)
    query = frame.with_columns(v=pl.lit(1)).select(empty=pl.col("v").is_empty())
    assert query.collect().item() is True
    facet = _validated_facet(query, validate_event)
    assert ("items", "INDIRECT", None, False) in _steps(facet, "empty")


@pytest.mark.parametrize("mode", ["inline", "frame", "first", "last", "get", "gather", "slice"])
def test_implode_separates_element_and_length_lineage(mode: str, validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [None, 6, 7]})
    x = pl.col("x")
    imploded = frame.select(v=x.implode())
    v = pl.col("v")
    if mode == "inline":
        exploded = frame.select(v=x.implode().explode())
    elif mode == "frame":
        exploded = imploded.explode("v")
    else:
        value = {
            "first": v.first(),
            "last": v.last(),
            "get": v.get(0),
            "gather": v.gather([0]),
            "slice": v.slice(0, 1),
        }[mode]
        exploded = imploded.select(value.alias("v").explode())
    values = _validated_facet(exploded, validate_event)
    assert ("x", "DIRECT", "TRANSFORMATION", False) in _steps(values, "v")
    query = exploded.select(pl.len())
    assert query.collect().item() == 3
    assert {f[0] for f in _steps(_validated_facet(query, validate_event), "len")} == {"*"}

    lengths = imploded.select(v.list.len())
    assert lengths.collect().item() == 3
    assert {f[0] for f in _steps(_validated_facet(lengths, validate_event), "v")} == {"*"}


@pytest.mark.parametrize(
    ("transform", "expected"),
    [
        (pl.col("x").list.drop_nulls(), 2),
        (pl.col("x").list.eval(pl.element().filter(pl.element() > 6)), 1),
    ],
)
def test_list_transforms_that_change_length_use_element_lineage(
    transform: pl.Expr, expected: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [None, 6, 7]}).select(pl.col("x").implode())
    query = frame.select(transform.explode()).select(pl.len())
    assert query.collect().item() == expected
    assert {f[0] for f in _steps(_validated_facet(query, validate_event), "len")} == {"*", "x"}


@pytest.mark.parametrize("size", [1, 2])
def test_window_join_list_length_follows_group_size(size: int, validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [list(range(size)), [7]], "g": [1, 2]}).explode(
        "items", empty_as_null=True, keep_nulls=True
    )
    query = (
        frame.with_columns(unit=pl.lit(1))
        .select(pl.col("unit").over("g", mapping_strategy="join"))
        .select(pl.col("unit").first().explode())
        .select(pl.len())
    )
    assert query.collect().item() == size
    assert {f[0] for f in _steps(_validated_facet(query, validate_event), "len")} == {
        "*",
        "g",
        "items",
    }


@pytest.mark.parametrize("keep_rows", [True, False])
@pytest.mark.parametrize("size", [1, 2])
def test_scalar_window_explode_follows_group_count(
    keep_rows: bool, size: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [list(range(size)), [], [7]], "x": [3, 4, 5], "g": [1, 2, 3]})
    query = (
        frame.explode("items", empty_as_null=keep_rows, keep_nulls=True)
        .select(pl.col("x").sum().over("g", mapping_strategy="explode"))
        .select(pl.len())
    )
    assert query.collect().item() == 2 + keep_rows
    assert {f[0] for f in _steps(_validated_facet(query, validate_event), "len")} == (
        {"*", "g"} if keep_rows else {"*", "g", "items"}
    )


@pytest.mark.parametrize("size", [1, 2])
def test_distinct_and_time_groups_track_multiplicity_where_needed(
    size: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [list(range(size)), [7]], "g": [1, 2], "t": [1, 2]})
    exploded = frame.explode("items", empty_as_null=True, keep_nulls=True).set_sorted("t")
    for result, expected, items_affect_height in [
        (exploded.unique("g", keep="none"), 3 - size, True),
        (exploded.unique("g", keep="first"), 2, False),
        (exploded.rolling("t", period="2i").agg(pl.col("g").sum()), size + 1, True),
        (
            exploded.group_by_dynamic("t", every="1i", period="2i", include_boundaries=True).agg(),
            2,
            False,
        ),
        (exploded.with_columns(c=pl.col("g").cum_count()).group_by("c").agg(), size + 1, True),
    ]:
        query = result.select(pl.len())
        assert query.collect().item() == expected
        assert (
            "items" in {f[0] for f in _steps(_validated_facet(query, validate_event), "len")}
        ) == (items_affect_height)


@pytest.mark.parametrize("depth", [75, 200, 1_000])
def test_deep_left_join_recovers_validation(depth: int, validate_event: Any) -> None:
    left = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="right")
    joined = left.join(right, on="k", how="left", validate="m:1")
    for _ in range(depth):
        joined = joined.select("k")
    facet = _validated_facet(joined.select(pl.len()), validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*")
    }


@pytest.mark.parametrize("format", ["parquet", "csv", "ipc", "ndjson"])
def test_file_backed_left_join_recovers_validation(
    format: str, tmp_path: Path, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="left")
    path = tmp_path / f"right.{format}"
    getattr(pl.DataFrame({"k": [1, 2]}), f"write_{format}")(path)
    right = getattr(pl, f"scan_{format}")(path)
    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())
    assert query.collect().item() == 2
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*")
    }


@pytest.mark.parametrize("rows", [10_000, 100_000])
def test_join_recovery_skips_serialization_over_total_scan_budget(
    rows: int, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": range(rows), "a": range(rows)}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": range(rows), "b": range(rows)}).lineage.add_source(name="right")
    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("over-budget join reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    facet = _validated_facet(query, validate_event)
    assert calls == 0
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*"),
        ("left", "k"),
        ("right", "*"),
        ("right", "k"),
    }


def test_join_recovery_detects_cycle_below_tagged_cache() -> None:
    left = pl.LazyFrame({"k": [1]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1]}).lineage.add_source(name="right")
    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())
    visitor = query._ldf.with_optimizations(pl.QueryOptFlags.none()._pyoptflags).visit()
    root = visitor.get_node()
    visitor.set_node(visitor.get_inputs()[0])
    left_cache, _ = visitor.get_inputs()
    visitor.set_node(root)
    calls = 0

    class VisitorWithCycle:
        _ldf = query._ldf

        def __getattr__(self, name: str) -> Any:
            return getattr(visitor, name)

        def get_inputs(self) -> list[int]:
            nonlocal calls
            if visitor.get_node() == left_cache:
                calls += 1
                assert calls == 1, "revisited a cycle below the tagged cache"
                return [left_cache]
            return visitor.get_inputs()

    sources = {
        _native.read_cache_id(left): {"name": "left"},
        _native.read_cache_id(right): {"name": "right"},
    }
    facet = json.loads(_native.extract_column_lineage_facet_json(VisitorWithCycle(), sources))
    assert calls == 1
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*"),
        ("left", "k"),
        ("right", "*"),
        ("right", "k"),
    }


@pytest.mark.parametrize("combine", ["union", "hconcat", "merge_sorted"])
def test_join_validations_follow_branch_order(combine: str, validate_event: Any) -> None:
    left = pl.LazyFrame({"k": [1]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1]}).lineage.add_source(name="right")
    other = pl.LazyFrame({"k": [1, 1]}).lineage.add_source(name="other")
    a = left.join(right, on="k", how="left", validate="m:1")
    b = left.join(other, on="k", how="left")
    if combine == "union":
        joined = pl.concat([a, b])
    elif combine == "hconcat":
        joined = pl.concat([a, b.rename({"k": "other_k"})], how="horizontal")
    else:
        joined = a.merge_sorted(b, key="k")
    facet = _validated_facet(joined.select(pl.len()), validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*"),
        ("left", "k"),
        ("other", "*"),
        ("other", "k"),
    }


def test_drop_nulls_can_change_projection_height(validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).explode("items")
    length = pl.when(pl.len() < 3).then(pl.len()).otherwise(None)
    query = frame.select(length.drop_nulls()).select(pl.len())
    assert query.collect().item() == 0
    assert {f[0] for f in _steps(_validated_facet(query, validate_event), "len")} == {"*", "items"}


def test_window_with_row_preserving_explode_keeps_multiplicity(validate_event: Any) -> None:
    frame = pl.LazyFrame({"g": [1, 2], "x": [7, 8], "items": [[1, 2], [3]]}).explode(
        "items", empty_as_null=True, keep_nulls=True
    )
    values = pl.col("x").implode().explode(empty_as_null=True, keep_nulls=True)
    query = frame.select(values.over("g", mapping_strategy="explode")).select(pl.len())
    assert query.collect().item() == 3
    assert {f[0] for f in _steps(_validated_facet(query, validate_event), "len")} == {
        "*",
        "g",
        "items",
    }


@pytest.mark.parametrize(
    "expr",
    [
        pl.len().replace(1, 2),
        pl.len().replace_strict({3: 2}),
        pl.len().degrees(),
        pl.len().cut([1, 2]),
        pl.len().qcut([0.5]),
        pl.len().peak_max(),
        pl.len().cast(pl.String).cast(pl.Categorical).cat.len_bytes(),
        pl.len().cast(pl.String).cast(pl.Binary).bin.size(),
        pl.col("items").search_sorted(pl.len()),
    ],
)
def test_polars_functions_keep_scalar_projection_height(expr: pl.Expr, validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).explode("items")
    query = frame.select(expr).select(pl.len())
    assert query.collect().item() == 1
    assert not _steps(_validated_facet(query, validate_event), "len")


@pytest.mark.parametrize(
    "expr",
    [
        pl.len().replace_strict({0: 1}, default=pl.col("items")),
        pl.lit([1, 2]).list.shift(pl.col("items")),
        pl.lit([1, 2]).list.to_array(2).arr.shift(pl.col("items")),
        pl.len().is_in(pl.col("items").cast(pl.List(pl.UInt32))),
    ],
)
def test_function_arguments_that_broadcast_supply_height(
    expr: pl.Expr, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).explode("items")
    query = frame.select(expr).select(pl.len())
    assert query.collect().item() == 3
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {
        "*",
        "items",
    }


def test_reductions_avoid_redundant_source_wildcards(validate_event: Any) -> None:
    frame = pl.LazyFrame({"a": [1, 2, 3]})
    a = pl.col("a")
    query = frame.select(total=a.sum(), mean=a.mean(), minimum=a.min(), maximum=a.max())
    facet = _validated_facet(query, validate_event)
    for field in ("total", "mean", "minimum", "maximum"):
        assert _steps(facet, field) == {("a", "DIRECT", "AGGREGATION", False)}


@pytest.mark.parametrize("size", [1, 3])
def test_multiplicity_sensitive_aggregations(size: int, validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [list(range(size))]}).explode(
        "items", empty_as_null=True, keep_nulls=True
    )
    u = pl.col("u")
    query = frame.with_columns(u=pl.lit(2)).select(
        product=u.product(), total=u.sum(), mean=u.mean(), minimum=u.min()
    )
    assert query.collect().row(0) == (2**size, 2 * size, 2.0, 2)
    facet = _validated_facet(query, validate_event)
    for field in ("product", "total", "mean"):
        assert {step[0] for step in _steps(facet, field)} == {"*", "items"}
        assert {step[1] for step in _steps(facet, field)} == {"INDIRECT"}
    assert {step[0] for step in _steps(facet, "minimum")} == {"*"}


@pytest.mark.parametrize("method", ["cum_sum", "cum_prod", "rolling_sum", "rank", "shift"])
@pytest.mark.parametrize("window", [False, True])
def test_order_sensitive_keys_keep_explode_multiplicity(
    method: str, window: bool, validate_event: Any
) -> None:
    for size in (1, 3):
        frame = pl.LazyFrame({"items": [list(range(size)), [7]]}).explode(
            "items", empty_as_null=True, keep_nulls=True
        )
        u = pl.col("u")
        frame = frame.with_columns(u=pl.lit(2))
        key = (
            getattr(u, method)(2 if method == "rolling_sum" else 1)
            if method in {"rolling_sum", "shift"}
            else getattr(u, method)()
        )
        if window:
            grouped = frame.select(u.first().over(key, mapping_strategy="explode"))
        else:
            grouped = frame.with_columns(k=key).group_by("k").agg()
        query = grouped.select(pl.len())
        expected = (
            2
            if method in {"rolling_sum", "shift"}
            else size + 1
            if method.startswith("cum_")
            else 1
        )
        assert query.collect().item() == expected
        assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {
            "*",
            "items",
        }


def test_list_length_dependencies_are_exported_and_survive_cast(validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]]}).explode("items").with_columns(u=pl.lit(1))
    for expr, expected in [
        (pl.col("u").implode(), [1, 1, 1]),
        (pl.col("u").implode().cast(pl.List(pl.UInt8)).list.len(), 3),
        (pl.col("u").implode().cast(pl.Array(pl.UInt8, 3)).arr.len(), 3),
    ]:
        query = frame.select(expr)
        assert query.collect().row(0) == (expected,)
        steps = _steps(_validated_facet(query, validate_event), "u")
        assert {step[0] for step in steps} == {"*", "items"}
        assert {step[1] for step in steps} == {"INDIRECT"}


@pytest.mark.parametrize(
    "op", ["sort", "reverse", "inline_reverse", "shift", "top_k_by", "unnest", "struct_field"]
)
def test_list_length_excludes_element_values_after_preserving_ops(
    op: str, validate_event: Any
) -> None:
    x = pl.col("x")
    source = pl.LazyFrame({"x": [7, 3, 7], "key": [3, 4, 5]})
    frame = source.select(x.implode(), pl.col("key").first())
    if op == "unnest":
        frame = frame.select(pl.struct(x).alias("s")).unnest("s")
    elif op == "inline_reverse":
        frame = source.select(x.implode().list.reverse())
    else:
        frame = frame.select(
            x={
                "sort": x.list.sort(),
                "reverse": x.list.reverse(),
                "shift": x.list.shift(1),
                "top_k_by": x.top_k_by("key", 1),
                "struct_field": pl.struct(x).struct.field("x"),
            }[op]
        )
    query = frame.select(x.list.len())
    assert query.collect().item() == 3
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "x")} == (
        {"*", "key"} if op == "top_k_by" else {"*"}
    )


def test_validated_join_inside_shared_cache(validate_event: Any) -> None:
    left = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="right")
    joined = left.join(right, on="k", how="left", validate="m:1").cache()
    query = pl.concat([joined, joined]).select(pl.len())
    assert query.collect().item() == 4
    facet = _validated_facet(query, validate_event)
    assert {dep["name"] for dep in facet["fields"]["len"]["inputFields"]} == {"left"}


@pytest.mark.parametrize(
    "kind",
    [
        "empty_strings",
        "nested_list",
        "nested_array",
        "nested_struct",
        "array_of_lists",
        "shared_scan",
        "bytes_csv",
    ],
)
def test_join_recovery_skips_oversized_or_opaque_scan_occurrences(
    kind: str, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    if kind == "empty_strings":
        empty = pl.DataFrame({"k": [""] * 100_000})
        assert empty.estimated_size() == 0
        left = empty.lazy()
    elif kind in {"nested_list", "nested_array", "nested_struct", "array_of_lists"}:
        strings = [""] * 100_000
        value, dtype = {
            "nested_list": (strings, pl.List(pl.String)),
            "nested_array": (strings, pl.Array(pl.String, len(strings))),
            "nested_struct": ({"inner": strings}, pl.Struct({"inner": pl.List(pl.String)})),
            "array_of_lists": ([strings], pl.Array(pl.List(pl.String), 1)),
        }[kind]
        empty = pl.DataFrame({"k": [1], "v": pl.Series([value], dtype=dtype)})
        assert empty.estimated_size() < 64
        left = empty.lazy()
    elif kind == "shared_scan":
        cached = pl.LazyFrame({"k": [1] * 6_000}).cache()
        left = pl.concat([cached] * 4)
    else:
        left = pl.scan_csv(BytesIO(b"k\n1\n"))
    left = left.lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [""] if kind == "empty_strings" else [1]})
    right = right.lineage.add_source(name="right")
    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("over-budget join reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    facet = _validated_facet(query, validate_event)
    assert calls == 0
    assert {dep["name"] for dep in facet["fields"]["len"]["inputFields"]} == {"left", "right"}


def test_small_nested_frame_allows_join_validation_recovery(validate_event: Any) -> None:
    dtype = pl.Array(pl.Struct({"s": pl.List(pl.String)}), 1)
    values = pl.Series("v", [[{"s": [""]}]], dtype=dtype)
    left = pl.DataFrame({"k": [1], "v": values}).lazy().lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1]}).lineage.add_source(name="right")
    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*")
    }


@pytest.mark.parametrize("depth", [0, 200])
def test_ipc_scan_stays_opaque_next_to_oversized_frame(
    depth: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    path = tmp_path / "values.ipc"
    pl.DataFrame({"k": [1]}).write_ipc(path)
    left = pl.LazyFrame({"k": range(40_000)}).lineage.add_source(name="left")
    right = pl.scan_ipc(path).with_columns(v=pl.col("k"))
    for _ in range(depth):
        right = right.select("k", "v")
    query = left.join(right, on="k", how="left", validate="m:1").select("v")
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("large neighboring frame reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    facet = _validated_facet(query, validate_event)
    assert calls == 0
    deps = facet["fields"]["v"]["inputFields"]
    assert {(dep["namespace"], dep["field"]) for dep in deps} == {
        ("polars://memory", "k"),
        ("polars://memory", "*"),
    }
    assert json.loads(query.lineage.to_json())["fields"]["v"]["confidence"] == "inferred"
    assert calls == 0


@pytest.mark.parametrize("op", ["extract_many", "find_many"])
def test_string_pattern_columns_broadcast_scalar_receivers(op: str, validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]], "patterns": [["x"], ["y"]]}).explode("items")
    query = frame.select(getattr(pl.lit("xyz").str, op)(pl.col("patterns"))).select(pl.len())
    assert query.collect().item() == 3
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {
        "*",
        "items",
    }


@pytest.mark.parametrize(
    ("receiver", "fill", "n", "count", "inputs"),
    [
        (pl.len(), pl.lit(0), pl.lit(1), 2, set()),
        (pl.col("x"), pl.lit(0), pl.lit(1), 4, {"*", "items"}),
        (pl.len(), pl.len(), pl.col("n").first(), 3, {"items", "n"}),
    ],
)
def test_extend_constant_height_uses_receiver_height_and_extension_count(
    receiver: pl.Expr, fill: pl.Expr, n: pl.Expr, count: int, inputs: set[str], validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]], "x": [1, 2], "n": [2, 1]}).explode("items")
    query = frame.select(receiver.extend_constant(fill, n)).select(pl.len())
    assert query.collect().item() == count
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == inputs


@pytest.mark.parametrize("size", [1, 3])
def test_list_equality_consumes_length_provenance(size: int, validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [list(range(size))]}).explode("items").with_columns(u=pl.lit(2))
    query = frame.select(matches=pl.col("u").implode() == pl.lit([2]))
    assert query.collect().item() == (size == 1)
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "matches")} == {
        "*",
        "items",
    }


@pytest.mark.parametrize("operation", ["value", "length", "explode"])
@pytest.mark.parametrize("choice", ["when", "coalesce", "fill_null"])
def test_list_choices_keep_length_provenance(
    operation: str, choice: str, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"items": [[1, 2], [3]], "p": [True, False]})
    frame = frame.explode("items").with_columns(u=pl.lit(2))
    values = pl.col("u").implode()
    alternate = pl.lit([2])
    chosen = {
        "when": pl.when(pl.col("p").first()).then(values).otherwise(alternate),
        "coalesce": pl.coalesce(values, alternate),
        "fill_null": values.fill_null(alternate),
    }[choice]
    query = frame.select(xs=chosen)
    field = "xs"
    expected = {"*", "items"}
    if choice == "when":
        expected.add("p")
    if operation == "length":
        query = query.select(pl.col("xs").list.len())
        assert query.collect().item() == 3
    elif operation == "explode":
        field = "len"
        query = query.explode("xs").select(pl.len())
        assert query.collect().item() == 3
    else:
        assert query.collect().row(0) == ([2, 2, 2],)
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), field)} == expected


@pytest.mark.parametrize(
    ("operation", "z", "length"),
    [
        ("shift", None, None),
        ("shift", 1, 2),
        ("head", 1, 1),
        ("tail", 1, 1),
        ("slice", 1, 1),
        ("gather", 1, 1),
        ("gather_every", 2, 1),
    ],
)
def test_list_length_uses_length_controls_without_element_values(
    operation: str, z: int | None, length: int | None, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [5, 6], "z": pl.Series([z, z], dtype=pl.Int64)})
    xs = pl.col("x").implode()
    control = pl.col("z").first()
    if operation == "slice":
        selected = xs.list.slice(control, 1)
    elif operation == "gather":
        selected = xs.list.gather(control.implode())
    else:
        selected = getattr(xs.list, operation)(control)
    query = frame.select(selected.list.len())
    assert query.collect().item() == length
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "x")} == {"*", "z"}


@pytest.mark.parametrize("operation", ["get", "gather", "gather_every", "slice", "head", "tail"])
@pytest.mark.parametrize("empty_as_null", [False, True])
def test_positional_selection_uses_exploded_and_filtered_rows(
    operation: str, empty_as_null: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    expr = {
        "get": x.get(1),
        "gather": x.gather([1]),
        "gather_every": x.gather_every(2, offset=1),
        "slice": x.slice(1, 1),
        "head": x.head(2),
        "tail": x.tail(3),
    }[operation]
    results = []
    for size in (1, 3):
        frame = pl.LazyFrame({"items": [list(range(size)), [7]], "x": [1, 2], "keep": [True, True]})
        query = (
            frame.filter("keep")
            .explode("items", empty_as_null=empty_as_null, keep_nulls=True)
            .select(expr)
        )
        results.append(query.collect()["x"].to_list())
        assert {step[0] for step in _steps(_validated_facet(query, validate_event), "x")} == {
            "x",
            "items",
            "keep",
        }
    assert results[0] != results[1]


@pytest.mark.parametrize(
    ("how", "counts"),
    [("inner", (1, 0)), ("semi", (1, 0)), ("anti", (0, 1)), ("full", (1, 2)), ("where", (0, 1))],
)
def test_join_count_depends_on_matches_between_fixed_height_inputs(
    how: Any, counts: tuple[int, int], validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": [1]}).lineage.add_source(name="left").select(pl.col("k").first())
    for key, count in zip((1, 2), counts, strict=True):
        right = (
            pl.LazyFrame({"k": [key]}).lineage.add_source(name="right").select(pl.col("k").first())
        )
        joined = (
            left.join_where(right, pl.col("k") < pl.col("k_right"))
            if how == "where"
            else left.join(right, on="k", how=how)
        )
        query = joined.select(pl.len())
        assert query.collect().item() == count
        facet = _validated_facet(query, validate_event)
        deps = facet["fields"]["len"]["inputFields"]
        assert {(dep["name"], dep["field"]) for dep in deps} == {("left", "k"), ("right", "k")}
        assert {
            (step["type"], step["subtype"]) for dep in deps for step in dep["transformations"]
        } == {("INDIRECT", "JOIN")}


@pytest.mark.parametrize("how", ["left", "right"])
@pytest.mark.parametrize("backing", ["over_budget", "memory", "parquet"])
def test_join_count_confidence_reflects_validation_recovery(
    how: Any, backing: str, tmp_path: Path, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": range(16_385 if backing == "over_budget" else 2)})
    left = left.lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1, 2]})
    if backing == "parquet":
        path = tmp_path / "right.parquet"
        right.collect().write_parquet(path)
        right = pl.scan_parquet(path)
        right_name = str(path)
    else:
        right = right.lineage.add_source(name="right")
        right_name = "right"
    validation: Any = "m:1" if how == "left" and backing == "over_budget" else "m:m"
    query = left.join(right, on="k", how=how, validate=validation).select(pl.len())
    assert query.collect().item() == (16_385 if how == "left" and backing == "over_budget" else 2)
    data = json.loads(query.lineage.to_json())["fields"]["len"]
    assert data["confidence"] == ("inferred" if backing == "over_budget" else "exact")
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*"),
        ("left", "k"),
        (right_name, "*"),
        (right_name, "k"),
    }


def test_ipc_scan_stays_opaque_next_to_expansive_tagged_plan(
    tmp_path: Path, validate_event: Any
) -> None:
    path = tmp_path / "values.ipc"
    pl.DataFrame({"k": [1]}).write_ipc(path)
    frame = pl.LazyFrame({"k": [2]})
    for _ in range(16):
        cached = frame.cache()
        frame = pl.concat([cached, cached])
    query = pl.concat([frame.lineage.add_source(name="shared"), pl.scan_ipc(path)])
    facet = _validated_facet(query, validate_event)
    deps = facet["fields"]["k"]["inputFields"]
    assert {dep["namespace"] for dep in deps} == {"polars://memory"}
    assert "shared" in {dep["name"] for dep in deps}
    assert json.loads(query.lineage.to_json())["fields"]["k"]["confidence"] == "inferred"


@pytest.mark.parametrize(
    "operation", ["filter", "sort_by", "top_k_by", "gather", "window", "binary", "ternary"]
)
def test_scalar_projection_can_inherit_frame_height(operation: str, validate_event: Any) -> None:
    value = pl.lit(7)
    keep = pl.col("keep")
    expr = {
        "filter": value.filter(keep),
        "sort_by": value.sort_by(keep),
        "top_k_by": value.top_k_by(keep, 4),
        "gather": value.gather(keep.cast(pl.Int32) - 1),
        "window": value.over(keep),
        "binary": value + keep.cast(pl.Int32),
        "ternary": pl.when(keep).then(value).otherwise(8),
    }[operation]
    for size in (2, 4):
        query = (
            pl.LazyFrame({"items": [list(range(size))]})
            .explode("items")
            .with_columns(keep=pl.lit(True))
            .select(expr)
            .select(pl.len())
        )
        assert query.collect().item() == size
        assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {
            "*",
            "items",
        }


@pytest.mark.parametrize("method", ["top_k", "bottom_k", "top_k_by", "bottom_k_by"])
@pytest.mark.parametrize("row_change", ["explode", "filter"])
def test_expr_top_k_reads_row_modifiers(method: str, row_change: str, validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [2, 1], "items": [[0, 1], [2, 3]], "keep": [True, False]})
    expr = getattr(pl.col("x"), method)(*("x", 2) if method.endswith("_by") else (2,))
    assert sorted(frame.select(expr).collect()["x"]) == [1, 2]
    modified = frame.explode("items") if row_change == "explode" else frame.filter("keep")
    result = sorted(modified.select(expr).collect()["x"])
    assert result != [1, 2]
    facet = _validated_facet(modified.select(expr), validate_event)
    assert {step[0] for step in _steps(facet, "x")} == {
        "x",
        "items" if row_change == "explode" else "keep",
    }


@pytest.mark.parametrize("matched", [False, True])
def test_left_join_match_controls_nulls_without_changing_height(
    matched: bool, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": [1]}).lineage.add_source(name="left").select(pl.col("k").first())
    right = (
        pl.LazyFrame({"k": [1 if matched else 2], "x": [10]})
        .lineage.add_source(name="right")
        .select(pl.col("k").first(), pl.col("x").first(), v=pl.lit(42))
    )
    joined = left.join(right, on="k", how="left", validate="m:1")
    v, x = pl.col("v"), pl.col("x")
    query = joined.select(
        v,
        x,
        n=v.null_count(),
        c=v.count(),
        missing=v.is_null(),
        present=x.is_not_null(),
        filled=x.fill_null(5),
        chosen=pl.coalesce(x, pl.lit(5)),
    )
    row = query.collect().row(0, named=True)
    assert (row["n"], row["c"], row["missing"], row["v"]) == (
        (0, 1, False, 42) if matched else (1, 0, True, None)
    )
    facet = _validated_facet(query, validate_event)

    def fields(name: str) -> set[tuple[str, str]]:
        return {(dep["name"], dep["field"]) for dep in facet["fields"][name]["inputFields"]}

    keys = {("left", "k"), ("right", "k")}
    for name in ("v", "n", "c", "missing"):
        assert fields(name) == keys
    assert fields("x") == {("right", "x")}
    assert fields("present") == keys | {("right", "x"), ("right", "*")}
    for name in ("filled", "chosen"):
        assert fields(name) == keys | {("right", "x")}


@pytest.mark.parametrize(("how", "nullable"), [("right", "x"), ("full", "v"), ("asof", "v")])
def test_outer_join_literal_nullness_uses_match_dependencies(
    how: Any, nullable: str, validate_event: Any
) -> None:
    left = (
        pl.LazyFrame({"k": [1]})
        .lineage.add_source(name="left")
        .select(pl.col("k").first(), x=pl.lit(1))
    )
    right = (
        pl.LazyFrame({"k": [2]})
        .lineage.add_source(name="right")
        .select(pl.col("k").first(), v=pl.lit(42))
    )
    if how == "asof":
        joined = left.set_sorted("k").join_asof(right.set_sorted("k"), on="k")
    else:
        joined = left.join_where(right, pl.col("k") > pl.col("k_right"), how=how)
    query = joined.select(pl.col(nullable).is_null())
    assert query.collect()[nullable].any()
    facet = _validated_facet(query, validate_event)
    fields = facet["fields"][nullable]["inputFields"]
    assert {(dep["name"], dep["field"]) for dep in fields} == {("left", "k"), ("right", "k")}


def test_full_join_coalesced_list_key_keeps_length_lineage(validate_event: Any) -> None:
    left = (
        pl.LazyFrame({"items": [[0, 1]]})
        .explode("items")
        .with_columns(v=pl.lit(1))
        .select(k=pl.col("v").implode())
    )
    right = pl.LazyFrame().select(k=pl.lit([1, 1, 1], dtype=pl.List(pl.Int32)))
    query = left.join(right, on="k", how="full", coalesce=True).select(pl.col("k").list.len())
    assert sorted(query.collect()["k"]) == [2, 3]
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "k")} == {
        "*",
        "items",
    }


@pytest.mark.parametrize("flag", [True, False])
def test_conditional_struct_member_keeps_list_length_lineage(
    flag: bool, validate_event: Any
) -> None:
    frame = (
        pl.LazyFrame({"items": [[0, 1]], "flag": [flag]})
        .explode("items")
        .with_columns(v=pl.lit(1))
        .select(
            a=pl.struct(k=pl.col("v").implode(), other=pl.lit(2)),
            b=pl.struct(k=pl.lit([1], dtype=pl.List(pl.Int32)), other=pl.lit(3)),
            flag=pl.col("flag").first(),
        )
    )
    query = frame.select(
        pl.when(pl.col("flag").first()).then("a").otherwise("b").struct.field("k").list.len()
    )
    assert query.collect().item() == (2 if flag else 1)
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "k")} == {
        "*",
        "items",
        "flag",
    }


@pytest.mark.parametrize("how", ["semi", "anti"])
@pytest.mark.parametrize("keep_rows", [True, False])
def test_existence_join_ignores_right_multiplicity(
    how: Any, keep_rows: bool, validate_event: Any
) -> None:
    left = (
        pl.LazyFrame({"k": [1, 2], "items": [[0, 1], [2]]})
        .lineage.add_source(name="left")
        .explode("items", empty_as_null=True, keep_nulls=True)
    )
    right = (
        pl.LazyFrame({"k": [1, 2], "items": [[], [0, 1]]})
        .lineage.add_source(name="right")
        .explode("items", empty_as_null=keep_rows, keep_nulls=True)
    )
    query = left.join(right, on="k", how=how).select(pl.len())
    expected = (3 if keep_rows else 1) if how == "semi" else (0 if keep_rows else 2)
    assert query.collect().item() == expected
    facet = _validated_facet(query, validate_event)
    fields = {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]}
    assert ("left", "items") in fields
    assert (("right", "items") in fields) == (not keep_rows)


@pytest.mark.parametrize("sorted_inner", [False, True])
@pytest.mark.parametrize("tail_count", [2, 5])
def test_nested_ipc_union_keeps_scan_boundaries(
    sorted_inner: bool, tail_count: int, tmp_path: Path, validate_event: Any
) -> None:
    a, b, *tail = [tmp_path / f"{name}.ipc" for name in "abcdefg"[: 2 + tail_count]]
    for path in [a, b, *tail]:
        pl.DataFrame({"amount" if path == b else "k": [1]}).write_ipc(path)
    inner = pl.concat([pl.scan_ipc(a).cache(), pl.scan_ipc(b).select(k=pl.col("amount"))])
    query = pl.concat([inner.sort("k") if sorted_inner else inner, *map(pl.scan_ipc, tail)])
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["k"]["inputFields"]} == {
        (str(b), "amount"),
        *((str(path), "k") for path in [a, *tail]),
    }


def test_coalesced_ipc_union_recovers_each_serialized_path(
    tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / f"{name}.ipc" for name in ("a, data", "b", "c", "d")]
    for path in paths:
        pl.DataFrame({"k": [1]}).write_ipc(path)
    a, b, c, d = map(pl.scan_ipc, paths)
    query = pl.concat([pl.concat([a, b]), c, d])
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["k"]["inputFields"]} == {
        (str(path), "k") for path in paths
    }


@pytest.mark.skipif(
    sys.platform == "win32", reason="Windows forbids ?, \\, and control characters in filenames"
)
def test_ipc_scan_stays_opaque_next_to_unsized_buffers(tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / "orders\n2026.ipc"
    pl.DataFrame({"k": [1], "amount": [2]}).write_ipc(path)
    buffers = [pl.DataFrame({"k": [1]}).write_ipc(None).getvalue()] * 2
    query = pl.scan_ipc(buffers).join(
        pl.scan_ipc(path, n_rows=1, row_index_name="row", row_index_offset=4),
        on="k",
    )
    facet = _validated_facet(query, validate_event)
    deps = facet["fields"]["amount"]["inputFields"]
    assert {(dep["namespace"], dep["field"]) for dep in deps} == {
        ("polars://memory", "amount"),
        ("polars://memory", "*"),
    }
    assert json.loads(query.lineage.to_json())["fields"]["amount"]["confidence"] == "inferred"


def test_ipc_recovery_does_not_rerun_schema_callback(tmp_path: Path, validate_event: Any) -> None:
    a, b = tmp_path / "a.ipc", tmp_path / "b.ipc"
    pl.DataFrame({"k": [1]}).write_ipc(a)
    pl.DataFrame({"amount": [1]}).write_ipc(b)
    calls = 0

    def choose(_frame: pl.LazyFrame, _schema: pl.Schema) -> pl.LazyFrame:
        nonlocal calls
        calls += 1
        return pl.scan_ipc(a if calls == 1 else b)

    query = pl.scan_ipc(a).pipe_with_schema(choose)
    facet = _validated_facet(query, validate_event)
    assert calls == 1
    assert all(dep["namespace"] == "polars://memory" for dep in facet["fields"]["k"]["inputFields"])


@pytest.mark.parametrize("include_paths", [False, True])
def test_ipc_preflight_withholds_opaque_scan_metadata(
    include_paths: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    path = tmp_path / ("data.ipc" if include_paths else "a, data.ipc")
    pl.DataFrame({"k": [1], "v": [2]}).write_ipc(path)
    right = pl.scan_ipc(path, include_file_paths="source_path" if include_paths else None)
    query = pl.LazyFrame({"k": range(100_000)}).join(right, on="k", how="left", validate="m:1")
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("large neighboring frame reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    facet = _validated_facet(query, validate_event)
    assert all(dep["namespace"] == "polars://memory" for dep in facet["fields"]["v"]["inputFields"])
    assert json.loads(query.lineage.to_json())["fields"]["v"]["confidence"] == "inferred"
    assert calls == 0


@pytest.mark.parametrize("large_neighbor", [False, True])
@pytest.mark.parametrize("row_index", ["row\nnumber", "row\nESTIMATED ROWS: 7\n"])
def test_ipc_recovery_keeps_multiline_row_index(
    large_neighbor: bool,
    row_index: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    validate_event: Any,
) -> None:
    path = tmp_path / ("rows.ipc" if large_neighbor else "rows, data.ipc")
    pl.DataFrame({"key": [1], "amount": [2]}).write_ipc(path)
    right = pl.scan_ipc(
        path,
        n_rows=1,
        row_index_name=row_index,
        row_index_offset=5,
        include_file_paths=None if large_neighbor else "source_path",
    )
    if large_neighbor:
        query = right.join(
            pl.LazyFrame({"key": range(40_000)}), on="key", how="left", validate="m:1"
        )
    else:
        query = right

    descriptions = 0

    def describe(_ldf: Any) -> str:
        nonlocal descriptions
        descriptions += 1
        raise AssertionError("IPC recovery reached the display fallback")

    monkeypatch.setattr(type(query._ldf), "describe_optimized_plan", describe)
    facet = _validated_facet(query, validate_event)
    deps = facet["fields"]["amount"]["inputFields"]
    if large_neighbor:
        assert {(dep["namespace"], dep["field"]) for dep in deps} == {
            ("polars://memory", "amount"),
            ("polars://memory", "*"),
        }
        assert json.loads(query.lineage.to_json())["fields"][row_index]["confidence"] == "inferred"
    else:
        assert [(dep["name"], dep["field"]) for dep in deps] == [(str(path), "amount")]
        assert facet["fields"][row_index]["inputFields"] == []
        assert facet["fields"]["source_path"]["inputFields"] == []
    assert descriptions == 0


@pytest.mark.parametrize("tagged", [True, False])
def test_large_shared_ipc_stays_opaque_without_serialization(
    tagged: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    shared_path, sibling_path = tmp_path / "shared.ipc", tmp_path / "sibling.ipc"
    for path in (shared_path, sibling_path):
        pl.DataFrame({"k": [1]}).write_ipc(path)
    frame = pl.scan_ipc(shared_path)
    for _ in range(17 if tagged else 16):
        cached = frame.cache()
        frame = pl.concat([cached, cached])
    query = (
        pl.concat([frame.lineage.add_source(name="shared"), pl.scan_ipc(sibling_path)])
        if tagged
        else frame
    )
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("shared IPC plan reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    facet = _validated_facet(query, validate_event)
    deps = facet["fields"]["k"]["inputFields"]
    assert {dep["namespace"] for dep in deps} == {"polars://memory"}
    assert ("shared" in {dep["name"] for dep in deps}) is tagged
    assert json.loads(query.lineage.to_json())["fields"]["k"]["confidence"] == "inferred"
    assert calls == 0


@pytest.mark.parametrize(
    "placement",
    [
        "column",
        "nested",
        "cast",
        "predicate_cast",
        "literal",
        "scan",
        "scan_cast",
        "select_cast",
        "categorical",
    ],
)
def test_join_preflight_charges_dictionary_labels(
    placement: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    enum = pl.Enum([f"label{i}" for i in range(70_000)])
    frame = pl.DataFrame({"k": [1], "label": ["label0"]})
    if placement == "column":
        frame = frame.cast({"label": enum})
        assert frame.estimated_size() < 32
        right = frame.lazy()
    elif placement == "nested":
        right = pl.DataFrame(
            {"k": [1], "nested": [{"values": [["label0"]]}]},
            schema={"k": pl.Int64, "nested": pl.Struct({"values": pl.List(pl.Array(enum, 1))})},
        ).lazy()
    elif placement == "cast":
        right = frame.lazy().cast({"label": enum})
    elif placement == "predicate_cast":
        right = frame.lazy().select("k", label=pl.col("label").cast(enum).is_not_null())
    elif placement == "literal":
        label = pl.Series("label", ["label0"], dtype=enum)
        right = frame.lazy().select("k", label=pl.lit(label).is_not_null())
    elif placement in {"scan", "scan_cast", "select_cast"}:
        path = tmp_path / "enum.parquet"
        frame = frame.cast({"label": enum})
        frame.write_parquet(path)
        if placement == "scan":
            right = pl.scan_parquet(path, schema=dict(frame.schema))
        elif placement == "scan_cast":
            right = pl.scan_parquet(path).with_columns(pl.col("label").cast(enum))
        else:
            right = pl.scan_parquet(path).select("k", pl.col("label").cast(enum))
    else:
        labels = pl.Series("label", ["x" * 300_000], dtype=pl.Categorical)
        assert labels.estimated_size() < 16
        right = frame.with_columns(labels).lazy()
    query = (
        pl.LazyFrame({"k": [1]}).join(right, on="k", how="left", validate="m:1").select(pl.len())
    )
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("over-budget dictionary reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    assert query.collect().item() == 1
    _validated_facet(query, validate_event)
    assert json.loads(query.lineage.to_json())["fields"]["len"]["confidence"] == "inferred"
    assert calls == 0


def test_identity_projections_do_not_recharge_enum_dictionary(validate_event: Any) -> None:
    enum = pl.Enum([f"label{i}" for i in range(1_000)])
    right = pl.LazyFrame({"k": [1], "label": pl.Series(["label0"], dtype=enum)})
    for _ in range(18):
        right = right.select("k", "label")
    query = (
        pl.LazyFrame({"k": [1]}).join(right, on="k", how="left", validate="m:1").select(pl.len())
    )
    assert query.collect().item() == 1
    _validated_facet(query, validate_event)
    assert json.loads(query.lineage.to_json())["fields"]["len"]["confidence"] == "exact"


@pytest.mark.parametrize("project", [False, True])
def test_enum_in_parquet_footer_does_not_spend_join_budget(
    project: bool, tmp_path: Path, validate_event: Any
) -> None:
    enum = pl.Enum([f"label{i}" for i in range(70_000)])
    path = tmp_path / "enum.parquet"
    pl.DataFrame({"k": [1], "label": pl.Series(["label0"], dtype=enum)}).write_parquet(path)
    right = pl.scan_parquet(path)
    if project:
        right = right.select("k", "label")
    left = pl.LazyFrame({"k": [1]}).lineage.add_source(name="left")
    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["len"]["inputFields"]} == {
        ("left", "*")
    }
    assert json.loads(query.lineage.to_json())["fields"]["len"]["confidence"] == "exact"


@pytest.mark.parametrize("matched", [False, True])
def test_outer_join_nullability_with_other_values_and_struct_members(
    matched: bool, validate_event: Any
) -> None:
    left = (
        pl.LazyFrame({"k": [1], "y": [42]})
        .lineage.add_source(name="left")
        .select(pl.col("k", "y").first())
    )
    right = (
        pl.LazyFrame({"k": [1 if matched else 2]})
        .lineage.add_source(name="right")
        .select(pl.col("k").first(), v=pl.lit(42))
    )
    joined = left.join(right, on="k", how="left", validate="m:1")
    v = pl.col("v")
    struct = pl.struct(v=v, c=pl.lit(7))
    query = joined.select(
        compare=v.eq_missing(pl.col("y")),
        rank=v.top_k_by("y", 1),
        length=v.len(),
        empty=v.is_empty(),
        computed=v + 1,
        computed_length=(v + 1).len(),
        cast_empty=v.cast(pl.String).is_empty(),
        computed_nulls=(v + 1).null_count(),
        observed_empty=v.is_null().is_empty(),
        struct_null=pl.struct(v.is_null()).is_null(),
        struct_null_count=pl.struct("v").null_count(),
        struct_has_nulls=pl.struct("v").has_nulls(),
        member_null_count=pl.struct("v").struct.field("v").null_count(),
        member_null=pl.struct("v").struct.field("v").is_null(),
        member_c=struct.struct.field("c"),
        member_v=struct.struct.field("v"),
        whole=struct,
    )
    value = 42 if matched else None
    row = query.collect().row(0, named=True)
    assert (row["compare"], row["rank"], row["computed"], row["computed_nulls"]) == (
        matched,
        value,
        43 if matched else None,
        int(not matched),
    )
    assert (row["computed_length"], row["cast_empty"], row["struct_null"], row["member_null"]) == (
        1,
        False,
        False,
        not matched,
    )
    assert row["whole"] == {"v": value, "c": 7}
    facet = _validated_facet(query, validate_event)

    def fields(name: str) -> set[tuple[str, str]]:
        return {(dep["name"], dep["field"]) for dep in facet["fields"][name]["inputFields"]}

    keys = {("left", "k"), ("right", "k")}
    assert fields("compare") == fields("rank") == keys | {("left", "y")}
    assert ("y", "INDIRECT", "SORT", False) in _steps(facet, "rank")
    assert (row["observed_empty"], row["struct_null_count"], row["struct_has_nulls"]) == (
        False,
        0,
        False,
    )
    assert row["member_null_count"] == int(not matched)
    for name in (
        "length",
        "empty",
        "computed_length",
        "cast_empty",
        "observed_empty",
        "struct_null",
        "struct_null_count",
        "struct_has_nulls",
        "member_c",
    ):
        assert fields(name) == set()
    for name in (
        "computed",
        "computed_nulls",
        "member_null",
        "member_null_count",
        "member_v",
        "whole",
    ):
        assert fields(name) == keys


def test_struct_choice_with_cast_keeps_known_member_length(validate_event: Any) -> None:
    dtype = pl.Struct({"k": pl.List(pl.Int64), "other": pl.Int32})
    frame = (
        pl.LazyFrame(
            {"items": [[0, 1]], "x": [1], "flag": [True], "replacement": [[1]]},
            schema_overrides={"replacement": pl.List(pl.Int32)},
        )
        .explode("items")
        .select(
            a=pl.struct(k=pl.col("x").implode(), other=pl.lit(2)),
            b=pl.struct(k=pl.col("replacement").first(), other=pl.lit(3)),
            flag=pl.col("flag").first(),
        )
    )
    query = frame.select(
        pl.when(pl.col("flag").first())
        .then("a")
        .otherwise(pl.col("b").cast(dtype))
        .struct.field("k")
        .list.len()
    )
    assert query.collect().item() == 2
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "k")} == {
        "*",
        "items",
        "flag",
        "replacement",
    }


@pytest.mark.parametrize("literal_struct", [False, True])
def test_struct_choice_tracks_only_the_selected_cast_member(
    literal_struct: bool, validate_event: Any
) -> None:
    dtype = pl.Struct({"k": pl.Int32} if literal_struct else {"k": pl.Int32, "other": pl.Int64})
    other = (
        pl.lit({"k": 0})
        if literal_struct
        else pl.struct(k=pl.lit(0, dtype=pl.Int32), other=pl.lit(0, dtype=pl.Int64))
    )
    query = pl.LazyFrame({"x": [1], "noise": [2], "flag": [True]}).select(
        pl.when("flag")
        .then(pl.struct(k="x", other="noise").cast(dtype, strict=not literal_struct))
        .otherwise(other)
        .struct.field("k")
    )
    assert query.collect().item() == 1
    expected = {"x", "flag"}
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "k")} == expected
    confidence = json.loads(query.lineage.to_json())["fields"]["k"]["confidence"]
    assert confidence == "exact"


@pytest.mark.parametrize("how", ["semi", "anti"])
@pytest.mark.parametrize("middle", ["inner", "cross"])
def test_existence_join_ignores_right_multiplicity_through_join(
    how: Any, middle: Any, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [1], "items": [[0, 1]]})
        .lineage.add_source(name="right")
        .explode("items", empty_as_null=True, keep_nulls=True)
    )
    other = pl.LazyFrame({"k": [1], "v": [3]}).lineage.add_source(name="other")
    joined = right.join(other, on="k" if middle == "inner" else None, how=middle)
    query = left.join(joined, on="k", how=how).select(pl.len())
    assert query.collect().item() == 1
    facet = _validated_facet(query, validate_event)
    assert "items" not in {step[0] for step in _steps(facet, "len")}


@pytest.mark.parametrize(
    "operation", ["mode", "unique_counts", "value_counts", "rle", "arg_unique"]
)
def test_frequency_and_position_values_read_explode_multiplicity(
    operation: str, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 2], "items": [[0, 1], [2]]}).explode(
        "items", empty_as_null=True, keep_nulls=True
    )
    query = frame.select(getattr(pl.col("x"), operation)())
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "x")} == {
        "x",
        "items",
    }


@pytest.mark.parametrize("operation", ["unique_counts", "value_counts", "arg_unique"])
@pytest.mark.parametrize("keep_rows", [False, True])
@pytest.mark.parametrize("inline", [False, True])
def test_distinct_count_height_uses_row_presence(
    operation: str, keep_rows: bool, inline: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 2], "items": [[0, 1], []]}).explode(
        "items", empty_as_null=keep_rows, keep_nulls=True
    )
    values = getattr(pl.col("x"), operation)()
    query = frame.select(len=values.len()) if inline else frame.select(values).select(pl.len())
    assert query.collect().item() == (2 if keep_rows else 1)
    expected = {"*", "x"} if keep_rows else {"*", "x", "items"}
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == expected


def test_unpivot_retains_list_length_dependencies(validate_event: Any) -> None:
    query = (
        pl.LazyFrame({"items": [[0, 1]], "x": [1]})
        .explode("items")
        .select(a=pl.col("x").implode(), b=pl.lit([1], dtype=pl.List(pl.Int64)))
        .unpivot()
        .explode("value")
        .select(pl.len())
    )
    assert query.collect().item() == 3
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {
        "*",
        "items",
    }


@pytest.mark.parametrize("extra", [False, True])
def test_unpivot_retains_struct_member_list_length_dependencies(
    extra: bool, validate_event: Any
) -> None:
    fields = {"extra": pl.lit(5)} if extra else {}
    values = (
        pl.LazyFrame({"items": [[0, 1]], "x": [1]})
        .explode("items")
        .select(
            a=pl.struct(k=pl.col("x").implode()),
            b=pl.struct(k=pl.lit([1], dtype=pl.List(pl.Int64)), **fields),
        )
        .unpivot()
    )
    value = pl.col("value")
    query = values.select(value.struct.field("k").list.len())
    assert query.collect()["k"].to_list() == [2, 1]
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "k")} == {
        "*",
        "items",
    }

    if extra:
        extra_member = values.select(value.struct.field("extra"))
        assert extra_member.collect()["extra"].to_list() == [None, 5]
        assert json.loads(extra_member.lineage.to_json())["fields"]["extra"]["confidence"] == (
            "inferred"
        )


@pytest.mark.parametrize("maintain_order", [False, True])
@pytest.mark.parametrize("keep_rows", [False, True])
def test_unique_height_uses_row_presence(
    maintain_order: bool, keep_rows: bool, validate_event: Any
) -> None:
    query = (
        pl.LazyFrame({"x": [1, 1, 2], "items": [[0, 1], [], []]})
        .explode("items", empty_as_null=keep_rows, keep_nulls=True)
        .select(pl.col("x").unique(maintain_order=maintain_order))
        .select(pl.len())
    )
    assert query.collect().item() == (2 if keep_rows else 1)
    expected = {"*", "x"} if keep_rows else {"*", "x", "items"}
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == expected


@pytest.mark.parametrize("list_operand", [False, True])
def test_concat_list_height_ignores_scalar_values(list_operand: bool, validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [None, 1], "y": [2, 3], "items": [[5], [6, 7]]})
    query = frame.select(pl.concat_list("x", "items" if list_operand else "y").explode()).select(
        pl.len()
    )
    assert query.collect().item() == (5 if list_operand else 4)
    expected = {"*", "items"} if list_operand else {"*"}
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == expected


def test_concat_list_height_ignores_fixed_size_arrays(validate_event: Any) -> None:
    dtype = pl.Array(pl.Int64, 2)
    frame = pl.LazyFrame(
        {"a": [[1, 2], None], "b": [[3, 4], None]}, schema={"a": dtype, "b": dtype}
    )
    values = frame.select(pl.concat_list("a", "b").explode())
    query = values.select(pl.len())
    assert query.collect().item() == 4
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {"*"}


def test_ipc_preflight_never_reruns_schema_callback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    a, b = tmp_path / "a.ipc", tmp_path / "b.ipc"
    for path in (a, b):
        pl.DataFrame({"k": [1]}).write_ipc(path)
    callbacks = 0
    serializations = 0

    def choose(_frame: pl.LazyFrame, _schema: pl.Schema) -> pl.LazyFrame:
        nonlocal callbacks
        callbacks += 1
        return pl.scan_ipc(a if callbacks == 1 else b)

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal serializations
        serializations += 1
        pytest.fail("oversized IPC neighbor reached serialization")

    frame = pl.LazyFrame({"k": range(100_000)}).lineage.add_source(name="neighbor")
    query = pl.concat([frame, pl.scan_ipc(a).pipe_with_schema(choose)])
    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    facet = _validated_facet(query, validate_event)
    assert callbacks == 1
    assert serializations == 0
    deps = facet["fields"]["k"]["inputFields"]
    assert {dep["namespace"] for dep in deps} == {"polars://memory"}
    assert "neighbor" in {dep["name"] for dep in deps}
    assert any(
        step["description"] == "inferred: ipc scan"
        for dep in deps
        for step in dep["transformations"]
    )


@pytest.mark.parametrize(
    ("names", "pattern", "glob"),
    [
        (("b", "c"), "[bc].ipc", True),
        (("b", "c"), "?.ipc", True),
        (("a, data", "b", "c", "d"), "*.ipc", True),
        (("[bc]",), "[bc].ipc", False),
    ],
)
def test_ipc_glob_recovers_expanded_paths_and_generated_column(
    names: tuple[str, ...], pattern: str, glob: bool, tmp_path: Path, validate_event: Any
) -> None:
    paths = [tmp_path / f"{name}.ipc" for name in names]
    for path in paths:
        pl.DataFrame({"k": [1]}).write_ipc(path)
    query = pl.scan_ipc(tmp_path / pattern, glob=glob, include_file_paths="origin")
    assert query.collect()["origin"].to_list() == list(map(str, paths))
    facet = _validated_facet(query, validate_event)
    assert {dep["name"] for dep in facet["fields"]["k"]["inputFields"]} == set(map(str, paths))
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["origin"]["inputFields"]} == (
        {(str(path), "*") for path in paths} if glob else set()
    )


@pytest.mark.parametrize("payload", ["string", "bytes", "series", "enum_casts", "enum_literals"])
def test_join_preflight_bounds_expression_payloads(
    payload: str, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    left = pl.LazyFrame({"k": [1]})
    right = pl.LazyFrame({"k": [1], "label": ["label0"]})
    if payload.startswith("enum"):
        enum = pl.Enum([f"label{i}" for i in range(6_000)])
        expr = (
            pl.col("label").cast(enum)
            if payload == "enum_casts"
            else pl.lit(pl.Series(["label0"], dtype=enum))
        )
        right = right.with_columns(expr.alias(name) for name in ("a", "b", "c", "d"))
    else:
        value = {
            "string": lambda: "z" * 2_000_000,
            "bytes": lambda: b"z" * 2_000_000,
            "series": lambda: pl.Series(["z" * 2_000_000]),
        }[payload]()
        right = right.with_columns(value=pl.lit(value))

    query = left.join(right, on="k", how="left", validate="m:1").select(pl.len())

    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("over-budget expression reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    _validated_facet(query, validate_event)
    assert json.loads(query.lineage.to_json())["fields"]["len"]["confidence"] == "inferred"
    assert calls == 0


def test_unpivot_exposes_nullability_of_a_joined_literal(validate_event: Any) -> None:
    left = pl.LazyFrame({"k": [1], "x": [3]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [2]})
        .lineage.add_source(name="right")
        .select(pl.col("k").first(), v=pl.lit(42))
    )
    query = left.join(right, on="k", how="left", validate="m:1").unpivot(on=["x", "v"])
    assert query.collect()["value"].to_list() == [3, None]
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["value"]["inputFields"]} == {
        ("left", "x"),
        ("left", "k"),
        ("right", "k"),
    }


@pytest.mark.parametrize("keep_rows", [False, True])
def test_distinct_window_height_uses_partition_and_row_presence(
    keep_rows: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 2], "g": [0, 0], "items": [[0, 1], []]}).explode(
        "items", empty_as_null=keep_rows, keep_nulls=True
    )
    query = frame.select(pl.col("x").unique().over("g", mapping_strategy="explode")).select(
        pl.len()
    )
    assert query.collect().item() == (2 if keep_rows else 1)
    expected = {"*", "x", "g"} if keep_rows else {"*", "x", "g", "items"}
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == expected


def test_concat_list_separates_outer_shape_from_joined_array_values(validate_event: Any) -> None:
    left = pl.LazyFrame({"k": [1]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [2], "a": [[1, 2]]}, schema_overrides={"a": pl.Array(pl.Int64, 2)})
        .lineage.add_source(name="right")
        .select(pl.col("k", "a").first())
    )
    values = left.join(right, on="k", how="left", validate="m:1").select(
        pl.concat_list("a", "a").alias("a")
    )
    query = values.select(pl.col("a").list.len(), null=pl.col("a").is_null(), values="a")
    assert query.collect().row(0) == (2, False, [None, None])
    facet = _validated_facet(query, validate_event)
    assert _steps(facet, "a") == _steps(facet, "null") == set()
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["values"]["inputFields"]} == {
        ("left", "k"),
        ("right", "k"),
        ("right", "a"),
    }
    count = values.explode("a").select(pl.len())
    assert count.collect().item() == 2
    assert {
        dep["name"]
        for dep in _validated_facet(count, validate_event)["fields"]["len"]["inputFields"]
    } == {"left"}


@pytest.mark.parametrize("items", [[1], None])
def test_concat_list_outer_nulls_depend_only_on_list_operands(
    items: list[int] | None, validate_event: Any
) -> None:
    left = pl.LazyFrame(
        {"k": [1], "items": [items]}, schema_overrides={"items": pl.List(pl.Int64)}
    ).lineage.add_source(name="left")
    right = pl.LazyFrame(
        {"k": [2], "a": [[1, 2]]}, schema_overrides={"a": pl.Array(pl.Int64, 2)}
    ).lineage.add_source(name="right")
    values = left.join(right, on="k", how="left", validate="m:1").select(
        pl.concat_list("items", pl.col("a").arr.first()).alias("a")
    )
    query = values.select(null=pl.col("a").is_null(), length=pl.col("a").list.len())
    assert query.collect().row(0) == ((True, None) if items is None else (False, 2))
    facet = _validated_facet(query, validate_event)
    for name in ("null", "length"):
        assert {(dep["name"], dep["field"]) for dep in facet["fields"][name]["inputFields"]} == {
            ("left", "items")
        }


def test_first_of_non_null_struct_can_return_null(validate_event: Any) -> None:
    values = pl.LazyFrame({"x": [1]}).filter(pl.col("x") < 0).select(s=pl.struct("x"))
    query = values.select(pl.col("s").first().is_null())
    assert query.collect().item() is True
    assert "x" in {step[0] for step in _steps(_validated_facet(query, validate_event), "s")}


@pytest.mark.parametrize("reverse", [False, True])
def test_unpivot_keeps_opaque_struct_sources_for_later_fields(
    reverse: bool, validate_event: Any
) -> None:
    on = ["a", "b", "c"]
    if reverse:
        on.reverse()
    query = (
        pl.LazyFrame({"k": [1], "x": [100], "y": [7]})
        .select(
            a=pl.struct("k"),
            b=pl.struct(k=pl.lit(2), extra="x").cast(pl.Struct({"k": pl.Int64, "extra": pl.Int64})),
            c=pl.struct(k=pl.lit(3), extra="y"),
        )
        .unpivot(on=on)
        .select(pl.col("value").struct.field("extra"))
    )
    assert query.collect()["extra"].to_list() == ([7, 100, None] if reverse else [None, 100, 7])
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "extra")} == {
        "x",
        "y",
    }
    assert json.loads(query.lineage.to_json())["fields"]["extra"]["confidence"] == "inferred"


@pytest.mark.parametrize("keep", [[True, False], [True, True]])
def test_hconcat_null_padding_tracks_input_heights(keep: list[bool], validate_event: Any) -> None:
    left = pl.LazyFrame({"left": [1, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"x": [10, 20], "keep": keep})
        .lineage.add_source(name="right")
        .filter("keep")
        .select(s=pl.struct("x"), literal=pl.lit(7))
    )
    values = pl.concat([left, right], how="horizontal_extend")
    s = pl.col("s")
    checks = values.select(
        struct_count=s.null_count(),
        member_count=s.struct.field("x").null_count(),
        literal_count=pl.col("literal").null_count(),
        has_nulls=s.has_nulls(),
    )
    missing = int(not keep[1])
    assert checks.collect().row(0) == (missing, missing, missing, bool(missing))
    mask = values.select(
        null=s.is_null(),
        valid=s.is_not_null(),
        filled=s.fill_null(pl.struct(x=pl.lit(9, dtype=pl.Int64))),
    )
    assert mask.collect().row(-1) == (bool(missing), not missing, {"x": 9 if missing else 20})
    for query, names in [
        (checks, ("struct_count", "member_count", "literal_count", "has_nulls")),
        (mask, ("null", "valid", "filled")),
    ]:
        facet = _validated_facet(query, validate_event)
        for name in names:
            fields = {(dep["name"], dep["field"]) for dep in facet["fields"][name]["inputFields"]}
            assert {("left", "*"), ("right", "*"), ("right", "keep")} <= fields


@pytest.mark.parametrize("nested", [False, True])
def test_join_preflight_charges_each_enum_column(
    nested: bool, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    enum = pl.Enum([f"label{i}" for i in range(6_000)])
    labels = (
        pl.Series(
            [{"values": [["label0"]]}], dtype=pl.Struct({"values": pl.List(pl.Array(enum, 1))})
        )
        if nested
        else pl.Series(["label0"], dtype=enum)
    )
    frame = pl.DataFrame({"k": [1], **{name: labels for name in "abcd"}})
    query = (
        pl.LazyFrame({"k": [1]})
        .join(frame.lazy(), on="k", how="left", validate="m:1")
        .select(pl.len())
    )
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        pytest.fail("repeated Enum dictionaries reached serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    _validated_facet(query, validate_event)
    assert calls == 0


@pytest.mark.parametrize("explode_input", [False, True])
@pytest.mark.parametrize("operation", ["unique", "rle"])
def test_ordered_window_height_tracks_order_only_for_order_sensitive_counts(
    explode_input: bool, operation: str, validate_event: Any
) -> None:
    frame = pl.LazyFrame(
        {"x": [1, 2, 1], "g": [0, 0, 0], "o": [1, 2, 3], "items": [[0, 1], [0], [0]]}
    )
    order = pl.col("o")
    if explode_input:
        frame = frame.explode("items", empty_as_null=True, keep_nulls=True)
        order = order.cum_sum()
    if operation == "unique":
        value = pl.col("x").unique(maintain_order=True)
    else:
        value = pl.col("x").rle()
    window = frame.select(value.over("g", order_by=order, mapping_strategy="explode"))
    query = window.select(pl.len())
    assert query.collect().item() == (2 if operation == "unique" else 3)
    fields = {step[0] for step in _steps(_validated_facet(query, validate_event), "len")}
    expected = {"*", "g", "x"}
    if operation == "rle":
        expected.add("o")
        if explode_input:
            expected.add("items")
    assert fields == expected
    assert "o" in {step[0] for step in _steps(_validated_facet(window, validate_event), "x")}


@pytest.mark.parametrize("keep", [[True, False, False], [True, True, True]])
def test_concat_list_null_checks_ignore_imploded_length(
    keep: list[bool], validate_event: Any
) -> None:
    frame = pl.LazyFrame(
        {"items": [None, [], []], "y": [1, 2, 3], "keep": keep},
        schema_overrides={"items": pl.List(pl.Int64)},
    )
    values = frame.select(v=pl.concat_list("items", pl.col("y").filter("keep").implode()))
    v = pl.col("v")
    query = values.select(
        null=v.is_null(),
        valid=v.is_not_null(),
        count=v.null_count(),
        any_null=v.has_nulls(),
        length=v.list.len(),
    )
    assert query.collect().row(0) == (True, False, 1, True, None)
    assert query.collect().row(1) == (False, True, 1, True, sum(keep))
    facet = _validated_facet(query, validate_event)
    for name in ("null", "valid", "count", "any_null"):
        assert {step[0] for step in _steps(facet, name)} == {"items"}
    assert {step[0] for step in _steps(facet, "length")} == {"*", "items", "keep"}
    exploded = values.explode("v")
    assert exploded.collect().height == 1 + 2 * sum(keep)
    assert {step[0] for step in _steps(_validated_facet(exploded, validate_event), "v")} == {
        "*",
        "items",
        "keep",
        "y",
    }


def test_join_preflight_rejects_large_cast_when_select_has_no_id_gap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, validate_event: Any
) -> None:
    enum = pl.Enum([f"label{i}" for i in range(70_000)])
    path = tmp_path / "enum.parquet"
    pl.DataFrame({"k": [1], "label": pl.Series(["label0"], dtype=enum)}).write_parquet(path)
    right = pl.scan_parquet(path).select(pl.col("label").cast(enum), "k")
    query = (
        pl.LazyFrame({"k": [1]}).join(right, on="k", how="left", validate="m:1").select(pl.len())
    )
    calls = []

    def serialize_json(*_: Any) -> None:
        calls.append("serialize_json")
        raise AssertionError("oversized cast reached JSON serialization")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    assert json.loads(query.lineage.to_json())["fields"]["len"]["confidence"] == "inferred"
    _validated_facet(query, validate_event)
    assert calls == []


@pytest.mark.parametrize(("order", "expected"), [([1, 2, 3], 2), ([2, 1, 3], 3)])
def test_ordered_window_tracks_cumulative_filter_height(
    order: list[int], expected: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 5, 1], "g": [0, 0, 0], "o": order})
    x = pl.col("x")
    query = frame.select(
        x.filter(x.cum_sum() > 3).over("g", order_by="o", mapping_strategy="explode")
    ).select(pl.len())
    assert query.collect().item() == expected
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "len")} == {
        "*",
        "g",
        "o",
        "x",
    }


@pytest.mark.parametrize("mapping", ["explode", "join"])
@pytest.mark.parametrize(
    ("order", "inferred_dates"),
    [([1, 2, 3], 3), ([2, 3, 1], 2)],
)
def test_distinct_window_height_uses_order_for_inferred_date_format(
    mapping: Any, order: list[int], inferred_dates: int, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"s": ["2026-12-01", "2026-11-30", "27/12/2026"], "o": order})
    for fmt, expected in [(None, inferred_dates), ("%Y-%m-%d", 3)]:
        value = pl.col("s").str.to_date(fmt, strict=False).unique()
        window = value.over(pl.lit(0), order_by="o", mapping_strategy=mapping)
        query = (
            frame.select(window).select(n=pl.len())
            if mapping == "explode"
            else frame.select(n=window.list.len())
        )
        assert query.collect()["n"].to_list() == [expected] * (1 if mapping == "explode" else 3)
        fields = {step[0] for step in _steps(_validated_facet(query, validate_event), "n")}
        assert fields == ({"*", "s", "o"} if fmt is None else {"*", "s"})
        assert json.loads(query.lineage.to_json())["fields"]["n"]["confidence"] == "exact"


@pytest.mark.parametrize("mapping", ["explode", "join"])
@pytest.mark.parametrize("operation", ["unique", "sort_unique", "sort_by_unique", "rle"])
def test_ordered_distinct_window_list_lengths(
    mapping: Any, operation: str, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 1, 2], "g": [0, 0, 0], "o": [1, 3, 2], "b": [3, 1, 2]})
    x = pl.col("x")
    value = {
        "unique": x.unique(),
        "sort_unique": x.sort().unique(),
        "sort_by_unique": x.sort_by("b").unique(maintain_order=True),
        "rle": x.rle(),
    }[operation]
    window = value.over("g", order_by="o", mapping_strategy=mapping)
    query = (
        frame.select(window).select(n=pl.len())
        if mapping == "explode"
        else frame.select(n=window.list.len())
    )
    assert query.collect()["n"].to_list() == [3 if operation == "rle" else 2] * (
        1 if mapping == "explode" else 3
    )
    fields = {step[0] for step in _steps(_validated_facet(query, validate_event), "n")}
    assert fields == ({"*", "g", "x", "o"} if operation == "rle" else {"*", "g", "x"})
    if operation == "sort_by_unique":
        values = frame.select(n=window)
        assert "b" in {step[0] for step in _steps(_validated_facet(values, validate_event), "n")}


@pytest.mark.parametrize("how", ["horizontal", "horizontal_extend"])
def test_horizontal_concat_struct_nulls_depend_on_padding(how: Any, validate_event: Any) -> None:
    left = pl.LazyFrame({"a": [1]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"b": [2]}).lineage.add_source(name="right").select(s=pl.struct("b"))
    query = pl.concat([left, right], how=how).select(pl.col("s").null_count())
    assert query.collect().item() == 0
    facet = _validated_facet(query, validate_event)
    assert {(dep["name"], dep["field"]) for dep in facet["fields"]["s"]["inputFields"]} == (
        set() if how == "horizontal" else {("left", "*"), ("right", "*")}
    )


@pytest.mark.parametrize("values, keep", [([], None), ([7], None), ([7], False), ([7], True)])
def test_scalar_list_selection_nulls_depend_on_input_presence(
    values: list[int], keep: bool | None, validate_event: Any
) -> None:
    frame = pl.LazyFrame(
        {"x": values, "keep": [keep] * len(values)}, schema={"x": pl.Int64, "keep": pl.Boolean}
    )
    if keep is not None:
        frame = frame.filter("keep")
    lists = pl.concat_list("x")
    query = frame.select(
        first=lists.first().is_null(),
        last=lists.last().is_null(),
        get=lists.get(0, null_on_oob=True).is_null(),
        item=lists.item(allow_empty=True).is_null(),
        min=pl.col("x").min().is_null(),
        quantile=pl.col("x").quantile(0.5).is_null(),
        implode=lists.implode().is_null(),
        count=lists.count().is_null(),
        sum=pl.col("x").sum().is_null(),
    )
    empty = not values or keep is False
    assert query.collect().row(0) == (empty,) * 6 + (False,) * 3
    facet = _validated_facet(query, validate_event)
    expected = {"*"} if keep is None else {"*", "keep"}
    for name in ("first", "last", "get", "item"):
        assert {step[0] for step in _steps(facet, name)} == expected
    for name in ("min", "quantile"):
        assert {step[0] for step in _steps(facet, name)} == expected | {"x"}
    for name in ("implode", "count", "sum"):
        assert not facet["fields"][name]["inputFields"]


@pytest.mark.parametrize(
    ("op", "variable_confidence", "fixed_confidence"),
    [
        pytest.param(lambda e: e.list.sort(), "exact", "exact", id="sort"),
        pytest.param(lambda e: e.list.reverse(), "inferred", "exact", id="reverse"),
        pytest.param(lambda e: e.list.unique(), "exact", "exact", id="unique"),
        pytest.param(lambda e: e.list.drop_nulls(), "exact", "exact", id="drop_nulls"),
        pytest.param(lambda e: e.list.head(2), "exact", "exact", id="head"),
        pytest.param(lambda e: e.list.tail(2), "exact", "exact", id="tail"),
        pytest.param(lambda e: e.list.slice(0, 2), "exact", "exact", id="slice"),
        pytest.param(lambda e: e.list.gather_every(2), "exact", "exact", id="gather_every"),
    ],
)
def test_list_transforms_preserve_outer_nulls(
    op: Any, variable_confidence: str, fixed_confidence: str, validate_event: Any
) -> None:
    query = pl.LazyFrame(
        {"x": [3, None, 4], "items": [[None], [], None]},
        schema={"x": pl.Int64, "items": pl.List(pl.Int64)},
    ).select(
        constructed=op(pl.concat_list("x")).is_null(),
        nullable=op(pl.col("items")).is_null(),
    )
    assert query.collect().rows() == [(False, False), (False, False), (False, True)]
    facet = _validated_facet(query, validate_event)
    assert not facet["fields"]["constructed"]["inputFields"]
    assert {step[0] for step in _steps(facet, "nullable")} == {"items"}
    fields = json.loads(query.lineage.to_json())["fields"]
    assert fields["nullable"]["confidence"] == variable_confidence
    assert fields["constructed"]["confidence"] == fixed_confidence


def test_ipc_footer_enum_columns_do_not_spend_serialization_budget(
    tmp_path: Path, validate_event: Any
) -> None:
    path = tmp_path / "enums.ipc"
    labels = pl.Series(["label0"], dtype=pl.Enum([f"label{i}" for i in range(6_000)]))
    pl.DataFrame({name: labels for name in "abcd"}).write_ipc(path)
    query = pl.scan_ipc(path)
    event = query.lineage.extract()
    validate_event(event)
    assert [(dataset["namespace"], dataset["name"]) for dataset in event["inputs"]] == [
        ("file", str(path))
    ]
    assert json.loads(query.lineage.to_json())["fields"]["a"]["confidence"] == "exact"


@pytest.mark.parametrize("items", [[1], [1, 2]])
def test_std_nullability_tracks_input_multiplicity(items: list[int], validate_event: Any) -> None:
    frame = pl.LazyFrame({"items": [items]}).explode("items", empty_as_null=True, keep_nulls=True)
    query = frame.with_columns(x=pl.lit(7)).select(pl.col("x").std().is_null())
    assert query.collect().item() is (len(items) == 1)
    assert {step[0] for step in _steps(_validated_facet(query, validate_event), "x")} == {
        "*",
        "items",
    }


def test_list_slice_nulls_depend_on_nullable_bounds(validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [1, None], "offset": [0, None]})
    lists = pl.concat_list("x")
    query = frame.select(
        sliced=lists.list.slice(pl.col("offset"), 1).is_null(),
        first=lists.list.first().is_null(),
    )
    assert query.collect().rows() == [(False, False), (True, True)]
    fields = _validated_facet(query, validate_event)["fields"]
    assert {dep["field"] for dep in fields["sliced"]["inputFields"]} == {"offset"}
    assert {dep["field"] for dep in fields["first"]["inputFields"]} == {"x"}


@pytest.mark.parametrize("values", [[], [7]])
def test_first_preserves_empty_input_in_list_lengths_and_struct_members(
    values: list[int], validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": values}, schema={"x": pl.Int64})
    query = frame.select(
        size=pl.concat_list("x").first().list.len(),
        size_null=pl.concat_list("x").first().list.len().is_null(),
        s=pl.struct("x", pl.lit(2).alias("c")).first(),
        x_null=pl.col("x").first().is_null(),
    ).unnest("s")
    assert query.collect().row(0) == (
        (1, False, 7, 2, False) if values else (None, True, None, None, True)
    )
    facet = _validated_facet(query, validate_event)
    for name in ("size", "size_null", "c"):
        assert any(step[:3] == ("*", "INDIRECT", "AGGREGATION") for step in _steps(facet, name))
    assert any(step[:3] == ("x", "DIRECT", "AGGREGATION") for step in _steps(facet, "x_null"))
    nulls = query.select(pl.col("c").is_null())
    assert {step[0] for step in _steps(_validated_facet(nulls, validate_event), "c")} == {"*"}


@pytest.mark.parametrize("window", [False, True])
def test_first_outer_nullability_in_nonempty_groups(window: bool, validate_event: Any) -> None:
    frame = pl.LazyFrame({"g": [0, 1], "x": [7, 8], "keep": [True, False]})
    lists = pl.concat_list("x")
    plain = lists.first().is_null().alias("plain")
    filtered = lists.filter("keep").first().is_null().alias("filtered")
    query = (
        frame.select(
            plain.over("g"),
            filtered.over("g"),
            after_window=lists.first().over("g").is_null(),
            global_first=lists.first().is_null(),
        )
        if window
        else frame.group_by("g", maintain_order=True).agg(plain, filtered)
    )
    assert query.collect().select("plain", "filtered").rows() == [(False, False), (False, True)]
    facet = _validated_facet(query, validate_event)
    assert not facet["fields"]["plain"]["inputFields"]
    assert {step[0] for step in _steps(facet, "filtered")} == (
        {"*", "keep", "g"} if window else {"*", "keep"}
    )
    if window:
        assert not facet["fields"]["after_window"]["inputFields"]
        assert {step[0] for step in _steps(facet, "global_first")} == {"*"}


@pytest.mark.parametrize("values", [[], [None], [True, None], [False, None]])
def test_boolean_reduction_nulls_follow_ignore_nulls(
    values: list[bool | None], validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": values}, schema={"x": pl.Boolean})
    x = pl.col("x")
    query = frame.select(
        any_default=x.any().is_null(),
        all_default=x.all().is_null(),
        any_kleene=x.any(ignore_nulls=False).is_null(),
        all_kleene=x.all(ignore_nulls=False).is_null(),
    )
    assert query.collect().row(0) == (
        False,
        False,
        None in values and True not in values,
        None in values and False not in values,
    )
    facet = _validated_facet(query, validate_event)
    for name in ("any_default", "all_default"):
        assert not facet["fields"][name]["inputFields"]
    for name in ("any_kleene", "all_kleene"):
        assert {step[0] for step in _steps(facet, name)} == {"x"}
        assert ("x", "DIRECT", "AGGREGATION") in {step[:3] for step in _steps(facet, name)}


@pytest.mark.parametrize("how", ["horizontal", "horizontal_extend"])
def test_horizontal_concat_reductions_use_the_column_rows(how: Any, validate_event: Any) -> None:
    left = pl.LazyFrame({"x": [1, None]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"keep": [True, False, True]}).lineage.add_source(name="right").filter("keep")
    )
    frame = pl.concat([left, right], how=how)
    query = frame.select(pl.col("x").null_count(), pl.len())
    assert query.collect().row(0) == (1, 2)
    fields = _validated_facet(query, validate_event)["fields"]
    left_rows = {("left", "x"), ("left", "*")}
    right_rows = {("right", "*"), ("right", "keep")}
    assert {(dep["name"], dep["field"]) for dep in fields["x"]["inputFields"]} == (
        left_rows if how == "horizontal" else left_rows | right_rows
    )
    assert {(dep["name"], dep["field"]) for dep in fields["len"]["inputFields"]} == (
        {("left", "*")} | right_rows
    )


@pytest.mark.parametrize(
    ("partitioned", "label_count", "copies"),
    [(False, 23_203, 1), (False, 30_000, 1), (True, 30_000, 1), (False, 12_000, 3)],
)
def test_ipc_hive_enum_override_is_rejected_before_serialization(
    partitioned: bool,
    label_count: int,
    copies: int,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    validate_event: Any,
) -> None:
    directory = tmp_path / "k=z" if partitioned else tmp_path
    directory.mkdir(exist_ok=True)
    path = directory / "a.ipc"
    pl.DataFrame({"value": [1]}).write_ipc(path)
    query = pl.scan_ipc(
        path,
        hive_partitioning=True,
        hive_schema={"k": pl.Enum(["z", *[f"label{i}" for i in range(label_count)]])},
    )
    if copies > 1:
        query = pl.concat([query.cache()] * copies)
    assert query.collect()["value"].to_list() == [1] * copies
    assert len(query.serialize()) < 1024 * 1024
    with pytest.warns(UserWarning, match="serialization format"):
        assert len(query.serialize(format="json").encode()) > 1024 * 1024
    calls = 0

    def serialize_json(_ldf: Any, _writer: Any) -> None:
        nonlocal calls
        calls += 1
        raise AssertionError("the IPC hive schema exceeded the preflight budget")

    monkeypatch.setattr(type(query._ldf), "serialize_json", serialize_json)
    event = query.lineage.extract()
    validate_event(event)
    assert calls == 0
    assert [(source["namespace"], source["name"]) for source in event["inputs"]] == [
        ("polars://memory", "scan_0")
    ]


@pytest.mark.parametrize("empty", [False, True])
def test_list_slice_length_affects_size_but_not_outer_nullability(
    empty: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"x": [1, 2, 3], "n": [None, 1, 0], "o": [0, None, 0]})
    if empty:
        frame = pl.LazyFrame(schema=frame.collect_schema())
    lists = pl.concat_list("x")
    sized = lists.list.slice(0, pl.col("n"))
    offset = lists.list.slice(pl.col("o"), None)
    query = frame.select(
        sized.is_null().alias("nulls"),
        sized.list.len().alias("size"),
        sized.list.len().is_null().alias("size_nulls"),
        offset.is_null().alias("offset_nulls"),
        offset.list.len().alias("offset_size"),
    )
    expected = [
        (False, 1, False, False, 1),
        (False, 1, False, True, None),
        (False, 0, False, False, 1),
    ]
    assert query.collect().rows() == ([] if empty else expected)
    fields = _validated_facet(query, validate_event)["fields"]
    assert not fields["nulls"]["inputFields"]
    assert not fields["size_nulls"]["inputFields"]
    assert {dep["field"] for dep in fields["size"]["inputFields"]} == {"n"}
    for name in ("offset_nulls", "offset_size"):
        assert {dep["field"] for dep in fields[name]["inputFields"]} == {"o"}


@pytest.mark.parametrize("name", ["min_by", "max_by"])
@pytest.mark.parametrize("window", [False, True])
def test_ranked_reduction_can_return_null_in_nonempty_groups(
    name: str, window: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"g": [0, 1], "x": [7, 8], "k": [None, 4]})
    ranked = getattr(pl.concat_list("x"), name)("k")
    struct = getattr(pl.struct(pl.lit(2).alias("member")), name)("k")
    exprs = [
        ranked.is_null().alias("missing"),
        ranked.list.len().alias("size"),
        struct.struct.field("member").is_null().alias("member_missing"),
    ]
    query = (
        frame.select(*(expr.over("g") for expr in exprs))
        if window
        else frame.group_by("g", maintain_order=True).agg(exprs)
    )
    assert query.collect().select("missing", "size", "member_missing").rows() == [
        (True, None, True),
        (False, 1, False),
    ]
    facet = _validated_facet(query, validate_event)
    for field in ("missing", "size", "member_missing"):
        steps = _steps(facet, field)
        expected = {"g", "k"} if window else {"k"}
        if field == "member_missing":
            expected.add("*")
        assert {step[0] for step in steps} == expected
        assert any(step[:3] == ("k", "INDIRECT", "AGGREGATION") for step in steps)


@pytest.mark.parametrize("keep", [False, True])
def test_sorted_distinct_counts_track_key_height(keep: bool, validate_event: Any) -> None:
    frame = pl.LazyFrame({"v": [1], "b": [2], "keep": [keep]})
    v = pl.col("v")
    shortened = v.sort_by(pl.col("b").filter("keep"))
    reordered = v.sort_by("b")
    query = frame.select(
        unique_len=shortened.unique().len(),
        n_unique=shortened.n_unique(),
        approx_shortened=shortened.approx_n_unique(),
        reordered=reordered.n_unique(),
        approx=reordered.approx_n_unique(),
    )
    assert query.collect().row(0) == (int(keep), int(keep), int(keep), 1, 1)
    facet = _validated_facet(query, validate_event)
    assert {step[0] for step in _steps(facet, "unique_len")} == {"*", "v", "keep"}
    for name in ("n_unique", "approx_shortened"):
        assert {step[0] for step in _steps(facet, name)} == {"v", "keep"}
    for name in ("reordered", "approx"):
        assert {step[0] for step in _steps(facet, name)} == {"v"}


@pytest.mark.parametrize("keep", [[True, True, False], [False, True, True]])
def test_strict_horizontal_concat_activates_predicate_branch_rows(
    keep: list[bool], validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [None, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"use": [True, False, True], "keep": keep})
        .lineage.add_source(name="right")
        .filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal")
    x = pl.col("x")
    for filtered in (False, True):
        query = (frame.filter("use") if filtered else frame).select(
            count=x.null_count(), get=x.get(0).is_null(), first=x.first().is_null()
        )
        assert query.collect().row(0) == (
            (0, False, False) if filtered and not keep[0] else (1, True, True)
        )
        fields = _validated_facet(query, validate_event)["fields"]
        for field in fields.values():
            refs = {(dep["name"], dep["field"]) for dep in field["inputFields"]}
            assert refs == {("left", "*"), ("left", "x")} | (
                {("right", "*"), ("right", "use"), ("right", "keep")} if filtered else set()
            )


def test_ipc_recovers_path_with_many_repeated_sources(tmp_path: Path, validate_event: Any) -> None:
    path = tmp_path / "repeated_ipc_source_paths.ipc"
    pl.DataFrame({"x": [1]}).write_ipc(path)
    query = pl.scan_ipc([path] * 4_100)
    assert 256 * 1024 < len(query.serialize()) < 1024 * 1024
    event = query.lineage.extract()
    validate_event(event)
    assert [(source["namespace"], source["name"]) for source in event["inputs"]] == [
        ("file", str(path))
    ]


@pytest.mark.parametrize("name", ["min_by", "max_by"])
def test_ranked_window_with_nonnull_key_keeps_list_nonnull(name: str, validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [7, 8, 9], "g": [0, 0, 1], "k": [1, None, None]})
    ranked = getattr(pl.concat_list("x"), name)
    query = frame.select(
        boolean=ranked(pl.col("k").is_null()).over("g").list.len().is_null(),
        integer=ranked(pl.lit(1)).over("g").list.len().is_null(),
        nan=ranked(pl.lit(float("nan"))).over("g").list.len().is_null(),
        nullable=ranked("k").over("g").list.len().is_null(),
    )
    assert query.collect().rows() == [
        (False, False, False, False),
        (False, False, False, False),
        (False, False, False, True),
    ]
    facet = _validated_facet(query, validate_event)
    for field in ("boolean", "integer", "nan"):
        assert not facet["fields"][field]["inputFields"]
    assert {step[0] for step in _steps(facet, "nullable")} == {"g", "k"}


@pytest.mark.parametrize("keep", [[True, True, False], [False, True, True]])
@pytest.mark.parametrize("key", ["k", "s_k", "extracted"])
def test_strict_concat_window_keys_activate_branch_rows(
    keep: list[bool], key: str, validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [None, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [1, 1, 2], "keep": keep}).lineage.add_source(name="right").filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal")
    if key != "k":
        frame = frame.with_columns(s=pl.struct("x", "k"))
        if key == "s_k":
            frame = frame.unnest("s", separator="_")
        else:
            frame = frame.with_columns(extracted=pl.col("s").struct.field("k"))
    x = pl.col("x")
    query = frame.select(
        grouped=x.null_count().over(key),
        ordered=x.first().over(pl.lit(0), order_by=key, descending=True),
        count=x.null_count().over(pl.lit(0), order_by=key),
    )
    assert query.collect().rows() == (
        [(1, None, 1), (1, None, 1)] if keep[0] else [(1, 2, 1), (0, 2, 1)]
    )
    fields = _validated_facet(query, validate_event)["fields"]
    for name in ("grouped", "ordered"):
        refs = {(dep["name"], dep["field"]) for dep in fields[name]["inputFields"]}
        assert {("left", "x"), ("right", "k"), ("right", "keep")} <= refs
    assert ("right", "keep") not in {
        (dep["name"], dep["field"]) for dep in fields["count"]["inputFields"]
    }


@pytest.mark.parametrize("keep", [[True, True, False], [False, True, True]])
def test_strict_concat_unnested_filter_activates_member_rows(
    keep: list[bool], validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [None, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"use": [True, False, True], "keep": keep})
        .lineage.add_source(name="right")
        .filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal")
    query = (
        frame.with_columns(s=pl.struct("x", "use"))
        .unnest("s", separator="_")
        .filter("s_use")
        .select(pl.col("x").null_count())
    )
    assert query.collect().item() == int(keep[0])
    refs = {
        (dep["name"], dep["field"])
        for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
    }
    assert refs == {
        ("left", "*"),
        ("left", "x"),
        ("right", "*"),
        ("right", "use"),
        ("right", "keep"),
    }


def test_strict_concat_sorts_only_use_needed_key_rows(validate_event: Any) -> None:
    left = pl.LazyFrame({"x": [None, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [3, 2, 1], "keep": [True, False, True]})
        .lineage.add_source(name="right")
        .filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal")
    x = pl.col("x")
    ordered = x.sort_by("k")
    distinct = frame.select(
        length=ordered.unique().len(),
        unique=ordered.n_unique(),
        approx=ordered.approx_n_unique(),
    )
    assert distinct.collect().row(0) == (2, 2, 2)
    for field in _validated_facet(distinct, validate_event)["fields"].values():
        assert {dep["name"] for dep in field["inputFields"]} == {"left"}

    sorted_frame = frame.sort("k")
    query = sorted_frame.select(count=x.null_count(), first=x.first(), get=x.get(0))
    assert query.collect().row(0) == (1, 2, 2)
    fields = _validated_facet(query, validate_event)["fields"]
    assert {(dep["name"], dep["field"]) for dep in fields["count"]["inputFields"]} == {
        ("left", "*"),
        ("left", "x"),
    }
    for field in ("first", "get"):
        assert {("right", "k"), ("right", "keep")} <= {
            (dep["name"], dep["field"]) for dep in fields[field]["inputFields"]
        }
    for query, expected in (
        (sorted_frame.select(x.shift(1)), [None, 2]),
        (sorted_frame.head(1).select(x.null_count()), [0]),
    ):
        assert query.collect()["x"].to_list() == expected
        assert {("right", "k"), ("right", "keep")} <= {
            (dep["name"], dep["field"])
            for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
        }


@pytest.mark.parametrize("include", [False, True])
@pytest.mark.parametrize("key_kind", ["filtered", "exploded"])
def test_strict_concat_sort_key_can_still_change_distinct_height(
    include: bool, key_kind: str, validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [1]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame(
            {
                "k": [2, 3],
                "keep": [True, False],
                "keep2": [include, True],
                "items": [[2] if include else [], [3]],
            }
        )
        .lineage.add_source(name="right")
        .filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal")
    key, control = (
        (pl.col("k").filter("keep2"), "keep2")
        if key_kind == "filtered"
        else (pl.col("items").explode(empty_as_null=False), "items")
    )
    expr = pl.col("x").sort_by(key)
    query = frame.select(
        length=expr.unique().len(), count=expr.n_unique(), approx=expr.approx_n_unique()
    )
    assert query.collect().row(0) == (int(include),) * 3
    for field in _validated_facet(query, validate_event)["fields"].values():
        refs = {(dep["name"], dep["field"]) for dep in field["inputFields"]}
        assert {("right", "keep"), ("right", control), ("left", "x")} <= refs


@pytest.mark.parametrize("keep", [False, True])
@pytest.mark.parametrize("extract", ["field", "unnest"])
@pytest.mark.parametrize("nesting", [0, 1, 3])
def test_struct_member_counts_rows_selected_by_sibling(
    keep: bool, extract: str, nesting: int, validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [None]}, schema={"x": pl.Int64}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1], "keep": [keep]}).lineage.add_source(name="right")
    frame = pl.concat([left, right], how="horizontal")
    sibling = pl.col("k").filter("keep")
    for _ in range(nesting):
        sibling = pl.struct(k=sibling).struct.field("k").cast(pl.Int64)
    struct = pl.struct("x", sibling.alias("y"))
    if extract == "field":
        frame = frame.select(struct.struct.field("x"))
    else:
        frame = frame.select(struct.alias("s")).unnest("s")
    query = frame.select(pl.col("x").null_count(), pl.len())
    assert query.collect().row(0) == (int(keep), int(keep))
    fields = _validated_facet(query, validate_event)["fields"]
    for name in ["x", "len"]:
        refs = {(dep["name"], dep["field"]) for dep in fields[name]["inputFields"]}
        assert ("right", "keep") in refs
        assert ("right", "k") not in refs
        if name == "x":
            assert ("left", "x") in refs


@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("how", ["horizontal", "horizontal_extend"])
def test_horizontal_concat_tracks_order_of_the_branches_it_pairs(
    descending: bool, how: Any, validate_event: Any
) -> None:
    left = (
        pl.LazyFrame({"x": [None, 2, 3], "l": [0, 1, 2]}).lineage.add_source(name="left").sort("l")
    )
    right = (
        pl.LazyFrame(
            {"key": [0, 0, 1], "k": [0, 1, 2], "use": [False, False, True], "y": [1, 2, 3]}
        )
        .lineage.add_source(name="right")
        .sort("k", descending=descending)
    )
    frame = pl.concat([left, right], how=how)
    x = pl.col("x")
    queries = (
        (frame.select(x.null_count().over("key")), [1, 0, 0] if descending else [1, 1, 0]),
        (frame.filter("use").select(x.null_count()), [1] if descending else [0]),
        (frame.select((x * pl.col("y")).sum()), [7] if descending else [13]),
        (frame.group_by("key").agg(x.null_count()).sort("key"), [0, 1] if descending else [1, 0]),
        (
            frame.select(pl.struct("x", "y")),
            [
                {"x": value, "y": weight}
                for value, weight in zip(
                    [None, 2, 3], [3, 2, 1] if descending else [1, 2, 3], strict=True
                )
            ],
        ),
    )
    for query, expected in queries:
        assert query.collect()["x"].to_list() == expected
        refs = {
            (dep["name"], dep["field"])
            for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
        }
        assert {("left", "l"), ("right", "k")} <= refs
    local = frame.select(x.null_count())
    assert {
        dep["field"]
        for dep in _validated_facet(local, validate_event)["fields"]["x"]["inputFields"]
    }.isdisjoint({"k", "l"})


@pytest.mark.parametrize("keep", [[True, True, False], [False, True, True]])
def test_frame_sort_uses_key_branch_for_positional_operations(
    keep: list[bool], validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [None, 2], "g": [0, 0]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [0, 2, 1], "keep": keep}).lineage.add_source(name="right").filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal").sort("k")
    x = pl.col("x")
    unique = frame.unique("g", keep="first").select(x.null_count())
    assert unique.collect().item() == int(keep[0])
    queries = [
        unique,
        frame.select((x * pl.Series([1, 2])).sum()),
        frame.select((x * pl.lit(pl.Series([1, 2]))).sum()),
        frame.select((x * pl.int_range(1, 3)).sum()),
        frame.with_row_index(offset=1).select((x * pl.col("index")).sum()),
    ]
    for query in queries:
        refs = {
            (dep["name"], dep["field"])
            for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
        }
        assert {("right", "k"), ("right", "keep")} <= refs
    for query in queries[1:]:
        assert query.collect().item() == (4 if keep[0] else 2)
    for keep_strategy in ["first", "last", "any"]:
        count = frame.unique("g", keep=keep_strategy).select(pl.len())
        assert count.collect().item() == 1
        assert ("right", "k") not in {
            (dep["name"], dep["field"])
            for dep in _validated_facet(count, validate_event)["fields"]["len"]["inputFields"]
        }
    scalar = frame.select((x * 2).sum(), v=(x * pl.lit(pl.Series([2]))).sum())
    for field in _validated_facet(scalar, validate_event)["fields"].values():
        assert {dep["name"] for dep in field["inputFields"]} == {"left"}


def test_permutation_invariant_reductions_omit_sort_keys(validate_event: Any) -> None:
    left = pl.LazyFrame({"x": [None, 2], "b": [None, True]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"k": [2, 1, 0], "keep": [True, False, True]})
        .lineage.add_source(name="right")
        .filter("keep")
    )
    frame = pl.concat([left, right], how="horizontal")
    x = pl.col("x").sort_by("k")
    b = pl.col("b").sort_by("k")
    names = (
        "null_count",
        "count",
        "sum",
        "min",
        "max",
        "mean",
        "median",
        "std",
        "var",
        "len",
        "has_nulls",
        "n_unique",
        "approx_n_unique",
        "product",
        "skew",
        "kurtosis",
        "entropy",
        "nan_min",
        "nan_max",
    )
    query = frame.select(
        *(getattr(x, name)().alias(name) for name in names),
        any=b.any(),
        all=b.all(),
        quantile=x.quantile(0.5),
        int_cast=x.cast(pl.Int64).sum(),
        float_cast=x.cast(pl.Float64).sum(),
        multiply=(x * 2).sum(),
        conditional=pl.when(pl.lit(True)).then(x.abs()).otherwise(0).sum(),
    )
    assert query.collect()["null_count"].item() == 1
    for name, field in _validated_facet(query, validate_event)["fields"].items():
        refs = {(dep["name"], dep["field"]) for dep in field["inputFields"]}
        if name in {
            "float_cast",
            "mean",
            "std",
            "var",
            "skew",
            "kurtosis",
            "entropy",
        }:
            assert ("right", "k") in refs
        else:
            assert {source for source, _ in refs} <= {"left"}

    query = frame.sort("k").select(
        size=pl.col("x").implode().list.len(), values=pl.col("x").implode()
    )
    assert query.collect().row(0) == (2, [2, None])
    fields = _validated_facet(query, validate_event)["fields"]
    assert {(dep["name"], dep["field"]) for dep in fields["size"]["inputFields"]} == {("left", "*")}
    assert ("right", "k") in {
        (dep["name"], dep["field"]) for dep in fields["values"]["inputFields"]
    }


@pytest.mark.parametrize("include", [False, True])
def test_order_invariant_sort_reduction_still_tracks_key_height(
    include: bool, validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [None]}, schema={"x": pl.Int64}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [2], "keep": [include]}).lineage.add_source(name="right")
    frame = pl.concat([left, right], how="horizontal")
    query = frame.select(pl.col("x").sort_by(pl.col("k").filter("keep")).null_count())
    assert query.collect().item() == int(include)
    refs = {
        (dep["name"], dep["field"])
        for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
    }
    assert {("left", "x"), ("right", "keep")} <= refs
    assert ("right", "k") not in refs


@pytest.mark.parametrize("reverse", [False, True])
def test_branch_alignment_survives_union_horizontal_extend_and_joins(
    reverse: bool, validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [1, 2]}).lineage.add_source(name="left")
    right = (
        pl.LazyFrame({"y": [2, 4], "k": [1, 2], "keep": [True, True]})
        .lineage.add_source(name="right")
        .filter("keep")
        .sort("k", descending=reverse)
    )
    frame = pl.concat([left, right], how="horizontal")
    union = pl.concat([frame, frame])
    extended = pl.concat([frame, pl.LazyFrame({"z": [0, 1]})], how="horizontal_extend")
    dot = (pl.col("x") * pl.col("y")).sum()
    x_sum = pl.col("x").sum()
    lookup = pl.LazyFrame({"y": [2]})
    cases = [
        (union.select(dot), 16 if reverse else 20),
        (extended.select(dot), 8 if reverse else 10),
        (frame.join(lookup, on="y", how="semi").select(x_sum), 2 if reverse else 1),
        (frame.join(lookup, on="y", how="anti").select(x_sum), 1 if reverse else 2),
        (frame.join(lookup, on="y", how="inner").select(x_sum), 2 if reverse else 1),
    ]
    for query, expected in cases:
        assert query.collect().item() == expected
        refs = {
            (dep["name"], dep["field"])
            for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
        }
        assert {("right", "k"), ("right", "keep")} <= refs
    for query in [union.select(x_sum), extended.select(x_sum)]:
        refs = {
            (dep["name"], dep["field"])
            for dep in _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
        }
        assert ("right", "k") not in refs


@pytest.mark.parametrize("reverse", [False, True])
def test_sorted_frame_position_anchors_and_join_window_list_order(
    reverse: bool, validate_event: Any
) -> None:
    left = pl.LazyFrame({"x": [1, 2], "g": [0, 0]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1, 2]}).lineage.add_source(name="right")
    frame = pl.concat([left, right], how="horizontal").sort("k", descending=reverse)
    x = pl.col("x")
    indexed = frame.with_row_index()
    weighted = frame.with_columns(w=pl.Series([1, 4]))
    ranged = frame.with_columns(w=pl.int_range(1, 3))
    masked = frame.with_columns(w=pl.Series([True, False]))
    items = x.over("g", mapping_strategy="join")
    explicitly_ordered = x.over("g", order_by="k", mapping_strategy="join")
    cases = [
        (weighted.select("w"), [1, 4], False),
        (weighted.select(pl.col("w").sum()), [5], False),
        (weighted.select((x * pl.col("w")).sum()), [6 if reverse else 9], True),
        (ranged.select("w"), [1, 2], False),
        (ranged.select(pl.col("w").sum()), [3], False),
        (ranged.select((x * pl.col("w")).sum()), [4 if reverse else 5], True),
        (frame.filter(pl.Series([True, False])).select(x.sum()), [2 if reverse else 1], True),
        (masked.filter("w").select(x.sum()), [2 if reverse else 1], True),
        (indexed.filter(pl.col("index") == 0).select(x.sum()), [2 if reverse else 1], True),
        (indexed.select("index"), [0, 1], False),
        (indexed.select((x * pl.col("index")).sum()), [1 if reverse else 2], True),
        (frame.select(items.list.first().sum()), [4 if reverse else 2], True),
        (frame.select(items.list.last().sum()), [2 if reverse else 4], True),
        (frame.select(items.list.get(0)), [2, 2] if reverse else [1, 1], True),
        (frame.select(items.list.head(1)), [[2], [2]] if reverse else [[1], [1]], True),
        (frame.select(items.list.tail(1)), [[1], [1]] if reverse else [[2], [2]], True),
        (frame.select(items.list.slice(0, 1)), [[2], [2]] if reverse else [[1], [1]], True),
        (frame.select(items.list.diff()), [[None, -1 if reverse else 1]] * 2, True),
        (frame.select(items.list.len()), [2, 2], False),
        (frame.select(items.list.len().null_count()), [0], False),
        (frame.select(explicitly_ordered.list.first()), [1, 1], True),
        (frame.select(explicitly_ordered.list.len()), [2, 2], False),
        (frame.unique("g", keep="first").select(pl.len()), [1], False),
    ]
    for query, expected, reads_order in cases:
        assert query.collect().to_series().to_list() == expected
        field = next(iter(_validated_facet(query, validate_event)["fields"].values()))
        refs = {(dep["name"], dep["field"]) for dep in field["inputFields"]}
        assert (("right", "k") in refs) == reads_order


@pytest.mark.parametrize("include", [False, True])
def test_wrapped_sorted_reductions_preserve_key_height(include: bool, validate_event: Any) -> None:
    left = pl.LazyFrame({"x": [2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [2], "keep": [include]}).lineage.add_source(name="right")
    frame = pl.concat([left, right], how="horizontal")
    x = pl.col("x").sort_by(pl.col("k").filter("keep"))
    query = frame.select(
        product=x.product(), quantile=x.quantile(0.5), cast=x.cast(pl.Float64).sum()
    )
    assert query.collect().row(0) == ((2, 2.0, 2.0) if include else (1, None, 0.0))
    for name, field in _validated_facet(query, validate_event)["fields"].items():
        refs = {(dep["name"], dep["field"]) for dep in field["inputFields"]}
        assert {("left", "x"), ("right", "keep")} <= refs
        assert (("right", "k") in refs) == (name == "cast")


def test_sorted_reduction_keeps_sort_key_when_pairing_two_columns(validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [1, 2], "y": [3, 4], "k": [2, 1]})
    query = frame.select((pl.col("x").sort_by("k") * pl.col("y")).sum())
    assert query.collect().item() == 10
    fields = _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
    assert {dep["field"] for dep in fields} == {"x", "y", "k"}


@pytest.mark.parametrize("keep", [[False, False], [True, False], [True, True]])
def test_scalar_struct_field_does_not_inherit_frame_height(keep: list[bool], validate_event: Any):
    left = pl.LazyFrame({"x": [1, 2]}).lineage.add_source(name="L")
    right = pl.LazyFrame({"keep": keep}).lineage.add_source(name="R")
    frame = pl.concat([left, right], how="horizontal").filter("keep")
    struct = pl.struct(v=pl.col("x").sum())
    for query in [frame.select(struct.struct.field("v")), frame.select(s=struct).unnest("s")]:
        count = query.select(pl.len())
        assert count.collect().item() == 1
        assert _validated_facet(count, validate_event)["fields"]["len"]["inputFields"] == []


@pytest.mark.parametrize("keys", [[1, 2], [2, 1]])
def test_order_epochs_for_union_filters_indices_and_window_lists(
    keys: list[int], validate_event: Any
) -> None:
    reverse = keys == [2, 1]
    x, i, j, w = (pl.col(name) for name in ("x", "i", "j", "w"))
    source = pl.LazyFrame({"x": [1, 2], "g": [0, 0], "k": keys}).lineage.add_source(name="A")
    frame = source.sort("k")
    b = pl.LazyFrame({"x": [10], "w": [1]}).lineage.add_source(name="B")
    union = pl.concat([frame.select(x, w=pl.Series([1, 4])), b])
    indexed = frame.with_row_index("i")
    mask = frame.filter(pl.Series([True, False]))
    items = x.over("g", mapping_strategy="join")
    explicit = x.over("g", order_by="k", mapping_strategy="join")
    cases = [
        (union.select((x * w).sum()), [16 if reverse else 19], {"A.k", "A.x", "B.w", "B.x"}),
        (
            union.filter(w == 1).select(x.sum()),
            [12 if reverse else 11],
            {"A.k", "A.x", "B.w", "B.x"},
        ),
        (
            union.select(x.sum().over("w")),
            [12, 1, 12] if reverse else [11, 2, 11],
            {"A.k", "A.x", "B.w", "B.x"},
        ),
        (union.select(x.sum()), [13], {"A.x", "B.x"}),
        (union.select(w.sum()), [6], {"B.w"}),
        (indexed.filter(x == 1).select(i.sum()), [int(reverse)], {"A.*", "A.k", "A.x"}),
        (
            source.with_row_index("i").sort("k").with_row_index("j").select((i * j).sum()),
            [int(not reverse)],
            {"A.*", "A.k"},
        ),
        (mask.select(pl.len()), [1], {"A.*"}),
        (mask.select(x.sum()), [2 if reverse else 1], {"A.k", "A.x"}),
        (indexed.unique("i", keep="first").select(pl.len()), [2], {"A.*"}),
        (indexed.select(i.n_unique()), [2], {"A.*"}),
        (frame.select(items.list.sum()), [3, 3], {"A.*", "A.g", "A.x"}),
        (frame.select(explicit.list.sum()), [3, 3], {"A.*", "A.g", "A.x"}),
        (
            frame.with_columns(items=items).select(pl.col("items").list.sum()),
            [3, 3],
            {"A.*", "A.g", "A.x"},
        ),
        (frame.select(items.list.first()), [2 if reverse else 1] * 2, {"A.*", "A.g", "A.k", "A.x"}),
    ]
    for query, values, expected in cases:
        result = query.collect().to_series()
        assert result.to_list() == values
        field = _validated_facet(query, validate_event)["fields"][result.name]
        assert {f"{dep['name']}.{dep['field']}" for dep in field["inputFields"]} == expected


@pytest.mark.parametrize(
    "how, count", [("semi", 1), ("anti", 1), ("inner", 1), ("left", 2), ("right", 2), ("full", 3)]
)
def test_lookup_order_in_join_height(how: Any, count: int, validate_event: Any) -> None:
    left = pl.LazyFrame({"y": [1, 2]}).lineage.add_source(name="P")
    lookup = pl.LazyFrame({"y": [1, 3], "k": [2, 1]}).lineage.add_source(name="R").sort("k")
    other = pl.LazyFrame({"z": [8, 9]}).lineage.add_source(name="D")
    right = pl.concat([other, lookup], how="horizontal")
    query = left.join(right, on="y", how=how).select(pl.len())
    assert query.collect().item() == count
    deps = _validated_facet(query, validate_event)["fields"]["len"]["inputFields"]
    expected = {"D.*", "P.*", "P.y", "R.*", "R.y"}
    if how not in ("semi", "anti"):
        expected.add("R.k")
    assert {f"{dep['name']}.{dep['field']}" for dep in deps} == expected


@pytest.mark.parametrize("keys", [[1, 2], [2, 1]])
def test_sorted_column_multiset_survives_materialization_and_struct_fields(
    keys: list[int], validate_event: Any
) -> None:
    reverse = keys == [2, 1]
    frame = pl.LazyFrame({"x": [10, 20], "y": [3, 4], "k": keys}).lineage.add_source(name="A")
    sorted_x = pl.col("x").sort_by("k")
    struct = pl.struct(a=sorted_x, b=pl.col("y"))
    a, y = pl.col("a"), pl.col("y")
    materialized = frame.with_columns(a=sorted_x)
    cases = [
        (frame.select(struct.struct.field("a").sum()), [30], {"x"}),
        (frame.with_columns(s=struct).unnest("s").select(a.sum()), [30], {"x"}),
        (materialized.select(a.sum()), [30], {"x"}),
        (materialized.select(a.cast(pl.Int64).sum()), [30], {"x"}),
        (materialized.select(a.cast(pl.Float64).sum()), [30.0], {"k", "x"}),
        (materialized.select((a * y).sum()), [100 if reverse else 110], {"k", "x", "y"}),
        (materialized.filter(a > 10).select(y.sum()), [3 if reverse else 4], {"k", "x", "y"}),
        (materialized.select(a.over("y")), [20, 10] if reverse else [10, 20], {"k", "x", "y"}),
        (materialized.select(a.first()), [20 if reverse else 10], {"k", "x"}),
        (materialized.select(a.get(0)), [20 if reverse else 10], {"k", "x"}),
        (materialized.select(a.cum_sum()), [20 if reverse else 10, 30], {"k", "x"}),
        (materialized.select(a.null_count()), [0], {"*", "x"}),
    ]
    for query, values, expected in cases:
        result = query.collect().to_series()
        assert result.to_list() == values
        field = _validated_facet(query, validate_event)["fields"][result.name]
        assert {dep["field"] for dep in field["inputFields"]} == expected


@pytest.mark.parametrize("materialized", [False, True])
def test_window_list_element_order_is_separate_from_content(
    materialized: bool, validate_event: Any
) -> None:
    source = pl.LazyFrame({"x": [1, 2, 1], "g": [0, 0, 0], "k": [2, 1, 3]})
    frame = source.lineage.add_source(name="A").sort("k")
    items = pl.col("x").over("g", mapping_strategy="join")
    if materialized:
        frame = frame.with_columns(items=items)
        items = pl.col("items")
    cases = [
        (items.list.sum(), 4, False),
        (items.list.min(), 1, False),
        (items.list.max(), 2, False),
        (items.list.mean(), 4 / 3, True),
        (items.list.median(), 1, False),
        (items.list.std(), pytest.approx(1 / 3**0.5), True),
        (items.list.var(), pytest.approx(1 / 3), True),
        (items.list.count_matches(1), 2, False),
        (items.list.n_unique(), 2, False),
        (items.list.eval(pl.element().null_count()), [0], False),
        (items.list.sort(), [1, 1, 2], False),
        (items.list.unique().list.sort(), [1, 2], False),
        (items.list.first(), 2, True),
        (items.list.unique(maintain_order=True), [2, 1], True),
        (items.list.reverse(), [1, 1, 2], True),
        (items.list.shift(1), [None, 2, 1], True),
        (items.list.eval(pl.element().cum_sum()), [2, 3, 4], True),
        (items.list.reverse().list.sum(), 4, False),
    ]
    for expr, expected_value, uses_order in cases:
        query = frame.select(out=expr)
        assert query.collect()["out"].to_list() == [expected_value] * 3
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert {d["field"] for d in deps} == {"*", "g", "x"} | ({"k"} if uses_order else set())

    ordered_body = pl.col("x").cum_sum().over("g", order_by="k", mapping_strategy="join")
    query = source.select(out=ordered_body.list.sum())
    assert query.collect()["out"].to_list() == [9, 9, 9]
    deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
    assert {d["field"] for d in deps} == {"*", "g", "k", "x"}


@pytest.mark.parametrize("reverse", [False, True])
def test_join_and_sort_preserve_column_alignment(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    frame = pl.LazyFrame({"x": [1, 2], "y": [3, 4], "k": keys}).lineage.add_source(name="R")
    lookup = pl.LazyFrame({"x": [1], "w": [1]}).lineage.add_source(name="P")
    x, y, a, w, i = (pl.col(name) for name in ("x", "y", "a", "w", "i"))
    sorted_frame = frame.sort("k")
    weighted = sorted_frame.with_columns(w=pl.Series([1, 4]))
    sorted_x = x.sort_by("k", maintain_order=True)
    cases = [
        (
            weighted.join(lookup, how="cross").select((x * w).sum()),
            [6 if reverse else 9],
            {"P.*", "R.k", "R.x"},
        ),
        (
            frame.with_columns(a=sorted_x).join(lookup, how="cross").select((a * y).sum()),
            [10 if reverse else 11],
            {"P.*", "R.k", "R.x", "R.y"},
        ),
        (
            sorted_frame.with_row_index("i").sort("y").select(i.first()),
            [int(reverse)],
            {"R.*", "R.k", "R.y"},
        ),
        (weighted.sort("y").select(w.first()), [4 if reverse else 1], {"R.k", "R.y"}),
        (
            sorted_frame.with_row_index("i")
            .sort("y")
            .with_row_index("j")
            .select((i * pl.col("j")).sum()),
            [int(not reverse)],
            {"R.*", "R.k", "R.y"},
        ),
    ]
    for how in ("semi", "anti"):
        count = int(reverse == (how == "anti"))
        cases.extend(
            [
                (
                    lookup.join(weighted, on=["x", "w"], how=how).select(pl.len()),
                    [count],
                    {"P.*", "P.w", "P.x", "R.*", "R.k", "R.x"},
                ),
                (
                    lookup.join(weighted, on="x", how=how).select(pl.len()),
                    [int(how == "semi")],
                    {"P.*", "P.x", "R.*", "R.x"},
                ),
            ]
        )
    for query, values, expected in cases:
        result = query.collect().to_series()
        assert result.to_list() == values
        field = _validated_facet(query, validate_event)["fields"][result.name]
        assert {f"{dep['name']}.{dep['field']}" for dep in field["inputFields"]} == expected


@pytest.mark.parametrize("reverse", [False, True])
def test_stable_sort_by_shares_only_identical_permutations(
    reverse: bool, validate_event: Any
) -> None:
    keys = [2, 1] if reverse else [1, 2]
    frame = pl.LazyFrame({"x": [1, 2], "y": [3, 4], "k": keys}).lineage.add_source(name="R")
    x, y, a, b = (pl.col(name) for name in ("x", "y", "a", "b"))
    sorted_x = x.sort_by("k", maintain_order=True)
    for sorted_y, dot, expects_key in [
        (y.sort_by("k", maintain_order=True), 11, False),
        (y.sort_by("k", maintain_order=True, descending=True), 10, True),
        (y.sort_by("k", maintain_order=True, nulls_last=True), 11, True),
        (y.sort_by("k"), 11, True),
    ]:
        query = frame.with_columns(a=sorted_x, b=sorted_y).select(dot=(a * b).sum())
        assert query.collect().item() == dot
        refs = _validated_facet(query, validate_event)["fields"]["dot"]["inputFields"]
        assert {dep["field"] for dep in refs} == ({"k"} if expects_key else set()) | {"x", "y"}
    for lhs, rhs, expects_key in [
        (x.sort_by("k"), y.sort_by("k"), True),
        (
            x.sort_by(pl.col("k") + 1, maintain_order=True),
            y.sort_by(pl.col("k") + 1, maintain_order=True),
            False,
        ),
    ]:
        query = frame.select(dot=(lhs * rhs).sum())
        assert query.collect().item() == 11
        refs = _validated_facet(query, validate_event)["fields"]["dot"]["inputFields"]
        assert {dep["field"] for dep in refs} == ({"k"} if expects_key else set()) | {"x", "y"}
    query = frame.with_columns(a=sorted_x).select(first=a.first(), dot=(a * y).sum())
    assert query.collect().row(0) == ((2, 10) if reverse else (1, 11))
    facet = _validated_facet(query, validate_event)["fields"]
    assert {d["field"] for d in facet["first"]["inputFields"]} == {"k", "x"}
    assert {d["field"] for d in facet["dot"]["inputFields"]} == {"k", "x", "y"}


@pytest.mark.parametrize("reverse", [False, True])
def test_nested_lists_and_aligned_window_order(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    left = pl.LazyFrame({"x": [1, 2], "g": [0, 0]}).lineage.add_source(name="A")
    right = pl.LazyFrame({"w": [1, 2], "s": keys}).lineage.add_source(name="B").sort("s")
    x = pl.col("x")
    query = pl.concat([left, right], how="horizontal").select(x.sort().over("g", order_by="w"))
    assert query.collect()["x"].to_list() == ([2, 1] if reverse else [1, 2])
    deps = _validated_facet(query, validate_event)["fields"]["x"]["inputFields"]
    assert {f"{d['name']}.{d['field']}" for d in deps} == {"A.g", "A.x", "B.s", "B.w"}

    frame = left.with_columns(k=pl.Series(keys)).lineage.add_source(name="R")
    inner = x.over("g", order_by="k", mapping_strategy="join")
    frame = frame.with_columns(items=inner)
    items = pl.col("items")
    outer = items.over("g", mapping_strategy="join")
    for expr, values, uses_key in [
        (outer.list.first().list.first(), [2 if reverse else 1] * 2, True),
        (outer.list.len(), [2, 2], False),
        (outer.list.first().list.len(), [2, 2], False),
        (items.implode().list.first().list.first(), [2 if reverse else 1], True),
        (pl.concat_list(items, items).list.sum(), [6, 6], False),
    ]:
        query = frame.select(out=expr)
        assert query.collect()["out"].to_list() == values
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert ("k" in {d["field"] for d in deps}) == uses_key


@pytest.mark.parametrize("use_eval", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_recovered_list_reverse_preserves_window_mapping(
    use_eval: bool, reverse: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame(
        {"xs": [[1, 2, 3, 4] if reverse else [1, 2, 3], [4]], "g": [0, int(reverse)], "k": [2, 1]}
    ).lineage.add_source(name="L")
    xs = pl.col("xs")

    def reverse_list(expr: pl.Expr) -> pl.Expr:
        return expr.list.eval(pl.element().reverse()) if use_eval else expr.list.reverse()

    exploded = xs.first().over("g", order_by="k", mapping_strategy="explode")
    count = frame.select(reverse_list(exploded)).select(pl.len())
    assert count.collect().item() == 1 + int(reverse)
    deps = _validated_facet(count, validate_event)["fields"]["len"]["inputFields"]
    assert {d["field"] for d in deps} == {"*", "g"}

    default = frame.select(reverse_list(xs.over("g")).list.len())
    assert default.collect()["xs"].to_list() == [3 + int(reverse), 1]
    deps = _validated_facet(default, validate_event)["fields"]["xs"]["inputFields"]
    assert {"g", "xs"} <= {d["field"] for d in deps}


@pytest.mark.parametrize("reverse", [False, True])
def test_round19_stable_sort_alignment(reverse: bool, validate_event: Any) -> None:
    frame = pl.LazyFrame({"x": [1, 2], "y": [3, 4], "k": [2, 1] if reverse else [1, 2]})
    frame = frame.lineage.add_source(name="R")
    lookup = pl.LazyFrame({"x": [1], "y": [3]}).lineage.add_source(name="P")
    x, y, k, a, b = (pl.col(name) for name in ("x", "y", "k", "a", "b"))
    sx, sy = (col.sort_by(k, maintain_order=True) for col in (x, y))
    key = k.cast(pl.Float64)
    rounded = (key / 100).round(0)
    precise = (key / 100).round(2)
    cases = [
        (frame.with_columns(a=sx).with_columns(b=sy).select(out=(a * b).sum()), 11, {"R.x", "R.y"}),
        (frame.select(y, k, a=sx).select(a, b=sy).select(out=(a * b).sum()), 11, {"R.x", "R.y"}),
        (
            frame.with_columns(a=sx)
            .with_columns(k=-k)
            .with_columns(b=sy)
            .select(out=(a * b).sum()),
            10,
            {"R.k", "R.x", "R.y"},
        ),
        (
            frame.select(
                out=(
                    x.sort_by(precise, maintain_order=True)
                    * y.sort_by(precise, maintain_order=True)
                ).sum()
            ),
            11,
            {"R.x", "R.y"},
        ),
        (
            frame.select(
                out=(
                    x.sort_by(rounded, maintain_order=True)
                    * y.sort_by(precise, maintain_order=True)
                ).sum()
            ),
            10 if reverse else 11,
            {"R.k", "R.x", "R.y"},
        ),
        (
            frame.select(
                out=(
                    x.sort_by(key, maintain_order=True) * y.sort_by(key, maintain_order=True)
                ).sum()
            ),
            11,
            {"R.x", "R.y"},
        ),
    ]
    for how in ("semi", "anti"):
        query = lookup.join(frame.with_columns(x=sx, y=sy), on=["x", "y"], how=how)
        cases.append(
            (
                query.select(out=pl.len()),
                int(how == "semi"),
                {"P.*", "P.x", "P.y", "R.*", "R.x", "R.y"},
            )
        )
    for query, result, expected in cases:
        assert query.collect().item() == result
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert {f"{d['name']}.{d['field']}" for d in deps} == expected


@pytest.mark.parametrize("reverse", [False, True])
def test_cartesian_join_keeps_side_specific_alignment(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    frame = pl.LazyFrame({"x": [1, 2], "y": [3, 4], "k": keys}).lineage.add_source(name="R")
    other = pl.LazyFrame({"z": [3, 4]}).lineage.add_source(name="P")
    one = pl.LazyFrame({"z": [7]}).lineage.add_source(name="P")
    lookup = pl.LazyFrame({"x": [1, 2]}).lineage.add_source(name="P")
    x, y, a, z, i = (pl.col(name) for name in ("x", "y", "a", "z", "i"))
    ordered = frame.with_columns(a=x.sort_by("k", maintain_order=True))
    crossed = ordered.join(other, how="cross")
    cases = [
        (crossed.select(out=(a * z).sum()), 21, {"R.x", "P.z"}),
        (crossed.select(out=(a * y).sum()), 20 if reverse else 22, {"R.x", "R.y", "R.k", "P.*"}),
        (
            ordered.filter(y == 3).join(one, how="cross").select(out=a.sum()),
            2 if reverse else 1,
            {"R.x", "R.y", "R.k", "P.*"},
        ),
        (
            frame.sort("k")
            .join(one, how="cross", maintain_order="left")
            .with_row_index("i")
            .select(out=(x * i).sum()),
            1 if reverse else 2,
            {"R.x", "R.k", "P.*"},
        ),
        (
            lookup.join(
                frame.sort("k"), on="x", how="left", validate="m:1", maintain_order="right"
            ).select(out=x.first()),
            2 if reverse else 1,
            {"P.x", "R.k", "R.x"},
        ),
    ]
    for query, result, expected in cases:
        assert query.collect().item() == result
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert {f"{d['name']}.{d['field']}" for d in deps} == expected

    sliced = ordered.join(other, how="cross", maintain_order="left").slice(0, 1)
    query = sliced.select(out=(a * z).sum())
    assert query.collect().item() == (6 if reverse else 3)
    deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
    assert {f"{d['name']}.{d['field']}" for d in deps} == {"R.x", "R.k", "P.z"}


@pytest.mark.parametrize("reverse", [False, True])
def test_nested_list_comparisons_consume_inner_order(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    frame = pl.LazyFrame({"x": [1, 2], "g": [0, 0], "k": keys}).lineage.add_source(name="R")
    frame = frame.with_columns(w=pl.col("x").over("g", order_by="k", mapping_strategy="join"))
    inner = pl.col("w")
    outer = inner.over("g", mapping_strategy="join")
    for expr, result, uses_key in [
        (outer.list.sort().list.first().list.first(), 2 if reverse else 1, True),
        (outer.list.count_matches(pl.lit([1, 2])), 0 if reverse else 2, True),
        (inner.list.sort().list.first(), 1, False),
        (inner.list.count_matches(1), 1, False),
    ]:
        query = frame.select(out=expr)
        assert query.collect()["out"].to_list() == [result] * 2
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert {d["field"] for d in deps} == {"*", "g", "x"} | ({"k"} if uses_key else set())


@pytest.mark.parametrize("mapping", ["group_to_rows", "explode"])
@pytest.mark.parametrize("use_eval", [False, True])
@pytest.mark.parametrize("present", [False, True])
def test_windowed_list_reverse_keeps_outer_nulls(
    mapping: Any, use_eval: bool, present: bool, validate_event: Any
) -> None:
    frame = pl.LazyFrame({"xs": [[3] if present else None, [4]], "g": [0, 0]})
    frame = frame.lineage.add_source(name="L")
    items = pl.col("xs").over("g", mapping_strategy=mapping)
    items = items.list.eval(pl.element().reverse()) if use_eval else items.list.reverse()
    query = frame.select(v=items).select(out=pl.col("v").null_count())
    assert query.collect().item() == int(not present)
    deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
    assert "xs" in {d["field"] for d in deps}
    assert json.loads(query.lineage.to_json())["fields"]["out"]["confidence"] == "inferred"


@pytest.mark.parametrize("reverse", [False, True])
def test_window_order_key_follows_horizontal_branch(reverse: bool, validate_event: Any) -> None:
    left = pl.LazyFrame({"x": [1, 2], "g": [0, 0]}).lineage.add_source(name="A")
    right = pl.LazyFrame({"w": [1, 2], "s": [2, 1] if reverse else [1, 2]})
    frame = pl.concat([left, right.lineage.add_source(name="B").sort("s")], how="horizontal")
    x = pl.col("x")
    for query, result in [
        (frame.select(out=x.first().over("g", order_by="w")), [2 if reverse else 1] * 2),
        (
            frame.select(out=x.over("g", order_by="w", mapping_strategy="explode")),
            [2, 1] if reverse else [1, 2],
        ),
        (
            frame.select(out=x.over("g", order_by="w", mapping_strategy="join").list.first()),
            [2 if reverse else 1] * 2,
        ),
    ]:
        assert query.collect()["out"].to_list() == result
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert {"A.x", "A.g", "B.w", "B.s"} <= {f"{d['name']}.{d['field']}" for d in deps}
    count = frame.select(x.unique().over("g", order_by="w", mapping_strategy="explode")).select(
        out=pl.len()
    )
    assert count.collect().item() == 2
    deps = _validated_facet(count, validate_event)["fields"]["out"]["inputFields"]
    assert {"B.s", "B.w"}.isdisjoint(f"{d['name']}.{d['field']}" for d in deps)


def _round20_source(name: str, **columns: Any) -> pl.LazyFrame:
    return pl.LazyFrame(columns).lineage.add_source(name=name)


def _round20_refs(query: pl.LazyFrame, validate_event: Any) -> set[str]:
    deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
    return {f"{dep['name']}.{dep['field']}" for dep in deps}


@pytest.mark.parametrize("reverse", [False, True])
def test_stable_sort_keys_require_complete_identity(reverse: bool, validate_event: Any) -> None:
    x, y, k, a, b = map(pl.col, ("x", "y", "k", "a", "b"))
    frame = _round20_source("R", x=[1, 2], y=[3, 4], k=["128" if reverse else "2", "1"])
    small = k.str.to_integer(dtype=pl.Int8, strict=False)
    large = k.str.to_integer(dtype=pl.Int64, strict=False)
    query = frame.select(
        a=x.sort_by(small, maintain_order=True), b=y.sort_by(large, maintain_order=True)
    ).select(out=(a * b).sum())
    assert query.collect().item() == (10 if reverse else 11)
    assert _round20_refs(query, validate_event) == {"R.x", "R.y", "R.k"}

    for key in (small, large, k.str.strip_chars()):
        query = frame.select(
            a=x.sort_by(key, maintain_order=True), b=y.sort_by(key, maintain_order=True)
        ).select(out=(a * b).sum())
        assert query.collect().item() == 11
        assert _round20_refs(query, validate_event) == {"R.x", "R.y"}

    keys = [2, 1] if reverse else [1, 2]
    frame = _round20_source("R", x=[1, 2], y=[3, 4], k=keys, g=[0, 0])
    first = frame.with_columns(a=x.sort_by(k, maintain_order=True))
    for boundary, key in [
        (first.cache(), k),
        (first.set_sorted("g"), k),
        (first.with_columns(k.set_sorted()), k),
        (first.with_columns(kk=k), pl.col("kk")),
        (first, k.alias("kk")),
    ]:
        query = boundary.with_columns(b=y.sort_by(key, maintain_order=True)).select(
            out=(a * b).sum()
        )
        assert query.collect().item() == 11
        assert _round20_refs(query, validate_event) == {"R.x", "R.y"}


@pytest.mark.parametrize("reverse", [False, True])
def test_cross_join_positions_and_pair_filters(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    left = _round20_source("L", x=[1, 2], y=[3, 4], k=keys)
    left = left.with_columns(a=pl.col("x").sort_by("k", maintain_order=True))
    crossed = left.join(_round20_source("R", z=[1, 3]), how="cross", maintain_order="left_right")
    a, w, y, z = map(pl.col, ("a", "w", "y", "z"))
    for weight, result in [(z.cum_sum(), 23 if reverse else 31), (z.shift(1), 6 if reverse else 9)]:
        query = crossed.with_columns(w=weight).select(out=(a * w).sum())
        assert query.collect().item() == result
        assert _round20_refs(query, validate_event) == {"L.*", "L.x", "L.k", "R.z"}

    query = (
        crossed.with_columns(w=z.cum_sum())
        .with_columns(v=w + z)
        .select(out=(a * pl.col("v")).sum())
    )
    assert query.collect().item() == (35 if reverse else 43)
    assert _round20_refs(query, validate_event) == {"L.*", "L.x", "L.k", "R.z"}

    left = _round20_source("L", x=[1, 2], k=keys).sort("k")
    ordered_cross = left.join(
        _round20_source("R", z=[1, 3]), how="cross", maintain_order="left_right"
    )
    query = ordered_cross.select(out=(pl.col("x") * z.cum_sum()).sum())
    assert query.collect().item() == (23 if reverse else 31)
    assert _round20_refs(query, validate_event) == {"L.*", "L.x", "L.k", "R.z"}

    query = crossed.filter(a == z).select(out=y.sum())
    assert query.collect().item() == (4 if reverse else 3)
    assert _round20_refs(query, validate_event) == {"L.x", "L.y", "L.k", "R.*", "R.z"}


@pytest.mark.parametrize("reverse", [False, True])
def test_join_first_follows_match_keys_and_own_cartesian_side(
    reverse: bool, validate_event: Any
) -> None:
    keys = [2, 1] if reverse else [1, 2]
    left = _round20_source("L", x=[1, 2], y=[10, 20])
    right = _round20_source("R", x=keys)
    for order in ("right", "right_left", "left_right"):
        joined = left.join(right, on="x", how="left", validate="m:1", maintain_order=order)
        query = joined.select(out=pl.col("y").first())
        assert query.collect().item() == (20 if reverse and order != "left_right" else 10)
        expected = {"L.y"} if order == "left_right" else {"L.x", "L.y", "R.x"}
        assert _round20_refs(query, validate_event) == expected

    left = _round20_source("L", x=[1, 2], s=[1, 2]).sort("s")
    right = _round20_source("R", y=[7, 8], k=keys).sort("k")
    query = left.join(right, how="cross", maintain_order="left_right").select(
        out=pl.col("x").first()
    )
    assert query.collect().item() == 1
    assert _round20_refs(query, validate_event) == {"L.s", "L.x", "R.*"}


@pytest.mark.parametrize("reverse", [False, True])
def test_nested_list_unique_lengths_observe_inner_order(reverse: bool, validate_event: Any) -> None:
    keys = [1, 2, 2, 1] if reverse else [1, 2, 1, 2]
    frame = _round20_source("R", x=[1, 2, 1, 2], g=[0, 0, 1, 1], k=keys)
    nested = frame.with_columns(
        w=pl.col("x").over("g", order_by="k", mapping_strategy="join")
    ).select(bags=pl.col("w").implode())
    bags = pl.col("bags")
    for expr in [bags.list.unique().list.len(), bags.list.unique(maintain_order=True).list.len()]:
        query = nested.select(out=expr)
        assert query.collect().item() == (2 if reverse else 1)
        assert _round20_refs(query, validate_event) == {"R.*", "R.g", "R.x", "R.k"}

    query = nested.select(out=bags.list.n_unique())
    assert query.collect().item() == (2 if reverse else 1)
    assert _round20_refs(query, validate_event) == {"R.*", "R.g", "R.x", "R.k"}

    query = nested.select(out=bags.list.count_matches(pl.lit([1, 2])))
    assert query.collect().item() == (2 if reverse else 4)
    assert _round20_refs(query, validate_event) == {"R.*", "R.g", "R.x", "R.k"}


@pytest.mark.parametrize("reverse", [False, True])
def test_list_reverse_preserves_selected_outer_nulls(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    frame = _round20_source("R", xs=[None, [7]], k=keys).sort("k")
    xs = pl.col("xs")
    for selection, result, counts_rows in [
        (xs.first(), [not reverse], True),
        (xs.last(), [reverse], True),
        (xs.get(0), [not reverse], True),
        (xs.gather(0), [not reverse], False),
        (xs.shift(1), [True, not reverse], False),
        (xs.slice(0, 1), [not reverse], False),
        (xs.gather_every(2), [not reverse], False),
    ]:
        query = frame.select(out=selection.list.reverse().is_null())
        assert query.collect()["out"].to_list() == result
        assert _round20_refs(query, validate_event) == {"R.xs", "R.k"} | (
            {"R.*"} if counts_rows else set()
        )

    frame = pl.concat(
        [
            _round20_source("A", xs=[None, [9]], g=[0, 0]),
            _round20_source("B", w=[1, 2], s=keys).sort("s"),
        ],
        how="horizontal",
    )
    first = pl.col("xs").first().over("g", order_by="w")
    query = frame.select(v=first.list.reverse()).select(out=pl.col("v").null_count())
    assert query.collect().item() == (0 if reverse else 2)
    assert _round20_refs(query, validate_event) == {"A.g", "A.xs", "B.*", "B.w", "B.s"}

    get = pl.col("xs").get(0).over("g", order_by="w")
    query = frame.select(v=get.list.reverse()).select(out=pl.col("v").null_count())
    assert query.collect().item() == (0 if reverse else 2)
    assert {"A.g", "A.xs", "B.w", "B.s"} <= _round20_refs(query, validate_event)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("operation", ["window", "group_by", "distinct"])
def test_composite_key_cardinality_tracks_horizontal_alignment(
    reverse: bool, operation: str, validate_event: Any
) -> None:
    keys = [0, 2, 1, 3] if reverse else [0, 1, 2, 3]
    left = _round20_source("A", g=[0, 0, 1, 1])
    right = _round20_source("B", h=[0, 0, 1, 1], s=keys).sort("s")
    frame = pl.concat([left, right], how="horizontal")
    for columns in [["g"], ["g", "h"]]:
        if operation == "window":
            groups = frame.select(pl.len().over(columns, order_by="g", mapping_strategy="explode"))
        elif operation == "group_by":
            groups = frame.group_by(columns).agg(pl.len())
        else:
            groups = frame.unique(subset=columns)
        query = groups.select(out=pl.len())
        assert query.collect().item() == (4 if reverse and len(columns) == 2 else 2)
        refs = _round20_refs(query, validate_event)
        assert "A.g" in refs
        assert ("B.h" in refs) == (len(columns) == 2)
        assert ("B.s" in refs) == (len(columns) == 2)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "key_kind", ["abs", "log1p", "ternary", "fill_null", "fill_with_zero", "clip", "round"]
)
def test_shared_stable_sort_expression(reverse: bool, key_kind: str, validate_event: Any) -> None:
    frame = _round20_source("A", x=[1, 2], y=[3, 4], k=[2, 1] if reverse else [1, 2])
    k = pl.col("k")
    key = {
        "abs": k.abs(),
        "log1p": k.log1p(),
        "ternary": pl.when(k > 1).then(0).otherwise(1),
        "fill_null": k.fill_null(0),
        "fill_with_zero": k.fill_null(strategy="zero"),
        "clip": k.clip(0, 5),
        "round": k.round(1),
    }[key_kind]
    query = frame.select(
        a=pl.col("x").sort_by(key, maintain_order=True),
        b=pl.col("y").sort_by(key, maintain_order=True),
    ).select(out=(pl.col("a") * pl.col("b")).sum())
    assert query.collect().item() == 11
    assert _round20_refs(query, validate_event) == {"A.x", "A.y"}


@pytest.mark.parametrize(
    "key_kind", ["clip", "round", "cum_sum", "shift", "diff", "rank", "shuffle"]
)
def test_stable_sort_does_not_equate_distinct_or_row_order_keys(
    key_kind: str, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[1, 2], y=[3, 4], k=[9.02, 6.01])
    x, y, k, a, b = map(pl.col, ("x", "y", "k", "a", "b"))
    first, second = {
        "clip": (k.clip(0, 5), k.clip(0, 10)),
        "round": (k.round(1), k.round(2)),
    }.get(key_kind, (None, None))
    if first is None:
        first = getattr(k, key_kind)()
        second = getattr(k, key_kind)()
    query = frame.select(
        a=x.sort_by(first, maintain_order=True), b=y.sort_by(second, maintain_order=True)
    ).select(out=(a * b).sum())
    if key_kind == "clip":
        assert query.collect().item() == 10
    assert _round20_refs(query, validate_event) == {"A.k", "A.x", "A.y"}


@pytest.mark.parametrize("remove_first", [False, True])
@pytest.mark.parametrize("order", ["right", "right_left"])
def test_left_join_order_observes_right_filter(
    remove_first: bool, order: Any, validate_event: Any
) -> None:
    left = _round20_source("L", x=[1, 2], y=[10, 20])
    right = _round20_source("R", x=[1, 2], keep=[not remove_first, True]).filter("keep")
    query = left.join(right, on="x", how="left", validate="m:1", maintain_order=order).select(
        out=pl.col("y").first()
    )
    assert query.collect().item() == (20 if remove_first else 10)
    assert _round20_refs(query, validate_event) == {"L.x", "L.y", "R.x", "R.keep"}


@pytest.mark.parametrize("validation", ["m:1", "1:1"])
def test_left_join_order_skips_unique_secondary_side(validation: Any, validate_event: Any) -> None:
    left = _round20_source("L", x=[1, 2], y=[10, 20])
    right = _round20_source("R", x=[1, 2], k=[2, 1]).sort("k")
    query = left.join(
        right, on="x", how="left", validate=validation, maintain_order="left_right"
    ).select(out=pl.col("y").first())
    assert query.collect().item() == 10
    assert _round20_refs(query, validate_event) == {"L.y"}


@pytest.mark.parametrize("reverse", [False, True])
def test_cross_join_order_after_left_filter(reverse: bool, validate_event: Any) -> None:
    left = _round20_source("L", x=[1, 2, 3], y=[10, 20, 30], lk=[3, 2, 1]).sort("lk")
    right = _round20_source("R", z=[7, 8], rk=[2, 1] if reverse else [1, 2]).sort("rk")
    joined = left.join(right, how="cross", maintain_order="left_right").filter(pl.col("x") < 3)
    left_first = joined.select(out=pl.col("y").first())
    assert left_first.collect().item() == 20
    assert _round20_refs(left_first, validate_event) == {"L.lk", "L.x", "L.y", "R.*"}
    endpoints = [
        (pl.col("z").first(), 8 if reverse else 7),
        (pl.col("z").last(), 7 if reverse else 8),
    ]
    for expression, expected in endpoints:
        query = joined.select(out=expression)
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == {"L.x", "L.*", "R.rk", "R.z"}


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("consumes", ["first", "last", "length"])
def test_list_set_union_tracks_both_operand_orders(
    reverse: bool, consumes: str, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[1, 2], k=[2, 1] if reverse else [1, 2])
    bag = pl.col("x").sort_by("k", maintain_order=True).implode()
    extra = pl.lit([3])
    if consumes == "first":
        out, expected = bag.list.set_union(extra).list.first(), 2 if reverse else 1
    elif consumes == "last":
        out, expected = extra.list.set_union(bag).list.last(), 1 if reverse else 2
    else:
        out, expected = bag.list.set_union(extra).list.len(), 3
    query = frame.select(out=out)
    assert query.collect().item() == expected
    assert _round20_refs(query, validate_event) == (
        {"A.*", "A.x"} | ({"A.k"} if consumes != "length" else set())
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_recovered_list_reverse_observes_cross_branch_selection(
    reverse: bool, validate_event: Any
) -> None:
    left = _round20_source("A", xs=[None, [7]])
    right = _round20_source("B", n=[0, 1], s=[2, 1] if reverse else [1, 2]).sort("s")
    frame = pl.concat([left, right], how="horizontal")
    values = frame.select(out=pl.col("xs").get(pl.col("n").arg_max()).list.reverse())
    nulls = frame.select(out=pl.col("xs").get(pl.col("n").arg_max()).list.reverse().is_null())
    assert nulls.collect().item() == reverse
    for query in (values, nulls):
        assert {"A.xs", "B.n", "B.s"} <= _round20_refs(query, validate_event)
        assert json.loads(query.lineage.to_json())["fields"]["out"]["confidence"] == "inferred"


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("operator", ["group", "distinct", "window"])
def test_composite_key_count_ignores_shared_permutation(
    reverse: bool, operator: str, validate_event: Any
) -> None:
    frame = _round20_source(
        "R", x=[1, 1, 2, 2], y=[2, 2, 3, 3], k=[0, 2, 1, 3] if reverse else [0, 1, 2, 3]
    ).select(
        a=pl.col("x").sort_by("k", maintain_order=True),
        b=pl.col("y").sort_by("k", maintain_order=True),
    )
    if operator == "group":
        grouped = frame.group_by("a", "b").len()
    elif operator == "distinct":
        grouped = frame.unique(subset=["a", "b"])
    else:
        grouped = frame.select(pl.len().over(["a", "b"], mapping_strategy="explode"))
    query = grouped.select(out=pl.len())
    assert query.collect().item() == 2
    assert _round20_refs(query, validate_event) == {"R.*", "R.x", "R.y"}


@pytest.mark.parametrize("how", ["inner", "semi"])
@pytest.mark.parametrize("shared", [True, False])
def test_composite_join_cardinality_pairs_key_epochs(
    how: Any, shared: bool, validate_event: Any
) -> None:
    left = _round20_source(
        "L", x=[1, 1, 2, 2], y=[2, 2, 3, 3], k=[0, 2, 1, 3], payload=[1, 2, 3, 4]
    )
    right = _round20_source("R", a=[1, 2], b=[2, 3])
    x, y = pl.col("x"), pl.col("y")
    keyed = left.select(
        a=x.sort_by("k", maintain_order=True),
        b=y.sort_by("k", maintain_order=True) if shared else y,
        c=pl.col("payload"),
    )
    joined = keyed.join(right, on=["a", "b"], how=how)
    count = joined.select(out=pl.len())
    assert count.collect().item() == (4 if shared else 2)
    expected = {"L.*", "L.x", "L.y", "R.*", "R.a", "R.b"}
    assert _round20_refs(count, validate_event) == expected | ({"L.k"} if not shared else set())

    payload = keyed.join(right.filter(pl.col("a") == 1), on=["a", "b"], how=how).select(
        out=pl.col("c").sum()
    )
    assert payload.collect().item() == (4 if shared else 1)
    assert {"L.k", "L.payload"} <= _round20_refs(payload, validate_event)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("order", ["left", "left_right"])
def test_composite_left_join_matches_payload_to_left_keys(
    reverse: bool, order: Any, validate_event: Any
) -> None:
    keys = [2, 1, 0] if reverse else [0, 1, 2]
    left = _round20_source("L", x=[1, 1, 2], y=[4, 4, 5], k=keys, p=[1, 2, 3]).select(
        a=pl.col("x").sort_by("k", maintain_order=True),
        b=pl.col("y").sort_by("k", maintain_order=True),
        p=pl.col("p"),
    )
    right = _round20_source("R", a=[1, 2], b=[4, 5], z=[10, 20])
    joined = left.join(right, on=["a", "b"], how="left", validate="m:1", maintain_order=order)
    queries = [
        (pl.col("z").first(), 20 if reverse else 10),
        ((pl.col("p") * pl.col("z")).sum(), 70 if reverse else 90),
    ]
    for expression, expected in queries:
        query = joined.select(out=expression)
        assert query.collect().item() == expected
        assert {"L.k", "R.z"} <= _round20_refs(query, validate_event)
    assert "L.k" not in _round20_refs(joined.select(out=pl.col("z").sum()), validate_event)


@pytest.mark.parametrize("reverse", [False, True])
def test_composite_semi_join_filters_a_sorted_payload(reverse: bool, validate_event: Any) -> None:
    left = _round20_source("L", a=[1, 2], b=[3, 4], p=[5, 6], k=[2, 1] if reverse else [1, 2])
    right = _round20_source("R", a=[1], b=[3])
    joined = left.with_columns(p=pl.col("p").sort_by("k", maintain_order=True)).join(
        right, on=["a", "b"], how="semi"
    )
    query = joined.select(out=pl.col("p").sum())
    assert query.collect().item() == (6 if reverse else 5)
    assert {"L.k", "L.p"} <= _round20_refs(query, validate_event)
    assert "L.k" not in _round20_refs(joined.select(out=pl.len()), validate_event)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("operation", "expected"),
    [("set_difference", 3), ("set_intersection", 1), ("set_symmetric_difference", 3)],
)
def test_list_set_positions_follow_the_operands_that_supply_order(
    reverse: bool, operation: str, expected: int, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[1, 2], k=[2, 1] if reverse else [1, 2])
    bag = pl.col("x").sort_by("k", maintain_order=True).implode()
    static = pl.lit([1, 2, 3])
    query = frame.select(out=getattr(static.list, operation)(bag).list.first())
    assert query.collect().item() == expected
    assert _round20_refs(query, validate_event) == (
        {"A.*", "A.x"} | ({"A.k"} if operation == "set_symmetric_difference" else set())
    )


@pytest.mark.parametrize("values", [[], [None, 1]])
@pytest.mark.parametrize(
    "operation", ["set_union", "set_difference", "set_intersection", "set_symmetric_difference"]
)
def test_list_set_outer_null_mask_only_observes_nullable_operands(
    values: list[int | None], operation: str, validate_event: Any
) -> None:
    frame = _round20_source("A", x=pl.Series(values, dtype=pl.Int64))
    bag = pl.col("x").implode()
    query = frame.select(out=getattr(bag.list, operation)(pl.lit([3])).is_null())
    assert query.collect().item() is False
    assert _round20_refs(query, validate_event) == set()

    nullable = _round20_source("A", xs=[[1], None])
    query = nullable.select(out=getattr(pl.lit([3]).list, operation)(pl.col("xs")).is_null())
    assert query.collect()["out"].to_list() == [False, True]
    assert _round20_refs(query, validate_event) == {"A.xs"}


@pytest.mark.parametrize("reverse", [False, True])
def test_opaque_expressions_observe_frame_sort(reverse: bool, validate_event: Any) -> None:
    left = _round20_source("A", xs=[None, [7]], x=[10, 20])
    right = _round20_source("B", n=[1, 1], y=[1, 2], s=[2, 1] if reverse else [1, 2])
    frame = pl.concat([left, right], how="horizontal").sort("s")
    # Give the tied values a positional tiebreaker so arg_max has a unique winner.
    index = (pl.col("n") - pl.int_range(pl.len())).arg_max()
    nulls = frame.select(out=pl.col("xs").get(index).list.reverse().is_null())
    assert nulls.collect().item() is (not reverse)
    assert {"A.xs", "B.n", "B.s"} <= _round20_refs(nulls, validate_event)
    opaque = pl.map_batches(
        ["x", "y"],
        lambda values: values[0][0] + values[1][0],
        return_dtype=pl.Int64,
        returns_scalar=True,
    )
    query = frame.select("x", "y").select(out=opaque)
    assert query.collect().item() == (22 if reverse else 11)
    assert {"A.x", "B.y", "B.s"} <= _round20_refs(query, validate_event)
    assert json.loads(query.lineage.to_json())["fields"]["out"]["confidence"] == "inferred"


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("operator", ["group", "explode", "group_to_rows", "join"])
def test_group_size_positions_observe_shared_key_order(
    reverse: bool, operator: str, validate_event: Any
) -> None:
    frame = _round20_source(
        "L", x=[1, 1, 2], y=[4, 4, 5], k=[2, 1, 0] if reverse else [0, 1, 2]
    ).select(
        a=pl.col("x").sort_by("k", maintain_order=True),
        b=pl.col("y").sort_by("k", maintain_order=True),
    )
    if operator == "group":
        grouped = frame.group_by("a", "b", maintain_order=True).len(name="n")
    else:
        grouped = frame.select(n=pl.len().over(["a", "b"], mapping_strategy=operator))
    first = grouped.select(out=pl.col("n").first())
    assert first.collect().item() == (1 if reverse else 2)
    assert _round20_refs(first, validate_event) == {"L.*", "L.x", "L.y", "L.k"}
    compact = operator in {"group", "explode"}
    indexed = grouped.with_row_index("i")
    weighted = indexed.select(out=(pl.col("i") * pl.col("n")).sum())
    assert weighted.collect().item() == (
        (2 if reverse else 1) if compact else (6 if reverse else 4)
    )
    assert "L.k" in _round20_refs(weighted, validate_event)
    for expression, expected in [
        (pl.len(), 2 if compact else 3),
        (pl.col("n").sum(), 3 if compact else 5),
    ]:
        query = grouped.select(out=expression)
        assert query.collect().item() == expected
        assert "L.k" not in _round20_refs(query, validate_event)
    assert "L.k" not in _round20_refs(indexed.select(out=pl.col("i")), validate_event)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("how", ["inner", "left", "full"])
def test_many_to_many_join_payload_tracks_left_key_positions(
    reverse: bool, how: Any, validate_event: Any
) -> None:
    c = pl.col
    left = _round20_source(
        "L", x=[1, 1, 2], y=[4, 4, 5], k=[2, 1, 0] if reverse else [0, 1, 2], p=[1, 2, 3]
    ).select(
        a=c("x").sort_by("k", maintain_order=True),
        b=c("y").sort_by("k", maintain_order=True),
        p="p",
    )
    right = _round20_source("R", a=[1, 2, 2], b=[4, 5, 5], z=[10, 20, 30])
    query = left.join(right, on=["a", "b"], how=how).select(out=(c("p") * c("z")).sum())
    assert query.collect().item() == (100 if reverse else 180)
    assert "L.k" in _round20_refs(query, validate_event)


@pytest.mark.parametrize("reverse", [False, True])
def test_joined_struct_member_tracks_left_key_positions(reverse: bool, validate_event: Any) -> None:
    c = pl.col
    left = _round20_source(
        "L", x=[1, 1, 2], y=[4, 4, 5], k=[2, 1, 0] if reverse else [0, 1, 2], p=[1, 2, 3]
    )
    left = left.select(
        a=c("x").sort_by("k", maintain_order=True),
        b=c("y").sort_by("k", maintain_order=True),
        p="p",
    )
    right = _round20_source("R", a=[1, 2], b=[4, 5], z=[10, 20], r=[0, 1]).select(
        "a", "b", st=pl.struct(zzz=c("z").sort_by("r", maintain_order=True))
    )
    query = left.join(
        right, on=["a", "b"], how="left", validate="m:1", maintain_order="left_right"
    ).select(out=(c("p") * c("st").struct.field("zzz")).sum())
    assert query.collect().item() == (70 if reverse else 90)
    assert {"L.k", "R.r", "R.z"} <= _round20_refs(query, validate_event)


@pytest.mark.parametrize("order", ["left", "left_right"])
@pytest.mark.parametrize("expression_sort", [False, True])
def test_validated_join_does_not_observe_secondary_tuple_order(
    order: Any, expression_sort: bool, validate_event: Any
) -> None:
    c = pl.col
    left = _round20_source("L", a=[1, 2], b=[4, 5])
    right = _round20_source("R", a=[1, 2], b=[4, 5], z=[10, 20], rk=[2, 1])
    right = (
        right.select(*(c(name).sort_by("rk", maintain_order=True) for name in ("a", "b", "z")))
        if expression_sort
        else right.sort("rk")
    )
    query = left.join(
        right, on=["a", "b"], how="left", validate="m:1", maintain_order=order
    ).select(out=c("z").first())
    assert query.collect().item() == 10
    assert _round20_refs(query, validate_event) == {"L.*", "L.a", "L.b", "R.*", "R.a", "R.b", "R.z"}


@pytest.mark.parametrize("reverse", [False, True])
def test_cross_join_order_after_right_filter(reverse: bool, validate_event: Any) -> None:
    keys = [2, 1] if reverse else [1, 2]
    left = _round20_source("L", v=[11, 22], lk=keys).sort("lk")
    right = _round20_source("R", w=[5, 8], rk=keys).sort("rk")
    joined = left.join(right, how="cross", maintain_order="left_right").filter(pl.col("w") < 8)
    left_first = joined.select(out=pl.col("v").first())
    assert left_first.collect().item() == (22 if reverse else 11)
    assert _round20_refs(left_first, validate_event) == {"L.lk", "L.v", "R.*", "R.w"}
    right_first = joined.select(out=pl.col("w").first())
    assert right_first.collect().item() == 5
    assert _round20_refs(right_first, validate_event) == {"L.*", "R.rk", "R.w"}


@pytest.mark.parametrize(("how", "count", "sums"), [("semi", 2, (3, 5)), ("anti", 1, (3, 1))])
@pytest.mark.parametrize("reverse", [False, True])
def test_single_key_membership_join_observes_permutation_only_with_payload(
    how: Any, count: int, sums: tuple[int, int], reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    left = _round20_source("L", x=[1, 1, 2], k=[2, 1, 0] if reverse else [0, 1, 2], p=[1, 2, 3])
    left = left.select(a=c("x").sort_by("k", maintain_order=True), p="p")
    joined = left.join(_round20_source("R", a=[1]), on="a", how=how)
    length = joined.select(out=pl.len())
    assert length.collect().item() == count
    assert "L.k" not in _round20_refs(length, validate_event)
    total = joined.select(out=c("p").sum())
    assert total.collect().item() == sums[reverse]
    assert "L.k" in _round20_refs(total, validate_event)


@pytest.mark.parametrize(
    "operation", ["set_union", "set_difference", "set_intersection", "set_symmetric_difference"]
)
def test_list_set_null_mask_ignores_non_nullable_operand_permutation(
    operation: str, validate_event: Any
) -> None:
    c = pl.col
    frame = _round20_source("A", x=[7, 9], ys=[None, [2]], k=[2, 1])
    lhs = pl.concat_list(c("x").sort_by("k", maintain_order=True))
    query = frame.select(out=getattr(lhs.list, operation)(c("ys")).is_null())
    assert query.collect()["out"].to_list() == [True, False]
    assert _round20_refs(query, validate_event) == {"A.ys"}


@pytest.mark.parametrize("reverse", [False, True])
def test_opaque_batch_observes_projected_away_filter(reverse: bool, validate_event: Any) -> None:
    c = pl.col
    frame = _round20_source("A", v=[4, 7], k=[2, 1] if reverse else [1, 2])
    frame = frame.filter(c("k") == 1).select("v")
    batch = pl.map_batches(
        ["v"], lambda values: values[0].sum(), return_dtype=pl.Int64, returns_scalar=True
    )
    query = frame.select(out=batch)
    assert query.collect().item() == (7 if reverse else 4)
    assert _round20_refs(query, validate_event) == {"A.k", "A.v"}
    assert json.loads(query.lineage.to_json())["fields"]["out"]["confidence"] == "inferred"
    assert _round20_refs(frame.select(out=batch.is_null()), validate_event) == {"A.k", "A.v"}


def test_strict_null_masks_keep_only_the_nullable_operand_order(validate_event: Any) -> None:
    c = pl.col
    frame = _round20_source(
        "A", x=[7, 9], ys=[None, [2]], y=pl.Series([None, 2], dtype=pl.UInt32), k=[2, 1]
    )
    non_null_list = pl.concat_list(c("x").sort_by("k", maintain_order=True))
    for expression, value, refs in [
        (pl.concat_list(non_null_list, c("ys")), [True, False], {"A.ys"}),
        (non_null_list.list.len() + c("y"), [True, False], {"A.y"}),
        (
            c("ys").sort_by("k", maintain_order=True).list.set_union(pl.concat_list(c("x"))),
            [False, True],
            {"A.ys", "A.k"},
        ),
    ]:
        query = frame.select(out=expression.is_null())
        assert query.collect()["out"].to_list() == value
        assert _round20_refs(query, validate_event) == refs


def test_stable_sort_does_not_equate_inferred_date_formats(validate_event: Any) -> None:
    c = pl.col
    frame = _round20_source("A", x=[1, 2], y=[3, 4], k=["2026-12-07", "2026-12-06"])
    key = c("k").str.to_date()
    query = frame.select(
        a=c("x").sort_by(key, maintain_order=True), b=c("y").sort_by(key, maintain_order=True)
    ).select(out=(c("a") * c("b")).sum())
    assert query.collect().item() == 11
    assert _round20_refs(query, validate_event) == {"A.x", "A.y", "A.k"}


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("key_kind", ["json", "nanosecond_bins"])
def test_stable_sort_distinguishes_lossy_function_options(
    key_kind: str, reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    if key_kind == "json":
        keys = ["9007199254740992", "9007199254740993"]
        first = c("k").str.json_decode(pl.Int64)
        second = c("k").str.json_decode(pl.Float64)
    else:
        keys = pl.Series([1, 2], dtype=pl.Datetime("ns"))
        first = c("k").bin_intervals(pl.Series([1], dtype=pl.Datetime("ns")), labels=False)
        second = c("k").bin_intervals(pl.Series([2], dtype=pl.Datetime("ns")), labels=False)
    frame = _round20_source("A", x=[1, 2], y=[3, 4], k=keys[::-1] if reverse else keys)
    query = frame.select(
        a=c("x").sort_by(first, maintain_order=True),
        b=c("y").sort_by(second, maintain_order=True),
    ).select(out=(c("a") * c("b")).sum())
    assert query.collect().item() == (10 if reverse else 11)
    assert _round20_refs(query, validate_event) == {"A.k", "A.x", "A.y"}


@pytest.mark.parametrize(
    ("how", "side", "validation"), [("left", "R", "m:1"), ("right", "L", "m:m")]
)
@pytest.mark.parametrize("reverse", [False, True])
def test_join_payload_observes_its_own_key_permutation(
    how: Any, side: str, validation: Any, reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    order = [2, 1, 0] if reverse else [0, 1, 2]
    left = _round20_source("L", a=[1, 2, 3], b=[4, 5, 6], p=[3, 4, 5], k=order)
    right = _round20_source("R", a=[1, 2, 3], b=[4, 5, 6], z=[10, 20, 30], k=order)
    keys = [c(name).sort_by("k", maintain_order=True) for name in ("a", "b")]
    left = left.select(*(keys if side == "L" else ["a", "b"]), "p")
    right = right.select(*(keys if side == "R" else ["a", "b"]), "z")
    query = left.join(
        right, on=["a", "b"], how=how, validate=validation, maintain_order="left_right"
    ).select(out=(c("p") * c("z")).sum())
    assert query.collect().item() == (220 if reverse else 260)
    assert {f"{side}.k", "L.p", "R.z"} <= _round20_refs(query, validate_event)


def test_cast_preserves_non_nullable_length_during_promotion(validate_event: Any) -> None:
    c = pl.col
    frame = _round20_source("A", x=[7, 9], k=[2, 1], y=pl.Series([None, 2.0], dtype=pl.Float64))
    size = pl.concat_list(c("x").sort_by("k", maintain_order=True)).list.len()
    for length in (size, size.cast(pl.Float64), size.cast(pl.Float64, strict=False)):
        query = frame.select(out=(length * c("y")).is_null())
        assert query.collect()["out"].to_list() == [True, False]
        assert _round20_refs(query, validate_event) == {"A.y"}

    frame = _round20_source("A", xs=[[0] * 128, [0]], k=[2, 1])
    size = c("xs").sort_by("k", maintain_order=True).list.len()
    query = frame.select(out=size.cast(pl.Int8, strict=False).is_null())
    assert query.collect()["out"].to_list() == [False, True]
    assert _round20_refs(query, validate_event) == {"A.k", "A.xs"}


@pytest.mark.parametrize("right_rows", [1, 3])
def test_opaque_batch_observes_projected_away_cross_join_rows(
    right_rows: int, validate_event: Any
) -> None:
    left = _round20_source("L", x=[1, 2])
    right = _round20_source("R", p=list(range(right_rows)))
    batch = pl.map_batches(
        ["x"], lambda values: values[0].sum(), return_dtype=pl.Int64, returns_scalar=True
    )
    query = left.join(right, how="cross").select("x").select(out=batch)
    assert query.collect().item() == 3 * right_rows
    assert _round20_refs(query, validate_event) == {"L.x", "R.*"}
    assert json.loads(query.lineage.to_json())["fields"]["out"]["confidence"] == "inferred"


@pytest.mark.parametrize("reverse", [False, True])
def test_exploded_window_alignment_tracks_partition_encounter_order(
    reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    frame = _round20_source(
        "A", x=[0, 0, 1, 1, 1], y=[0, 1, 1, 0, 0], k=[4, 3, 2, 1, 0] if reverse else range(5)
    ).sort("k")
    first = pl.len().over("x", mapping_strategy="explode")
    second = pl.len().over("y", mapping_strategy="explode")
    windows = frame.select(n=first, m=second)
    query = windows.select(out=(c("n") * c("m")).sum())
    assert query.collect().item() == (13 if reverse else 12)
    assert _round20_refs(query, validate_event) == {"A.*", "A.k", "A.x", "A.y"}
    inline = frame.select(out=(first * second).sum())
    assert inline.collect().item() == query.collect().item()
    assert _round20_refs(inline, validate_event) == {"A.*", "A.k", "A.x", "A.y"}
    for expr in (c("n").sum(), c("n").len(), pl.len()):
        assert "A.k" not in _round20_refs(windows.select(out=expr), validate_event)

    same_partition = frame.select(
        n=first, m=pl.col("y").count().over("x", mapping_strategy="explode")
    )
    assert "A.k" not in _round20_refs(
        same_partition.select(out=(c("n") * c("m")).sum()), validate_event
    )


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("shared_sort", [False, True])
def test_exploded_window_body_sort_is_observed_when_paired(
    projected: bool, reverse: bool, shared_sort: bool, validate_event: Any
) -> None:
    c = pl.col
    frame = _round20_source(
        "A", g=[0, 0, 1], x=[1, 2, 3], y=[3, 4, 5], w=[2, 1, 0] if reverse else [0, 1, 2]
    )
    a = c("x").sort_by("w", maintain_order=True).over("g", mapping_strategy="explode")
    y = c("y").sort_by("w", maintain_order=True) if shared_sort else c("y")
    b = y.over("g", mapping_strategy="explode")
    if projected:
        frame = frame.select(a=a, b=b)
        a, b = c("a"), c("b")
    paired = frame.select(out=(a * b).sum())
    assert paired.collect().item() == (25 if reverse and not shared_sort else 26)
    refs = {"A.g", "A.x", "A.y"} if shared_sort else {"A.g", "A.w", "A.x", "A.y"}
    assert _round20_refs(paired, validate_event) == refs
    single = frame.select(out=a.sum())
    assert single.collect().item() == 6
    assert _round20_refs(single, validate_event) == {"A.g", "A.x"}


@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize(
    ("group", "order_by", "descending", "nulls_last", "expected"),
    [
        ("g", "w", False, False, 56),
        ("other_g", "w", False, False, 48),
        ("g", None, False, False, 64),
        ("g", "w", True, False, 64),
        ("g", "w", False, True, 64),
    ],
)
def test_ordered_scalar_exploded_windows_observe_group_order(
    projected: bool,
    group: str,
    order_by: str | None,
    descending: bool,
    nulls_last: bool,
    expected: int,
    validate_event: Any,
) -> None:
    c = pl.col
    frame = _round20_source(
        "A",
        g=[0, 1, 0],
        other_g=[0, 1, 1],
        x=[1, 7, 2],
        y=[3, 5, 4],
        k=[0, 1, 2],
        w=[2, 1, None if nulls_last else 0],
    ).sort("k")
    a = c("x").sum().over("g", order_by="w", mapping_strategy="explode")
    b = (
        c("y")
        .sum()
        .over(
            group,
            order_by=order_by,
            descending=descending,
            nulls_last=nulls_last,
            mapping_strategy="explode",
        )
    )
    if projected:
        frame = frame.select(a=a, b=b)
        a, b = c("a"), c("b")
    paired = frame.select(out=(a * b).sum())
    assert paired.collect().item() == expected
    refs = {"A.g", f"A.{group}", "A.x", "A.y"}
    if (group, order_by, descending, nulls_last) != ("g", "w", False, False):
        refs.update({"A.k", "A.w"})
    assert _round20_refs(paired, validate_event) == refs
    first = frame.select(out=a.first())
    assert first.collect().item() == 7
    assert _round20_refs(first, validate_event) == {"A.g", "A.k", "A.w", "A.x"}
    for expr, size in [(a.sum(), 10), (a.len(), 2)]:
        single = frame.select(out=expr)
        assert single.collect().item() == size
        assert {"A.k", "A.w"}.isdisjoint(_round20_refs(single, validate_event))


@pytest.mark.parametrize("reverse", [False, True])
def test_exploded_scalar_window_order_keeps_key_branch_dependencies(
    reverse: bool, validate_event: Any
) -> None:
    left = _round20_source("A", g=[0, 1, 0], x=[1, 7, 2])
    right = (
        _round20_source(
            "B",
            w=[2, 1, 0, 3],
            s=[3, 2, 1, 0] if reverse else [0, 1, 2, 3],
            keep=[True, True, True, False],
        )
        .filter("keep")
        .sort("s")
    )
    frame = pl.concat([left, right], how="horizontal")
    window = pl.col("x").sum().over("g", order_by="w", mapping_strategy="explode")
    first = frame.select(out=window.first())
    assert first.collect().item() == (3 if reverse else 7)
    assert {"B.w", "B.s", "B.keep"} <= _round20_refs(first, validate_event)
    total = frame.select(out=window.sum())
    assert total.collect().item() == 10
    assert {"B.w", "B.s"}.isdisjoint(_round20_refs(total, validate_event))


@pytest.mark.parametrize("reverse", [False, True])
def test_scalar_window_reduction_observes_order_sensitive_pairing(
    reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    frame = _round20_source(
        "A",
        g=[0, 0, 1],
        x=[1, 2, 3],
        y=[3, 4, 5],
        k=[0, 1, 2],
        w=[2, 1, 0] if reverse else [0, 1, 2],
    )
    paired = c("x").sort_by("k", maintain_order=True) * c("y")
    query = frame.select(out=paired.sum().over("g", order_by="w", mapping_strategy="explode").sum())
    assert query.collect().item() == (25 if reverse else 26)
    assert _round20_refs(query, validate_event) == {"A.g", "A.k", "A.w", "A.x", "A.y"}


@pytest.mark.parametrize("validation", ["m:1", "1:1"])
@pytest.mark.parametrize("reverse", [False, True])
def test_validated_left_join_preserves_payload_without_key_alignment(
    reverse: bool, validation: Any, validate_event: Any
) -> None:
    c = pl.col
    order = [2, 1, 0] if reverse else [0, 1, 2]
    left = _round20_source("L", a=[1, 2, 3], b=[4, 5, 6], p=[3, 4, 5], k=order)
    left = left.select(*(c(n).sort_by("k", maintain_order=True) for n in ("a", "b")), "p")
    right = _round20_source("R", a=[1], b=[4], z=[10])
    joined = left.join(right, on=["a", "b"], how="left", validate=validation, maintain_order="left")
    for reduction, expected, refs in [
        (c("p").sum(), 12, {"L.p"}),
        (c("p").len(), 3, {"L.*"}),
        (c("p").first(), 3, {"L.p"}),
    ]:
        query = joined.select(out=reduction)
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == refs
    weighted = joined.select(out=(c("p") * c("z")).sum())
    assert weighted.collect().item() == (50 if reverse else 30)
    assert {"L.k", "L.p", "R.z"} <= _round20_refs(weighted, validate_event)


@pytest.mark.parametrize(
    ("source", "target", "widening"),
    [
        (pl.Float32, pl.Float64, True),
        (pl.Float16, pl.Float32, True),
        (pl.Int8, pl.Float16, True),
        (pl.UInt8, pl.Float16, True),
        (pl.Int16, pl.Float16, True),
        (pl.UInt16, pl.Float16, True),
        (pl.Boolean, pl.Float16, True),
        (pl.Int64, pl.Int128, True),
        (pl.UInt64, pl.UInt128, True),
        (pl.UInt64, pl.Int128, True),
        (pl.Int128, pl.Float32, True),
        (pl.UInt128, pl.Float32, True),
        (pl.Int64, pl.Int8, False),
        (pl.Int8, pl.UInt16, False),
        (pl.UInt128, pl.Int128, False),
    ],
)
def test_stable_sort_normalizes_strict_only_for_infallible_casts(
    source: Any, target: Any, widening: bool, validate_event: Any
) -> None:
    c = pl.col
    keys = [True, False, True] if source == pl.Boolean else [2, 0, 1]
    frame = _round20_source("A", x=[1, 2, 3], y=[3, 4, 5], k=pl.Series(keys, dtype=source))
    a = c("x").sort_by(c("k").cast(target), maintain_order=True)
    b = c("y").sort_by(c("k").cast(target, strict=False), maintain_order=True)
    query = frame.select(out=(a * b).sum())
    assert query.collect().item() == 26
    refs = {"A.x", "A.y"} if widening else {"A.k", "A.x", "A.y"}
    assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("target", [pl.Float32, pl.Float64])
def test_float16_promotion_preserves_non_nullable_length(target: Any, validate_event: Any) -> None:
    c = pl.col
    frame = _round20_source("A", x=[7, 9], k=[2, 1], y=pl.Series([None, 2.0], dtype=target))
    size = pl.concat_list(c("x").sort_by("k", maintain_order=True)).list.len()
    product = size.cast(pl.Float16) * c("y")
    assert frame.select(out=product).collect_schema()["out"] == target
    query = frame.select(out=product.is_null())
    assert query.collect()["out"].to_list() == [True, False]
    assert _round20_refs(query, validate_event) == {"A.y"}


@pytest.mark.parametrize("order", ["right", "right_left", "left", "left_right", "none"])
@pytest.mark.parametrize("validation", ["m:1", "1:1"])
@pytest.mark.parametrize("reverse", [False, True])
def test_validated_left_join_observes_composite_key_sequence(
    order: Any, validation: Any, reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    left = _round20_source("L", a=[1, 2, 3], b=[4, 5, 6], k=[2, 1, 0] if reverse else [0, 1, 2])
    right = _round20_source("R", a=[1, 2, 3], b=[4, 5, 6], z=[8, 12, 14], j=[0, 1, 2])
    if order == "none":

        def sorted_keys(frame: pl.LazyFrame, by: str) -> pl.LazyFrame:
            return frame.with_columns(*(c(n).sort_by(by, maintain_order=True) for n in ("a", "b")))

        joined = sorted_keys(left, "k").join(
            sorted_keys(right, "j"), on=["a", "b"], how="left", validate=validation
        )
        query = joined.select(out=c("z").first())
        assert query.collect().item() == (14 if reverse else 8)
        assert {"L.k", "R.z"} <= _round20_refs(query, validate_event)
        return

    left = pl.concat([left.sort("k"), _round20_source("P", p=[33, 22, 11])], how="horizontal")
    joined = left.join(right, on=["a", "b"], how="left", validate=validation, maintain_order=order)
    follows_right = order in ("right", "right_left")
    first = joined.select(out=c("p").first())
    assert first.collect().item() == (11 if follows_right and reverse else 33)
    assert ("L.k" in _round20_refs(first, validate_event)) == follows_right
    for expr, expected in [(c("p").sum(), 66), (c("p").len(), 3)]:
        query = joined.select(out=expr)
        assert query.collect().item() == expected
        assert "L.k" not in _round20_refs(query, validate_event)


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64])
@pytest.mark.parametrize("reorder", [False, True])
def test_ordered_exploded_window_sum_observes_float_rounding(
    dtype: Any, reorder: bool, validate_event: Any
) -> None:
    frame = _round20_source(
        "A",
        g=[0, 0, 0],
        x=pl.Series([10**16, -(10**16), 1], dtype=dtype),
        w=[0, 2, 1] if reorder else [0, 1, 2],
    )
    window = pl.col("x").sum().over("g", order_by="w", mapping_strategy="explode")
    query = frame.select(out=window.sum())
    assert query.collect().item() == (0 if dtype == pl.Float64 and reorder else 1)
    refs = {"A.g", "A.x"}
    if dtype == pl.Float64:
        refs.add("A.w")
    assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("projection", ["inline", "windows", "key"])
@pytest.mark.parametrize("reverse", [False, True])
def test_exploded_windows_distinguish_independently_sorted_keys(
    projection: str, reverse: bool, validate_event: Any
) -> None:
    c = pl.col
    frame = _round20_source(
        "A",
        g=[0, 1, 0],
        x=[1, 7, 2],
        y=[3, 4, 5],
        w=[2, 1, 0],
        s=[2, 1, 0] if reverse else [0, 1, 2],
    )
    key = c("w").sort_by("s", maintain_order=True)
    if projection == "key":
        frame = frame.with_columns(key=key)
        key = c("key")
    a = c("x").sum().over("g", order_by=key, mapping_strategy="explode")
    b = c("y").sum().over("g", order_by="w", mapping_strategy="explode")
    if projection == "windows":
        frame = frame.select(a=a, b=b)
        a, b = c("a"), c("b")
    query = frame.select(out=(a * b).sum())
    assert query.collect().item() == (68 if reverse else 52)
    assert _round20_refs(query, validate_event) == {"A.g", "A.w", "A.x", "A.y", "A.s"}


@pytest.mark.parametrize("order", [[0, 1, 2], [2, 1, 0]])
def test_exploded_window_ignores_unobserved_order(order: list[int], validate_event: Any) -> None:
    c = pl.col
    frame = _round20_source(
        "A", g=[0, 1, 0], x=[1, 7, 2], y=[3, 5, 4], w=order, k=[2, 0, 1], s=order[::-1]
    ).sort("s")

    def window(body: pl.Expr, by: str | list[str]) -> pl.Expr:
        return body.over("g", order_by=by, mapping_strategy="explode")

    scalar = frame.select(out=window(c("x").sum() + 1, "w").sum())
    assert scalar.collect().item() == 12
    assert _round20_refs(scalar, validate_event) == {"A.g", "A.x"}

    for a, b, expected in [
        (window(c("x"), "w"), window(c("y"), "w"), 46),
        (window(c("x").sum(), ["w", "k"]), window(c("y").sum(), ["w", "k"]), 56),
        (window(c("x"), ["w", "k"]), window(c("y"), ["w", "k"]), 46),
    ]:
        query = frame.select(out=(a * b).sum())
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == {"A.g", "A.x", "A.y"}


@pytest.mark.parametrize("descending", [False, True])
def test_exploded_windows_compare_multi_key_sort_flags(
    descending: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", g=[0, 1, 0], x=[1, 7, 2], y=[3, 5, 4], w=[0, 0, 0], k=[2, 0, 1])
    a = pl.col("x").sum().over("g", order_by=["w", "k"], mapping_strategy="explode")
    b = (
        pl.col("y")
        .sum()
        .over("g", order_by=["w", "k"], descending=descending, mapping_strategy="explode")
    )
    query = frame.select(out=(a * b).sum())
    assert query.collect().item() == (64 if descending else 56)
    refs = {"A.g", "A.x", "A.y"}
    if descending:
        refs.update({"A.w", "A.k"})
    assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("reorder", [False, True])
def test_ordered_exploded_window_integer_mean_observes_float_output(
    reorder: bool, validate_event: Any
) -> None:
    frame = _round20_source(
        "A", g=[0, 0, 0], x=[10**16, -(10**16), 1], w=[0, 2, 1] if reorder else [0, 1, 2]
    )
    x = pl.col("x")
    for mean in (x.mean(), x.cast(pl.Float64).mean()):
        window = mean.over("g", order_by="w", mapping_strategy="explode")
        query = frame.select(out=window.sum())
        assert query.collect().item() == pytest.approx(0.0 if reorder else 1 / 3)
        assert _round20_refs(query, validate_event) == {"A.g", "A.w", "A.x"}


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64])
@pytest.mark.parametrize("projected", [False, True])
def test_downstream_window_sum_observes_float_order(
    dtype: Any, projected: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    for w in ([0, 1, 2], [0, 2, 1]):
        frame = _round20_source(
            "A", g=[0, 0, 0], x=pl.Series([10**16, -(10**16), 1], dtype=dtype), w=w
        )
        values = x.over("g", order_by="w", mapping_strategy="explode")
        if projected:
            frame = frame.select(x=values)
            values = x
        query = frame.select(out=values.sum())
        result = query.collect().item()
        expected = {"A.g", "A.x"}
        if dtype == pl.Float64:
            expected.add("A.w")
            # Polars can use a different reduction tree depending on the pool size.
            assert result in {0, 1}
        else:
            assert result == 1
        assert _round20_refs(query, validate_event) == expected


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64])
def test_frame_sort_order_is_observed_by_float_sum(dtype: Any, validate_event: Any) -> None:
    frame = _round20_source(
        "A", x=pl.Series([10**16, -(10**16), 1], dtype=dtype), w=[0, 2, 1]
    ).sort("w")
    query = frame.select(out=pl.col("x").sum())
    expected = {"A.x", "A.w"} if dtype == pl.Float64 else {"A.x"}
    assert _round20_refs(query, validate_event) == expected


def test_downstream_sum_of_window_counts_ignores_order(validate_event: Any) -> None:
    frame = _round20_source("A", x=[1.0, 2.0, 3.0], g=[0, 1, 0], w=[1, 2, 0])
    for count, expected in [(pl.col("x").count(), {"A.x"}), (pl.len(), set())]:
        window = count.over("g", order_by="w", mapping_strategy="explode")
        query = frame.select(out=window.sum())
        assert query.collect().item() == 3
        assert _round20_refs(query, validate_event) == {"A.*", "A.g"} | expected


@pytest.mark.parametrize("mapping", ["group_to_rows", "join", "explode"])
@pytest.mark.parametrize("projected", [False, True])
def test_float_window_sum_observes_sorted_key_permutation(
    mapping: Any, projected: bool, validate_event: Any
) -> None:
    for s, expected in [([0, 1, 2], 1.0), ([0, 2, 1], 0.0)]:
        frame = _round20_source("A", g=[0, 0, 0], x=[1e16, -1e16, 1.0], w=[0, 1, 2], s=s)
        key = pl.col("w").sort_by("s", maintain_order=True)
        if projected:
            frame = frame.with_columns(key=key)
            key = pl.col("key")
        window = pl.col("x").sum().over("g", order_by=key, mapping_strategy=mapping)
        query = frame.select(out=window.min())
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == {"A.g", "A.s", "A.w", "A.x"}


@pytest.mark.parametrize("name", ["min", "max", "nan_min", "nan_max"])
@pytest.mark.parametrize("dtype", [pl.Float64, pl.Int64])
def test_window_extrema_observe_signed_zero_order(
    name: str, dtype: Any, validate_event: Any
) -> None:
    results = []
    for w in ([0, 1, 2], [2, 1, 0]):
        values = [-0.0, 0.0, 0.0] if dtype == pl.Float64 else [1, 1, 1]
        frame = _round20_source("A", g=[0, 0, 0], x=pl.Series(values, dtype=dtype), w=w)
        extremum = getattr(pl.col("x"), name)()
        window = extremum.over("g", order_by="w", mapping_strategy="explode")
        query = frame.select(out=(1.0 / window).sum() if dtype == pl.Float64 else window.sum())
        results.append(query.collect().item())
        expected = {"A.g", "A.x"}
        if dtype == pl.Float64:
            expected.add("A.w")
        assert _round20_refs(query, validate_event) == expected
    assert set(results) == ({float("inf"), float("-inf")} if dtype == pl.Float64 else {1})


@pytest.mark.parametrize(
    ("operand", "value", "observes_order"),
    [
        (pl.col("x") + 1, 9, False),
        (pl.col("x") + 1.0, 9.0, True),
        (pl.col("x") / 2, 3.0, True),
    ],
)
def test_window_sum_observes_inline_operand_dtype(
    operand: pl.Expr, value: float, observes_order: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", g=[0, 0, 0], x=[1, 3, 2], w=[2, 0, 1])
    window = operand.sum().over("g", order_by="w", mapping_strategy="explode")
    query = frame.select(out=window.sum())
    assert query.collect().item() == value
    expected = {"A.g", "A.x"}
    if observes_order:
        expected.add("A.w")
    assert _round20_refs(query, validate_event) == expected


@pytest.mark.parametrize("projected", [False, True])
def test_joined_window_list_reductions_observe_element_dtype(
    projected: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    for w, expected in [([0, 1, 2], 1.0), ([0, 2, 1], 0.0)]:
        frame = _round20_source("A", g=[0, 0, 0], x=[1e16, -1e16, 1.0], w=w)
        items = x.over("g", order_by="w", mapping_strategy="join")
        if projected:
            frame = frame.select(items=items)
            items = pl.col("items")
        for expr, value in [(items.list.sum(), expected), (items.list.mean(), expected / 3)]:
            query = frame.select(out=expr)
            assert query.collect()["out"].to_list() == [value] * 3
            assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.w", "A.x"}
        for expr in (
            items.list.min(),
            items.list.max(),
            items.list.arg_min(),
            items.list.arg_max(),
            items.list.first(),
            items.list.last(),
            items.list.eval(pl.element().cum_sum()),
            items.list.to_array(3).arr.sum(),
        ):
            assert _round20_refs(frame.select(out=expr), validate_event) == {
                "A.*",
                "A.g",
                "A.w",
                "A.x",
            }
        size = frame.select(out=items.list.len())
        assert _round20_refs(size, validate_event) == {"A.*", "A.g"}
        for expr in (
            items.list.count_matches(1.0),
            items.list.contains(1.0),
            items.list.n_unique(),
        ):
            assert _round20_refs(frame.select(out=expr), validate_event) == {"A.*", "A.g", "A.x"}


@pytest.mark.parametrize("projected", [False, True])
def test_order_sensitive_scalar_statistics_observe_permutation(
    projected: bool, validate_event: Any
) -> None:
    for name in ("skew", "kurtosis", "entropy", "mean", "median", "quantile", "std", "var"):
        if name == "entropy":
            values = [1e-15, 1e-15, 1.0]
        elif name in {"median", "quantile"}:
            values = [-0.0, 0.0, 0.0]
        else:
            values = [10**16, 10**16 + 2, 10**16 + 6]
        frame = _round20_source("A", g=[0, 0, 0], x=values, w=[0, 2, 1])
        operand = pl.col("x").over("g", order_by="w", mapping_strategy="explode")
        if projected:
            frame = frame.select(v=operand)
            operand = pl.col("v")
        query = frame.select(out=getattr(operand, name)(*([0.5] if name == "quantile" else [])))
        assert query.collect().height == 1
        assert _round20_refs(query, validate_event) == {"A.g", "A.w", "A.x"}


def test_float_reduction_only_observes_order_for_frame_dependent_inputs(
    validate_event: Any,
) -> None:
    frame = _round20_source("A", w=[0, 2, 1], x=[1e16, -1e16, 1.0], n=[1, 1, 1]).sort("w")
    for expr, expected in [
        (pl.lit(1.5).sum(), set()),
        ((pl.lit(1.0) + pl.lit(0.5)).sum(), set()),
        ((pl.col("x") + 1.5).sum(), {"A.w", "A.x"}),
        (pl.lit(1.5).repeat_by(pl.col("n")).explode().sum(), {"A.n", "A.w"}),
        (pl.lit(pl.Series([1.5, 2.0, 3.0])).sum(), set()),
    ]:
        assert _round20_refs(frame.select(out=expr), validate_event) == expected


@pytest.mark.parametrize("projected", [False, True])
def test_inline_boolean_and_integer_window_reductions_ignore_permutation(
    projected: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    for predicate in (
        x > 0,
        x.eq_missing(1),
        (x > 0) ^ (x == 3),
        ~x.is_between(0, 2),
        x.is_finite(),
    ):
        frame = _round20_source("A", g=[0, 0, 0], x=[1, -2, 3], w=[0, 2, 1])
        if projected:
            frame = frame.with_columns(predicate=predicate)
            predicate = pl.col("predicate")
        window = predicate.sum().over("g", order_by="w", mapping_strategy="explode")
        query = frame.select(out=window.sum())
        assert query.collect().height == 1
        assert "A.w" not in _round20_refs(query, validate_event)


@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("name", ["min", "max"])
def test_exact_non_numeric_extrema_ignore_sort_permutation(
    projected: bool, name: str, validate_event: Any
) -> None:
    for values in (["b", "a", "c"], [date(2020, 1, d) for d in (2, 1, 3)]):
        frame = _round20_source("A", x=values, w=[1, 0, 2])
        operand = pl.col("x").sort_by("w", maintain_order=True)
        if projected:
            frame = frame.select(v=operand)
            operand = pl.col("v")
        query = frame.select(out=getattr(operand, name)())
        assert query.collect().item() == getattr(pl.Series(values), name)()
        assert _round20_refs(query, validate_event) == {"A.x"}


@pytest.mark.parametrize("mapping", ["group_to_rows", "join"])
@pytest.mark.parametrize("projected", [False, True])
def test_ordered_scalar_windows_ignore_unused_key_permutation(
    mapping: Any, projected: bool, validate_event: Any
) -> None:
    for s in ([0, 1, 2], [0, 2, 1]):
        frame = _round20_source(
            "A", g=[0, 0, 0], w=[0, 1, 2], s=s, x=[1, -2, 3], f=[1e16, -1e16, 1.0]
        )
        key = pl.col("w").sort_by("s", maintain_order=True)
        if projected:
            frame = frame.with_columns(key=key)
            key = pl.col("key")
        x = pl.col("x")
        for body, value, keeps_order in [
            (pl.len(), 3, False),
            (x.sum(), 2, False),
            (x.count(), 3, False),
            (x.n_unique(), 3, False),
            ((x > 0).any(), True, False),
            ((x > 0).all(), False, False),
            (x.min(), -2, False),
            (x.mean(), 2 / 3, True),
            (x.last(), 3 if s == [0, 1, 2] else -2, True),
            (pl.col("f").sum(), 1.0 if s == [0, 1, 2] else 0.0, True),
        ]:
            query = frame.select(out=body.over("g", order_by=key, mapping_strategy=mapping))
            assert query.collect()["out"].to_list() == [value] * 3
            refs = _round20_refs(query, validate_event)
            assert refs & {"A.s", "A.w"} == ({"A.s", "A.w"} if keeps_order else set())


@pytest.mark.parametrize("projected", [False, True])
def test_ordered_joined_boolean_lists_ignore_element_order(
    projected: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", g=[0, 0, 0], x=[True, False, True], w=[0, 2, 1])
    items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    if projected:
        frame = frame.select(items=items)
        items = pl.col("items")
    for expr, value in [(items.list.any(), True), (items.list.all(), False)]:
        query = frame.select(out=expr)
        assert query.collect()["out"].to_list() == [value] * 3
        assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.x"}


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64])
def test_nested_joined_lists_and_arrays_observe_inner_float_order(
    dtype: Any, validate_event: Any
) -> None:
    frame = _round20_source(
        "A",
        g=[0, 0, 0],
        x=pl.Series([10**16, -(10**16), 1], dtype=dtype),
        w=[0, 1, 2],
        s=[0, 2, 1],
    )
    key = pl.col("w").sort_by("s", maintain_order=True)
    inner = pl.col("x").over("g", order_by=key, mapping_strategy="join")
    projected = frame.with_columns(items=inner, array=inner.list.to_array(3))
    nested = pl.col("items").over("g", mapping_strategy="join").list.first()
    inner_inline = pl.col("x").over("g", order_by="s", mapping_strategy="join")
    nested_inline = inner_inline.over("g", mapping_strategy="join").list.first()
    for query, order_fields in [
        (projected.select(out=nested.list.sum()), {"A.s", "A.w"}),
        (frame.select(out=nested_inline.list.sum()), {"A.s"}),
        (projected.select(out=pl.col("array").arr.sum()), {"A.s", "A.w"}),
        (frame.select(out=inner.list.to_array(3).arr.sum()), {"A.s", "A.w"}),
    ]:
        assert query.collect()["out"].to_list() == [0 if dtype == pl.Float64 else 1] * 3
        expected = {"A.*", "A.g", "A.x"}
        if dtype == pl.Float64:
            expected |= order_fields
        assert _round20_refs(query, validate_event) == expected


@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64])
def test_nested_extrema_only_keep_order_for_inexact_members(
    projected: bool, dtype: Any, validate_event: Any
) -> None:
    name = "Floats in a field name: ' for commas, and quotes"
    values = pl.Series([[{name: 1}], [{name: 2}]], dtype=pl.List(pl.Struct({name: dtype})))
    frame = _round20_source("A", g=[0, 0], w=[1, 0], x=values)
    items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    if projected:
        frame = frame.select(items=items)
        items = pl.col("items")
    query = frame.select(out=items.list.min())
    # Polars 2.1 resolves this plan but only 2.2 executes nested extrema.
    assert query.collect_schema()["out"] == values.dtype
    assert _round20_refs(query, validate_event) == (
        {"A.*", "A.g", "A.x", "A.w"} if dtype == pl.Float64 else {"A.*", "A.g", "A.x"}
    )


@pytest.mark.parametrize("mapping", ["group_to_rows", "join", "explode"])
@pytest.mark.parametrize("reverse", [False, True])
def test_window_order_key_on_independently_sorted_branch(
    mapping: Any, reverse: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    left = _round20_source("A", x=[1, 2, 3], g=[0, 0, 0])
    right = _round20_source("B", w=[0, 1, 2], s=[0, 2, 1] if reverse else [0, 1, 2]).sort("s")
    frame = pl.concat([left, right], how="horizontal")
    paired = frame.select(
        out=(x.sort() * x).sum().over("g", order_by="w", mapping_strategy=mapping)
    )
    assert paired.collect()["out"].to_list() == [13 if reverse else 14] * (
        1 if mapping == "explode" else 3
    )
    assert _round20_refs(paired, validate_event) == {"A.g", "A.x", "B.w", "B.s"}
    first = frame.select(out=x.first().over("g", order_by="w", mapping_strategy=mapping))
    assert _round20_refs(first, validate_event) == {"A.g", "A.x", "B.w", "B.s"}
    for body in (x.sort().min(), x.sort().first()):
        invariant = frame.select(out=body.over("g", order_by="w", mapping_strategy=mapping))
        assert _round20_refs(invariant, validate_event) == {"A.g", "A.x"}


@pytest.mark.parametrize("mapping", ["group_to_rows", "join", "explode"])
@pytest.mark.parametrize("reverse", [False, True])
def test_independently_sorted_partition_controls_group_membership(
    mapping: Any, reverse: bool, validate_event: Any
) -> None:
    left = _round20_source("A", x=[1, 2, 3], w=[0, 1, 2])
    right = _round20_source("B", g=[0, 0, 1], s=[0, 2, 1] if reverse else [0, 1, 2]).sort("s")
    query = pl.concat([left, right], how="horizontal").select(
        out=pl.col("x").sum().over("g", order_by="w", mapping_strategy=mapping)
    )
    if mapping == "explode":
        expected = [4, 2] if reverse else [3, 3]
    else:
        expected = [4, 2, 4] if reverse else [3, 3, 3]
    assert query.collect()["out"].to_list() == expected
    assert _round20_refs(query, validate_event) == {"A.x", "B.g", "B.s"}


@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_list_transforms_keep_observable_element_order(
    projected: bool, reverse: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[4, 2, 3], g=[0] * 3, w=[1, 0, 2] if reverse else [0, 1, 2])
    items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    if projected:
        frame, items = frame.select(items=items), pl.col("items")
    for transformed in (
        items.list.unique(),
        items.list.unique(maintain_order=True),
        items.list.drop_nulls(),
        items.list.slice(0, 2),
        items.list.head(2),
        items.list.tail(2),
        items.list.reverse(),
        items.list.shift(-1),
        items.list.gather([0, 1]),
        items.list.sample(n=3, seed=5),
        items.list.set_union([9]),
        items.list.set_intersection([2, 4]),
        items.list.set_difference([9]),
        items.list.set_symmetric_difference([9]),
        items.list.to_array(3).arr.unique(),
    ):
        query = frame.select(out=transformed.list.first())
        assert "A.w" in _round20_refs(query, validate_event), transformed
    query = frame.select(out=items.list.shift(1).list.first())
    assert query.collect()["out"].to_list() == [None] * 3
    assert _round20_refs(query, validate_event) == set()
    query = frame.select(out=items.list.unique().list.first())
    assert query.collect()["out"].to_list() == [2 if reverse else 4] * 3
    for transformed in (items, items.list.unique(), items.list.reverse(), items.list.drop_nulls()):
        query = frame.select(out=transformed.list.sort().list.first())
        assert query.collect()["out"].to_list() == [2] * 3
        assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.x"}


def test_wrapped_literals_and_literal_series_ignore_frame_sort(validate_event: Any) -> None:
    frame = _round20_source("A", x=[1.0, 2.0, 3.0], w=[2, 0, 1]).sort("w")
    for expr, expected in [
        (pl.lit(1.5).first().sum(), 1.5),
        (pl.lit(pl.Series([1.5, 2.5])).sum(), 4.0),
        (pl.when(pl.lit(True)).then(pl.lit(-1.5).abs()).otherwise(3).sum(), 1.5),
    ]:
        query = frame.select(out=expr)
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == set()
    for expr in (pl.len(), pl.repeat(1.5, pl.len()).sum(), pl.int_range(0, pl.len()).sum()):
        assert _round20_refs(frame.select(out=expr), validate_event) == {"A.*"}
    assert _round20_refs(frame.select(out=pl.col("x").sum()), validate_event) == {"A.w", "A.x"}


@pytest.mark.parametrize(
    ("values", "operand", "use_min"),
    [
        (["b", "a", "c"], pl.col("x").str.contains("a"), False),
        (["b", "a", "c"], pl.col("x").str.to_uppercase(), True),
        (["b", "a", "c"], pl.col("x").str.len_chars(), False),
        ([b"b", b"a", b"c"], pl.col("x").bin.contains(b"a"), False),
        ([[1], [2, 3], [4]], pl.col("x").list.len(), False),
    ],
)
def test_inline_exact_function_dtype_matches_projected_dtype(
    values: Any, operand: pl.Expr, use_min: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", x=values, g=[0] * 3, w=[2, 0, 1])
    for scoped, expr in [(frame, operand), (frame.with_columns(v=operand), pl.col("v"))]:
        reduction = expr.min() if use_min else expr.sum()
        assert _round20_refs(
            scoped.select(out=reduction.over("g", order_by="w")), validate_event
        ) == {"A.g", "A.x"}
    assert _round20_refs(
        frame.select(out=operand.cast(pl.Float64, strict=False).sum().over("g", order_by="w")),
        validate_event,
    ) == {"A.g", "A.w", "A.x"}


@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64])
def test_list_agg_uses_element_order_dtype_and_length(
    projected: bool, dtype: Any, validate_event: Any
) -> None:
    for keys, values in [([0, 1, 2], [4, None, 2]), ([1, 2, 0], [4, 3, 2])]:
        frame = _round20_source("A", x=pl.Series(values, dtype=dtype), g=[0] * 3, w=keys)
        items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
        if projected:
            frame, items = frame.select(items=items), pl.col("items")
        deps = {"A.*", "A.g", "A.x"}
        ordered = deps | {"A.w"}
        for expr, expected, refs in [
            (pl.len(), 3, {"A.*", "A.g"}),
            (pl.len().cast(pl.Int64), 3, {"A.*", "A.g"}),
            (pl.element().sort().min(), 2, ordered if dtype == pl.Float64 else deps),
            (
                (pl.element() + 1).sum(),
                sum(x + 1 for x in values if x is not None),
                ordered if dtype == pl.Float64 else deps,
            ),
            (pl.element().min(), 2, ordered if dtype == pl.Float64 else deps),
            (pl.element().first(), 4 if keys[0] == 0 else 2, ordered),
            (
                pl.element().sum(),
                sum(x for x in values if x is not None),
                ordered if dtype == pl.Float64 else deps,
            ),
        ]:
            query = frame.select(out=items.list.agg(expr))
            assert query.collect()["out"].to_list() == [expected] * 3
            assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("mapping", ["group_to_rows", "join", "explode"])
def test_window_scalar_reductions_observe_order_through_their_operands(
    mapping: Any, validate_event: Any
) -> None:
    x = pl.col("x")
    frame = _round20_source("A", x=[1, 3, 2], g=[0] * 3, w=[1, 2, 0])
    for body, observes in [
        (x.sort().min(), False),
        (x.filter(x > 0).sum(), False),
        (x.min().first(), False),
        (pl.struct(m=x.min()), False),
        (x.filter(pl.int_range(0, pl.len()) == 0).sum(), True),
        (x.filter(x > x.first()).sum(), True),
        (x.mean(), True),
        (x.first(), True),
        (x.cast(pl.Float64).sort().min(), True),
    ]:
        query = frame.select(out=body.over("g", order_by="w", mapping_strategy=mapping))
        query.collect()
        refs = _round20_refs(query, validate_event)
        assert {"A.x", "A.g"} <= refs
        assert ("A.w" in refs) == observes, body


@pytest.mark.parametrize("mapping", ["group_to_rows", "join", "explode"])
def test_float_sort_then_min_still_observes_window_tie_order(
    mapping: Any, validate_event: Any
) -> None:
    values = set()
    for keys in ([0, 1], [1, 0]):
        frame = _round20_source("A", x=[-0.0, 0.0], g=[0, 0], w=keys)
        window = pl.col("x").sort().min().over("g", order_by="w", mapping_strategy=mapping)
        query = frame.select(out=1.0 / window)
        values.update(query.collect()["out"].to_list())
        assert _round20_refs(query, validate_event) == {"A.g", "A.w", "A.x"}
    assert values == {float("-inf"), float("inf")}


def test_temporal_functions_only_infer_exact_results_for_nonfractional_options(
    validate_event: Any,
) -> None:
    x = pl.col("x")
    durations = _round20_source(
        "A", x=[timedelta(milliseconds=i) for i in (500, 1500, 3000)], g=[0] * 3, w=[2, 0, 1]
    )
    datetimes = durations.with_columns(x=pl.lit(datetime(2026, 1, 1)) + x)
    for frame, operand, observes_order in [
        (durations, x.dt.total_seconds(), False),
        (durations, x.dt.total_seconds(fractional=True), True),
        (datetimes, x.dt.year(), False),
        (datetimes, x.dt.second(fractional=True), True),
    ]:
        query = frame.select(out=operand.sum().over("g", order_by="w"))
        query.collect()
        refs = {"A.g", "A.x"} | ({"A.w"} if observes_order else set())
        assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("keys", [(0, 1, 2), (2, 0, 1), (1, 2, 0)])
def test_exact_quantiles_medians_and_duration_sums_ignore_input_order(
    keys: tuple[int, ...],
    validate_event: Any,
) -> None:
    x = pl.col("x")
    frame = _round20_source("A", x=pl.Series([4, 2, 3], dtype=pl.UInt64), w=keys, g=[0] * 3)
    for expr in (x.median(), x.quantile(0.5, interpolation="nearest")):
        query = frame.sort("w").select(out=expr)
        assert query.collect().item() == 3.0
        assert _round20_refs(query, validate_event) == {"A.x"}
    items = x.over("g", order_by="w", mapping_strategy="join")
    query = frame.select(out=items.list.median())
    assert query.collect()["out"].to_list() == [3.0] * 3
    assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.x"}

    durations = frame.with_columns(x=x.cast(pl.Int64).cast(pl.Duration("us")))
    for expr, refs in [
        (x.sum().over("g", order_by="w"), {"A.g", "A.x"}),
        (items.list.sum(), {"A.*", "A.g", "A.x"}),
    ]:
        query = durations.select(out=expr)
        assert query.collect()["out"].to_list() == [timedelta(microseconds=9)] * 3
        assert _round20_refs(query, validate_event) == refs
    float_query = frame.with_columns(x=x.cast(pl.Float64)).select(out=items.list.median())
    assert _round20_refs(float_query, validate_event) == {"A.*", "A.g", "A.w", "A.x"}


@pytest.mark.parametrize("reverse", [False, True])
def test_join_window_orders_elements_after_height_changes(
    reverse: bool, validate_event: Any
) -> None:
    x = pl.col("x")
    left = _round20_source("A", x=[3, 1, 3], g=[0] * 3)
    right = _round20_source("B", w=[0, 1, 2], s=[1, 0, 2] if reverse else [0, 1, 2]).sort("s")
    frame = pl.concat([left, right], how="horizontal")
    for body, first, keeps_order in [
        (x.unique(maintain_order=True), 1 if reverse else 3, True),
        (x.unique(maintain_order=False), None, True),
        (x.unique_counts(), 1 if reverse else 2, True),
        (x.drop_nulls(), 1 if reverse else 3, True),
        (x.filter(x > 0), 1 if reverse else 3, True),
        (x.slice(0, 2), 1 if reverse else 3, True),
        (x.head(2), 1 if reverse else 3, True),
        (x.tail(2), 3 if reverse else 1, True),
        (x.reverse(), 3, True),
        (x.shift(1, fill_value=0), 0, True),
        (x.cum_sum(), 1 if reverse else 3, True),
        (x + 1, 2 if reverse else 4, True),
        (x.sort(), 1, False),
    ]:
        items = body.over("g", order_by="w", mapping_strategy="join")
        query = frame.select(out=items.list.first())
        actual = query.collect()["out"].to_list()
        if first is None:
            assert len(actual) == 3 and set(actual) in ({1}, {3})
        else:
            assert actual == [first] * 3, body
        refs = _round20_refs(query, validate_event)
        assert {"A.x", "A.g"} <= refs
        assert refs & {"B.w", "B.s"} == ({"B.w", "B.s"} if keeps_order else set()), body


@pytest.mark.parametrize("projected", [False, True])
def test_joined_list_literal_aggregation_counts_elements(
    projected: bool, validate_event: Any
) -> None:
    for groups, sizes in [([0, 0, 0], [3, 3, 3]), ([0, 1, 2], [1, 1, 1])]:
        frame = _round20_source("A", x=[1, 2, 3], g=groups)
        items = pl.col("x").over("g", mapping_strategy="join")
        if projected:
            frame, items = frame.select(items=items), pl.col("items")
        literal = items.list.agg(pl.lit(1))
        for query in [
            frame.select(out=literal.sum()),
            frame.select(v=literal).select(out=pl.len()),
        ]:
            assert query.collect(optimizations=pl.QueryOptFlags.none()).item() == sum(sizes)
            assert _round20_refs(query, validate_event) == {"A.*", "A.g"}
        for operation in (literal.list.len(), literal.list.sum()):
            with pytest.raises(pl.exceptions.InvalidOperationError):
                frame.select(out=operation).collect()
        size = frame.select(out=items.list.agg(pl.len()))
        assert size.collect()["out"].to_list() == sizes
        assert _round20_refs(size, validate_event) == {"A.*", "A.g"}


@pytest.mark.parametrize("projected", [False, True])
def test_list_aggregation_recovers_both_slice_bounds(projected: bool, validate_event: Any) -> None:
    e = pl.element()
    for values, w, arg_max in [
        ([3, 2, 1], [0, 1, 2], 0),
        ([3, 2, 1], [2, 1, 0], 2),
        ([1, 2, 3], [0, 1, 2], 2),
    ]:
        frame = _round20_source("A", x=values, g=[0] * 3, w=w)
        items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
        if projected:
            frame, items = frame.select(items=items), pl.col("items")
        for body, expected in [
            (e.slice(0, e.arg_max()).len(), arg_max),
            (e.slice(e.arg_max(), 3).len(), 3 - arg_max),
            (e.slice(0, e.reverse().arg_max()).len(), 2 - arg_max),
            (e.shift(e.arg_max()).first(), values[w.index(0)] if arg_max == 0 else None),
        ]:
            query = frame.select(out=items.list.agg(body))
            assert query.collect()["out"].to_list() == [expected] * 3
            assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.w", "A.x"}


def test_list_length_is_a_masking_aggregation(validate_event: Any) -> None:
    frame = _round20_source("A", x=[[1, 2], [], None])
    x = pl.col("x")
    for expr in (
        x.list.agg(pl.len()),
        x.list.agg(pl.element().len()),
        x.list.agg(pl.len().cast(pl.Int64)),
        x.list.len(),
    ):
        query = frame.select(out=expr)
        assert query.collect()["out"].to_list() == [2, 0, None]
        deps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"]
        assert [(dep["name"], dep["field"]) for dep in deps] == [("A", "x")]
        steps = {
            (step["type"], step["subtype"], step["masking"]) for step in deps[0]["transformations"]
        }
        assert ("DIRECT", "AGGREGATION", True) in steps
        assert all(masking for _, _, masking in steps)


@pytest.mark.parametrize(
    ("values", "operand", "reduction", "value", "keeps_order"),
    [
        ([[4, 2, 3], [2, 1], [2]], pl.col("x").list.agg(pl.element().min()), "sum", 5, False),
        (
            [[4.0, 2.0, 3.0], [2.0, 1.0], [2.0]],
            pl.col("x").list.agg(pl.element().min()),
            "sum",
            5.0,
            True,
        ),
        ([[4, 2, 3], [2, 1], [2]], pl.col("x").list.agg(pl.element().mean()), "sum", 6.5, True),
        (
            [[True], [False, True], [False]],
            pl.col("x").list.agg(pl.element().any()),
            "sum",
            2,
            False,
        ),
        ([[4, 2, 3], [2, 1], [2]], pl.col("x").list.agg(pl.len()), "sum", 6, False),
        (["3", "12", "9"], pl.col("x").str.to_integer(), "sum", 24, False),
        (["3", "12", "9"], pl.col("x").str.to_integer(dtype=pl.UInt8), "sum", 24, False),
        (["3.0", "12.0", "9.0"], pl.col("x").str.to_decimal(scale=1), "min", 3, False),
        (
            ["2026-12-07", "2026-12-08", "2026-12-09"],
            pl.col("x").str.to_date("%Y-%m-%d"),
            "min",
            date(2026, 12, 7),
            False,
        ),
        (
            ["2026-12-07", "2026-12-08", "2026-12-09"],
            pl.col("x").str.to_datetime("%Y-%m-%d"),
            "min",
            datetime(2026, 12, 7),
            False,
        ),
        (["09:00", "12:00", "15:00"], pl.col("x").str.to_time("%H:%M"), "min", time(9), False),
        ([date(2026, 1, 1)] * 3, pl.col("x").dt.days_in_month(), "sum", 93, False),
        ([b"a", b"b", b"c"], pl.col("x").bin.size(), "sum", 3, False),
    ],
)
def test_inline_list_aggregation_and_string_conversion_match_projected_types(
    values: Any,
    operand: pl.Expr,
    reduction: str,
    value: Any,
    keeps_order: bool,
    validate_event: Any,
) -> None:
    frame = _round20_source("A", x=values, g=[0] * 3, w=[1, 0, 2])
    for scoped, expr in [(frame, operand), (frame.with_columns(v=operand), pl.col("v"))]:
        query = scoped.select(out=getattr(expr, reduction)().over("g", order_by="w"))
        assert query.collect()["out"].to_list() == [value] * 3
        assert _round20_refs(query, validate_event) == (
            {"A.g", "A.x", "A.w"} if keeps_order else {"A.g", "A.x"}
        )


@pytest.mark.parametrize("mapping", ["group_to_rows", "join"])
def test_scalar_positional_window_after_self_sort(mapping: Any, validate_event: Any) -> None:
    x = pl.col("x")
    for w in ([0, 1, 2], [1, 0, 2]):
        frame = _round20_source("A", x=[3, 1, 3], y=[0] * 3, g=[0] * 3, w=w)
        sorted_x = x.sort()
        for body, expected, extra in [
            (sorted_x.first(), 1, set()),
            (sorted_x.last(), 3, set()),
            (sorted_x.get(0), 1, set()),
            (sorted_x.slice(0, 1).first(), 1, set()),
            (x.sort_by("y").first(), None, {"A.w", "A.y"}),
            (x.sort_by("y", maintain_order=True).first(), 3 if w[0] == 0 else 1, {"A.w", "A.y"}),
        ]:
            query = frame.select(out=body.over("g", order_by="w", mapping_strategy=mapping))
            actual = query.collect()["out"].to_list()
            if expected is None:
                assert len(actual) == 3 and set(actual) in ({1}, {3})
            else:
                assert actual == [expected] * 3
            assert _round20_refs(query, validate_event) == {"A.g", "A.x"} | extra
        if mapping == "group_to_rows":
            query = frame.select(out=sorted_x.over("g", order_by="w", mapping_strategy=mapping))
            assert query.collect()["out"].to_list() == ([1, 3, 3] if w[0] == 0 else [3, 1, 3])
            assert _round20_refs(query, validate_event) == {"A.g", "A.x", "A.w"}
    signs = set()
    for w in ([0, 1], [1, 0]):
        frame = _round20_source("A", x=[-0.0, 0.0], g=[0, 0], w=w)
        query = frame.select(
            out=1.0 / x.sort().first().over("g", order_by="w", mapping_strategy=mapping)
        )
        signs.update(query.collect()["out"].to_list())
        assert _round20_refs(query, validate_event) == {"A.g", "A.x", "A.w"}
    assert signs == {float("-inf"), float("inf")}


@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("groups", [[0, 0, 0], [0, 1, 2]])
def test_list_aggregation_broadcasts_only_literal_elementwise_bodies(
    projected: bool, groups: list[int], validate_event: Any
) -> None:
    frame = _round20_source("A", x=[3, 1, 3], g=groups)
    items = pl.col("x").over("g", mapping_strategy="join")
    if projected:
        frame, items = frame.select(items=items), pl.col("items")
    e = pl.element()
    flat = len(groups) * groups.count(0)
    for body, broadcasts in [
        (pl.lit(1), True),
        (pl.lit(-1).abs(), True),
        (pl.lit(1) + 2, True),
        (pl.lit(-1).abs() + pl.lit(-2).abs(), True),
        (pl.lit(1).first(), False),
        (pl.lit(1).first().abs(), False),
        (pl.len(), False),
        (e.min(), False),
        (e.sum(), False),
        (e + 1, False),
        (e.reverse(), False),
    ]:
        height = flat if broadcasts else 3
        values = frame.select(v=items.list.agg(body))
        for query, expected in [
            (values.with_row_index("i").select(out=pl.col("i").max()), height - 1),
            (values.select(out=pl.len()), height),
        ]:
            assert query.collect(optimizations=pl.QueryOptFlags.none()).item() == expected, body
            refs = {"A.*", "A.g"} if broadcasts else {"A.*"}
            assert _round20_refs(query, validate_event) == refs, body
    constant = frame.select(out=items.list.agg(pl.lit(1).first()).sum())
    assert constant.collect().item() == 3
    assert _round20_refs(constant, validate_event) == {"A.*"}
    opaque = frame.select(v=items.list.agg(pl.lit(0.5).arctan()))
    count = opaque.with_row_index("i").select(out=pl.col("i").max())
    assert count.collect().item() == flat - 1
    assert {"A.*", "A.g"} <= _round20_refs(count, validate_event)


def test_constant_list_aggregation_tracks_null_and_empty_lists(
    validate_event: Any,
) -> None:
    frame = _round20_source("A", x=[[], [1, 2, 3, 4], None])
    items = pl.col("x")
    constant = frame.select(out=items.list.agg(pl.lit(1).first()))
    assert constant.collect()["out"].to_list() == [1, 1, None]
    assert _round20_refs(constant, validate_event) == {"A.x"}
    count_nulls = frame.select(out=items.list.agg(pl.lit(1).first()).is_null().sum())
    assert count_nulls.collect().item() == 1
    assert _round20_refs(count_nulls, validate_event) == {"A.x"}
    broadcast = items.list.agg(pl.lit(-1).abs())
    assert pl.Series([[], [1, 2, 3, 4], None]).list.agg(pl.lit(-1).abs()).to_list() == [1] * 4
    # The cache inserted by add_source can make the lazy evaluator emit a null
    # placeholder for a null list. Count whatever the unoptimized projection emits.
    values = frame.select(v=broadcast)
    actual = values.collect(optimizations=pl.QueryOptFlags.none())["v"].to_list()
    assert actual in ([1] * 4, [1] * 4 + [None])
    flat = values.select(out=pl.len())
    assert flat.collect(optimizations=pl.QueryOptFlags.none()).item() == len(actual)
    assert _round20_refs(flat, validate_event) == {"A.*", "A.x"}


def test_joined_window_canonical_sort_after_changing_height(validate_event: Any) -> None:
    x = pl.col("x")
    for keys in ([0, 1, 2], [1, 0, 2]):
        frame = _round20_source("A", x=[3, 1, 3], g=[0] * 3, w=keys)
        for body in (x.unique(maintain_order=True), x.drop_nulls(), x.filter(x > 0), x.reverse()):
            items = body.sort().over("g", order_by="w", mapping_strategy="join")
            query = frame.select(out=items.list.first())
            assert query.collect()["out"].to_list() == [1] * 3
            assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.x"}
        ordered_filter = x.filter(x == x.first()).sort()
        query = frame.select(
            out=ordered_filter.over("g", order_by="w", mapping_strategy="join").list.first()
        )
        assert query.collect()["out"].to_list() == [3 if keys[0] == 0 else 1] * 3
        assert "A.w" in _round20_refs(query, validate_event)
        paired = (x.reverse() + x).sort().over("g", order_by="w", mapping_strategy="join")
        query = frame.select(out=paired.list.first())
        assert query.collect()["out"].to_list() == [2 if keys[0] == 0 else 4] * 3
        assert "A.w" in _round20_refs(query, validate_event)

    for keys, expected in [([0, 1], float("-inf")), ([1, 0], float("inf"))]:
        frame = _round20_source("A", x=[-0.0, 0.0], g=[0, 0], w=keys)
        items = (
            x.unique(maintain_order=True).sort().over("g", order_by="w", mapping_strategy="join")
        )
        query = frame.select(out=1.0 / items.list.first())
        assert query.collect()["out"].to_list() == [expected] * 2
        assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.w", "A.x"}


@pytest.mark.parametrize("projected", [False, True])
def test_list_aggregation_separates_length_from_element_order(
    projected: bool, validate_event: Any
) -> None:
    e = pl.element()
    for keys, reversed_first, unique_first in [
        ([0, 1, 2], 3, 3),
        ([1, 0, 2], 3, 1),
        ([0, 2, 1], 1, 3),
    ]:
        frame = _round20_source("A", x=[3, 1, 3], g=[0] * 3, w=keys, unused=[7, 9, 5])
        items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
        if projected:
            frame, items = frame.select(items=items), pl.col("items")
        for body, size, first, deps, ordered in [
            (e.reverse(), 3, reversed_first, {"A.*", "A.g"}, True),
            (e.unique(maintain_order=True), 2, unique_first, {"A.*", "A.g", "A.x"}, True),
            (e.sort(), 3, 1, {"A.*", "A.g"}, False),
            (e.drop_nulls(), 3, unique_first, {"A.*", "A.g", "A.x"}, True),
        ]:
            values = items.list.agg(body)
            length = frame.select(out=values.list.len())
            assert length.collect()["out"].to_list() == [size] * 3
            assert _round20_refs(length, validate_event) == deps, body
            assert json.loads(length.lineage.to_json())["fields"]["out"]["confidence"] == "exact"
            position = frame.select(out=values.list.first())
            assert position.collect()["out"].to_list() == [first] * 3
            refs = {"A.*", "A.g", "A.x"} | ({"A.w"} if ordered else set())
            assert _round20_refs(position, validate_event) == refs, body


@pytest.mark.parametrize(
    ("body", "reduction", "expected"),
    [
        (pl.element().str.to_integer().min(), "sum", 24),
        (pl.element().str.contains("3").sum(), "sum", 1),
        (pl.element().str.to_uppercase().min(), "min", "12"),
        (pl.element().cast(pl.Int64).sum(), "sum", 24),
    ],
)
def test_chained_list_aggregation_preserves_inline_dtype(
    body: pl.Expr, reduction: str, expected: Any, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[["3"], ["12"], ["9"]], g=[0] * 3, w=[1, 0, 2])
    values = pl.col("x").list.agg(body)
    for scoped, expr in [(frame, values), (frame.with_columns(v=values), pl.col("v"))]:
        query = scoped.select(out=getattr(expr, reduction)().over("g", order_by="w"))
        assert query.collect()["out"].to_list() == [expected] * 3
        assert _round20_refs(query, validate_event) == {"A.g", "A.x"}


@pytest.mark.parametrize(
    ("method", "args", "observes_order"),
    [
        ("sum", (), False),
        ("mean", (), True),
        ("median", (), False),
        ("min", (), False),
        ("max", (), False),
        ("nan_min", (), False),
        ("nan_max", (), False),
        ("std", (), True),
        ("var", (), True),
        ("product", (), False),
        ("quantile", (0.5,), False),
        ("count", (), False),
        ("len", (), False),
        ("null_count", (), False),
        ("has_nulls", (), False),
        ("n_unique", (), False),
        ("approx_n_unique", (), False),
        ("any", (), False),
        ("all", (), False),
        ("first", (), True),
        ("last", (), True),
        ("arg_min", (), True),
        ("arg_max", (), True),
        ("skew", (), True),
        ("kurtosis", (), True),
        ("entropy", (), True),
    ],
)
def test_list_aggregation_recovers_scalar_reductions(
    method: str, args: tuple[float, ...], observes_order: bool, validate_event: Any
) -> None:
    values = [True, False, None, True] if method in {"any", "all"} else [1, 1, 2, 5]
    frame = _round20_source("A", x=values, g=[0] * 4, w=[1, 0, 2, 3])
    items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    body = getattr(pl.element(), method)(*args)
    query = frame.select(out=items.list.agg(body))
    assert query.collect().height == 4
    facet = _validated_facet(query, validate_event)
    steps = _steps(facet, "out")
    if method == "len":
        assert _round20_refs(query, validate_event) == {"A.*", "A.g"}
    else:
        assert any(
            field == "x" and kind == "DIRECT" and subtype == "AGGREGATION"
            for field, kind, subtype, _ in steps
        )
    assert ("A.w" in _round20_refs(query, validate_event)) == observes_order


@pytest.mark.parametrize("mapping", ["group_to_rows", "join", "explode", "list"])
@pytest.mark.parametrize("operation", ["reverse", "shift"])
def test_positional_pairing_in_ordered_window_or_list_aggregation(
    mapping: Any, operation: str, validate_event: Any
) -> None:
    x, e = pl.col("x"), pl.element()
    for keys, reverse, shift in [([0, 1, 2], 14, 12), ([1, 0, 2], 21, 7)]:
        frame = _round20_source("A", x=[1, 2, 5], g=[0] * 3, w=keys)
        operand = e if mapping == "list" else x
        moved = operand.reverse() if operation == "reverse" else operand.shift(1)
        body = (moved * operand).sum()
        if mapping == "list":
            expr = x.over("g", order_by="w", mapping_strategy="join").list.agg(body)
        else:
            expr = body.over("g", order_by="w", mapping_strategy=mapping)
        query = frame.select(out=expr)
        expected = reverse if operation == "reverse" else shift
        assert query.collect()["out"].to_list() == [expected] * (1 if mapping == "explode" else 3)
        refs = {"A.g", "A.w", "A.x"}
        if mapping == "list":
            refs.add("A.*")
        assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize(
    ("values", "body", "uses_order"),
    [
        ([1, 2, 5], pl.element().sort().first(), False),
        ([-0.0, 0.0], pl.element().sort().first(), True),
        ([1, None, 5], pl.element().drop_nulls().first(), True),
        ([1, None, 5], pl.element().drop_nulls().last(), True),
        ([1], pl.element().item(), True),
    ],
)
def test_list_aggregation_scalar_value_and_height(
    values: list[int | float | None], body: pl.Expr, uses_order: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", x=values, g=[0] * len(values), w=list(range(len(values))))
    items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    query = frame.select(out=items.list.agg(body))
    assert query.collect().height == len(values)
    refs = {"A.*", "A.g", "A.x"} | ({"A.w"} if uses_order else set())
    assert _round20_refs(query, validate_event) == refs
    height = query.with_row_index("i").select(out=pl.col("i").max())
    assert height.collect().item() == len(values) - 1
    assert _round20_refs(height, validate_event) == {"A.*"}


def test_list_aggregation_min_with_null_propagation_retains_signed_zero_order(
    validate_event: Any,
) -> None:
    signs = set()
    for keys in ([0, 1], [1, 0]):
        frame = _round20_source("A", x=[-0.0, 0.0], g=[0, 0], w=keys)
        items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
        scalar = frame.select(out=1.0 / items.list.agg(pl.element().sort().first()))
        signs.update(scalar.collect()["out"].to_list())
        assert _round20_refs(scalar, validate_event) == {"A.*", "A.g", "A.w", "A.x"}
    assert signs == {float("inf"), float("-inf")}


@pytest.mark.parametrize(
    ("body", "expected", "masked"),
    [
        (pl.len().abs(), [2, 0, None], True),
        (pl.len() + 1, [3, 1, None], True),
        (pl.element().len().abs(), [2, 0, None], True),
        (pl.len().cast(pl.Int64), [2, 0, None], True),
        (pl.element().sum().abs(), [1, 0, None], False),
    ],
)
def test_list_aggregation_keeps_transformed_null_paths(
    body: pl.Expr, expected: list[int | None], masked: bool, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[[1, None], [], None])
    query = frame.select(out=pl.col("x").list.agg(body))
    assert query.collect()["out"].to_list() == expected
    steps = _steps(_validated_facet(query, validate_event), "out")
    assert ("x", "DIRECT", "IDENTITY", False) not in steps
    assert ("x", "DIRECT", "AGGREGATION", masked) in steps
    assert ("x", "DIRECT", "TRANSFORMATION", masked) in steps


@pytest.mark.parametrize(
    ("bodies", "length", "refs"),
    [
        ([pl.element().reverse()], 3, {"A.*", "A.g"}),
        ([pl.element().reverse()] * 2, 3, {"A.*", "A.g"}),
        ([pl.element().unique(maintain_order=True)], 2, {"A.*", "A.g", "A.x"}),
    ],
)
def test_inline_list_aggregation_chain_matches_projection(
    bodies: list[pl.Expr], length: int, refs: set[str], validate_event: Any
) -> None:
    frame = _round20_source("A", x=[3, 1, 3], g=[0] * 3, w=[1, 0, 2])
    inline = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    projected = frame.select(v=inline)
    for body in bodies:
        inline = inline.list.agg(body)
        projected = projected.select(v=pl.col("v").list.agg(body))
    inline_query = frame.select(out=inline.list.agg(pl.len()))
    projected_query = projected.select(out=pl.col("v").list.agg(pl.len()))
    collected = inline_query.collect()
    assert collected.equals(projected_query.collect())
    assert collected["out"].to_list() == [length] * 3
    assert _round20_refs(inline_query, validate_event) == refs
    assert _round20_refs(projected_query, validate_event) == refs
    assert (
        json.loads(inline_query.lineage.to_json())["fields"]
        == json.loads(projected_query.lineage.to_json())["fields"]
    )


@pytest.mark.parametrize(
    ("method", "args", "length"),
    [("reverse", (), 3), ("sort", (), 3), ("slice", (0, 2), 2), ("gather_every", (2,), 2)],
)
def test_list_aggregation_recovers_nested_list_receiver(
    method: str, args: tuple[int, ...], length: int, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[3, 1, 3], g=[0] * 3, w=[1, 0, 2])
    items = pl.col("x").over("g", order_by="w", mapping_strategy="join")
    nested = getattr(items.list, method)(*args)
    inline = frame.select(out=nested.list.agg(pl.len()))
    projected = frame.select(v=nested).select(out=pl.col("v").list.agg(pl.len()))
    collected = inline.collect()
    assert collected.equals(projected.collect())
    assert collected["out"].to_list() == [length] * 3
    assert _round20_refs(inline, validate_event) == {"A.*", "A.g"}
    assert (
        json.loads(inline.lineage.to_json())["fields"]
        == json.loads(projected.lineage.to_json())["fields"]
    )


def test_exact_self_sort_discards_only_order_dependencies(validate_event: Any) -> None:
    x = pl.col("x")
    for keys, pair, head in [([0, 1, 2], 4, 2), ([1, 0, 2], 6, 2), ([0, 2, 1], 6, 3)]:
        frame = _round20_source("A", x=[3, 2, 3], g=[0] * 3, w=keys)
        for body, first, uses_order in [
            (x.reverse().unique(maintain_order=True), 2, False),
            (x.reverse().reverse().unique().drop_nulls(), 2, False),
            (x.filter(x > 1).reverse().drop_nulls(), 2, False),
            (x.reverse() * x, pair, True),
            (x.head(2), head, True),
        ]:
            items = body.sort().over("g", order_by="w", mapping_strategy="join")
            query = frame.select(out=items.list.first())
            assert query.collect()["out"].to_list() == [first] * 3
            refs = {"A.*", "A.g", "A.x"} | ({"A.w"} if uses_order else set())
            assert _round20_refs(query, validate_event) == refs, body

    for keys, sign in [([0, 1], float("inf")), ([1, 0], float("-inf"))]:
        frame = _round20_source("A", x=[-0.0, 0.0], g=[0] * 2, w=keys)
        body = x.reverse().unique(maintain_order=True).sort()
        items = body.over("g", order_by="w", mapping_strategy="join")
        query = frame.select(out=1.0 / items.list.first())
        assert query.collect()["out"].to_list() == [sign] * 2
        assert _round20_refs(query, validate_event) == {"A.*", "A.g", "A.w", "A.x"}


def test_cumulative_eval_keeps_nested_list_aggregation_operands(validate_event: Any) -> None:
    x, y, e = pl.col("x"), pl.col("y"), pl.element()
    for weights, expected in [([0, 0], [3, 4]), ([0, 10], [3, 14])]:
        frame = _round20_source("A", x=[[1, 2], [4]], y=weights, w=[0, 1], unused=[0, 0])
        values = x.list.agg(e.reverse()).list.agg(e.sum()) + y
        query = frame.sort("w").select(out=values.cumulative_eval(e.max()))
        assert query.collect()["out"].to_list() == expected
        assert _round20_refs(query, validate_event) == {"A.w", "A.x", "A.y"}
        nested = frame.sort("w").select(
            out=values.cumulative_eval(e.max()).abs() + x.list.agg(e.len())
        )
        assert nested.collect()["out"].to_list() == [expected[0] + 2, expected[1] + 1]
        assert _round20_refs(nested, validate_event) == {"A.w", "A.x", "A.y"}

    lists = _round20_source("A", x=[[1, 2], [4]], y=[[0, 0], None])
    lengths = lists.select(out=(x.list.agg(e.reverse()) + y).list.len())
    assert lengths.collect()["out"].to_list() == [2, None]
    assert _round20_refs(lengths, validate_event) == {"A.x", "A.y"}


@pytest.mark.parametrize(
    ("body", "broadcasts"),
    [
        (pl.element().implode().list.agg(pl.lit(1)), True),
        (pl.element().implode().list.agg(pl.lit(1)).sum(), True),
        (pl.lit(1), True),
        (pl.lit(-1).abs(), True),
        (pl.lit(0.5).arctan().first(), False),
    ],
    ids=["nested", "reduced-nested", "literal", "transformed-literal", "opaque-receiver"],
)
def test_list_aggregation_height_keeps_unproven_broadcasts(
    body: pl.Expr, broadcasts: bool, validate_event: Any
) -> None:
    for lists, count in [([[1, 2], [3]], 3), ([[1, 2, 3], [4, 5, 6]], 6)]:
        frame = _round20_source("A", x=lists)
        values = frame.select(v=pl.col("x").list.agg(body))
        height = values.with_row_index("i").select(out=pl.col("i").max())
        expected = count if broadcasts else 2
        assert height.collect().item() == expected - 1
        assert _round20_refs(height, validate_event) == {"A.*", "A.x"}


@pytest.mark.parametrize(
    "transform",
    [
        lambda v: v.unique(maintain_order=True),
        lambda v: v.reverse(),
        lambda v: v.sort(),
        lambda v: v + 1,
        lambda v: v.cast(pl.Int32),
        lambda v: v.drop_nulls(),
        lambda v: v.slice(0, 3),
        lambda v: v.head(3),
        lambda v: v.tail(3),
        lambda v: v.shift(1),
    ],
    ids=[
        "stable-unique",
        "reverse",
        "sort",
        "add",
        "cast",
        "drop-nulls",
        "slice",
        "head",
        "tail",
        "shift",
    ],
)
def test_transformed_literal_series_keep_positional_alignment(
    transform: Any, validate_event: Any
) -> None:
    weights = transform(pl.lit(pl.Series([1, 2, 3])))
    x = pl.col("x")
    outcomes = [set(), set()]
    for keys in ([0, 1, 2], [1, 0, 2]):
        frame = _round20_source("A", x=[1, 2, 5], w=keys, g=[0, 0, 0])
        for i, (expr, refs) in enumerate(
            [
                ((weights * x.sort_by("w")).sum(), {"A.w", "A.x"}),
                ((weights * x).sum().over("g", order_by="w"), {"A.g", "A.w", "A.x"}),
            ]
        ):
            query = frame.select(out=expr)
            outcomes[i].add(query.collect()["out"][0])
            assert _round20_refs(query, validate_event) == refs
        constant = frame.sort("w").select(out=weights.sum())
        assert not _round20_refs(constant, validate_event)
    assert all(len(result) == 2 for result in outcomes)


def test_reverse_shares_alignment_and_cancels_but_shift_does_not(validate_event: Any) -> None:
    x, y = pl.col("x"), pl.col("y")
    results = [set() for _ in range(4)]
    for keys in permutations(range(3)):
        frame = _round20_source("A", x=[1, 2, 5], y=[2, 3, 4], g=[0] * 3, w=list(keys))
        for i, (pair, refs) in enumerate(
            [
                (x.reverse() * y.reverse(), {"A.g", "A.x", "A.y"}),
                (x.reverse() * x, {"A.g", "A.w", "A.x"}),
                (x.reverse().reverse() * x, {"A.g", "A.x"}),
                (x.shift(1) * y.shift(1), {"A.g", "A.w", "A.x", "A.y"}),
            ]
        ):
            query = frame.select(out=pair.sum().over("g", order_by="w"))
            collected = query.collect()["out"].to_list()
            assert collected == [collected[0]] * 3
            results[i].add(collected[0])
            assert _round20_refs(query, validate_event) == refs
    assert results == [{28}, {14, 21, 29}, {30}, {8, 22, 26}]


def test_list_length_masks_cast_receiver_paths(validate_event: Any) -> None:
    frame = _round20_source("A", x=pl.Series([[1, None], [], None], dtype=pl.List(pl.Int32)))
    receiver = pl.col("x").cast(pl.List(pl.Int64))
    for body in (
        receiver.list.agg(pl.len()).abs(),
        receiver.list.len().abs(),
        receiver.list.agg(pl.len().abs()),
    ):
        query = frame.select(out=body)
        assert query.collect()["out"].to_list() == [2, 0, None]
        steps = _validated_facet(query, validate_event)["fields"]["out"]["inputFields"][0][
            "transformations"
        ]
        assert [
            (step["type"], step["subtype"], step["masking"])
            for step in steps
            if step["description"] == "abs"
        ] == [("DIRECT", "TRANSFORMATION", True)]


@pytest.mark.parametrize("allow_empty", [False, True])
def test_list_item_keeps_value_lineage_without_changing_height(
    allow_empty: bool, validate_event: Any
) -> None:
    for lists in ([[], [1]], [[1], []]) if allow_empty else ([[1], [2]], [[2], [1]]):
        frame = _round20_source("A", x=lists)
        values = frame.select(out=pl.col("x").list.agg(pl.element().item(allow_empty=allow_empty)))
        assert values.collect()["out"].to_list() == [items[0] if items else None for items in lists]
        assert _round20_refs(values, validate_event) == {"A.x"}
        height = values.with_row_index("i").select(out=pl.col("i").max())
        assert height.collect().item() == 1
        assert _round20_refs(height, validate_event) == {"A.*"}


@pytest.mark.parametrize(
    ("method", "options"),
    [
        ("first", {"ignore_nulls": True}),
        ("last", {"ignore_nulls": True}),
        ("any", {"ignore_nulls": False}),
        ("all", {"ignore_nulls": False}),
        ("std", {"ddof": 0}),
        ("var", {"ddof": 0}),
        ("quantile", {"quantile": 0.5, "interpolation": "linear"}),
        ("skew", {"bias": False}),
        ("kurtosis", {"bias": False, "fisher": False}),
        ("entropy", {"base": 2.0, "normalize": False}),
    ],
)
def test_list_scalar_reducer_options_preserve_height(
    method: str, options: dict[str, Any], validate_event: Any
) -> None:
    values = [[False, None], [True]] if method in {"any", "all"} else [[1, 2, 5], [1, 3, None]]
    frame = _round20_source("A", x=values)
    query = frame.select(out=pl.col("x").list.agg(getattr(pl.element(), method)(**options)))
    height = query.with_row_index("i").select(out=pl.col("i").max())
    assert height.collect().item() == 1
    assert _round20_refs(height, validate_event) == {"A.*"}
    assert any(
        field == "x" and kind == "DIRECT" and subtype == "AGGREGATION"
        for field, kind, subtype, _ in _steps(_validated_facet(query, validate_event), "out")
    )


def test_reverse_does_not_cancel_across_different_frame_orders(validate_event: Any) -> None:
    x = pl.col("x")
    for keys, expected in [([0, 1, 2], 30), ([1, 0, 2], 17)]:
        frame = _round20_source("A", x=[1, 2, 5], w=[0, 1, 2], k=keys)
        query = (
            frame.sort("w")
            .with_columns(rx=x.reverse())
            .sort("k")
            .select(out=(pl.col("rx").reverse() * x).sum())
        )
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == {"A.k", "A.w", "A.x"}


@pytest.mark.parametrize(
    ("keys", "group", "filtered", "sliced", "indexed"),
    [([0, 1, 2, 3], 25, 111, 62, 42), ([3, 2, 0, 1], 20, 46, 72, 17)],
)
def test_materialized_reverse_respects_row_and_partition_boundaries(
    keys: list[int], group: int, filtered: int, sliced: int, indexed: int, validate_event: Any
) -> None:
    x = pl.col("x")
    rx = pl.col("rx").reverse()
    product = (rx * x).sum()
    frame = _round20_source(
        "A", x=[1, 2, 5, 10], g=[0, 0, 1, 1], w=keys, keep=[True, False, True, True]
    )
    ordered = frame.sort("w").with_columns(rx=x.reverse())
    with_index = ordered.with_row_index("i")
    renamed = ordered.select("rx", "x", "w").rename({"rx": "r"}).drop("w")
    for query, expected, refs in [
        (ordered.group_by("g").agg(out=product).sort("g"), [group] * 2, {"A.g", "A.w", "A.x"}),
        (ordered.select(out=product.over("g")), [group] * 4, {"A.g", "A.w", "A.x"}),
        (ordered.filter("keep").select(out=product), [filtered], {"A.keep", "A.w", "A.x"}),
        (ordered.slice(0, 3).select(out=product), [sliced], {"A.w", "A.x"}),
        (with_index.select(out=product), [130], {"A.x"}),
        (with_index.select(out=(rx * pl.col("i")).sum()), [indexed], {"A.w", "A.x"}),
        (renamed.select(out=(pl.col("r").reverse() * x).sum()), [130], {"A.x"}),
    ]:
        assert query.collect()["out"].to_list() == expected
        assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize(
    ("keys", "position", "literal"), [([0, 1, 2], 12, 20), ([1, 0, 2], 11, 19)]
)
def test_reverse_preserves_base_alignment(
    keys: list[int], position: int, literal: int, validate_event: Any
) -> None:
    frame = _round20_source("A", x=[1, 2, 5], y=[2, 3, 4], w=keys).sort("w")
    for other, expected, refs in [
        (pl.int_range(pl.len()), position, {"A.*", "A.w", "A.x"}),
        (pl.lit(pl.Series([1, 2, 3])), literal, {"A.w", "A.x"}),
        (pl.col("y"), 28, {"A.x", "A.y"}),
    ]:
        query = frame.with_columns(a=pl.col("x").reverse(), b=other.reverse()).select(
            out=(pl.col("a") * pl.col("b")).sum()
        )
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == refs


def test_reverse_preserves_distinct_expression_sorts(validate_event: Any) -> None:
    for keys, expected in [([0, 1, 2], 28), ([1, 0, 2], 27)]:
        frame = _round20_source("A", x=[1, 2, 5], y=[2, 3, 4], w=[0, 1, 2], k=keys)
        x = pl.col("x").sort_by("w", maintain_order=True).reverse()
        y = pl.col("y").sort_by("k", maintain_order=True).reverse()
        query = frame.with_columns(a=x, b=y).select(out=(pl.col("a") * pl.col("b")).sum())
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == {"A.k", "A.w", "A.x", "A.y"}


@pytest.mark.parametrize(
    ("body", "regular", "nullable", "empty_and_null"),
    [
        (pl.element().implode().list.agg(pl.element().sum()), [3, 3], [3, None], [0, None]),
        (pl.element().implode().list.agg(pl.len()), [2, 1], [2, None], [0, None]),
        (pl.lit(1).reverse(), [1, 1], [1, None], [1, None]),
        (pl.lit(1).sort(), [1, 1], [1, None], [1, None]),
        (pl.lit(1).unique(), [[1], [1]], [[1], None], [[1], None]),
        (pl.lit(1).first(), [1, 1], [1, None], [1, None]),
        (pl.lit(1).sum(), [1, 1], [1, None], [1, None]),
        (pl.lit(pl.Series([1, 2])).reverse(), [[2, 1], [2, 1]], [[2, 1], None], [[2, 1], None]),
    ],
    ids=["nested-sum", "nested-len", "reverse", "sort", "unique", "first", "sum", "series-reverse"],
)
def test_list_aggregation_preserves_height_for_anchored_bodies(
    body: pl.Expr,
    regular: list[Any],
    nullable: list[Any],
    empty_and_null: list[Any],
    validate_event: Any,
) -> None:
    for lists, expected in [
        ([[1, 2], [3]], regular),
        ([[1, 2], None], nullable),
        ([[], None], empty_and_null),
    ]:
        frame = _round20_source("A", x=pl.Series(lists, dtype=pl.List(pl.Int64)))
        values = frame.select(v=pl.col("x").list.agg(body))
        assert values.collect()["v"].to_list() == expected
        height = values.with_row_index("i").select(out=pl.col("i").max())
        assert height.collect().item() == 1
        assert _round20_refs(height, validate_event) == {"A.*"}


def test_list_aggregation_broadcast_keeps_the_nullable_list_height(validate_event: Any) -> None:
    frame = _round20_source("A", x=pl.Series([[], None], dtype=pl.List(pl.Int64)))
    for body in (pl.lit(1), pl.lit(-1).abs(), pl.lit(1) + pl.lit(2)):
        values = frame.select(v=pl.col("x").list.agg(body))
        assert values.collect().height == 0
        height = values.with_row_index("i").select(out=pl.col("i").max())
        assert _round20_refs(height, validate_event) == {"A.*", "A.x"}


@pytest.mark.parametrize(
    "receiver",
    [pl.lit(None).cast(pl.List(pl.Int64)), pl.lit([1, 2])],
    ids=["cast-null-list", "literal-list"],
)
def test_nested_literal_list_aggregation_broadcasts(receiver: pl.Expr, validate_event: Any) -> None:
    body = receiver.list.agg(pl.element().sum())
    for lists, expected in [([[1, 2], [3]], 2), ([[1, 2, 3], [4, 5, 6]], 5)]:
        frame = _round20_source("A", x=lists)
        height = (
            frame.select(v=pl.col("x").list.agg(body))
            .with_row_index("i")
            .select(out=pl.col("i").max())
        )
        assert height.collect().item() == expected
        assert _round20_refs(height, validate_event) == {"A.*", "A.x"}

    for groups, expected in [([0, 0, 0], 8), ([0, 1, 2], 2)]:
        frame = _round20_source("A", x=[1, 2, 3], g=groups)
        lists = pl.col("x").over("g", mapping_strategy="join")
        height = (
            frame.select(v=lists.list.agg(body)).with_row_index("i").select(out=pl.col("i").max())
        )
        assert height.collect().item() == expected
        # The display fallback for a literal list can also infer an element dependency.
        assert {"A.*", "A.g"} <= _round20_refs(height, validate_event)


@pytest.mark.parametrize(
    "method",
    [
        "slice",
        "head",
        "tail",
        "limit",
        "reverse",
        "sort",
        "unique",
        "first",
        "last",
        "sum",
        "drop_nulls",
        "drop_nans",
        "shift",
    ],
)
def test_literal_list_body_operations_keep_frame_height(method: str, validate_event: Any) -> None:
    args = {"slice": (0, 1), "head": (1,), "tail": (1,), "limit": (1,)}
    body = getattr(pl.lit(1), method)(*args.get(method, ()))
    for lists in ([[1, 2], [3]], [[1, 2, 3], [4, 5, 6]], [[], None]):
        frame = _round20_source("A", x=pl.Series(lists, dtype=pl.List(pl.Int64)))
        values = frame.select(v=pl.col("x").list.agg(body))
        height = values.select(out=pl.len())
        assert height.collect(optimizations=pl.QueryOptFlags.none()).item() == 2
        assert _round20_refs(height, validate_event) == {"A.*"}


@pytest.mark.parametrize("projected", [False, True], ids=["inline", "projected"])
@pytest.mark.parametrize(
    ("operation", "expected", "refs"),
    [
        ("window-range", (12, 11), {"A.*", "A.g", "A.w", "A.x"}),
        ("window-sort", (130, 129), {"A.g", "A.w", "A.x"}),
        ("window-reverse", (104, 104), {"A.g", "A.w", "A.x"}),
        ("window-cum-sum", (182, 182), {"A.g", "A.w", "A.x"}),
        ("range-shift", (25, 4), {"A.*", "A.w", "A.x"}),
        ("range-cum-count", (60, 35), {"A.*", "A.w", "A.x"}),
        ("range-unique", (42, 17), {"A.*", "A.w", "A.x"}),
        ("range-slice", (42, 17), {"A.*", "A.w", "A.x"}),
        ("sort-unique", (130, 45), {"A.*", "A.w", "A.x"}),
        ("sort-drop-nulls", (130, 45), {"A.w", "A.x"}),
        ("sort-head", (130, 45), {"A.w", "A.x"}),
        ("sort-reverse", (40, 105), {"A.w", "A.x"}),
        ("window-sum", (234, 234), {"A.g", "A.x"}),
        ("window-elementwise", (148, 148), {"A.g", "A.x"}),
    ],
)
def test_position_dependent_series_pairing(
    operation: str,
    expected: tuple[int, int],
    refs: set[str],
    projected: bool,
    validate_event: Any,
) -> None:
    x, idx = pl.col("x"), pl.int_range(pl.len())
    other = {
        "window-range": idx.over("g"),
        "window-sort": x.sort().over("g"),
        "window-reverse": x.reverse().over("g"),
        "window-cum-sum": x.cum_sum().over("g"),
        "range-shift": idx.shift(1),
        "range-cum-count": idx.cum_count(),
        "range-unique": idx.unique(maintain_order=True),
        "range-slice": idx.slice(0, pl.len()),
        "sort-unique": x.sort().unique(maintain_order=True),
        "sort-drop-nulls": x.sort().drop_nulls(),
        "sort-head": x.sort().head(4),
        "sort-reverse": x.sort().reverse(),
        "window-sum": x.sum().over("g"),
        "window-elementwise": (x + 1).over("g"),
    }[operation]
    for keys, result in zip(([0, 1, 2, 3], [3, 2, 0, 1]), expected, strict=True):
        frame = _round20_source("A", x=[1, 2, 5, 10], g=[0, 0, 1, 1], w=keys).sort("w")
        if projected:
            frame = frame.with_columns(other=other)
        query = frame.select(out=(x * (pl.col("other") if projected else other)).sum())
        assert query.collect().item() == result
        assert _round20_refs(query, validate_event) == refs


def test_standalone_window_sum_ignores_frame_sort(validate_event: Any) -> None:
    x = pl.col("x")
    for keys in ([0, 1, 2, 3], [3, 2, 0, 1]):
        frame = _round20_source("A", x=[1, 2, 5, 10], g=[0, 0, 1, 1], w=keys).sort("w")
        for body, total, refs in [
            (x.sort(), 18, {"A.g", "A.x"}),
            (pl.int_range(pl.len()), 2, {"A.*", "A.g"}),
        ]:
            query = frame.select(out=body.over("g").sum())
            assert query.collect().item() == total
            assert _round20_refs(query, validate_event) == refs


def test_constant_window_partition_keeps_reverse_domain(validate_event: Any) -> None:
    x = pl.col("x")
    for keys, reordered in [([0, 1, 2, 3], 130), ([3, 2, 0, 1], 104)]:
        frame = _round20_source("A", x=[1, 2, 5, 10], g=[0, 0, 1, 1], w=keys)
        ordered = frame.sort("w").with_columns(rx=x.reverse())
        product = (pl.col("rx").reverse() * x).sum()
        for constant in (pl.lit(0), pl.lit(0).first(), pl.lit(1) + pl.lit(2)):
            query = ordered.select(out=product.over(constant))
            assert query.collect()["out"].to_list() == [130] * 4
            assert _round20_refs(query, validate_event) == {"A.x"}
        ordered_window = ordered.select(out=product.over(pl.lit(0), order_by="x"))
        assert ordered_window.collect()["out"].to_list() == [reordered] * 4
        assert _round20_refs(ordered_window, validate_event) == {"A.w", "A.x"}


@pytest.mark.parametrize(
    "index",
    [pl.int_range(pl.len()), pl.int_range(0, pl.len()), pl.arange(0, pl.len())],
    ids=["implicit-start", "explicit-start", "arange"],
)
def test_frame_length_range_projection_preserves_other_columns(
    index: pl.Expr, validate_event: Any
) -> None:
    x, rx = pl.col("x"), pl.col("rx").reverse()
    for keys, weighted in [([0, 1, 2, 3], 42), ([3, 2, 0, 1], 17)]:
        frame = _round20_source("A", x=[1, 2, 5, 10], w=keys)
        projected = frame.sort("w").with_columns(rx=x.reverse()).select("x", "rx", idx=index)
        query = projected.select(out=(rx * x).sum())
        assert query.collect().item() == 130
        assert _round20_refs(query, validate_event) == {"A.x"}
        used = projected.select(out=(rx * pl.col("idx")).sum())
        assert used.collect().item() == weighted
        assert _round20_refs(used, validate_event) == {"A.*", "A.w", "A.x"}


def test_nonunit_range_step_can_change_frame_height(validate_event: Any) -> None:
    frame = _round20_source("A", x=[1, 2, 5, 10])
    query = frame.select(idx=pl.int_range(0, pl.len(), step=2)).select(out=pl.len())
    assert query.collect(optimizations=pl.QueryOptFlags.none()).item() == 2
    assert _round20_refs(query, validate_event) == {"A.*"}


@pytest.mark.parametrize(
    ("reverse", "w"), [(False, [0, 1, 2, 3]), (True, [3, 2, 0, 1])], ids=["ordered", "reordered"]
)
def test_group_to_rows_windows_keep_body_alignment(
    reverse: bool, w: list[int], validate_event: Any
) -> None:
    x, y, rx, i = map(pl.col, ("x", "y", "rx", "i"))
    source = _round20_source(
        "A", x=[1, 2, 5, 10], y=[3, 1, 7, 2], g=[0, 0, 1, 1], h=[0, 1, 0, 1], w=w
    )
    ordered = source.sort("w")
    projected = ordered.with_columns(rx=x.reverse(), i=pl.int_range(pl.len()))
    cases = [
        (source, y * x.sort_by("w").over("g"), (60, 62), {"g", "w", "x", "y"}),
        (source, x * x.sort_by("w").over("g"), (130, 129), {"g", "w", "x"}),
        (projected, rx.over(pl.lit(0)) * x, (40, 50), {"w", "x"}),
        (projected, i.over(pl.lit(0)) * x, (42, 17), {"*", "w", "x"}),
        (projected, rx.over("g") * x, (40, 50), {"g", "w", "x"}),
        (projected, i.over("g") * x, (42, 17), {"*", "g", "w", "x"}),
        (ordered, x.reverse().over("g") * y.reverse().over("g"), (60, 60), {"g", "x", "y"}),
        (ordered, x.reverse().over("g") * x, (104, 104), {"g", "w", "x"}),
        (ordered, x.sort().over("g") * y.sort().over("g"), (87, 87), {"g", "x", "y"}),
        (ordered, x * x.sort().over("g"), (130, 129), {"g", "w", "x"}),
        (ordered, x.sort().over("g") * y.sort().over("h"), (60, 41), {"g", "h", "w", "x", "y"}),
        (
            ordered.with_columns(x.cast(pl.Float64), y.cast(pl.Float64)),
            x.sort().over("g") * y.sort().over("g"),
            (87, 87),
            {"g", "w", "x", "y"},
        ),
    ]
    for frame, product, values, refs in cases:
        query = frame.select(out=product.sum())
        assert query.collect(optimizations=pl.QueryOptFlags.none()).item() == values[reverse]
        assert _round20_refs(query, validate_event) == {f"A.{ref}" for ref in refs}


@pytest.mark.parametrize("w", [[0, 1, 2, 3], [3, 2, 0, 1]])
def test_series_selection_inherits_operand_order(w: list[int], validate_event: Any) -> None:
    x, y = pl.col("x"), pl.col("y")
    frame = _round20_source("A", x=[1, 2, 5, 10], y=[3, 1, 7, 2], w=w).sort("w")
    for method, counts_rows in (
        (lambda expr: expr.unique(maintain_order=True), True),
        (lambda expr: expr.unique(maintain_order=False), True),
        (lambda expr: expr.drop_nulls(), False),
    ):
        paired = frame.select(out=(method(x.sort()) * method(y.sort())).sum())
        unpaired = frame.select(out=(x * method(x.sort())).sum())
        counts = {"A.*"} if counts_rows else set()
        assert _round20_refs(paired, validate_event) == {"A.x", "A.y"} | counts
        assert _round20_refs(unpaired, validate_event) == {"A.w", "A.x"} | counts

    paired = frame.select(
        out=(x.sort().unique(maintain_order=True) * y.sort().unique(maintain_order=True)).sum()
    )
    assert paired.collect().item() == 90
    unsorted = frame.select(
        out=(x.unique(maintain_order=True) * y.unique(maintain_order=True)).sum()
    )
    assert _round20_refs(unsorted, validate_event) == {"A.*", "A.w", "A.x", "A.y"}


@pytest.mark.parametrize(
    ("w", "values"), [([0, 1, 2, 3], [15, 3, 16, 17]), ([3, 2, 0, 1], [15, 3, 17, 16])]
)
def test_group_uniqueness_only_observes_order_for_first_and_last(
    w: list[int], values: list[int], validate_event: Any
) -> None:
    frame = _round20_source("A", x=[1, 2, 5, 10], y=[2, 2, 1, 2], g=[0, 0, 1, 1], w=w).sort("w")
    x, y = pl.col("x"), pl.col("y")
    for i, mask in enumerate(
        (y.is_unique(), y.is_duplicated(), y.is_first_distinct(), y.is_last_distinct())
    ):
        query = frame.select(out=(x * mask.over("g")).sum())
        assert query.collect().item() == values[i]
        assert _round20_refs(query, validate_event) == {"A.g", "A.x", "A.y"} | (
            {"A.w"} if i >= 2 else set()
        )


@pytest.mark.parametrize(
    ("unused", "expected", "refs"),
    [
        (pl.col("x"), (130, 130), {"A.x"}),
        (pl.lit(1), (18, 18), {"A.x"}),
        (pl.int_range(pl.len(), dtype=pl.Int16), (42, 17), {"A.*", "A.w", "A.x"}),
        (pl.lit(pl.Series([4, 3, 2, 1])), (30, 55), {"A.w", "A.x"}),
    ],
    ids=["column", "scalar", "narrow-index", "literal-series"],
)
def test_frame_height_select_keeps_unused_series_alignment_local(
    unused: pl.Expr, expected: tuple[int, int], refs: set[str], validate_event: Any
) -> None:
    x, rx = pl.col("x"), pl.col("rx").reverse()
    for w, weighted in zip(([0, 1, 2, 3], [3, 2, 0, 1]), expected, strict=True):
        frame = _round20_source("A", x=[1, 2, 5, 10], w=w).sort("w").with_columns(rx=x.reverse())
        projected = frame.select("x", "rx", unused=unused)
        query = projected.select(out=(rx * x).sum())
        assert query.collect().item() == 130
        assert _round20_refs(query, validate_event) == {"A.x"}
        used = projected.select(out=(rx * pl.col("unused")).sum())
        assert used.collect().item() == weighted
        assert _round20_refs(used, validate_event) == refs


_LITERAL_LIST = pl.lit(None).cast(pl.List(pl.Int64))


@pytest.mark.parametrize(
    "body",
    [
        _LITERAL_LIST.list.agg(pl.element().sum()).sum(),
        _LITERAL_LIST.head(1).list.agg(pl.element().sum()),
        pl.lit(1).shift(1, fill_value=0),
        pl.lit(1).gather_every(2),
        pl.lit(1).filter(pl.lit(True)),
    ],
    ids=["nested-sum", "nested-head", "shift-fill", "gather-every", "filter"],
)
def test_fixed_literal_list_aggregation_height(body: pl.Expr, validate_event: Any) -> None:
    for lists in ([[1, 2], [3]], [[1, 2, 3], [4, 5, 6]], [[], None]):
        frame = _round20_source("A", x=pl.Series(lists, dtype=pl.List(pl.Int64)))
        query = frame.select(v=pl.col("x").list.agg(body)).select(out=pl.len())
        assert (
            query.collect().item()
            == query.collect(optimizations=pl.QueryOptFlags.none()).item()
            == 2
        )
        assert _round20_refs(query, validate_event) == {"A.*"}


def test_frame_height_select_keeps_singleton_expansion_dependencies(validate_event: Any) -> None:
    for n in (2, 3):
        frame = _round20_source("A", x=[n])
        projected = frame.select("x", repeated=pl.repeat(0, pl.col("x").sum()))
        query = projected.select(out=pl.len())
        assert query.collect(optimizations=pl.QueryOptFlags.none()).item() == n
        assert _round20_refs(query, validate_event) == {"A.*", "A.x"}


@pytest.mark.parametrize(
    ("groups", "w", "expected"),
    [
        ([0, 0, 1], [0, 1, 2], [6, 6, 8]),
        ([0, 1, 0], [0, 1, 2], [10, 4, 10]),
        ([0, 0, 1], [2, 0, 1], [10, 4, 10]),
    ],
)
def test_grouped_reduction_over_positional_values(
    groups: list[int], w: list[int], expected: list[int], validate_event: Any
) -> None:
    frame = _round20_source("A", g=groups, w=w).sort("w")
    projected = frame.with_columns(z=pl.lit(pl.Series([2, 4, 8])))
    window = projected.select(out=pl.col("z").sum().over("g"))
    grouped = projected.group_by("g", maintain_order=True).agg(out=pl.col("z").sum())
    assert window.collect(optimizations=pl.QueryOptFlags.none())["out"].to_list() == expected
    assert grouped.collect()["out"].to_list() == list(dict.fromkeys(expected))
    for query in (window, grouped):
        assert _round20_refs(query, validate_event) == {"A.g", "A.w"}
    local_range = frame.select(out=pl.int_range(pl.len()).sum().over("g"))
    assert _round20_refs(local_range, validate_event) == {"A.*", "A.g"}
    row_index = frame.with_row_index("z").group_by("g").agg(out=pl.col("z").sum())
    assert _round20_refs(row_index, validate_event) == {"A.*", "A.g", "A.w"}
    for query in (
        frame.select(out=pl.lit(2).sum().over("g")),
        frame.group_by("g").agg(out=pl.lit(2).sum()),
    ):
        assert _round20_refs(query, validate_event) == set()


def test_projected_column_length_tracks_sibling_expansion(validate_event: Any) -> None:
    for n in (2, 3):
        frame = _round20_source("A", x=[3], n=[n])
        projected = frame.select(v=pl.col("x").reverse(), r=pl.repeat(0, pl.col("n").sum()))
        query = projected.select(out=pl.col("v").len(), witness=pl.col("r").sum())
        assert query.collect().row(0) == (n, 0)
        assert _round20_refs(query, validate_event) == {"A.*", "A.n"}


@pytest.mark.parametrize("w", [[0, 1, 2, 3], [3, 2, 0, 1]])
def test_shared_frame_sort_preserves_prior_column_pairing(
    w: list[int], validate_event: Any
) -> None:
    x, y, s = map(pl.col, ("x", "y", "s"))
    frame = _round20_source("A", x=[1, 2, 5, 10], y=[3, 1, 7, 2], k=[3, 2, 0, 1], w=w)
    staged = frame.with_columns(s=x.sort()).sort("w")
    common = staged.select(out=(s * y).sum())
    assert common.collect().item() == 60
    assert _round20_refs(common, validate_event) == {"A.x", "A.y"}

    earlier = frame.sort("k").with_columns(s=x.sort()).sort("w").select(out=(s * y).sum())
    assert earlier.collect().item() == 46
    assert _round20_refs(earlier, validate_event) == {"A.k", "A.x", "A.y"}
    new_positions = staged.select(out=(s * pl.int_range(pl.len())).sum())
    assert _round20_refs(new_positions, validate_event) == {"A.*", "A.w", "A.x"}


@pytest.mark.parametrize("w", [[0, 1, 2, 3], [3, 2, 0, 1]])
def test_window_scatter_pairing_uses_analyzed_permutation(
    w: list[int], validate_event: Any
) -> None:
    x, y = map(pl.col, ("x", "y"))
    source = _round20_source("A", x=[1, 2, 5, 10], y=[3, 1, 7, 2], g=[0, 0, 1, 1], w=w)
    sx = x.sort_by("w", maintain_order=True).over("g")
    sy = y.sort_by("w", maintain_order=True).over("g")
    for query, value in [
        (source.select(out=(sx * sy).sum()), 60),
        (source.sort("w").select(out=((x.sort() + 1).over("g") * y.sort().over("g")).sum()), 100),
    ]:
        assert query.collect().item() == value
        assert _round20_refs(query, validate_event) == {"A.g", "A.x", "A.y"}
    unpaired = source.select(out=(y * x.sort_by("w").over("g")).sum())
    assert _round20_refs(unpaired, validate_event) == {"A.g", "A.w", "A.x", "A.y"}


@pytest.mark.parametrize(
    ("w", "first_distinct"),
    [([0, 1, 2, 3], 16), ([3, 2, 0, 1], 17), ([3, 2, 1, 0], 17)],
)
def test_ordered_group_to_rows_undoes_order_for_equivariant_bodies(
    w: list[int], first_distinct: int, validate_event: Any
) -> None:
    x, y = map(pl.col, ("x", "y"))
    frame = _round20_source("A", x=[1, 2, 5, 10], y=[2, 2, 1, 2], g=[0, 0, 1, 1], w=w)
    for body, total, refs in [
        (y.is_unique(), 15, {"A.g", "A.x", "A.y"}),
        (y.is_duplicated(), 3, {"A.g", "A.x", "A.y"}),
        (y + 1, 49, {"A.g", "A.x", "A.y"}),
        (y.is_first_distinct(), first_distinct, {"A.g", "A.w", "A.x", "A.y"}),
    ]:
        query = frame.select(out=(x * body.over("g", order_by="w")).sum())
        assert query.collect().item() == total
        assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize(
    ("w", "ordered"),
    [([0, 1, 2], [False, False, True]), ([2, 1, 0], [True, False, False])],
)
def test_ordered_join_and_explode_windows_keep_equivariant_body_order(
    w: list[int], ordered: list[bool], validate_event: Any
) -> None:
    frame = _round20_source("A", y=[2, 2, 1], g=[0, 0, 0], w=w)
    mask = pl.col("y").is_unique()
    joined = frame.select(out=mask.over("g", order_by="w", mapping_strategy="join").list.first())
    exploded = frame.select(out=mask.over("g", order_by="w", mapping_strategy="explode"))
    assert joined.collect()["out"].to_list() == [ordered[0]] * 3
    assert exploded.collect()["out"].to_list() == ordered
    assert _round20_refs(joined, validate_event) == {"A.*", "A.g", "A.w", "A.y"}
    assert _round20_refs(exploded, validate_event) == {"A.g", "A.w", "A.y"}


@pytest.mark.parametrize(
    ("key", "refs"),
    [
        (pl.len(), {"A.x"}),
        (pl.col("x").sum(), {"A.x"}),
        (pl.lit(0), {"A.x"}),
        (pl.lit(0).first(), {"A.x"}),
    ],
    ids=["len", "sum", "literal", "first"],
)
def test_scalar_window_partition_preserves_reverse_alignment(
    key: pl.Expr, refs: set[str], validate_event: Any
) -> None:
    x = pl.col("x")
    for w in ([0, 1, 2, 3], [3, 2, 0, 1]):
        frame = _round20_source("A", x=[1, 2, 5, 10], w=w).sort("w").with_columns(rx=x.reverse())
        query = frame.select(out=(pl.col("rx").reverse() * x).sum().over(key))
        assert query.collect()["out"].to_list() == [130] * 4
        assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize(
    ("body", "expected", "refs"),
    [
        (pl.lit(1).over(pl.lit(0)), [2, 2, 2], {"A.*"}),
        (pl.lit([1, 2]).list.agg(pl.element().sum()).sum(), [2, 2, 2], {"A.*"}),
        (pl.lit([1, 2]).list.agg(pl.element().sum()), [3, 6, 1], {"A.*", "A.x"}),
        (pl.int_range(0, 2), [2, 2, 2], {"A.*"}),
        (pl.int_range(0, pl.len()), [2, 2, 2], {"A.*"}),
    ],
    ids=["window", "nested-reduction", "nested-broadcast", "fixed-range", "list-local-range"],
)
def test_list_aggregation_height_with_literal_and_generated_bodies(
    body: pl.Expr, expected: list[int], refs: set[str], validate_event: Any
) -> None:
    for lists, size in zip(
        ([[1, 2], [3]], [[1, 2, 3], [4, 5, 6]], [[], None]), expected, strict=True
    ):
        frame = _round20_source("A", x=pl.Series(lists, dtype=pl.List(pl.Int64)))
        query = frame.select(v=pl.col("x").list.agg(body)).select(out=pl.len())
        assert query.collect(optimizations=pl.QueryOptFlags.none()).item() == size
        assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("order", ["left", "left_right", "right", "right_left"])
def test_ordered_join_pairs_freshly_sorted_values_with_join_order(
    order: Any, validate_event: Any
) -> None:
    x, y = pl.col("x"), pl.col("y")
    for w, expected in [([1, 2, 3], 28), ([3, 2, 1], 19)]:
        left = _round20_source("A", k=[0, 1, 2], x=[1, 2, 4], y=[2, 3, 5], w=w)
        right = _round20_source("B", k=[0, 1, 2], w=w)
        if order.startswith("left"):
            left = left.sort("w")
        else:
            right = right.sort("w")
        query = left.join(right, on="k", how="left", maintain_order=order).select(
            out=(x.sort() * y).sum()
        )
        assert query.collect().item() == expected
        assert _round20_refs(query, validate_event) == {
            "A.k",
            "A.x",
            "A.y",
            "B.*",
            "B.k",
            "A.w" if order.startswith("left") else "B.w",
        }


@pytest.mark.parametrize(
    "singleton",
    [
        pl.col("x").head(1),
        pl.col("x").slice(0, 1),
        pl.col("x").reverse(),
        pl.int_range(0, 1),
        pl.lit(1),
        pl.col("x"),
    ],
    ids=["head", "slice", "reverse", "range", "literal", "column"],
)
def test_select_height_is_shared_by_broadcast_columns(
    singleton: pl.Expr, validate_event: Any
) -> None:
    for n in (2, 3):
        frame = _round20_source("A", x=[5], n=[n])
        projected = frame.select(v=singleton, r=pl.repeat(0, pl.col("n").sum()))
        query = projected.select(out=pl.col("v").len(), witness=pl.col("r").sum())
        assert query.collect().row(0) == (n, 0)
        for query in (
            query,
            projected.select(out=pl.len()),
            projected.with_row_index("i").select(out=pl.col("i").len()),
        ):
            assert query.collect(optimizations=pl.QueryOptFlags.none())[0, "out"] == n
            assert "A.n" in _round20_refs(query, validate_event)
        index_sum = projected.with_row_index("i").select(
            out=pl.col("i").sum(), witness=pl.col("r").sum()
        )
        assert index_sum.collect().row(0) == (n * (n - 1) // 2, 0)
        assert "A.n" in _round20_refs(index_sum, validate_event)


@pytest.mark.parametrize(
    "sibling",
    [pl.col("l").explode(), pl.col("l").list.agg(pl.lit(1))],
    ids=["explode", "list-aggregation"],
)
def test_select_height_tracks_list_expansion_in_sibling(
    sibling: pl.Expr, validate_event: Any
) -> None:
    for n in (2, 3):
        frame = _round20_source("A", x=[5], l=[list(range(n))])
        projected = frame.select(v=pl.col("x").head(1), r=sibling)
        query = projected.select(out=pl.col("v").len(), witness=pl.col("r").len())
        assert query.collect(optimizations=pl.QueryOptFlags.none()).row(0) == (n, n)
        assert "A.l" in _round20_refs(query, validate_event)


@pytest.mark.parametrize("w", [[1, 2, 3], [3, 2, 1]])
def test_group_reductions_pair_permuted_values_with_keys(w: list[int], validate_event: Any) -> None:
    x, z, g = map(pl.col, ("x", "z", "g"))
    a = _round20_source("A", x=[1, 2, 4], g=[0, 0, 1], w=w)
    pair = [3, 4] if w[0] == 1 else [6, 1]
    for frame in (
        a.with_columns(z=x.sort_by("w", maintain_order=True)),
        a.sort("w").with_columns(z=x.sort()),
    ):
        grouped = frame.group_by("g").agg(out=z.sum()).sort("g")
        window = frame.select("g", out=z.sum().over("g")).sort("g")
        assert grouped.collect()["out"].to_list() == pair
        assert window.collect()["out"].to_list() == [pair[0], pair[0], pair[1]]
        for query in (grouped, window):
            assert _round20_refs(query, validate_event) == {"A.g", "A.w", "A.x"}

    for frame, key in (
        (a.sort("w").with_columns(z=x), "g"),
        (
            a.with_columns(
                z=x.sort_by("w", maintain_order=True), g2=g.sort_by("w", maintain_order=True)
            ),
            "g2",
        ),
    ):
        grouped = frame.group_by(key).agg(out=z.sum()).sort(key)
        window = frame.select(key, out=z.sum().over(key)).sort(key)
        assert grouped.collect()["out"].to_list() == [3, 4]
        assert window.collect()["out"].to_list() == [3, 3, 4]
        assert "A.w" not in _round20_refs(grouped, validate_event)
        assert _round20_refs(window, validate_event) == {"A.g", "A.x"}


@pytest.mark.parametrize("w", [[1, 2, 3], [3, 2, 1]])
def test_group_reductions_only_observe_partitioned_inputs(
    w: list[int], validate_event: Any
) -> None:
    x, z = pl.col("x"), pl.col("z")
    frame = _round20_source("A", x=[1, None, 4], g=[0, 0, 1], w=w).sort("w")
    indexed = frame.with_row_index("z")
    projected = frame.with_columns(z=pl.int_range(3))
    for source, expr, expected, refs in [
        (frame, pl.int_range(3).sum(), [3, 3], set()),
        (frame, pl.int_range(pl.len()).sum(), [1, 0], {"A.*", "A.g"}),
        (projected, z.sum(), [1, 2] if w[0] == 1 else [3, 0], {"A.g", "A.w"}),
        (indexed, z.null_count(), [0, 0], set()),
        (indexed, z.has_nulls(), [False, False], set()),
        (projected, z.null_count(), [0, 0], set()),
        (frame, pl.len().null_count(), [0, 0], set()),
        (frame, pl.lit(1).has_nulls(), [False, False], set()),
        (frame, x.null_count(), [1, 0], {"A.*", "A.g", "A.x"}),
        (indexed, z.shift(1).null_count(), [1, 1], {"A.*", "A.g", "A.w"}),
    ]:
        grouped = source.group_by("g").agg(out=expr).sort("g")
        window = source.select("g", out=expr.over("g")).sort("g")
        assert grouped.collect(optimizations=pl.QueryOptFlags.none())["out"].to_list() == expected
        assert window.collect(optimizations=pl.QueryOptFlags.none())["out"].to_list() == [
            expected[0],
            expected[0],
            expected[1],
        ]
        for query in (grouped, window):
            assert _round20_refs(query, validate_event) == refs, expr


@pytest.mark.parametrize("values", [[2, 3], [0, 5], [None, 2]])
def test_list_aggregation_range_uses_element_values_for_inner_length_only(
    values: list[int | None], validate_event: Any
) -> None:
    frame = _round20_source("A", x=values)
    v = pl.col("v")
    projected = frame.select(v=pl.concat_list("x").list.agg(pl.int_range(pl.element().sum())))
    lengths = [value or 0 for value in values]
    assert projected.collect_schema()["v"] == pl.List(pl.Int64)
    assert projected.collect().height == len(values)
    # Polars 2.1 can repartition the raw list values in the optimized nullable case.
    assert projected.collect(optimizations=pl.QueryOptFlags.none())["v"].to_list() == [
        list(range(n)) for n in lengths
    ]
    for expr, expected, refs in [
        (v.len(), [2], {"A.*"}),
        (pl.len(), [2], {"A.*"}),
        (v.list.len(), lengths, {"A.x"}),
        (v.explode(empty_as_null=False).len(), [sum(lengths)], {"A.*", "A.x"}),
    ]:
        query = projected.select(out=expr)
        assert query.collect()["out"].to_list() == expected
        assert query.collect(optimizations=pl.QueryOptFlags.none())["out"].to_list() == expected
        assert _round20_refs(query, validate_event) == refs
    assert "A.x" in _round20_refs(projected.select(out=v.explode().len()), validate_event)


def test_select_broadcast_keeps_filtered_frame_height(validate_event: Any) -> None:
    for keep, height in [([True, True, False], 2), ([True, True, True], 3)]:
        frame = _round20_source("A", x=[2, 3, 4], keep=keep).filter("keep")
        projected = frame.select(v=pl.int_range(1), r=pl.col("x"))
        query = projected.select(out=pl.col("v").len(), witness=pl.col("r").sum())
        assert query.collect()[0, "out"] == height
        assert _round20_refs(query, validate_event) == {"A.*", "A.keep"}


@pytest.mark.parametrize(
    ("fixed", "height", "counts"),
    [
        (pl.int_range(3), 3, [1, 3]),
        (pl.lit(pl.Series([1, 2, 3])), 3, [1, 3]),
        (pl.int_range(0, 0), 0, [0, 1]),
    ],
    ids=["range", "series", "empty-range"],
)
def test_select_non_singleton_fixes_height(
    fixed: pl.Expr, height: int, counts: list[int], validate_event: Any
) -> None:
    for n in counts:
        frame = _round20_source("A", n=[n])
        projected = frame.select(v=fixed, r=pl.repeat(0, pl.col("n").sum()))
        for query in (
            projected.select(out=pl.col("v").len(), witness=pl.col("r").sum()),
            projected.select(out=pl.col("r").len(), witness=pl.col("v").sum()),
            projected.select(out=pl.len()),
        ):
            assert query.collect(optimizations=pl.QueryOptFlags.none())[0, "out"] == height
            assert _round20_refs(query, validate_event) == set()


def test_window_len_reads_partition_keys_on_fixed_height_frames(validate_event: Any) -> None:
    for n in (1, 2):
        frame = _round20_source("A", n=[n]).select(g=pl.int_range(4) % pl.col("n").max())
        for key, length, refs in [("g", 4 // n, {"A.n"}), (pl.lit(0), 4, set())]:
            for count in (pl.len(), pl.col("g").len()):
                query = frame.select(out=count.over(key))
                assert query.collect()["out"].to_list() == [length] * 4
                assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize("rolling", [False, True], ids=["dynamic", "rolling"])
@pytest.mark.parametrize("g", [None, "g"], ids=["index", "index-and-key"])
def test_index_groups_pair_permuted_values_with_keys(
    rolling: bool, g: str | None, validate_event: Any
) -> None:
    x, z = pl.col("x"), pl.col("z")
    for w in ([1, 2, 3], [3, 2, 1]):
        frame = _round20_source("A", t=[0, 1, 2], g=[0, 0, 0], x=[1, 2, 4], w=w)
        if rolling:
            expected = [1, 3, 6] if w[0] == 1 else [4, 6, 3]
        else:
            expected = [3, 4] if w[0] == 1 else [6, 1]
        sources = [(frame.with_columns(z=x.sort_by("w", maintain_order=True)), expected)]
        if w[0] == 1:
            sources.append((frame.sort("w").with_columns(z=x.sort()), expected))
        for source, values in sources:
            grouped = (
                source.rolling("t", period="2i", group_by=g)
                if rolling
                else source.group_by_dynamic("t", every="2i", group_by=g)
            )
            query = grouped.agg(out=z.sum()).sort("t")
            assert query.collect()["out"].to_list() == values
            assert _round20_refs(query, validate_event) == {"A.t", "A.w", "A.x"} | (
                {"A.g"} if g else set()
            )


def test_constant_windows_ignore_misaligned_partition_keys(validate_event: Any) -> None:
    for w in ([1, 2, 3], [3, 2, 1]):
        frame = _round20_source("A", x=[1, None, 4], g=[0, 0, 1], w=w)
        indexed = frame.sort("w").with_row_index("i")
        i = pl.col("i")
        for expr, expected, refs in [
            (i.null_count(), [0, 0, 0], set()),
            (i.has_nulls(), [False, False, False], set()),
            (pl.int_range(3).sum(), [3, 3, 3], set()),
            (pl.col("x").null_count(), [0, 1, 0], {"A.*", "A.g", "A.w", "A.x"}),
        ]:
            query = indexed.select(out=expr.over(["g", "i"]))
            assert query.collect()["out"].to_list() == expected
            assert _round20_refs(query, validate_event) == refs


def test_group_sum_checks_alignment_of_value_inputs(validate_event: Any) -> None:
    x = pl.col("x").sort_by("q")
    for w in ([1, 2, 3], [3, 2, 1]):
        frame = _round20_source("A", g=[0, 0, 1], t=[0, 1, 2], x=[1, 2, 4], w=w)
        frame = frame.with_columns(q=pl.col("t").sort_by("w", maintain_order=True))
        for expr, expected, refs in [
            (x.sum(), [3, 4], {"A.x"}),
            (x.first(), [1 if w[0] == 1 else 2, 4], {"A.g", "A.t", "A.w", "A.x"}),
        ]:
            query = frame.group_by("g").agg(out=expr).sort("g")
            assert query.collect()["out"].to_list() == expected
            assert _round20_refs(query, validate_event) == refs
        query = frame.cast({"x": pl.Float64}).group_by("g").agg(out=x.sum()).sort("g")
        assert query.collect()["out"].to_list() == [3.0, 4.0]
        assert _round20_refs(query, validate_event) == {"A.g", "A.t", "A.w", "A.x"}


@pytest.mark.parametrize(
    "body",
    [
        pl.int_range(0, pl.len()),
        pl.int_range(pl.len()),
        pl.repeat(0, pl.len()),
        pl.int_range(0, pl.element().len()),
    ],
    ids=["range-start-end", "range-end", "repeat", "element-len"],
)
def test_list_local_len_controls_inner_length_only(body: pl.Expr, validate_event: Any) -> None:
    for lists, lengths, exploded in [
        ([[1, 2], [3]], [2, 1], 3),
        ([[1, 2, 3], [4, 5, 6]], [3, 3], 6),
        ([[], None], [0, None], 1),
    ]:
        frame = _round20_source("A", l=pl.Series(lists, dtype=pl.List(pl.Int64)))
        projected = frame.select(v=pl.col("l").list.agg(body))
        v = pl.col("v")
        for expr, expected, refs in [
            (pl.len(), [2], {"A.*"}),
            (v.len(), [2], {"A.*"}),
            (v.list.len(), lengths, {"A.l"}),
            (v.explode(empty_as_null=False).len(), [exploded], {"A.*", "A.l"}),
        ]:
            query = projected.select(out=expr)
            assert query.collect(optimizations=pl.QueryOptFlags.none())["out"].to_list() == expected
            assert _round20_refs(query, validate_event) == refs


@pytest.mark.parametrize(
    ("operation", "expected", "membership"),
    [
        (lambda a: a.filter("keep").select("x", v=pl.int_range(2)), 5, "keep"),
        (lambda a: a.filter("keep").with_columns(v=pl.int_range(2)), 5, "keep"),
        (lambda a: a.explode("l", empty_as_null=False).select("x", v=pl.int_range(4)), 12, "l"),
    ],
    ids=["filter-select", "filter-with-columns", "explode"],
)
def test_fixed_projection_preserves_row_membership(
    operation: Any, expected: int, membership: str, validate_event: Any
) -> None:
    x, v = pl.col("x"), pl.col("v")
    frame = _round20_source("A", x=[2, 3, 4], keep=[True, True, False], l=[[0], [0, 1], [0]])
    projected = operation(frame)
    query = projected.select(out=x.sum(), witness=v.sum())
    assert query.collect()["out"].item() == expected
    assert _round20_refs(query, validate_event) == {"A.x", f"A.{membership}"}
    for count in (x.len(), v.len(), pl.len(), pl.col("i").len()):
        query = projected.with_row_index("i").select(out=count, witness=v.sum())
        assert query.collect()["out"].item() == (4 if membership == "l" else 2)
        assert _round20_refs(query, validate_event) == set()


def test_with_columns_broadcasts_to_the_output_height(validate_event: Any) -> None:
    x, n, v = pl.col("x"), pl.col("n"), pl.col("v")
    filtered = _round20_source("A", x=[2, 3, 4], keep=[True, True, False]).filter("keep")
    query = filtered.with_columns(v=pl.int_range(1)).select(out=v.len(), witness=x.sum())
    assert query.collect()["out"].item() == 2
    assert _round20_refs(query, validate_event) == {"A.*", "A.keep"}
    for k in (2, 3):
        frame = _round20_source("A", x=[1], n=[k])
        query = frame.with_columns(r=pl.repeat(0, n.sum())).select(
            out=x.len(), witness=pl.col("r").sum()
        )
        assert query.collect()["out"].item() == k
        assert _round20_refs(query, validate_event) == {"A.*", "A.n"}


@pytest.mark.parametrize("k", [2, 3])
def test_projection_height_for_unknown_and_fixed_expressions(k: int, validate_event: Any) -> None:
    x, n, m, idx = map(pl.col, ["x", "n", "m", "idx"])
    v, r = pl.col("v"), pl.col("r")
    singleton = pl.lit(pl.Series([[1, 2]])).list.agg(pl.element().sum())
    frame = _round20_source("A", x=[3, 2, 1], n=[k, 0, 0], m=[k, 1, 1], idx=[0, 1, 2])
    for expr, count, height, refs in [
        (singleton, k, k, {"A.n"}),
        (pl.lit(pl.Series([1, 2, 3])), 1, 3, set()),
        (pl.int_range(3), 1, 3, set()),
        (pl.repeat(1, 3), 1, 3, set()),
        (pl.linear_space(0, 1, 3), 1, 3, set()),
        (x.gather([0, 1, 2]), 1, 3, set()),
        (x.gather(pl.int_range(3)), 1, 3, set()),
        (pl.lit(0).sort_by(pl.int_range(3)), 1, 3, set()),
        (pl.int_range(3).sort_by(pl.int_range(3)), 1, 3, set()),
        (pl.struct(v=pl.int_range(3), q=pl.lit(0)).struct.field("v"), 1, 3, set()),
        (x.gather([0]), k, k, {"A.n"}),
        (x.gather(idx), 1, 3, {"A.*", "A.n"}),
        (pl.linear_space(0, 1, m.max()), 1, k, {"A.m", "A.n"}),
    ]:
        # Use a data-dependent singleton for the control cases.
        repeat = pl.repeat(0, n.sum() - (k - count))
        query = frame.select(v=expr, r=repeat).select(out=v.len(), witness=r.sum())
        assert query.collect()["out"].item() == height
        assert _round20_refs(query, validate_event) == refs, expr


@pytest.mark.parametrize("w", [[1, 2, 3], [3, 2, 1]])
def test_group_order_invariance_through_row_local_wrappers(
    w: list[int], validate_event: Any
) -> None:
    frame = _round20_source("A", g=[0, 0, 1], t=[0, 1, 2], x=[1, 2, 4], y=[3, 5, 7], w=w)
    frame = frame.with_columns(q=pl.col("t").sort_by("w", maintain_order=True))
    x = pl.col("x").sort_by("q")
    for expr, expected, refs in [
        (x.cast(pl.Int32).sum(), [3, 4], {"A.x"}),
        (x.cast(pl.Int128).sum(), [3, 4], {"A.x"}),
        (x.cast(pl.Duration("us")).sum().dt.total_microseconds(), [3, 4], {"A.x"}),
        ((x + 1).abs().sum(), [5, 5], {"A.x"}),
        (x.cast(pl.Float64).sum(), [3.0, 4.0], {"A.g", "A.t", "A.w", "A.x"}),
        (x.cast(pl.Int32).first(), [1 if w[0] == 1 else 2, 4], {"A.g", "A.t", "A.w", "A.x"}),
        (
            (x * pl.col("y")).sum(),
            [13 if w[0] == 1 else 11, 28],
            {"A.g", "A.t", "A.w", "A.x", "A.y"},
        ),
    ]:
        query = frame.group_by("g").agg(out=expr).sort("g")
        assert query.collect()["out"].to_list() == expected
        assert _round20_refs(query, validate_event) == refs, expr


@pytest.mark.parametrize("n", [1, 2, None])
def test_window_partition_on_a_broadcast_scalar(n: int | None, validate_event: Any) -> None:
    source = _round20_source("A", n=pl.Series([n], dtype=pl.Int64))
    g = pl.col("g")
    maximum = pl.col("n").max()
    fixed = source.select(g=maximum, r=pl.int_range(4)).with_columns(h=g + 1)
    for query, expected, refs in [
        (fixed.select(out=pl.len().over("g")), [4] * 4, set()),
        (fixed.select(out=g.len().over(["g", "h"])), [4] * 4, set()),
        (fixed.select(out=g.first().over("g")), [n] * 4, {"A.n"}),
        (source.with_columns(g=maximum).select(out=pl.len().over("g")), [1], {"A.*"}),
    ]:
        for options in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            assert query.collect(optimizations=options)["out"].to_list() == expected
        assert _round20_refs(query, validate_event) == refs


def test_vertical_concat_can_break_constant_partition_keys(validate_event: Any) -> None:
    n = pl.col("n")
    left = _round20_source("A", n=[1]).select(g=n.max(), r=pl.int_range(2))
    right = _round20_source("B", n=[2]).select(g=n.max(), r=pl.int_range(2))
    query = pl.concat([left, right]).select(out=pl.len().over("g"))
    assert query.collect()["out"].to_list() == [2, 2, 2, 2]
    assert _round20_refs(query, validate_event) == {"A.n", "B.n"}
