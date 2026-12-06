import json
from datetime import date
from typing import Any

import polars as pl
import pytest
from polars_lineage import _native


def _steps(facet: dict[str, Any], field: str) -> set[tuple[str, str, str, bool]]:
    return {
        (dep["field"], step["type"], step["subtype"], step["masking"])
        for dep in facet["fields"][field]["inputFields"]
        for step in dep["transformations"]
    }


def _dataset_steps(facet: dict[str, Any]) -> set[tuple[str, str, str]]:
    return {
        (dep["name"], dep["field"], step["subtype"])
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
        ("t", "INDIRECT", "WINDOW", False),
        ("b", "INDIRECT", "WINDOW", False),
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


def test_explode_cardinality_is_retained_when_items_are_projected_out(
    validate_column_facet: Any,
) -> None:
    frame = pl.LazyFrame({"id": [1, 2], "items": [[1, 2], []]}).lineage.add_source(name="orders")
    exploded = frame.explode("items")
    count = exploded.select(pl.len()).lineage.column_lineage_facet()
    ids = exploded.select("id").lineage.column_lineage_facet()
    for facet in (count, ids):
        validate_column_facet(facet)
        assert _dataset_steps(facet) == {("orders", "items", "TRANSFORMATION")}
    assert _steps(count, "len") == {
        ("*", "DIRECT", "AGGREGATION", True),
        ("items", "INDIRECT", "TRANSFORMATION", False),
    }
    assert _steps(ids, "id") == {("id", "DIRECT", "IDENTITY", False)}


@pytest.mark.parametrize("separator", [None, "__"])
def test_unnest_infers_fields_when_member_provenance_was_lost(separator: str | None) -> None:
    frame = pl.LazyFrame({"a": [1], "b": [2], "unused": [3]})
    record = pl.struct("a", "b").cast(pl.Struct({"a": pl.Float64, "b": pl.Float64}))
    query = frame.select(record.alias("record"), "unused").unnest("record", separator=separator)
    fields = json.loads(query.lineage.to_json())["fields"]
    for field in ["a", "b"]:
        name = field if separator is None else f"record{separator}{field}"
        assert fields[name]["confidence"] == "inferred"
        assert {dep["field"] for dep in fields[name]["input_fields"]} == {"a", "b"}
    assert fields["unused"]["confidence"] == "exact"


@pytest.mark.parametrize(
    ("update", "expected"),
    [
        (pl.col("c"), {"record__a": {"record", "c"}, "record__c": {"record", "c"}}),
        (pl.field("a") + 1, {"record__a": {"record"}}),
    ],
)
def test_unnest_of_struct_with_fields_stays_inferred(
    update: pl.Expr, expected: dict[str, set[str]]
) -> None:
    frame = pl.LazyFrame({"record": [{"a": 1}], "c": [2], "unused": [3]})
    query = frame.with_columns(pl.col("record").struct.with_fields(update)).unnest(
        "record", separator="__"
    )
    fields = json.loads(query.lineage.to_json())["fields"]
    for name, inputs in expected.items():
        assert fields[name]["confidence"] == "inferred"
        assert {dep["field"] for dep in fields[name]["input_fields"]} == inputs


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


@pytest.mark.parametrize("keys", ["id", ["id", "value"]])
def test_merge_sorted(keys: str | list[str]) -> None:
    left = pl.LazyFrame({"id": [1], "value": [2]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"id": [3], "value": [4]}).lineage.add_source(name="right")
    facet = left.merge_sorted(right, key=keys).lineage.column_lineage_facet()
    assert {dep["name"] for dep in facet["fields"]["value"]["inputFields"]} == {"left", "right"}
    keys = [keys] if isinstance(keys, str) else keys
    assert _dataset_steps(facet) == {
        (source, key, "SORT") for source in ["left", "right"] for key in keys
    }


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
    assert _steps(facet, "y") == {("y", "DIRECT", "AGGREGATION", True)}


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
        for name in reductions
    }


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
