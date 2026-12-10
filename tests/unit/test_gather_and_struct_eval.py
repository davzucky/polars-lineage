from __future__ import annotations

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


def _field_refs(model: dict[str, Any], name: str) -> set[tuple[str, str]]:
    return {(dep["dataset"]["name"], dep["field"]) for dep in model["fields"][name]["input_fields"]}


def _dataset_refs(model: dict[str, Any]) -> set[tuple[str, str, str | None]]:
    return {
        (dep["dataset"]["name"], dep["field"], t["subtype"])
        for dep in model["dataset_lineage"]
        for t in dep["transformations"]
    }


# ---------------------------------------------------------------------------
# LazyFrame.gather(...)
# ---------------------------------------------------------------------------


def test_gather_per_column_identity_no_cross_pollution(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "b": [1, 2, 3]}).lineage.add_source(name="src")
    idxs = pl.LazyFrame({"idx": [2, 0]}).lineage.add_source(name="idx_src")

    model = _lineage(src.gather(idxs), validate_event)
    assert model["fields"]["a"]["confidence"] == "exact"
    assert model["fields"]["b"]["confidence"] == "exact"
    assert _field_refs(model, "a") == {("src", "a")}
    assert _field_refs(model, "b") == {("src", "b")}
    assert ("idx_src", "idx", "FILTER") in _dataset_refs(model)


def test_gather_index_variants_height_and_len(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "i": [0, 1, 2]}).lineage.add_source(name="src")
    other = pl.LazyFrame({"idx": [2, 0]}).lineage.add_source(name="idx_src")

    # Literal list [0, 2] -> fixed height 2 -> pl.len() has no deps
    m_list = _lineage(src.gather([0, 2]).select(pl.len()), validate_event)
    assert m_list["fields"]["len"]["confidence"] == "exact"
    assert _field_refs(m_list, "len") == set()

    # Empty list [] -> exact height 0 -> output cols and pl.len() have no deps
    m_empty = _lineage(src.gather([]).select("a", pl.len()), validate_event)
    assert m_empty["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_empty, "a") == set()
    assert _field_refs(m_empty, "len") == set()

    # Same-frame expression index -> dataset FILTER on src.i, pl.len() depends on src.*
    m_expr = _lineage(src.gather(pl.col("i") % 2).select(pl.len()), validate_event)
    assert m_expr["fields"]["len"]["confidence"] == "exact"
    assert _field_refs(m_expr, "len") == {("src", "*")}
    assert ("src", "i", "FILTER") in _dataset_refs(m_expr)

    # Other LazyFrame index -> pl.len() depends only on idx_src.*
    m_other = _lineage(src.gather(other).select(pl.len()), validate_event)
    assert m_other["fields"]["len"]["confidence"] == "exact"
    assert _field_refs(m_other, "len") == {("idx_src", "*")}
    assert ("idx_src", "idx", "FILTER") in _dataset_refs(m_other)


def test_gather_row_order_dependence_from_input_and_idxs(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "b": [3, 1, 2]}).lineage.add_source(name="src")
    idxs = pl.LazyFrame({"idx": [2, 0], "ord": [9, 1]}).lineage.add_source(name="idx_src")

    sorted_src = src.sort("b")
    sorted_idxs = idxs.sort("ord").select("idx")
    gathered = sorted_src.gather(sorted_idxs)

    # sum(a) depends on src.a, src.b (upstream order selects which rows sit at idx),
    # and idx_src.idx / idx_src.*, NOT idx_src.ord (order of indices does not change sum).
    m_sum = _lineage(gathered.select(pl.col("a").sum()), validate_event)
    sum_refs = _field_refs(m_sum, "a")
    assert ("src", "a") in sum_refs
    assert ("src", "b") in sum_refs
    assert ("idx_src", "idx") in sum_refs
    assert ("idx_src", "ord") not in sum_refs

    # first(a) depends on BOTH src.b and idx_src.ord.
    m_first = _lineage(gathered.select(pl.col("a").first()), validate_event)
    first_refs = _field_refs(m_first, "a")
    assert ("src", "a") in first_refs
    assert ("src", "b") in first_refs
    assert ("idx_src", "idx") in first_refs
    assert ("idx_src", "ord") in first_refs


def test_gather_null_on_oob_and_nullable_indices(validate_event: Any) -> None:
    src = (
        pl.LazyFrame({"a": [10, 20, 30]})
        .lineage.add_source(name="src")
        .filter(pl.col("a").is_not_null())
    )
    idxs = pl.LazyFrame({"idx": [0, 5]}).lineage.add_source(name="idx_src")
    idxs_nn = idxs.filter(pl.col("idx").is_not_null())

    # Non-null a, non-null idx, null_on_oob=False -> a.is_null() is always False
    m_strict_nn = _lineage(
        src.gather(idxs_nn, null_on_oob=False).select(pl.col("a").is_null()),
        validate_event,
    )
    assert _field_refs(m_strict_nn, "a") == set()

    # Non-null a, nullable idx, null_on_oob=False -> a.is_null() depends on idx_src.idx
    m_strict_null = _lineage(
        src.gather(idxs, null_on_oob=False).select(pl.col("a").is_null()),
        validate_event,
    )
    assert _field_refs(m_strict_null, "a") == {("idx_src", "idx")}

    # Non-null a, non-null idx, null_on_oob=True -> a.is_null() depends on idx_src.idx & src height
    m_oob = _lineage(
        src.gather(idxs_nn, null_on_oob=True).select(pl.col("a").is_null()),
        validate_event,
    )
    oob_refs = _field_refs(m_oob, "a")
    assert ("idx_src", "idx") in oob_refs
    assert ("src", "*") in oob_refs
    assert ("src", "a") in oob_refs

    # Downstream fill_null / drop_nulls with null_on_oob=True
    m_fill = _lineage(
        src.gather(idxs_nn, null_on_oob=True).select(pl.col("a").fill_null(-1)),
        validate_event,
    )
    assert ("idx_src", "idx") in _field_refs(m_fill, "a")
    assert ("src", "a") in _field_refs(m_fill, "a")

    m_drop = _lineage(
        src.gather(idxs_nn, null_on_oob=True).drop_nulls().select(pl.len()),
        validate_event,
    )
    drop_len = _field_refs(m_drop, "len")
    assert ("idx_src", "idx") in drop_len
    assert ("src", "*") in drop_len


def test_gather_with_row_index_and_downstream_filter(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "b": [1, 2, 3]}).lineage.add_source(name="src")
    idxs = pl.LazyFrame({"idx": [2, 0]}).lineage.add_source(name="idx_src")

    q = src.gather(idxs).with_row_index("pos").filter(pl.col("pos") > 0).select("a", "pos")
    model = _lineage(q, validate_event)
    assert model["fields"]["a"]["confidence"] == "exact"
    assert model["fields"]["pos"]["confidence"] == "exact"
    assert _field_refs(model, "a") == {("src", "a")}
    assert _field_refs(model, "pos") == set()


def test_gather_cache_and_zero_slice_interaction(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "i": [0, 1, 2]}).lineage.add_source(name="src")

    # Zero-sliced indices -> provably empty gather
    empty_idxs = src.slice(0, 0).select(pl.col("i"))
    model = _lineage(src.gather(empty_idxs).select("a", pl.len()), validate_event)
    assert model["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(model, "a") == set()
    assert _field_refs(model, "len") == set()

    # Zero-sliced upstream with null_on_oob=True -> all-null output, height from idxs
    other = pl.LazyFrame({"idx": [0, 1]}).lineage.add_source(name="idx_src")
    model_empty_in = _lineage(
        src.slice(0, 0).gather(other, null_on_oob=True).select("a", pl.len()),
        validate_event,
    )
    assert model_empty_in["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(model_empty_in, "a") == set()
    assert _field_refs(model_empty_in, "len") == {("idx_src", "*")}


def test_gather_same_frame_deduplicates_source_datasets(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "i": [0, 1, 2]}).lineage.add_source(
        name="events", uri="s3://bucket/events.parquet"
    )
    q = src.gather(pl.col("i") % 2).select("a")
    event = q.lineage.to_openlineage(
        event_time="2026-01-01T00:00:00Z",
        run_id="00000000-0000-0000-0000-000000000002",
    )
    validate_event(event)
    assert len(event["inputs"]) == 1
    assert event["inputs"][0]["name"] == "events.parquet"
    assert event["inputs"][0]["namespace"] == "s3://bucket"


# ---------------------------------------------------------------------------
# Expr.struct.with_fields(...) and Expr.struct.eval(...)
# ---------------------------------------------------------------------------


def test_struct_with_fields_exact_per_field_isolation(validate_event: Any) -> None:
    src = pl.LazyFrame({"i": [1, 2], "j": [3, 4], "k": [5, 6]}).lineage.add_source(name="src")
    s = pl.struct("i", "j").struct.with_fields((pl.field("i") + pl.col("k")).alias("z"))
    q = src.select(
        out_i=s.struct.field("i"),
        out_j=s.struct.field("j"),
        out_z=s.struct.field("z"),
    )
    model = _lineage(q, validate_event)
    for col in ("out_i", "out_j", "out_z"):
        assert model["fields"][col]["confidence"] == "exact"
    assert _field_refs(model, "out_i") == {("src", "i")}
    assert _field_refs(model, "out_j") == {("src", "j")}
    assert _field_refs(model, "out_z") == {("src", "i"), ("src", "k")}


def test_struct_with_fields_overwrite_vs_addition_and_unnest(validate_event: Any) -> None:
    src = pl.LazyFrame({"i": [1, 2], "j": [3, 4], "k": [5, 6]}).lineage.add_source(name="src")
    q = src.select(
        pl.struct("i", "j")
        .struct.with_fields(
            (pl.field("i") + pl.col("k")).alias("i"),  # overwrites i
            (pl.col("k") * 2).alias("z"),  # adds z
        )
        .alias("s")
    ).unnest("s")
    model = _lineage(q, validate_event)
    assert model["fields"]["i"]["confidence"] == "exact"
    assert model["fields"]["j"]["confidence"] == "exact"
    assert model["fields"]["z"]["confidence"] == "exact"
    assert _field_refs(model, "i") == {("src", "i"), ("src", "k")}
    assert _field_refs(model, "j") == {("src", "j")}
    assert _field_refs(model, "z") == {("src", "k")}


def test_struct_eval_select_variant_drops_untouched_fields(validate_event: Any) -> None:
    src = pl.LazyFrame({"i": [1, 2], "j": [3, 4], "k": [5, 6]}).lineage.add_source(name="src")
    q = src.select(
        pl.struct("i", "j")
        .struct.eval((pl.field("i") + 1).alias("only_i"), pl.col("k").alias("only_k"))
        .alias("s")
    )
    # Whole struct depends ONLY on i and k, NOT dropped field j!
    model_whole = _lineage(q, validate_event)
    assert model_whole["fields"]["s"]["confidence"] == "exact"
    assert _field_refs(model_whole, "s") == {("src", "i"), ("src", "k")}

    # Unnested fields are isolated
    model_unnest = _lineage(q.unnest("s"), validate_event)
    assert _field_refs(model_unnest, "only_i") == {("src", "i")}
    assert _field_refs(model_unnest, "only_k") == {("src", "k")}


def test_struct_eval_outer_null_propagation(validate_event: Any) -> None:
    src = pl.LazyFrame(
        {"cond": [True, False], "i": [1, 2], "j": [3, 4], "k": [10, 20]}
    ).lineage.add_source(name="src")

    nullable_struct = pl.when(pl.col("cond")).then(pl.struct("i", "j")).otherwise(None)
    for op in (
        nullable_struct.struct.with_fields(pl.col("k").alias("k")),
        nullable_struct.struct.eval(pl.col("k").alias("k")),
    ):
        q = src.select(
            k_val=op.struct.field("k"),
            s_null=op.is_null(),
            k_filled=op.struct.field("k").fill_null(0),
        )
        model = _lineage(q, validate_event)
        assert model["fields"]["k_val"]["confidence"] == "exact"
        assert model["fields"]["s_null"]["confidence"] == "exact"
        assert _field_refs(model, "k_val") == {("src", "cond"), ("src", "k")}
        assert _field_refs(model, "s_null") == {("src", "cond")}
        assert _field_refs(model, "k_filled") == {("src", "cond"), ("src", "k")}


def test_struct_eval_nested_struct_and_as_struct_cast_concat_list(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [1, 2], "b": [3, 4], "c": [5, 6], "d": [7, 8]}).lineage.add_source(
        name="src"
    )

    # Nested struct.with_fields inside struct.with_fields + as_struct + cast + concat_list
    inner = pl.struct(pl.field("a"), pl.field("b")).struct.with_fields(
        (pl.field("a") * 2).alias("a2")
    )
    outer = pl.struct("a", "b").struct.with_fields(
        inner.alias("nested"),
        pl.field("a").cast(pl.Float64).alias("af"),
        pl.concat_list(pl.field("b"), pl.col("c")).alias("lst"),
    )
    q = src.select(
        nested_a2=outer.struct.field("nested").struct.field("a2"),
        nested_b=outer.struct.field("nested").struct.field("b"),
        af=outer.struct.field("af"),
        lst=outer.struct.field("lst"),
    )
    model = _lineage(q, validate_event)
    for col in ("nested_a2", "nested_b", "af", "lst"):
        assert model["fields"][col]["confidence"] == "exact"
    assert _field_refs(model, "nested_a2") == {("src", "a")}
    assert _field_refs(model, "nested_b") == {("src", "b")}
    assert _field_refs(model, "af") == {("src", "a")}
    assert _field_refs(model, "lst") == {("src", "b"), ("src", "c")}


def test_struct_eval_multi_field_selector(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [1, 2], "b": [3, 4], "c": [5, 6]}).lineage.add_source(name="src")
    q = src.select(
        pl.struct("a", "b").struct.with_fields(pl.field(["a", "b"]) + 1).alias("s")
    ).unnest("s")
    model = _lineage(q, validate_event)
    assert model["fields"]["a"]["confidence"] == "exact"
    assert model["fields"]["b"]["confidence"] == "exact"
    assert _field_refs(model, "a") == {("src", "a")}
    assert _field_refs(model, "b") == {("src", "b")}


def test_struct_eval_in_group_by_and_window_over(validate_event: Any) -> None:
    src = pl.LazyFrame(
        {"g": [1, 1, 2], "i": [10, 20, 30], "j": [1, 2, 3], "k": [100, 200, 300]}
    ).lineage.add_source(name="src")

    # Window (.over)
    q_win = src.select(
        pl.struct("i", "j")
        .struct.with_fields((pl.field("i").sum() + pl.col("k")).alias("z"))
        .over("g")
        .alias("s")
    ).select(
        out_j=pl.col("s").struct.field("j"),
        out_z=pl.col("s").struct.field("z"),
    )
    m_win = _lineage(q_win, validate_event)
    assert m_win["fields"]["out_j"]["confidence"] == "exact"
    assert m_win["fields"]["out_z"]["confidence"] == "exact"
    assert ("src", "j") in _field_refs(m_win, "out_j")
    assert ("src", "i") not in _field_refs(m_win, "out_j")
    assert ("src", "k") not in _field_refs(m_win, "out_j")
    assert _field_refs(m_win, "out_z") >= {("src", "i"), ("src", "k"), ("src", "g")}

    # GroupBy
    q_gb = src.group_by("g").agg(
        pl.struct("i", "j")
        .struct.with_fields((pl.field("i").sum()).alias("s_i"))
        .first()
        .alias("s")
    )
    m_gb = _lineage(q_gb, validate_event)
    assert m_gb["fields"]["s"]["confidence"] == "exact"
    assert ("src", "i") in _field_refs(m_gb, "s")
    assert ("src", "j") in _field_refs(m_gb, "s")
    assert ("src", "k") not in _field_refs(m_gb, "s")


def test_struct_eval_height_and_broadcast_cardinality(validate_event: Any) -> None:
    src = pl.LazyFrame({"i": [1, 2, 3], "j": [4, 5, 6], "k": [10, 20, 30]}).lineage.add_source(
        name="src"
    )

    # Scalar receiver without outer column -> height 1 -> downstream pl.len() has no deps
    q_scalar = src.select(pl.struct("i", "j").first().struct.eval(pl.field("i").alias("x"))).select(
        pl.len()
    )
    assert q_scalar.collect().item() == 1
    m_scalar = _lineage(q_scalar, validate_event)
    assert _field_refs(m_scalar, "len") == set()

    # Scalar receiver WITH outer col("k") broadcasts to frame height -> pl.len() depends on src.*
    q_broadcast = src.select(
        pl.struct("i", "j").first().struct.eval(pl.field("i").sum().alias("s"), pl.col("k"))
    ).select(pl.len())
    assert q_broadcast.collect().item() == 3
    m_broadcast = _lineage(q_broadcast, validate_event)
    assert _field_refs(m_broadcast, "len") == {("src", "*")}


@pytest.mark.parametrize("field_name", ['a"b', "x\ny", 'a") + col("c'])
def test_struct_eval_special_character_field_names(field_name: str, validate_event: Any) -> None:
    src = pl.LazyFrame({field_name: [1, 2], "other": [3, 4], "c": [5, 6]}).lineage.add_source(
        name="src"
    )
    s = pl.struct(field_name, "other").struct.with_fields(
        (pl.field(field_name) + 1).alias("updated")
    )
    q = src.select(
        updated=s.struct.field("updated"),
        untouched=s.struct.field("other"),
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["updated"]["confidence"] == "exact"
    assert model["fields"]["untouched"]["confidence"] == "exact"
    assert _field_refs(model, "updated") == {("src", field_name)}
    assert _field_refs(model, "untouched") == {("src", "other")}


def test_struct_eval_with_opaque_udf_keeps_untouched_fields_exact(validate_event: Any) -> None:
    src = pl.LazyFrame({"i": [1, 2], "j": [3, 4], "k": [5, 6]}).lineage.add_source(name="src")
    s = pl.struct("i", "j").struct.with_fields(
        pl.field("i").map_elements(lambda x: x + 1, return_dtype=pl.Int64).alias("u")
    )
    q = src.select(
        out_j=s.struct.field("j"),
        out_u=s.struct.field("u"),
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["out_j"]["confidence"] == "exact"
    assert _field_refs(model, "out_j") == {("src", "j")}
    assert model["fields"]["out_u"]["confidence"] == "inferred"
    assert _field_refs(model, "out_u") == {("src", "i"), ("src", "j")}


def test_struct_eval_alongside_left_join_validation(validate_event: Any) -> None:
    left = pl.LazyFrame({"id": [1, 2], "i": [10, 20], "j": [30, 40]}).lineage.add_source(
        name="left"
    )
    right = pl.LazyFrame({"id": [1, 2], "r": [100, 200]}).lineage.add_source(name="right")

    q = (
        left.join(right, on="id", how="left", validate="1:1")
        .select(
            pl.struct("i", "j")
            .struct.with_fields((pl.field("i") + pl.col("r")).alias("z"))
            .alias("s")
        )
        .select(
            out_j=pl.col("s").struct.field("j"),
            out_z=pl.col("s").struct.field("z"),
            n=pl.len(),
        )
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["out_j"]["confidence"] == "exact"
    assert model["fields"]["out_z"]["confidence"] == "exact"
    assert _field_refs(model, "out_j") == {("left", "j")}
    assert _field_refs(model, "out_z") == {
        ("left", "i"),
        ("right", "r"),
        ("left", "id"),
        ("right", "id"),
        ("right", "*"),
    }
    # Validated 1:1 left join preserves left height even when StructEval + field() is present!
    assert _field_refs(model, "n") == {("left", "*")}


def test_struct_eval_group_by_null_count_and_window_sort_sum(validate_event: Any) -> None:
    src = pl.LazyFrame(
        {
            "g": [1, 1, 2],
            "s": [{"a": 10}, {"a": None}, {"a": 30}],
        }
    ).lineage.add_source(name="src")

    # Previously panicked in group_inputs because inner eval subexpressions
    # were not memoized in the outer scope.
    q_gb = src.group_by("g").agg(out=pl.col("s").struct.with_fields(c=pl.field("a").null_count()))
    m_gb = _lineage(q_gb, validate_event)
    assert m_gb["fields"]["out"]["confidence"] == "exact"
    assert ("src", "s") in _field_refs(m_gb, "out")
    assert ("src", "g") in _field_refs(m_gb, "out")

    q_win = src.select(out=pl.col("s").struct.with_fields(c=pl.field("a").sort().sum()).over("g"))
    m_win = _lineage(q_win, validate_event)
    assert m_win["fields"]["out"]["confidence"] == "exact"
    assert ("src", "s") in _field_refs(m_win, "out")
    assert ("src", "g") in _field_refs(m_win, "out")


def test_struct_eval_tracks_alignment_for_sorted_receiver_field(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [1, 2, 3], "b": [10, 20, 30], "k": [3, 1, 2]}).lineage.add_source(
        name="src"
    )
    q = src.select(
        out=pl.struct(a=pl.col("a").sort_by("k"), b=pl.col("b"))
        .struct.with_fields(c=pl.field("a") * pl.field("b"))
        .struct.field("c")
        .sum()
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["out"]["confidence"] == "exact"
    assert _field_refs(model, "out") == {("src", "a"), ("src", "b"), ("src", "k")}


def test_gather_order_propagates_to_with_row_index_hconcat_and_sort(
    validate_event: Any,
) -> None:
    src = pl.LazyFrame({"a": [10, 20, 30], "b": [1, 2, 3]}).lineage.add_source(name="src")
    idxs = pl.LazyFrame({"idx": [2, 0, 1]}).lineage.add_source(name="idxs")
    other = pl.LazyFrame({"x": [100, 200, 300]}).lineage.add_source(name="other")

    q_rn = src.gather(idxs).with_row_index("rn").select(out=pl.col("a") + pl.col("rn"))
    m_rn = _lineage(q_rn, validate_event)
    assert m_rn["fields"]["out"]["confidence"] == "exact"
    assert {("src", "a"), ("idxs", "idx")} <= _field_refs(m_rn, "out")

    q_hc = pl.concat([src.gather(idxs), other], how="horizontal").select(
        out=pl.col("a") + pl.col("x")
    )
    m_hc = _lineage(q_hc, validate_event)
    assert m_hc["fields"]["out"]["confidence"] == "exact"
    assert {("src", "a"), ("other", "x"), ("idxs", "idx")} <= _field_refs(m_hc, "out")

    q_sort = src.gather(idxs).select(out=pl.col("a").sort() + pl.col("b"))
    m_sort = _lineage(q_sort, validate_event)
    assert m_sort["fields"]["out"]["confidence"] == "exact"
    assert {("src", "a"), ("src", "b"), ("idxs", "idx")} <= _field_refs(m_sort, "out")


def test_struct_eval_filtered_receiver_empty_null_dependency(validate_event: Any) -> None:
    src = pl.LazyFrame({"g": [1, 1], "a": [10, 20], "f": [True, False]}).lineage.add_source(
        name="src"
    )
    q = src.group_by("g").agg(
        out=pl.struct("a")
        .filter(pl.col("f"))
        .struct.eval(m=pl.field("a").first())
        .struct.field("m")
        .is_null()
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["out"]["confidence"] == "exact"
    assert ("src", "f") in _field_refs(model, "out")


def test_struct_eval_propagates_left_join_gather_oob_and_shift_nullability(
    validate_event: Any,
) -> None:
    left = pl.LazyFrame({"k": [1, 2], "x": [10, 20]}).lineage.add_source(name="left")
    right = pl.LazyFrame({"k": [1], "s": [{"a": 100}]}).lineage.add_source(name="right")
    q_join = left.join(right, on="k", how="left").select(
        out=pl.col("s").struct.with_fields(c=pl.col("x")).struct.field("c")
    )
    m_join = _lineage(q_join, validate_event)
    assert m_join["fields"]["out"]["confidence"] == "exact"
    assert {("left", "x"), ("left", "k"), ("right", "k")} <= _field_refs(m_join, "out")

    src = pl.LazyFrame({"a": [1, 2]}).lineage.add_source(name="src")
    idxs = pl.LazyFrame({"idx": [0, 5]}).lineage.add_source(name="idxs")
    q_oob = (
        src.select(s=pl.struct("a"))
        .gather(idxs, null_on_oob=True)
        .select(out=pl.col("s").struct.with_fields(c=pl.lit(1)).struct.field("c"))
    )
    m_oob = _lineage(q_oob, validate_event)
    assert m_oob["fields"]["out"]["confidence"] == "exact"
    assert {("idxs", "idx"), ("src", "*")} <= _field_refs(m_oob, "out")

    q_shift = src.select(
        out=pl.struct("a")
        .shift(1)
        .struct.with_fields(c=pl.lit(1))
        .struct.field("c")
        .fill_null(pl.col("a"))
    )
    m_shift = _lineage(q_shift, validate_event)
    assert m_shift["fields"]["out"]["confidence"] == "exact"
    assert ("src", "a") in _field_refs(m_shift, "out")


def test_struct_eval_quote_paren_alias_cannot_spoof_udf_recovery(validate_event: Any) -> None:
    src = pl.LazyFrame({"s": [{"i": 1}], "a": [2], "b": [3]}).lineage.add_source(name="src")
    q = src.select(
        pl.col("s")
        .struct.eval(
            pl.col("a").alias('p").python_udf() + x'),
            pl.col("b").map_batches(lambda s: s + 1, return_dtype=pl.Int64).alias("u"),
            pl.lit(1).alias('q")'),
        )
        .alias("res")
    ).select(out_u=pl.col("res").struct.field("u"))
    model = _lineage(q, validate_event)
    assert model["fields"]["out_u"]["confidence"] == "inferred"
    assert ("src", "b") in _field_refs(model, "out_u")

    # Same attack via inline pl.struct(...) alias
    q_inline = src.select(
        pl.struct(
            pl.col("a").alias('p").python_udf() + x'),
            pl.col("b").map_batches(lambda s: s + 1, return_dtype=pl.Int64).alias("u"),
            pl.lit(1).alias('q")'),
        ).alias("res")
    ).select(out_u=pl.col("res").struct.field("u"))
    m_inline = _lineage(q_inline, validate_event)
    assert m_inline["fields"]["out_u"]["confidence"] == "inferred"
    assert ("src", "b") in _field_refs(m_inline, "out_u")


def test_struct_eval_named_series_literal_and_empty_alias_inside_as_struct(
    validate_event: Any,
) -> None:
    src = pl.LazyFrame({"i": [1, 2], "k": [10, 20]}).lineage.add_source(name="src")
    q = src.select(
        res=pl.struct("i").struct.with_fields(
            inner=pl.struct(
                pl.lit(pl.Series("x", [100, 200])),
                pl.col("k").alias(""),
            )
        )
    ).select(
        lit_x=pl.col("res").struct.field("inner").struct.field("x"),
        empty_k=pl.col("res").struct.field("inner").struct.field(""),
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["lit_x"]["confidence"] == "exact"
    assert model["fields"]["empty_k"]["confidence"] == "exact"
    assert _field_refs(model, "lit_x") == set()
    assert _field_refs(model, "empty_k") == {("src", "k")}


def test_struct_eval_chained_with_alias_and_cast_resolves_field_dtypes(
    validate_event: Any,
) -> None:
    src = pl.LazyFrame({"a": [1, 2], "w": [2, 1]}).lineage.add_source(name="src")
    q = (
        src.sort("w")
        .select(
            s=pl.struct(a=pl.col("a"))
            .alias("s0")
            .struct.with_fields(b=pl.field("a").cast(pl.String))
            .alias("s1")
            .struct.with_fields(c=pl.field("b").str.to_integer())
            .alias("s2")
        )
        .select(out=pl.col("s").struct.field("c").sort().first())
    )
    model = _lineage(q, validate_event)
    assert model["fields"]["out"]["confidence"] == "exact"
    # Integer self-sort is tie-safe and drops prior sort key `w`!
    assert _field_refs(model, "out") == {("src", "a")}


def test_custom_traverser_without_get_dtype_handles_field_gracefully() -> None:
    from polars_lineage import _native

    class _MockExprIR:
        def __init__(self, node: int, output_name: str) -> None:
            self.node = node
            self.output_name = output_name

    class _StructEvalNode:
        def __init__(self, expr: int, evaluation: list[Any], variant: str) -> None:
            self.expr = expr
            self.evaluation = evaluation
            self.variant = variant

    class _ColumnNode:
        def __init__(self, name: str) -> None:
            self.name = name

    class _SelectNode:
        def __init__(self, input_id: int, expr: list[Any]) -> None:
            self.input = input_id
            self.expr = expr

    class _DFScanNode:
        def __init__(self) -> None:
            self.df = pl.DataFrame({"s": [{"a": 1}]})._df
            self.projection = None
            self.selection = None

    _StructEvalNode.__name__ = "StructEval"
    _ColumnNode.__name__ = "Column"
    _SelectNode.__name__ = "Select"
    _DFScanNode.__name__ = "DataFrameScan"

    class _MockTraverser:
        # Deliberately omits get_dtype!
        def __init__(self) -> None:
            self._cur = 1

        def get_node(self) -> int:
            return self._cur

        def set_node(self, node: int) -> None:
            self._cur = node

        def get_inputs(self) -> list[int]:
            return [0] if self._cur == 1 else []

        def get_schema(self) -> dict[str, pl.DataType]:
            return {"s": pl.Struct({"a": pl.Int64})}

        def get_exprs(self) -> list[Any]:
            return [_MockExprIR(2, "s")] if self._cur == 1 else []

        def view_current_node(self) -> Any:
            return _SelectNode(0, [_MockExprIR(2, "s")]) if self._cur == 1 else _DFScanNode()

        def view_expression(self, expr_id: int) -> Any:
            if expr_id == 0:
                return _ColumnNode("s")
            if expr_id == 1:
                raise NotImplementedError("field")
            if expr_id == 2:
                return _StructEvalNode(0, [_MockExprIR(1, "b")], "with_fields")
            raise NotImplementedError("unknown")

    import json

    result = json.loads(_native.extract_lineage_json(_MockTraverser(), {}))
    assert "fields" in result
    assert result["fields"]["s"]["confidence"] == "inferred"


def test_struct_eval_swapped_struct_aliases_fall_back_conservatively(validate_event: Any) -> None:
    src = (
        pl.LazyFrame({"a": [1], "b": [2]})
        .lineage.add_source(name="src")
        .select(s=pl.struct("a", "b"))
    )
    swapped = pl.struct(b=pl.field("a"), a=pl.field("b"))

    # Nested inside an expression (resolved dtype unavailable): retain both candidates as inferred.
    q_nested = src.select(o=pl.col("s").struct.eval(z=swapped.struct.field("b")).struct.field("z"))
    assert q_nested.collect().to_dict(as_series=False) == {"o": [1]}
    m_nested = _lineage(q_nested, validate_event)
    assert m_nested["fields"]["o"]["confidence"] == "inferred"
    assert _field_refs(m_nested, "o") == {("src", "a"), ("src", "b")}

    # Top-level evaluation root (resolved Struct dtype available): exact mapping to `a`.
    q_top = src.select(
        o=pl.col("s").struct.eval(inner=swapped).struct.field("inner").struct.field("b")
    )
    assert q_top.collect().to_dict(as_series=False) == {"o": [1]}
    m_top = _lineage(q_top, validate_event)
    assert m_top["fields"]["o"]["confidence"] == "exact"
    assert _field_refs(m_top, "o") == {("src", "a")}


def test_struct_eval_sorted_receiver_null_mask_retains_sort_key(validate_event: Any) -> None:
    src = pl.LazyFrame(
        {"c": [False, True, True], "i": [1, 2, 3], "v": [10, 2, 4], "k": [2, 1, 3]}
    ).lineage.add_source(name="src")
    receiver = pl.when("c").then(pl.struct("i")).sort_by("k")

    q_eval = src.select(receiver.struct.eval(a=pl.col("v")).struct.field("a").sum())
    m_eval = _lineage(q_eval, validate_event)
    assert m_eval["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_eval, "a") == {("src", "c"), ("src", "k"), ("src", "v")}

    q_wf = src.select(receiver.struct.with_fields(a=pl.col("v")).struct.field("a").sum())
    m_wf = _lineage(q_wf, validate_event)
    assert m_wf["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_wf, "a") == {("src", "c"), ("src", "k"), ("src", "v")}

    # Reverse direction: unsorted nullable receiver with sorted outer column.
    unsorted_recv = pl.when("c").then(pl.struct("i"))
    q_rev = src.select(
        unsorted_recv.struct.eval(a=pl.col("v").sort_by("k")).struct.field("a").sum()
    )
    m_rev = _lineage(q_rev, validate_event)
    assert m_rev["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_rev, "a") == {("src", "c"), ("src", "k"), ("src", "v")}

    # Inner field shares receiver order, so sorting does not affect its sum.
    q_inner = src.select(receiver.struct.eval(a=pl.field("i")).struct.field("a").sum())
    m_inner = _lineage(q_inner, validate_event)
    assert m_inner["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_inner, "a") == {("src", "c"), ("src", "i")}


def test_struct_eval_scalar_receiver_with_reduced_outer_col_retains_frame_height(
    validate_event: Any,
) -> None:
    src = pl.LazyFrame({"i": [1, 2, 3], "k": [4, 5, 6]}).lineage.add_source(name="src")

    q_len = src.select(pl.struct("i").first().struct.eval(a=pl.col("k").sum())).select(pl.len())
    assert q_len.collect().to_dict(as_series=False) == {"len": [3]}
    m_len = _lineage(q_len, validate_event)
    assert m_len["fields"]["len"]["confidence"] == "exact"
    assert _field_refs(m_len, "len") == {("src", "*")}

    q_sum = src.select(
        pl.struct("i").first().struct.eval(a=pl.col("k").sum()).struct.field("a").sum()
    )
    m_sum = _lineage(q_sum, validate_event)
    assert m_sum["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_sum, "a") == {("src", "*"), ("src", "k")}

    # Without an outer column, a scalar receiver stays length 1.
    q_local = src.select(pl.struct("i").first().struct.eval(a=pl.field("i").sum())).select(pl.len())
    assert q_local.collect().to_dict(as_series=False) == {"len": [1]}
    m_local = _lineage(q_local, validate_event)
    assert m_local["fields"]["len"]["confidence"] == "exact"
    assert _field_refs(m_local, "len") == set()


def test_gather_all_null_indices_drop_upstream_rows_in_reductions(validate_event: Any) -> None:
    src = pl.LazyFrame({"a": [1, 2, 3], "ok": [True, False, True]}).lineage.add_source(name="src")

    q_scalar = src.filter("ok").gather(pl.lit(None, dtype=pl.Int64)).select(pl.col("a").sum())
    assert q_scalar.collect().to_dict(as_series=False) == {"a": [0]}
    m_scalar = _lineage(q_scalar, validate_event)
    assert m_scalar["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_scalar, "a") == set()

    q_series = (
        src.filter("ok")
        .gather(pl.lit(pl.Series([None, None], dtype=pl.Int64)))
        .select(pl.col("a").sum())
    )
    assert q_series.collect().to_dict(as_series=False) == {"a": [0]}
    m_series = _lineage(q_series, validate_event)
    assert m_series["fields"]["a"]["confidence"] == "exact"
    assert _field_refs(m_series, "a") == set()

    idx_src = pl.LazyFrame({"p": [True, False], "z": [1, 2]}).lineage.add_source(name="idx_src")
    q_dynamic = (
        src.filter("ok")
        .gather(idx_src.filter("p").select(pl.col("z").cast(pl.Null).cast(pl.Int64)))
        .select(pl.len())
    )
    m_dynamic = _lineage(q_dynamic, validate_event)
    assert m_dynamic["fields"]["len"]["confidence"] == "exact"
    assert _field_refs(m_dynamic, "len") == {("idx_src", "*"), ("idx_src", "p")}


def test_unused_multiline_nested_struct_field_preserves_udf_operand_recovery(
    validate_event: Any,
) -> None:
    src = pl.LazyFrame({"a": [1], "b": [2], "s": [{"x\ny": 3}]}).lineage.add_source(name="src")

    q_unused = src.select(o=pl.col("a").map_elements(lambda x: x, return_dtype=pl.Int64))
    m_unused = _lineage(q_unused, validate_event)
    assert m_unused["fields"]["o"]["confidence"] == "inferred"
    assert _field_refs(m_unused, "o") == {("src", "a")}

    # When the multiline nested field is actually used, fall back conservatively.
    q_used = src.select(
        o=pl.col("s").struct.field("x\ny").map_elements(lambda x: x, return_dtype=pl.Int64)
    )
    m_used = _lineage(q_used, validate_event)
    assert m_used["fields"]["o"]["confidence"] == "inferred"
    assert ("src", "s") in _field_refs(m_used, "o")
