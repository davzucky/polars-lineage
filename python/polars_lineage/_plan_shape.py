"""Preserve explicit zero slices through Polars' DSL-to-IR conversion."""

from collections.abc import Callable
from functools import wraps
from operator import index
from typing import Any, SupportsIndex

import polars as pl


def _mark_zero_slice(sliced: Any, length: int | None) -> Any:
    if length != 0:
        return sliced
    # Retain the native slice's schema validation and execution behavior.
    # The redundant false filter survives an unoptimized visit.
    marker = pl.lit(False).alias("__polars_lineage_zero_slice__")
    return sliced.filter(marker._pyexpr)


def _preserve_zero_slice(method: Callable[..., Any]) -> Callable[..., Any]:
    if getattr(method, "_polars_lineage_zero_slice", False):
        return method

    @wraps(method)
    def slice_plan(ldf: Any, offset: SupportsIndex, len: SupportsIndex | None = None) -> Any:
        length = None if len is None else index(len)
        return _mark_zero_slice(method(ldf, offset, length), length)

    @wraps(method)
    def tail_plan(ldf: Any, n: SupportsIndex) -> Any:
        length = index(n)
        return _mark_zero_slice(method(ldf, length), length)

    wrapped = tail_plan if method.__name__ == "tail" else slice_plan
    setattr(wrapped, "_polars_lineage_zero_slice", True)
    return wrapped


def install_zero_slice_markers() -> None:
    ldf_type = type(pl.LazyFrame()._ldf)
    for name in ("slice", "tail"):
        setattr(ldf_type, name, _preserve_zero_slice(getattr(ldf_type, name)))


def _visit(frame: pl.LazyFrame) -> Any:
    flags = pl.QueryOptFlags.none()
    return frame._ldf.with_optimizations(flags._pyoptflags).visit()
