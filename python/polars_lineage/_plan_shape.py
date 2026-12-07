"""Access the Polars node visitor with optimizations disabled."""

from typing import Any

import polars as pl


def _visit(frame: pl.LazyFrame) -> Any:
    flags = pl.QueryOptFlags.none()
    return frame._ldf.with_optimizations(flags._pyoptflags).visit()
