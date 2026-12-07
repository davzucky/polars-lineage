"""Inspect in-memory scan identity without serializing a Polars query."""

from typing import Any

import polars as pl


def _scan_identity_probe(frame: pl.LazyFrame) -> Any:
    # Different projections keep the two branches of the probe separate.
    marker = "__polars_lineage_probe"
    probe = pl.concat(
        [frame.select(pl.all().exclude(marker), pl.lit(i).alias(marker)) for i in range(2)]
    )
    flags = pl.QueryOptFlags.none()
    flags.comm_subplan_elim = True
    return probe._ldf.with_optimizations(flags._pyoptflags).visit()
