"""Column lineage for Polars query plans."""

from ._native import __version__, core_version
from ._plan_shape import install_zero_slice_markers as _install_zero_slice_markers
from .namespace import (
    LazyFrameLineageNamespace,
    clear_registry,
    column_lineage_facet,
    extract,
    to_dot,
    to_json,
    to_markdown,
    to_openlineage,
    to_openlineage_json,
)

_install_zero_slice_markers()

__all__ = [
    "LazyFrameLineageNamespace",
    "__version__",
    "clear_registry",
    "column_lineage_facet",
    "core_version",
    "extract",
    "to_dot",
    "to_json",
    "to_markdown",
    "to_openlineage",
    "to_openlineage_json",
]
