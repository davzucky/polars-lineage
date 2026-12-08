"""Access the Polars node visitor with optimizations disabled."""

import builtins
import re
from types import FunctionType
from typing import Any

import polars as pl


def _visit(frame: pl.LazyFrame) -> Any:
    flags = pl.QueryOptFlags.none()
    return frame._ldf.with_optimizations(flags._pyoptflags).visit()


def _visit_resolved(frame: pl.LazyFrame) -> tuple[Any, Any, int]:
    """Keep the resolved arenas available for both traversal and display."""
    flags = pl.QueryOptFlags.none()
    # Use a fresh arena so repeated exports keep the same source IDs.
    ldf: Any = frame._ldf
    needs_schema_pipe = ldf._node_name() in ("Sink", "IR")
    if needs_schema_pipe:
        # A terminal sink, including one already wrapped in cached IR,
        # cannot be a cache input. The private schema pipe returns the
        # original plan at the root and leaves one empty arena entry.
        private = pl.LazyFrame().pipe_with_schema(lambda *_: frame)._ldf
    else:
        private = ldf.cache()
    resolved = private.with_optimizations(flags._pyoptflags)
    resolved.collect_schema()
    visitor = None
    stop = "polars-lineage finished inspecting the plan"

    def capture(node_traverser: Any, *_: Any) -> None:
        nonlocal visitor
        visitor = node_traverser
        # Polars gives the callback ownership of the arenas until it returns.
        # Aborting here retains them and prevents starting physical execution.
        raise RuntimeError(stop)

    try:
        resolved.collect("in-memory", capture)
    except pl.exceptions.ComputeError as exc:
        if visitor is None or stop not in str(exc):
            raise
    if visitor is None:
        raise RuntimeError("Polars did not provide a plan visitor")
    if not needs_schema_pipe:
        visitor.set_node(visitor.view_current_node().input)
    return visitor, resolved, int(needs_schema_pipe)


def _import_without_pickling(name: str, *args: Any, **kwargs: Any) -> Any:
    if name in ("pickle", "cloudpickle"):
        raise ImportError("plan metadata recovery skips Python pickling")
    return builtins.__import__(name, *args, **kwargs)


def _call(obj: Any, method: str, *args: Any) -> Any:
    return getattr(obj, method)(*args)


# PyImport_Import consults the calling frame's builtins. This guard also
# covers Sink.payload, which Polars serializes inside view_current_node().
_metadata_call = FunctionType(
    _call.__code__,
    {"__builtins__": dict(vars(builtins), __import__=_import_without_pickling)},
)


def _serialize_plan(ldf: Any, method: str, writer: Any) -> None:
    _metadata_call(ldf, method, writer)


def _ipc_physical_options(
    resolved: Any, fields: list[str]
) -> tuple[str | None, str | None, bool] | None:
    """Read generated columns from a single IPC reader when its credentials hide the DSL."""
    # DOT escapes label separators the same way as embedded newlines. Only
    # accept complete reader records whose projected width matches the IR.
    if not fields or any("\r" in name or "\n" in name for name in fields):
        return None
    graph: str = resolved.to_dot_streaming_phys(False)
    scans = re.findall(r'^(\d+) \[label="multi-scan\[ipc\](.*?)"\];$', graph, re.MULTILINE)
    if len(scans) != 1:
        return None
    scan_id, label = scans[0]

    # Polars inserts the index first and appends the file path last. Match
    # their exact schema names, including any quoted DOT punctuation.
    def label_name(name: str) -> str:
        return re.escape(name.replace("\\", r"\\").replace('"', r"\""))

    reader = re.fullmatch(
        r"\\n\d+ sources?\\nproject: (\d+) total, \d+ from file"
        rf"(?:\\nrow index: name: ({label_name(fields[0])}), offset: (?:Some\(\d+\)|\d+))?"
        rf"(?:\\nfile path column: ({label_name(fields[-1])}))?"
        r"(?:\\nslice: offset: -?\d+, len: \d+)?(?:\\nhive: (\d+) columns?)?",
        label,
    )
    if reader is None:
        return None
    width, index, path, hive = reader.groups()
    if index is None and int(width) + 1 == len(fields):
        # The streaming planner can put the reader's index in its own node.
        name = re.escape(fields[0])
        row_node = re.search(
            rf'^(\d+) \[label="with-row-index\\nname: {name}\\noffset: Some\(\d+\)"\];$',
            graph,
            re.MULTILINE,
        )
        if row_node is None or f"{scan_id} -> {row_node[1]};" not in graph.splitlines():
            return None
        index = name
    elif int(width) != len(fields):
        return None
    return (
        fields[0] if index is not None else None,
        fields[-1] if path is not None else None,
        bool(hive and int(hive)),
    )
