"""Access the Polars node visitor with optimizations disabled."""

import builtins
import io
import re
from functools import cache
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
    resolved: Any, schemas: dict[int, list[str]]
) -> dict[int, tuple[str | None, str | None, bool]]:
    """Match physical readers to IR schemas without relying on DOT node order."""
    graph: str = resolved.to_dot_streaming_phys(False)
    scans = re.findall(r'^(\d+) \[label="multi-scan\[ipc\](.*?)"\];$', graph, re.MULTILINE)
    if len(scans) != len(schemas):
        return {}
    edges = set(graph.splitlines())

    @cache
    def indexed_scans(name: str) -> set[str]:
        nodes = re.findall(
            rf'^(\d+) \[label="with-row-index\\nname: {re.escape(name)}'
            r'\\noffset: Some\(\d+\)"\];$',
            graph,
            re.MULTILINE,
        )
        return {
            scan_id for scan_id, _ in scans if any(f"{scan_id} -> {n};" in edges for n in nodes)
        }

    def match(
        scan_id: str, label: str, fields: tuple[str, ...]
    ) -> tuple[str | None, str | None, bool] | None:
        if not fields:
            return None

        def label_name(name: str) -> str:
            return re.escape(name.replace("\\", r"\\").replace('"', r"\"").replace("\n", r"\n"))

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
            # Standalone with-row-index nodes render the raw name, including newlines.
            if scan_id not in indexed_scans(fields[0]):
                return None
            index = fields[0]
        elif int(width) != len(fields):
            return None
        return (
            fields[0] if index is not None else None,
            fields[-1] if path is not None else None,
            bool(hive and int(hive)),
        )

    fields_by_id = {i: tuple(fields) for i, fields in schemas.items()}
    matches: dict[tuple[str, ...], set[tuple[str | None, str | None, bool]]] = {
        fields: set() for fields in fields_by_id.values()
    }
    for scan_id, label in scans:
        matched = False
        for fields in matches:
            options = match(scan_id, label, fields)
            if options is not None:
                matched = True
                matches[fields].add(options)
        if not matched:
            return {}
    result = {}
    for i, fields in fields_by_id.items():
        candidates = matches[fields]
        generated = {(index, path) for index, path, _ in candidates}
        if len(generated) == 1:
            index, path = generated.pop()
            result[i] = index, path, any(hive for _, _, hive in candidates)
    return result


def _dtype_inspection(dtype: Any) -> tuple[str | None, bool]:
    """Return (immediate_verdict, needs_value_scan)."""
    if isinstance(dtype, pl.Object):
        return ("unverified", False)
    if isinstance(dtype, (pl.String, pl.Binary, pl.Categorical, pl.Enum)):
        return (None, True)
    if isinstance(dtype, (pl.List, pl.Array)):
        inner = dtype.inner
        return _dtype_inspection(inner) if inner is not None else ("unverified", False)
    if isinstance(dtype, pl.Struct):
        needs_scan = False
        for field in dtype.fields:
            if (
                '"' in field.name
                or "\n" in field.name
                or "\r" in field.name
                or field.name.endswith("\\")
            ):
                return ("unsafe_quote", False)
            verdict, scan = _dtype_inspection(field.dtype)
            if verdict is not None:
                return (verdict, False)
            needs_scan = needs_scan or scan
        return (None, needs_scan)
    return (None, False)


def _ipc_series_display_safety(data: bytes) -> str:
    """Classify a serialized literal IPC stream as 'safe', 'unsafe_quote', or 'unverified'."""
    try:
        df = pl.read_ipc_stream(io.BytesIO(data))
    except Exception:
        return "unverified"
    if df.width != 1:
        return "unverified"
    series = df.to_series(0)
    verdict, needs_scan = _dtype_inspection(series.dtype)
    if verdict is not None:
        return verdict
    if not needs_scan:
        return "safe"
    budget = 4096
    if series.len() > budget:
        return "unverified"
    remaining = budget
    stack: list[Any] = [series]
    while stack:
        item = stack.pop()
        if isinstance(item, pl.Series):
            n = item.len()
            if n > remaining:
                return "unverified"
            remaining -= n
            for i in range(n):
                val = item[i]
                if isinstance(val, str):
                    if '"' in val or "\n" in val or "\r" in val or val.endswith("\\"):
                        return "unsafe_quote"
                elif isinstance(val, bytes):
                    if b'"' in val or b"\n" in val or b"\r" in val or val.endswith(b"\\"):
                        return "unsafe_quote"
                elif isinstance(val, (pl.Series, list, dict)):
                    stack.append(val)
        elif isinstance(item, list):
            n = len(item)
            if n > remaining:
                return "unverified"
            remaining -= n
            for val in item:
                if isinstance(val, str):
                    if '"' in val or "\n" in val or "\r" in val or val.endswith("\\"):
                        return "unsafe_quote"
                elif isinstance(val, bytes):
                    if b'"' in val or b"\n" in val or b"\r" in val or val.endswith(b"\\"):
                        return "unsafe_quote"
                elif isinstance(val, (pl.Series, list, dict)):
                    stack.append(val)
        elif isinstance(item, dict):
            n = len(item)
            if n > remaining:
                return "unverified"
            remaining -= n
            for val in item.values():
                if isinstance(val, str):
                    if '"' in val or "\n" in val or "\r" in val or val.endswith("\\"):
                        return "unsafe_quote"
                elif isinstance(val, bytes):
                    if b'"' in val or b"\n" in val or b"\r" in val or val.endswith(b"\\"):
                        return "unsafe_quote"
                elif isinstance(val, (pl.Series, list, dict)):
                    stack.append(val)
    return "safe"
