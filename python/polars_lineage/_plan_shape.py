"""Access the Polars node visitor with optimizations disabled."""

import builtins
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


def _serialize(ldf: Any, method: str, writer: Any) -> None:
    getattr(ldf, method)(writer)


def _serialize_plan(ldf: Any, method: str, writer: Any) -> None:
    # PyImport_Import uses the calling frame's builtins. Keep this import
    # override local to serialization, including while Polars releases the GIL.
    def import_without_pickling(name: str, *args: Any, **kwargs: Any) -> Any:
        if name in ("pickle", "cloudpickle"):
            raise ImportError("plan metadata recovery skips Python pickling")
        return builtins.__import__(name, *args, **kwargs)

    serializer = FunctionType(
        _serialize.__code__,
        {"__builtins__": dict(vars(builtins), __import__=import_without_pickling)},
    )
    serializer(ldf, method, writer)
