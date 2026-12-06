"""The Polars LazyFrame lineage namespace and function equivalents."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime
from functools import partial
from threading import Lock
from typing import TYPE_CHECKING, Any, TypedDict, Unpack, cast
from uuid import UUID
from weakref import WeakKeyDictionary

import polars as pl

from . import _native

if TYPE_CHECKING:
    from ._native import DestinationSpec, JobSpec, SourceTagRecord

_lock = Lock()
_sources: dict[int, SourceTagRecord] = {}
# LazyFrame is unhashable. Polars caches one hashable namespace on each frame.
_destinations: WeakKeyDictionary[LazyFrameLineageNamespace, DestinationSpec] = WeakKeyDictionary()
_jobs: WeakKeyDictionary[LazyFrameLineageNamespace, JobSpec] = WeakKeyDictionary()


class _OutputArgs(TypedDict, total=False):
    output_name: str | None
    output_uri: str | None
    output_namespace: str | None


class _FacetArgs(_OutputArgs, total=False):
    producer: str | None


class _ExportArgs(_OutputArgs, total=False):
    job_name: str | None
    job_namespace: str | None


class _EventArgs(_ExportArgs, total=False):
    event_type: str
    run_id: UUID | str | None
    event_time: datetime | str | None
    producer: str | None


def _validate(**values: str | None) -> None:
    for label, value in values.items():
        if value is not None and not value.strip():
            raise ValueError(f"{label} must be non-empty")


def clear_registry() -> None:
    """Forget source tags registered in this process."""
    with _lock:
        _sources.clear()


@pl.api.register_lazyframe_namespace("lineage")
class LazyFrameLineageNamespace:
    """Extract and export column lineage without executing the LazyFrame."""

    def __init__(self, lazyframe: pl.LazyFrame) -> None:
        self._lazyframe = lazyframe

    def add_source(
        self,
        *,
        name: str,
        uri: str | None = None,
        namespace: str | None = None,
        destination_table: str | None = None,
    ) -> pl.LazyFrame:
        """Tag the current plan as a source and return the same frame."""
        _validate(name=name, uri=uri, namespace=namespace, destination_table=destination_table)
        destination: DestinationSpec | None = (
            {"name": destination_table} if destination_table is not None else None
        )
        while True:
            with _lock:
                original = self._lazyframe._ldf
                frame = self._lazyframe.clone()
            # Polars may call a Python UDF to resolve its dtype during visit().
            cached = frame.cache()
            cache_id = _native.read_cache_id(cached)
            with _lock:
                if self._lazyframe._ldf is not original:
                    continue
                _sources[cache_id] = {
                    "name": name,
                    "uri": uri,
                    "namespace": namespace,
                    "destination": destination,
                }
                self._lazyframe._ldf = cached._ldf
                return self._lazyframe

    def set_destination(
        self, *, name: str, uri: str | None = None, namespace: str | None = None
    ) -> pl.LazyFrame:
        """Set the output dataset for exports of this frame."""
        _validate(name=name, uri=uri, namespace=namespace)
        with _lock:
            _destinations[_namespace(self._lazyframe)] = {
                "name": name,
                "uri": uri,
                "namespace": namespace,
            }
        return self._lazyframe

    def set_job(self, *, name: str, namespace: str = "polars-lineage") -> pl.LazyFrame:
        """Set the OpenLineage job for exports of this frame."""
        _validate(name=name, namespace=namespace)
        with _lock:
            _jobs[_namespace(self._lazyframe)] = {"name": name, "namespace": namespace}
        return self._lazyframe

    def _export(
        self,
        render: Callable[
            [pl.LazyFrame, dict[int, SourceTagRecord], DestinationSpec | None, JobSpec | None], str
        ],
        *,
        output_name: str | None = None,
        output_uri: str | None = None,
        output_namespace: str | None = None,
        job_name: str | None = None,
        job_namespace: str | None = None,
    ) -> str:
        _validate(
            output_name=output_name,
            output_uri=output_uri,
            output_namespace=output_namespace,
            job_name=job_name,
            job_namespace=job_namespace,
        )
        with _lock:
            namespace = _namespace(self._lazyframe)
            sources = _sources.copy()
            destination = _destinations.get(namespace)
            job = _jobs.get(namespace)
            # A clone captures the same plan as the registry snapshot, even
            # if another thread tags the original frame during extraction.
            frame = self._lazyframe.clone()

        if output_name is not None or output_uri is not None or output_namespace is not None:
            destination = {
                "name": output_name or (destination["name"] if destination else "output"),
                "uri": output_uri or (destination.get("uri") if destination else None),
                "namespace": output_namespace
                or (destination.get("namespace") if destination else None),
            }
        if job_name is not None or job_namespace is not None:
            job = {
                "name": job_name or (job.get("name") if job else None),
                "namespace": job_namespace or (job.get("namespace") if job else None),
            }
        return render(frame, sources, destination, job)

    def extract(
        self,
        *,
        output_name: str | None = None,
        output_uri: str | None = None,
        output_namespace: str | None = None,
        job_name: str | None = None,
        job_namespace: str | None = None,
        event_type: str = "COMPLETE",
        run_id: UUID | str | None = None,
        event_time: datetime | str | None = None,
        producer: str | None = None,
    ) -> dict[str, Any]:
        """Return an OpenLineage 2-0-2 RunEvent."""
        render = partial(
            _native.extract_openlineage_json,
            options={
                "event_type": event_type,
                "run_id": str(run_id) if run_id is not None else None,
                "event_time": event_time.isoformat()
                if isinstance(event_time, datetime)
                else event_time,
                "producer": producer,
            },
        )
        return cast(
            dict[str, Any],
            json.loads(
                self._export(
                    render,
                    output_name=output_name,
                    output_uri=output_uri,
                    output_namespace=output_namespace,
                    job_name=job_name,
                    job_namespace=job_namespace,
                )
            ),
        )

    to_openlineage = extract

    def to_openlineage_json(self, *, indent: int | None = 2, **kwargs: Unpack[_EventArgs]) -> str:
        """Serialize the OpenLineage RunEvent as JSON."""
        return json.dumps(self.extract(**kwargs), indent=indent, ensure_ascii=False)

    def column_lineage_facet(
        self, *, producer: str | None = None, **kwargs: Unpack[_OutputArgs]
    ) -> dict[str, Any]:
        """Return a standalone ColumnLineageDatasetFacet 1-2-0."""
        render = partial(_native.extract_column_lineage_facet_json, producer=producer)
        return cast(dict[str, Any], json.loads(self._export(render, **kwargs)))

    def to_json(self, **kwargs: Unpack[_ExportArgs]) -> str:
        """Serialize the canonical lineage result as JSON."""
        return self._export(_native.extract_lineage_json, **kwargs)

    def to_markdown(self, **kwargs: Unpack[_ExportArgs]) -> str:
        """Return a Markdown lineage report with a Mermaid diagram."""
        return self._export(_native.extract_markdown, **kwargs)

    def to_dot(self, **kwargs: Unpack[_ExportArgs]) -> str:
        """Return a Graphviz DOT lineage diagram."""
        return self._export(_native.extract_dot, **kwargs)


def _namespace(lazyframe: pl.LazyFrame) -> LazyFrameLineageNamespace:
    return cast(LazyFrameLineageNamespace, getattr(lazyframe, "lineage"))


def extract(lazyframe: pl.LazyFrame, **kwargs: Unpack[_EventArgs]) -> dict[str, Any]:
    """Return the frame's OpenLineage RunEvent."""
    return _namespace(lazyframe).extract(**kwargs)


to_openlineage = extract


def to_openlineage_json(
    lazyframe: pl.LazyFrame, *, indent: int | None = 2, **kwargs: Unpack[_EventArgs]
) -> str:
    """Serialize the frame's OpenLineage RunEvent as JSON."""
    return _namespace(lazyframe).to_openlineage_json(indent=indent, **kwargs)


def column_lineage_facet(lazyframe: pl.LazyFrame, **kwargs: Unpack[_FacetArgs]) -> dict[str, Any]:
    """Return the frame's standalone ColumnLineageDatasetFacet."""
    return _namespace(lazyframe).column_lineage_facet(**kwargs)


def to_json(lazyframe: pl.LazyFrame, **kwargs: Unpack[_ExportArgs]) -> str:
    """Serialize the frame's canonical lineage as JSON."""
    return _namespace(lazyframe).to_json(**kwargs)


def to_markdown(lazyframe: pl.LazyFrame, **kwargs: Unpack[_ExportArgs]) -> str:
    """Return a Markdown lineage report for the frame."""
    return _namespace(lazyframe).to_markdown(**kwargs)


def to_dot(lazyframe: pl.LazyFrame, **kwargs: Unpack[_ExportArgs]) -> str:
    """Return a Graphviz DOT lineage diagram for the frame."""
    return _namespace(lazyframe).to_dot(**kwargs)
