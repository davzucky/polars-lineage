from typing import NotRequired, TypedDict

from polars import LazyFrame
from polars._plr import NodeTraverser

__version__: str

class DestinationSpec(TypedDict):
    name: str
    uri: NotRequired[str | None]
    namespace: NotRequired[str | None]

class SourceTagRecord(DestinationSpec):
    destination: NotRequired[DestinationSpec | None]

class OutputOverrides(TypedDict, total=False):
    name: str | None
    uri: str | None
    namespace: str | None

class JobSpec(TypedDict, total=False):
    namespace: str | None
    name: str | None

class EventOptions(TypedDict, total=False):
    event_type: str | None
    run_id: str | None
    event_time: str | None
    producer: str | None

def core_version() -> str: ...
def extract_openlineage_json(
    traverser: NodeTraverser | LazyFrame,
    source_tags: dict[int, SourceTagRecord],
    destination: DestinationSpec | None = None,
    job: JobSpec | None = None,
    options: EventOptions | None = None,
    explain_plan: str | None = None,
    *,
    output: OutputOverrides | None = None,
) -> str: ...
def extract_column_lineage_facet_json(
    traverser: NodeTraverser | LazyFrame,
    source_tags: dict[int, SourceTagRecord],
    destination: DestinationSpec | None = None,
    job: JobSpec | None = None,
    producer: str | None = None,
    explain_plan: str | None = None,
    *,
    output: OutputOverrides | None = None,
) -> str: ...
def extract_lineage_json(
    traverser: NodeTraverser | LazyFrame,
    source_tags: dict[int, SourceTagRecord],
    destination: DestinationSpec | None = None,
    job: JobSpec | None = None,
    explain_plan: str | None = None,
    *,
    output: OutputOverrides | None = None,
) -> str: ...
def extract_markdown(
    traverser: NodeTraverser | LazyFrame,
    source_tags: dict[int, SourceTagRecord],
    destination: DestinationSpec | None = None,
    job: JobSpec | None = None,
    explain_plan: str | None = None,
    *,
    output: OutputOverrides | None = None,
) -> str: ...
def extract_dot(
    traverser: NodeTraverser | LazyFrame,
    source_tags: dict[int, SourceTagRecord],
    destination: DestinationSpec | None = None,
    job: JobSpec | None = None,
    explain_plan: str | None = None,
    *,
    output: OutputOverrides | None = None,
) -> str: ...
def read_cache_id(traverser: NodeTraverser | LazyFrame) -> int: ...
