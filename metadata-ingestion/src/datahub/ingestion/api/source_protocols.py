from typing import Iterable, Protocol, Union, runtime_checkable

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.control_workunit import ControlWorkUnit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.sdk.entity import Entity

ContentWorkUnit = Union[MetadataWorkUnit, MetadataChangeProposalWrapper, Entity]
MetadataWorkUnitIterable = Iterable[ContentWorkUnit]

# For sources that also yield control work units, such as stale-removal keeps.
SourceWorkUnitIterable = Iterable[Union[ContentWorkUnit, ControlWorkUnit]]


@runtime_checkable
class ProfilingCapable(Protocol):
    """Protocol for sources that support profiling functionality."""

    def is_profiling_enabled_internal(self) -> bool:
        """Check if profiling is enabled for this source."""
        ...

    def get_profiling_internal(self) -> MetadataWorkUnitIterable:
        """Generate profiling work units."""
        ...
