from typing import Dict, Protocol, Sequence, runtime_checkable

from datahub.ingestion.source.data_lake_common.unstructured.models import (
    ModifiedBy,
    StoredObject,
)


class ModifiedByLookupError(Exception):
    pass


@runtime_checkable
class ModifiedByLookup(Protocol):
    """Finds who last wrote each file from a store's access logs. Stores record
    the writer only in those logs, never in a listing. Implementations must be
    safe to call from several threads."""

    def lookup(self, objects: Sequence[StoredObject]) -> Dict[str, ModifiedBy]:
        """Writer per file URI, for the files the logs cover. Raises
        ModifiedByLookupError when the logs cannot be read."""
        ...
