import logging
import threading
import weakref
from typing import TYPE_CHECKING, List, Optional

from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
)
from datahub.metadata.urns import DataHubUpgradeUrn, DatasetUrn
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.urns.error import InvalidUrnError

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)

_TABLE = "urn_aliases"

# Tracks AliasesUtils.DATASET_ALIASES_BACKFILL_UPGRADE_ID; the `-vN` suffix is the
# lowercasing-rule version.
_ALIASES_BACKFILL_URN = str(DataHubUpgradeUrn("dataset-aliases-v1"))

# Graphs a pipeline created for one run: a "not backfilled" answer is kept on them, so
# a run never switches from v1 to v2 partway. Other graphs (SDK, orchestrator plugins)
# may live across many runs, so only a "backfilled" answer is kept on them.
_run_graphs: "weakref.WeakSet[DataHubGraph]" = weakref.WeakSet()
_backfilled: "weakref.WeakKeyDictionary[DataHubGraph, bool]" = (
    weakref.WeakKeyDictionary()
)
_backfilled_lock = threading.Lock()


def lowercased_urn(urn: str) -> Optional[str]:
    """`urn` with the dataset name lowercased, or None for a non-dataset URN."""
    # Mirrors AliasesUtils.lowercaseDatasetUrn, the value GMS indexes in `aliases`.
    try:
        dataset = DatasetUrn.from_string(urn)
    except InvalidUrnError:
        return None
    lowercased = dataset.name.lower()
    if lowercased == dataset.name:
        return urn
    return str(DatasetUrn(platform=dataset.platform, name=lowercased, env=dataset.env))


class UrnAliasResolver:
    """An index of the casings DataHub stores for a dataset name.

    Answers which stored URNs a reference matches, not which one it means.

    Rows are keyed by the lowercased URN, the value GMS indexes as a dataset's alias, so one
    row answers for every casing of a name.

    With `graph`, a row comes from an exhaustive search for that key, so a miss is an
    absence. Without one the rows come from a bulk load, whose miss means only that the load
    did not hold it — the caller asks a graph-backed resolver instead.
    """

    def __init__(self, graph: "Optional[DataHubGraph]" = None) -> None:
        # Backed by sqlite rather than memory: a bulk load holds a whole platform for the
        # pipeline's lifetime.
        self._graph = graph
        self._urns_by_key: FileBackedDict[List[str]] = FileBackedDict(tablename=_TABLE)

    def add(self, urn: str) -> None:
        """Record `urn` as stored in DataHub. For the bulk load only."""
        key = lowercased_urn(urn)
        if key is None:
            return
        entry = self._urns_by_key.get(key)
        if entry is None:
            self._urns_by_key[key] = [urn]
        elif urn not in entry:
            # Reassigned rather than appended in place, so the store persists it.
            self._urns_by_key[key] = entry + [urn]

    def find_match(self, urn: str) -> List[str]:
        """Stored URNs matching `urn` ignoring case. Raises if a fetch fails."""
        key = lowercased_urn(urn)
        if key is None:
            # Not a dataset, so it has no casing to reconcile.
            return []
        entry = self._urns_by_key.get(key)
        if entry is not None:
            return entry
        if self._graph is None:
            return []
        # Exhaustive, so `[]` is a real absence and is cached as one.
        entry = self._graph.get_dataset_urns_ignoring_case(key)
        self._urns_by_key[key] = entry
        return entry

    def urn_count(self) -> int:
        """How many names are held; one key answers for every casing of a name."""
        return len(self._urns_by_key)

    def close(self) -> None:
        self._urns_by_key.close()


def register_run_graph(graph: "DataHubGraph") -> None:
    """Mark `graph` as created for one pipeline run, so `dataset_aliases_backfilled`
    keeps its answer for the run, backfilled or not."""
    _run_graphs.add(graph)


def dataset_aliases_backfilled(graph: "DataHubGraph") -> bool:
    """Whether the dataset `aliases` backfill has succeeded, so a stored casing is findable.

    Read once per run graph (see `register_run_graph`); on other graphs only a
    succeeded backfill is kept. A failed read raises and is read again next call.
    """
    # The lock makes concurrent first calls share one read.
    with _backfilled_lock:
        if graph in _backfilled:
            return _backfilled[graph]
        # No marker means never run: get_aspect answers None on the 404.
        result = graph.get_aspect(_ALIASES_BACKFILL_URN, DataHubUpgradeResultClass)
        backfilled = (
            result is not None and result.state == DataHubUpgradeStateClass.SUCCEEDED
        )
        if backfilled or graph in _run_graphs:
            _backfilled[graph] = backfilled
        return backfilled
