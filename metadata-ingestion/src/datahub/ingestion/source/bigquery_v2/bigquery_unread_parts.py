from enum import Enum
from typing import AbstractSet, Callable, NamedTuple, Optional, Set, Tuple

from datahub.emitter.mcp_builder import ContainerKey
from datahub.metadata.urns import DatasetUrn
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import guess_entity_type

# Label tags and their platform resources are shared across datasets, and the
# checkpoint does not say which datasets use them, so a skipped part keeps them all.
_SHARED_ENTITY_TYPES = {"tag", "platformResource"}


class UnreadPartOutcome(Enum):
    """What skipping an unread project or dataset means for stale removal."""

    # Its entities from the last run are kept.
    KEPT = "kept"
    # Stale removal is off, so nothing can be soft-deleted.
    NOTHING_TO_DELETE = "nothing_to_delete"
    # The last checkpoint cannot be read, so what to keep is unknown: the run
    # must fail, which skips stale removal.
    UNSAFE = "unsafe"


class _TableName(NamedTuple):
    project_id: str
    dataset: str


def _table_name(urn: str, platform: str) -> Optional[_TableName]:
    """`project.dataset` of a dataset URN named `project.dataset.table`."""
    try:
        dataset_urn = DatasetUrn.from_string(urn)
    except InvalidUrnError:
        return None
    if dataset_urn.get_data_platform_urn().platform_name != platform:
        return None
    # From the right: a domain-scoped project id (`example.com:proj`) has a dot.
    parts = dataset_urn.name.rsplit(".", 2)
    if len(parts) != 3:
        return None
    return _TableName(project_id=parts[0], dataset=parts[1])


class BigQueryUnreadParts:
    """The projects and datasets a run could not read, as one stale-removal matcher.

    Their tables and views from the last run are kept. Project and dataset
    containers hash their key, so they are rebuilt from the last run's dataset
    names with the same key functions emission uses: a container is kept when a
    kept dataset sits in it. When a whole project was skipped, a container no
    dataset names is kept too, as an empty dataset can belong to that project.
    """

    def __init__(
        self,
        platform: str,
        project_key: Callable[[str], ContainerKey],
        dataset_key: Callable[[str, str], ContainerKey],
        previous_urns: Callable[[], Optional[AbstractSet[str]]],
    ) -> None:
        self._platform = platform
        self._project_key = project_key
        self._dataset_key = dataset_key
        self._previous_urns = previous_urns
        # Compared case-folded: dataset URNs may have been lowercased.
        self._projects: Set[str] = set()
        self._datasets: Set[Tuple[str, str]] = set()
        # Keys of the skipped parts as listed, which are kept even when no kept
        # dataset sits in them.
        self._listed_containers: Set[str] = set()
        # Built on the first container asked about; a new part rebuilds them.
        self._known_containers: Optional[Set[str]] = None
        self._needed_containers: Set[str] = set()

    def add_project(self, project_id: str) -> None:
        self._known_containers = None
        self._projects.add(project_id.casefold())
        self._listed_containers.add(self._project_key(project_id).as_urn())

    def add_dataset(self, project_id: str, dataset: str) -> None:
        self._known_containers = None
        self._datasets.add((project_id.casefold(), dataset.casefold()))
        self._listed_containers.add(self._dataset_key(project_id, dataset).as_urn())

    def __call__(self, urn: str) -> bool:
        entity_type = guess_entity_type(urn)
        if entity_type in _SHARED_ENTITY_TYPES:
            return True
        if entity_type == "container":
            return self._keeps_container(urn)
        if entity_type == "dataset":
            name = _table_name(urn, self._platform)
            return name is not None and self._keeps_table(name)
        return False

    def _keeps_table(self, name: _TableName) -> bool:
        project_id = name.project_id.casefold()
        return (
            project_id in self._projects
            or (project_id, name.dataset.casefold()) in self._datasets
        )

    def _keeps_container(self, urn: str) -> bool:
        if self._known_containers is None:
            self._index_containers()
        assert self._known_containers is not None
        if urn in self._needed_containers:
            return True
        return bool(self._projects) and urn not in self._known_containers

    def _index_containers(self) -> None:
        known: Set[str] = set()
        needed: Set[str] = set(self._listed_containers)
        # Stale removal has already read this checkpoint, so this is cached. If it
        # still raises, stale removal reports a failure and deletes nothing.
        previous = self._previous_urns()
        self._known_containers, self._needed_containers = known, needed
        seen: Set[_TableName] = set()
        for urn in previous or ():
            if guess_entity_type(urn) != "dataset":
                continue
            name = _table_name(urn, self._platform)
            if name is None or name in seen:
                continue
            seen.add(name)
            urns = (
                self._project_key(name.project_id).as_urn(),
                self._dataset_key(name.project_id, name.dataset).as_urn(),
            )
            known.update(urns)
            if self._keeps_table(name):
                needed.update(urns)
