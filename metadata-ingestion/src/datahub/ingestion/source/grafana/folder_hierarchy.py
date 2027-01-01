from typing import Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict, model_validator

from datahub.configuration.common import AllowDenyPattern
from datahub.ingestion.source.grafana.constants import (
    GRAFANA_GENERAL_FOLDER_ID,
    GRAFANA_GENERAL_FOLDER_UID,
    FolderPlacement,
    RecordedFolderPlacement,
)
from datahub.ingestion.source.grafana.models import Folder
from datahub.utilities.str_enum import StrEnum


class ParentResolutionStatus(StrEnum):
    ROOT = "root"
    RESOLVED = "resolved"
    UNRESOLVED = "unresolved"


class ResolvedFolderParent(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: ParentResolutionStatus
    parent_id: Optional[str] = None

    @model_validator(mode="after")
    def _validate_parent_id(self) -> "ResolvedFolderParent":
        if self.status == ParentResolutionStatus.RESOLVED and self.parent_id is None:
            raise ValueError("parent_id is required when status is RESOLVED")
        if (
            self.status != ParentResolutionStatus.RESOLVED
            and self.parent_id is not None
        ):
            raise ValueError("parent_id must be None unless status is RESOLVED")
        return self


class FolderParentOutcome(StrEnum):
    ROOT = "root"
    NESTED = "nested"
    PARENT_MISSING = "parent_missing"
    PARENT_UID_MISMATCH = "parent_uid_mismatch"
    CYCLE_BROKEN = "cycle_broken"


class OrderedFolder(BaseModel):
    model_config = ConfigDict(frozen=True)

    folder: Folder
    outcome: FolderParentOutcome
    parent_folder_id: Optional[str] = None

    @model_validator(mode="after")
    def _validate_parent_folder_id(self) -> "OrderedFolder":
        if self.outcome == FolderParentOutcome.NESTED and self.parent_folder_id is None:
            raise ValueError("parent_folder_id is required when outcome is NESTED")
        if (
            self.outcome != FolderParentOutcome.NESTED
            and self.parent_folder_id is not None
        ):
            raise ValueError("parent_folder_id must be None unless outcome is NESTED")
        return self


class FolderHierarchy(BaseModel):
    model_config = ConfigDict(frozen=True)

    ordered_folders: Tuple[OrderedFolder, ...]
    filtered_ids: FrozenSet[str]

    @model_validator(mode="after")
    def _validate_hierarchy(self) -> "FolderHierarchy":
        seen_ids: Set[str] = set()
        for item in self.ordered_folders:
            folder_id = item.folder.id
            if folder_id in self.filtered_ids:
                raise ValueError(
                    f"folder {folder_id!r} cannot be both ordered and filtered"
                )
            if folder_id in seen_ids:
                raise ValueError(
                    f"duplicate folder id {folder_id!r} in ordered_folders"
                )
            if (
                item.parent_folder_id is not None
                and item.parent_folder_id not in seen_ids
            ):
                raise ValueError(
                    f"folder {folder_id!r} precedes its parent {item.parent_folder_id!r}"
                )
            seen_ids.add(folder_id)
        return self

    def placements(self) -> Dict[str, RecordedFolderPlacement]:
        result: Dict[str, RecordedFolderPlacement] = {
            folder_id: FolderPlacement.FILTERED for folder_id in self.filtered_ids
        }
        for item in self.ordered_folders:
            result[item.folder.id] = FolderPlacement.PLACED
        return result


def resolve_folder_parent(
    folder: Folder, uid_to_id: Dict[str, str]
) -> ResolvedFolderParent:
    """Resolve a folder's parent id from folderUid (authoritative) or folderId."""
    if folder.folder_uid:
        if folder.folder_uid == GRAFANA_GENERAL_FOLDER_UID:
            return ResolvedFolderParent(status=ParentResolutionStatus.ROOT)
        resolved = uid_to_id.get(folder.folder_uid)
        if resolved is None:
            return ResolvedFolderParent(status=ParentResolutionStatus.UNRESOLVED)
        if resolved == GRAFANA_GENERAL_FOLDER_ID:
            return ResolvedFolderParent(status=ParentResolutionStatus.ROOT)
        return ResolvedFolderParent(
            status=ParentResolutionStatus.RESOLVED,
            parent_id=resolved,
        )
    if folder.folder_id and folder.folder_id != GRAFANA_GENERAL_FOLDER_ID:
        return ResolvedFolderParent(
            status=ParentResolutionStatus.RESOLVED,
            parent_id=folder.folder_id,
        )
    return ResolvedFolderParent(status=ParentResolutionStatus.ROOT)


def _find_cycle_member(
    start: Folder,
    by_id: Dict[str, Folder],
    resolved_parents: Dict[str, ResolvedFolderParent],
) -> Folder:
    """Walk parent pointers from start until repeating a node, returning a cycle member."""
    current = start
    visited: Set[str] = set()
    while current.id not in visited:
        visited.add(current.id)
        parent_id = resolved_parents[current.id].parent_id
        if parent_id is None or parent_id not in by_id:
            break
        current = by_id[parent_id]
    return current


def _is_unlisted_parent_filtered(
    folder: Folder,
    root_outcome: Optional[FolderParentOutcome],
    folder_pattern: AllowDenyPattern,
) -> bool:
    if not folder.folder_title:
        return False
    return root_outcome in {
        FolderParentOutcome.PARENT_MISSING,
        FolderParentOutcome.PARENT_UID_MISMATCH,
    } and not folder_pattern.allowed(folder.folder_title)


def _collect_filtered_ids(
    folders: Sequence[Folder],
    root_outcomes: Dict[str, Optional[FolderParentOutcome]],
    children_by_parent: Dict[str, List[Folder]],
    folder_pattern: AllowDenyPattern,
) -> Set[str]:
    """Return IDs of folders failing folder_pattern (including unlisted direct
    parents via folderTitle) and all of their descendants."""
    filter_children_by_parent: Dict[str, List[Folder]] = {
        parent_id: list(children) for parent_id, children in children_by_parent.items()
    }
    for folder in folders:
        if (
            root_outcomes[folder.id] == FolderParentOutcome.PARENT_UID_MISMATCH
            and folder.folder_id is not None
        ):
            # The legacy folderId names a listed folder even though folderUid
            # didn't match; cascade exclusion from that parent without nesting under it.
            filter_children_by_parent.setdefault(folder.folder_id, []).append(folder)

    filtered_ids: Set[str] = {
        folder.id
        for folder in folders
        if not folder_pattern.allowed(folder.title)
        or _is_unlisted_parent_filtered(
            folder, root_outcomes[folder.id], folder_pattern
        )
    }
    queue: List[str] = list(filtered_ids)
    while queue:
        current_id = queue.pop()
        for child in filter_children_by_parent.get(current_id, []):
            if child.id not in filtered_ids:
                filtered_ids.add(child.id)
                queue.append(child.id)
    return filtered_ids


def _initial_root_outcome(
    folder: Folder,
    resolved: ResolvedFolderParent,
    by_id: Dict[str, Folder],
) -> Optional[FolderParentOutcome]:
    """Return the root outcome if folder can be emitted immediately, else None."""
    if resolved.status == ParentResolutionStatus.ROOT:
        return FolderParentOutcome.ROOT
    if resolved.status == ParentResolutionStatus.UNRESOLVED:
        if (
            folder.folder_id
            and folder.folder_id != GRAFANA_GENERAL_FOLDER_ID
            and folder.folder_id in by_id
        ):
            return FolderParentOutcome.PARENT_UID_MISMATCH
        return FolderParentOutcome.PARENT_MISSING
    if resolved.parent_id == folder.id:
        return FolderParentOutcome.CYCLE_BROKEN
    if resolved.parent_id not in by_id:
        return FolderParentOutcome.PARENT_MISSING
    return None


def order_folders(
    folders: Sequence[Folder], folder_pattern: AllowDenyPattern
) -> FolderHierarchy:
    """Filter folders (cascading exclusions down subtrees) and order parent-before-child."""
    by_id: Dict[str, Folder] = {folder.id: folder for folder in folders}
    uid_to_id: Dict[str, str] = {}
    for folder in folders:
        if folder.uid and folder.uid not in uid_to_id:
            uid_to_id[folder.uid] = folder.id

    resolved_parents: Dict[str, ResolvedFolderParent] = {
        folder.id: resolve_folder_parent(folder, uid_to_id) for folder in folders
    }
    root_outcomes: Dict[str, Optional[FolderParentOutcome]] = {
        folder.id: _initial_root_outcome(folder, resolved_parents[folder.id], by_id)
        for folder in folders
    }

    children_by_parent: Dict[str, List[Folder]] = {}
    for folder in folders:
        if root_outcomes[folder.id] is None:
            parent_id = resolved_parents[folder.id].parent_id
            assert parent_id is not None
            children_by_parent.setdefault(parent_id, []).append(folder)

    filtered_ids = _collect_filtered_ids(
        folders, root_outcomes, children_by_parent, folder_pattern
    )
    ordered: List[OrderedFolder] = []
    emitted_ids: Set[str] = set()

    def emit_subtree(root: Folder, root_outcome: FolderParentOutcome) -> None:
        stack: List[OrderedFolder] = [OrderedFolder(folder=root, outcome=root_outcome)]
        while stack:
            current = stack.pop()
            if current.folder.id in emitted_ids:
                continue
            emitted_ids.add(current.folder.id)
            ordered.append(current)
            for child in reversed(children_by_parent.get(current.folder.id, [])):
                if child.id not in filtered_ids and child.id not in emitted_ids:
                    stack.append(
                        OrderedFolder(
                            folder=child,
                            outcome=FolderParentOutcome.NESTED,
                            parent_folder_id=current.folder.id,
                        )
                    )

    for folder in folders:
        if folder.id in filtered_ids:
            continue
        root_outcome = root_outcomes[folder.id]
        if root_outcome is not None:
            emit_subtree(folder, root_outcome)

    # Any remaining allowed folder belongs to or descends from a cycle.
    for folder in folders:
        if folder.id in filtered_ids or folder.id in emitted_ids:
            continue
        cycle_breaker = _find_cycle_member(folder, by_id, resolved_parents)
        emit_subtree(cycle_breaker, FolderParentOutcome.CYCLE_BROKEN)

    return FolderHierarchy(
        ordered_folders=tuple(ordered),
        filtered_ids=frozenset(filtered_ids),
    )
