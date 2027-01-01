import pytest
from pydantic import ValidationError

from datahub.configuration.common import AllowDenyPattern
from datahub.ingestion.source.grafana.constants import FolderPlacement
from datahub.ingestion.source.grafana.folder_hierarchy import (
    FolderHierarchy,
    FolderParentOutcome,
    OrderedFolder,
    ParentResolutionStatus,
    ResolvedFolderParent,
    order_folders,
    resolve_folder_parent,
)
from datahub.ingestion.source.grafana.models import Folder


def test_resolved_folder_parent_model_invariants():
    resolved = ResolvedFolderParent(
        status=ParentResolutionStatus.RESOLVED, parent_id="1"
    )
    assert resolved.parent_id == "1"
    with pytest.raises(ValidationError):
        resolved.parent_id = "2"  # type: ignore[misc]

    with pytest.raises(ValidationError):
        ResolvedFolderParent(status=ParentResolutionStatus.RESOLVED, parent_id=None)
    with pytest.raises(ValidationError):
        ResolvedFolderParent(status=ParentResolutionStatus.ROOT, parent_id="1")
    with pytest.raises(ValidationError):
        ResolvedFolderParent(status=ParentResolutionStatus.UNRESOLVED, parent_id="1")


def test_ordered_folder_model_invariants():
    folder = Folder(id="1", title="Folder 1")
    nested = OrderedFolder(
        folder=folder,
        outcome=FolderParentOutcome.NESTED,
        parent_folder_id="9",
    )
    assert nested.parent_folder_id == "9"

    with pytest.raises(ValidationError):
        OrderedFolder(
            folder=folder,
            outcome=FolderParentOutcome.NESTED,
            parent_folder_id=None,
        )
    for outcome in (
        FolderParentOutcome.ROOT,
        FolderParentOutcome.PARENT_MISSING,
        FolderParentOutcome.PARENT_UID_MISMATCH,
        FolderParentOutcome.CYCLE_BROKEN,
    ):
        with pytest.raises(ValidationError):
            OrderedFolder(folder=folder, outcome=outcome, parent_folder_id="9")


def test_folder_hierarchy_model_invariants():
    parent = Folder(id="1", title="Parent")
    child = Folder(id="2", title="Child")
    valid = FolderHierarchy(
        ordered_folders=(
            OrderedFolder(folder=parent, outcome=FolderParentOutcome.ROOT),
            OrderedFolder(
                folder=child,
                outcome=FolderParentOutcome.NESTED,
                parent_folder_id="1",
            ),
        ),
        filtered_ids=frozenset({"3"}),
    )
    assert valid.placements() == {
        "1": FolderPlacement.PLACED,
        "2": FolderPlacement.PLACED,
        "3": FolderPlacement.FILTERED,
    }

    # Cannot be both ordered and filtered.
    with pytest.raises(ValidationError):
        FolderHierarchy(
            ordered_folders=(
                OrderedFolder(folder=parent, outcome=FolderParentOutcome.ROOT),
            ),
            filtered_ids=frozenset({"1"}),
        )

    # Duplicate ids in ordered_folders are rejected.
    with pytest.raises(ValidationError):
        FolderHierarchy(
            ordered_folders=(
                OrderedFolder(folder=parent, outcome=FolderParentOutcome.ROOT),
                OrderedFolder(folder=parent, outcome=FolderParentOutcome.ROOT),
            ),
            filtered_ids=frozenset(),
        )

    # Child cannot precede its parent.
    with pytest.raises(ValidationError):
        FolderHierarchy(
            ordered_folders=(
                OrderedFolder(
                    folder=child,
                    outcome=FolderParentOutcome.NESTED,
                    parent_folder_id="1",
                ),
                OrderedFolder(folder=parent, outcome=FolderParentOutcome.ROOT),
            ),
            filtered_ids=frozenset(),
        )


@pytest.mark.parametrize(
    "folder_data, uid_to_id, expected",
    [
        pytest.param(
            {"id": "3", "title": "Root"},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.ROOT),
            id="no-parent-fields",
        ),
        pytest.param(
            {"id": "3", "title": "Root", "folderId": 0},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.ROOT),
            id="zero-folder-id",
        ),
        pytest.param(
            {"id": "3", "title": "Root", "folderId": 0, "folderUid": ""},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.ROOT),
            id="zero-folder-id-and-empty-uid",
        ),
        pytest.param(
            {"id": "3", "title": "Root", "folderUid": "general"},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.ROOT),
            id="grafana-12-general-folder-uid",
        ),
        pytest.param(
            {"id": "3", "title": "Root", "folderUid": "gen-uid"},
            {"gen-uid": "0"},
            ResolvedFolderParent(status=ParentResolutionStatus.ROOT),
            id="folder-uid-resolving-to-general-id",
        ),
        pytest.param(
            {"id": "3", "title": "Child", "folderUid": "p1", "folderId": "99"},
            {"p1": "1"},
            ResolvedFolderParent(status=ParentResolutionStatus.RESOLVED, parent_id="1"),
            id="folder-uid-wins-over-mismatched-folder-id",
        ),
        pytest.param(
            {"id": "3", "title": "Child", "folderUid": "p1", "folderId": 0},
            {"p1": "1"},
            ResolvedFolderParent(status=ParentResolutionStatus.RESOLVED, parent_id="1"),
            id="folder-uid-wins-over-zero-folder-id",
        ),
        pytest.param(
            {"id": "3", "title": "Orphan", "folderUid": "unknown-uid", "folderId": 2},
            {"p2": "2"},
            ResolvedFolderParent(status=ParentResolutionStatus.UNRESOLVED),
            id="unresolved-folder-uid-does-not-fall-back-to-folder-id",
        ),
        pytest.param(
            {"id": "3", "title": "Orphan", "folderUid": "unknown-uid"},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.UNRESOLVED),
            id="unresolved-folder-uid-without-folder-id",
        ),
        pytest.param(
            {"id": "3", "title": "Child", "folderId": "2"},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.RESOLVED, parent_id="2"),
            id="folder-id-used-when-folder-uid-absent",
        ),
        pytest.param(
            {"id": "3", "title": "Child", "folderUid": "", "folderId": 2},
            {},
            ResolvedFolderParent(status=ParentResolutionStatus.RESOLVED, parent_id="2"),
            id="folder-id-used-when-folder-uid-empty",
        ),
    ],
)
def test_resolve_folder_parent(folder_data, uid_to_id, expected):
    folder = Folder.model_validate(folder_data)
    assert resolve_folder_parent(folder, uid_to_id) == expected


def test_order_folders_three_levels_out_of_order():
    level3 = Folder.model_validate(
        {"id": 3, "uid": "l3", "title": "level 3", "folderUid": "l2", "folderId": 2}
    )
    level2 = Folder.model_validate(
        {"id": 2, "uid": "l2", "title": "level 2", "folderUid": "l1", "folderId": 1}
    )
    level1 = Folder.model_validate({"id": 1, "uid": "l1", "title": "level 1"})

    hierarchy = order_folders([level3, level2, level1], AllowDenyPattern.allow_all())

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [
        ("1", FolderParentOutcome.ROOT, None),
        ("2", FolderParentOutcome.NESTED, "1"),
        ("3", FolderParentOutcome.NESTED, "2"),
    ]
    assert hierarchy.placements() == {
        "1": FolderPlacement.PLACED,
        "2": FolderPlacement.PLACED,
        "3": FolderPlacement.PLACED,
    }


def test_order_folders_excludes_entire_subtree_of_denied_parent():
    level1 = Folder.model_validate({"id": "1", "uid": "l1", "title": "Team A"})
    level2 = Folder.model_validate(
        {"id": "2", "uid": "l2", "title": "Production", "folderUid": "l1"}
    )
    level3 = Folder.model_validate(
        {"id": "3", "uid": "l3", "title": "Alerts", "folderUid": "l2"}
    )
    other = Folder.model_validate({"id": "4", "uid": "o4", "title": "Team B"})

    hierarchy = order_folders(
        [level3, level2, level1, other], AllowDenyPattern(deny=["^Team A$"])
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [("4", FolderParentOutcome.ROOT, None)]
    assert hierarchy.placements() == {
        "1": FolderPlacement.FILTERED,
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
        "4": FolderPlacement.PLACED,
    }


def test_order_folders_excludes_descendants_of_denied_middle_folder():
    level1 = Folder.model_validate({"id": "1", "uid": "l1", "title": "level 1"})
    level2 = Folder.model_validate(
        {"id": "2", "uid": "l2", "title": "level 2", "folderUid": "l1"}
    )
    level3 = Folder.model_validate(
        {"id": "3", "uid": "l3", "title": "level 3", "folderUid": "l2"}
    )

    hierarchy = order_folders(
        [level3, level2, level1], AllowDenyPattern(deny=["^level 2$"])
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [("1", FolderParentOutcome.ROOT, None)]
    assert hierarchy.placements() == {
        "1": FolderPlacement.PLACED,
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
    }


def test_order_folders_allow_pattern_excludes_non_matching_subfolders():
    parent = Folder.model_validate({"id": "1", "uid": "p1", "title": "Team A"})
    child = Folder.model_validate(
        {"id": "2", "uid": "c2", "title": "Subfolder", "folderUid": "p1"}
    )
    grandchild = Folder.model_validate(
        {"id": "3", "uid": "g3", "title": "Team A", "folderUid": "c2"}
    )

    hierarchy = order_folders(
        [grandchild, child, parent], AllowDenyPattern(allow=["^Team A$"])
    )

    # Grandchild matches title regex, but its parent was excluded, so the whole
    # excluded subtree stays filtered.
    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [("1", FolderParentOutcome.ROOT, None)]
    assert hierarchy.placements() == {
        "1": FolderPlacement.PLACED,
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
    }


def test_order_folders_cycle_with_filtered_member_excludes_cycle_and_descendants():
    folder_a = Folder.model_validate(
        {"id": "1", "uid": "a", "title": "Denied", "folderUid": "b"}
    )
    folder_b = Folder.model_validate(
        {"id": "2", "uid": "b", "title": "Allowed", "folderUid": "a"}
    )
    folder_c = Folder.model_validate(
        {"id": "3", "uid": "c", "title": "Descendant", "folderUid": "b"}
    )

    hierarchy = order_folders(
        [folder_c, folder_b, folder_a], AllowDenyPattern(deny=["^Denied$"])
    )

    assert hierarchy.ordered_folders == ()
    assert hierarchy.placements() == {
        "1": FolderPlacement.FILTERED,
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
    }


def test_order_folders_self_reference_breaks_cycle_and_keeps_child():
    self_ref = Folder.model_validate(
        {"id": "1", "uid": "f1", "title": "Self", "folderUid": "f1"}
    )
    child = Folder.model_validate(
        {"id": "2", "uid": "c2", "title": "Child", "folderUid": "f1"}
    )

    hierarchy = order_folders([child, self_ref], AllowDenyPattern.allow_all())

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [
        ("1", FolderParentOutcome.CYCLE_BROKEN, None),
        ("2", FolderParentOutcome.NESTED, "1"),
    ]


def test_order_folders_cycle_breaks_on_cycle_member_and_keeps_descendant():
    folder_a = Folder.model_validate(
        {"id": "1", "uid": "a", "title": "A", "folderUid": "b"}
    )
    folder_b = Folder.model_validate(
        {"id": "2", "uid": "b", "title": "B", "folderUid": "a"}
    )
    folder_c = Folder.model_validate(
        {"id": "3", "uid": "c", "title": "C", "folderUid": "a"}
    )

    # Put non-cycle descendant first to ensure cycle walking picks an actual cycle member.
    hierarchy = order_folders(
        [folder_c, folder_a, folder_b], AllowDenyPattern.allow_all()
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [
        ("1", FolderParentOutcome.CYCLE_BROKEN, None),
        ("3", FolderParentOutcome.NESTED, "1"),
        ("2", FolderParentOutcome.NESTED, "1"),
    ]


def test_order_folders_missing_parent_keeps_descendant_nested():
    orphan = Folder.model_validate(
        {
            "id": "2",
            "uid": "o2",
            "title": "Orphan",
            "folderUid": "secret-parent",
            "folderTitle": "Secret Parent",
        }
    )
    child = Folder.model_validate(
        {"id": "3", "uid": "c3", "title": "Child", "folderUid": "o2"}
    )

    hierarchy = order_folders([child, orphan], AllowDenyPattern.allow_all())

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [
        ("2", FolderParentOutcome.PARENT_MISSING, None),
        ("3", FolderParentOutcome.NESTED, "2"),
    ]


def test_order_folders_excludes_subtree_when_unlisted_parent_title_is_filtered():
    # Parent "Team A" is not in the listing (e.g. "Shared with me"), but child
    # carries folderTitle="Team A", so child and its descendant stay filtered.
    child = Folder.model_validate(
        {
            "id": "2",
            "uid": "c2",
            "title": "Shared Sub",
            "folderUid": "unlisted-parent",
            "folderTitle": "Team A",
        }
    )
    grandchild = Folder.model_validate(
        {"id": "3", "uid": "g3", "title": "Deep", "folderUid": "c2"}
    )
    allowed = Folder.model_validate({"id": "4", "uid": "a4", "title": "Team B"})

    hierarchy = order_folders(
        [grandchild, child, allowed], AllowDenyPattern(deny=["^Team A$"])
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [("4", FolderParentOutcome.ROOT, None)]
    assert hierarchy.placements() == {
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
        "4": FolderPlacement.PLACED,
    }


def test_order_folders_excludes_subtree_when_unlisted_folder_id_parent_title_is_filtered():
    # Legacy hit with only folderId (no folderUid) whose parent is unlisted,
    # carrying a denied folderTitle.
    child = Folder.model_validate(
        {
            "id": "2",
            "uid": "c2",
            "title": "Legacy Sub",
            "folderId": "99",
            "folderTitle": "Team A",
        }
    )
    grandchild = Folder.model_validate(
        {"id": "3", "uid": "g3", "title": "Deep", "folderUid": "c2"}
    )
    allowed = Folder.model_validate({"id": "4", "uid": "a4", "title": "Team B"})

    hierarchy = order_folders(
        [grandchild, child, allowed], AllowDenyPattern(deny=["^Team A$"])
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [("4", FolderParentOutcome.ROOT, None)]
    assert hierarchy.placements() == {
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
        "4": FolderPlacement.PLACED,
    }


def test_order_folders_distinguishes_uid_mismatch_from_missing_parent():
    other = Folder.model_validate({"id": "1", "uid": "other", "title": "Other"})
    uid_mismatch = Folder.model_validate(
        {
            "id": "2",
            "uid": "c2",
            "title": "Mismatch",
            "folderUid": "wrong-uid",
            "folderId": "1",
        }
    )
    missing = Folder.model_validate(
        {
            "id": "3",
            "uid": "c3",
            "title": "Missing",
            "folderUid": "missing-uid",
            "folderId": "99",
        }
    )

    hierarchy = order_folders(
        [other, uid_mismatch, missing], AllowDenyPattern.allow_all()
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [
        ("1", FolderParentOutcome.ROOT, None),
        ("2", FolderParentOutcome.PARENT_UID_MISMATCH, None),
        ("3", FolderParentOutcome.PARENT_MISSING, None),
    ]


def test_order_folders_cascades_exclusion_to_uid_mismatch_child_and_descendants():
    # Listed parent 1 is denied; child 2 has an unresolved folderUid but points
    # at parent 1 via folderId (with an allowed/omitted folderTitle). Exclusion
    # must cascade from listed parent 1 through child 2 to grandchild 3.
    denied_parent = Folder.model_validate(
        {"id": "1", "uid": "real-uid", "title": "Denied Parent"}
    )
    uid_mismatch = Folder.model_validate(
        {
            "id": "2",
            "uid": "c2",
            "title": "Mismatch Child",
            "folderUid": "stale-uid",
            "folderId": "1",
            "folderTitle": "Allowed Alias",
        }
    )
    grandchild = Folder.model_validate(
        {"id": "3", "uid": "g3", "title": "Grandchild", "folderUid": "c2"}
    )
    other = Folder.model_validate({"id": "4", "uid": "o4", "title": "Kept"})

    hierarchy = order_folders(
        [grandchild, uid_mismatch, denied_parent, other],
        AllowDenyPattern(deny=["^Denied Parent$"]),
    )

    assert [
        (item.folder.id, item.outcome, item.parent_folder_id)
        for item in hierarchy.ordered_folders
    ] == [("4", FolderParentOutcome.ROOT, None)]
    assert hierarchy.placements() == {
        "1": FolderPlacement.FILTERED,
        "2": FolderPlacement.FILTERED,
        "3": FolderPlacement.FILTERED,
        "4": FolderPlacement.PLACED,
    }
