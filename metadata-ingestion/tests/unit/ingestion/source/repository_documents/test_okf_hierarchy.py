from typing import Dict, List

from datahub.ingestion.source.repository_documents.okf_hierarchy import (
    INDEX_SHADOWED_BY_NOTE,
    INDEX_WITHOUT_NODE,
    OkfHierarchy,
    plan_okf_hierarchy,
)
from datahub.metadata.schema_classes import OkfBundleClass

LOCATION = "https://github.com/acme/kb"


def _bundles(*roots: str) -> Dict[str, OkfBundleClass]:
    return {
        root: OkfBundleClass(location=LOCATION, rootPath=root or ".") for root in roots
    }


def _dirs(files: List[str]) -> List[str]:
    dirs = set()
    for path in files:
        parts = path.split("/")[:-1]
        for end in range(1, len(parts) + 1):
            dirs.add("/".join(parts[:end]))
    return sorted(dirs)


def _plan(
    files: List[str], *roots: str, prefix: str = "", root_doc: bool = True
) -> OkfHierarchy:
    return plan_okf_hierarchy(
        file_paths=files,
        dir_paths=[d for d in _dirs(files) if d != prefix],
        bundles=_bundles(*roots),
        path_prefix=prefix,
        has_root_document=root_doc,
    )


def test_note_stands_for_its_folder_at_every_depth() -> None:
    files = [
        "index.md",
        "metrics.md",
        "metrics/dau.md",
        "metrics/engagement.md",
        "metrics/engagement/sessions.md",
        "guides/setup.md",
    ]
    plan = _plan(files, "")
    assert plan.folder_notes == {
        "metrics": "metrics.md",
        "metrics/engagement": "metrics/engagement.md",
    }
    assert plan.root_index == "index.md"
    assert plan.folder_indexes == {}


def test_folder_index_fills_its_folder_unless_a_note_stands_for_it() -> None:
    files = [
        "index.md",
        "guides/index.md",
        "guides/setup.md",
        "metrics.md",
        "metrics/index.md",
        "metrics/dau.md",
    ]
    plan = _plan(files, "")
    assert plan.folder_indexes == {"guides": "guides/index.md"}
    assert plan.unused_indexes == {"metrics/index.md": INDEX_SHADOWED_BY_NOTE}
    assert plan.index_paths() == {"index.md", "guides/index.md", "metrics/index.md"}


def test_bundle_root_keeps_its_folder_and_index() -> None:
    # kb.md next to the bundle root kb/ does not replace it: kb/index.md
    # carries the bundle metadata.
    files = ["kb.md", "kb/index.md", "kb/metrics.md", "kb/metrics/dau.md"]
    plan = _plan(files, "kb")
    assert plan.folder_notes == {"kb/metrics": "kb/metrics.md"}
    assert plan.folder_indexes == {"kb": "kb/index.md"}


def test_import_root_index_needs_a_root_document() -> None:
    files = ["docs/index.md", "docs/metrics.md"]
    with_root = _plan(files, "", prefix="docs")
    assert with_root.root_index == "docs/index.md"
    without_root = _plan(files, "", prefix="docs", root_doc=False)
    assert without_root.root_index is None
    assert without_root.unused_indexes == {"docs/index.md": INDEX_WITHOUT_NODE}


def test_paths_outside_bundles_are_untouched() -> None:
    files = ["notes/index.md", "notes.md", "notes/a.md", "kb/index.md", "kb/x.md"]
    plan = _plan(files, "kb")
    assert plan.folder_notes == {}
    assert plan.folder_indexes == {"kb": "kb/index.md"}
    assert "notes/index.md" not in plan.index_paths()
    assert _plan(files).index_paths() == set()


def test_reserved_names_never_stand_for_a_folder() -> None:
    plan = _plan(["index.md", "index/a.md", "log.md", "log/b.md"], "")
    assert plan.folder_notes == {}
