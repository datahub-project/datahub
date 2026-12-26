from pathlib import PurePosixPath
from typing import Callable, Dict, Iterable, List, Optional, Set

from datahub.ingestion.source.repository_documents.okf_frontmatter import (
    OkfFrontmatter,
    parse_frontmatter,
    scalar_source_text,
)
from datahub.ingestion.source.repository_documents.okf_metadata import is_empty
from datahub.ingestion.source.repository_documents.report import (
    RepositoryDocumentsSourceReport,
)
from datahub.metadata.schema_classes import OkfBundleClass

RESERVED_FILENAMES = {"index.md", "log.md"}
# Stored for a bundle at the location's root: an empty string cannot be filtered on in search.
ROOT_PATH = "."


def _key(root: str) -> str:
    root = root.strip("/")
    return "" if root in ("", ROOT_PATH) else root


# OKF 0.3 bundle metadata keys in the bundle-root index.md (§8.1).
BUNDLE_METADATA_KEYS = ("title", "description", "license")


def _bundle(location: str, key: str, version: Optional[str] = None) -> OkfBundleClass:
    return OkfBundleClass(
        location=location, rootPath=key or ROOT_PATH, okfVersion=version
    )


def _set_bundle_metadata(
    bundle: OkfBundleClass,
    frontmatter: OkfFrontmatter,
    *,
    path: str,
    report: RepositoryDocumentsSourceReport,
) -> None:
    for key in BUNDLE_METADATA_KEYS:
        value = frontmatter.values.get(key)
        if is_empty(value):
            continue
        if not isinstance(value, str):
            report.okf_invalid_values += 1
            report.warning(
                title="Invalid OKF bundle metadata",
                message="A bundle title, description or license is not a string.",
                context=f"path={path}, key={key}",
            )
            continue
        setattr(bundle, key, value.strip())


def bundle_index_path(bundle: OkfBundleClass) -> str:
    key = _key(bundle.rootPath)
    return f"{key}/index.md" if key else "index.md"


def enclosing_bundle(
    path: str, bundles: Dict[str, OkfBundleClass]
) -> Optional[OkfBundleClass]:
    roots = [root for root in bundles if not root or path.startswith(root + "/")]
    return bundles[max(roots, key=len)] if roots else None


def concept_id(path: str, bundle: OkfBundleClass) -> str:
    return (
        PurePosixPath(path)
        .relative_to(_key(bundle.rootPath) or ".")
        .with_suffix("")
        .as_posix()
    )


def has_dot_segment(path: str) -> bool:
    """Whether a file or folder name in the relative path starts with ``.``."""
    return any(part.startswith(".") for part in PurePosixPath(path).parts)


def is_excluded_from_bundle(path: str, bundles: Dict[str, OkfBundleClass]) -> bool:
    """Whether OKF leaves this path out of its enclosing bundle.

    Files and folders whose names start with ``.`` (such as ``.github/``) are
    not part of a bundle. Only the path below the bundle root counts, so a
    configured bundle root may itself sit in a dot-folder.
    """
    bundle = enclosing_bundle(path, bundles)
    if bundle is None:
        return False
    key = _key(bundle.rootPath)
    return has_dot_segment(path[len(key) + 1 :] if key else path)


def _okf_version(
    frontmatter: OkfFrontmatter, *, path: str, report: RepositoryDocumentsSourceReport
) -> Optional[str]:
    value = frontmatter.values.get("okf_version")
    if is_empty(value):
        return None
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        # OKF asks producers to quote the version, but an unquoted 0.3 is
        # common; keep it as written rather than as the float YAML made it.
        return scalar_source_text(frontmatter, "okf_version") or str(value)
    report.okf_invalid_values += 1
    report.warning(
        title="Invalid OKF bundle version",
        message="The bundle is recognized, but okf_version is not a string.",
        context=f"path={path}",
    )
    return None


def discover_bundles(
    *,
    repo: str,
    file_paths: Iterable[str],
    index_paths: Set[str],
    explicit_roots: List[str],
    fetch: Callable[[str], Optional[str]],
    report: RepositoryDocumentsSourceReport,
    location: str,
) -> Dict[str, OkfBundleClass]:
    """The bundles in a repository, keyed by bundle root.

    A bundle root is a directory in ``explicit_roots`` or one whose
    ``index.md`` has frontmatter. ``okf_version`` is optional, but an
    ``index.md`` without it inside another bundle is that bundle's folder
    index, not a nested bundle. No ``index.md`` under a dot-folder inside a
    bundle defines one, and outside bundles only a versioned one does.

    The bundle-root ``index.md`` also supplies the bundle's ``title``,
    ``description`` and ``license`` (OKF 0.3 bundle metadata), including for a
    root listed in ``explicit_roots``.
    """
    bundles = {_key(root): _bundle(location, _key(root)) for root in explicit_roots}
    # Ancestor indexes can sit outside path_prefix or the max_files slice.
    # The recursive tree provides their existence without another tree request.
    candidates = {
        (parent / "index.md").as_posix()
        for path in file_paths
        for parent in PurePosixPath(path).parents
    } & index_paths
    # Outer indexes first, so a nested unversioned index sees its bundle.
    for path in sorted(candidates, key=lambda path: (path.count("/"), path)):
        root = _key(str(PurePosixPath(path).parent))
        if is_excluded_from_bundle(path, bundles):
            # A dot-folder inside a bundle is not part of it, so it cannot
            # hold a nested bundle either, versioned or not.
            continue
        content = fetch(path)
        if content is None:
            report.warning(
                title="Could not read OKF bundle index",
                message=(
                    "Bundle discovery could not inspect this index.md; files "
                    "under its directory are skipped this run."
                ),
                context=f"path={path}",
            )
            continue
        frontmatter = parse_frontmatter(content, path=path, report=report)
        if frontmatter is None:
            continue
        version = _okf_version(frontmatter, path=path, report=report)
        if is_empty(frontmatter.values.get("okf_version")) and root not in bundles:
            if enclosing_bundle(path, bundles) is not None or has_dot_segment(root):
                continue
            report.okf_unversioned_index_files += 1
            report.info(
                title="OKF bundle without okf_version",
                message=(
                    "This index.md has frontmatter without okf_version; its "
                    "directory is imported as an OKF bundle."
                ),
                context=f"path={path}",
            )
        bundle = _bundle(location, root, version)
        _set_bundle_metadata(bundle, frontmatter, path=path, report=report)
        bundles[root] = bundle
    return bundles
