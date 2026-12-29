import glob
import logging
import os
import pathlib
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set, Tuple, Union

from datahub.ingestion.source.looker.looker_connection import LookerConnectionDefinition
from datahub.ingestion.source.looker.looker_constant import IMPORTED_PROJECTS
from datahub.ingestion.source.looker.looker_template_language import (
    load_and_preprocess_file,
)
from datahub.ingestion.source.looker.lookml_config import (
    BASE_PROJECT_NAME,
    EXPLORE_FILE_EXTENSION,
    MODEL_FILE_EXTENSION,
    LookMLSourceConfig,
    LookMLSourceReport,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, order=True)
class ProjectInclude:
    project: str
    include: str


@dataclass
class LookerField:
    name: str
    primary_key: str  # possible values yes and no
    type: str
    sql: Optional[str]


@dataclass
class LookerConstant:
    name: str
    value: str


_NON_INCLUDABLE_FILENAMES = frozenset({"manifest.lkml", "manifest_lock.lkml"})


def _is_dashboard_file(path: str) -> bool:
    return path.endswith((".dashboard", ".dashboard.lookml", ".dashboard.lkml"))


def _is_skipped_include_file(path: str) -> bool:
    """Return True for dashboards and manifest files skipped during include resolution."""
    return (
        _is_dashboard_file(path) or pathlib.Path(path).name in _NON_INCLUDABLE_FILENAMES
    )


def is_non_view_lkml_file(path: str) -> bool:
    """Return True for dashboards, model files, and manifests that LookerViewFileLoader skips."""
    return _is_skipped_include_file(path) or path.endswith(MODEL_FILE_EXTENSION)


def _partition_project_roots(
    normalized_project_root: pathlib.Path,
    resolved_project_root: pathlib.Path,
    resolved_including_dir: Optional[pathlib.Path],
    resolved_project_name: str,
    base_projects_folder: Dict[str, pathlib.Path],
) -> Tuple[Tuple[pathlib.Path, ...], Tuple[Tuple[pathlib.Path, pathlib.Path], ...]]:
    """Split other configured projects into excluded roots and roots containing the including file."""
    other_roots: List[pathlib.Path] = []
    imported_check_roots: List[Tuple[pathlib.Path, pathlib.Path]] = [
        (normalized_project_root, resolved_project_root)
    ]
    for other_project, other_folder in base_projects_folder.items():
        if other_project == resolved_project_name:
            continue
        other_resolved = other_folder.resolve()
        if (
            other_resolved == resolved_project_root
            or other_resolved in resolved_project_root.parents
        ):
            continue
        if resolved_including_dir is not None and (
            other_resolved == resolved_including_dir
            or other_resolved in resolved_including_dir.parents
        ):
            other_normalized = pathlib.Path(os.path.normpath(other_folder.absolute()))
            imported_check_roots.append((other_normalized, other_resolved))
            continue
        other_roots.append(other_resolved)
    return tuple(other_roots), tuple(imported_check_roots)


def _is_in_imported_project(
    normalized_file: pathlib.Path,
    resolved_file: pathlib.Path,
    imported_check_roots: Tuple[Tuple[pathlib.Path, pathlib.Path], ...],
    other_project_roots: Tuple[pathlib.Path, ...],
) -> bool:
    """Return True if a matched file lies under an imported-project directory."""
    for normalized_root, resolved_root in imported_check_roots:
        for candidate, root in (
            (normalized_file, normalized_root),
            (resolved_file, resolved_root),
        ):
            try:
                rel_parts = candidate.relative_to(root).parts
            except ValueError:
                rel_parts = ()
            if rel_parts and rel_parts[0] == IMPORTED_PROJECTS:
                return True
    return any(
        resolved_file == other_root or other_root in resolved_file.parents
        for other_root in other_project_roots
    )


def _expand_include_glob(
    glob_expr: str,
    is_wildcard: bool,
    resolved_project_folder: str,
    resolved_project_name: str,
    resolved_including_dir: Optional[pathlib.Path],
    base_projects_folder: Dict[str, pathlib.Path],
) -> List[str]:
    """Expand a LookML include glob to deduplicated, sorted resolved file paths."""
    if is_wildcard:
        normalized_project_root = pathlib.Path(
            os.path.normpath(pathlib.Path(resolved_project_folder).absolute())
        )
        resolved_project_root = pathlib.Path(resolved_project_folder).resolve()
        other_project_roots, imported_check_roots = _partition_project_roots(
            normalized_project_root,
            resolved_project_root,
            resolved_including_dir,
            resolved_project_name,
            base_projects_folder,
        )
    else:
        other_project_roots = ()
        imported_check_roots = ()

    included_files: List[str] = []
    seen_in_glob: Set[str] = set()
    for matched in sorted(
        set(
            glob.glob(glob_expr, recursive=True)
            + glob.glob(f"{glob_expr}.lkml", recursive=True)
        )
    ):
        p = pathlib.Path(matched)
        # We don't want to match directories. The '**' glob can be used to
        # recurse into directories, but LookML wildcards do not traverse
        # imported_projects/ folders (those require explicit //project/... includes).
        if not p.is_file():
            continue
        resolved_file = p.resolve()
        if is_wildcard and _is_in_imported_project(
            pathlib.Path(os.path.normpath(p.absolute())),
            resolved_file,
            imported_check_roots,
            other_project_roots,
        ):
            continue
        resolved_str = str(resolved_file)
        if resolved_str not in seen_in_glob:
            seen_in_glob.add(resolved_str)
            included_files.append(resolved_str)
    return included_files


@dataclass
class LookerModel:
    connection: str
    includes: List[str]
    explores: List[dict]
    resolved_includes: List[ProjectInclude]
    # Views declared in the model file itself. Only their refinements are used.
    views: List[dict] = field(default_factory=list)
    # Refinement sources (included files and inline model view declarations)
    # in top-to-bottom model declaration order.
    refinement_sources: List[Union[ProjectInclude, dict]] = field(default_factory=list)

    @staticmethod
    def from_looker_dict(
        looker_model_dict: dict,
        base_project_name: str,
        root_project_name: Optional[str],
        base_projects_folders: Dict[str, pathlib.Path],
        path: str,
        source_config: LookMLSourceConfig,
        reporter: LookMLSourceReport,
        declaration_order: Optional[List[Tuple[str, int]]] = None,
    ) -> "LookerModel":
        logger.debug(f"Loading model from {path}")
        connection = looker_model_dict["connection"]
        includes = looker_model_dict.get("includes", [])
        views = looker_model_dict.get("views", [])
        resolved_includes: List[ProjectInclude] = []
        refinement_sources: List[Union[ProjectInclude, dict]] = []
        model_resolved_path = str(pathlib.Path(path).resolve())
        seen_so_far: Set[str] = {model_resolved_path}
        if declaration_order is not None:
            traversal_path = pathlib.Path(path).stem
            for kind, idx in declaration_order:
                if kind == "include" and idx < len(includes):
                    batch = LookerModel.resolve_includes(
                        [includes[idx]],
                        base_project_name,
                        root_project_name,
                        base_projects_folders,
                        path,
                        source_config,
                        reporter,
                        seen_so_far=seen_so_far,
                        traversal_path=traversal_path,
                    )
                    resolved_includes.extend(batch)
                    refinement_sources.extend(batch)
                elif kind == "view" and idx < len(views):
                    refinement_sources.append(views[idx])
        else:
            resolved_includes = LookerModel.resolve_includes(
                includes,
                base_project_name,
                root_project_name,
                base_projects_folders,
                path,
                source_config,
                reporter,
                seen_so_far=seen_so_far,
                traversal_path=pathlib.Path(path).stem,
            )
        logger.debug(f"{path} has resolved_includes: {resolved_includes}")
        explores = looker_model_dict.get("explores", [])

        explore_files = [
            x.include
            for x in resolved_includes
            if x.include.endswith(EXPLORE_FILE_EXTENSION)
        ]
        for included_file in explore_files:
            try:
                parsed = load_and_preprocess_file(
                    path=included_file,
                    reporter=reporter,
                    source_config=source_config,
                )
                included_explores = parsed.get("explores", [])
                explores.extend(included_explores)
            except Exception as e:
                reporter.warning(
                    title="Error Loading Include",
                    message="Failed to load include file",
                    context=f"Include Details: {included_file}",
                    exc=e,
                    log=False,
                )
                # continue in this case, as it might be better to load and resolve whatever we can

        return LookerModel(
            connection=connection,
            includes=includes,
            resolved_includes=resolved_includes,
            explores=explores,
            views=views,
            refinement_sources=refinement_sources,
        )

    @staticmethod
    def resolve_includes(
        includes: List[str],
        project_name: str,
        root_project_name: Optional[str],
        base_projects_folder: Dict[str, pathlib.Path],
        path: str,
        source_config: LookMLSourceConfig,
        reporter: LookMLSourceReport,
        seen_so_far: Set[str],
        traversal_path: str = "",  # a cosmetic parameter to aid debugging
    ) -> List[ProjectInclude]:
        """Resolve ``include`` statements in LookML model files to a list of ``.lkml`` files.

        For rules on how LookML ``include`` statements are written, see
            https://docs.looker.com/data-modeling/getting-started/ide-folders#wildcard_examples
        """

        resolved = []
        resolved_including_dir: Optional[pathlib.Path] = None
        for inc in includes:
            # Filter out dashboards and manifests - dashboards come from the looker source.
            if _is_skipped_include_file(inc):
                logger.debug(f"include '{inc}' is skipped, ignoring it")
                continue

            resolved_project_name = project_name
            resolved_project_folder = str(base_projects_folder[project_name])

            # Massage the looker include into a valid glob wildcard expression
            if inc.startswith("//"):
                # remote include, let's see if we have the project checked out locally
                (remote_project, project_local_path) = inc[2:].split("/", maxsplit=1)
                if remote_project in base_projects_folder:
                    resolved_project_folder = str(base_projects_folder[remote_project])
                    glob_expr = f"{resolved_project_folder}/{project_local_path}"
                    resolved_project_name = remote_project
                else:
                    logger.warning(
                        f"Resolving {inc} failed. Could not find a locally checked out reference for {remote_project}"
                    )
                    continue
            elif inc.startswith("/"):
                glob_expr = f"{resolved_project_folder}{inc}"

                # The include path is sometimes '/{project_name}/{path_within_project}'
                # instead of '//{project_name}/{path_within_project}' or '/{path_within_project}'.
                #
                # TODO: I can't seem to find any documentation on this pattern, but we definitely
                # have seen it in the wild. Example from Mozilla's public looker-hub repo:
                # https://github.com/mozilla/looker-hub/blob/f491ca51ce1add87c338e6723fd49bc6ae4015ca/fenix/explores/activation.explore.lkml#L7
                # As such, we try to handle it but are as defensive as possible.

                non_base_project_name = project_name
                if project_name == BASE_PROJECT_NAME and root_project_name is not None:
                    non_base_project_name = root_project_name
                if non_base_project_name != BASE_PROJECT_NAME and inc.startswith(
                    f"/{non_base_project_name}/"
                ):
                    # This might be a local include. Let's make sure that '/{project_name}' doesn't
                    # exist as normal include in the project.
                    if not pathlib.Path(
                        f"{resolved_project_folder}/{non_base_project_name}"
                    ).exists():
                        path_within_project = pathlib.Path(*pathlib.Path(inc).parts[2:])
                        glob_expr = f"{resolved_project_folder}/{path_within_project}"
            else:
                # Need to handle a relative path.
                glob_expr = str(pathlib.Path(path).parent / inc)
            # "**" matches an arbitrary number of directories in LookML
            # we also resolve these paths to absolute paths so we can de-dup effectively later on
            is_wildcard = glob.has_magic(inc)
            is_remote_include = inc.startswith("//")
            if is_wildcard and not is_remote_include and resolved_including_dir is None:
                resolved_including_dir = pathlib.Path(path).parent.resolve()
            included_files = _expand_include_glob(
                glob_expr=glob_expr,
                is_wildcard=is_wildcard,
                resolved_project_folder=resolved_project_folder,
                resolved_project_name=resolved_project_name,
                resolved_including_dir=(
                    None if is_remote_include else resolved_including_dir
                ),
                base_projects_folder=base_projects_folder,
            )
            logger.debug(
                f"traversal_path={traversal_path}, included_files = {included_files}, seen_so_far: {seen_so_far}"
            )
            if not is_wildcard and not included_files:
                reporter.warning(
                    title="Error Resolving Include",
                    message="Cannot resolve included file",
                    context=f"Include: {inc}, path: {path}, traversal_path: {traversal_path}",
                )
            elif not included_files:
                reporter.warning(
                    title="Error Resolving Include",
                    message="Did not find anything matching the wildcard include",
                    context=f"Include: {inc}, path: {path}, traversal_path: {traversal_path}",
                )
            # Only load files that we haven't seen so far, and drop dashboards
            # and manifests a wildcard matched.
            included_files = [
                x
                for x in included_files
                if x not in seen_so_far and not _is_skipped_include_file(x)
            ]
            loaded_in_batch: List[str] = []
            for included_file in included_files:
                if included_file in seen_so_far:
                    continue
                logger.debug(
                    f"Will be loading {included_file}, traversed here via {traversal_path}"
                )
                seen_so_far.add(included_file)
                try:
                    parsed = load_and_preprocess_file(
                        path=included_file,
                        reporter=reporter,
                        source_config=source_config,
                    )
                    if "includes" in parsed:  # we have more includes to resolve!
                        resolved.extend(
                            LookerModel.resolve_includes(
                                parsed["includes"],
                                resolved_project_name,
                                root_project_name,
                                base_projects_folder,
                                included_file,
                                source_config,
                                reporter,
                                seen_so_far,
                                traversal_path=f"{traversal_path} -> {pathlib.Path(included_file).stem}",
                            )
                        )
                    loaded_in_batch.append(included_file)
                except Exception as e:
                    reporter.warning(
                        title="Error Loading Include File",
                        message="Failed to load included file",
                        context=f"Include Details: {included_file}",
                        exc=e,
                        log=False,
                    )
                    # continue in this case, as it might be better to load and resolve whatever we can

            resolved.extend(
                [
                    ProjectInclude(project=resolved_project_name, include=f)
                    for f in loaded_in_batch
                ]
            )
        return resolved


@dataclass
class LookerViewFile:
    absolute_file_path: str
    connection: Optional[LookerConnectionDefinition]
    includes: List[str]
    resolved_includes: List[ProjectInclude]
    views: List[Dict]
    raw_file_content: str
    _resolved_includes_loader: Optional[Callable[[], List[ProjectInclude]]] = field(
        default=None, repr=False, compare=False
    )

    def get_resolved_includes(self) -> List[ProjectInclude]:
        """Return resolved includes, computing them lazily on first access."""
        if self._resolved_includes_loader is not None:
            self.resolved_includes = self._resolved_includes_loader()
            self._resolved_includes_loader = None
        return self.resolved_includes

    @classmethod
    def from_looker_dict(
        cls,
        absolute_file_path: str,
        looker_view_file_dict: dict,
        project_name: str,
        root_project_name: Optional[str],
        base_projects_folder: Dict[str, pathlib.Path],
        raw_file_content: str,
        source_config: LookMLSourceConfig,
        reporter: LookMLSourceReport,
    ) -> "LookerViewFile":
        logger.debug(f"Loading view file at {absolute_file_path}")
        includes = looker_view_file_dict.get("includes", [])
        resolved_path = str(pathlib.Path(absolute_file_path).resolve())
        cached_includes: Optional[List[ProjectInclude]] = None

        def _load_resolved_includes() -> List[ProjectInclude]:
            nonlocal cached_includes
            if cached_includes is None:
                cached_includes = LookerModel.resolve_includes(
                    includes,
                    project_name,
                    root_project_name,
                    base_projects_folder,
                    absolute_file_path,
                    source_config,
                    reporter,
                    seen_so_far={resolved_path},
                )
                logger.debug(
                    f"resolved_includes for {absolute_file_path} is {cached_includes}"
                )
            return cached_includes

        views = looker_view_file_dict.get("views", [])

        return cls(
            absolute_file_path=absolute_file_path,
            connection=None,
            includes=includes,
            resolved_includes=[],
            views=views,
            raw_file_content=raw_file_content,
            _resolved_includes_loader=_load_resolved_includes if includes else None,
        )
