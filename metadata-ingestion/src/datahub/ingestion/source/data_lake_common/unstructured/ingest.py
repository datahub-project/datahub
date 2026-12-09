import logging
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Callable, Iterable, Iterator, List, Optional, Union

from pydantic import BaseModel, ConfigDict

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.data_lake_common.object_store import (
    get_object_store_for_uri,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.corpus import scan_corpus
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    literal_except_wildcards,
    resolve_corpus_paths,
)
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    ObjectLister,
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusPath,
    CorpusResult,
    DetailedObjects,
    DetailFailure,
    ListedEntry,
    PathKind,
    StoredObject,
)
from datahub.ingestion.source.data_lake_common.unstructured.modified_by import (
    ModifiedByLookup,
    ModifiedByLookupError,
)
from datahub.ingestion.source.data_lake_common.unstructured.parallel import (
    ordered_parallel_map,
)
from datahub.ingestion.source.data_lake_common.unstructured.report import (
    UnstructuredSourceReport,
)
from datahub.ingestion.source.data_lake_common.unstructured.state import (
    CatalogedFileKeeper,
)

logger = logging.getLogger(__name__)


class _ScanContext(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    path_spec: PathSpec
    lister: ObjectLister
    detail_pool: ThreadPoolExecutor
    cataloged_urn: Callable[[StoredObject], Optional[str]]
    modified_by: Optional[ModifiedByLookup] = None


def _detail_one(
    lister: ObjectLister, obj: StoredObject
) -> Union[StoredObject, DetailFailure]:
    try:
        return lister.with_details(obj)
    except StoreAccessError as e:
        return DetailFailure(uri=obj.uri, message=str(e))


def _with_details(objs: List[StoredObject], ctx: _ScanContext) -> DetailedObjects:
    """Fills in each file's details; a file whose details cannot be read is still
    cataloged with what its listing returned."""
    detailed = DetailedObjects(objects=[], failures=[])
    outcomes = ctx.detail_pool.map(partial(_detail_one, ctx.lister), objs)
    for obj, outcome in zip(objs, outcomes, strict=True):
        if isinstance(outcome, DetailFailure):
            detailed.failures.append(outcome)
            detailed.objects.append(obj)
        else:
            detailed.objects.append(outcome)
    return detailed


def _with_modified_by(
    objs: List[StoredObject], ctx: _ScanContext, result: CorpusResult
) -> List[StoredObject]:
    """Adds who last wrote each file; when the logs cannot be read the files are
    kept as they are and the error is recorded on the result."""
    if ctx.modified_by is None or not objs:
        return objs
    try:
        writers = ctx.modified_by.lookup(objs)
    except ModifiedByLookupError as e:
        result.modified_by_error = str(e)
        return objs
    return [
        obj.model_copy(update={"modified_by": writers[obj.uri]})
        if obj.uri in writers
        else obj
        for obj in objs
    ]


def _scan_file(path: CorpusPath, obj: StoredObject, ctx: _ScanContext) -> CorpusResult:
    if not ctx.path_spec.folder_allowed(obj.uri):
        return CorpusResult(uri=path.uri)
    detailed = _with_details([obj], ctx)
    result = CorpusResult(uri=path.uri, detail_failures=detailed.failures)
    result.single_file = _with_modified_by(detailed.objects, ctx, result)[0]
    return result


def document_entries(
    entries: Iterable[ListedEntry], path_spec: PathSpec
) -> Iterator[ListedEntry]:
    # Table-format files under a spec that also names tables are cataloged as
    # tables, so they are neither documents nor counted in folder statistics.
    for entry in entries:
        if not (isinstance(entry, StoredObject) and path_spec.is_table_file(entry.uri)):
            yield entry


def _scan_folder(uri: str, ctx: _ScanContext) -> CorpusResult:
    object_store = get_object_store_for_uri(uri)
    assert object_store is not None
    scan = scan_corpus(
        object_store.get_object_key(uri),
        document_entries(ctx.lister.list_entries(uri), ctx.path_spec),
        ctx.path_spec.unstructured,
        allowed=ctx.path_spec.folder_allowed,
        cataloged_urn=ctx.cataloged_urn,
    )
    detailed = _with_details(scan.selection.selected, ctx)
    result = CorpusResult(uri=uri, detail_failures=detailed.failures)
    selected = _with_modified_by(detailed.objects, ctx, result)
    selection = scan.selection.model_copy(update={"selected": selected})
    result.scan = scan.model_copy(update={"selection": selection})
    return result


def _scan_path(path: CorpusPath, ctx: _ScanContext) -> CorpusResult:
    try:
        if path.kind != PathKind.FOLDER:
            obj = ctx.lister.get_object(path.uri)
            if obj is not None:
                return _scan_file(path, obj, ctx)
            if path.kind == PathKind.FILE:
                return CorpusResult(uri=path.uri, missing_file=True)
        folder_uri = path.uri if path.uri.endswith("/") else path.uri + "/"
        return _scan_folder(folder_uri, ctx)
    except StoreAccessError as e:
        return CorpusResult(uri=path.uri, error_kind=e.kind, error_message=str(e))


def _holds_nothing(result: CorpusResult) -> bool:
    if result.scan is None:
        return False
    stats = result.scan.stats
    return (
        stats.number_of_files == 0
        and stats.number_of_subfolders == 0
        and stats.files_beyond_max_depth == 0
    )


def _report_result(result: CorpusResult, report: UnstructuredSourceReport) -> None:
    report.unstructured_corpora_scanned += 1
    if result.error_kind is not None:
        report.failure(
            title="Unstructured path could not be listed",
            message="Check that the path exists and the credentials can list it.",
            context=f"{result.uri}: {result.error_message}",
        )
        return
    if result.missing_file:
        report.warning(
            title="Unstructured file not found",
            message="The include names a file that does not exist under this folder.",
            context=result.uri,
        )
        return
    if result.modified_by_error is not None:
        report.warning(
            title="Unstructured last-modified-by could not be read",
            message="The files were cataloged without who last modified them.",
            context=f"{result.uri}: {result.modified_by_error}",
        )
    if result.detail_failures:
        report.warning(
            title="Unstructured file details could not be read",
            message="These files were cataloged with the details their listing "
            "returned, so MIME type or content language may be missing.",
            context=", ".join(failure.uri for failure in result.detail_failures),
        )
    if result.single_file is not None:
        report.unstructured_files_listed += 1
        report.unstructured_files_cataloged += 1
        report.unstructured_files_with_modified_by += int(
            result.single_file.modified_by is not None
        )
        return
    if result.scan is None:
        report.unstructured_paths_excluded += 1
        return
    stats = result.scan.stats
    report.unstructured_files_listed += (
        stats.number_of_files + stats.files_beyond_max_depth
    )
    report.unstructured_files_beyond_max_depth += stats.files_beyond_max_depth
    report.unstructured_paths_excluded += stats.paths_excluded
    report.unstructured_files_cataloged += len(result.scan.selection.selected)
    report.unstructured_files_with_modified_by += sum(
        obj.modified_by is not None for obj in result.scan.selection.selected
    )
    report.unstructured_files_kept_from_earlier_runs += len(result.scan.kept_urns)
    if result.scan.selection.sampled:
        report.unstructured_corpora_sampled.append(result.uri)
    if _holds_nothing(result):
        report.warning(
            title="Unstructured path holds no files",
            message="The folder is empty, does not exist, or every file in it is "
            "excluded.",
            context=result.uri,
        )


def _result_workunits(
    result: CorpusResult, emitter: FileObjectEmitter, keeper: CatalogedFileKeeper
) -> Iterable[MetadataWorkUnit]:
    if result.single_file is not None:
        yield from emitter.file_workunits(result.single_file, corpus_uri=None)
        return
    if result.scan is None or _holds_nothing(result):
        return
    for urn in result.scan.kept_urns:
        keeper.keep(urn)
    selected = result.scan.selection.selected
    logger.info(
        f"Cataloging {len(selected)} of {result.scan.stats.number_of_files} files "
        f"under {result.uri}"
    )
    yield from emitter.corpus_workunits(result.uri, result.scan.stats)
    for obj in selected:
        yield from emitter.file_workunits(obj, result.uri)


def _same_uri(uri: str) -> str:
    return uri


def with_literal_excludes(
    spec: PathSpec, to_uri: Callable[[str], str] = _same_uri
) -> PathSpec:
    """The spec as unstructured ingestion applies it: each exclude rewritten by
    `to_uri` into the form files are listed under, with only `*` and `**` as
    wildcards."""
    if not spec.exclude:
        return spec
    # Revalidated rather than copied: PathSpec caches derived values.
    return PathSpec.model_validate(
        {
            **spec.model_dump(),
            "exclude": [literal_except_wildcards(to_uri(e)) for e in spec.exclude],
        }
    )


def unstructured_workunits(
    path_spec: PathSpec,
    lister: ObjectLister,
    emitter: FileObjectEmitter,
    report: UnstructuredSourceReport,
    keeper: CatalogedFileKeeper,
    max_workers: int,
    to_uri: Callable[[str], str] = _same_uri,
    modified_by: Optional[ModifiedByLookup] = None,
) -> Iterable[MetadataWorkUnit]:
    """Catalog the files under each folder (or the one file) the path spec's
    include names.

    `to_uri` rewrites the include and excludes into the URI form the lister
    reports files under. Paths are listed on `max_workers` threads and emitted
    in path order from this thread. A missing or unreadable path is a failure
    for that path only.
    """
    include = to_uri(path_spec.unstructured_include)
    path_spec = with_literal_excludes(path_spec, to_uri)
    resolution_errors: List[StoreAccessError] = []

    def resolution_failed(e: StoreAccessError) -> None:
        resolution_errors.append(e)
        report.failure(
            title="Unstructured path could not be listed",
            message="Check that the path exists and the credentials can list it.",
            context=f"{e.uri}: {e}",
        )

    paths = list(resolve_corpus_paths(include, lister, resolution_failed))
    if not paths and not resolution_errors:
        report.warning(
            title="Unstructured path matched no folders",
            message="No folder matches the wildcards in the path.",
            context=include,
        )
        return

    previous = keeper.previously_cataloged()

    def cataloged_urn(obj: StoredObject) -> Optional[str]:
        if not previous:
            return None
        urn = emitter.dataset_urn(obj.uri)
        return urn if urn in previous else None

    # A separate pool for per-file details: corpus workers wait on it, and
    # sharing their pool could leave every thread waiting.
    with ThreadPoolExecutor(max_workers=max_workers) as detail_pool:
        ctx = _ScanContext(
            path_spec=path_spec,
            lister=lister,
            detail_pool=detail_pool,
            cataloged_urn=cataloged_urn,
            modified_by=modified_by,
        )
        for result in ordered_parallel_map(
            partial(_scan_path, ctx=ctx), paths, max_workers
        ):
            _report_result(result, report)
            yield from _result_workunits(result, emitter, keeper)
