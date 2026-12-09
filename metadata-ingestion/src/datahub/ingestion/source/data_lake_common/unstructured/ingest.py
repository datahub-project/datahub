import logging
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Iterable, List, Tuple, Union

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.data_lake_common.object_store import (
    get_object_store_for_uri,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.corpus import scan_corpus
from datahub.ingestion.source.data_lake_common.unstructured.corpus_resolver import (
    resolve_corpus_uris,
)
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    ObjectLister,
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusResult,
    DetailFailure,
    StoredObject,
)
from datahub.ingestion.source.data_lake_common.unstructured.parallel import (
    ordered_parallel_map,
)
from datahub.ingestion.source.data_lake_common.unstructured.report import (
    UnstructuredSourceReport,
)

logger = logging.getLogger(__name__)


def _detail_one(
    lister: ObjectLister, obj: StoredObject
) -> Union[StoredObject, DetailFailure]:
    try:
        return lister.with_details(obj)
    except StoreAccessError as e:
        return DetailFailure(uri=obj.uri, message=str(e))


def _with_details(
    objs: List[StoredObject], lister: ObjectLister, detail_pool: ThreadPoolExecutor
) -> Tuple[List[StoredObject], List[DetailFailure]]:
    """Fills in each file's details; a file whose details cannot be read is still
    cataloged with what its listing returned."""
    detailed: List[StoredObject] = []
    failures: List[DetailFailure] = []
    outcomes = detail_pool.map(partial(_detail_one, lister), objs)
    for obj, outcome in zip(objs, outcomes, strict=True):
        if isinstance(outcome, DetailFailure):
            failures.append(outcome)
            detailed.append(obj)
        else:
            detailed.append(outcome)
    return detailed, failures


def _scan_path(
    uri: str,
    path_spec: PathSpec,
    lister: ObjectLister,
    detail_pool: ThreadPoolExecutor,
) -> CorpusResult:
    try:
        if not uri.endswith("/"):
            obj = lister.get_object(uri)
            if obj is not None:
                if not path_spec.folder_allowed(obj.uri):
                    return CorpusResult(uri=uri)
                (detailed,), failures = _with_details([obj], lister, detail_pool)
                return CorpusResult(
                    uri=uri, single_file=detailed, detail_failures=failures
                )
            uri += "/"
        object_store = get_object_store_for_uri(uri)
        assert object_store is not None
        scan = scan_corpus(
            object_store.get_object_key(uri),
            lister.list_entries(uri),
            path_spec.unstructured,
            allowed=path_spec.folder_allowed,
        )
        selected, failures = _with_details(scan.selected, lister, detail_pool)
        return CorpusResult(
            uri=uri,
            scan=scan.model_copy(update={"selected": selected}),
            detail_failures=failures,
        )
    except StoreAccessError as e:
        return CorpusResult(uri=uri, error_kind=e.kind, error_message=str(e))


def _is_empty(result: CorpusResult) -> bool:
    return result.scan is not None and (
        result.scan.stats.number_of_files == 0
        and result.scan.stats.number_of_subfolders == 0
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
    report.unstructured_files_cataloged += len(result.scan.selected)
    if result.scan.sampled:
        report.unstructured_corpora_sampled.append(result.uri)
    if _is_empty(result):
        report.warning(
            title="Unstructured path holds no files",
            message="The folder is empty, does not exist, or every file in it is "
            "excluded.",
            context=result.uri,
        )


def _result_workunits(
    result: CorpusResult, emitter: FileObjectEmitter
) -> Iterable[MetadataWorkUnit]:
    if result.single_file is not None:
        yield from emitter.file_workunits(result.single_file, corpus_uri=None)
        return
    if result.scan is None or _is_empty(result):
        return
    logger.info(
        f"Cataloging {len(result.scan.selected)} of "
        f"{result.scan.stats.number_of_files} files under {result.uri}"
    )
    yield from emitter.corpus_workunits(result.uri, result.scan.stats)
    for obj in result.scan.selected:
        yield from emitter.file_workunits(obj, result.uri)


def unstructured_workunits(
    path_spec: PathSpec,
    include: str,
    lister: ObjectLister,
    emitter: FileObjectEmitter,
    report: UnstructuredSourceReport,
) -> Iterable[MetadataWorkUnit]:
    """Catalog the files under each folder (or the one file) `include` names.

    `include` is the path spec's include in the URI form the source names
    datasets with. Paths are listed on `max_workers` threads and emitted in path
    order from this thread. A missing or unreadable path is a failure for that
    path only.
    """
    config = path_spec.unstructured
    try:
        uris = list(resolve_corpus_uris(include, lister))
    except StoreAccessError as e:
        report.failure(
            title="Unstructured path could not be listed",
            message="Check that the path exists and the credentials can list it.",
            context=f"{e.uri}: {e}",
        )
        return
    if not uris:
        report.warning(
            title="Unstructured path matched no folders",
            message="No folder matches the wildcards in the path.",
            context=include,
        )
        return

    # A separate pool for per-file details: corpus workers wait on it, and
    # sharing their pool could leave every thread waiting.
    with ThreadPoolExecutor(max_workers=config.max_workers) as detail_pool:
        scan = partial(
            _scan_path, path_spec=path_spec, lister=lister, detail_pool=detail_pool
        )
        for result in ordered_parallel_map(scan, uris, config.max_workers):
            _report_result(result, report)
            yield from _result_workunits(result, emitter)
