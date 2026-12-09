import logging
from typing import Iterable, Iterator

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
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    ListedEntry,
    ObjectLister,
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.report import (
    UnstructuredSourceReport,
)

logger = logging.getLogger(__name__)


def _allowed_entries(
    entries: Iterable[ListedEntry],
    path_spec: PathSpec,
    report: UnstructuredSourceReport,
) -> Iterator[ListedEntry]:
    # `exclude` and hidden-path rules apply to files and folders alike.
    for entry in entries:
        if path_spec.folder_allowed(entry.uri):
            yield entry
        else:
            report.unstructured_paths_excluded += 1


def unstructured_workunits(
    path_spec: PathSpec,
    include: str,
    lister: ObjectLister,
    emitter: FileObjectEmitter,
    report: UnstructuredSourceReport,
) -> Iterable[MetadataWorkUnit]:
    """Catalog the files under each folder (or the one file) `include` names.

    `include` is the path spec's include in the URI form the source names datasets
    with. A missing or unreadable path is reported and skipped, so one bad path
    does not stop the others.
    """
    config = path_spec.unstructured
    try:
        corpus_uris = list(resolve_corpus_uris(include, lister))
    except StoreAccessError as e:
        report.failure(
            title="Unstructured path could not be listed",
            message="Check that the path exists and the credentials can list it.",
            context=e.uri,
            exc=e,
        )
        return
    if not corpus_uris:
        report.warning(
            title="Unstructured path matched no folders",
            message="No folder matches the wildcards in the path.",
            context=include,
        )

    for corpus_uri in corpus_uris:
        report.unstructured_corpora_scanned += 1
        try:
            if not corpus_uri.endswith("/"):
                obj = lister.get_object(corpus_uri)
                if obj is not None:
                    report.unstructured_files_listed += 1
                    if path_spec.folder_allowed(obj.uri):
                        report.unstructured_files_cataloged += 1
                        yield from emitter.file_workunits(
                            lister.with_details(obj), corpus_uri=None
                        )
                    continue
                corpus_uri += "/"

            object_store = get_object_store_for_uri(corpus_uri)
            assert object_store is not None
            root_key = object_store.get_object_key(corpus_uri)

            scan = scan_corpus(
                root_key,
                _allowed_entries(lister.list_entries(corpus_uri), path_spec, report),
                config,
            )
        except StoreAccessError as e:
            report.failure(
                title="Unstructured path could not be listed",
                message="Check that the path exists and the credentials can list it.",
                context=e.uri,
                exc=e,
            )
            continue

        report.unstructured_files_listed += (
            scan.stats.number_of_files + scan.stats.files_beyond_max_depth
        )
        report.unstructured_files_beyond_max_depth += scan.stats.files_beyond_max_depth
        report.unstructured_files_cataloged += len(scan.selected)
        if scan.sampled:
            report.unstructured_corpora_sampled.append(corpus_uri)
        if scan.stats.number_of_files == 0 and scan.stats.number_of_subfolders == 0:
            report.warning(
                title="Unstructured path holds no files",
                message="The folder is empty or does not exist.",
                context=corpus_uri,
            )
            continue
        logger.info(
            f"Cataloging {len(scan.selected)} of {scan.stats.number_of_files} files "
            f"under {corpus_uri}"
        )
        try:
            selected = [lister.with_details(obj) for obj in scan.selected]
        except StoreAccessError as e:
            report.failure(
                title="Unstructured file details could not be read",
                message="Listing worked but reading file details failed.",
                context=e.uri,
                exc=e,
            )
            continue
        yield from emitter.corpus_workunits(
            corpus_uri, scan.model_copy(update={"selected": selected})
        )
