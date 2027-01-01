from dataclasses import dataclass, field
from typing import List, Set, Tuple

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclass
class SharePointSourceReport(StaleEntityRemovalSourceReport):
    """Tracks per-run metrics for the SharePoint source in both modes."""

    # Site-level metrics (both modes)
    sites_scanned: int = 0
    sites_processed: int = 0
    sites_failed: int = 0
    failed_sites: List[str] = field(default_factory=list)
    # Mode 'both' reads each site and library once per mode, so the totals count
    # distinct ids. The leading underscore keeps the sets out of the printed report.
    _scanned_site_ids: Set[str] = field(default_factory=set, repr=False)
    _processed_site_ids: Set[str] = field(default_factory=set, repr=False)
    _failed_site_ids: Set[str] = field(default_factory=set, repr=False)
    _scanned_library_ids: Set[str] = field(default_factory=set, repr=False)

    # Data lake mode
    libraries_scanned: int = 0
    libraries_processed: int = 0
    files_scanned: int = 0
    files_processed: int = 0
    files_skipped: int = 0
    files_failed: int = 0
    failed_files: LossyList[str] = field(default_factory=LossyList)
    total_bytes_scanned: int = 0
    files_without_schema: int = 0

    # Document mode
    pages_scanned: int = 0
    pages_processed: int = 0
    pages_failed: int = 0
    failed_pages: LossyList[Tuple[str, str]] = field(default_factory=LossyList)
    doc_files_scanned: int = 0
    doc_files_processed: int = 0
    doc_files_failed: int = 0
    doc_files_skipped: int = 0
    files_too_large: int = 0
    pages_unavailable_sites: int = 0
    total_text_extracted_bytes: int = 0

    # Embedding statistics (mirrored from DocumentChunkingSource)
    num_documents_with_embeddings: int = 0
    num_embedding_failures: int = 0
    embedding_failures: LossyList[str] = field(default_factory=LossyList)
    num_documents_limit_reached: bool = False

    def report_site_scanned(self, site_id: str) -> None:
        self._scanned_site_ids.add(site_id)
        self.sites_scanned = len(self._scanned_site_ids)

    def report_site_processed(self, site_id: str) -> None:
        # A site that failed in one mode stays failed, whatever the other mode does.
        if site_id not in self._failed_site_ids:
            self._processed_site_ids.add(site_id)
            self.sites_processed = len(self._processed_site_ids)

    def report_site_failed(
        self, site_id: str, site_path: str, exc: BaseException
    ) -> None:
        if site_id not in self._failed_site_ids:
            self._failed_site_ids.add(site_id)
            self.failed_sites.append(site_path)
        self._processed_site_ids.discard(site_id)
        self.sites_failed = len(self._failed_site_ids)
        self.sites_processed = len(self._processed_site_ids)
        # A failure, not a warning: only failures stop stale-entity removal from
        # deleting what this site held because it could not be read this run.
        self.failure(
            title="SharePoint site could not be read",
            message="Failed to process site; entities it holds are kept.",
            context=site_path,
            exc=exc,
        )

    def report_library_scanned(self, library_id: str) -> None:
        self._scanned_library_ids.add(library_id)
        self.libraries_scanned = len(self._scanned_library_ids)

    def report_library_processed(self) -> None:
        self.libraries_processed += 1

    def report_file_scanned(self, size_bytes: int = 0) -> None:
        self.files_scanned += 1
        self.total_bytes_scanned += size_bytes

    def report_file_processed(self) -> None:
        self.files_processed += 1

    def report_file_skipped(self) -> None:
        # Files outside file_types are expected in any library: a counter, not a
        # warning per file.
        self.files_skipped += 1

    def report_file_failed(self, path: str, exc: BaseException) -> None:
        self.files_failed += 1
        self.failed_files.append(path)
        self.failure(
            title="SharePoint file could not be ingested",
            message="Failed to process file.",
            context=path,
            exc=exc,
        )

    def report_page_scanned(self) -> None:
        self.pages_scanned += 1

    def report_page_processed(self) -> None:
        self.pages_processed += 1

    def report_page_failed(
        self, page_id: str, site_path: str, exc: BaseException
    ) -> None:
        self.pages_failed += 1
        self.failed_pages.append((site_path, page_id))
        self.failure(
            title="SharePoint page could not be ingested",
            message="Failed to process page.",
            context=f"{site_path}: {page_id}",
            exc=exc,
        )

    def report_pages_unlisted(self, site_path: str, exc: BaseException) -> None:
        self.failure(
            title="SharePoint pages could not be listed",
            message=(
                "Failed to list the pages of a site; its pages are kept. "
                "Check that the app has the Graph permission to read pages."
            ),
            context=site_path,
            exc=exc,
        )

    def report_doc_file_failed(self, path: str, exc: BaseException) -> None:
        self.doc_files_failed += 1
        self.failed_files.append(path)
        self.failure(
            title="SharePoint document file could not be ingested",
            message="Failed to extract or emit a document file.",
            context=path,
            exc=exc,
        )

    def report_doc_file_skipped(self) -> None:
        self.doc_files_skipped += 1

    def report_missing_parsers(self, file_types: List[str]) -> None:
        # A failure, not a warning: an environment that lost a parser must not
        # remove the Documents an earlier run ingested with it.
        self.failure(
            title="SharePoint document parsers are not installed",
            message=(
                "Files of these types are not read, and nothing is removed as stale. "
                "'pdf' needs the unstructured[pdf] package, and 'doc' and 'ppt' need "
                "LibreOffice. Install what is missing, or remove the types from "
                "document_file_types."
            ),
            context=", ".join(file_types),
        )

    def report_doc_file_unparseable(self, path: str, exc: BaseException) -> None:
        # A warning, not a failure: the content of this file is not one of the types
        # in document_file_types, so there is no Document to keep.
        self.doc_files_skipped += 1
        self.warning(
            title="SharePoint document file type cannot be parsed",
            message=(
                "Skipped a file whose content does not match its extension or is not "
                "a supported document format."
            ),
            context=path,
            exc=exc,
        )

    def report_file_too_large(self, path: str) -> None:
        # A data_lake file over the cap is still a Dataset, only without a schema.
        self.files_too_large += 1
        self.info(
            title="SharePoint file over max_file_size_mb",
            message="Ingested a file without a schema: it is larger than max_file_size_mb.",
            context=path,
            log=False,
        )

    def report_doc_file_too_large(self, path: str) -> None:
        self.files_too_large += 1
        self.doc_files_skipped += 1
        self.warning(
            title="SharePoint document file over max_file_size_mb",
            message=(
                "Skipped a file larger than max_file_size_mb; stale-entity removal "
                "treats a Document ingested from it before as removed. Raise the "
                "cap to keep it."
            ),
            context=path,
        )

    def report_schema_inference_failed(self, path: str, exc: BaseException) -> None:
        self.warning(
            title="SharePoint file schema could not be inferred",
            message="Ingested a file without a schema: it could not be downloaded or read.",
            context=path,
            exc=exc,
        )

    def report_limit_reached(self, limit_name: str, limit: int) -> None:
        # A capped run did not see everything, so it must not soft-delete what
        # it did not reach.
        self.failure(
            title="SharePoint ingestion limit reached",
            message="Stopped at a configured limit; entities beyond it are kept.",
            context=f"{limit_name}={limit}",
        )

    def report_embedding_failed(self, document_urn: str, exc: BaseException) -> None:
        self.warning(
            title="SharePoint document embeddings failed",
            message="Document was ingested without embeddings.",
            context=document_urn,
            exc=exc,
        )

    def report_text_extracted(self, num_bytes: int) -> None:
        self.total_text_extracted_bytes += num_bytes
