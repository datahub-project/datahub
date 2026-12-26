from dataclasses import dataclass, field
from typing import List, Tuple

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

    def report_site_scanned(self) -> None:
        self.sites_scanned += 1

    def report_site_processed(self) -> None:
        self.sites_processed += 1

    def report_site_failed(self, site_path: str, exc: BaseException) -> None:
        self.sites_failed += 1
        self.failed_sites.append(site_path)
        # A failure, not a warning: only failures stop stale-entity removal from
        # deleting what this site held because it could not be read this run.
        self.failure(
            title="SharePoint site could not be read",
            message="Failed to process site; entities it holds are kept.",
            context=site_path,
            exc=exc,
        )

    def report_library_scanned(self) -> None:
        self.libraries_scanned += 1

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

    def report_doc_file_unparseable(self, path: str, exc: BaseException) -> None:
        # A warning, not a failure: the file type cannot be parsed with the packages
        # installed here, so no run could ingest it and there is nothing to keep.
        self.doc_files_skipped += 1
        self.warning(
            title="SharePoint document file type cannot be parsed",
            message=(
                "Skipped a file whose type cannot be parsed with the installed "
                "packages. Install the unstructured extra for that type, or remove "
                "it from document_file_types."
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
