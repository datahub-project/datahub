"""Report classes for Confluence source."""

from dataclasses import dataclass, field
from typing import List, Tuple

from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclass
class ConfluenceSourceReport(StaleEntityRemovalSourceReport):
    """Ingestion report for Confluence source."""

    # Space-level metrics
    spaces_scanned: int = 0
    spaces_processed: int = 0
    spaces_failed: int = 0
    failed_spaces: List[str] = field(default_factory=list)
    # Pages the last run ingested that this run did not list, checked because
    # part of the run failed to list and they may have moved into it.
    moved_pages_rechecked: int = 0
    # Of those, the ones kept because they still exist or could not be checked,
    # plus those past the recheck limit, kept unchecked.
    moved_pages_kept: int = 0
    moved_pages_over_limit: int = 0

    # Page-level metrics
    pages_scanned: int = 0
    pages_processed: int = 0
    pages_skipped: int = 0
    pages_failed: int = 0
    failed_pages: List[Tuple[str, str]] = field(default_factory=list)

    # Folder-level metrics
    folders_ingested: int = 0
    folders_failed: int = 0

    # Content metrics
    total_text_extracted_bytes: int = 0
    total_chunks_generated: int = 0
    total_embeddings_generated: int = 0

    # User mentions, resolved to display names through the user API
    mentions_resolved: int = 0
    mentions_unresolved: int = 0
    # Mentions written as links to an existing DataHub user
    mentions_linked: int = 0
    jira_links_resolved: int = 0
    jira_links_unresolved: int = 0

    # Embedding statistics (from chunking source)
    num_documents_with_embeddings: int = 0
    num_embedding_failures: int = 0
    embedding_failures: LossyList[str] = field(default_factory=LossyList)
    num_documents_limit_reached: bool = False

    # Performance metrics
    avg_page_processing_time_seconds: float = 0.0
    _total_processing_time: float = field(default=0.0, repr=False)
    _page_count_for_timing: int = field(default=0, repr=False)

    def report_space_scanned(self, space_key: str) -> None:
        """Record that a space was scanned."""
        self.spaces_scanned += 1

    def report_space_processed(self, space_key: str) -> None:
        """Record successful space processing."""
        self.spaces_processed += 1

    def report_space_failed(
        self, space_key: str, exc: BaseException, kept: bool = False
    ) -> None:
        """Record a space whose pages could not all be listed. With `kept`, the
        pages ingested from it before are kept from stale entity removal, so it
        is a warning. Otherwise it is a failure, so stale entity removal skips
        the run instead of soft-deleting the pages that were not listed."""
        self.spaces_failed += 1
        self.failed_spaces.append(space_key)
        if kept:
            self.warning(
                title="Failed to list pages in space",
                message="Some pages in this space were not ingested. The pages "
                "ingested from it before are kept rather than soft-deleted.",
                context=space_key,
                exc=exc,
            )
            return
        self.failure(
            title="Failed to list pages in space",
            message="Some pages in this space were not ingested. Stale entity "
            "removal is skipped for this run so they are not soft-deleted.",
            context=space_key,
            exc=exc,
        )

    def report_space_truncated(
        self, space_key: str, max_pages: int, kept: bool = False
    ) -> None:
        """Record a space cut short at max_pages_per_space. It counts as failed,
        not processed. With `kept`, the space's pages from before that this run
        did not reach are kept from stale entity removal, so it is a warning.
        Otherwise it is a failure, because stale removal would soft-delete the
        pages beyond the cap."""
        self.spaces_failed += 1
        self.failed_spaces.append(space_key)
        if kept:
            self.warning(
                title="Space stopped at max_pages_per_space",
                message="Pages beyond max_pages_per_space were not ingested. "
                "The pages ingested from this space before are kept rather than "
                "soft-deleted, so pages deleted from it are not removed either. "
                "Raise max_pages_per_space to ingest the whole space.",
                context=f"{space_key}: max_pages_per_space={max_pages}",
            )
            return
        self.failure(
            title="Space stopped at max_pages_per_space",
            message="Pages beyond max_pages_per_space were not ingested, so "
            "stale removal is skipped for this run. Raise max_pages_per_space "
            "to ingest the whole space.",
            context=f"{space_key}: max_pages_per_space={max_pages}",
        )

    def report_page_scanned(self) -> None:
        """Record that a page was scanned."""
        self.pages_scanned += 1

    def report_page_processed(self, page_id: str, processing_time: float = 0.0) -> None:
        """Record successful page processing."""
        self.pages_processed += 1
        if processing_time > 0:
            self._total_processing_time += processing_time
            self._page_count_for_timing += 1
            self.avg_page_processing_time_seconds = (
                self._total_processing_time / self._page_count_for_timing
            )

    def report_page_skipped(self, page_id: str, reason: str) -> None:
        """Record that a page was skipped."""
        self.pages_skipped += 1
        self.warning(message="Skipped page", context=f"{page_id}: {reason}", log=False)

    def report_page_failed(self, page_id: str, space_key: str, error: str) -> None:
        """Record page processing failure."""
        self.pages_failed += 1
        self.failed_pages.append((space_key, page_id))
        self.failure(message="Failed to process page", context=f"{page_id}: {error}")

    def report_folder_failed(self, folder_id: str, error: str) -> None:
        """Record a folder discovery/emission failure.

        Folders are a best-effort hierarchy reconstruction layered on top of the
        pages we already ingest, so a folder problem is reported as a warning
        rather than a hard failure — it must never sink the ingestion job.
        """
        self.folders_failed += 1
        self.warning(
            message="Failed to process folder",
            context=f"{folder_id}: {error}",
            log=False,
        )

    def report_text_extracted(self, num_bytes: int) -> None:
        """Record text extraction metrics."""
        self.total_text_extracted_bytes += num_bytes

    def report_chunks_generated(self, num_chunks: int) -> None:
        """Record chunk generation metrics."""
        self.total_chunks_generated += num_chunks

    def report_embeddings_generated(self, num_embeddings: int) -> None:
        """Record embedding generation metrics."""
        self.total_embeddings_generated += num_embeddings
