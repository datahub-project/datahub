from typing import Any, Callable, Iterable, Optional
from unittest.mock import create_autospec

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.embeddings import ServerEmbeddingRunError
from datahub.ingestion.source.documents.kit.embedding import (
    DocumentEmbeddingReport,
    EmbedResult,
    embed_inline,
    merge_chunking_logs,
    sync_embedding_report,
    text_element,
)
from datahub.ingestion.source.unstructured.chunking_config import (
    DocumentChunkingSourceConfig,
)
from datahub.ingestion.source.unstructured.chunking_source import (
    DocumentChunkingReport,
    DocumentChunkingSource,
    SkipMarkerReadError,
)
from datahub.metadata.schema_classes import SubTypesClass

URN = "urn:li:document:doc-1"
WORKUNIT = MetadataChangeProposalWrapper(
    entityUrn=URN, aspect=SubTypesClass(typeNames=["embedded"])
).as_workunit()


def make_chunking_source(
    error: Optional[Exception] = None, limit_reached: bool = False
) -> Any:
    """Yields one workunit, then raises `error` the way a real run does."""
    source = create_autospec(DocumentChunkingSource, instance=True)
    source.config = DocumentChunkingSourceConfig(max_documents=2)
    source.report = DocumentChunkingReport()

    def process(**_: Any) -> Iterable[MetadataWorkUnit]:
        yield WORKUNIT
        source.report.num_documents_limit_reached = limit_reached
        if error:
            raise error

    source.process_elements_inline.side_effect = process
    return source


def embed(chunking_source: Any, report: DocumentEmbeddingReport) -> EmbedResult:
    return embed_inline(
        chunking_source,
        report,
        document_urn=URN,
        elements=[text_element("hello", {})],
        source_text_sha256="abc",
        context="doc_id=doc-1",
    )


def test_embedded_document_reports_nothing() -> None:
    report = DocumentEmbeddingReport()
    result = embed(make_chunking_source(), report)

    assert result.succeeded and result.limit_error is None
    assert result.workunits == [WORKUNIT]
    assert not report.warnings and not report.failures


@pytest.mark.parametrize(
    "error",
    [
        SkipMarkerReadError("marker unreadable"),
        RuntimeError("provider returned no vectors"),
        ValueError("bad credentials"),
    ],
)
def test_document_error_is_deferred_and_does_not_block_stale_removal(
    error: Exception,
) -> None:
    report = DocumentEmbeddingReport()
    result = embed(make_chunking_source(error), report)

    assert result.error is error and not result.succeeded
    assert report.documents_embedding_deferred == 1
    assert len(report.warnings) == 1
    assert not report.failures


def test_limit_keeps_the_embeddings_and_records_a_failure() -> None:
    """The failure is what keeps stale removal from deleting unvisited documents."""
    report = DocumentEmbeddingReport()
    error = RuntimeError("limit")
    result = embed(make_chunking_source(error, limit_reached=True), report)

    assert result.limit_error is error
    assert result.succeeded and result.workunits == [WORKUNIT]
    assert report.num_documents_limit_reached
    assert len(report.failures) == 1
    assert report.documents_embedding_deferred == 0


def test_server_wide_error_ends_the_run() -> None:
    with pytest.raises(ServerEmbeddingRunError):
        embed(
            make_chunking_source(ServerEmbeddingRunError("no credits")),
            DocumentEmbeddingReport(),
        )


def test_sync_copies_counters_without_duplicating_failures() -> None:
    chunking = DocumentChunkingReport(
        num_documents_with_embeddings=3,
        num_embedding_failures=1,
        embedding_failures=["doc-1: boom"],
        num_documents_truncated_oversized=2,
        num_documents_dropped_oversized=1,
    )
    report = DocumentEmbeddingReport()
    sync_embedding_report(report, chunking)
    sync_embedding_report(report, chunking)

    assert report.num_documents_with_embeddings == 3
    assert report.num_embedding_failures == 1
    assert list(report.embedding_failures) == ["doc-1: boom"]
    assert report.num_documents_truncated_oversized == 2
    assert report.num_documents_dropped_oversized == 1


@pytest.mark.parametrize("level", ["warning", "failure"])
def test_merge_keeps_each_entry_and_its_level(level: str) -> None:
    chunking = DocumentChunkingReport()
    log: Callable[..., None] = getattr(chunking, level)
    log(title="Truncated", message="Dropped chunks", context="doc-1")
    log(title="Truncated", message="Dropped chunks", context="doc-2")
    report = DocumentEmbeddingReport()
    merge_chunking_logs(report, chunking)

    entries = list(report.warnings if level == "warning" else report.failures)
    assert len(entries) == 1
    assert list(entries[0].context) == ["doc-1", "doc-2"]


def test_sync_keeps_a_limit_flag_the_source_set_itself() -> None:
    report = DocumentEmbeddingReport(num_documents_limit_reached=True)
    sync_embedding_report(report, DocumentChunkingReport())
    assert report.num_documents_limit_reached
