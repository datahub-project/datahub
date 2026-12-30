from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.embeddings import ServerEmbeddingRunError
from datahub.ingestion.source.documents.kit.limits import report_limit_reached
from datahub.ingestion.source.unstructured.chunking_config import (
    ChunkingConfig,
    DataHubConnectionConfig,
    DocumentChunkingSourceConfig,
    EmbeddingConfig,
)
from datahub.ingestion.source.unstructured.chunking_source import (
    DocumentChunkingReport,
    DocumentChunkingSource,
)
from datahub.utilities.lossy_collections import LossyList

ELEMENT_TYPE_NARRATIVE_TEXT = "NarrativeText"


@dataclass
class DocumentEmbeddingReport(SourceReport):
    documents_embedding_deferred: int = 0

    # Copied from the chunking source by sync_embedding_report.
    num_documents_with_embeddings: int = 0
    num_embedding_failures: int = 0
    embedding_failures: LossyList[str] = field(default_factory=LossyList)
    num_documents_limit_reached: bool = False
    num_documents_truncated_oversized: int = 0
    num_documents_dropped_oversized: int = 0


@dataclass
class EmbedResult:
    workunits: List[MetadataWorkUnit]
    # Why the document has no embeddings. Already reported; the caller only has to make
    # sure the next run does not skip the document as unchanged.
    error: Optional[Exception] = None
    # Set when this document was embedded but used up max_documents. Already reported as
    # a failure; the caller has to stop the run after emitting the document.
    limit_error: Optional[RuntimeError] = None

    @property
    def succeeded(self) -> bool:
        return self.error is None


def create_inline_chunking_source(
    ctx: PipelineContext,
    chunking: ChunkingConfig,
    embedding: EmbeddingConfig,
    max_documents: int,
) -> DocumentChunkingSource:
    return DocumentChunkingSource(
        ctx=ctx,
        config=DocumentChunkingSourceConfig(
            datahub=DataHubConnectionConfig(),  # Not used in inline mode
            chunking=chunking,
            embedding=embedding,
            max_documents=max_documents,
        ),
        standalone=False,
        graph=ctx.graph,  # Loads the embedding config from the server
    )


def text_element(text: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
    return {"type": ELEMENT_TYPE_NARRATIVE_TEXT, "text": text, "metadata": metadata}


def embed_inline(
    chunking_source: DocumentChunkingSource,
    report: DocumentEmbeddingReport,
    document_urn: str,
    elements: List[Dict[str, Any]],
    source_text_sha256: str,
    context: str,
) -> EmbedResult:
    """Chunk and embed one document, turning per-document errors into a result.

    Workunits are collected rather than yielded so that a caller can record the outcome
    on the document before emitting it. ServerEmbeddingRunError propagates: it would
    fail the same way for every remaining document, so it has to end the run.

    `source_text_sha256` must hash the exact text stored on the document, because the
    server compares it with its own hash to detect stale embeddings.
    """
    workunits: List[MetadataWorkUnit] = []
    try:
        for workunit in chunking_source.process_elements_inline(
            document_urn=document_urn,
            elements=elements,
            source_text_sha256=source_text_sha256,
        ):
            # The chunking source marks its output as belonging to another source's
            # document. Here it is the caller's own, and the mark would keep the framework
            # from writing its status, leaving a restored document hidden.
            workunit.is_primary_source = True
            workunits.append(workunit)
    except ServerEmbeddingRunError:
        raise
    except Exception as e:
        if (
            isinstance(e, RuntimeError)
            and chunking_source.report.num_documents_limit_reached
        ):
            # Reported together with setting the flag: a caller that stops on the flag
            # without a recorded failure would let stale removal delete the rest.
            report_limit_reached(
                report,
                setting="max_documents",
                limit=chunking_source.config.max_documents,
                exc=e,
            )
            report.num_documents_limit_reached = True
            return EmbedResult(workunits=workunits, limit_error=e)
        report.documents_embedding_deferred += 1
        report.warning(
            title="Embedding generation deferred",
            message="The document was ingested without embeddings; they will be "
            "retried on the next run.",
            context=context,
            exc=e,
        )
        return EmbedResult(workunits=workunits, error=e)
    return EmbedResult(workunits=workunits)


def sync_embedding_report(
    report: DocumentEmbeddingReport, chunking_report: DocumentChunkingReport
) -> None:
    """Copy the chunking counters. Safe to call from get_report, which runs repeatedly."""
    report.num_documents_with_embeddings = chunking_report.num_documents_with_embeddings
    report.num_embedding_failures = chunking_report.num_embedding_failures
    report.embedding_failures = LossyList()
    report.embedding_failures.extend(chunking_report.embedding_failures)
    # Only ever set: a source that enforces max_documents itself has its own flag.
    if chunking_report.num_documents_limit_reached:
        report.num_documents_limit_reached = True
    report.num_documents_truncated_oversized = (
        chunking_report.num_documents_truncated_oversized
    )
    report.num_documents_dropped_oversized = (
        chunking_report.num_documents_dropped_oversized
    )


def merge_chunking_logs(
    report: SourceReport, chunking_report: DocumentChunkingReport
) -> None:
    """Copy warnings and failures raised while embedding into the source's report.

    The chunking source logs to its own report, which the pipeline never prints; without
    this, truncated or dropped embeddings would be invisible. Call it once, at the end of
    the run.
    """
    for entry in chunking_report.warnings:
        for context in entry.context or [None]:
            report.warning(
                title=entry.title, message=entry.message, context=context, log=False
            )
    for entry in chunking_report.failures:
        for context in entry.context or [None]:
            report.failure(
                title=entry.title, message=entry.message, context=context, log=False
            )
