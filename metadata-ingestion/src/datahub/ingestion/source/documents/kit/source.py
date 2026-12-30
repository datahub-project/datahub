from abc import abstractmethod
from dataclasses import dataclass
from functools import partial
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    TypeVar,
    Union,
)

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import MetadataWorkUnitProcessor, TestableSource
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import WorkunitProcessor
from datahub.ingestion.source.documents.kit.change_detection import (
    DOCUMENT_ENTITY_TYPE,
    DocumentChangeDetectionReport,
    StoredDocument,
    UnchangedDocumentTracker,
    load_stored_documents,
)
from datahub.ingestion.source.documents.kit.embedding import (
    DocumentEmbeddingReport,
    EmbedResult,
    embed_inline,
    merge_chunking_logs,
    sync_embedding_report,
)
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
    auto_stale_entity_removal,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source.unstructured.chunking_config import ChunkingConfig
from datahub.ingestion.source.unstructured.chunking_source import (
    DocumentChunkingSource,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)

T = TypeVar("T")

STORED_DOCUMENT_BATCH_SIZE = 100


@dataclass
class DocumentSourceReport(StaleEntityRemovalSourceReport, DocumentEmbeddingReport):
    pass


@dataclass
class IncrementalDocumentSourceReport(
    DocumentSourceReport, DocumentChangeDetectionReport
):
    pass


class DocumentSourceBase(StatefulIngestionSourceBase, TestableSource):
    """A source that emits documents and embeds them inline.

    Owns the embedder: its counters and warnings reach the source's report, and it is
    closed with the source. How items are discovered, walked and limited differs per
    source and stays in `generate_workunits`.
    """

    platform: str
    report: DocumentSourceReport

    def __init__(
        self,
        config: StatefulIngestionConfigBase[StatefulStaleMetadataRemovalConfig],
        ctx: PipelineContext,
        report: DocumentSourceReport,
        chunking_source: Optional[DocumentChunkingSource],
    ):
        """Pass no `chunking_source` when this run emits no documents, as a source that
        can also run in a datasets-only mode does."""
        # The base class is typed for StatefulIngestionConfigBase[StatefulIngestionConfig]
        # and its generic parameter is invariant, so the more specific config is rejected.
        super().__init__(config, ctx)  # type: ignore[arg-type]
        self.report = report
        self.chunking_source = chunking_source

    @abstractmethod
    def generate_workunits(self) -> Iterable[MetadataWorkUnit]:
        """Emit everything this source ingests."""

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        try:
            yield from self.generate_workunits()
        finally:
            # Also when an error ends the run, so the report still shows what happened
            # to the documents before it.
            if self.chunking_source is not None:
                merge_chunking_logs(self.report, self.chunking_source.report)

    def embed_document(
        self,
        document_urn: str,
        elements: List[Dict[str, Any]],
        source_text_sha256: str,
        context: str,
    ) -> EmbedResult:
        """See `embed_inline`."""
        if self.chunking_source is None:
            return EmbedResult(workunits=[])
        return embed_inline(
            self.chunking_source,
            self.report,
            document_urn=document_urn,
            elements=elements,
            source_text_sha256=source_text_sha256,
            context=context,
        )

    def get_report(self) -> DocumentSourceReport:
        if self.chunking_source is not None:
            sync_embedding_report(self.report, self.chunking_source.report)
        return self.report

    def close(self) -> None:
        try:
            if self.chunking_source is not None:
                self.chunking_source.close()
        finally:
            super().close()


class IncrementalDocumentSourceBase(DocumentSourceBase):
    """A document source that skips items that did not change since the last run.

    A skipped item emits nothing, so it has to be registered as still present or
    stale-entity removal would soft-delete it. The automatic removal handler only sees
    emitted workunits, so this class runs its own.
    """

    report: IncrementalDocumentSourceReport

    def __init__(
        self,
        config: StatefulIngestionConfigBase[StatefulStaleMetadataRemovalConfig],
        ctx: PipelineContext,
        report: IncrementalDocumentSourceReport,
        chunking_source: Optional[DocumentChunkingSource],
        owner_attribution_source: str,
    ):
        """`owner_attribution_source` marks the owners this source writes, so they can be
        told apart from owners added in DataHub."""
        super().__init__(config, ctx, report, chunking_source)
        self._owner_attribution_source = owner_attribution_source
        self.stale_entity_removal_handler = StaleEntityRemovalHandler(
            state_provider=self.state_provider,
            report=report,
            config=config,
            state_type_class=GenericCheckpointState,
            pipeline_name=ctx.pipeline_name,
            run_id=ctx.run_id,
            platform=self.platform,
        )
        self.unchanged = UnchangedDocumentTracker(report, self.keep_document)

    def get_excluded_workunit_processors(
        self,
    ) -> List[Union[str, Type[WorkunitProcessor]]]:
        return [AutoStaleEntityRemovalProcessor]

    def get_workunit_processors(self) -> List[Optional[MetadataWorkUnitProcessor]]:
        return [
            *super().get_workunit_processors(),
            partial(auto_stale_entity_removal, self.stale_entity_removal_handler),
        ]

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        yield from super().get_workunits_internal()
        yield from self.unchanged.presence_if_idle()

    def keep_document(self, urn: str) -> None:
        """Keep a document this run does not emit: it is unchanged, or it could not be
        read and may still exist."""
        self.stale_entity_removal_handler.add_entity_to_state(DOCUMENT_ENTITY_TYPE, urn)

    def embedding_fingerprint(self) -> Dict[str, object]:
        """The embedding settings that belong in a source's ingest fingerprint.

        A run without an embedding provider still records each item's revision, so
        enabling or switching the model must count as a change.
        """
        if self.chunking_source is None:
            return {}
        chunking: ChunkingConfig = self.chunking_source.config.chunking
        return {
            "embedding_model": self.chunking_source.embedding_model,
            "embedding_key": self.chunking_source.get_model_embedding_key(),
            "chunking": chunking.model_dump(mode="json"),
        }

    def with_stored_documents(
        self, items: Iterable[T], urn_of: Callable[[T], Optional[str]]
    ) -> Iterator[Tuple[T, Optional[StoredDocument]]]:
        """Pair each item with its stored document, reading them in batches.

        `urn_of` returns None for an item that cannot be checked for changes, such as
        one without a revision, which saves reading it. `items` may be a live listing:
        if it raises, the items it already returned are still handed out first.
        """
        batch: List[T] = []
        iterator = iter(items)
        while True:
            try:
                item = next(iterator)
            except StopIteration:
                break
            except Exception:
                yield from self._pair_with_stored(batch, urn_of)
                raise
            batch.append(item)
            if len(batch) >= STORED_DOCUMENT_BATCH_SIZE:
                yield from self._pair_with_stored(batch, urn_of)
                batch = []
        yield from self._pair_with_stored(batch, urn_of)

    def _pair_with_stored(
        self, batch: Sequence[T], urn_of: Callable[[T], Optional[str]]
    ) -> Iterator[Tuple[T, Optional[StoredDocument]]]:
        urns = [urn_of(item) for item in batch]
        stored = self._load_stored_documents([urn for urn in urns if urn])
        for item, urn in zip(batch, urns, strict=True):
            yield item, stored.get(urn) if urn else None

    def _load_stored_documents(self, urns: List[str]) -> Dict[str, StoredDocument]:
        return load_stored_documents(
            self.ctx.graph,
            urns,
            self._owner_attribution_source,
            self.report,
        )
