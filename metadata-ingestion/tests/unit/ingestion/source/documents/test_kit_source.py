from typing import Iterable, Iterator, List, Optional
from unittest import mock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import TestConnectionReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.documents.document_import_mode import DocumentImportMode
from datahub.ingestion.source.documents.kit.builder import SourceDocumentBuilder
from datahub.ingestion.source.documents.kit.change_detection import StoredDocument
from datahub.ingestion.source.documents.kit.embedding import (
    create_inline_chunking_source,
)
from datahub.ingestion.source.documents.kit.source import (
    IncrementalDocumentSourceBase,
    IncrementalDocumentSourceReport,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
)
from datahub.ingestion.source.unstructured.chunking_config import (
    ChunkingConfig,
    EmbeddingConfig,
)
from datahub.metadata.schema_classes import StatusClass

BATCH_SIZE = "datahub.ingestion.source.documents.kit.source.STORED_DOCUMENT_BATCH_SIZE"


class ExampleConfig(StatefulIngestionConfigBase[StatefulStaleMetadataRemovalConfig]):
    pass


class ExampleSource(IncrementalDocumentSourceBase):
    platform = "example"

    def __init__(self, embeds: bool = True, failure: Optional[Exception] = None):
        ctx = PipelineContext(run_id="test")
        super().__init__(
            ExampleConfig(),
            ctx,
            IncrementalDocumentSourceReport(),
            chunking_source=create_inline_chunking_source(
                ctx, ChunkingConfig(), EmbeddingConfig(), max_documents=-1
            )
            if embeds
            else None,
            source_document_builder=SourceDocumentBuilder(
                "example", None, DocumentImportMode.EXTERNAL
            ),
        )
        self.failure = failure

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        return TestConnectionReport()

    def generate_workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.unchanged.record("urn:li:document:a", soft_deleted=False)
        if self.failure:
            raise self.failure


def failing_listing() -> Iterator[str]:
    yield from ["a", "b", "c"]
    raise ConnectionError("page 2 unavailable")


def test_listing_error_surfaces_after_the_items_it_returned() -> None:
    """Items of an unfinished batch must not be lost with the error."""
    seen: List[str] = []
    with mock.patch(BATCH_SIZE, 2), pytest.raises(ConnectionError):
        for item, _ in ExampleSource().with_stored_documents(
            failing_listing(), lambda i: i
        ):
            seen.append(item)
    assert seen == ["a", "b", "c"]


def test_only_checkable_items_are_read_and_each_gets_its_own_document() -> None:
    source = ExampleSource()
    documents = {
        name: StoredDocument(info=None, removed=False, connector_owners=[name])
        for name in ("a", "c")
    }
    with mock.patch.object(
        source, "_load_stored_documents", return_value=documents
    ) as load:
        pairs = dict(
            source.with_stored_documents(
                ["a", "b", "c"], lambda i: None if i == "b" else i
            )
        )
    load.assert_called_once_with(["a", "c"])
    assert pairs == {"a": documents["a"], "b": None, "c": documents["c"]}


def test_run_that_skips_everything_still_emits_a_workunit() -> None:
    """Without one, stale removal treats the run as a failed discovery."""
    (workunit,) = ExampleSource().get_workunits_internal()
    assert isinstance(workunit.metadata, MetadataChangeProposalWrapper)
    assert workunit.metadata.aspect == StatusClass(removed=False)


def test_embedder_warnings_reach_the_report_when_the_run_fails() -> None:
    source = ExampleSource(failure=ValueError("boom"))
    assert source.chunking_source is not None
    source.chunking_source.report.warning(title="Truncated", message="Dropped chunks")
    with pytest.raises(ValueError):
        list(source.get_workunits_internal())
    assert "Truncated" in [warning.title for warning in source.report.warnings]


def test_source_without_an_embedder_runs() -> None:
    """Sources with a datasets-only mode have no embedder in that mode."""
    source = ExampleSource(embeds=False)
    list(source.get_workunits_internal())
    result = source.embed_document("urn:li:document:a", [], "sha", "a")
    assert result.succeeded and not result.workunits
    source.get_report()
    source.close()
