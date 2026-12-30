"""Tests for NotionSource."""

from typing import Any
from unittest.mock import create_autospec, patch

import pytest
from pydantic import SecretStr

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.notion.notion_config import NotionSourceConfig
from datahub.ingestion.source.notion.notion_hierarchy import NotionHierarchyExtractor
from datahub.ingestion.source.notion.notion_report import NotionSourceReport
from datahub.ingestion.source.notion.notion_source import (
    PROP_CONTENT_HASH,
    NotionSource,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
)
from datahub.ingestion.source.unstructured.chunking_source import (
    DocumentChunkingSource,
    SkipMarkerReadError,
)
from datahub.sdk.document import Document
from tests.unit.ingestion.source.notion.conftest import (
    PAGE_ID,
    document_infos,
    make_notion_source,
)


def test_source_initialization(notion_source):
    assert notion_source.config is not None
    assert notion_source.report is not None
    assert notion_source.document_builder is not None


def test_extract_notion_url():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    # Setup parent metadata
    source.notion_parent_metadata = {
        "test-page-id": {"url": "https://www.notion.so/Test-Page-123"}
    }

    # Test metadata with page_id
    metadata = {"data_source": {"record_locator": {"page_id": "test-page-id"}}}

    url = source._extract_notion_url(metadata)
    assert url == "https://www.notion.so/Test-Page-123"


def test_extract_notion_url_missing_page_id():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    metadata: dict[str, Any] = {"data_source": {"record_locator": {}}}

    url = source._extract_notion_url(metadata)
    assert url is None


def test_extract_notion_url_not_in_map():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    source.notion_parent_metadata = {}

    metadata = {"data_source": {"record_locator": {"page_id": "unknown-page-id"}}}

    url = source._extract_notion_url(metadata)
    # URL is now constructed from page_id even if not in metadata map
    assert url == "https://www.notion.so/unknownpageid"


def test_extract_notion_parent_urn_page_parent():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    # Setup parent metadata
    source.notion_parent_metadata = {
        "child-page-id": {"parent": {"type": "page_id", "page_id": "parent-page-id"}}
    }

    metadata = {"data_source": {"record_locator": {"page_id": "child-page-id"}}}

    parent_urn = source._extract_notion_parent_urn([], metadata)
    assert parent_urn is not None
    assert "urn:li:document:" in parent_urn


def test_extract_notion_parent_urn_database_parent():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    # Setup parent metadata
    source.notion_parent_metadata = {
        "child-page-id": {
            "parent": {"type": "database_id", "database_id": "parent-db-id"}
        }
    }

    metadata = {"data_source": {"record_locator": {"page_id": "child-page-id"}}}

    parent_urn = source._extract_notion_parent_urn([], metadata)
    assert parent_urn is not None
    assert "urn:li:document:" in parent_urn


def test_extract_notion_parent_urn_workspace_parent():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    # Setup parent metadata
    source.notion_parent_metadata = {
        "child-page-id": {"parent": {"type": "workspace", "workspace": True}}
    }

    metadata = {"data_source": {"record_locator": {"page_id": "child-page-id"}}}

    parent_urn = source._extract_notion_parent_urn([], metadata)
    assert parent_urn is None


def test_extract_notion_parent_urn_no_parent():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    source.notion_parent_metadata = {}

    metadata = {"data_source": {"record_locator": {"page_id": "unknown-page-id"}}}

    parent_urn = source._extract_notion_parent_urn([], metadata)
    assert parent_urn is None


def test_should_skip_file_does_not_drop_descendants_with_different_id_prefix():
    """The recursive walker reaches descendants whose Notion v2 IDs diverge in
    the first 8-13 chars from the root's ID (different time-window prefix).
    These must not be filtered out — they're legitimate descendants emitted by
    the indexer, in-scope by construction."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    # A descendant with a totally divergent ID — would previously have been
    # silently dropped by the 13-char prefix heuristic.
    data = {
        "elements": [
            {
                "text": "This is some longer content that definitely passes the minimum length requirement for filtering"
            }
        ],
        "metadata": {
            "data_source": {
                "record_locator": {"page_id": "2f6fc6a6-4277-81cb-b744-d1baeec0bda5"}
            }
        },
    }

    assert source._should_skip_file(data, set()) is False


def test_should_skip_file_empty_document():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        database_ids=["abcdef01234567890123456789012345"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    data: dict[str, Any] = {"elements": [], "metadata": {}}

    assert source._should_skip_file(data, set()) is True


def test_should_skip_file_text_too_short():
    # min_text_length is opt-in (default 0); set it explicitly to exercise the filter.
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        database_ids=["abcdef01234567890123456789012345"],
        filtering={"min_text_length": 50},
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    data = {"elements": [{"text": "Short"}], "metadata": {}}

    assert source._should_skip_file(data, set()) is True


def test_should_not_skip_short_file_by_default():
    # With the default min_text_length of 0, short (non-empty) docs are embedded.
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        database_ids=["abcdef01234567890123456789012345"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    data = {"elements": [{"text": "Short"}], "metadata": {}}

    assert source._should_skip_file(data, set()) is False


def test_should_skip_file_text_long_enough():
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        database_ids=["abcdef01234567890123456789012345"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    data = {
        "elements": [
            {
                "text": "This is a longer piece of text that should pass the minimum length check"
            }
        ],
        "metadata": {},
    }

    assert source._should_skip_file(data, set()) is False


# Stateful Ingestion Tests


def test_stale_removal_keeps_its_saved_state_across_the_upgrade(notion_source):
    """Another job id would start from an empty state, so pages deleted in Notion
    around the upgrade would never be removed from DataHub."""
    assert notion_source.stale_entity_removal_handler.job_id == (
        StaleEntityRemovalHandler.compute_job_id(notion_source.infer_platform())
    )


def test_report_is_notion_source_report(notion_source):
    """Verify report is NotionSourceReport with both stateful and file tracking fields."""
    assert isinstance(notion_source.report, NotionSourceReport)
    # Check stateful ingestion report fields exist
    assert hasattr(notion_source.report, "soft_deleted_stale_entities")
    assert hasattr(notion_source.report, "last_state_non_deletable_entities")
    # Check file tracking fields exist
    assert hasattr(notion_source.report, "num_files_scanned")
    assert hasattr(notion_source.report, "num_files_processed")
    assert hasattr(notion_source.report, "report_file_skipped")


def test_source_platform_attribute():
    """Verify platform attribute is set for checkpoint job_id generation."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    assert source.platform == "notion"


def test_extract_notion_parent_urn_with_ingested_pages():
    """Test that parent URNs are only emitted for pages that are being ingested."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)

    # Setup parent metadata
    source.notion_parent_metadata = {
        "child-page-id": {"parent": {"type": "page_id", "page_id": "parent-page-id"}}
    }

    metadata = {"data_source": {"record_locator": {"page_id": "child-page-id"}}}

    # Test 1: Parent page is in ingested set - should return URN
    ingested_page_ids = {"parent-page-id", "child-page-id"}
    parent_urn = source._extract_notion_parent_urn([], metadata, ingested_page_ids)
    assert parent_urn is not None
    assert "urn:li:document:" in parent_urn

    # Test 2: Parent page is NOT in ingested set - should return None
    ingested_page_ids_without_parent = {"child-page-id"}
    parent_urn = source._extract_notion_parent_urn(
        [], metadata, ingested_page_ids_without_parent
    )
    assert parent_urn is None


@pytest.mark.usefixtures("inline_processing_stub")
def test_browse_path_failure_reports_warning_and_still_emits():
    """A browse-path failure surfaces as a report warning but never drops the doc."""
    from datahub.metadata.schema_classes import DocumentInfoClass

    source = make_notion_source(page_ids=[PAGE_ID])
    source.notion_parent_metadata = {
        "child": {"parent": {"type": "page_id", "page_id": "root"}},
        "root": {"parent": {"type": "workspace", "workspace": True}},
    }

    data = {
        "elements": [{"type": "Title", "text": "Child", "metadata": {}}],
        "metadata": {"data_source": {"record_locator": {"page_id": "child"}}},
    }

    with patch.object(
        NotionHierarchyExtractor,
        "build_browse_path_v2",
        autospec=True,
        side_effect=RuntimeError("boom"),
    ):
        workunits = list(source._create_document_entity(data, {"child", "root"}))

    # Document still emitted despite the browse-path failure.
    assert any(
        isinstance(wu, MetadataWorkUnit)
        and wu.get_aspect_of_type(DocumentInfoClass) is not None
        for wu in workunits
    )
    # Failure surfaces as a structured warning -> "succeeded with warnings".
    assert any(
        warning.title == "Browse path generation failed"
        for warning in source.report.warnings
    )


def test_build_notion_document_urn_matches_parent_urn():
    """Browse-path URNs must match the URN derived for parent references."""
    source = make_notion_source(page_ids=[PAGE_ID])
    source.notion_parent_metadata = {
        "child-page-id": {"parent": {"type": "page_id", "page_id": "parent-page-id"}}
    }
    metadata = {"data_source": {"record_locator": {"page_id": "child-page-id"}}}

    parent_urn = source._extract_notion_parent_urn(
        [], metadata, {"child-page-id", "parent-page-id"}
    )
    assert parent_urn == source._build_notion_document_urn("parent-page-id")


def test_notion_title_for_page_falls_back_to_page_id():
    source = make_notion_source(page_ids=[PAGE_ID])
    source.notion_page_titles = {"known": "Known Title"}

    assert source._notion_title_for_page("known") == "Known Title"
    assert source._notion_title_for_page("unknown") == "unknown"


def test_source_emits_hierarchical_browse_path():
    """The source wiring should produce a BrowsePathsV2 with ancestor URNs/titles."""
    source = make_notion_source(page_ids=[PAGE_ID])
    source.notion_parent_metadata = {
        "child": {"parent": {"type": "page_id", "page_id": "parent"}},
        "parent": {"parent": {"type": "page_id", "page_id": "root"}},
        "root": {"parent": {"type": "workspace", "workspace": True}},
    }
    source.notion_page_titles = {
        "parent": "Parent Page",
        "root": "Root Page",
    }
    ingested = {"child", "parent", "root"}

    browse_path = NotionHierarchyExtractor.build_browse_path_v2(
        page_id="child",
        parent_metadata=source.notion_parent_metadata,
        urn_builder=source._build_notion_document_urn,
        title_resolver=source._notion_title_for_page,
        ingested_page_ids=ingested,
    )

    assert browse_path is not None
    assert [e.id for e in browse_path.path] == ["Root Page", "Parent Page"]
    assert browse_path.path[0].urn == source._build_notion_document_urn("root")
    assert browse_path.path[1].urn == source._build_notion_document_urn("parent")


def test_stateful_ingestion_config_disabled_by_default():
    """Test that stateful ingestion is disabled by default (no config set)."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )

    # Stateful ingestion is not configured (None or enabled=False)
    assert (
        config.stateful_ingestion is None or config.stateful_ingestion.enabled is False
    )


def test_stateful_ingestion_config_settings():
    """Test that stateful ingestion config can be parsed with correct settings."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
        stateful_ingestion={
            "enabled": True,
            "remove_stale_metadata": True,
            "fail_safe_threshold": 75.0,
        },
    )

    # Verify stateful ingestion config is parsed correctly
    assert config.stateful_ingestion is not None
    assert config.stateful_ingestion.enabled is True
    assert config.stateful_ingestion.remove_stale_metadata is True
    assert config.stateful_ingestion.fail_safe_threshold == 75.0


def test_max_documents_default():
    """Test that max_documents defaults to 10000."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)
    assert source.chunking_source.config.max_documents == 10000


def test_max_documents_limit_raises_error():
    """Test that RuntimeError propagates from chunking_source when max_documents is hit."""
    config = NotionSourceConfig(
        api_key=SecretStr("secret_test_key"),
        page_ids=["2bffc6a6-4277-8024-97c9-d0f26faa4480"],
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
    )
    ctx = PipelineContext(run_id="test")
    source = NotionSource(config=config, ctx=ctx)
    source.chunking_source.config.max_documents = 2

    def make_data(page_id: str) -> dict:
        return {
            "elements": [{"text": "Some content", "type": "NarrativeText"}],
            "metadata": {
                "data_source": {"record_locator": {"page_id": page_id}},
                "filetype": "text/plain",
            },
        }

    mock_doc = create_autospec(Document, instance=True)
    mock_doc.urn = "urn:li:document:notion.page-1"
    mock_doc.as_workunits.return_value = iter([])

    # Disable embedding and stub chunking to avoid needing `unstructured` installed
    source.chunking_source.embedding_model = None
    dummy_chunk = [{"text": "Some content", "type": "NarrativeText"}]

    with (
        patch.object(
            source.document_builder,
            "build_document_entity",
            autospec=True,
            return_value=mock_doc,
        ),
        patch.object(
            source.chunking_source,
            "_chunk_elements",
            autospec=True,
            return_value=dummy_chunk,
        ),
    ):
        # First document — should succeed
        list(source._create_document_entity(make_data("page-1")))
        assert source.report.num_documents_created == 1
        assert source.report.num_documents_limit_reached is False

        # Second document — hits the limit
        with pytest.raises(RuntimeError, match="Document limit of 2 reached"):
            list(source._create_document_entity(make_data("page-2")))

    assert source.report.num_documents_limit_reached is True
    assert source.report.num_documents_created == 1


def test_embedding_stats_aggregation(notion_source):
    """Test that embedding statistics from chunking source are aggregated into notion report."""
    # Verify embedding fields exist on the report
    assert hasattr(notion_source.report, "num_documents_with_embeddings")
    assert hasattr(notion_source.report, "num_embedding_failures")
    assert hasattr(notion_source.report, "embedding_failures")

    # Simulate chunking source having some embedding stats
    notion_source.chunking_source.report.num_documents_with_embeddings = 5
    notion_source.chunking_source.report.num_embedding_failures = 2
    notion_source.chunking_source.report.embedding_failures.append(
        "urn:li:document:test1: Error 1"
    )
    notion_source.chunking_source.report.embedding_failures.append(
        "urn:li:document:test2: Error 2"
    )

    # Get the report (should aggregate stats)
    final_report = notion_source.get_report()

    # Verify stats were copied
    assert final_report.num_documents_with_embeddings == 5
    assert final_report.num_embedding_failures == 2
    assert len(final_report.embedding_failures) == 2
    # Convert LossyList to list for comparison
    failures_list = list(final_report.embedding_failures)
    assert "urn:li:document:test1: Error 1" in failures_list
    assert "urn:li:document:test2: Error 2" in failures_list


def test_notion_types_filter_unknown_fields_paragraph_icon():
    """unstructured-ingest 1.4.28 models Paragraph.icon (AI-603); construction must succeed."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks import Paragraph

    NotionSource._monkeypatch_notion_types_filter_unknown_fields()

    icon = {"type": "emoji", "emoji": "📝"}
    paragraph = Paragraph(color="default", icon=icon)
    assert paragraph.color == "default"
    assert paragraph.icon == icon


def test_notion_types_filter_unknown_fields_page_is_archived():
    """Observed alongside AI-603: Page now includes 'is_archived'. Filter must cover Page, not just blocks."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.page import Page

    NotionSource._monkeypatch_notion_types_filter_unknown_fields()

    page = Page(
        id="abc",
        created_time="2026-01-01T00:00:00Z",
        created_by=None,
        last_edited_time="2026-01-01T00:00:00Z",
        last_edited_by=None,
        archived=False,
        in_trash=False,
        properties={},
        parent=None,
        url="https://www.notion.so/abc",
        public_url="",
        is_archived=False,
    )
    assert page.id == "abc"
    assert not hasattr(page, "is_archived")


def test_notion_types_filter_unknown_fields_generic_for_future_additions():
    """Verify the filter covers blocks AND other notion types so any future Notion field is dropped."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks import (
        Heading,
        Quote,
        ToDo,
    )

    NotionSource._monkeypatch_notion_types_filter_unknown_fields()

    Heading(color="default", is_toggleable=False, hypothetical_future_field="x")
    Quote(color="default", made_up_field=42)
    ToDo(color="default", checked=True, brand_new_2030_field=["a", "b"])


def test_notion_types_filter_unknown_fields_is_idempotent():
    """Applying the patch twice must not double-wrap or break valid construction."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks import Paragraph

    NotionSource._monkeypatch_notion_types_filter_unknown_fields()
    NotionSource._monkeypatch_notion_types_filter_unknown_fields()

    paragraph = Paragraph(color="default")
    assert paragraph.color == "default"


def test_icon_dispatcher_unknown_types_returns_none_for_named_icon():
    """Notion's new built-in named icon type ({type: 'icon', icon: {...}})
    must not raise — observed live breaking the indexer's page discovery."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks.callout import (
        Icon,
    )

    NotionSource._monkeypatch_icon_dispatcher_unknown_types()

    result = Icon.from_dict(
        {"type": "icon", "icon": {"name": "departures", "color": "green"}}
    )
    assert result is None


def test_icon_dispatcher_handles_none_payload():
    """Callout.from_dict passes data.pop('icon') (which can be None for
    callouts with no icon) straight into Icon.from_dict — must not crash."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks.callout import (
        Icon,
    )

    NotionSource._monkeypatch_icon_dispatcher_unknown_types()

    assert Icon.from_dict(None) is None


def test_icon_dispatcher_unknown_types_preserves_known_types():
    """Emoji, external, and file icons must still parse after the patch."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks.callout import (
        EmojiIcon,
        FileIcon,
        Icon,
    )

    NotionSource._monkeypatch_icon_dispatcher_unknown_types()

    emoji_result = Icon.from_dict({"type": "emoji", "emoji": "📝"})
    assert isinstance(emoji_result, EmojiIcon)
    assert emoji_result.emoji == "📝"

    file_result = Icon.from_dict(
        {"type": "file", "file": {"url": "https://example.com/icon.png"}}
    )
    assert isinstance(file_result, FileIcon)


def test_unstructured_ingest_syncblock_handles_null_synced_from():
    """1.4.28 already treats synced_from=null as an original block; do not re-patch."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.blocks.synced_block import (
        DuplicateSyncedBlock,
        OriginalSyncedBlock,
        SyncBlock,
    )

    original = SyncBlock.from_dict({"synced_from": None})
    assert isinstance(original, OriginalSyncedBlock)

    duplicate = SyncBlock.from_dict(
        {"synced_from": {"type": "block_id", "block_id": "abc"}}
    )
    assert isinstance(duplicate, DuplicateSyncedBlock)
    assert duplicate.block_id == "abc"


def test_empty_original_synced_block_is_reported(
    notion_source, config, pipeline_context
):
    """Report empty original synced blocks using the outer Block id, once per wrap."""
    pytest.importorskip("unstructured_ingest")
    from unstructured_ingest.processes.connectors.notion.types.block import Block
    from unstructured_ingest.processes.connectors.notion.types.blocks.synced_block import (
        DuplicateSyncedBlock,
        OriginalSyncedBlock,
    )

    def block_payload(block_id: str, synced_block: dict) -> dict:
        return {
            "id": block_id,
            "type": "synced_block",
            "created_time": "2024-01-01T00:00:00.000Z",
            "last_edited_time": "2024-01-01T00:00:00.000Z",
            "created_by": {"id": "user-1"},
            "last_edited_by": {"id": "user-1"},
            "archived": False,
            "in_trash": False,
            "has_children": True,
            "parent": {"type": "page_id", "page_id": "page-1"},
            "synced_block": synced_block,
        }

    notion_source._warn_on_empty_original_synced_blocks()
    notion_source._warn_on_empty_original_synced_blocks()

    empty = Block.from_dict(block_payload("block-empty", {"synced_from": None}))
    assert isinstance(empty.block, OriginalSyncedBlock)
    assert notion_source.report.num_synced_blocks_skipped == 1
    assert "block-empty" in list(notion_source.report.synced_blocks_skipped)

    duplicate = Block.from_dict(
        block_payload(
            "block-dup",
            {"synced_from": {"type": "block_id", "block_id": "abc"}},
        )
    )
    assert isinstance(duplicate.block, DuplicateSyncedBlock)
    assert notion_source.report.num_synced_blocks_skipped == 1

    other_source = NotionSource(config=config, ctx=pipeline_context)
    other_source._warn_on_empty_original_synced_blocks()
    Block.from_dict(block_payload("block-other", {"synced_from": None}))
    assert other_source.report.num_synced_blocks_skipped == 1
    assert notion_source.report.num_synced_blocks_skipped == 1


@pytest.mark.parametrize(
    "error",
    [
        SkipMarkerReadError("read failed"),
        RuntimeError("provider returned no vectors"),
        Exception("AuthFailure: credentials could not be validated"),
    ],
)
def test_embedding_failure_leaves_page_retryable(error: Exception) -> None:
    """The page is emitted without a content hash, so the next run embeds it again."""
    source = make_notion_source(page_ids=[PAGE_ID])
    data = {
        "elements": [{"type": "NarrativeText", "text": "hello", "metadata": {}}],
        "metadata": {"data_source": {"record_locator": {"page_id": PAGE_ID}}},
    }
    with patch.object(
        DocumentChunkingSource,
        "process_elements_inline",
        autospec=True,
        side_effect=error,
    ):
        workunits = list(source._create_document_entity(data))

    (info,) = document_infos(workunits).values()
    assert info.customProperties[PROP_CONTENT_HASH] == ""
    assert source.report.num_files_processed == 0
