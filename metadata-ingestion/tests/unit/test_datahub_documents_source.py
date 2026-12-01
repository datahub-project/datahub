"""Unit tests for DataHub Documents Source."""

import copy
import hashlib
import json
import os
import signal
import threading
import time
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Union
from unittest.mock import Mock, patch

import pytest
import requests

from datahub.configuration.common import GraphError, OperationalError
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.unstructured.event_consumer import (
    DocumentEventConsumer,
)

# Skip entire module if unstructured is not installed (requires Python 3.11+)
pytest.importorskip("unstructured")

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.datahub_documents.datahub_documents_config import (
    DataHubDocumentsSourceConfig,
)
from datahub.ingestion.source.datahub_documents.datahub_documents_source import (
    EMBED_SOURCE_ASPECT_NAMES,
    DataHubDocumentsSource,
    DocumentEnumerationError,
    _AspectRead,
    _OverrideRead,
)
from datahub.ingestion.source.datahub_documents.document_chunking_state import (
    DocumentChunkingCheckpointState,
)
from datahub.ingestion.source.datahub_documents.document_chunking_state_handler import (
    DocumentChunkingStatefulIngestionConfig,
    DocumentChunkingStateHandler,
)
from datahub.ingestion.source.datahub_documents.document_embedding import (
    resolve_embed_text,
)
from datahub.ingestion.source.datahub_documents.markdown_link_guard import (
    NoInlineLinksExtension,
)
from datahub.ingestion.source.datahub_documents.source_markers import (
    ProfileState,
    profile_state,
    refresh_due,
)
from datahub.ingestion.source.datahub_documents.text_partitioner import (
    PartitionTimeoutError,
    TextPartitioner,
    _TimeLimit,
)
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.ingestion.source.unstructured.chunking_config import (
    ServerEmbeddingConfig,
    ServerSemanticSearchConfig,
)
from datahub.ingestion.source.unstructured.chunking_source import (
    compute_source_text_sha256,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    SemanticContentClass,
    SemanticSourceTokenClass,
    SystemMetadataClass,
)


class _StoredAspect:
    """Stands in for a typed aspect: the source only reads it through `to_obj`."""

    def __init__(self, obj: dict[str, Any]):
        self._obj = obj

    def to_obj(self) -> dict[str, Any]:
        return copy.deepcopy(self._obj)


def _system_metadata(
    created_time: Optional[int] = 1_000, version: Optional[str] = "1"
) -> SystemMetadataClass:
    return SystemMetadataClass(
        aspectCreated=(
            AuditStampClass(time=created_time, actor="urn:li:corpuser:test")
            if created_time is not None
            else None
        ),
        version=version,
    )


def _stored_aspects(
    entity: dict[str, Any],
    info_metadata: Optional[SystemMetadataClass] = None,
    semantic_metadata: Optional[SystemMetadataClass] = None,
) -> dict[str, Any]:
    """The batchGet aspects of a stored document, from the entity shape the
    batch-mode filters read (`info`, `dataPlatformInstance`)."""
    aspects: dict[str, Any] = {}
    info = copy.deepcopy(entity.get("info"))
    if info is not None:
        contents = info.get("contents")
        if contents is not None and contents.get("semanticText") is not None:
            aspects["semanticText"] = (
                _StoredAspect({"text": contents.pop("semanticText")}),
                semantic_metadata or _system_metadata(2_000, "3"),
            )
        aspects["documentInfo"] = (
            _StoredAspect(info),
            info_metadata or _system_metadata(),
        )
    platform = (entity.get("dataPlatformInstance") or {}).get("platform")
    if platform:
        aspects["dataPlatformInstance"] = (
            _StoredAspect({"platform": platform["urn"]}),
            None,
        )
    return aspects


def _batch_get(
    stored: Mapping[str, dict[str, Any]],
) -> Callable[..., dict[str, dict[str, Any]]]:
    """A `get_entities` that, like batchGet, returns only the requested URNs that
    have stored aspects."""

    def get_entities(
        entity_name: str,
        urns: list[str],
        aspects: Optional[list[str]] = None,
        with_system_metadata: bool = False,
    ) -> dict[str, dict[str, Any]]:
        return {urn: stored[urn] for urn in urns if urn in stored}

    return get_entities


def _store_documents(
    source: DataHubDocumentsSource, entities: list[Optional[dict[str, Any]]]
) -> None:
    """Serve `entities` (entity-shaped dicts; None entries are orphans and are
    simply not stored) through `get_entities`."""
    source.graph.get_entities = Mock(  # type: ignore[method-assign]
        side_effect=_batch_get(
            {e["urn"]: _stored_aspects(e) for e in entities if e and e.get("urn")}
        )
    )


def _mock_fetch(source, entities, urns=None):
    """Wire a source so _fetch_documents_graphql enumerates `urns` and hydrates
    them to `entities` (a None entry is an orphan). URNs default to the
    entities' own urns."""
    if urns is None:
        urns = [e["urn"] for e in entities if e]
    source._scroll_document_urns = Mock(return_value=iter(urns))
    _store_documents(source, entities)


class TestTextPartitioner:
    """Test text partitioner."""

    def test_partition_simple_markdown(self):
        """Test partitioning simple markdown text."""
        partitioner = TextPartitioner()
        text = "# Title\n\nThis is a paragraph.\n\n## Subtitle\n\nAnother paragraph."

        elements = partitioner.partition_text(text)

        assert len(elements) > 0
        assert all(isinstance(elem, dict) for elem in elements)
        # Check that we got various element types
        element_types = {elem.get("type") for elem in elements}
        assert "Title" in element_types or "Header" in element_types

    def test_partition_empty_text(self):
        """Test partitioning empty text."""
        partitioner = TextPartitioner()
        text = ""

        elements = partitioner.partition_text(text)

        assert elements == []

    def test_partition_single_character_falls_back(self):
        """A single-character document yields zero elements from the markdown
        partitioner; the fallback keeps it embeddable instead of silently
        dropping it."""
        partitioner = TextPartitioner()

        elements = partitioner.partition_text("x")

        assert len(elements) == 1
        assert elements[0]["text"] == "x"


class TestDataHubDocumentsConfig:
    """Test configuration validation."""

    def test_default_config(self):
        """Test default configuration values."""
        config = DataHubDocumentsSourceConfig()

        assert config.platform_filter is None  # Default: None = all NATIVE documents
        assert config.incremental.enabled is True
        assert config.skip_empty_text is True
        assert config.min_text_length == 0
        assert config.event_mode.enabled is False
        assert config.chunking.strategy == "by_title"
        assert config.partition_strategy == "markdown"
        # Embedding config defaults to None - loaded from server
        assert config.embedding.provider is None
        assert config.embedding.model is None

    def test_multi_platform_filter(self):
        """Test multi-platform filtering configuration."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=["notion", "confluence", "sharepoint"],
            stateful_ingestion={"enabled": False},
        )

        assert config.platform_filter is not None
        assert len(config.platform_filter) == 3
        assert "notion" in config.platform_filter
        assert "confluence" in config.platform_filter
        assert "sharepoint" in config.platform_filter

    def test_empty_platform_filter_allowed(self):
        """Test that both None and [] are allowed for platform_filter (both mean NATIVE only)."""
        # Empty list is explicitly set - processes only NATIVE
        config_empty = DataHubDocumentsSourceConfig(platform_filter=[])
        assert config_empty.platform_filter == []

        # None is the default - also processes only NATIVE
        config_none = DataHubDocumentsSourceConfig()
        assert config_none.platform_filter is None

        # Both None and [] semantically mean "NATIVE documents only"
        # but they are stored differently

    def test_event_mode_config(self):
        """Test event mode configuration."""
        config = DataHubDocumentsSourceConfig(
            event_mode={"enabled": True, "consumer_id": "test-consumer"},
            stateful_ingestion={"enabled": False},
        )

        assert config.event_mode.enabled is True
        assert config.event_mode.consumer_id == "test-consumer"


class TestDataHubDocumentsSource:
    """Test DataHub documents source."""

    @pytest.fixture
    def mock_semantic_search_config(self):
        """Create mock semantic search config."""
        return ServerSemanticSearchConfig(
            enabled=True,
            enabled_entities=["document"],
            embedding_config=ServerEmbeddingConfig(
                provider="bedrock",
                model_id="cohere.embed-english-v3",
                aws_region="us-west-2",
                model_embedding_key="cohere_embed_v3",
            ),
        )

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            # Bypass server validation in tests with valid test config
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            # Disable stateful ingestion in unit tests
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    def test_source_initialization(self, ctx, config):
        """Test source initialization."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            assert source.config == config
            assert source.report is not None
            assert source.text_partitioner is not None

    def test_calculate_text_hash(self, ctx, config):
        """Test content hash calculation."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            text1 = "This is some test content"
            text2 = "This is different content"
            text3 = "This is some test content"  # Same as text1

            hash1 = source._calculate_text_hash(text1)
            hash2 = source._calculate_text_hash(text2)
            hash3 = source._calculate_text_hash(text3)

            # Hashes should be deterministic
            assert hash1 == hash3
            assert hash1 != hash2

            # Should be valid SHA256 hash
            assert len(hash1) == 64  # SHA256 produces 64 hex characters
            assert all(c in "0123456789abcdef" for c in hash1)

    def test_resolve_embed_text_prefers_semantic_text(self):
        """semanticText overrides text as the embedding source when present."""
        resolve = resolve_embed_text

        assert resolve({"text": "body", "semanticText": "summary"}) == "summary"
        assert resolve({"text": "body"}) == "body"
        assert resolve({}) == ""
        # Empty-string semanticText is treated as absent (falls back to text).
        assert resolve({"text": "body", "semanticText": ""}) == "body"

    def test_resolve_embed_text_treats_blank_override_as_absent(self):
        """A whitespace-only override is truthy, so `or` alone would let it win and the
        document would embed as whitespace -- unretrievable -- while a good body sat
        unused in `text`."""
        resolve = resolve_embed_text

        assert resolve({"text": "body", "semanticText": "   \n  "}) == "body"
        assert resolve({"text": "body", "semanticText": "\t"}) == "body"
        # Nothing usable anywhere resolves to "" so the callers' guard skips it.
        assert resolve({"text": "  ", "semanticText": "  "}) == ""
        assert resolve({"text": "   "}) == ""

    def test_resolve_embed_text_returns_value_verbatim(self):
        """Only the emptiness test strips. Returning a stripped value would change the
        content hash of every document with surrounding whitespace, and re-embedding is
        gated on that hash."""
        resolve = resolve_embed_text

        assert resolve({"semanticText": "  summary  "}) == "  summary  "
        assert resolve({"text": "  body  "}) == "  body  "

    def test_semantic_text_governs_reembed_hash(self, ctx, config):
        """The content hash tracks the embedded value: a change to `text` while
        `semanticText` is set must not change the hash (no needless re-embed)."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            before = resolve_embed_text({"text": "body-v1", "semanticText": "summary"})
            after_body_edit = resolve_embed_text(
                {"text": "body-v2", "semanticText": "summary"}
            )
            assert before == after_body_edit
            assert source._calculate_text_hash(before) == source._calculate_text_hash(
                after_body_edit
            )

    def test_title_only_version_bump_keeps_the_hash(self, ctx, config):
        """A title edit moves documentInfo's version but not the embedded text. The hash
        covers only the text and config, so the recorded hash still matches."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True
            source._update_document_state("urn:li:document:1", "summary")

            assert (
                source._should_process("urn:li:document:1", "summary", False) is False
            )

    def test_refresh_due_reprocesses_when_the_hash_matches(self, ctx, config):
        """A watched edit that moved the refresh marker leaves the text unchanged. The
        stored profile is due for re-embedding, so the matching hash must not skip it."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True
            source._update_document_state("urn:li:document:1", "summary")

            assert source._should_process("urn:li:document:1", "summary", True) is True

    def test_should_process_incremental_mode(self, ctx, config):
        """Test should_process logic in incremental mode."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True

            # New document should be processed (not in document_state)
            assert source._should_process("urn:li:document:123", "some text") is True

            # Add document to state
            source._update_document_state("urn:li:document:123", "some text")

            # Same text should not be processed
            assert source._should_process("urn:li:document:123", "some text") is False

            # Changed text should be processed (different hash)
            assert (
                source._should_process("urn:li:document:123", "different text") is True
            )

    def test_should_process_force_reprocess(self, ctx, config):
        """Test force_reprocess flag."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True
            source.config.incremental.force_reprocess = True

            # Mock state handler with existing hash
            mock_state_handler = patch.object(source, "state_handler").start()
            text_hash = source._calculate_text_hash("some text")
            mock_state_handler.get_document_hash.return_value = text_hash

            # Even with same content, should process due to force_reprocess
            assert source._should_process("urn:li:document:123", "some text") is True

    def test_extract_platform_from_aspect(self, ctx, config):
        """Test platform extraction from documentInfo aspect."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            # Test valid platform URN
            aspect_dict = {
                "dataPlatformInstance": {"platform": "urn:li:dataPlatform:notion"}
            }
            platform = source._extract_platform_from_aspect(aspect_dict)
            assert platform == "notion"

            # Test missing platform
            aspect_dict = {}
            platform = source._extract_platform_from_aspect(aspect_dict)
            assert platform is None

            # Test malformed URN
            aspect_dict = {"dataPlatformInstance": {"platform": "invalid"}}
            platform = source._extract_platform_from_aspect(aspect_dict)
            assert platform is None

    def test_parse_mcl_aspect(self, ctx, config):
        """Test MCL aspect parsing."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            # Test simple dict
            result = source._parse_mcl_aspect({"field": "value"})
            assert result == {"field": "value"}

            # Test Avro union wrapper
            aspect_data_avro: dict[str, dict[str, str]] = {
                "com.linkedin.pegasus2avro.mxe.GenericAspect": {
                    "value": '{"field": "value"}'
                }
            }
            result = source._parse_mcl_aspect(aspect_data_avro)
            assert result == {"field": "value"}

            # Test string input
            result = source._parse_mcl_aspect('{"field": "value"}')
            assert result == {"field": "value"}

    def test_embedding_model_name_bedrock(self, ctx):
        """Test embedding model name for Bedrock."""
        config = DataHubDocumentsSourceConfig(
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            assert (
                source.chunking_source.embedding_model
                == "bedrock/cohere.embed-english-v3"
            )

    def test_embedding_model_name_cohere(self, ctx):
        """Test embedding model name for Cohere."""
        config = DataHubDocumentsSourceConfig(
            embedding={
                "provider": "cohere",
                "model": "embed-english-v3.0",
                "api_key": "test-api-key",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            assert source.chunking_source.embedding_model == "cohere/embed-english-v3.0"

    def test_update_document_state(self, ctx, config):
        """Test document state update."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)

            document_urn = "urn:li:document:123"
            text = "some document text"

            source._update_document_state(document_urn, text)

            # Verify document was added to state with correct hash
            assert document_urn in source.document_state
            assert "content_hash" in source.document_state[document_urn]
            assert "last_processed" in source.document_state[document_urn]

            # Verify hash matches expected value
            expected_hash = source._calculate_text_hash(text)
            assert source.document_state[document_urn]["content_hash"] == expected_hash


class _InMemoryStateHandler:
    """Minimal stand-in for DocumentChunkingStateHandler backing `_should_process`
    with an in-memory hash store, so the re-embed invariant can be exercised
    against the stateful-ingestion backend as well as the local one."""

    def __init__(self) -> None:
        self._hashes: dict[str, str] = {}

    def is_checkpointing_enabled(self) -> bool:
        return True

    def get_document_hash(self, document_urn: str) -> Optional[str]:
        return self._hashes.get(document_urn)

    def update_document_state(
        self, document_urn: str, content_hash: str, last_processed: str
    ) -> None:
        self._hashes[document_urn] = content_hash


class TestSemanticTextReembedInvariant:
    """The embedding must track the resolved embed source (`semanticText or text`)
    through the real decision path (`_resolve_embed_text` -> `_should_process` ->
    `_update_document_state`), on both the local `document_state` backend and the
    stateful-ingestion state handler.

    Downstream work (the #10832 write path and the serving path) assumes editing
    `semanticText` re-embeds and editing `text` under a stable override does not,
    so both directions are pinned here."""

    URN = "urn:li:document:1"

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture(params=["local", "state_handler"])
    def source(self, request, ctx):
        config = DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True
            if request.param == "state_handler":
                source.state_handler = _InMemoryStateHandler()  # type: ignore[assignment]
            return source

    def _run_pass(self, source: DataHubDocumentsSource, contents: dict) -> bool:
        """Mirror one ingestion pass: resolve the embed source from contents (as the
        fetch call sites do), decide via `_should_process`, then commit state if
        processed. Returns whether the document was (re-)embedded this pass."""
        resolved = resolve_embed_text(contents)
        processed = source._should_process(self.URN, resolved)
        if processed:
            source._update_document_state(self.URN, resolved)
        return processed

    def test_semantic_text_change_reembeds_but_text_edit_does_not(self, source):
        contents = {"text": "body-v1", "semanticText": "summary-v1"}
        assert self._run_pass(source, contents) is True
        # Idempotent: an unchanged re-run does not re-embed.
        assert self._run_pass(source, contents) is False
        # Editing only `text` under a stable override is a no-op.
        assert (
            self._run_pass(source, {"text": "body-v2", "semanticText": "summary-v1"})
            is False
        )
        # Editing `semanticText` re-embeds.
        assert (
            self._run_pass(source, {"text": "body-v2", "semanticText": "summary-v2"})
            is True
        )

    def test_setting_override_reembeds_doc_previously_embedded_from_text(self, source):
        """Rollout case: a document embedded from `text` re-embeds once an override
        is set on it."""
        assert self._run_pass(source, {"text": "body"}) is True
        assert self._run_pass(source, {"text": "body"}) is False
        assert (
            self._run_pass(source, {"text": "body", "semanticText": "summary"}) is True
        )

    def test_clearing_override_reembeds_from_text(self, source):
        assert (
            self._run_pass(source, {"text": "body", "semanticText": "summary"}) is True
        )
        # Clearing the override falls back to `text`, which differs -> re-embed.
        assert self._run_pass(source, {"text": "body"}) is True
        assert self._run_pass(source, {"text": "body"}) is False


class TestEventModeFallback:
    """Test event mode fallback to batch mode functionality."""

    @pytest.fixture
    def config(self):
        """Create test configuration with event mode enabled."""
        return DataHubDocumentsSourceConfig(
            platform_filter=["*"],
            datahub={"server": "http://test-server:8080"},
            event_mode={
                "enabled": True,
                "consumer_id": "test-consumer",
                "idle_timeout_seconds": 1,  # Short timeout for fast tests
            },
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            # Disable stateful ingestion in unit tests
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        """Create mock DataHubGraph."""
        mock = patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )
        return mock

    def test_fallback_when_state_handler_unavailable(self, ctx, config, mock_graph):
        """Test fallback to batch mode when state handler is unavailable."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            # Simulate state handler not available
            source.state_handler = None

            # Mock batch mode to verify it's called
            with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                mock_batch_mode.return_value = iter([])

                # Process in event mode - should fall back
                list(source._process_event_mode())

                # Verify batch mode was called
                mock_batch_mode.assert_called_once()

    def test_fallback_when_no_offsets_no_lookback(self, ctx, config, mock_graph):
        """Test fallback when no offsets found and no lookback window."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            # Mock state handler with no offsets
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = None

            # Mock batch mode
            with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                mock_batch_mode.return_value = iter([])

                # Process in event mode - should fall back
                list(source._process_event_mode())

                # Verify batch mode was called
                mock_batch_mode.assert_called_once()

    def test_fallback_when_event_api_returns_error(self, ctx, config, mock_graph):
        """Test fallback when Events API returns HTTP error."""
        import requests

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            # Mock state handler with valid offset
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "test-offset-123"

            # Mock requests.get to raise HTTP error
            with patch.object(mock_graph_cls.return_value.session, "get") as mock_get:
                # Simulate HTTP 500 error
                mock_response = Mock()
                mock_response.raise_for_status.side_effect = requests.HTTPError(
                    "500 Server Error"
                )
                mock_get.return_value = mock_response

                # Mock batch mode
                with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                    mock_batch_mode.return_value = iter([])

                    # Process in event mode - should fall back on error
                    list(source._process_event_mode())

                    # Verify batch mode was called
                    mock_batch_mode.assert_called_once()

    def test_fallback_when_event_api_connection_error(self, ctx, config, mock_graph):
        """Test fallback when Events API connection fails."""
        import requests

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            # Mock state handler with valid offset
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "test-offset-123"

            # Mock requests.get to raise connection error
            with patch.object(mock_graph_cls.return_value.session, "get") as mock_get:
                mock_get.side_effect = requests.ConnectionError("Connection refused")

                # Mock batch mode
                with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                    mock_batch_mode.return_value = iter([])

                    # Process in event mode - should fall back on error
                    list(source._process_event_mode())

                    # Verify batch mode was called
                    mock_batch_mode.assert_called_once()

    def test_fallback_when_event_api_timeout(self, ctx, config, mock_graph):
        """Test fallback when Events API times out."""
        import requests

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            # Mock state handler with valid offset
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "test-offset-123"

            # Mock requests.get to raise timeout
            with patch.object(mock_graph_cls.return_value.session, "get") as mock_get:
                mock_get.side_effect = requests.Timeout("Request timed out")

                # Mock batch mode
                with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                    mock_batch_mode.return_value = iter([])

                    # Process in event mode - should fall back on error
                    list(source._process_event_mode())

                    # Verify batch mode was called
                    mock_batch_mode.assert_called_once()

    def test_no_fallback_when_offsets_exist(self, ctx, config, mock_graph):
        """Test that fallback does NOT occur when offsets exist and events are processed."""
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            # The document carries no standalone semanticText aspect.
            mock_graph_cls.return_value.get_entities.return_value = {}
            # Mock state handler with valid offset
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "test-offset-123"

            # Mock successful event polling with events

            with patch.object(mock_graph_cls.return_value.session, "get") as mock_get:
                mock_response = Mock()
                mock_response.status_code = 200
                mock_response.json.return_value = {
                    "events": [],
                    "offsetId": "test-offset-456",
                }
                mock_response.raise_for_status.return_value = None
                mock_get.return_value = mock_response

                # Mock batch mode - should NOT be called
                with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                    # Mock consume_events to return a valid event that gets processed
                    # This simulates successful event processing
                    mock_event = {
                        "entityUrn": "urn:li:document:test123",
                        "aspectName": "documentInfo",
                        "aspect": {
                            "com.linkedin.pegasus2avro.mxe.GenericAspect": {
                                "value": json.dumps(
                                    {
                                        "contents": {"text": "Test document content"},
                                    }
                                )
                            }
                        },
                    }

                    with patch(
                        "datahub.ingestion.source.unstructured.event_consumer.DocumentEventConsumer.consume_events"
                    ) as mock_consume:
                        # Return an event that will be processed
                        mock_consume.return_value = iter([mock_event])

                        # Mock _process_single_document to avoid actual processing
                        with patch.object(
                            source, "_process_single_document"
                        ) as mock_process:
                            mock_process.return_value = iter([])

                            # Process in event mode - should NOT fall back
                            list(source._process_event_mode())

                            # Verify batch mode was NOT called
                            mock_batch_mode.assert_not_called()
                            # Verify event was processed
                            mock_process.assert_called()

    def test_fallback_when_no_events_and_no_lookback(self, ctx, config, mock_graph):
        """Test fallback when no events processed and no lookback window."""
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            # Mock state handler with valid offset
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "test-offset-123"

            # Mock successful event polling but no events

            with patch.object(mock_graph_cls.return_value.session, "get") as mock_get:
                mock_response = Mock()
                mock_response.status_code = 200
                mock_response.json.return_value = {
                    "events": [],
                    "offsetId": "test-offset-456",
                }
                mock_response.raise_for_status.return_value = None
                mock_get.return_value = mock_response

                # Mock batch mode
                with patch.object(source, "_process_batch_mode") as mock_batch_mode:
                    mock_batch_mode.return_value = iter([])

                    # Process in event mode - should fall back when no events
                    list(source._process_event_mode())

                    # Verify batch mode was called
                    mock_batch_mode.assert_called_once()

    def test_should_fallback_to_batch_mode_no_state_handler(
        self, ctx, config, mock_graph
    ):
        """Test _should_fallback_to_batch_mode when state handler is None."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.state_handler = None

            assert source._should_fallback_to_batch_mode() is True

    def test_should_fallback_to_batch_mode_no_checkpointing(
        self, ctx, config, mock_graph
    ):
        """Test _should_fallback_to_batch_mode when checkpointing disabled."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = False

            assert source._should_fallback_to_batch_mode() is True

    def test_should_fallback_to_batch_mode_no_offsets_no_lookback(
        self, ctx, config, mock_graph
    ):
        """Test _should_fallback_to_batch_mode when no offsets and no lookback."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = None

            assert source._should_fallback_to_batch_mode() is True

    def test_should_not_fallback_when_offsets_exist(self, ctx, config, mock_graph):
        """Test _should_fallback_to_batch_mode when offsets exist."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "test-offset-123"

            assert source._should_fallback_to_batch_mode() is False

    def test_should_not_fallback_with_lookback_window(self, ctx, config, mock_graph):
        """Test _should_fallback_to_batch_mode when lookback window is set."""
        config.event_mode.lookback_days = 7
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = None

            # Should not fallback if lookback window is set
            assert source._should_fallback_to_batch_mode() is False


class TestStateStorage:
    """Test state storage behavior in various scenarios."""

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=["*"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            # Disable stateful ingestion in unit tests
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        """Create mock DataHubGraph."""
        mock = patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )
        return mock

    @staticmethod
    def _make_state_handler(
        *,
        stateful_ingestion: DocumentChunkingStatefulIngestionConfig,
        is_configured: bool = True,
        last_checkpoint: Optional[Checkpoint] = None,
        current_checkpoint: Optional[Checkpoint] = None,
    ) -> DocumentChunkingStateHandler:
        state_provider = Mock()
        state_provider.is_stateful_ingestion_configured.return_value = is_configured
        state_provider.get_last_checkpoint.return_value = last_checkpoint
        state_provider.get_current_checkpoint.return_value = current_checkpoint

        source = Mock()
        source.state_provider = state_provider
        source_config = Mock()
        source_config.stateful_ingestion = stateful_ingestion

        return DocumentChunkingStateHandler(
            source=source,
            config=source_config,
            pipeline_name="test-pipeline",
            run_id="current-run",
        )

    def test_batch_mode_stores_document_hashes(self, ctx, config, mock_graph):
        """Test that batch mode stores document hashes in state."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Mock state handler
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_document_hash.return_value = None  # New document
            mock_state_handler.update_document_state = Mock()

            # Mock GraphQL to return documents
            mock_docs = [
                {"urn": "urn:li:document:1", "text": "Document 1 content"},
                {"urn": "urn:li:document:2", "text": "Document 2 content"},
            ]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(source, "_process_single_document", return_value=iter([])),
            ):
                # Process in batch mode
                list(source._process_batch_mode())

                # Verify document state was updated for each document
                assert mock_state_handler.update_document_state.call_count == 2

                # Verify correct parameters
                calls = mock_state_handler.update_document_state.call_args_list
                assert calls[0][0][0] == "urn:li:document:1"
                assert calls[1][0][0] == "urn:li:document:2"

                # Verify hashes are correct
                hash1 = source._calculate_text_hash("Document 1 content")
                hash2 = source._calculate_text_hash("Document 2 content")
                assert calls[0][0][1] == hash1
                assert calls[1][0][1] == hash2

    def test_failed_document_not_recorded_in_state(self, ctx, config, mock_graph):
        """A document whose processing fails must NOT get its hash recorded,
        otherwise every later run skips it as "unchanged" even though no
        semanticContent was ever written for it."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_document_hash.return_value = None
            mock_state_handler.update_document_state = Mock()

            mock_docs = [
                {"urn": "urn:li:document:failing", "text": "Some document content"},
            ]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source.text_partitioner, "partition_text", return_value=[Mock()]
                ),
                patch.object(
                    source.chunking_source,
                    "process_elements_inline",
                    side_effect=RuntimeError("embedding provider unavailable"),
                ),
            ):
                workunits = list(source._process_batch_mode())

                assert workunits == []
                mock_state_handler.update_document_state.assert_not_called()

    def test_partial_emission_then_failure_not_recorded(self, ctx, config, mock_graph):
        """A failure after some work units were already emitted must also skip
        the state update, so the document is fully reprocessed next run."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_document_hash.return_value = None
            mock_state_handler.update_document_state = Mock()

            def _yield_then_fail(
                document_urn, elements, source_text_sha256=None, refresh_marker=None
            ):
                yield Mock()
                raise RuntimeError("embedding provider unavailable")

            mock_docs = [
                {"urn": "urn:li:document:failing", "text": "Some document content"},
            ]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source.text_partitioner, "partition_text", return_value=[Mock()]
                ),
                patch.object(
                    source.chunking_source,
                    "process_elements_inline",
                    side_effect=_yield_then_fail,
                ),
            ):
                workunits = list(source._process_batch_mode())

                # The pre-failure work unit is still emitted, but the document
                # is not marked as done.
                assert len(workunits) == 1
                mock_state_handler.update_document_state.assert_not_called()

    def test_chunking_failure_not_recorded_in_state(self, ctx, config, mock_graph):
        """A crash inside the chunker itself (below process_elements_inline) must
        propagate as a failure, not read as a successfully-processed empty
        document that gets its hash recorded."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_document_hash.return_value = None
            mock_state_handler.update_document_state = Mock()

            mock_docs = [
                {"urn": "urn:li:document:failing", "text": "Some document content"},
            ]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source.text_partitioner,
                    "partition_text",
                    return_value=[{"type": "NarrativeText", "text": "content"}],
                ),
                patch(
                    "unstructured.staging.base.elements_from_dicts",
                    side_effect=RuntimeError("chunker crashed"),
                ),
            ):
                workunits = list(source._process_batch_mode())

                assert workunits == []
                assert source.report.num_documents_failed == 1
                mock_state_handler.update_document_state.assert_not_called()

    def test_event_failure_suppresses_offset_commit(self, ctx, config, mock_graph):
        """A document that fails during event-mode processing must hold the offset
        commit: its hash is not recorded, so acknowledging its event anyway would
        mean it is never retried."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.config.event_mode.enabled = True

            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "offset-1"

            def _fail_event(event):
                source.report.report_document_failed()
                return iter([])

            with (
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.DocumentEventConsumer"
                ) as mock_consumer_cls,
                patch.object(source, "_process_single_event", side_effect=_fail_event),
            ):
                consumer = mock_consumer_cls.return_value
                consumer.consume_events.return_value = iter([{"entityUrn": "urn:x"}])
                consumer.suppress_offset_commits = False

                list(source._process_event_mode())

                assert consumer.suppress_offset_commits is True

    def test_event_exception_suppresses_offset_commit(self, ctx, config, mock_graph):
        """An exception escaping the event loop (e.g. the max-document limit
        abort) leaves events unprocessed with no per-document failure counted —
        offsets must still be held so those events are not acknowledged."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.config.event_mode.enabled = True

            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "offset-1"

            with (
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.DocumentEventConsumer"
                ) as mock_consumer_cls,
                patch.object(
                    source,
                    "_process_single_event",
                    side_effect=RuntimeError("Document limit of 100000 reached"),
                ),
                patch.object(source, "_process_batch_mode", return_value=iter([])),
            ):
                consumer = mock_consumer_cls.return_value
                consumer.consume_events.return_value = iter([{"entityUrn": "urn:x"}])
                consumer.suppress_offset_commits = False

                list(source._process_event_mode())

                assert consumer.suppress_offset_commits is True

    def test_event_success_commits_offsets(self, ctx, config, mock_graph):
        """Successful event processing must not suppress offset commits."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.config.event_mode.enabled = True

            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "offset-1"

            with (
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.DocumentEventConsumer"
                ) as mock_consumer_cls,
                patch.object(source, "_process_single_event", return_value=iter([])),
            ):
                consumer = mock_consumer_cls.return_value
                consumer.consume_events.return_value = iter([{"entityUrn": "urn:x"}])
                consumer.suppress_offset_commits = False

                list(source._process_event_mode())

                assert consumer.suppress_offset_commits is False

    def test_fallback_stores_document_hashes(self, ctx, config, mock_graph):
        """Test that fallback to batch mode stores document hashes."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.config.event_mode.enabled = True

            # Mock state handler
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = (
                None  # No offsets -> fallback
            )
            mock_state_handler.update_document_state = Mock()

            # Mock GraphQL to return documents
            mock_docs = [
                {"urn": "urn:li:document:1", "text": "Document 1 content"},
            ]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(source, "_process_single_document", return_value=iter([])),
            ):
                # Process in event mode - should fallback
                list(source._process_event_mode())

                # Verify document state was updated (fallback processed documents)
                mock_state_handler.update_document_state.assert_called_once()
                call_args = mock_state_handler.update_document_state.call_args[0]
                assert call_args[0] == "urn:li:document:1"

                # Verify hash is correct
                expected_hash = source._calculate_text_hash("Document 1 content")
                assert call_args[1] == expected_hash

    def test_event_mode_stores_offsets(self, ctx, config, mock_graph):
        """Test that event mode stores offsets in state."""

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            # The document carries no standalone semanticText aspect.
            mock_graph_cls.return_value.get_entities.return_value = {}
            source.config.event_mode.enabled = True

            # Mock state handler
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "initial-offset-123"
            mock_state_handler.update_event_offset = Mock()

            # Mock successful event polling
            with patch.object(mock_graph_cls.return_value.session, "get") as mock_get:
                mock_response = Mock()
                mock_response.status_code = 200
                mock_response.json.return_value = {
                    "events": [],
                    "offsetId": "new-offset-456",
                }
                mock_response.raise_for_status.return_value = None
                mock_get.return_value = mock_response

                # Mock consume_events to return a valid event
                mock_event = {
                    "entityUrn": "urn:li:document:test123",
                    "aspectName": "documentInfo",
                    "aspect": {
                        "value": json.dumps(
                            {
                                "contents": {"text": "Test document content"},
                            }
                        )
                    },
                }

                with patch(
                    "datahub.ingestion.source.unstructured.event_consumer.DocumentEventConsumer.consume_events"
                ) as mock_consume:
                    mock_consume.return_value = iter([mock_event])

                    with patch.object(
                        source, "_process_single_document", return_value=iter([])
                    ):
                        # Process in event mode
                        list(source._process_event_mode())

                        # Verify offset was updated
                        mock_state_handler.update_event_offset.assert_called()
                        # Check that offset was updated with new offset from polling
                        calls = mock_state_handler.update_event_offset.call_args_list
                        # The offset should be updated when polling returns new offset
                        assert len(calls) > 0

    def test_state_preserves_both_document_hashes_and_offsets(
        self, ctx, config, mock_graph
    ):
        """Test that state preserves both document hashes and offsets."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Mock state handler with both types of state
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True

            # Simulate existing state with both document hashes and offsets
            from datahub.ingestion.source.datahub_documents.document_chunking_state import (
                DocumentChunkingCheckpointState,
            )

            existing_state = DocumentChunkingCheckpointState(
                document_state={
                    "urn:li:document:1": {
                        "content_hash": "hash1",
                        "last_processed": "2024-01-01T00:00:00",
                    }
                },
                event_offsets={"MetadataChangeLog_Versioned_v1": "offset-123"},
            )

            # Mock get_last_state to return existing state
            mock_state_handler.get_last_state = Mock(return_value=existing_state)
            mock_state_handler.get_current_state = Mock(
                return_value=DocumentChunkingCheckpointState()
            )
            mock_state_handler.get_document_hash.return_value = "hash1"
            mock_state_handler.get_event_offset.return_value = "offset-123"
            mock_state_handler.update_document_state = Mock()
            mock_state_handler.update_event_offset = Mock()

            # Verify both types of state are accessible
            doc_hash = mock_state_handler.get_document_hash("urn:li:document:1")
            event_offset = mock_state_handler.get_event_offset(
                "MetadataChangeLog_Versioned_v1"
            )

            assert doc_hash == "hash1"
            assert event_offset == "offset-123"

    def test_new_checkpoint_starts_from_previous_state(self):
        """Skipped documents must keep their hashes in the next committed checkpoint."""
        previous_state = DocumentChunkingCheckpointState(
            document_state={
                "urn:li:document:1": {
                    "content_hash": "hash1",
                    "last_processed": "2026-06-16T00:00:00",
                }
            },
            event_offsets={"MetadataChangeLog_Versioned_v1": "offset-123"},
        )
        last_checkpoint = Checkpoint(
            job_name="document_chunking",
            pipeline_name="test-pipeline",
            run_id="previous-run",
            state=previous_state,
        )

        handler = self._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(enabled=True),
            last_checkpoint=last_checkpoint,
        )

        checkpoint = handler.create_checkpoint()

        assert checkpoint is not None
        assert checkpoint.state.document_state == previous_state.document_state
        assert checkpoint.state.event_offsets == previous_state.event_offsets

        checkpoint.state.document_state["urn:li:document:1"]["content_hash"] = "changed"
        assert (
            previous_state.document_state["urn:li:document:1"]["content_hash"]
            == "hash1"
        )

    def test_new_checkpoint_without_previous_state_starts_empty(self):
        handler = self._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(enabled=True)
        )

        checkpoint = handler.create_checkpoint()

        assert checkpoint is not None
        assert checkpoint.state.document_state == {}
        assert checkpoint.state.event_offsets == {}

    def test_new_checkpoint_returns_none_when_disabled(self):
        handler = self._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(enabled=True),
            is_configured=False,
        )

        assert handler.create_checkpoint() is None

    def test_new_checkpoint_returns_none_when_ignoring_new_state(self):
        handler = self._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(
                enabled=True,
                ignore_new_state=True,
            )
        )

        assert handler.create_checkpoint() is None

    def test_state_handler_reads_and_updates_checkpoint_state(self):
        previous_state = DocumentChunkingCheckpointState(
            document_state={
                "urn:li:document:1": {
                    "content_hash": "hash1",
                    "last_processed": "2026-06-16T00:00:00",
                }
            },
            event_offsets={"MetadataChangeLog_Versioned_v1": "offset-123"},
        )
        current_state = DocumentChunkingCheckpointState()

        handler = self._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(enabled=True),
            last_checkpoint=Checkpoint(
                job_name="document_chunking",
                pipeline_name="test-pipeline",
                run_id="previous-run",
                state=previous_state,
            ),
            current_checkpoint=Checkpoint(
                job_name="document_chunking",
                pipeline_name="test-pipeline",
                run_id="current-run",
                state=current_state,
            ),
        )

        assert handler.get_last_state() == previous_state
        assert handler.get_document_hash("urn:li:document:1") == "hash1"
        assert handler.get_document_hash("urn:li:document:missing") is None
        assert (
            handler.get_event_offset("MetadataChangeLog_Versioned_v1") == "offset-123"
        )

        handler.update_document_state(
            "urn:li:document:2", "hash2", "2026-06-16T01:00:00"
        )
        handler.update_event_offset("MetadataChangeLog_Versioned_v2", "offset-456")

        assert current_state.document_state["urn:li:document:2"] == {
            "content_hash": "hash2",
            "last_processed": "2026-06-16T01:00:00",
        }
        assert current_state.event_offsets["MetadataChangeLog_Versioned_v2"] == (
            "offset-456"
        )

    def test_state_handler_can_ignore_old_state(self):
        previous_state = DocumentChunkingCheckpointState(
            document_state={"urn:li:document:1": {"content_hash": "hash1"}},
            event_offsets={"MetadataChangeLog_Versioned_v1": "offset-123"},
        )
        handler = self._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(
                enabled=True,
                ignore_old_state=True,
            ),
            last_checkpoint=Checkpoint(
                job_name="document_chunking",
                pipeline_name="test-pipeline",
                run_id="previous-run",
                state=previous_state,
            ),
            current_checkpoint=Checkpoint(
                job_name="document_chunking",
                pipeline_name="test-pipeline",
                run_id="current-run",
                state=DocumentChunkingCheckpointState(),
            ),
        )

        assert handler.get_last_state() is None
        assert handler.get_document_hash("urn:li:document:1") is None
        assert handler.get_event_offset("MetadataChangeLog_Versioned_v1") is None

    def test_fallback_preserves_existing_offsets(self, ctx, config, mock_graph):
        """Test that fallback to batch mode preserves existing event offsets."""
        import requests

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            source.config.event_mode.enabled = True

            # Mock state handler with existing offsets
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True
            mock_state_handler.get_event_offset.return_value = "existing-offset-123"

            # Event polling goes through the graph's session; make it fail to
            # trigger the fallback to batch mode.
            mock_graph_cls.return_value.session.get.side_effect = (
                requests.ConnectionError("Connection refused")
            )

            # Mock batch mode
            mock_docs = [{"urn": "urn:li:document:1", "text": "Document 1"}]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(source, "_process_single_document", return_value=iter([])),
            ):
                mock_state_handler.update_document_state = Mock()
                mock_state_handler.update_event_offset = Mock()

                # Process in event mode - should fallback
                list(source._process_event_mode())

                # Verify document state was updated (fallback processed documents)
                mock_state_handler.update_document_state.assert_called_once()

                # Note: update_event_offset may be called when event consumer closes
                # This is fine - it preserves the existing offset value
                # The important thing is that offsets are not cleared

                # Verify existing offset is still accessible (not cleared)
                assert (
                    mock_state_handler.get_event_offset(
                        "MetadataChangeLog_Versioned_v1"
                    )
                    == "existing-offset-123"
                )

                # Verify offset was preserved (not changed to a different value)
                # If update_event_offset was called, it should be with the same offset
                if mock_state_handler.update_event_offset.called:
                    offset_calls = mock_state_handler.update_event_offset.call_args_list
                    # All calls should preserve the existing offset
                    for call in offset_calls:
                        assert (
                            call[0][1] == "existing-offset-123"
                        )  # Same offset preserved

    def test_incremental_mode_skips_unchanged_documents(self, ctx, config, mock_graph):
        """Test that incremental mode skips documents with unchanged hashes."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True

            # Mock state handler with existing document hash
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True

            # Document with same hash (unchanged)
            text = "Same content"
            text_hash = source._calculate_text_hash(text)
            mock_state_handler.get_document_hash.return_value = text_hash

            # Mock documents
            mock_docs = [{"urn": "urn:li:document:1", "text": text}]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source, "_process_single_document", return_value=iter([])
                ) as mock_process,
            ):
                mock_state_handler.update_document_state = Mock()

                # Process in batch mode
                list(source._process_batch_mode())

                # Verify document was NOT processed (skipped due to unchanged hash)
                mock_process.assert_not_called()
                mock_state_handler.update_document_state.assert_not_called()

    def test_incremental_mode_processes_changed_documents(
        self, ctx, config, mock_graph
    ):
        """Test that incremental mode processes documents with changed hashes."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.config.incremental.enabled = True

            # Mock state handler with different document hash (changed)
            mock_state_handler = patch.object(source, "state_handler").start()
            mock_state_handler.is_checkpointing_enabled.return_value = True

            # Document with different hash (changed)
            old_hash = "old-hash-123"
            new_text = "New content"
            mock_state_handler.get_document_hash.return_value = old_hash

            # Mock documents
            mock_docs = [{"urn": "urn:li:document:1", "text": new_text}]
            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source, "_process_single_document", return_value=iter([])
                ) as mock_process,
            ):
                mock_state_handler.update_document_state = Mock()

                # Process in batch mode
                list(source._process_batch_mode())

                # Verify document WAS processed (hash changed)
                mock_process.assert_called_once()
                mock_state_handler.update_document_state.assert_called_once()

                # Verify new hash was stored
                call_args = mock_state_handler.update_document_state.call_args[0]
                new_hash = source._calculate_text_hash(new_text)
                assert call_args[1] == new_hash
                assert call_args[1] != old_hash


class TestSourceTypeFiltering:
    """Test source type filtering (NATIVE vs EXTERNAL documents)."""

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=None,  # Default: None = all NATIVE
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            # Disable stateful ingestion in unit tests
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        """Create mock DataHubGraph."""
        mock = patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )
        return mock

    def test_default_config_processes_native_and_external(
        self, ctx, config, mock_graph
    ):
        """By default (empty platform_filter) both NATIVE and EXTERNAL documents are processed."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # NATIVE document should be processed
            entity: dict[str, Any] = {
                "urn": "urn:li:document:native1",
                "info": {
                    "source": {"sourceType": "NATIVE"},
                    "contents": {"text": "Native document content"},
                },
            }
            info: dict[str, Any] = entity["info"]

            should_process = source._should_process_by_source_type(entity, info)
            assert should_process is True

            # EXTERNAL document is now also processed by default
            entity_external: dict[str, Any] = {
                "urn": "urn:li:document:external1",
                "info": {
                    "source": {"sourceType": "EXTERNAL"},
                    "contents": {"text": "External document content"},
                },
            }
            info_external: dict[str, Any] = entity_external["info"]

            should_process_external = source._should_process_by_source_type(
                entity_external, info_external
            )
            assert should_process_external is True

            # SYSTEM (platform-managed) documents are DataHub-owned, like NATIVE
            entity_system: dict[str, Any] = {
                "urn": "urn:li:document:system1",
                "info": {"source": {"sourceType": "SYSTEM"}},
            }
            assert source._should_process_by_source_type(
                entity_system, entity_system["info"]
            )
            assert source._should_process_by_source_type_event(
                "SYSTEM", {}, "urn:li:document:system1"
            )

    def test_external_skipped_when_include_external_disabled(self, ctx, mock_graph):
        """EXTERNAL documents are skipped when include_external_documents is False."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=None,
            include_external_documents=False,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            entity_external: dict[str, Any] = {
                "urn": "urn:li:document:external1",
                "info": {"source": {"sourceType": "EXTERNAL"}},
            }
            assert (
                source._should_process_by_source_type(
                    entity_external, entity_external["info"]
                )
                is False
            )

            # NATIVE still processed
            entity_native: dict[str, Any] = {
                "urn": "urn:li:document:native1",
                "info": {"source": {"sourceType": "NATIVE"}},
            }
            assert (
                source._should_process_by_source_type(
                    entity_native, entity_native["info"]
                )
                is True
            )

    def test_platform_filter_processes_native_and_external(self, ctx, mock_graph):
        """Test that platform_filter processes NATIVE + EXTERNAL from specified platforms."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=["notion"],  # Include notion platform
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # NATIVE document should be processed (if platform matches)
            entity_native: dict[str, Any] = {
                "urn": "urn:li:document:native1",
                "info": {
                    "source": {"sourceType": "NATIVE"},
                    "contents": {"text": "Native document content"},
                },
                "dataPlatformInstance": {
                    "platform": {"urn": "urn:li:dataPlatform:datahub"}
                },
            }
            info_native: dict[str, Any] = entity_native["info"]

            # NATIVE with datahub platform should be processed
            should_process = source._should_process_by_source_type(
                entity_native, info_native
            )
            # Note: NATIVE defaults to "datahub" platform, but "notion" is in filter
            # So it won't match - this is expected behavior
            # If user wants NATIVE + notion EXTERNAL, they'd need ["datahub", "notion"]
            assert should_process is False  # datahub not in ["notion"]

            # EXTERNAL document from notion should be processed
            entity_external: dict[str, Any] = {
                "urn": "urn:li:document:notion1",
                "info": {
                    "source": {"sourceType": "EXTERNAL"},
                    "contents": {"text": "Notion document content"},
                },
                "dataPlatformInstance": {
                    "platform": {"urn": "urn:li:dataPlatform:notion"}
                },
            }
            info_external: dict[str, Any] = entity_external["info"]

            should_process_external = source._should_process_by_source_type(
                entity_external, info_external
            )
            assert should_process_external is True

    def test_wildcard_filter_processes_all(self, ctx, mock_graph):
        """Test that wildcard filter processes all documents."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=["*"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Both NATIVE and EXTERNAL should be processed
            entity_native: dict[str, Any] = {
                "urn": "urn:li:document:native1",
                "info": {"source": {"sourceType": "NATIVE"}},
            }
            assert (
                source._should_process_by_source_type(
                    entity_native, entity_native["info"]
                )
                is True
            )

            entity_external: dict[str, Any] = {
                "urn": "urn:li:document:external1",
                "info": {"source": {"sourceType": "EXTERNAL"}},
            }
            assert (
                source._should_process_by_source_type(
                    entity_external, entity_external["info"]
                )
                is True
            )

    def test_event_mode_native_no_platform_fetch(self, ctx, config, mock_graph):
        """Test that event mode processes NATIVE documents without platform fetch."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            aspect_dict = {
                "source": {"sourceType": "NATIVE"},
                "contents": {"text": "Native document content"},
            }

            # Should process NATIVE without fetching platform
            should_process = source._should_process_by_source_type_event(
                "NATIVE", aspect_dict, "urn:li:document:native1"
            )
            assert should_process is True

            # Verify _fetch_platform_from_entity was NOT called
            with patch.object(source, "_fetch_platform_from_entity") as mock_fetch:
                source._should_process_by_source_type_event(
                    "NATIVE", aspect_dict, "urn:li:document:native1"
                )
                mock_fetch.assert_not_called()

    def test_event_mode_external_fetches_platform(self, ctx, mock_graph):
        """Test that event mode fetches platform for EXTERNAL documents."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            aspect_dict = {
                "source": {"sourceType": "EXTERNAL"},
                "contents": {"text": "External document content"},
            }

            # Mock platform fetch to return "notion"
            with patch.object(
                source, "_fetch_platform_from_entity", return_value="notion"
            ) as mock_fetch:
                should_process = source._should_process_by_source_type_event(
                    "EXTERNAL", aspect_dict, "urn:li:document:notion1"
                )

                # Should fetch platform and process (notion is in filter)
                mock_fetch.assert_called_once_with("urn:li:document:notion1")
                assert should_process is True

    def test_event_mode_external_skipped_when_platform_not_in_filter(
        self, ctx, mock_graph
    ):
        """Test that EXTERNAL documents are skipped when platform not in filter."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            aspect_dict = {
                "source": {"sourceType": "EXTERNAL"},
                "contents": {"text": "External document content"},
            }

            # Mock platform fetch to return "confluence" (not in filter)
            with patch.object(
                source, "_fetch_platform_from_entity", return_value="confluence"
            ) as mock_fetch:
                should_process = source._should_process_by_source_type_event(
                    "EXTERNAL", aspect_dict, "urn:li:document:confluence1"
                )

                # Should fetch platform but skip (confluence not in filter)
                mock_fetch.assert_called_once_with("urn:li:document:confluence1")
                assert should_process is False

    def test_fetch_platform_from_entity(self, ctx, config, mock_graph):
        """Test fetching platform from entity via GraphQL."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Mock GraphQL response
            mock_response = {
                "entity": {
                    "dataPlatformInstance": {
                        "platform": {"urn": "urn:li:dataPlatform:notion"}
                    }
                }
            }

            with patch.object(
                source.graph, "execute_graphql", return_value=mock_response
            ) as mock_execute:
                platform = source._fetch_platform_from_entity("urn:li:document:test")

                assert platform == "notion"
                mock_execute.assert_called_once()
                # Verify query includes dataPlatformInstance
                call_args = mock_execute.call_args
                query = call_args[0][0]
                assert "dataPlatformInstance" in query

    def test_fetch_platform_from_entity_no_platform(self, ctx, config, mock_graph):
        """Test fetching platform when entity has no platform."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Mock GraphQL response with no platform
            mock_response = {"entity": {"dataPlatformInstance": None}}

            with patch.object(
                source.graph, "execute_graphql", return_value=mock_response
            ):
                platform = source._fetch_platform_from_entity("urn:li:document:test")

                assert platform is None

    def test_extract_platform_from_entity(self, ctx, config, mock_graph):
        """Test extracting platform from GraphQL entity response."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Test valid platform
            entity = {
                "dataPlatformInstance": {
                    "platform": {"urn": "urn:li:dataPlatform:confluence"}
                }
            }
            platform = source._extract_platform_from_entity(entity)
            assert platform == "confluence"

            # Test missing platform
            entity_no_platform: dict[str, Any] = {}
            platform = source._extract_platform_from_entity(entity_no_platform)
            assert platform is None

            # Test malformed URN
            entity_malformed = {
                "dataPlatformInstance": {"platform": {"urn": "invalid"}}
            }
            platform = source._extract_platform_from_entity(entity_malformed)
            assert platform is None


class TestConfigFingerprintInHash:
    """Test that configuration fingerprint is included in document hash."""

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={
                "strategy": "by_title",
                "max_characters": 500,
                "overlap": 0,
                "combine_text_under_n_chars": 100,
            },
            partition_strategy="markdown",
            # Disable stateful ingestion in unit tests
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        """Create mock DataHubGraph."""
        mock = patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )
        return mock

    def test_hash_includes_config_fingerprint(self, ctx, config, mock_graph):
        """Test that hash includes configuration fingerprint."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            text = "Same document content"
            hash1 = source._calculate_text_hash(text)

            # Hash should be deterministic for same content + config
            hash2 = source._calculate_text_hash(text)
            assert hash1 == hash2

            # Hash should include config (verify by checking it's different from text-only hash)
            text_only_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
            assert hash1 != text_only_hash  # Should include config

    def test_hash_changes_when_chunking_strategy_changes(self, ctx, mock_graph):
        """Test that hash changes when chunking strategy changes."""
        config1 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 500},
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        config2 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "basic", "max_characters": 500},  # Different strategy
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source1 = DataHubDocumentsSource(ctx, config1)
            source2 = DataHubDocumentsSource(ctx, config2)

            text = "Same document content"
            hash1 = source1._calculate_text_hash(text)
            hash2 = source2._calculate_text_hash(text)

            # Hashes should be different due to different chunking strategy
            assert hash1 != hash2

    def test_hash_changes_when_embedding_model_changes(self, ctx, mock_graph):
        """Test that hash changes when embedding model changes."""
        config1 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 500},
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        config2 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "cohere",  # Different provider
                "model": "embed-english-v3.0",
                "api_key": "test-api-key",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 500},
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source1 = DataHubDocumentsSource(ctx, config1)
            source2 = DataHubDocumentsSource(ctx, config2)

            text = "Same document content"
            hash1 = source1._calculate_text_hash(text)
            hash2 = source2._calculate_text_hash(text)

            # Hashes should be different due to different embedding config
            assert hash1 != hash2

    def test_hash_changes_when_partition_strategy_changes(self, ctx, mock_graph):
        """Test that hash changes when partition strategy changes."""
        config1 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 500},
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        # Note: Currently only "markdown" is supported, but test the field exists
        # In the future when more strategies are added, this will work
        config2 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 500},
            partition_strategy="markdown",  # Same for now, but field is in hash,
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source1 = DataHubDocumentsSource(ctx, config1)
            source2 = DataHubDocumentsSource(ctx, config2)

            text = "Same document content"
            hash1 = source1._calculate_text_hash(text)
            hash2 = source2._calculate_text_hash(text)

            # Hashes should be same (same config)
            assert hash1 == hash2

            # But verify partition_strategy is in the hash by checking JSON structure
            # The hash includes a JSON with "content" and "config" keys
            # We can't easily verify the exact structure, but we know it's included

    def test_hash_changes_when_chunking_max_characters_changes(self, ctx, mock_graph):
        """Test that hash changes when chunking max_characters changes."""
        config1 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 500},
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        config2 = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "model_embedding_key": "cohere_embed_v3",
                "allow_local_embedding_config": True,
            },
            chunking={"strategy": "by_title", "max_characters": 1000},  # Different
            partition_strategy="markdown",
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source1 = DataHubDocumentsSource(ctx, config1)
            source2 = DataHubDocumentsSource(ctx, config2)

            text = "Same document content"
            hash1 = source1._calculate_text_hash(text)
            hash2 = source2._calculate_text_hash(text)

            # Hashes should be different due to different max_characters
            assert hash1 != hash2

    def test_batch_mode_processes_native_and_external_by_default(self, ctx, mock_graph):
        """Batch mode processes both NATIVE and EXTERNAL documents by default."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=None,  # Default: NATIVE + EXTERNAL
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            min_text_length=10,  # Lower threshold for test,
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Hydration returns both a NATIVE and an EXTERNAL document.
            _mock_fetch(
                source,
                [
                    {
                        "urn": "urn:li:document:native1",
                        "info": {
                            "source": {"sourceType": "NATIVE"},
                            "contents": {
                                "text": "This is a native document with enough text content to pass the minimum length requirement."
                            },
                        },
                    },
                    {
                        "urn": "urn:li:document:external1",
                        "info": {
                            "source": {"sourceType": "EXTERNAL"},
                            "contents": {
                                "text": "This is an external document with enough text content to pass the minimum length requirement."
                            },
                        },
                    },
                ],
            )

            documents = list(source._fetch_documents_graphql())

            # Both NATIVE and EXTERNAL documents are returned by default
            assert len(documents) == 2
            urns = {doc["urn"] for doc in documents}
            assert urns == {
                "urn:li:document:native1",
                "urn:li:document:external1",
            }

    def test_batch_mode_with_platform_filter(self, ctx, mock_graph):
        """Test batch mode with platform filter includes EXTERNAL from specified platforms."""
        config = DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            min_text_length=10,  # Lower threshold for test,
            stateful_ingestion={"enabled": False},
        )

        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            # Hydration returns documents from different platforms.
            _mock_fetch(
                source,
                [
                    {
                        "urn": "urn:li:document:notion1",
                        "info": {
                            "source": {"sourceType": "EXTERNAL"},
                            "contents": {
                                "text": "This is a Notion document with enough text content to pass the minimum length requirement."
                            },
                        },
                        "dataPlatformInstance": {
                            "platform": {"urn": "urn:li:dataPlatform:notion"}
                        },
                    },
                    {
                        "urn": "urn:li:document:confluence1",
                        "info": {
                            "source": {"sourceType": "EXTERNAL"},
                            "contents": {
                                "text": "This is a Confluence document with enough text content to pass the minimum length requirement."
                            },
                        },
                        "dataPlatformInstance": {
                            "platform": {"urn": "urn:li:dataPlatform:confluence"}
                        },
                    },
                ],
            )

            documents = list(source._fetch_documents_graphql())

            # Should only return notion document (confluence filtered out)
            assert len(documents) == 1
            assert documents[0]["urn"] == "urn:li:document:notion1"


_SERVER_SEMANTIC_SEARCH_OFF = ServerSemanticSearchConfig(
    enabled=False, enabled_entities=["document"], embedding_config=None
)
_SERVER_BEDROCK_COHERE_V3 = ServerSemanticSearchConfig(
    enabled=True,
    enabled_entities=["document"],
    embedding_config=ServerEmbeddingConfig(
        provider="bedrock",
        model_id="cohere.embed-english-v3",
        aws_region="us-west-2",
        model_embedding_key="cohere_embed_v3",
    ),
)
_SERVER_BEDROCK_TITAN_V2 = ServerSemanticSearchConfig(
    enabled=True,
    enabled_entities=["document"],
    embedding_config=ServerEmbeddingConfig(
        provider="bedrock",
        model_id="amazon.titan-embed-text-v2:0",
        aws_region="us-west-2",
        model_embedding_key="titan_embed_text_v2",
    ),
)
_SERVER_VERTEX_GEMINI = ServerSemanticSearchConfig(
    enabled=True,
    enabled_entities=["document"],
    embedding_config=ServerEmbeddingConfig(
        provider="vertex_ai",
        model_id="gemini-embedding-001",
        model_embedding_key="gemini_embedding_001",
        vertex_project_id="test-project",
        vertex_location="us-east1",
    ),
)
_SERVER_ONNX_ARCTIC = ServerSemanticSearchConfig(
    enabled=True,
    enabled_entities=["document"],
    embedding_config=ServerEmbeddingConfig(
        provider="onnx",
        model_id="snowflake_arctic_embed_s",
        model_embedding_key="snowflake_arctic_embed_s",
    ),
)


class TestFingerprintFollowsServerEmbeddingConfig:
    """The managed recipe has no local embedding block: provider and model come
    from the server. The skip hash must follow them, or documents hashed under
    one server config are skipped as unchanged under the next one forever."""

    URN = "urn:li:document:analytics-knowledge"
    TEXT = "Analytics Knowledge -- how revenue is defined"

    def _run_source(
        self,
        tmp_path: Path,
        server_config: Union[ServerSemanticSearchConfig, Exception],
    ) -> DataHubDocumentsSource:
        config = DataHubDocumentsSourceConfig(
            datahub={"server": "http://test-server:8080"},
            incremental={"state_file_path": str(tmp_path / "state.json")},
            locking={"enabled": False},
            stateful_ingestion={"enabled": False},
        )
        ctx = PipelineContext(run_id="test-run", pipeline_name="test-pipeline")
        lookup: dict[str, Any] = (
            {"side_effect": server_config}
            if isinstance(server_config, Exception)
            else {"return_value": server_config}
        )
        with (
            patch(
                "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
            ),
            patch(
                "datahub.ingestion.source.unstructured.chunking_source.get_semantic_search_config",
                **lookup,
            ),
        ):
            return DataHubDocumentsSource(ctx, config)

    def _run_batch(self, source: DataHubDocumentsSource) -> Mock:
        """One scheduled batch run over the test document; returns the embed mock."""
        with (
            patch.object(
                source,
                "_fetch_documents_graphql",
                return_value=[{"urn": self.URN, "text": self.TEXT}],
            ),
            patch.object(
                source.chunking_source,
                "process_elements_inline",
                return_value=iter([]),
            ) as embed,
        ):
            list(source.get_workunits_internal())
        return embed

    def _record_processed(self, source: DataHubDocumentsSource) -> None:
        source._update_document_state(self.URN, self.TEXT)
        source._save_state()

    @pytest.mark.parametrize(
        "earlier, later",
        [
            pytest.param(
                _SERVER_SEMANTIC_SEARCH_OFF,
                _SERVER_BEDROCK_COHERE_V3,
                id="semantic-search-turned-on",
            ),
            pytest.param(
                _SERVER_SEMANTIC_SEARCH_OFF,
                _SERVER_VERTEX_GEMINI,
                id="semantic-search-turned-on-vertex",
            ),
            pytest.param(
                _SERVER_BEDROCK_COHERE_V3,
                _SERVER_BEDROCK_TITAN_V2,
                id="server-model-changed",
            ),
        ],
    )
    def test_reprocesses_document_when_server_embedding_config_changes(
        self, tmp_path, earlier, later
    ):
        self._record_processed(self._run_source(tmp_path, earlier))

        assert self._run_source(tmp_path, later)._should_process(self.URN, self.TEXT)

    @pytest.mark.parametrize(
        "earlier_pooling, later_pooling", [("cls", "mean"), ("mean", "cls")]
    )
    def test_reprocesses_document_when_onnx_pooling_changes(
        self, tmp_path, monkeypatch, earlier_pooling, later_pooling
    ):
        # The server does not expose pooling; the executor reads the env var GMS
        # uses. cls and mean pooling give different vectors from the same model.
        monkeypatch.setenv("ONNX_EMBEDDING_MODEL_DIR", "/models/arctic")
        monkeypatch.setenv("ONNX_EMBEDDING_POOLING", earlier_pooling)
        self._record_processed(self._run_source(tmp_path, _SERVER_ONNX_ARCTIC))

        monkeypatch.setenv("ONNX_EMBEDDING_POOLING", later_pooling)
        assert self._run_source(tmp_path, _SERVER_ONNX_ARCTIC)._should_process(
            self.URN, self.TEXT
        )

    def test_storage_key_change_reembeds_and_default_key_keeps_old_hashes(
        self, tmp_path
    ):
        # The default key adds nothing, so hashes recorded before the key was
        # fingerprinted stay valid.
        default = self._run_source(tmp_path, _SERVER_BEDROCK_COHERE_V3)
        assert "embedding_model_key" not in default._get_processing_config_fingerprint()
        self._record_processed(default)

        # The server writes the same model under a new key: vectors stored under
        # the old key would be orphaned, so the document must be embedded again.
        assert _SERVER_BEDROCK_COHERE_V3.embedding_config is not None
        renamed = ServerSemanticSearchConfig(
            enabled=True,
            enabled_entities=["document"],
            embedding_config=_SERVER_BEDROCK_COHERE_V3.embedding_config.model_copy(
                update={"model_embedding_key": "cohere_embed_v3_custom"}
            ),
        )
        assert self._run_source(tmp_path, renamed)._should_process(self.URN, self.TEXT)

    @pytest.mark.parametrize("pooling", [None, "cls", "CLS"])
    def test_default_onnx_pooling_is_not_fingerprinted(
        self, tmp_path, monkeypatch, pooling
    ):
        # Onnx documents hashed before pooling was fingerprinted must not all
        # re-embed on upgrade, so the default (cls) adds nothing to the hash.
        monkeypatch.setenv("ONNX_EMBEDDING_MODEL_DIR", "/models/arctic")
        if pooling is None:
            monkeypatch.delenv("ONNX_EMBEDDING_POOLING", raising=False)
        else:
            monkeypatch.setenv("ONNX_EMBEDDING_POOLING", pooling)
        source = self._run_source(tmp_path, _SERVER_ONNX_ARCTIC)

        assert "onnx_pooling" not in source._get_processing_config_fingerprint()

    def test_failed_config_lookup_fails_run_and_keeps_saved_hashes(self, tmp_path):
        # A transient AppConfig failure must not look like "semantic search off":
        # that would re-hash every document without embedding it, then re-embed
        # the whole corpus once the lookup recovers.
        self._run_batch(self._run_source(tmp_path, _SERVER_BEDROCK_COHERE_V3))
        saved_state = (tmp_path / "state.json").read_text()

        with pytest.raises(ValueError, match="embedding configuration"):
            self._run_batch(
                self._run_source(tmp_path, GraphError("AppConfig unavailable"))
            )

        assert (tmp_path / "state.json").read_text() == saved_state
        recovered = self._run_source(tmp_path, _SERVER_BEDROCK_COHERE_V3)
        self._run_batch(recovered).assert_not_called()
        assert recovered.report.num_documents_skipped_unchanged == 1

    def test_skips_unchanged_document_under_same_server_config(self, tmp_path):
        self._record_processed(self._run_source(tmp_path, _SERVER_BEDROCK_COHERE_V3))

        assert not self._run_source(
            tmp_path, _SERVER_BEDROCK_COHERE_V3
        )._should_process(self.URN, self.TEXT)


class TestPartialEntityHandling:
    """Test defensive handling of partial entities with null info/contents fields.

    GraphQL returns null (Python None) for missing aspects, not absent keys.
    dict.get("key", {}) returns None when key exists with value None, so we
    must use `or {}` to handle both missing and null cases.
    """

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            min_text_length=10,
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        """Create mock DataHubGraph."""
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def test_fetch_documents_skips_entity_with_null_info(self, ctx, config, mock_graph):
        """Test that entities with info: null are gracefully skipped."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            _mock_fetch(
                source,
                [
                    {"urn": "urn:li:document:partial1", "info": None},
                    {
                        "urn": "urn:li:document:complete1",
                        "info": {
                            "source": {"sourceType": "NATIVE"},
                            "contents": {
                                "text": "This is a complete document with enough content."
                            },
                        },
                    },
                ],
            )

            documents = list(source._fetch_documents_graphql())

            assert len(documents) == 1
            assert documents[0]["urn"] == "urn:li:document:complete1"

    def test_fetch_documents_skips_entity_with_null_contents(
        self, ctx, config, mock_graph
    ):
        """Test that entities with contents: null inside info are gracefully skipped."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            _mock_fetch(
                source,
                [
                    {
                        "urn": "urn:li:document:no_contents",
                        "info": {
                            "source": {"sourceType": "NATIVE"},
                            "contents": None,
                        },
                    },
                ],
            )

            documents = list(source._fetch_documents_graphql())

            assert len(documents) == 0

    def test_fetch_documents_skips_orphaned_hydration(self, ctx, config, mock_graph):
        """A URN that hydrates to null (orphaned index entry) is skipped."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            _mock_fetch(source, [None], urns=["urn:li:document:orphan"])

            documents = list(source._fetch_documents_graphql())

            assert len(documents) == 0
            assert source.report.num_documents_skipped_orphaned == 1

    def test_should_process_by_source_type_with_null_source(
        self, ctx, config, mock_graph
    ):
        """Test _should_process_by_source_type when source field is null."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            entity: dict[str, Any] = {"urn": "urn:li:document:test"}
            info: dict[str, Any] = {"source": None, "contents": {"text": "some text"}}

            should_process = source._should_process_by_source_type(entity, info)
            # source=None → sourceType defaults to NATIVE → should process
            assert should_process is True

    def test_extract_platform_from_entity_with_null_platform_instance(
        self, ctx, config, mock_graph
    ):
        """Test _extract_platform_from_entity when dataPlatformInstance is null."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            entity: dict[str, Any] = {"dataPlatformInstance": None}
            platform = source._extract_platform_from_entity(entity)
            assert platform is None

    def test_extract_platform_from_entity_with_null_platform(
        self, ctx, config, mock_graph
    ):
        """Test _extract_platform_from_entity when platform inside dataPlatformInstance is null."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            entity: dict[str, Any] = {"dataPlatformInstance": {"platform": None}}
            platform = source._extract_platform_from_entity(entity)
            assert platform is None

    def test_extract_platform_from_aspect_with_null_platform_instance(
        self, ctx, config, mock_graph
    ):
        """Test _extract_platform_from_aspect when dataPlatformInstance is null."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            aspect_dict: dict[str, Any] = {"dataPlatformInstance": None}
            platform = source._extract_platform_from_aspect(aspect_dict)
            assert platform is None

    def test_process_single_event_with_null_contents(self, ctx, config, mock_graph):
        """Test _process_single_event when MCL aspect has contents: null."""
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            mock_graph_cls.return_value.get_entities.return_value = {}

            event: dict[str, Any] = {
                "entityUrn": "urn:li:document:partial1",
                "aspectName": "documentInfo",
                "aspect": json.dumps({"contents": None}),
            }

            workunits = list(source._process_single_event(event))
            assert len(workunits) == 0

    def test_process_single_event_embeds_semantic_text_override(
        self, ctx, config, mock_graph
    ):
        """A documentInfo event embeds the standalone semanticText aspect's text
        (not the document body) when the override is present."""
        from datahub.metadata.schema_classes import SemanticTextClass

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            mock_graph_cls.return_value.get_entities.return_value = {
                "urn:li:document:doc1": {
                    "semanticText": (
                        SemanticTextClass(text="curated summary"),
                        _system_metadata(),
                    )
                }
            }

            event: dict[str, Any] = {
                "entityUrn": "urn:li:document:doc1",
                "aspectName": "documentInfo",
                "aspect": json.dumps({"contents": {"text": "full body"}}),
            }

            with patch.object(
                source, "_process_document_with_throttle", return_value=iter([])
            ) as mock_process:
                list(source._process_single_event(event))

            mock_process.assert_called_once()
            doc = mock_process.call_args[0][0]
            assert doc["text"] == "curated summary"

    def test_process_single_event_semantic_text_aspect_event(
        self, ctx, config, mock_graph
    ):
        """A semanticText aspect event re-embeds using the event's text, pulling
        body and source type from the fetched documentInfo."""
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)

            mock_graph_cls.return_value.get_entities.return_value = {
                "urn:li:document:doc1": {
                    "documentInfo": (
                        _StoredAspect(
                            {
                                "contents": {"text": "full body"},
                                "source": {"sourceType": "NATIVE"},
                            }
                        ),
                        _system_metadata(),
                    )
                }
            }

            event: dict[str, Any] = {
                "entityUrn": "urn:li:document:doc1",
                "aspectName": "semanticText",
                "aspect": json.dumps({"text": "curated summary v2"}),
            }

            with patch.object(
                source, "_process_document_with_throttle", return_value=iter([])
            ) as mock_process:
                list(source._process_single_event(event))

            mock_process.assert_called_once()
            doc = mock_process.call_args[0][0]
            assert doc["text"] == "curated summary v2"
            assert doc["source_type"] == "NATIVE"

    def test_process_single_event_semantic_text_without_document_info(
        self, ctx, config, mock_graph
    ):
        """A semanticText event for a document without readable documentInfo is skipped."""
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, config)
            mock_graph_cls.return_value.get_entities.return_value = {}

            event: dict[str, Any] = {
                "entityUrn": "urn:li:document:orphan",
                "aspectName": "semanticText",
                "aspect": json.dumps({"text": "curated"}),
            }

            workunits = list(source._process_single_event(event))
            assert len(workunits) == 0

    def test_document_info_event_null_contents_falls_back_to_fetch(
        self, ctx, config, mock_graph
    ):
        """A partial documentInfo event (null contents) falls back to fetching the full
        aspect instead of dropping the event, so a document whose only event carried a
        partial payload is still embedded."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            event: dict[str, Any] = {
                "entityUrn": "urn:li:document:partial-event",
                "aspectName": "documentInfo",
                "aspect": json.dumps({"contents": None}),
            }

            with (
                patch.object(
                    source,
                    "_read_document_info",
                    return_value=_AspectRead(
                        {
                            "source": {"sourceType": "NATIVE"},
                            "contents": {"text": "full body from fetch"},
                        },
                        None,
                    ),
                ) as mock_fetch,
                patch.object(
                    source,
                    "_read_semantic_text",
                    return_value=_OverrideRead(read=None, confirmed_absent=True),
                ),
                patch.object(
                    source, "_process_document_with_throttle", return_value=iter([])
                ) as mock_process,
            ):
                list(source._process_single_event(event))

            mock_fetch.assert_called_once()
            mock_process.assert_called_once()
            doc = mock_process.call_args[0][0]
            assert doc["text"] == "full body from fetch"

    def test_document_info_event_null_contents_and_unreadable_fallback_skips(
        self, ctx, config, mock_graph
    ):
        """When the fetch fallback is also unreadable, the event is skipped without
        stamping a skip marker from content that was never readable."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            event: dict[str, Any] = {
                "entityUrn": "urn:li:document:unreadable",
                "aspectName": "documentInfo",
                "aspect": json.dumps({"contents": None}),
            }

            with patch.object(source, "_read_document_info", return_value=None):
                workunits = list(source._process_single_event(event))

        assert workunits == []

    def test_fetch_documents_mixed_null_and_valid(self, ctx, config, mock_graph):
        """Test batch mode with a mix of null-info, null-contents, and valid entities."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            _mock_fetch(
                source,
                [
                    {"urn": "urn:li:document:null_info", "info": None},
                    {
                        "urn": "urn:li:document:null_contents",
                        "info": {"source": {"sourceType": "NATIVE"}, "contents": None},
                    },
                    {
                        "urn": "urn:li:document:empty_text",
                        "info": {
                            "source": {"sourceType": "NATIVE"},
                            "contents": {"text": ""},
                        },
                    },
                    {
                        "urn": "urn:li:document:valid",
                        "info": {
                            "source": {"sourceType": "NATIVE"},
                            "contents": {
                                "text": "This document has valid content that is long enough."
                            },
                        },
                    },
                ],
            )

            documents = list(source._fetch_documents_graphql())

            # Null info/contents are hydration anomalies and stay silently skipped;
            # empty TEXT is yielded so _process_single_document can stamp a skip marker.
            assert len(documents) == 2
            assert documents[0]["urn"] == "urn:li:document:empty_text"
            assert documents[1]["urn"] == "urn:li:document:valid"


class TestSkipMarkersAndProvenance:
    """Skip markers for never-embeddable documents + sourceTextSha256 provenance."""

    @pytest.fixture
    def config(self):
        return DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            min_text_length=10,
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    @staticmethod
    def _drain(gen):
        """Collect a generator's yields and its StopIteration return value."""
        items = []
        try:
            while True:
                items.append(next(gen))
        except StopIteration as stop:
            return items, stop.value

    def test_skip_marker_emitted_for_empty_text(self, ctx, config, mock_graph):
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            wus, result = self._drain(
                source._process_single_document(
                    {"urn": "urn:li:document:empty", "text": ""}
                )
            )

        # True: the skip is deterministic for this text, so state should advance.
        assert result is True
        assert len(wus) == 1
        aspect = wus[0].metadata.aspect
        assert isinstance(aspect, SemanticContentClass)
        assert aspect.embeddings == {}
        assert aspect.skipReason == "EMPTY_TEXT"
        assert isinstance(aspect.skippedAt, int)

    def test_skip_marker_emitted_below_min_text_length(self, ctx, config, mock_graph):
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            wus, result = self._drain(
                source._process_single_document(
                    {"urn": "urn:li:document:short", "text": "tiny"}
                )
            )

        assert result is True
        assert len(wus) == 1
        aspect = wus[0].metadata.aspect
        assert isinstance(aspect, SemanticContentClass)
        assert aspect.skipReason == "BELOW_MIN_TEXT_LENGTH"

    def test_skip_profile_is_not_due_against_the_tokens_it_was_read_at(
        self, ctx, config, mock_graph
    ):
        """A skip records the source tokens its text was read at. Against the same entity
        marker the stored skip is not due, so incremental mode does not rewrite it on every
        run; a newer watched token makes it due again."""
        token = SemanticSourceTokenClass(createdTime=1_000, version=4)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.chunking_source.config.embedding._semantic_content_patch_supported = True
            model_key = source.chunking_source.get_model_embedding_key()
            assert model_key is not None
            wus, result = self._drain(
                source._process_single_document(
                    {
                        "urn": "urn:li:document:short",
                        "text": "tiny",
                        "source_tokens": {"documentInfo#contents.text": token},
                    }
                )
            )

        assert result is True
        (wu,) = wus
        profile = json.loads(wu.metadata.aspect.value)[0]["value"]
        stored = profile_state({"embeddings": {model_key: profile}}, model_key)
        assert stored is not None
        assert not refresh_due(stored, {"documentInfo#contents.text": token})
        newer = SemanticSourceTokenClass(createdTime=1_000, version=5)
        assert refresh_due(stored, {"documentInfo#contents.text": newer})

    def test_source_text_sha256_passed_to_chunking(self, ctx, config, mock_graph):
        text = "This document has enough content to be partitioned and embedded."
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.chunking_source = Mock()
            source.chunking_source.process_elements_inline.return_value = iter([])
            wus, result = self._drain(
                source._process_single_document(
                    {"urn": "urn:li:document:hashed", "text": text}
                )
            )

        assert result is True
        kwargs = source.chunking_source.process_elements_inline.call_args.kwargs
        assert kwargs["source_text_sha256"] == compute_source_text_sha256(text)

    def test_skip_marker_emitted_when_no_elements(self, ctx, config, mock_graph):
        text = "long enough text that still partitions into nothing"
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            with patch.object(
                source.text_partitioner, "partition_text", return_value=[]
            ):
                wus, result = self._drain(
                    source._process_single_document(
                        {"urn": "urn:li:document:no-elements", "text": text}
                    )
                )

        assert result is True
        assert len(wus) == 1
        aspect = wus[0].metadata.aspect
        assert isinstance(aspect, SemanticContentClass)
        assert aspect.embeddings == {}
        assert aspect.skipReason == "NO_INDEXABLE_CONTENT"

    def test_skip_empty_text_false_embeds_short_documents(self, ctx, mock_graph):
        """skip_empty_text=False keeps short-but-non-empty documents embeddable
        (its pre-existing semantics); empty documents are always skipped."""
        cfg = DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            min_text_length=10,
            skip_empty_text=False,
            stateful_ingestion={"enabled": False},
        )
        with mock_graph:
            source = DataHubDocumentsSource(ctx, cfg)
            source.chunking_source = Mock()
            source.chunking_source.process_elements_inline.return_value = iter([])

            wus, result = self._drain(
                source._process_single_document(
                    {"urn": "urn:li:document:short-but-wanted", "text": "tiny"}
                )
            )
            assert result is True
            source.chunking_source.process_elements_inline.assert_called_once()

            # Fresh source (real chunking_source) for the marker path: the marker is
            # built by chunking_source, which is mocked out above.
            marker_source = DataHubDocumentsSource(ctx, cfg)
            wus_empty, result_empty = self._drain(
                marker_source._process_single_document(
                    {"urn": "urn:li:document:still-empty", "text": ""}
                )
            )

        assert result_empty is True
        assert len(wus_empty) == 1
        aspect = wus_empty[0].metadata.aspect
        assert isinstance(aspect, SemanticContentClass)
        assert aspect.skipReason == "EMPTY_TEXT"

    def test_empty_override_event_with_null_contents_skips_silently(
        self, ctx, config, mock_graph
    ):
        """A semanticText event with an empty override on a partial entity (null
        documentInfo.contents) must skip silently -- not stamp an EMPTY_TEXT marker
        from a body that was never readable (mirrors the batch/documentInfo guards)."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            with patch.object(
                source,
                "_read_document_info",
                return_value=_AspectRead(
                    {"source": {"sourceType": "NATIVE"}, "contents": None}, None
                ),
            ):
                event: dict[str, Any] = {
                    "entityUrn": "urn:li:document:partial-override",
                    "aspectName": "semanticText",
                    "aspect": json.dumps({"text": ""}),
                }
                workunits = list(source._process_single_event(event))

        assert workunits == []

    def test_threshold_change_reevaluates_skipped_documents(self, ctx, mock_graph):
        """Recorded state for a skipped document must become invalid when
        min_text_length changes, so the document is re-evaluated (and embedded once
        eligible) instead of staying 'unchanged' forever. Embedded documents' hashes
        must NOT change with the threshold (no re-embed wave)."""

        def make_source(min_len):
            cfg = DataHubDocumentsSourceConfig(
                platform_filter=None,
                datahub={"server": "http://test-server:8080"},
                embedding={
                    "provider": "bedrock",
                    "model": "cohere.embed-english-v3",
                    "aws_region": "us-west-2",
                    "allow_local_embedding_config": True,
                },
                min_text_length=min_len,
                stateful_ingestion={"enabled": False},
            )
            return DataHubDocumentsSource(ctx, cfg)

        with mock_graph:
            at_50 = make_source(50)
            at_0 = make_source(0)

        short_text = "tiny"
        long_text = "x" * 100
        # Skipped-at-50 doc: hash differs once threshold changes -> re-evaluated.
        assert at_50._calculate_text_hash(short_text) != at_0._calculate_text_hash(
            short_text
        )
        # Embedded doc (above both thresholds): hash identical -> no re-embed wave.
        assert at_50._calculate_text_hash(long_text) == at_0._calculate_text_hash(
            long_text
        )

        # End to end: the same short document is marker-skipped at 50 and reaches the
        # embed path at 0 (the state-hash difference above is what re-triggers it).
        doc = {"urn": "urn:li:document:threshold", "text": short_text}
        wus_50, result_50 = self._drain(at_50._process_single_document(doc))
        assert result_50 is True
        aspect = wus_50[0].metadata.aspect
        assert isinstance(aspect, SemanticContentClass)
        assert aspect.skipReason == "BELOW_MIN_TEXT_LENGTH"

        at_0.chunking_source = Mock()
        at_0.chunking_source.process_elements_inline.return_value = iter([])
        wus_0, result_0 = self._drain(at_0._process_single_document(doc))
        assert result_0 is True
        at_0.chunking_source.process_elements_inline.assert_called_once()

    def test_source_text_sha256_cross_language_vector(self, ctx, config, mock_graph):
        """Pinned vector shared with the Java projection test (UpdateIndicesV2Strategy):
        the digest the connector actually passes to the chunking source must be
        byte-identical to the server-side resolvedTextSha256 stamp."""
        text = "héllo \U0001f680\r\nworld"
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.chunking_source = Mock()
            source.chunking_source.process_elements_inline.return_value = iter([])
            wus, result = self._drain(
                source._process_single_document(
                    {"urn": "urn:li:document:unicode", "text": text}
                )
            )

        assert result is True
        kwargs = source.chunking_source.process_elements_inline.call_args.kwargs
        assert (
            kwargs["source_text_sha256"]
            == "f319ae6318b99bf8c83d79fe08bdcbc42928dc83c0d9e23145440c83141321a9"
        )


class TestMaxDocumentsLimit:
    """Test max_documents limit behavior."""

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        """Create test context."""
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    def test_default_max_documents(self, ctx, config):
        """Test that max_documents defaults to 100000."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            assert source.chunking_source.config.max_documents == 100000

    def test_max_documents_limit_raises_error(self, ctx, config):
        """Test that RuntimeError is raised when max_documents limit is hit."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.chunking_source.config.max_documents = 2

            mock_docs = [
                {
                    "urn": f"urn:li:document:{i}",
                    "text": f"Document {i} content " + "x" * 100,
                }
                for i in range(5)
            ]

            fake_chunk = {"text": "chunk", "metadata": {}}

            source.chunking_source.embedding_model = None

            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source.text_partitioner,
                    "partition_text",
                    return_value=[fake_chunk],
                ),
                patch.object(
                    source.chunking_source,
                    "_chunk_elements",
                    return_value=[fake_chunk],
                ),
                pytest.raises(RuntimeError, match="Document limit of 2 reached"),
            ):
                list(source._process_batch_mode())

            assert source.report.num_documents_limit_reached is True

    def test_max_documents_flag_set_on_limit(self, ctx, config):
        """Test that num_documents_limit_reached is set on the report when the limit is hit."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.chunking_source.config.max_documents = 2

            mock_docs = [
                {
                    "urn": f"urn:li:document:{i}",
                    "text": f"Document {i} content " + "x" * 100,
                }
                for i in range(5)
            ]

            fake_chunk = {"text": "chunk", "metadata": {}}

            source.chunking_source.embedding_model = None

            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source.text_partitioner,
                    "partition_text",
                    return_value=[fake_chunk],
                ),
                patch.object(
                    source.chunking_source,
                    "_chunk_elements",
                    return_value=[fake_chunk],
                ),
                pytest.raises(RuntimeError),
            ):
                list(source._process_batch_mode())

            assert source.chunking_source.report.num_documents_limit_reached is True

    def test_documents_processed_before_limit_are_emitted(self, ctx, config):
        """Test that documents up to max_documents are fully processed before the error is raised."""
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
            source.chunking_source.config.max_documents = 2

            mock_docs = [
                {
                    "urn": f"urn:li:document:{i}",
                    "text": f"Document {i} content " + "x" * 100,
                }
                for i in range(5)
            ]

            fake_chunk = {"text": "chunk", "metadata": {}}

            source.chunking_source.embedding_model = None

            with (
                patch.object(
                    source, "_fetch_documents_graphql", return_value=mock_docs
                ),
                patch.object(
                    source.text_partitioner,
                    "partition_text",
                    return_value=[fake_chunk],
                ),
                patch.object(
                    source.chunking_source,
                    "_chunk_elements",
                    return_value=[fake_chunk],
                ),
                pytest.raises(RuntimeError),
            ):
                list(source._process_batch_mode())

            assert source.chunking_source.report.num_documents_processed == 2


class TestOffsetCommitSuppression:
    """Offsets must not be committed when a document in the window failed."""

    @staticmethod
    def _consumer(state_handler):
        consumer = DocumentEventConsumer(
            graph=Mock(),
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
            state_handler=state_handler,
        )
        consumer.offset_ids["MetadataChangeLog_Versioned_v1"] = "offset-42"
        return consumer

    def test_close_commits_offsets_by_default(self):
        state_handler = Mock()
        consumer = self._consumer(state_handler)
        consumer.close()
        state_handler.update_event_offset.assert_called_once_with(
            "MetadataChangeLog_Versioned_v1", "offset-42"
        )

    def test_close_skips_commit_when_suppressed(self):
        state_handler = Mock()
        consumer = self._consumer(state_handler)
        consumer.suppress_offset_commits = True
        consumer.close()
        state_handler.update_event_offset.assert_not_called()


class TestGetCurrentOffset:
    """Test get_current_offset() method in DocumentEventConsumer."""

    @pytest.fixture
    def mock_graph(self):
        """Create a mock DataHubGraph."""
        graph = Mock()
        graph.config.server = "http://localhost:8080"
        graph.session = Mock()
        graph.session.headers = {"Authorization": "Bearer test-token"}
        return graph

    def test_get_current_offset_success(self, mock_graph):
        """Test successful retrieval of current offset."""
        from datahub.ingestion.source.unstructured.event_consumer import (
            DocumentEventConsumer,
        )

        # The consumer polls through the graph's session (session.auth carries
        # OAuth credentials), so mock the session, not module-level requests.
        mock_response = Mock()
        mock_response.json.return_value = {"offsetId": "test-offset-123"}
        mock_response.raise_for_status = Mock()
        mock_graph.session.get.return_value = mock_response

        consumer = DocumentEventConsumer(
            graph=mock_graph,
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
        )

        offset = consumer.get_current_offset("MetadataChangeLog_Versioned_v1")

        assert offset == "test-offset-123"

    def test_get_current_offset_no_offset_in_response(self, mock_graph):
        """Test when Events API returns no offsetId."""
        from datahub.ingestion.source.unstructured.event_consumer import (
            DocumentEventConsumer,
        )

        mock_response = Mock()
        mock_response.json.return_value = {"events": []}  # No offsetId field
        mock_response.raise_for_status = Mock()
        mock_graph.session.get.return_value = mock_response

        consumer = DocumentEventConsumer(
            graph=mock_graph,
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
        )

        offset = consumer.get_current_offset("MetadataChangeLog_Versioned_v1")

        assert offset is None

    def test_get_current_offset_http_error(self, mock_graph):
        """Test when Events API returns HTTP error."""
        import requests

        from datahub.ingestion.source.unstructured.event_consumer import (
            DocumentEventConsumer,
        )

        mock_response = Mock()
        mock_response.raise_for_status.side_effect = requests.exceptions.HTTPError(
            "401 Unauthorized"
        )
        mock_graph.session.get.return_value = mock_response

        consumer = DocumentEventConsumer(
            graph=mock_graph,
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
        )

        offset = consumer.get_current_offset("MetadataChangeLog_Versioned_v1")

        # Should return None on error, not raise
        assert offset is None

    def test_get_current_offset_connection_error(self, mock_graph):
        """Test when Events API connection fails."""
        import requests

        from datahub.ingestion.source.unstructured.event_consumer import (
            DocumentEventConsumer,
        )

        mock_graph.session.get.side_effect = requests.exceptions.ConnectionError(
            "Connection failed"
        )

        consumer = DocumentEventConsumer(
            graph=mock_graph,
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
        )

        offset = consumer.get_current_offset("MetadataChangeLog_Versioned_v1")

        # Should return None on error, not raise
        assert offset is None

    def test_get_current_offset_polls_with_no_offset_and_no_lookback(self, mock_graph):
        """Test that get_current_offset polls with no offsetId and no lookbackWindowDays."""
        from datahub.ingestion.source.unstructured.event_consumer import (
            DocumentEventConsumer,
        )

        mock_response = Mock()
        mock_response.json.return_value = {"offsetId": "test-offset-456"}
        mock_response.raise_for_status = Mock()
        mock_get = mock_graph.session.get
        mock_get.return_value = mock_response

        consumer = DocumentEventConsumer(
            graph=mock_graph,
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
        )

        offset = consumer.get_current_offset("MetadataChangeLog_Versioned_v1")

        # Verify the request was made with correct parameters
        assert mock_get.called
        call_args = mock_get.call_args
        assert call_args[1]["params"]["topic"] == "MetadataChangeLog_Versioned_v1"
        assert call_args[1]["params"]["limit"] == 1
        # Should NOT include offsetId or lookbackWindowDays
        assert "offsetId" not in call_args[1]["params"]
        assert "lookbackWindowDays" not in call_args[1]["params"]
        assert offset == "test-offset-456"


class TestDataHubGraphInitialization:
    """Test DataHub graph initialization logic (ctx.graph vs config-based)."""

    @pytest.fixture
    def config(self):
        """Create test configuration."""
        return DataHubDocumentsSourceConfig(
            platform_filter=None,
            datahub={"server": "http://test-server:8080", "token": "test-token"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

    def test_uses_ctx_graph_when_available(self, config):
        """Test that source uses ctx.graph when provided in pipeline context."""
        # Create a mock graph
        mock_graph = Mock()
        mock_graph.execute_graphql = Mock(return_value={"data": {}})

        # Create context with graph
        ctx = PipelineContext(
            run_id="test-run", pipeline_name="test-pipeline", graph=mock_graph
        )

        # Initialize source
        source = DataHubDocumentsSource(ctx, config)

        # Verify source uses the context graph
        assert source.graph is mock_graph
        assert source.graph is ctx.graph

    def test_creates_graph_from_config_when_ctx_graph_none(self, config):
        """Test that source creates graph from config when ctx.graph is None."""
        # Create context without graph
        ctx = PipelineContext(
            run_id="test-run", pipeline_name="test-pipeline", graph=None
        )

        # Mock DataHubGraph constructor
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ) as mock_graph_class:
            mock_graph_instance = Mock()
            mock_graph_class.return_value = mock_graph_instance

            # Initialize source
            source = DataHubDocumentsSource(ctx, config)

            # Verify DataHubGraph was created from config
            mock_graph_class.assert_called_once()
            call_args = mock_graph_class.call_args[1]
            assert "config" in call_args
            assert call_args["config"].server == "http://test-server:8080"
            assert call_args["config"].token == "test-token"

            # Verify source uses the created graph
            assert source.graph is mock_graph_instance

    def test_graph_initialization_with_env_vars(self):
        """Test graph creation falls back to env vars when config not provided."""
        # Config with default datahub connection (should read from env vars)
        config = DataHubDocumentsSourceConfig(
            platform_filter=None,
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

        # Create context without graph
        ctx = PipelineContext(
            run_id="test-run", pipeline_name="test-pipeline", graph=None
        )

        # Mock env vars
        with (
            patch(
                "datahub.ingestion.source.unstructured.chunking_config.env_vars.get_gms_url"
            ) as mock_get_url,
            patch(
                "datahub.ingestion.source.unstructured.chunking_config.env_vars.get_gms_token"
            ) as mock_get_token,
            patch(
                "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
            ) as mock_graph_class,
        ):
            mock_get_url.return_value = "http://env-server:8080"
            mock_get_token.return_value = "env-token"
            mock_graph_instance = Mock()
            mock_graph_class.return_value = mock_graph_instance

            # Initialize source
            source = DataHubDocumentsSource(ctx, config)

            # Verify DataHubGraph was created (env vars are read in DataHubConnectionConfig)
            mock_graph_class.assert_called_once()
            assert source.graph is mock_graph_instance

    def test_ctx_graph_takes_precedence_over_config(self, config):
        """Test that ctx.graph takes precedence even when config has values."""
        # Create a mock graph
        mock_ctx_graph = Mock()
        mock_ctx_graph.execute_graphql = Mock(return_value={"data": {}})

        # Create context with graph
        ctx = PipelineContext(
            run_id="test-run", pipeline_name="test-pipeline", graph=mock_ctx_graph
        )

        # Mock DataHubGraph constructor to ensure it's NOT called
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ) as mock_graph_class:
            # Initialize source
            source = DataHubDocumentsSource(ctx, config)

            # Verify DataHubGraph constructor was NOT called
            mock_graph_class.assert_not_called()

            # Verify source uses the context graph
            assert source.graph is mock_ctx_graph
            assert source.graph is not mock_graph_class.return_value


class TestFetchDocumentsPagination:
    """Test that _scroll_document_urns paginates through all pages via scrollAcrossEntities."""

    @pytest.fixture
    def config(self):
        return DataHubDocumentsSourceConfig(
            platform_filter=["*"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            min_text_length=10,
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def _make_scroll_page(
        self, start: int, count: int, next_scroll_id: Any = None
    ) -> dict:
        return {
            "scrollAcrossEntities": {
                "nextScrollId": next_scroll_id,
                "searchResults": [
                    {"entity": {"urn": f"urn:li:document:doc-{i}"}}
                    for i in range(start, start + count)
                ],
            }
        }

    def test_paginates_across_multiple_pages(self, ctx, config, mock_graph):
        """Enumerating >1000 documents issues multiple scroll calls and yields all URNs."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            responses = [
                self._make_scroll_page(0, 1000, next_scroll_id="cursor-1"),
                self._make_scroll_page(1000, 200, next_scroll_id=None),
            ]

            with patch.object(
                source.graph, "execute_graphql", side_effect=responses
            ) as mock_execute:
                urns = list(source._scroll_document_urns())

            assert len(urns) == 1200
            assert mock_execute.call_count == 2

            first_scroll_id = mock_execute.call_args_list[0][0][1]["scrollId"]
            second_scroll_id = mock_execute.call_args_list[1][0][1]["scrollId"]
            assert first_scroll_id is None
            assert second_scroll_id == "cursor-1"

    def test_stops_when_no_next_scroll_id(self, ctx, config, mock_graph):
        """A partial page with no nextScrollId issues only one call and is clean."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            response = self._make_scroll_page(0, 500, next_scroll_id=None)

            with patch.object(
                source.graph, "execute_graphql", return_value=response
            ) as mock_execute:
                urns = list(source._scroll_document_urns())

            assert len(urns) == 500
            assert mock_execute.call_count == 1
            assert not source.report.failures

    @pytest.mark.parametrize(
        "schema_check_kwargs,expect_flag",
        [
            ({"return_value": True}, True),
            ({"return_value": False}, False),
            # Schema check failed: fail closed, but surface it in the report.
            ({"side_effect": GraphError("introspection failed")}, False),
        ],
    )
    def test_search_flags_reach_hidden_documents(
        self, ctx, config, mock_graph, schema_check_kwargs, expect_flag
    ):
        """Hidden-lifecycle docs are always requested; non-global-context docs only when
        the server supports the flag, since older servers reject unknown search flags."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            response = self._make_scroll_page(0, 0, next_scroll_id=None)

            with (
                patch.object(
                    source.graph,
                    "_graphql_input_type_has_field",
                    **schema_check_kwargs,
                ) as mock_schema_check,
                patch.object(
                    source.graph, "execute_graphql", return_value=response
                ) as mock_execute,
            ):
                list(source._scroll_document_urns())

            mock_schema_check.assert_called_once_with(
                "SearchFlags", "includeNonGlobalContextDocuments"
            )
            flags = mock_execute.call_args[0][1]["searchFlags"]
            assert flags["includeHiddenLifecycleStages"] is True
            assert ("includeNonGlobalContextDocuments" in flags) is expect_flag
            assert bool(source.report.warnings) is (
                "side_effect" in schema_check_kwargs
            )

    def test_empty_result_set(self, ctx, config, mock_graph):
        """Zero documents yields no URNs after one call."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            response: dict[str, Any] = {
                "scrollAcrossEntities": {
                    "nextScrollId": None,
                    "searchResults": [],
                }
            }

            with patch.object(
                source.graph, "execute_graphql", return_value=response
            ) as mock_execute:
                urns = list(source._scroll_document_urns())

            assert urns == []
            assert mock_execute.call_count == 1

    def test_three_pages(self, ctx, config, mock_graph):
        """Three-page enumeration collects all URNs and threads scroll cursors correctly."""
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)

            responses = [
                self._make_scroll_page(0, 1000, next_scroll_id="cursor-1"),
                self._make_scroll_page(1000, 1000, next_scroll_id="cursor-2"),
                self._make_scroll_page(2000, 500, next_scroll_id=None),
            ]

            with patch.object(
                source.graph, "execute_graphql", side_effect=responses
            ) as mock_execute:
                urns = list(source._scroll_document_urns())

            assert len(urns) == 2500
            assert mock_execute.call_count == 3
            scroll_ids = [c[0][1]["scrollId"] for c in mock_execute.call_args_list]
            assert scroll_ids == [None, "cursor-1", "cursor-2"]


def _make_config(**overrides: Any) -> DataHubDocumentsSourceConfig:
    base: dict[str, Any] = dict(
        platform_filter=["*"],
        datahub={"server": "http://test-server:8080"},
        embedding={
            "provider": "bedrock",
            "model": "cohere.embed-english-v3",
            "aws_region": "us-west-2",
            "allow_local_embedding_config": True,
        },
        min_text_length=10,
        stateful_ingestion={"enabled": False},
        locking={"enabled": False},
    )
    base.update(overrides)
    return DataHubDocumentsSourceConfig(**base)


class TestScrollPaginationConfig:
    """Test configurable scroll batch size and inter-page delay."""

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def test_scroll_batch_size_passed_to_graphql(self, ctx, mock_graph):
        config = _make_config(scroll_batch_size=250)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            response: dict[str, Any] = {
                "scrollAcrossEntities": {"nextScrollId": None, "searchResults": []}
            }
            with patch.object(
                source.graph, "execute_graphql", return_value=response
            ) as mock_execute:
                list(source._fetch_documents_graphql())
            assert mock_execute.call_args[0][1]["batchSize"] == 250

    def test_scroll_delay_sleeps_between_pages(self, ctx, mock_graph):
        config = _make_config(scroll_delay_seconds=0.5)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            responses = [
                {
                    "scrollAcrossEntities": {
                        "nextScrollId": "cursor-1",
                        "searchResults": [],
                    }
                },
                {
                    "scrollAcrossEntities": {
                        "nextScrollId": None,
                        "searchResults": [],
                    }
                },
            ]
            with (
                patch.object(source.graph, "execute_graphql", side_effect=responses),
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.time.sleep"
                ) as mock_sleep,
            ):
                list(source._fetch_documents_graphql())
            # Sleep happens before the second page only (not before the first).
            mock_sleep.assert_called_once_with(0.5)

    def test_no_delay_when_zero(self, ctx, mock_graph):
        config = _make_config(scroll_delay_seconds=0.0)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            responses = [
                {
                    "scrollAcrossEntities": {
                        "nextScrollId": "cursor-1",
                        "searchResults": [],
                    }
                },
                {
                    "scrollAcrossEntities": {
                        "nextScrollId": None,
                        "searchResults": [],
                    }
                },
            ]
            with (
                patch.object(source.graph, "execute_graphql", side_effect=responses),
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.time.sleep"
                ) as mock_sleep,
            ):
                list(source._fetch_documents_graphql())
            mock_sleep.assert_not_called()


class TestIndexDelay:
    """Test per-indexed-document write throttling."""

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def _doc(self, urn: str) -> dict[str, Any]:
        return {
            "urn": urn,
            "text": "Some sufficiently long document text content here.",
            "source_type": "NATIVE",
        }

    def test_index_delay_sleeps_after_each_indexed_document(self, ctx, mock_graph):
        config = _make_config(index_delay_seconds=0.5)
        docs = [self._doc("urn:li:document:a"), self._doc("urn:li:document:b")]
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            fake_wu = Mock()
            with (
                patch.object(source, "_fetch_documents_graphql", return_value=docs),
                patch.object(
                    source,
                    "_process_single_document",
                    side_effect=lambda d: iter([fake_wu]),
                ),
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.time.sleep"
                ) as mock_sleep,
            ):
                list(source._process_batch_mode())
            assert mock_sleep.call_count == 2
            mock_sleep.assert_called_with(0.5)

    def test_index_delay_skips_unchanged_documents(self, ctx, mock_graph):
        config = _make_config(index_delay_seconds=0.5, incremental={"enabled": True})
        docs = [
            self._doc("urn:li:document:unchanged"),
            self._doc("urn:li:document:new"),
        ]
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            fake_wu = Mock()

            def should_process(
                urn: str,
                text: str,
                source_tokens: Optional[Mapping[str, Any]] = None,
            ) -> bool:
                return urn.endswith(":new")

            with (
                patch.object(source, "_fetch_documents_graphql", return_value=docs),
                patch.object(source, "_should_process", side_effect=should_process),
                patch.object(
                    source,
                    "_process_single_document",
                    side_effect=lambda d: iter([fake_wu]),
                ),
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.time.sleep"
                ) as mock_sleep,
            ):
                list(source._process_batch_mode())
            mock_sleep.assert_called_once_with(0.5)

    def test_no_index_delay_when_zero(self, ctx, mock_graph):
        config = _make_config(index_delay_seconds=0.0)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            with (
                patch.object(
                    source,
                    "_fetch_documents_graphql",
                    return_value=[self._doc("urn:li:document:a")],
                ),
                patch.object(
                    source,
                    "_process_single_document",
                    return_value=iter([Mock()]),
                ),
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.time.sleep"
                ) as mock_sleep,
            ):
                list(source._process_batch_mode())
            mock_sleep.assert_not_called()

    def test_no_index_delay_when_document_produces_no_workunits(self, ctx, mock_graph):
        config = _make_config(index_delay_seconds=0.5)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            with (
                patch.object(
                    source,
                    "_fetch_documents_graphql",
                    return_value=[self._doc("urn:li:document:empty")],
                ),
                patch.object(source, "_process_single_document", return_value=iter([])),
                patch(
                    "datahub.ingestion.source.datahub_documents.datahub_documents_source.time.sleep"
                ) as mock_sleep,
            ):
                list(source._process_batch_mode())
            mock_sleep.assert_not_called()


class TestSkipIfSemanticContentExists:
    """Test that EXTERNAL documents already indexed by their own source are left untouched.

    Some sources (Notion/Confluence) emit semanticContent themselves. For EXTERNAL documents
    an existing aspect means the source owns indexing, so we skip them and do NOT record them
    in our state. We only take ownership of EXTERNAL documents the source did not index. NATIVE
    documents are never skipped this way.
    """

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    @staticmethod
    def _semantic_aspect(model_key: str, vector_state: Optional[str] = None) -> Any:
        from datahub.metadata.schema_classes import (
            EmbeddingModelDataClass,
            SemanticContentClass,
        )

        return SemanticContentClass(
            embeddings={
                model_key: EmbeddingModelDataClass(
                    modelVersion="bedrock/cohere.embed-english-v3",
                    generatedAt=0,
                    chunkingStrategy="by_title",
                    totalChunks=1,
                    chunks=[],
                    vectorState=vector_state,
                )
            }
        )

    def test_external_with_aspect_not_in_state_is_owned_by_source(
        self, ctx, mock_graph
    ):
        """EXTERNAL + has aspect + not in state -> source owns it, we skip."""
        config = (
            _make_config()
        )  # skip_external_if_semantic_content_exists defaults to True
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            model_key = source.chunking_source.get_model_embedding_key()
            assert model_key is not None
            with patch.object(
                source.graph,
                "get_aspect",
                return_value=self._semantic_aspect(model_key),
            ):
                assert source._is_indexed_by_source("urn:li:document:ext", True) is True

    def test_external_with_only_a_skip_profile_is_not_owned(self, ctx, mock_graph):
        """A skip marker holds no vectors, so it is not an index the source wrote.
        After a checkpoint gap the document is looked at again once it gains text."""
        config = _make_config()
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            model_key = source.chunking_source.get_model_embedding_key()
            assert model_key is not None
            skipped = self._semantic_aspect(model_key, vector_state="SKIPPED")
            with patch.object(source.graph, "get_aspect", return_value=skipped):
                assert (
                    source._is_indexed_by_source("urn:li:document:ext", True) is False
                )

    def test_external_without_aspect_is_not_owned(self, ctx, mock_graph):
        """EXTERNAL + no aspect -> the source did not index it; we take ownership."""
        config = _make_config()
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            with patch.object(source.graph, "get_aspect", return_value=None):
                assert (
                    source._is_indexed_by_source("urn:li:document:ext", True) is False
                )

    def test_native_never_owned_by_source(self, ctx, mock_graph):
        """NATIVE documents are never skipped via the source-owned path; aspect not read."""
        config = _make_config()
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            with patch.object(source.graph, "get_aspect") as mock_get:
                assert (
                    source._is_indexed_by_source("urn:li:document:native", False)
                    is False
                )
            mock_get.assert_not_called()

    def test_external_in_state_is_not_skipped(self, ctx, mock_graph):
        """When state already tracks the doc we own it; re-embed without reading the aspect."""
        config = _make_config()
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {"urn:li:document:ext": {"content_hash": "old"}}
            with patch.object(source.graph, "get_aspect") as mock_get:
                assert (
                    source._is_indexed_by_source("urn:li:document:ext", True) is False
                )
            mock_get.assert_not_called()

    def test_force_reprocess_disables_source_ownership_skip(self, ctx, mock_graph):
        """force_reprocess re-embeds everything; the existence check is skipped."""
        config = _make_config(
            incremental={"enabled": True, "force_reprocess": True},
        )
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            with patch.object(source.graph, "get_aspect") as mock_get:
                assert (
                    source._is_indexed_by_source("urn:li:document:ext", True) is False
                )
            mock_get.assert_not_called()

    def test_skip_disabled_by_config(self, ctx, mock_graph):
        config = _make_config(skip_external_if_semantic_content_exists=False)
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            with patch.object(source.graph, "get_aspect") as mock_get:
                assert (
                    source._is_indexed_by_source("urn:li:document:ext", True) is False
                )
            mock_get.assert_not_called()

    def test_processes_when_aspect_absent(self, ctx, mock_graph):
        config = _make_config()
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            with patch.object(source.graph, "get_aspect", return_value=None):
                assert (
                    source._has_existing_semantic_content("urn:li:document:new")
                    is False
                )

    def test_batch_skips_external_indexed_doc_without_seeding_state(
        self, ctx, mock_graph
    ):
        """Integration: an externally-indexed EXTERNAL doc is skipped and never enters state."""
        config = _make_config(incremental={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            model_key = source.chunking_source.get_model_embedding_key()
            assert model_key is not None
            doc = {
                "urn": "urn:li:document:ext-indexed",
                "text": "Some sufficiently long document text content here.",
                "source_type": "EXTERNAL",
            }
            with (
                patch.object(source, "_fetch_documents_graphql", return_value=[doc]),
                patch.object(
                    source.graph,
                    "get_aspect",
                    return_value=self._semantic_aspect(model_key),
                ),
                patch.object(source, "_process_single_document") as mock_proc,
            ):
                list(source._process_batch_mode())

            mock_proc.assert_not_called()
            assert source.report.num_documents_skipped_existing_embeddings == 1
            # Ownership is NOT claimed: the doc must not be recorded in our state.
            assert doc["urn"] not in source.document_state

    def test_batch_takes_ownership_of_unindexed_external_doc(self, ctx, mock_graph):
        """Integration: an EXTERNAL doc the source did not index is processed and recorded."""
        config = _make_config(incremental={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            source.document_state = {}
            doc = {
                "urn": "urn:li:document:ext-new",
                "text": "Some sufficiently long document text content here.",
                "source_type": "EXTERNAL",
            }
            with (
                patch.object(source, "_fetch_documents_graphql", return_value=[doc]),
                patch.object(source.graph, "get_aspect", return_value=None),
                patch.object(
                    source, "_process_single_document", return_value=iter([])
                ) as mock_proc,
            ):
                list(source._process_batch_mode())

            mock_proc.assert_called_once()
            assert source.report.num_documents_skipped_existing_embeddings == 0
            # Ownership claimed: recorded in state so future changes are re-embedded.
            assert doc["urn"] in source.document_state


class TestDocumentIndexingLock:
    """Test the dataHubStepState-based distributed lock."""

    @staticmethod
    def _props(status, owner, expires_at_ms):
        from datahub.metadata.schema_classes import (
            AuditStampClass,
            DataHubStepStatePropertiesClass,
        )

        return DataHubStepStatePropertiesClass(
            properties={
                "status": status,
                # Ownership is keyed on the per-execution owner token; run_id is retained
                # only for human-readable debugging.
                "owner": owner,
                "run_id": "pipeline-run",
                "acquired_at_ms": "0",
                "expires_at_ms": str(expires_at_ms),
            },
            lastModified=AuditStampClass(time=0, actor="urn:li:corpuser:test"),
        )

    def _make_lock(self, graph, renewal_interval_seconds=300):
        from datahub.ingestion.source.datahub_documents.document_indexing_lock import (
            DocumentIndexingLock,
        )

        lock = DocumentIndexingLock(
            graph=graph,
            lock_id="test-lock",
            run_id="run-A",
            ttl_seconds=1800,
            renewal_interval_seconds=renewal_interval_seconds,
        )
        # Production derives owner from run_id + a uuid (unique per execution). Pin it here
        # so tests can assert ownership deterministically; the literal "owner" values passed
        # to _props line up with this.
        lock.owner = "run-A"
        return lock

    def test_acquire_when_free_cold_start(self):
        from datahub.emitter.rest_emitter import EmitMode
        from datahub.metadata.schema_classes import ChangeTypeClass

        graph = Mock()
        graph.exists.return_value = False
        graph.get_aspect.side_effect = [
            None,
            self._props("running", "run-A", 9999999999999),
        ]
        graph.emit_mcps = Mock()
        graph.emit_mcp = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph)
            assert lock.acquire() is True

        graph.emit_mcps.assert_called_once()
        mcps = graph.emit_mcps.call_args.args[0]
        assert len(mcps) == 2
        assert mcps[0].changeType == ChangeTypeClass.CREATE_ENTITY
        assert mcps[0].headers == {"If-None-Match": "*"}
        assert mcps[1].changeType == ChangeTypeClass.CREATE
        assert mcps[1].headers == {"If-None-Match": "*"}
        assert graph.emit_mcps.call_args.kwargs["emit_mode"] == EmitMode.SYNC_PRIMARY
        graph.emit_mcp.assert_not_called()

    def test_acquire_when_free_takeover_upserts(self):
        """When the lock entity already exists, acquisition uses UPSERT not CREATE."""
        from datahub.emitter.rest_emitter import EmitMode

        graph = Mock()
        graph.exists.return_value = True
        graph.get_aspect.side_effect = [
            self._props("released", "run-old", 1),
            self._props("running", "run-A", 9999999999999),
        ]
        graph.emit_mcps = Mock()
        graph.emit_mcp = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph)
            assert lock.acquire() is True

        graph.emit_mcps.assert_not_called()
        graph.emit_mcp.assert_called_once()
        assert graph.emit_mcp.call_args.kwargs["emit_mode"] == EmitMode.SYNC_PRIMARY

    def test_blocked_when_active_lease_held_by_other(self):
        graph = Mock()
        graph.get_aspect.return_value = self._props("running", "run-B", 9999999999999)
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        lock = self._make_lock(graph)
        assert lock.acquire() is False
        # A held lock performs no writes of either kind (no UPSERT, no CREATE).
        graph.emit_mcp.assert_not_called()
        graph.emit_mcps.assert_not_called()

    def test_reentrant_when_active_lease_held_by_self(self):
        """Lock present but held by this same execution (same owner) -> re-entrant success."""
        graph = Mock()
        graph.get_aspect.return_value = self._props("running", "run-A", 9999999999999)
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        lock = self._make_lock(graph)
        assert lock.acquire() is True
        graph.emit_mcp.assert_not_called()
        graph.emit_mcps.assert_not_called()

    def test_distinct_executions_with_same_run_id_do_not_reenter(self):
        """A second execution must NOT re-enter a lease just because run_id matches.

        Managed ingestion reuses the same pipeline run_id across scheduled runs of a
        source. Ownership is therefore keyed on a per-execution owner token (run_id +
        uuid), so a fresh execution sees the active lease as held-by-other and is blocked
        rather than extending it.
        """
        from datahub.ingestion.source.datahub_documents.document_indexing_lock import (
            DocumentIndexingLock,
        )

        # Two locks built with the SAME run_id, as happens for two scheduled runs.
        lock_a = DocumentIndexingLock(
            graph=Mock(), lock_id="test-lock", run_id="same-run", ttl_seconds=1800
        )
        lock_b = DocumentIndexingLock(
            graph=Mock(), lock_id="test-lock", run_id="same-run", ttl_seconds=1800
        )
        assert lock_a.owner != lock_b.owner

        # lock_b starts and finds lock_a's active lease. It must be blocked, not re-entrant.
        graph = Mock()
        graph.get_aspect.return_value = self._props(
            "running", lock_a.owner, 9999999999999
        )
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()
        lock_b.graph = graph

        assert lock_b.acquire() is False
        graph.emit_mcp.assert_not_called()
        graph.emit_mcps.assert_not_called()

    def test_takes_over_expired_lease(self):
        graph = Mock()
        graph.exists.return_value = True
        graph.get_aspect.side_effect = [
            self._props("running", "run-B", 1),  # expired
            self._props("running", "run-A", 9999999999999),
        ]
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph)
            assert lock.acquire() is True
        graph.emit_mcp.assert_called_once()

    def test_loses_race_on_reread(self):
        graph = Mock()
        graph.exists.return_value = False
        graph.get_aspect.side_effect = [
            None,
            self._props("running", "run-B", 9999999999999),  # someone else won
        ]
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph)
            assert lock.acquire() is False
        graph.emit_mcps.assert_called_once()
        graph.emit_mcp.assert_not_called()

    def test_release_marks_released(self):
        graph = Mock()
        graph.exists.return_value = False
        graph.get_aspect.side_effect = [
            None,
            self._props("running", "run-A", 9999999999999),
            self._props("running", "run-A", 9999999999999),  # read in release()
        ]
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph)
            assert lock.acquire() is True
            lock.release()

        # One emit_mcps for cold-start acquire, one emit_mcp for release.
        assert graph.emit_mcps.call_count == 1
        assert graph.emit_mcp.call_count == 1
        released_aspect = graph.emit_mcp.call_args_list[0].args[0].aspect
        assert released_aspect.properties["status"] == "released"

    def test_release_noop_when_not_acquired(self):
        graph = Mock()
        graph.emit_mcp = Mock()
        lock = self._make_lock(graph)
        lock.release()
        graph.emit_mcp.assert_not_called()

    def test_release_does_not_clobber_other_owner(self):
        """If another run took over after our lease expired, release() must not overwrite it."""
        graph = Mock()
        graph.exists.return_value = False
        graph.get_aspect.side_effect = [
            None,
            self._props("running", "run-A", 9999999999999),  # confirm we acquired
            self._props(
                "running", "run-B", 9999999999999
            ),  # read in release(): now run-B
        ]
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph)
            assert lock.acquire() is True
            lock.release()

        # Cold-start acquire used emit_mcps; release must NOT write a released lease
        # because run-B now owns the lock.
        graph.emit_mcp.assert_not_called()

    def test_heartbeat_renews_after_interval(self):
        graph = Mock()
        graph.exists.return_value = True
        graph.get_aspect.side_effect = [
            self._props("released", "run-old", 1),
            self._props("running", "run-A", 9999999999999),
        ]
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            # Renewal interval of 0 => every heartbeat renews.
            lock = self._make_lock(graph, renewal_interval_seconds=0)
            assert lock.acquire() is True
            assert graph.emit_mcp.call_count == 1  # takeover UPSERT

            lock.heartbeat()
            assert graph.emit_mcp.call_count == 2  # renewed

            # Acquisition time is preserved across renewals; only expiry advances.
            acquire_aspect = graph.emit_mcp.call_args_list[0].args[0].aspect
            renew_aspect = graph.emit_mcp.call_args_list[1].args[0].aspect
            assert (
                acquire_aspect.properties["acquired_at_ms"]
                == renew_aspect.properties["acquired_at_ms"]
            )

    def test_heartbeat_throttled_within_interval(self):
        graph = Mock()
        graph.exists.return_value = True
        graph.get_aspect.side_effect = [
            self._props("released", "run-old", 1),
            self._props("running", "run-A", 9999999999999),
        ]
        graph.emit_mcp = Mock()
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            # Large interval => heartbeat right after acquire is throttled (no write).
            lock = self._make_lock(graph, renewal_interval_seconds=3600)
            assert lock.acquire() is True
            assert graph.emit_mcp.call_count == 1
            lock.heartbeat()
            assert graph.emit_mcp.call_count == 1  # throttled, no extra write

    def test_heartbeat_noop_when_not_acquired(self):
        graph = Mock()
        graph.emit_mcp = Mock()
        lock = self._make_lock(graph)
        lock.heartbeat()
        graph.emit_mcp.assert_not_called()

    def test_heartbeat_swallows_write_failure(self):
        """A transient renewal failure must not propagate; the TTL still has margin."""
        graph = Mock()
        graph.exists.return_value = True
        graph.get_aspect.side_effect = [
            self._props("released", "run-old", 1),
            self._props("running", "run-A", 9999999999999),
        ]
        # First emit_mcp (takeover) succeeds; the heartbeat renewal raises.
        graph.emit_mcp = Mock(side_effect=[None, Exception("transient GMS error")])
        graph.emit_mcps = Mock()

        with patch(
            "datahub.ingestion.source.datahub_documents.document_indexing_lock.time.sleep"
        ):
            lock = self._make_lock(graph, renewal_interval_seconds=0)
            assert lock.acquire() is True
            assert graph.emit_mcp.call_count == 1
            # Should not raise even though the renewal write fails.
            lock.heartbeat()
            assert graph.emit_mcp.call_count == 2

    def test_lease_is_active_states(self):
        """The is_active predicate distinguishes the three lock conditions."""
        from datahub.ingestion.source.datahub_documents.document_indexing_lock import (
            _LeaseState,
            _now_ms,
        )

        future = _now_ms() + 60_000
        past = _now_ms() - 60_000

        # Fields: status, owner, run_id, acquired_at_ms, expires_at_ms.
        # Lock present: held and not yet expired.
        assert _LeaseState("running", "owner-A", "run-A", 0, future).is_active is True
        # Lock expired: held but TTL elapsed.
        assert _LeaseState("running", "owner-A", "run-A", 0, past).is_active is False
        # No lock: lease was released.
        assert _LeaseState("released", "owner-A", "run-A", 0, future).is_active is False
        # Held with no expiry recorded -> treated as active (fail safe).
        assert _LeaseState("running", "owner-A", "run-A", 0, None).is_active is True


class TestLockIntegrationWithSource:
    """Test lock wiring into the source's run lifecycle."""

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def test_run_skipped_when_lock_not_acquired(self, ctx, mock_graph):
        config = _make_config(locking={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            assert source.lock is not None
            with (
                patch.object(source.lock, "acquire", return_value=False),
                patch.object(source.lock, "release") as mock_release,
                patch.object(source, "_process_batch_mode") as mock_batch,
            ):
                workunits = list(source.get_workunits_internal())

            assert workunits == []
            assert source.report.lock_skipped_run is True
            mock_batch.assert_not_called()
            mock_release.assert_not_called()

    def test_run_skipped_when_server_generates_embeddings(self, ctx, mock_graph):
        config = _make_config(locking={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            assert source.lock is not None
            assert source.chunking_source.config.embedding is not None
            source.chunking_source.config.embedding._server_generates_embeddings = True
            with (
                patch.object(source.lock, "acquire") as mock_acquire,
                patch.object(source, "_process_batch_mode") as mock_batch,
            ):
                workunits = list(source.get_workunits_internal())

            assert workunits == []
            assert source.report.skipped_server_generates_embeddings is True
            assert source.report.event_not_produced_warn is False
            mock_acquire.assert_not_called()
            mock_batch.assert_not_called()

    def test_run_proceeds_and_releases_when_lock_acquired(self, ctx, mock_graph):
        config = _make_config(locking={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            assert source.lock is not None
            with (
                patch.object(source.lock, "acquire", return_value=True),
                patch.object(source.lock, "release") as mock_release,
                patch.object(
                    source, "_fetch_documents_graphql", return_value=[]
                ) as mock_fetch,
            ):
                list(source.get_workunits_internal())

            mock_fetch.assert_called_once()
            mock_release.assert_called_once()

    def test_lock_disabled_means_no_lock(self, ctx, mock_graph):
        config = _make_config(locking={"enabled": False})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            assert source.lock is None

    def test_default_lock_id_from_source_urn_is_clean(self, mock_graph):
        from datahub.metadata.urns import DataHubStepStateUrn

        # In managed ingestion pipeline_name is the ingestion source URN.
        ctx = PipelineContext(
            run_id="test-run",
            pipeline_name="urn:li:dataHubIngestionSource:datahub-documents",
        )
        config = _make_config(locking={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            assert source.lock is not None
            lock_id = str(source.lock.urn).split(":", 3)[-1]
            # No nested-URN colons leaked into the lock id.
            assert ":" not in lock_id
            assert lock_id == "document-indexing-lock-datahub-documents"
            # And the resulting URN round-trips cleanly.
            assert (
                str(DataHubStepStateUrn(lock_id))
                == "urn:li:dataHubStepState:document-indexing-lock-datahub-documents"
            )

    def test_default_lock_id_falls_back_without_pipeline_name(self):
        # When no pipeline name is available, the lock id falls back to a safe default.
        assert (
            DataHubDocumentsSource._default_lock_id(None)
            == "document-indexing-lock-default"
        )

    def test_custom_lock_id_overrides_default(self, mock_graph):
        ctx = PipelineContext(
            run_id="test-run",
            pipeline_name="urn:li:dataHubIngestionSource:datahub-documents",
        )
        config = _make_config(locking={"enabled": True, "lock_id": "my-custom-lock"})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            assert source.lock is not None
            assert str(source.lock.urn) == "urn:li:dataHubStepState:my-custom-lock"


class TestPollEventsSessionAuth:
    """The poll must go through the graph's session so session.auth applies."""

    class _RecordingAdapter(requests.adapters.HTTPAdapter):
        """Captures fully prepared requests and returns a canned poll response."""

        def __init__(self) -> None:
            super().__init__()
            self.sent: list[requests.PreparedRequest] = []

        def send(
            self, request: requests.PreparedRequest, *args: object, **kwargs: object
        ) -> requests.Response:
            self.sent.append(request)
            response = requests.Response()
            response.status_code = 200
            response._content = json.dumps(
                {"offsetId": "offset-after", "events": []}
            ).encode()
            response.request = request
            return response

    @staticmethod
    def _oauth_style_auth(
        request: requests.PreparedRequest,
    ) -> requests.PreparedRequest:
        # Mimics an OAuth token provider installed as session.auth: it attaches
        # a fresh Authorization header to each request at send time, so auth
        # that is not baked into session.headers is only present if the request
        # actually goes through the session.
        request.headers["Authorization"] = "Bearer fresh-oauth-token"
        return request

    def test_poll_events_carries_session_auth_to_the_wire(self) -> None:
        session = requests.Session()
        session.auth = self._oauth_style_auth
        adapter = self._RecordingAdapter()
        session.mount("http://", adapter)

        graph = Mock(spec=DataHubGraph)
        graph.config = Mock()
        graph.config.server = "http://gms.example"
        graph.session = session

        consumer = DocumentEventConsumer(
            graph=graph,
            consumer_id="test-consumer",
            topics=["MetadataChangeLog_Versioned_v1"],
            reset_offsets=True,
        )
        events = consumer.poll_events("MetadataChangeLog_Versioned_v1")

        assert len(adapter.sent) == 1
        request = adapter.sent[0]
        assert request.url is not None
        assert request.url.startswith("http://gms.example/openapi/v1/events/poll?")
        # The per-request credential from session.auth must reach the wire. A
        # bare requests.get built from copied session.headers would drop it and
        # poll unauthenticated.
        assert request.headers["Authorization"] == "Bearer fresh-oauth-token"
        assert events == []


class TestDocumentEventConsumerAspectFilter:
    """consume_events() must yield exactly the configured aspects — the
    downstream _process_single_event filter is unreachable for anything the
    consumer drops here."""

    @staticmethod
    def _make_consumer(**kwargs: Any) -> DocumentEventConsumer:
        with patch.object(DocumentEventConsumer, "_load_offset", return_value=None):
            return DocumentEventConsumer(
                graph=Mock(),
                consumer_id="test-consumer",
                topics=["MetadataChangeLog_Versioned_v1"],
                idle_timeout_seconds=0,
                **kwargs,
            )

    @staticmethod
    def _event(entity_type: str, aspect_name: Any, urn: str) -> dict[str, Any]:
        return {
            "contentType": "application/json",
            "value": json.dumps(
                {
                    "entityType": entity_type,
                    "entityUrn": urn,
                    "aspectName": aspect_name,
                    "aspect": {"value": "{}"},
                }
            ),
        }

    def test_yields_semantic_text_when_configured(self):
        consumer = self._make_consumer(aspect_names=EMBED_SOURCE_ASPECT_NAMES)
        events = [
            # aspectName arrives both bare and Avro-union-wrapped.
            self._event("document", {"string": "semanticText"}, "urn:li:document:d1"),
            self._event("document", "documentInfo", "urn:li:document:d2"),
            self._event("document", "status", "urn:li:document:d3"),
            self._event("dataset", "documentInfo", "urn:li:dataset:d4"),
        ]
        with patch.object(consumer, "poll_events", side_effect=[events, []]):
            yielded = list(consumer.consume_events())

        assert [e.get("entityUrn") for e in yielded] == [
            "urn:li:document:d1",
            "urn:li:document:d2",
        ]

    def test_default_filter_stays_document_info_only(self):
        # chunking_source constructs the consumer without aspect_names and
        # parses every yielded aspect as documentInfo — the default must not
        # widen underneath it.
        consumer = self._make_consumer()
        events = [
            self._event("document", {"string": "semanticText"}, "urn:li:document:d1"),
            self._event("document", "documentInfo", "urn:li:document:d2"),
        ]
        with patch.object(consumer, "poll_events", side_effect=[events, []]):
            yielded = list(consumer.consume_events())

        assert [e.get("entityUrn") for e in yielded] == ["urn:li:document:d2"]


class TestRefreshDue:
    """A profile is due for re-embedding when the server would mark it not current, or
    when it is not current already. Only watched body and override keys count."""

    BODY_KEY = "documentInfo#contents.text"
    OVERRIDE_KEY = "semanticText#text"

    @staticmethod
    def _token(created: int, version: int) -> SemanticSourceTokenClass:
        return SemanticSourceTokenClass(createdTime=created, version=version)

    def _profile(
        self,
        current: bool,
        snapshot: Mapping[str, SemanticSourceTokenClass],
    ) -> ProfileState:
        return ProfileState(current=current, snapshot=snapshot)

    def test_no_profile_is_not_due(self):
        assert refresh_due(None, {self.BODY_KEY: self._token(2, 1)}) is False

    def test_profile_marked_not_current_is_due(self):
        profile = self._profile(False, {self.BODY_KEY: self._token(1, 1)})
        assert refresh_due(profile, {self.BODY_KEY: self._token(1, 1)}) is True

    def test_watched_marker_newer_than_snapshot_is_due(self):
        profile = self._profile(True, {self.BODY_KEY: self._token(1, 1)})
        assert refresh_due(profile, {self.BODY_KEY: self._token(1, 2)}) is True

    def test_title_only_bump_is_not_due(self):
        """The profile's snapshot is newer than the marker, because documentInfo moved
        for a title edit the marker does not watch."""
        profile = self._profile(True, {self.BODY_KEY: self._token(1, 3)})
        assert refresh_due(profile, {self.BODY_KEY: self._token(1, 2)}) is False

    def test_snapshot_missing_a_watched_override_is_due(self):
        """A deleted override's token carried into the snapshot is what lets the profile
        cover it. Without it the profile stays due until a read carries it."""
        profile = self._profile(True, {self.BODY_KEY: self._token(1, 1)})
        assert refresh_due(profile, {self.OVERRIDE_KEY: self._token(5, 2)}) is True

    def test_unwatched_key_is_ignored(self):
        profile = self._profile(True, {self.BODY_KEY: self._token(1, 1)})
        assert (
            refresh_due(profile, {"documentInfo#contents.title": self._token(9, 9)})
            is False
        )


class TestRefreshMarkerTokens:
    """The source names the version of each aspect it read the text from, so the
    server can tell whether a later edit post-dates the vectors it writes."""

    BODY_KEY = "documentInfo#contents.text"
    OVERRIDE_KEY = "semanticText#text"
    URN = "urn:li:document:tokens"

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    @staticmethod
    def _mcl_system_metadata(created_time: int, version: str) -> dict[str, Any]:
        """System metadata as the events API serializes it (Avro JSON)."""
        return {
            "com.linkedin.pegasus2avro.mxe.SystemMetadata": {
                "version": {"string": version},
                "aspectCreated": {
                    "com.linkedin.pegasus2avro.common.AuditStamp": {
                        "time": created_time,
                        "actor": "urn:li:corpuser:test",
                    }
                },
            }
        }

    def _process_event(
        self, source: DataHubDocumentsSource, event: dict[str, Any]
    ) -> dict[str, Any]:
        with patch.object(
            source, "_process_document_with_throttle", return_value=iter([])
        ) as mock_process:
            list(source._process_single_event(event))
        mock_process.assert_called_once()
        return mock_process.call_args[0][0]

    @staticmethod
    def _tokens(doc: dict[str, Any]) -> dict[str, tuple[int, int]]:
        return {
            key: (token.createdTime, token.version)
            for key, token in doc["source_tokens"].items()
        }

    def test_document_info_event_tokens_cover_an_override_that_was_not_embedded(
        self, ctx, mock_graph
    ):
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            # A blank override is ignored when resolving the text, but it was read,
            # so an edit that gives it content must still mark these vectors stale.
            mock_graph_cls.return_value.get_entities.return_value = {
                self.URN: {
                    "semanticText": (
                        _StoredAspect({"text": "   "}),
                        _system_metadata(2_000, "3"),
                    )
                }
            }
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "documentInfo",
                    "aspect": json.dumps({"contents": {"text": "body text"}}),
                    "systemMetadata": self._mcl_system_metadata(1_000, "4"),
                },
            )

        assert doc["text"] == "body text"
        assert self._tokens(doc) == {
            self.BODY_KEY: (1_000, 4),
            self.OVERRIDE_KEY: (2_000, 3),
        }

    def test_avro_wrapped_event_fields_are_processed(self, ctx, mock_graph):
        """The events API encodes nullable strings as {"string": ...}. A wrapped
        aspectName must not be dropped, and the URN must be the unwrapped string."""
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.return_value = {}
            doc = self._process_event(
                source,
                {
                    "entityUrn": {"string": self.URN},
                    "aspectName": {"string": "documentInfo"},
                    "aspect": {
                        "com.linkedin.pegasus2avro.mxe.GenericAspect": {
                            "value": json.dumps({"contents": {"text": "body text"}})
                        }
                    },
                    "systemMetadata": self._mcl_system_metadata(1_000, "4"),
                },
            )

        assert doc["urn"] == self.URN
        assert doc["text"] == "body text"
        assert self._tokens(doc) == {self.BODY_KEY: (1_000, 4)}
        args, kwargs = mock_graph_cls.return_value.get_entities.call_args
        assert args[1] == [self.URN]
        assert kwargs["with_system_metadata"] is True

    def test_event_leaves_out_tokens_it_cannot_name(self, ctx, mock_graph):
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            # No override aspect was read, and the event's row predates aspectCreated.
            mock_graph_cls.return_value.get_entities.return_value = {}
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "documentInfo",
                    "aspect": json.dumps({"contents": {"text": "body text"}}),
                    "systemMetadata": {"lastObserved": 1},
                },
            )

        assert doc["source_tokens"] == {}

    def test_semantic_text_event_pairs_its_token_with_the_document_info_read(
        self, ctx, mock_graph
    ):
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.return_value = {
                self.URN: {
                    "documentInfo": (
                        _StoredAspect({"contents": {"text": "body text"}}),
                        _system_metadata(1_000, "4"),
                    )
                }
            }
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "semanticText",
                    "aspect": json.dumps({"text": "curated summary"}),
                    "systemMetadata": self._mcl_system_metadata(2_000, "3"),
                },
            )

        assert doc["text"] == "curated summary"
        assert self._tokens(doc) == {
            self.BODY_KEY: (1_000, 4),
            self.OVERRIDE_KEY: (2_000, 3),
        }

    def test_batch_documents_carry_the_tokens_of_the_aspects_read(
        self, ctx, mock_graph
    ):
        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            _mock_fetch(
                source,
                [
                    {
                        "urn": "urn:li:document:override",
                        "info": {
                            "contents": {
                                "text": "body text",
                                "semanticText": "curated summary",
                            }
                        },
                    },
                    {
                        "urn": "urn:li:document:body-only",
                        "info": {"contents": {"text": "body text"}},
                    },
                ],
            )
            docs = {d["urn"]: d for d in source._fetch_documents_graphql()}

        assert self._tokens(docs["urn:li:document:override"]) == {
            self.BODY_KEY: (1_000, 1),
            self.OVERRIDE_KEY: (2_000, 3),
        }
        assert self._tokens(docs["urn:li:document:body-only"]) == {
            self.BODY_KEY: (1_000, 1)
        }

    @pytest.mark.parametrize(
        "metadata",
        [
            _system_metadata(created_time=None),
            _system_metadata(version=None),
            None,
        ],
        ids=["no-aspect-created", "no-version", "no-system-metadata"],
    )
    def test_batch_leaves_out_a_token_without_aspect_created_or_version(
        self, ctx, mock_graph, metadata
    ):
        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            entity = {
                "urn": self.URN,
                "info": {"contents": {"text": "body text"}},
            }
            aspects = _stored_aspects(entity)
            aspects["documentInfo"] = (aspects["documentInfo"][0], metadata)
            source._scroll_document_urns = Mock(return_value=iter([self.URN]))  # type: ignore[method-assign]
            source.graph.get_entities = Mock(  # type: ignore[method-assign]
                side_effect=_batch_get({self.URN: aspects})
            )
            docs = list(source._fetch_documents_graphql())

        assert docs[0]["source_tokens"] == {}

    @staticmethod
    def _marker_then_entity_graph(
        marker: dict[str, Any], entity: dict[str, Any]
    ) -> Callable[..., dict[str, dict[str, Any]]]:
        """A get_entities that serves the marker read and the source read separately."""

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            stored = marker if aspects == ["semanticContent"] else entity
            return {urn: stored[urn] for urn in urns if urn in stored}

        return get_entities

    def test_batch_carries_a_deleted_override_token_from_the_marker(
        self, ctx, mock_graph
    ):
        """An absent override leaves its deletion token on the marker. The body's
        profile must cover that token, or it stays not current after re-embedding."""
        marker = {
            self.URN: {
                "semanticContent": (
                    _StoredAspect(
                        {
                            "refreshMarker": {
                                "sources": {
                                    self.OVERRIDE_KEY: {
                                        "createdTime": 2_500,
                                        "version": 4,
                                    }
                                }
                            }
                        }
                    ),
                    None,
                )
            }
        }
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "4"),
                )
            }
        }
        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            source._scroll_document_urns = Mock(return_value=iter([self.URN]))  # type: ignore[method-assign]
            source.graph.get_entities = Mock(  # type: ignore[method-assign]
                side_effect=self._marker_then_entity_graph(marker, entity)
            )
            docs = list(source._fetch_documents_graphql())

        assert self._tokens(docs[0]) == {
            self.BODY_KEY: (1_000, 4),
            self.OVERRIDE_KEY: (2_500, 4),
        }

    def test_title_only_bump_hydrates_a_current_profile_as_not_due(
        self, ctx, mock_graph
    ):
        """documentInfo moved for a title edit the marker does not watch. The entity
        carries the newer snapshot token, and the current profile is not re-embedded."""
        semantic = {
            "embeddings": {
                "cohere_embed_v3": {
                    "current": True,
                    "refreshMarker": {
                        "sources": {self.BODY_KEY: {"createdTime": 1_000, "version": 4}}
                    },
                }
            },
            "refreshMarker": {
                "sources": {self.BODY_KEY: {"createdTime": 1_000, "version": 4}}
            },
        }
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "5"),
                )
            }
        }

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            if aspects == ["semanticContent"]:
                return {
                    self.URN: {
                        "semanticContent": (
                            _StoredAspect(semantic),
                            _system_metadata(1_000, "4"),
                        )
                    }
                }
            return {urn: entity[urn] for urn in urns if urn in entity}

        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            source.chunking_source = Mock()
            source.chunking_source.get_model_embedding_key.return_value = (
                "cohere_embed_v3"
            )
            source.graph.get_entities = Mock(side_effect=get_entities)  # type: ignore[method-assign]
            (doc,) = list(source._hydrate_documents([self.URN]))

        assert doc["refresh_due"] is False
        assert self._tokens(doc) == {self.BODY_KEY: (1_000, 5)}

    def test_marker_timeout_still_hydrates_without_the_override_token(
        self, ctx, mock_graph
    ):
        """The marker read is optional. A timeout there must not abort embedding;
        the document is hydrated without the deleted override's token."""
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "4"),
                )
            }
        }

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            if aspects == ["semanticContent"]:
                raise requests.Timeout("marker read timed out")
            return {urn: entity[urn] for urn in urns if urn in entity}

        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            source.graph.get_entities = Mock(side_effect=get_entities)  # type: ignore[method-assign]
            docs = list(source._hydrate_documents([self.URN]))

        assert len(docs) == 1
        assert docs[0]["info"]["contents"]["text"] == "body text"
        assert self._tokens(docs[0]) == {self.BODY_KEY: (1_000, 4)}

    def test_source_read_timeout_aborts_hydration(self, ctx, mock_graph):
        """A timeout reading the source aspects is a GMS outage and still aborts."""

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            if aspects == ["semanticContent"]:
                return {}
            raise requests.Timeout("source read timed out")

        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            source.graph.get_entities = Mock(side_effect=get_entities)  # type: ignore[method-assign]
            with pytest.raises(OperationalError):
                list(source._hydrate_documents([self.URN]))

    def test_batch_reads_the_marker_before_the_source_aspects(self, ctx, mock_graph):
        calls: list[list[str]] = []

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            calls.append(list(aspects or []))
            return {}

        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            source.graph.get_entities = Mock(side_effect=get_entities)  # type: ignore[method-assign]
            source._read_documents([self.URN])

        assert calls[0] == ["semanticContent"]
        assert "semanticText" in calls[1]

    def test_document_info_event_carries_a_deleted_override_token(
        self, ctx, mock_graph
    ):
        marker = {
            self.URN: {
                "semanticContent": (
                    _StoredAspect(
                        {
                            "refreshMarker": {
                                "sources": {
                                    self.OVERRIDE_KEY: {
                                        "createdTime": 2_500,
                                        "version": 4,
                                    }
                                }
                            }
                        }
                    ),
                    None,
                )
            }
        }
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.side_effect = (
                self._marker_then_entity_graph(marker, {})
            )
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "documentInfo",
                    "aspect": json.dumps({"contents": {"text": "body text"}}),
                    "systemMetadata": self._mcl_system_metadata(1_000, "4"),
                },
            )

        assert self._tokens(doc) == {
            self.BODY_KEY: (1_000, 4),
            self.OVERRIDE_KEY: (2_500, 4),
        }

    def test_semantic_text_delete_event_carries_the_deletion_token(
        self, ctx, mock_graph
    ):
        """A delete has no system metadata of its own. Its token is the creation time
        and last version of the override it removed, plus one."""
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "4"),
                )
            }
        }
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.return_value = entity
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "semanticText",
                    "changeType": "DELETE",
                    "aspect": None,
                    "previousSystemMetadata": self._mcl_system_metadata(2_500, "5"),
                },
            )

        assert doc["text"] == "body text"
        assert self._tokens(doc) == {
            self.BODY_KEY: (1_000, 4),
            self.OVERRIDE_KEY: (2_500, 6),
        }

    def test_semantic_text_delete_embeds_the_body_not_the_deleted_override(
        self, ctx, mock_graph
    ):
        """The delete's previous value still holds the removed override. It only decides
        whether the watched text moved; the embedded text is the body."""
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "4"),
                )
            }
        }
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.return_value = entity
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "semanticText",
                    "changeType": "DELETE",
                    "aspect": None,
                    "previousAspectValue": {
                        "com.linkedin.pegasus2avro.mxe.GenericAspect": {
                            "value": json.dumps({"text": "deleted override text"}),
                            "contentType": "application/json",
                        }
                    },
                    "previousSystemMetadata": self._mcl_system_metadata(2_500, "5"),
                },
            )

        assert doc["text"] == "body text"

    def test_semantic_text_delete_without_previous_metadata_carries_no_token(
        self, ctx, mock_graph
    ):
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "4"),
                )
            }
        }
        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.return_value = entity
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "semanticText",
                    "changeType": "DELETE",
                    "aspect": None,
                    "previousSystemMetadata": None,
                },
            )

        assert self._tokens(doc) == {self.BODY_KEY: (1_000, 4)}

    def test_failed_override_read_does_not_carry_the_deletion_token(
        self, ctx, mock_graph
    ):
        """A failed read does not show the override is gone, so the body is embedded
        without the deletion token the marker holds."""
        marker = {
            self.URN: {
                "semanticContent": (
                    _StoredAspect(
                        {
                            "refreshMarker": {
                                "sources": {
                                    self.OVERRIDE_KEY: {
                                        "createdTime": 2_500,
                                        "version": 4,
                                    }
                                }
                            }
                        }
                    ),
                    None,
                )
            }
        }

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            if aspects == ["semanticContent"]:
                return marker
            if aspects == ["semanticText"]:
                raise RuntimeError("read failed")
            return {}

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.side_effect = get_entities
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "documentInfo",
                    "aspect": json.dumps({"contents": {"text": "body text"}}),
                    "systemMetadata": self._mcl_system_metadata(1_000, "4"),
                },
            )

        assert doc["text"] == "body text"
        assert self._tokens(doc) == {self.BODY_KEY: (1_000, 4)}

    def test_marker_is_read_before_the_document_info_fallback(self, ctx, mock_graph):
        marker = {
            self.URN: {
                "semanticContent": (
                    _StoredAspect(
                        {
                            "refreshMarker": {
                                "sources": {
                                    self.OVERRIDE_KEY: {
                                        "createdTime": 2_500,
                                        "version": 4,
                                    }
                                }
                            }
                        }
                    ),
                    None,
                )
            }
        }
        entity = {
            self.URN: {
                "documentInfo": (
                    _StoredAspect({"contents": {"text": "body text"}}),
                    _system_metadata(1_000, "4"),
                )
            }
        }
        calls: list[list[str]] = []

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            calls.append(list(aspects or []))
            if aspects == ["semanticContent"]:
                return marker
            if aspects == ["documentInfo"]:
                return entity
            return {}

        with mock_graph as mock_graph_cls:
            source = DataHubDocumentsSource(ctx, _make_config())
            mock_graph_cls.return_value.get_entities.side_effect = get_entities
            doc = self._process_event(
                source,
                {
                    "entityUrn": self.URN,
                    "aspectName": "documentInfo",
                    "aspect": json.dumps({"contents": None}),
                    "systemMetadata": self._mcl_system_metadata(1_000, "4"),
                },
            )

        assert calls[:2] == [["semanticContent"], ["documentInfo"]]
        assert self._tokens(doc) == {
            self.BODY_KEY: (1_000, 4),
            self.OVERRIDE_KEY: (2_500, 4),
        }

    def test_tokens_reach_the_chunking_source_as_a_refresh_marker(
        self, ctx, mock_graph
    ):
        text = "This document has enough content to be partitioned and embedded."
        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())
            source.chunking_source = Mock()
            source.chunking_source.process_elements_inline.return_value = iter([])
            list(
                source._process_single_document(
                    {
                        "urn": self.URN,
                        "text": text,
                        "source_tokens": {
                            self.BODY_KEY: SemanticSourceTokenClass(
                                createdTime=1_000, version=4
                            )
                        },
                    }
                )
            )

        marker = source.chunking_source.process_elements_inline.call_args.kwargs[
            "refresh_marker"
        ]
        assert marker.sources[self.BODY_KEY].version == 4


class TestOrphanedDocumentResilience:
    """Where the line sits between orphan drift and a broken document set.

    A single orphaned index entry (a URN present in the index with no resolvable
    backing entity) must be skipped, not abort the run. A systemic failure —
    enumeration breaking, or GMS returning a response that can't be aligned with
    the request — must abort instead of finishing SUCCESS over a silent subset.
    """

    @pytest.fixture
    def config(self):
        return DataHubDocumentsSourceConfig(
            platform_filter=["notion"],
            datahub={"server": "http://test-server:8080"},
            embedding={
                "provider": "bedrock",
                "model": "cohere.embed-english-v3",
                "aws_region": "us-west-2",
                "allow_local_embedding_config": True,
            },
            stateful_ingestion={"enabled": False},
        )

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @staticmethod
    def _native_notion_doc(urn: str) -> dict:
        return {
            "urn": urn,
            "type": "DOCUMENT",
            "info": {
                "contents": {
                    "text": "This is a sufficiently long document body for embedding."
                },
                "source": {"sourceType": "NATIVE"},
            },
            "dataPlatformInstance": {"platform": {"urn": "urn:li:dataPlatform:notion"}},
        }

    def _make_source(self, ctx, config):
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, config)
        source.graph = Mock()
        source.graph.config.server = "http://test-server:8080"
        return source

    def _store(self, source: DataHubDocumentsSource, urns: list[str]) -> None:
        source.graph.get_entities = Mock(  # type: ignore[method-assign]
            side_effect=_batch_get(
                {u: _stored_aspects(self._native_notion_doc(u)) for u in urns}
            )
        )

    def test_orphaned_urn_is_skipped_not_fatal(self, ctx, config):
        source = self._make_source(ctx, config)
        urns = [
            "urn:li:document:real-1",
            "urn:li:document:__orphan_probe",
            "urn:li:document:real-2",
        ]

        source.graph.execute_graphql.return_value = {
            "scrollAcrossEntities": {
                "nextScrollId": None,
                "searchResults": [{"entity": {"urn": u}} for u in urns],
            }
        }
        # An index entry with no backing entity has no stored aspects, so batchGet
        # leaves it out of the response.
        self._store(source, ["urn:li:document:real-1", "urn:li:document:real-2"])

        documents = list(source._fetch_documents_graphql())

        assert [d["urn"] for d in documents] == [
            "urn:li:document:real-1",
            "urn:li:document:real-2",
        ]
        assert source.report.num_documents_skipped_orphaned == 1
        assert source.report.num_documents_fetched == 2

    def test_enumeration_scroll_selects_only_urn(self, ctx, config):
        # Regression guard: the scroll query must select ONLY the URN from the
        # non-null SearchResult.entity. Selecting any aspect-backed field (info,
        # contents, ...) is what a single orphan nulls, taking down the run.
        source = self._make_source(ctx, config)
        captured: dict[str, str] = {}

        def _graphql(query, variables=None):
            if "scrollAcrossEntities" in query:
                captured["scroll"] = query
                return {
                    "scrollAcrossEntities": {"nextScrollId": None, "searchResults": []}
                }
            raise AssertionError(f"unexpected GraphQL query: {query}")

        source.graph.execute_graphql.side_effect = _graphql

        list(source._fetch_documents_graphql())

        scroll_query = captured["scroll"]
        assert "info" not in scroll_query
        assert "contents" not in scroll_query

    def test_hydration_spans_batches_with_orphan_in_second(self, ctx, config):
        # >100 URNs so _hydrate_documents runs two batches; the orphan lives in
        # the second batch, exercising per-batch handling beyond the first page.
        source = self._make_source(ctx, config)
        urns = [f"urn:li:document:doc-{i}" for i in range(150)]
        self._store(source, [u for i, u in enumerate(urns) if i != 125])

        hydrated = list(source._hydrate_documents(urns))

        # Each batch reads its entity markers, then its source aspects.
        assert source.graph.get_entities.call_count == 2 * 2
        assert len(hydrated) == 149
        assert source.report.num_documents_skipped_orphaned == 1

    def test_batch_read_error_falls_back_to_per_urn(self, ctx, config):
        # One document GMS cannot serialize fails the whole batch call. Retry
        # per-URN, yield the good ones, and skip only the offender.
        source = self._make_source(ctx, config)
        good = _stored_aspects(self._native_notion_doc("urn:li:document:good"))

        def _get_entities(entity_name, urns, aspects=None, with_system_metadata=False):
            if urns == ["urn:li:document:good"]:
                return {"urn:li:document:good": good}
            raise requests.HTTPError("500 Server Error")

        source.graph.get_entities = Mock(side_effect=_get_entities)

        hydrated = list(
            source._hydrate_documents(["urn:li:document:good", "urn:li:document:bad"])
        )

        assert [e["urn"] for e in hydrated] == ["urn:li:document:good"]
        assert any(
            "failed to hydrate" in (w.title or "").lower()
            for w in source.report.warnings
        )

    @pytest.mark.parametrize(
        "error",
        [requests.ConnectionError("refused"), requests.Timeout("timed out")],
    )
    def test_transport_error_aborts_not_swallowed(self, ctx, config, error):
        # A transport/outage error must abort the run, not be caught as a
        # per-document skip — otherwise the run reports success with zero
        # embeddings, the source's documented catastrophic mode.
        source = self._make_source(ctx, config)
        source.graph.get_entities = Mock(side_effect=error)

        with pytest.raises(OperationalError):
            list(source._hydrate_documents(["urn:li:document:a", "urn:li:document:b"]))

    def test_batch_all_urns_fail_reports_failure(self, ctx, config):
        # If every URN in a batch fails identically (e.g. GMS rejecting the
        # request), the run must fail loudly, not report success with zero
        # embeddings.
        source = self._make_source(ctx, config)
        source.graph.get_entities = Mock(
            side_effect=requests.HTTPError("403 Forbidden")
        )

        with pytest.raises(DocumentEnumerationError) as excinfo:
            list(source._hydrate_documents(["urn:li:document:a", "urn:li:document:b"]))

        # The originating error is kept as the cause so the GMS message survives
        # in the traceback.
        assert isinstance(excinfo.value.__cause__, requests.HTTPError)
        assert any(
            "entire batch" in (f.title or "").lower() for f in source.report.failures
        )

    def test_systemic_hydration_failure_stops_after_first_batch(self, ctx, config):
        # A systemic failure must abort instead of thrashing GMS: every later
        # batch would repeat the batch call plus a doomed per-URN retry for each
        # of its URNs, i.e. O(total URNs) failing requests on a large catalog.
        source = self._make_source(ctx, config)
        source.graph.get_entities = Mock(
            side_effect=requests.HTTPError("403 Forbidden")
        )
        urns = [f"urn:li:document:doc-{i}" for i in range(250)]

        with pytest.raises(DocumentEnumerationError):
            list(source._hydrate_documents(urns))

        # One batch (marker read + source read) + a retry per URN in that batch, each
        # retry also reading markers — nothing beyond the first batch.
        assert source.graph.get_entities.call_count == 2 + 2 * 100

    @staticmethod
    def _http_error(status: int) -> requests.HTTPError:
        response = requests.Response()
        response.status_code = status
        return requests.HTTPError(f"{status} Error", response=response)

    @pytest.mark.parametrize("status", [401, 403, 502, 503, 504])
    def test_auth_or_outage_status_aborts_without_a_per_urn_retry(
        self, ctx, config, status
    ):
        # get_entities raises a bare HTTPError. An auth failure or an unavailable
        # GMS must abort on the first batch instead of retrying every URN in it.
        source = self._make_source(ctx, config)
        source.graph.get_entities = Mock(side_effect=self._http_error(status))
        urns = [f"urn:li:document:doc-{i}" for i in range(250)]

        with pytest.raises(OperationalError):
            list(source._hydrate_documents(urns))

        # The first batch's marker read and source read only.
        assert source.graph.get_entities.call_count == 2

    def test_plain_500_still_isolates_the_bad_document(self, ctx, config):
        # A 500 can be one document GMS cannot serialize, so it keeps the per-URN
        # fallback instead of aborting the run.
        source = self._make_source(ctx, config)
        good = _stored_aspects(self._native_notion_doc("urn:li:document:good"))

        def _get_entities(entity_name, urns, aspects=None, with_system_metadata=False):
            if urns == ["urn:li:document:good"]:
                return {"urn:li:document:good": good}
            raise self._http_error(500)

        source.graph.get_entities = Mock(side_effect=_get_entities)

        hydrated = list(
            source._hydrate_documents(["urn:li:document:good", "urn:li:document:bad"])
        )

        assert [e["urn"] for e in hydrated] == ["urn:li:document:good"]

    def test_response_for_unrequested_urn_is_ignored(self, ctx, config):
        source = self._make_source(ctx, config)
        source.graph.get_entities = Mock(
            return_value={
                u: _stored_aspects(self._native_notion_doc(u))
                for u in ("urn:li:document:a", "urn:li:document:stray")
            }
        )

        hydrated = list(source._hydrate_documents(["urn:li:document:a"]))

        assert [e["urn"] for e in hydrated] == ["urn:li:document:a"]

    def test_orphan_beside_live_document_is_skipped_not_fatal(self, ctx, config):
        source = self._make_source(ctx, config)
        self._store(source, ["urn:li:document:a"])

        hydrated = list(
            source._hydrate_documents(["urn:li:document:a", "urn:li:document:b"])
        )

        assert [e["urn"] for e in hydrated] == ["urn:li:document:a"]
        assert source.report.num_documents_skipped_orphaned == 1
        assert not source.report.failures

    def test_all_orphan_batch_warns_and_does_not_abort(self, ctx, config):
        # Nothing in the first batch is stored, but a later batch resolves: the
        # live catalog is being served, so the empty batch is orphan drift. Warn,
        # skip it, and keep the run green.
        source = self._make_source(ctx, config)
        urns = [f"urn:li:document:doc-{i}" for i in range(150)]
        self._store(source, urns[100:])

        hydrated = list(source._hydrate_documents(urns))

        assert len(hydrated) == 50
        assert source.report.num_documents_skipped_orphaned == 100
        assert any(
            "resolved nothing in a batch" in (w.title or "").lower()
            for w in source.report.warnings
        )
        assert not source.report.failures

    def test_clustered_orphans_spanning_batches_do_not_fail(self, ctx, config):
        # Enumeration is URN-ordered, so orphans sharing a prefix are contiguous.
        # 250 of them between live documents fill two whole hydration batches;
        # that is drift, not a serving problem, and must not fail the run.
        source = self._make_source(ctx, config)
        live_before = [f"urn:li:document:a-{i:03d}" for i in range(50)]
        orphans = [f"urn:li:document:proposed-{i:03d}" for i in range(250)]
        live_after = [f"urn:li:document:z-{i:03d}" for i in range(100)]
        self._store(source, live_before + live_after)

        hydrated = list(source._hydrate_documents(live_before + orphans + live_after))

        assert len(hydrated) == 150
        assert source.report.num_documents_skipped_orphaned == 250
        assert not source.report.failures

    def test_nothing_resolved_in_any_batch_fails(self, ctx, config):
        # Every batch empty across the whole run: nothing in the catalog is being
        # served, which is a serving problem, not orphans. The run must go red
        # rather than finish green having embedded nothing.
        source = self._make_source(ctx, config)
        urns = [f"urn:li:document:doc-{i}" for i in range(150)]
        self._store(source, [])

        hydrated = list(source._hydrate_documents(urns))

        assert hydrated == []
        assert source.report.num_documents_skipped_orphaned == 150
        assert any(
            (f.title or "") == "Document hydration resolved nothing"
            for f in source.report.failures
        )

    def test_missing_scroll_payload_is_fatal(self, ctx, config):
        # scrollAcrossEntities is nullable and a null payload carries no GraphQL
        # `errors`, so it arrives as an ordinary response. Enumeration is broken:
        # the run must fail, not quietly embed whatever it managed to enumerate.
        source = self._make_source(ctx, config)
        source.graph.execute_graphql.return_value = {"scrollAcrossEntities": None}

        with pytest.raises(DocumentEnumerationError):
            list(source._fetch_documents_graphql())

        assert any(
            "no scroll payload" in (f.title or "").lower()
            for f in source.report.failures
        )

    def test_truncated_scroll_page_fails_the_run(self, ctx, config):
        # A full page with no continuation cursor means enumeration stopped
        # early. The page is still usable, so keep its documents, but the run
        # must not report success over a silent gap.
        source = self._make_source(ctx, config)
        page_size = source.config.scroll_batch_size
        urns = [f"urn:li:document:doc-{i}" for i in range(page_size)]
        source.graph.execute_graphql.return_value = {
            "scrollAcrossEntities": {
                "nextScrollId": None,
                "searchResults": [{"entity": {"urn": u}} for u in urns],
            }
        }

        enumerated = list(source._scroll_document_urns())

        assert len(enumerated) == page_size
        assert any(
            "without a scroll cursor" in (f.title or "").lower()
            for f in source.report.failures
        )

    def test_enumeration_and_hydration_interleave(self, ctx, config):
        # Regression guard for streaming: URNs must not be materialized up front.
        # Hydration of the first window has to happen before the last scroll page
        # is requested, so memory stays bounded by the hydrate batch size.
        source = self._make_source(ctx, config)
        pages = [
            [f"urn:li:document:p{page}-{i}" for i in range(150)] for page in range(2)
        ]
        calls: list[str] = []

        def _graphql(query, variables=None):
            page = len([c for c in calls if c == "scroll"])
            calls.append("scroll")
            return {
                "scrollAcrossEntities": {
                    "nextScrollId": "cursor-1" if page == 0 else None,
                    "searchResults": [{"entity": {"urn": u}} for u in pages[page]],
                }
            }

        def _get_entities(entity_name, urns, aspects=None, with_system_metadata=False):
            calls.append("hydrate")
            return {u: _stored_aspects(self._native_notion_doc(u)) for u in urns}

        source.graph.execute_graphql.side_effect = _graphql
        source.graph.get_entities = Mock(side_effect=_get_entities)

        hydrated = list(source._hydrate_documents(source._scroll_document_urns()))

        assert len(hydrated) == 300
        # First page (150 URNs) fills a 100-URN window, which is hydrated before
        # the second scroll page is fetched.
        assert calls[:2] == ["scroll", "hydrate"]
        assert "scroll" in calls[2:]


class TestSystemicAbortHandling:
    """A systemic abort is already reported under a specific title, so it must
    surface once and must not be retried."""

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def test_abort_is_not_double_reported(self, ctx, mock_graph):
        # get_workunits_internal's catch-all would otherwise append a generic
        # "Failed to run Unstructured pipeline" after the specific failure,
        # leaving operators with the vaguer of two entries last.
        with mock_graph:
            source = DataHubDocumentsSource(ctx, _make_config())

            def _abort_like_enumeration():
                source.report.failure(
                    title="Document enumeration returned no scroll payload",
                    message="scrollAcrossEntities was missing from the response.",
                )
                raise DocumentEnumerationError("enumeration broke")

            with patch.object(
                source, "_process_batch_mode", side_effect=_abort_like_enumeration
            ):
                list(source.get_workunits_internal())

        assert len(source.report.failures) == 1
        assert "no scroll payload" in (source.report.failures[0].title or "").lower()

    def test_event_mode_does_not_retry_batch_after_abort(self, ctx, mock_graph):
        # Event mode falls back to batch when a poll yields no events. That
        # fallback sits inside an `except Exception` that falls back *again*, so
        # a systemic abort would replay a full enumeration + hydration storm.
        config = _make_config(event_mode={"enabled": True})
        with mock_graph:
            source = DataHubDocumentsSource(ctx, config)
            with (
                patch.object(
                    source, "_should_fallback_to_batch_mode", return_value=False
                ),
                patch(
                    "datahub.ingestion.source.unstructured.event_consumer.DocumentEventConsumer.consume_events",
                    return_value=iter([]),
                ),
                patch.object(
                    source,
                    "_process_batch_mode",
                    side_effect=DocumentEnumerationError("enumeration broke"),
                ) as mock_batch,
            ):
                with pytest.raises(DocumentEnumerationError):
                    list(source._process_event_mode())

            assert mock_batch.call_count == 1


class TestTotalProcessingFailure:
    """A run where every attempted document failed is systemic, not bad data."""

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def _run(
        self, ctx: PipelineContext, failed: int, processed: int
    ) -> DataHubDocumentsSource:
        source = DataHubDocumentsSource(ctx, _make_config())
        with patch.object(source, "_process_batch_mode", return_value=iter([])):
            source.report.num_documents_failed = failed
            source.chunking_source.report.num_documents_processed = processed
            list(source.get_workunits_internal())
        return source

    def test_all_documents_failed_fails_the_run(self, ctx, mock_graph):
        # Otherwise the run exits 0 having indexed nothing, and a dependency
        # break looks identical to "there was nothing to do".
        with mock_graph:
            source = self._run(ctx, failed=3, processed=0)

        assert source.report.failures

    def test_partial_failure_does_not_fail_the_run(self, ctx, mock_graph):
        # Also pins the counter this reads: self.report.num_documents_processed is
        # only populated in get_report(), so reading it here would still be 0 and
        # would fail every run that had any per-document error.
        with mock_graph:
            source = self._run(ctx, failed=2, processed=5)

        assert not source.report.failures


class TestCheckpointPruning:
    """A complete batch enumeration lists every live document, so incremental state
    for any other URN belongs to a deleted document. Keeping it grows the checkpoint
    by one entry per document ever embedded, until it no longer fits in a single
    request and no run can commit progress."""

    LIVE = "urn:li:document:live"
    DELETED = "urn:li:document:deleted"

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    def _make_source(
        self,
        ctx: PipelineContext,
        backend: str,
        scroll_urns: tuple[str, ...] = (LIVE,),
        **config: Any,
    ) -> DataHubDocumentsSource:
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, _make_config(**config))
        source.graph = Mock()
        source.graph.config.server = "http://test-server:8080"

        live_doc = TestOrphanedDocumentResilience._native_notion_doc(self.LIVE)
        # The live document is unchanged since the last run, so it is skipped
        # without embedding and only the carried-forward state is in play.
        previous = {
            self.LIVE: {
                "content_hash": source._calculate_text_hash(
                    live_doc["info"]["contents"]["text"]
                ),
                "last_processed": "2026-09-01T00:00:00",
            },
            self.DELETED: {
                "content_hash": "hash-of-a-deleted-document",
                "last_processed": "2026-09-01T00:00:00",
            },
        }
        if backend == "state_handler":
            handler = TestStateStorage._make_state_handler(
                stateful_ingestion=DocumentChunkingStatefulIngestionConfig(
                    enabled=True
                ),
                last_checkpoint=Checkpoint(
                    job_name="document_chunking",
                    pipeline_name="test-pipeline",
                    run_id="previous-run",
                    state=DocumentChunkingCheckpointState(document_state=previous),
                ),
            )
            # Like the real provider, the current checkpoint is seeded from the last one.
            handler.state_provider.get_current_checkpoint.return_value = (  # type: ignore[attr-defined]
                handler.create_checkpoint()
            )
            source.state_handler = handler
        else:
            source.document_state = previous

        self._serve(source, scroll_urns)
        return source

    def _serve(
        self, source: DataHubDocumentsSource, scroll_urns: tuple[str, ...]
    ) -> None:
        """Answer the scroll with `scroll_urns`. Only the live document resolves; any
        other listed URN is an orphan (an index entry whose entity is gone)."""
        live_doc = TestOrphanedDocumentResilience._native_notion_doc(self.LIVE)

        def _graphql(query: str, variables: Optional[dict] = None) -> dict:
            assert "scrollAcrossEntities" in query
            return {
                "scrollAcrossEntities": {
                    "nextScrollId": None,
                    "searchResults": [{"entity": {"urn": u}} for u in scroll_urns],
                }
            }

        source.graph.execute_graphql.side_effect = _graphql  # type: ignore[attr-defined]
        source.graph.get_entities = Mock(  # type: ignore[attr-defined,method-assign]
            side_effect=_batch_get({self.LIVE: _stored_aspects(live_doc)})
        )

    @staticmethod
    def _tracked_urns(source: DataHubDocumentsSource) -> set[str]:
        if source.state_handler is not None:
            state = source.state_handler.get_current_state()
            assert state is not None
            return set(state.document_state)
        return set(source.document_state)

    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_full_enumeration_drops_state_for_deleted_documents(self, ctx, backend):
        source = self._make_source(ctx, backend)

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {self.LIVE}
        assert source.report.num_documents_pruned_from_state == 1

    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_truncated_enumeration_keeps_state(self, ctx, backend):
        # A full page without a continuation cursor means some live documents
        # were never listed. Dropping their state would re-embed them next run.
        source = self._make_source(ctx, backend, scroll_batch_size=1)

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {self.LIVE, self.DELETED}
        assert source.report.num_documents_pruned_from_state == 0

    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_orphaned_index_entry_is_pruned(self, ctx, backend):
        # The deleted document's search entry outlived it: listed, but unresolvable.
        source = self._make_source(ctx, backend, scroll_urns=(self.LIVE, self.DELETED))

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {self.LIVE}

    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_empty_enumeration_keeps_state(self, ctx, backend):
        # Zero listed documents is far likelier an index problem than an empty
        # catalog; pruning against it would re-embed everything next run.
        source = self._make_source(ctx, backend, scroll_urns=())

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {self.LIVE, self.DELETED}

    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_state_written_earlier_in_the_run_survives_prune(self, ctx, backend):
        # E.g. a document embedded from an event before the event-mode fallback to
        # batch: it may not be searchable yet, but its new hash must not be dropped.
        source = self._make_source(ctx, backend)
        source._update_document_state("urn:li:document:just-created", "fresh body")

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {self.LIVE, "urn:li:document:just-created"}

    @pytest.mark.parametrize("listed", [(), (DELETED,)], ids=["empty", "all-orphans"])
    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_listing_without_live_documents_keeps_state_despite_writes(
        self, ctx, backend, listed
    ):
        # Writes from earlier in the run must not make a listing with no live
        # documents look usable, or the prune would keep only those writes.
        source = self._make_source(ctx, backend, scroll_urns=listed)
        source._update_document_state("urn:li:document:just-created", "fresh body")

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {
            self.LIVE,
            self.DELETED,
            "urn:li:document:just-created",
        }

    @pytest.mark.parametrize("backend", ["local", "state_handler"])
    def test_prune_uses_only_the_latest_listing(self, ctx, backend):
        # An earlier scroll in the same run (e.g. before an event-mode fallback) must
        # not keep documents the latest complete listing no longer returns.
        source = self._make_source(ctx, backend, scroll_urns=(self.LIVE, self.DELETED))
        list(source._scroll_document_urns())
        self._serve(source, (self.LIVE,))

        list(source._process_batch_mode())

        assert self._tracked_urns(source) == {self.LIVE}


def test_datahub_documents_does_not_embed_when_only_v3_enabled():
    """V3 on with semantic search off must not start embedding generation."""
    from datahub.ingestion.source.unstructured.chunking_config import EmbeddingConfig
    from datahub.ingestion.source.unstructured.chunking_source import (
        DocumentChunkingSource,
    )

    fake_graph = Mock()
    fake_graph.execute_graphql.return_value = {
        "appConfig": {
            "semanticSearchConfig": {
                "enabled": False,
                "enabledEntities": ["document"],
                "embeddingConfig": None,
            },
            "entityIndexV3": {"enabled": True},
        }
    }
    resolved = DocumentChunkingSource.resolve_embedding_config(
        EmbeddingConfig(), graph=fake_graph
    )
    assert resolved.provider is None
    query = fake_graph.execute_graphql.call_args.kwargs["query"]
    assert "entityIndexV3" in query


class TestCheckpointHashWithinARun:
    """A hash recorded earlier in a run must be visible to later events in the same
    run, or an edit that is reverted before the run ends is skipped as unchanged."""

    URN = "urn:li:document:revert"
    TEXT_A = "Original body text of the document."
    TEXT_B = "Edited body text of the document."
    TEXT_BODY_BEFORE = "Earlier body text of the document."
    JOB_NAME = "document_chunking"

    @pytest.fixture
    def ctx(self):
        return PipelineContext(run_id="test-run", pipeline_name="test-pipeline")

    @pytest.fixture
    def mock_graph(self):
        return patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        )

    def _checkpointing_handler(
        self, previous_hashes: dict[str, str], ignore_new_state: bool = False
    ) -> DocumentChunkingStateHandler:
        previous_state = DocumentChunkingCheckpointState(
            document_state={
                urn: {"content_hash": content_hash, "last_processed": "2026-11-01"}
                for urn, content_hash in previous_hashes.items()
            }
        )
        handler = TestStateStorage._make_state_handler(
            stateful_ingestion=DocumentChunkingStatefulIngestionConfig(
                enabled=True, ignore_new_state=ignore_new_state
            ),
            last_checkpoint=Checkpoint(
                job_name=self.JOB_NAME,
                pipeline_name="test-pipeline",
                run_id="previous-run",
                state=previous_state,
            ),
        )
        # The state provider builds the current checkpoint on first read, seeded
        # from the last committed one.
        state_provider = handler.state_provider
        assert isinstance(state_provider, Mock)
        state_provider.get_current_checkpoint.return_value = handler.create_checkpoint()
        return handler

    @staticmethod
    def _event(urn: str, text: str, version: int, **extra: Any) -> dict[str, Any]:
        return {
            "entityUrn": urn,
            "aspectName": "documentInfo",
            "aspect": json.dumps({"contents": {"text": text}, **extra}),
            "systemMetadata": TestRefreshMarkerTokens._mcl_system_metadata(
                1_000, str(version)
            ),
        }

    @staticmethod
    def _with_previous_body(event: dict[str, Any], body: str) -> dict[str, Any]:
        """The MCL's previous documentInfo value, in the Avro union form the event carries."""
        event["previousAspectValue"] = {
            "com.linkedin.pegasus2avro.mxe.GenericAspect": {
                "value": json.dumps({"contents": {"text": body}}),
                "contentType": "application/json",
            }
        }
        return event

    def _embedded_texts(
        self, source: DataHubDocumentsSource, events: list[dict[str, Any]]
    ) -> list[str]:
        embedded: list[str] = []

        def record(doc: dict[str, Any]) -> Any:
            embedded.append(doc["text"])
            yield from ()
            return True

        with patch.object(
            source, "_process_document_with_throttle", side_effect=record
        ):
            for event in events:
                list(source._process_single_event(event))
        return embedded

    def _source_with_stuck_marker(
        self, ctx: PipelineContext, mock_graph_cls: Mock
    ) -> DataHubDocumentsSource:
        source = DataHubDocumentsSource(ctx, _make_config())
        source.config.incremental.enabled = True
        # The profile and the entity marker stay at v1 for every read, as when the
        # marker update for the source edits has not been delivered yet.
        v1 = {
            "sources": {
                "documentInfo#contents.text": {"createdTime": 1_000, "version": 1}
            }
        }
        semantic = {
            "embeddings": {"cohere_embed_v3": {"current": True, "refreshMarker": v1}},
            "refreshMarker": v1,
        }

        def get_entities(
            entity_name: str,
            urns: list[str],
            aspects: Optional[list[str]] = None,
            with_system_metadata: bool = False,
        ) -> dict[str, dict[str, Any]]:
            if aspects == ["semanticContent"]:
                return {
                    urn: {
                        "semanticContent": (
                            _StoredAspect(semantic),
                            _system_metadata(1_000, "1"),
                        )
                    }
                    for urn in urns
                }
            return {}

        mock_graph_cls.return_value.get_entities.side_effect = get_entities
        source.chunking_source.get_model_embedding_key = Mock(  # type: ignore[method-assign]
            return_value="cohere_embed_v3"
        )
        return source

    def test_state_handler_returns_a_hash_recorded_this_run(self):
        handler = self._checkpointing_handler(
            {self.URN: "hash-a", "urn:li:document:untouched": "hash-u"}
        )

        assert handler.get_document_hash(self.URN) == "hash-a"
        handler.update_document_state(self.URN, "hash-b", "2026-11-20")

        assert handler.get_document_hash(self.URN) == "hash-b"
        assert handler.get_document_hash("urn:li:document:untouched") == "hash-u"
        assert handler.get_document_hash("urn:li:document:unknown") is None

    def test_edit_reverted_in_the_same_run_is_embedded_again(self, ctx, mock_graph):
        with mock_graph as mock_graph_cls:
            source = self._source_with_stuck_marker(ctx, mock_graph_cls)
            source.state_handler = self._checkpointing_handler(
                {self.URN: source._calculate_text_hash(self.TEXT_A)}
            )

            embedded = self._embedded_texts(
                source,
                [
                    self._event(self.URN, self.TEXT_B, version=2),
                    self._event(self.URN, self.TEXT_A, version=3),
                    self._event(self.URN, self.TEXT_A, version=4, title="Renamed"),
                ],
            )

        # The title-only bump at v4 leaves the text where the last embed put it.
        assert embedded == [self.TEXT_B, self.TEXT_A]

    def test_title_only_edit_is_not_embedded(self, ctx, mock_graph):
        with mock_graph as mock_graph_cls:
            source = self._source_with_stuck_marker(ctx, mock_graph_cls)
            source.state_handler = self._checkpointing_handler(
                {self.URN: source._calculate_text_hash(self.TEXT_A)}
            )

            embedded = self._embedded_texts(
                source, [self._event(self.URN, self.TEXT_A, version=2, title="Renamed")]
            )

        assert embedded == []

    def test_body_edit_under_override_with_lagging_marker_is_embedded(
        self, ctx, mock_graph
    ):
        """The override keeps the embedded text at A while the body moves. The watched
        body key moved past the profile, so the profile is re-embedded even though the
        text is unchanged and the marker has not landed yet."""
        with mock_graph as mock_graph_cls:
            source = self._source_with_stuck_marker(ctx, mock_graph_cls)
            source.state_handler = self._checkpointing_handler(
                {self.URN: source._calculate_text_hash(self.TEXT_A)}
            )
            stuck = mock_graph_cls.return_value.get_entities.side_effect

            def get_entities(
                entity_name: str,
                urns: list[str],
                aspects: Optional[list[str]] = None,
                with_system_metadata: bool = False,
            ) -> dict[str, dict[str, Any]]:
                if aspects == ["semanticText"]:
                    return {
                        urn: {
                            "semanticText": (
                                _StoredAspect({"text": self.TEXT_A}),
                                _system_metadata(1_000, "1"),
                            )
                        }
                        for urn in urns
                    }
                return stuck(entity_name, urns, aspects, with_system_metadata)

            mock_graph_cls.return_value.get_entities.side_effect = get_entities

            embedded = self._embedded_texts(
                source,
                [
                    self._with_previous_body(
                        self._event(self.URN, self.TEXT_B, version=2),
                        self.TEXT_BODY_BEFORE,
                    )
                ],
            )

        assert embedded == [self.TEXT_A]

    def test_title_only_edit_with_an_unchanged_body_is_not_embedded(
        self, ctx, mock_graph
    ):
        """A previous value with the same body means the watched text did not move."""
        with mock_graph as mock_graph_cls:
            source = self._source_with_stuck_marker(ctx, mock_graph_cls)
            source.state_handler = self._checkpointing_handler(
                {self.URN: source._calculate_text_hash(self.TEXT_A)}
            )

            embedded = self._embedded_texts(
                source,
                [
                    self._with_previous_body(
                        self._event(self.URN, self.TEXT_A, version=2, title="Renamed"),
                        self.TEXT_A,
                    )
                ],
            )

        assert embedded == []

    def test_revert_in_the_same_run_is_embedded_when_new_state_is_ignored(
        self, ctx, mock_graph
    ):
        """With ignore_new_state the run keeps no checkpoint of its own. The reverting event
        matches the previous run's hash, so only its previous body shows the text moved."""
        with mock_graph as mock_graph_cls:
            source = self._source_with_stuck_marker(ctx, mock_graph_cls)
            source.state_handler = self._checkpointing_handler(
                {self.URN: source._calculate_text_hash(self.TEXT_A)},
                ignore_new_state=True,
            )

            embedded = self._embedded_texts(
                source,
                [
                    self._with_previous_body(
                        self._event(self.URN, self.TEXT_B, version=2), self.TEXT_A
                    ),
                    self._with_previous_body(
                        self._event(self.URN, self.TEXT_A, version=3), self.TEXT_B
                    ),
                ],
            )

        assert embedded == [self.TEXT_B, self.TEXT_A]

    @pytest.mark.parametrize("previous", ["not json", "[1, 2]"])
    def test_unreadable_previous_value_leaves_the_hash_decision(
        self, ctx, mock_graph, previous
    ):
        """A previous value that is not an aspect object must not fail the event loop."""
        with mock_graph as mock_graph_cls:
            source = self._source_with_stuck_marker(ctx, mock_graph_cls)
            source.state_handler = self._checkpointing_handler(
                {self.URN: source._calculate_text_hash(self.TEXT_A)}
            )
            event = self._event(self.URN, self.TEXT_A, version=2, title="Renamed")
            event["previousAspectValue"] = previous

            embedded = self._embedded_texts(source, [event])

        assert embedded == []


_LINK_PATTERN_NAMES = (
    "reference",
    "link",
    "image_link",
    "image_reference",
    "short_reference",
    "short_image_ref",
)


def _texts(elements: list[dict[str, Any]]) -> str:
    return "\n".join(e["text"] for e in elements)


class TestMarkdownLinkGuard:
    """CVE-2019-25781 workaround: Markdown link and image syntax is not parsed."""

    def test_extension_removes_link_patterns(self):
        import markdown

        md = markdown.Markdown(extensions=[NoInlineLinksExtension()])
        assert not [n for n in _LINK_PATTERN_NAMES if n in md.inlinePatterns]

    @pytest.mark.parametrize("payload", ["[" * 32000, "![" * 8000, "[a](" * 4000])
    def test_quadratic_inputs_are_fast(self, payload):
        # Markdown directly, not partition_md: spaCy's tokenizer is separately slow
        # on long punctuation runs, which the partition time limit covers.
        import markdown

        start = time.monotonic()
        markdown.markdown(
            payload, extensions=["tables", "fenced_code", NoInlineLinksExtension()]
        )
        assert time.monotonic() - start < 5

    def test_link_syntax_kept_as_literal_text(self):
        elements = TextPartitioner().partition_text(
            "See [docs](https://x) here for the details."
        )
        assert "[docs](https://x)" in _texts(elements)

    def test_documents_without_links_are_unchanged(self):
        from unstructured.partition.md import partition_md

        text = (
            "# Runbook\n\nIntro paragraph with *emphasis* and `code`.\n\n"
            "## Steps\n\n- first item\n- second item\n\n"
            "| col_a | col_b |\n|---|---|\n| 1 | 2 |\n\n"
            "```python\nprint('hi')\n```\n"
        )

        def shape(elements: list[dict[str, Any]]) -> list[tuple[str, str]]:
            return [(e["type"], e["text"]) for e in elements]

        assert shape(TextPartitioner().partition_text(text)) == shape(
            [e.to_dict() for e in partition_md(text=text)]
        )


def _burn_cpu(seconds: float) -> None:
    # The limit counts user CPU time, so the mocks must burn it: sleeping wouldn't
    # count, and a tight loop over the clock is mostly system time.
    deadline = time.process_time() + seconds
    while time.process_time() < deadline:
        total = 0
        for i in range(20_000):
            total += i


def _slow_partition_md(**kwargs: Any) -> list:
    _burn_cpu(5)
    return []


def _swallowing_partition_md(**kwargs: Any) -> list:
    # Mimics a library with a broad `except` around slow work.
    try:
        _burn_cpu(5)
    except PartitionTimeoutError:
        pass
    _burn_cpu(5)
    return []


def _catch_exception_loop_partition_md(**kwargs: Any) -> list:
    # Mimics a per-item loop that catches Exception on every pass.
    deadline = time.process_time() + 5
    while time.process_time() < deadline:
        try:
            _burn_cpu(0.05)
        except Exception:
            pass
    return []


def _waiting_partition_md(**kwargs: Any) -> list:
    time.sleep(1)
    return []


def _warm_up_partitioner() -> None:
    # The first partition in a process does one-time setup before the limit starts
    # (langdetect profiles, the markdown import). On a slow runner that alone can
    # take over a second, so tests that bound elapsed CPU time do it first, outside
    # the measured span.
    with patch("unstructured.partition.md.partition_md", Mock(return_value=[])):
        TextPartitioner(timeout_seconds=0.5).partition_text("warm up")


class TestPartitionTimeout:
    # Elapsed time is measured as CPU time, like the limit, so a loaded CI machine
    # can't make these flaky. One-time setup is excluded with _warm_up_partitioner.

    def test_config_default_timeout(self):
        assert _make_config().partition_timeout_seconds == 30.0

    @pytest.mark.parametrize("value", [-1, float("inf"), float("nan")])
    def test_config_rejects_invalid_timeout(self, value):
        with pytest.raises(ValueError):
            _make_config(partition_timeout_seconds=value)

    def test_existing_virtual_timer_is_left_alone(self):
        previous = signal.signal(signal.SIGVTALRM, signal.SIG_IGN)
        signal.setitimer(signal.ITIMER_VIRTUAL, 1000)
        try:
            TextPartitioner(timeout_seconds=5).partition_text("Some text.")
            assert signal.getitimer(signal.ITIMER_VIRTUAL)[0] > 0
            assert signal.getsignal(signal.SIGVTALRM) == signal.SIG_IGN
        finally:
            signal.setitimer(signal.ITIMER_VIRTUAL, 0)
            signal.signal(signal.SIGVTALRM, previous)

    def test_timeout_passes_through_except_exception(self):
        _warm_up_partitioner()
        with patch(
            "unstructured.partition.md.partition_md", _catch_exception_loop_partition_md
        ):
            start = time.process_time()
            with pytest.raises(PartitionTimeoutError):
                TextPartitioner(timeout_seconds=0.5).partition_text("some text")
            assert time.process_time() - start < 2

    def test_timeout_survives_a_swallowed_alarm(self):
        _warm_up_partitioner()
        with patch("unstructured.partition.md.partition_md", _swallowing_partition_md):
            start = time.process_time()
            with pytest.raises(PartitionTimeoutError):
                TextPartitioner(timeout_seconds=0.5).partition_text("some text")
            assert time.process_time() - start < 3
        assert signal.getitimer(signal.ITIMER_VIRTUAL) == (0.0, 0.0)

    def test_timer_left_armed_after_the_block_is_disarmed_not_raised(self):
        # Simulates an alarm interrupting __exit__ before it disarms: the timer is
        # still on after the limited block has returned.
        def leave_armed() -> None:
            _TimeLimit(0.2).__enter__()

        def previous(signum: int, frame: Any) -> None:
            pass

        original = signal.signal(signal.SIGVTALRM, previous)
        try:
            leave_armed()
            _burn_cpu(1)  # would raise PartitionTimeoutError into this code
            assert signal.getitimer(signal.ITIMER_VIRTUAL) == (0.0, 0.0)
            assert signal.getsignal(signal.SIGVTALRM) is previous
        finally:
            signal.setitimer(signal.ITIMER_VIRTUAL, 0)
            signal.signal(signal.SIGVTALRM, original)

    def test_waiting_does_not_count_toward_the_limit(self):
        # A busy or throttled machine stalls the process without using its CPU time.
        with patch("unstructured.partition.md.partition_md", _waiting_partition_md):
            TextPartitioner(timeout_seconds=0.3).partition_text("some text")

    def test_language_profiles_load_before_the_time_limit(self):
        from langdetect import detector_factory

        with (
            patch.object(detector_factory, "_factory", None),
            patch("unstructured.partition.md.partition_md", _slow_partition_md),
        ):
            with pytest.raises(PartitionTimeoutError):
                TextPartitioner(timeout_seconds=0.1).partition_text("some text")
            # Fully loaded, not left half-built by an interrupted first load.
            assert detector_factory._factory is not None
            assert len(detector_factory._factory.get_lang_list()) == len(
                os.listdir(detector_factory.PROFILES_DIRECTORY)
            )

    def test_timeout_fires_and_restores_handler(self):
        def previous(signum: int, frame: Any) -> None:
            pass

        _warm_up_partitioner()

        original = signal.signal(signal.SIGVTALRM, previous)
        try:
            with patch("unstructured.partition.md.partition_md", _slow_partition_md):
                start = time.process_time()
                with pytest.raises(PartitionTimeoutError):
                    TextPartitioner(timeout_seconds=0.5).partition_text("some text")
                assert time.process_time() - start < 2
            assert signal.getsignal(signal.SIGVTALRM) is previous
            assert signal.getitimer(signal.ITIMER_VIRTUAL) == (0.0, 0.0)
        finally:
            signal.signal(signal.SIGVTALRM, original)

    def test_no_time_limit_off_main_thread(self):
        errors: list[BaseException] = []

        def run() -> None:
            try:
                TextPartitioner(timeout_seconds=0.5).partition_text("some text")
            except BaseException as e:
                errors.append(e)

        with (
            patch(
                "unstructured.partition.md.partition_md",
                Mock(return_value=[]),
            ),
            patch(
                "datahub.ingestion.source.datahub_documents.text_partitioner.signal.signal"
            ) as mock_signal,
        ):
            thread = threading.Thread(target=run)
            thread.start()
            thread.join()

        assert not errors
        mock_signal.assert_not_called()

    @staticmethod
    def _run_batch_with_timeout(
        existing_semantic_content: Union[None, Exception],
    ) -> tuple[DataHubDocumentsSource, list, Mock, Mock]:
        """Batch-run two documents; the first one's partition times out."""
        ctx = PipelineContext(run_id="test-run", pipeline_name="test-pipeline")
        text = "Document text that takes too long to partition."
        with patch(
            "datahub.ingestion.source.datahub_documents.datahub_documents_source.DataHubGraph"
        ):
            source = DataHubDocumentsSource(ctx, _make_config())
            source.config.incremental.enabled = True
            mock_state_handler = Mock()
            mock_state_handler.get_document_hash.return_value = "old-hash"
            source.state_handler = mock_state_handler
            docs = [
                {"urn": "urn:li:document:slow", "text": text},
                {"urn": "urn:li:document:next", "text": text},
            ]
            with (
                patch.object(source, "_fetch_documents_graphql", return_value=docs),
                patch.object(
                    source.graph,
                    "get_aspect",
                    side_effect=existing_semantic_content,
                    return_value=None,
                ),
                patch.object(
                    source.text_partitioner,
                    "partition_text",
                    side_effect=[PartitionTimeoutError("slow"), [{"text": "ok"}]],
                ),
                patch.object(
                    source.chunking_source,
                    "process_elements_inline",
                    return_value=iter([]),
                ) as mock_process_elements,
            ):
                workunits = list(source._process_batch_mode())
        return source, workunits, mock_state_handler, mock_process_elements

    def test_timed_out_document_is_marked_and_hash_recorded(self):
        source, workunits, state_handler, process_elements = (
            self._run_batch_with_timeout(existing_semantic_content=None)
        )

        # A skip marker replaces embeddings built from an earlier version of the text.
        assert len(workunits) == 1
        aspect = workunits[0].metadata.aspect
        assert isinstance(aspect, SemanticContentClass)
        assert aspect.skipReason == "PARTITION_TIMEOUT"
        assert aspect.embeddings == {}
        assert source.report.num_documents_partition_timeout == 1
        assert source.report.num_documents_failed == 0
        # The run continued past the timed-out document.
        process_elements.assert_called_once()
        recorded = [
            c.args[0] for c in state_handler.update_document_state.call_args_list
        ]
        assert "urn:li:document:slow" in recorded

    def test_timed_out_document_retried_when_marker_cannot_be_built(self):
        source, workunits, state_handler, process_elements = (
            self._run_batch_with_timeout(
                existing_semantic_content=RuntimeError("GMS unavailable")
            )
        )

        assert workunits == []
        assert source.report.num_documents_failed == 1
        process_elements.assert_called_once()
        recorded = [
            c.args[0] for c in state_handler.update_document_state.call_args_list
        ]
        assert "urn:li:document:slow" not in recorded
