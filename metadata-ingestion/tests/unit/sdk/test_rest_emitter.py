import json
import os
import pickle
import re
import time
import warnings
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import ANY, MagicMock, Mock, PropertyMock, patch

import pytest
import requests
from requests import Response, Session
from requests.adapters import HTTPAdapter

from datahub.configuration.common import (
    ConfigurationError,
    OperationalError,
    TraceTimeoutError,
    TraceValidationError,
)
from datahub.emitter import rest_emitter
from datahub.emitter.generic_emitter import MCE_DEPRECATION_MESSAGE, warn_mce_deprecated
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.response_helper import (
    RejectedProposal,
    TraceData,
    parse_rejected_proposals,
)
from datahub.emitter.rest_emitter import (
    BATCH_INGEST_MAX_PAYLOAD_LENGTH,
    INGEST_MAX_PAYLOAD_BYTES,
    DataHubRestEmitter,
    DatahubRestEmitter,
    EmitMode,
    RejectedProposalsError,
    RequestsSessionConfig,
    RestSinkEndpoint,
    ServerConfigFetchError,
    _KeepAliveHTTPAdapter,
    logger,
    preserve_unicode_escapes,
)
from datahub.errors import APITracingWarning, DataHubDeprecationWarning
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import ClientMode, DatahubClientConfig
from datahub.metadata.com.linkedin.pegasus2avro.common import (
    Status,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetProfile,
    DatasetProperties,
)
from datahub.metadata.schema_classes import (
    KEY_ASPECT_NAMES,
    KEY_ASPECTS,
    ChangeTypeClass,
    DatasetSnapshotClass,
    MetadataChangeEventClass,
    SystemMetadataClass,
)
from datahub.specific.dataset import DatasetPatchBuilder
from datahub.utilities.server_config_util import RestServiceConfig

MOCK_GMS_ENDPOINT = "http://fakegmshost:8080"


@pytest.fixture
def sample_config() -> Dict[str, Any]:
    return {
        "models": {},
        "patchCapable": True,
        "versions": {
            "acryldata/datahub": {
                "version": "v1.0.1",
                "commit": "dc127c5f031d579732899ccd81a53a3514dc4a6d",
            }
        },
        "managedIngestion": {"defaultCliVersion": "1.0.0.2", "enabled": True},
        "statefulIngestionCapable": True,
        "supportsImpactAnalysis": True,
        "timeZone": "GMT",
        "telemetry": {"enabledCli": True, "enabledIngestion": False},
        "datasetUrnNameCasing": False,
        "retention": "true",
        "datahub": {"serverType": "dev"},
        "noCode": "true",
    }


@pytest.fixture
def mock_session():
    session = MagicMock(spec=Session)
    return session


@pytest.fixture
def mock_response(sample_config):
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = sample_config
    response.text = str(sample_config)
    return response


_TRACE_DONE = {
    "success": True,
    "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
    "searchStorage": {"writeStatus": "ACTIVE_STATE"},
}
_TRACE_PENDING = {
    "success": True,
    "primaryStorage": {"writeStatus": "PENDING"},
    "searchStorage": {"writeStatus": "PENDING"},
}


class _FakeClock:
    """Stands in for rest_emitter.datetime; the patched time.sleep advances it."""

    def __init__(self) -> None:
        self.current = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        self.sleeps: List[float] = []
        self.calls = 0

    def now(self, tz: Optional[timezone] = None) -> datetime:
        return self.current

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.current += timedelta(seconds=seconds)


def _trace_id_at(write_time: datetime) -> str:
    """A trace id whose embedded write time is `write_time`."""
    micros = int(write_time.timestamp() * 1_000_000)
    return f"{micros:016x}{0:016x}"


class TestDataHubRestEmitter:
    @pytest.fixture
    def openapi_emitter(self) -> DataHubRestEmitter:
        openapi_emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)

        # Set the underlying private attribute directly
        openapi_emitter._server_config = RestServiceConfig(
            raw_config={
                "versions": {
                    "acryldata/datahub": {
                        "version": "v1.0.1rc0"  # Supports OpenApi & Tracing
                    }
                }
            }
        )

        return openapi_emitter

    def test_datahub_rest_emitter_missing_gms_server(self):
        """Test that emitter raises ConfigurationError when gms_server is not provided."""
        # Case 1: Empty string
        with pytest.raises(ConfigurationError) as excinfo:
            DataHubRestEmitter("")
        assert "gms server is required" in str(excinfo.value)

    def test_connection_error_reraising(self):
        """Test that test_connection() properly re-raises ConfigurationError."""
        # Create a basic emitter
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)

        # Mock the session's get method to raise ConfigurationError
        with patch.object(emitter._session, "get") as mock_get:
            # Configure the mock to raise ConfigurationError
            mock_error = ConfigurationError("Connection failed")
            mock_get.side_effect = mock_error

            # Verify that the exception is re-raised
            with pytest.raises(ConfigurationError) as excinfo:
                emitter.test_connection()

            # Verify it's the same exception object (not a new one)
            assert excinfo.value is mock_error

    def test_datahub_rest_emitter_construction(self) -> None:
        emitter = DatahubRestEmitter(MOCK_GMS_ENDPOINT)
        assert emitter._session_config.timeout == rest_emitter._DEFAULT_TIMEOUT_SEC
        assert (
            emitter._session_config.retry_status_codes
            == rest_emitter._DEFAULT_RETRY_STATUS_CODES
        )
        assert (
            emitter._session_config.retry_max_times
            == rest_emitter._DEFAULT_RETRY_MAX_TIMES
        )

    def test_datahub_rest_emitter_timeout_construction(self) -> None:
        emitter = DatahubRestEmitter(
            MOCK_GMS_ENDPOINT, connect_timeout_sec=2, read_timeout_sec=4
        )
        assert emitter._session_config.timeout == (2, 4)

    def test_datahub_rest_emitter_general_timeout_construction(self) -> None:
        emitter = DatahubRestEmitter(
            MOCK_GMS_ENDPOINT, timeout_sec=2, read_timeout_sec=4
        )
        assert emitter._session_config.timeout == (2, 4)

    def test_datahub_rest_emitter_retry_construction(self) -> None:
        emitter = DatahubRestEmitter(
            MOCK_GMS_ENDPOINT,
            retry_status_codes=[418],
            retry_max_times=42,
        )
        assert emitter._session_config.retry_status_codes == [418]
        assert emitter._session_config.retry_max_times == 42

    def test_datahub_rest_emitter_extra_params(self) -> None:
        emitter = DatahubRestEmitter(
            MOCK_GMS_ENDPOINT, extra_headers={"key1": "value1", "key2": "value2"}
        )
        assert emitter._session.headers.get("key1") == "value1"
        assert emitter._session.headers.get("key2") == "value2"

    def test_openapi_emitter_emit(self, openapi_emitter):
        item = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
            aspect=DatasetProfile(
                rowCount=2000,
                columnCount=15,
                timestampMillis=1626995099686,
            ),
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = []

        with (
            patch.object(
                openapi_emitter, "_emit_generic", return_value=mock_response
            ) as mock_method,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            openapi_emitter.emit_mcp(item)

            mock_method.assert_called_once_with(
                f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false",
                payload=[
                    {
                        "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                        "datasetProfile": {
                            "value": {
                                "rowCount": 2000,
                                "columnCount": 15,
                                "timestampMillis": 1626995099686,
                                "partitionSpec": {
                                    "partition": "FULL_TABLE_SNAPSHOT",
                                    "type": "FULL_TABLE",
                                },
                            },
                            "systemMetadata": {
                                "lastObserved": ANY,
                                "runId": "no-run-id-provided",
                                "lastRunId": "no-run-id-provided",
                                "properties": {
                                    "clientId": "acryl-datahub",
                                    "clientVersion": "1!0.0.0.dev0",
                                },
                            },
                            "headers": {},
                        },
                    }
                ],
                method="post",
            )

    def test_instance_default_emit_mode(self):
        """A per-instance default_emit_mode is applied when no per-call mode is given,
        and a per-call emit_mode still overrides it."""
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=True,
            default_emit_mode=EmitMode.ASYNC,
        )
        emitter._server_config = RestServiceConfig(
            raw_config={"versions": {"acryldata/datahub": {"version": "v1.0.1rc0"}}}
        )

        item = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
            aspect=DatasetProfile(
                rowCount=2000, columnCount=15, timestampMillis=1626995099686
            ),
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = []

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_method,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)

            # No per-call emit_mode -> picks up the instance default (ASYNC).
            emitter.emit_mcp(item)
            assert mock_method.call_args[0][0].endswith("dataset?async=true")

            # Per-call emit_mode overrides the instance default.
            emitter.emit_mcp(item, emit_mode=EmitMode.SYNC_PRIMARY)
            assert mock_method.call_args[0][0].endswith("dataset?async=false")

    def test_instance_default_emit_mode_emit_mcps(self):
        """emit_mcps() (the batch path) also honours the per-instance default,
        with per-call emit_mode still overriding it."""
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=True,
            default_emit_mode=EmitMode.ASYNC,
        )
        emitter._server_config = RestServiceConfig(
            raw_config={"versions": {"acryldata/datahub": {"version": "v1.0.1rc0"}}}
        )

        items = [
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000, columnCount=15, timestampMillis=1626995099686
                ),
            )
        ]

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = []

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_method,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)

            # No per-call emit_mode -> picks up the instance default (ASYNC).
            emitter.emit_mcps(items)
            assert mock_method.call_args[0][0].endswith("dataset?async=true")

            # Per-call emit_mode overrides the instance default.
            emitter.emit_mcps(items, emit_mode=EmitMode.SYNC_PRIMARY)
            assert mock_method.call_args[0][0].endswith("dataset?async=false")

    def test_to_graph_preserves_default_emit_mode(self):
        """Converting an emitter to a graph must carry over the instance default,
        otherwise callers that go through `.to_graph()` silently revert to the
        global default."""
        assert (
            DataHubRestEmitter(MOCK_GMS_ENDPOINT, default_emit_mode=EmitMode.ASYNC)
            .to_graph()
            ._default_emit_mode
            == EmitMode.ASYNC
        )

    def test_openapi_emitter_emit_mcps(self, openapi_emitter):
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {"traceparent": "00-emit-mcps-trace-abc-01"}
        mock_response.json.return_value = [
            {
                "urn": f"urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount{i},PROD)",
                "datasetProfile": {},
            }
            for i in range(3)
        ]

        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
            return_value=mock_response,
        ) as mock_emit:
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount{i},PROD)",
                    aspect=DatasetProfile(
                        rowCount=2000 + i,
                        columnCount=15,
                        timestampMillis=1626995099686,
                    ),
                )
                for i in range(3)
            ]

            result = openapi_emitter.emit_mcps(items)

            # Single chunk test - should return list with one TraceData
            assert len(result) == 1
            mock_emit.assert_called_once()
            call_args = mock_emit.call_args
            assert (
                call_args[0][0]
                == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false"
            )
            assert isinstance(call_args[1]["payload"], str)  # Should be JSON string

    def test_openapi_emitter_emit_mcps_with_key_aspect_delete(self, openapi_emitter):
        """A key-aspect DELETE in a batch is emitted as an entity delete."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = []

        items = [
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            ),
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:chart:(test,test)",
                aspectName="chartKey",
                changeType=ChangeTypeClass.DELETE,
                aspect=None,
            ),
        ]

        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
            return_value=mock_response,
        ) as mock_emit:
            openapi_emitter.emit_mcps(items)

            assert mock_emit.call_count == 2
            delete_call = mock_emit.call_args_list[1]
            assert (
                delete_call[0][0]
                == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/chart/urn:li:chart:(test,test)"
            )
            assert delete_call[1]["method"] == "delete"
            assert delete_call[1]["payload"] == []

    def test_openapi_emitter_emit_mcps_delete_before_upsert_keeps_order(
        self, openapi_emitter
    ):
        """Delete-then-recreate in one batch must not be reordered."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = []

        items = [
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:chart:(test,test)",
                aspectName="chartKey",
                changeType=ChangeTypeClass.DELETE,
                aspect=None,
            ),
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            ),
        ]

        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
            return_value=mock_response,
        ) as mock_emit:
            openapi_emitter.emit_mcps(items)

            assert mock_emit.call_count == 2
            assert mock_emit.call_args_list[0][1]["method"] == "delete"
            assert mock_emit.call_args_list[1][1]["method"] == "post"

    def test_openapi_emitter_emit_mcps_non_key_delete_sends_nothing(
        self, openapi_emitter
    ):
        """A non-key aspect DELETE rejects the batch before anything is sent."""
        items = [
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:chart:(test,test)",
                aspectName="chartKey",
                changeType=ChangeTypeClass.DELETE,
                aspect=None,
            ),
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:chart:(test,other)",
                aspectName="chartInfo",
                changeType=ChangeTypeClass.DELETE,
                aspect=None,
            ),
        ]

        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
        ) as mock_emit:
            with pytest.raises(
                OperationalError, match="Delete not supported for non key"
            ):
                openapi_emitter.emit_mcps(items)

            mock_emit.assert_not_called()

    def test_openapi_emitter_emit_mcps_max_bytes(self, openapi_emitter):
        def mock_emit_response(*args, **kwargs):
            resp = Mock(spec=Response)
            resp.status_code = 200
            resp.headers = {}
            resp.json.return_value = []
            return resp

        with (
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
                side_effect=mock_emit_response,
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            # Create a large payload that will force chunking
            large_payload = "x" * (
                INGEST_MAX_PAYLOAD_BYTES // 2
            )  # Each item will be about half max size
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,LargePayload{i},PROD)",
                    aspect=DatasetProperties(name=large_payload),
                )
                for i in range(
                    3
                )  # This should create at least 2 chunks given the payload size
            ]

            openapi_emitter.emit_mcps(items)

            # Verify multiple chunks were created
            assert mock_emit.call_count > 1

            # Verify each chunk's payload is within size limits
            for call in mock_emit.call_args_list:
                args = call[1]
                assert "payload" in args
                payload = args["payload"]
                assert isinstance(payload, str)  # Should be JSON string
                assert len(payload.encode()) <= INGEST_MAX_PAYLOAD_BYTES

                # Verify the payload structure
                payload_data = json.loads(payload)
                assert payload_data[0]["urn"].startswith("urn:li:dataset")
                assert "datasetProperties" in payload_data[0]

    def test_openapi_emitter_emit_mcps_max_items(self, openapi_emitter):
        def mock_emit_response(*args, **kwargs):
            resp = Mock(spec=Response)
            resp.status_code = 200
            resp.headers = {}
            resp.json.return_value = []
            return resp

        with (
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
                side_effect=mock_emit_response,
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            # Create more items than BATCH_INGEST_MAX_PAYLOAD_LENGTH
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,Item{i},PROD)",
                    aspect=DatasetProfile(
                        rowCount=i,
                        columnCount=15,
                        timestampMillis=1626995099686,
                    ),
                )
                for i in range(
                    BATCH_INGEST_MAX_PAYLOAD_LENGTH + 2
                )  # Create 2 more than max
            ]

            openapi_emitter.emit_mcps(items)

            # Verify multiple chunks were created
            assert mock_emit.call_count == 2

            # Check first chunk
            first_call = mock_emit.call_args_list[0]
            first_payload = json.loads(first_call[1]["payload"])
            assert len(first_payload) == BATCH_INGEST_MAX_PAYLOAD_LENGTH

            # Check second chunk
            second_call = mock_emit.call_args_list[1]
            second_payload = json.loads(second_call[1]["payload"])
            assert len(second_payload) == 2  # Should have the remaining 2 items

    def test_openapi_emitter_emit_mcps_multiple_entity_types(self, openapi_emitter):
        call_count = [0]

        def mock_side_effect(*args, **kwargs):
            mock_resp = Mock(spec=Response)
            mock_resp.status_code = 200
            mock_resp.headers = {
                "traceparent": f"00-entity-type-trace-{call_count[0]}-01"
            }
            mock_resp.json.return_value = [
                {"urn": "urn:li:dataset:test", "datasetProfile": {}}
            ]
            call_count[0] += 1
            return mock_resp

        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
            side_effect=mock_side_effect,
        ) as mock_emit:
            # Create items for two different entity types
            dataset_items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,Dataset{i},PROD)",
                    aspect=DatasetProfile(
                        rowCount=i,
                        columnCount=15,
                        timestampMillis=1626995099686,
                    ),
                )
                for i in range(2)
            ]

            dashboard_items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dashboard:(looker,dashboards.{i})",
                    aspect=Status(removed=False),
                )
                for i in range(2)
            ]

            items = dataset_items + dashboard_items
            result = openapi_emitter.emit_mcps(items)

            # Should make 2 calls for 2 unique entity URLs
            assert len(result) == 2
            assert mock_emit.call_count == 2

            # Check that calls were made with different URLs but correct payloads
            calls = {
                call[0][0]: json.loads(call[1]["payload"])
                for call in mock_emit.call_args_list
            }

            # Verify each URL got the right aspects
            for url, payload in calls.items():
                if "datasetProfile" in payload[0]:
                    assert url.endswith("dataset?async=false")
                    assert len(payload) == 2
                    assert all("datasetProfile" in item for item in payload)
                else:
                    assert url.endswith("dashboard?async=false")
                    assert len(payload) == 2
                    assert all("status" in item for item in payload)

    def test_openapi_emitter_emit_mcp_with_tracing(self, openapi_emitter):
        """Test emitting a single MCP with tracing enabled"""
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            # Mock the response for the initial emit
            mock_response = Mock(spec=Response)
            mock_response.status_code = 200
            mock_response.headers = {
                "traceparent": "00-00063609cb934b9d0d4e6a7d6d5e1234-1234567890abcdef-01"
            }
            mock_response.json.return_value = [
                {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                    "datasetProfile": {},
                }
            ]
            mock_emit.return_value = mock_response

            # Create test item
            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            )

            # Set up mock for trace verification responses
            trace_responses = [
                # First check - pending
                {
                    "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)": {
                        "datasetProfile": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "PENDING"},
                            "searchStorage": {"writeStatus": "PENDING"},
                        }
                    }
                },
                # Second check - completed
                {
                    "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)": {
                        "datasetProfile": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                            "searchStorage": {"writeStatus": "ACTIVE_STATE"},
                        }
                    }
                },
            ]

            def side_effect(*args, **kwargs):
                if "trace/write" in args[0]:
                    mock_trace_response = Mock(spec=Response)
                    mock_trace_response.json.return_value = trace_responses.pop(0)
                    return mock_trace_response
                return mock_response

            mock_emit.side_effect = side_effect

            # Emit with tracing enabled
            openapi_emitter.emit_mcp(
                item,
                emit_mode=EmitMode.ASYNC_WAIT,
                wait_timeout=timedelta(seconds=10),
            )

            # Verify initial emit call
            assert (
                mock_emit.call_args_list[0][0][0]
                == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=true"
            )

            # Verify trace verification calls
            trace_calls = [
                call for call in mock_emit.call_args_list if "trace/write" in call[0][0]
            ]
            assert len(trace_calls) == 2
            assert "00063609cb934b9d0d4e6a7d6d5e1234" in trace_calls[0][0][0]

    def test_openapi_emitter_emit_mcps_with_tracing(self, openapi_emitter):
        """Test emitting multiple MCPs with tracing enabled"""
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            # Create test items
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount{i},PROD)",
                    aspect=Status(removed=False),
                )
                for i in range(2)
            ]

            # Mock responses for initial emit
            emit_responses = []
            mock_resp = Mock(spec=Response)
            mock_resp.status_code = 200
            mock_resp.headers = {"traceparent": "test-trace"}
            mock_resp.json.return_value = [
                {
                    "urn": f"urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount{i},PROD)",
                    "status": {"removed": False},
                }
                for i in range(2)
            ]
            emit_responses.append(mock_resp)

            # Mock trace verification responses
            trace_responses = [
                # First check - all pending
                {
                    f"urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount{i},PROD)": {
                        "status": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "PENDING"},
                            "searchStorage": {"writeStatus": "PENDING"},
                        }
                    }
                    for i in range(2)
                },
                # Second check - all completed
                {
                    f"urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount{i},PROD)": {
                        "status": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                            "searchStorage": {"writeStatus": "ACTIVE_STATE"},
                        }
                    }
                    for i in range(2)
                },
            ]

            response_iter = iter(emit_responses)
            trace_response_iter = iter(trace_responses)

            def side_effect(*args, **kwargs):
                if "trace/write" in args[0]:
                    mock_trace_response = Mock(spec=Response)
                    mock_trace_response.json.return_value = next(trace_response_iter)
                    return mock_trace_response
                return next(response_iter)

            mock_emit.side_effect = side_effect

            # Emit with tracing enabled
            result = openapi_emitter.emit_mcps(
                items,
                emit_mode=EmitMode.ASYNC_WAIT,
                wait_timeout=timedelta(seconds=10),
            )

            assert len(result) == 1  # Should return list with one TraceData

            # Verify initial emit calls
            emit_calls = [
                call
                for call in mock_emit.call_args_list
                if "entity/dataset" in call[0][0]
            ]
            assert len(emit_calls) == 1
            assert (
                emit_calls[0][0][0]
                == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=true"
            )

            # Verify trace verification calls
            trace_calls = [
                call for call in mock_emit.call_args_list if "trace/write" in call[0][0]
            ]
            assert len(trace_calls) == 2

    def test_openapi_emitter_trace_timeout(self, openapi_emitter):
        """Test that tracing properly handles timeouts"""
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            # Mock initial emit response
            mock_response = Mock(spec=Response)
            mock_response.status_code = 200
            mock_response.headers = {"traceparent": "test-trace-123"}
            mock_response.json.return_value = [
                {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                    "datasetProfile": {},
                }
            ]

            # Mock trace verification to always return pending
            mock_trace_response = Mock(spec=Response)
            mock_trace_response.json.return_value = {
                "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)": {
                    "datasetProfile": {
                        "success": True,
                        "primaryStorage": {"writeStatus": "PENDING"},
                        "searchStorage": {"writeStatus": "PENDING"},
                    }
                }
            }

            def side_effect(*args, **kwargs):
                return (
                    mock_trace_response if "trace/write" in args[0] else mock_response
                )

            mock_emit.side_effect = side_effect

            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            )

            # Emit with very short timeout
            with pytest.raises(TraceTimeoutError) as exc_info:
                openapi_emitter.emit_mcp(
                    item,
                    emit_mode=EmitMode.ASYNC_WAIT,
                    wait_timeout=timedelta(milliseconds=1),
                )

            assert "Timeout waiting for async write completion" in str(exc_info.value)

    def test_openapi_emitter_missing_trace_header(self, openapi_emitter):
        """Test behavior when trace header is missing"""
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            # Mock response without trace header
            mock_response = Mock(spec=Response)
            mock_response.status_code = 200
            mock_response.headers = {}  # No traceparent header
            mock_response.json.return_value = [
                {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,MissingTraceHeader,PROD)",
                    "status": {"removed": False},
                }
            ]
            mock_emit.return_value = mock_response

            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,MissingTraceHeader,PROD)",
                aspect=Status(removed=False),
            )

            # Should not raise exception but log a warning.
            with pytest.warns(APITracingWarning):
                openapi_emitter.emit_mcp(
                    item,
                    emit_mode=EmitMode.ASYNC_WAIT,
                    wait_timeout=timedelta(seconds=10),
                )

    def test_openapi_emitter_invalid_status_code(self, openapi_emitter):
        """Test behavior when response has non-200 status code"""
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            # Mock response with error status code
            mock_response = Mock(spec=Response)
            mock_response.status_code = 500
            mock_response.headers = {"traceparent": "test-trace-123"}
            mock_response.json.return_value = [
                {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,InvalidStatusCode,PROD)",
                    "datasetProfile": {},
                }
            ]
            mock_emit.return_value = mock_response

            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,InvalidStatusCode,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            )

            # Should not raise exception but log warning
            openapi_emitter.emit_mcp(
                item,
                emit_mode=EmitMode.ASYNC_WAIT,
                wait_timeout=timedelta(seconds=10),
            )

    def test_openapi_emitter_trace_failure(self, openapi_emitter):
        """Test handling of trace verification failures"""
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            test_urn = "urn:li:dataset:(urn:li:dataPlatform:mysql,TraceFailure,PROD)"

            # Create initial emit response
            emit_response = Mock(spec=Response)
            emit_response.status_code = 200
            emit_response.headers = {
                "traceparent": "00-00063609cb934b9d0d4e6a7d6d5e1234-1234567890abcdef-01"
            }
            emit_response.json.return_value = [{"urn": test_urn, "datasetProfile": {}}]

            # Create trace verification response
            trace_response = Mock(spec=Response)
            trace_response.status_code = 200
            trace_response.headers = {}
            trace_response.json.return_value = {
                test_urn: {
                    "datasetProfile": {
                        "success": False,
                        "error": "Failed to write to storage",
                        "primaryStorage": {"writeStatus": "ERROR"},
                        "searchStorage": {"writeStatus": "ERROR"},
                    }
                }
            }

            def side_effect(*args, **kwargs):
                if "trace/write" in args[0]:
                    return trace_response
                return emit_response

            mock_emit.side_effect = side_effect

            item = MetadataChangeProposalWrapper(
                entityUrn=test_urn,
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            )

            with pytest.raises(TraceValidationError) as exc_info:
                openapi_emitter.emit_mcp(
                    item,
                    emit_mode=EmitMode.ASYNC_WAIT,
                    wait_timeout=timedelta(seconds=10),
                )

            error_message = str(exc_info.value)

            # Check for key error message components
            assert "Unable to validate async write" in error_message
            assert "to DataHub GMS" in error_message
            assert "Failed to write to storage" in error_message
            assert "primaryStorage" in error_message
            assert "writeStatus" in error_message
            assert "'ERROR'" in error_message

            # Verify trace was actually called
            trace_calls = [
                call for call in mock_emit.call_args_list if "trace/write" in call[0][0]
            ]
            assert len(trace_calls) > 0
            assert "00063609cb934b9d0d4e6a7d6d5e1234" in trace_calls[0][0][0]

    def test_await_status_empty_trace_data(self, openapi_emitter):
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            openapi_emitter._await_status([], timedelta(seconds=10))
            assert not mock_emit._emit_generic.called

    def test_await_status_successful_completion(self, openapi_emitter):
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            trace = TraceData(
                trace_id="test-trace-id", data={"urn:li:dataset:test": ["status"]}
            )

            mock_response = Mock(
                json=lambda: {
                    "urn:li:dataset:test": {
                        "status": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                            "searchStorage": {"writeStatus": "TRACE_NOT_IMPLEMENTED"},
                        }
                    }
                }
            )
            mock_emit.return_value = mock_response

            openapi_emitter._await_status([trace], timedelta(seconds=10))
            assert not trace.data  # Should be empty after successful completion
            assert mock_emit.call_count == 1

    def test_await_status_unknown_keeps_polling(self, openapi_emitter):
        """UNKNOWN is not a committed primary write, so the wait polls again."""
        with (
            patch("datahub.emitter.rest_emitter.time.sleep"),
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
            ) as mock_emit,
        ):
            trace = TraceData(
                trace_id="test-trace-id", data={"urn:li:dataset:test": ["status"]}
            )
            responses = [
                {
                    "urn:li:dataset:test": {
                        "status": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "UNKNOWN"},
                            "searchStorage": {"writeStatus": "UNKNOWN"},
                        }
                    }
                },
                {
                    "urn:li:dataset:test": {
                        "status": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                            "searchStorage": {"writeStatus": "TRACE_NOT_IMPLEMENTED"},
                        }
                    }
                },
            ]

            def _response(*_args, **_kwargs):
                payload = responses.pop(0)
                return Mock(json=lambda: payload)

            mock_emit.side_effect = _response

            openapi_emitter._await_status([trace], timedelta(seconds=10))
            assert not trace.data
            assert mock_emit.call_count == 2
            assert responses == []

    def test_await_status_timeout(self, openapi_emitter):
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            trace = TraceData(
                trace_id="test-trace-id", data={"urn:li:dataset:test": ["status"]}
            )

            mock_response = Mock()
            mock_response.json.return_value = {
                "urn:li:dataset:test": {
                    "status": {
                        "success": True,
                        "primaryStorage": {"writeStatus": "PENDING"},
                        "searchStorage": {"writeStatus": "PENDING"},
                    }
                }
            }
            mock_emit.return_value = mock_response

            with pytest.raises(TraceTimeoutError) as exc_info:
                openapi_emitter._await_status([trace], timedelta(seconds=0.1))
            assert "Timeout waiting for async write completion" in str(exc_info.value)

    def test_await_status_caps_wait_for_trace_id_without_datahub_timestamp(
        self, openapi_emitter, caplog
    ):
        """A trace ID from outside DataHub cannot report failures, so waiting out wait_timeout
        for it would only delay the error."""
        with (
            patch("datahub.emitter.rest_emitter.time.sleep"),
            patch(
                "datahub.emitter.rest_emitter.TRACE_UNTIMESTAMPED_MAX_WAIT",
                timedelta(seconds=0.1),
            ),
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
            ) as mock_emit,
        ):
            trace = TraceData(
                trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
                data={"urn:li:dataset:test": ["status"]},
            )
            mock_emit.return_value = Mock(
                json=lambda: {
                    "urn:li:dataset:test": {
                        "status": {
                            "success": True,
                            "primaryStorage": {"writeStatus": "UNKNOWN"},
                            "searchStorage": {"writeStatus": "UNKNOWN"},
                        }
                    }
                }
            )

            with pytest.raises(TraceTimeoutError) as exc_info:
                openapi_emitter._await_status([trace], timedelta(seconds=3600))

            assert "no DataHub timestamp" in str(exc_info.value)
            assert "has no DataHub timestamp" in caplog.text

    def test_await_status_persistence_failure(self, openapi_emitter):
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            trace = TraceData(
                trace_id="test-trace-id", data={"urn:li:dataset:test": ["status"]}
            )

            mock_response = Mock()
            mock_response.json.return_value = {
                "urn:li:dataset:test": {
                    "status": {
                        "success": False,
                        "primaryStorage": {"writeStatus": "ERROR"},
                        "searchStorage": {"writeStatus": "PENDING"},
                    }
                }
            }
            mock_emit.return_value = mock_response

            with pytest.raises(TraceValidationError) as exc_info:
                openapi_emitter._await_status([trace], timedelta(seconds=10))
            assert "Persistence failure" in str(exc_info.value)

    @staticmethod
    def _search_lag_status() -> dict:
        return {
            "success": False,
            "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
            "searchStorage": {
                "writeStatus": "ERROR",
                "writeMessage": "Consumer has processed past the offset.",
            },
        }

    @staticmethod
    def _run_trace(
        emitter: DataHubRestEmitter,
        clock: "_FakeClock",
        polls: List[Dict[str, dict]],
        grace: timedelta = timedelta(seconds=1.5),
        written_ago: timedelta = timedelta(0),
    ) -> TraceData:
        """Await one trace whose server replies are `polls`, on `clock`."""
        trace = TraceData(
            trace_id=_trace_id_at(clock.current - written_ago),
            data={"urn:li:dataset:test": list(polls[0])},
        )
        replies = [{"urn:li:dataset:test": poll} for poll in polls]

        def _reply(*_args: Any, **_kwargs: Any) -> Mock:
            clock.calls += 1
            return Mock(json=lambda payload=replies.pop(0): payload)

        with (
            patch("datahub.emitter.rest_emitter.datetime", clock),
            patch("datahub.emitter.rest_emitter.time.sleep", side_effect=clock.sleep),
            patch("datahub.emitter.rest_emitter.TRACE_SEARCH_VISIBILITY_GRACE", grace),
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
                side_effect=_reply,
            ),
        ):
            emitter._await_status([trace], timedelta(seconds=600))
        return trace

    def test_await_status_waits_out_search_visibility_lag(self, openapi_emitter):
        """A written record whose search document is not visible yet is polled again.

        The first backoff is 2s; the wait must not stretch the 1.5s grace to it.
        """
        clock = _FakeClock()
        trace = self._run_trace(
            openapi_emitter,
            clock,
            [{"status": self._search_lag_status()}, {"status": _TRACE_DONE}],
        )
        assert not trace.data
        assert clock.calls == 2
        assert clock.sleeps == [1.5]

    def test_await_status_search_visibility_lag_fails_after_grace(
        self, openapi_emitter
    ):
        """A lag that outlasts the grace fails, after waiting only the grace."""
        clock = _FakeClock()
        with pytest.raises(TraceValidationError, match="still lagging after 2s"):
            self._run_trace(
                openapi_emitter, clock, [{"status": self._search_lag_status()}] * 5
            )
        assert clock.calls == 2
        assert clock.sleeps == [1.5]

    def test_await_status_search_visibility_grace_counts_from_the_wait(
        self, openapi_emitter
    ):
        """The grace starts when the wait began, not when lag is first seen."""
        clock = _FakeClock()
        with pytest.raises(TraceValidationError, match="still lagging after 30s"):
            self._run_trace(
                openapi_emitter,
                clock,
                [{"status": _TRACE_PENDING}] * 3
                + [{"status": self._search_lag_status()}] * 5,
                grace=timedelta(seconds=30),
            )
        # Lag first shows at 14s, after pending sleeps of 2, 4 and 8s, so 16s are left.
        assert clock.sleeps == [2.0, 4.0, 8.0, 16.0]

    def test_await_status_search_visibility_grace_survives_a_server_clock_behind(
        self, openapi_emitter
    ):
        """A write time from before the wait began can't use up the grace early."""
        clock = _FakeClock()
        trace = self._run_trace(
            openapi_emitter,
            clock,
            [{"status": self._search_lag_status()}, {"status": _TRACE_DONE}],
            written_ago=timedelta(seconds=120),
        )
        assert not trace.data
        assert clock.sleeps == [1.5]

    @pytest.mark.parametrize(
        "written_ago", [timedelta(days=2), timedelta(days=365 * 50)]
    )
    def test_await_status_search_visibility_grace_ignores_an_implausible_write_time(
        self, openapi_emitter: DataHubRestEmitter, written_ago: timedelta
    ) -> None:
        """A trace id that does not encode a recent write gets the full grace."""
        clock = _FakeClock()
        trace = self._run_trace(
            openapi_emitter,
            clock,
            [{"status": self._search_lag_status()}, {"status": _TRACE_DONE}],
            written_ago=written_ago,
        )
        assert not trace.data
        assert clock.sleeps == [1.5]

    def test_await_status_search_visibility_grace_ignores_a_server_clock_ahead(
        self, openapi_emitter
    ):
        """A write time in the future can't stretch the grace past the first poll's."""
        clock = _FakeClock()
        with pytest.raises(TraceValidationError):
            self._run_trace(
                openapi_emitter,
                clock,
                [{"status": self._search_lag_status()}] * 5,
                written_ago=timedelta(seconds=-60),
            )
        assert clock.sleeps == [1.5]

    def test_await_status_ended_lag_does_not_shorten_later_sleeps(
        self, openapi_emitter
    ):
        """After the lag clears, a record still pending keeps the normal backoff."""
        clock = _FakeClock()
        trace = self._run_trace(
            openapi_emitter,
            clock,
            [
                {"status": self._search_lag_status()},
                {"status": _TRACE_PENDING},
                {"status": _TRACE_PENDING},
                {"status": _TRACE_DONE},
            ],
        )
        assert not trace.data
        assert clock.sleeps == [1.5, 4.0, 8.0]

    def test_await_status_returning_lag_keeps_its_first_deadline(self, openapi_emitter):
        """A pending report between two lag reports does not restart the grace."""
        clock = _FakeClock()
        with pytest.raises(TraceValidationError):
            self._run_trace(
                openapi_emitter,
                clock,
                [
                    {"status": self._search_lag_status()},
                    {"status": _TRACE_PENDING},
                    {"status": self._search_lag_status()},
                    {"status": self._search_lag_status()},
                    {"status": _TRACE_DONE},
                ],
                grace=timedelta(seconds=10),
            )
        assert clock.calls == 4
        assert clock.sleeps == [2.0, 4.0, 4.0]

    def test_await_status_lag_then_real_error_fails_on_that_poll(self, openapi_emitter):
        failed = {
            "success": False,
            "primaryStorage": {"writeStatus": "ERROR"},
            "searchStorage": {"writeStatus": "ERROR", "writeMessage": "boom"},
        }
        clock = _FakeClock()
        with pytest.raises(TraceValidationError) as exc_info:
            self._run_trace(
                openapi_emitter,
                clock,
                [{"status": self._search_lag_status()}, {"status": failed}],
                grace=timedelta(seconds=30),
            )
        assert clock.calls == 2
        assert "boom" in str(exc_info.value)
        assert "still lagging" not in str(exc_info.value)

    def test_await_status_one_aspect_lags_while_another_is_written(
        self, openapi_emitter
    ):
        clock = _FakeClock()
        trace = self._run_trace(
            openapi_emitter,
            clock,
            [
                {"status": self._search_lag_status(), "ownership": _TRACE_DONE},
                {"status": _TRACE_DONE},
            ],
        )
        assert not trace.data
        assert clock.calls == 2

    def test_await_status_search_error_without_primary_write_fails_at_once(
        self, openapi_emitter
    ):
        """The grace applies only when the primary store holds the write."""
        status = self._search_lag_status()
        status["primaryStorage"] = {"writeStatus": "ERROR"}
        clock = _FakeClock()
        with pytest.raises(TraceValidationError):
            self._run_trace(
                openapi_emitter,
                clock,
                [{"status": status}] * 5,
                grace=timedelta(seconds=30),
            )
        assert clock.calls == 1

    def test_await_status_multiple_aspects(self, openapi_emitter):
        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
        ) as mock_emit:
            trace = TraceData(
                trace_id="test-trace-id",
                data={"urn:li:dataset:test": ["status", "schema"]},
            )

            mock_response = Mock()
            mock_response.json.return_value = {
                "urn:li:dataset:test": {
                    "status": {
                        "success": True,
                        "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                        "searchStorage": {"writeStatus": "ACTIVE_STATE"},
                    },
                    "schema": {
                        "success": True,
                        "primaryStorage": {"writeStatus": "HISTORIC_STATE"},
                        "searchStorage": {"writeStatus": "NO_OP"},
                    },
                }
            }
            mock_emit.return_value = mock_response

            openapi_emitter._await_status([trace], timedelta(seconds=10))
            assert not trace.data

    def test_await_status_logging(self, openapi_emitter):
        with (
            patch.object(logger, "debug") as mock_debug,
            patch.object(logger, "error") as mock_error,
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic"
            ) as mock_emit,
        ):
            # Test empty trace data logging
            openapi_emitter._await_status([], timedelta(seconds=10))
            mock_debug.assert_called_once_with("No trace data to verify")

            # Test error logging
            trace = TraceData(trace_id="test-id", data={"urn:test": ["status"]})
            mock_emit.side_effect = TraceValidationError("Test error")
            with pytest.raises(TraceValidationError):
                openapi_emitter._await_status([trace], timedelta(seconds=10))
            mock_error.assert_called_once()

    def test_openapi_emitter_same_url_different_methods(self, openapi_emitter):
        """Test handling of requests with same URL but different HTTP methods"""
        call_count = [0]

        def mock_side_effect(*args, **kwargs):
            mock_resp = Mock(spec=Response)
            mock_resp.status_code = 200
            mock_resp.headers = {
                "traceparent": f"00-trace-method-{call_count[0]}-abc-01"
            }
            mock_resp.json.return_value = [
                {"urn": "urn:li:dataset:test", "datasetProperties": {}}
            ]
            call_count[0] += 1
            return mock_resp

        with patch(
            "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
            side_effect=mock_side_effect,
        ) as mock_emit:
            items = [
                # POST requests for updating
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,UpdateMe{i},PROD)",
                    entityType="dataset",
                    aspectName="datasetProperties",
                    changeType=ChangeTypeClass.UPSERT,
                    aspect=DatasetProperties(name=f"Updated Dataset {i}"),
                )
                for i in range(2)
            ] + [
                # PATCH requests for fetching
                next(
                    iter(
                        DatasetPatchBuilder(
                            f"urn:li:dataset:(urn:li:dataPlatform:mysql,PatchMe{i},PROD)"
                        )
                        .set_qualified_name(f"PatchMe{i}")
                        .build()
                    )
                )
                for i in range(2)
            ]

            # Run the test
            result = openapi_emitter.emit_mcps(items)

            # Verify that we made 2 calls (one for each HTTP method)
            assert len(result) == 2
            assert mock_emit.call_count == 2

            # Check that calls were made with different methods but the same URL
            calls = {}
            for call in mock_emit.call_args_list:
                method = call[1]["method"]
                url = call[0][0]
                calls[(method, url)] = call

            assert (
                "post",
                f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false",
            ) in calls
            assert (
                "patch",
                f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false",
            ) in calls

    def test_openapi_emitter_mixed_method_chunking(self, openapi_emitter):
        """Test that chunking works correctly across different HTTP methods"""
        call_count = [0]

        def mock_side_effect(*args, **kwargs):
            mock_resp = Mock(spec=Response)
            mock_resp.status_code = 200
            mock_resp.headers = {
                "traceparent": f"00-trace-chunk-{call_count[0]}-abc-01"
            }
            mock_resp.json.return_value = [
                {"urn": "urn:li:dataset:test", "datasetProfile": {}}
            ]
            call_count[0] += 1
            return mock_resp

        with (
            patch(
                "datahub.emitter.rest_emitter.DataHubRestEmitter._emit_generic",
                side_effect=mock_side_effect,
            ) as mock_emit,
            patch("datahub.emitter.rest_emitter.BATCH_INGEST_MAX_PAYLOAD_LENGTH", 2),
        ):
            # Create more items than the chunk size for each method
            items = [
                # POST items (4 items, should create 2 chunks)
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,Dataset{i},PROD)",
                    entityType="dataset",
                    aspectName="datasetProfile",
                    changeType=ChangeTypeClass.UPSERT,
                    aspect=DatasetProfile(
                        rowCount=i, columnCount=15, timestampMillis=0
                    ),
                )
                for i in range(4)
            ] + [
                # PATCH items (3 items, should create 2 chunks)
                next(
                    iter(
                        DatasetPatchBuilder(
                            f"urn:li:dataset:(urn:li:dataPlatform:mysql,PatchMe{i},PROD)"
                        )
                        .set_qualified_name(f"PatchMe{i}")
                        .build()
                    )
                )
                for i in range(3)
            ]

            # Run the test with a smaller chunk size to force multiple chunks
            result = openapi_emitter.emit_mcps(items)

            # Should have 4 chunks total:
            # - 2 chunks for POST (4 items with max 2 per chunk)
            # - 2 chunks for PATCH (3 items with max 2 per chunk)
            assert len(result) == 4
            assert mock_emit.call_count == 4

            # Count the calls by method and verify chunking
            post_calls = [
                call for call in mock_emit.call_args_list if call[1]["method"] == "post"
            ]
            patch_calls = [
                call
                for call in mock_emit.call_args_list
                if call[1]["method"] == "patch"
            ]

            assert len(post_calls) == 2  # 2 chunks for POST
            assert len(patch_calls) == 2  # 2 chunks for PATCH

            # Verify first chunks have max size and last chunks have remainders
            post_payloads = [json.loads(call[1]["payload"]) for call in post_calls]
            patch_payloads = [json.loads(call[1]["payload"]) for call in patch_calls]

            assert len(post_payloads[0]) == 2
            assert len(post_payloads[1]) == 2
            assert len(patch_payloads[0]) == 2
            assert len(patch_payloads[1]) == 1

            # Verify all post calls are to the dataset endpoint
            for call in post_calls:
                assert (
                    call[0][0]
                    == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false"
                )

            # Verify all patch calls are to the dataset endpoint
            for call in patch_calls:
                assert (
                    call[0][0]
                    == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false"
                )

    def test_openapi_sync_full_emit_mode(self, openapi_emitter):
        """Test that SYNC_WAIT emit mode correctly sets async=false URL parameter and sync header"""

        # Create a test MCP
        test_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,sync_full,PROD)",
            aspect=DatasetProfile(
                rowCount=500,
                columnCount=10,
                timestampMillis=1626995099686,
            ),
        )

        # Test with SYNC_WAIT emit mode
        with (
            patch.object(openapi_emitter, "_emit_generic") as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            # Configure mock to return a simple response
            mock_response = Mock(spec=Response)
            mock_response.status_code = 200
            mock_response.headers = {}
            mock_response.json.return_value = []
            mock_emit.return_value = mock_response

            # Call emit_mcp with SYNC_WAIT mode
            openapi_emitter.emit_mcp(test_mcp, emit_mode=EmitMode.SYNC_WAIT)

            # Verify _emit_generic was called
            mock_emit.assert_called_once()

            # Check URL contains async=false
            url = mock_emit.call_args[0][0]
            assert "async=false" in url

            # Check payload contains the synchronization header
            payload = mock_emit.call_args[1]["payload"]
            # Convert payload to dict if it's a JSON string
            if isinstance(payload, str):
                payload = json.loads(payload)

            # Verify the headers in the payload
            assert isinstance(payload, list)
            assert len(payload) > 0
            assert "headers" in payload[0]["datasetProfile"]
            assert (
                payload[0]["datasetProfile"]["headers"].get(
                    "X-DataHub-Sync-Index-Update"
                )
                == "true"
            )

    def test_config_cache_ttl(self, mock_session, mock_response):
        """Test that config is cached and respects TTL"""
        mock_session.get.return_value = mock_response

        # Create emitter with 2 second TTL
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT, server_config_refresh_interval=2
        )
        emitter._session = mock_session

        # First call should fetch from server
        config1 = emitter.fetch_server_config()
        assert mock_session.get.call_count == 1

        # Second call within TTL should use cache
        config2 = emitter.fetch_server_config()
        assert mock_session.get.call_count == 1  # Still 1, not 2
        assert config1 is config2  # Same object reference

        # Wait for TTL to expire
        time.sleep(2.1)

        # Next call should fetch from server again
        emitter.fetch_server_config()
        assert mock_session.get.call_count == 2

    def test_config_cache_default_ttl(self, mock_session, mock_response):
        """Test that default TTL is 60 seconds"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        assert emitter._server_config_refresh_interval is None

    def test_config_cache_manual_invalidation(self, mock_session, mock_response):
        """Test manual cache invalidation"""
        mock_session.get.return_value = mock_response

        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT, server_config_refresh_interval=60
        )
        emitter._session = mock_session

        # First call fetches from server
        emitter.fetch_server_config()
        assert mock_session.get.call_count == 1

        # Second call uses cache
        emitter.fetch_server_config()
        assert mock_session.get.call_count == 1

        # Invalidate cache
        emitter.invalidate_config_cache()

        # Next call should fetch from server
        emitter.fetch_server_config()
        assert mock_session.get.call_count == 2

    def test_config_cache_with_pre_set_config(self):
        """Test that pre-set config doesn't trigger fetch"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)

        # Manually set config without fetch time
        test_config = RestServiceConfig(raw_config={"noCode": "true", "test": "value"})
        emitter._server_config = test_config

        # Mock session to ensure it's not called
        with patch.object(emitter._session, "get") as mock_get:
            config = emitter.fetch_server_config()

            # Should not have made any HTTP calls
            mock_get.assert_not_called()

            # Should return the pre-set config
            assert config is test_config

    def test_config_cache_with_connection_error(self, mock_session):
        """Test that failed fetches don't affect cache"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        emitter._session = mock_session

        # First call fails
        mock_session.get.side_effect = ConfigurationError("Connection failed")

        with pytest.raises(ConfigurationError):
            emitter.fetch_server_config()
        assert mock_session.get.call_count == 1

        # Cache should still be empty
        assert emitter._server_config is None
        assert emitter._config_fetch_time is None

        # Fix the error and set up successful response
        mock_session.get.side_effect = None
        mock_response = Mock(
            status_code=200, json=lambda: {"noCode": "true", "test": "value"}
        )
        mock_session.get.return_value = mock_response

        # Second call should still hit server (no cache from failed attempt)
        config = emitter.fetch_server_config()
        assert mock_session.get.call_count == 2
        assert config is not None

    @pytest.mark.parametrize(
        "status_code, expected_message",
        [
            (
                401,
                f"Unable to connect to {MOCK_GMS_ENDPOINT}/config - got an authentication error: denied.",
            ),
            (
                503,
                f"Unable to connect to {MOCK_GMS_ENDPOINT}/config with status_code: 503.",
            ),
        ],
    )
    def test_fetch_server_config_error_carries_status_code(
        self, status_code, expected_message
    ):
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        response = Mock(spec=Response, status_code=status_code, text="denied")

        with (
            patch.object(Session, "get", return_value=response),
            pytest.raises(ConfigurationError) as excinfo,
        ):
            emitter.fetch_server_config()

        assert isinstance(excinfo.value, ServerConfigFetchError)
        assert excinfo.value.status_code == status_code
        assert str(excinfo.value).startswith(expected_message)

    def test_graph_test_connection_error_carries_status_code(self):
        graph = DataHubGraph(DatahubClientConfig(server=MOCK_GMS_ENDPOINT))
        response = Mock(spec=Response, status_code=503, text="")

        with (
            patch.object(Session, "get", return_value=response),
            pytest.raises(ServerConfigFetchError) as excinfo,
        ):
            graph.test_connection()

        assert excinfo.value.status_code == 503

    def test_server_config_fetch_error_survives_pickle(self):
        error = ServerConfigFetchError("Unable to connect", 503)

        restored = pickle.loads(pickle.dumps(error))

        assert isinstance(restored, ServerConfigFetchError)
        assert (str(restored), restored.status_code) == ("Unable to connect", 503)

    def test_config_property_uses_fetch_method(self, mock_session, mock_response):
        """Test that server_config property uses fetch_server_config method"""
        mock_session.get.return_value = mock_response

        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        emitter._session = mock_session

        # Access via property
        with patch.object(
            emitter, "fetch_server_config", wraps=emitter.fetch_server_config
        ) as mock_fetch:
            config = emitter.server_config
            mock_fetch.assert_called_once()
            assert config is not None

    def test_config_cache_multiple_emitters(self, mock_session, mock_response):
        """Test that each emitter has its own cache"""
        mock_session.get.return_value = mock_response

        emitter1 = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        emitter1._session = mock_session

        emitter2 = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        # Create a separate mock for emitter2
        mock_session2 = Mock()
        mock_session2.get.return_value = mock_response
        emitter2._session = mock_session2

        # Each emitter should make its own call
        config1 = emitter1.fetch_server_config()
        config2 = emitter2.fetch_server_config()

        assert mock_session.get.call_count == 1
        assert mock_session2.get.call_count == 1

        # Configs should be different objects
        assert config1 is not config2

    def test_config_cache_custom_ttl(self, mock_session, mock_response):
        """Test creating emitter with custom TTL"""
        mock_session.get.return_value = mock_response

        # Create with 5 minute TTL
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT, server_config_refresh_interval=300
        )
        emitter._session = mock_session

        assert emitter._server_config_refresh_interval == 300

        # Fetch config
        emitter.fetch_server_config()
        assert mock_session.get.call_count == 1

        # After 1 minute, should still use cache
        # Simulate time passing by manipulating _config_fetch_time
        emitter._config_fetch_time = time.time() - 60  # 1 minute ago

        emitter.fetch_server_config()
        assert mock_session.get.call_count == 1  # Still cached

        # After 6 minutes, should fetch again
        emitter._config_fetch_time = time.time() - 360  # 6 minutes ago

        emitter.fetch_server_config()
        assert mock_session.get.call_count == 2  # Fetched again

    def test_unicode_character_emission(self):
        """Test that unicode characters are properly escaped"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)

        # Create MCP with unicode characters in dataset properties
        test_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,UnicodeTest,PROD)",
            aspect=DatasetProperties(
                name="Test Dataset with émojis 🚀 and spëcial chars ñ",
                description="Dataset with unicode: café, naïve, résumé, 中文, العربية",
            ),
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            emitter.emit_mcp(test_mcp)

            # Verify _emit_generic was called
            mock_emit.assert_called_once()

            # Get the payload and verify unicode escaping
            payload = mock_emit.call_args[0][1]  # Second positional argument

            # unicode escapes are double-escaped within the JSON structure
            assert "\\\\u00e9" in payload  # é (double-escaped)
            assert (
                "\\\\ud83d\\\\ude80" in payload
            )  # 🚀 rocket emoji as UTF-16 surrogate pair (double-escaped)
            assert "\\\\u00eb" in payload  # ë (double-escaped)
            assert "\\\\u00f1" in payload  # ñ (double-escaped)
            assert "\\\\u4e2d\\\\u6587" in payload  # 中文 (double-escaped)

            # ASCII characters should remain unescaped
            assert "Test Dataset" in payload
            assert "Dataset with unicode" in payload

    def test_preserve_unicode_escapes_function_directly(self):
        """Test the preserve_unicode_escapes function with various unicode scenarios"""
        # Test simple unicode characters
        test_dict = {
            "name": "Café",
            "description": "naïve résumé",
            "emoji": "Hello 👋 World 🌍",
            "chinese": "你好世界",
            "arabic": "مرحبا بالعالم",
            "nested": {
                "field": "spëciàl chàrs",
                "list": ["item1", "itëm2 🚀", "中文项目"],
            },
        }

        result = preserve_unicode_escapes(test_dict)

        # Verify unicode escaping - check the actual dictionary values
        assert result["name"] == "Caf\\u00e9"  # é
        assert result["description"] == "na\\u00efve r\\u00e9sum\\u00e9"  # ï, é
        assert result["emoji"] == "Hello \\u1f44b World \\u1f30d"  # 👋 🌍
        assert result["chinese"] == "\\u4f60\\u597d\\u4e16\\u754c"  # 你好世界
        assert result["nested"]["field"] == "sp\\u00ebci\\u00e0l ch\\u00e0rs"  # ë, à, à
        assert result["nested"]["list"][1] == "it\\u00ebm2 \\u1f680"  # ë, 🚀
        assert result["nested"]["list"][2] == "\\u4e2d\\u6587\\u9879\\u76ee"  # 中文项目

        # ASCII should remain unchanged
        assert result["nested"]["list"][0] == "item1"  # Pure ASCII

    def test_emit_mcp_delete_functionality(self):
        """Test that MCP delete operations use correct URL and payload format"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)

        # Test Case 1: Delete with key aspect (should succeed)
        delete_mcp_key_aspect = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)",
            entityType="dataset",
            aspectName="datasetKey",  # This is a key aspect
            changeType=ChangeTypeClass.DELETE,
            aspect=None,  # No aspect data needed for delete
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            emitter.emit_mcp(delete_mcp_key_aspect)

            # Verify _emit_generic was called once
            mock_emit.assert_called_once()

            # Check that delete URL format was used
            url = mock_emit.call_args[0][0]
            assert url == f"{MOCK_GMS_ENDPOINT}/entities?action=delete"

            # Check that delete payload format was used (just URN)
            payload = mock_emit.call_args[0][1]
            payload_dict = json.loads(payload)
            expected_payload = {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)"
            }
            assert payload_dict == expected_payload

        # Test Case 2: Delete with non-key aspect (should log error and return)
        delete_mcp_non_key_aspect = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)",
            entityType="dataset",
            aspectName="datasetProperties",  # This is NOT a key aspect
            changeType=ChangeTypeClass.DELETE,
            aspect=None,
        )

        with (
            patch.object(emitter, "_emit_generic") as mock_emit,
        ):
            try:
                emitter.emit_mcp(delete_mcp_non_key_aspect)
            except OperationalError as e:
                assert e.message == (
                    "Delete not supported for non key aspect: datasetProperties for urn: "
                    "urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)"
                )

            # Verify _emit_generic was NOT called
            mock_emit.assert_not_called()

    def test_emit_mcp_delete_vs_upsert_different_urls(self):
        """Test that delete and upsert operations use different URLs"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)

        # Create delete MCP
        delete_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)",
            entityType="dataset",
            aspectName="datasetKey",
            changeType=ChangeTypeClass.DELETE,
            aspect=None,
        )

        # Create upsert MCP
        upsert_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,UpsertTest,PROD)",
            entityType="dataset",
            aspectName="datasetProperties",
            changeType=ChangeTypeClass.UPSERT,
            aspect=DatasetProperties(name="Test Dataset"),
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)

            # Test delete
            emitter.emit_mcp(delete_mcp)
            delete_url = mock_emit.call_args[0][0]

            # Reset mock
            mock_emit.reset_mock()

            # Test upsert
            emitter.emit_mcp(upsert_mcp)
            upsert_url = mock_emit.call_args[0][0]

            # Verify different URLs were used
            assert delete_url == f"{MOCK_GMS_ENDPOINT}/entities?action=delete"
            assert upsert_url == f"{MOCK_GMS_ENDPOINT}/aspects?action=ingestProposal"
            assert delete_url != upsert_url

    def test_emit_mcp_delete_payload_structure(self):
        """Test that delete payload has correct structure compared to upsert"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)

        # Create delete MCP
        delete_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)",
            entityType="dataset",
            aspectName="datasetKey",
            changeType=ChangeTypeClass.DELETE,
            aspect=None,
        )

        # Create upsert MCP for comparison
        upsert_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,UpsertTest,PROD)",
            entityType="dataset",
            aspectName="datasetProperties",
            changeType=ChangeTypeClass.UPSERT,
            aspect=DatasetProperties(name="Test Dataset"),
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)

            # Test delete payload
            emitter.emit_mcp(delete_mcp)
            delete_payload = json.loads(mock_emit.call_args[0][1])

            # Reset mock
            mock_emit.reset_mock()

            # Test upsert payload
            emitter.emit_mcp(upsert_mcp)
            upsert_payload = json.loads(mock_emit.call_args[0][1])

            # Verify delete payload structure
            assert "urn" in delete_payload
            assert (
                delete_payload["urn"]
                == "urn:li:dataset:(urn:li:dataPlatform:mysql,DeleteTest,PROD)"
            )
            assert (
                "proposal" not in delete_payload
            )  # Should not have proposal for delete
            assert "async" not in delete_payload  # Should not have async for delete

            # Verify upsert payload structure (for comparison)
            assert "proposal" in upsert_payload
            assert "async" in upsert_payload
            assert "urn" not in upsert_payload  # URN is inside proposal for upsert

    def test_emit_mcp_delete_with_key_aspects_only(self):
        """Test that delete only works with key aspects from KEY_ASPECTS"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)

        # Test with a known key aspect (should work)
        key_aspect = next(iter(KEY_ASPECT_NAMES))  # Get first key aspect
        delete_mcp_key = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,KeyAspectTest,PROD)",
            entityType="dataset",
            aspectName=key_aspect,
            changeType=ChangeTypeClass.DELETE,
            aspect=None,
        )

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            emitter.emit_mcp(delete_mcp_key)

            # Should have called _emit_generic
            mock_emit.assert_called_once()

            # Verify URL and payload
            url = mock_emit.call_args[0][0]
            payload = json.loads(mock_emit.call_args[0][1])

            assert url == f"{MOCK_GMS_ENDPOINT}/entities?action=delete"
            assert payload == {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,KeyAspectTest,PROD)"
            }

        # Test with a non-key aspect (should fail)
        non_key_aspects = ["datasetProperties", "datasetProfile", "status"]
        for aspect_name in non_key_aspects:
            if aspect_name not in KEY_ASPECTS:  # Ensure it's actually not a key aspect
                delete_mcp_non_key = MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,NonKeyAspectTest,PROD)",
                    entityType="dataset",
                    aspectName=aspect_name,
                    changeType=ChangeTypeClass.DELETE,
                    aspect=None,
                )

                with (
                    patch.object(emitter, "_emit_generic") as mock_emit,
                ):
                    try:
                        emitter.emit_mcp(delete_mcp_non_key)
                    except OperationalError as e:
                        assert (
                            f"Delete not supported for non key aspect: {aspect_name} for urn: "
                            "urn:li:dataset:(urn:li:dataPlatform:mysql,NonKeyAspectTest,PROD)"
                        ) == e.message

                    # Should NOT have called _emit_generic
                    mock_emit.assert_not_called()

                    # Reset for next iteration
                    mock_emit.reset_mock()
                break  # Only need to test one non-key aspect


class TestTraceDataReturn:
    """Tests for emit_mcp() and emit_mcps() returning TraceData objects."""

    @pytest.fixture
    def openapi_emitter(self) -> DataHubRestEmitter:
        openapi_emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
        openapi_emitter._server_config = RestServiceConfig(
            raw_config={
                "versions": {
                    "acryldata/datahub": {
                        "version": "v1.0.1rc0"  # Supports OpenApi & Tracing
                    }
                }
            }
        )
        return openapi_emitter

    @pytest.fixture
    def restli_emitter(self) -> DataHubRestEmitter:
        return DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)

    def test_emit_mcp_returns_trace_data_openapi(self, openapi_emitter):
        """Test that emit_mcp() returns TraceData when trace header is present (OpenAPI)."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {
            "traceparent": "00-00063609cb934b9d0d4e6a7d6d5e1234-1234567890abcdef-01"
        }
        mock_response.json.return_value = [
            {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                "datasetProfile": {},
            }
        ]

        with patch.object(openapi_emitter, "_emit_generic", return_value=mock_response):
            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)",
                aspect=DatasetProfile(
                    rowCount=2000,
                    columnCount=15,
                    timestampMillis=1626995099686,
                ),
            )

            result = openapi_emitter.emit_mcp(item, emit_mode=EmitMode.SYNC_PRIMARY)

            assert result is not None
            assert isinstance(result, TraceData)
            assert result.trace_id == "00063609cb934b9d0d4e6a7d6d5e1234"
            assert (
                "urn:li:dataset:(urn:li:dataPlatform:mysql,User.UserAccount,PROD)"
                in result.data
            )

    def test_emit_mcp_returns_trace_data_restli(self, restli_emitter):
        """Test that emit_mcp() returns TraceData when trace header is present (REST.Li)."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {
            "traceparent": "00-00063609cb934b9d0d4e6a7d6d5e9999-abcdef1234567890-01"
        }
        mock_response.json.return_value = {"value": "success"}

        with patch.object(restli_emitter, "_emit_generic", return_value=mock_response):
            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,Test.Table,PROD)",
                aspect=Status(removed=False),
            )

            result = restli_emitter.emit_mcp(item, emit_mode=EmitMode.SYNC_PRIMARY)

            assert result is not None
            assert isinstance(result, TraceData)
            assert result.trace_id == "00063609cb934b9d0d4e6a7d6d5e9999"
            assert (
                "urn:li:dataset:(urn:li:dataPlatform:mysql,Test.Table,PROD)"
                in result.data
            )
            assert (
                "status"
                in result.data[
                    "urn:li:dataset:(urn:li:dataPlatform:mysql,Test.Table,PROD)"
                ]
            )

    def test_emit_mcp_returns_none_when_no_trace_header(self, openapi_emitter):
        """Test that emit_mcp() returns None when trace header is missing (no warning for SYNC_PRIMARY)."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}  # No traceparent header
        mock_response.json.return_value = [
            {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,NoTrace,PROD)",
                "status": {},
            }
        ]

        with patch.object(openapi_emitter, "_emit_generic", return_value=mock_response):
            item = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,NoTrace,PROD)",
                aspect=Status(removed=False),
            )

            # SYNC_PRIMARY mode should not warn when trace header is missing
            result = openapi_emitter.emit_mcp(item, emit_mode=EmitMode.SYNC_PRIMARY)

            assert result is None

    def test_emit_mcps_returns_list_of_trace_data(self, openapi_emitter):
        """Test that emit_mcps() returns a list of TraceData objects."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {"traceparent": "00-trace123-abc-01"}
        mock_response.json.return_value = [
            {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,Batch1,PROD)",
                "status": {},
            },
            {
                "urn": "urn:li:dataset:(urn:li:dataPlatform:mysql,Batch2,PROD)",
                "status": {},
            },
        ]

        with patch.object(openapi_emitter, "_emit_generic", return_value=mock_response):
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,Batch{i},PROD)",
                    aspect=Status(removed=False),
                )
                for i in range(1, 3)
            ]

            result = openapi_emitter.emit_mcps(items, emit_mode=EmitMode.SYNC_PRIMARY)

            assert isinstance(result, list)
            assert len(result) == 1  # Single batch
            assert all(isinstance(trace, TraceData) for trace in result)
            assert result[0].trace_id == "trace123"

    def test_emit_mcps_returns_multiple_trace_data_for_chunked_batches(
        self, openapi_emitter
    ):
        """Test that emit_mcps() returns multiple TraceData when batches are chunked."""
        # Note: traceparent format is "00-{trace_id}-{span_id}-{flags}"
        # The trace_id extractor takes the second part when split by '-'
        trace_ids = ["tracechunk0001", "tracechunk0002"]
        call_count = [0]

        def side_effect(*args, **kwargs):
            mock_resp = Mock(spec=Response)
            mock_resp.status_code = 200
            mock_resp.headers = {"traceparent": f"00-{trace_ids[call_count[0]]}-abc-01"}
            mock_resp.json.return_value = [
                {
                    "urn": f"urn:li:dataset:(urn:li:dataPlatform:mysql,Item{call_count[0]},PROD)",
                    "status": {},
                }
            ]
            call_count[0] += 1
            return mock_resp

        with (
            patch.object(openapi_emitter, "_emit_generic", side_effect=side_effect),
            patch("datahub.emitter.rest_emitter.BATCH_INGEST_MAX_PAYLOAD_LENGTH", 2),
        ):
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,Item{i},PROD)",
                    aspect=Status(removed=False),
                )
                for i in range(4)  # Will create 2 chunks with max 2 items each
            ]

            result = openapi_emitter.emit_mcps(items, emit_mode=EmitMode.SYNC_PRIMARY)

            assert isinstance(result, list)
            assert len(result) == 2  # Two chunks
            assert result[0].trace_id == "tracechunk0001"
            assert result[1].trace_id == "tracechunk0002"

    def test_emit_mcps_returns_empty_list_for_no_traces(self, openapi_emitter):
        """Test that emit_mcps() returns empty list when no trace headers are present (no warning for SYNC_PRIMARY)."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}  # No traceparent
        mock_response.json.return_value = []

        with patch.object(openapi_emitter, "_emit_generic", return_value=mock_response):
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn="urn:li:dataset:(urn:li:dataPlatform:mysql,NoTrace,PROD)",
                    aspect=Status(removed=False),
                )
            ]

            # SYNC_PRIMARY mode should not warn when trace header is missing
            result = openapi_emitter.emit_mcps(items, emit_mode=EmitMode.SYNC_PRIMARY)

            assert isinstance(result, list)
            assert len(result) == 0

    def test_emit_mcps_restli_returns_trace_data(self, restli_emitter):
        """Test that emit_mcps() with REST.Li returns TraceData objects."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        # Note: traceparent format is "00-{trace_id}-{span_id}-{flags}"
        # The trace_id extractor takes the second part when split by '-'
        mock_response.headers = {"traceparent": "00-restlitraceid123456-abc-01"}
        mock_response.json.return_value = {"value": "success"}

        with patch.object(restli_emitter, "_emit_generic", return_value=mock_response):
            items = [
                MetadataChangeProposalWrapper(
                    entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:mysql,RestLi{i},PROD)",
                    aspect=Status(removed=False),
                )
                for i in range(2)
            ]

            result = restli_emitter.emit_mcps(items, emit_mode=EmitMode.SYNC_PRIMARY)

            assert isinstance(result, list)
            assert len(result) == 1
            assert result[0].trace_id == "restlitraceid123456"


class TestGetTraceStatus:
    """Tests for the get_trace_status() method."""

    @pytest.fixture
    def emitter_with_tracing(self) -> DataHubRestEmitter:
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
        emitter._server_config = RestServiceConfig(
            raw_config={
                "versions": {
                    "acryldata/datahub": {
                        "version": "v1.0.1rc0"  # Supports API Tracing
                    }
                }
            }
        )
        return emitter

    @pytest.fixture
    def emitter_without_tracing(self) -> DataHubRestEmitter:
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
        emitter._server_config = RestServiceConfig(
            raw_config={
                "versions": {
                    "acryldata/datahub": {
                        "version": "v0.9.0"  # Does NOT support API Tracing
                    }
                }
            }
        )
        return emitter

    def test_get_trace_status_returns_status_dict(self, emitter_with_tracing):
        """Test that get_trace_status() returns status dict when server supports tracing."""
        expected_status = {
            "urn:li:dataset:(urn:li:dataPlatform:mysql,Test,PROD)": {
                "status": {
                    "success": True,
                    "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                    "searchStorage": {"writeStatus": "ACTIVE_STATE"},
                }
            }
        }

        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.json.return_value = expected_status

        with patch.object(
            emitter_with_tracing, "_emit_generic", return_value=mock_response
        ):
            trace = TraceData(
                trace_id="test-trace-id",
                data={
                    "urn:li:dataset:(urn:li:dataPlatform:mysql,Test,PROD)": ["status"]
                },
            )

            result = emitter_with_tracing.get_trace_status(trace)

            assert result == expected_status

    def test_get_trace_status_returns_none_when_no_tracing_support(
        self, emitter_without_tracing
    ):
        """Test that get_trace_status() returns None when server doesn't support tracing."""
        with patch.object(logger, "warning") as mock_warning:
            trace = TraceData(
                trace_id="test-trace-id",
                data={
                    "urn:li:dataset:(urn:li:dataPlatform:mysql,Test,PROD)": ["status"]
                },
            )

            result = emitter_without_tracing.get_trace_status(trace)

            assert result is None
            mock_warning.assert_called_once_with(
                "get_trace_status() is only available with a newer GMS version that supports API tracing."
            )

    def test_get_trace_status_only_errors_parameter(self, emitter_with_tracing):
        """Test that get_trace_status() correctly passes only_include_errors parameter."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.json.return_value = {}

        with patch.object(
            emitter_with_tracing, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            trace = TraceData(
                trace_id="test-trace-123",
                data={"urn:li:dataset:test": ["status"]},
            )

            emitter_with_tracing.get_trace_status(trace, only_include_errors=True)

            # Check the URL contains the correct parameters
            call_url = mock_emit.call_args[0][0]
            assert "onlyIncludeErrors=true" in call_url

    def test_get_trace_status_detailed_parameter(self, emitter_with_tracing):
        """Test that get_trace_status() correctly passes detailed parameter."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.json.return_value = {}

        with patch.object(
            emitter_with_tracing, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            trace = TraceData(
                trace_id="test-trace-456",
                data={"urn:li:dataset:test": ["status"]},
            )

            emitter_with_tracing.get_trace_status(trace, detailed=False)

            # Check the URL contains the correct parameters
            call_url = mock_emit.call_args[0][0]
            assert "detailed=false" in call_url

    def test_get_trace_status_uses_trace_data(self, emitter_with_tracing):
        """Test that get_trace_status() sends the trace data as payload."""
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.json.return_value = {}

        with patch.object(
            emitter_with_tracing, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            trace_data_dict = {
                "urn:li:dataset:(urn:li:dataPlatform:mysql,Test1,PROD)": [
                    "status",
                    "schema",
                ],
                "urn:li:dataset:(urn:li:dataPlatform:mysql,Test2,PROD)": ["ownership"],
            }
            trace = TraceData(
                trace_id="multi-aspect-trace",
                data=trace_data_dict,
            )

            emitter_with_tracing.get_trace_status(trace)

            # Check the payload contains the trace data
            call_payload = mock_emit.call_args[1]["payload"]
            assert call_payload == trace_data_dict

    def test_get_trace_status_returns_none_when_no_server_config(self):
        """Test that get_trace_status() returns None when server config is not loaded."""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
        # Don't set _server_config

        with patch.object(logger, "warning") as mock_warning:
            trace = TraceData(
                trace_id="test-trace-id",
                data={"urn:li:dataset:test": ["status"]},
            )

            result = emitter.get_trace_status(trace)

            assert result is None
            mock_warning.assert_called_once()

    def test_get_trace_status_returns_none_when_server_config_is_none(self):
        """Test that get_trace_status() returns None when server config is explicitly None."""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
        emitter._server_config = None  # type: ignore[assignment]

        with patch.object(logger, "warning") as mock_warning:
            trace = TraceData(
                trace_id="test-trace-id",
                data={"urn:li:dataset:test": ["status"]},
            )

            result = emitter.get_trace_status(trace)

            assert result is None
            mock_warning.assert_called_once()


class TestOpenApiModeSelection:
    @pytest.mark.parametrize("client_mode", [ClientMode.SDK, ClientMode.MCP])
    def test_sdk_client_mode_no_env_var(self, mock_session, mock_response, client_mode):
        """Test that SDK and MCP client modes default to OpenAPI when no env var is present"""
        mock_session.get.return_value = mock_response

        # Ensure no env vars
        with patch.dict(os.environ, {}, clear=True):
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, client_mode=client_mode)
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is True

    def test_non_sdk_client_mode_no_env_var(self, mock_session, mock_response):
        """Test that non-SDK client modes default to RestLi when no env var is present"""
        mock_session.get.return_value = mock_response

        # Ensure no env vars
        with patch.dict(os.environ, {}, clear=True):
            # Test INGESTION mode
            emitter = DataHubRestEmitter(
                MOCK_GMS_ENDPOINT, client_mode=ClientMode.INGESTION
            )
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is False

            # Test CLI mode
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, client_mode=ClientMode.CLI)
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is False

    def test_env_var_restli_overrides_sdk_mode(self, mock_session, mock_response):
        """Test that env var set to RESTLI overrides SDK client mode default"""
        mock_session.get.return_value = mock_response

        with (
            patch.dict(
                os.environ,
                {"DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT": "RESTLI"},
                clear=True,
            ),
            patch(
                "datahub.emitter.rest_emitter.DEFAULT_REST_EMITTER_ENDPOINT",
                RestSinkEndpoint.RESTLI,
            ),
        ):
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, client_mode=ClientMode.SDK)
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is False

    def test_env_var_openapi_any_client_mode(self, mock_session, mock_response):
        """Test that env var set to OPENAPI enables OpenAPI for any client mode"""
        mock_session.get.return_value = mock_response

        with (
            patch.dict(
                os.environ,
                {"DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT": "OPENAPI"},
                clear=True,
            ),
            patch(
                "datahub.emitter.rest_emitter.DEFAULT_REST_EMITTER_ENDPOINT",
                RestSinkEndpoint.OPENAPI,
            ),
        ):
            # Test INGESTION mode
            emitter = DataHubRestEmitter(
                MOCK_GMS_ENDPOINT, client_mode=ClientMode.INGESTION
            )
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is True

            # Test CLI mode
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, client_mode=ClientMode.CLI)
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is True

            # Test SDK mode
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, client_mode=ClientMode.SDK)
            emitter._session = mock_session
            emitter.test_connection()
            assert emitter._openapi_ingestion is True

    def test_constructor_param_true_overrides_all(self):
        """Test that explicit constructor parameter True overrides all other settings"""
        with (
            patch.dict(
                os.environ,
                {"DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT": "RESTLI"},
                clear=True,
            ),
            patch(
                "datahub.emitter.rest_emitter.DEFAULT_REST_EMITTER_ENDPOINT",
                RestSinkEndpoint.RESTLI,
            ),
        ):
            # Even with env var and non-SDK mode, constructor param should win
            emitter = DataHubRestEmitter(
                MOCK_GMS_ENDPOINT,
                client_mode=ClientMode.INGESTION,
                openapi_ingestion=True,
            )
            assert emitter._openapi_ingestion is True

    def test_constructor_param_false_overrides_all(self):
        """Test that explicit constructor parameter False overrides all other settings"""
        with (
            patch.dict(
                os.environ,
                {"DATAHUB_REST_EMITTER_DEFAULT_ENDPOINT": "OPENAPI"},
                clear=True,
            ),
            patch(
                "datahub.emitter.rest_emitter.DEFAULT_REST_EMITTER_ENDPOINT",
                RestSinkEndpoint.OPENAPI,
            ),
        ):
            # Even with env var and SDK mode, constructor param should win
            emitter = DataHubRestEmitter(
                MOCK_GMS_ENDPOINT, client_mode=ClientMode.SDK, openapi_ingestion=False
            )
            assert emitter._openapi_ingestion is False

    def test_debug_logging(self, mock_session, mock_response):
        """Test that debug logging is called with correct protocol information"""
        mock_session.get.return_value = mock_response

        with patch("datahub.emitter.rest_emitter.logger") as mock_logger:
            # Test OpenAPI logging
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
            emitter._session = mock_session
            emitter.test_connection()
            mock_logger.debug.assert_any_call("Using OpenAPI for ingestion.")

            # Test RestLi logging
            mock_logger.reset_mock()
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
            emitter._session = mock_session
            emitter.test_connection()
            mock_logger.debug.assert_any_call("Using Restli for ingestion.")


class TestOpenApiIntegration:
    def test_sdk_mode_uses_openapi_by_default(self, mock_session, mock_response):
        """Test that SDK mode uses OpenAPI by default for emit_mcp"""
        mock_session.get.return_value = mock_response

        with patch.dict("os.environ", {}, clear=True):
            emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, client_mode=ClientMode.SDK)
            emitter._session = mock_session
            emitter.test_connection()

            # Verify _openapi_ingestion was set correctly
            assert emitter._openapi_ingestion is True

            # Create test MCP
            test_mcp = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,sdk,PROD)",
                aspect=Status(removed=False),
            )

            # Mock _emit_generic to inspect what URL is used
            mock_emit_response = Mock(spec=Response)
            mock_emit_response.status_code = 200
            mock_emit_response.headers = {}
            mock_emit_response.json.return_value = []

            with (
                patch.object(
                    emitter, "_emit_generic", return_value=mock_emit_response
                ) as mock_emit,
                warnings.catch_warnings(),
            ):
                warnings.simplefilter("ignore", APITracingWarning)
                emitter.emit_mcp(test_mcp)

                # Check that OpenAPI URL format was used
                mock_emit.assert_called_once()
                url = mock_emit.call_args[0][0]
                assert "openapi" in url
                assert url.startswith(f"{MOCK_GMS_ENDPOINT}/openapi")

    def test_ingestion_mode_uses_restli_by_default(self, mock_session, mock_response):
        """Test that INGESTION mode uses RestLi by default for emit_mcp"""
        mock_session.get.return_value = mock_response

        with patch.dict("os.environ", {}, clear=True):
            emitter = DataHubRestEmitter(
                MOCK_GMS_ENDPOINT, client_mode=ClientMode.INGESTION
            )
            emitter._session = mock_session
            emitter.test_connection()

            # Verify _openapi_ingestion was set correctly
            assert emitter._openapi_ingestion is False

            # Create test MCP
            test_mcp = MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,ingestion,PROD)",
                aspect=Status(removed=False),
            )

            # Mock _emit_generic to inspect what URL is used
            mock_emit_response = Mock(spec=Response)
            mock_emit_response.status_code = 200
            mock_emit_response.headers = {}
            mock_emit_response.json.return_value = {"value": "success"}

            with (
                patch.object(
                    emitter, "_emit_generic", return_value=mock_emit_response
                ) as mock_emit,
                warnings.catch_warnings(),
            ):
                warnings.simplefilter("ignore", APITracingWarning)
                emitter.emit_mcp(test_mcp)

                # Check that RestLi URL format was used (not OpenAPI)
                mock_emit.assert_called_once()
                url = mock_emit.call_args[0][0]
                assert "openapi" not in url
                assert "aspects?action=ingestProposal" in url

    def test_explicit_openapi_parameter_uses_openapi_api(self):
        """Test that explicit openapi_ingestion=True uses OpenAPI regardless of mode"""
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            client_mode=ClientMode.INGESTION,  # Would normally use RestLi
            openapi_ingestion=True,  # Override to use OpenAPI
        )

        # Verify _openapi_ingestion was set correctly
        assert emitter._openapi_ingestion is True

        # Create test MCP
        test_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,explicit,PROD)",
            aspect=DatasetProfile(rowCount=100, columnCount=10, timestampMillis=0),
        )

        # Mock _emit_generic to inspect what URL is used
        mock_emit_response = Mock(spec=Response)
        mock_emit_response.status_code = 200
        mock_emit_response.headers = {}
        mock_emit_response.json.return_value = []

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_emit_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)
            emitter.emit_mcp(test_mcp)

            # Check that OpenAPI URL format was used
            mock_emit.assert_called_once()
            url = mock_emit.call_args[0][0]
            assert "openapi" in url

            # Verify the payload is formatted for OpenAPI
            payload = mock_emit.call_args[1]["payload"]
            assert isinstance(payload, list) or (
                isinstance(payload, str) and payload.startswith("[")
            )

    def test_openapi_batch_endpoint_selection(self):
        """Test that OpenAPI batch operations use correct endpoints based on entity type"""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)

        # Create MCPs with different entity types
        dataset_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,batch1,PROD)",
            entityType="dataset",
            aspect=Status(removed=False),
        )

        dashboard_mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dashboard:(test,batch2)",
            entityType="dashboard",
            aspect=Status(removed=False),
        )

        # Mock _emit_generic to inspect URLs used
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = []

        with (
            patch.object(
                emitter, "_emit_generic", return_value=mock_response
            ) as mock_emit,
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore", APITracingWarning)

            # Emit batch of different entity types
            emitter.emit_mcps([dataset_mcp, dashboard_mcp])

            # Verify we made two calls to different endpoints
            assert mock_emit.call_count == 2

            # Get the URLs from the calls
            calls = mock_emit.call_args_list
            urls = [call[0][0] for call in calls]

            # Verify we called both entity endpoints
            assert any("entity/dataset" in url for url in urls)
            assert any("entity/dashboard" in url for url in urls)


class TestRequestsSessionConfig:
    def test_get_client_mode_from_session(self):
        """Test extracting ClientMode from session headers with various inputs."""
        # Case 1: Session with valid ClientMode in headers (string)
        session = Session()
        session.headers.update({"X-DataHub-Client-Mode": "SDK"})
        mode = RequestsSessionConfig.get_client_mode_from_session(session)
        assert mode == ClientMode.SDK

        # Case 2: Session with valid ClientMode in headers (bytes)
        session = Session()
        session.headers.update({"X-DataHub-Client-Mode": b"INGESTION"})
        mode = RequestsSessionConfig.get_client_mode_from_session(session)
        assert mode == ClientMode.INGESTION

        # Case 3: Session with no ClientMode header
        session = Session()
        mode = RequestsSessionConfig.get_client_mode_from_session(session)
        assert mode is None

        # Case 4: Session with invalid ClientMode value
        session = Session()
        session.headers.update({"X-DataHub-Client-Mode": "INVALID_MODE"})
        mode = RequestsSessionConfig.get_client_mode_from_session(session)
        assert mode is None

        # Case 5: Session with empty ClientMode value
        session = Session()
        session.headers.update({"X-DataHub-Client-Mode": ""})
        mode = RequestsSessionConfig.get_client_mode_from_session(session)
        assert mode is None

        # Case 6: Test with exception during processing
        mock_session = Mock()
        mock_session.headers = {
            "X-DataHub-Client-Mode": object()
        }  # Will cause error when decoded
        mode = RequestsSessionConfig.get_client_mode_from_session(mock_session)
        assert mode is None

        # Case 7: Different capitalization should not match
        session = Session()
        session.headers.update({"X-DataHub-Client-Mode": "sdk"})  # lowercase
        mode = RequestsSessionConfig.get_client_mode_from_session(session)
        assert mode is None

        # Case 8: Test with all available ClientMode values
        for client_mode in ClientMode:
            session = Session()
            session.headers.update({"X-DataHub-Client-Mode": client_mode.name})
            mode = RequestsSessionConfig.get_client_mode_from_session(session)
            assert mode == client_mode

    def test_tcp_keepalive_adapter_used_when_enabled(self):
        """_KeepAliveHTTPAdapter is mounted when tcp_keepalive=True."""
        session = RequestsSessionConfig(tcp_keepalive=True).build_session()
        assert isinstance(
            session.get_adapter("https://example.com"), _KeepAliveHTTPAdapter
        )

    def test_tcp_keepalive_adapter_not_used_when_disabled(self):
        """Plain HTTPAdapter is mounted when tcp_keepalive=False."""
        session = RequestsSessionConfig(tcp_keepalive=False).build_session()
        adapter = session.get_adapter("https://example.com")
        assert type(adapter) is HTTPAdapter

    def test_tcp_keepalive_socket_options_reach_pool_manager(self):
        """Socket options are forwarded to init_poolmanager so keepalive is actually active."""
        adapter = _KeepAliveHTTPAdapter()
        with patch.object(HTTPAdapter, "init_poolmanager") as mock:
            adapter.init_poolmanager(10, 10)
        assert "socket_options" in mock.call_args.kwargs
        assert len(mock.call_args.kwargs["socket_options"]) > 0

    def test_tcp_keepalive_degrades_gracefully(self):
        """When keepalive is unavailable, init_poolmanager is called without socket_options."""
        adapter = _KeepAliveHTTPAdapter()
        with (
            patch.object(_KeepAliveHTTPAdapter, "_socket_options", return_value=None),
            patch.object(HTTPAdapter, "init_poolmanager") as mock,
        ):
            adapter.init_poolmanager(10, 10)
        assert "socket_options" not in mock.call_args.kwargs

    def test_tcp_keepalive_socket_options_reach_proxy_manager(self):
        """Socket options are forwarded to proxy_manager_for so keepalive is active on proxied connections."""
        adapter = _KeepAliveHTTPAdapter()
        with patch.object(HTTPAdapter, "proxy_manager_for") as mock:
            adapter.proxy_manager_for("http://proxy:8080")
        assert "socket_options" in mock.call_args.kwargs
        assert len(mock.call_args.kwargs["socket_options"]) > 0

    def test_tcp_keepalive_retries_with_fresh_connection_on_ssl_error(self):
        """On SSLError the pool is closed and the request is retried with a fresh connection."""
        adapter = _KeepAliveHTTPAdapter()
        ssl_error = requests.exceptions.SSLError(
            "EOF occurred in violation of protocol"
        )
        ok_response = MagicMock()

        with (
            patch.object(
                HTTPAdapter, "send", side_effect=[ssl_error, ok_response]
            ) as mock_send,
            patch.object(adapter, "close") as mock_close,
        ):
            result = adapter.send(MagicMock())

        assert mock_close.call_count == 1
        assert mock_send.call_count == 2
        assert result is ok_response

    def test_tcp_keepalive_socket_options_logs_on_platform_error(self):
        """_socket_options logs and returns None when the platform raises on socket option access."""
        import datahub.emitter.rest_emitter as module

        mock_socket = MagicMock()
        type(mock_socket).SOL_SOCKET = PropertyMock(
            side_effect=OSError("not supported")
        )
        with patch.object(module, "socket", mock_socket):
            opts = _KeepAliveHTTPAdapter._socket_options()
        assert opts is None

    def test_datahub_rest_emitter_uses_keepalive_adapter_when_enabled(self):
        """DataHubRestEmitter uses _KeepAliveHTTPAdapter when tcp_keepalive=True."""
        emitter = DataHubRestEmitter("http://localhost:8080", tcp_keepalive=True)
        assert isinstance(
            emitter._session.get_adapter("https://example.com"), _KeepAliveHTTPAdapter
        )
        assert isinstance(
            emitter._session.get_adapter("http://example.com"), _KeepAliveHTTPAdapter
        )

    def test_datahub_rest_emitter_uses_plain_adapter_by_default(self):
        """DataHubRestEmitter uses plain HTTPAdapter by default (tcp_keepalive=False)."""
        emitter = DataHubRestEmitter("http://localhost:8080")
        assert type(emitter._session.get_adapter("https://example.com")) is HTTPAdapter
        assert type(emitter._session.get_adapter("http://example.com")) is HTTPAdapter

    def test_client_cert_unset_leaves_session_cert_none(self):
        """No client cert configured -> requests.Session.cert stays at its default (None)."""
        session = RequestsSessionConfig().build_session()
        assert session.cert is None

    def test_client_cert_only_sets_session_cert_to_string(self):
        """Single combined-PEM path is passed through as a string."""
        session = RequestsSessionConfig(
            client_certificate_path="/etc/certs/combined.pem"
        ).build_session()
        assert session.cert == "/etc/certs/combined.pem"

    def test_client_cert_and_key_sets_session_cert_to_tuple(self):
        """Separate cert and key paths are passed to requests as a (cert, key) tuple."""
        session = RequestsSessionConfig(
            client_certificate_path="/etc/certs/client.crt",
            client_key_path="/etc/certs/client.key",
        ).build_session()
        assert session.cert == ("/etc/certs/client.crt", "/etc/certs/client.key")

    def test_client_key_without_cert_is_ignored(self):
        """A key without a cert is meaningless; session.cert stays None."""
        session = RequestsSessionConfig(
            client_key_path="/etc/certs/client.key"
        ).build_session()
        assert session.cert is None


class TestClientCertEnvFallback:
    def test_session_config_env_vars_picked_up(self, monkeypatch):
        monkeypatch.setenv("DATAHUB_CLIENT_CERT_PATH", "/env/client.crt")
        monkeypatch.setenv("DATAHUB_CLIENT_KEY_PATH", "/env/client.key")
        session = RequestsSessionConfig().build_session()
        assert session.cert == ("/env/client.crt", "/env/client.key")

    def test_session_config_no_env_vars_leaves_cert_unset(self, monkeypatch):
        monkeypatch.delenv("DATAHUB_CLIENT_CERT_PATH", raising=False)
        monkeypatch.delenv("DATAHUB_CLIENT_KEY_PATH", raising=False)
        session = RequestsSessionConfig().build_session()
        assert session.cert is None

    def test_session_config_explicit_path_overrides_env(self, monkeypatch):
        monkeypatch.setenv("DATAHUB_CLIENT_CERT_PATH", "/env/client.crt")
        monkeypatch.setenv("DATAHUB_CLIENT_KEY_PATH", "/env/client.key")
        session = RequestsSessionConfig(
            client_certificate_path="/explicit/client.crt",
            client_key_path="/explicit/client.key",
        ).build_session()
        assert session.cert == ("/explicit/client.crt", "/explicit/client.key")

    def test_rest_emitter_picks_up_env_vars(self, monkeypatch):
        """DataHubRestEmitter builds RequestsSessionConfig internally, so env
        vars should reach session.cert through the same fallback."""
        monkeypatch.setenv("DATAHUB_CLIENT_CERT_PATH", "/env/client.crt")
        monkeypatch.setenv("DATAHUB_CLIENT_KEY_PATH", "/env/client.key")
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT)
        assert emitter._session.cert == ("/env/client.crt", "/env/client.key")


class TestDataHubGraphTcpKeepalive:
    """Regression tests covering tcp_keepalive propagation from a RestEmitter
    into the DataHubGraph it builds via to_graph() / from_emitter().

    DataHubGraph.from_emitter() and DataHubGraph.__init__() must carry the
    flag through when reconstructing the underlying session, otherwise
    ingestion (which goes through the graph, not the original emitter)
    silently reverts to a session without TCP keepalive enabled.
    """

    def test_from_emitter_propagates_tcp_keepalive_true(self):
        """from_emitter() must carry tcp_keepalive=True through to the graph's session."""
        emitter = DataHubRestEmitter("http://localhost:8080", tcp_keepalive=True)
        graph = emitter.to_graph()
        assert graph._session_config.tcp_keepalive is True
        assert isinstance(
            graph._session.get_adapter("https://example.com"), _KeepAliveHTTPAdapter
        )

    def test_from_emitter_propagates_tcp_keepalive_false(self):
        """from_emitter() must also faithfully preserve tcp_keepalive=False."""
        emitter = DataHubRestEmitter("http://localhost:8080", tcp_keepalive=False)
        graph = emitter.to_graph()
        assert graph._session_config.tcp_keepalive is False
        assert type(graph._session.get_adapter("https://example.com")) is HTTPAdapter

    def test_datahub_graph_constructed_with_tcp_keepalive(self):
        """Constructing a DataHubGraph with tcp_keepalive=True wires up the keepalive adapter."""
        from datahub.ingestion.graph.client import DataHubGraph
        from datahub.ingestion.graph.config import DatahubClientConfig

        graph = DataHubGraph(
            DatahubClientConfig(server="http://localhost:8080", tcp_keepalive=True)
        )
        assert isinstance(
            graph._session.get_adapter("https://example.com"), _KeepAliveHTTPAdapter
        )


class TestTcpKeepaliveModuleDefaultResolution:
    """DataHubRestEmitter.__init__ resolves an unset `tcp_keepalive` arg via
    `get_or_else(arg, _DEFAULT_TCP_KEEPALIVE)`, where the module constant is
    seeded from DATAHUB_REST_SINK_DEFAULT_TCP_KEEPALIVE at import. We patch
    the constant directly to verify the resolution; the env-var -> constant
    mapping is covered separately in tests/unit/configuration/test_env_vars.py.
    """

    @pytest.mark.parametrize(
        "module_default,explicit_arg,expected_keepalive",
        [
            (True, None, True),  # default applies when arg omitted
            (False, None, False),  # default applies when arg omitted
            (True, False, False),  # explicit False wins over True default
            (False, True, True),  # explicit True wins over False default
        ],
    )
    def test_emitter_keepalive_resolution(
        self, module_default, explicit_arg, expected_keepalive
    ):
        from datahub.emitter import rest_emitter

        kwargs = {} if explicit_arg is None else {"tcp_keepalive": explicit_arg}
        with patch.object(rest_emitter, "_DEFAULT_TCP_KEEPALIVE", module_default):
            emitter = DataHubRestEmitter("http://localhost:8080", **kwargs)

        adapter = emitter._session.get_adapter("https://example.com")
        if expected_keepalive:
            assert isinstance(adapter, _KeepAliveHTTPAdapter)
        else:
            assert type(adapter) is HTTPAdapter


class TestWeightedRetry:
    """Tests for the WeightedRetry class that provides weighted retry logic for 429 responses."""

    def test_non_429_status_decrements_total_normally(self):
        """Non-429 responses should decrement retry count normally."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 2):
            retry = rest_emitter._WeightedRetry(total=5, status_forcelist=[500, 429])

            mock_response = Mock(headers={})
            mock_response.status = 500

            # First non-429 error
            result = retry.increment(response=mock_response)
            assert result.total == 4

            # Second non-429 error
            result = result.increment(response=mock_response)
            assert result.total == 3

    def test_429_weighted_retry_with_multiplier_2(self):
        """With multiplier=2, every second 429 should decrement the retry count."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 2):
            retry = rest_emitter._WeightedRetry(total=5, status_forcelist=[429])

            mock_response = Mock(headers={})
            mock_response.status = 429

            # First 429: total stays at 5 (compensated)
            result = retry.increment(response=mock_response)
            assert result.total == 5

            # Second 429: total decrements to 4 (actually decrements)
            result = result.increment(response=mock_response)
            assert result.total == 4

            # Third 429: total stays at 4 (compensated)
            result = result.increment(response=mock_response)
            assert result.total == 4

            # Fourth 429: total decrements to 3 (actually decrements)
            result = result.increment(response=mock_response)
            assert result.total == 3

    def test_429_weighted_retry_with_multiplier_3(self):
        """With multiplier=3, every third 429 should decrement the retry count."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 3):
            retry = rest_emitter._WeightedRetry(total=5, status_forcelist=[429])

            mock_response = Mock(headers={})
            mock_response.status = 429

            # First 429: compensated (stays at 5)
            result = retry.increment(response=mock_response)
            assert result.total == 5

            # Second 429: compensated (stays at 5)
            result = result.increment(response=mock_response)
            assert result.total == 5

            # Third 429: actually decrements (to 4)
            result = result.increment(response=mock_response)
            assert result.total == 4

            # Fourth 429: compensated (stays at 4)
            result = result.increment(response=mock_response)
            assert result.total == 4

            # Fifth 429: compensated (stays at 4)
            result = result.increment(response=mock_response)
            assert result.total == 4

            # Sixth 429: actually decrements (to 3)
            result = result.increment(response=mock_response)
            assert result.total == 3

    def test_mixed_429_and_non_429_responses(self):
        """Mixed 429 and non-429 responses should handle counters correctly."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 2):
            retry = rest_emitter._WeightedRetry(total=10, status_forcelist=[500, 429])

            mock_429 = Mock(headers={})
            mock_429.status = 429

            mock_500 = Mock(headers={})
            mock_500.status = 500

            # First 429: compensated (stays at 10)
            result = retry.increment(response=mock_429)
            assert result.total == 10

            # 500 error: normal decrement (to 9)
            result = result.increment(response=mock_500)
            assert result.total == 9

            # Second 429: actually decrements (to 8)
            result = result.increment(response=mock_429)
            assert result.total == 8

            # Another 500 error: normal decrement (to 7)
            result = result.increment(response=mock_500)
            assert result.total == 7

            # Third 429: compensated (stays at 7)
            result = result.increment(response=mock_429)
            assert result.total == 7

            # Fourth 429: actually decrements (to 6)
            result = result.increment(response=mock_429)
            assert result.total == 6

    def test_429_with_total_none(self):
        """When total is None (unlimited retries), should not modify total."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 2):
            retry = rest_emitter._WeightedRetry(total=None, status_forcelist=[429])

            mock_response = Mock()
            mock_response.status = 429

            # With total=None, the increment should not try to modify total
            result = retry.increment(response=mock_response)
            assert result.total is None

    def test_429_without_response_object(self):
        """When response is None, should not apply weighted retry logic."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 2):
            retry = rest_emitter._WeightedRetry(total=5, status_forcelist=[429])

            # No response means no status code to check, should decrement normally
            result = retry.increment(response=None)
            assert result.total == 4

    def test_effective_retry_count_increase(self):
        """Verify that 429s effectively get more retries than configured."""
        with patch("datahub.emitter.rest_emitter._429_RETRY_MULTIPLIER", 2):
            # With total=3 and multiplier=2, we should be able to retry 6 times for 429s
            retry = rest_emitter._WeightedRetry(total=3, status_forcelist=[429])

            mock_response = Mock(headers={})
            mock_response.status = 429

            result = retry
            retry_count = 0

            # Count how many 429 retries we can do before exhausting retries
            while result.total:
                result = result.increment(response=mock_response)
                retry_count += 1
                if retry_count > 10:  # Safety check
                    break

            # With multiplier=2, we should get ~2x retries
            assert retry_count == 6


class TestAsyncUnlessSyncMarker:
    """Marker-aware sync routing requires explicit per-client opt-in (config /
    constructor — never implicit). When opted in, a batch is upgraded to
    synchronous if any of its MCPs carries an emit-mode marker requesting sync;
    otherwise the configured emit_mode is honored unchanged. It only ever forces
    more synchronicity, never less. The async parameter is always explicit, so
    server-side ingest resolution is untouched; default-off keeps the existing
    wire format."""

    @pytest.fixture
    def restli_emitter(self) -> DataHubRestEmitter:
        return DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=False,
            respect_mcp_sync_marker=True,
        )

    def _emit_and_get_payload(
        self,
        emitter: DataHubRestEmitter,
        emit_mode: EmitMode,
        mcp: Optional[MetadataChangeProposalWrapper] = None,
    ) -> dict:
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with patch.object(
            emitter, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            item = mcp or MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,async_unless_sync,PROD)",
                aspect=Status(removed=False),
            )
            emitter.emit_mcp(item, emit_mode=emit_mode)
            return json.loads(mock_emit.call_args[0][1])

    def _emit_openapi_and_get_url(
        self,
        emitter: DataHubRestEmitter,
        emit_mode: EmitMode,
        mcp: Optional[MetadataChangeProposalWrapper] = None,
    ) -> str:
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        with patch.object(
            emitter, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            item = mcp or MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,async_unless_sync_openapi,PROD)",
                aspect=Status(removed=False),
            )
            emitter.emit_mcp(item, emit_mode=emit_mode)
            return mock_emit.call_args[0][0]

    def test_openapi_sync_primary_unmarked_stays_sync(self):
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=True,
            respect_mcp_sync_marker=True,
        )
        url = self._emit_openapi_and_get_url(emitter, EmitMode.SYNC_PRIMARY)
        assert "async=false" in url

    def test_openapi_async_marker_upgrades_to_sync(self):
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=True,
            respect_mcp_sync_marker=True,
        )
        url = self._emit_openapi_and_get_url(
            emitter, EmitMode.ASYNC, mcp=self._sync_demanding_mcp()
        )
        assert "async=false" in url

    @staticmethod
    def _sync_demanding_mcp() -> MetadataChangeProposalWrapper:
        from datahub.metadata.schema_classes import SystemMetadataClass

        return MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,sync_demanded,PROD)",
            aspect=Status(removed=False),
            systemMetadata=SystemMetadataClass(properties={"emitModeMarker": "sync"}),
        )

    def test_default_sends_explicit_async_false(self):
        # No config opt-in: wire format unchanged from the default.
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        payload = self._emit_and_get_payload(emitter, EmitMode.SYNC_PRIMARY)
        assert payload.get("async") == "false"

    def test_async_mode_sends_async_true(self, restli_emitter):
        payload = self._emit_and_get_payload(restli_emitter, EmitMode.ASYNC)
        assert payload.get("async") == "true"

    def test_sync_primary_unmarked_stays_sync(self, restli_emitter):
        payload = self._emit_and_get_payload(restli_emitter, EmitMode.SYNC_PRIMARY)
        assert payload.get("async") == "false"

    def test_async_marker_upgrades_to_sync(self, restli_emitter):
        payload = self._emit_and_get_payload(
            restli_emitter, EmitMode.ASYNC, mcp=self._sync_demanding_mcp()
        )
        assert payload.get("async") == "false"

    def test_sync_marker_keeps_request_sync(self, restli_emitter):
        payload = self._emit_and_get_payload(
            restli_emitter, EmitMode.SYNC_PRIMARY, mcp=self._sync_demanding_mcp()
        )
        assert payload.get("async") == "false"

    def test_sync_marker_case_insensitive(self, restli_emitter):
        # A non-canonical "Sync" (e.g. from an externally-generated MCP) is still
        # honored — the marker read is case/whitespace tolerant.
        from datahub.metadata.schema_classes import SystemMetadataClass

        mcp = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,sync_demanded_caps,PROD)",
            aspect=Status(removed=False),
            systemMetadata=SystemMetadataClass(properties={"emitModeMarker": "Sync"}),
        )
        payload = self._emit_and_get_payload(
            restli_emitter, EmitMode.SYNC_PRIMARY, mcp=mcp
        )
        assert payload.get("async") == "false"

    def test_no_implicit_enrollment_without_config_opt_in(self):
        """A client that did not explicitly opt in (recipe/pipeline config or
        constructor) keeps explicit async=false — there is no process-wide
        enrollment mechanism."""
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        payload = self._emit_and_get_payload(emitter, EmitMode.SYNC_PRIMARY)
        assert payload.get("async") == "false"

    def test_sync_wait_never_upgraded(self, restli_emitter):
        payload = self._emit_and_get_payload(restli_emitter, EmitMode.SYNC_WAIT)
        assert payload.get("async") == "false"

    def test_restli_batch_coarsens_to_sync_when_any_marked(self, restli_emitter):
        # A single marked MCP upgrades the whole async batch to sync; an
        # all-unmarked async batch stays async.
        mock_response = Mock(spec=Response)
        mock_response.status_code = 200
        mock_response.headers = {}
        mock_response.json.return_value = {"value": "success"}

        plain = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:test,plain,PROD)",
            aspect=Status(removed=False),
        )

        with patch.object(
            restli_emitter, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            restli_emitter.emit_mcps(
                [plain, self._sync_demanding_mcp()], emit_mode=EmitMode.ASYNC
            )
            payload = json.loads(mock_emit.call_args[0][1])
            assert payload.get("async") == "false"

        with patch.object(
            restli_emitter, "_emit_generic", return_value=mock_response
        ) as mock_emit:
            restli_emitter.emit_mcps([plain], emit_mode=EmitMode.ASYNC)
            payload = json.loads(mock_emit.call_args[0][1])
            assert payload.get("async") == "true"


class TestRestliRejectedProposals:
    """GMS answers a Rest.li batch written without some of its proposals with
    "success; skipped N invalid proposal(s): <json list>". Released older servers
    always answer "success"."""

    GOOD_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.good,PROD)"
    BAD_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.bad,NOT_A_FABRIC)"
    BATCH_URL = f"{MOCK_GMS_ENDPOINT}/aspects?action=ingestProposalBatch"
    REASON = "Invalid urn: NOT_A_FABRIC is not an enum symbol; see the log"

    @pytest.fixture(autouse=True)
    def _warn_by_default(self, monkeypatch):
        monkeypatch.delenv(
            "DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", raising=False
        )

    def _mcps(self) -> list:
        return [
            MetadataChangeProposalWrapper(entityUrn=urn, aspect=Status(removed=False))
            for urn in (self.GOOD_URN, self.BAD_URN)
        ]

    @staticmethod
    def _skipped(*entries: tuple, count: Optional[int] = None) -> str:
        listed = [{"urn": u, "aspectName": a, "reason": r} for u, a, r in entries]
        return (
            f"success; skipped {len(entries) if count is None else count} "
            f"invalid proposal(s): {json.dumps(listed)}"
        )

    def _skipped_value(self) -> str:
        return self._skipped((self.BAD_URN, "status", self.REASON))

    def _posts(self, requests_mock: Any) -> int:
        return sum(1 for r in requests_mock.request_history if r.method == "POST")

    def test_parse_names_each_skipped_proposal(self):
        # Reasons are free text: one contains "; ", the other quotes a sent proposal.
        quoting = f"conflicts with; {self.GOOD_URN} status: as sent"
        value = self._skipped(
            (self.BAD_URN, "status", self.REASON),
            (self.GOOD_URN, "datasetProperties", quoting),
        )
        assert parse_rejected_proposals(value) == [
            RejectedProposal(
                urn=self.BAD_URN, aspect_name="status", reason=self.REASON
            ),
            RejectedProposal(
                urn=self.GOOD_URN, aspect_name="datasetProperties", reason=quoting
            ),
        ]

    @pytest.mark.parametrize("value", ["success", None, {"unexpected": "shape"}])
    def test_parse_plain_success_rejects_nothing(self, value):
        assert parse_rejected_proposals(value) == []

    @pytest.mark.parametrize(
        "value",
        [
            "success; skipped something we cannot read",
            # Free text, as unreleased builds sent it.
            "success; skipped 1 invalid proposal(s): urn:li:tag:a status: bad",
            'success; skipped 1 invalid proposal(s): {"urn": "urn:li:tag:a"}',
        ],
    )
    def test_parse_unreadable_value_names_none(self, value):
        assert parse_rejected_proposals(value) == [
            RejectedProposal(urn=None, aspect_name=None, reason=value)
        ]

    def test_parse_counts_proposals_the_response_does_not_list(self):
        value = self._skipped((self.BAD_URN, "status", "bad"), count=3)
        rejected = parse_rejected_proposals(value)
        assert [(r.urn, r.aspect_name) for r in rejected] == [
            (self.BAD_URN, "status"),
            (None, None),
        ]

    def test_rejection_names_urn_and_aspect_together(self):
        with pytest.raises(ValueError):
            RejectedProposal(urn=self.BAD_URN, aspect_name=None, reason="bad")

    def test_plain_success_unchanged(self, requests_mock, caplog):
        requests_mock.post(self.BATCH_URL, json={"value": "success"})
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        with caplog.at_level("WARNING"):
            emitter.emit_mcps(self._mcps(), emit_mode=EmitMode.SYNC_PRIMARY)
        assert "rejected" not in caplog.text

    def test_response_without_value_is_logged(self, requests_mock, caplog):
        requests_mock.post(
            self.BATCH_URL,
            text="<html>ok</html>",
            headers={"Content-Type": "text/html"},
        )
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        with caplog.at_level("WARNING"):
            emitter.emit_mcps(self._mcps(), emit_mode=EmitMode.SYNC_PRIMARY)
        assert "text/html" in caplog.text

    def test_skipped_proposals_warn_by_default(self, requests_mock, caplog):
        requests_mock.post(self.BATCH_URL, json={"value": self._skipped_value()})
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        with caplog.at_level("WARNING"):
            emitter.emit_mcps(self._mcps(), emit_mode=EmitMode.SYNC_PRIMARY)
        assert "rejected 1 proposal(s)" in caplog.text
        assert self.BAD_URN in caplog.text

    def test_skipped_proposals_raise_when_switched_on(self, requests_mock, monkeypatch):
        monkeypatch.setenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", "true")
        requests_mock.post(
            self.BATCH_URL,
            [
                {"json": {"value": self._skipped_value()}},
                {"json": {"value": "success"}},
            ],
        )
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        with (
            patch.object(rest_emitter, "BATCH_INGEST_MAX_PAYLOAD_LENGTH", 2),
            pytest.raises(RejectedProposalsError) as exc_info,
        ):
            emitter.emit_mcps(self._mcps() * 2, emit_mode=EmitMode.SYNC_PRIMARY)

        # Every chunk is still sent before the error is raised.
        assert self._posts(requests_mock) == 2
        assert [(r.urn, r.aspect_name) for r in exc_info.value.rejected] == [
            (self.BAD_URN, "status")
        ]

    @pytest.mark.parametrize("fail", [False, True])
    def test_chunk_rejected_as_a_whole_does_not_stop_later_chunks(
        self, requests_mock, caplog, fail
    ):
        requests_mock.post(
            self.BATCH_URL,
            [
                {"json": {"value": self._skipped_value()}},
                {
                    "status_code": 400,
                    "json": {
                        "status": 400,
                        "message": f"Every proposal was rejected: {self.BAD_URN} status: bad",
                    },
                },
                {"json": {"value": "success"}},
            ],
        )
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=False,
            fail_on_rejected_proposals=fail,
        )
        with (
            patch.object(rest_emitter, "BATCH_INGEST_MAX_PAYLOAD_LENGTH", 2),
            caplog.at_level("WARNING"),
            pytest.raises(OperationalError) as exc_info,
        ):
            emitter.emit_mcps(self._mcps() * 3, emit_mode=EmitMode.SYNC_PRIMARY)

        assert self._posts(requests_mock) == 3
        # The refused request's own error either way, so callers handle one type,
        # with the other requests' rejections attached.
        assert not isinstance(exc_info.value, RejectedProposalsError)
        assert "Every proposal was rejected" in str(exc_info.value)
        assert exc_info.value.info["rejected"] == [
            str(RejectedProposal(self.BAD_URN, "status", self.REASON))
        ]
        # The refused request's message is logged once, not given to each proposal.
        assert caplog.text.count("refused a request of 2 proposal(s)") == 1
        assert "rejected 1 proposal(s)" in caplog.text

    def test_failed_chunk_keeps_earlier_rejections_in_the_log(
        self, requests_mock, caplog
    ):
        requests_mock.post(
            self.BATCH_URL,
            [
                {"json": {"value": self._skipped_value()}},
                {"status_code": 500, "json": {"status": 500, "message": "boom"}},
            ],
        )
        emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        with (
            patch.object(rest_emitter, "BATCH_INGEST_MAX_PAYLOAD_LENGTH", 2),
            caplog.at_level("WARNING"),
            pytest.raises(OperationalError, match="boom"),
        ):
            emitter.emit_mcps(self._mcps() * 2, emit_mode=EmitMode.SYNC_PRIMARY)
        assert self.BAD_URN in caplog.text

    def test_constructor_choice_reaches_graph_sinks(self, requests_mock, monkeypatch):
        monkeypatch.setenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", "false")
        requests_mock.get(
            f"{MOCK_GMS_ENDPOINT}/config",
            json={
                "noCode": "true",
                "versions": {"acryldata/datahub": {"version": "v1.3.0"}},
            },
        )
        requests_mock.post(self.BATCH_URL, json={"value": self._skipped_value()})
        emitter = DataHubRestEmitter(
            MOCK_GMS_ENDPOINT,
            openapi_ingestion=False,
            fail_on_rejected_proposals=True,
        )
        with (
            pytest.raises(OperationalError),
            emitter.to_graph().make_rest_sink(
                extra_sink_config={"mode": "ASYNC_BATCH"}
            ) as sink,
        ):
            sink.emit_async(self._mcps()[1])
        assert [f["info"]["urn"] for f in sink.report.failures] == [self.BAD_URN]


_MCE_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"


@pytest.fixture
def mce_emitter() -> DataHubRestEmitter:
    warn_mce_deprecated.cache_clear()
    return DataHubRestEmitter(
        MOCK_GMS_ENDPOINT, openapi_ingestion=False, default_emit_mode=EmitMode.ASYNC
    )


def test_emit_mce_method_is_deprecated_and_uses_default_emit_mode(
    mce_emitter: DataHubRestEmitter,
) -> None:
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=_MCE_URN, aspects=[Status(removed=False)]
        )
    )
    with (
        patch.object(mce_emitter, "emit_mcps") as emit_mcps,
        pytest.warns(DataHubDeprecationWarning),
    ):
        mce_emitter.emit_mce(mce)

    emit_mcps.assert_called_once()
    assert emit_mcps.call_args.kwargs["emit_mode"] == EmitMode.ASYNC


def test_emit_mce_posts_one_ingest_proposal_batch(
    mce_emitter: DataHubRestEmitter,
) -> None:
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=_MCE_URN,
            aspects=[Status(removed=False), DatasetProperties(description="d")],
        ),
        systemMetadata=SystemMetadataClass(runId="run-1", lastObserved=1),
    )
    response = Mock(spec=Response)
    response.status_code = 200
    response.headers = {}
    callback = Mock()
    with (
        patch.object(
            mce_emitter, "_emit_generic", return_value=response
        ) as emit_generic,
        pytest.warns(DataHubDeprecationWarning),
    ):
        mce_emitter.emit(mce, callback=callback, emit_mode=EmitMode.SYNC_PRIMARY)

    # One request, so GMS stamps every aspect with the same time (one timeline change).
    emit_generic.assert_called_once()
    url, body = emit_generic.call_args.args
    assert url == f"{MOCK_GMS_ENDPOINT}/aspects?action=ingestProposalBatch"
    payload = json.loads(body)
    proposals = payload["proposals"]
    assert [p["aspectName"] for p in proposals] == ["status", "datasetProperties"]
    assert [p["systemMetadata"]["runId"] for p in proposals] == ["run-1"] * 2
    # The fixture's default is ASYNC, so "false" shows the explicit emit_mode won.
    assert payload["async"] == "false"
    callback.assert_called_once_with(None, "success")


def test_emit_mce_posts_one_openapi_request() -> None:
    emitter = DataHubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=True)
    emitter._server_config = RestServiceConfig(
        raw_config={"versions": {"acryldata/datahub": {"version": "v1.0.1rc0"}}}
    )
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=_MCE_URN,
            aspects=[Status(removed=False), DatasetProperties(description="d")],
        )
    )
    response = Mock(spec=Response)
    response.status_code = 200
    response.headers = {}
    response.json.return_value = []
    with (
        patch.object(emitter, "_emit_generic", return_value=response) as emit_generic,
        pytest.warns(DataHubDeprecationWarning),
    ):
        emitter.emit(mce, emit_mode=EmitMode.SYNC_PRIMARY)

    emit_generic.assert_called_once()
    assert (
        emit_generic.call_args.args[0]
        == f"{MOCK_GMS_ENDPOINT}/openapi/v3/entity/dataset?async=false"
    )
    entities = json.loads(emit_generic.call_args.kwargs["payload"])
    assert [set(e) - {"urn"} for e in entities] == [{"status"}, {"datasetProperties"}]


def test_emit_mce_without_aspects_sends_nothing(
    mce_emitter: DataHubRestEmitter,
) -> None:
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(urn=_MCE_URN, aspects=[])
    )
    callback = Mock()
    with (
        patch.object(mce_emitter, "_emit_generic") as emit_generic,
        pytest.warns(DataHubDeprecationWarning),
    ):
        mce_emitter.emit(mce, callback=callback)

    emit_generic.assert_not_called()
    callback.assert_called_once()
    assert callback.call_args.args[0] is None


def test_emit_mce_failure_reaches_callback(
    mce_emitter: DataHubRestEmitter,
) -> None:
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=_MCE_URN,
            aspects=[Status(removed=False), DatasetProperties(description="d")],
        )
    )
    error = OperationalError("rejected")
    callback = Mock()
    with (
        patch.object(mce_emitter, "emit_mcps", side_effect=error) as emit_mcps,
        pytest.warns(DataHubDeprecationWarning),
        pytest.raises(OperationalError),
    ):
        mce_emitter.emit(mce, callback=callback)

    emit_mcps.assert_called_once()
    callback.assert_called_once_with(error, str(error))


def test_mce_deprecation_logged_once_per_process(
    mce_emitter: DataHubRestEmitter, caplog: pytest.LogCaptureFixture
) -> None:
    mce = MetadataChangeEventClass(
        proposedSnapshot=DatasetSnapshotClass(
            urn=_MCE_URN, aspects=[Status(removed=False)]
        )
    )
    with (
        patch.object(mce_emitter, "emit_mcps"),
        pytest.warns(DataHubDeprecationWarning),
    ):
        mce_emitter.emit(mce)
        mce_emitter.emit(mce)

    assert caplog.text.count(MCE_DEPRECATION_MESSAGE) == 1


@pytest.mark.parametrize(
    "aspect_status, expected",
    [
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            True,
            id="search_lag",
        ),
        pytest.param(
            {"primaryStorage": {"writeStatus": "ACTIVE_STATE"}},
            False,
            id="no_search_status",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "ERROR"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            False,
            id="primary_failed",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": "Failed to index document",
                },
            },
            False,
            id="other_search_error",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ERROR"},
            },
            False,
            id="search_error_without_message",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {"writeStatus": "ERROR", "writeMessage": None},
            },
            False,
            id="search_error_with_null_message",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "ACTIVE_STATE"},
                "searchStorage": {
                    "writeStatus": "PENDING",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            False,
            id="search_not_error",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "PENDING"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            False,
            id="primary_pending",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "UNKNOWN"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            False,
            id="primary_unknown",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "HISTORIC_STATE"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            True,
            id="primary_historic",
        ),
        pytest.param(
            {
                "primaryStorage": {"writeStatus": "NO_OP"},
                "searchStorage": {
                    "writeStatus": "ERROR",
                    "writeMessage": rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE,
                },
            },
            True,
            id="primary_no_op",
        ),
    ],
)
def test_is_search_visibility_lag(
    aspect_status: Dict[str, object], expected: bool
) -> None:
    assert rest_emitter._is_search_visibility_lag(aspect_status) == expected


def test_search_lag_message_matches_the_server() -> None:
    """A server rewording must fail here instead of silently turning the grace off.

    Best-effort on purpose: it reads the server's Java source, so it only runs
    from a full repository checkout and skips in packaged or sdist test runs.
    """
    messages = (
        Path(__file__).parents[4]
        / "metadata-io/src/main/java/com/linkedin/metadata/trace/TraceOffsetMessages.java"
    )
    if not messages.exists():
        pytest.skip("server sources are not in this checkout")
    match = re.search(r'PROCESSED_PAST\s*=\s*"([^"]*)"', messages.read_text())
    assert match is not None
    assert match.group(1).startswith(rest_emitter.TRACE_SEARCH_PROCESSED_PAST_MESSAGE)
