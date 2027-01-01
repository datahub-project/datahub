import contextlib
import json
import logging
import threading
from concurrent.futures import Future
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest.mock import MagicMock

import pytest
import requests
import requests_mock as requests_mock_module
import time_machine

import datahub.metadata.schema_classes as models
from datahub.configuration.common import (
    OperationalError,
    TraceTimeoutError,
    TraceValidationError,
)
from datahub.emitter import rest_emitter
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.response_helper import RejectedProposal
from datahub.emitter.rest_emitter import (
    REFUSED_REQUEST_REASON,
    DatahubRestEmitter,
    EmitMode,
    RestliBatchResult,
)
from datahub.emitter.token_provider import TokenProviderAuth
from datahub.errors import DataHubDeprecationWarning
from datahub.ingestion.api.common import PipelineContext, RecordEnvelope
from datahub.ingestion.api.sink import NoopWriteCallback
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.run.sink_callback import LoggingCallback
from datahub.ingestion.sink.datahub_rest import (
    DatahubRestSink,
    DatahubRestSinkConfig,
    DataHubRestSinkReport,
    RestSinkMode,
)

MOCK_GMS_ENDPOINT = "http://fakegmshost:8080"

FROZEN_TIME = 1618987484580
basicAuditStamp = models.AuditStampClass(
    time=1618987484580,
    actor="urn:li:corpuser:datahub",
    impersonator=None,
)


@pytest.mark.parametrize(
    "record,path,snapshot",
    [
        (
            # Simple test.
            models.MetadataChangeEventClass(
                proposedSnapshot=models.DatasetSnapshotClass(
                    urn="urn:li:dataset:(urn:li:dataPlatform:bigquery,downstream,PROD)",
                    aspects=[
                        models.UpstreamLineageClass(
                            upstreams=[
                                models.UpstreamClass(
                                    auditStamp=basicAuditStamp,
                                    dataset="urn:li:dataset:(urn:li:dataPlatform:bigquery,upstream1,PROD)",
                                    type="TRANSFORMED",
                                ),
                                models.UpstreamClass(
                                    auditStamp=basicAuditStamp,
                                    dataset="urn:li:dataset:(urn:li:dataPlatform:bigquery,upstream2,PROD)",
                                    type="TRANSFORMED",
                                ),
                            ]
                        )
                    ],
                ),
            ),
            "/aspects?action=ingestProposalBatch",
            {
                "async": "false",
                "proposals": [
                    {
                        "entityType": "dataset",
                        "entityUrn": "urn:li:dataset:(urn:li:dataPlatform:bigquery,downstream,PROD)",
                        "changeType": "UPSERT",
                        "aspectName": "upstreamLineage",
                        "aspect": {
                            "value": '{"upstreams": [{"auditStamp": {"time": 1618987484580, "actor": "urn:li:corpuser:datahub"}, "dataset": "urn:li:dataset:(urn:li:dataPlatform:bigquery,upstream1,PROD)", "type": "TRANSFORMED"}, {"auditStamp": {"time": 1618987484580, "actor": "urn:li:corpuser:datahub"}, "dataset": "urn:li:dataset:(urn:li:dataPlatform:bigquery,upstream2,PROD)", "type": "TRANSFORMED"}]}',
                            "contentType": "application/json",
                        },
                        "systemMetadata": {
                            "lastObserved": FROZEN_TIME,
                            "lastRunId": "no-run-id-provided",
                            "properties": {
                                "clientId": "acryl-datahub",
                                "clientVersion": "1!0.0.0.dev0",
                            },
                            "runId": "no-run-id-provided",
                        },
                    }
                ],
            },
        ),
        (
            # Verify the serialization behavior with chart type enums.
            models.MetadataChangeEventClass(
                proposedSnapshot=models.ChartSnapshotClass(
                    urn="urn:li:chart:(superset,227)",
                    aspects=[
                        models.ChartInfoClass(
                            title="Weekly Messages",
                            description="",
                            lastModified=models.ChangeAuditStampsClass(
                                created=basicAuditStamp,
                                lastModified=basicAuditStamp,
                            ),
                            type=models.ChartTypeClass.SCATTER,
                        ),
                    ],
                )
            ),
            "/aspects?action=ingestProposalBatch",
            {
                "async": "false",
                "proposals": [
                    {
                        "entityType": "chart",
                        "entityUrn": "urn:li:chart:(superset,227)",
                        "changeType": "UPSERT",
                        "aspectName": "chartInfo",
                        "aspect": {
                            "value": '{"customProperties": {}, "title": "Weekly Messages", "description": "", "lastModified": {"created": {"time": 1618987484580, "actor": "urn:li:corpuser:datahub"}, "lastModified": {"time": 1618987484580, "actor": "urn:li:corpuser:datahub"}}, "type": "SCATTER"}',
                            "contentType": "application/json",
                        },
                        "systemMetadata": {
                            "lastObserved": FROZEN_TIME,
                            "lastRunId": "no-run-id-provided",
                            "properties": {
                                "clientId": "acryl-datahub",
                                "clientVersion": "1!0.0.0.dev0",
                            },
                            "runId": "no-run-id-provided",
                        },
                    }
                ],
            },
        ),
        (
            # Verify that DataJobInfo is serialized properly (particularly it's union type).
            models.MetadataChangeEventClass(
                proposedSnapshot=models.DataJobSnapshotClass(
                    urn="urn:li:dataJob:(urn:li:dataFlow:(airflow,dag_abc,PROD),task_456)",
                    aspects=[
                        models.DataJobInfoClass(
                            name="User Deletions",
                            description="Constructs the fct_users_deleted from logging_events",
                            type=models.AzkabanJobTypeClass.SQL,
                        )
                    ],
                )
            ),
            "/aspects?action=ingestProposalBatch",
            {
                "async": "false",
                "proposals": [
                    {
                        "entityType": "dataJob",
                        "entityUrn": "urn:li:dataJob:(urn:li:dataFlow:(airflow,dag_abc,PROD),task_456)",
                        "changeType": "UPSERT",
                        "aspectName": "dataJobInfo",
                        "aspect": {
                            "value": '{"customProperties": {}, "name": "User Deletions", "description": "Constructs the fct_users_deleted from logging_events", "type": {"string": "SQL"}}',
                            "contentType": "application/json",
                        },
                        "systemMetadata": {
                            "lastObserved": FROZEN_TIME,
                            "lastRunId": "no-run-id-provided",
                            "properties": {
                                "clientId": "acryl-datahub",
                                "clientVersion": "1!0.0.0.dev0",
                            },
                            "runId": "no-run-id-provided",
                        },
                    }
                ],
            },
        ),
        (
            # Usage stats ingestion test.
            models.UsageAggregationClass(
                bucket=1623826800000,
                duration="DAY",
                resource="urn:li:dataset:(urn:li:dataPlatform:kafka,SampleKafkaDataset,PROD)",
                metrics=models.UsageAggregationMetricsClass(
                    uniqueUserCount=2,
                    users=[
                        models.UserUsageCountsClass(
                            user="urn:li:corpuser:jdoe",
                            count=5,
                        ),
                        models.UserUsageCountsClass(
                            user="urn:li:corpuser:unknown",
                            count=3,
                            userEmail="foo@example.com",
                        ),
                    ],
                    totalSqlQueries=1,
                    topSqlQueries=["SELECT * FROM foo"],
                ),
            ),
            "/usageStats?action=batchIngest",
            {
                "buckets": [
                    {
                        "bucket": 1623826800000,
                        "duration": "DAY",
                        "resource": "urn:li:dataset:(urn:li:dataPlatform:kafka,SampleKafkaDataset,PROD)",
                        "metrics": {
                            "uniqueUserCount": 2,
                            "users": [
                                {"count": 5, "user": "urn:li:corpuser:jdoe"},
                                {
                                    "count": 3,
                                    "user": "urn:li:corpuser:unknown",
                                    "userEmail": "foo@example.com",
                                },
                            ],
                            "totalSqlQueries": 1,
                            "topSqlQueries": ["SELECT * FROM foo"],
                        },
                    }
                ]
            },
        ),
        (
            MetadataChangeProposalWrapper(
                entityUrn="urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
                aspect=models.OwnershipClass(
                    owners=[
                        models.OwnerClass(
                            owner="urn:li:corpuser:fbar",
                            type=models.OwnershipTypeClass.DATAOWNER,
                        )
                    ],
                    lastModified=models.AuditStampClass(
                        time=0,
                        actor="urn:li:corpuser:fbar",
                    ),
                ),
            ),
            "/aspects?action=ingestProposal",
            {
                "async": "false",
                "proposal": {
                    "entityType": "dataset",
                    "entityUrn": "urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
                    "changeType": "UPSERT",
                    "aspectName": "ownership",
                    "aspect": {
                        "value": '{"owners": [{"owner": "urn:li:corpuser:fbar", "type": "DATAOWNER"}], "ownerTypes": {}, "lastModified": {"time": 0, "actor": "urn:li:corpuser:fbar"}}',
                        "contentType": "application/json",
                    },
                    "systemMetadata": {
                        "lastObserved": FROZEN_TIME,
                        "lastRunId": "no-run-id-provided",
                        "properties": {
                            "clientId": "acryl-datahub",
                            "clientVersion": "1!0.0.0.dev0",
                        },
                        "runId": "no-run-id-provided",
                    },
                },
            },
        ),
    ],
)
@time_machine.travel(
    datetime.fromtimestamp(FROZEN_TIME / 1000, tz=timezone.utc), tick=False
)
def test_datahub_rest_emitter(requests_mock, record, path, snapshot):
    def match_request_text(request: requests.Request) -> bool:
        requested_snapshot = request.json()
        assert requested_snapshot == snapshot, (
            f"Expected snapshot to be {json.dumps(snapshot)}, got {json.dumps(requested_snapshot)}"
        )
        return True

    requests_mock.post(
        f"{MOCK_GMS_ENDPOINT}{path}",
        request_headers={"X-RestLi-Protocol-Version": "2.0.0"},
        additional_matcher=match_request_text,
    )

    with contextlib.ExitStack() as stack:
        if isinstance(record, models.MetadataChangeEventClass):
            stack.enter_context(pytest.warns(DataHubDeprecationWarning))
        if isinstance(record, models.UsageAggregationClass):
            stack.enter_context(
                pytest.warns(
                    DeprecationWarning,
                    match="Use emit with a datasetUsageStatistics aspect instead",
                )
            )

        # This test specifically exercises the restli emitter endpoints.
        # We have additional tests specifically for the OpenAPI emitter
        # and its request format.
        emitter = DatahubRestEmitter(MOCK_GMS_ENDPOINT, openapi_ingestion=False)
        stack.enter_context(emitter)
        emitter.emit(record)


@pytest.mark.parametrize(
    "sink_mode,configured_emit_mode,expected_emit_mode",
    [
        # Compatible: async sink + async emit mode → use configured
        (RestSinkMode.ASYNC_BATCH, EmitMode.ASYNC, EmitMode.ASYNC),
        (RestSinkMode.ASYNC_BATCH, EmitMode.ASYNC_WAIT, EmitMode.ASYNC_WAIT),
        (RestSinkMode.ASYNC, EmitMode.ASYNC, EmitMode.ASYNC),
        (RestSinkMode.ASYNC, EmitMode.ASYNC_WAIT, EmitMode.ASYNC_WAIT),
        # Incompatible: async sink + sync emit mode → override to ASYNC
        (RestSinkMode.ASYNC_BATCH, EmitMode.SYNC_PRIMARY, EmitMode.ASYNC),
        (RestSinkMode.ASYNC, EmitMode.SYNC_PRIMARY, EmitMode.ASYNC),
        # Compatible: sync sink + sync emit mode → use configured
        (RestSinkMode.SYNC, EmitMode.SYNC_PRIMARY, EmitMode.SYNC_PRIMARY),
        (RestSinkMode.SYNC, EmitMode.SYNC_WAIT, EmitMode.SYNC_WAIT),
        # Incompatible: sync sink + async emit mode → override to SYNC_PRIMARY
        (RestSinkMode.SYNC, EmitMode.ASYNC, EmitMode.SYNC_PRIMARY),
    ],
)
def test_resolve_gms_emit_mode(sink_mode, configured_emit_mode, expected_emit_mode):
    """Guard rail: _resolve_gms_emit_mode picks a compatible EmitMode for the sink mode."""
    from datahub.ingestion.sink.datahub_rest import _resolve_gms_emit_mode

    assert _resolve_gms_emit_mode(sink_mode, configured_emit_mode) == expected_emit_mode


def test_configured_gms_emit_mode_reads_env_set_after_import(monkeypatch):
    """The datapack loader sets DATAHUB_EMIT_MODE per file, after rest_emitter is
    imported; the sink must still see async_wait so the file is awaited."""
    from datahub.ingestion.sink.datahub_rest import (
        _configured_gms_emit_mode,
        _resolve_gms_emit_mode,
    )

    monkeypatch.setenv("DATAHUB_EMIT_MODE", "async_wait")
    configured = _configured_gms_emit_mode()
    assert configured == EmitMode.ASYNC_WAIT
    assert (
        _resolve_gms_emit_mode(RestSinkMode.ASYNC_BATCH, configured)
        == EmitMode.ASYNC_WAIT
    )

    monkeypatch.delenv("DATAHUB_EMIT_MODE")
    assert _configured_gms_emit_mode() == EmitMode.SYNC_PRIMARY


class TestDatahubRestSinkTcpKeepalive:
    """Regression tests covering end-to-end tcp_keepalive propagation through
    the REST sink: from the recipe config, through the sink config, into the
    per-thread DataHubRestEmitter, and finally into the underlying
    requests.Session adapter. We verify the full chain here so a future
    refactor can't silently regress it.
    """

    def test_sink_make_emitter_passes_tcp_keepalive(self):
        """DatahubRestSink.make_emitter must hand tcp_keepalive to the emitter."""
        from requests.adapters import HTTPAdapter

        from datahub.emitter.rest_emitter import _KeepAliveHTTPAdapter
        from datahub.ingestion.sink.datahub_rest import (
            DatahubRestSink,
            DatahubRestSinkConfig,
        )

        cfg = DatahubRestSinkConfig(server="http://localhost:8080", tcp_keepalive=True)
        emitter = DatahubRestSink.make_emitter(cfg)
        assert isinstance(
            emitter._session.get_adapter("https://example.com"), _KeepAliveHTTPAdapter
        )

        cfg = DatahubRestSinkConfig(server="http://localhost:8080", tcp_keepalive=False)
        emitter = DatahubRestSink.make_emitter(cfg)
        assert type(emitter._session.get_adapter("https://example.com")) is HTTPAdapter


def test_emit_batch_wrapper_uses_resolved_emit_mode():
    """Regression test: _emit_batch_wrapper must pass self._gms_emit_mode to emit_mcps."""

    mcp = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
        aspect=models.StatusClass(removed=False),
    )

    mock_emitter = MagicMock()
    mock_emitter._emit_mcps_with_rejections.return_value = RestliBatchResult(
        [MagicMock()], []
    )

    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink._emitter_thread_local = threading.local()
    sink._emitter_thread_local.emitter = mock_emitter
    sink._gms_emit_mode = EmitMode.ASYNC
    sink.report = MagicMock()

    sink._emit_batch_wrapper([(mcp,)])

    mock_emitter._emit_mcps_with_rejections.assert_called_once()
    call_kwargs = mock_emitter._emit_mcps_with_rejections.call_args
    actual_mode = call_kwargs[1]["emit_mode"]
    assert actual_mode == EmitMode.ASYNC, (
        f"Expected self._gms_emit_mode (ASYNC) but got {actual_mode}. "
        "The batch wrapper must use the resolved emit mode."
    )


def _fail_records(
    sink: DatahubRestSink, error: Exception, urns: List[str]
) -> MagicMock:
    callback = MagicMock()
    for urn in urns:
        future: Future[None] = Future()
        future.set_exception(error)
        sink.report.pending_requests += 1
        envelope = RecordEnvelope(
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=models.StatusClass(removed=False)
            ),
            metadata={"workunit_id": f"wu-{urn}"},
        )
        sink._write_done_callback(envelope, callback, future)
    return callback


@pytest.mark.parametrize("as_warnings", [False, True])
def test_failed_batch_reports_each_record_under_its_own_urn(as_warnings: bool) -> None:
    """Every record of a failed async batch receives the same exception object."""
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.report = DataHubRestSinkReport()
    sink.treat_errors_as_warnings = as_warnings
    sink._fail_on_rejected_proposals = False
    sink.config = MagicMock(mode=RestSinkMode.ASYNC_BATCH)
    stack_trace = "line 1\nline 2\nline 3\nline 4"
    error = OperationalError(
        "rejected",
        {"message": "Invalid format\ndetail", "status": 400, "stackTrace": stack_trace},
    )
    urns = ["urn:li:dataset:(urn:li:dataPlatform:foo,a,PROD)", "urn:li:tag:b"]
    callback = _fail_records(sink, error, urns)

    reported = sink.report.warnings if as_warnings else sink.report.failures
    assert [r["info"]["urn"] for r in reported] == urns
    assert [r["info"]["workunit_id"] for r in reported] == [f"wu-{u}" for u in urns]
    assert all(r["info"]["stackTrace"] == "line 1\nline 2\nline 3" for r in reported)
    assert all(r["info"]["message"] == "Invalid format" for r in reported)
    assert [c.args[2]["urn"] for c in callback.on_failure.call_args_list] == urns
    # The shared exception is left as the server returned it.
    assert error.info == {
        "message": "Invalid format\ndetail",
        "status": 400,
        "stackTrace": stack_trace,
    }


def test_failed_record_without_stack_trace_still_names_its_urn() -> None:
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.report = DataHubRestSinkReport()
    sink.treat_errors_as_warnings = False
    sink._fail_on_rejected_proposals = False
    sink.config = MagicMock(mode=RestSinkMode.ASYNC_BATCH)
    error = OperationalError("rejected", {"status": 500})
    urns = ["urn:li:tag:a", "urn:li:tag:b"]

    _fail_records(sink, error, urns)

    assert [r["info"] for r in sink.report.failures] == [
        {"status": 500, "urn": u, "workunit_id": f"wu-{u}"} for u in urns
    ]
    assert error.info == {"status": 500}


@pytest.mark.parametrize(
    "mode, error, batch_error",
    [
        (
            RestSinkMode.ASYNC_BATCH,
            TraceValidationError("Persistence failure for URN 'urn:li:tag:a'"),
            True,
        ),
        (RestSinkMode.ASYNC_BATCH, TraceTimeoutError("timed out"), True),
        (
            RestSinkMode.ASYNC_BATCH,
            OperationalError("rejected", {"status": 400}),
            False,
        ),
        (RestSinkMode.ASYNC, TraceValidationError("failed"), False),
    ],
)
def test_trace_error_in_batch_is_marked_as_batch_error(
    mode: RestSinkMode, error: OperationalError, batch_error: bool
) -> None:
    """A batch trace error fails records whose own writes may have succeeded."""
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.report = DataHubRestSinkReport()
    sink.treat_errors_as_warnings = False
    sink._fail_on_rejected_proposals = False
    sink.config = MagicMock(mode=mode)

    _fail_records(sink, error, ["urn:li:tag:a", "urn:li:tag:b"])

    assert [r["info"].get("batch_error", False) for r in sink.report.failures] == [
        batch_error,
        batch_error,
    ]


class TestDataHubRestSinkBatchEmission:
    """Tests for DatahubRestSink._emit_batch_wrapper behavior."""

    def test_emit_batch_wrapper_logs_when_batches_split(self, caplog):
        """Test that _emit_batch_wrapper logs info when emit_mcps returns multiple chunks."""
        from unittest.mock import MagicMock, PropertyMock, patch

        from datahub.emitter.response_helper import TraceData
        from datahub.ingestion.sink.datahub_rest import (
            DatahubRestSink,
            DataHubRestSinkReport,
        )

        # Create mock emitter that returns multiple TraceData objects
        mock_emitter = MagicMock()
        mock_emitter._emit_mcps_with_rejections.return_value = RestliBatchResult(
            [
                TraceData(trace_id="trace-1", data={"urn:li:dataset:1": ["status"]}),
                TraceData(trace_id="trace-2", data={"urn:li:dataset:2": ["status"]}),
            ],
            [],
        )

        # Create sink with mocked emitter property
        with (
            patch.object(
                DatahubRestSink, "__init__", lambda self, *args, **kwargs: None
            ),
            patch.object(
                DatahubRestSink, "emitter", new_callable=PropertyMock
            ) as mock_emitter_prop,
        ):
            mock_emitter_prop.return_value = mock_emitter
            sink = DatahubRestSink.__new__(DatahubRestSink)
            sink._gms_emit_mode = EmitMode.ASYNC
            sink.report = DataHubRestSinkReport()

            # Create test MCPs
            mcps: list = [
                (
                    MetadataChangeProposalWrapper(
                        entityUrn=f"urn:li:dataset:(urn:li:dataPlatform:test,table{i},PROD)",
                        aspect=models.StatusClass(removed=False),
                    ),
                )
                for i in range(2)
            ]

            # Call _emit_batch_wrapper
            with caplog.at_level("INFO"):
                sink._emit_batch_wrapper(mcps)

            # Verify report was updated
            assert sink.report.async_batches_prepared == 1
            assert sink.report.async_batches_split == 2

            # Verify log message
            assert "payload was split into 2 batches" in caplog.text


def test_sync_origin_opt_in_passed_through_in_all_modes():
    from datahub.ingestion.sink.datahub_rest import (
        DatahubRestSinkConfig,
        RestSinkMode,
    )

    # Marker-aware sync routing only ever upgrades a batch to sync, never
    # downgrades it, so it is a no-op in SYNC mode (already synchronous) and the
    # opt-in is passed through unconditionally regardless of sink mode.
    for mode in (RestSinkMode.SYNC, RestSinkMode.ASYNC, RestSinkMode.ASYNC_BATCH):
        emitter = DatahubRestSink.make_emitter(
            DatahubRestSinkConfig(
                server="http://localhost:8080",
                mode=mode,
                respect_mcp_sync_marker=True,
            )
        )
        assert emitter.respect_mcp_sync_marker is True


def test_rest_sink_config_accepts_client_config_dump():
    # The Kafka default sink builds its REST fallback via
    # DatahubRestSinkConfig(**DatahubClientConfig(...).model_dump()). Under
    # ConfigModel's extra="forbid", that round-trip breaks the moment a base
    # client-config field isn't also a DatahubRestSinkConfig field. Guard it so
    # such a drift fails here (a targeted unit test) instead of at runtime on
    # every Kafka-default ingestion run.
    client = DatahubClientConfig(server="http://localhost:8080")
    cfg = DatahubRestSinkConfig(**client.model_dump())
    assert cfg.server == "http://localhost:8080"


def test_sink_declines_env_oauth_on_origin_mismatch(monkeypatch):
    # Regression: DATAHUB_AUTH_TYPE set but the sink server != DATAHUB_GMS_URL ->
    # the sink declines env OAuth (origin guard). The emitter must NOT re-resolve
    # and attach the bearer token to the mismatched host.
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://env-gms:8080")
    config = DatahubRestSinkConfig(server="http://other-gms:8080")
    emitter = DatahubRestSink._make_emitter(
        config, DatahubRestSink._resolve_auth(config)
    )
    assert emitter._session.auth is None
    # The guard must survive the emitter -> graph rebuild (pipeline bootstrap
    # does `self.graph = self.sink.to_graph()`): from_emitter must carry the
    # source auth verbatim, or the derived graph re-resolves and sends tokens to
    # the host the sink refused.
    assert emitter.to_graph()._session.auth is None


@pytest.mark.parametrize("server", ["http://gms:8080", "__from_env__"])
def test_sink_applies_env_oauth_on_origin_match(monkeypatch, server):
    monkeypatch.setenv("DATAHUB_AUTH_TYPE", "oidc_client_credentials")
    monkeypatch.setenv("DATAHUB_AUTH_TOKEN_ENDPOINT", "http://idp/token")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("DATAHUB_AUTH_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://gms:8080")
    config = DatahubRestSinkConfig(server=server)
    emitter = DatahubRestSink._make_emitter(
        config, DatahubRestSink._resolve_auth(config)
    )
    assert isinstance(emitter._session.auth, TokenProviderAuth)
    # Same rebuild, opposite direction: a graph derived from an authenticated
    # emitter must keep those credentials (and share the one token provider
    # rather than minting a second one against the IdP).
    graph = emitter.to_graph()
    assert graph._session.auth is emitter._session.auth


class TestRestSinkRejectedProposals:
    """A Rest.li batch that GMS writes without some of its proposals answers
    "success; skipped N invalid proposal(s): <json list>". The sink must report those
    records against their workunits instead of counting them as written."""

    GOOD_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.good,PROD)"
    BAD_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.bad,NOT_A_FABRIC)"
    REASON = "Invalid urn: NOT_A_FABRIC is not an enum symbol"

    def _send(
        self,
        requests_mock: requests_mock_module.Mocker,
        monkeypatch: pytest.MonkeyPatch,
        urns: List[str],
        response: Callable[[List[str]], str],
        # None leaves the environment variable as the test set it.
        fail_on_rejected: Optional[bool] = False,
        max_per_batch: int = 2,
        mode: str = "ASYNC_BATCH",
        make_record: Optional[Callable[[str], Any]] = None,
        sink_config: Optional[Dict[str, Any]] = None,
        status_code: int = 200,
        treat_errors_as_warnings: bool = False,
    ) -> Tuple[DataHubRestSinkReport, MagicMock]:
        """Sends one record per urn (a status MCP unless make_record is given).
        GMS answers each request with response(urns of that request): the value of
        a 200, or the message of an error with status_code."""
        if fail_on_rejected:
            monkeypatch.setenv(
                "DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", "true"
            )
        elif fail_on_rejected is False:
            monkeypatch.delenv(
                "DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", raising=False
            )
        requests_mock.get(
            f"{MOCK_GMS_ENDPOINT}/config",
            json={
                "noCode": "true",
                "versions": {"acryldata/datahub": {"version": "v1.3.0"}},
            },
        )

        def answer(request: Any, context: Any) -> dict:
            body = request.json()
            sent = [p.get("entityUrn") for p in body.get("proposals", [])] or [
                body["proposal"].get("entityUrn")
            ]
            if status_code != 200:
                context.status_code = status_code
                return {"status": status_code, "message": response(sent)}
            return {"value": response(sent)}

        for action in ("ingestProposalBatch", "ingestProposal"):
            requests_mock.post(
                f"{MOCK_GMS_ENDPOINT}/aspects?action={action}", json=answer
            )

        sink = DatahubRestSink.create(
            {
                "server": MOCK_GMS_ENDPOINT,
                "mode": mode,
                "max_per_batch": max_per_batch,
                "max_threads": 1,
                **(sink_config or {}),
            },
            PipelineContext(run_id="rejected-proposals-test"),
        )
        sink.handle_work_unit_start(
            MetadataWorkUnit(
                id="wu",
                mcp=MetadataChangeProposalWrapper(
                    entityUrn=self.GOOD_URN, aspect=models.StatusClass(removed=False)
                ),
                treat_errors_as_warnings=treat_errors_as_warnings,
            )
        )
        # Wraps the pipeline's callback so its logging runs too.
        callback = MagicMock(wraps=LoggingCallback())
        for urn in urns:
            sink.write_record_async(
                RecordEnvelope(
                    make_record(urn)
                    if make_record
                    else MetadataChangeProposalWrapper(
                        entityUrn=urn, aspect=models.StatusClass(removed=False)
                    ),
                    metadata={"workunit_id": f"wu-{urn}"},
                ),
                callback,
            )
        sink.close()
        return sink.report, callback

    @classmethod
    def _skipped(cls, rejected_urns: List[str], aspect: str = "status") -> str:
        if not rejected_urns:
            return "success"
        listed = [
            {"urn": urn, "aspectName": aspect, "reason": cls.REASON}
            for urn in rejected_urns
        ]
        return (
            f"success; skipped {len(rejected_urns)} invalid proposal(s): "
            f"{json.dumps(listed)}"
        )

    @staticmethod
    def _all_rejected(sent: List[str]) -> str:
        return f"Every proposal was rejected: {sent[0]} status: bad"

    @staticmethod
    def _posts(requests_mock: requests_mock_module.Mocker) -> int:
        return sum(1 for r in requests_mock.request_history if r.method == "POST")

    @staticmethod
    def _only_entry(entries: list) -> dict:
        assert len(entries) == 1
        return entries[0]

    @staticmethod
    def _split_entries(entries: list) -> Tuple[list, list]:
        """Report entries of records (they carry a workunit), and the others."""
        own = [e for e in entries if "workunit_id" in e["info"]]
        return own, [e for e in entries if "workunit_id" not in e["info"]]

    def _run_batch(
        self,
        requests_mock: requests_mock_module.Mocker,
        monkeypatch: pytest.MonkeyPatch,
        fail_on_rejected: bool,
    ) -> DataHubRestSinkReport:
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN, self.BAD_URN],
            lambda sent: self._skipped([self.BAD_URN]),
            fail_on_rejected=fail_on_rejected,
        )

        # Both records went out in one request.
        assert self._posts(requests_mock) == 1
        assert report.total_records_written == 1
        callback.on_success.assert_called_once()
        callback.on_failure.assert_called_once()
        assert callback.on_failure.call_args[0][0].record.entityUrn == self.BAD_URN
        return report

    def test_rejected_record_is_a_warning_by_default(self, requests_mock, monkeypatch):
        report = self._run_batch(requests_mock, monkeypatch, fail_on_rejected=False)
        assert len(report.failures) == 0
        info = self._only_entry(report.warnings)["info"]
        assert info["urn"] == self.BAD_URN
        assert info["workunit_id"] == f"wu-{self.BAD_URN}"
        assert self.REASON in str(info["rejected"])

    def test_rejected_record_is_a_failure_when_switched_on(
        self, requests_mock, monkeypatch
    ):
        report = self._run_batch(requests_mock, monkeypatch, fail_on_rejected=True)
        assert len(report.warnings) == 0
        info = self._only_entry(report.failures)["info"]
        assert info["urn"] == self.BAD_URN
        assert info["workunit_id"] == f"wu-{self.BAD_URN}"

    def test_every_named_rejection_is_matched_to_its_record(
        self, requests_mock, monkeypatch
    ):
        good = [
            f"urn:li:dataset:(urn:li:dataPlatform:hive,db.good{i},PROD)"
            for i in range(60)
        ]
        bad = [
            f"urn:li:dataset:(urn:li:dataPlatform:hive,db.bad{i},NOT_A_FABRIC)"
            for i in range(40)
        ]
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            good + bad,
            lambda sent: self._skipped([u for u in sent if "NOT_A_FABRIC" in u]),
            max_per_batch=100,
        )

        assert report.total_records_written == 60
        assert callback.on_success.call_count == 60
        assert {
            c.args[0].record.entityUrn for c in callback.on_failure.call_args_list
        } == set(bad)

    def test_same_urn_and_aspect_twice_are_both_reported(
        self, requests_mock, monkeypatch
    ):
        # GMS names the urn and aspect, not which of the two it rejected, so the
        # sink reports both: the conservative outcome.
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.BAD_URN, self.BAD_URN],
            lambda sent: self._skipped([self.BAD_URN]),
        )

        assert report.total_records_written == 0
        assert callback.on_failure.call_count == 2
        assert len(report.warnings) == 2

    @pytest.mark.parametrize("fail_on_rejected", [False, True])
    def test_unmatched_rejection_leaves_the_batch_unconfirmed(
        self, requests_mock, monkeypatch, caplog, fail_on_rejected
    ):
        # The server writes the urn differently from the client, so the sink can't
        # tell which record it rejected.
        written_differently = self.BAD_URN.replace("db.bad", "DB.BAD")
        with caplog.at_level(logging.WARNING):
            report, callback = self._send(
                requests_mock,
                monkeypatch,
                [self.GOOD_URN, self.BAD_URN],
                lambda sent: self._skipped([written_differently]),
                fail_on_rejected=fail_on_rejected,
            )

        assert report.total_records_written == 0
        callback.on_success.assert_not_called()
        assert callback.on_failure.call_count == 2
        entries = report.failures if fail_on_rejected else report.warnings
        assert written_differently in str(self._only_entry(entries)["info"]["rejected"])
        # A warning is not logged as an error for each record.
        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        assert len(errors) == (2 if fail_on_rejected else 0)

    def test_unreadable_response_leaves_a_record_without_urn_unconfirmed(
        self, requests_mock, monkeypatch
    ):
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN],
            lambda sent: "success; skipped 1 invalid proposal(s): something unreadable",
            make_record=lambda urn: models.MetadataChangeProposalClass(
                entityType="dataset",
                changeType="UPSERT",
                entityKeyAspect=models.GenericAspectClass(
                    contentType="application/json", value=b"{}"
                ),
            ),
        )

        assert report.total_records_written == 0
        callback.on_failure.assert_called_once()
        assert len(report.warnings) == 1

    @pytest.mark.parametrize(
        "env, recipe, fails",
        [(None, True, True), ("true", False, False), ("true", None, True)],
    )
    def test_recipe_option_wins_over_the_environment(
        self, requests_mock, monkeypatch, env, recipe, fails
    ):
        if env:
            monkeypatch.setenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", env)
        else:
            monkeypatch.delenv(
                "DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", raising=False
            )
        report, _ = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN, self.BAD_URN],
            lambda sent: self._skipped([self.BAD_URN]),
            fail_on_rejected=None,
            sink_config={"fail_on_rejected_proposals": recipe},
        )
        assert len(report.failures if fails else report.warnings) == 1
        assert len(report.warnings if fails else report.failures) == 0

    @pytest.mark.parametrize("mode", ["ASYNC_BATCH", "ASYNC", "SYNC"])
    @pytest.mark.parametrize("fail_on_rejected", [False, True])
    def test_request_refused_as_a_whole_fails_the_run(
        self, requests_mock, monkeypatch, mode, fail_on_rejected
    ):
        # Nothing of it was written, and it has always failed the run: the
        # warn-first default covers only proposals left out of a written request.
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.BAD_URN],
            self._all_rejected,
            fail_on_rejected=fail_on_rejected,
            mode=mode,
            status_code=400,
        )

        assert report.total_records_written == 0
        callback.on_success.assert_not_called()
        callback.on_failure.assert_called_once()
        assert len(report.warnings) == 0
        records, _ = self._split_entries(report.failures)
        assert self._only_entry(records)["info"]["urn"] == self.BAD_URN

    def test_refused_request_gives_each_record_a_short_reason(
        self, requests_mock, monkeypatch
    ):
        other_errors = "; ".join(
            f"urn:li:tag:t{i} status: {'x' * 500}" for i in range(9)
        )
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN, self.BAD_URN],
            lambda sent: f"Every proposal was rejected: {other_errors}",
            status_code=400,
        )

        assert report.total_records_written == 0
        records, requests = self._split_entries(report.failures)
        assert [f["info"]["urn"] for f in records] == [self.GOOD_URN, self.BAD_URN]
        for failure in records:
            assert failure["info"]["rejected"] == [
                f"{failure['info']['urn']} status: {REFUSED_REQUEST_REASON}"
            ]
        # The server's message, naming the errors, is reported once for the request.
        server_message = self._only_entry(requests)["info"]["server_message"]
        assert server_message.startswith("Every proposal was rejected: urn:li:tag:t0")

    @staticmethod
    def _key_only(urn: str) -> models.MetadataChangeProposalClass:
        # Sent without a urn: GMS derives it from the key aspect.
        return models.MetadataChangeProposalClass(
            entityType="dataset",
            changeType="UPSERT",
            entityKeyAspect=models.GenericAspectClass(
                contentType="application/json", value=b"{}"
            ),
        )

    def test_refused_request_fails_a_record_without_urn(
        self, requests_mock, monkeypatch
    ):
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN],
            lambda sent: "Every proposal was rejected: bad key",
            make_record=self._key_only,
            status_code=400,
        )

        assert report.total_records_written == 0
        callback.on_failure.assert_called_once()
        records, requests = self._split_entries(report.failures)
        assert len(records) == 1
        assert len(requests) == 1
        assert len(report.warnings) == 0

    @pytest.mark.parametrize("without_urn", [False, True])
    def test_unconfirmed_record_does_not_spill_to_another_request(
        self, requests_mock, monkeypatch, without_urn
    ):
        # Two records with the same urn (or both without one) go out in separate
        # requests; only the second request has a rejection naming nothing.
        monkeypatch.setattr(rest_emitter, "BATCH_INGEST_MAX_PAYLOAD_LENGTH", 1)
        answers = iter(["success", "success; skipped 1 invalid proposal(s): ???"])
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN, self.GOOD_URN],
            lambda sent: next(answers),
            make_record=self._key_only if without_urn else None,
        )

        assert self._posts(requests_mock) == 2
        assert report.total_records_written == 1
        callback.on_success.assert_called_once()
        callback.on_failure.assert_called_once()

    def test_unmatched_rejection_leaves_only_its_request_unconfirmed(
        self, requests_mock, monkeypatch
    ):
        written_differently = self.BAD_URN.replace("db.bad", "DB.BAD")
        # One proposal per request, so the batch goes out as two requests.
        monkeypatch.setattr(rest_emitter, "BATCH_INGEST_MAX_PAYLOAD_LENGTH", 1)
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN, self.BAD_URN],
            lambda sent: (
                self._skipped([written_differently])
                if self.BAD_URN in sent
                else "success"
            ),
        )

        assert self._posts(requests_mock) == 2
        assert report.total_records_written == 1
        assert callback.on_success.call_args[0][0].record.entityUrn == self.GOOD_URN
        assert callback.on_failure.call_args[0][0].record.entityUrn == self.BAD_URN

    @pytest.mark.parametrize("mode", ["ASYNC_BATCH", "ASYNC", "SYNC"])
    def test_server_error_is_a_failure(self, requests_mock, monkeypatch, mode):
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN],
            lambda sent: "Internal error",
            mode=mode,
            status_code=500,
        )

        assert report.total_records_written == 0
        callback.on_failure.assert_called_once()
        assert len(report.warnings) == 0
        assert self._only_entry(report.failures)["info"]["urn"] == self.GOOD_URN

    @pytest.mark.parametrize("all_rejected", [False, True])
    def test_errors_treated_as_warnings_win_over_the_switch(
        self, requests_mock, monkeypatch, caplog, all_rejected
    ):
        written_differently = self.BAD_URN.replace("db.bad", "DB.BAD")
        with caplog.at_level(logging.WARNING):
            report, callback = self._send(
                requests_mock,
                monkeypatch,
                [self.BAD_URN],
                self._all_rejected
                if all_rejected
                else lambda sent: self._skipped([written_differently]),
                fail_on_rejected=True,
                status_code=400 if all_rejected else 200,
                treat_errors_as_warnings=True,
            )

        assert len(report.failures) == 0
        # Refused: the record's entry and the request's; unmatched: the request's.
        assert len(report.warnings) == (2 if all_rejected else 1)
        callback.on_failure.assert_called_once()
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]

    def test_warning_log_names_the_record(self, requests_mock, monkeypatch, caplog):
        with caplog.at_level(logging.WARNING):
            self._run_batch(requests_mock, monkeypatch, fail_on_rejected=False)
        logged = "\n".join(
            r.getMessage()
            for r in caplog.records
            if r.name == "datahub.ingestion.run.sink_callback"
        )
        assert self.BAD_URN in logged
        assert self.REASON in logged

    @staticmethod
    def _mce(urn: str) -> models.MetadataChangeEventClass:
        return models.MetadataChangeEventClass(
            proposedSnapshot=models.DatasetSnapshotClass(
                urn=urn,
                aspects=[
                    models.StatusClass(removed=False),
                    models.DatasetPropertiesClass(description="d"),
                ],
            )
        )

    @pytest.mark.parametrize("mode", ["ASYNC", "SYNC"])
    @pytest.mark.parametrize("fail_on_rejected", [False, True])
    def test_rejected_mce_follows_the_policy_in_unbatched_modes(
        self, requests_mock, monkeypatch, mode, fail_on_rejected
    ):
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN],
            lambda sent: self._skipped([self.GOOD_URN], aspect="datasetProperties"),
            fail_on_rejected=fail_on_rejected,
            mode=mode,
            make_record=self._mce,
        )

        callback.on_success.assert_not_called()
        callback.on_failure.assert_called_once()
        entries = report.failures if fail_on_rejected else report.warnings
        assert len(report.warnings if fail_on_rejected else report.failures) == 0
        entry = self._only_entry(entries)
        assert entry["info"]["urn"] == self.GOOD_URN
        assert entry["info"]["workunit_id"] == f"wu-{self.GOOD_URN}"
        assert self.REASON in str(entry["info"]["rejected"])

    @pytest.mark.parametrize("mode", ["ASYNC_BATCH", "ASYNC", "SYNC"])
    def test_accepted_records_are_written(self, requests_mock, monkeypatch, mode):
        report, callback = self._send(
            requests_mock,
            monkeypatch,
            [self.GOOD_URN, self.BAD_URN],
            lambda sent: "success",
            mode=mode,
        )

        assert report.total_records_written == 2
        assert callback.on_success.call_count == 2
        callback.on_failure.assert_not_called()
        assert len(report.warnings) == 0

    def test_record_matching(self):
        from datahub.ingestion.sink.datahub_rest import _names_record

        properties = RejectedProposal(
            urn=self.GOOD_URN, aspect_name="datasetProperties", reason="bad"
        )
        unnamed = RejectedProposal(urn=None, aspect_name=None, reason="bad")
        key_only = models.MetadataChangeProposalClass(
            entityType="dataset", changeType="UPSERT", entityUrn=self.GOOD_URN
        )
        no_urn = models.MetadataChangeProposalClass(
            entityType="dataset", changeType="UPSERT"
        )

        # An MCE matches a rejection of any of its aspects.
        assert _names_record(properties, self._mce(self.GOOD_URN))
        # An MCP matches only its own aspect, even without one.
        assert not _names_record(properties, key_only)
        # A rejection that names nothing matches no record, even one without a urn.
        assert not _names_record(unnamed, no_urn)


class TestRejectedProposalsSetting:
    """The setting reaches every client the sink or a graph makes."""

    BAD_URN = TestRestSinkRejectedProposals.BAD_URN
    BATCH_URL = f"{MOCK_GMS_ENDPOINT}/aspects?action=ingestProposalBatch"

    @pytest.fixture(autouse=True)
    def _gms(self, requests_mock):
        requests_mock.get(
            f"{MOCK_GMS_ENDPOINT}/config",
            json={
                "noCode": "true",
                "versions": {"acryldata/datahub": {"version": "v1.3.0"}},
            },
        )
        requests_mock.post(
            self.BATCH_URL,
            json={"value": TestRestSinkRejectedProposals._skipped([self.BAD_URN])},
        )

    def _mcp(self) -> MetadataChangeProposalWrapper:
        return MetadataChangeProposalWrapper(
            entityUrn=self.BAD_URN, aspect=models.StatusClass(removed=False)
        )

    @pytest.mark.parametrize(
        "env, recipe, raises",
        [("false", None, False), ("true", None, True), ("true", False, False)],
    )
    def test_sink_graph_follows_the_setting(self, monkeypatch, env, recipe, raises):
        # The pipeline uses sink.to_graph() as ctx.graph when the recipe has no
        # datahub_api, so sources writing through it get the user's setting.
        monkeypatch.setenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", env)
        config: Dict[str, Any] = {"server": MOCK_GMS_ENDPOINT}
        if recipe is not None:
            config["fail_on_rejected_proposals"] = recipe
        with DatahubRestSink.create(config, PipelineContext(run_id="t")) as sink:
            graph = sink.to_graph()
            assert graph is not None
            with (
                pytest.raises(OperationalError) if raises else contextlib.nullcontext()
            ):
                graph.emit_mcps([self._mcp()], emit_mode=EmitMode.SYNC_PRIMARY)

    def test_make_rest_sink_keeps_the_callers_setting(self, monkeypatch):
        monkeypatch.setenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", "true")
        graph = DataHubGraph(DatahubClientConfig(server=MOCK_GMS_ENDPOINT))
        with graph.make_rest_sink(
            extra_sink_config={"fail_on_rejected_proposals": False}
        ) as sink:
            sink.emit_async(self._mcp())
        assert len(sink.report.failures) == 0
        assert len(sink.report.warnings) == 1

    def test_emit_all_logs_rejected_writes(self, monkeypatch, caplog):
        monkeypatch.setenv("DATAHUB_REST_EMITTER_FAIL_ON_REJECTED_PROPOSALS", "false")
        graph = DataHubGraph(DatahubClientConfig(server=MOCK_GMS_ENDPOINT))
        with caplog.at_level(logging.WARNING):
            graph.emit_all([self._mcp()])
        assert "1 warning(s) while emitting records" in caplog.text
        assert self.BAD_URN in caplog.text


def test_emit_wrapper_sends_mce_as_one_mcp_batch():
    status = models.StatusClass(removed=False)
    properties = models.DatasetPropertiesClass(description="d")
    mce = models.MetadataChangeEventClass(
        proposedSnapshot=models.DatasetSnapshotClass(
            urn="urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
            aspects=[status, properties],
        )
    )
    mock_emitter = MagicMock()
    mock_emitter._emit_mcps_with_rejections.return_value = RestliBatchResult([], [])
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink._emitter_thread_local = threading.local()
    sink._emitter_thread_local.emitter = mock_emitter
    sink.report = DataHubRestSinkReport()

    sink._emit_wrapper(mce, emit_mode=EmitMode.SYNC_PRIMARY)

    mock_emitter.emit.assert_not_called()
    send = mock_emitter._emit_mcps_with_rejections
    send.assert_called_once()
    emitted = send.call_args.args[0]
    assert all(isinstance(m, MetadataChangeProposalWrapper) for m in emitted)
    assert [m.aspect for m in emitted] == [status, properties]
    assert send.call_args.kwargs["emit_mode"] == EmitMode.SYNC_PRIMARY


def test_emit_batch_wrapper_expands_mces_in_order():
    status = models.StatusClass(removed=False)
    properties = models.DatasetPropertiesClass(description="d")
    mce = models.MetadataChangeEventClass(
        proposedSnapshot=models.DatasetSnapshotClass(
            urn="urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
            aspects=[status, properties],
        )
    )
    mcp = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:foo,baz,PROD)",
        aspect=models.StatusClass(removed=True),
    )
    mock_emitter = MagicMock()
    mock_emitter._emit_mcps_with_rejections.return_value = RestliBatchResult([], [])
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink._emitter_thread_local = threading.local()
    sink._emitter_thread_local.emitter = mock_emitter
    sink.report = DataHubRestSinkReport()
    sink._gms_emit_mode = EmitMode.ASYNC

    sink._emit_batch_wrapper([(mce,), (mcp,)])

    emitted = mock_emitter._emit_mcps_with_rejections.call_args.args[0]
    assert [m.aspect for m in emitted] == [status, properties, mcp.aspect]
    assert all(isinstance(m, MetadataChangeProposalWrapper) for m in emitted)


def test_sink_skips_mce_without_aspects() -> None:
    mce = models.MetadataChangeEventClass(
        proposedSnapshot=models.DatasetSnapshotClass(
            urn="urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
            aspects=[],
        )
    )
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.config = DatahubRestSinkConfig(
        server=MOCK_GMS_ENDPOINT, mode=RestSinkMode.ASYNC_BATCH
    )
    sink.executor = MagicMock()
    sink.report = DataHubRestSinkReport()
    callback = MagicMock()
    envelope: RecordEnvelope = RecordEnvelope(mce, metadata={})

    sink.write_record_async(envelope, callback)

    sink.executor.submit.assert_not_called()
    callback.on_success.assert_called_once()
    assert callback.on_success.call_args.args[0] is envelope
    callback.on_failure.assert_not_called()
    assert len(sink.report.warnings) == 1


def test_write_record_async_fails_only_the_invalid_record():
    """An unreadable urn must not be batched with, or fail, its valid siblings.

    ASYNC_BATCH is the mode at risk: emit_mcps is all-or-nothing and
    BatchPartitionExecutor attributes a single batch failure to every record in
    it, so the guard has to run per record in the sink rather than only in the
    emitter.
    """
    from datahub.utilities.partition_executor import BatchPartitionExecutor

    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.config = DatahubRestSinkConfig(
        server=MOCK_GMS_ENDPOINT, mode=RestSinkMode.ASYNC_BATCH
    )
    sink.report = MagicMock()
    sink.executor = MagicMock(spec=BatchPartitionExecutor)
    sink._gms_emit_mode = EmitMode.ASYNC

    write_callback = MagicMock()

    bad = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dashboard:(looker,my_dashboard (copy))",
        aspect=models.StatusClass(removed=False),
    )
    sink.write_record_async(RecordEnvelope(bad, metadata={}), write_callback)

    write_callback.on_failure.assert_called_once()
    sink.executor.submit.assert_not_called()

    good = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)",
        aspect=models.StatusClass(removed=False),
    )
    sink.write_record_async(RecordEnvelope(good, metadata={}), write_callback)

    sink.executor.submit.assert_called_once()
    write_callback.on_failure.assert_called_once()


def test_sync_mode_reports_rejected_record_as_failure():
    """SYNC must count a rejected record in the sink report like the async
    modes do; the default LoggingCallback only logs, so the run would pass."""
    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.config = DatahubRestSinkConfig(
        server=MOCK_GMS_ENDPOINT, mode=RestSinkMode.SYNC
    )
    sink.report = MagicMock()
    sink._emitter_thread_local = threading.local()
    sink._emitter_thread_local.emitter = DatahubRestEmitter(MOCK_GMS_ENDPOINT)
    sink._gms_emit_mode = EmitMode.SYNC_PRIMARY

    bad = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dashboard:(looker,my_dashboard (copy))",
        aspect=models.StatusClass(removed=False),
    )
    write_callback = MagicMock()
    sink.write_record_async(RecordEnvelope(bad, metadata={}), write_callback)

    write_callback.on_failure.assert_called_once()
    sink.report.report_failure.assert_called_once()


@pytest.mark.timeout(10)
@pytest.mark.parametrize("mode", list(RestSinkMode))
def test_flush_reports_refused_records_before_close(
    requests_mock: requests_mock_module.Mocker, mode: RestSinkMode
) -> None:
    requests_mock.get(f"{MOCK_GMS_ENDPOINT}/config", json={"noCode": "true"})
    requests_mock.post(
        requests_mock_module.ANY, status_code=422, json={"message": "refused"}
    )
    config = DatahubRestSinkConfig(server=MOCK_GMS_ENDPOINT, mode=mode)
    with DatahubRestSink(PipelineContext(run_id="flush-test"), config) as sink:
        sink.flush()
        for written in (1, 2):
            sink.write_record_async(
                RecordEnvelope(
                    MetadataChangeProposalWrapper(
                        entityUrn=f"urn:li:corpuser:user-{written}",
                        aspect=models.StatusClass(removed=False),
                    ),
                    metadata={},
                ),
                NoopWriteCallback(),
            )
            sink.flush()
            assert len(sink.report.failures) == written
            assert sink.report.pending_requests == 0


def test_async_batch_lets_soft_delete_of_bad_urn_through():
    """Stale-entity removal soft-deletes urns stored by earlier runs."""
    from datahub.utilities.partition_executor import BatchPartitionExecutor

    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.config = DatahubRestSinkConfig(
        server=MOCK_GMS_ENDPOINT, mode=RestSinkMode.ASYNC_BATCH
    )
    sink.report = MagicMock()
    sink.executor = MagicMock(spec=BatchPartitionExecutor)
    sink._gms_emit_mode = EmitMode.ASYNC

    soft_delete = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dashboard:(looker,my_dashboard (copy))",
        aspect=models.StatusClass(removed=True),
    )
    write_callback = MagicMock()
    sink.write_record_async(RecordEnvelope(soft_delete, metadata={}), write_callback)

    sink.executor.submit.assert_called_once()
    write_callback.on_failure.assert_not_called()


def test_async_batch_lets_soft_delete_mce_of_bad_urn_through():
    """Same exemption as for MCPs: SYNC and ASYNC split the MCE and accept it."""
    from datahub.metadata.com.linkedin.pegasus2avro.mxe import MetadataChangeEvent
    from datahub.utilities.partition_executor import BatchPartitionExecutor

    sink = DatahubRestSink.__new__(DatahubRestSink)
    sink.config = DatahubRestSinkConfig(
        server=MOCK_GMS_ENDPOINT, mode=RestSinkMode.ASYNC_BATCH
    )
    sink.report = MagicMock()
    sink.executor = MagicMock(spec=BatchPartitionExecutor)
    sink._gms_emit_mode = EmitMode.ASYNC

    mce = MetadataChangeEvent(
        proposedSnapshot=models.DashboardSnapshotClass(
            urn="urn:li:dashboard:(looker,my_dashboard (copy))",
            aspects=[models.StatusClass(removed=True)],
        )
    )
    write_callback = MagicMock()
    sink.write_record_async(RecordEnvelope(mce, metadata={}), write_callback)

    sink.executor.submit.assert_called_once()
    write_callback.on_failure.assert_not_called()
