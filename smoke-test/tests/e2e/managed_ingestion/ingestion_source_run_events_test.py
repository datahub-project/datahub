import logging
import time
from typing import Iterator, List, Optional

import pytest

from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DataHubIngestionSourceRunEventClass,
    DataHubIngestionSourceRunSummaryClass,
    ExecutionRequestResultClass,
)
from tests.e2e.utils import delete_urn, execute_graphql, unique_suffix, with_test_retry
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.INGESTION)

_RECIPE = '{"source":{"type":"mysql","config":{"host_port":"localhost:3306"}}}'

_CREATE_SOURCE = """mutation createIngestionSource($input: UpdateIngestionSourceInput!) {
    createIngestionSource(input: $input)
}"""

_DELETE_SOURCE = """mutation deleteIngestionSource($urn: String!) {
    deleteIngestionSource(urn: $urn)
}"""

_CREATE_RUN = """mutation createIngestionExecutionRequest($input: CreateIngestionExecutionRequestInput!) {
    createIngestionExecutionRequest(input: $input)
}"""

_LIST_RUNS = """query listExecutionRequests($input: ListExecutionRequestsInput!) {
    listExecutionRequests(input: $input) {
        total
    }
}"""

_LIST_SOURCES = """query listIngestionSources($input: ListIngestionSourcesInput!) {
    listIngestionSources(input: $input) {
        ingestionSources {
            urn
        }
    }
}"""


def _create_source(auth_session, name: str) -> str:
    return execute_graphql(
        auth_session,
        _CREATE_SOURCE,
        # No executor picks up this executorId, so runs stay pending and the
        # test decides when a result arrives.
        {
            "input": {
                "name": name,
                "type": "mysql",
                "config": {"recipe": _RECIPE, "executorId": "smoke-no-executor"},
            }
        },
        no_sync_wait=True,
    )["data"]["createIngestionSource"]


def _run(auth_session, source_urn: str, run_urns: List[str]) -> str:
    run_urn = execute_graphql(
        auth_session, _CREATE_RUN, {"input": {"ingestionSourceUrn": source_urn}}
    )["data"]["createIngestionExecutionRequest"]
    run_urns.append(run_urn)
    return run_urn


def _list_sources(
    auth_session, source_urns: List[str], status: Optional[str] = None
) -> List[str]:
    filters = [{"field": "urn", "values": source_urns}]
    if status is not None:
        filters.append({"field": "lastRunStatus", "values": [status]})
    listing = execute_graphql(
        auth_session,
        _LIST_SOURCES,
        {
            "input": {
                "query": "*",
                "start": 0,
                "count": len(source_urns),
                "filters": filters,
                "sort": {
                    "field": "lastRunRequestedAtMillis",
                    "sortOrder": "DESCENDING",
                },
            }
        },
    )["data"]["listIngestionSources"]
    return [source["urn"] for source in listing["ingestionSources"]]


@with_test_retry()
def _ensure_run_event(
    graph_client: DataHubGraph, source_urn: str, run_urn: str, status: str
) -> DataHubIngestionSourceRunEventClass:
    event = graph_client.get_latest_timeseries_value(
        source_urn,
        DataHubIngestionSourceRunEventClass,
        {"executionRequest": run_urn, "status": status},
    )
    assert event is not None
    return event


@with_test_retry()
def _ensure_summary(
    graph_client: DataHubGraph, source_urn: str, run_urn: str, status: str
) -> DataHubIngestionSourceRunSummaryClass:
    summary = graph_client.get_aspect(source_urn, DataHubIngestionSourceRunSummaryClass)
    assert summary is not None
    assert summary.lastExecutionRequest == run_urn
    assert summary.lastRunStatus == status
    return summary


def _set_status(graph_client: DataHubGraph, run_urn: str, status: str) -> None:
    graph_client.emit_mcp(
        MetadataChangeProposalWrapper(
            entityUrn=run_urn, aspect=ExecutionRequestResultClass(status=status)
        ),
        emit_mode=EmitMode.SYNC_PRIMARY,
    )


@with_test_retry()
def _ensure_run_indexed(auth_session, run_urn: str, status: str) -> None:
    """The hook looks up the replacement for a rolled-back success in the search index."""
    total = execute_graphql(
        auth_session,
        _LIST_RUNS,
        {
            "input": {
                "start": 0,
                "count": 1,
                "filters": [
                    {"field": "urn", "values": [run_urn]},
                    {"field": "executionResultStatus", "values": [status]},
                ],
            }
        },
    )["data"]["listExecutionRequests"]["total"]
    assert total == 1


@with_test_retry()
def _ensure_listed(
    auth_session,
    source_urns: List[str],
    expected: List[str],
    status: Optional[str] = None,
) -> None:
    assert _list_sources(auth_session, source_urns, status) == expected


@pytest.fixture()
def source_urns(auth_session) -> Iterator[List[str]]:
    suffix = unique_suffix()
    urns = [
        _create_source(auth_session, f"SMOKE_INGESTION_RUN_EVENTS_{i}_{suffix}")
        for i in range(2)
    ]
    yield urns
    for urn in urns:
        try:
            execute_graphql(auth_session, _DELETE_SOURCE, {"urn": urn})
        except Exception:
            logger.warning("cleanup failed for %s", urn, exc_info=True)


@pytest.fixture()
def run_urns(graph_client) -> Iterator[List[str]]:
    """Execution requests a test creates; deleting a source leaves its runs behind."""
    urns: List[str] = []
    yield urns
    for urn in urns:
        try:
            delete_urn(graph_client, urn)
        except Exception:
            logger.warning("cleanup failed for %s", urn, exc_info=True)


def test_list_sorts_by_last_run(auth_session, graph_client, source_urns, run_urns):
    first, second = source_urns
    first_run = _run(auth_session, first, run_urns)
    # Distinct request times, so the expected order does not depend on a tie.
    time.sleep(0.05)
    second_run = _run(auth_session, second, run_urns)

    first_summary = _ensure_summary(graph_client, first, first_run, "PENDING")
    second_summary = _ensure_summary(graph_client, second, second_run, "PENDING")
    assert (
        second_summary.lastRunRequestedAtMillis > first_summary.lastRunRequestedAtMillis
    )
    _ensure_listed(auth_session, source_urns, [second, first])

    newer_first_run = _run(auth_session, first, run_urns)
    _ensure_summary(graph_client, first, newer_first_run, "PENDING")
    _ensure_listed(auth_session, source_urns, [first, second])


def test_list_filters_by_last_run_status(
    auth_session, graph_client, source_urns, run_urns
):
    succeeded, pending = source_urns
    succeeded_run = _run(auth_session, succeeded, run_urns)
    pending_run = _run(auth_session, pending, run_urns)
    _ensure_run_event(graph_client, pending, pending_run, "PENDING")

    _set_status(graph_client, succeeded_run, "SUCCESS")

    event = _ensure_run_event(graph_client, succeeded, succeeded_run, "SUCCESS")
    assert event.sourceType == "mysql"
    assert event.executorId == "smoke-no-executor"
    summary = _ensure_summary(graph_client, succeeded, succeeded_run, "SUCCESS")
    assert summary.lastSuccessfulRunRequestedAtMillis == event.requestedAtMillis
    _ensure_listed(auth_session, source_urns, [succeeded], status="SUCCESS")


def test_older_run_finishing_late_keeps_the_latest_run(
    auth_session, graph_client, source_urns, run_urns
):
    source = source_urns[0]
    older_run = _run(auth_session, source, run_urns)
    time.sleep(0.05)
    newer_run = _run(auth_session, source, run_urns)
    _ensure_summary(graph_client, source, newer_run, "PENDING")

    _set_status(graph_client, older_run, "TIMEOUT")

    older_event = _ensure_run_event(graph_client, source, older_run, "TIMEOUT")
    summary = _ensure_summary(graph_client, source, newer_run, "PENDING")
    assert summary.lastFailedRunRequestedAtMillis == older_event.requestedAtMillis


def test_rollback_of_the_last_success_restores_the_previous_one(
    auth_session, graph_client, source_urns, run_urns
):
    source = source_urns[0]
    earlier_run = _run(auth_session, source, run_urns)
    time.sleep(0.05)
    later_run = _run(auth_session, source, run_urns)
    _set_status(graph_client, earlier_run, "SUCCESS")
    _ensure_run_indexed(auth_session, earlier_run, "SUCCESS")
    _set_status(graph_client, later_run, "SUCCESS")
    later_summary = _ensure_summary(graph_client, source, later_run, "SUCCESS")
    assert later_summary.lastSuccessfulExecutionRequest == later_run

    # GMS only lets a SUCCESS result move to ROLLING_BACK, as a real rollback does.
    _set_status(graph_client, later_run, "ROLLING_BACK")
    _set_status(graph_client, later_run, "ROLLED_BACK")

    earlier_event = _ensure_run_event(graph_client, source, earlier_run, "SUCCESS")
    summary = _ensure_summary(graph_client, source, later_run, "ROLLED_BACK")
    assert summary.lastSuccessfulExecutionRequest == earlier_run
    assert summary.lastSuccessfulRunRequestedAtMillis == earlier_event.requestedAtMillis


def test_run_event_does_not_create_missing_source(graph_client):
    missing_source = f"urn:li:dataHubIngestionSource:smoke-missing-{unique_suffix()}"

    with pytest.raises(OperationalError):
        graph_client.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=missing_source,
                aspect=DataHubIngestionSourceRunEventClass(
                    timestampMillis=1,
                    executionRequest="urn:li:dataHubExecutionRequest:smoke-missing",
                    requestedAtMillis=1,
                    status="SUCCESS",
                ),
            ),
            emit_mode=EmitMode.SYNC_PRIMARY,
        )

    assert not graph_client.exists(missing_source)


def test_run_summary_does_not_create_missing_source(graph_client):
    missing_source = f"urn:li:dataHubIngestionSource:smoke-missing-{unique_suffix()}"

    with pytest.raises(OperationalError):
        graph_client.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=missing_source,
                aspect=DataHubIngestionSourceRunSummaryClass(
                    lastExecutionRequest="urn:li:dataHubExecutionRequest:smoke-missing",
                    lastRunRequestedAtMillis=1,
                    lastRunStatus="SUCCESS",
                ),
            ),
            emit_mode=EmitMode.SYNC_PRIMARY,
        )

    assert not graph_client.exists(missing_source)
