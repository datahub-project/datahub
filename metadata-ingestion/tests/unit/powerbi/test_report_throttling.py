from typing import Iterable
from unittest import mock

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.powerbi import PowerBiDashboardSource
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI


def _api() -> PowerBiAPI:
    with mock.patch("msal.ConfidentialClientApplication") as msal_client:
        msal_client.return_value.acquire_token_for_client.return_value = {
            "access_token": "dummy",
            "expires_in": 3600,
        }
        return PowerBiAPI(
            config=PowerBiDashboardSourceConfig(
                tenant_id="tenant", client_id="client", client_secret="secret"
            ),
            reporter=PowerBiDashboardSourceReport(),
        )


def test_throttling_from_both_api_families_is_one_warning() -> None:
    api = _api()
    api._PowerBiAPI__regular_api_resolver.throttled_responses = 2  # type: ignore[attr-defined]
    api._PowerBiAPI__admin_api_resolver.throttled_responses = 3  # type: ignore[attr-defined]

    api.report_throttling()

    assert api.reporter.api_throttled_responses == 5
    assert [w.title for w in api.reporter.warnings] == ["PowerBI API Throttled"]


def test_no_throttling_reports_nothing() -> None:
    api = _api()

    api.report_throttling()

    assert api.reporter.api_throttled_responses == 0
    assert not list(api.reporter.warnings)


def _throttled_source() -> PowerBiDashboardSource:
    with mock.patch("msal.ConfidentialClientApplication") as msal_client:
        msal_client.return_value.acquire_token_for_client.return_value = {
            "access_token": "dummy",
            "expires_in": 3600,
        }
        source = PowerBiDashboardSource(
            config=PowerBiDashboardSourceConfig(
                tenant_id="tenant", client_id="client", client_secret="secret"
            ),
            ctx=PipelineContext(run_id="test-run"),
        )
    source.powerbi_client._PowerBiAPI__admin_api_resolver.throttled_responses = 2  # type: ignore[attr-defined]
    return source


def _workunit() -> MetadataWorkUnit:
    return mock.MagicMock(spec=MetadataWorkUnit)


def test_throttling_is_reported_when_the_run_stops_early() -> None:
    source = _throttled_source()

    def two_workunits() -> Iterable[MetadataWorkUnit]:
        yield _workunit()
        yield _workunit()

    with mock.patch.object(source, "_get_workunits", side_effect=two_workunits):
        workunits = source.get_workunits_internal()
        next(iter(workunits))
        workunits.close()  # type: ignore[attr-defined]

    assert source.reporter.api_throttled_responses == 2
    assert [w.title for w in source.reporter.warnings] == ["PowerBI API Throttled"]


def test_throttling_is_reported_when_the_run_fails() -> None:
    source = _throttled_source()

    def fails() -> Iterable[MetadataWorkUnit]:
        yield _workunit()
        raise RuntimeError("connection reset")

    with mock.patch.object(source, "_get_workunits", side_effect=fails):
        with pytest.raises(RuntimeError):
            list(source.get_workunits_internal())

    assert source.reporter.api_throttled_responses == 2
