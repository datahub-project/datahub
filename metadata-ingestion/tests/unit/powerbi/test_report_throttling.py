from unittest import mock

from datahub.ingestion.source.powerbi.config import (
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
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
