from typing import Any
from unittest import mock

import pytest

from datahub.ingestion.source.powerbi.config import (
    Constant,
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    Page,
    Workspace,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_resolver import (
    AdminAPIResolver,
    RegularAPIResolver,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI

MEMBER_WORKSPACE = "AAAAAAAA-0000-0000-0000-000000000001"
OTHER_WORKSPACE = "BBBBBBBB-0000-0000-0000-000000000002"


def _config(**overrides: Any) -> PowerBiDashboardSourceConfig:
    return PowerBiDashboardSourceConfig(
        tenant_id="tenant", client_id="client", client_secret="secret", **overrides
    )


def _api(**overrides: Any) -> PowerBiAPI:
    with mock.patch("msal.ConfidentialClientApplication") as msal_client:
        msal_client.return_value.acquire_token_for_client.return_value = {
            "access_token": "dummy",
            "expires_in": 3600,
        }
        return PowerBiAPI(
            config=_config(**overrides), reporter=PowerBiDashboardSourceReport()
        )


def _workspace(workspace_id: str) -> Workspace:
    return Workspace(
        id=workspace_id,
        name=workspace_id,
        type="Workspace",
        webUrl=f"https://app.powerbi.com/groups/{workspace_id}",
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={
            Constant.ID: workspace_id,
            Constant.NAME: workspace_id,
            Constant.DATASETS: [
                {Constant.ID: f"DS-{workspace_id}", Constant.NAME: "model"}
            ],
        },
        independent_datasets={},
        app=None,
    )


def test_enrich_member_workspaces_requires_admin_apis_only() -> None:
    with pytest.raises(ValueError, match="enrich_member_workspaces"):
        _config(enrich_member_workspaces=True)


def test_member_workspaces_use_regular_apis_and_others_admin_apis() -> None:
    api = _api(admin_apis_only=True, enrich_member_workspaces=True)
    # The regular API may return ids in another casing than the admin API.
    with mock.patch.object(
        RegularAPIResolver,
        "get_groups",
        return_value=[{Constant.ID: MEMBER_WORKSPACE.lower()}],
    ) as get_groups:
        member = api._workspace_resolver(MEMBER_WORKSPACE)
        other = api._workspace_resolver(OTHER_WORKSPACE)

    assert isinstance(member, RegularAPIResolver)
    assert isinstance(other, AdminAPIResolver)
    get_groups.assert_called_once()
    assert api.reporter.member_workspaces_found == 1


def test_dataset_parameters_fetched_only_in_member_workspaces() -> None:
    api = _api(admin_apis_only=True, enrich_member_workspaces=True)
    with (
        mock.patch.object(
            RegularAPIResolver,
            "get_groups",
            return_value=[{Constant.ID: MEMBER_WORKSPACE}],
        ),
        mock.patch.object(
            RegularAPIResolver,
            "get_dataset_parameters",
            return_value={"Server": "sql.example.com"},
        ) as regular_parameters,
    ):
        member = api._get_workspace_datasets(_workspace(MEMBER_WORKSPACE))
        other = api._get_workspace_datasets(_workspace(OTHER_WORKSPACE))

    regular_parameters.assert_called_once_with(
        workspace_id=MEMBER_WORKSPACE, dataset_id=f"DS-{MEMBER_WORKSPACE}"
    )
    assert member[f"DS-{MEMBER_WORKSPACE}"].parameters == {"Server": "sql.example.com"}
    assert other[f"DS-{OTHER_WORKSPACE}"].parameters == {}


def test_failed_member_listing_ingests_no_workspace() -> None:
    api = _api(admin_apis_only=True, enrich_member_workspaces=True)
    with (
        mock.patch.object(
            RegularAPIResolver, "get_groups", side_effect=RuntimeError("401")
        ) as member_groups,
        mock.patch.object(
            AdminAPIResolver,
            "get_groups",
            return_value=[{Constant.ID: OTHER_WORKSPACE, Constant.NAME: "other"}],
        ) as admin_groups,
    ):
        workspaces = api.get_workspaces()

    assert workspaces == []
    member_groups.assert_called_once()
    admin_groups.assert_not_called()
    assert [f.title for f in api.reporter.failures] == ["Member Workspaces Not Listed"]


def test_admin_apis_only_without_enrichment_never_lists_members() -> None:
    api = _api(admin_apis_only=True)
    with mock.patch.object(RegularAPIResolver, "get_groups") as get_groups:
        resolver = api._workspace_resolver(MEMBER_WORKSPACE)

    assert isinstance(resolver, AdminAPIResolver)
    get_groups.assert_not_called()


def test_default_mode_uses_regular_apis_without_listing_members() -> None:
    api = _api()
    with mock.patch.object(RegularAPIResolver, "get_groups") as get_groups:
        resolver = api._workspace_resolver(OTHER_WORKSPACE)

    assert isinstance(resolver, RegularAPIResolver)
    get_groups.assert_not_called()


def test_report_pages_fetched_only_in_member_workspaces() -> None:
    api = _api(admin_apis_only=True, enrich_member_workspaces=True)
    page = Page(id="p1", displayName="Overview", name="ReportSection1", order=0)
    member = _workspace(MEMBER_WORKSPACE)
    other = _workspace(OTHER_WORKSPACE)
    for workspace in (member, other):
        workspace.scan_result[Constant.REPORTS] = [
            {
                Constant.ID: f"R-{workspace.id}",
                Constant.NAME: "report",
                Constant.REPORT_TYPE: "PowerBIReport",
            }
        ]
    with (
        mock.patch.object(
            RegularAPIResolver,
            "get_groups",
            return_value=[{Constant.ID: MEMBER_WORKSPACE}],
        ),
        mock.patch.object(
            RegularAPIResolver, "get_pages_by_report", return_value=[page]
        ) as regular_pages,
    ):
        member_reports = api.get_reports(member)
        other_reports = api.get_reports(other)

    regular_pages.assert_called_once()
    assert member_reports[f"R-{MEMBER_WORKSPACE}"].pages == [page]
    assert other_reports[f"R-{OTHER_WORKSPACE}"].pages == []
