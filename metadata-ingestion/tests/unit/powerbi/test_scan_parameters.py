from typing import Any, Dict, List
from unittest import mock

import pytest

from datahub.ingestion.source.powerbi.config import (
    Constant,
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import Workspace
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI
from datahub.ingestion.source.powerbi.rest_api_wrapper.scan_parameters import (
    parse_scan_parameters,
)

PARAMETER_META = (
    'meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
)


def _expression(name: str, expression: str) -> Dict[str, str]:
    return {"name": name, "description": "", "expression": expression}


@pytest.mark.parametrize(
    "expression, expected",
    [
        (f'"sql.example.com" {PARAMETER_META}', "sql.example.com"),
        (f'"say ""hi""" {PARAMETER_META}', 'say "hi"'),
        (f'"" {PARAMETER_META}', ""),
        ('42 meta [IsParameterQuery=true, Type="Number"]', "42"),
        ("-1.5e3 meta [IsParameterQuery=true]", "-1.5e3"),
        ('true meta [IsParameterQuery=true, Type="Logical"]', "true"),
        (f'\n  "multi\nline"\n  {PARAMETER_META}\n', "multi\nline"),
    ],
)
def test_parse_scan_parameters_reads_literal_values(
    expression: str, expected: str
) -> None:
    assert parse_scan_parameters([_expression("P", expression)]) == {"P": expected}


@pytest.mark.parametrize(
    "expression",
    [
        # A shared query, not a parameter.
        'let Source = Sql.Database("sql.example.com", "db") in Source',
        # Metadata without the parameter flag.
        '"sql.example.com" meta [IsParameterQuery=false, Type="Text"]',
        '"sql.example.com" meta [Type="Text"]',
        # Values that are not a single literal are not guessed.
        '#date(2024, 1, 1) meta [IsParameterQuery=true, Type="Date"]',
        '{"a", "b"} meta [IsParameterQuery=true, Type="List"]',
        f'"a" & "b" {PARAMETER_META}',
        # M escape sequences are not decoded.
        f'"line#(lf)break" {PARAMETER_META}',
    ],
)
def test_parse_scan_parameters_skips_non_literal_parameters(expression: str) -> None:
    assert parse_scan_parameters([_expression("P", expression)]) == {}


def test_parse_scan_parameters_skips_malformed_entries() -> None:
    expressions: List[Any] = [
        None,
        "not an expression",
        {"name": "NoExpression"},
        {"expression": f'"x" {PARAMETER_META}'},
        {"name": 1, "expression": f'"x" {PARAMETER_META}'},
        _expression("Server", f'"sql.example.com" {PARAMETER_META}'),
    ]
    assert parse_scan_parameters(expressions) == {"Server": "sql.example.com"}


def _api(**config_overrides: Any) -> PowerBiAPI:
    with mock.patch("msal.ConfidentialClientApplication") as msal_client:
        msal_client.return_value.acquire_token_for_client.return_value = {
            "access_token": "dummy",
            "expires_in": 3600,
        }
        return PowerBiAPI(
            config=PowerBiDashboardSourceConfig(
                tenant_id="tenant",
                client_id="client",
                client_secret="secret",
                **config_overrides,
            ),
            reporter=PowerBiDashboardSourceReport(),
        )


def _workspace_with_parameterised_dataset() -> Workspace:
    workspace = Workspace(
        id="WS-1",
        name="ws",
        type="Workspace",
        webUrl="https://app.powerbi.com/groups/WS-1",
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )
    workspace.scan_result = {
        Constant.ID: "WS-1",
        Constant.NAME: "ws",
        Constant.DATASETS: [
            {
                Constant.ID: "DS-1",
                Constant.NAME: "sales",
                Constant.TABLES: [],
                Constant.EXPRESSIONS: [
                    _expression("Server", f'"sql.example.com" {PARAMETER_META}'),
                    _expression("Database", f'"sales" {PARAMETER_META}'),
                ],
            }
        ],
    }
    return workspace


def test_admin_apis_only_takes_parameters_from_scan() -> None:
    api = _api(admin_apis_only=True)
    datasets = api._get_workspace_datasets(_workspace_with_parameterised_dataset())
    assert datasets["DS-1"].parameters == {
        "Server": "sql.example.com",
        "Database": "sales",
    }


def test_parameters_api_values_override_scan_values() -> None:
    api = _api()
    with mock.patch.object(
        api._get_resolver(),
        "get_dataset_parameters",
        return_value={"Server": "prod.example.com"},
    ):
        datasets = api._get_workspace_datasets(_workspace_with_parameterised_dataset())
    assert datasets["DS-1"].parameters == {
        "Server": "prod.example.com",
        "Database": "sales",
    }


def test_parameters_api_null_values_do_not_hide_scan_values() -> None:
    api = _api()
    with mock.patch.object(
        api._get_resolver(),
        "get_dataset_parameters",
        return_value={"Server": None},
    ):
        datasets = api._get_workspace_datasets(_workspace_with_parameterised_dataset())
    assert datasets["DS-1"].parameters["Server"] == "sql.example.com"


def test_scan_parameters_kept_when_parameters_api_fails() -> None:
    api = _api()
    with mock.patch.object(
        api._get_resolver(),
        "get_dataset_parameters",
        side_effect=RuntimeError("403"),
    ):
        datasets = api._get_workspace_datasets(_workspace_with_parameterised_dataset())
    assert datasets["DS-1"].parameters == {
        "Server": "sql.example.com",
        "Database": "sales",
    }
