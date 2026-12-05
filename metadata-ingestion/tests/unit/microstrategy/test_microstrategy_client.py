import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple, Union
from unittest import mock

import pytest
import requests
from pytest import MonkeyPatch

from datahub.ingestion.source.microstrategy.client import (
    MicroStrategyAPIError,
    MicroStrategyAuthError,
    MicroStrategyClient,
)
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_MODEL_API_MIN_TIMEOUT_SECONDS,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport


class FakeResponse:
    status_code = 204
    content = b""
    headers = {"X-MSTR-AuthToken": "token-1"}

    def raise_for_status(self) -> None:
        return None

    def json(self) -> Dict[str, Any]:
        return {}


class FakeNonJsonResponse:
    status_code = 200
    content = b"<html>not json</html>"

    def json(self) -> Dict[str, Any]:
        raise ValueError("invalid json")


class StatusResponse:
    def __init__(
        self,
        status_code: int,
        headers: Optional[Dict[str, str]] = None,
        payload: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {}
        self._payload = payload or {}
        self.content = b"{}"

    def json(self) -> Dict[str, Any]:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error")


def _make_client(
    config_overrides: Optional[Dict[str, Any]] = None,
) -> Tuple[MicroStrategyClient, MicroStrategyReport]:
    config_dict: Dict[str, Any] = {
        "base_url": "https://mstr.example.com/MicroStrategyLibrary"
    }
    config_dict.update(config_overrides or {})
    config = MicroStrategyConfig.model_validate(config_dict)
    report = MicroStrategyReport()
    return MicroStrategyClient(config, report), report


def test_guest_login_sets_auth_token(monkeypatch: MonkeyPatch) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_json: Optional[Dict[str, Any]] = None

    def fake_request(**kwargs: Any) -> FakeResponse:
        nonlocal captured_json
        captured_json = kwargs.get("json")
        return FakeResponse()

    monkeypatch.setattr(client.session, "request", fake_request)

    client.login()

    assert captured_json == {"loginMode": 8}
    assert client.session.headers["X-MSTR-AuthToken"] == "token-1"


def test_extract_search_results_from_nested_result() -> None:
    response = {
        "result": {
            "items": [
                {"id": "dash-1", "name": "Dashboard 1"},
                {"id": "dash-2", "name": "Dashboard 2"},
            ]
        }
    }

    assert (
        MicroStrategyClient._extract_search_results(response)
        == response["result"]["items"]
    )


def test_list_projects_handles_top_level_list_response(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())

    monkeypatch.setattr(
        client,
        "_get_json",
        lambda path: [{"id": "project-1", "name": "Project 1"}],
    )

    projects = client.list_projects()

    assert len(projects) == 1
    assert projects[0].id == "project-1"


def test_metadata_search_uses_quick_search_results_endpoint(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_path: Optional[str] = None

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        nonlocal captured_path
        captured_path = path
        assert params is not None
        # Ancestors carry the folder path used for folder containers.
        assert params["getAncestors"] is True
        return {"result": [{"id": "dash-1", "name": "Dashboard 1"}]}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    results = list(client._metadata_search(project_id="project-1", type_filter="55"))

    assert captured_path == "/api/searches/results"
    assert results == [{"id": "dash-1", "name": "Dashboard 1"}]


def test_search_reports_uses_report_object_type(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_params: Optional[Dict[str, Any]] = None

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        nonlocal captured_params
        captured_params = params
        return {"result": [{"id": "report-1", "name": "Sales Report"}]}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    reports = list(client.search_reports(project_id="project-1"))

    assert captured_params is not None
    assert captured_params["type"] == "3"
    assert reports[0].id == "report-1"


def test_search_metrics_uses_metric_object_type(monkeypatch: MonkeyPatch) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_params: Optional[Dict[str, Any]] = None

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        nonlocal captured_params
        captured_params = params
        return {"result": [{"id": "metric-1", "name": "Revenue"}]}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    metrics = list(client.search_metrics(project_id="project-1"))

    assert captured_params is not None
    # EnumDSSXMLObjectTypes DssXmlTypeMetric is 4. 7 is DssXmlTypeAggMetric,
    # and a type-7 search silently returns no plain metrics.
    assert captured_params["type"] == "4"
    assert metrics[0].id == "metric-1"


def test_get_attribute_relationships_calls_system_hierarchy_endpoint(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured: Dict[str, Any] = {}

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        captured["path"] = path
        captured["project_id"] = project_id
        return {"relationships": []}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    result = client.get_attribute_relationships("project-1", "ATTR1")

    assert (
        captured["path"] == "/api/model/systemHierarchy/attributes/ATTR1/relationships"
    )
    assert captured["project_id"] == "project-1"
    assert result == {"relationships": []}


def test_get_consolidation_model_calls_consolidations_endpoint(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured: Dict[str, Any] = {}

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        captured["path"] = path
        captured["project_id"] = project_id
        return {"elements": []}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    result = client.get_consolidation_model("project-1", "CONSOL1")

    assert captured["path"] == "/api/model/consolidations/CONSOL1"
    assert captured["project_id"] == "project-1"
    assert result == {"elements": []}


def test_list_datasources_reads_datasource_management_response(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_path: Optional[str] = None

    def fake_get_json(path: str, project_id: Optional[str] = None) -> Dict[str, Any]:
        nonlocal captured_path
        captured_path = path
        assert project_id == "project-1"
        return {
            "datasources": [
                {
                    "id": "source-1",
                    "name": "Enterprise Warehouse",
                    "database": {
                        "type": "snow_flake",
                        "version": "snowflake_1x",
                    },
                    "dbms": {"name": "Snowflake"},
                }
            ]
        }

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    datasources = client.list_datasources("project-1")

    assert captured_path == "/api/datasources"
    assert len(datasources) == 1
    assert datasources[0].database_type == "snow_flake"


def test_get_predefined_folders_reads_shared_reports_response(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_path: Optional[str] = None
    captured_params: Optional[Dict[str, Any]] = None

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        nonlocal captured_path, captured_params
        captured_path = path
        captured_params = params
        assert project_id == "project-1"
        # Real response captured live from GET /api/folders/preDefined?folderType=7.
        return {
            "preDefined": [
                {
                    "name": "Reports",
                    "id": "AB12CD34EF56AB78CD90EF12AB34CD56",
                    "type": 8,
                    "subtype": 2048,
                    "folderType": 7,
                    "owner": {
                        "name": "Administrator",
                        "id": "00112233445566778899AABBCCDDEEFF",
                        "expired": False,
                    },
                }
            ]
        }

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    folders = client.get_predefined_folders("project-1", [7])

    assert captured_path == "/api/folders/preDefined"
    assert captured_params == {"folderType": "7"}
    assert len(folders) == 1
    assert folders[0].id == "AB12CD34EF56AB78CD90EF12AB34CD56"
    assert folders[0].name == "Reports"
    assert folders[0].folder_type == 7


def test_get_predefined_folders_joins_multiple_folder_types(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_params: Optional[Dict[str, Any]] = None

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        nonlocal captured_params
        captured_params = params
        return {"preDefined": []}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    client.get_predefined_folders("project-1", [7, 20])

    assert captured_params == {"folderType": "7,20"}


def test_get_predefined_folders_skips_malformed_entries(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())

    monkeypatch.setattr(
        client,
        "_get_json",
        lambda path, project_id=None, params=None: {
            "preDefined": [{"name": "no id here"}]
        },
    )

    folders = client.get_predefined_folders("project-1", [7])

    assert folders == []


def test_list_project_datasources_uses_project_scoped_endpoint(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    captured_path: Optional[str] = None

    def fake_get_json(path: str, project_id: Optional[str] = None) -> Dict[str, Any]:
        nonlocal captured_path
        captured_path = path
        assert project_id == "project-1"
        return {
            "datasources": [
                {
                    "id": "source-1",
                    "name": "Sales Warehouse",
                    "database": {
                        "type": "snow_flake",
                        "connection": {"id": "conn-1"},
                    },
                    "dbms": {"name": "Snowflake"},
                }
            ]
        }

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    datasources = client.list_project_datasources("project-1")

    assert captured_path == "/api/projects/project-1/datasources"
    assert datasources[0].connection_id == "conn-1"


def test_get_datasource_connection_parses_database_schema_without_raw_string(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())

    monkeypatch.setattr(
        client,
        "_get_json",
        lambda path, project_id=None: {
            "id": "conn-1",
            "name": "Sales Warehouse Connection",
            "driverType": "odbc",
            "database": {"type": "snow_flake"},
            "connectionString": "DATABASE=SALES_DB;SCHEMA=SALES;UID=metadata_reader",
        },
    )

    connection = client.get_datasource_connection("conn-1", project_id="project-1")

    assert connection.connection_string_present is True
    assert connection.database_name == "SALES_DB"
    assert connection.schema_name == "SALES"
    assert "connectionString" not in connection.model_dump()


def test_get_dossier_datasets_sql_extracts_dataset_rows(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        timeout_seconds: Optional[int] = None,
        max_attempts: Optional[int] = None,
    ) -> Dict[str, Any]:
        return {
            "result": [
                {
                    "id": "ds-1",
                    "name": "Sales Cube",
                    "sqlStatement": "select * from SALES_DB.SALES.fact_sales",
                }
            ]
        }

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    rows = client.get_dossier_datasets_sql("project-1", "dash-1", "instance-1")

    assert rows == [
        {
            "id": "ds-1",
            "name": "Sales Cube",
            "sqlStatement": "select * from SALES_DB.SALES.fact_sales",
        }
    ]


def test_report_instance_lifecycle_uses_v2_report_endpoints(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    calls: list[Dict[str, Any]] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        method: str = "GET",
        json: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
        max_attempts: Optional[int] = None,
    ) -> Dict[str, Any]:
        calls.append(
            {
                "path": path,
                "project_id": project_id,
                "params": params,
                "method": method,
                "json": json,
                "timeout_seconds": timeout_seconds,
                "max_attempts": max_attempts,
            }
        )
        return {"instanceId": "instance-1"}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    instance_id = client.create_report_instance("project-1", "report-1")

    assert instance_id == "instance-1"
    assert calls == [
        {
            "path": "/api/v2/reports/report-1/instances",
            "project_id": "project-1",
            "params": {"executionStage": "resolve_prompts"},
            "method": "POST",
            "json": {},
            "timeout_seconds": config.warehouse_lineage_sql_timeout_seconds,
            "max_attempts": 1,
        }
    ]


def test_instance_delete_tolerates_405_method_not_allowed(
    monkeypatch: MonkeyPatch,
) -> None:
    # Real MicroStrategy Cloud returns 405 on DELETE of report/document instances
    # (they auto-expire). This must degrade quietly, not raise or count as an API
    # error, mirroring how dossier instance deletes already tolerate 405.
    client, report = _make_client()

    monkeypatch.setattr(client.session, "request", lambda **kwargs: StatusResponse(405))

    assert client.delete_report_instance("project-1", "report-1", "inst-1") is False
    assert client.delete_document_instance("project-1", "doc-1", "inst-1") is False
    assert report.api_errors == 0


def test_extract_search_id_from_metadata_search_response() -> None:
    assert MicroStrategyClient._extract_search_id({"id": "search-1"}) == "search-1"
    assert (
        MicroStrategyClient._extract_search_id({"result": {"searchId": "search-2"}})
        == "search-2"
    )


def test_get_json_reports_non_json_response(monkeypatch: MonkeyPatch) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    report = MicroStrategyReport()
    client = MicroStrategyClient(config, report)
    monkeypatch.setattr(
        client, "_request", lambda *args, **kwargs: FakeNonJsonResponse()
    )

    try:
        client._get_json("/api/projects")
    except MicroStrategyAPIError as error:
        assert "non-JSON response" in str(error)
        assert "GET /api/projects" in str(error)
    else:
        raise AssertionError("Expected MicroStrategyAPIError")

    assert report.api_errors == 1


def test_request_retries_transient_500_then_succeeds(
    monkeypatch: MonkeyPatch,
) -> None:
    client, report = _make_client()
    responses = [StatusResponse(500), StatusResponse(200)]
    call_count = 0

    def fake_request(**kwargs: Any) -> StatusResponse:
        nonlocal call_count
        call_count += 1
        return responses[call_count - 1]

    monkeypatch.setattr(client.session, "request", fake_request)

    with mock.patch.object(client._auth_dead, "wait") as fake_sleep:
        response = client._request("GET", "/api/projects")

    assert response.status_code == 200
    assert call_count == 2
    assert fake_sleep.call_count == 1
    assert report.api_errors == 0


def test_request_raises_after_exhausting_retries_on_persistent_503(
    monkeypatch: MonkeyPatch,
) -> None:
    client, report = _make_client({"max_retries": 2})
    call_count = 0

    def fake_request(**kwargs: Any) -> StatusResponse:
        nonlocal call_count
        call_count += 1
        return StatusResponse(503)

    monkeypatch.setattr(client.session, "request", fake_request)

    with (
        mock.patch.object(client._auth_dead, "wait"),
        pytest.raises(MicroStrategyAPIError),
    ):
        client._request("GET", "/api/projects")

    assert call_count == 3
    assert report.api_errors == 1


def test_request_retries_network_error_then_succeeds(
    monkeypatch: MonkeyPatch,
) -> None:
    client, report = _make_client()
    outcomes: List[Union[requests.RequestException, StatusResponse]] = [
        requests.ConnectionError("reset"),
        StatusResponse(200),
    ]

    def fake_request(**kwargs: object) -> StatusResponse:
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(client.session, "request", fake_request)

    with mock.patch.object(client._auth_dead, "wait") as fake_sleep:
        response = client._request("GET", "/api/projects")

    assert response.status_code == 200
    assert fake_sleep.call_count == 1
    assert report.api_errors == 0


def test_request_raises_after_exhausting_retries_on_network_errors(
    monkeypatch: MonkeyPatch,
) -> None:
    client, report = _make_client({"max_retries": 2})
    call_count = 0

    def fake_request(**kwargs: object) -> StatusResponse:
        nonlocal call_count
        call_count += 1
        raise requests.Timeout("timed out")

    monkeypatch.setattr(client.session, "request", fake_request)

    with (
        mock.patch.object(client._auth_dead, "wait"),
        pytest.raises(MicroStrategyAPIError) as error,
    ):
        client._request("GET", "/api/projects")

    assert call_count == 3
    assert error.value.status_code is None
    assert report.api_errors == 1


def test_sql_view_and_instance_calls_use_a_single_attempt(
    monkeypatch: MonkeyPatch,
) -> None:
    # Instance execution and SQL-view calls run the dashboard/report on the
    # server; retrying their long timeouts multiplies one slow report into
    # many silent minutes, so they must not retry even on retryable statuses.
    client, report = _make_client({"max_retries": 3})
    call_count = 0

    def fake_request(**kwargs: Any) -> StatusResponse:
        nonlocal call_count
        call_count += 1
        return StatusResponse(503)

    monkeypatch.setattr(client.session, "request", fake_request)

    with (
        mock.patch.object(client._auth_dead, "wait"),
        pytest.raises(MicroStrategyAPIError),
    ):
        client.get_report_sql_view("project-1", "report-1", "instance-1")
    assert call_count == 1

    call_count = 0
    with (
        mock.patch.object(client._auth_dead, "wait"),
        pytest.raises(MicroStrategyAPIError),
    ):
        client.create_report_instance("project-1", "report-1")
    assert call_count == 1
    assert report.api_errors == 2


@pytest.mark.parametrize("read_name", ["get_metric_model", "get_model_document"])
@pytest.mark.parametrize(
    "status, expected_calls",
    [(500, 1), (503, 4), (429, 4)],
)
def test_model_read_does_not_retry_500(
    monkeypatch: MonkeyPatch, read_name: str, status: int, expected_calls: int
) -> None:
    # The Modeling service answers 500 for every metric or document it cannot
    # model, so retrying it only adds backoff; throttling and gateway errors
    # still retry.
    client, report = _make_client({"max_retries": 3})
    call_count = 0

    def fake_request(**kwargs: Any) -> StatusResponse:
        nonlocal call_count
        call_count += 1
        return StatusResponse(status)

    monkeypatch.setattr(client.session, "request", fake_request)

    with (
        mock.patch.object(client._auth_dead, "wait"),
        pytest.raises(MicroStrategyAPIError) as error,
    ):
        getattr(client, read_name)("project-1", "object-1")

    assert call_count == expected_calls
    assert error.value.status_code == status
    assert report.api_errors == 1


@pytest.mark.parametrize(
    "payload",
    [
        {"errors": [{"code": "8004c738", "message": "Model Server internal error"}]},
        {"code": "ERR001", "message": "Model Server internal error"},
    ],
)
def test_api_error_carries_server_message(
    monkeypatch: MonkeyPatch, payload: Dict[str, Any]
) -> None:
    client, _ = _make_client({"max_retries": 0})
    monkeypatch.setattr(
        client.session, "request", lambda **kwargs: StatusResponse(500, payload=payload)
    )

    with pytest.raises(MicroStrategyAPIError, match="Model Server internal error"):
        client.get_model_document("project-1", "document-1")


def test_request_fails_fast_on_non_retryable_404(monkeypatch: MonkeyPatch) -> None:
    client, report = _make_client()
    call_count = 0

    def fake_request(**kwargs: Any) -> StatusResponse:
        nonlocal call_count
        call_count += 1
        return StatusResponse(404)

    monkeypatch.setattr(client.session, "request", fake_request)

    with (
        mock.patch.object(client._auth_dead, "wait") as fake_sleep,
        pytest.raises(MicroStrategyAPIError),
    ):
        client._request("GET", "/api/projects")

    assert call_count == 1
    assert fake_sleep.call_count == 0
    assert report.api_errors == 1


def test_http_error_carries_status_and_url_for_swallowing_callers(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _report = _make_client()
    monkeypatch.setattr(client.session, "request", lambda **kwargs: StatusResponse(403))

    with pytest.raises(MicroStrategyAPIError) as excinfo:
        client._request("GET", "/api/model/reports/abc")

    error = excinfo.value
    assert error.status_code == 403
    assert error.url == f"{client.base_url}/api/model/reports/abc"
    assert error.summary().startswith("HTTP 403: ")
    # Plain (non-HTTP) failures have no status and summarize to the message.
    assert MicroStrategyAPIError("no token").summary() == "no token"


def _reauth_client(
    monkeypatch: MonkeyPatch,
    responses_by_path: Dict[str, List[StatusResponse]],
) -> Tuple[MicroStrategyClient, MicroStrategyReport, List[str]]:
    """Client whose session serves scripted responses per path, recording calls."""
    client, report = _make_client(
        {"auth": {"type": "password", "username": "svc", "password": "secret"}}
    )
    calls: List[str] = []

    def fake_request(**kwargs: Any) -> StatusResponse:
        path = kwargs["url"].replace(client.base_url, "")
        calls.append(path)
        return responses_by_path[path].pop(0)

    monkeypatch.setattr(client.session, "request", fake_request)
    return client, report, calls


def test_mid_run_401_triggers_relogin_and_replay(monkeypatch: MonkeyPatch) -> None:
    client, report, calls = _reauth_client(
        monkeypatch,
        {
            "/api/projects": [
                StatusResponse(401),
                StatusResponse(200, payload={"projects": []}),
            ],
            "/api/auth/login": [
                StatusResponse(204, headers={"X-MSTR-AuthToken": "token-2"})
            ],
        },
    )

    payload = client._get_json("/api/projects")

    assert payload == {"projects": []}
    assert calls == ["/api/projects", "/api/auth/login", "/api/projects"]
    assert client.session.headers["X-MSTR-AuthToken"] == "token-2"
    assert report.sessions_reauthenticated == 1
    assert report.api_errors == 0


def test_borrowed_token_rejected_still_gets_its_own_relogin(
    monkeypatch: MonkeyPatch,
) -> None:
    client, report = _make_client(
        {"auth": {"type": "password", "username": "svc", "password": "secret"}}
    )
    client.session.headers["X-MSTR-AuthToken"] = "token-1"
    calls: List[str] = []
    responses = {
        "/api/projects": [
            StatusResponse(401),
            StatusResponse(401),
            StatusResponse(200, payload={"projects": []}),
        ],
        "/api/auth/login": [
            StatusResponse(204, headers={"X-MSTR-AuthToken": "token-3"})
        ],
    }

    def fake_request(**kwargs: Any) -> StatusResponse:
        path = kwargs["url"].replace(client.base_url, "")
        calls.append(path)
        if len(calls) == 1:
            # Another worker refreshed the token while this request was out.
            client.session.headers["X-MSTR-AuthToken"] = "token-2"
        return responses[path].pop(0)

    monkeypatch.setattr(client.session, "request", fake_request)

    assert client._get_json("/api/projects") == {"projects": []}
    assert calls == [
        "/api/projects",
        "/api/projects",
        "/api/auth/login",
        "/api/projects",
    ]
    assert report.sessions_reauthenticated == 1


def test_replays_on_tokens_other_workers_refreshed_are_bounded(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _report = _make_client(
        {"auth": {"type": "password", "username": "svc", "password": "secret"}}
    )
    client.session.headers["X-MSTR-AuthToken"] = "token-0"
    calls: List[str] = []

    def fake_request(**kwargs: Any) -> StatusResponse:
        calls.append(kwargs["url"].replace(client.base_url, ""))
        # Every rejection finds a token another worker has just refreshed.
        client.session.headers["X-MSTR-AuthToken"] = f"token-{len(calls)}"
        return StatusResponse(401)

    monkeypatch.setattr(client.session, "request", fake_request)

    with pytest.raises(MicroStrategyAPIError):
        client._get_json("/api/projects")
    assert len(calls) == 4


def test_second_401_after_relogin_kills_auth(monkeypatch: MonkeyPatch) -> None:
    client, _report, calls = _reauth_client(
        monkeypatch,
        {
            "/api/projects": [StatusResponse(401), StatusResponse(401)],
            "/api/auth/login": [
                StatusResponse(204, headers={"X-MSTR-AuthToken": "token-2"})
            ],
        },
    )

    with pytest.raises(MicroStrategyAuthError):
        client._get_json("/api/projects")
    assert calls == ["/api/projects", "/api/auth/login", "/api/projects"]

    # Auth is dead: further requests must fail immediately without touching
    # the network, so the source can abort instead of hammering the API.
    with pytest.raises(MicroStrategyAuthError):
        client._get_json("/api/datasources")
    assert calls == ["/api/projects", "/api/auth/login", "/api/projects"]


def test_failed_relogin_kills_auth(monkeypatch: MonkeyPatch) -> None:
    client, _report, calls = _reauth_client(
        monkeypatch,
        {
            "/api/projects": [StatusResponse(401)],
            "/api/auth/login": [StatusResponse(401)],
        },
    )

    with pytest.raises(MicroStrategyAuthError):
        client._get_json("/api/projects")
    assert calls == ["/api/projects", "/api/auth/login"]


def test_initial_login_401_is_plain_api_error(monkeypatch: MonkeyPatch) -> None:
    # A 401 from the login endpoint itself is bad credentials, not a lost
    # session; it must not recurse into re-authentication.
    client, _report, calls = _reauth_client(
        monkeypatch,
        {"/api/auth/login": [StatusResponse(401)]},
    )

    with pytest.raises(MicroStrategyAPIError):
        client.login()
    assert calls == ["/api/auth/login"]


def test_retry_delay_honors_retry_after_header() -> None:
    response = mock.Mock(headers={"Retry-After": "7"})
    assert MicroStrategyClient._retry_delay(response, attempt=0) == 7.0

    response_without_header = mock.Mock(headers={})
    assert MicroStrategyClient._retry_delay(response_without_header, attempt=2) == 4.0


def test_metadata_search_paginates_until_total_items(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _report = _make_client({"page_size": 2})
    pages: Dict[int, List[Dict[str, Any]]] = {
        0: [{"id": "dash-1", "name": "D1"}, {"id": "dash-2", "name": "D2"}],
        2: [{"id": "dash-3", "name": "D3"}, {"id": "dash-4", "name": "D4"}],
        4: [{"id": "dash-5", "name": "D5"}],
    }
    requested_offsets: List[int] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        assert params is not None
        requested_offsets.append(params["offset"])
        return {"result": pages[params["offset"]], "totalItems": 5}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    items = list(client._metadata_search(project_id="project-1"))

    assert len(items) == 5
    assert requested_offsets == [0, 2, 4]


def test_metadata_search_empty_page_before_total_items_raises(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _report = _make_client({"page_size": 1000})

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
    ) -> Dict[str, Any]:
        assert params is not None
        offset = params["offset"]
        items = (
            [] if offset == 2000 else [{"id": f"d{offset + i}"} for i in range(1000)]
        )
        return {"result": items, "totalItems": 5000}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    with pytest.raises(MicroStrategyAPIError):
        list(client._metadata_search(project_id="project-1"))


def test_login_without_auth_token_header_raises(monkeypatch: MonkeyPatch) -> None:
    client, _report = _make_client()
    monkeypatch.setattr(
        client.session,
        "request",
        lambda **kwargs: StatusResponse(204),
    )

    with pytest.raises(MicroStrategyAPIError):
        client.login()


def test_password_login_sends_standard_login_mode_and_secret(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _report = _make_client(
        {
            "auth": {
                "type": "password",
                "username": "metadata-reader",
                "password": "secret",
            }
        }
    )
    captured_json: Optional[Dict[str, Any]] = None

    def fake_request(**kwargs: Any) -> FakeResponse:
        nonlocal captured_json
        captured_json = kwargs.get("json")
        return FakeResponse()

    monkeypatch.setattr(client.session, "request", fake_request)

    client.login()

    assert captured_json == {
        "loginMode": 1,
        "username": "metadata-reader",
        "password": "secret",
    }


def test_search_dashboards_skips_malformed_objects(monkeypatch: MonkeyPatch) -> None:
    client, report = _make_client()
    monkeypatch.setattr(
        client,
        "_get_json",
        lambda path, project_id=None, params=None, timeout_seconds=None: {
            "result": [
                {"id": "dash-1", "name": "Dashboard 1"},
                {"name": "no id"},
                {"id": "dash-2", "name": "Dashboard 2"},
            ]
        },
    )

    dashboards = list(client.search_dashboards(project_id="project-1"))

    assert [dashboard.id for dashboard in dashboards] == ["dash-1", "dash-2"]
    assert len(report.malformed_objects_skipped) == 1


@pytest.mark.parametrize(
    "method_name",
    [
        "create_dossier_instance",
        "create_document_instance",
        "create_report_instance",
        "create_model_report_instance",
    ],
)
def test_instance_creation_without_instance_id_raises(
    monkeypatch: MonkeyPatch,
    method_name: str,
) -> None:
    client, _report = _make_client()
    monkeypatch.setattr(client, "_get_json", lambda *args, **kwargs: {})

    with pytest.raises(MicroStrategyAPIError):
        getattr(client, method_name)("project-1", "object-1")


def test_model_report_sends_instance_header_only_when_given(
    monkeypatch: MonkeyPatch,
) -> None:
    # The Modeling endpoint's X-MSTR-MS-Instance header is documented as the
    # report instance id. Reading the definition statically must stay the
    # default, so the header is absent unless an instance is supplied.
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    calls: list[Dict[str, Any]] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        method: str = "GET",
        json: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
        max_attempts: Optional[int] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        calls.append({"path": path, "headers": headers})
        return {}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    client.get_model_report("project-1", "report-1")
    client.get_model_report("project-1", "report-1", instance_id="instance-9")

    assert calls[0]["headers"] is None
    assert calls[1]["headers"] == {"X-MSTR-MS-Instance": "instance-9"}
    assert [call["path"] for call in calls] == [
        "/api/model/reports/report-1",
        "/api/model/reports/report-1",
    ]


def test_model_document_sends_instance_header_only_when_given(
    monkeypatch: MonkeyPatch,
) -> None:
    config = MicroStrategyConfig.model_validate(
        {"base_url": "https://mstr.example.com/MicroStrategyLibrary"}
    )
    client = MicroStrategyClient(config, MicroStrategyReport())
    calls: list[Dict[str, Any]] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        method: str = "GET",
        json: Optional[Dict[str, Any]] = None,
        timeout_seconds: Optional[int] = None,
        max_attempts: Optional[int] = None,
        headers: Optional[Dict[str, str]] = None,
        retry_statuses: Optional[Set[int]] = None,
    ) -> Dict[str, Any]:
        calls.append({"path": path, "headers": headers})
        return {}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    client.get_model_document("project-1", "doc-1")
    client.get_model_document("project-1", "doc-1", instance_id="dinst-7")

    assert calls[0]["headers"] is None
    assert calls[1]["headers"] == {"X-MSTR-MS-Instance": "dinst-7"}
    assert [call["path"] for call in calls] == [
        "/api/model/documents/doc-1",
        "/api/model/documents/doc-1",
    ]


def test_model_report_instance_uses_the_modeling_service_endpoints(
    monkeypatch: MonkeyPatch,
) -> None:
    # GET /api/model/reports/{id} rejects an /api/v2 execution instance with
    # 400; only an instance from ms-createReportInstance is accepted, and it is
    # released with ms-deleteReportInstance, which names it by header.
    client, report = _make_client()
    calls: list[Dict[str, Any]] = []

    def fake_request(**kwargs: Any) -> StatusResponse:
        calls.append(kwargs)
        if kwargs["method"] == "POST":
            return StatusResponse(201, payload={"id": "ms-inst-1"})
        return StatusResponse(204)

    monkeypatch.setattr(client.session, "request", fake_request)

    instance_id = client.create_model_report_instance("project-1", "report-1")
    deleted = client.delete_model_report_instance("project-1", "report-1", instance_id)

    assert instance_id == "ms-inst-1"
    assert deleted is True
    assert [
        (c["method"], c["url"].split("/MicroStrategyLibrary")[-1]) for c in calls
    ] == [
        ("POST", "/api/model/reports/report-1/instances"),
        ("DELETE", "/api/model/reports/report-1/instances"),
    ]
    assert "params" not in calls[0] or not calls[0]["params"]
    assert calls[0]["headers"]["X-MSTR-ProjectID"] == "project-1"
    assert calls[1]["headers"]["X-MSTR-MS-Instance"] == "ms-inst-1"
    assert report.api_errors == 0


@pytest.mark.parametrize(
    "method_name", ["create_dossier_instance", "create_document_instance"]
)
@pytest.mark.parametrize("resolve_only", [False, True])
def test_dashboard_instance_body_follows_resolve_only(
    monkeypatch: MonkeyPatch,
    method_name: str,
    resolve_only: bool,
) -> None:
    client, _report = _make_client({"dashboard_instance_resolve_only": resolve_only})
    bodies: list[Any] = []

    def fake_request(**kwargs: Any) -> StatusResponse:
        bodies.append(kwargs.get("json"))
        return StatusResponse(200, payload={"mid": "inst-1"})

    monkeypatch.setattr(client.session, "request", fake_request)

    assert getattr(client, method_name)("project-1", "dash-1") == "inst-1"
    assert bodies == [{"resolveOnly": True} if resolve_only else {}]


def test_failed_logout_is_reported(monkeypatch: MonkeyPatch) -> None:
    # An unclosed session counts towards the user's session limit.
    client, report = _make_client()
    client.session.headers["X-MSTR-AuthToken"] = "token"

    def failing_request(*args: Any, **kwargs: Any) -> requests.Response:
        raise MicroStrategyAPIError("logout failed", status_code=500)

    monkeypatch.setattr(client, "_request", failing_request)

    client.close()

    assert [w.title for w in report.warnings] == ["MicroStrategy logout failed"]


def test_close_without_login_does_not_log_out(monkeypatch: MonkeyPatch) -> None:
    client, report = _make_client()
    calls: List[str] = []
    monkeypatch.setattr(client, "_request", lambda *a, **k: calls.append(a[1]))

    client.close()

    assert calls == []
    assert report.warnings == []


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"timeout_seconds": 30}, MSTR_MODEL_API_MIN_TIMEOUT_SECONDS),
        ({"timeout_seconds": 300}, 300),
    ],
)
def test_model_tables_use_the_model_api_timeout(
    monkeypatch: MonkeyPatch, overrides: Dict[str, int], expected: int
) -> None:
    client, _ = _make_client(overrides)
    timeouts: List[object] = []

    def fake_get_json(path: str, **kwargs: object) -> Dict[str, object]:
        timeouts.append(kwargs.get("timeout_seconds"))
        return {"tables": [], "total": 0}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    client.list_model_tables("project-1")

    assert timeouts == [expected]


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"timeout_seconds": 30}, MSTR_MODEL_API_MIN_TIMEOUT_SECONDS),
        ({"timeout_seconds": 300}, 300),
    ],
)
def test_metric_search_uses_the_model_api_timeout(
    monkeypatch: MonkeyPatch, overrides: Dict[str, int], expected: int
) -> None:
    client, _ = _make_client(overrides)
    timeouts: List[object] = []

    def fake_get_json(path: str, **kwargs: object) -> Dict[str, object]:
        timeouts.append(kwargs.get("timeout_seconds"))
        return {"result": [], "totalItems": 0}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    assert list(client.search_metrics("project-1")) == []
    assert timeouts == [expected]


def test_other_searches_keep_the_configured_timeout(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client({"timeout_seconds": 30})
    timeouts: List[object] = []

    def fake_get_json(path: str, **kwargs: object) -> Dict[str, object]:
        timeouts.append(kwargs.get("timeout_seconds"))
        return {"result": [], "totalItems": 0}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    list(client.search_dashboards("project-1"))
    list(client.search_reports("project-1"))

    assert timeouts == [None, None]


def test_get_dossier_visualization_requests_no_result_rows(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client()
    captured: Dict[str, Any] = {}

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        uncounted_statuses: Optional[Set[int]] = None,
    ) -> Dict[str, Any]:
        captured.update(path=path, project_id=project_id, params=params)
        return {"definition": {}}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    client.get_dossier_visualization("project-1", "dossier-1", "inst-1", "K1", "K2")

    assert captured["path"] == (
        "/api/v2/dossiers/dossier-1/instances/inst-1/chapters/K1/visualizations/K2"
    )
    assert captured["params"] == {"limit": 0}


def _visualization_client(
    monkeypatch: MonkeyPatch, failure: Optional[Exception]
) -> Tuple[List[Optional[Dict[str, Any]]], Optional[MicroStrategyAPIError]]:
    client, _ = _make_client()
    seen: List[Optional[Dict[str, Any]]] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        uncounted_statuses: Optional[Set[int]] = None,
    ) -> Dict[str, Any]:
        seen.append(params)
        if params and failure:
            raise failure
        return {"definition": {}}

    monkeypatch.setattr(client, "_get_json", fake_get_json)
    try:
        client.get_dossier_visualization("project-1", "dossier-1", "inst-1", "K1", "K2")
    except MicroStrategyAPIError as error:
        return seen, error
    return seen, None


def test_get_dossier_visualization_retries_without_limit_on_bad_request(
    monkeypatch: MonkeyPatch,
) -> None:
    seen, error = _visualization_client(
        monkeypatch, MicroStrategyAPIError("bad limit", status_code=400)
    )

    assert seen == [{"limit": 0}, None]
    assert error is None


def test_get_dossier_visualization_stops_sending_limit_once_rejected(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client()
    seen: List[Optional[Dict[str, Any]]] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        uncounted_statuses: Optional[Set[int]] = None,
    ) -> Dict[str, Any]:
        seen.append(params)
        if params:
            raise MicroStrategyAPIError("bad limit", status_code=400)
        return {"definition": {}}

    monkeypatch.setattr(client, "_get_json", fake_get_json)
    for key in ("K2", "K3"):
        client.get_dossier_visualization("project-1", "dossier-1", "inst-1", "K1", key)

    assert seen == [{"limit": 0}, None, None]


def test_get_dossier_visualization_does_not_retry_other_errors(
    monkeypatch: MonkeyPatch,
) -> None:
    seen, error = _visualization_client(
        monkeypatch, MicroStrategyAPIError("denied", status_code=403)
    )

    assert seen == [{"limit": 0}]
    assert error is not None and error.status_code == 403


def test_executing_visualization_read_uses_the_execution_bounds(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client({"warehouse_lineage_sql_timeout_seconds": 90})
    calls: List[Dict[str, Any]] = []

    def fake_get_json(path: str, **kwargs: Any) -> Dict[str, Any]:
        calls.append(kwargs)
        if kwargs.get("params"):
            raise MicroStrategyAPIError("bad limit", status_code=400)
        return {"definition": {}}

    monkeypatch.setattr(client, "_get_json", fake_get_json)
    client.get_dossier_visualization(
        "project-1", "dossier-1", "inst-1", "K1", "K2", executes=True
    )
    client.get_dossier_visualization(
        "project-1", "dossier-1", "inst-1", "K1", "K3", executes=True
    )

    # The limited request, its 400 fallback, then a read once the limit is known rejected.
    assert len(calls) == 3
    for call in calls:
        assert call["timeout_seconds"] == 90
        assert call["max_attempts"] == 1


def test_retry_wait_with_a_stop_event_wakes_when_auth_is_lost() -> None:
    client, _ = _make_client()
    stop = threading.Event()
    threading.Timer(0.1, client._auth_dead.set).start()

    started = time.monotonic()
    client._wait_before_retry(60.0, stop, "GET", "/api/model/metrics/m-1")

    assert time.monotonic() - started < 5


def test_get_dossier_visualization_keeps_the_limit_when_the_retry_also_fails(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client()
    calls: List[Optional[Dict[str, Any]]] = []

    def fake_get_json(
        path: str,
        project_id: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        uncounted_statuses: Optional[Set[int]] = None,
    ) -> Dict[str, Any]:
        calls.append(params)
        if path.endswith("/BAD"):
            raise MicroStrategyAPIError("bad key", status_code=400)
        return {"definition": {}}

    monkeypatch.setattr(client, "_get_json", fake_get_json)

    with pytest.raises(MicroStrategyAPIError):
        client.get_dossier_visualization(
            "project-1", "dossier-1", "inst-1", "K1", "BAD"
        )
    client.get_dossier_visualization("project-1", "dossier-1", "inst-1", "K1", "K2")

    assert calls == [{"limit": 0}, None, {"limit": 0}]


def test_retry_backoff_wakes_when_another_worker_loses_auth(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client()
    monkeypatch.setattr(
        client.session,
        "request",
        lambda **_: StatusResponse(503, headers={"Retry-After": "60"}),
    )
    threading.Timer(0.1, client._auth_dead.set).start()

    started = time.monotonic()
    with pytest.raises(MicroStrategyAuthError):
        client._request("GET", "/api/projects")

    assert time.monotonic() - started < 5


def test_session_keeps_the_requests_default_headers() -> None:
    client, _ = _make_client()

    assert "User-Agent" in client.session.headers
    assert "gzip" in client.session.headers["Accept-Encoding"]
    assert client.session.headers["Accept"] == "application/json"


def test_dependency_search_reruns_after_a_relogin_mid_search(
    monkeypatch: MonkeyPatch,
) -> None:
    client, _ = _make_client()
    client.session.headers["X-MSTR-AuthToken"] = "token-1"
    calls: List[str] = []

    def search(project_id: str, object_id: str, object_type: str) -> Dict[str, Any]:
        calls.append(str(client.session.headers["X-MSTR-AuthToken"]))
        if len(calls) == 1:
            client.session.headers["X-MSTR-AuthToken"] = "token-2"
            raise MicroStrategyAPIError("search not found", status_code=404)
        return {"result": []}

    monkeypatch.setattr(client, "_dependency_search", search)

    assert client.get_object_dependencies("project-1", "dash-1", "55") == []
    assert calls == ["token-1", "token-2"]


def test_relogin_does_not_hold_the_auth_lock(monkeypatch: MonkeyPatch) -> None:
    client, _ = _make_client()
    lock_free_during_login: List[bool] = []

    def login() -> None:
        def probe() -> None:
            acquired = client._auth_lock.acquire(timeout=1)
            lock_free_during_login.append(acquired)
            if acquired:
                client._auth_lock.release()

        worker = threading.Thread(target=probe)
        worker.start()
        worker.join()
        client.session.headers["X-MSTR-AuthToken"] = "token-2"

    monkeypatch.setattr(client, "login", login)

    assert client._reauthenticate_or_die("GET", "/api/projects", False, None)
    assert lock_free_during_login == [True]


def test_second_401_waits_for_a_relogin_still_storing_its_token() -> None:
    client, _ = _make_client()
    client.session.headers["X-MSTR-AuthToken"] = "token-1"
    # Another worker is mid re-login: it has a new session but not stored it.
    client._relogin_lock.acquire()

    def finish_relogin() -> None:
        client.session.headers["X-MSTR-AuthToken"] = "token-2"
        client._relogin_lock.release()

    threading.Timer(0.1, finish_relogin).start()

    # Already re-logged in once, but the 401 was for the token being replaced.
    assert not client._reauthenticate_or_die("GET", "/a", True, "token-1")
    assert not client._auth_dead.is_set()
