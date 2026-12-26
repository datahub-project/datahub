import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set
from unittest.mock import MagicMock, patch

import pytest
import requests_mock
import time_machine
from pydantic import JsonValue
from requests_mock.request import _RequestObjectProxy
from requests_mock.response import _Context

from datahub.ingestion.api.source import SourceCapability
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.hubspot.report import HubSpotSourceReport
from datahub.ingestion.source.hubspot.source import HubSpotSource
from datahub.ingestion.source.hubspot.urns import HubSpotUrns
from datahub.testing import mce_helpers
from datahub.utilities.lossy_collections import LossyList
from tests.test_helpers.state_helpers import (
    get_current_checkpoint_from_pipeline,
    mock_datahub_graph,  # noqa: F401
    run_and_get_pipeline,
)
from tests.test_helpers.test_connection_helpers import (
    assert_basic_connectivity_failure,
    assert_basic_connectivity_success,
)

FROZEN_TIME = datetime(2024, 7, 1, 12, 0, 0, tzinfo=timezone.utc)
API = "https://api.hubapi.com"
TEST_DIR = Path(__file__).parent
MOCK_DIR = TEST_DIR / "mock_files"

PROPERTY_FIXTURES = {
    "0-1": "properties_contacts",
    "0-2": "properties_companies",
    "0-3": "properties_deals",
    "2-1234567": "properties_vehicles",
}
ASSOCIATION_FIXTURES = {
    ("0-1", "0-2"): "association_labels_contacts_companies",
    ("0-1", "0-3"): "association_labels_contacts_deals",
    ("0-1", "2-1234567"): "association_labels_contacts_vehicles",
}
PROPERTIES_RE = re.compile(rf"{API}/crm/properties/2026-09/([0-9]+-[0-9]+)(\?.*)?$")
ASSOCIATIONS_RE = re.compile(
    rf"{API}/crm/associations/2026-09/([0-9]+-[0-9]+)/([0-9]+-[0-9]+)/labels$"
)


GMS_SERVER = "http://localhost:8080"
DATASET_URN_PREFIX = "urn:li:dataset:"
CORP_USER_URN_PREFIX = "urn:li:corpuser:"
ACCESS_TOKEN = "pat-na1-00000000-test-token"
DATA_SYNC_ACCOUNTS: Dict[str, JsonValue] = {
    "example.my.salesforce.com": {"platform": "salesforce", "env": "PROD"}
}
MISSING_SCOPES = {
    "status": "error",
    "category": "MISSING_SCOPES",
    "message": "This app hasn't been granted all required scopes",
}


def _load(name: str) -> JsonValue:
    return json.loads((MOCK_DIR / f"{name}.json").read_text())


def _properties(request: _RequestObjectProxy, context: _Context) -> JsonValue:
    match = PROPERTIES_RE.match(request.url)
    assert match is not None
    fixture = PROPERTY_FIXTURES.get(match.group(1))
    if fixture is None:
        context.status_code = 404
        return {"status": "error", "message": "Unable to infer object type"}
    sensitivity = request.qs.get("datasensitivity", ["non_sensitive"])[0]
    if sensitivity == "sensitive" and fixture == "properties_contacts":
        return _load("properties_contacts_sensitive")
    if sensitivity != "non_sensitive" or request.qs.get("archived") == ["true"]:
        return _load("properties_empty")
    return _load(fixture)


def _association_labels(request: _RequestObjectProxy, context: _Context) -> JsonValue:
    match = ASSOCIATIONS_RE.match(request.url)
    assert match is not None
    fixture = ASSOCIATION_FIXTURES.get((match.group(1), match.group(2)))
    if fixture is None:
        context.status_code = 400
        return {"status": "error", "message": "Association not allowed"}
    return _load(fixture)


def register_hubspot_api(
    mocker: requests_mock.Mocker, overrides: Optional[Dict[str, int]] = None
) -> None:
    overrides = overrides or {}
    mocker.register_uri(
        requests_mock.ANY,
        re.compile(rf"{API}/.*"),
        status_code=404,
        json={"status": "error", "message": "Not found"},
    )
    routes = {
        ("GET", "/account-info/2026-09/details"): "account_details",
        ("GET", "/crm/object-library/2026-09/enablement"): "object_enablement",
        ("GET", "/crm-object-schemas/2026-09/schemas"): "custom_schemas",
        ("GET", "/crm/pipelines/2026-09/0-3"): "pipelines_deals",
        ("GET", "/crm/limits/2026-09/records"): "record_limits",
        ("GET", "/settings/users/2026-09"): "users",
        ("GET", "/settings/teams/2026-09"): "teams",
        ("POST", "/crm/lists/2026-09/search"): "lists_search",
        ("GET", "/crm/lists/2026-09"): "lists_batch",
        ("GET", "/marketing/forms/2027-03-beta"): "forms",
        ("GET", "/automation/v4/2027-03-beta/flows"): "workflows_list",
        ("POST", "/automation/v4/2027-03-beta/flows/batch/read"): "workflows_batch",
        ("GET", "/cms/hubdb/2026-09/tables"): "hubdb_tables",
        ("GET", "/analytics/reporting/2027-03-beta/reports"): "reports",
        ("GET", "/analytics/reporting/2027-03-beta/dashboards"): "dashboards",
        ("GET", "/developers/data-sync/2027-03-beta/accounts"): "data_sync_accounts",
        ("GET", "/developers/data-sync/2027-03-beta/connections"): (
            "data_sync_connections"
        ),
        ("GET", "/developers/data-sync/2027-03-beta/connections/1001/field-mappings"): (
            "data_sync_field_mappings_1001"
        ),
        ("GET", "/developers/data-sync/2027-03-beta/connections/1002/field-mappings"): (
            "data_sync_field_mappings_1002"
        ),
    }
    mocker.register_uri("GET", PROPERTIES_RE, json=_properties)
    mocker.register_uri("GET", ASSOCIATIONS_RE, json=_association_labels)
    for (method, path), fixture in routes.items():
        if path in overrides:
            mocker.register_uri(
                method,
                re.compile(rf"{API}{re.escape(path)}(\?.*)?$"),
                status_code=overrides[path],
                json={
                    "status": "error",
                    "category": "MISSING_SCOPES",
                    "message": "This app hasn't been granted all required scopes",
                },
            )
            continue
        mocker.register_uri(
            method,
            re.compile(rf"{API}{re.escape(path)}(\?.*)?$"),
            json=_load(fixture),
        )


def run_pipeline(
    tmp_path: Path, source_config: Dict[str, JsonValue], output: str
) -> Pipeline:
    pipeline = Pipeline.create(
        {
            "run_id": "hubspot-test",
            "source": {
                "type": "hubspot",
                # Users are opt-in; the tests turn them on to cover their emission.
                "config": {
                    "access_token": ACCESS_TOKEN,
                    "include_users_and_teams": True,
                    **source_config,
                },
            },
            "sink": {"type": "file", "config": {"filename": str(tmp_path / output)}},
        }
    )
    pipeline.run()
    return pipeline


def titles(entries: LossyList) -> Set[str]:
    return {entry.title for entry in entries}


def run_with_override(
    tmp_path: Path,
    url: str,
    status_code: int,
    source_config: Dict[str, JsonValue],
    body: Optional[Dict[str, JsonValue]] = None,
) -> HubSpotSourceReport:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        mocker.register_uri(
            requests_mock.ANY,
            re.compile(rf"{API}{re.escape(url)}(\?.*)?$"),
            status_code=status_code,
            json=body or MISSING_SCOPES,
        )
        pipeline = run_pipeline(tmp_path, source_config, "hubspot_override.json")
    report = pipeline.source.get_report()
    assert isinstance(report, HubSpotSourceReport)
    return report


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_ingest(pytestconfig: pytest.Config, tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        pipeline = run_pipeline(
            tmp_path,
            {
                "object_pattern": {
                    "allow": ["contacts", "companies", "deals", "vehicles", "tickets"]
                },
                "include_reports": True,
                "profiling": {"enabled": True},
                "domain": {"urn:li:domain:sales": {"allow": ["deals"]}},
                "include_data_sync": True,
                "data_sync_accounts": DATA_SYNC_ACCOUNTS,
            },
            "hubspot_mces.json",
        )
        pipeline.raise_from_status()

    report = pipeline.source.get_report()
    assert isinstance(report, HubSpotSourceReport)
    # tickets is allowed by the pattern but the fixture account answers 404 for it.
    assert "tickets" in report.unavailable_objects
    assert report.num_unknown_property_types == 1
    assert report.num_form_fields_unmapped == 1
    assert report.num_workflow_actions_without_lineage == 1
    # Pairs HubSpot does not allow to associate answer 400 and are skipped quietly.
    assert report.num_association_pairs_skipped > 0
    assert "Association Labels Not Readable" not in titles(report.warnings)
    assert not report.failures
    # One formula references other properties; the other names properties the object
    # does not have.
    assert report.num_calculated_property_lineage == 1
    # The companies connection belongs to an account the recipe does not map.
    assert report.num_data_sync_accounts_unmapped == 1
    assert "Data Sync Account Not Mapped" in titles(report.warnings)
    assert report.num_data_sync_connections_scanned == 3
    assert report.num_data_sync_connections_skipped == 1
    # A composite remote field and a disabled mapping.
    assert report.num_data_sync_field_mappings_skipped == 2

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "hubspot_mces.json",
        golden_path=TEST_DIR / "hubspot_mces_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_ingest_platform_instance_and_filters(
    pytestconfig: pytest.Config, tmp_path: Path
) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        pipeline = run_pipeline(
            tmp_path,
            {
                "platform_instance": "portal_12345678",
                "object_pattern": {"allow": ["contacts", "companies"]},
                "property_pattern": {"deny": [r"contacts\.internal_.*"]},
                "form_pattern": {"deny": ["Internal.*"]},
                "list_pattern": {"allow": ["Marketing.*"]},
                "ingest_tags": False,
                "include_sensitive_properties": False,
                "include_users_and_teams": False,
                "include_workflows": False,
                "include_hubdb": False,
            },
            "hubspot_filtered_mces.json",
        )
        pipeline.raise_from_status()

    report = pipeline.source.get_report()
    assert isinstance(report, HubSpotSourceReport)
    assert report.num_forms_filtered == 1
    assert report.num_lists_filtered == 1
    emitted = (tmp_path / "hubspot_filtered_mces.json").read_text()
    assert "hubspot,portal_12345678.contacts,PROD" in emitted
    assert "hubspot,portal_12345678.deals,PROD" not in emitted

    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=tmp_path / "hubspot_filtered_mces.json",
        golden_path=TEST_DIR / "hubspot_filtered_mces_golden.json",
    )


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_denied_family_is_a_failure(tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(
            mocker,
            overrides={
                "/marketing/forms/2027-03-beta": 403,
                "/crm/lists/2026-09/search": 403,
            },
        )
        pipeline = run_pipeline(
            tmp_path,
            {"object_pattern": {"allow": ["contacts"]}, "include_workflows": False},
            "hubspot_denied.json",
        )

    report = pipeline.source.get_report()
    assert isinstance(report, HubSpotSourceReport)
    failure_titles = {failure.title for failure in report.failures}
    # A denied listing must be a failure, not a warning, so stale-entity removal does
    # not soft-delete the forms and segments it could not see.
    assert {"Forms Not Read", "Segments Not Read"} <= failure_titles
    assert report.num_objects_scanned == 1
    emitted = (tmp_path / "hubspot_denied.json").read_text()
    assert "urn:li:dataPlatform:hubspot,contacts,PROD" in emitted
    # Without every form, an empty lineage aspect would erase the stored form edges.
    assert '"upstreamLineage"' not in emitted


def test_hubspot_denied_data_sync_keeps_stored_object_lineage(tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(
            mocker, overrides={"/developers/data-sync/2027-03-beta/connections": 403}
        )
        pipeline = run_pipeline(
            tmp_path,
            {
                "object_pattern": {"allow": ["contacts", "deals"]},
                "include_forms": False,
                "include_lists": False,
                "include_workflows": False,
                "include_hubdb": False,
                "include_data_sync": True,
                "data_sync_accounts": DATA_SYNC_ACCOUNTS,
            },
            "hubspot_data_sync_denied.json",
        )

    report = pipeline.source.get_report()
    assert isinstance(report, HubSpotSourceReport)
    assert "Data Sync Not Read" in titles(report.failures)
    emitted = (tmp_path / "hubspot_data_sync_denied.json").read_text()
    assert "urn:li:dataPlatform:hubspot,deals,PROD" in emitted
    # The calculated deals property has lineage, but emitting it without the synced
    # app's edges would erase them from the stored aspect.
    assert '"upstreamLineage"' not in emitted
    assert "urn:li:dataPlatform:salesforce" not in emitted


def test_hubspot_unreadable_data_sync_connection_keeps_object_lineage(
    tmp_path: Path,
) -> None:
    report = run_with_override(
        tmp_path,
        "/developers/data-sync/2027-03-beta/connections/1001/field-mappings",
        404,
        {
            "object_pattern": {"allow": ["contacts", "deals"]},
            "include_forms": False,
            "include_lists": False,
            "include_workflows": False,
            "include_hubdb": False,
            "include_data_sync": True,
            "data_sync_accounts": {"12345": {"platform": "salesforce"}},
        },
    )
    assert "Data Sync Connection Not Read" in titles(report.failures)
    lineage_urns = {
        record["entityUrn"]
        for record in json.loads((tmp_path / "hubspot_override.json").read_text())
        if record.get("aspectName") == "upstreamLineage"
    }
    # Object lineage would lose the unread connection's edges, so it is withheld; the
    # other connection's additive patch onto the app's dataset is still emitted.
    assert lineage_urns == {
        "urn:li:dataset:(urn:li:dataPlatform:salesforce,Opportunity,PROD)"
    }


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_listing_of_unexpected_shape_is_a_failure(tmp_path: Path) -> None:
    report = run_with_override(
        tmp_path,
        "/marketing/forms/2027-03-beta",
        200,
        {"object_pattern": {"allow": ["contacts"]}, "include_workflows": False},
        body={"items": []},
    )
    assert "Forms Not Read" in titles(report.failures)


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_bare_domain_id_becomes_a_domain_urn(tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        pipeline = run_pipeline(
            tmp_path,
            {
                "object_pattern": {"allow": ["contacts"]},
                "domain": {
                    "ec428203-ce86-4db3-985d-5a8ee6df32ba": {"allow": ["contacts"]}
                },
            },
            "hubspot_domain.json",
        )
        pipeline.raise_from_status()

    emitted = (tmp_path / "hubspot_domain.json").read_text()
    assert "urn:li:domain:ec428203-ce86-4db3-985d-5a8ee6df32ba" in emitted


def test_hubspot_auth_failure_stops_run(tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        mocker.register_uri(
            "GET",
            re.compile(rf"{API}/account-info/2026-09/details"),
            status_code=401,
            json={"status": "error", "category": "INVALID_AUTHENTICATION"},
        )
        pipeline = run_pipeline(tmp_path, {}, "hubspot_auth.json")

    report = pipeline.source.get_report()
    assert {failure.title for failure in report.failures} == {"Authentication Failed"}
    assert report.events_produced == 0


def test_hubspot_test_connection() -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        report = HubSpotSource.test_connection(
            {
                "access_token": "pat-na1-00000000-test-token",
                "profiling": {"enabled": True},
            }
        )
    assert_basic_connectivity_success(report)
    assert report.capability_report is not None
    assert all(capability.capable for capability in report.capability_report.values())


def test_hubspot_test_connection_rejected_token() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.register_uri(
            "GET",
            re.compile(rf"{API}/crm/properties/.*"),
            status_code=401,
            json={"status": "error", "category": "INVALID_AUTHENTICATION"},
        )
        report = HubSpotSource.test_connection(
            {"access_token": "pat-na1-00000000-bad-token"}
        )
    assert_basic_connectivity_failure(report, "401")


def test_hubspot_segments_only_link_emitted_segments(tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        pipeline = run_pipeline(
            tmp_path,
            {
                "object_pattern": {"allow": ["contacts"]},
                "list_pattern": {"allow": ["Event.*"]},
            },
            "hubspot_segments.json",
        )
        pipeline.raise_from_status()

    emitted = (tmp_path / "hubspot_segments.json").read_text()
    # Segment 12 filters on segment 11, which the pattern leaves out.
    assert "hubspot,segments.12,PROD" in emitted
    assert "hubspot,segments.11,PROD" not in emitted


@pytest.mark.parametrize(
    "status_code, body",
    [
        pytest.param(403, None, id="missing-scope"),
        pytest.param(
            429,
            {"status": "error", "policyName": "DAILY", "message": "daily limit"},
            id="daily-rate-limit",
        ),
        pytest.param(500, None, id="server-error"),
    ],
)
@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_unreadable_object_is_a_failure(
    tmp_path: Path, status_code: int, body: Optional[Dict[str, JsonValue]]
) -> None:
    report = run_with_override(
        tmp_path,
        "/crm/properties/2026-09/0-2",
        status_code,
        {"object_pattern": {"allow": ["contacts", "companies"]}, "max_retries": 0},
        body,
    )
    # Losing an object's properties must block stale-entity removal, so it is a
    # failure and the other objects are still ingested.
    assert "Object Not Read" in titles(report.failures)
    assert report.num_objects_failed == 1
    assert report.num_objects_scanned == 1


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_rejected_sensitivity_level_is_a_warning(tmp_path: Path) -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker)
        mocker.register_uri(
            "GET",
            PROPERTIES_RE,
            status_code=400,
            json={"status": "error", "message": "Sensitive data is not enabled"},
            additional_matcher=lambda request: (
                request.qs.get("datasensitivity") == ["highly_sensitive"]
            ),
        )
        pipeline = run_pipeline(
            tmp_path, {"object_pattern": {"allow": ["contacts"]}}, "hubspot_sens.json"
        )

    report = pipeline.source.get_report()
    assert isinstance(report, HubSpotSourceReport)
    assert "Sensitive Properties Not Read" in titles(report.warnings)
    assert report.num_sensitivity_levels_rejected == 1
    assert not report.failures
    assert report.num_objects_scanned == 1


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_account_container_survives_a_failed_account_read(
    tmp_path: Path,
) -> None:
    run_with_override(
        tmp_path,
        "/account-info/2026-09/details",
        403,
        {"object_pattern": {"allow": ["contacts"]}, "include_workflows": False},
    )
    account_urn = HubSpotUrns(env="PROD").account_key().as_urn()
    aspects = {
        record["aspectName"]
        for record in json.loads((tmp_path / "hubspot_override.json").read_text())
        if record.get("entityUrn") == account_urn
    }
    # The container stays in the run, so stale-entity removal keeps the root of
    # every browse path, but its stored name and properties are not replaced.
    assert "subTypes" in aspects
    assert "containerProperties" not in aspects


@pytest.mark.parametrize(
    "url, source_config, failure, warning",
    [
        pytest.param("/settings/users/2026-09", {}, "Users Not Read", None, id="users"),
        pytest.param(
            "/settings/users/2026-09",
            {"include_users_and_teams": False},
            None,
            "Owners Not Resolved",
            id="users-for-ownership-only",
        ),
        pytest.param("/settings/teams/2026-09", {}, "Teams Not Read", None, id="teams"),
        pytest.param(
            "/crm-object-schemas/2026-09/schemas",
            {},
            "Custom Objects Not Read",
            None,
            id="custom-objects",
        ),
        pytest.param(
            "/crm/associations/2026-09/0-1/0-2/labels",
            {},
            None,
            "Association Labels Not Readable",
            id="association-labels",
        ),
        pytest.param(
            "/account-info/2026-09/details",
            {},
            None,
            "Account Details Not Read",
            id="account-details",
        ),
    ],
)
@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_denied_reads_are_reported(
    tmp_path: Path,
    url: str,
    source_config: Dict[str, JsonValue],
    failure: Optional[str],
    warning: Optional[str],
) -> None:
    report = run_with_override(
        tmp_path,
        url,
        403,
        {
            "object_pattern": {"allow": ["contacts", "companies", "vehicles"]},
            "include_workflows": False,
            **source_config,
        },
    )
    if failure:
        assert failure in titles(report.failures)
    else:
        assert not report.failures
    if warning:
        assert warning in titles(report.warnings)
    # Every case leaves the rest of the run intact.
    assert report.num_objects_scanned >= 2


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_auth_failure_mid_run_stops_the_run(tmp_path: Path) -> None:
    report = run_with_override(
        tmp_path,
        "/crm/lists/2026-09/search",
        401,
        {"object_pattern": {"allow": ["contacts"]}},
        {"status": "error", "category": "INVALID_AUTHENTICATION"},
    )
    assert "Authentication Failed" in titles(report.failures)
    assert "Segments Not Read" not in titles(report.failures)
    # Workflows come after segments and are never read.
    assert report.num_workflows_scanned == 0


def test_hubspot_test_connection_reports_missing_capability() -> None:
    with requests_mock.Mocker() as mocker:
        register_hubspot_api(mocker, overrides={"/settings/users/2026-09": 403})
        report = HubSpotSource.test_connection({"access_token": ACCESS_TOKEN})
    assert_basic_connectivity_success(report)
    assert report.capability_report is not None
    assert not report.capability_report[SourceCapability.OWNERSHIP].capable
    assert report.capability_report[SourceCapability.SCHEMA_METADATA].capable


def _stateful_config(
    tmp_path: Path, output: str, source_config: Dict[str, JsonValue]
) -> Dict[str, JsonValue]:
    return {
        "run_id": "hubspot-stateful",
        "pipeline_name": "hubspot-stateful",
        "source": {
            "type": "hubspot",
            "config": {
                "access_token": ACCESS_TOKEN,
                "include_workflows": False,
                "include_hubdb": False,
                "stateful_ingestion": {
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "fail_safe_threshold": 100.0,
                    "state_provider": {
                        "type": "datahub",
                        "config": {"datahub_api": {"server": GMS_SERVER}},
                    },
                },
                **source_config,
            },
        },
        "sink": {"type": "file", "config": {"filename": str(tmp_path / output)}},
    }


def _removed_urns(path: Path, prefix: str = DATASET_URN_PREFIX) -> List[str]:
    return [
        record["entityUrn"]
        for record in json.loads(path.read_text())
        if record.get("aspectName") == "status"
        and record["aspect"]["json"].get("removed")
        and record["entityUrn"].startswith(prefix)
    ]


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_stale_entities_removed_only_after_complete_reads(
    tmp_path: Path,
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    with (
        patch(
            "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
            mock_datahub_graph,
        ) as mock_checkpoint,
        requests_mock.Mocker() as mocker,
    ):
        mock_checkpoint.return_value = mock_datahub_graph
        register_hubspot_api(mocker)
        objects: Dict[str, JsonValue] = {
            "object_pattern": {"allow": ["contacts", "companies"]}
        }
        first = run_and_get_pipeline(_stateful_config(tmp_path, "run1.json", objects))
        assert get_current_checkpoint_from_pipeline(first)

        # A filtered-out object is no longer seen, so it is soft-deleted. Users are
        # shared with identity providers, so turning them off removes none.
        run_and_get_pipeline(
            _stateful_config(
                tmp_path,
                "run2.json",
                {
                    "object_pattern": {"allow": ["contacts"]},
                    "include_users_and_teams": False,
                },
            )
        )
        assert _removed_urns(tmp_path / "run2.json") == [
            "urn:li:dataset:(urn:li:dataPlatform:hubspot,companies,PROD)"
        ]
        assert _removed_urns(tmp_path / "run2.json", CORP_USER_URN_PREFIX) == []

        # A denied listing is a failure, so nothing it would have listed is removed.
        mocker.register_uri(
            "GET",
            re.compile(rf"{API}/marketing/forms/2027-03-beta(\?.*)?$"),
            status_code=403,
            json=MISSING_SCOPES,
        )
        denied = Pipeline.create(
            _stateful_config(
                tmp_path, "run3.json", {"object_pattern": {"allow": ["contacts"]}}
            )
        )
        denied.run()
        assert "Forms Not Read" in titles(denied.source.get_report().failures)
        assert _removed_urns(tmp_path / "run3.json") == []


@time_machine.travel(FROZEN_TIME, tick=False)
def test_hubspot_unknown_activation_makes_missing_objects_failures(
    tmp_path: Path,
) -> None:
    report = run_with_override(
        tmp_path,
        "/crm/object-library/2026-09/enablement",
        500,
        {"object_pattern": {"allow": ["contacts", "tickets"]}, "max_retries": 0},
    )
    # Without the object library a 404 may be a failed read, so tickets must not be
    # treated as not activated and soft-deleted.
    assert "Object Activation Unknown" in titles(report.warnings)
    assert "Object Not Read" in titles(report.failures)
    assert "tickets" not in report.unavailable_objects
