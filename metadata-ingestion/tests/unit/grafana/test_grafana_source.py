import logging
from typing import Dict, Iterator, List, Optional, Set, Tuple, Union
from unittest.mock import MagicMock, create_autospec, patch

import pytest
import requests
from pydantic import ValidationError

from datahub.configuration.common import AllowDenyPattern
from datahub.emitter.mce_builder import make_dataplatform_instance_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.config import DatahubClientConfig
from datahub.ingestion.run.pipeline_config import PipelineConfig
from datahub.ingestion.source.common.subtypes import BIContainerSubTypes
from datahub.ingestion.source.grafana.constants import (
    DASHBOARD_FOLDER_NOT_INGESTED_TITLE,
    DASHBOARD_SEARCH_ERROR_TITLE,
    DASHBOARD_WITHOUT_FOLDER_ID_TITLE,
    DASHBOARDS_SKIPPED_TITLE,
    FOLDER_DUPLICATE_ACROSS_PAGES_MESSAGE,
    FOLDER_DUPLICATE_ACROSS_PAGES_TITLE,
    FOLDER_DUPLICATE_ACROSS_PAGES_WARNING_MESSAGE,
    FOLDER_PARENT_CYCLE_TITLE,
    FOLDER_PARENT_NOT_INGESTED_MESSAGE,
    FOLDER_PARENT_NOT_INGESTED_TITLE,
    FOLDER_PARENT_NOT_INGESTED_WITH_ERRORS_MESSAGE,
    FOLDER_PARENT_UID_MISMATCH_TITLE,
    FOLDER_STALE_PARENT_CLEANUP_SKIPPED_TITLE,
    FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_TITLE,
    FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE,
    FOLDERS_UNPARSEABLE_TITLE,
    PANEL_SKIPPED_TITLE,
)
from datahub.ingestion.source.grafana.grafana_config import GrafanaSourceConfig
from datahub.ingestion.source.grafana.grafana_source import GrafanaSource
from datahub.ingestion.source.grafana.models import (
    Dashboard,
    DashboardContainerKey,
    DashboardListing,
    Folder,
    FolderKey,
    FolderListing,
    Panel,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StatefulStaleMetadataRemovalConfig,
)
from datahub.metadata.schema_classes import (
    BrowsePathsV2Class,
    ContainerClass,
    ContainerPropertiesClass,
    SubTypesClass,
)
from tests.unit.conftest import (
    aspects_by_urn,
    aspects_of_type,
    log_contexts,
    log_titles,
)

GRAFANA_API_CLIENT = "datahub.ingestion.source.grafana.grafana_source.GrafanaAPIClient"
PLATFORM_INSTANCE = "test-instance"
FOLDER_TITLE = "Test Folder"
DASHBOARD_UID = "dash1"

FOLDER_COUNTERS = (
    "dashboards_in_filtered_folders",
    "dashboards_without_folder_container",
    "dashboards_without_folder_id",
)

GRAFANA_REQUESTS_GET = "datahub.ingestion.source.grafana.grafana_source.requests.get"


@pytest.fixture
def mock_config() -> GrafanaSourceConfig:
    return GrafanaSourceConfig(
        url="http://grafana.test",
        service_account_token="test-token",
        platform_instance=PLATFORM_INSTANCE,
    )


@pytest.fixture
def mock_context() -> PipelineContext:
    return PipelineContext(run_id="test")


@pytest.fixture
def mock_api() -> Iterator[MagicMock]:
    with patch(GRAFANA_API_CLIENT) as mock_api_class:
        yield mock_api_class.return_value


def _make_dashboard(folder_id: Optional[Union[int, str]]) -> Dashboard:
    meta: Dict[str, Union[int, str]] = (
        {} if folder_id is None else {"folderId": folder_id}
    )
    return Dashboard(
        uid=DASHBOARD_UID,
        title="Test Dashboard",
        description="Test Description",
        version="1",
        panels=[
            Panel(
                id="1",
                title="Test Panel",
                type="graph",
                datasource={"type": "postgres", "uid": "postgres_uid"},
                targets=[{"rawSql": "SELECT * FROM test_table"}],
            )
        ],
        tags=["test"],
        schemaVersion="1.0",
        meta=meta,
    )


def _run(
    config: GrafanaSourceConfig,
    ctx: PipelineContext,
    mock_api: MagicMock,
    *,
    folders: List[Folder],
    dashboards: List[Dashboard],
) -> Tuple[GrafanaSource, List[MetadataWorkUnit]]:
    mock_api.get_folders.return_value = FolderListing(folders=folders)
    mock_api.get_dashboards.return_value = DashboardListing(dashboards=dashboards)
    source = GrafanaSource(config, ctx)
    return source, list(source.get_workunits_internal())


# Expected URNs are built here, not with the source's own key helpers, so a
# regression in key construction cannot change the expected value with it.
def _folder_urn(folder_id: str) -> str:
    return FolderKey(
        platform="grafana", instance=PLATFORM_INSTANCE, folder_id=folder_id
    ).as_urn()


def _dashboard_container_urn(folder_id: Optional[str]) -> str:
    return DashboardContainerKey(
        platform="grafana",
        instance=PLATFORM_INSTANCE,
        dashboard_id=DASHBOARD_UID,
        folder_id=folder_id,
    ).as_urn()


def _parents(workunits: List[MetadataWorkUnit], urn: str) -> List[str]:
    aspects = aspects_by_urn(workunits).get(urn, [])
    return [c.container for c in aspects_of_type(aspects, ContainerClass)]


def _emitted_container_urns(workunits: List[MetadataWorkUnit]) -> Set[str]:
    return {
        urn
        for urn, aspects in aspects_by_urn(workunits).items()
        if aspects_of_type(aspects, ContainerPropertiesClass)
    }


def _chart_urns(workunits: List[MetadataWorkUnit]) -> Set[str]:
    return {
        wu.get_urn() for wu in workunits if wu.get_urn().startswith("urn:li:chart:")
    }


def _folder_counters(source: GrafanaSource) -> Dict[str, int]:
    return {name: getattr(source.report, name) for name in FOLDER_COUNTERS}


@pytest.mark.usefixtures("mock_api")
def test_process_folder_emits_folder_container(mock_config, mock_context):
    source = GrafanaSource(mock_config, mock_context)
    folder = Folder(id="7", title="Team Folder", description="Team dashboards")

    aspects = aspects_by_urn(source._process_folder(folder))[_folder_urn("7")]

    properties = aspects_of_type(aspects, ContainerPropertiesClass)
    assert [(p.name, p.description) for p in properties] == [
        ("Team Folder", "Team dashboards")
    ]
    sub_types = aspects_of_type(aspects, SubTypesClass)
    assert [s.typeNames for s in sub_types] == [[BIContainerSubTypes.LOOKER_FOLDER]]


@pytest.mark.usefixtures("mock_api")
def test_process_dashboard_emits_charts(mock_config, mock_context):
    source = GrafanaSource(mock_config, mock_context)

    workunits = list(source._process_dashboard(_make_dashboard(folder_id=None)))

    assert _chart_urns(workunits) == {"urn:li:chart:(grafana,test-instance.dash1.1)"}
    assert source.report.charts_scanned == 1


@pytest.mark.parametrize(
    "folder, dashboard_folder_id",
    [
        pytest.param(Folder(id="1", title=FOLDER_TITLE), "1", id="string-ids"),
        # Grafana sends ids as integers on both /api/search and dashboard meta.
        pytest.param(
            Folder.model_validate({"id": 7, "title": FOLDER_TITLE}), 7, id="int-ids"
        ),
    ],
)
def test_dashboard_placed_in_ingested_folder(
    mock_api, mock_config, mock_context, folder, dashboard_folder_id
):
    # Runs the real folder-then-dashboard order of get_workunits_internal.
    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[folder],
        dashboards=[_make_dashboard(folder_id=dashboard_folder_id)],
    )

    folder_id = str(dashboard_folder_id)
    parents = _parents(workunits, _dashboard_container_urn(folder_id))
    assert parents == [_folder_urn(folder_id)]
    # The parent must be a container this run emitted, not just a matching key.
    assert set(parents) <= _emitted_container_urns(workunits)
    assert source.report.folders_scanned == 1
    assert source.report.dashboards_scanned == 1
    assert _folder_counters(source) == dict.fromkeys(FOLDER_COUNTERS, 0)
    assert not source.report.warnings


def test_general_folder_dashboard_has_no_parent(mock_api, mock_config, mock_context):
    # General is Grafana's root folder, sent as the integer 0.
    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[],
        dashboards=[_make_dashboard(folder_id=0)],
    )

    dashboard_container_urn = _dashboard_container_urn("0")
    assert dashboard_container_urn in _emitted_container_urns(workunits)
    assert not _parents(workunits, dashboard_container_urn)
    assert _folder_counters(source) == dict.fromkeys(FOLDER_COUNTERS, 0)
    assert not source.report.warnings


@pytest.mark.parametrize(
    "dashboard_folder_id, folders, folder_pattern, expected_counter, expected_warnings",
    [
        pytest.param(
            "1",
            [Folder(id="1", title=FOLDER_TITLE)],
            AllowDenyPattern(deny=[FOLDER_TITLE]),
            "dashboards_in_filtered_folders",
            set(),
            id="excluded-folder",
        ),
        # e.g. a folder omitted by /api/search, or a failed page
        pytest.param(
            "1",
            [],
            AllowDenyPattern.allow_all(),
            "dashboards_without_folder_container",
            {DASHBOARD_FOLDER_NOT_INGESTED_TITLE},
            id="unlisted-folder",
        ),
        pytest.param(
            None,
            [],
            AllowDenyPattern.allow_all(),
            "dashboards_without_folder_id",
            {DASHBOARD_WITHOUT_FOLDER_ID_TITLE},
            id="no-folder-id",
        ),
    ],
)
def test_dashboard_not_placed_in_folder(
    mock_api,
    mock_config,
    mock_context,
    dashboard_folder_id,
    folders,
    folder_pattern,
    expected_counter,
    expected_warnings,
):
    mock_config.folder_pattern = folder_pattern

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=folders,
        dashboards=[_make_dashboard(folder_id=dashboard_folder_id)],
    )

    dashboard_container_urn = _dashboard_container_urn(dashboard_folder_id)
    assert dashboard_container_urn in _emitted_container_urns(workunits)
    assert not _parents(workunits, dashboard_container_urn)
    # No folder in this run was ingested, so none may be emitted as a container.
    emitted = _emitted_container_urns(workunits)
    assert not {_folder_urn(folder.id) for folder in folders} & emitted
    assert _folder_counters(source) == {
        **dict.fromkeys(FOLDER_COUNTERS, 0),
        expected_counter: 1,
    }
    assert log_titles(source.report.warnings) == expected_warnings
    assert all(DASHBOARD_UID in c for c in log_contexts(source.report.warnings))


@pytest.mark.parametrize(
    "stateful_ingestion, expect_failure",
    [
        pytest.param(None, False, id="stateful-not-configured"),
        # remove_stale_metadata defaults to true even when stateful is disabled.
        pytest.param(
            StatefulStaleMetadataRemovalConfig(enabled=False),
            False,
            id="stateful-disabled",
        ),
        pytest.param(
            StatefulStaleMetadataRemovalConfig(
                enabled=True, remove_stale_metadata=False
            ),
            False,
            id="stale-removal-off",
        ),
        pytest.param(
            StatefulStaleMetadataRemovalConfig(enabled=True),
            True,
            id="stale-removal-on",
        ),
    ],
)
def test_unparseable_folders_fail_run_only_when_removing_stale_metadata(
    mock_api, mock_config, mock_context, stateful_ingestion, expect_failure
):
    # A failure makes stale-entity removal skip this run, so the skipped
    # folders' containers are not soft-deleted. Without stale removal there is
    # nothing to protect, and the per-folder warnings are enough.
    source = GrafanaSource(mock_config, mock_context)
    source.config.stateful_ingestion = stateful_ingestion
    mock_api.get_folders.return_value = FolderListing(folders=[], unparseable=2)
    mock_api.get_dashboards.return_value = DashboardListing()

    list(source.get_workunits_internal())

    failure_titles = log_titles(source.report.failures)
    assert (FOLDERS_UNPARSEABLE_TITLE in failure_titles) == expect_failure


@pytest.mark.usefixtures("mock_api")
def test_chart_urns_omit_platform_instance_when_unset(mock_context):
    config = GrafanaSourceConfig(
        url="http://grafana.test",
        service_account_token="test-token",
    )
    source = GrafanaSource(config, mock_context)

    workunits = list(source._process_dashboard(_make_dashboard(folder_id=None)))

    assert _chart_urns(workunits) == {"urn:li:chart:(grafana,dash1.1)"}


def _basic_mode_source(mock_context: PipelineContext) -> GrafanaSource:
    config = GrafanaSourceConfig(
        url="http://grafana.test",
        service_account_token="test-token",
        basic_mode=True,
    )
    return GrafanaSource(config, mock_context)


def _search_response(body: object) -> MagicMock:
    response = MagicMock()
    response.json.return_value = body
    return response


def test_basic_mode_skips_malformed_search_results(mock_context):
    source = _basic_mode_source(mock_context)
    items = [
        {"uid": "ok", "title": "OK", "url": "/d/ok"},
        {"uid": "no-url", "title": "No URL"},
        "not an object",
    ]
    with patch(GRAFANA_REQUESTS_GET, return_value=_search_response(items)):
        workunits = list(source.get_workunits_internal())

    assert {wu.get_urn() for wu in workunits} == {"urn:li:dashboard:(grafana,ok)"}
    assert source.report.dashboard_search_hits_skipped == 2
    assert not source.report.failures


@pytest.mark.parametrize(
    "json_result",
    [
        pytest.param({"message": "proxy error"}, id="not-a-list"),
        pytest.param(
            requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0),
            id="not-json",
        ),
    ],
)
def test_basic_mode_reports_non_list_response(mock_context, json_result):
    source = _basic_mode_source(mock_context)
    response = MagicMock(**{"json.side_effect": [json_result]})
    with patch(GRAFANA_REQUESTS_GET, return_value=response):
        workunits = list(source.get_workunits_internal())

    assert not workunits
    assert log_titles(source.report.failures) == {DASHBOARD_SEARCH_ERROR_TITLE}


@pytest.mark.parametrize(
    "remove_stale_metadata, expect_failure",
    [
        pytest.param(False, False, id="stale-removal-off"),
        pytest.param(True, True, id="stale-removal-on"),
    ],
)
def test_skipped_dashboards_fail_run_only_when_removing_stale_metadata(
    mock_api, mock_config, mock_context, remove_stale_metadata, expect_failure
):
    # Otherwise stale-entity removal would soft-delete a dashboard that was
    # skipped only because Grafana returned it in a shape that could not be read.
    source = GrafanaSource(mock_config, mock_context)
    source.config.stateful_ingestion = StatefulStaleMetadataRemovalConfig(
        enabled=True, remove_stale_metadata=remove_stale_metadata
    )
    mock_api.get_folders.return_value = FolderListing()
    mock_api.get_dashboards.return_value = DashboardListing(skipped=1)

    list(source.get_workunits_internal())

    failure_titles = log_titles(source.report.failures)
    assert (DASHBOARDS_SKIPPED_TITLE in failure_titles) == expect_failure


def test_basic_mode_skipped_result_fails_run_when_removing_stale_metadata(
    mock_context,
):
    source = _basic_mode_source(mock_context)
    source.config.stateful_ingestion = StatefulStaleMetadataRemovalConfig(enabled=True)
    items = [{"uid": "ok", "title": "OK", "url": "/d/ok"}, {"uid": "no-url"}]
    with patch(GRAFANA_REQUESTS_GET, return_value=_search_response(items)):
        list(source.get_workunits_internal())

    assert log_titles(source.report.failures) == {DASHBOARDS_SKIPPED_TITLE}


@pytest.mark.usefixtures("mock_api")
def test_process_dashboard_reports_skipped_panels(mock_config, mock_context):
    source = GrafanaSource(mock_config, mock_context)
    dashboard = Dashboard.model_validate(
        {
            "dashboard": {
                "uid": "dash1",
                "title": "Test Dashboard",
                "panels": [{"id": "2", "type": "graph", "title": ["bad"]}],
            }
        }
    )

    list(source._process_dashboard(dashboard))

    assert source.report.panel_parsing_warnings == 1
    [warning] = [w for w in source.report.warnings if w.title == PANEL_SKIPPED_TITLE]
    [context] = warning.context
    assert "dash1" in context and "id=2" in context


def _emitted_container_order(workunits: List[MetadataWorkUnit]) -> List[str]:
    return [
        wu.get_urn()
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, ContainerPropertiesClass)
    ]


def test_subfolders_grafana_11_folder_uid_out_of_order(
    mock_api, mock_config, mock_context
):
    # Child appears before parent; Grafana 11 sends only folderUid.
    child = Folder.model_validate(
        {"id": "2", "uid": "l2", "title": "level 2 folder", "folderUid": "l1"}
    )
    parent = Folder.model_validate({"id": "1", "uid": "l1", "title": "level 1 folder"})

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[child, parent],
        dashboards=[_make_dashboard(folder_id="2")],
    )

    order = _emitted_container_order(workunits)
    assert order.index(_folder_urn("1")) < order.index(_folder_urn("2"))
    assert _parents(workunits, _folder_urn("1")) == []
    assert _parents(workunits, _folder_urn("2")) == [_folder_urn("1")]
    assert _parents(workunits, _dashboard_container_urn("2")) == [_folder_urn("2")]
    assert source.report.folders_scanned == 2
    assert not source.report.warnings


def test_subfolders_three_level_nesting_grafana_12_plus(
    mock_api, mock_config, mock_context
):
    # Grafana 12/13 send both integer folderId and folderUid.
    level3 = Folder.model_validate(
        {
            "id": 3,
            "uid": "l3",
            "title": "level 3",
            "folderId": 2,
            "folderUid": "l2",
        }
    )
    level2 = Folder.model_validate(
        {
            "id": 2,
            "uid": "l2",
            "title": "level 2",
            "folderId": 1,
            "folderUid": "l1",
        }
    )
    level1 = Folder.model_validate({"id": 1, "uid": "l1", "title": "level 1"})

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[level3, level2, level1],
        dashboards=[_make_dashboard(folder_id=3)],
    )

    order = _emitted_container_order(workunits)
    assert order.index(_folder_urn("1")) < order.index(_folder_urn("2"))
    assert order.index(_folder_urn("2")) < order.index(_folder_urn("3"))
    assert _parents(workunits, _folder_urn("1")) == []
    assert _parents(workunits, _folder_urn("2")) == [_folder_urn("1")]
    assert _parents(workunits, _folder_urn("3")) == [_folder_urn("2")]
    assert _parents(workunits, _dashboard_container_urn("3")) == [_folder_urn("3")]
    assert source.report.folders_scanned == 3
    assert not source.report.warnings


@pytest.mark.parametrize(
    "child_data, expected_parents",
    [
        pytest.param(
            {
                "id": "3",
                "uid": "c",
                "title": "Child",
                "folderUid": "p1",
                "folderId": "99",
            },
            [_folder_urn("1")],
            id="folder-uid-wins-over-mismatched-folder-id",
        ),
        pytest.param(
            {
                "id": "3",
                "uid": "c",
                "title": "Child",
                "folderUid": "p1",
                "folderId": 0,
            },
            [_folder_urn("1")],
            id="folder-uid-wins-over-zero-folder-id",
        ),
        pytest.param(
            {"id": "3", "uid": "c", "title": "Child", "folderId": "2"},
            [_folder_urn("2")],
            id="uses-folder-id-when-uid-absent",
        ),
        pytest.param(
            {"id": "3", "uid": "c", "title": "Root", "folderId": 0},
            [],
            id="zero-folder-id-is-root",
        ),
        pytest.param(
            {"id": "3", "uid": "c", "title": "Root", "folderId": 0, "folderUid": ""},
            [],
            id="zero-folder-id-empty-uid-is-root",
        ),
        pytest.param(
            {"id": "3", "uid": "c", "title": "Root", "folderUid": "general"},
            [],
            id="general-folder-uid-is-root",
        ),
    ],
)
def test_subfolder_parent_resolution_precedence(
    mock_api, mock_config, mock_context, child_data, expected_parents
):
    p1 = Folder.model_validate({"id": "1", "uid": "p1", "title": "Parent 1"})
    p2 = Folder.model_validate({"id": "2", "uid": "p2", "title": "Parent 2"})
    child = Folder.model_validate(child_data)

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[child, p1, p2],
        dashboards=[],
    )

    assert _parents(workunits, _folder_urn("3")) == expected_parents
    assert not source.report.warnings


def test_subfolder_with_filtered_parent_excludes_subtree(
    mock_api, mock_config, mock_context
):
    mock_config.folder_pattern = AllowDenyPattern(deny=["level 1"])
    level1 = Folder.model_validate({"id": "1", "uid": "l1", "title": "level 1"})
    level2 = Folder.model_validate(
        {"id": "2", "uid": "l2", "title": "level 2", "folderUid": "l1"}
    )
    level3 = Folder.model_validate(
        {"id": "3", "uid": "l3", "title": "level 3", "folderUid": "l2"}
    )

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[level3, level2, level1],
        dashboards=[_make_dashboard(folder_id="2")],
    )

    emitted = _emitted_container_urns(workunits)
    assert not {_folder_urn("1"), _folder_urn("2"), _folder_urn("3")} & emitted
    assert _parents(workunits, _dashboard_container_urn("2")) == []
    assert source.report.folders_scanned == 0
    assert source.report.dashboards_in_filtered_folders == 1
    assert source.report.dashboards_without_folder_container == 0
    assert not source.report.warnings


def test_subfolder_with_filtered_middle_folder_excludes_descendants(
    mock_api, mock_config, mock_context
):
    mock_config.folder_pattern = AllowDenyPattern(deny=["level 2"])
    level1 = Folder.model_validate({"id": "1", "uid": "l1", "title": "level 1"})
    level2 = Folder.model_validate(
        {"id": "2", "uid": "l2", "title": "level 2", "folderUid": "l1"}
    )
    level3 = Folder.model_validate(
        {"id": "3", "uid": "l3", "title": "level 3", "folderUid": "l2"}
    )

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[level3, level2, level1],
        dashboards=[_make_dashboard(folder_id="3")],
    )

    emitted = _emitted_container_urns(workunits)
    assert _folder_urn("1") in emitted
    assert not {_folder_urn("2"), _folder_urn("3")} & emitted
    assert _parents(workunits, _folder_urn("1")) == []
    assert _parents(workunits, _dashboard_container_urn("3")) == []
    assert source.report.folders_scanned == 1
    assert source.report.dashboards_in_filtered_folders == 1
    assert not source.report.warnings


@pytest.mark.parametrize(
    "child_data, expected_tokens",
    [
        pytest.param(
            {"id": "2", "uid": "c", "title": "Orphan", "folderId": 99},
            ["Orphan", "id 2", "parent_title none", "parent_uid none", "parent_id 99"],
            id="missing-folder-id",
        ),
        pytest.param(
            {
                "id": "2",
                "uid": "c",
                "title": "Orphan",
                "folderUid": "missing-uid",
                "folderTitle": "Secret Parent",
            },
            [
                "Orphan",
                "id 2",
                "parent_title Secret Parent",
                "parent_uid missing-uid",
                "parent_id none",
            ],
            id="unresolved-folder-uid-with-title",
        ),
        pytest.param(
            {
                "id": "2",
                "uid": "c",
                "title": "Orphan",
                "folderUid": "missing-uid",
                "folderId": 0,
            },
            ["id 2", "parent_uid missing-uid", "parent_id 0"],
            id="unresolved-folder-uid-zero-id",
        ),
        pytest.param(
            {
                "id": "2",
                "uid": "c",
                "title": "Orphan",
                "folderUid": "missing-uid",
                "folderId": "",
            },
            ["id 2", "parent_uid missing-uid", "parent_id none"],
            id="unresolved-folder-uid-empty-id",
        ),
    ],
)
def test_subfolder_with_missing_parent_emitted_at_root_with_warning(
    mock_api, mock_config, mock_context, child_data, expected_tokens
):
    other_visible = Folder.model_validate(
        {"id": "1", "uid": "other", "title": "Other Visible"}
    )
    child = Folder.model_validate(child_data)

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[other_visible, child],
        dashboards=[],
    )

    assert _folder_urn("2") in _emitted_container_urns(workunits)
    assert _parents(workunits, _folder_urn("2")) == []
    assert log_titles(source.report.warnings) == {FOLDER_PARENT_NOT_INGESTED_TITLE}
    [warning] = [
        w for w in source.report.warnings if w.title == FOLDER_PARENT_NOT_INGESTED_TITLE
    ]
    assert warning.message == FOLDER_PARENT_NOT_INGESTED_MESSAGE
    contexts = log_contexts(source.report.warnings)
    for token in expected_tokens:
        assert any(token in c for c in contexts), f"missing {token!r} in {contexts}"


def test_subfolder_with_unresolved_uid_and_visible_folder_id_warns_uid_mismatch(
    mock_api, mock_config, mock_context
):
    other_visible = Folder.model_validate(
        {"id": "1", "uid": "other", "title": "Other Visible"}
    )
    child = Folder.model_validate(
        {
            "id": "2",
            "uid": "c",
            "title": "Mismatch",
            "folderUid": "missing-uid",
            "folderId": 1,
        }
    )

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[other_visible, child],
        dashboards=[],
    )

    assert _folder_urn("2") in _emitted_container_urns(workunits)
    assert _parents(workunits, _folder_urn("2")) == []
    assert log_titles(source.report.warnings) == {FOLDER_PARENT_UID_MISMATCH_TITLE}
    contexts = log_contexts(source.report.warnings)
    assert any("parent_uid missing-uid" in c and "parent_id 1" in c for c in contexts)


def test_dashboard_in_parent_missing_folder_is_still_placed_in_that_folder(
    mock_api, mock_config, mock_context
):
    orphan_folder = Folder.model_validate(
        {
            "id": "2",
            "uid": "c",
            "title": "Shared Subfolder",
            "folderUid": "invisible-parent",
            "folderTitle": "Invisible Parent",
        }
    )

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[orphan_folder],
        dashboards=[_make_dashboard(folder_id="2")],
    )

    assert _parents(workunits, _folder_urn("2")) == []
    assert _parents(workunits, _dashboard_container_urn("2")) == [_folder_urn("2")]
    assert source.report.dashboards_without_folder_container == 0
    assert log_titles(source.report.warnings) == {FOLDER_PARENT_NOT_INGESTED_TITLE}


@pytest.mark.parametrize(
    "unparseable, had_errors",
    [
        pytest.param(1, False, id="unparseable-folders"),
        pytest.param(0, True, id="folder-listing-had-errors"),
    ],
)
def test_missing_parent_warning_mentions_listing_errors_when_errors_occurred(
    mock_api, mock_config, mock_context, unparseable, had_errors
):
    child = Folder.model_validate(
        {"id": "2", "uid": "c", "title": "Orphan", "folderUid": "missing-uid"}
    )
    source = GrafanaSource(mock_config, mock_context)
    mock_api.get_folders.return_value = FolderListing(
        folders=[child], unparseable=unparseable, had_errors=had_errors
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    list(source.get_workunits_internal())

    [warning] = [
        w for w in source.report.warnings if w.title == FOLDER_PARENT_NOT_INGESTED_TITLE
    ]
    assert warning.message == FOLDER_PARENT_NOT_INGESTED_WITH_ERRORS_MESSAGE


def test_folder_page_size_config_forwarded_and_validated(mock_context):
    with patch(GRAFANA_API_CLIENT) as mock_api_class:
        config = GrafanaSourceConfig(
            url="http://grafana.test",
            service_account_token="test-token",
            folder_page_size=250,
        )
        GrafanaSource(config, mock_context)

    assert mock_api_class.call_args.kwargs["folder_page_size"] == 250

    with pytest.raises(ValidationError):
        GrafanaSourceConfig(
            url="http://grafana.test",
            service_account_token="test-token",
            folder_page_size=0,
        )
    with pytest.raises(ValidationError):
        GrafanaSourceConfig(
            url="http://grafana.test",
            service_account_token="test-token",
            folder_page_size=5001,
        )


@pytest.mark.parametrize(
    "folder_data",
    [
        pytest.param(
            {"id": "1", "uid": "f1", "title": "Self", "folderUid": "f1"},
            id="via-folder-uid",
        ),
        pytest.param(
            {"id": "1", "uid": "f1", "title": "Self", "folderId": 1},
            id="via-folder-id",
        ),
    ],
)
def test_subfolder_self_reference_broken_with_warning(
    mock_api, mock_config, mock_context, folder_data
):
    self_ref = Folder.model_validate(folder_data)

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[self_ref],
        dashboards=[],
    )

    assert _folder_urn("1") in _emitted_container_urns(workunits)
    assert _parents(workunits, _folder_urn("1")) == []
    assert log_titles(source.report.warnings) == {FOLDER_PARENT_CYCLE_TITLE}
    assert len(source.report.warnings) == 1


def test_subfolder_cycle_broken_with_warning_and_keeps_descendant(
    mock_api, mock_config, mock_context
):
    folder_a = Folder.model_validate(
        {"id": "1", "uid": "a", "title": "A", "folderUid": "b"}
    )
    folder_b = Folder.model_validate(
        {"id": "2", "uid": "b", "title": "B", "folderUid": "a"}
    )
    folder_c = Folder.model_validate(
        {"id": "3", "uid": "c", "title": "C", "folderUid": "a"}
    )

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[folder_c, folder_a, folder_b],
        dashboards=[],
    )

    order = _emitted_container_order(workunits)
    emitted = _emitted_container_urns(workunits)
    assert {_folder_urn("1"), _folder_urn("2"), _folder_urn("3")} <= emitted
    assert order.index(_folder_urn("1")) < order.index(_folder_urn("2"))
    assert order.index(_folder_urn("1")) < order.index(_folder_urn("3"))
    assert _parents(workunits, _folder_urn("1")) == []
    assert _parents(workunits, _folder_urn("2")) == [_folder_urn("1")]
    assert _parents(workunits, _folder_urn("3")) == [_folder_urn("1")]
    assert source.report.folders_scanned == 3
    assert log_titles(source.report.warnings) == {FOLDER_PARENT_CYCLE_TITLE}
    assert len(source.report.warnings) == 1


def test_subfolder_parent_uid_resolving_to_general_folder_is_root(
    mock_api, mock_config, mock_context
):
    general = Folder.model_validate({"id": 0, "uid": "general", "title": "General"})
    child = Folder.model_validate(
        {"id": 2, "uid": "child", "title": "Child", "folderUid": "general"}
    )

    source, workunits = _run(
        mock_config,
        mock_context,
        mock_api,
        folders=[child, general],
        dashboards=[],
    )

    assert _parents(workunits, _folder_urn("2")) == []
    assert not source.report.warnings


def _browse_path_ids(workunits: List[MetadataWorkUnit], urn: str) -> List[str]:
    aspects = aspects_by_urn(workunits).get(urn, [])
    paths = aspects_of_type(aspects, BrowsePathsV2Class)
    assert len(paths) == 1, f"expected 1 BrowsePathsV2 for {urn}, got {len(paths)}"
    return [entry.id for entry in paths[0].path]


def test_nested_subfolders_emit_browse_paths_v2_chain(
    mock_api, mock_config, mock_context
):
    # Calling source.get_workunits() runs AutoBrowsePathV2Processor end-to-end.
    level3 = Folder.model_validate(
        {"id": 3, "uid": "l3", "title": "level 3", "folderId": 2, "folderUid": "l2"}
    )
    level2 = Folder.model_validate(
        {"id": 2, "uid": "l2", "title": "level 2", "folderId": 1, "folderUid": "l1"}
    )
    level1 = Folder.model_validate({"id": 1, "uid": "l1", "title": "level 1"})
    mock_api.get_folders.return_value = FolderListing(folders=[level3, level2, level1])
    mock_api.get_dashboards.return_value = DashboardListing(
        dashboards=[_make_dashboard(folder_id=3)]
    )

    source = GrafanaSource(mock_config, mock_context)
    workunits = list(source.get_workunits())

    instance_urn = make_dataplatform_instance_urn("grafana", PLATFORM_INSTANCE)
    assert _browse_path_ids(workunits, _folder_urn("1")) == [instance_urn]
    assert _browse_path_ids(workunits, _folder_urn("2")) == [
        instance_urn,
        _folder_urn("1"),
    ]
    assert _browse_path_ids(workunits, _folder_urn("3")) == [
        instance_urn,
        _folder_urn("1"),
        _folder_urn("2"),
    ]
    assert _browse_path_ids(workunits, _dashboard_container_urn("3")) == [
        instance_urn,
        _folder_urn("1"),
        _folder_urn("2"),
        _folder_urn("3"),
    ]
    assert not source.report.warnings


class _FakeGmsStore:
    """In-memory GMS container-aspect store backed by an autospecced DataHubGraph."""

    def __init__(
        self,
        resolved_server: str = "http://gms.test",
        config_server: Optional[str] = None,
    ) -> None:
        self.resolved_server = resolved_server.rstrip("/")
        self.containers: Dict[str, ContainerClass] = {}
        self.get_entities_calls: List[Tuple[str, List[str], Optional[List[str]]]] = []
        self.deleted_urls: List[str] = []

        self.graph: MagicMock = create_autospec(DataHubGraph, instance=True)
        self.graph._gms_server = self.resolved_server
        self.graph.config = DatahubClientConfig(
            server=config_server if config_server is not None else resolved_server
        )
        self.graph.get_config.return_value = {"statefulIngestionCapable": True}
        self.graph.get_latest_timeseries_value.return_value = None
        self.graph.get_entities.side_effect = self._get_entities
        session = create_autospec(requests.Session, instance=True)
        session.delete.side_effect = self._handle_delete
        self.graph.session = session

    def record_workunits(self, workunits: List[MetadataWorkUnit]) -> None:
        for wu in workunits:
            aspect = wu.get_aspect_of_type(ContainerClass)
            if aspect is not None:
                self.containers[wu.get_urn()] = aspect

    def _get_entities(
        self,
        entity_name: str,
        urns: List[str],
        aspects: Optional[List[str]] = None,
    ) -> Dict[str, Dict[str, Tuple[ContainerClass, None]]]:
        self.get_entities_calls.append((entity_name, list(urns), aspects))
        result: Dict[str, Dict[str, Tuple[ContainerClass, None]]] = {}
        for urn in urns:
            if urn in self.containers:
                result[urn] = {"container": (self.containers[urn], None)}
        return result

    def _handle_delete(
        self, url: str, headers: Optional[Dict[str, str]] = None
    ) -> MagicMock:
        self.deleted_urls.append(url)
        prefix = f"{self.resolved_server}/openapi/v3/entity/container/"
        suffix = "/container"
        assert url.startswith(prefix) and url.endswith(suffix)
        urn = url[len(prefix) : -len(suffix)]
        self.containers.pop(urn, None)
        response = MagicMock()
        response.raise_for_status.return_value = None
        return response


def _stateful_config(
    *,
    remove_stale_metadata: bool = True,
    enabled: bool = True,
) -> GrafanaSourceConfig:
    return GrafanaSourceConfig(
        url="http://grafana.test",
        service_account_token="test-token",
        platform_instance=PLATFORM_INSTANCE,
        stateful_ingestion=StatefulStaleMetadataRemovalConfig(
            enabled=enabled,
            remove_stale_metadata=remove_stale_metadata,
            ignore_old_state=True,
            ignore_new_state=True,
        ),
    )


def _pipeline_config(
    *,
    sink: Optional[Dict[str, object]] = None,
    datahub_api: Optional[Dict[str, object]] = None,
) -> PipelineConfig:
    raw: Dict[str, object] = {
        "pipeline_name": "grafana-test",
        "source": {
            "type": "grafana",
            "config": {
                "url": "http://grafana.test",
                "service_account_token": "test-token",
            },
        },
    }
    if sink is not None:
        raw["sink"] = sink
    if datahub_api is not None:
        raw["datahub_api"] = datahub_api
    return PipelineConfig.from_dict(raw)


def _rest_sink_context(
    store: _FakeGmsStore,
    *,
    run_id: str = "test",
    sink_server: str = "http://gms.test",
    datahub_api: Optional[Dict[str, object]] = None,
    dry_run: bool = False,
    preview_mode: bool = False,
) -> PipelineContext:
    return PipelineContext(
        run_id=run_id,
        pipeline_name="grafana-test",
        graph=store.graph,
        dry_run=dry_run,
        preview_mode=preview_mode,
        pipeline_config=_pipeline_config(
            sink={"type": "datahub-rest", "config": {"server": sink_server}},
            datahub_api=datahub_api,
        ),
    )


def test_two_run_nested_folder_moved_to_root_clears_only_moved_folder(mock_api, caplog):
    store = _FakeGmsStore()
    config = _stateful_config()

    # Run 1: child 2 and child 4 are both nested under parent 1.
    parent = Folder.model_validate({"id": "1", "uid": "p1", "title": "Parent"})
    child_2_nested = Folder.model_validate(
        {"id": "2", "uid": "c2", "title": "Child 2", "folderUid": "p1", "folderId": "1"}
    )
    child_4_nested = Folder.model_validate(
        {"id": "4", "uid": "c4", "title": "Child 4", "folderUid": "p1", "folderId": "1"}
    )
    mock_api.get_folders.return_value = FolderListing(
        folders=[parent, child_2_nested, child_4_nested]
    )
    mock_api.get_dashboards.return_value = DashboardListing()
    source1 = GrafanaSource(config, _rest_sink_context(store, run_id="run-1"))
    run1_wus = list(source1.get_workunits())
    store.record_workunits(run1_wus)

    assert store.containers[_folder_urn("2")].container == _folder_urn("1")
    assert store.containers[_folder_urn("4")].container == _folder_urn("1")
    assert store.deleted_urls == []
    assert source1.report.stale_parent_containers_cleared == 0

    # Run 2: child 2 moves to root, fresh root 3 appears, while child 4 stays nested under parent 1.
    child_2_at_root = Folder.model_validate(
        {"id": "2", "uid": "c2", "title": "Child 2"}
    )
    fresh_root = Folder.model_validate({"id": "3", "uid": "r3", "title": "Fresh Root"})
    mock_api.get_folders.return_value = FolderListing(
        folders=[parent, child_2_at_root, fresh_root, child_4_nested]
    )
    source2 = GrafanaSource(config, _rest_sink_context(store, run_id="run-2"))
    with caplog.at_level(logging.INFO):
        run2_wus = list(source2.get_workunits())

    # Only root folders (1, 2, 3) are checked; nested child 4 is excluded from batchGet and delete.
    assert store.get_entities_calls[-1] == (
        "container",
        [_folder_urn("1"), _folder_urn("2"), _folder_urn("3")],
        ["container"],
    )
    assert store.deleted_urls == [
        f"http://gms.test/openapi/v3/entity/container/{_folder_urn('2')}/container"
    ]
    assert _folder_urn("2") not in store.containers
    assert store.containers[_folder_urn("4")].container == _folder_urn("1")
    assert source2.report.stale_parent_containers_cleared == 1
    assert any(
        _folder_urn("2") in rec.message and "Cleared stale parent" in rec.message
        for rec in caplog.records
    )
    instance_urn = make_dataplatform_instance_urn("grafana", PLATFORM_INSTANCE)
    assert _browse_path_ids(run2_wus, _folder_urn("2")) == [instance_urn]
    assert not source2.report.warnings
    assert not source2.report.failures


def test_two_run_hidden_parent_mismatch_and_cycle_do_not_clear_container_links(
    mock_api,
):
    store = _FakeGmsStore()
    config = _stateful_config()

    # Run 1: folders 2, 3, and 4 are all nested under parent 1.
    parent = Folder.model_validate({"id": "1", "uid": "p1", "title": "Parent"})
    child_2 = Folder.model_validate(
        {"id": "2", "uid": "c2", "title": "Child 2", "folderUid": "p1", "folderId": "1"}
    )
    child_3 = Folder.model_validate(
        {"id": "3", "uid": "c3", "title": "Child 3", "folderUid": "p1", "folderId": "1"}
    )
    child_4 = Folder.model_validate(
        {"id": "4", "uid": "c4", "title": "Child 4", "folderUid": "p1", "folderId": "1"}
    )
    mock_api.get_folders.return_value = FolderListing(
        folders=[parent, child_2, child_3, child_4]
    )
    mock_api.get_dashboards.return_value = DashboardListing()
    source1 = GrafanaSource(config, _rest_sink_context(store, run_id="run-1"))
    store.record_workunits(list(source1.get_workunits()))

    # Run 2 (clean listing):
    # - child 2's parent 1 is hidden (PARENT_MISSING)
    # - child 3 has an unresolved folderUid matching listed folder 5 (PARENT_UID_MISMATCH)
    # - child 4 references itself (CYCLE_BROKEN)
    # - folder 5 is a genuine top-level ROOT folder
    # Only ROOT folder 5 may be checked; none of 2, 3, or 4 may have their container link deleted.
    other_root = Folder.model_validate({"id": "5", "uid": "r5", "title": "Other Root"})
    child_3_mismatch = Folder.model_validate(
        {
            "id": "3",
            "uid": "c3",
            "title": "Child 3",
            "folderUid": "stale-uid",
            "folderId": "5",
        }
    )
    child_4_cycle = Folder.model_validate(
        {"id": "4", "uid": "c4", "title": "Child 4", "folderUid": "c4"}
    )
    mock_api.get_folders.return_value = FolderListing(
        folders=[child_2, child_3_mismatch, child_4_cycle, other_root]
    )
    source2 = GrafanaSource(config, _rest_sink_context(store, run_id="run-2"))
    list(source2.get_workunits_internal())

    assert store.get_entities_calls[-1] == (
        "container",
        [_folder_urn("5")],
        ["container"],
    )
    assert store.deleted_urls == []
    assert store.containers[_folder_urn("2")].container == _folder_urn("1")
    assert store.containers[_folder_urn("3")].container == _folder_urn("1")
    assert store.containers[_folder_urn("4")].container == _folder_urn("1")
    assert source2.report.stale_parent_containers_cleared == 0


@pytest.mark.parametrize(
    "had_errors, unparseable, duplicate_across_pages",
    [
        pytest.param(True, 0, [], id="listing-had-errors"),
        pytest.param(False, 1, [], id="unparseable-folder"),
        pytest.param(
            False,
            0,
            [Folder.model_validate({"id": "9", "uid": "d9", "title": "Dup"})],
            id="duplicate-across-pages",
        ),
    ],
)
def test_two_run_listing_errors_skip_stale_parent_cleanup(
    mock_api, had_errors, unparseable, duplicate_across_pages
):
    store = _FakeGmsStore()
    config = _stateful_config()

    # Run 1: child 2 is nested under parent 1.
    parent = Folder.model_validate({"id": "1", "uid": "p1", "title": "Parent"})
    child_nested = Folder.model_validate(
        {"id": "2", "uid": "c2", "title": "Child", "folderUid": "p1", "folderId": "1"}
    )
    mock_api.get_folders.return_value = FolderListing(folders=[parent, child_nested])
    mock_api.get_dashboards.return_value = DashboardListing()
    source1 = GrafanaSource(config, _rest_sink_context(store, run_id="run-1"))
    store.record_workunits(list(source1.get_workunits()))

    # Run 2: child 2 appears at ROOT while a folder listing error occurred;
    # cleanup must skip deleting its container link in GMS and warn.
    child_at_root = Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})
    mock_api.get_folders.return_value = FolderListing(
        folders=[child_at_root],
        had_errors=had_errors,
        unparseable=unparseable,
        duplicate_across_pages=duplicate_across_pages,
    )
    source2 = GrafanaSource(config, _rest_sink_context(store, run_id="run-2"))
    list(source2.get_workunits_internal())

    assert store.deleted_urls == []
    assert store.containers[_folder_urn("2")].container == _folder_urn("1")
    assert FOLDER_STALE_PARENT_CLEANUP_SKIPPED_TITLE in log_titles(
        source2.report.warnings
    )


@pytest.mark.parametrize(
    "stateful_ingestion, expect_failure",
    [
        pytest.param(None, False, id="stateful-not-configured"),
        pytest.param(
            StatefulStaleMetadataRemovalConfig(
                enabled=True, remove_stale_metadata=False
            ),
            False,
            id="stale-removal-off",
        ),
        pytest.param(
            StatefulStaleMetadataRemovalConfig(enabled=True),
            True,
            id="stale-removal-on",
        ),
    ],
)
def test_duplicate_folder_across_pages_fails_only_when_removing_stale_metadata(
    mock_api, mock_config, mock_context, stateful_ingestion, expect_failure
):
    source = GrafanaSource(mock_config, mock_context)
    source.config.stateful_ingestion = stateful_ingestion
    dup = Folder.model_validate({"id": "2", "uid": "u2", "title": "Production"})
    mock_api.get_folders.return_value = FolderListing(
        folders=[dup], duplicate_across_pages=[dup]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    list(source.get_workunits_internal())

    if expect_failure:
        [entry] = [
            f
            for f in source.report.failures
            if f.title == FOLDER_DUPLICATE_ACROSS_PAGES_TITLE
        ]
        assert entry.message == FOLDER_DUPLICATE_ACROSS_PAGES_MESSAGE
        assert not any(
            w.title == FOLDER_DUPLICATE_ACROSS_PAGES_TITLE
            for w in source.report.warnings
        )
    else:
        [entry] = [
            w
            for w in source.report.warnings
            if w.title == FOLDER_DUPLICATE_ACROSS_PAGES_TITLE
        ]
        assert entry.message == FOLDER_DUPLICATE_ACROSS_PAGES_WARNING_MESSAGE
        assert not any(
            f.title == FOLDER_DUPLICATE_ACROSS_PAGES_TITLE
            for f in source.report.failures
        )


@pytest.mark.parametrize(
    "stateful_enabled, remove_stale_metadata, dry_run, preview_mode",
    [
        pytest.param(False, True, False, False, id="stateful-disabled"),
        pytest.param(True, False, False, False, id="stale-removal-off"),
        pytest.param(True, True, True, False, id="dry-run"),
        pytest.param(True, True, False, True, id="preview-mode"),
    ],
)
def test_stale_parent_cleanup_skipped_by_mode_and_stateful_config(
    mock_api, stateful_enabled, remove_stale_metadata, dry_run, preview_mode
):
    store = _FakeGmsStore()
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("1"))
    mock_api.get_folders.return_value = FolderListing(
        folders=[Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    config = _stateful_config(
        enabled=stateful_enabled, remove_stale_metadata=remove_stale_metadata
    )
    ctx = _rest_sink_context(store, dry_run=dry_run, preview_mode=preview_mode)
    source = GrafanaSource(config, ctx)
    list(source.get_workunits_internal())

    assert store.get_entities_calls == []
    assert store.deleted_urls == []
    assert _folder_urn("2") in store.containers


@pytest.mark.parametrize(
    "use_graph, sink_config, datahub_api",
    [
        pytest.param(
            True,
            {"type": "file", "config": {"filename": "out.json"}},
            {"server": "http://gms.test"},
            id="file-sink-with-datahub-api",
        ),
        pytest.param(
            True,
            {"type": "console", "config": {"server": "http://gms.test"}},
            {"server": "http://gms.test"},
            id="non-rest-sink-with-matching-server",
        ),
        pytest.param(
            True,
            {"type": "datahub-rest", "config": {"server": "http://other-gms.test"}},
            {"server": "http://gms.test"},
            id="mismatched-rest-sink-server",
        ),
        pytest.param(
            True,
            {"type": "datahub-rest", "config": {}},
            {"server": "http://gms.test"},
            id="rest-sink-without-server",
        ),
        pytest.param(
            True,
            {"type": "datahub-rest", "config": {"server": "__from_env__"}},
            {"server": "http://gms.test"},
            id="rest-sink-from-env-unset",
        ),
        pytest.param(
            True,
            None,
            {"server": "http://gms.test"},
            id="default-sink-with-explicit-datahub-api",
        ),
        pytest.param(
            True,
            {"type": "datahub-kafka", "config": {}},
            {"server": "http://gms.test"},
            id="kafka-sink-with-datahub-api",
        ),
        pytest.param(
            False,
            {"type": "datahub-kafka", "config": {}},
            None,
            id="kafka-sink-without-graph",
        ),
    ],
)
def test_stale_parent_cleanup_reports_info_and_skips_for_non_matching_sink(
    mock_api, monkeypatch, use_graph, sink_config, datahub_api
):
    monkeypatch.delenv("DATAHUB_GMS_URL", raising=False)
    store = _FakeGmsStore(resolved_server="http://gms.test")
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("1"))
    mock_api.get_folders.return_value = FolderListing(
        folders=[Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    ctx = PipelineContext(
        run_id="test",
        pipeline_name="grafana-test",
        graph=store.graph if use_graph else None,
        pipeline_config=_pipeline_config(sink=sink_config, datahub_api=datahub_api),
    )
    if use_graph:
        source = GrafanaSource(_stateful_config(), ctx)
    else:
        source = GrafanaSource(_stateful_config(enabled=False), ctx)
        source.config.stateful_ingestion = _stateful_config().stateful_ingestion
    list(source.get_workunits_internal())

    assert store.get_entities_calls == []
    assert store.deleted_urls == []
    assert _folder_urn("2") in store.containers
    assert log_titles(source.report.infos) == {
        FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_TITLE
    }


@pytest.mark.parametrize(
    "default_sink_env, include_pipeline_config, expect_deleted",
    [
        pytest.param(None, True, True, id="default-rest-sink"),
        pytest.param("datahub-kafka", True, True, id="default-kafka-sink-with-graph"),
        pytest.param(None, False, False, id="missing-pipeline-config"),
    ],
)
def test_stale_parent_cleanup_default_sink_and_missing_pipeline_config(
    mock_api, monkeypatch, default_sink_env, include_pipeline_config, expect_deleted
):
    if default_sink_env is not None:
        monkeypatch.setenv("DATAHUB_INGESTION_DEFAULT_SINK", default_sink_env)
    else:
        monkeypatch.delenv("DATAHUB_INGESTION_DEFAULT_SINK", raising=False)

    store = _FakeGmsStore(resolved_server="http://gms.test")
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("1"))
    mock_api.get_folders.return_value = FolderListing(
        folders=[Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    ctx = PipelineContext(
        run_id="test",
        pipeline_name="grafana-test",
        graph=store.graph,
        pipeline_config=_pipeline_config() if include_pipeline_config else None,
    )
    source = GrafanaSource(_stateful_config(), ctx)
    list(source.get_workunits_internal())

    if expect_deleted:
        assert store.deleted_urls == [
            f"http://gms.test/openapi/v3/entity/container/{_folder_urn('2')}/container"
        ]
        assert not source.report.infos
    else:
        assert store.deleted_urls == []
        assert _folder_urn("2") in store.containers
        assert log_titles(source.report.infos) == {
            FOLDER_STALE_PARENT_CLEANUP_UNAVAILABLE_TITLE
        }


def test_stale_parent_cleanup_matches_rest_sink_with_trailing_slash_and_datahub_api(
    mock_api,
):
    store = _FakeGmsStore(resolved_server="http://gms.test")
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("1"))
    mock_api.get_folders.return_value = FolderListing(
        folders=[Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    ctx = _rest_sink_context(
        store,
        sink_server="http://gms.test/",
        datahub_api={"server": "http://gms.test"},
    )
    source = GrafanaSource(_stateful_config(), ctx)
    list(source.get_workunits_internal())

    assert store.deleted_urls == [
        f"http://gms.test/openapi/v3/entity/container/{_folder_urn('2')}/container"
    ]
    assert _folder_urn("2") not in store.containers
    assert not source.report.infos


def test_stale_parent_cleanup_uses_resolved_gms_server_for_from_env_sentinel(
    mock_api, monkeypatch
):
    monkeypatch.setenv("DATAHUB_GMS_URL", "http://env-gms.test")
    store = _FakeGmsStore(
        resolved_server="http://env-gms.test",
        config_server="__from_env__",
    )
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("1"))
    mock_api.get_folders.return_value = FolderListing(
        folders=[Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    ctx = _rest_sink_context(
        store,
        sink_server="__from_env__",
        datahub_api={"server": "__from_env__"},
    )
    source = GrafanaSource(_stateful_config(), ctx)
    list(source.get_workunits_internal())

    assert store.deleted_urls == [
        f"http://env-gms.test/openapi/v3/entity/container/{_folder_urn('2')}/container"
    ]
    assert _folder_urn("2") not in store.containers
    assert not source.report.warnings


def test_stale_parent_cleanup_chunks_batch_get_requests(mock_api, monkeypatch):
    monkeypatch.setattr(
        "datahub.ingestion.source.grafana.grafana_source.STALE_CONTAINER_BATCH_SIZE", 2
    )
    store = _FakeGmsStore()
    folders = [
        Folder.model_validate({"id": str(i), "uid": f"r{i}", "title": f"Root {i}"})
        for i in range(1, 6)
    ]
    store.containers[_folder_urn("3")] = ContainerClass(container=_folder_urn("99"))
    mock_api.get_folders.return_value = FolderListing(folders=folders)
    mock_api.get_dashboards.return_value = DashboardListing()

    source = GrafanaSource(_stateful_config(), _rest_sink_context(store))
    list(source.get_workunits_internal())

    assert [len(urns) for _, urns, _ in store.get_entities_calls] == [2, 2, 1]
    assert store.deleted_urls == [
        f"http://gms.test/openapi/v3/entity/container/{_folder_urn('3')}/container"
    ]


def test_stale_parent_cleanup_continues_after_batch_check_failure(
    mock_api, monkeypatch
):
    monkeypatch.setattr(
        "datahub.ingestion.source.grafana.grafana_source.STALE_CONTAINER_BATCH_SIZE", 1
    )
    store = _FakeGmsStore()
    store.containers[_folder_urn("1")] = ContainerClass(container=_folder_urn("99"))
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("99"))

    def flaky_get_entities(
        entity_name: str,
        urns: List[str],
        aspects: Optional[List[str]] = None,
    ) -> Dict[str, Dict[str, Tuple[ContainerClass, None]]]:
        if urns == [_folder_urn("1")]:
            raise requests.exceptions.ConnectionError("transient batch failure")
        return store._get_entities(entity_name, urns, aspects)

    store.graph.get_entities.side_effect = flaky_get_entities
    mock_api.get_folders.return_value = FolderListing(
        folders=[
            Folder.model_validate({"id": "1", "uid": "r1", "title": "Root 1"}),
            Folder.model_validate({"id": "2", "uid": "r2", "title": "Root 2"}),
        ]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    source = GrafanaSource(_stateful_config(), _rest_sink_context(store))
    list(source.get_workunits_internal())

    assert _folder_urn("1") in store.containers
    assert _folder_urn("2") not in store.containers
    assert source.report.stale_parent_containers_cleared == 1
    assert log_titles(source.report.warnings) == {FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE}
    assert not source.report.failures


def test_stale_parent_cleanup_continues_after_single_delete_failure(mock_api):
    store = _FakeGmsStore()
    store.containers[_folder_urn("1")] = ContainerClass(container=_folder_urn("99"))
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("99"))

    def flaky_delete(url: str, headers: Optional[Dict[str, str]] = None) -> MagicMock:
        if _folder_urn("1") in url:
            response = MagicMock()
            response.raise_for_status.side_effect = requests.exceptions.HTTPError(
                "403 Forbidden"
            )
            return response
        return store._handle_delete(url, headers=headers)

    store.graph.session.delete.side_effect = flaky_delete
    mock_api.get_folders.return_value = FolderListing(
        folders=[
            Folder.model_validate({"id": "1", "uid": "r1", "title": "Root 1"}),
            Folder.model_validate({"id": "2", "uid": "r2", "title": "Root 2"}),
        ]
    )
    mock_api.get_dashboards.return_value = DashboardListing()

    source = GrafanaSource(_stateful_config(), _rest_sink_context(store))
    list(source.get_workunits_internal())

    assert _folder_urn("1") in store.containers
    assert _folder_urn("2") not in store.containers
    assert source.report.stale_parent_containers_cleared == 1
    assert log_titles(source.report.warnings) == {FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE}
    assert not source.report.failures


@pytest.mark.parametrize(
    "fail_stage, exc",
    [
        pytest.param(
            "batch_get",
            requests.exceptions.ConnectionError("GMS unreachable"),
            id="batch-get-network-error",
        ),
        pytest.param(
            "batch_get",
            ValueError("unexpected non-JSON response"),
            id="batch-get-bad-json",
        ),
        pytest.param(
            "batch_get",
            KeyError("urn"),
            id="batch-get-unexpected-shape",
        ),
        pytest.param(
            "batch_get",
            AttributeError("'NoneType' object has no attribute 'get'"),
            id="batch-get-deserialization-error",
        ),
        pytest.param(
            "delete_request",
            requests.exceptions.ConnectionError("DELETE network error"),
            id="delete-network-error",
        ),
        pytest.param(
            "delete_status",
            requests.exceptions.HTTPError("403 Forbidden"),
            id="delete-http-error-status",
        ),
    ],
)
def test_stale_parent_cleanup_warns_without_failing_on_gms_error(
    mock_api, fail_stage, exc
):
    store = _FakeGmsStore()
    store.containers[_folder_urn("2")] = ContainerClass(container=_folder_urn("1"))
    if fail_stage == "batch_get":
        store.graph.get_entities.side_effect = exc
    elif fail_stage == "delete_request":
        store.graph.session.delete.side_effect = exc
    else:
        error_response = MagicMock()
        error_response.raise_for_status.side_effect = exc
        store.graph.session.delete.side_effect = lambda url, headers=None: (
            error_response
        )

    mock_api.get_folders.return_value = FolderListing(
        folders=[Folder.model_validate({"id": "2", "uid": "c2", "title": "Child"})]
    )
    mock_api.get_dashboards.return_value = DashboardListing(
        dashboards=[_make_dashboard(folder_id="2")]
    )
    source = GrafanaSource(_stateful_config(), _rest_sink_context(store))
    workunits = list(source.get_workunits_internal())

    assert _folder_urn("2") in _emitted_container_urns(workunits)
    assert _dashboard_container_urn("2") in _emitted_container_urns(workunits)
    assert _folder_urn("2") in store.containers
    assert source.report.stale_parent_containers_cleared == 0
    assert log_titles(source.report.warnings) == {FOLDER_STALE_PARENT_CLEAR_ERROR_TITLE}
    assert not source.report.failures
