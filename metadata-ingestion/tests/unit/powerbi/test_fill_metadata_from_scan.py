"""Unit tests for PowerBiAPI.fill_metadata_from_scan_result.

Covers the branches added to support cross-workspace scanning:
- Scan-side state/type filter populates the returned excluded_ids set.
- Scan results outside the request batch are skipped (debug log).
- fabric_artifacts is populated from the scan response (not the groups payload).
- Workspaces missing from the scan response surface a reporter warning.
- dataset_registry accumulates datasets across scan batches (the core
  invariant that enables cross-workspace reference resolution).
"""

from typing import Any, Dict, List, Optional, Set, cast
from unittest import mock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.source.powerbi.config import (
    Constant,
    PowerBiDashboardSourceConfig,
    PowerBiDashboardSourceReport,
)
from datahub.ingestion.source.powerbi.powerbi import PowerBiDashboardSource
from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    FIELD_TYPE_MAPPING,
    Column,
    PowerBIDataset,
    Table,
    Tile,
    Workspace,
    new_powerbi_dashboards,
    new_powerbi_dataset,
    new_powerbi_reports,
    new_powerbi_tiles,
    new_powerbi_user,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.powerbi_api import PowerBiAPI
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    auto_stale_entity_removal,
)
from datahub.metadata.schema_classes import SemanticModelPropertiesClass
from datahub.utilities.file_backed_collections import FileBackedDict
from tests.unit.powerbi.conftest import make_dataset, make_table, make_workspace


def _mock_msal_cca(*args, **kwargs):
    class MsalClient:
        def acquire_token_for_client(self, *args, **kwargs):
            return {"access_token": "dummy"}

    return MsalClient()


@pytest.fixture(autouse=True)
def _patch_msal():
    with mock.patch("msal.ConfidentialClientApplication", side_effect=_mock_msal_cca):
        yield


def _make_workspace(ws_id: str, name: str = "ws") -> Workspace:
    return Workspace(
        id=ws_id,
        name=name,
        type="Workspace",
        webUrl=f"https://app.powerbi.com/groups/{ws_id}",
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )


def _make_api(**config_overrides: Any) -> PowerBiAPI:
    config = PowerBiDashboardSourceConfig(
        tenant_id="tenant",
        client_id="client",
        client_secret="secret",
        **config_overrides,
    )
    reporter = PowerBiDashboardSourceReport()
    return PowerBiAPI(config=config, reporter=reporter)


def _scan_workspace_payload(
    ws_id: str,
    state: str = "Active",
    ws_type: str = "Workspace",
    name: str = "ws",
    fabric_lakehouses: bool = False,
    datasets: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        Constant.ID: ws_id,
        Constant.NAME: name,
        Constant.STATE: state,
        Constant.TYPE: ws_type,
        "datasets": datasets or [],
        "reports": [],
        "dashboards": [],
    }
    if fabric_lakehouses:
        payload["Lakehouse"] = [
            {
                Constant.ID: "lake-1",
                Constant.NAME: "MyLake",
                "extendedProperties": [],
            }
        ]
    return payload


def test_fill_metadata_returns_excluded_ids_for_scan_excluded_workspaces():
    """Workspaces excluded by the scan-side state/type check are returned in the
    excluded_ids set so callers can skip them in downstream phases."""
    api = _make_api()
    requested = [_make_workspace("WS-A"), _make_workspace("WS-B")]
    scan_response = {
        "workspaces": [
            _scan_workspace_payload("WS-A", state="Active", ws_type="Workspace"),
            _scan_workspace_payload("WS-B", state="Active", ws_type="PersonalGroup"),
        ]
    }
    with (
        mock.patch.object(api, "_get_scan_result", return_value=scan_response),
        mock.patch.object(api, "_get_workspace_datasets", return_value={}),
    ):
        excluded = api.fill_metadata_from_scan_result(workspaces=requested)

    assert excluded == {"WS-B"}, "PersonalGroup should be reported as excluded"
    ws_a, ws_b = requested
    assert ws_a.scan_result.get(Constant.ID) == "WS-A"
    assert ws_b.scan_result == {}, "Excluded workspace must not have scan_result set"


def test_fill_metadata_skips_unknown_workspace_ids_quietly(caplog):
    """Scan can surface workspace IDs outside the request batch (e.g. cross-
    workspace dependencies); these must be skipped with a debug log, not an
    error, and must not affect the return value."""
    api = _make_api()
    requested = [_make_workspace("WS-A")]
    scan_response = {
        "workspaces": [
            _scan_workspace_payload("WS-A"),
            _scan_workspace_payload("WS-EXTRA", name="bonus-from-scan"),
        ]
    }
    with (
        mock.patch.object(api, "_get_scan_result", return_value=scan_response),
        mock.patch.object(api, "_get_workspace_datasets", return_value={}),
        caplog.at_level("DEBUG", logger=PowerBiAPI.__module__),
    ):
        excluded = api.fill_metadata_from_scan_result(workspaces=requested)

    assert excluded == set(), "Bonus workspaces are NOT scan-excluded ones"
    assert any(
        "WS-EXTRA" in r.getMessage() and r.levelname == "DEBUG" for r in caplog.records
    ), "Unknown workspace id must be logged at DEBUG"


def test_fill_metadata_populates_fabric_artifacts_from_scan_response():
    """fabric_artifacts must be populated from the scan response (the groups
    payload has no Lakehouse / warehouses / SQLAnalyticsEndpoint keys)."""
    api = _make_api()
    requested = [_make_workspace("WS-A")]
    scan_response = {
        "workspaces": [
            _scan_workspace_payload("WS-A", fabric_lakehouses=True),
        ]
    }
    with (
        mock.patch.object(api, "_get_scan_result", return_value=scan_response),
        mock.patch.object(api, "_get_workspace_datasets", return_value={}),
    ):
        api.fill_metadata_from_scan_result(workspaces=requested)

    (ws_a,) = requested
    assert "lake-1" in ws_a.fabric_artifacts, (
        "Lakehouse from scan response must populate fabric_artifacts; "
        "without this DirectLake lineage is silently dropped"
    )
    assert ws_a.fabric_artifacts["lake-1"].artifact_type == "Lakehouse"


def test_fill_metadata_warns_per_workspace_when_scan_api_fails():
    """``_get_scan_result`` swallows HTTP errors (401/403/429/5xx) and returns
    None. Each requested workspace must surface an Incomplete Scan Metadata
    warning in the source report so the gap is discoverable; otherwise the
    failure is invisible outside raw logs."""
    api = _make_api()
    requested = [_make_workspace("WS-A"), _make_workspace("WS-B", name="Sales")]
    with mock.patch.object(api, "_get_scan_result", return_value=None):
        excluded = api.fill_metadata_from_scan_result(workspaces=requested)

    assert excluded == set(), (
        "No workspaces are excluded by a failed scan — they must still flow "
        "into Phase 2 with empty scan_result"
    )
    warnings_by_ctx = {
        ctx: w
        for w in api.reporter.warnings
        if w.title == "Incomplete Scan Metadata"
        for ctx in (w.context or [])
    }
    assert any("WS-A" in c for c in warnings_by_ctx), (
        f"WS-A must be flagged with Incomplete Scan Metadata; "
        f"got contexts={list(warnings_by_ctx)}"
    )
    assert any("WS-B" in c for c in warnings_by_ctx), (
        f"WS-B must be flagged with Incomplete Scan Metadata; "
        f"got contexts={list(warnings_by_ctx)}"
    )


def test_get_workspaces_does_not_set_fabric_artifacts_from_groups_payload():
    """Regression guard: fabric_artifacts must be left empty by get_workspaces
    because the groups payload has no Lakehouse keys; populating it here would
    overwrite scan-derived data with {} and silently drop DirectLake lineage."""
    api = _make_api()
    groups_payload: List[Dict[str, Any]] = [
        {
            Constant.ID: "WS-A",
            Constant.NAME: "ws-a",
            Constant.TYPE: "Workspace",
            Constant.STATE: "Active",
            "isReadOnly": False,
        }
    ]
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_groups", return_value=groups_payload):
        workspaces = api.get_workspaces()

    assert len(workspaces) == 1
    assert workspaces[0].fabric_artifacts == {}, (
        "fabric_artifacts must not be set from groups payload; it must come "
        "from fill_metadata_from_scan_result"
    )


def test_fill_metadata_warns_when_requested_workspace_missing_from_scan():
    """If the scan API silently omits a requested workspace (admin-API
    permission issue, transient failure, etc.), downstream metadata will be
    incomplete. The source report must surface a warning rather than ingesting
    with empty data silently."""
    api = _make_api()
    requested = [_make_workspace("WS-A"), _make_workspace("WS-B", name="Sales")]
    scan_response = {
        "workspaces": [
            _scan_workspace_payload("WS-A"),
            # WS-B is deliberately omitted to simulate a partial scan response.
        ]
    }
    with (
        mock.patch.object(api, "_get_scan_result", return_value=scan_response),
        mock.patch.object(api, "_get_workspace_datasets", return_value={}),
    ):
        excluded = api.fill_metadata_from_scan_result(workspaces=requested)

    assert excluded == set(), (
        "Omitted workspaces must NOT be added to excluded_ids — they should "
        "still flow into Phase 2 so downstream code can do what it can."
    )
    report = api.reporter
    warning_titles = [w.title for w in report.warnings]
    assert "Incomplete Scan Metadata" in warning_titles, (
        f"Expected 'Incomplete Scan Metadata' warning for omitted WS-B, "
        f"got warning titles={warning_titles}"
    )
    matching = [
        w
        for w in report.warnings
        if w.title == "Incomplete Scan Metadata"
        and any("WS-B" in c for c in (w.context or []))
    ]
    assert matching, "Warning must identify the omitted workspace (WS-B) in its context"


def test_fill_metadata_dataset_registry_accumulates_across_batches():
    """Core invariant enabling cross-workspace reference resolution: datasets
    from all batches must accumulate in dataset_registry so Phase 2 can look up
    datasets owned by other workspaces."""
    api = _make_api()

    batch1 = [_make_workspace("WS-A")]
    batch2 = [_make_workspace("WS-B")]

    scan1 = {
        "workspaces": [
            _scan_workspace_payload(
                "WS-A",
                datasets=[
                    {
                        Constant.ID: "ds-a1",
                        Constant.NAME: "a1",
                        "tables": [],
                    }
                ],
            )
        ]
    }
    scan2 = {
        "workspaces": [
            _scan_workspace_payload(
                "WS-B",
                datasets=[
                    {
                        Constant.ID: "ds-b1",
                        Constant.NAME: "b1",
                        "tables": [],
                    },
                    {
                        Constant.ID: "ds-b2",
                        Constant.NAME: "b2",
                        "tables": [],
                    },
                ],
            )
        ]
    }

    scan_results = [scan1, scan2]

    def _fake_scan_result(_ids):
        return scan_results.pop(0)

    def _fake_get_workspace_datasets(workspace: Workspace) -> Dict[str, Any]:
        return {ds[Constant.ID]: ds for ds in workspace.scan_result.get("datasets", [])}

    with (
        mock.patch.object(api, "_get_scan_result", side_effect=_fake_scan_result),
        mock.patch.object(
            api, "_get_workspace_datasets", side_effect=_fake_get_workspace_datasets
        ),
    ):
        api.fill_metadata_from_scan_result(workspaces=batch1)
        registry_after_batch1 = set(api.dataset_registry.keys())
        api.fill_metadata_from_scan_result(workspaces=batch2)
        registry_after_batch2 = set(api.dataset_registry.keys())

    assert registry_after_batch1 == {"ds-a1"}, (
        f"Batch 1 should add only WS-A's dataset; got {registry_after_batch1}"
    )
    assert registry_after_batch2 == {"ds-a1", "ds-b1", "ds-b2"}, (
        "Batch 2 must ACCUMULATE on top of batch 1, not replace — this is the "
        "invariant that lets Phase 2 resolve cross-workspace dataset refs; "
        f"got {registry_after_batch2}"
    )


def test_dataset_registry_survives_eviction_round_trip():
    """PowerBIDataset (nested avro Table/Column plus the circular Table.dataset
    back-reference) must survive the pickle->SQLite->unpickle cycle the OOM fix
    depends on. cache_max_size=1 forces eviction so the disk path is exercised."""
    registry: FileBackedDict[PowerBIDataset] = FileBackedDict(cache_max_size=1)
    try:
        for i in range(3):
            dataset = PowerBIDataset(
                id=f"ds-{i}",
                name=f"n{i}",
                description="",
                webUrl=None,
                workspace_id="w",
                workspace_name="wn",
                parameters={},
                tables=[],
                tags=[],
            )
            table = Table(
                name="t",
                full_name="n.t",
                columns=[
                    Column(
                        name="c",
                        dataType="Int64",
                        isHidden=False,
                        datahubDataType=FIELD_TYPE_MAPPING["Int64"],
                    )
                ],
                measures=[],
                dataset=dataset,  # circular ref back to the parent dataset
            )
            dataset.tables.append(table)
            registry[dataset.id] = dataset

        restored = registry["ds-0"]
        assert restored.id == "ds-0"
        columns = restored.tables[0].columns
        assert columns is not None
        assert columns[0].datahubDataType.__class__.__name__ == "NumberTypeClass"
        # The circular reference must survive as an identity, not a copy.
        assert restored.tables[0].dataset is restored
        assert set(registry.keys()) == {"ds-0", "ds-1", "ds-2"}
    finally:
        registry.close()


def test_workspace_survives_eviction_round_trip():
    """The workspaces dict is the dominant memory consumer; a Workspace carries
    the raw scan_result plus nested PowerBIDataset objects with circular
    Table.dataset refs. All of it must survive the pickle->SQLite->unpickle
    cycle. cache_max_size=1 forces eviction so the disk path is exercised."""
    with FileBackedDict[Workspace](cache_max_size=1) as workspaces:
        for i in range(3):
            ws = _make_workspace(f"WS-{i}", name=f"ws-{i}")
            ws.scan_result = {"id": f"WS-{i}", "datasets": [{"id": f"ds-{i}"}]}
            dataset = PowerBIDataset(
                id=f"ds-{i}",
                name=f"n{i}",
                description="",
                webUrl=None,
                workspace_id=f"WS-{i}",
                workspace_name=f"ws-{i}",
                parameters={},
                tables=[],
                tags=[],
            )
            table = Table(
                name="t",
                full_name="n.t",
                columns=[
                    Column(
                        name="c",
                        dataType="Int64",
                        isHidden=False,
                        datahubDataType=FIELD_TYPE_MAPPING["Int64"],
                    )
                ],
                measures=[],
                dataset=dataset,
            )
            dataset.tables.append(table)
            ws.datasets = {dataset.id: dataset}
            workspaces[ws.id] = ws

        restored = workspaces["WS-0"]
        assert restored.name == "ws-0"
        assert restored.scan_result == {"id": "WS-0", "datasets": [{"id": "ds-0"}]}
        ds = restored.datasets["ds-0"]
        # Circular ref preserved within the unpickled dataset graph.
        assert ds.tables[0].dataset is ds
        assert set(workspaces.keys()) == {"WS-0", "WS-1", "WS-2"}


def test_fill_metadata_handles_active_scan_entry_without_id():
    """Defensive: if the scan API returns an Active workspace entry missing
    the id field (malformed response), the loop must not raise KeyError —
    it should skip the entry and continue processing the rest."""
    api = _make_api()
    requested = [_make_workspace("WS-A")]
    scan_response = {
        "workspaces": [
            # Malformed entry: no id field.
            {
                Constant.NAME: "no-id",
                Constant.STATE: "Active",
                Constant.TYPE: "Workspace",
                "datasets": [],
                "reports": [],
                "dashboards": [],
            },
            _scan_workspace_payload("WS-A"),
        ]
    }
    with (
        mock.patch.object(api, "_get_scan_result", return_value=scan_response),
        mock.patch.object(api, "_get_workspace_datasets", return_value={}),
    ):
        # Must not raise; well-formed entry must still be processed.
        api.fill_metadata_from_scan_result(workspaces=requested)
    (ws_a,) = requested
    assert ws_a.scan_result.get(Constant.ID) == "WS-A", (
        "Well-formed entry must still populate scan_result after the "
        "malformed entry was skipped"
    )


def test_fill_regular_metadata_detail_with_empty_scan_result_does_not_crash():
    """Regression guard: workspaces missing from the scan response reach
    Phase 2 with scan_result={}. The endorsement and app helpers must
    tolerate this — if any of them ever get refactored to bracket-access
    a key on scan_result, this test will catch the regression."""
    api = _make_api()
    workspace = _make_workspace("WS-MISSING", name="missing-from-scan")
    workspace.scan_result = {}
    resolver = api._get_resolver()

    with (
        mock.patch.object(api, "get_reports", return_value={}),
        mock.patch.object(resolver, "get_dashboards", return_value=[]),
    ):
        # Must not raise on any of: _get_dashboard_endorsements,
        # _get_report_endorsements, or _populate_app_details with scan_result={}.
        api.fill_regular_metadata_detail(workspace=workspace)

    assert workspace.dashboard_endorsements == {}
    assert workspace.report_endorsements == {}
    assert workspace.app is None, (
        "App must remain unset when scan_result={} (no app data available)"
    )


def test_fill_regular_metadata_detail_with_empty_scan_and_endorsements_enabled():
    """Same regression guard as above but with extract_endorsements_to_tags=True
    so the endorsement helpers actually execute against scan_result={}.
    The default config has extract_endorsements_to_tags=False, which would
    otherwise short-circuit those code paths from the test."""
    api = _make_api(extract_endorsements_to_tags=True)
    workspace = _make_workspace("WS-MISSING", name="missing-from-scan")
    workspace.scan_result = {}
    resolver = api._get_resolver()

    with (
        mock.patch.object(api, "get_reports", return_value={}),
        mock.patch.object(resolver, "get_dashboards", return_value=[]),
    ):
        api.fill_regular_metadata_detail(workspace=workspace)

    assert workspace.dashboard_endorsements == {}, (
        "Endorsement helpers must tolerate scan_result={} and return empty"
    )
    assert workspace.report_endorsements == {}
    assert workspace.app is None


def _make_source(
    workspaces_to_return: List[Workspace],
    excluded_ids: Set[str],
    **config_overrides: Any,
) -> PowerBiDashboardSource:
    """Build a PowerBiDashboardSource with a fully-mocked PowerBiAPI so we can
    drive get_workunits_internal end-to-end without hitting the network."""
    config_overrides.setdefault("scan_batch_size", 10)
    config = PowerBiDashboardSourceConfig(
        tenant_id="tenant",
        client_id="client",
        client_secret="secret",
        **config_overrides,
    )
    ctx = PipelineContext(run_id="test-run")
    source = PowerBiDashboardSource(config=config, ctx=ctx)
    source.validate_dataset_type_mapping = mock.MagicMock()  # type: ignore[method-assign]
    source.get_allowed_workspaces = mock.MagicMock(  # type: ignore[method-assign]
        return_value=workspaces_to_return
    )
    source.powerbi_client.fill_metadata_from_scan_result = mock.MagicMock(  # type: ignore[method-assign]
        return_value=excluded_ids
    )
    source.powerbi_client.fill_regular_metadata_detail = mock.MagicMock()  # type: ignore[method-assign]
    source.get_workspace_workunit = mock.MagicMock(return_value=iter([]))  # type: ignore[method-assign]
    return source


def test_get_workunits_internal_skips_scan_excluded_workspaces_in_phase_2():
    """Scan-excluded workspaces must skip Phase 2 metadata fetch."""
    ws_a = _make_workspace("WS-A", name="kept")
    ws_b = _make_workspace("WS-B", name="excluded")
    ws_c = _make_workspace("WS-C", name="kept-too")
    source = _make_source(
        workspaces_to_return=[ws_a, ws_b, ws_c],
        excluded_ids={"WS-B"},
    )

    list(source.get_workunits_internal())

    fill_detail = cast(
        mock.MagicMock, source.powerbi_client.fill_regular_metadata_detail
    )
    processed = [call.kwargs["workspace"].id for call in fill_detail.call_args_list]
    assert processed == ["WS-A", "WS-C"], (
        f"Phase 2 must skip scan-excluded WS-B; got {processed}"
    )


def test_get_workunits_internal_processes_all_when_no_workspaces_excluded():
    """Baseline: when the scan excludes nothing, every allowed workspace must
    flow through Phase 2 unchanged."""
    workspaces = [
        _make_workspace("WS-A"),
        _make_workspace("WS-B"),
    ]
    source = _make_source(workspaces_to_return=workspaces, excluded_ids=set())

    list(source.get_workunits_internal())

    fill_detail = cast(
        mock.MagicMock, source.powerbi_client.fill_regular_metadata_detail
    )
    processed = [call.kwargs["workspace"].id for call in fill_detail.call_args_list]
    assert processed == ["WS-A", "WS-B"]


def test_semantic_mode_writes_a_shared_table_once_after_every_workspace():
    """Two workspaces whose same-named models map a table to one URN: the
    table's aspects are written once, from the model whose URN sorts first,
    after every workspace is mapped, whichever workspace is processed first."""
    ws_b = _make_workspace("WS-B", name="beta")
    ws_a = _make_workspace("WS-A", name="alpha")
    source = _make_source(
        workspaces_to_return=[ws_b, ws_a],
        excluded_ids=set(),
        emit_semantic_model_entities=True,
    )
    datasets: Dict[str, PowerBIDataset] = {}
    for ws in (ws_b, ws_a):
        dataset = make_dataset(f"ds-{ws.id}", workspace=ws)
        dataset.tables = [make_table(dataset=dataset)]
        datasets[ws.id] = dataset
    source.powerbi_client.dataset_registry.update({d.id: d for d in datasets.values()})
    source.get_workspace_workunit = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=lambda workspace: auto_workunit(
            mcp
            for mcp in source.mapper.to_datahub_dataset(
                datasets[workspace.id], workspace
            )
            if isinstance(mcp, MetadataChangeProposalWrapper)
        )
    )

    links = [
        wu.metadata.aspect.semanticModel
        for wu in source.get_workunits_internal()
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, SemanticModelPropertiesClass)
    ]

    assert links == ["urn:li:semanticModel:(urn:li:dataPlatform:powerbi,alpha,ds-WS-A)"]
    assert source.reporter.semantic_model_tables_skipped == 1


def test_get_workunits_internal_modified_since_branch_runs_per_workspace():
    """When modified_since is configured, each workspace must register a fresh
    job_id with the stale entity removal handler before yielding workunits.
    This exercises the modified_since branch of get_workunits_internal that
    wires per-workspace stateful ingestion checkpoints."""
    workspaces = [_make_workspace("WS-A"), _make_workspace("WS-B")]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        modified_since="2024-01-01T00:00:00",
    )
    source.stale_entity_removal_handler = mock.MagicMock()  # type: ignore[assignment]
    source.state_provider = mock.MagicMock()  # type: ignore[assignment]
    source._apply_workunit_processors = mock.MagicMock(return_value=iter([]))  # type: ignore[method-assign]

    list(source.get_workunits_internal())

    set_job_id = cast(mock.MagicMock, source.stale_entity_removal_handler.set_job_id)
    job_ids = [call.args[0] for call in set_job_id.call_args_list]
    assert job_ids == ["WS-A", "WS-B"], (
        f"set_job_id must be called once per workspace; got {job_ids}"
    )
    assert source._apply_workunit_processors.call_count == 2


def test_modified_since_phase_2_failure_skips_that_workspaces_stale_removal():
    """admin_scan reports a Phase 2 failure as a warning, which does not stop
    stale-entity removal. Only the workspace container and dataflows are
    emitted, so running removal for that workspace's checkpoint would
    soft-delete its reports, dashboards and models."""
    workspaces = [_make_workspace("WS-A"), _make_workspace("WS-B")]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        modified_since="2024-01-01T00:00:00",
    )
    source.powerbi_client.fill_regular_metadata_detail = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=lambda workspace: _raise_for(workspace, "WS-A")
    )
    source.stale_entity_removal_handler = mock.MagicMock()  # type: ignore[assignment]
    source.state_provider = mock.MagicMock()  # type: ignore[assignment]
    source._apply_workunit_processors = mock.MagicMock(return_value=iter([]))  # type: ignore[method-assign]

    list(source.get_workunits_internal())

    set_job_id = cast(mock.MagicMock, source.stale_entity_removal_handler.set_job_id)
    assert [call.args[0] for call in set_job_id.call_args_list] == ["WS-B"]
    applied = [
        any(
            getattr(processor, "func", None) is auto_stale_entity_removal
            for processor in call.args[0]
        )
        for call in source._apply_workunit_processors.call_args_list
    ]
    assert applied == [False, True]
    assert [w.title for w in source.reporter.warnings] == [
        "Failed to Fetch Workspace Metadata"
    ]


def _raise_for(workspace: Workspace, failing_id: str) -> None:
    if workspace.id == failing_id:
        raise RuntimeError("phase 2 failed")


def test_semantic_mode_modified_since_processes_shared_tables_too():
    """With modified_since the source processors run per workspace, so the
    shared semantic model tables written after the last workspace need them
    applied as well."""
    workspaces = [_make_workspace("WS-A"), _make_workspace("WS-B")]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        modified_since="2024-01-01T00:00:00",
        emit_semantic_model_entities=True,
    )
    source.stale_entity_removal_handler = mock.MagicMock()  # type: ignore[assignment]
    source.state_provider = mock.MagicMock()  # type: ignore[assignment]
    source._apply_workunit_processors = mock.MagicMock(return_value=iter([]))  # type: ignore[method-assign]

    list(source.get_workunits_internal())

    assert source._apply_workunit_processors.call_count == 3


def test_get_workunits_internal_batches_phase_1_by_scan_batch_size():
    """Phase 1 must call fill_metadata_from_scan_result once per
    scan_batch_size chunk; the union of returned excluded IDs must drive the
    Phase 2 skip logic across all batches."""
    workspaces = [_make_workspace(f"WS-{i}") for i in range(5)]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        scan_batch_size=2,
    )
    fill_scan = mock.MagicMock(side_effect=[{"WS-0"}, {"WS-3"}, set()])
    source.powerbi_client.fill_metadata_from_scan_result = fill_scan  # type: ignore[method-assign]

    list(source.get_workunits_internal())

    assert fill_scan.call_count == 3, (
        "scan_batch_size=2 over 5 workspaces must produce 3 batches"
    )
    fill_detail = cast(
        mock.MagicMock, source.powerbi_client.fill_regular_metadata_detail
    )
    processed = [call.kwargs["workspace"].id for call in fill_detail.call_args_list]
    assert processed == ["WS-1", "WS-2", "WS-4"], (
        f"Excluded IDs from any batch must be skipped in Phase 2; got {processed}"
    )


def test_get_workunits_internal_phase1_mutations_survive_eviction():
    """Phase 1 mutates each workspace's scan_result in place, and the write-back
    to the file-backed dict is what makes those mutations visible in Phase 2
    once an entry has been evicted and reloaded from disk. With 15 workspaces
    the cache (~10 entries) evicts the earliest ones, so this regresses if the
    write-back loop is dropped: Phase 2 would then read the stale pre-scan copy."""
    workspaces = [_make_workspace(f"WS-{i}") for i in range(15)]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        scan_batch_size=1,
    )

    def _mutate_scan(batch: List[Workspace]) -> Set[str]:
        for ws in batch:
            ws.scan_result = {"mutated": ws.id}
        return set()

    source.powerbi_client.fill_metadata_from_scan_result = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=_mutate_scan
    )

    observed: Dict[str, Any] = {}

    def _record(workspace: Workspace) -> None:
        observed[workspace.id] = workspace.scan_result

    source.powerbi_client.fill_regular_metadata_detail = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=_record
    )

    list(source.get_workunits_internal())

    assert observed == {f"WS-{i}": {"mutated": f"WS-{i}"} for i in range(15)}, (
        "Phase 1 scan_result mutations must survive eviction and be visible in Phase 2"
    )


def test_get_workspace_datasets_tolerates_empty_scan_result():
    """Defensive: if a workspace ever reaches _get_workspace_datasets with
    an empty scan_result (e.g. future refactor calls it for scan-omitted
    workspaces), the method must return an empty dict rather than KeyError
    on the warning log line."""
    api = _make_api()
    workspace = _make_workspace("WS-X", name="empty-scan")
    workspace.scan_result = {}
    result = api._get_workspace_datasets(workspace=workspace)
    assert result == {}, "Must return empty dict, not raise"


def test_fill_metadata_filters_workspace_with_non_active_state():
    """The scan-side filter has two independent OR-conditions: state != Active
    and type not in workspace_type_filter. The state branch (e.g. Deleted /
    Orphaned) must also land the workspace in excluded_ids so Phase 2 skips
    it."""
    api = _make_api()
    requested = [_make_workspace("WS-A"), _make_workspace("WS-DEL")]
    scan_response = {
        "workspaces": [
            _scan_workspace_payload("WS-A", state="Active", ws_type="Workspace"),
            _scan_workspace_payload("WS-DEL", state="Deleted", ws_type="Workspace"),
        ]
    }
    with (
        mock.patch.object(api, "_get_scan_result", return_value=scan_response),
        mock.patch.object(api, "_get_workspace_datasets", return_value={}),
    ):
        excluded = api.fill_metadata_from_scan_result(workspaces=requested)

    assert excluded == {"WS-DEL"}, (
        "Non-Active state must be excluded just like wrong-type"
    )
    ws_active, ws_deleted = requested
    assert ws_active.scan_result.get(Constant.ID) == "WS-A"
    assert ws_deleted.scan_result == {}, (
        "Filtered (Deleted) workspace must not have scan_result populated"
    )


def test_fill_metadata_handles_workspaces_none_in_scan_response():
    """Defensive: if the admin scan returns a payload where ``workspaces`` is
    explicitly None (vs. missing or an empty list), the ``or []`` guard must
    prevent a TypeError on iteration. All requested workspaces then surface
    as missing-from-scan via the Incomplete Scan Metadata warning."""
    api = _make_api()
    requested = [_make_workspace("WS-A"), _make_workspace("WS-B")]
    scan_response: Dict[str, Any] = {"workspaces": None}
    with mock.patch.object(api, "_get_scan_result", return_value=scan_response):
        excluded = api.fill_metadata_from_scan_result(workspaces=requested)

    assert excluded == set(), "Nothing was excluded (no workspaces in payload)"
    warned_titles = {w.title for w in api.reporter.warnings}
    assert "Incomplete Scan Metadata" in warned_titles, (
        "Both requested workspaces must be reported as missing from scan; "
        f"got warnings: {warned_titles}"
    )


def test_get_workunits_internal_phase1_failure_is_a_failure_in_workspace_mode():
    """In workspace_apis mode the per-workspace endpoints are the only source
    of datasets, so a Phase 1 batch failure must be a report failure: a green
    run would let stale-entity removal soft-delete the workspace's tables."""
    workspaces = [_make_workspace("WS-0"), _make_workspace("WS-1")]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        scan_batch_size=1,
        metadata_api_mode="workspace_apis",
    )
    source.powerbi_client.fill_metadata_from_definitions = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=[set(), ValueError("connection reset")]
    )

    list(source.get_workunits_internal())

    fill_detail = cast(
        mock.MagicMock, source.powerbi_client.fill_regular_metadata_detail
    )
    processed = [call.kwargs["workspace"].id for call in fill_detail.call_args_list]
    assert processed == ["WS-0", "WS-1"]
    failed_contexts = [
        ctx
        for f in source.reporter.failures
        if f.title == "Incomplete Scan Metadata"
        for ctx in f.context
    ]
    assert any("WS-1" in c for c in failed_contexts), failed_contexts
    assert not any("WS-0" in c for c in failed_contexts), failed_contexts
    assert not any(
        w.title == "Incomplete Scan Metadata" for w in source.reporter.warnings
    )


@pytest.mark.parametrize(
    "metadata_api_mode,expect_failure",
    [
        pytest.param("workspace_apis", True, id="workspace_apis_fails"),
        pytest.param("admin_scan", False, id="admin_scan_warns"),
    ],
)
def test_get_workunits_internal_phase2_failure_severity_follows_mode(
    metadata_api_mode: str, expect_failure: bool
) -> None:
    """A workspace skipped in Phase 2 is a failure in workspace_apis mode,
    where a green run would let stale-entity removal soft-delete its
    entities, and keeps the long-standing warning in admin_scan mode. The
    other workspace is still processed in both modes."""
    workspaces = [_make_workspace("WS-0"), _make_workspace("WS-1")]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        metadata_api_mode=metadata_api_mode,
    )
    if metadata_api_mode == "workspace_apis":
        source.powerbi_client.fill_metadata_from_definitions = mock.MagicMock(  # type: ignore[method-assign]
            return_value=set()
        )
        source.powerbi_client.report_if_no_definitions_fetched = mock.MagicMock()  # type: ignore[method-assign]
    fill_detail = cast(
        mock.MagicMock, source.powerbi_client.fill_regular_metadata_detail
    )
    fill_detail.side_effect = [ValueError("connection reset"), None]

    list(source.get_workunits_internal())

    processed = [call.kwargs["workspace"].id for call in fill_detail.call_args_list]
    assert processed == ["WS-0", "WS-1"]
    title = "Failed to Fetch Workspace Metadata"
    failed = [f for f in source.reporter.failures if f.title == title]
    warned = [w for w in source.reporter.warnings if w.title == title]
    reported = failed if expect_failure else warned
    other = warned if expect_failure else failed
    assert len(reported) == 1 and any("WS-0" in c for c in reported[0].context)
    assert other == []


def test_get_workunits_internal_phase1_batch_failure_isolates_other_batches(caplog):
    """A scan-timeout (or any exception) in one Phase 1 batch must NOT abort
    the whole ingestion. Other batches must still be scanned, all workspaces
    must reach Phase 2, and the affected workspaces must be flagged in the
    source report so the gap is discoverable."""
    workspaces = [
        _make_workspace("WS-0"),
        _make_workspace("WS-1"),
        _make_workspace("WS-2"),
        _make_workspace("WS-3"),
    ]
    source = _make_source(
        workspaces_to_return=workspaces,
        excluded_ids=set(),
        scan_batch_size=2,
    )
    # Batch 1 (WS-0, WS-1) succeeds; batch 2 (WS-2, WS-3) raises.
    source.powerbi_client.fill_metadata_from_scan_result = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=[
            set(),
            ValueError("scan timeout"),
        ]
    )

    with caplog.at_level("WARNING"):
        list(source.get_workunits_internal())

    fill_detail = cast(
        mock.MagicMock, source.powerbi_client.fill_regular_metadata_detail
    )
    processed = [call.kwargs["workspace"].id for call in fill_detail.call_args_list]
    assert processed == ["WS-0", "WS-1", "WS-2", "WS-3"], (
        "All workspaces must reach Phase 2 even when a Phase 1 batch fails; "
        f"got {processed}"
    )

    # context is a LossyList[str] (one entry per workspace in the failed batch);
    # flatten across all "Incomplete Scan Metadata" warnings.
    warned_contexts = [
        ctx
        for w in source.reporter.warnings
        if w.title == "Incomplete Scan Metadata"
        for ctx in w.context
    ]
    assert any("WS-2" in c for c in warned_contexts), (
        f"WS-2 (in failed batch) must be flagged with Incomplete Scan Metadata; got {warned_contexts}"
    )
    assert any("WS-3" in c for c in warned_contexts), (
        f"WS-3 (in failed batch) must be flagged with Incomplete Scan Metadata; got {warned_contexts}"
    )
    assert not any("WS-0" in c for c in warned_contexts), (
        f"WS-0 (in successful batch) must NOT be flagged; got {warned_contexts}"
    )

    # Regression guard: the Phase 1 except block must not emit a separate
    # batch-level logger.warning on top of the per-workspace reporter.warning.
    # reporter.warning(exc=...) already records the traceback once per
    # workspace; an additional standalone logger.warning would produce N+1
    # overlapping log entries for a single failure.
    batch_level_lines = [
        r
        for r in caplog.records
        if r.name.startswith("datahub.ingestion.source.powerbi")
        and "Phase 1 scan batch failed" in r.getMessage()
        and not any(f"WS-{i}" in r.getMessage() for i in range(4))
    ]
    assert batch_level_lines == [], (
        "Phase 1 must not double-log: only per-workspace reporter.warning "
        f"entries are expected; got extra batch-level lines: "
        f"{[r.getMessage() for r in batch_level_lines]}"
    )


# ---------------------------------------------------------------------------
# Workspace.webUrl construction
# ---------------------------------------------------------------------------


def _mock_groups_response(api: PowerBiAPI, groups: List[Dict[str, Any]]) -> Any:
    """Patch the resolver get_groups() call used by PowerBiAPI.get_workspaces."""
    return mock.patch.object(api._get_resolver(), "get_groups", return_value=groups)


def test_get_workspaces_builds_commercial_workspace_url():
    """COMMERCIAL environment surfaces app.powerbi.com URLs by id."""
    api = _make_api()  # COMMERCIAL is the default
    groups = [
        {Constant.ID: "WS-1", Constant.NAME: "ws-one", Constant.TYPE: "Workspace"}
    ]
    with _mock_groups_response(api, groups):
        workspaces = api.get_workspaces()

    assert len(workspaces) == 1
    assert workspaces[0].webUrl == "https://app.powerbi.com/groups/WS-1"


def test_get_workspaces_builds_government_workspace_url():
    """GOVERNMENT environment must use the GCC base URL, not the commercial one."""
    api = _make_api(environment="GOVERNMENT")
    groups = [
        {Constant.ID: "WS-2", Constant.NAME: "ws-two", Constant.TYPE: "Workspace"}
    ]
    with _mock_groups_response(api, groups):
        workspaces = api.get_workspaces()

    assert workspaces[0].webUrl == "https://app.powerbigov.us/groups/WS-2"


def test_get_workspaces_omits_url_for_personal_workspace():
    """PersonalGroup workspaces are not addressable by id in the PowerBI UI;
    surface webUrl=None instead of a dead /groups/{guid} link."""
    api = _make_api()
    groups = [
        {Constant.ID: "WS-A", Constant.NAME: "shared", Constant.TYPE: "Workspace"},
        {Constant.ID: "PG-1", Constant.NAME: "mine", Constant.TYPE: "PersonalGroup"},
        {Constant.ID: "P-1", Constant.NAME: "legacy", Constant.TYPE: "Personal"},
    ]
    with _mock_groups_response(api, groups):
        workspaces = api.get_workspaces()

    by_id = {w.id: w for w in workspaces}
    assert by_id["WS-A"].webUrl == "https://app.powerbi.com/groups/WS-A"
    assert by_id["PG-1"].webUrl is None, (
        "PersonalGroup workspaces are not directly addressable; URL must be None"
    )
    assert by_id["P-1"].webUrl is None, (
        "Legacy Personal workspaces are not directly addressable; URL must be None"
    )


def test_new_powerbi_dataset_uses_raw_web_url_when_present():
    """Regular API responses include `webUrl` directly; we just append /details."""
    workspace = _make_workspace("WS-1")
    raw_instance = {
        "id": "DS-1",
        "name": "ds",
        "webUrl": "https://app.powerbi.com/groups/WS-1/datasets/DS-1",
    }

    dataset = new_powerbi_dataset(workspace, raw_instance)

    assert dataset.webUrl == "https://app.powerbi.com/groups/WS-1/datasets/DS-1/details"


def test_new_powerbi_dataset_imputes_web_url_from_workspace_when_missing():
    """Scan-result payloads omit `webUrl`; impute it from the parent workspace
    so dataset entities still link back to the PowerBI UI."""
    workspace = _make_workspace("WS-2")  # webUrl=https://app.powerbi.com/groups/WS-2
    raw_instance = {"id": "DS-2", "name": "ds"}  # no webUrl

    dataset = new_powerbi_dataset(workspace, raw_instance)

    assert dataset.webUrl == "https://app.powerbi.com/groups/WS-2/datasets/DS-2/details"


def test_new_powerbi_dataset_returns_none_when_workspace_url_missing():
    """Personal/legacy workspaces have webUrl=None; with no raw webUrl either
    we must surface None rather than a string like 'None/details'."""
    workspace = Workspace(
        id="PG-1",
        name="mine",
        type="PersonalGroup",
        webUrl=None,  # personal workspaces aren't UI-addressable
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )
    raw_instance = {"id": "DS-3", "name": "ds"}

    dataset = new_powerbi_dataset(workspace, raw_instance)

    assert dataset.webUrl is None


def test_new_powerbi_dataset_default_for_missing_fields_matches_dataclass_contract():
    """Pin the asymmetric default policy in ``new_powerbi_dataset``:

    - ``description`` is a required ``str`` on ``PowerBIDataset``, so a
      missing field must default to ``""`` (not ``None``, which would
      silently violate the type contract).
    - ``configuredBy`` and ``name`` are ``Optional[str]``, so missing must
      surface as ``None`` -- the owner-emit branch in
      ``powerbi.py`` short-circuits on ``if dataset.configuredBy:``.

    Catches regressions where someone collapses these to a uniform
    ``dict.get`` default pattern and breaks the contract.
    """
    workspace = _make_workspace("WS-4")

    populated = new_powerbi_dataset(
        workspace,
        {
            "id": "DS-4a",
            "name": "ds",
            "description": "library dataset",
            "configuredBy": "user@example.com",
        },
    )
    assert populated.description == "library dataset"
    assert populated.configuredBy == "user@example.com"
    assert populated.name == "ds"

    missing = new_powerbi_dataset(workspace, {"id": "DS-4b"})
    assert missing.description == "", (
        "missing description must default to empty string to satisfy "
        "PowerBIDataset.description: str (not Optional[str])"
    )
    assert missing.configuredBy is None, (
        "missing configuredBy must surface as None so the owner-emit "
        "branch in powerbi.py can short-circuit on `if dataset.configuredBy:`"
    )
    assert missing.name is None, (
        "missing name must surface as None to match PowerBIDataset.name: Optional[str]"
    )

    explicit_null = new_powerbi_dataset(
        workspace, {"id": "DS-4c", "name": "ds", "description": None}
    )
    assert explicit_null.description == "", (
        "explicit description=null must coerce to empty string; dict.get "
        "with a default does not apply when the key is present with None"
    )


def test_new_powerbi_dataset_extracts_dependent_artifact_id_from_relations():
    """``new_powerbi_dataset`` is the sole site that parses scan-result
    relations into ``dependent_on_artifact_id``. Pin the contract: first
    matching relation wins, missing relations leave the field None,
    relations without dependentOnArtifactId are skipped.
    """
    workspace = _make_workspace("WS-DL")

    no_relations = new_powerbi_dataset(workspace, {"id": "DS-DL-a", "name": "n"})
    assert no_relations.dependent_on_artifact_id is None

    empty_relations = new_powerbi_dataset(
        workspace, {"id": "DS-DL-b", "name": "n", Constant.RELATIONS: []}
    )
    assert empty_relations.dependent_on_artifact_id is None

    with_match = new_powerbi_dataset(
        workspace,
        {
            "id": "DS-DL-c",
            "name": "n",
            Constant.RELATIONS: [
                {"name": "noise"},  # no dependentOnArtifactId; skipped
                {Constant.DEPENDENT_ON_ARTIFACT_ID: "ART-1"},
                {Constant.DEPENDENT_ON_ARTIFACT_ID: "ART-2"},  # later match ignored
            ],
        },
    )
    assert with_match.dependent_on_artifact_id == "ART-1"


def test_regular_resolver_get_dataset_parameters_hits_parameters_endpoint():
    api = _make_api()  # admin_apis_only defaults to False -> RegularAPIResolver
    resolver = api._get_resolver()

    fake_response = mock.MagicMock()
    fake_response.json.return_value = {
        "value": [
            {"name": "Server", "currentValue": "host.example.com"},
            {"name": "Database", "currentValue": "library"},
        ]
    }
    fake_response.raise_for_status.return_value = None

    with mock.patch.object(
        resolver._request_session, "get", return_value=fake_response
    ) as mocked_get:
        params = resolver.get_dataset_parameters(workspace_id="WS-1", dataset_id="DS-1")

    assert params == {"Server": "host.example.com", "Database": "library"}
    called_url = mocked_get.call_args[0][0]
    assert called_url.endswith("/groups/WS-1/datasets/DS-1/parameters"), (
        f"expected /parameters endpoint, got: {called_url}"
    )


def test_regular_resolver_get_dataset_parameters_handles_empty_response():
    """Datasets with no parameters return an empty list under `value`."""
    api = _make_api()
    resolver = api._get_resolver()

    fake_response = mock.MagicMock()
    fake_response.json.return_value = {}  # no `value` key at all
    fake_response.raise_for_status.return_value = None

    with mock.patch.object(
        resolver._request_session, "get", return_value=fake_response
    ):
        params = resolver.get_dataset_parameters(workspace_id="WS-1", dataset_id="DS-1")

    assert params == {}


def test_get_workspace_datasets_builds_from_scan_result_without_extra_http():
    api = _make_api()
    workspace = _make_workspace("WS-5", name="ws-five")
    workspace.scan_result = {
        Constant.ID: "WS-5",
        Constant.NAME: "ws-five",
        "datasets": [
            {
                "id": "DS-5",
                "name": "scan-only-dataset",
                "description": "from scan",
                "configuredBy": "owner@example.com",
                "tables": [],
            }
        ],
    }

    # No HTTP for parameters either (kept isolated; the parameters fetch is
    # already wrapped in try/except in _get_workspace_datasets).
    with mock.patch.object(
        api._get_resolver(), "get_dataset_parameters", return_value={}
    ) as mocked_params:
        dataset_map = api._get_workspace_datasets(workspace)

    assert set(dataset_map.keys()) == {"DS-5"}
    dataset = dataset_map["DS-5"]
    assert dataset.name == "scan-only-dataset"
    assert dataset.description == "from scan"
    assert dataset.configuredBy == "owner@example.com"
    # webUrl is imputed from workspace.webUrl since scan results omit it
    assert dataset.webUrl == "https://app.powerbi.com/groups/WS-5/datasets/DS-5/details"
    mocked_params.assert_called_once_with(workspace_id="WS-5", dataset_id="DS-5")


# ---------------------------------------------------------------------------
# new_powerbi_reports factory
# ---------------------------------------------------------------------------


def _raw_report(
    report_id: str,
    name: str = "rpt",
    report_type: str = "PowerBIReport",
    **extra: Any,
) -> Dict[str, Any]:
    return {
        Constant.ID: report_id,
        Constant.NAME: name,
        Constant.REPORT_TYPE: report_type,
        **extra,
    }


def test_new_powerbi_reports_skips_app_duplicate_entries():
    """App-published reports come back twice; only the original (no appId) must reach the result."""
    workspace = _make_workspace("WS-R1")
    raw_instances = [
        _raw_report("R-1"),
        {**_raw_report("R-1"), Constant.APP_ID: "APP-1"},
    ]

    reports = new_powerbi_reports(workspace, raw_instances)

    assert len(reports) == 1
    assert reports[0].id == "R-1"


def test_new_powerbi_reports_skips_entries_with_missing_required_fields():
    """Entries missing id/name/reportType are skipped, not fatal to the workspace."""
    workspace = _make_workspace("WS-R2")
    raw_instances = [
        _raw_report("R-valid"),
        {Constant.NAME: "no-id", Constant.REPORT_TYPE: "PowerBIReport"},
        {Constant.ID: "no-name", Constant.REPORT_TYPE: "PowerBIReport"},
        {Constant.ID: "no-type", Constant.NAME: "no-type"},
    ]

    reports = new_powerbi_reports(workspace, raw_instances)

    assert len(reports) == 1
    assert reports[0].id == "R-valid"


def test_new_powerbi_reports_skips_unknown_report_type():
    """Unknown reportType is skipped, not raised (forward-compat with new PowerBI types)."""
    workspace = _make_workspace("WS-R3")
    raw_instances = [
        _raw_report("R-known"),
        _raw_report("R-future", report_type="MobileReport"),
    ]

    reports = new_powerbi_reports(workspace, raw_instances)

    assert len(reports) == 1
    assert reports[0].id == "R-known"


def test_new_powerbi_reports_uses_rdlreports_url_for_paginated_report():
    """PaginatedReport must use /rdlreports/{id}; other report types use /reports/{id}."""
    workspace = _make_workspace("WS-R4")
    raw_instances = [
        _raw_report("R-pag", report_type="PaginatedReport"),
        _raw_report("R-reg", report_type="PowerBIReport"),
    ]

    reports = new_powerbi_reports(workspace, raw_instances)
    by_id = {r.id: r for r in reports}

    assert (
        by_id["R-pag"].webUrl == "https://app.powerbi.com/groups/WS-R4/rdlreports/R-pag"
    )
    assert by_id["R-reg"].webUrl == "https://app.powerbi.com/groups/WS-R4/reports/R-reg"


def test_new_powerbi_reports_description_null_coerces_to_empty_string():
    """description=null and missing description must both coerce to '' (Report.description: str)."""
    workspace = _make_workspace("WS-R5")
    raw_instances = [
        {**_raw_report("R-null-desc"), Constant.DESCRIPTION: None},
        _raw_report("R-miss-desc"),
    ]

    reports = new_powerbi_reports(workspace, raw_instances)
    by_id = {r.id: r for r in reports}

    assert by_id["R-null-desc"].description == "", (
        "explicit description=null must coerce to '' to satisfy Report.description: str"
    )
    assert by_id["R-miss-desc"].description == ""


# ---------------------------------------------------------------------------
# new_powerbi_user factory
# ---------------------------------------------------------------------------


def test_new_powerbi_user_returns_none_for_missing_required_fields():
    """Missing required fields yields None; a single bad user must not abort the report."""
    valid: Dict[str, Any] = {
        Constant.IDENTIFIER: "U-1",
        Constant.DISPLAY_NAME: "Alice",
        Constant.GRAPH_ID: "G-1",
        Constant.PRINCIPAL_TYPE: "User",
    }

    assert new_powerbi_user(valid) is not None

    for required_key in (
        Constant.IDENTIFIER,
        Constant.DISPLAY_NAME,
        Constant.GRAPH_ID,
        Constant.PRINCIPAL_TYPE,
    ):
        assert new_powerbi_user({**valid, required_key: None}) is None, (
            f"missing {required_key!r} must return None"
        )
        assert (
            new_powerbi_user({k: v for k, v in valid.items() if k != required_key})
            is None
        ), f"absent {required_key!r} must return None"


def test_new_powerbi_user_accepts_app_principal_without_email():
    """Service principals (principalType=App) have no emailAddress; the factory must yield User(emailAddress=None)."""
    raw_app = {
        Constant.IDENTIFIER: "SP-1",
        Constant.DISPLAY_NAME: "MyServicePrincipal",
        Constant.GRAPH_ID: "G-SP-1",
        Constant.PRINCIPAL_TYPE: "App",
    }

    user = new_powerbi_user(raw_app)

    assert user is not None
    assert user.principalType == "App"
    assert user.emailAddress is None


def test_new_powerbi_reports_weburl_none_when_workspace_url_missing():
    """Personal/legacy workspace + no raw webUrl: report.webUrl is None, not 'None/reports/...'."""
    workspace = Workspace(
        id="PG-1",
        name="personal",
        type="PersonalGroup",
        webUrl=None,
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )
    raw_instances = [_raw_report("R-1")]

    reports = new_powerbi_reports(workspace, raw_instances)

    assert reports[0].webUrl is None


def test_new_powerbi_reports_uses_raw_weburl_from_scan_entry():
    """Explicit webUrl in the scan entry passes through verbatim; no imputation, no /details suffix."""
    workspace = _make_workspace("WS-R7")
    raw_instances = [
        _raw_report(
            "R-direct",
            **{
                Constant.WEB_URL: "https://app.powerbi.com/groups/WS-R7/reports/R-direct"
            },
        )
    ]

    reports = new_powerbi_reports(workspace, raw_instances)

    assert reports[0].webUrl == "https://app.powerbi.com/groups/WS-R7/reports/R-direct"


def test_new_powerbi_reports_embed_url_optional():
    """Report.embedUrl is Optional[str]: scan entry value passes through; absent → None."""
    workspace = _make_workspace("WS-R8")
    raw_instances = [
        _raw_report(
            "R-with-embed",
            **{
                Constant.EMBED_URL: "https://app.powerbi.com/reportEmbed?reportId=R-with-embed"
            },
        ),
        _raw_report("R-no-embed"),
    ]

    by_id = {r.id: r for r in new_powerbi_reports(workspace, raw_instances)}

    assert (
        by_id["R-with-embed"].embedUrl
        == "https://app.powerbi.com/reportEmbed?reportId=R-with-embed"
    )
    assert by_id["R-no-embed"].embedUrl is None


def test_new_powerbi_reports_populates_users():
    """Users from the scan result are always populated by new_powerbi_reports."""
    workspace = _make_workspace("WS-R6")
    raw_user: Dict[str, Any] = {
        Constant.IDENTIFIER: "U-1",
        Constant.DISPLAY_NAME: "Alice",
        Constant.GRAPH_ID: "G-1",
        Constant.PRINCIPAL_TYPE: "User",
    }
    raw = {**_raw_report("R-1"), Constant.USERS: [raw_user]}

    reports = new_powerbi_reports(workspace, [raw])
    assert len(reports[0].users) == 1


# ---------------------------------------------------------------------------
# PowerBiAPI.get_reports
# ---------------------------------------------------------------------------


def _make_workspace_with_scan_reports(
    ws_id: str = "WS-RPT",
    raw_reports: Optional[List[Dict[str, Any]]] = None,
    report_endorsements: Optional[Dict[str, List[str]]] = None,
) -> Workspace:
    workspace = _make_workspace(ws_id)
    workspace.scan_result = {Constant.REPORTS: raw_reports or []}
    if report_endorsements is not None:
        workspace.report_endorsements = report_endorsements
    return workspace


def _make_dataset(dataset_id: str, name: str = "ds") -> PowerBIDataset:
    return PowerBIDataset(
        id=dataset_id,
        name=name,
        description="",
        webUrl=None,
        workspace_id="WS-RPT",
        workspace_name="ws",
        parameters={},
        tables=[],
        tags=[],
    )


def test_get_reports_from_scan_result_skips_resolver_get_reports():
    """A populated scan_result builds reports in-memory; the resolver's reports/users endpoints are not called."""
    api = _make_api()
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            }
        ],
    )
    resolver = api._get_resolver()
    with (
        mock.patch.object(resolver, "get_reports") as get_reports_mock,
        mock.patch.object(api, "get_report_users") as get_users_mock,
        mock.patch.object(resolver, "get_pages_by_report", return_value=[]),
    ):
        reports = api.get_reports(workspace)

    assert set(reports) == {"R-1"}
    get_reports_mock.assert_not_called()
    get_users_mock.assert_not_called()


def test_get_reports_pages_fetch_failure_warns_and_keeps_report():
    """Pages-fetch failure emits 'Report Pages Not Fetched' warning; the report stays with pages=[]."""
    api = _make_api()
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            }
        ],
    )
    resolver = api._get_resolver()
    with mock.patch.object(
        resolver, "get_pages_by_report", side_effect=RuntimeError("boom")
    ):
        reports = api.get_reports(workspace)

    assert reports["R-1"].pages == []
    warnings = list(api.reporter.warnings)
    assert any(w.title == "Report Pages Not Fetched" for w in warnings)


@pytest.mark.parametrize(
    "report_type, expected_failures",
    [
        ("PowerBIReport", ["Report Visuals Not Emitted"]),
        # Paginated reports have no visual charts to lose.
        ("PaginatedReport", []),
    ],
)
def test_pages_fetch_failure_fails_the_run_when_visual_charts_are_on(
    report_type: str, expected_failures: List[str]
) -> None:
    """Without pages no visual chart is built; under admin_scan the page
    failure alone is a warning, so the lost visual charts must be a failure
    or stale-entity removal would soft-delete them. The fetch is strict so an
    HTTP error raises instead of passing as a report without pages."""
    api = _make_api(
        enrich_from_item_definitions=True,
        extract_report_field_usage=True,
        extract_report_visuals=True,
    )
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: report_type,
            }
        ],
    )
    resolver = api._get_resolver()
    with mock.patch.object(
        resolver, "get_pages_by_report", side_effect=RuntimeError("boom")
    ) as get_pages:
        api.get_reports(workspace)

    assert [f.title for f in api.reporter.failures] == expected_failures
    assert get_pages.call_args.kwargs["strict"] is (report_type == "PowerBIReport")


def test_get_reports_resolves_dataset_via_registry():
    """dataset_id present in registry: report.dataset is wired, no 'Missing Lineage' info."""
    api = _make_api()
    dataset = _make_dataset("DS-1")
    api.dataset_registry["ds-1"] = dataset
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
                Constant.DATASET_ID: "DS-1",
            }
        ],
    )
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_pages_by_report", return_value=[]):
        reports = api.get_reports(workspace)

    assert reports["R-1"].dataset is dataset
    infos = list(api.reporter.infos)
    assert not any(i.title == "Missing Lineage For Report" for i in infos)


def test_get_reports_missing_dataset_in_registry_emits_info():
    """dataset_id set but absent from registry emits 'Missing Lineage For Report' info."""
    api = _make_api()
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
                Constant.DATASET_ID: "DS-MISSING",
            }
        ],
    )
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_pages_by_report", return_value=[]):
        reports = api.get_reports(workspace)

    assert reports["R-1"].dataset is None
    infos = list(api.reporter.infos)
    assert any(i.title == "Missing Lineage For Report" for i in infos)


def test_get_reports_falls_back_to_resolver_when_no_scan_result():
    """Empty scan_result + extract_ownership=True must populate users via get_report_users and emit a 'Report Scan Fallback Active' info entry."""
    api = _make_api(extract_ownership=True)
    workspace = _make_workspace("WS-NO-SCAN")  # scan_result={} by default

    resolver_report = new_powerbi_reports(
        workspace,
        [
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            }
        ],
    )
    resolver = api._get_resolver()
    with (
        mock.patch.object(resolver, "get_reports", return_value=resolver_report),
        mock.patch.object(api, "get_report_users", return_value=[]) as users_mock,
        mock.patch.object(resolver, "get_pages_by_report", return_value=[]),
    ):
        reports = api.get_reports(workspace)

    assert set(reports) == {"R-1"}
    users_mock.assert_called_once_with("WS-NO-SCAN", "R-1")
    assert any(i.title == "Report Scan Fallback Active" for i in api.reporter.infos)


def test_get_reports_pages_fetch_failure_on_fallback_warns_and_keeps_report():
    """Pages-fetch failure on the fallback path must emit a 'Report Pages Not Fetched' warning and leave the report in the result with pages=[]."""
    api = _make_api(extract_ownership=True)
    workspace = _make_workspace("WS-NO-SCAN")

    resolver_report = new_powerbi_reports(
        workspace,
        [
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            }
        ],
    )
    resolver = api._get_resolver()
    with (
        mock.patch.object(resolver, "get_reports", return_value=resolver_report),
        mock.patch.object(api, "get_report_users", return_value=[]),
        mock.patch.object(
            resolver, "get_pages_by_report", side_effect=RuntimeError("boom")
        ),
    ):
        reports = api.get_reports(workspace)

    assert reports["R-1"].pages == []
    assert any(w.title == "Report Pages Not Fetched" for w in api.reporter.warnings)


def test_get_reports_pages_fetch_failure_is_a_failure_in_workspace_mode():
    """In workspace_apis mode pages are the only source of a report's charts,
    so a failed pages fetch must fail the run: a green run would let
    stale-entity removal soft-delete them. Paginated reports, which have no
    pages, are not requested."""
    api = _make_api(metadata_api_mode="workspace_apis")
    workspace = _make_workspace("WS-NO-SCAN")
    resolver_report = new_powerbi_reports(
        workspace,
        [
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            },
            {
                Constant.ID: "R-2",
                Constant.NAME: "paginated",
                Constant.REPORT_TYPE: "PaginatedReport",
            },
        ],
    )
    resolver = api._get_resolver()
    with (
        mock.patch.object(resolver, "get_reports", return_value=resolver_report),
        mock.patch.object(api, "get_report_users", return_value=[]),
        mock.patch.object(
            resolver, "get_pages_by_report", side_effect=RuntimeError("boom")
        ) as pages_mock,
        mock.patch.object(api, "_resolve_paginated_report_lineage"),
    ):
        reports = api.get_reports(workspace)

    assert reports["R-1"].pages == []
    assert [c.kwargs for c in pages_mock.call_args_list] == [
        {"workspace": workspace, "report_id": "R-1", "strict": True}
    ]
    assert any(f.title == "Report Pages Not Fetched" for f in api.reporter.failures)
    assert not any(w.title == "Report Pages Not Fetched" for w in api.reporter.warnings)


def test_get_reports_logs_http_error_when_resolver_get_reports_raises():
    """Resolver get_reports exception must be swallowed and surface a 'Reports Fetch Failed' warning."""
    api = _make_api()
    workspace = _make_workspace("WS-NO-SCAN")
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_reports", side_effect=RuntimeError("boom")):
        reports = api.get_reports(workspace)

    assert reports == {}
    assert any(w.title == "Reports Fetch Failed" for w in api.reporter.warnings)


def test_get_reports_populates_tags_from_workspace_endorsements():
    """extract_endorsements_to_tags=True: tags filled from workspace.report_endorsements. False: tags stay empty."""
    api_on = _make_api(extract_endorsements_to_tags=True)
    api_off = _make_api(extract_endorsements_to_tags=False)
    raw = [
        {
            Constant.ID: "R-1",
            Constant.NAME: "rpt",
            Constant.REPORT_TYPE: "PowerBIReport",
        }
    ]
    endorsements = {"R-1": ["Certified"]}

    for api, expected in [(api_on, ["Certified"]), (api_off, [])]:
        workspace = _make_workspace_with_scan_reports(
            raw_reports=raw,
            report_endorsements=endorsements,
        )
        resolver = api._get_resolver()
        with mock.patch.object(resolver, "get_pages_by_report", return_value=[]):
            reports = api.get_reports(workspace)
        assert reports["R-1"].tags == expected


# ---------------------------------------------------------------------------
# new_powerbi_dashboards factory
# ---------------------------------------------------------------------------


def _raw_dashboard(
    dashboard_id: str = "D-1",
    display_name: str = "dash",
    *,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        Constant.ID: dashboard_id,
        Constant.DISPLAY_NAME: display_name,
    }
    if extra:
        out.update(extra)
    return out


def _raw_tile(
    tile_id: str = "T-1",
    *,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    out: Dict[str, Any] = {Constant.ID: tile_id}
    if extra:
        out.update(extra)
    return out


def test_new_powerbi_dashboards_builds_dashboards_with_nested_tiles_and_users():
    """A scan-result payload must yield a fully populated Dashboard (tiles + users); regression silently drops chart children or ownership."""
    workspace = _make_workspace("WS-D1")
    raw_user: Dict[str, Any] = {
        Constant.IDENTIFIER: "U-1",
        Constant.DISPLAY_NAME: "Alice",
        Constant.GRAPH_ID: "G-1",
        Constant.PRINCIPAL_TYPE: "User",
    }
    raw_instances = [
        _raw_dashboard(
            "D-1",
            "dash-one",
            extra={
                Constant.DESCRIPTION: "dash desc",
                Constant.EMBED_URL: "https://embed/D-1",
                Constant.IS_READ_ONLY: True,
                Constant.TILES: [
                    _raw_tile("T-1", extra={Constant.REPORT_ID: "R-1"}),
                    _raw_tile("T-2", extra={Constant.DATASET_ID: "DS-1"}),
                ],
                Constant.USERS: [raw_user],
            },
        ),
    ]

    dashboards = new_powerbi_dashboards(workspace, raw_instances)

    assert len(dashboards) == 1
    dash = dashboards[0]
    assert dash.id == "D-1"
    assert dash.displayName == "dash-one"
    assert dash.description == "dash desc"
    assert dash.embedUrl == "https://embed/D-1"
    assert dash.isReadOnly is True
    assert {t.id for t in dash.tiles} == {"T-1", "T-2"}
    assert [u.id for u in dash.users] == ["U-1"]


def test_new_powerbi_dashboards_skips_entries_with_missing_required_fields():
    """Partial rows in the scan response must skip, not abort the workspace."""
    workspace = _make_workspace("WS-D2")
    raw_instances = [
        _raw_dashboard("D-valid"),
        {Constant.DISPLAY_NAME: "no-id"},
        {Constant.ID: "no-name"},
    ]

    dashboards = new_powerbi_dashboards(workspace, raw_instances)

    assert [d.id for d in dashboards] == ["D-valid"]


def test_new_powerbi_dashboards_filters_app_duplicate_entries():
    """App-published dashboards return both an original and an appId-tagged duplicate from the scan; only the original (no appId) must reach the result."""
    workspace = _make_workspace("WS-D3")
    raw_instances = [
        _raw_dashboard("D-1"),
        {**_raw_dashboard("D-1"), Constant.APP_ID: "APP-1"},
    ]

    dashboards = new_powerbi_dashboards(workspace, raw_instances)

    assert len(dashboards) == 1


def test_new_powerbi_dashboards_imputes_web_url_from_workspace_when_missing():
    """webUrl: raw → workspace.webUrl + /dashboards/{id} → None for PersonalGroup. Otherwise dead UI links like "None/dashboards/..." leak through."""
    ws_with_url = _make_workspace("WS-D4")
    ws_without_url = Workspace(
        id="PG-1",
        name="personal",
        type="PersonalGroup",
        webUrl=None,
        datasets={},
        dashboards={},
        reports={},
        report_endorsements={},
        dashboard_endorsements={},
        scan_result={},
        independent_datasets={},
        app=None,
    )

    raw_with_url = _raw_dashboard(
        "D-raw", extra={Constant.WEB_URL: "https://example/raw-D"}
    )
    raw_imputed = _raw_dashboard("D-imp")

    by_id_with = {
        d.id: d
        for d in new_powerbi_dashboards(ws_with_url, [raw_with_url, raw_imputed])
    }
    by_id_without = {
        d.id: d for d in new_powerbi_dashboards(ws_without_url, [raw_imputed])
    }

    assert by_id_with["D-raw"].webUrl == "https://example/raw-D"
    assert (
        by_id_with["D-imp"].webUrl
        == "https://app.powerbi.com/groups/WS-D4/dashboards/D-imp"
    )
    assert by_id_without["D-imp"].webUrl is None


# ---------------------------------------------------------------------------
# new_powerbi_tiles factory
# ---------------------------------------------------------------------------


def test_new_powerbi_tiles_skips_entries_with_missing_id():
    """A tile without id has no valid URN target — drop it."""
    raw_tiles = [
        _raw_tile("T-1"),
        {Constant.TITLE: "no-id-tile"},
        _raw_tile("T-2"),
    ]

    tiles = new_powerbi_tiles(raw_tiles)

    assert [t.id for t in tiles] == ["T-1", "T-2"]


def test_new_powerbi_tiles_created_from_prefers_report_then_dataset_then_visualization():
    """createdFrom priority Report > Dataset > Visualization; tiles in the wild carry both report_id and dataset_id, Report wins. Regression mis-attributes chart lineage."""
    raw_tiles = [
        _raw_tile(
            "T-both", extra={Constant.REPORT_ID: "R-1", Constant.DATASET_ID: "DS-1"}
        ),
        _raw_tile("T-rep", extra={Constant.REPORT_ID: "R-1"}),
        _raw_tile("T-ds", extra={Constant.DATASET_ID: "DS-1"}),
        _raw_tile("T-viz"),
    ]

    by_id = {t.id: t for t in new_powerbi_tiles(raw_tiles)}

    assert by_id["T-both"].createdFrom is Tile.CreatedFrom.REPORT
    assert by_id["T-rep"].createdFrom is Tile.CreatedFrom.REPORT
    assert by_id["T-ds"].createdFrom is Tile.CreatedFrom.DATASET
    assert by_id["T-viz"].createdFrom is Tile.CreatedFrom.VISUALIZATION


# ---------------------------------------------------------------------------
# new_powerbi_user — additional production scenarios
# ---------------------------------------------------------------------------


def test_new_powerbi_user_returns_none_for_empty_dict():
    """Empty {} entries in the scan users array must short-circuit before required-field access."""
    assert new_powerbi_user({}) is None


# ---------------------------------------------------------------------------
# PowerBiAPI.get_reports — scan-path warnings/infos
# ---------------------------------------------------------------------------


def test_get_reports_emits_skipped_reports_warning_when_scan_has_malformed_entries():
    """Malformed scan reports must surface a 'Skipped Reports' warning; silent data loss otherwise only appears in raw logs."""
    api = _make_api()
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-good",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            },
            {Constant.NAME: "no-id", Constant.REPORT_TYPE: "PowerBIReport"},
            {Constant.ID: "no-type", Constant.NAME: "x"},
        ],
    )
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_pages_by_report", return_value=[]):
        api.get_reports(workspace)

    skipped = [w for w in api.reporter.warnings if w.title == "Skipped Reports"]
    assert skipped


@pytest.mark.parametrize(
    "scan_user_value",
    [
        pytest.param(None, id="users-key-missing"),
        pytest.param([], id="users-key-present-but-empty"),
    ],
)
def test_get_reports_emits_users_not_in_scan_info_when_ownership_requested_but_scan_users_empty(
    scan_user_value: Optional[List[Dict[str, Any]]],
) -> None:
    """extract_ownership=True + no users in scan must emit 'Report Users Not in Scan Result' so operators can correlate with getArtifactUsers=False."""
    api = _make_api(extract_ownership=True)
    raw: Dict[str, Any] = {
        Constant.ID: "R-1",
        Constant.NAME: "rpt",
        Constant.REPORT_TYPE: "PowerBIReport",
    }
    if scan_user_value is not None:
        raw[Constant.USERS] = scan_user_value
    workspace = _make_workspace_with_scan_reports(raw_reports=[raw])
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_pages_by_report", return_value=[]):
        api.get_reports(workspace)

    infos = [
        i for i in api.reporter.infos if i.title == "Report Users Not in Scan Result"
    ]
    assert infos, "expected info entry when ownership is on but scan has no users"


def test_get_reports_does_not_emit_users_not_in_scan_info_when_ownership_disabled():
    """With extract_ownership=False, missing scan users is the expected state — the info must be gated off to avoid reporter noise."""
    api = _make_api(extract_ownership=False)
    workspace = _make_workspace_with_scan_reports(
        raw_reports=[
            {
                Constant.ID: "R-1",
                Constant.NAME: "rpt",
                Constant.REPORT_TYPE: "PowerBIReport",
            },
        ],
    )
    resolver = api._get_resolver()
    with mock.patch.object(resolver, "get_pages_by_report", return_value=[]):
        api.get_reports(workspace)

    infos = [
        i for i in api.reporter.infos if i.title == "Report Users Not in Scan Result"
    ]
    assert not infos


# ---------------------------------------------------------------------------
# PowerBiAPI.fill_regular_metadata_detail — scan-path dashboards
# ---------------------------------------------------------------------------


def _make_workspace_with_scan_dashboards(
    ws_id: str = "WS-DSH",
    raw_dashboards: Optional[List[Dict[str, Any]]] = None,
    dashboard_endorsements: Optional[Dict[str, List[str]]] = None,
) -> Workspace:
    workspace = _make_workspace(ws_id)
    workspace.scan_result = {Constant.DASHBOARDS: raw_dashboards or []}
    if dashboard_endorsements is not None:
        workspace.dashboard_endorsements = dashboard_endorsements
    return workspace


def test_fill_dashboards_from_scan_result_skips_resolver_dashboard_user_and_tile_calls():
    """A workspace scan_result must build dashboards/tiles/users without resolver calls; regression re-introduces per-dashboard API load."""
    api = _make_api()
    workspace = _make_workspace_with_scan_dashboards(
        raw_dashboards=[
            _raw_dashboard(
                "D-1",
                extra={
                    Constant.TILES: [_raw_tile("T-1")],
                    Constant.USERS: [
                        {
                            Constant.IDENTIFIER: "U-1",
                            Constant.DISPLAY_NAME: "Alice",
                            Constant.GRAPH_ID: "G-1",
                            Constant.PRINCIPAL_TYPE: "User",
                        }
                    ],
                },
            )
        ],
    )
    resolver = api._get_resolver()
    with (
        mock.patch.object(resolver, "get_dashboards") as get_dashboards_mock,
        mock.patch.object(resolver, "get_tiles") as get_tiles_mock,
        mock.patch.object(api, "get_dashboard_users") as get_users_mock,
        mock.patch.object(api, "get_reports", return_value={}),
    ):
        api.fill_regular_metadata_detail(workspace=workspace)

    assert set(workspace.dashboards) == {"D-1"}
    dashboard = workspace.dashboards["D-1"]
    assert [t.id for t in dashboard.tiles] == ["T-1"]
    assert [u.id for u in dashboard.users] == ["U-1"]
    get_dashboards_mock.assert_not_called()
    get_tiles_mock.assert_not_called()
    get_users_mock.assert_not_called()


def test_fill_dashboards_emits_skipped_dashboards_warning_for_malformed_scan_entries():
    """Scan entries with missing id/displayName must surface a 'Skipped Dashboards' warning rather than drop silently."""
    api = _make_api()
    workspace = _make_workspace_with_scan_dashboards(
        raw_dashboards=[
            _raw_dashboard("D-good"),
            {Constant.DISPLAY_NAME: "no-id"},
        ],
    )
    with mock.patch.object(api, "get_reports", return_value={}):
        api.fill_regular_metadata_detail(workspace=workspace)

    assert any(w.title == "Skipped Dashboards" for w in api.reporter.warnings), (
        "missing-id dashboard must trigger a 'Skipped Dashboards' warning"
    )


def test_fill_dashboards_emits_skipped_tiles_warning_for_tiles_with_missing_id():
    """Tile entries without id must surface a 'Skipped Tiles' warning; otherwise missing chart children look like a silent quality drop."""
    api = _make_api()
    workspace = _make_workspace_with_scan_dashboards(
        raw_dashboards=[
            _raw_dashboard(
                "D-1",
                extra={
                    Constant.TILES: [
                        _raw_tile("T-good"),
                        {Constant.TITLE: "tile-without-id"},
                    ]
                },
            )
        ],
    )
    with mock.patch.object(api, "get_reports", return_value={}):
        api.fill_regular_metadata_detail(workspace=workspace)

    assert any(w.title == "Skipped Tiles" for w in api.reporter.warnings)
    assert [t.id for t in workspace.dashboards["D-1"].tiles] == ["T-good"]


def test_fill_dashboards_emits_dashboard_users_not_in_scan_info_when_ownership_requested():
    """extract_ownership=True + no users in scan dashboards must emit 'Dashboard Users Not in Scan Result' so operators can fix getArtifactUsers."""
    api = _make_api(extract_ownership=True)
    workspace = _make_workspace_with_scan_dashboards(
        raw_dashboards=[_raw_dashboard("D-1")],
    )
    with mock.patch.object(api, "get_reports", return_value={}):
        api.fill_regular_metadata_detail(workspace=workspace)

    assert any(
        i.title == "Dashboard Users Not in Scan Result" for i in api.reporter.infos
    )


def test_fill_dashboards_wires_tile_dataset_via_registry_and_report_via_workspace():
    """Tile lineage: tile.dataset via cross-workspace registry, tile.report via workspace.reports; misses emit distinct infos — the operator diagnosis path."""
    api = _make_api()
    dataset = _make_dataset("DS-1")
    api.dataset_registry["ds-1"] = dataset

    raw_report_in_ws = {
        Constant.ID: "R-1",
        Constant.NAME: "rpt",
        Constant.REPORT_TYPE: "PowerBIReport",
    }
    workspace = _make_workspace_with_scan_dashboards(
        raw_dashboards=[
            _raw_dashboard(
                "D-1",
                extra={
                    Constant.TILES: [
                        _raw_tile("T-with-ds", extra={Constant.DATASET_ID: "DS-1"}),
                        _raw_tile(
                            "T-missing-ds", extra={Constant.DATASET_ID: "DS-MISS"}
                        ),
                        _raw_tile("T-with-rep", extra={Constant.REPORT_ID: "R-1"}),
                        _raw_tile(
                            "T-missing-rep", extra={Constant.REPORT_ID: "R-MISS"}
                        ),
                    ]
                },
            )
        ],
    )
    workspace.reports = {
        r.id: r for r in new_powerbi_reports(workspace, [raw_report_in_ws])
    }

    with mock.patch.object(api, "get_reports", return_value=workspace.reports):
        api.fill_regular_metadata_detail(workspace=workspace)

    tiles_by_id = {t.id: t for t in workspace.dashboards["D-1"].tiles}
    assert tiles_by_id["T-with-ds"].dataset is dataset
    assert tiles_by_id["T-missing-ds"].dataset is None
    assert tiles_by_id["T-with-rep"].report is workspace.reports["R-1"]
    assert tiles_by_id["T-missing-rep"].report is None

    info_titles = [i.title for i in api.reporter.infos]
    assert "Missing Dataset Lineage For Tile" in info_titles
    assert "Missing Report Lineage For Tile" in info_titles


def _make_scanned_workspace(ws_id: str) -> Workspace:
    workspace = _make_workspace(ws_id)
    workspace.scan_result = {Constant.ID: ws_id}
    return workspace


def test_get_workunits_internal_reports_each_unmatched_athena_override_as_info():
    """Overrides that never rewrote a URN during the run are each reported, so a
    typo in database/table/dsn is visible; applied overrides stay silent. Info,
    not a warning: a correct override's table may simply not be processed in a
    run, which the source cannot tell from a typo."""
    source = _make_source(
        workspaces_to_return=[_make_scanned_workspace("WS-A")],
        excluded_ids=set(),
        athena_table_platform_override=[
            {"database": "sales", "table": "orders", "platform": "mysql"},
            {"database": "sales", "table": "ordres", "platform": "mysql"},
        ],
    )
    source.reporter.report_athena_overrides_matched([0])

    list(source.get_workunits_internal())

    title = "Athena table platform override never matched"
    unmatched = [i for i in source.reporter.infos if i.title == title]
    # Same-title entries are merged into one, so also check the applied
    # override's context was never added.
    assert len(unmatched) == 1
    assert "table=ordres" in str(unmatched[0].context)
    assert "table=orders" not in str(unmatched[0].context)
    assert title not in [w.title for w in source.reporter.warnings]


def test_athena_override_matched_during_lineage_is_not_reported_as_unmatched():
    """The parser must record matches on the source's own reporter; otherwise
    every override would be reported as never matched."""
    source = _make_source(
        workspaces_to_return=[_make_scanned_workspace("WS-A")],
        excluded_ids=set(),
        extract_column_level_lineage=False,
        athena_table_platform_override=[
            {"database": "sales", "table": "orders", "platform": "mysql"},
            {"database": "sales", "table": "ordres", "platform": "mysql"},
        ],
    )
    workspace = make_workspace()
    dataset = make_dataset(workspace=workspace)
    table = make_table(
        dataset=dataset,
        expression=(
            'let\n    Source = Odbc.DataSource("driver={Simba Amazon Athena ODBC '
            'Driver};dsn=athena_prod", [HierarchicalNavigation=true]),\n'
            '    Catalog = Source{[Name="AwsDataCatalog",Kind="Database"]}[Data],\n'
            '    Db = Catalog{[Name="sales",Kind="Schema"]}[Data],\n'
            '    Orders = Db{[Name="orders",Kind="Table"]}[Data]\n'
            "in\n    Orders"
        ),
    )
    dataset.tables.append(table)

    source.mapper.extract_lineage(table, "urn:li:dataset:x", workspace)
    list(source.get_workunits_internal())

    title = "Athena table platform override never matched"
    unmatched = [i for i in source.reporter.infos if i.title == title]
    assert len(unmatched) == 1
    assert "table=ordres" in str(unmatched[0].context)
    assert "table=orders" not in str(unmatched[0].context)


def test_get_workunits_internal_skips_unmatched_override_report_without_lineage():
    """With extract_lineage off no override can match, so none is reported."""
    source = _make_source(
        workspaces_to_return=[_make_scanned_workspace("WS-A")],
        excluded_ids=set(),
        extract_lineage=False,
        extract_column_level_lineage=False,
        athena_table_platform_override=[
            {"database": "sales", "table": "orders", "platform": "mysql"},
        ],
    )

    list(source.get_workunits_internal())

    title = "Athena table platform override never matched"
    assert title not in [w.title for w in source.reporter.warnings]
    assert title not in [i.title for i in source.reporter.infos]


def test_get_workunits_internal_phase2_failure_skips_only_that_workspace():
    """A per-workspace detail fetch failure must be reported and must not
    stop the remaining workspaces from being emitted."""
    workspaces = [_make_workspace("WS-0"), _make_workspace("WS-1")]
    source = _make_source(workspaces_to_return=workspaces, excluded_ids=set())
    source.powerbi_client.fill_regular_metadata_detail = mock.MagicMock(  # type: ignore[method-assign]
        side_effect=[RuntimeError("pages endpoint down"), None]
    )

    list(source.get_workunits_internal())

    emitted = [
        call.args[0].id
        for call in cast(mock.MagicMock, source.get_workspace_workunit).call_args_list
    ]
    assert emitted == ["WS-1"]
    failed_for = {
        ws_id
        for w in source.reporter.warnings
        if w.title == "Failed to Fetch Workspace Metadata"
        for ws_id in ("WS-0", "WS-1")
        if any(ws_id in c for c in w.context)
    }
    assert failed_for == {"WS-0"}
