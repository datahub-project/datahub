"""Notebook path, fabricGitSource decoding, and dataset emission."""

import base64
from typing import cast
from unittest.mock import MagicMock

import pytest

from datahub.configuration.common import AllowDenyPattern
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.fabric.common.models import FabricWorkspace
from datahub.ingestion.source.fabric.onelake import client as client_module
from datahub.ingestion.source.fabric.onelake.client import OneLakeClient
from datahub.ingestion.source.fabric.onelake.config import NotebookExecutionConfig
from datahub.ingestion.source.fabric.onelake.notebooks import (
    NOTEBOOK_CONTENT_MAX_CHARS,
    NOTEBOOK_CONTENT_TRUNCATION_MARKER,
    FabricNotebook,
    decode_notebook_definition,
    notebook_path,
)
from datahub.ingestion.source.fabric.onelake.report import FabricOneLakeSourceReport
from datahub.ingestion.source.fabric.onelake.source import FabricOneLakeSource
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    DataJobInputOutputClass,
    DatasetPropertiesClass,
    SubTypesClass,
)
from datahub.sdk.dataset import Dataset
from tests.unit.fabric_onelake.conftest import (
    OneLakeSourceFactory,
    checkpoint_handler,
)


def _definition(path: str, source: str) -> dict:
    payload = base64.b64encode(source.encode("utf-8")).decode("ascii")
    return {
        "definition": {
            "format": "fabricGitSource",
            "parts": [
                {"path": path, "payload": payload, "payloadType": "InlineBase64"},
                {
                    "path": ".platform",
                    "payload": base64.b64encode(b"{}").decode("ascii"),
                    "payloadType": "InlineBase64",
                },
            ],
        }
    }


def test_notebook_path_walks_folder_parents() -> None:
    folders = {
        "folder-shared": ("Shared", None),
        "folder-team": ("team", "folder-shared"),
    }
    assert notebook_path("analysis", "folder-team", folders) == "/Shared/team/analysis"


def test_notebook_path_root_notebook() -> None:
    assert notebook_path("analysis", None, {}) == "/analysis"


def test_decode_fabric_git_source_skips_platform_part() -> None:
    source = "# Fabric notebook source\nprint('hello')\n"
    content, language = decode_notebook_definition(
        _definition("notebook-content.py", source)
    )
    assert content == source
    assert language == "python"


def test_decode_sql_notebook_language() -> None:
    content, language = decode_notebook_definition(
        _definition("notebook-content.sql", "SELECT 1")
    )
    assert content == "SELECT 1"
    assert language == "sql"


@pytest.mark.parametrize("retry_after", ["0", "-5", "nan"])
def test_get_notebook_definition_waits_at_least_a_second_between_polls(
    retry_after: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = OneLakeClient(auth_helper=MagicMock(), timeout=1)
    accepted = MagicMock()
    accepted.status_code = 202
    accepted.headers = {"x-ms-operation-id": "op-1", "Retry-After": retry_after}
    running = MagicMock()
    running.json.return_value = {"status": "Running"}
    running.headers = {"Retry-After": retry_after}
    succeeded = MagicMock()
    succeeded.json.return_value = {"status": "Succeeded"}
    succeeded.headers = {}
    result = MagicMock()
    result.json.return_value = _definition("notebook-content.py", "print(1)\n")
    client.post = MagicMock(return_value=accepted)  # type: ignore[method-assign]
    client.get = MagicMock(side_effect=[running, succeeded, result])  # type: ignore[method-assign]
    sleep = MagicMock()
    monkeypatch.setattr(client_module.time, "sleep", sleep)

    client.get_notebook_definition("ws", "nb")

    sleep.assert_called_once_with(1)


def test_get_notebook_definition_polls_long_running_operation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = OneLakeClient(auth_helper=MagicMock(), timeout=1)
    accepted = MagicMock()
    accepted.status_code = 202
    accepted.headers = {"x-ms-operation-id": "op-1", "Retry-After": "1"}
    running = MagicMock()
    running.json.return_value = {"status": "Running"}
    running.headers = {"Retry-After": "1"}
    succeeded = MagicMock()
    succeeded.json.return_value = {"status": "Succeeded"}
    succeeded.headers = {}
    result = MagicMock()
    result.json.return_value = _definition("notebook-content.py", "print(1)\n")

    client.post = MagicMock(return_value=accepted)  # type: ignore[method-assign]
    client.get = MagicMock(side_effect=[running, succeeded, result])  # type: ignore[method-assign]
    sleep = MagicMock()
    monkeypatch.setattr(client_module.time, "sleep", sleep)

    definition = client.get_notebook_definition("ws", "nb")

    content, language = decode_notebook_definition(definition)
    assert content == "print(1)\n"
    assert language == "python"
    sleep.assert_called_once()
    client.post.assert_called_once_with(
        "workspaces/ws/notebooks/nb/getDefinition",
        params={"format": "fabricGitSource"},
    )


@pytest.mark.parametrize("state", ["Failed", "Canceled", "Cancelled"])
def test_get_notebook_definition_stops_on_a_terminal_failure(state: str) -> None:
    client = OneLakeClient(auth_helper=MagicMock(), timeout=1)
    accepted = MagicMock()
    accepted.status_code = 202
    accepted.headers = {"x-ms-operation-id": "op-1"}
    finished = MagicMock()
    finished.json.return_value = {"status": state, "error": {"errorCode": "my_code"}}
    finished.headers = {}
    client.post = MagicMock(return_value=accepted)  # type: ignore[method-assign]
    client.get = MagicMock(return_value=finished)  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="my_code"):
        client.get_notebook_definition("ws", "nb")
    client.get.assert_called_once_with("operations/op-1")


def _notebook_source(
    pattern: AllowDenyPattern,
) -> tuple[MagicMock, FabricWorkspace, FabricNotebook]:
    source = MagicMock()
    source.config.include_notebooks = True
    source.config.notebook_pattern = pattern
    source.config.platform_instance = None
    source.config.env = "PROD"
    source.report = FabricOneLakeSourceReport()
    for method in ("_create_notebook_dataset", "_create_notebook_stub"):
        setattr(
            source,
            method,
            getattr(FabricOneLakeSource, method).__get__(source, FabricOneLakeSource),
        )
    workspace = FabricWorkspace(id="ws-1", name="analytics")
    notebook = FabricNotebook(
        id="nb-1",
        display_name="analysis",
        workspace_id="ws-1",
        description="daily analysis",
        folder_id="folder-shared",
    )
    source.client.list_folders.return_value = {"folder-shared": ("Shared", None)}
    source.client.list_notebooks.return_value = iter([notebook])
    source.client.get_notebook_definition.return_value = _definition(
        "notebook-content.py", "print('hello')\n"
    )
    return source, workspace, notebook


def test_process_notebooks_emits_dataset_with_contents() -> None:
    source, workspace, _notebook = _notebook_source(AllowDenyPattern.allow_all())
    datasets = list(FabricOneLakeSource._process_notebooks(source, workspace))

    assert len(datasets) == 1
    dataset = datasets[0]
    assert isinstance(dataset, Dataset)
    assert dataset.display_name == "analysis"
    assert dataset.external_url == (
        "https://app.fabric.microsoft.com/groups/ws-1/synapsenotebooks/nb-1"
    )
    assert dataset.custom_properties == {
        "path": "/Shared/analysis",
        "language": "python",
        "content": "print('hello')\n",
    }
    subtypes = dataset._get_aspect(SubTypesClass)
    assert subtypes is not None
    assert subtypes.typeNames == ["Notebook"]
    assert source.report.notebooks_scanned == 1
    assert "ws-1.nb-1" in str(dataset.urn)


def test_notebook_pattern_filters_before_definition_fetch() -> None:
    source, workspace, _notebook = _notebook_source(
        AllowDenyPattern(allow=["^/Other/.*"])
    )
    datasets = list(FabricOneLakeSource._process_notebooks(source, workspace))

    assert datasets == []
    assert list(source.report.filtered_notebooks) == ["/Shared/analysis"]
    source.client.get_notebook_definition.assert_not_called()


def test_definition_failure_emits_notebook_without_properties() -> None:
    source, workspace, _notebook = _notebook_source(AllowDenyPattern.allow_all())
    source.client.get_notebook_definition.side_effect = RuntimeError("denied")
    datasets = list(FabricOneLakeSource._process_notebooks(source, workspace))

    # Properties stored by an earlier run (content included) must not be
    # overwritten by a properties aspect that lacks them.
    assert len(datasets) == 1
    stub = datasets[0]
    assert isinstance(stub, Dataset)
    assert stub._get_aspect(DatasetPropertiesClass) is None
    assert "ws-1.nb-1" in str(stub.urn)
    assert list(source.report.notebooks_definition_skipped) == ["/Shared/analysis"]
    assert [w.title for w in source.report.warnings] == [
        "Failed to Get Notebook Definition"
    ]


def test_long_notebook_content_is_truncated() -> None:
    source, workspace, _notebook = _notebook_source(AllowDenyPattern.allow_all())
    source.client.get_notebook_definition.return_value = _definition(
        "notebook-content.py", "x" * (NOTEBOOK_CONTENT_MAX_CHARS + 10)
    )
    datasets = list(FabricOneLakeSource._process_notebooks(source, workspace))

    dataset = datasets[0]
    assert isinstance(dataset, Dataset)
    content = dataset.custom_properties["content"]
    assert (
        content == "x" * NOTEBOOK_CONTENT_MAX_CHARS + NOTEBOOK_CONTENT_TRUNCATION_MARKER
    )
    assert list(source.report.notebooks_content_truncated) == ["/Shared/analysis"]


def test_definition_timeout_skips_the_remaining_fetches() -> None:
    source, workspace, notebook = _notebook_source(AllowDenyPattern.allow_all())
    second = FabricNotebook(
        id="nb-2", display_name="report", workspace_id="ws-1", folder_id=None
    )
    source.client.list_notebooks.return_value = iter([notebook, second])
    source.client.get_notebook_definition.side_effect = TimeoutError("stuck")
    datasets = list(FabricOneLakeSource._process_notebooks(source, workspace))

    assert len(datasets) == 2
    assert source.client.get_notebook_definition.call_count == 1
    assert list(source.report.notebooks_definition_skipped) == [
        "/Shared/analysis",
        "/report",
    ]


def test_failed_folder_listing_does_not_apply_pattern_to_bare_names() -> None:
    source, workspace, _notebook = _notebook_source(
        AllowDenyPattern(deny=["^/Shared/.*"])
    )
    source.client.list_folders.side_effect = RuntimeError("throttled")
    datasets = list(FabricOneLakeSource._process_notebooks(source, workspace))

    # With folders unknown the path would be /analysis and slip past the deny.
    assert datasets == []
    source.client.get_notebook_definition.assert_not_called()
    assert [w.title for w in source.report.warnings] == [
        "Failed to List Notebook Folders"
    ]


def _urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,{name},PROD)"


@pytest.mark.parametrize("failing_call", ["list_notebooks", "list_folders"])
def test_failed_notebook_listing_keeps_the_workspace_notebooks(
    make_onelake_source: OneLakeSourceFactory, failing_call: str
) -> None:
    source = make_onelake_source(include_notebooks=True)
    notebook = _urn("ws-1.nb-1")
    flow = "urn:li:dataFlow:(fabric-onelake,ws-1.nb-1,PROD)"
    job = f"urn:li:dataJob:({flow},lh-1.dbo.orders)"
    handler, current_state = checkpoint_handler(
        [
            notebook,
            flow,
            job,
            _urn("ws-1.lh-1.dbo.orders"),
            _urn("ws-2.nb-1"),
            "urn:li:dataFlow:(fabric-onelake,ws-2.nb-1,PROD)",
            "urn:li:dataFlow:(fabric-data-factory,ws-1.nb-1,PROD)",
        ]
    )
    source._stale_handler = handler
    client = cast(MagicMock, source.client)
    client.list_folders.return_value = {}
    client.list_notebooks.return_value = iter([])
    getattr(client, failing_call).side_effect = RuntimeError("throttled")

    list(source._process_notebooks(FabricWorkspace(id="ws-1", name="analytics")))

    # The notebook's pipeline and jobs from notebook_execution are kept
    # too; tables, other workspaces' notebooks and other platforms' flows keep
    # normal stale-entity removal.
    assert current_state.urns == [notebook, flow, job]


def test_failed_notebook_listing_keeps_lowercased_instance_urns(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    source = make_onelake_source(
        include_notebooks=True,
        platform_instance="My_Instance",
        convert_urns_to_lowercase=True,
    )
    notebook = _urn("my_instance.ws-1.nb-1")
    handler, current_state = checkpoint_handler([notebook, _urn("other.ws-1.nb-1")])
    source._stale_handler = handler
    client = cast(MagicMock, source.client)
    client.list_notebooks.side_effect = RuntimeError("throttled")

    list(source._process_notebooks(FabricWorkspace(id="ws-1", name="analytics")))

    assert current_state.urns == [notebook]


def test_incremental_lineage_converts_datajob_io_to_patch() -> None:
    source = MagicMock()
    source.report = FabricOneLakeSourceReport()
    convert = FabricOneLakeSource._convert_notebook_lineage_to_patch.__get__(
        source, FabricOneLakeSource
    )
    job_urn = "urn:li:dataJob:(urn:li:dataFlow:(fabric-onelake,ws.nb,PROD),nb)"
    ds = "urn:li:dataset:(urn:li:dataPlatform:fabric-onelake,ws.lh.s.t,PROD)"
    wu = MetadataWorkUnit(
        id="io",
        mcp=MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=DataJobInputOutputClass(inputDatasets=[ds], outputDatasets=[]),
        ),
    )
    out = list(convert([wu]))

    assert len(out) == 1
    patched = out[0].metadata
    assert patched.entityUrn == job_urn
    assert patched.changeType == ChangeTypeClass.PATCH


def test_incremental_lineage_drops_empty_io_aspect() -> None:
    # An empty upsert would wipe manually added edges, so it must be dropped
    # rather than passed through (which an upsert would do).
    source = MagicMock()
    source.report = FabricOneLakeSourceReport()
    convert = FabricOneLakeSource._convert_notebook_lineage_to_patch.__get__(
        source, FabricOneLakeSource
    )
    wu = MetadataWorkUnit(
        id="empty",
        mcp=MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataJob:(urn:li:dataFlow:(fabric-onelake,ws.nb,PROD),nb)",
            aspect=DataJobInputOutputClass(inputDatasets=[], outputDatasets=[]),
        ),
    )
    assert list(convert([wu])) == []


@pytest.mark.parametrize("reconcile_code", [True, False])
def test_queued_notebook_keeps_full_source_only_for_code_reconciliation(
    reconcile_code: bool,
) -> None:
    source, workspace, _notebook = _notebook_source(AllowDenyPattern.allow_all())
    long_source = "x" * (NOTEBOOK_CONTENT_MAX_CHARS + 10)
    source.client.get_notebook_definition.return_value = _definition(
        "notebook-content.py", long_source
    )
    source.config.notebook_execution = NotebookExecutionConfig(
        enabled=True, reconcile_code=reconcile_code
    )
    source._pending_notebooks = []
    source._queue_notebook_execution = (
        FabricOneLakeSource._queue_notebook_execution.__get__(
            source, FabricOneLakeSource
        )
    )

    list(FabricOneLakeSource._process_notebooks(source, workspace))

    [pending] = source._pending_notebooks
    # Reconciliation parses the whole source, not the truncated stored copy.
    assert pending.content == (long_source if reconcile_code else None)
    assert pending.language == "python"
