from typing import List, Optional, Union
from unittest.mock import MagicMock, patch

import requests

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.azure.azure_auth import AzureCredentialConfig
from datahub.ingestion.source.fabric.common.models import FabricItem, FabricWorkspace
from datahub.ingestion.source.fabric.common.sensitivity import SensitivityLabelEmitter
from datahub.ingestion.source.fabric.data_factory.config import (
    FabricDataFactorySourceConfig,
)
from datahub.ingestion.source.fabric.data_factory.report import (
    FabricDataFactorySourceReport,
)
from datahub.ingestion.source.fabric.data_factory.source import FabricDataFactorySource
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.entity import Entity


def _source(*, owners: bool) -> FabricDataFactorySource:
    source = FabricDataFactorySource.__new__(FabricDataFactorySource)
    source.config = FabricDataFactorySourceConfig(
        credential=AzureCredentialConfig(),
        extract_owners={"enabled": owners},
        extract_sensitivity_label={"enabled": True},
        include_execution_history=False,
    )
    source.report = FabricDataFactorySourceReport()
    source._labels = SensitivityLabelEmitter(
        enabled=True,
        output="tag",
        auth_helper=MagicMock(),
        timeout=30,
        report=source.report,
    )
    source._emit_pipeline_activities = MagicMock(return_value=[])  # type: ignore[method-assign]
    return source


def _emit(
    source: FabricDataFactorySource, label_id: Optional[str] = "label-guid"
) -> List[Union[MetadataWorkUnit, Entity]]:
    pipeline = FabricItem(
        id="pl-1",
        name="my_pipeline",
        type="DataPipeline",
        workspace_id="ws-1",
        owner_user_principal_name="user@example.com",
        sensitivity_label_id=label_id,
    )
    return list(
        source._emit_pipelines(
            FabricWorkspace(id="ws-1", name="my_workspace"), [pipeline], {}
        )
    )


def _graph_label(name: str) -> MagicMock:
    response = MagicMock()
    response.json.return_value = {"value": [{"id": "label-guid", "name": name}]}
    return response


def test_pipeline_gets_its_label_and_owner() -> None:
    source = _source(owners=True)

    with patch.object(
        requests.Session, "get", return_value=_graph_label("Confidential")
    ):
        emitted = _emit(source)

    tag_workunits = [e for e in emitted if isinstance(e, MetadataWorkUnit)]
    [flow] = [e for e in emitted if isinstance(e, DataFlow)]
    assert {wu.get_urn() for wu in tag_workunits} == {"urn:li:tag:Confidential"}
    assert all(not wu.is_primary_source for wu in tag_workunits)
    assert flow.tags is not None
    assert [t.tag for t in flow.tags] == ["urn:li:tag:Confidential"]
    assert flow.owners is not None


def test_pipeline_has_no_owner_when_owners_are_disabled() -> None:
    source = _source(owners=False)

    with patch.object(
        requests.Session, "get", return_value=_graph_label("Confidential")
    ):
        emitted = _emit(source)

    [flow] = [e for e in emitted if isinstance(e, DataFlow)]
    assert flow.owners is None


def test_failed_label_lookup_still_emits_the_pipeline() -> None:
    source = _source(owners=True)

    with patch.object(
        requests.Session, "get", side_effect=requests.ConnectionError("graph down")
    ):
        emitted = _emit(source)

    [flow] = [e for e in emitted if isinstance(e, DataFlow)]
    assert flow.tags is None
    assert not [e for e in emitted if isinstance(e, MetadataWorkUnit)]
    assert [w.title for w in source.report.warnings] == [
        "Sensitivity Label Lookup Failed"
    ]
