import random
from contextlib import AbstractContextManager, ExitStack
from typing import Callable, Dict, Iterator, List, Optional, Set, Tuple, Type
from unittest.mock import MagicMock, call, patch

import pytest
from pydantic import BaseModel, ConfigDict

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.microstrategy.checkpoint_state import (
    CheckpointDraft,
    MicroStrategyCheckpointState,
    MicroStrategyStateHandler,
    ObjectCheckpoint,
    ReportDatasetCheckpoint,
)
from datahub.ingestion.source.microstrategy.client import (
    MicroStrategyAPIError,
    MicroStrategyAuthError,
    MicroStrategyClient,
)
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import (
    ENTITY_CHECK_BATCH_SIZE,
    FINGERPRINT_EXCLUDED_CONFIG_FIELDS,
    MSTR_PROP_FINGERPRINT,
    MSTR_UNCHANGED_OBJECTS_JOB_ID,
    MicroStrategyReadOutcome,
)
from datahub.ingestion.source.microstrategy.incremental import (
    LiveUrns,
    ReportDatasetPlan,
    _Stamp,
    stamped_and_present,
)
from datahub.ingestion.source.microstrategy.microstrategy_semantic_model import (
    MicroStrategySemanticModelMapper,
)
from datahub.ingestion.source.microstrategy.models import (
    Datasource,
    DatasourceConnection,
    MicroStrategyObject,
    ModelTablesResponse,
    Project,
    SqlView,
    normalize_object_id,
)
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.microstrategy.source import MicroStrategySource
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stateful_ingestion_base import StateProviderWrapper
from datahub.metadata.schema_classes import (
    ChangeAuditStampsClass,
    ChartInfoClass,
    DashboardInfoClass,
    DatasetPropertiesClass,
    SchemaMetadataClass,
    StatusClass,
    _Aspect,
)
from datahub.sql_parsing.schema_resolver import SchemaResolver
from tests.test_helpers.state_helpers import mock_datahub_graph  # noqa: F401

PROJECT_ID = "project-1"
DASH_1_URN = "urn:li:dashboard:(microstrategy,prod.project-1.dash-1)"
REPORT_CHART_URN = "urn:li:chart:(microstrategy,prod.project-1.report-1)"
REPORT_DATASET_1_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.ds-1,PROD)"
)
REPORT_DATASET_2_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.ds-2,PROD)"
)
DASH_2_URN = "urn:li:dashboard:(microstrategy,prod.project-1.dash-2)"
DASH_1_VIZ_URN = "urn:li:chart:(microstrategy,prod.project-1.dash-1.viz-1)"
DASH_1_DATASET_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.dash-1.ds-1,PROD)"
)
REPORT_SOURCE_URN = "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.report-1.source,PROD)"
REPORT_1_DATASET_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.report-1,PROD)"
)
WAREHOUSE: Dict[str, object] = {
    "id": "source-1",
    "name": "Sales Warehouse",
    "database": {
        "type": "snow_flake",
        "version": "snowflake_1x",
        "name": "SALES_DB",
        "schema": "ORDERS",
    },
    "dbms": {"name": "Snowflake"},
    "connection": {"id": "connection-1", "name": "Sales Connection"},
}
DATASETS = {
    "ds-1": {
        "id": "ds-1",
        "name": "Sales Cube",
        "sourceWarehouse": WAREHOUSE,
        "availableObjects": {
            "metrics": [{"id": "metric-1", "name": "Revenue", "dataType": "double"}],
            "attributes": [],
        },
    },
    "ds-2": {
        "id": "ds-2",
        "name": "Cost Cube",
        "availableObjects": {
            "metrics": [{"id": "metric-2", "name": "Cost", "dataType": "double"}],
            "attributes": [],
        },
    },
}
# dash-1 reads ds-1 and ds-2 (its compound grid adds the derived "Cost Pct" to
# ds-2) and links report-1; dash-2 reads only ds-2.
DASHBOARD_DATASETS = {"dash-1": ["ds-1", "ds-2"], "dash-2": ["ds-2"]}
DASHBOARD_VISUALIZATIONS: Dict[str, List[Dict[str, object]]] = {
    "dash-1": [
        {"key": "viz-1", "name": "Revenue Trend", "type": "line", "datasets": ["ds-1"]},
        {
            "key": "viz-2",
            "name": "Sales vs Cost",
            "visualizationType": "compound_grid",
            "columnSets": [
                {"key": "cs-sales", "name": "SALES"},
                {"key": "cs-cost", "name": "COST"},
            ],
        },
    ],
    "dash-2": [
        {"key": "viz-3", "name": "Cost Trend", "type": "line", "datasets": ["ds-2"]}
    ],
}
COMPOUND_GRID: Dict[str, object] = {
    "key": "viz-2",
    "name": "Sales vs Cost",
    "visualizationType": "compound_grid",
    "definition": {
        "grid": {
            "columnSets": [
                {
                    "key": "cs-sales",
                    "name": "SALES",
                    "columns": [
                        {
                            "type": "templateMetrics",
                            "elements": [
                                {"type": "metric", "id": "metric-1", "name": "Revenue"}
                            ],
                        }
                    ],
                },
                {
                    "key": "cs-cost",
                    "name": "COST",
                    "columns": [
                        {
                            "type": "templateMetrics",
                            "elements": [
                                {"type": "metric", "id": "metric-2", "name": "Cost"},
                                {
                                    "type": "metric",
                                    "id": "derived-2",
                                    "name": "Cost Pct",
                                    "derived": True,
                                    "dataType": "double",
                                },
                            ],
                        }
                    ],
                },
            ]
        }
    },
}
MALFORMED_GRID: Dict[str, object] = {
    "key": "viz-2",
    "definition": {
        "grid": {
            "columnSets": [
                {
                    "key": "cs-cost",
                    "name": "COST",
                    "columns": [
                        {
                            "type": "templateMetrics",
                            "elements": [{"type": "metric", "id": "m", "derived": [1]}],
                        }
                    ],
                }
            ]
        }
    },
}
CONFIG: Dict[str, object] = {
    "base_url": "https://mstr.example.com/MicroStrategyLibrary",
    "platform_instance": "prod",
    "use_predefined_folder_names": False,
    "extract_reports": True,
    "extract_warehouse_lineage": False,
    "extract_report_sql_lineage": True,
    "extract_model_lineage": False,
    "extract_metric_expressions": False,
    "extract_usage_statistics": True,
    "stateful_ingestion": {"enabled": True, "remove_stale_metadata": True},
    "skip_unchanged_objects": True,
}


# A MicroStrategy server whose object versions tests can bump.
class _MicroStrategy:
    def __init__(self) -> None:
        self.dashboards: Dict[str, Dict[str, object]] = {
            "dash-1": {
                "id": "dash-1",
                "name": "Sales Performance",
                "type": "55",
                "subtype": "14081",
                "viewMedia": 1879072805,
                "owner": {"username": "sales_owner"},
                "version": "D1-V1",
                "dateModified": "2026-01-01T00:00:00.000+0000",
                "ancestors": [{"id": "folder-1", "name": "Finance"}],
            },
            "dash-2": {
                "id": "dash-2",
                "name": "Cost Review",
                "type": "55",
                "subtype": "14081",
                "viewMedia": 1879072805,
                "owner": {"username": "sales_owner"},
                "version": "D2-V1",
                "dateModified": "2026-01-01T00:00:00.000+0000",
                "ancestors": [{"id": "folder-1", "name": "Finance"}],
            },
        }
        self.objects: Dict[str, Dict[str, object]] = {
            "ds-1": {"id": "ds-1", "name": "Sales Cube", "subtype": "776"},
            "ds-2": {"id": "ds-2", "name": "Cost Cube", "subtype": "776"},
            "report-1": {"id": "report-1", "name": "Orders Report", "subtype": "768"},
        }
        self.metrics: Dict[str, Dict[str, object]] = {
            metric_id: {"id": metric_id, "name": name, "type": "4", "version": "V1"}
            for metric_id, name in (("metric-1", "Revenue"), ("metric-2", "Cost"))
        }
        for object_id, obj in self.objects.items():
            obj.update(
                type="3",
                version=f"{object_id.upper()}-V1",
                ancestors=[{"id": "folder-2", "name": "Data"}],
            )
        self.dashboard_datasets = {
            dashboard_id: list(dataset_ids)
            for dashboard_id, dataset_ids in DASHBOARD_DATASETS.items()
        }
        self.dashboard_visualizations = dict(DASHBOARD_VISUALIZATIONS)
        self.dependencies: Dict[str, List[str]] = {"dash-1": ["report-1"]}
        self.dependency_status: Optional[int] = None
        self.failing_search = False
        self.failing_metric_search = False
        self.failing_report_definitions: Set[str] = set()
        self.warehouses: List[Dict[str, object]] = [WAREHOUSE]
        self.model_tables: List[Dict[str, object]] = [
            {"id": "table-1", "physicalTable": {"tableName": "ORDERS"}}
        ]
        self.failing_definitions: Set[str] = set()
        self.failing_visualizations: Set[str] = set()
        self.malformed_visualizations: Set[str] = set()
        self.failing_report_api: Set[str] = set()
        self.report_api_status: Optional[int] = None
        self.failing_dependencies = False
        self.failing_model_tables = False
        self.report_source_id: Optional[str] = None
        self.failing_sql_views = False
        # Fields only the search result carries, e.g. a date the object endpoint disagrees with.
        self.search_report_fields: Dict[str, object] = {}
        self.searched_report_ids: List[str] = ["report-1"]
        self.failing_cube_definition = False
        self.cube_definition_reads: List[str] = []
        self.failing_connection = False
        self.failing_metric_models: Dict[str, int] = {}
        self.definition_reads: List[str] = []
        self.object_info_reads: List[str] = []
        self.dossier_instances = 0
        self.report_definition_reads: List[str] = []
        self.report_sql_views = 0
        self.unexpected_requests: List[str] = []

    def bump(self, object_id: str, field: str = "version") -> None:
        obj = (
            self.dashboards.get(object_id)
            or self.objects.get(object_id)
            or self.metrics[object_id]
        )
        obj[field] = f"{obj[field]}-changed"

    def patches(self) -> List[AbstractContextManager[object]]:
        def fixed(name: str, value: object) -> AbstractContextManager[object]:
            return patch.object(MicroStrategyClient, name, return_value=value)

        def faked(name: str) -> AbstractContextManager[object]:
            return patch.object(
                MicroStrategyClient,
                name,
                autospec=True,
                side_effect=getattr(self, name),
            )

        return [
            fixed("login", None),
            fixed("close", None),
            fixed("list_projects", [Project(id=PROJECT_ID, name="Sales Analytics")]),
            fixed(
                "list_project_datasources",
                [Datasource.model_validate(warehouse) for warehouse in self.warehouses],
            ),
            faked("get_datasource_connection"),
            fixed("get_predefined_folders", []),
            fixed("get_dossier_datasets_sql", []),
            fixed("get_model_document", {}),
            fixed("get_cube_sql_view", ""),
            faked("get_cube_definition"),
            fixed("delete_dossier_instance", True),
            fixed("delete_report_instance", True),
            fixed("create_report_instance", "ri-1"),
            fixed("create_document_instance", "i-1"),
            fixed("delete_document_instance", True),
            faked("search_dashboards"),
            faked("search_reports"),
            faked("search_metrics"),
            faked("get_object_info"),
            faked("get_object_dependencies"),
            faked("get_dossier_definition"),
            faked("create_dossier_instance"),
            faked("get_dossier_visualization"),
            faked("get_report_definition"),
            fixed("get_model_report", {}),
            faked("get_report_sql_view"),
            faked("list_model_tables"),
            faked("get_metric_model"),
            patch.object(
                MicroStrategyClient,
                "get_document_definition",
                side_effect=MicroStrategyAPIError("not a document"),
            ),
            faked("_request"),
            patch.object(
                MicroStrategySource, "_process_usage_statistics", return_value=[]
            ),
        ]

    def search_dashboards(
        self, _client: MicroStrategyClient, project_id: str
    ) -> List[MicroStrategyObject]:
        if self.failing_search:
            raise MicroStrategyAPIError("search unavailable")
        return [
            MicroStrategyObject.model_validate(obj) for obj in self.dashboards.values()
        ]

    def search_metrics(
        self, _client: MicroStrategyClient, project_id: str
    ) -> List[MicroStrategyObject]:
        if self.failing_metric_search:
            raise MicroStrategyAPIError("metric search unavailable")
        return [
            MicroStrategyObject.model_validate(obj) for obj in self.metrics.values()
        ]

    def search_reports(
        self, _client: MicroStrategyClient, project_id: str
    ) -> List[MicroStrategyObject]:
        return [
            MicroStrategyObject.model_validate(
                {**self.objects[report_id], **self.search_report_fields}
                if report_id == "report-1"
                else self.objects[report_id]
            )
            for report_id in self.searched_report_ids
        ]

    def get_object_info(
        self,
        _client: MicroStrategyClient,
        project_id: str,
        object_id: str,
        object_type: int,
    ) -> Optional[MicroStrategyObject]:
        self.object_info_reads.append(object_id)
        obj = self.objects.get(object_id.lower())
        return MicroStrategyObject.model_validate(obj) if obj else None

    def get_object_dependencies(
        self,
        _client: MicroStrategyClient,
        project_id: str,
        object_id: str,
        object_type: str,
    ) -> List[MicroStrategyObject]:
        if self.failing_dependencies:
            raise MicroStrategyAPIError("dependencies unavailable")
        if self.dependency_status is not None:
            raise MicroStrategyAPIError(
                "dependencies unavailable", status_code=self.dependency_status
            )
        return [
            MicroStrategyObject.model_validate(self.objects[dependency_id])
            for dependency_id in self.dependencies.get(object_id, [])
        ]

    def get_dossier_definition(
        self, _client: MicroStrategyClient, project_id: str, dossier_id: str
    ) -> Dict[str, object]:
        self.definition_reads.append(dossier_id)
        if dossier_id in self.failing_definitions:
            raise MicroStrategyAPIError("definition unavailable")
        return {
            "result": {
                "definition": {
                    "datasets": [
                        DATASETS[ds] for ds in self.dashboard_datasets[dossier_id]
                    ],
                    "chapters": [
                        {
                            "key": "chapter-1",
                            "pages": [
                                {
                                    "key": "page-1",
                                    "name": "SUMMARY",
                                    "visualizations": self.dashboard_visualizations[
                                        dossier_id
                                    ],
                                }
                            ],
                        }
                    ],
                }
            }
        }

    def create_dossier_instance(
        self, _client: MicroStrategyClient, project_id: str, dossier_id: str
    ) -> str:
        self.dossier_instances += 1
        return "i-1"

    def get_dossier_visualization(
        self,
        _client: MicroStrategyClient,
        project_id: str,
        dossier_id: str,
        instance_id: str,
        chapter_key: str,
        visualization_key: str,
    ) -> Dict[str, object]:
        if dossier_id in self.failing_visualizations:
            raise MicroStrategyAPIError("visualization unavailable")
        if dossier_id in self.malformed_visualizations:
            return MALFORMED_GRID
        if visualization_key == "viz-2":
            return COMPOUND_GRID
        return {"key": visualization_key}

    def get_cube_definition(
        self, _client: MicroStrategyClient, project_id: str, cube_id: str
    ) -> Dict[str, object]:
        self.cube_definition_reads.append(cube_id)
        if self.failing_cube_definition:
            raise MicroStrategyAPIError("cube definition timed out")
        return {
            "id": cube_id,
            "name": "Store Cube",
            "availableObjects": {"metrics": [{"id": "metric-1", "name": "Revenue"}]},
        }

    def get_report_definition(
        self, _client: MicroStrategyClient, project_id: str, report_id: str
    ) -> Dict[str, object]:
        self.report_definition_reads.append(report_id)
        if report_id in self.failing_report_definitions:
            raise RuntimeError("unexpected report definition")
        if report_id in self.failing_report_api:
            raise MicroStrategyAPIError(
                "report definition unavailable", status_code=self.report_api_status
            )
        definition: Dict[str, object] = {
            "id": report_id,
            "name": "Orders Report",
            "availableObjects": {"metrics": [{"id": "metric-1", "name": "Revenue"}]},
        }
        if self.report_source_id and report_id != self.report_source_id:
            definition["sourceId"] = self.report_source_id
        return definition

    def get_report_sql_view(
        self,
        _client: MicroStrategyClient,
        project_id: str,
        report_id: str,
        instance_id: str,
    ) -> SqlView:
        self.report_sql_views += 1
        if self.failing_sql_views:
            raise MicroStrategyAPIError("sql view unavailable")
        return SqlView(sqlStatement="select revenue from SALES_DB.ORDERS.ORDERS")

    def get_datasource_connection(
        self, _client: MicroStrategyClient, connection_id: str, **_: object
    ) -> DatasourceConnection:
        if self.failing_connection:
            raise MicroStrategyAPIError("connection unavailable")
        return DatasourceConnection.model_validate(
            {
                "id": connection_id,
                "name": "Sales Connection",
                "database": {"type": "snow_flake"},
                "connectionString": "DATABASE=SALES_DB;SCHEMA=ORDERS",
            }
        )

    def list_model_tables(
        self, _client: MicroStrategyClient, project_id: str, **_: object
    ) -> ModelTablesResponse:
        if self.failing_model_tables:
            raise MicroStrategyAPIError("model tables unavailable")
        return ModelTablesResponse(
            tables=self.model_tables, total=len(self.model_tables)
        )

    def get_metric_model(
        self, _client: MicroStrategyClient, project_id: str, metric_id: str
    ) -> Dict[str, object]:
        status = self.failing_metric_models.get(metric_id)
        if status is not None:
            raise MicroStrategyAPIError("metric model unavailable", status_code=status)
        return {"id": metric_id}

    def _request(
        self, _client: MicroStrategyClient, method: str, path: str, **_: object
    ) -> None:
        self.unexpected_requests.append(f"{method} {path}")
        raise MicroStrategyAPIError(f"unexpected request {method} {path}")


# Aspects written by previous runs, served back through the graph.
class _DataHub:
    def __init__(self, graph: MagicMock) -> None:
        self.aspects: Dict[Tuple[str, str], _Aspect] = {}
        self.soft_deleted: Set[str] = set()
        graph.get_aspect.side_effect = self.get_aspect
        graph.get_entities.side_effect = self.get_entities
        graph._make_schema_resolver.side_effect = (
            lambda platform, platform_instance, env, **_: SchemaResolver(
                platform=platform, platform_instance=platform_instance, env=env
            )
        )

    def get_aspect(self, urn: str, aspect_type: Type[_Aspect]) -> Optional[_Aspect]:
        return self.aspects.get((urn, aspect_type.ASPECT_NAME))

    def get_entities(
        self,
        entity_name: str,
        urns: List[str],
        aspects: List[str],
        with_system_metadata: bool = False,
    ) -> Dict[str, Dict[str, Tuple[_Aspect, None]]]:
        if aspects[0] != StatusClass.ASPECT_NAME:
            return {}
        found: Dict[str, Dict[str, Tuple[_Aspect, None]]] = {}
        for urn in urns:
            status = self.aspects.get((urn, StatusClass.ASPECT_NAME))
            if isinstance(status, StatusClass):
                removed = status.removed or urn in self.soft_deleted
                entity: Dict[str, Tuple[_Aspect, None]] = {
                    StatusClass.ASPECT_NAME: (StatusClass(removed=removed), None)
                }
                for name in aspects[1:]:
                    aspect = self.aspects.get((urn, name))
                    if aspect is not None:
                        entity[name] = (aspect, None)
                found[urn] = entity
        return found

    def write(self, workunits: List[MetadataWorkUnit]) -> None:
        for wu in workunits:
            if isinstance(wu.metadata, MetadataChangeProposalWrapper):
                assert wu.metadata.entityUrn and wu.metadata.aspect
                self.aspects[
                    (wu.metadata.entityUrn, wu.metadata.aspect.ASPECT_NAME)
                ] = wu.metadata.aspect


class _Run(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    source: MicroStrategySource
    workunits: List[MetadataWorkUnit]


class _FirstRun(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    server: _MicroStrategy
    datahub: _DataHub
    source: MicroStrategySource


def _run(
    graph: Optional[MagicMock],
    server: _MicroStrategy,
    run_id: str,
    **overrides: object,
) -> _Run:
    with ExitStack() as stack:
        for context in server.patches():
            stack.enter_context(context)
        ctx = PipelineContext(
            run_id=run_id, pipeline_name="microstrategy-test", graph=graph
        )
        source = MicroStrategySource(
            MicroStrategyConfig.model_validate({**CONFIG, **overrides}), ctx
        )
        workunits = list(source.get_workunits())
        source.close()
        for _, committable in ctx.get_committables():
            committable.commit()
    assert server.unexpected_requests == []
    return _Run(source=source, workunits=workunits)


def _stale_urns(source: MicroStrategySource) -> Set[str]:
    assert source.stale_entity_removal_handler is not None
    checkpoint = source.state_provider.get_current_checkpoint(
        source.stale_entity_removal_handler.job_id
    )
    assert checkpoint is not None
    assert isinstance(checkpoint.state, GenericCheckpointState)
    return set(checkpoint.state.urns)


def _soft_deleted_urns(workunits: List[MetadataWorkUnit]) -> Set[str]:
    return {
        wu.get_urn()
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, StatusClass)
        and wu.metadata.aspect.removed
    }


def _aspects(
    workunits: List[MetadataWorkUnit], urn: str, aspect_type: Type[_Aspect]
) -> List[_Aspect]:
    return [
        wu.metadata.aspect
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and wu.metadata.entityUrn == urn
        and isinstance(wu.metadata.aspect, aspect_type)
    ]


def _stamped_urns(workunits: List[MetadataWorkUnit]) -> List[str]:
    return [
        wu.get_urn()
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and MSTR_PROP_FINGERPRINT
        in (getattr(wu.metadata.aspect, "customProperties", None) or {})
    ]


def _first_run(graph: MagicMock, **overrides: object) -> _FirstRun:
    server = _MicroStrategy()
    datahub = _DataHub(graph)
    first = _run(graph, server, "run-1", **overrides)
    datahub.write(first.workunits)
    server.definition_reads.clear()
    server.report_definition_reads.clear()
    return _FirstRun(server=server, datahub=datahub, source=first.source)


def test_unchanged_objects_are_skipped_and_kept(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    datahub = _DataHub(mock_datahub_graph)

    first = _run(mock_datahub_graph, server, "run-1")
    datahub.write(first.workunits)
    assert sorted(server.definition_reads) == ["dash-1", "dash-2"]
    assert server.report_definition_reads == ["report-1"]
    assert server.report_sql_views == 1
    (dashboard_info,) = _aspects(first.workunits, DASH_1_URN, DashboardInfoClass)
    assert isinstance(dashboard_info, DashboardInfoClass)
    assert dashboard_info.customProperties[MSTR_PROP_FINGERPRINT]
    instances = server.dossier_instances

    second = _run(mock_datahub_graph, server, "run-2")

    assert sorted(server.definition_reads) == ["dash-1", "dash-2"]
    assert server.dossier_instances == instances
    assert server.report_definition_reads == ["report-1"]
    assert server.report_sql_views == 1
    assert second.source.report.dashboards_skipped_unchanged == 2
    assert second.source.report.reports_skipped_unchanged == 1
    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)
    assert (
        set(second.source._usage_targets)
        == set(first.source._usage_targets)
        == {
            "DASH-1",
            "DASH-2",
            "REPORT-1",
        }
    )
    assert second.source._usage_targets == first.source._usage_targets


@pytest.mark.parametrize("field", ["version", "dateModified"])
def test_changed_dashboard_alone_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    field: str,
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("dash-2", field)

    second = _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-2"]
    assert second.source.report.dashboards_skipped_unchanged == 1
    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)


def test_changed_report_reads_the_dashboard_using_it(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("report-1")

    second = _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-1"]
    assert first.server.report_definition_reads == ["report-1"]
    assert second.source.report.reports_skipped_unchanged == 0


def test_changed_dataset_reads_only_the_dashboards_using_it(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("ds-1")

    _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-1"]


@pytest.mark.parametrize("change", ["soft_deleted", "restamped", "missing"])
def test_dashboard_is_read_again_when_datahub_disagrees(
    mock_datahub_graph: MagicMock,  # noqa: F811
    change: str,
) -> None:
    first = _first_run(mock_datahub_graph)
    info_key = (DASH_1_URN, DashboardInfoClass.ASPECT_NAME)
    if change == "soft_deleted":
        first.datahub.soft_deleted.add(DASH_1_URN)
    elif change == "restamped":
        info = first.datahub.aspects[info_key]
        assert isinstance(info, DashboardInfoClass)
        info.customProperties[MSTR_PROP_FINGERPRINT] = "another-run"
    else:
        del first.datahub.aspects[info_key]

    _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-1"]


def test_warehouse_order_does_not_change_the_fingerprint(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    other_warehouse = {**WAREHOUSE, "id": "source-2", "name": "Other Warehouse"}
    server = _MicroStrategy()
    server.warehouses = [WAREHOUSE, other_warehouse]
    datahub = _DataHub(mock_datahub_graph)
    datahub.write(_run(mock_datahub_graph, server, "run-1").workunits)
    server.definition_reads.clear()
    server.warehouses = [other_warehouse, WAREHOUSE]

    second = _run(mock_datahub_graph, server, "run-2")

    assert server.definition_reads == []
    assert second.source.report.dashboards_skipped_unchanged == 2


def test_model_table_change_reads_everything(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, extract_model_lineage=True)
    first.server.model_tables[0]["physicalTable"] = {"tableName": "ORDERS_V2"}

    second = _run(mock_datahub_graph, first.server, "run-2", extract_model_lineage=True)

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert second.source.report.dashboards_skipped_unchanged == 0


def test_recipe_change_reads_everything(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)

    second = _run(mock_datahub_graph, first.server, "run-2", ingest_owner=False)

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert first.server.report_definition_reads == ["report-1"]
    assert second.source.report.dashboards_skipped_unchanged == 0


@pytest.mark.parametrize(
    "option",
    [
        {
            "stateful_ingestion": {
                "enabled": True,
                "remove_stale_metadata": True,
                "fail_safe_threshold": 50.0,
            }
        },
        {"timeout_seconds": 45},
        {"warehouse_lineage_sql_timeout_seconds": 45},
        {"usage_query_timeout_seconds": 45},
    ],
)
def test_runtime_only_option_change_still_skips(
    mock_datahub_graph: MagicMock,  # noqa: F811
    option: Dict[str, object],
) -> None:
    first = _first_run(mock_datahub_graph)

    _run(mock_datahub_graph, first.server, "run-2", **option)

    assert first.server.definition_reads == []


def test_untrusted_checkpoint_reads_everything(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    # Run 2 commits stale-entity state but no object checkpoint, so run 1's
    # object checkpoint no longer describes what DataHub holds.
    with patch.object(
        MicroStrategyStateHandler, "create_checkpoint", return_value=None
    ):
        second = _run(mock_datahub_graph, first.server, "run-2")
    first.datahub.write(second.workunits)
    first.server.definition_reads.clear()

    third = _run(mock_datahub_graph, first.server, "run-3")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert third.source.report.dashboards_skipped_unchanged == 0


def test_failed_change_check_reads_the_object(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    mock_datahub_graph.get_entities.side_effect = RuntimeError("graph unavailable")

    second = _run(mock_datahub_graph, first.server, "run-2")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert second.source.report.dashboards_skipped_unchanged == 0
    assert second.source.report.change_check_failures > 0
    assert [
        warning.title
        for warning in second.source.report.warnings
        if warning.title == "Unchanged-object check failed"
    ] == ["Unchanged-object check failed"]
    assert _soft_deleted_urns(second.workunits) == set()


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_report_read_without_its_sql_view_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    server = _MicroStrategy()
    server.failing_sql_views = True
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", dataset_identity=dataset_identity)
    datahub.write(first.workunits)
    assert REPORT_CHART_URN not in _stamped_urns(first.workunits)
    server.failing_sql_views = False
    server.report_definition_reads.clear()
    server.report_sql_views = 0

    second = _run(
        mock_datahub_graph, server, "run-2", dataset_identity=dataset_identity
    )

    assert server.report_definition_reads == ["report-1"]
    assert server.report_sql_views == 1
    assert second.source.report.reports_skipped_unchanged == 0
    assert _soft_deleted_urns(second.workunits) == set()


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_report_read_without_its_connection_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    server = _MicroStrategy()
    server.failing_connection = True
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", dataset_identity=dataset_identity)
    datahub.write(first.workunits)
    assert REPORT_CHART_URN not in _stamped_urns(first.workunits)
    assert REPORT_1_DATASET_URN not in _stamped_urns(first.workunits)
    server.failing_connection = False
    server.report_definition_reads.clear()

    second = _run(
        mock_datahub_graph, server, "run-2", dataset_identity=dataset_identity
    )

    assert server.report_definition_reads == ["report-1"]
    assert second.source.report.reports_skipped_unchanged == 0
    assert _soft_deleted_urns(second.workunits) == set()


def test_dashboard_read_without_visualization_details_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("dash-2")
    first.server.failing_visualizations.add("dash-2")

    second = _run(mock_datahub_graph, first.server, "run-2")
    first.datahub.write(second.workunits)

    assert first.server.definition_reads == ["dash-2"]
    assert _stamped_urns(second.workunits) == []
    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)
    first.server.failing_visualizations.clear()
    first.server.definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3")

    assert first.server.definition_reads == ["dash-2"]


@pytest.mark.parametrize("status, read_again", [(503, True), (500, False)])
def test_dashboard_with_a_transient_metric_model_failure_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    status: int,
    read_again: bool,
) -> None:
    first = _first_run(mock_datahub_graph, extract_metric_expressions=True)
    first.server.bump("dash-2")
    first.server.failing_metric_models["metric-2"] = status

    second = _run(
        mock_datahub_graph, first.server, "run-2", extract_metric_expressions=True
    )
    first.datahub.write(second.workunits)
    first.server.failing_metric_models.clear()
    first.server.definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3", extract_metric_expressions=True)

    assert first.server.definition_reads == (["dash-2"] if read_again else [])


@pytest.mark.parametrize("status, read_again", [(503, True), (500, False)])
def test_report_with_a_transient_metric_model_failure_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    status: int,
    read_again: bool,
) -> None:
    first = _first_run(mock_datahub_graph, extract_metric_expressions=True)
    first.server.bump("report-1")
    first.server.failing_metric_models["metric-1"] = status

    second = _run(
        mock_datahub_graph, first.server, "run-2", extract_metric_expressions=True
    )
    first.datahub.write(second.workunits)
    first.server.failing_metric_models.clear()
    first.server.report_definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3", extract_metric_expressions=True)

    assert first.server.report_definition_reads == (["report-1"] if read_again else [])


_SCOPED_METRICS: Dict[str, object] = {
    "emit_semantic_model_entities": True,
    "semantic_model_metric_scope": "referenced",
}


def _recording_metric_scopes(
    scopes: List[Set[str]],
) -> AbstractContextManager[object]:
    def record_scope(
        _mapper: MicroStrategySemanticModelMapper,
        referenced_object_ids: Optional[Set[str]] = None,
        **_: object,
    ) -> Iterator[MetadataWorkUnit]:
        assert referenced_object_ids is not None
        scopes.append(set(referenced_object_ids))
        return iter(())

    return patch.object(
        MicroStrategySemanticModelMapper,
        "emit",
        autospec=True,
        side_effect=record_scope,
    )


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_skipped_objects_keep_their_metrics_in_the_semantic_model_scope(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    overrides = {**_SCOPED_METRICS, "dataset_identity": dataset_identity}
    scopes: List[Set[str]] = []
    with _recording_metric_scopes(scopes):
        first = _first_run(mock_datahub_graph, **overrides)
        second = _run(mock_datahub_graph, first.server, "run-2", **overrides)

    assert first.server.definition_reads == []
    assert second.source.report.dashboards_skipped_unchanged == 2
    first_scope, second_scope = scopes
    assert normalize_object_id("metric-2") in first_scope
    assert second_scope == first_scope


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_report_pass_metrics_are_in_the_semantic_model_scope(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    scopes: List[Set[str]] = []
    with _recording_metric_scopes(scopes):
        _first_run(
            mock_datahub_graph,
            **_SCOPED_METRICS,
            dataset_identity=dataset_identity,
            extract_dashboards=False,
        )

    (scope,) = scopes
    assert normalize_object_id("metric-1") in scope


def test_per_report_scope_keeps_metrics_only_a_later_dashboard_uses(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    # dash-2's copy of ds-2 has a metric dash-1's copy lacks; dash-1 binds first.
    wider = {
        **DATASETS["ds-2"],
        "availableObjects": {
            "metrics": [{"id": "metric-2"}, {"id": "metric-3"}],
            "attributes": [],
        },
    }
    server.dashboard_datasets["dash-2"] = ["ds-2-wider"]
    scopes: List[Set[str]] = []
    with patch.dict(DATASETS, {"ds-2-wider": wider}), _recording_metric_scopes(scopes):
        _run(
            mock_datahub_graph,
            server,
            "run-1",
            **_SCOPED_METRICS,
            dataset_identity="per_report",
        )

    (scope,) = scopes
    assert normalize_object_id("metric-3") in scope


@pytest.mark.parametrize(
    ("previous_ids", "references_unknown", "kept_ids", "scope", "fails"),
    [
        pytest.param(
            ["METRIC-1"],
            False,
            ["METRIC-2", "METRIC-1"],
            {"METRIC-1"},
            False,
            id="tracked",
        ),
        # Only lineage was missed: this read's own list replaces the untracked one.
        pytest.param(None, False, ["METRIC-2"], set(), False, id="untracked"),
        # Neither read knows the references, so nothing may be soft-deleted.
        pytest.param(None, True, None, set(), True, id="untracked-and-unknown"),
    ],
)
def test_partial_read_keeps_the_metric_references_of_its_last_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
    previous_ids: Optional[List[str]],
    references_unknown: bool,
    kept_ids: Optional[List[str]],
    scope: Set[str],
    fails: bool,
) -> None:
    source = _first_run(mock_datahub_graph, **_SCOPED_METRICS).source
    source._referenced_object_ids = set()
    source._metric_references_unknown = False
    draft = CheckpointDraft(
        referenced_object_ids=["METRIC-2"], references_unknown=references_unknown
    )

    source._keep_previous_urns(
        draft, ObjectCheckpoint(referenced_object_ids=previous_ids)
    )

    assert draft.referenced_object_ids == kept_ids
    assert source._referenced_object_ids == scope
    assert source._metric_references_unknown == fails


def test_lineage_incomplete_object_stops_keeping_all_metrics_after_one_run(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    source = _first_run(mock_datahub_graph, **_SCOPED_METRICS).source
    recorded: List[CheckpointDraft] = []

    def read(previous: ObjectCheckpoint) -> None:
        source._referenced_object_ids = set()
        source._metric_references_unknown = False
        source._finish_read(
            CheckpointDraft(
                outcome=MicroStrategyReadOutcome.INCOMPLETE,
                referenced_object_ids=["METRIC-2"],
            ),
            previous,
            lambda _previous: None,
            recorded.append,
        )

    # The last record predates reference tracking.
    read(ObjectCheckpoint(referenced_object_ids=None))
    assert not source._metric_references_unknown
    assert recorded[-1].referenced_object_ids == ["METRIC-2"]

    # The next run, still missing lineage, trusts the list the first one recorded.
    read(recorded[-1].to_object_checkpoint())
    assert not source._metric_references_unknown
    assert source._referenced_object_ids == {"METRIC-2"}


@pytest.mark.parametrize(
    ("outcome", "references_unknown", "fails"),
    [
        (MicroStrategyReadOutcome.FAILED, False, True),
        (MicroStrategyReadOutcome.INCOMPLETE, True, True),
        # Only lineage was missed; the metrics it uses were all read.
        (MicroStrategyReadOutcome.INCOMPLETE, False, False),
        (MicroStrategyReadOutcome.COMPLETE, False, False),
    ],
)
def test_unread_object_without_a_record_keeps_metrics_when_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
    outcome: MicroStrategyReadOutcome,
    references_unknown: bool,
    fails: bool,
) -> None:
    # Its metrics were never noted, so the scope cannot be trusted to soft-delete the rest.
    source = _first_run(mock_datahub_graph, **_SCOPED_METRICS).source
    source._metric_references_unknown = False

    recorded: List[CheckpointDraft] = []

    source._finish_read(
        CheckpointDraft(
            outcome=outcome,
            references_unknown=references_unknown,
            referenced_object_ids=[],
        ),
        None,
        lambda _previous: None,
        recorded.append,
    )

    # The project's earlier metrics are kept rather than the run failed.
    assert source._metric_references_unknown == fails
    # A partial reference list recorded as tracked would be trusted by the next run.
    assert bool(recorded) != fails


def test_failed_per_report_report_without_a_record_keeps_metrics_when_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    source = _first_run(
        mock_datahub_graph, dataset_identity="per_report", **_SCOPED_METRICS
    ).source
    source._metric_references_unknown = False

    source._keep_failed_report_dataset(PROJECT_ID, "never-seen-report")

    assert source._metric_references_unknown


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_unread_report_definition_on_a_first_run_keeps_metrics_when_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    server = _MicroStrategy()
    server.failing_report_api.add("report-1")

    run = _run(
        mock_datahub_graph,
        server,
        "run-1",
        dataset_identity=dataset_identity,
        **_SCOPED_METRICS,
    )

    # Nothing records which metrics the report uses, so none may be soft-deleted.
    assert run.source._metric_references_unknown


def test_lineage_incomplete_first_read_of_a_report_dataset_is_recorded_when_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    with patch.object(
        MicroStrategySource, "_report_dataset_incomplete", return_value=True
    ):
        source = _run(
            mock_datahub_graph,
            _MicroStrategy(),
            "run-1",
            dataset_identity="per_report",
            **_SCOPED_METRICS,
        ).source

    current = source.state_provider.get_current_checkpoint(
        JobId(MSTR_UNCHANGED_OBJECTS_JOB_ID)
    )
    assert current is not None
    assert isinstance(current.state, MicroStrategyCheckpointState)
    assert current.state.report_datasets.get(normalize_object_id(PROJECT_ID))
    assert "Kept Object Without Metric References" not in {
        warning.title for warning in source.report.warnings
    }


def test_read_with_unknown_references_records_none() -> None:
    draft = CheckpointDraft(referenced_object_ids=["METRIC-1"])
    draft.mark_references_unknown()

    # A partial list would look complete to the next run.
    assert draft.to_object_checkpoint().referenced_object_ids is None
    assert draft.to_report_dataset_checkpoint().referenced_object_ids is None


def test_unread_object_without_a_record_is_not_a_failure_when_not_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    source = _first_run(mock_datahub_graph).source
    failures_before = len(source.report.failures)

    source._finish_read(
        CheckpointDraft(outcome=MicroStrategyReadOutcome.FAILED),
        None,
        lambda _previous: None,
        lambda _draft: None,
    )

    assert len(source.report.failures) == failures_before


def test_checkpoints_track_metric_references_only_when_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    def dashboard_references(**overrides: object) -> Optional[List[str]]:
        source = _first_run(mock_datahub_graph, **overrides).source
        current = source.state_provider.get_current_checkpoint(
            JobId(MSTR_UNCHANGED_OBJECTS_JOB_ID)
        )
        assert current is not None
        assert isinstance(current.state, MicroStrategyCheckpointState)
        record = current.state.dashboards[normalize_object_id(PROJECT_ID)]["DASH-2"]
        return record.referenced_object_ids

    assert dashboard_references() is None
    assert dashboard_references(**_SCOPED_METRICS) == ["METRIC-2"]


def test_per_report_shared_report_keeps_every_dashboard(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    server = first.server

    unchanged = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")
    assert server.definition_reads == []
    assert unchanged.source.report.report_datasets_skipped_unchanged == 3
    assert _stale_urns(unchanged.source) == _stale_urns(first.source)

    server.bump("dash-2")
    changed = _run(mock_datahub_graph, server, "run-3", dataset_identity="per_report")

    # ds-2 is re-emitted from dash-2, so dash-1 is read too for its share.
    assert sorted(server.definition_reads) == ["dash-1", "dash-2"]
    assert changed.source.report.dashboards_skipped_unchanged == 0
    assert changed.source.report.report_datasets_skipped_unchanged == 2
    (properties,) = _aspects(
        changed.workunits, REPORT_DATASET_2_URN, DatasetPropertiesClass
    )
    assert isinstance(properties, DatasetPropertiesClass)
    dashboard_ids = properties.customProperties["microstrategyDashboardIds"]
    assert sorted(dashboard_ids.split(",")) == ["dash-1", "dash-2"]
    (schema,) = _aspects(changed.workunits, REPORT_DATASET_2_URN, SchemaMetadataClass)
    assert isinstance(schema, SchemaMetadataClass)
    assert "Cost Pct" in {field.fieldPath for field in schema.fields}
    assert _soft_deleted_urns(changed.workunits) == set()
    assert _stale_urns(changed.source) == _stale_urns(first.source)


def test_per_report_dataset_gaining_a_dashboard_reads_its_other_dashboards(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.dashboard_datasets["dash-1"] = ["ds-1"]
    server.dashboard_visualizations["dash-1"] = DASHBOARD_VISUALIZATIONS["dash-1"][:1]
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", dataset_identity="per_report")
    datahub.write(first.workunits)
    server.definition_reads.clear()
    server.bump("dash-2")
    server.dashboard_datasets["dash-2"] = ["ds-2", "ds-1"]

    second = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")

    # ds-1 only turns out to change once dash-2 is read.
    assert server.definition_reads == ["dash-2", "dash-1"]
    assert second.source.report.dashboards_skipped_unchanged == 0
    (properties,) = _aspects(
        second.workunits, REPORT_DATASET_1_URN, DatasetPropertiesClass
    )
    assert isinstance(properties, DatasetPropertiesClass)
    dashboard_ids = properties.customProperties["microstrategyDashboardIds"]
    assert sorted(dashboard_ids.split(",")) == ["dash-1", "dash-2"]
    assert _soft_deleted_urns(second.workunits) == set()


def test_per_report_dataset_drops_a_dashboard_that_stopped_using_it(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.dashboard_datasets["dash-2"] = ["ds-2", "ds-1"]
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", dataset_identity="per_report")
    datahub.write(first.workunits)
    server.bump("dash-2")
    server.dashboard_datasets["dash-2"] = ["ds-2"]

    second = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")

    (properties,) = _aspects(
        second.workunits, REPORT_DATASET_1_URN, DatasetPropertiesClass
    )
    assert isinstance(properties, DatasetPropertiesClass)
    assert properties.customProperties["microstrategyDashboardIds"] == "dash-1"
    assert _soft_deleted_urns(second.workunits) == set()


def test_per_report_report_leaving_the_report_pass_is_dropped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    assert REPORT_1_DATASET_URN in _stale_urns(first.source)
    first.server.bump("dash-1")
    first.server.dependencies = {}

    second = _run(
        mock_datahub_graph, first.server, "run-2", dataset_identity="per_report"
    )
    full = _run(
        mock_datahub_graph,
        first.server,
        "run-3",
        dataset_identity="per_report",
        skip_unchanged_objects=False,
    )

    assert REPORT_1_DATASET_URN not in _stale_urns(second.source)
    assert _stale_urns(second.source) == _stale_urns(full.source)


def test_per_report_without_dashboards_skips_unchanged_reports(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    options: Dict[str, object] = {
        "dataset_identity": "per_report",
        "extract_dashboards": False,
    }
    first = _first_run(mock_datahub_graph, **options)

    unchanged = _run(mock_datahub_graph, first.server, "run-2", **options)
    assert first.server.report_definition_reads == []
    assert unchanged.source.report.report_datasets_skipped_unchanged == 1
    assert _stale_urns(unchanged.source) == _stale_urns(first.source)

    first.server.bump("report-1")
    _run(mock_datahub_graph, first.server, "run-3", **options)
    assert first.server.report_definition_reads == ["report-1"]


def test_per_report_dataset_skips_when_search_and_object_dates_differ(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.objects["report-1"]["dateModified"] = "2026-01-01T00:00:01.000+0000"
    server.search_report_fields = {"dateModified": "2026-01-01T00:00:00.000+0000"}
    options: Dict[str, object] = {
        "dataset_identity": "per_report",
        "extract_dashboards": False,
    }
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", **options)
    datahub.write(first.workunits)
    assert server.report_definition_reads == ["report-1"]
    server.report_definition_reads.clear()

    second = _run(mock_datahub_graph, server, "run-2", **options)

    assert server.report_definition_reads == []
    assert second.source.report.report_datasets_skipped_unchanged == 1


def test_failed_run_keeps_objects_it_did_not_reach(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.failing_search = True

    second = _run(mock_datahub_graph, first.server, "run-2")
    assert second.source.report.failures
    first.server.failing_search = False

    third = _run(mock_datahub_graph, first.server, "run-3")

    assert first.server.definition_reads == []
    assert third.source.report.dashboards_skipped_unchanged == 2
    assert _stale_urns(third.source) == _stale_urns(first.source)


def test_default_run_does_not_stamp_or_checkpoint() -> None:
    server = _MicroStrategy()

    run = _run(None, server, "run-1", stateful_ingestion={"enabled": False})

    assert _stamped_urns(run.workunits) == []
    assert run.source.report.dashboards_skipped_unchanged == 0
    assert any(
        "skip_unchanged_objects is ignored" in str(warning)
        for warning in run.source.report.warnings
    )


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_stale_removal_without_skipping_writes_no_object_state(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    _DataHub(mock_datahub_graph)

    run = _run(
        mock_datahub_graph,
        _MicroStrategy(),
        "run-1",
        skip_unchanged_objects=False,
        dataset_identity=dataset_identity,
    )

    assert _stamped_urns(run.workunits) == []
    assert (
        run.source.state_provider.get_current_checkpoint(
            JobId(MSTR_UNCHANGED_OBJECTS_JOB_ID)
        )
        is None
    )


def test_fingerprint_excluded_fields_are_config_fields() -> None:
    assert set(MicroStrategyConfig.model_fields) >= FINGERPRINT_EXCLUDED_CONFIG_FIELDS


def _break_read(server: _MicroStrategy, failure: str) -> None:
    if failure == "dashboard":
        server.bump("dash-2")
        server.failing_definitions.add("dash-2")
        return
    server.bump("report-1")
    if failure == "report_unexpected":
        server.failing_report_definitions.add("report-1")
    else:
        server.failing_report_api.add("report-1")


def _repair_reads(server: _MicroStrategy) -> None:
    server.failing_definitions.clear()
    server.failing_report_definitions.clear()
    server.failing_report_api.clear()
    server.definition_reads.clear()
    server.report_definition_reads.clear()


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
@pytest.mark.parametrize("failure", ["dashboard", "report_unexpected", "report_api"])
def test_failed_read_keeps_its_last_read_and_is_retried(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
    failure: str,
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity=dataset_identity)
    _break_read(first.server, failure)

    second = _run(
        mock_datahub_graph, first.server, "run-2", dataset_identity=dataset_identity
    )
    first.datahub.write(second.workunits)

    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)
    _repair_reads(first.server)

    third = _run(
        mock_datahub_graph, first.server, "run-3", dataset_identity=dataset_identity
    )
    full = _run(
        mock_datahub_graph,
        first.server,
        "run-4",
        dataset_identity=dataset_identity,
        skip_unchanged_objects=False,
    )

    if failure == "dashboard":
        assert "dash-2" in first.server.definition_reads
    else:
        assert "report-1" in first.server.report_definition_reads
    assert _stale_urns(third.source) == _stale_urns(full.source)


def _fail_after_emitting(method: str) -> AbstractContextManager[object]:
    original = getattr(MicroStrategySource, method)

    def failing(*args: object, **kwargs: object) -> Iterator[MetadataWorkUnit]:
        yield from original(*args, **kwargs)
        raise RuntimeError("failed after the stamp was written")

    return patch.object(MicroStrategySource, method, failing)


@pytest.mark.parametrize("max_workers", [1, 4])
@pytest.mark.parametrize(
    "method, urn, aspect_type, reads",
    [
        ("_process_dashboard", DASH_1_URN, DashboardInfoClass, "definition_reads"),
        (
            "_emit_prefetched_report_object",
            REPORT_CHART_URN,
            ChartInfoClass,
            "report_definition_reads",
        ),
    ],
)
def test_object_whose_read_failed_after_writing_its_stamp_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    method: str,
    urn: str,
    aspect_type: Type[_Aspect],
    reads: str,
    max_workers: int,
) -> None:
    first = _first_run(mock_datahub_graph)
    del first.datahub.aspects[(urn, aspect_type.ASPECT_NAME)]

    with _fail_after_emitting(method):
        second = _run(
            mock_datahub_graph, first.server, "run-2", max_workers=max_workers
        )
    first.datahub.write(second.workunits)

    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)
    getattr(first.server, reads).clear()

    third = _run(mock_datahub_graph, first.server, "run-3", max_workers=max_workers)

    assert getattr(first.server, reads)
    assert not third.source.report.failures
    assert _stale_urns(third.source) == _stale_urns(first.source)


def test_per_report_failed_only_embedder_keeps_the_dataset(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.dashboard_datasets["dash-1"] = ["ds-1"]
    server.dashboard_visualizations["dash-1"] = DASHBOARD_VISUALIZATIONS["dash-1"][:1]
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", dataset_identity="per_report")
    datahub.write(first.workunits)
    server.bump("dash-2")
    server.failing_definitions.add("dash-2")

    second = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")

    assert REPORT_DATASET_2_URN in _stale_urns(first.source)
    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)
    assert REPORT_DATASET_2_URN not in _stamped_urns(second.workunits)


def test_per_report_dataset_with_a_failed_embedder_is_not_stamped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    _break_read(first.server, "dashboard")

    second = _run(
        mock_datahub_graph, first.server, "run-2", dataset_identity="per_report"
    )

    assert REPORT_DATASET_2_URN not in _stamped_urns(second.workunits)


def test_per_report_enrichment_error_keeps_the_last_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    first.server.bump("report-1")

    with patch.object(
        MicroStrategySource, "_enrich_report_dataset", side_effect=RuntimeError("x")
    ):
        second = _run(
            mock_datahub_graph, first.server, "run-2", dataset_identity="per_report"
        )
    first.datahub.write(second.workunits)

    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)
    first.server.report_definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3", dataset_identity="per_report")

    assert "report-1" in first.server.report_definition_reads


def test_per_report_emit_failure_keeps_the_last_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    first.server.bump("dash-2")

    with patch.object(
        MicroStrategySource,
        "_report_dataset_entry_workunits",
        side_effect=RuntimeError("emit failed"),
    ):
        second = _run(
            mock_datahub_graph, first.server, "run-2", dataset_identity="per_report"
        )

    assert second.source.report.failures
    assert _stale_urns(second.source) == _stale_urns(first.source)


@pytest.mark.parametrize("removal", ["deleted", "denied"])
def test_missing_dashboard_is_soft_deleted_and_the_rest_kept(
    mock_datahub_graph: MagicMock,  # noqa: F811
    removal: str,
) -> None:
    first = _first_run(mock_datahub_graph)
    overrides: Dict[str, object] = {}
    if removal == "deleted":
        del first.server.dashboards["dash-2"]
    else:
        overrides["dashboard_pattern"] = {"deny": ["Cost Review"]}

    second = _run(mock_datahub_graph, first.server, "run-2", **overrides)

    soft_deleted = _soft_deleted_urns(second.workunits)
    assert DASH_2_URN in soft_deleted
    assert DASH_1_URN not in soft_deleted
    assert REPORT_CHART_URN not in soft_deleted
    assert DASH_2_URN not in _stale_urns(second.source)
    assert DASH_1_URN in _stale_urns(second.source)


@pytest.mark.parametrize("change", ["soft_deleted", "no_entry"])
@pytest.mark.parametrize(
    ("urn", "reads"),
    [
        (DASH_1_VIZ_URN, "dash-1"),
        (DASH_1_DATASET_URN, "dash-1"),
        (REPORT_CHART_URN, "report-1"),
        (REPORT_SOURCE_URN, "report-1"),
    ],
)
def test_object_is_read_again_when_a_tracked_entity_is_gone(
    mock_datahub_graph: MagicMock,  # noqa: F811
    urn: str,
    reads: str,
    change: str,
) -> None:
    first = _first_run(mock_datahub_graph)
    if change == "soft_deleted":
        first.datahub.soft_deleted.add(urn)
    else:
        del first.datahub.aspects[(urn, StatusClass.ASPECT_NAME)]

    _run(mock_datahub_graph, first.server, "run-2")

    if reads == "dash-1":
        assert first.server.definition_reads == ["dash-1"]
    else:
        assert first.server.report_definition_reads == ["report-1"]


def test_per_report_dataset_is_read_again_when_its_entity_is_gone(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    first.datahub.soft_deleted.add(REPORT_DATASET_1_URN)

    second = _run(
        mock_datahub_graph, first.server, "run-2", dataset_identity="per_report"
    )

    assert first.server.definition_reads == ["dash-1"]
    assert second.source.report.report_datasets_skipped_unchanged == 2


def test_ignore_old_state_reads_everything(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)

    second = _run(
        mock_datahub_graph,
        first.server,
        "run-2",
        stateful_ingestion={
            "enabled": True,
            "remove_stale_metadata": True,
            "ignore_old_state": True,
        },
    )

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert second.source.report.dashboards_skipped_unchanged == 0


def test_skipping_works_without_stale_removal(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    options: Dict[str, object] = {
        "stateful_ingestion": {"enabled": True, "remove_stale_metadata": False}
    }
    first = _first_run(mock_datahub_graph, **options)

    second = _run(mock_datahub_graph, first.server, "run-2", **options)

    assert first.server.definition_reads == []
    assert second.source.report.dashboards_skipped_unchanged == 2


def test_run_that_did_not_skip_leaves_nothing_to_skip(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, skip_unchanged_objects=False)

    second = _run(mock_datahub_graph, first.server, "run-2")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert second.source.report.dashboards_skipped_unchanged == 0


def _rename_dash_2(server: _MicroStrategy) -> None:
    server.dashboards["dash-2"]["name"] = "Renamed Review"


def _reown_dash_2(server: _MicroStrategy) -> None:
    server.dashboards["dash-2"]["owner"] = {"username": "other_owner"}


def _certify_dash_2(server: _MicroStrategy) -> None:
    server.dashboards["dash-2"]["certifiedInfo"] = {"certified": True}


def _move_dash_2(server: _MicroStrategy) -> None:
    server.dashboards["dash-2"]["ancestors"] = [{"id": "folder-9", "name": "Archive"}]


@pytest.mark.parametrize(
    "mutate", [_rename_dash_2, _reown_dash_2, _certify_dash_2, _move_dash_2]
)
def test_dashboard_inputs_read_the_dashboard_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    mutate: Callable[[_MicroStrategy], None],
) -> None:
    first = _first_run(mock_datahub_graph)
    mutate(first.server)

    _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-2"]


def test_moved_dependency_reads_the_dashboard_using_it(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.objects["report-1"]["ancestors"] = [
        {"id": "folder-9", "name": "Archive"}
    ]

    _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-1"]
    assert first.server.report_definition_reads == ["report-1"]


def test_warehouse_database_name_change_reads_everything(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.warehouses = [
        {**WAREHOUSE, "database": {**WAREHOUSE["database"], "name": "OTHER_DB"}}  # type: ignore[dict-item]
    ]

    _run(mock_datahub_graph, first.server, "run-2")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]


def test_connector_version_change_reads_everything(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)

    with patch(
        "datahub.ingestion.source.microstrategy.incremental.__version__", "other"
    ):
        _run(mock_datahub_graph, first.server, "run-2")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]


def test_source_cube_of_a_report_reads_the_report_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.report_source_id = "ds-1"
    datahub = _DataHub(mock_datahub_graph)
    datahub.write(_run(mock_datahub_graph, server, "run-1").workunits)
    server.report_definition_reads.clear()
    server.bump("ds-1")

    _run(mock_datahub_graph, server, "run-2")
    assert server.report_definition_reads == ["report-1"]

    server.report_definition_reads.clear()
    del server.objects["ds-1"]

    _run(mock_datahub_graph, server, "run-3")
    assert server.report_definition_reads == ["report-1"]


STORE_CUBE_URN = (
    "urn:li:dataset:(urn:li:dataPlatform:microstrategy,prod.project-1.ds-3,PROD)"
)


def _store_cube_server() -> _MicroStrategy:
    # A cube no dossier embeds: only the view report built on it registers it.
    server = _MicroStrategy()
    server.objects["ds-3"] = {
        "id": "ds-3",
        "name": "Store Cube",
        "subtype": "776",
        "type": "3",
        "version": "DS-3-V1",
        "ancestors": [{"id": "folder-2", "name": "Data"}],
    }
    server.report_source_id = "ds-3"
    return server


def test_changed_cube_only_a_view_report_reads_is_read_again_not_removed(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _store_cube_server()
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", dataset_identity="per_report")
    datahub.write(first.workunits)
    assert STORE_CUBE_URN in _stale_urns(first.source)
    server.report_definition_reads.clear()
    server.bump("ds-3")

    second = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")

    assert server.report_definition_reads == ["report-1"]
    assert STORE_CUBE_URN not in _soft_deleted_urns(second.workunits)
    assert STORE_CUBE_URN in _stale_urns(second.source)


def test_cube_no_report_reads_any_more_is_not_kept(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _store_cube_server()
    datahub = _DataHub(mock_datahub_graph)
    datahub.write(
        _run(
            mock_datahub_graph, server, "run-1", dataset_identity="per_report"
        ).workunits
    )
    server.report_source_id = None
    server.bump("report-1")

    server.report_definition_reads.clear()
    second = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")

    assert server.report_definition_reads == ["report-1"]
    assert STORE_CUBE_URN not in _stale_urns(second.source)


@pytest.mark.parametrize(
    "failure, status",
    [
        ("failing_report_definitions", None),
        ("failing_report_api", None),
        # A refused read repeats every run, but the cube's reader is still unknown.
        ("failing_report_api", 403),
        ("failing_report_api", 500),
    ],
)
def test_cube_whose_only_reader_failed_is_kept(
    mock_datahub_graph: MagicMock,  # noqa: F811
    failure: str,
    status: Optional[int],
) -> None:
    server = _store_cube_server()
    server.report_api_status = status
    datahub = _DataHub(mock_datahub_graph)
    datahub.write(
        _run(
            mock_datahub_graph, server, "run-1", dataset_identity="per_report"
        ).workunits
    )
    server.bump("ds-3")
    # An unexpected error and a timeout on the definition read both fail it.
    getattr(server, failure).add("report-1")

    second = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")

    assert STORE_CUBE_URN not in _soft_deleted_urns(second.workunits)
    assert STORE_CUBE_URN in _stale_urns(second.source)


def test_change_check_failures_read_the_objects(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    mock_datahub_graph.get_entities.side_effect = RuntimeError("graph unavailable")

    second = _run(mock_datahub_graph, first.server, "run-2")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert second.source.report.change_check_failures > 0
    assert _soft_deleted_urns(second.workunits) == set()


def test_report_dataset_check_failure_emits_the_dataset(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")

    def fail_for_report_dataset(
        entity_name: str, urns: List[str], aspects: List[str]
    ) -> object:
        if REPORT_DATASET_1_URN in urns:
            raise RuntimeError("graph unavailable")
        return first.datahub.get_entities(entity_name, urns, aspects)

    mock_datahub_graph.get_entities.side_effect = fail_for_report_dataset

    second = _run(
        mock_datahub_graph, first.server, "run-2", dataset_identity="per_report"
    )

    assert second.source.report.change_check_failures == 1
    assert _aspects(second.workunits, REPORT_DATASET_1_URN, DatasetPropertiesClass)


def test_lost_authentication_during_a_change_check_aborts_the_run(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    mock_datahub_graph.get_entities.side_effect = MicroStrategyAuthError("expired")

    second = _run(mock_datahub_graph, first.server, "run-2")

    assert second.source.report.failures
    assert first.server.definition_reads == []


@pytest.mark.parametrize("skip_unchanged_objects", [True, False])
def test_oversized_checkpoint_warns(
    mock_datahub_graph: MagicMock,  # noqa: F811
    skip_unchanged_objects: bool,
) -> None:
    _DataHub(mock_datahub_graph)

    with patch.object(MicroStrategyStateHandler, "is_too_large", return_value=True):
        run = _run(
            mock_datahub_graph,
            _MicroStrategy(),
            "run-1",
            skip_unchanged_objects=skip_unchanged_objects,
        )

    assert "Unchanged-object checkpoint too large" in [
        warning.title for warning in run.source.report.warnings
    ]


@pytest.mark.parametrize(("max_size", "too_large"), [(100, True), (10**6, False)])
def test_checkpoint_size_limit(max_size: int, too_large: bool) -> None:
    provider = MagicMock()
    provider.is_stateful_ingestion_configured.return_value = True
    provider.stateful_ingestion_config.max_checkpoint_state_size = max_size
    handler = MicroStrategyStateHandler(
        provider,
        MicroStrategyConfig.model_validate(CONFIG),
        MicroStrategyReport(),
        "pipeline",
        "run-1",
        None,
    )
    state = MicroStrategyCheckpointState()
    for index in range(50):
        state.dashboards.setdefault("P", {})[f"D-{index}"] = ObjectCheckpoint(
            fingerprint="f" * 64, urns=[f"urn:li:dashboard:(microstrategy,d-{index})"]
        )
    provider.get_current_checkpoint.return_value = Checkpoint(
        job_name="microstrategy_unchanged_objects",
        pipeline_name="pipeline",
        run_id="run-1",
        state=state,
    )

    assert handler.is_too_large() is too_large


def test_model_tables_unavailable_reads_the_objects_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.failing_model_tables = True
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1", extract_model_lineage=True)
    datahub.write(first.workunits)
    assert _stamped_urns(first.workunits) == []
    server.failing_model_tables = False
    server.definition_reads.clear()
    server.report_definition_reads.clear()

    second = _run(mock_datahub_graph, server, "run-2", extract_model_lineage=True)

    assert sorted(server.definition_reads) == ["dash-1", "dash-2"]
    assert server.report_definition_reads == ["report-1"]
    assert second.source.report.dashboards_skipped_unchanged == 0


def test_malformed_visualization_detail_reads_the_dashboard_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.malformed_visualizations.add("dash-2")
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1")
    datahub.write(first.workunits)
    assert DASH_2_URN not in _stamped_urns(first.workunits)
    assert DASH_1_URN in _stamped_urns(first.workunits)
    server.malformed_visualizations.clear()
    server.definition_reads.clear()

    _run(mock_datahub_graph, server, "run-2")

    assert server.definition_reads == ["dash-2"]


def test_dependencies_unavailable_reads_the_dashboards_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.failing_dependencies = True
    datahub = _DataHub(mock_datahub_graph)
    first = _run(mock_datahub_graph, server, "run-1")
    datahub.write(first.workunits)
    assert DASH_1_URN not in _stamped_urns(first.workunits)
    server.failing_dependencies = False
    server.definition_reads.clear()

    _run(mock_datahub_graph, server, "run-2")

    assert sorted(server.definition_reads) == ["dash-1", "dash-2"]


def test_unreadable_checkpoint_reads_everything_and_warns_once(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    original = StateProviderWrapper.get_last_checkpoint

    def unreadable(
        self: StateProviderWrapper,
        job_id: JobId,
        checkpoint_state_class: Type[CheckpointStateBase],
    ) -> object:
        if checkpoint_state_class is MicroStrategyCheckpointState:
            raise ValueError("saved by another version")
        return original(self, job_id, checkpoint_state_class)

    with patch.object(StateProviderWrapper, "get_last_checkpoint", unreadable):
        second = _run(mock_datahub_graph, first.server, "run-2")

    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]
    assert [warning.title for warning in second.source.report.warnings].count(
        "Unchanged-object checkpoint unreadable"
    ) == 1
    assert _soft_deleted_urns(second.workunits) == set()


@pytest.mark.parametrize(
    ("stale_job", "stale_run_id", "trusted"),
    [
        (None, None, True),
        ("stale", None, False),
        ("stale", "other-run", False),
        ("stale", "run-1", True),
    ],
)
def test_saved_state_is_trusted_only_with_matching_stale_state(
    stale_job: Optional[str], stale_run_id: Optional[str], trusted: bool
) -> None:
    handler = MicroStrategyStateHandler(
        MagicMock(),
        MicroStrategyConfig.model_validate(CONFIG),
        MicroStrategyReport(),
        "pipeline",
        "run-2",
        JobId(stale_job) if stale_job else None,
    )
    last = MagicMock(run_id="run-1", state=MicroStrategyCheckpointState())
    stale = MagicMock(run_id=stale_run_id) if stale_run_id else None

    assert (handler._trusted(last, stale) is not None) is trusted


def test_checkpoint_state_normalizes_ids_and_urns() -> None:
    state = MicroStrategyCheckpointState.model_validate(
        {
            "dashboards": {
                "Project-1": {
                    "Dash-1": {
                        "fingerprint": "f",
                        "urns": ["urn:b", "urn:a", "urn:b"],
                        "referenced_object_ids": ["metric-b", "Metric-a", "METRIC-B"],
                    }
                }
            }
        }
    )

    record = state.dashboards["PROJECT-1"]["DASH-1"]
    assert record.urns == ["urn:a", "urn:b"]
    assert record.referenced_object_ids == ["METRIC-A", "METRIC-B"]


def test_report_dataset_plan_marks_what_must_be_emitted() -> None:
    plan = ReportDatasetPlan(
        previous_dashboards={
            "DASH-1": ObjectCheckpoint(dependency_ids=["REPORT-1"]),
            "DASH-2": ObjectCheckpoint(),
        },
        previous_reports={
            "REPORT-1": ReportDatasetCheckpoint(
                dashboard_ids=["DASH-1", "DASH-2"], from_report_pass=False
            ),
            "REPORT-2": ReportDatasetCheckpoint(from_report_pass=True),
            "REPORT-3": ReportDatasetCheckpoint(dashboard_ids=["DASH-2"]),
        },
        candidates=["DASH-1", "DASH-2"],
        unchanged={"DASH-1"},
    )

    plan.mark_reports_of_changed_dashboards()
    assert plan.dirty == {"REPORT-1", "REPORT-3"}
    assert plan.dashboards_to_read() == {"DASH-1"}
    assert plan.embedders("REPORT-1") == {"DASH-1", "DASH-2"}

    assert plan.read_in_report_pass("REPORT-2") is False
    assert plan.read_in_report_pass("REPORT-4") is True
    plan.mark_reports_left_report_pass()
    assert "REPORT-2" not in plan.dirty
    assert plan.emits("REPORT-4")
    assert not plan.emits("REPORT-2")
    kept = plan.kept_reports()
    assert set(kept) == {"REPORT-2"}
    # A kept dataset keeps the readers and origin it was last recorded with.
    assert kept["REPORT-2"] == ReportDatasetCheckpoint(from_report_pass=True)


def test_report_dataset_plan_drops_a_report_that_left_the_report_pass() -> None:
    plan = ReportDatasetPlan(
        previous_dashboards={},
        previous_reports={"REPORT-2": ReportDatasetCheckpoint(from_report_pass=True)},
        candidates=[],
        unchanged=set(),
    )

    plan.mark_reports_left_report_pass()

    assert plan.emits("REPORT-2")
    assert plan.kept_reports() == {}


def test_kept_cube_keeps_the_readers_this_run_saw() -> None:
    plan = ReportDatasetPlan(
        previous_dashboards={},
        previous_reports={
            "CUBE-1": ReportDatasetCheckpoint(
                reader_report_ids=["REPORT-OLD", "REPORT-SKIPPED"]
            ),
            "REPORT-OLD": ReportDatasetCheckpoint(from_report_pass=True),
            "REPORT-SKIPPED": ReportDatasetCheckpoint(from_report_pass=True),
        },
        candidates=[],
        unchanged=set(),
    )
    # REPORT-OLD was re-read and no longer reads the cube; REPORT-NEW does.
    plan.dirty.add("REPORT-OLD")
    plan.note_registered_readers("CUBE-1", {"REPORT-NEW"})

    assert plan.kept_reports()["CUBE-1"].reader_report_ids == [
        "REPORT-NEW",
        "REPORT-SKIPPED",
    ]


def test_kept_cube_keeps_a_reader_whose_read_failed() -> None:
    plan = ReportDatasetPlan(
        previous_dashboards={},
        previous_reports={
            "CUBE-1": ReportDatasetCheckpoint(reader_report_ids=["REPORT-FAILED"]),
            "REPORT-FAILED": ReportDatasetCheckpoint(from_report_pass=True),
        },
        candidates=[],
        unchanged=set(),
    )
    # Re-read this run, but its read failed, so it never registered the cube.
    plan.dirty.add("REPORT-FAILED")
    plan.note_failed_readers({"REPORT-FAILED"})

    assert plan.kept_reports()["CUBE-1"].reader_report_ids == ["REPORT-FAILED"]


def test_cube_whose_reader_failed_is_not_treated_as_unread() -> None:
    plan = ReportDatasetPlan(
        previous_dashboards={},
        previous_reports={
            "CUBE-1": ReportDatasetCheckpoint(reader_report_ids=["REPORT-1"]),
            "REPORT-1": ReportDatasetCheckpoint(from_report_pass=True),
        },
        candidates=[],
        unchanged=set(),
    )
    plan.dirty.add("REPORT-1")
    plan.note_failed_readers({"REPORT-1"})

    plan.mark_cubes_without_readers(registered=set())

    assert "CUBE-1" not in plan.dirty


def test_cube_leaving_the_report_pass_is_kept_while_an_unchanged_reader_uses_it() -> (
    None
):
    plan = ReportDatasetPlan(
        previous_dashboards={},
        previous_reports={
            "CUBE-1": ReportDatasetCheckpoint(
                from_report_pass=True, reader_report_ids=["REPORT-1"]
            ),
            "REPORT-1": ReportDatasetCheckpoint(from_report_pass=True),
            "REPORT-2": ReportDatasetCheckpoint(from_report_pass=True),
        },
        candidates=[],
        unchanged=set(),
    )
    # Neither the cube nor REPORT-2 is in this run's search; REPORT-1 is,
    # unchanged, and still reads the cube.
    plan.reports_in_pass.add("REPORT-1")

    plan.mark_reports_left_report_pass()

    assert not plan.emits("CUBE-1")
    assert "CUBE-1" in plan.kept_reports()
    assert plan.emits("REPORT-2")


def test_stamp_check_reads_every_batch_and_skips_shared_references() -> None:
    urns = [
        f"urn:li:dataset:(urn:li:dataPlatform:microstrategy,ds-{index},PROD)"
        for index in range(ENTITY_CHECK_BATCH_SIZE + 5)
    ]
    stamp = _Stamp(urn=urns[0], aspect_class=DatasetPropertiesClass, fingerprint="fp")
    present = {
        StatusClass.ASPECT_NAME: (StatusClass(removed=False), None),
        DatasetPropertiesClass.ASPECT_NAME: (
            DatasetPropertiesClass(customProperties={MSTR_PROP_FINGERPRINT: "fp"}),
            None,
        ),
    }
    graph = MagicMock()
    graph.get_entities.side_effect = lambda _type, batch, aspects: {
        urn: present for urn in batch
    }

    assert stamped_and_present(graph, [*urns, "urn:li:tag:Measure"], stamp, LiveUrns())
    # The stamp is read with the statuses, not in a request of its own.
    assert graph.get_entities.call_count == 2
    graph.get_aspect.assert_not_called()

    last_missing = MagicMock()
    last_missing.get_entities.side_effect = lambda _type, batch, aspects: {
        urn: present for urn in batch if urn != urns[-1]
    }
    assert not stamped_and_present(last_missing, urns, stamp, LiveUrns())

    restamped = stamp.model_copy(update={"fingerprint": "other"})
    assert not stamped_and_present(graph, urns, restamped, LiveUrns())


def test_failed_embedders_keep_their_per_report_datasets_unstamped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity="per_report")
    server = first.server
    # ds-1 is only on dash-1; ds-2 is shared by dash-1 and dash-2.
    server.bump("dash-1")
    server.bump("dash-2")
    server.failing_definitions.update({"dash-1", "dash-2"})

    failed = _run(mock_datahub_graph, server, "run-2", dataset_identity="per_report")
    first.datahub.write(failed.workunits)

    assert _soft_deleted_urns(failed.workunits) == set()
    assert _stale_urns(failed.source) == _stale_urns(first.source)
    stamped = {
        urn
        for urn in _stamped_urns(failed.workunits)
        if urn in (REPORT_DATASET_1_URN, REPORT_DATASET_2_URN)
    }
    assert stamped == set()

    server.failing_definitions.clear()
    server.definition_reads.clear()
    recovered = _run(mock_datahub_graph, server, "run-3", dataset_identity="per_report")

    assert sorted(server.definition_reads) == ["dash-1", "dash-2"]
    (properties,) = _aspects(
        recovered.workunits, REPORT_DATASET_2_URN, DatasetPropertiesClass
    )
    assert isinstance(properties, DatasetPropertiesClass)
    dashboard_ids = properties.customProperties["microstrategyDashboardIds"]
    assert sorted(dashboard_ids.split(",")) == ["dash-1", "dash-2"]


def test_failed_model_lineage_index_is_not_stamped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, extract_model_lineage=True)
    first.server.bump("dash-1")
    first.server.bump("dash-2")

    with patch.object(
        MicroStrategySource,
        "build_project_model_lineage_index",
        side_effect=RuntimeError("index unavailable"),
    ):
        degraded = _run(
            mock_datahub_graph, first.server, "run-2", extract_model_lineage=True
        )
    first.datahub.write(degraded.workunits)
    first.server.definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3", extract_model_lineage=True)

    # Read without model lineage, so not skipped once the index builds again.
    assert sorted(first.server.definition_reads) == ["dash-1", "dash-2"]


# Missing dependencies leave the linked reports unknown, so any failure reads
# the dashboard again, not only a transient one.
@pytest.mark.parametrize("status, read_again", [(503, True), (403, True)])
def test_transient_enrichment_failure_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
    status: int,
    read_again: bool,
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("dash-1")
    first.server.dependency_status = status

    failed = _run(mock_datahub_graph, first.server, "run-2")
    first.datahub.write(failed.workunits)
    first.server.dependency_status = None
    first.server.definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3")

    assert ("dash-1" in first.server.definition_reads) is read_again


def test_failed_read_keeps_its_entities_without_the_fingerprint(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("dash-2")
    first.server.failing_definitions.add("dash-2")

    failed = _run(mock_datahub_graph, first.server, "run-2")

    current = failed.source.state_provider.get_current_checkpoint(
        failed.source._object_state.job_id
    )
    assert current is not None
    assert isinstance(current.state, MicroStrategyCheckpointState)
    kept = current.state.dashboards[normalize_object_id(PROJECT_ID)][
        normalize_object_id("dash-2")
    ]
    # A failed read may already have written a new stamp, so it is never skipped.
    assert kept.fingerprint is None
    assert kept.urns


def test_per_report_transient_derived_metric_failure_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    options: Dict[str, object] = {
        "dataset_identity": "per_report",
        "extract_dashboards": False,
        "extract_derived_metrics": True,
    }
    first = _first_run(mock_datahub_graph, **options)
    first.server.bump("report-1")

    def unavailable(self: MicroStrategySource, project_id: str, report_id: str) -> None:
        self._note_failure(
            project_id,
            report_id,
            MicroStrategyAPIError("unavailable", status_code=503),
        )

    with patch.object(
        MicroStrategySource, "_report_derived_metric_definitions", unavailable
    ):
        failed = _run(mock_datahub_graph, first.server, "run-2", **options)
    first.datahub.write(failed.workunits)
    first.server.report_definition_reads.clear()

    rerun = _run(mock_datahub_graph, first.server, "run-3", **options)

    assert rerun.source.report.report_datasets_skipped_unchanged == 0


def test_failed_read_without_object_state_keeps_metrics_and_does_not_fail(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.failing_definitions.add("dash-2")
    _DataHub(mock_datahub_graph)

    with _recording_metric_scopes([]):
        run = _run(
            mock_datahub_graph,
            server,
            "run-1",
            **_SCOPED_METRICS,
            skip_unchanged_objects=False,
        )

    assert "Kept Object Without Metric References" in {
        warning.title for warning in run.source.report.warnings
    }
    # Stale removal is not blocked for everything else.
    assert not run.source.report.failures


def test_unknown_references_keep_the_projects_metrics_from_the_last_run(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    source = _first_run(mock_datahub_graph, **_SCOPED_METRICS).source
    handler = source.stale_entity_removal_handler
    this_project = f"urn:li:metric:(urn:li:dataPlatform:microstrategy,{PROJECT_ID},M-1)"
    other_project = "urn:li:metric:(urn:li:dataPlatform:microstrategy,other,M-2)"
    dataset = "urn:li:dataset:(urn:li:dataPlatform:microstrategy,x.y,PROD)"
    last = MagicMock()
    last.state.urns = [this_project, other_project, dataset]

    with (
        patch.object(handler, "is_checkpointing_enabled", return_value=True),
        patch.object(handler.state_provider, "get_last_checkpoint", return_value=last),
        patch.object(handler, "add_entity_to_state") as add,
    ):
        source._keep_previous_metrics(PROJECT_ID)

    add.assert_called_once_with("metric", this_project)
    assert source.report.metrics_kept_for_unknown_references == 1


def test_changed_metric_reads_the_dashboards_using_it(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    # Editing a metric changes neither dashboard's own version.
    first.server.bump("metric-1")

    _run(mock_datahub_graph, first.server, "run-2")

    assert first.server.definition_reads == ["dash-1"]


def test_failed_linked_report_lookup_leaves_the_dashboard_unstamped(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph, include_personal_folders=False)
    first.server.bump("dash-1")

    # A failed lookup returns no object, after warning.
    with patch.object(MicroStrategySource, "_linked_report_object", return_value=None):
        second = _run(
            mock_datahub_graph,
            first.server,
            "run-2",
            include_personal_folders=False,
        )

    assert DASH_1_URN not in _stamped_urns(second.workunits)


def test_entities_found_live_are_not_checked_again() -> None:
    folder_urn = "urn:li:container:shared-folder"
    graph = MagicMock()
    graph.get_entities.side_effect = lambda entity_type, urns, aspects: {
        urn: {
            StatusClass.ASPECT_NAME: (StatusClass(removed=False),),
            DashboardInfoClass.ASPECT_NAME: (
                DashboardInfoClass(
                    title="d",
                    description="",
                    lastModified=ChangeAuditStampsClass(),
                    customProperties={MSTR_PROP_FINGERPRINT: "fp"},
                ),
            ),
        }
        for urn in urns
    }
    live_urns = LiveUrns()

    for dashboard_id in ("dash-1", "dash-2"):
        stamp = _Stamp(
            urn=f"urn:li:dashboard:(microstrategy,{dashboard_id})",
            aspect_class=DashboardInfoClass,
            fingerprint="fp",
        )
        assert stamped_and_present(graph, [folder_urn], stamp, live_urns)

    checked = [
        urn for call in graph.get_entities.call_args_list for urn in call.args[1]
    ]
    assert checked.count(folder_urn) == 1


def test_per_report_dataset_is_read_again_when_its_metric_changes(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    options: Dict[str, object] = {
        "dataset_identity": "per_report",
        "extract_dashboards": False,
    }
    first = _first_run(mock_datahub_graph, **options)
    # Editing a metric does not change the report's own version.
    first.server.bump("metric-1")

    second = _run(mock_datahub_graph, first.server, "run-2", **options)

    assert set(first.server.report_definition_reads) == {"report-1"}
    assert second.source.report.report_datasets_skipped_unchanged == 0


def test_failed_metric_search_stamps_nothing(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _MicroStrategy()
    server.failing_metric_search = True

    first = _run(mock_datahub_graph, server, "run-1")

    assert _stamped_urns(first.workunits) == []


def test_read_during_a_failed_metric_search_still_sees_a_later_metric_edit(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    first.server.bump("dash-1")
    first.server.failing_metric_search = True
    first.server.object_info_reads.clear()
    second = _run(mock_datahub_graph, first.server, "run-2")
    # No metric is looked up as a dataset while the search is down.
    assert "metric-1" not in first.server.object_info_reads
    first.datahub.write(second.workunits)
    first.server.failing_metric_search = False
    first.server.bump("metric-1")
    first.server.definition_reads.clear()

    _run(mock_datahub_graph, first.server, "run-3")

    # Nothing read during the failed search was stamped, so dash-2 is read too.
    assert "dash-1" in first.server.definition_reads


@pytest.mark.parametrize("dataset_identity", ["per_dashboard", "per_report"])
def test_failed_linked_report_lookup_keeps_its_last_read(
    mock_datahub_graph: MagicMock,  # noqa: F811
    dataset_identity: str,
) -> None:
    first = _first_run(mock_datahub_graph, dataset_identity=dataset_identity)

    with patch.object(MicroStrategySource, "_linked_report_object", return_value=None):
        second = _run(
            mock_datahub_graph,
            first.server,
            "run-2",
            dataset_identity=dataset_identity,
        )

    assert _soft_deleted_urns(second.workunits) == set()
    assert _stale_urns(second.source) == _stale_urns(first.source)


def test_urns_kept_for_a_partial_read_reach_stale_removal(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    kept_urn = "urn:li:chart:(microstrategy,prod.project-1.kept)"

    first.source._keep_previous_urns(
        CheckpointDraft(), ObjectCheckpoint(urns=[kept_urn])
    )

    assert kept_urn in _stale_urns(first.source)


def test_size_probe_counts_escaped_non_ascii(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    first = _first_run(mock_datahub_graph)
    handler = first.source._object_state
    current = handler._current()
    assert current is not None
    # Varied CJK text: json.dumps writes each character as a six-byte escape
    # that bz2 cannot fold away, unlike the one-character model_dump_json view.
    rng = random.Random(0)
    names = "".join(chr(rng.randint(0x4E00, 0x9FFF)) for _ in range(200_000))
    current.state.dashboards.setdefault("project-1", {})["big"] = ObjectCheckpoint(
        urns=[names]
    )
    stateful = handler.state_provider.stateful_ingestion_config
    assert stateful is not None
    stateful.max_checkpoint_state_size = 400_000

    assert handler.is_too_large()


@pytest.mark.parametrize("reader_change", ["source_cleared", "reader_dropped"])
def test_cube_the_report_pass_lists_is_kept_when_its_reader_leaves(
    mock_datahub_graph: MagicMock,  # noqa: F811
    reader_change: str,
) -> None:
    server = _store_cube_server()
    server.searched_report_ids = ["report-1", "ds-3"]
    datahub = _DataHub(mock_datahub_graph)
    options: Dict[str, object] = {
        "dataset_identity": "per_report",
        "extract_independent_reports": True,
    }
    datahub.write(_run(mock_datahub_graph, server, "run-1", **options).workunits)
    if reader_change == "source_cleared":
        server.report_source_id = None
        server.bump("report-1")
    else:
        server.searched_report_ids = ["ds-3"]

    second = _run(mock_datahub_graph, server, "run-2", **options)

    assert STORE_CUBE_URN not in _soft_deleted_urns(second.workunits)
    assert STORE_CUBE_URN in _stale_urns(second.source)


def test_cube_dropped_from_the_search_is_kept_while_an_unchanged_report_reads_it(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _store_cube_server()
    server.searched_report_ids = ["report-1", "ds-3"]
    datahub = _DataHub(mock_datahub_graph)
    options: Dict[str, object] = {
        "dataset_identity": "per_report",
        "extract_independent_reports": True,
    }
    datahub.write(_run(mock_datahub_graph, server, "run-1", **options).workunits)
    server.searched_report_ids = ["report-1"]

    second = _run(mock_datahub_graph, server, "run-2", **options)

    assert STORE_CUBE_URN not in _soft_deleted_urns(second.workunits)
    assert STORE_CUBE_URN in _stale_urns(second.source)


def test_cube_whose_definition_read_timed_out_is_read_again(
    mock_datahub_graph: MagicMock,  # noqa: F811
) -> None:
    server = _store_cube_server()
    datahub = _DataHub(mock_datahub_graph)
    datahub.write(
        _run(
            mock_datahub_graph, server, "run-1", dataset_identity="per_report"
        ).workunits
    )
    server.bump("ds-3")
    server.failing_cube_definition = True
    datahub.write(
        _run(
            mock_datahub_graph, server, "run-2", dataset_identity="per_report"
        ).workunits
    )
    server.failing_cube_definition = False
    server.cube_definition_reads.clear()

    _run(mock_datahub_graph, server, "run-3", dataset_identity="per_report")

    # Nothing changed since, so only a read left incomplete is read again.
    assert server.cube_definition_reads == ["ds-3"]


@pytest.mark.parametrize("identity", ["per_dashboard", "per_report"])
@pytest.mark.parametrize(
    "first_run_records, kept",
    [
        # Read last run: its record keeps the metrics it used.
        pytest.param(True, False, id="recorded"),
        # Never recorded: the metrics only it uses are unknown, so the
        # project's metrics from the last run are all kept.
        pytest.param(False, True, id="unrecorded"),
    ],
)
def test_unread_linked_report_without_a_record_keeps_metrics_when_scoped(
    mock_datahub_graph: MagicMock,  # noqa: F811
    identity: str,
    first_run_records: bool,
    kept: bool,
) -> None:
    config = {
        **_SCOPED_METRICS,
        "dataset_identity": identity,
        "include_personal_folders": False,
    }
    first = _first_run(
        mock_datahub_graph, **config, skip_unchanged_objects=first_run_records
    )
    first.server.bump("dash-1")

    with (
        patch.object(MicroStrategySource, "_linked_report_object", return_value=None),
        patch.object(MicroStrategySource, "_keep_previous_metrics") as keep,
    ):
        _run(mock_datahub_graph, first.server, "run-2", **config)

    assert (call(PROJECT_ID) in keep.call_args_list) == kept
