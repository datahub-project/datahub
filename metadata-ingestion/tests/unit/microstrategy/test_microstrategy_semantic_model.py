import logging
import threading
import time
from typing import Any, Dict, Iterator, List, Optional, Set
from unittest import mock

import pytest

from datahub.emitter.mcp_builder import ContainerKey
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.microstrategy.client import (
    MicroStrategyAPIError,
    MicroStrategyAuthError,
)
from datahub.ingestion.source.microstrategy.config import MicroStrategyConfig
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT,
)
from datahub.ingestion.source.microstrategy.lineage import (
    MicroStrategyLineageExtractor,
    WarehouseLineageContext,
)
from datahub.ingestion.source.microstrategy.microstrategy_semantic_model import (
    MicroStrategySemanticModelMapper,
)
from datahub.ingestion.source.microstrategy.models import MicroStrategyObject
from datahub.ingestion.source.microstrategy.report import MicroStrategyReport
from datahub.ingestion.source.microstrategy.spill_cache import SpillConnection
from datahub.metadata.schema_classes import (
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    ContainerClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DerivedMetricInputClass,
    ERModelRelationshipCardinalityClass,
    MetricInfoClass,
    MetricRelationshipsClass,
    MetricUpstreamsClass,
    SchemaMetadataClass,
    SemanticFieldAnnotationClass,
    SemanticFieldTypeClass,
    SemanticModelInfoClass,
    SemanticModelPropertiesClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import SchemaFieldUrn


class _ProjectKey(ContainerKey):
    project_id: str


class FakeSemanticModelClient:
    def __init__(
        self,
        *,
        metrics: Optional[List[MicroStrategyObject]] = None,
        metric_models: Optional[Dict[str, Dict[str, Any]]] = None,
        attribute_relationships: Optional[Dict[str, Dict[str, Any]]] = None,
        consolidation_models: Optional[Dict[str, Dict[str, Any]]] = None,
        search_metrics_fails: bool = False,
        metric_models_fail: bool = False,
    ) -> None:
        self._metrics = metrics or []
        self._metric_models = metric_models or {}
        self._attribute_relationships = attribute_relationships or {}
        self._consolidation_models = consolidation_models or {}
        self._search_metrics_fails = search_metrics_fails
        self._metric_models_fail = metric_models_fail
        self.metric_model_calls: List[str] = []
        self.attribute_relationship_calls: List[str] = []
        self.consolidation_calls: List[str] = []

    def search_metrics(self, project_id: str) -> Iterator[MicroStrategyObject]:
        if self._search_metrics_fails:
            raise MicroStrategyAPIError("metric search unavailable")
        return iter(self._metrics)

    def get_metric_model(
        self, project_id: str, metric_id: str, stop: object = None
    ) -> Dict[str, Any]:
        self.metric_model_calls.append(metric_id)
        if self._metric_models_fail:
            raise MicroStrategyAPIError("metric model unavailable")
        return self._metric_models.get(metric_id, {})

    def get_attribute_relationships(
        self, project_id: str, attribute_id: str
    ) -> Dict[str, Any]:
        self.attribute_relationship_calls.append(attribute_id)
        if attribute_id in self._attribute_relationships:
            return self._attribute_relationships[attribute_id]
        raise MicroStrategyAPIError(f"no fixture for {attribute_id}")

    def get_consolidation_model(
        self, project_id: str, consolidation_id: str
    ) -> Dict[str, Any]:
        self.consolidation_calls.append(consolidation_id)
        if consolidation_id in self._consolidation_models:
            return self._consolidation_models[consolidation_id]
        raise MicroStrategyAPIError(f"no fixture for {consolidation_id}")


def _config(**overrides: object) -> MicroStrategyConfig:
    base: Dict[str, object] = {
        "base_url": "https://mstr.example.com/MicroStrategyLibrary",
        "emit_semantic_model_entities": True,
    }
    base.update(overrides)
    return MicroStrategyConfig.model_validate(base)


def _mapper(
    client: FakeSemanticModelClient, **config_overrides: object
) -> MicroStrategySemanticModelMapper:
    config = _config(**config_overrides)
    report = MicroStrategyReport()
    return MicroStrategySemanticModelMapper(
        config=config,
        report=report,
        client=client,  # type: ignore[arg-type]
        lineage=MicroStrategyLineageExtractor(config, report, SpillConnection()),
    )


def _project_container_key(instance: Optional[str] = None) -> ContainerKey:
    return _ProjectKey(
        platform="microstrategy",
        instance=instance,
        env="PROD",
        project_id="project-1",
    )


def _aspects_by_urn(wus: List[MetadataWorkUnit]) -> Dict[str, Dict[str, object]]:
    out: Dict[str, Dict[str, object]] = {}
    for wu in wus:
        urn = wu.get_urn()
        aspect = wu.metadata.aspect  # type: ignore[union-attr]
        if aspect is None:
            continue
        out.setdefault(urn, {})[type(aspect).__name__] = aspect
    return out


def _attribute(
    object_id: str, name: str, description: Optional[str] = None
) -> Dict[str, Any]:
    information: Dict[str, Any] = {"objectId": object_id, "name": name}
    if description:
        information["description"] = description
    return {"information": information, "forms": []}


def _fact(object_id: str, name: str) -> Dict[str, Any]:
    return {"information": {"objectId": object_id, "name": name}}


def _table(
    table_name: str,
    attributes: List[Dict[str, Any]],
    facts: List[Dict[str, Any]],
    logical_table_id: Optional[str] = None,
    logical_table_name: Optional[str] = None,
    physical_table_name: Optional[str] = None,
) -> Dict[str, Any]:
    # The logical table (this dict's own top-level "information") and the
    # physical table it maps to (nested under "physicalTable") are distinct
    # MicroStrategy objects with distinct object ids -- the attribute
    # hierarchy API's relationshipTable refers to the logical table, and more
    # than one logical table can map to the same physical table (role-
    # playing). Defaulting the logical id/name to the table_name keeps
    # existing single-role fixtures unchanged while still exercising real,
    # distinct ids end to end.
    return {
        "information": {
            "objectId": logical_table_id or f"LGT-{table_name}",
            "name": logical_table_name or table_name,
        },
        "physicalTable": {
            "tableName": physical_table_name or table_name,
            "information": {
                "objectId": f"TBL-{physical_table_name or table_name}",
                "name": physical_table_name or table_name,
            },
        },
        "attributes": attributes,
        "facts": facts,
    }


def test_table_becomes_semantic_model_dataset_with_dimension_and_measure_fields() -> (
    None
):
    mapper = _mapper(FakeSemanticModelClient())
    model_tables = [
        _table(
            "SALES",
            attributes=[_attribute("ATTR1", "Region")],
            facts=[_fact("FACT1", "Revenue")],
        )
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:microstrategy,project-1,schema)"
    )
    assert model_urn in aspects
    info = aspects[model_urn]["SemanticModelInfoClass"]
    assert isinstance(info, SemanticModelInfoClass)
    assert info.name == "Project One"

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.SALES,PROD)"
    )
    assert dataset_urn in aspects
    assert aspects[dataset_urn]["SubTypesClass"].typeNames == [  # type: ignore[attr-defined]
        DatasetSubTypes.SEMANTIC_MODEL_DATASET
    ]
    props = aspects[dataset_urn]["SemanticModelPropertiesClass"]
    assert isinstance(props, SemanticModelPropertiesClass)
    assert props.alias == "SALES"
    assert props.semanticModel == model_urn
    dataset_props = aspects[dataset_urn]["DatasetPropertiesClass"]
    assert isinstance(dataset_props, DatasetPropertiesClass)
    assert dataset_props.name == "SALES"
    browse_path = aspects[dataset_urn]["BrowsePathsV2Class"]
    assert isinstance(browse_path, BrowsePathsV2Class)
    # A named folder, not the semanticModel urn the UI cannot name.
    assert browse_path.path[-1] == BrowsePathEntryClass(id="Semantic Model")
    model_browse_path = aspects[model_urn]["BrowsePathsV2Class"]
    assert isinstance(model_browse_path, BrowsePathsV2Class)
    assert browse_path.path[:-1] == model_browse_path.path

    schema_meta = aspects[dataset_urn]["SchemaMetadataClass"]
    assert isinstance(schema_meta, SchemaMetadataClass)
    field_paths = {f.fieldPath for f in schema_meta.fields}
    assert field_paths == {"Region", "Revenue"}

    region_field_urn = SchemaFieldUrn(dataset_urn, "Region").urn()
    revenue_field_urn = SchemaFieldUrn(dataset_urn, "Revenue").urn()
    region_annotation = aspects[region_field_urn]["SemanticFieldAnnotationClass"]
    revenue_annotation = aspects[revenue_field_urn]["SemanticFieldAnnotationClass"]
    assert isinstance(region_annotation, SemanticFieldAnnotationClass)
    assert isinstance(revenue_annotation, SemanticFieldAnnotationClass)
    assert region_annotation.type == SemanticFieldTypeClass.DIMENSION
    assert revenue_annotation.type == SemanticFieldTypeClass.MEASURE


def test_semantic_model_gets_browse_path_under_project_and_no_container_aspect() -> (
    None
):
    # Regression: the semanticModel entity does not accept a container aspect
    # (it is absent from the entity registry), so emitting one made GMS reject
    # every write batch that carried the model with a 422. The model's place
    # in the browse tree is expressed through browsePathsV2 instead, while the
    # logical datasets keep their container aspect.
    mapper = _mapper(FakeSemanticModelClient())
    project_key = _project_container_key()
    model_tables = [
        _table("SALES", attributes=[_attribute("ATTR1", "Region")], facts=[])
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=project_key,
            )
        )
    )

    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:microstrategy,project-1,schema)"
    )
    assert "ContainerClass" not in aspects[model_urn]
    browse_path = aspects[model_urn]["BrowsePathsV2Class"]
    assert isinstance(browse_path, BrowsePathsV2Class)
    assert [(entry.id, entry.urn) for entry in browse_path.path] == [
        (project_key.as_urn(), project_key.as_urn())
    ]

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.SALES,PROD)"
    )
    container = aspects[dataset_urn]["ContainerClass"]
    assert isinstance(container, ContainerClass)
    assert container.container == project_key.as_urn()


def test_semantic_model_browse_path_leads_with_platform_instance_when_configured() -> (
    None
):
    mapper = _mapper(FakeSemanticModelClient(), platform_instance="prod")
    project_key = _project_container_key(instance="prod")
    model_tables = [
        _table("SALES", attributes=[_attribute("ATTR1", "Region")], facts=[])
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=project_key,
            )
        )
    )

    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:microstrategy,project-1,schema)"
    )
    instance_urn = (
        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:microstrategy,prod)"
    )
    browse_path = aspects[model_urn]["BrowsePathsV2Class"]
    assert isinstance(browse_path, BrowsePathsV2Class)
    assert [(entry.id, entry.urn) for entry in browse_path.path] == [
        (instance_urn, instance_urn),
        (project_key.as_urn(), project_key.as_urn()),
    ]
    # The leading entry names the same instance as the model's own
    # dataPlatformInstance aspect.
    platform_instance = aspects[model_urn]["DataPlatformInstanceClass"]
    assert isinstance(platform_instance, DataPlatformInstanceClass)
    assert platform_instance.instance == instance_urn
    assert "ContainerClass" not in aspects[model_urn]


def test_table_with_no_usable_fields_is_skipped_with_warning() -> None:
    mapper = _mapper(FakeSemanticModelClient())
    model_tables = [_table("EMPTY", attributes=[], facts=[])]

    workunits = list(
        mapper.emit(
            project_id="project-1",
            project_name="Project One",
            model_tables=model_tables,
            table_context_resolver=lambda _: None,
            project_container_key=_project_container_key(),
        )
    )

    assert workunits == []
    assert mapper.report.warnings
    # No metric is emitted, so links to earlier ones may be cleared.
    assert mapper.metrics_complete
    assert mapper.metric_urns == {}


def test_role_playing_logical_tables_get_distinct_dataset_identities() -> None:
    # Regression: two logical tables role-playing one physical table (e.g.
    # "Order Date"/"Ship Date" both backed by one shared date-lookup table)
    # used to collide on the physical table name as their dataset alias, so
    # the second table's SemanticModelDataset silently overwrote the first's
    # under one URN.
    mapper = _mapper(FakeSemanticModelClient())
    model_tables = [
        _table(
            "ORDER_DATE",
            attributes=[_attribute("ATTR-ORDER-DATE", "Order Date")],
            facts=[],
            logical_table_id="LGT-ORDER-DATE",
            logical_table_name="Order Date",
            physical_table_name="LU_DATE",
        ),
        _table(
            "SHIP_DATE",
            attributes=[_attribute("ATTR-SHIP-DATE", "Ship Date")],
            facts=[],
            logical_table_id="LGT-SHIP-DATE",
            logical_table_name="Ship Date",
            physical_table_name="LU_DATE",
        ),
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    order_date_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.Order Date,PROD)"
    )
    ship_date_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.Ship Date,PROD)"
    )
    assert order_date_urn in aspects
    assert ship_date_urn in aspects

    order_schema = aspects[order_date_urn]["SchemaMetadataClass"]
    ship_schema = aspects[ship_date_urn]["SchemaMetadataClass"]
    assert isinstance(order_schema, SchemaMetadataClass)
    assert isinstance(ship_schema, SchemaMetadataClass)
    assert {f.fieldPath for f in order_schema.fields} == {"Order Date"}
    assert {f.fieldPath for f in ship_schema.fields} == {"Ship Date"}


def test_relationship_emitted_for_attribute_shared_across_two_tables() -> None:
    client = FakeSemanticModelClient(
        attribute_relationships={
            "ATTR-SHARED": {
                "relationships": [
                    {
                        "parent": {"objectId": "ATTR-SHARED", "subType": "attribute"},
                        "child": {"objectId": "ATTR-CHILD", "subType": "attribute"},
                        "relationshipTable": {
                            "objectId": "LGT-PARENT",
                            "subType": "logical_table",
                        },
                        "relationshipType": "one_to_many",
                    }
                ]
            }
        }
    )
    mapper = _mapper(client)
    model_tables = [
        _table(
            "PARENT",
            attributes=[_attribute("ATTR-SHARED", "Quarter")],
            facts=[],
        ),
        _table(
            "CHILD",
            attributes=[
                _attribute("ATTR-SHARED", "Quarter"),
                _attribute("ATTR-CHILD", "Month"),
            ],
            facts=[],
        ),
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:microstrategy,project-1,schema)"
    )
    info = aspects[model_urn]["SemanticModelInfoClass"]
    assert isinstance(info, SemanticModelInfoClass)
    assert info.relationships
    relationship = info.relationships[0]
    assert relationship.from_ == "CHILD"
    assert relationship.to == "PARENT"
    assert relationship.fromColumns == ["Month"]
    assert relationship.toColumns == ["Quarter"]
    # "one_to_many" parent->child is inverted for the child->parent edge this
    # module emits, so it becomes many-to-one (N_ONE).
    assert relationship.cardinality == ERModelRelationshipCardinalityClass.N_ONE
    assert client.attribute_relationship_calls == ["ATTR-SHARED"]


def test_attribute_on_single_table_never_triggers_relationship_fetch() -> None:
    client = FakeSemanticModelClient()
    mapper = _mapper(client)
    model_tables = [
        _table("ONLY", attributes=[_attribute("ATTR1", "Region")], facts=[])
    ]

    list(
        mapper.emit(
            project_id="project-1",
            project_name="Project One",
            model_tables=model_tables,
            table_context_resolver=lambda _: None,
            project_container_key=_project_container_key(),
        )
    )

    assert client.attribute_relationship_calls == []


def test_relationship_fetch_failure_warns_and_is_skipped() -> None:
    client = FakeSemanticModelClient()  # no fixture -> raises MicroStrategyAPIError
    mapper = _mapper(client)
    model_tables = [
        _table("A", attributes=[_attribute("ATTR-SHARED", "X")], facts=[]),
        _table("B", attributes=[_attribute("ATTR-SHARED", "X")], facts=[]),
    ]

    workunits = list(
        mapper.emit(
            project_id="project-1",
            project_name="Project One",
            model_tables=model_tables,
            table_context_resolver=lambda _: None,
            project_container_key=_project_container_key(),
        )
    )

    assert workunits  # datasets/model still emitted
    assert mapper.report.semantic_model_attribute_relationship_api_failures == 1


def test_unrecognized_relationship_type_warns_but_still_emits_relationship() -> None:
    client = FakeSemanticModelClient(
        attribute_relationships={
            "ATTR-SHARED": {
                "relationships": [
                    {
                        "parent": {"objectId": "ATTR-SHARED", "subType": "attribute"},
                        "child": {"objectId": "ATTR-CHILD", "subType": "attribute"},
                        "relationshipTable": {"objectId": "LGT-PARENT"},
                        "relationshipType": "weird_type",
                    }
                ]
            }
        }
    )
    mapper = _mapper(client)
    model_tables = [
        _table("PARENT", attributes=[_attribute("ATTR-SHARED", "Quarter")], facts=[]),
        _table(
            "CHILD",
            attributes=[
                _attribute("ATTR-SHARED", "Quarter"),
                _attribute("ATTR-CHILD", "Month"),
            ],
            facts=[],
        ),
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:microstrategy,project-1,schema)"
    )
    info = aspects[model_urn]["SemanticModelInfoClass"]
    assert isinstance(info, SemanticModelInfoClass)
    assert info.relationships
    assert info.relationships[0].cardinality is None
    assert mapper.report.warnings


def _metric_object(metric_id: str, name: str) -> MicroStrategyObject:
    return MicroStrategyObject.model_validate({"id": metric_id, "name": name})


def test_base_metric_gets_upstream_datasets_and_no_derived_from() -> None:
    client = FakeSemanticModelClient(
        metrics=[_metric_object("METRIC1", "Revenue Metric")],
        metric_models={
            "METRIC1": {
                "expression": {
                    "text": "Sum(Revenue)",
                    "tokens": [{"objectId": "FACT1", "subType": "fact"}],
                }
            }
        },
    )
    mapper = _mapper(client)
    model_tables = [_table("SALES", attributes=[], facts=[_fact("FACT1", "Revenue")])]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    metric_urn = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,METRIC1)"
    assert metric_urn in aspects
    metric_info = aspects[metric_urn]["MetricInfoClass"]
    assert isinstance(metric_info, MetricInfoClass)
    assert metric_info.expression is not None
    upstreams = aspects[metric_urn]["MetricUpstreamsClass"]
    assert isinstance(upstreams, MetricUpstreamsClass)
    assert upstreams.datasetUpstreams
    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.SALES,PROD)"
    )
    assert upstreams.datasetUpstreams[0].destinationUrn == dataset_urn
    assert [edge.destinationUrn for edge in upstreams.fieldUpstreams or []] == [
        SchemaFieldUrn(dataset_urn, "Revenue").urn()
    ]
    relationships = aspects[metric_urn]["MetricRelationshipsClass"]
    assert isinstance(relationships, MetricRelationshipsClass)
    assert relationships.derivedFrom == []


def test_metric_reads_the_fields_of_its_facts_and_attributes() -> None:
    client = FakeSemanticModelClient(
        metrics=[_metric_object("METRIC1", "Revenue by Region")],
        metric_models={
            "METRIC1": {
                "expression": {
                    "tokens": [
                        {"objectId": "FACT1", "subType": "fact"},
                        {"objectId": "FACT1", "subType": "fact"},
                        {"objectId": "ATTR1", "subType": "attribute"},
                        {"objectId": "FACT_GONE", "subType": "fact"},
                        {"objectId": "FACT_GONE", "subType": "fact"},
                    ],
                }
            }
        },
    )
    mapper = _mapper(client)
    model_tables = [
        _table("SALES", attributes=[], facts=[_fact("FACT1", "Revenue")]),
        _table("RETURNS", attributes=[], facts=[_fact("FACT1", "Revenue")]),
        _table("DIM", attributes=[_attribute("ATTR1", "Region")], facts=[]),
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    def dataset(alias: str) -> str:
        return (
            f"urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.{alias},PROD)"
        )

    metric_urn = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,METRIC1)"
    upstreams = aspects[metric_urn]["MetricUpstreamsClass"]
    assert isinstance(upstreams, MetricUpstreamsClass)
    # A fact on two tables is a field of each; the repeated token adds nothing.
    assert [f.destinationUrn for f in upstreams.fieldUpstreams or []] == [
        f"urn:li:schemaField:({dataset('DIM')},Region)",
        f"urn:li:schemaField:({dataset('RETURNS')},Revenue)",
        f"urn:li:schemaField:({dataset('SALES')},Revenue)",
    ]
    assert sorted(d.destinationUrn for d in upstreams.datasetUpstreams or []) == sorted(
        [dataset("DIM"), dataset("RETURNS"), dataset("SALES")]
    )
    # A fact no table exposes has no field to point at, counted once however
    # often its token repeats.
    assert mapper.report.semantic_model_metric_upstream_fields_unresolved == 1


def test_derived_metric_gets_derived_from_referenced_metric() -> None:
    client = FakeSemanticModelClient(
        metrics=[
            _metric_object("BASE1", "Base Metric"),
            _metric_object("DERIVED1", "Derived Metric"),
        ],
        metric_models={
            "BASE1": {
                "expression": {
                    "tokens": [{"objectId": "FACT1", "subType": "fact"}],
                }
            },
            "DERIVED1": {
                "expression": {
                    "tokens": [{"objectId": "BASE1", "subType": "metric"}],
                }
            },
        },
    )
    mapper = _mapper(client)
    model_tables = [_table("SALES", attributes=[], facts=[_fact("FACT1", "Revenue")])]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    derived_urn = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,DERIVED1)"
    base_urn = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,BASE1)"
    relationships = aspects[derived_urn]["MetricRelationshipsClass"]
    assert isinstance(relationships, MetricRelationshipsClass)
    assert [d.destinationUrn for d in relationships.derivedFrom] == [base_urn]


def test_consolidated_metric_resolves_upstream_through_consolidation_attributes() -> (
    None
):
    client = FakeSemanticModelClient(
        metrics=[
            _metric_object("CONSOL_METRIC", "YoY Growth"),
            _metric_object("CONSOL_METRIC2", "YoY Growth 2"),
        ],
        metric_models={
            "CONSOL_METRIC": {
                "expression": {
                    "tokens": [{"objectId": "CONSOL1", "subType": "consolidation"}],
                }
            },
            "CONSOL_METRIC2": {
                "expression": {
                    "tokens": [{"objectId": "CONSOL1", "subType": "consolidation"}],
                }
            },
        },
        consolidation_models={
            "CONSOL1": {
                "elements": [
                    {
                        "expression": {
                            "tree": {
                                "type": "elements_object",
                                "elements": [
                                    {
                                        "attribute": {
                                            "objectId": "ATTR1",
                                            "subType": "attribute",
                                        }
                                    }
                                ],
                            }
                        }
                    }
                ]
            }
        },
    )
    mapper = _mapper(client)
    model_tables = [_table("DIM", attributes=[_attribute("ATTR1", "Region")], facts=[])]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    metric_urn = (
        "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,CONSOL_METRIC)"
    )
    upstreams = aspects[metric_urn]["MetricUpstreamsClass"]
    assert isinstance(upstreams, MetricUpstreamsClass)
    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.DIM,PROD)"
    )
    assert upstreams.datasetUpstreams
    assert upstreams.datasetUpstreams[0].destinationUrn == dataset_urn
    assert [f.destinationUrn for f in upstreams.fieldUpstreams or []] == [
        f"urn:li:schemaField:({dataset_urn},Region)"
    ]
    # Two metrics share one consolidation; its definition is only fetched once.
    assert client.consolidation_calls == ["CONSOL1"]


def _emit_metrics(mapper: MicroStrategySemanticModelMapper) -> List[MetadataWorkUnit]:
    return list(
        mapper.emit(
            project_id="project-1",
            project_name="Project One",
            model_tables=[
                _table("SALES", attributes=[], facts=[_fact("FACT1", "Revenue")])
            ],
            table_context_resolver=lambda _: None,
            project_container_key=_project_container_key(),
        )
    )


_BROKEN_METRIC_URN = (
    "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,BROKEN)"
)


def _failing_metric_mapper(
    *, graph: Optional[mock.Mock], metric_count: int = 1
) -> MicroStrategySemanticModelMapper:
    metrics = (
        [_metric_object("BROKEN", "Broken Metric")]
        if metric_count == 1
        else [
            _metric_object(f"M{index}", f"Metric {index}")
            for index in range(metric_count)
        ]
    )
    mapper = _mapper(FakeSemanticModelClient(metrics=metrics, metric_models_fail=True))
    mapper.graph = graph
    return mapper


def _graph_with_exists(result: bool) -> mock.Mock:
    graph = mock.Mock()
    graph.exists.return_value = result
    return graph


def test_metric_model_fetch_failure_keeps_an_existing_metric_untouched() -> None:
    graph = _graph_with_exists(True)
    mapper = _failing_metric_mapper(graph=graph)

    aspects = _aspects_by_urn(_emit_metrics(mapper))

    graph.exists.assert_called_once_with(_BROKEN_METRIC_URN)
    assert list(aspects[_BROKEN_METRIC_URN]) == ["StatusClass"]
    assert mapper.report.metrics_kept_after_model_failure == 1
    assert mapper.report.semantic_model_metrics_emitted == 0
    assert not mapper.report.failures


def test_metric_model_fetch_failure_emits_shell_for_an_absent_metric() -> None:
    mapper = _failing_metric_mapper(graph=_graph_with_exists(False))

    aspects = _aspects_by_urn(_emit_metrics(mapper))

    assert "MetricInfoClass" in aspects[_BROKEN_METRIC_URN]
    assert mapper.report.metrics_kept_after_model_failure == 0
    assert not mapper.report.failures


def test_metric_model_fetch_failure_without_graph_emits_nothing_for_the_metric() -> (
    None
):
    mapper = _failing_metric_mapper(graph=None)

    aspects = _aspects_by_urn(_emit_metrics(mapper))

    assert _BROKEN_METRIC_URN not in aspects
    assert mapper.report.metrics_skipped_after_model_failure == 1
    assert not mapper.report.failures
    assert [w.title for w in mapper.report.warnings] == [
        "MicroStrategy Metric Model Unavailable"
    ]


def test_unverifiable_metric_without_graph_fails_the_run_once_when_stale_removal_is_on() -> (
    None
):
    mapper = _failing_metric_mapper(graph=None, metric_count=3)
    mapper.config = _config(
        stateful_ingestion={"enabled": True, "remove_stale_metadata": True}
    )

    _emit_metrics(mapper)

    assert mapper.report.metrics_skipped_after_model_failure == 3
    assert len(mapper.report.failures) == 1


def test_metric_presence_check_failure_emits_nothing_and_fails_the_run_once() -> None:
    graph = mock.Mock()
    graph.exists.side_effect = RuntimeError("graph down")
    mapper = _failing_metric_mapper(graph=graph, metric_count=3)

    aspects = _aspects_by_urn(_emit_metrics(mapper))

    assert not [urn for urn in aspects if urn.startswith("urn:li:metric:")]
    assert mapper.report.metrics_skipped_after_model_failure == 3
    assert mapper.report.metric_presence_check_failures == 3
    assert [failure.title for failure in mapper.report.failures] == [
        "Failed to check MicroStrategy metrics in DataHub"
    ]


def test_metric_presence_check_failures_count_toward_the_consecutive_limit() -> None:
    graph = mock.Mock()
    graph.exists.side_effect = RuntimeError("graph down")
    mapper = _failing_metric_mapper(
        graph=graph, metric_count=MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT + 5
    )

    _emit_metrics(mapper)

    assert graph.exists.call_count == MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
    assert {failure.title for failure in mapper.report.failures} == {
        "Failed to check MicroStrategy metrics in DataHub",
        "MicroStrategy Metric Models Unavailable",
    }


def test_consecutive_metric_model_failures_stop_the_loop_and_fail_the_run() -> None:
    client = FakeSemanticModelClient(
        metrics=[
            _metric_object(f"M{index}", f"Metric {index}")
            for index in range(MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT + 5)
        ],
        metric_models_fail=True,
    )
    # Serial, so the call count is exact; parallel workers read a few models ahead.
    mapper = _mapper(client, max_workers=1)

    _emit_metrics(mapper)

    assert len(client.metric_model_calls) == MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
    assert [failure.title for failure in mapper.report.failures] == [
        "MicroStrategy Metric Models Unavailable"
    ]


def test_lost_auth_wakes_a_metric_read_waiting_to_retry() -> None:
    waiting = threading.Event()

    class LostAuthClient(FakeSemanticModelClient):
        def get_metric_model(
            self, project_id: str, metric_id: str, stop: object = None
        ) -> Dict[str, Any]:
            if metric_id == "M0":
                waiting.wait(5)
                raise MicroStrategyAuthError("re-login failed")
            assert isinstance(stop, threading.Event)
            waiting.set()
            # Stands in for the client's wait before a retry.
            stop.wait(30)
            return {}

    client = LostAuthClient(
        metrics=[_metric_object("M0", "Metric 0"), _metric_object("M1", "Metric 1")]
    )
    started = time.monotonic()

    with pytest.raises(MicroStrategyAuthError):
        _emit_metrics(_mapper(client, max_workers=2))

    assert time.monotonic() - started < 10


class _FlakyMetricClient(FakeSemanticModelClient):
    def __init__(self, *, failing_ids: Set[str], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._failing_ids = failing_ids

    def get_metric_model(
        self, project_id: str, metric_id: str, stop: object = None
    ) -> Dict[str, Any]:
        if metric_id in self._failing_ids:
            self.metric_model_calls.append(metric_id)
            raise MicroStrategyAPIError("metric model unavailable")
        return super().get_metric_model(project_id, metric_id)


def test_a_successful_metric_model_resets_the_consecutive_failure_count() -> None:
    limit = MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
    ids = [f"M{index}" for index in range(2 * (limit - 1) + 1)]
    client = _FlakyMetricClient(
        metrics=[_metric_object(metric_id, metric_id) for metric_id in ids],
        failing_ids=set(ids) - {ids[limit - 1]},
    )
    mapper = _mapper(client)
    mapper.graph = _graph_with_exists(False)

    _emit_metrics(mapper)

    assert len(client.metric_model_calls) == len(ids)
    assert not mapper.report.failures


@pytest.mark.parametrize("max_workers", [1, 4])
def test_cached_models_between_live_failures_do_not_reset_the_failure_count(
    max_workers: int,
) -> None:
    limit = MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
    ids = [f"M{index}" for index in range(4 * limit)]
    cached_ids = {metric_id for index, metric_id in enumerate(ids) if index % 2}
    client = FakeSemanticModelClient(
        metrics=[_metric_object(metric_id, metric_id) for metric_id in ids],
        metric_models_fail=True,
    )
    config = _config(max_workers=max_workers)
    report = MicroStrategyReport()
    mapper = MicroStrategySemanticModelMapper(
        config=config,
        report=report,
        client=client,  # type: ignore[arg-type]
        lineage=MicroStrategyLineageExtractor(config, report, SpillConnection()),
        cached_metric_model=lambda _project, metric_id: (
            {} if metric_id in cached_ids else None
        ),
        graph=_graph_with_exists(True),
    )

    _emit_metrics(mapper)

    # Parallel workers read a few models past the point the breaker trips.
    assert limit <= len(client.metric_model_calls) <= limit + max_workers
    assert [failure.title for failure in report.failures] == [
        "MicroStrategy Metric Models Unavailable"
    ]


@pytest.mark.parametrize("exists", [True, False])
def test_consecutive_failures_stop_the_loop_for_known_metrics(exists: bool) -> None:
    limit = MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
    mapper = _failing_metric_mapper(
        graph=_graph_with_exists(exists), metric_count=limit + 5
    )

    _emit_metrics(mapper)

    assert mapper.report.metrics_kept_after_model_failure == (limit if exists else 0)
    assert mapper.report.semantic_model_metrics_emitted == (0 if exists else limit - 1)
    assert [failure.title for failure in mapper.report.failures] == [
        "MicroStrategy Metric Models Unavailable"
    ]


def test_metric_search_failure_preserves_model_and_dataset_entities() -> None:
    # Regression: metric discovery is a separate API call from the tables
    # fetch that already succeeded by the time this runs. A failure here
    # used to propagate out of emit() before it yielded anything, dropping
    # the structural semantic-model entities (model, logical datasets) along
    # with the metrics.
    client = FakeSemanticModelClient(search_metrics_fails=True)
    mapper = _mapper(client)
    model_tables = [
        _table(
            "SALES",
            attributes=[_attribute("ATTR1", "Region")],
            facts=[_fact("FACT1", "Revenue")],
        )
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
            )
        )
    )

    model_urn = (
        "urn:li:semanticModel:(urn:li:dataPlatform:microstrategy,project-1,schema)"
    )
    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.SALES,PROD)"
    )
    assert model_urn in aspects
    assert dataset_urn in aspects
    assert mapper.report.semantic_model_metric_search_api_failures == 1
    # A warning would let stale removal soft-delete every previously emitted metric.
    assert [failure.title for failure in mapper.report.failures] == [
        "MicroStrategy Metric Search Unavailable"
    ]


def test_metrics_are_emitted_as_they_are_fetched(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fetched: List[str] = []

    class RecordingClient(FakeSemanticModelClient):
        def get_metric_model(
            self, project_id: str, metric_id: str, stop: object = None
        ) -> Dict[str, Any]:
            fetched.append(metric_id)
            return {"expression": {"text": f"Sum({metric_id})", "tokens": []}}

    client = RecordingClient(
        metrics=[_metric_object("METRIC1", "One"), _metric_object("METRIC2", "Two")]
    )
    # One worker, so the fetch order and the count before the first emission
    # are deterministic.
    mapper = _mapper(client, max_workers=1)
    model_tables = [_table("SALES", attributes=[], facts=[_fact("FACT1", "Revenue")])]

    fetched_at_first_metric: Optional[int] = None
    with (
        caplog.at_level(logging.INFO),
        mock.patch(
            "datahub.ingestion.source.microstrategy.microstrategy_semantic_model."
            "MSTR_PROGRESS_LOG_INTERVAL_METRICS",
            1,
        ),
    ):
        for wu in mapper.emit(
            project_id="project-1",
            project_name="Project One",
            model_tables=model_tables,
            table_context_resolver=lambda _: None,
            project_container_key=_project_container_key(),
        ):
            if fetched_at_first_metric is None and wu.get_urn().startswith(
                "urn:li:metric:"
            ):
                fetched_at_first_metric = len(fetched)

    assert fetched_at_first_metric == 1
    assert fetched == ["METRIC1", "METRIC2"]
    assert mapper.report.semantic_model_metrics_emitted == 2
    assert "Semantic model metrics: 1/2 read, 0 failed" in caplog.text


def test_table_context_resolver_sets_each_dataset_upstream_from_its_own_warehouse() -> (
    None
):
    mapper = _mapper(FakeSemanticModelClient())
    contexts = {
        "ORA_SALES": WarehouseLineageContext(
            platform="oracle", env="PROD", database="ora_db", schema="ora"
        ),
        "SNOW_SALES": WarehouseLineageContext(
            platform="snowflake", env="PROD", database="snow_db", schema="snow"
        ),
    }

    def resolver(table: Dict[str, Any]) -> Optional[WarehouseLineageContext]:
        return contexts.get(table["physicalTable"]["tableName"])

    model_tables = [
        _table("ORA_SALES", [_attribute("ATTR1", "Region")], []),
        _table("SNOW_SALES", [_attribute("ATTR2", "Country")], []),
        _table("UNLINKED_SALES", [_attribute("ATTR3", "City")], []),
    ]

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=model_tables,
                project_container_key=_project_container_key(),
                table_context_resolver=resolver,
            )
        )
    )

    def upstreams(table_name: str) -> List[str]:
        dataset_urn = (
            f"urn:li:dataset:(urn:li:dataPlatform:microstrategy,"
            f"project-1.{table_name},PROD)"
        )
        lineage = aspects[dataset_urn].get("UpstreamLineageClass")
        assert lineage is None or isinstance(lineage, UpstreamLineageClass)
        return [u.dataset for u in lineage.upstreams] if lineage else []

    assert upstreams("ORA_SALES") == [
        "urn:li:dataset:(urn:li:dataPlatform:oracle,ora_db.ora.ora_sales,PROD)"
    ]
    assert upstreams("SNOW_SALES") == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,snow_db.snow.snow_sales,PROD)"
    ]
    assert upstreams("UNLINKED_SALES") == []


@pytest.mark.parametrize(
    "database, expected_upstreams",
    [
        (
            "sales_db",
            [
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
                "sales_db.public.orders,PROD)"
            ],
        ),
        (None, []),
    ],
)
def test_warehouse_upstream_only_when_the_table_name_resolves_to_a_database(
    database: Optional[str], expected_upstreams: List[str]
) -> None:
    mapper = _mapper(FakeSemanticModelClient())
    context = WarehouseLineageContext(
        platform="snowflake", env="PROD", database=database, schema="public"
    )

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[_table("ORDERS", [_attribute("ATTR1", "Region")], [])],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda table: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.ORDERS,PROD)"
    )
    lineage = aspects[dataset_urn].get("UpstreamLineageClass")
    assert lineage is None or isinstance(lineage, UpstreamLineageClass)
    assert ([u.dataset for u in lineage.upstreams] if lineage else []) == (
        expected_upstreams
    )


_ORDERS_JOIN_CUSTOMERS = (
    "select o.region, c.name from sales.orders o join customers c "
    "on o.customer_id = c.id"
)


@pytest.mark.parametrize(
    "sql, context, expected_upstreams, unqualified",
    [
        (
            _ORDERS_JOIN_CUSTOMERS,
            WarehouseLineageContext(
                platform="snowflake", env="PROD", database="sales_db", schema="public"
            ),
            [
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
                "sales_db.public.customers,PROD)",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
                "sales_db.sales.orders,PROD)",
            ],
            0,
        ),
        (
            _ORDERS_JOIN_CUSTOMERS,
            WarehouseLineageContext(
                platform="snowflake", env="PROD", database="sales_db"
            ),
            [
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
                "sales_db.sales.orders,PROD)"
            ],
            1,
        ),
        (
            _ORDERS_JOIN_CUSTOMERS,
            WarehouseLineageContext(
                platform="snowflake",
                env="PROD",
                database="sales_db",
                platform_instance="prod_account",
            ),
            [
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
                "prod_account.sales_db.sales.orders,PROD)"
            ],
            1,
        ),
        (
            _ORDERS_JOIN_CUSTOMERS,
            WarehouseLineageContext(
                platform="snowflake",
                env="PROD",
                database="sales_db",
                platform_instance="Prod_Account",
            ),
            [
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,"
                "prod_account.sales_db.sales.orders,PROD)"
            ],
            1,
        ),
        (
            _ORDERS_JOIN_CUSTOMERS,
            WarehouseLineageContext(platform="oracle", env="PROD"),
            ["urn:li:dataset:(urn:li:dataPlatform:oracle,sales.orders,PROD)"],
            1,
        ),
        (
            "select 'Open' as status from dual",
            WarehouseLineageContext(platform="oracle", env="PROD", schema="sales"),
            [],
            0,
        ),
        (
            None,
            WarehouseLineageContext(
                platform="snowflake", env="PROD", database="sales_db", schema="public"
            ),
            [],
            0,
        ),
    ],
)
def test_logical_view_upstreams_come_from_its_sql_not_its_name(
    sql: Optional[str],
    context: WarehouseLineageContext,
    expected_upstreams: List[str],
    unqualified: int,
) -> None:
    mapper = _mapper(FakeSemanticModelClient())
    view = _table("Regional Orders", [_attribute("ATTR1", "Region")], [])
    view["physicalTable"] = {
        "type": "sql",
        "sqlStatement": sql,
        "information": {"objectId": "TBL-VIEW", "name": "Regional Orders"},
    }

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[view],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda table: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,"
        "project-1.Regional Orders,PROD)"
    )
    lineage = aspects[dataset_urn].get("UpstreamLineageClass")
    assert lineage is None or isinstance(lineage, UpstreamLineageClass)
    assert (sorted(u.dataset for u in lineage.upstreams) if lineage else []) == (
        expected_upstreams
    )
    assert mapper.report.sql_upstreams_skipped_unqualified == unqualified


def test_table_without_a_schema_gets_no_bare_warehouse_upstream() -> None:
    mapper = _mapper(FakeSemanticModelClient())
    context = WarehouseLineageContext(
        platform="mssql", env="PROD", database="sales_db", schema=None
    )

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[_table("ORDERS", [_attribute("ATTR1", "Region")], [])],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda table: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.ORDERS,PROD)"
    )
    assert aspects[dataset_urn].get("UpstreamLineageClass") is None
    assert mapper.report.semantic_model_tables_without_warehouse_name == 1


def _emit_scoped(
    mapper: MicroStrategySemanticModelMapper,
    referenced_object_ids: Optional[Set[str]],
) -> Dict[str, Dict[str, object]]:
    return _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[
                    _table("SALES", attributes=[], facts=[_fact("FACT1", "Revenue")])
                ],
                table_context_resolver=lambda _: None,
                project_container_key=_project_container_key(),
                referenced_object_ids=referenced_object_ids,
            )
        )
    )


def _metric_ids(aspects: Dict[str, Dict[str, object]]) -> Set[str]:
    prefix = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,"
    return {urn[len(prefix) : -1] for urn in aspects if urn.startswith(prefix)}


def _built_from(metric_id: str) -> Dict[str, Any]:
    return {"expression": {"tokens": [{"objectId": metric_id, "subType": "metric"}]}}


def test_referenced_scope_emits_used_metrics_and_what_they_are_built_from() -> None:
    client = FakeSemanticModelClient(
        metrics=[
            _metric_object("UNUSED1", "Unused"),
            _metric_object("USED1", "Used"),
            _metric_object("BASE1", "Base"),
            _metric_object("BASE2", "Base of base"),
        ],
        metric_models={
            "USED1": _built_from("BASE1"),
            "BASE1": _built_from("BASE2"),
            "BASE2": {
                "expression": {"tokens": [{"objectId": "FACT1", "subType": "fact"}]}
            },
        },
    )
    mapper = _mapper(client, max_workers=2)

    aspects = _emit_scoped(mapper, {"USED1", "ATTRIBUTE1"})

    assert client.metric_model_calls == ["USED1", "BASE1", "BASE2"]
    assert _metric_ids(aspects) == {"USED1", "BASE1", "BASE2"}
    assert mapper.report.semantic_model_metrics_emitted == 3
    assert mapper.report.semantic_model_metrics_out_of_scope == 1


def test_without_a_reference_scope_every_catalog_metric_is_emitted() -> None:
    client = FakeSemanticModelClient(
        metrics=[_metric_object("UNUSED1", "Unused"), _metric_object("USED1", "Used")]
    )
    mapper = _mapper(client)

    aspects = _emit_scoped(mapper, None)

    assert _metric_ids(aspects) == {"UNUSED1", "USED1"}
    assert mapper.report.semantic_model_metrics_out_of_scope == 0


_BASE1_URN = "urn:li:metric:(urn:li:dataPlatform:microstrategy,project-1,BASE1)"
_COLUMN_URN = (
    "urn:li:schemaField:(urn:li:dataset:"
    "(urn:li:dataPlatform:snowflake,my_db.my_schema.events,PROD),col_a)"
)


@pytest.mark.parametrize(
    ("previous", "emitted", "failures"),
    [
        pytest.param(
            MetricRelationshipsClass(
                derivedFrom=[
                    DerivedMetricInputClass(destinationUrn=_BASE1_URN),
                    DerivedMetricInputClass(destinationUrn=_COLUMN_URN),
                ]
            ),
            {"USED1", "BASE1"},
            [],
            id="kept",
        ),
        pytest.param(
            RuntimeError("graph down"),
            {"USED1"},
            ["Failed to check MicroStrategy metrics in DataHub"],
            id="lookup-fails",
        ),
    ],
)
def test_referenced_scope_keeps_what_an_unreadable_kept_metric_was_built_from(
    previous: object, emitted: Set[str], failures: List[str]
) -> None:
    client = _FlakyMetricClient(
        failing_ids={"USED1"},
        metrics=[_metric_object("USED1", "Used"), _metric_object("BASE1", "Base")],
    )
    mapper = _mapper(client)
    graph = _graph_with_exists(True)
    if isinstance(previous, Exception):
        graph.get_aspect.side_effect = previous
    else:
        graph.get_aspect.return_value = previous
    mapper.graph = graph

    aspects = _emit_scoped(mapper, {"USED1"})

    assert _metric_ids(aspects) == emitted
    assert list(aspects[_BROKEN_METRIC_URN.replace("BROKEN", "USED1")]) == [
        "StatusClass"
    ]
    assert [failure.title for failure in mapper.report.failures] == failures


def test_referenced_scope_reads_a_shared_base_once_whatever_its_id_case() -> None:
    client = FakeSemanticModelClient(
        metrics=[
            _metric_object("used1", "Used"),
            _metric_object("LEFT1", "Left"),
            _metric_object("RIGHT1", "Right"),
            _metric_object("BASE1", "Base"),
        ],
        metric_models={
            "used1": {
                "expression": {
                    "tokens": [
                        {"objectId": "left1", "subType": "metric"},
                        {"objectId": "right1", "subType": "metric"},
                    ]
                }
            },
            "LEFT1": _built_from("base1"),
            "RIGHT1": _built_from("BASE1"),
        },
    )
    mapper = _mapper(client, max_workers=1)

    _emit_scoped(mapper, {"USED1"})

    assert client.metric_model_calls == ["used1", "LEFT1", "RIGHT1", "BASE1"]


def test_metric_failures_trip_the_breaker_across_waves() -> None:
    limit = MSTR_METRIC_MODEL_CONSECUTIVE_FAILURE_LIMIT
    failing = [f"F{index}" for index in range(limit - 1)]
    bases = [f"B{index}" for index in range(3)]
    client = _FlakyMetricClient(
        failing_ids={*failing, *bases},
        metrics=[
            _metric_object(metric_id, metric_id)
            for metric_id in ["USED1", *failing, *bases]
        ],
        metric_models={
            "USED1": {
                "expression": {
                    "tokens": [
                        {"objectId": base, "subType": "metric"} for base in bases
                    ]
                }
            }
        },
    )
    mapper = _mapper(client, max_workers=1)

    _emit_scoped(mapper, {"USED1", *failing})

    assert client.metric_model_calls == ["USED1", *failing, "B0"]
    assert "MicroStrategy Metric Models Unavailable" in {
        failure.title for failure in mapper.report.failures
    }


@pytest.mark.parametrize(
    "graph_exists, complete",
    [(True, True), (False, True), (RuntimeError("graph down"), False)],
    ids=["kept", "absent", "unknown"],
)
def test_metric_links_are_only_rewritten_when_every_metric_is_accounted_for(
    graph_exists: object, complete: bool
) -> None:
    graph = mock.Mock()
    if isinstance(graph_exists, Exception):
        graph.exists.side_effect = graph_exists
    else:
        graph.exists.return_value = graph_exists
    mapper = _failing_metric_mapper(graph=graph)

    _emit_metrics(mapper)

    # An unknown metric may still be linked, so links are not rewritten.
    assert mapper.metrics_complete is complete
    assert (_BROKEN_METRIC_URN in mapper.metric_urns.values()) is complete


def _column_fact(object_id: str, name: str, column: str) -> Dict[str, Any]:
    return {**_fact(object_id, name), "expression": {"text": column}}


def _column_attribute(object_id: str, name: str, *columns: str) -> Dict[str, Any]:
    attribute = _attribute(object_id, name)
    attribute["forms"] = [
        {"name": f"form{index}", "expression": {"text": column}}
        for index, column in enumerate(columns)
    ]
    return attribute


def _fine_grained_by_field(
    lineage: UpstreamLineageClass, dataset_urn: str
) -> Dict[str, List[str]]:
    prefix = f"urn:li:schemaField:({dataset_urn},"
    return {
        downstream[len(prefix) : -1]: sorted(fine_grained.upstreams or [])
        for fine_grained in lineage.fineGrainedLineages or []
        for downstream in fine_grained.downstreams or []
    }


def _logical_view() -> Dict[str, Any]:
    view = _table(
        "Regional Orders",
        attributes=[_column_attribute("ATTR1", "Region", "region")],
        facts=[_column_fact("FACT1", "Revenue", "amount")],
    )
    view["physicalTable"] = {
        "type": "sql",
        "sqlStatement": (
            "select c.region_name as region, o.order_amt as amount "
            "from sales.orders o join sales.customers c on o.customer_id = c.id"
        ),
        "information": {"objectId": "TBL-VIEW", "name": "Regional Orders"},
    }
    return view


def _unavailable_graph() -> mock.Mock:
    graph = mock.Mock()
    graph.get_schema_metadata.side_effect = ConnectionError("gms unavailable")
    graph.get_entities.side_effect = ConnectionError("gms unavailable")
    return graph


def test_physical_table_fields_get_column_lineage_from_their_expressions() -> None:
    mapper = _mapper(FakeSemanticModelClient())
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="sales_db",
        schema="sales",
        convert_column_urns_to_lowercase=False,
    )
    table = _table(
        "ORDERS",
        attributes=[
            _column_attribute("ATTR1", "Region", "REGION_ID", "REGION_NAME"),
            _attribute("ATTR2", "Channel"),
        ],
        facts=[_column_fact("FACT1", "Revenue", "ORDER_AMT")],
    )

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[table],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda _: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.ORDERS,PROD)"
    )
    lineage = aspects[dataset_urn]["UpstreamLineageClass"]
    assert isinstance(lineage, UpstreamLineageClass)
    [warehouse_urn] = [upstream.dataset for upstream in lineage.upstreams]
    assert _fine_grained_by_field(lineage, dataset_urn) == {
        "Region": [
            SchemaFieldUrn(warehouse_urn, "REGION_ID").urn(),
            SchemaFieldUrn(warehouse_urn, "REGION_NAME").urn(),
        ],
        "Revenue": [SchemaFieldUrn(warehouse_urn, "ORDER_AMT").urn()],
    }
    assert mapper.report.semantic_model_column_lineage_fields == 2


def test_logical_view_fields_get_column_lineage_through_its_sql() -> None:
    mapper = _mapper(FakeSemanticModelClient())
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="sales_db",
        schema="public",
        convert_column_urns_to_lowercase=False,
    )
    view = _logical_view()

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[view],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda _: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,"
        "project-1.Regional Orders,PROD)"
    )
    lineage = aspects[dataset_urn]["UpstreamLineageClass"]
    assert isinstance(lineage, UpstreamLineageClass)
    orders = "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.orders,PROD)"
    customers = (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_db.sales.customers,PROD)"
    )
    assert sorted(upstream.dataset for upstream in lineage.upstreams) == [
        customers,
        orders,
    ]
    assert _fine_grained_by_field(lineage, dataset_urn) == {
        "Region": [SchemaFieldUrn(customers, "region_name").urn()],
        "Revenue": [SchemaFieldUrn(orders, "order_amt").urn()],
    }


def test_failed_warehouse_schema_lookup_leaves_existing_lineage_alone() -> None:
    mapper = _mapper(FakeSemanticModelClient())
    mapper.graph = _unavailable_graph()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="sales_db",
        schema="sales",
        convert_urns_to_lowercase=True,
        convert_column_urns_to_lowercase=False,
    )
    table = _table(
        "ORDERS",
        attributes=[],
        facts=[_column_fact("FACT1", "Revenue", "ORDER_AMT")],
    )

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[table],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda _: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,project-1.ORDERS,PROD)"
    )
    # No aspect at all, so the field lineage from an earlier run is kept.
    assert "UpstreamLineageClass" not in aspects[dataset_urn]


def test_failed_lookup_leaves_logical_view_lineage_alone() -> None:
    mapper = _mapper(FakeSemanticModelClient())
    mapper.graph = _unavailable_graph()
    context = WarehouseLineageContext(
        platform="snowflake",
        env="PROD",
        database="sales_db",
        schema="public",
        convert_urns_to_lowercase=True,
        convert_column_urns_to_lowercase=False,
    )
    view = _logical_view()

    aspects = _aspects_by_urn(
        list(
            mapper.emit(
                project_id="project-1",
                project_name="Project One",
                model_tables=[view],
                project_container_key=_project_container_key(),
                table_context_resolver=lambda _: context,
            )
        )
    )

    dataset_urn = (
        "urn:li:dataset:(urn:li:dataPlatform:microstrategy,"
        "project-1.Regional Orders,PROD)"
    )
    # No aspect at all, so the field lineage from an earlier run is kept.
    assert "UpstreamLineageClass" not in aspects[dataset_urn]


@pytest.mark.parametrize("sql", [None, "", "   \n"])
def test_logical_view_without_sql_counts_as_without_warehouse_name(
    sql: Optional[str],
) -> None:
    mapper = _mapper(FakeSemanticModelClient())
    view = _table("Regional Orders", [_attribute("ATTR1", "Region")], [])
    view["physicalTable"] = {
        "type": "sql",
        "sqlStatement": sql,
        "information": {"objectId": "TBL-VIEW", "name": "Regional Orders"},
    }

    list(
        mapper.emit(
            project_id="project-1",
            project_name="Project One",
            model_tables=[view],
            project_container_key=_project_container_key(),
            table_context_resolver=lambda table: WarehouseLineageContext(
                platform="snowflake", env="PROD", database="sales_db", schema="public"
            ),
        )
    )

    assert mapper.report.semantic_model_tables_without_warehouse_name == 1
