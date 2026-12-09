from datetime import timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, Type, Union

from datahub._codegen.aspect import _Aspect
from datahub.emitter.mce_builder import Aspect
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import mcps_from_mce
from datahub.emitter.rest_emitter import EmitMode
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.sink.file import write_metadata_file
from datahub.ingestion.source.file import FileSourceConfig, GenericFileSource
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)
from datahub.metadata.schema_classes import (
    ASPECT_NAME_MAP,
    DataProductPropertiesClass,
    DomainPropertiesClass,
    SystemMetadataClass,
    UsageAggregationClass,
)


class MockDataHubGraph(DataHubGraph):
    def __init__(
        self, entity_graph: Optional[Dict[str, Dict[str, Any]]] = None
    ) -> None:
        self.emitted: List[
            Union[
                MetadataChangeEvent,
                MetadataChangeProposal,
                MetadataChangeProposalWrapper,
            ]
        ] = []
        self.entity_graph = entity_graph or {}

    def import_file(self, file: Path) -> None:
        """Imports metadata from any MCE/MCP file. Does not clear prior loaded data.
        This function can be called repeatedly on the same
        Mock instance to load up metadata from multiple files."""
        file_source: GenericFileSource = GenericFileSource(
            ctx=PipelineContext(run_id="test"), config=FileSourceConfig(path=str(file))
        )
        for wu in file_source.get_workunits():
            if isinstance(wu, MetadataWorkUnit):
                metadata = wu.metadata
                mcps: Iterable[
                    Union[
                        MetadataChangeProposal,
                        MetadataChangeProposalWrapper,
                    ]
                ]
                if isinstance(metadata, MetadataChangeEvent):
                    mcps = mcps_from_mce(metadata)
                elif isinstance(
                    metadata, (MetadataChangeProposal, MetadataChangeProposalWrapper)
                ):
                    mcps = [metadata]
                else:
                    raise Exception(
                        f"Unexpected metadata type {type(metadata)}. Was expecting MCE, MCP or MCPW"
                    )

                for mcp in mcps:
                    assert mcp.entityUrn
                    assert mcp.aspectName
                    assert mcp.aspect
                    if mcp.entityUrn not in self.entity_graph:
                        self.entity_graph[mcp.entityUrn] = {}
                    self.entity_graph[mcp.entityUrn][mcp.aspectName] = mcp.aspect

    def get_aspect(
        self, entity_urn: str, aspect_type: Type[Aspect], version: int = 0
    ) -> Optional[Aspect]:
        aspect_name = [v for v in ASPECT_NAME_MAP if ASPECT_NAME_MAP[v] == aspect_type][
            0
        ]
        result = self.entity_graph.get(entity_urn, {}).get(aspect_name, None)
        if result is not None and isinstance(result, dict):
            return aspect_type.from_obj(result)
        else:
            return result

    def get_domain_urn_by_name(self, domain_name: str) -> Optional[str]:
        domain_metadata = {
            urn: metadata
            for urn, metadata in self.entity_graph.items()
            if urn.startswith("urn:li:domain:")
        }
        domain_properties_metadata = {
            urn: metadata["domainProperties"].name
            for urn, metadata in domain_metadata.items()
            if "domainProperties" in metadata
            and isinstance(metadata["domainProperties"], DomainPropertiesClass)
        }
        urn_match = [
            urn
            for urn, name in domain_properties_metadata.items()
            if name == domain_name
        ]
        if urn_match:
            return urn_match[0]
        else:
            return None

    def get_data_product_urn_by_name(self, data_product_name: str) -> Optional[str]:
        data_product_metadata = {
            urn: metadata
            for urn, metadata in self.entity_graph.items()
            if urn.startswith("urn:li:dataProduct:")
        }
        data_product_properties_metadata = {
            urn: metadata["dataProductProperties"].name
            for urn, metadata in data_product_metadata.items()
            if "dataProductProperties" in metadata
            and isinstance(
                metadata["dataProductProperties"], DataProductPropertiesClass
            )
        }
        urn_match = [
            urn
            for urn, name in data_product_properties_metadata.items()
            if name == data_product_name
        ]
        if urn_match:
            return urn_match[0]
        else:
            return None

    def emit(
        self,
        item: Union[
            MetadataChangeEvent,
            MetadataChangeProposal,
            MetadataChangeProposalWrapper,
            UsageAggregationClass,
        ],
        callback: Union[Callable[[Exception, str], None], None] = None,
        emit_mode: Optional[EmitMode] = None,
    ) -> None:
        self.emitted.append(item)  # type: ignore

    def emit_mce(self, mce: MetadataChangeEvent) -> None:
        self.emitted.append(mce)

    def emit_mcp(
        self,
        mcp: Union[MetadataChangeProposal, MetadataChangeProposalWrapper],
        async_flag: Optional[bool] = None,
        emit_mode: Optional[EmitMode] = None,
        wait_timeout: Optional[timedelta] = timedelta(seconds=3600),
    ) -> None:
        self.emitted.append(mcp)

    def get_entities(
        self,
        entity_name: str,
        urns: List[str],
        aspects: Optional[List[str]] = None,
        with_system_metadata: bool = False,
    ) -> Dict[str, Dict[str, Tuple[_Aspect, Optional[SystemMetadataClass]]]]:
        result: Dict[str, Dict[str, Tuple[_Aspect, Optional[SystemMetadataClass]]]] = {}
        for urn, entity in self.entity_graph.items():
            if urn not in urns:
                continue
            if urn not in result:
                result[urn] = {}
            for aspect_name, aspect in entity.items():
                if aspects and aspect_name not in aspects:
                    continue
                # Mock implementation always returns None for system metadata
                system_metadata = None
                result[urn][aspect_name] = (aspect, system_metadata)
        return result

    def get_emitted(
        self,
    ) -> List[
        Union[
            MetadataChangeEvent, MetadataChangeProposal, MetadataChangeProposalWrapper
        ]
    ]:
        return self.emitted

    def sink_to_file(self, file: Path) -> None:
        write_metadata_file(file, self.emitted)


class MockDataHubGraphWithSearch(MockDataHubGraph):
    """MockDataHubGraph that answers exists and get_urns_by_filter from
    entity_graph, instead of through execute_graphql as the base class does."""

    def exists(self, entity_urn: str) -> bool:
        return entity_urn in self.entity_graph

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        if aspects is not None:
            # As DataHubGraph.get_entity_raw does, so callers can't pass an empty list here.
            assert aspects, "if provided, aspects must be a non-empty list"
        stored = self.entity_graph.get(entity_urn, {})
        return {
            "aspects": {
                name: {
                    "value": pre_json_transform(
                        aspect if isinstance(aspect, dict) else aspect.to_obj()
                    ),
                    "version": 1,
                }
                for name, aspect in stored.items()
                if aspects is None or name in aspects
            }
        }

    def get_urns_by_filter(  # type: ignore[override]
        self,
        *,
        entity_types: Optional[List[str]] = None,
        extraFilters: Optional[List[Dict[str, Any]]] = None,
        **kwargs: Any,
    ) -> Iterable[str]:
        """Supports EQUAL filters on top-level fields of the entity's properties
        aspect, including their ``.keyword`` subfield and ``has<Field>`` flags
        (e.g. domainProperties ``name``, ``parentDomain.keyword``,
        ``hasParentDomain``)."""

        def field_value(properties: Any, field: str) -> Any:
            field = field.removesuffix(".keyword")
            if hasattr(properties, field):
                return getattr(properties, field)
            if field.startswith("has"):
                flag_of = field[3].lower() + field[4:]
                return "true" if getattr(properties, flag_of, None) else "false"
            return None

        for urn, aspects in self.entity_graph.items():
            entity_type = urn.split(":")[2]
            if entity_types and entity_type not in entity_types:
                continue
            aspect_name = f"{entity_type}Properties"
            properties = aspects.get(aspect_name)
            if isinstance(properties, dict):
                # import_file stores raw dict aspects; normalize them like get_aspect.
                properties = ASPECT_NAME_MAP[aspect_name].from_obj(properties)
            if all(
                properties is not None
                and field_value(properties, rule["field"]) in rule["values"]
                for rule in extraFilters or []
            ):
                yield urn
