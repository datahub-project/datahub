import dataclasses
import itertools
import json
import logging
import re
import time
from typing import (
    AbstractSet,
    Any,
    Callable,
    Dict,
    Generator,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
    Union,
    cast,
)
from urllib.parse import urljoin

import sqlglot
import sqlglot.errors
import sqlglot.expressions as sqlglot_exp
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import DatabricksError
from databricks.sdk.errors import OperationFailed
from databricks.sdk.service.catalog import TableType
from typing_extensions import LiteralString

from datahub.api.entities.external.unity_catalog_external_entites import UnityCatalogTag
from datahub.emitter import mce_builder
from datahub.emitter.mce_builder import (
    UNKNOWN_USER,
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
    make_domain_urn,
    make_group_urn,
    make_ml_model_group_urn,
    make_schema_field_urn,
    make_ts_millis,
    make_user_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import (
    CatalogKey,
    CatalogKeyWithMetastore,
    ContainerKey,
    MetastoreKey,
    NotebookKey,
    UnitySchemaKey,
    UnitySchemaKeyWithMetastore,
    UnityVolumeFolderKey,
    UnityVolumeFolderKeyWithMetastore,
    UnityVolumeKey,
    UnityVolumeKeyWithMetastore,
    add_dataset_to_container,
    add_entity_to_container,
    gen_containers,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    SourceCapability,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws import s3_util
from datahub.ingestion.source.aws.s3_util import (
    make_s3_urn_for_lineage,
    strip_s3_prefix,
)
from datahub.ingestion.source.common.semantic_model_gate import (
    resolve_and_report_emission,
)
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.state.entity_removal_state import (
    GenericCheckpointState,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source.unity import federation, proxy_types as unity_proxy_types
from datahub.ingestion.source.unity.analyze_profiler import UnityCatalogAnalyzeProfiler
from datahub.ingestion.source.unity.config import (
    FederationConnectionDetail,
    UnityCatalogAnalyzeProfilerConfig,
    UnityCatalogSourceConfig,
    UnityCatalogSQLAlchemyProfilerConfig,
)
from datahub.ingestion.source.unity.connection import (
    create_workspace_client,
    get_sql_connection_params,
)
from datahub.ingestion.source.unity.connection_test import UnityCatalogConnectionTest
from datahub.ingestion.source.unity.data_quality import (
    UnityCatalogDataQualityExtractor,
)
from datahub.ingestion.source.unity.genie import GenieSpaceExtractor
from datahub.ingestion.source.unity.hive_metastore_proxy import (
    HIVE_METASTORE,
    HiveMetastoreProxy,
)
from datahub.ingestion.source.unity.identifier_helper import split_databricks_identifier
from datahub.ingestion.source.unity.metric_view_semantic_model import (
    MEASURE_REF_RE as _MEASURE_REF_RE,
    MetricViewEntityContext,
    UnityMetricViewSemanticModelMapper,
)
from datahub.ingestion.source.unity.metric_view_spec import (
    SOURCE_KEY,
    MetricViewSpec,
    merge_column_metadata,
    parse_metric_view_spec,
)
from datahub.ingestion.source.unity.pipeline_expectations import (
    UnityCatalogPipelineExpectationsExtractor,
)
from datahub.ingestion.source.unity.platform_resource_repository import (
    UnityCatalogPlatformResourceRepository,
)
from datahub.ingestion.source.unity.profiler import UnityCatalogProfiler
from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy
from datahub.ingestion.source.unity.proxy_types import (
    DATA_TYPE_REGISTRY,
    VOLUMES_ROOT,
    Catalog,
    CatalogType,
    Column,
    CustomCatalogType,
    HiveTableType,
    Metastore,
    Model,
    ModelVersion,
    Notebook,
    NotebookId,
    Schema,
    ServicePrincipal,
    Table,
    TableReference,
    Volume,
    escape_unity_name,
)
from datahub.ingestion.source.unity.report import UnityCatalogReport
from datahub.ingestion.source.unity.tag_entities import (
    UnityCatalogTagPlatformResource,
    UnityCatalogTagPlatformResourceId,
)
from datahub.ingestion.source.unity.usage import UnityCatalogUsageExtractor
from datahub.ingestion.source.unity.volume_datasets import (
    MAX_URN_BYTES,
    VolumeDataset,
    VolumeFileFormat,
    infer_volume_file_schema,
    spec_may_hold,
    urn_encoded_length,
    volume_schema_inferrer,
)
from datahub.metadata.com.linkedin.pegasus2avro.common import (
    GlobalTags,
    MetadataAttribution,
    Siblings,
    TagAssociation,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetLineageType,
    FineGrainedLineage,
    FineGrainedLineageDownstreamType,
    FineGrainedLineageUpstreamType,
    Upstream,
    UpstreamLineage,
    ViewProperties,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    BrowsePathEntryClass,
    BrowsePathsClass,
    DataPlatformInstanceClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    DomainsClass,
    ForeignKeyConstraintClass,
    MLModelPropertiesClass,
    MySqlDDLClass,
    NullTypeClass,
    OtherSchemaClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    SubTypesClass,
    TimeStampClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import (
    AiAgentUrn,
    MlModelGroupUrn,
    MlModelUrn,
    StructuredPropertyUrn,
    TagUrn,
)
from datahub.sdk import MLModel, MLModelGroup
from datahub.sql_parsing.schema_resolver import SchemaInfo, SchemaResolver
from datahub.sql_parsing.schema_resolver_provider import SchemaResolverProvider
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.hive_schema_to_avro import (
    get_column_descriptions_from_type_json,
    get_schema_fields_for_hive_column,
)
from datahub.utilities.registries.domain_registry import DomainRegistry
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path
from datahub.utilities.urns.urn import guess_entity_type

logger: logging.Logger = logging.getLogger(__name__)

_METRIC_VIEW_SKIPPED: LiteralString = (
    "The metric view was skipped: it is emitted neither as a semantic model nor "
    "as a `Metric View` dataset, so its type does not change between runs. With "
    "stateful ingestion, the semantic model, metrics and logical datasets a "
    "previous run ingested for it are kept rather than removed as stale; a "
    "`Metric View` dataset from a run that emitted metric views as datasets is "
    "removed."
)

# Databricks external lineage can return object-storage paths with a trailing
# partition-set component in brace-list syntax, e.g.
#   s3://bucket/topics/event/{20260410,20260411,20260412}
# The braces and (crucially) the commas are illegal in a DataHub dataset URN
# name segment — the comma is the URN field delimiter — so such a path yields a
# URN that GMS rejects. These characters only ever appear in the partition
# component, so we drop every path component from the first offending one
# onward, pointing lineage at the parent table path.
_S3_PARTITION_ILLEGAL_CHARS = re.compile(r"[{},]")


def _strip_s3_partition_from_path(path: str) -> str:
    """Drop a trailing partition-set component (and anything after it) from an
    object-storage path so the resulting URN is well-formed.

    Returns the path unchanged when it has no offending component."""
    scheme, sep, remainder = path.partition("://")
    if not sep:
        return path
    cleaned = []
    for component in remainder.split("/"):
        if _S3_PARTITION_ILLEGAL_CHARS.search(component):
            break
        if component:
            cleaned.append(component)
    if not cleaned:
        return path
    return f"{scheme}://{'/'.join(cleaned)}"


_VOLUME_LINEAGE_PREFIXES = (VOLUMES_ROOT, f"dbfs:{VOLUMES_ROOT}")


def _listed_completely(dataset_path: str, failed_dirs: Set[str]) -> bool:
    """False when a folder at, under or above the dataset could not be listed,
    so its file counts, sizes and schema sample would be partial."""
    return not any(
        failed == dataset_path
        or failed.startswith(f"{dataset_path}/")
        or dataset_path.startswith(f"{failed}/")
        for failed in failed_dirs
    )


# PyYAML's safe_load follows YAML 1.1, which coerces bareword keys/values
# `on`/`off`/`yes`/`no` to booleans. Databricks metric-view join entries use
# `on:` as a key (the SQL join predicate), which would silently become `True`.
# This loader removes the YAML 1.1 bool resolver, matching YAML 1.2 behavior.
class _MetricViewYamlLoader(yaml.SafeLoader):
    pass


_MetricViewYamlLoader.yaml_implicit_resolvers = {
    ch: [(tag, regex) for tag, regex in resolvers if tag != "tag:yaml.org,2002:bool"]
    for ch, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
# Restore only the YAML 1.2 bool spelling: true/True/TRUE, false/False/FALSE.
_MetricViewYamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def _safe_load_metric_view_yaml(stream: str) -> Any:
    """Safe-load (SafeLoader subclass) with YAML 1.2 bool spelling so `on:` stays a string key."""
    loader = _MetricViewYamlLoader(stream)
    try:
        return loader.get_single_data()
    finally:
        loader.dispose()


def _parse_metric_view_source(
    raw: str,
    *,
    default_catalog: str,
    default_metastore: Optional[str],
) -> Optional[TableReference]:
    # Returns None for subqueries, 1-part names, or malformed input so the caller falls back to REST lineage.
    if not raw:
        logger.debug("metric view source rejected: empty input")
        return None
    if any(ch in raw for ch in ("(", "\n")):
        logger.debug("metric view source rejected (subquery / newline): %r", raw)
        return None
    if any(ch in raw for ch in (" ", "\t")) and "`" not in raw:
        logger.debug("metric view source rejected (unquoted whitespace): %r", raw)
        return None
    parts = split_databricks_identifier(raw)
    if parts is None:
        logger.debug("metric view source rejected (unterminated backtick): %r", raw)
        return None
    if len(parts) == 3:
        catalog, schema, name = parts
    elif len(parts) == 2:
        catalog = default_catalog
        schema, name = parts
    else:
        logger.debug(
            "metric view source rejected (need 2 or 3 parts, got %d): %r",
            len(parts),
            raw,
        )
        return None
    if not (catalog and schema and name):
        logger.debug("metric view source rejected (empty part after split): %r", raw)
        return None
    return TableReference(
        metastore=default_metastore,
        catalog=catalog,
        schema=schema,
        table=name,
    )


@dataclasses.dataclass(frozen=True)
class _ExternalSchemaKey:
    """Identity of an external federated source's schema scope. Used as the cache
    key for the bulk-loaded SchemaResolver; a frozen dataclass (not a bare tuple) so
    its string-typed slots can't be silently transposed."""

    platform: str
    platform_instance: Optional[str]
    env: str
    remote_database: Optional[str]
    # Whether the external URN's name is lower-cased (the external source's own
    # convert_urns_to_lowercase). The id-prefix scope must fold the same way.
    lowercase_urns: bool = True

    def id_prefix(self) -> Optional[str]:
        """Prefix of the external dataset id (`[platform_instance.]database.`) used
        to scope the bulk schema fetch, or None for two-tier platforms (no database).
        The database segment is folded to match how the URN name was built; the
        platform_instance segment is not (the URN doesn't fold it)."""
        if not self.remote_database:
            return None
        database = (
            self.remote_database.lower()
            if self.lowercase_urns
            else self.remote_database
        )
        parts = [p for p in (self.platform_instance, database) if p]
        return ".".join(parts) + "."


@platform_name("Databricks")
@config_class(UnityCatalogSourceConfig)
@capability(SourceCapability.SCHEMA_METADATA, "Enabled by default")
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(SourceCapability.LINEAGE_COARSE, "Enabled by default")
@capability(SourceCapability.LINEAGE_FINE, "Enabled by default")
@capability(SourceCapability.USAGE_STATS, "Enabled by default")
@capability(
    SourceCapability.OPERATION_CAPTURE,
    "Enabled by default via usage extraction, can be disabled via `include_operational_stats`",
)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.DOMAINS, "Supported via the `domain` config field")
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default",
    subtype_modifier=[
        SourceCapabilityModifier.CATALOG,
        SourceCapabilityModifier.SCHEMA,
    ],
)
@capability(SourceCapability.OWNERSHIP, "Supported via the `include_ownership` config")
@capability(
    SourceCapability.DATA_PROFILING, "Supported via the `profiling.enabled` config"
)
@capability(
    SourceCapability.DELETION_DETECTION,
    "Enabled by default via stateful ingestion",
    supported=True,
)
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
@support_status(SupportStatus.GA)
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class UnityCatalogSource(StatefulIngestionSourceBase, TestableSource):
    """
    This plugin extracts the following metadata from Databricks Unity Catalog:
    - metastores
    - schemas
    - tables and column lineage
    - Unity Catalog volumes (named storage locations), and optionally datasets inside them
    - model and model versions
    - Genie agents (opt-in)
    """

    config: UnityCatalogSourceConfig
    unity_catalog_api_proxy: UnityCatalogApiProxy
    platform: str = "databricks"
    platform_instance_name: Optional[str]
    sql_parser_schema_resolver: SchemaResolver
    view_lineage_schema_resolver: Optional[SchemaResolver] = None
    platform_resource_repository: Optional[UnityCatalogPlatformResourceRepository] = (
        None
    )
    sql_parsing_aggregator: Optional[SqlParsingAggregator] = None

    def get_report(self) -> UnityCatalogReport:
        return self.report

    def __init__(self, ctx: PipelineContext, config: UnityCatalogSourceConfig):
        super().__init__(config, ctx)

        self.config = config
        self.report: UnityCatalogReport = UnityCatalogReport()

        # Always create the schema resolver up front so that every processed
        # table (UC and hive-metastore) can register its schema for SQL parsing.
        # The usage extractor receives this instance so unqualified table refs
        # in queries are resolved correctly.
        self.sql_parser_schema_resolver = SchemaResolver(
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            keep_platform_instance_case=True,
        )

        workspace_client = create_workspace_client(self.config)
        self.init_hive_metastore_proxy(workspace_client)

        self.unity_catalog_api_proxy = UnityCatalogApiProxy(
            workspace_client,
            report=self.report,
            hive_metastore_proxy=self.hive_metastore_proxy,
            lineage_data_source=config.lineage_data_source,
            usage_data_source=config.usage_data_source,
            databricks_api_page_size=config.databricks_api_page_size,
        )

        self.external_url_base = urljoin(self.config.workspace_url, "/explore/data")

        # Determine the platform_instance_name
        self.platform_instance_name = self.config.platform_instance
        if self.config.include_metastore:
            self.platform_instance_name = (
                config.workspace_name
                if config.workspace_name is not None
                else config.workspace_url.split("//")[1].split(".")[0]
            )

        if self.config.domain:
            self.domain_registry = DomainRegistry(
                cached_domains=[k for k in self.config.domain], graph=self.ctx.graph
            )

        # Global map of service principal application id -> ServicePrincipal
        self.service_principals: Dict[str, ServicePrincipal] = {}
        # Formats whose inferrer failed to import, so later datasets in that
        # format are not downloaded for nothing.
        self._volume_schema_formats_missing: Set[VolumeFileFormat] = set()
        self.groups: List[str] = []
        # Global set of table refs
        self.table_refs: Set[TableReference] = set()
        self.view_refs: Set[TableReference] = set()
        self.notebooks: FileBackedDict[Notebook] = FileBackedDict()

        # Global map of tables, for profiling
        self.tables: FileBackedDict[Table] = FileBackedDict()
        # Data quality matches results by table_id at a later stage; keeping only the
        # reference avoids a second full copy of every Table.
        self.dq_tables: FileBackedDict[TableReference] = FileBackedDict()
        # Semantic-model mode only: dataset URNs processed so far, and lineage
        # held back because an upstream not processed yet may be a metric view.
        self._processed_dataset_urns: Set[str] = set()
        self._deferred_lineage: FileBackedDict[UpstreamLineageClass] = FileBackedDict()
        if self.ctx.graph:
            self.platform_resource_repository = UnityCatalogPlatformResourceRepository(
                self.ctx.graph, platform_instance=self.platform_instance_name
            )
        else:
            self.platform_resource_repository = None

        if self.config._forced_disable_tag_extraction:
            self.report.warning(
                message="Tag Extraction is disabled due to missing warehouse_id in config",
                context="configuration-conflicts",
                log=False,
            )

        if self.config._forced_disable_hive_metastore_extraction:
            self.report.warning(
                message="Hive Metastore Extraction is disabled due to missing warehouse_id in config",
                context="configuration-conflicts",
                log=False,
            )

        if self.config._forced_disable_data_quality_extraction:
            self.report.warning(
                message="Data Quality assertion extraction is disabled due to missing warehouse_id in config",
                context="configuration-conflicts",
                log=False,
            )

        # SDK lacks TableType.METRIC_VIEW; warn so the no-op flag isn't silent.
        if (
            self.config.include_metric_views
            and not unity_proxy_types.metric_view_supported()
        ):
            try:
                from databricks.sdk.version import __version__ as _sdk_version
            except Exception:
                _sdk_version = "unknown"
            self.report.warning(
                message="databricks-sdk does not expose TableType.METRIC_VIEW. "
                "Metric views will be emitted as plain Tables. Upgrade databricks-sdk "
                "to >= 0.58.0 (the release that added this enum) to enable "
                "metric-view ingestion.",
                context=f"include_metric_views has no effect with databricks-sdk {_sdk_version}",
            )

        # Set by _resolve_semantic_model_emission when metric views are emitted as
        # semanticModel/metric entities.
        self._metric_view_semantic_model_mapper: Optional[
            UnityMetricViewSemanticModelMapper
        ] = None

        # Include platform resource repository in report for automatic cache statistics
        if self.config.include_tags and self.platform_resource_repository:
            self.report.tag_urn_resolver_cache = self.platform_resource_repository

        # Federation property definitions are emitted lazily, the first time a
        # foreign catalog is encountered, so non-federation workspaces never see them.
        self._federation_defs_emitted: bool = False
        # Federation target resolution is identical for every table in a catalog;
        # caching by catalog name avoids re-resolving (and re-warning) per table.
        # Keyed by catalog (not connection) because two foreign catalogs can share
        # one connection while pointing at different remote databases.
        self._federation_resolution_cache: Dict[
            Optional[str],
            Tuple[
                Optional[FederationConnectionDetail],
                Optional[federation.FederationTarget],
            ],
        ] = {}
        # Bulk-loads external-source schemas via a scrolling query (scoped to the
        # mirrored remote database) and resolves each foreign table's schema from the
        # in-memory cache, instead of one graph round-trip per foreign table.
        self._schema_resolver_provider: Optional[SchemaResolverProvider] = (
            SchemaResolverProvider(graph=self.ctx.graph)
            if self.ctx.graph is not None
            else None
        )
        # Resolver cached per external schema scope (None if the bulk load failed)
        # so a failed or already-loaded scope isn't fetched again per table.
        self._external_schema_resolvers: Dict[
            _ExternalSchemaKey, Optional[SchemaResolver]
        ] = {}

    def init_hive_metastore_proxy(self, workspace_client: WorkspaceClient) -> None:
        self.hive_metastore_proxy: Optional[HiveMetastoreProxy] = None
        if self.config.include_hive_metastore:
            try:
                # The SQLAlchemy URL carries no credentials; auth and the warehouse
                # route come from the workspace client. User connect_args win so
                # recipes that set them explicitly keep working.
                options = {
                    **self.config.options,
                    "connect_args": {
                        **get_sql_connection_params(workspace_client),
                        **self.config.options.get("connect_args", {}),
                    },
                }
                self.hive_metastore_proxy = HiveMetastoreProxy(
                    self.config.get_sql_alchemy_url(HIVE_METASTORE),
                    options,
                    self.report,
                )
                self.report.hive_metastore_catalog_found = True

                if self.config.include_table_lineage:
                    # View lineage resolves column schemas for tables this run did
                    # not ingest lazily from the graph, which is bounded by the
                    # view definitions; every processed table is registered here as
                    # well. Usage keeps the local-only sql_parser_schema_resolver,
                    # whose lookups would scale with query history.
                    self.view_lineage_schema_resolver = SchemaResolver(
                        platform=self.platform,
                        platform_instance=self.config.platform_instance,
                        env=self.config.env,
                        graph=self.ctx.graph,
                        keep_platform_instance_case=True,
                    )
                    self.sql_parsing_aggregator = SqlParsingAggregator(
                        platform=self.platform,
                        platform_instance=self.config.platform_instance,
                        env=self.config.env,
                        schema_resolver=self.view_lineage_schema_resolver,
                        generate_lineage=True,
                        generate_queries=False,
                        generate_usage_statistics=False,
                        generate_operations=False,
                    )
                    self.report.sql_aggregator = self.sql_parsing_aggregator.report
            except Exception as e:
                logger.debug("Exception", exc_info=True)
                self.warn(
                    logger,
                    HIVE_METASTORE,
                    f"Failed to connect to hive_metastore due to {e}",
                )
                self.report.hive_metastore_catalog_found = False

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        try:
            config = UnityCatalogSourceConfig.parse_obj_allow_extras(config_dict)
        except Exception as e:
            return TestConnectionReport(
                internal_failure=True,
                internal_failure_reason=f"Failed to parse config due to {e}",
            )
        return UnityCatalogConnectionTest(config).get_connection_test()

    @classmethod
    def create(cls, config_dict, ctx):
        config = UnityCatalogSourceConfig.model_validate(config_dict)
        return cls(ctx=ctx, config=config)

    def _start_warehouse_or_report_failure(
        self, report_as_warning: bool = False
    ) -> bool:
        """Start the warehouse and wait for it; report a failure and return False.

        report_as_warning is for optional stages, whose missing warehouse should not
        fail the run.
        """
        warehouse_id = self.config.profiling.warehouse_id
        report = self.report.warning if report_as_warning else self.report.failure
        try:
            wait_on_warehouse = self.unity_catalog_api_proxy.start_warehouse()
        except TimeoutError as e:
            # The Databricks SDK raises a plain TimeoutError (not a DatabricksError)
            # once its retry budget is exhausted on the start request itself, e.g.
            # when the workspace host is unreachable at the network layer.
            report(
                message="Timed out reaching the Databricks workspace to start the SQL warehouse",
                context=(
                    f"SQL warehouse {warehouse_id}: verify network connectivity to "
                    "the Databricks workspace host (firewall/proxy/egress)"
                ),
                exc=e,
            )
            return False
        if wait_on_warehouse is None:
            report(
                message="SQL warehouse not found",
                context=f"SQL warehouse {warehouse_id} not found",
            )
            return False
        try:
            # Waits (can take several minutes) for the warehouse to reach a running state.
            wait_on_warehouse.result()
        # OperationFailed (a RuntimeError, not a DatabricksError) is raised when the
        # warehouse lands in a failure state such as STOPPED or DELETED.
        except (TimeoutError, DatabricksError, OperationFailed) as e:
            report(
                message="Failed to start the Databricks SQL warehouse",
                context=(
                    f"SQL warehouse {warehouse_id} did not reach a running state "
                    "(it may have stopped or been deleted, be slow to start, or the "
                    "workspace may be unreachable)"
                ),
                exc=e,
            )
            return False
        return True

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        with self.report.new_stage("Ingestion Setup"):
            if self.config.include_hive_metastore:
                with self.report.new_stage("Start warehouse"):
                    if not self._start_warehouse_or_report_failure():
                        return

        self._resolve_semantic_model_emission()

        if self.config.include_ownership:
            with self.report.new_stage("Ingest service principals"):
                self.build_service_principal_map()
                self.build_groups_map()
        if self.config.include_notebooks:
            with self.report.new_stage("Ingest notebooks"):
                yield from self.process_notebooks()

        yield from self.process_metastores()
        yield from self._gen_deferred_lineage()

        yield from self.get_view_lineage()

        if self.config.include_notebooks:
            with self.report.new_stage("Notebook lineage"):
                for notebook in self.notebooks.values():
                    wu = self._gen_notebook_lineage(notebook)
                    if wu:
                        yield wu

        if self.config.include_usage_statistics:
            with self.report.new_stage("Ingest usage"):
                usage_extractor = UnityCatalogUsageExtractor(
                    config=self.config,
                    report=self.report,
                    proxy=self.unity_catalog_api_proxy,
                    table_urn_builder=self.gen_dataset_urn,
                    user_urn_builder=self.gen_user_urn,
                    schema_resolver=self.sql_parser_schema_resolver,
                )
                yield from usage_extractor.get_usage_workunits(
                    self.table_refs | self.view_refs
                )

        # Pipeline expectations are REST-only and independent of the SQL warehouse, so
        # extract them before the warehouse-gated profiling block (which returns early
        # if the warehouse can't start).
        if self.config.pipeline_expectations.enabled:
            yield from self._gen_pipeline_expectation_workunits()

        if self.config.is_profiling_enabled():
            yield from self._gen_profiling_workunits()

        if self.config.data_quality.enabled:
            yield from self._gen_data_quality_workunits()

    def _gen_pipeline_expectation_workunits(self) -> Iterable[MetadataWorkUnit]:
        # Dataset URNs embed the metastore id only when include_metastore is on; pass
        # it through so expectation assertions resolve to the same dataset.
        metastore_id: Optional[str] = None
        if self.config.include_metastore:
            metastore = self.unity_catalog_api_proxy.assigned_metastore()
            if metastore is not None:
                metastore_id = metastore.id

        # Restrict expectations to datasets actually ingested this run. Table
        # ingestion (process_metastores) has already populated table_refs/view_refs by
        # this point, applying every filter that gates a dataset — the catalogs
        # allowlist, catalog/schema/table patterns, include_views/view_pattern, and
        # include_tables. Key the ingested refs case-insensitively (ignoring
        # TableReference.last_updated) so a Lakeflow/Unity Catalog casing difference
        # still matches, and resolve to the canonical ingested ref so the URN uses the
        # catalog's casing rather than the event log's.
        ingested_by_key = {
            str(ref).lower(): ref for ref in (self.table_refs | self.view_refs)
        }

        def resolve_ingested_ref(ref: TableReference) -> Optional[TableReference]:
            return ingested_by_key.get(str(ref).lower())

        with self.report.new_stage("Ingest pipeline expectations"):
            extractor = UnityCatalogPipelineExpectationsExtractor(
                config=self.config.pipeline_expectations,
                report=self.report,
                proxy=self.unity_catalog_api_proxy,
                dataset_urn_builder=self.gen_dataset_urn,
                metastore=metastore_id,
                resolve_ingested_ref=resolve_ingested_ref,
                start_time=self.config.start_time,
                end_time=self.config.end_time,
                platform_instance=self.platform_instance_name,
            )
            yield from extractor.get_workunits()

    def _gen_profiling_workunits(self) -> Iterable[MetadataWorkUnit]:
        with self.report.new_stage("Start warehouse"):
            # Need to start the warehouse again for profiling, as it may have
            # been stopped after ingestion.
            if not self._start_warehouse_or_report_failure():
                return

        with self.report.new_stage("Profiling"):
            if isinstance(self.config.profiling, UnityCatalogAnalyzeProfilerConfig):
                logger.info("Using UnityCatalogAnalyzeProfiler (ANALYZE TABLE method)")
                yield from UnityCatalogAnalyzeProfiler(
                    self.config.profiling,
                    self.report,
                    self.unity_catalog_api_proxy,
                    self.gen_dataset_urn,
                ).get_workunits(self.table_refs)
            elif isinstance(
                self.config.profiling, UnityCatalogSQLAlchemyProfilerConfig
            ):
                logger.info(
                    "Using UnityCatalogProfiler with SQLAlchemyProfiler (method: sqlalchemy)"
                )
                # Use GenericProfiler which will use SQLAlchemyProfiler internally
                yield from UnityCatalogProfiler(
                    config=self.config,
                    profiling_config=self.config.profiling,
                    report=self.report,
                ).get_workunits(list(self.tables.values()))
            else:
                raise ValueError("Unknown profiling config method")

    def _gen_data_quality_workunits(self) -> Iterable[MetadataWorkUnit]:
        if not self.dq_tables:
            # Nothing to match results against, so skip the warehouse cold start.
            return
        # Data quality is optional, so an unavailable warehouse is a warning here
        # rather than a failure of the whole run.
        with self.report.new_stage("Start warehouse"):
            if not self._start_warehouse_or_report_failure(report_as_warning=True):
                return

        with self.report.new_stage("Ingest data quality"):
            dq_extractor = UnityCatalogDataQualityExtractor(
                config=self.config.data_quality,
                report=self.report,
                proxy=self.unity_catalog_api_proxy,
                dataset_urn_builder=self.gen_dataset_urn,
                end_time=self.config.end_time,
                platform_instance=self.platform_instance_name,
            )
            yield from dq_extractor.get_workunits(self.dq_tables)

    def build_service_principal_map(self) -> None:
        try:
            for sp in self.unity_catalog_api_proxy.service_principals():
                self.service_principals[sp.application_id] = sp
        except Exception as e:
            self.report.warning(
                message="Unable to fetch service principals",
                context="service-principals",
                exc=e,
                log=False,
            )

    def build_groups_map(self) -> None:
        try:
            self.groups += self.unity_catalog_api_proxy.groups()
        except Exception as e:
            self.report.warning(
                message="Unable to fetch groups",
                context="groups",
                exc=e,
                log=False,
            )

    def process_notebooks(self) -> Iterable[MetadataWorkUnit]:
        for notebook in self.unity_catalog_api_proxy.workspace_notebooks():
            if not self.config.notebook_ingested(notebook.path):
                self.report.notebooks.dropped(notebook.path)
                continue

            self.notebooks[str(notebook.id)] = notebook
            yield from self._gen_notebook_workunits(notebook)

    def _gen_notebook_workunits(self, notebook: Notebook) -> Iterable[MetadataWorkUnit]:
        properties = {"path": notebook.path}
        if notebook.language:
            properties["language"] = notebook.language.value

        mcps = MetadataChangeProposalWrapper.construct_many(
            entityUrn=self.gen_notebook_urn(notebook),
            aspects=[
                DatasetPropertiesClass(
                    name=notebook.path.rsplit("/", 1)[-1],
                    customProperties=properties,
                    externalUrl=urljoin(
                        self.config.workspace_url, f"#notebook/{notebook.id}"
                    ),
                    created=(
                        TimeStampClass(make_ts_millis(notebook.created_at))
                        if notebook.created_at
                        else None
                    ),
                    lastModified=(
                        TimeStampClass(make_ts_millis(notebook.modified_at))
                        if notebook.modified_at
                        else None
                    ),
                ),
                SubTypesClass(typeNames=[DatasetSubTypes.NOTEBOOK]),
                BrowsePathsClass(paths=notebook.path.split("/")),
                self._create_data_platform_instance_aspect(),
            ],
        )
        for mcp in mcps:
            yield mcp.as_workunit()

        self.report.notebooks.processed(notebook.path)

    def _gen_notebook_lineage(self, notebook: Notebook) -> Optional[MetadataWorkUnit]:
        if not notebook.upstreams:
            return None

        upstreams: List[UpstreamClass] = []
        for upstream_ref in notebook.upstreams:
            timestamp = make_ts_millis(upstream_ref.last_updated)
            upstreams.extend(
                self._create_upstream_class(
                    upstream_urn, DatasetLineageTypeClass.COPY, timestamp
                )
                for upstream_urn in self._notebook_upstream_urns(upstream_ref)
            )

        return MetadataChangeProposalWrapper(
            entityUrn=self.gen_notebook_urn(notebook),
            aspect=UpstreamLineageClass(upstreams=upstreams),
        ).as_workunit()

    def _notebook_upstream_urns(self, upstream_ref: TableReference) -> List[str]:
        # A metric view emitted as a semantic model has no dataset of its own;
        # point the notebook at its logical datasets, as Genie does.
        if self._metric_view_semantic_model_mapper is not None:
            logical_urns = self._metric_view_semantic_model_mapper.logical_dataset_urns(
                upstream_ref
            )
            # Empty for a metric view that was not mapped and has no logical
            # dataset left: its own dataset URN is not emitted either.
            if logical_urns is not None:
                return logical_urns
        return [self.gen_dataset_urn(upstream_ref)]

    def _add_notebook_upstreams(self, table: Table) -> None:
        if not self.config.include_notebooks:
            return
        for notebook_id in table.downstream_notebooks:
            if str(notebook_id) in self.notebooks:
                self.notebooks[str(notebook_id)] = Notebook.add_upstream(
                    table.ref, self.notebooks[str(notebook_id)]
                )

    def _preserve_genie_agent_urn(self, urn: str) -> None:
        # A warned space is not emitted, so stale removal would soft-delete it.
        # Copy the URN forward only when a previous run ingested it. A space
        # that has never been ingested is not tracked.
        self._carry_forward_checkpoint_urns(lambda previous: previous == urn)

    def _preserve_all_genie_agent_urns(self) -> None:
        # Genie is the only aiAgent producer in this source, so after a listing
        # failure every previously ingested agent is kept and stale removal for
        # the other entity types still runs.
        self._carry_forward_checkpoint_urns(
            lambda previous: guess_entity_type(previous) == AiAgentUrn.ENTITY_TYPE
        )

    def _carry_forward_checkpoint_urns(
        self, keep: Callable[[str], bool]
    ) -> Optional[List[str]]:
        """Copy the previous run's URNs that ``keep`` selects into this run's state.

        Returns the URNs carried forward, or None when stale removal is off and
        there is no state to read.
        """
        job_id = StaleEntityRemovalHandler.compute_job_id(self.platform)
        # The current checkpoint is None without reading state when stale
        # removal is off, so check it before loading the last checkpoint.
        current_checkpoint = self.state_provider.get_current_checkpoint(job_id)
        if current_checkpoint is None:
            return None
        current_state = current_checkpoint.state
        if not isinstance(current_state, GenericCheckpointState):
            return None
        last_checkpoint = self.state_provider.get_last_checkpoint(
            job_id, GenericCheckpointState
        )
        if last_checkpoint is None:
            return []
        kept = [urn for urn in last_checkpoint.state.urns if keep(urn)]
        for urn in kept:
            current_state.add_checkpoint_urn(type=guess_entity_type(urn), urn=urn)
        return kept

    def process_metastores(self) -> Iterable[MetadataWorkUnit]:
        metastore: Optional[Metastore] = None
        if self.config.include_metastore:
            metastore = self.unity_catalog_api_proxy.assigned_metastore()
            if not metastore:
                self.report.failure(
                    message="Metastore not found",
                    context="Metastore",
                )
                return
            yield from self.gen_metastore_containers(metastore)
        yield from self.process_catalogs(metastore)
        if self.config.include_genie_spaces:
            with self.report.new_stage("Ingest Genie agents"):
                yield from GenieSpaceExtractor(
                    config=self.config,
                    client=self.unity_catalog_api_proxy.genie,
                    report=self.report,
                    table_urn_builder=self.gen_dataset_urn,
                    metric_view_urns_builder=(
                        self._metric_view_semantic_model_mapper.logical_dataset_urns
                        if self._metric_view_semantic_model_mapper is not None
                        else None
                    ),
                    platform_instance=self.platform_instance_name,
                    metastore=metastore.id if metastore else None,
                    preserve_urn=self._preserve_genie_agent_urn,
                    preserve_all_urns=self._preserve_all_genie_agent_urns,
                ).get_workunits()
        if metastore and self.config.include_metastore:
            self.report.metastores.processed(metastore.id)

    def process_catalogs(
        self, metastore: Optional[Metastore]
    ) -> Iterable[MetadataWorkUnit]:
        for catalog in self._get_catalogs(metastore):
            with self.report.new_stage(f"Ingest catalog {catalog.id}"):
                if not self.config.catalog_pattern.allowed(catalog.id):
                    self.report.catalogs.dropped(catalog.id)
                    continue

                yield from self.gen_catalog_containers(catalog)
                yield from self.process_schemas(catalog)

                self.report.catalogs.processed(catalog.id)

    def _get_catalogs(self, metastore: Optional[Metastore]) -> Iterable[Catalog]:
        pinned = self.config.pinned_catalogs()
        if pinned is not None:
            for catalog_name in pinned:
                catalog = self.unity_catalog_api_proxy.catalog(
                    catalog_name, metastore=metastore
                )
                if catalog:
                    yield catalog
        else:
            yield from self.unity_catalog_api_proxy.catalogs(metastore=metastore)

    def process_schemas(self, catalog: Catalog) -> Iterable[MetadataWorkUnit]:
        for schema in self.unity_catalog_api_proxy.schemas(catalog=catalog):
            if not self.config.schema_pattern.allowed(schema.id):
                self.report.schemas.dropped(schema.id)
                continue

            with self.report.new_stage(f"Ingest schema {schema.id}"):
                yield from self.gen_schema_containers(schema)
                try:
                    yield from self.process_tables(schema)
                    yield from self.process_ml_models(schema)
                    yield from self.process_volumes(schema)
                except Exception as e:
                    logger.exception(f"Error parsing schema {schema}")
                    self.report.warning(
                        message="Missed schema because of parsing issues",
                        context=str(schema),
                        title="Error parsing schema",
                        exc=e,
                        log=False,
                    )
                    continue

                self.report.schemas.processed(schema.id)

    def process_tables(self, schema: Schema) -> Iterable[MetadataWorkUnit]:
        for table in self.unity_catalog_api_proxy.tables(schema=schema):
            rejected_by = self.config.table_like_rejected_by(
                table.ref.qualified_table_name,
                is_view=table.is_view,
                is_metric_view=table.is_metric_view,
            )
            if rejected_by is not None:
                dropped_as = (
                    "view"
                    if table.is_view and rejected_by != "table_pattern"
                    else "table"
                )
                self.report.tables.dropped(
                    table.id, f"{dropped_as} ({table.table_type})"
                )
                if rejected_by == "metric_view_pattern":
                    self.report.metric_views.dropped(table.id)
                continue

            metric_view_spec: Optional[MetricViewSpec] = None
            if table.is_metric_view and self.config.include_metric_views:
                metric_view_spec = self._load_metric_view_spec(table)
                if self._metric_view_semantic_model_mapper is not None:
                    # Not added to table_refs or the profiler's tables: usage and
                    # profiling would write aspects to the metric view's dataset
                    # URN, which this mode does not emit. A view whose YAML cannot
                    # be read is skipped like one that fails to map: emitting it
                    # as a dataset would flip its type between runs.
                    mapped = False
                    if metric_view_spec is None:
                        # Table lineage also finds the notebooks reading the view,
                        # which keep pointing at what is carried forward for it.
                        self._fetch_table_lineage(table)
                        self._skip_unmapped_metric_view(table, error=None)
                    else:
                        mapped = yield from self._process_metric_view_as_semantic_model(
                            table, schema, metric_view_spec
                        )
                    # Kept for a view that failed to map too: its logical
                    # datasets are registered before mapping and kept from the
                    # previous run, so the notebook edge does not change.
                    self._add_notebook_upstreams(table)
                    # A view that failed to map is neither processed nor
                    # filtered; its warning and failure counter account for it.
                    if mapped:
                        self.report.tables.processed(
                            table.id, f"table ({table.table_type})"
                        )
                        self.report.metric_views.processed(table.id)
                    continue

            # After the semantic-model branch: the profiler writes to the dataset
            # URN, which that mode does not emit for a metric view.
            if (
                self.config.is_profiling_enabled()
                and self.config.uses_table_level_profiler()
                and self.config.profiling.pattern.allowed(
                    table.ref.qualified_table_name
                )
                and not table.is_view
            ):
                self.tables[table.ref.qualified_table_name] = table
            # Kept apart from the profiler's tables so enabling data quality never
            # widens what the profiler consumes. Hive metastore tables are left out:
            # anomaly-detection results only exist for Unity Catalog table ids.
            if (
                self.config.data_quality.enabled
                and not table.is_view
                and table.table_id
                and table.ref.catalog != HIVE_METASTORE
            ):
                self.dq_tables[table.table_id] = table.ref

            if table.is_view:
                self.view_refs.add(table.ref)
            else:
                # Keep metric views in table_refs so stateful soft-delete still tracks them.
                self.table_refs.add(table.ref)
            yield from self.process_table(
                table,
                schema,
                metric_view_spec=metric_view_spec,
                metric_view_spec_loaded=True,
            )
            self.report.tables.processed(table.id, f"table ({table.table_type})")
            if table.is_metric_view and self.config.include_metric_views:
                self.report.metric_views.processed(table.id)

    def _volume_path_specs(self, volume: Volume) -> List[PathSpec]:
        root = f"{volume.fs_root}/"
        return [
            spec for spec in self.config.volume_path_specs if spec_may_hold(spec, root)
        ]

    def process_volume_datasets(self, volume: Volume) -> Iterable[MetadataWorkUnit]:
        specs = self._volume_path_specs(volume)
        if not specs:
            return
        if volume.browse_only:
            # BROWSE grants metadata only; listing files needs READ VOLUME.
            self.report.warning(
                title="Volume files not listed",
                message="The principal can only browse this volume, so no datasets "
                "were read from it. Grant READ VOLUME to ingest them.",
                context=volume.id,
            )
            return

        metastore = volume.schema.catalog.metastore
        # Keyed by urn: with lowercased urns, folders differing only by case
        # are one dataset.
        datasets: Dict[str, VolumeDataset] = {}
        failed_dirs: Set[str] = set()
        for volume_file in self.unity_catalog_api_proxy.volume_files(
            volume,
            dir_allowed=lambda path: any(spec_may_hold(spec, path) for spec in specs),
            failed_dirs=failed_dirs,
        ):
            spec = next((s for s in specs if s.allowed(volume_file.path)), None)
            if spec is None:
                continue
            name, path = spec.extract_table_name_and_path(volume_file.path)
            urn = self.gen_volume_dataset_urn(path, metastore)
            dataset = datasets.get(urn)
            if dataset is None:
                dataset = datasets[urn] = VolumeDataset(name=name, path=path)
            dataset.add(volume_file)

        # With lowercased urns, folders differing only by case are one dataset.
        ignore_case = mce_builder.DATASET_URN_TO_LOWER
        if ignore_case:
            failed_dirs = {failed.lower() for failed in failed_dirs}
        emitted_folders: Set[str] = set()
        for dataset in datasets.values():
            try:
                yield from self._gen_volume_dataset_workunits(
                    volume,
                    dataset,
                    emitted_folders,
                    listing_complete=_listed_completely(
                        dataset.path.lower() if ignore_case else dataset.path,
                        failed_dirs,
                    ),
                )
            except Exception as e:
                # A failure, not a warning, so stale-entity removal keeps the
                # dataset a previous run ingested.
                self.report.failure(
                    title="Failed to ingest volume dataset",
                    message="The dataset was skipped.",
                    context=dataset.path,
                    exc=e,
                )

    def _gen_volume_dataset_workunits(
        self,
        volume: Volume,
        dataset: VolumeDataset,
        emitted_folders: Set[str],
        listing_complete: bool = True,
    ) -> Iterable[MetadataWorkUnit]:
        dataset_urn = self.gen_volume_dataset_urn(
            dataset.path, volume.schema.catalog.metastore
        )
        if urn_encoded_length(dataset_urn) > MAX_URN_BYTES:
            self.report.num_volume_datasets_urn_too_long += 1
            self.report.warning(
                title="Volume dataset path too long",
                message="DataHub limits urns to 512 bytes once URL-encoded, so this "
                "dataset was skipped.",
                context=dataset.path,
            )
            return

        container_key = self.gen_volume_key(volume)
        if self.config.include_volume_folders:
            relative = dataset.path[len(volume.fs_root) :].strip("/")
            folder_path = ""
            for segment in [s for s in relative.split("/")[:-1] if s]:
                folder_path = f"{folder_path}/{segment}" if folder_path else segment
                folder_key = self.gen_volume_folder_key(volume, folder_path)
                folder_guid = folder_key.guid()
                if folder_guid not in emitted_folders:
                    emitted_folders.add(folder_guid)
                    self.report.num_volume_folders_emitted += 1
                    yield from gen_containers(
                        container_key=folder_key,
                        name=segment,
                        sub_types=[DatasetContainerSubTypes.FOLDER],
                        parent_container_key=container_key,
                    )
                container_key = folder_key
        yield from add_dataset_to_container(
            container_key=container_key, dataset_urn=dataset_urn
        )

        aspects: List[Any] = [
            DatasetPropertiesClass(
                name=dataset.name,
                qualifiedName=dataset.path,
                customProperties={
                    "volume": volume.id,
                    **(
                        {
                            "number_of_files": str(dataset.num_files),
                            "total_size": str(dataset.total_size),
                        }
                        if listing_complete
                        else {}
                    ),
                },
                lastModified=TimeStampClass(make_ts_millis(dataset.last_modified))
                if dataset.last_modified and listing_complete
                else None,
                externalUrl=self._volume_external_url(volume),
            ),
            SubTypesClass(typeNames=[DatasetSubTypes.DATABRICKS_VOLUME_DATA]),
            self._create_data_platform_instance_aspect(),
            self._get_domain_aspect(
                dataset_name=f"{volume.id}{dataset.path[len(volume.fs_root) :]}"
            ),
        ]
        if self.config.include_volume_dataset_schemas and not listing_complete:
            # A sample picked from a partial listing may not be the newest file.
            self.report.num_volume_dataset_schema_skipped += 1
        elif self.config.include_volume_dataset_schemas:
            schema_metadata = self._volume_dataset_schema(dataset)
            if schema_metadata is not None:
                aspects.append(schema_metadata)

        for mcp in MetadataChangeProposalWrapper.construct_many(
            entityUrn=dataset_urn, aspects=aspects
        ):
            yield mcp.as_workunit()
        self.report.volume_datasets.processed(dataset.path)

    def _volume_dataset_schema(
        self, dataset: VolumeDataset
    ) -> Optional[SchemaMetadataClass]:
        sample, file_format = dataset.sample_file, dataset.sample_format
        max_bytes = self.config.volume_schema_max_bytes
        if (
            sample is None
            or file_format is None
            or (sample.size is not None and sample.size > max_bytes)
        ):
            self.report.num_volume_dataset_schema_skipped += 1
            return None
        if file_format in self._volume_schema_formats_missing:
            self.report.num_volume_dataset_schema_failed += 1
            return None
        try:
            # Built before the download: it raises ImportError without the extra.
            inferrer = volume_schema_inferrer(
                file_format, self.config.volume_schema_max_rows
            )
        except ImportError as e:
            self._volume_schema_formats_missing.add(file_format)
            self.report.num_volume_dataset_schema_failed += 1
            self.report.warning(
                title="Volume dataset schemas need an extra",
                message="Install acryl-datahub[databricks-volume-schemas] to infer "
                "volume dataset schemas.",
                context=f"{file_format}: {sample.path}",
                exc=e,
            )
            return None
        try:
            contents = self.unity_catalog_api_proxy.download_volume_file(
                sample.path, max_bytes
            )
            if contents is None:
                self.report.num_volume_dataset_schema_skipped += 1
                return None
            fields = infer_volume_file_schema(inferrer, contents)
        except Exception as e:
            self.report.num_volume_dataset_schema_failed += 1
            self.report.warning(
                title="Failed to infer volume dataset schema",
                message="The dataset was emitted without a schema.",
                context=sample.path,
                exc=e,
            )
            return None
        if not fields:
            self.report.num_volume_dataset_schema_skipped += 1
            return None
        self.report.num_volume_dataset_schemas_inferred += 1
        return SchemaMetadataClass(
            schemaName=dataset.path,
            platform=make_data_platform_urn(self.platform),
            version=0,
            hash="",
            fields=fields,
            platformSchema=OtherSchemaClass(rawSchema=""),
        )

    def process_table(
        self,
        table: Table,
        schema: Schema,
        *,
        metric_view_spec: Optional[MetricViewSpec] = None,
        metric_view_spec_loaded: bool = False,
    ) -> Iterable[MetadataWorkUnit]:
        dataset_urn = self.gen_dataset_urn(table.ref)
        yield from self.add_table_to_dataset_container(dataset_urn, schema)

        # process_tables loads the spec first to decide on semantic-model mode;
        # reusing it keeps a YAML problem from being reported twice.
        if (
            not metric_view_spec_loaded
            and table.is_metric_view
            and self.config.include_metric_views
        ):
            metric_view_spec = self._load_metric_view_spec(table)

        table_props = self._create_table_property_aspect(table, metric_view_spec)
        tags, table_tags = self._create_table_tags_aspect(table)
        yield from self.gen_platform_resources(table_tags)

        view_props = None
        if table.view_definition:
            view_props = self._create_view_property_aspect(table, metric_view_spec)

        sub_type = self._create_table_sub_type_aspect(table)
        schema_metadata, platform_resources = self._create_schema_metadata_aspect(
            table, metric_view_spec
        )
        yield from platform_resources

        domain = self._get_domain_aspect(dataset_name=table.ref.qualified_table_name)
        ownership = self._create_table_ownership_aspect(table)
        data_platform_instance = self._create_data_platform_instance_aspect()

        if table.is_metric_view and self.config.include_metric_views:
            # REST fallback so subquery sources / parse failures don't lose upstreams.
            lineage = (
                self._extract_metric_view_lineage(table, metric_view_spec)
                if metric_view_spec is not None
                else None
            )
            if lineage is None:
                lineage = self.ingest_lineage(table)
                if lineage is None:
                    self.report.warning(
                        message="Metric view has no upstream lineage: neither YAML parsing "
                        "nor the table-lineage REST API produced any upstreams",
                        context=table.ref.qualified_table_name,
                    )
        else:
            lineage = self.ingest_lineage(table)

        # Fold the foreign-catalog COPY upstream into this single upstreamLineage
        # aspect; a second MCP for the same URN would clobber the lineage above.
        lineage = self._with_federation_lineage(
            lineage, dataset_urn, table, schema_metadata
        )
        lineage = self._redirect_metric_view_upstreams(dataset_urn, lineage)

        self._add_notebook_upstreams(table)

        # Register every processed table's schema so that UC usage and
        # hive-metastore view lineage can resolve unqualified / partial table
        # references in queries.
        self.sql_parser_schema_resolver.add_schema_metadata(
            dataset_urn, schema_metadata
        )
        if self.view_lineage_schema_resolver:
            self.view_lineage_schema_resolver.add_schema_metadata(
                dataset_urn, schema_metadata
            )
        # Hive-metastore views also need their definitions fed to the lineage
        # aggregator so view lineage can be derived via SQL parsing.
        if (
            table.schema.catalog.type == CustomCatalogType.HIVE_METASTORE_CATALOG
            and table.view_definition
            and self.sql_parsing_aggregator
            and not (table.is_metric_view and self.config.include_metric_views)
        ):
            self.sql_parsing_aggregator.add_view_definition(
                view_urn=dataset_urn,
                view_definition=table.view_definition,
                default_db=table.ref.catalog,
                default_schema=table.ref.schema,
            )

        if (
            table_props.customProperties.get("table_type")
            in {"EXTERNAL", "HIVE_EXTERNAL_TABLE"}
            and table_props.customProperties.get("data_source_format") == "DELTA"
            and self.config.emit_siblings
        ):
            storage_location = str(table_props.customProperties.get("storage_location"))
            if any(
                storage_location.startswith(prefix) for prefix in s3_util.S3_PREFIXES
            ):
                browse_path = strip_s3_prefix(storage_location)
                source_dataset_urn = make_dataset_urn_with_platform_instance(
                    "delta-lake",
                    browse_path,
                    self.config.delta_lake_options.platform_instance_name,
                    self.config.delta_lake_options.env,
                )

                yield from self.gen_siblings_workunit(dataset_urn, source_dataset_urn)
                yield from self.gen_lineage_workunit(dataset_urn, source_dataset_urn)

        yield from [
            mcp.as_workunit()
            for mcp in MetadataChangeProposalWrapper.construct_many(
                entityUrn=dataset_urn,
                aspects=[
                    table_props,
                    view_props,
                    sub_type,
                    schema_metadata,
                    domain,
                    ownership,
                    data_platform_instance,
                    lineage,
                    tags,
                ],
            )
        ]

    def process_ml_models(self, schema: Schema) -> Iterable[MetadataWorkUnit]:
        if not self.config.include_ml_models:
            return
        # ml_model_max_results is a hard cap on models ingested per schema, not
        # just an API page size. islice stops pulling once the cap is reached
        # (so a cap of 0 makes no API call at all).
        for ml_model in itertools.islice(
            self.unity_catalog_api_proxy.ml_models(
                schema=schema, max_results=self.config.ml_model_max_results
            ),
            self.config.ml_model_max_results,
        ):
            yield from self.process_ml_model(ml_model, schema)
            ml_model_urn = self.gen_ml_model_urn(ml_model.id)
            for ml_model_version in self.unity_catalog_api_proxy.ml_model_versions(
                ml_model, include_aliases=self.config.include_ml_model_aliases
            ):
                yield from self.process_ml_model_version(
                    ml_model_urn, ml_model_version, schema
                )

    def process_volumes(self, schema: Schema) -> Iterable[MetadataWorkUnit]:
        if not self.config.include_volumes:
            return
        # Contained here so a volume failure (e.g. a missing READ VOLUME/BROWSE
        # grant) doesn't report the schema's already-emitted tables as missed.
        try:
            for volume in self.unity_catalog_api_proxy.volumes(schema):
                if not self.config.volume_pattern.allowed(volume.id):
                    self.report.volumes.dropped(volume.id)
                    continue
                yield from self._gen_volume_workunits(volume)
                try:
                    yield from self.process_volume_datasets(volume)
                except Exception as e:
                    self.report.failure(
                        title="Failed to ingest volume datasets",
                        message="Datasets in this volume were skipped.",
                        context=volume.id,
                        exc=e,
                    )
                self.report.volumes.processed(volume.id)
        except Exception as e:
            # A failure, so this run removes no stale entities rather than the
            # volumes and datasets it could not list.
            self.report.failure(
                title="Failed to ingest volumes",
                message="Volumes in this schema were skipped. Check the READ VOLUME or BROWSE privilege.",
                context=schema.id,
                exc=e,
            )

    def _gen_volume_workunits(self, volume: Volume) -> Iterable[MetadataWorkUnit]:
        catalog_name = volume.schema.catalog.name
        schema_name = volume.schema.name
        volume_tags: List[UnityCatalogTag] = []
        if self.config.include_tags:
            try:
                volume_tags = self.unity_catalog_api_proxy.get_volume_tags(
                    catalog_name
                ).get(volume.id, [])
            except Exception as e:
                self.report.warning(
                    title="Failed to fetch volume tags",
                    message="Volume tags were skipped for this volume.",
                    context=volume.id,
                    exc=e,
                )
            yield from self.gen_platform_resources(volume_tags)

        extra_properties = {
            key: str(value)
            for key, value in {
                "volume_type": volume.volume_type,
                "storage_location": volume.storage_location,
                "volume_id": volume.volume_id,
                "metastore_id": volume.metastore_id,
                "created_by": volume.created_by,
                "updated_by": volume.updated_by,
                "browse_only": volume.browse_only,
                "access_point": volume.access_point,
                "encryption_algorithm": volume.encryption_algorithm,
            }.items()
            if value is not None
        }
        yield from gen_containers(
            container_key=self.gen_volume_key(volume),
            name=volume.name,
            sub_types=[DatasetContainerSubTypes.DATABRICKS_VOLUME],
            parent_container_key=self.gen_schema_key(volume.schema),
            extra_properties=extra_properties,
            domain_urn=self._gen_domain_urn(volume.id),
            description=volume.comment,
            owner_urn=self.get_owner_urn(volume.owner),
            external_url=f"{self.external_url_base}/volumes/{catalog_name}/{schema_name}/{volume.name}",
            tags=[tag.to_datahub_tag_urn().name for tag in volume_tags] or None,
            qualified_name=volume.id,
            created=make_ts_millis(volume.created_at) if volume.created_at else None,
            last_modified=(
                make_ts_millis(volume.updated_at) if volume.updated_at else None
            ),
        )

    def process_ml_model(
        self, ml_model: Model, schema: Schema
    ) -> Iterable[MetadataWorkUnit]:
        ml_model_group = MLModelGroup(
            id=ml_model.id,
            name=ml_model.name,
            platform=self.platform,
            platform_instance=schema.name,
            env=self.config.env,
            description=ml_model.description,
            created=ml_model.created_at,
            last_modified=ml_model.updated_at,
        )
        yield from ml_model_group.as_workunits()
        yield from self.add_model_to_schema_container(str(ml_model_group.urn), schema)
        self.report.ml_models.processed(ml_model.id)

    def process_ml_model_version(
        self, ml_model_urn: str, ml_model_version: ModelVersion, schema: Schema
    ) -> Iterable[MetadataWorkUnit]:
        extra_aspects = []
        if ml_model_version.created_at is not None:
            created_time = int(ml_model_version.created_at.timestamp() * 1000)
            created_actor = (
                f"urn:li:platformResource:{ml_model_version.created_by}"
                if ml_model_version.created_by
                else None
            )
            extra_aspects.append(
                MLModelPropertiesClass(
                    created=TimeStampClass(time=created_time, actor=created_actor),
                )
            )
        custom_properties = {}
        if ml_model_version.signature:
            for key, value in dataclasses.asdict(ml_model_version.signature).items():
                if value:
                    custom_properties[f"signature.{key}"] = json.dumps(value)

        if ml_model_version.run_details:
            if ml_model_version.run_details.tags:
                for key, value in ml_model_version.run_details.tags.items():
                    if value:
                        custom_properties[key] = json.dumps(value)

        ml_model = MLModel(
            id=ml_model_version.id,
            name=ml_model_version.name,
            version=str(ml_model_version.version),
            aliases=ml_model_version.aliases,
            description=ml_model_version.description,
            model_group=ml_model_urn,
            platform=self.platform,
            env=self.config.env,
            last_modified=ml_model_version.updated_at,
            training_metrics=cast(
                Optional[Dict[str, Optional[str]]], ml_model_version.run_details.metrics
            )
            if ml_model_version.run_details and ml_model_version.run_details.metrics
            else None,
            hyper_params=cast(
                Optional[Dict[str, Optional[str]]],
                ml_model_version.run_details.parameters,
            )
            if ml_model_version.run_details and ml_model_version.run_details.parameters
            else None,
            custom_properties=custom_properties if custom_properties else None,
            extra_aspects=extra_aspects,
        )

        yield from ml_model.as_workunits()
        yield from self.add_model_version_to_schema_container(str(ml_model.urn), schema)
        self.report.ml_model_versions.processed(ml_model_version.id)

    def ingest_lineage(self, table: Table) -> Optional[UpstreamLineageClass]:
        lineage_start_time = (
            None if self.config.ignore_start_time_lineage else self.config.start_time
        )
        lineage_end_time = self.config.end_time
        self._fetch_table_lineage(table)

        if self.config.include_column_lineage and table.upstreams:
            if len(table.columns) > self.config.column_lineage_column_limit:
                self.report.num_column_lineage_skipped_column_count += 1

            column_names = [
                column.name
                for column in table.columns[: self.config.column_lineage_column_limit]
            ]
            self.unity_catalog_api_proxy.get_column_lineage(
                table,
                column_names,
                max_workers=self.config.lineage_max_workers,
                start_time=lineage_start_time,
                end_time=lineage_end_time,
            )

        return self._generate_lineage_aspect(self.gen_dataset_urn(table.ref), table)

    def _fetch_table_lineage(self, table: Table) -> List[TableReference]:
        if not self.config.include_table_lineage:
            return []
        self.unity_catalog_api_proxy.table_lineage(
            table,
            include_entity_lineage=self.config.include_notebooks,
            start_time=(
                None
                if self.config.ignore_start_time_lineage
                else self.config.start_time
            ),
            end_time=self.config.end_time,
        )
        return sorted(table.upstreams)

    def _redirect_metric_view_upstreams(
        self, dataset_urn: str, lineage: Optional[UpstreamLineageClass]
    ) -> Optional[UpstreamLineageClass]:
        mapper = self._metric_view_semantic_model_mapper
        if mapper is None:
            return lineage
        self._processed_dataset_urns.add(dataset_urn)
        if lineage is None:
            return None
        own_platform = f"urn:li:dataset:({make_data_platform_urn(self.platform)},"
        if any(
            upstream.dataset.startswith(own_platform)
            and upstream.dataset not in self._processed_dataset_urns
            and not mapper.is_redirected(upstream.dataset)
            for upstream in lineage.upstreams
        ):
            # Emitted after every table is processed, once it is known whether
            # the upstream is a metric view without a dataset of its own.
            self._deferred_lineage[dataset_urn] = lineage
            return None
        return self._redirect_lineage(mapper, lineage)

    def _redirect_lineage(
        self,
        mapper: UnityMetricViewSemanticModelMapper,
        lineage: UpstreamLineageClass,
    ) -> UpstreamLineageClass:
        redirected = mapper.redirect_lineage(lineage)
        if redirected is not lineage:
            self.report.num_metric_view_lineage_redirected += 1
        return redirected

    def _gen_deferred_lineage(self) -> Iterable[MetadataWorkUnit]:
        mapper = self._metric_view_semantic_model_mapper
        if mapper is None:
            return
        for dataset_urn, lineage in self._deferred_lineage.items():
            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=self._redirect_lineage(mapper, lineage),
            ).as_workunit()

    def _generate_lineage_aspect(
        self, dataset_urn: str, table: Table
    ) -> Optional[UpstreamLineageClass]:
        upstreams: List[UpstreamClass] = []
        finegrained_lineages: List[FineGrainedLineage] = []
        for upstream_ref, downstream_to_upstream_cols in sorted(
            table.upstreams.items()
        ):
            upstream_urn = self.gen_dataset_urn(upstream_ref)

            # Should be empty if config.include_column_lineage is False
            finegrained_lineages.extend(
                FineGrainedLineage(
                    upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                    upstreams=[
                        make_schema_field_urn(upstream_urn, upstream_col)
                        for upstream_col in sorted(u_cols)
                    ],
                    downstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                    downstreams=[make_schema_field_urn(dataset_urn, d_col)],
                )
                for d_col, u_cols in sorted(downstream_to_upstream_cols.items())
            )

            timestamp = make_ts_millis(upstream_ref.last_updated)
            upstreams.append(
                self._create_upstream_class(
                    upstream_urn,
                    DatasetLineageTypeClass.TRANSFORMED,
                    timestamp,
                )
            )

        for notebook in table.upstream_notebooks.values():
            timestamp = make_ts_millis(notebook.last_updated)
            upstreams.append(
                self._create_upstream_class(
                    self.gen_notebook_urn(notebook.id),
                    DatasetLineageTypeClass.TRANSFORMED,
                    timestamp,
                )
            )

        if self.config.include_external_lineage:
            volume_upstreams: Set[str] = set()
            for external_ref in table.external_upstreams:
                if not external_ref.has_permission or not external_ref.path:
                    self.report.num_external_upstreams_lacking_permissions += 1
                    logger.warning(
                        f"Lacking permissions for external file upstream on {table.ref}"
                    )
                elif external_ref.path.startswith(_VOLUME_LINEAGE_PREFIXES):
                    volume_urn = self._resolve_volume_lineage_path(
                        external_ref.path, table.schema.catalog.metastore
                    )
                    if volume_urn is None:
                        self.report.num_external_upstreams_volume_unmatched += 1
                    elif volume_urn not in volume_upstreams:
                        volume_upstreams.add(volume_urn)
                        self.report.num_external_upstreams_volume_resolved += 1
                        upstreams.append(
                            UpstreamClass(
                                dataset=volume_urn,
                                type=DatasetLineageTypeClass.COPY,
                            )
                        )
                elif external_ref.path.startswith("s3://"):
                    normalized_path = _strip_s3_partition_from_path(external_ref.path)
                    if normalized_path != external_ref.path:
                        self.report.num_external_upstreams_partition_stripped += 1
                    upstreams.append(
                        UpstreamClass(
                            dataset=make_s3_urn_for_lineage(
                                normalized_path, self.config.env
                            ),
                            type=DatasetLineageTypeClass.COPY,
                        )
                    )
                else:
                    self.report.num_external_upstreams_unsupported += 1
                    logger.warning(
                        f"Unsupported external file upstream on {table.ref}: {external_ref.path}"
                    )

        if upstreams:
            return UpstreamLineageClass(
                upstreams=upstreams,
                fineGrainedLineages=(
                    finegrained_lineages if self.config.include_column_lineage else None
                ),
            )
        else:
            return None

    def _resolve_volume_lineage_path(
        self, path: str, metastore: Optional[Metastore]
    ) -> Optional[str]:
        """The urn of the volume dataset this path reads, or None when no
        volume_path_specs entry this run ingests covers it. Never a guessed
        dataset: an unmatched path would point lineage at nothing."""
        if not self.config.include_volumes:
            return None
        parts: List[str] = []
        for part in path.removeprefix("dbfs:").split("/")[1:]:
            # A brace-list partition set (`{2025,2026}`) ends the path, as for
            # S3; a folder name that only contains a comma does not.
            if part.startswith("{") and part.endswith("}"):
                break
            if part:
                parts.append(part)
        if len(parts) < 4 or f"/{parts[0]}/" != VOLUMES_ROOT:
            return None
        catalog, schema, volume = parts[1], parts[2], parts[3]
        pinned = self.config.pinned_catalogs()
        if pinned is not None and catalog not in pinned:
            return None
        catalog_id = escape_unity_name(catalog)
        if metastore:
            catalog_id = f"{metastore.id}.{catalog_id}"
        if not (
            self.config.catalog_pattern.allowed(catalog_id)
            and self.config.schema_pattern.allowed(
                f"{catalog_id}.{escape_unity_name(schema)}"
            )
            and self.config.volume_pattern.allowed(f"{catalog}.{schema}.{volume}")
        ):
            return None
        normalized = "/" + "/".join(parts)
        for spec in self.config.volume_path_specs:
            if spec.allowed(normalized):
                table_path: Optional[str] = spec.extract_table_name_and_path(
                    normalized
                )[1]
            elif spec.allowed(normalized, ignore_ext=True):
                # A file the spec does not ingest: its folder may hold no
                # dataset, so no lineage rather than a dangling urn.
                continue
            else:
                table_path = spec.fold_dir_to_table(normalized).table_path
            if table_path is None:
                continue
            urn = self.gen_volume_dataset_urn(table_path, metastore)
            return urn if urn_encoded_length(urn) <= MAX_URN_BYTES else None
        return None

    def _get_domain_aspect(self, dataset_name: str) -> Optional[DomainsClass]:
        domain_urn = self._gen_domain_urn(dataset_name)
        if not domain_urn:
            return None
        return DomainsClass(domains=[domain_urn])

    def get_owner_urn(self, user: Optional[str]) -> Optional[str]:
        if self.config.include_ownership and user is not None:
            if user in self.groups:
                return make_group_urn(user)
            return self.gen_user_urn(user)
        return None

    def gen_user_urn(self, user: str) -> str:
        if user in self.service_principals:
            user = self.service_principals[user].display_name
        return make_user_urn(user)

    def _gen_dataset_urn(self, name: str) -> str:
        return make_dataset_urn_with_platform_instance(
            platform=self.platform,
            platform_instance=self.platform_instance_name,
            name=name,
            env=self.config.env,
        )

    def gen_dataset_urn(self, table_ref: TableReference) -> str:
        return self._gen_dataset_urn(str(table_ref))

    def gen_volume_key(self, volume: Volume) -> ContainerKey:
        schema_key = self.gen_schema_key(volume.schema)
        if isinstance(schema_key, UnitySchemaKeyWithMetastore):
            return UnityVolumeKeyWithMetastore(
                **schema_key.model_dump(), volume=volume.name
            )
        assert isinstance(schema_key, UnitySchemaKey)
        return UnityVolumeKey(**schema_key.model_dump(), volume=volume.name)

    def _volume_external_url(self, volume: Volume) -> str:
        return (
            f"{self.external_url_base}/volumes/"
            f"{volume.schema.catalog.name}/{volume.schema.name}/{volume.name}"
        )

    def gen_volume_folder_key(self, volume: Volume, folder_path: str) -> ContainerKey:
        # Folder ids follow dataset urn casing, so a folder whose case changes
        # between runs stays one container when urns are lowercased.
        if mce_builder.DATASET_URN_TO_LOWER:
            folder_path = folder_path.lower()
        base = self.gen_volume_key(volume)
        if isinstance(base, UnityVolumeKeyWithMetastore):
            return UnityVolumeFolderKeyWithMetastore(
                **base.model_dump(), folder_path=folder_path
            )
        return UnityVolumeFolderKey(**base.model_dump(), folder_path=folder_path)

    def gen_volume_dataset_urn(self, path: str, metastore: Optional[Metastore]) -> str:
        # Same metastore scoping as TableReference, so the urn a lineage path
        # resolves to matches the one the volume walk emits.
        return self._gen_dataset_urn(f"{metastore.id}{path}" if metastore else path)

    def gen_ml_model_urn(self, name: str) -> str:
        return make_ml_model_group_urn(
            platform=self.platform,
            group_name=name,
            env=self.config.env,
        )

    def gen_notebook_urn(self, notebook: Union[Notebook, NotebookId]) -> str:
        notebook_id = notebook.id if isinstance(notebook, Notebook) else notebook
        return NotebookKey(
            notebook_id=notebook_id,
            platform=self.platform,
            instance=self.config.platform_instance,
        ).as_urn()

    def _create_upstream_class(
        self,
        dataset_urn: str,
        lineage_type: Union[str, DatasetLineageTypeClass],
        timestamp: Optional[int],
    ) -> UpstreamClass:
        """
        Helper method to create UpstreamClass with optional audit stamp.
        If timestamp is None, audit stamp is omitted.
        """
        if timestamp is not None:
            return UpstreamClass(
                dataset=dataset_urn,
                type=lineage_type,
                auditStamp=AuditStampClass(
                    time=timestamp,
                    actor=UNKNOWN_USER,
                ),
            )
        else:
            return UpstreamClass(
                dataset=dataset_urn,
                type=lineage_type,
            )

    def gen_schema_containers(self, schema: Schema) -> Iterable[MetadataWorkUnit]:
        domain_urn = self._gen_domain_urn(f"{schema.catalog.name}.{schema.name}")
        schema_tags = []
        if self.config.include_tags:
            schema_tags = self.unity_catalog_api_proxy.get_schema_tags(
                schema.catalog.name
            ).get(f"{schema.catalog.name}.{schema.name}", [])
            logger.debug(f"Schema tags for {schema.name}: {schema_tags}")
            # Generate platform resources for schema tags
            yield from self.gen_platform_resources(schema_tags)

        schema_container_key = self.gen_schema_key(schema)
        yield from gen_containers(
            container_key=schema_container_key,
            name=schema.name,
            sub_types=[DatasetContainerSubTypes.SCHEMA],
            parent_container_key=self.gen_catalog_key(catalog=schema.catalog),
            domain_urn=domain_urn,
            description=schema.comment,
            owner_urn=self.get_owner_urn(schema.owner),
            external_url=f"{self.external_url_base}/{schema.catalog.name}/{schema.name}",
            tags=[tag.to_datahub_tag_urn().name for tag in schema_tags]
            if schema_tags
            else None,
        )

    def gen_metastore_containers(
        self, metastore: Metastore
    ) -> Iterable[MetadataWorkUnit]:
        domain_urn = self._gen_domain_urn(metastore.name)

        metastore_container_key = self.gen_metastore_key(metastore)
        yield from gen_containers(
            container_key=metastore_container_key,
            name=metastore.name,
            sub_types=[DatasetContainerSubTypes.DATABRICKS_METASTORE],
            domain_urn=domain_urn,
            description=metastore.comment,
            owner_urn=self.get_owner_urn(metastore.owner),
            external_url=self.external_url_base,
        )

    def _resolve_federation(
        self, catalog: Catalog
    ) -> Tuple[
        Optional[FederationConnectionDetail], Optional[federation.FederationTarget]
    ]:
        """Resolve (and cache) the federation target for a foreign catalog.

        Cached by catalog name because every table in the catalog resolves to the
        same target; this also ensures the unresolved-target warning/counter below
        fire once per catalog rather than once per table. The key is the catalog
        (not the connection): two foreign catalogs can share one connection but
        point at different remote databases via their own OPTIONS.
        """
        if catalog.name in self._federation_resolution_cache:
            return self._federation_resolution_cache[catalog.name]

        detail = (
            self.config.federation_connection_details.get(catalog.connection_name)
            if catalog.connection_name
            else None
        )
        connection = (
            self.unity_catalog_api_proxy.connections().get(catalog.connection_name)
            if catalog.connection_name
            else None
        )
        target = federation.resolve_federation_target(
            connection.connection_type if connection else None,
            options=catalog.options,
            override_platform=detail.platform if detail else None,
            override_database=detail.database if detail else None,
        )
        if target is None:
            self.report.num_federation_targets_unresolved += 1
            self.report.warning(
                title="Could not resolve Lakehouse Federation target",
                message=(
                    "Foreign-catalog tables will not be linked to their external "
                    "source dataset; set federation_connection_details "
                    "(platform/database) or grant the service principal permission "
                    "to list Unity Catalog connections."
                ),
                context=f"catalog={catalog.name}, connection={catalog.connection_name}",
                log=False,
            )

        self._federation_resolution_cache[catalog.name] = (detail, target)
        return detail, target

    def _federation_structured_properties(
        self, catalog: Catalog
    ) -> Optional[Dict[StructuredPropertyUrn, str]]:
        if not (
            catalog.is_foreign_catalog
            and self.config.emit_federation_structured_properties
        ):
            return None
        ns = self.config.federation_structured_property_namespace
        values: Dict[str, str] = {
            federation.FEDERATION_PROP_CATALOG_TYPE: CatalogType.FOREIGN_CATALOG.value
        }
        if catalog.connection_name:
            values[federation.FEDERATION_PROP_CONNECTION] = catalog.connection_name
        _, target = self._resolve_federation(catalog)
        if target:
            values[federation.FEDERATION_PROP_PLATFORM] = target.platform
            if target.remote_database:
                values[federation.FEDERATION_PROP_REMOTE_DATABASE] = (
                    target.remote_database
                )
        return {
            federation.federation_property_urn(ns, suffix): value
            for suffix, value in values.items()
        }

    def _gen_federation_property_definition_workunits(
        self,
    ) -> Iterable[MetadataWorkUnit]:
        """Emit federation structured-property definitions.

        Each definition MCP uses changeType=CREATE with an If-None-Match header, so
        the server creates it only if absent — a pre-existing (e.g. centrally
        managed) definition is left untouched.

        When a graph is available (e.g. a datahub-rest sink), the definitions are
        registered synchronously via the graph rather than yielded into the
        workunit stream. GMS validates a structuredProperties *assignment* against
        an already-committed definition; emitting both in one async batch races and
        the assignment is rejected. A synchronous graph emit commits the definitions
        first. Without a graph (e.g. a file sink), definitions are yielded as
        workunits — such sinks don't validate, so ordering is irrelevant.
        Callers (`gen_catalog_containers`) ensure this runs once per ingestion run.
        """
        if not self.config.emit_federation_structured_properties:
            return
        mcps = federation.federation_property_definition_mcps(
            self.config.federation_structured_property_namespace
        )
        if self.ctx.graph is not None:
            try:
                for mcp in mcps:
                    self.ctx.graph.emit_mcp(mcp)
            except Exception as e:
                # Federation is supplemental: a failure registering the definitions
                # (network / auth / GMS validation) must not abort ingestion. The
                # assignments will simply not resolve until the definitions exist.
                self.report.num_federation_property_defs_failed += 1
                self.report.warning(
                    title="Failed to register federation structured-property definitions",
                    message=(
                        "Foreign-catalog structured properties will not be visible "
                        "until the definitions are registered; check the graph "
                        "connection and the service account's permissions."
                    ),
                    context=self.config.federation_structured_property_namespace,
                    exc=e,
                )
            return
        for mcp in mcps:
            yield mcp.as_workunit()

    def _external_platform_key(self, catalog: Catalog) -> Optional[_ExternalSchemaKey]:
        """The (platform, platform_instance, env, remote_database) the external
        federated dataset was ingested under, or None if the federation target can't
        be resolved. Single source of truth for these coordinates — the external URN
        and the schema-resolver scope must agree on them."""
        detail, target = self._resolve_federation(catalog)
        if target is None:
            return None
        return _ExternalSchemaKey(
            platform=target.platform,
            platform_instance=detail.platform_instance if detail else None,
            env=detail.env if (detail and detail.env) else self.config.env,
            remote_database=target.remote_database,
            # Single source of truth for the external-URN case-folding: both the URN
            # (_external_dataset_urn) and the schema-resolver scope prefix read this.
            lowercase_urns=detail is None or detail.convert_urns_to_lowercase,
        )

    def _external_dataset_urn(
        self, catalog: Catalog, schema_name: str, table_name: str
    ) -> Optional[str]:
        """External source dataset URN for a foreign-catalog table, or None if the
        federation target can't be resolved. Honors the per-connection
        platform_instance, env, and case-folding so the URN byte-matches the external
        source's own ingestion."""
        _, target = self._resolve_federation(catalog)
        key = self._external_platform_key(catalog)
        if target is None or key is None:
            return None
        name = federation.external_dataset_name(target, schema_name, table_name)
        # The external URN must match how the external source was ingested — a
        # concern independent of this source's own convert_urns_to_lowercase (which
        # governs the Databricks URNs). The decision lives on the key so the URN and
        # the schema-resolver scope prefix can't diverge.
        if key.lowercase_urns:
            name = name.lower()
        return make_dataset_urn_with_platform_instance(
            platform=key.platform,
            name=name,
            platform_instance=key.platform_instance,
            env=key.env,
        )

    def _resolve_external_schema_fields(
        self, table: Table
    ) -> Optional[List[SchemaFieldClass]]:
        """Backfill a foreign-catalog table's columns from the already-ingested
        external source, for the common case where Unity Catalog has not synced the
        foreign table's schema yet. Returns None (and records the reason) unless the
        catalog is foreign, the feature is enabled, and the external dataset's schema
        is resolvable. Owns the backfill report counters and warning."""
        catalog = table.schema.catalog
        if not (
            catalog.is_foreign_catalog
            and self.config.include_federation_column_backfill
        ):
            return None
        external_urn = self._external_dataset_urn(
            catalog, table.schema.name, table.name
        )
        resolver, schema_info = self._external_schema_lookup(catalog, external_urn)
        if schema_info:
            self.report.num_federation_columns_backfilled += 1
            # Column structure only (field path + native type). Governance (tags /
            # glossary terms) is not copied — it belongs to the external dataset, not
            # this read-only mirror. The DataHub logical type is left as NullType
            # because the bulk fetch doesn't return it; authoritative types live on
            # the external dataset.
            return [
                SchemaFieldClass(
                    fieldPath=field_path,
                    type=SchemaFieldDataTypeClass(type=NullTypeClass()),
                    nativeDataType=native_type,
                )
                for field_path, native_type in schema_info.items()
            ]
        # Backfill produced nothing. Count it so the empty schema isn't a silent
        # drop, but only warn when the external schemas loaded and this table simply
        # wasn't among them — a missing/failed scope is already reported at the
        # platform level (num_federation_external_schema_fetch_failed) or the
        # unresolved-target level, so warning here would double-report.
        self.report.num_federation_columns_backfill_failed += 1
        if resolver is not None:
            self.report.warning(
                title="Could not backfill foreign-catalog columns",
                message=(
                    "The foreign-catalog table has no columns from Unity Catalog and "
                    "its schema was not found in the external source. Ingest the "
                    "external source into DataHub (matching platform_instance and "
                    "env) so its schema is available on the graph."
                ),
                context=table.id,
            )
        return None

    def _external_schema_lookup(
        self, catalog: Catalog, external_urn: Optional[str]
    ) -> Tuple[Optional[SchemaResolver], Optional[SchemaInfo]]:
        """Resolve an external federated schema: the bulk-loaded SchemaResolver for
        the catalog's scope and the {field path: native type} for `external_urn`
        (None if no graph, the scope is unresolved, or the dataset has no schema in
        DataHub). Shared by column backfill and column-level lineage so the two can't
        drift on scope/case-folding. Returning the resolver lets the backfill caller
        distinguish "scope loaded but table absent" from "scope unavailable"."""
        key = self._external_platform_key(catalog)
        resolver = self._external_schema_resolver(key) if key is not None else None
        schema_info = (
            resolver.resolve_urn(external_urn)[1]
            if resolver is not None and external_urn is not None
            else None
        )
        return resolver, schema_info

    def _external_schema_resolver(
        self, key: _ExternalSchemaKey
    ) -> Optional[SchemaResolver]:
        """Bulk-initialized SchemaResolver for an external schema scope, cached (None
        on failure) so a scope is scroll-fetched at most once. The fetch is scoped by
        an exact prefix on the dataset id — ``[platform_instance.]remote_database.`` —
        so a foreign catalog that mirrors a subset of a large external platform loads
        only that database's schemas, not the entire platform."""
        if key in self._external_schema_resolvers:
            return self._external_schema_resolvers[key]
        if self._schema_resolver_provider is None:
            return None
        resolver: Optional[SchemaResolver] = None
        try:
            resolver = self._schema_resolver_provider.get(
                platform=key.platform,
                platform_instance=key.platform_instance,
                env=key.env,
                # Scope by an exact prefix on the dataset id, built with the same
                # case-folding as the URN so it matches the persisted id (a free-text
                # query would over-match databases sharing a name prefix).
                name_starts_with=key.id_prefix(),
            )
        except Exception as e:
            # Bulk fetch is a known failure point (network / GMS 5xx / auth).
            # Federation is supplemental, so degrade to no external schema rather
            # than aborting ingestion.
            self.report.num_federation_external_schema_fetch_failed += 1
            self.report.warning(
                title="Failed to bulk-fetch external source schemas for federation",
                message=(
                    "Foreign-catalog column backfill and column-level lineage will "
                    "be skipped for the affected external database."
                ),
                context=f"platform={key.platform}, database={key.remote_database}",
                exc=e,
            )
        self._external_schema_resolvers[key] = resolver
        return resolver

    def _federation_lineage(
        self,
        dataset_urn: str,
        table: Table,
        catalog: Catalog,
        schema_metadata: Optional[SchemaMetadataClass] = None,
    ) -> Optional[UpstreamLineageClass]:
        """Build the foreign-catalog COPY upstream lineage aspect (with identity 1:1,
        case-insensitive column-level lineage when column lineage is enabled and both
        schemas resolve), or None for a non-foreign catalog, when federation lineage
        is disabled, or when the external source URN can't be resolved.

        Returned rather than emitted so process_table can fold it into the table's
        single upstreamLineage aspect — emitting a second MCP for the same URN would
        clobber the Unity Catalog lineage (last-write-wins)."""
        if not catalog.is_foreign_catalog:
            return None
        if not self.config.include_federation_lineage:
            return None

        external_urn = self._external_dataset_urn(
            catalog, table.schema.name, table.name
        )
        if external_urn is None:
            return None

        # A foreign catalog is a read-only mirror (copy) of the external dataset, so
        # COPY is more accurate than the default VIEW.
        self.report.num_federation_links_emitted += 1
        fine_grained_lineages = self._federation_column_lineage(
            dataset_urn, external_urn, catalog, schema_metadata
        )
        return UpstreamLineageClass(
            upstreams=[Upstream(dataset=external_urn, type=DatasetLineageType.COPY)],
            fineGrainedLineages=fine_grained_lineages,
        )

    def _with_federation_lineage(
        self,
        lineage: Optional[UpstreamLineageClass],
        dataset_urn: str,
        table: Table,
        schema_metadata: Optional[SchemaMetadataClass],
    ) -> Optional[UpstreamLineageClass]:
        """Fold the foreign-catalog COPY upstream into the table's single
        upstreamLineage aspect. Federation is a supplemental feature, so any failure
        here degrades to the table's unchanged Unity Catalog lineage (counted +
        warned) rather than dropping it."""
        try:
            federation_lineage = self._federation_lineage(
                dataset_urn, table, table.schema.catalog, schema_metadata
            )
        except Exception as e:
            self.report.num_federation_links_failed += 1
            self.report.warning(
                title="Failed to build federation lineage",
                message=(
                    "Foreign-catalog upstream lineage was skipped for this table; "
                    "its Unity Catalog lineage is unaffected."
                ),
                context=table.id,
                exc=e,
            )
            return lineage
        if federation_lineage is None:
            return lineage
        if lineage is None:
            return federation_lineage
        lineage.upstreams = [*lineage.upstreams, *federation_lineage.upstreams]
        if federation_lineage.fineGrainedLineages:
            lineage.fineGrainedLineages = [
                *(lineage.fineGrainedLineages or []),
                *federation_lineage.fineGrainedLineages,
            ]
        return lineage

    def _federation_column_lineage(
        self,
        dataset_urn: str,
        external_urn: str,
        catalog: Catalog,
        schema_metadata: Optional[SchemaMetadataClass],
    ) -> Optional[List[FineGrainedLineage]]:
        if not (
            self.config.include_column_lineage
            and schema_metadata
            and schema_metadata.fields
        ):
            return None
        resolver, schema_info = self._external_schema_lookup(catalog, external_urn)
        if not schema_info:
            # Unity Catalog gave us columns but the external source's schema isn't
            # resolvable (not ingested, or wrong platform_instance/env) — the COPY
            # link is still emitted, only the column-level detail is skipped. Count
            # it so the drop is observable, and log the URN to aid live debugging
            # (this path has no companion warning).
            self.report.num_federation_cll_skipped += 1
            logger.debug(
                f"Skipping federation column-level lineage: external schema not "
                f"found for {external_urn}"
            )
            return None
        cll = federation.identity_column_lineage(
            dataset_urn=dataset_urn,
            external_urn=external_urn,
            downstream_field_paths=[f.fieldPath for f in schema_metadata.fields],
            upstream_field_paths=list(schema_info.keys()),
            upstream_original_field_paths=(
                resolver.get_original_field_paths(external_urn) if resolver else None
            ),
        )
        self.report.num_federation_cll_edges_emitted += len(cll.lineages)
        self.report.num_federation_cll_edges_original_path += cll.num_original_path
        self.report.num_federation_cll_downstream_unmatched += len(
            cll.unmatched_downstream_paths
        )
        for path in cll.unmatched_downstream_paths:
            self.report.federation_cll_downstream_unmatched_sample.append(
                make_schema_field_urn(dataset_urn, path)
            )
        return cll.lineages or None

    def gen_catalog_containers(self, catalog: Catalog) -> Iterable[MetadataWorkUnit]:
        if (
            catalog.is_foreign_catalog
            and self.config.emit_federation_structured_properties
            and not self._federation_defs_emitted
        ):
            self._federation_defs_emitted = True
            yield from self._gen_federation_property_definition_workunits()

        domain_urn = self._gen_domain_urn(catalog.name)
        catalog_tags = []
        if self.config.include_tags:
            catalog_tags = self.unity_catalog_api_proxy.get_catalog_tags(
                catalog.name
            ).get(catalog.name, [])
            logger.debug(f"Schema tags for {catalog.name}: {catalog_tags}")
            # Generate platform resources for schema tags
            yield from self.gen_platform_resources(catalog_tags)

        catalog_container_key = self.gen_catalog_key(catalog)
        try:
            structured_properties = self._federation_structured_properties(catalog)
        except Exception as e:
            # Federation structured properties are supplemental — a failure must not
            # stop the catalog container itself from being emitted.
            self.report.num_federation_property_defs_failed += 1
            self.report.warning(
                title="Failed to assign federation structured properties",
                message=(
                    "The foreign-catalog container is emitted without its federation "
                    "structured properties."
                ),
                context=catalog.name,
                exc=e,
            )
            structured_properties = None
        if catalog.is_foreign_catalog:
            self.report.num_foreign_catalogs += 1
        yield from gen_containers(
            container_key=catalog_container_key,
            name=catalog.name,
            sub_types=[DatasetContainerSubTypes.CATALOG],
            domain_urn=domain_urn,
            parent_container_key=(
                self.gen_metastore_key(catalog.metastore)
                if self.config.include_metastore and catalog.metastore
                else None
            ),
            description=catalog.comment,
            owner_urn=self.get_owner_urn(catalog.owner),
            external_url=f"{self.external_url_base}/{catalog.name}",
            tags=[tag.to_datahub_tag_urn().name for tag in catalog_tags]
            if catalog_tags
            else None,
            structured_properties=structured_properties,
        )

    def gen_schema_key(self, schema: Schema) -> ContainerKey:
        if self.config.include_metastore:
            assert schema.catalog.metastore
            return UnitySchemaKeyWithMetastore(
                unity_schema=schema.name,
                platform=self.platform,
                instance=self.config.platform_instance,
                catalog=schema.catalog.name,
                metastore=schema.catalog.metastore.name,
                env=self.config.env,
            )
        else:
            return UnitySchemaKey(
                unity_schema=schema.name,
                platform=self.platform,
                instance=self.config.platform_instance,
                catalog=schema.catalog.name,
                env=self.config.env,
            )

    def gen_metastore_key(self, metastore: Metastore) -> MetastoreKey:
        return MetastoreKey(
            metastore=metastore.name,
            platform=self.platform,
            instance=self.config.platform_instance,
            env=self.config.env,
        )

    def gen_catalog_key(self, catalog: Catalog) -> ContainerKey:
        if self.config.include_metastore:
            assert catalog.metastore
            return CatalogKeyWithMetastore(
                catalog=catalog.name,
                metastore=catalog.metastore.name,
                platform=self.platform,
                instance=self.config.platform_instance,
                env=self.config.env,
            )
        else:
            return CatalogKey(
                catalog=catalog.name,
                platform=self.platform,
                instance=self.config.platform_instance,
                env=self.config.env,
            )

    def _gen_domain_urn(self, dataset_name: str) -> Optional[str]:
        domain_urn: Optional[str] = None

        for domain, pattern in self.config.domain.items():
            if pattern.allowed(dataset_name):
                domain_urn = make_domain_urn(
                    self.domain_registry.get_domain_urn(domain)
                )

        return domain_urn

    def add_table_to_dataset_container(
        self, dataset_urn: str, schema: Schema
    ) -> Iterable[MetadataWorkUnit]:
        schema_container_key = self.gen_schema_key(schema)
        yield from add_dataset_to_container(
            container_key=schema_container_key,
            dataset_urn=dataset_urn,
        )

    def add_model_to_schema_container(
        self, model_urn: str, schema: Schema
    ) -> Iterable[MetadataWorkUnit]:
        schema_container_key = self.gen_schema_key(schema)
        yield from add_entity_to_container(
            container_key=schema_container_key,
            entity_type=MlModelGroupUrn.ENTITY_TYPE,
            entity_urn=model_urn,
        )

    def add_model_version_to_schema_container(
        self, model_version_urn: str, schema: Schema
    ) -> Iterable[MetadataWorkUnit]:
        schema_container_key = self.gen_schema_key(schema)
        yield from add_entity_to_container(
            container_key=schema_container_key,
            entity_type=MlModelUrn.ENTITY_TYPE,
            entity_urn=model_version_urn,
        )

    def _get_catalog_tags(
        self, catalog: str, schema: str, table: str
    ) -> List[UnityCatalogTag]:
        all_tags = self.unity_catalog_api_proxy.get_catalog_tags(catalog)
        return all_tags.get(f"{catalog}", [])

    def _get_schema_tags(
        self, catalog: str, schema: str, table: str
    ) -> List[UnityCatalogTag]:
        all_tags = self.unity_catalog_api_proxy.get_schema_tags(catalog)
        return all_tags.get(f"{catalog}.{schema}", [])

    def _get_table_tags(
        self, catalog: str, schema: str, table: str
    ) -> List[UnityCatalogTag]:
        all_tags = self.unity_catalog_api_proxy.get_table_tags(catalog)
        return all_tags.get(f"{catalog}.{schema}.{table}", [])

    def _get_column_tags(
        self, catalog: str, schema: str, table: str, column: str
    ) -> List[UnityCatalogTag]:
        all_tags = self.unity_catalog_api_proxy.get_column_tags(catalog)
        return all_tags.get(f"{catalog}.{schema}.{table}.{column}", [])

    def _create_table_property_aspect(
        self,
        table: Table,
        metric_view_spec: Optional[MetricViewSpec] = None,
    ) -> DatasetPropertiesClass:
        custom_properties: dict = {}
        if table.storage_location is not None:
            custom_properties["storage_location"] = table.storage_location
        if table.data_source_format is not None:
            custom_properties["data_source_format"] = table.data_source_format.value
        if table.generation is not None:
            custom_properties["generation"] = str(table.generation)

        if table.table_type:
            custom_properties["table_type"] = table.table_type.value

        if table.created_by:
            custom_properties["created_by"] = table.created_by
        if table.properties:
            # Unity Catalog injects ~150 view.sqlConfig.spark.* keys per metric view; drop them.
            drop_sql_config = table.is_metric_view and self.config.include_metric_views
            for k, v in table.properties.items():
                if drop_sql_config and k.startswith("view.sqlConfig.spark."):
                    continue
                custom_properties[k] = str(v)
        if table.table_id:
            custom_properties["table_id"] = table.table_id
        if table.owner:
            custom_properties["owner"] = table.owner
        if table.updated_by:
            custom_properties["updated_by"] = table.updated_by
        if table.updated_at:
            custom_properties["updated_at"] = str(table.updated_at)

        if (
            table.is_metric_view
            and self.config.include_metric_views
            and metric_view_spec is not None
        ):
            custom_properties.update(metric_view_spec.custom_properties.flattened())

        created: Optional[TimeStampClass] = None
        if table.created_at:
            custom_properties["created_at"] = str(table.created_at)
            created_ts = make_ts_millis(table.created_at)
            if created_ts is not None:
                created = TimeStampClass(
                    created_ts,
                    make_user_urn(table.created_by) if table.created_by else None,
                )
        last_modified = created
        if table.updated_at:
            updated_ts = make_ts_millis(table.updated_at)
            if updated_ts is not None:
                last_modified = TimeStampClass(
                    updated_ts,
                    table.updated_by and make_user_urn(table.updated_by),
                )

        # YAML top-level `comment` is the metric view's own documentation; UC's table.comment
        # is separate and may not be kept in sync. Prefer YAML when present.
        description: Optional[str] = table.comment
        if (
            table.is_metric_view
            and self.config.include_metric_views
            and metric_view_spec is not None
        ):
            yaml_comment = metric_view_spec.comment
            if yaml_comment is not None and yaml_comment.strip():
                description = yaml_comment

        return DatasetPropertiesClass(
            name=table.name,
            qualifiedName=table.ref.qualified_table_name,
            description=description,
            customProperties=custom_properties,
            created=created,
            lastModified=last_modified,
            externalUrl=f"{self.external_url_base}/{table.ref.external_path}",
        )

    def _create_table_ownership_aspect(self, table: Table) -> Optional[OwnershipClass]:
        owner_urn = self.get_owner_urn(table.owner)
        if owner_urn is not None:
            return OwnershipClass(
                owners=[
                    OwnerClass(
                        owner=owner_urn,
                        type=OwnershipTypeClass.DATAOWNER,
                    )
                ]
            )
        return None

    def _create_data_platform_instance_aspect(
        self,
    ) -> Optional[DataPlatformInstanceClass]:
        if self.config.ingest_data_platform_instance_aspect:
            return DataPlatformInstanceClass(
                platform=make_data_platform_urn(self.platform),
                instance=(
                    make_dataplatform_instance_urn(
                        self.platform, self.platform_instance_name
                    )
                    if self.platform_instance_name
                    else None
                ),
            )
        return None

    def _create_table_sub_type_aspect(self, table: Table) -> SubTypesClass:
        # Classification is always accurate regardless of include_metric_views: a
        # metric view is a view, never a plain Table. The flag only gates the richer
        # enrichment (YAML body parsing, lineage, Dimension/Measure tags), not the
        # sub-type label. Mislabeling a metric view as "Table" breaks downstream
        # consumers that reason about entity type (e.g. skipping ANALYZE TABLE, which
        # Databricks rejects on views).
        if table.is_metric_view:
            type_name = DatasetSubTypes.METRIC_VIEW
        elif table.is_view:
            type_name = DatasetSubTypes.VIEW
        else:
            type_name = DatasetSubTypes.TABLE
        return SubTypesClass(typeNames=[type_name])

    def _create_view_property_aspect(
        self, table: Table, metric_view_spec: Optional[MetricViewSpec] = None
    ) -> ViewProperties:
        assert table.view_definition
        # Unity gives these a view definition too, but they store data.
        materialized = table.table_type in (
            TableType.MATERIALIZED_VIEW,
            TableType.STREAMING_TABLE,
        )
        if table.is_metric_view and self.config.include_metric_views:
            view_language = "YAML"
            if metric_view_spec is not None:
                mat = metric_view_spec.raw.get("materialization")
                # v0.1 used the string "materialized"; v1.1 uses an object.
                materialized = isinstance(mat, dict) or (
                    isinstance(mat, str) and mat.lower() == "materialized"
                )
        else:
            view_language = "SQL"
        return ViewProperties(
            materialized=materialized,
            viewLanguage=view_language,
            viewLogic=table.view_definition,
        )

    def _create_table_tags_aspect(
        self, table: Table
    ) -> Tuple[Optional[GlobalTags], List[UnityCatalogTag]]:
        if isinstance(table.table_type, HiveTableType) or not self.config.include_tags:
            return None, []
        try:
            table_tags = self._get_table_tags(
                table.ref.catalog, table.ref.schema, table.ref.table
            )
        except Exception as e:
            logger.exception(f"Error fetching table {table.ref} tags", exc_info=e)
            return None, []
        if not table_tags:
            return None, []
        logger.debug(f"Table tags for {table.ref}: {table_tags}")
        attribution = MetadataAttribution(
            actor="urn:li:corpuser:datahub",
            time=int(time.time() * 1000),
        )
        tags = GlobalTags(
            tags=[
                TagAssociation(
                    tag=tag.to_datahub_tag_urn().urn(),
                    attribution=attribution,
                )
                for tag in table_tags
            ]
        )
        return tags, table_tags

    def _resolve_semantic_model_emission(self) -> None:
        # Nothing to resolve when metric views are not enriched; skip the server
        # probe so it adds no GraphQL traffic or warnings.
        recipe_value = self.config.emit_semantic_model_entities
        if not (
            self.config.include_metric_views
            and unity_proxy_types.metric_view_supported()
        ):
            if recipe_value is True:
                # Set here rather than through resolve_and_report_emission:
                # with no metric views there is nothing to resolve, and the
                # helper would probe the server for nothing.
                self.report.semantic_model_emission_effective = False
                self.report.semantic_model_emission_reason = (
                    "metric views are not ingested"
                )
                self.report.warning(
                    title="emit_semantic_model_entities has no effect",
                    message="emit_semantic_model_entities only applies to metric "
                    "views, which are not ingested: include_metric_views is false "
                    "or the installed databricks-sdk does not support metric views.",
                )
            return

        decision = resolve_and_report_emission(
            self.ctx.graph,
            recipe_value,
            self.report,
            setting_name="emit_semantic_model_entities",
            fallback_description="semantic model emission resolved to off and "
            "metric views are ingested as `Metric View` datasets",
        )

        if decision.enabled:
            self._metric_view_semantic_model_mapper = (
                UnityMetricViewSemanticModelMapper(
                    config=self.config,
                    report=self.report,
                    platform_instance=self.platform_instance_name,
                    dataset_urn_builder=self.gen_dataset_urn,
                    resolve_source=lambda raw, table: _parse_metric_view_source(
                        raw,
                        default_catalog=table.ref.catalog,
                        default_metastore=table.ref.metastore,
                    ),
                )
            )

    def _process_metric_view_as_semantic_model(
        self, table: Table, schema: Schema, spec: MetricViewSpec
    ) -> Generator[MetadataWorkUnit, None, bool]:
        """Emit the view's semantic model; return whether it could be mapped."""
        assert self._metric_view_semantic_model_mapper is not None
        tags, table_tags = self._create_table_tags_aspect(table)
        yield from self.gen_platform_resources(table_tags)
        ownership = self._create_table_ownership_aspect(table)
        context = MetricViewEntityContext(
            schema_container_urn=self.gen_schema_key(schema).as_urn(),
            parent_browse_path=self._schema_browse_path(schema),
            owners=ownership.owners if ownership else None,
            tags=tags.tags if tags else None,
            domain_urn=self._gen_domain_urn(table.ref.qualified_table_name),
        )
        # Table lineage covers YAML sources that cannot be read as a table name
        # and finds the notebooks that query the view.
        table_lineage_upstreams = self._fetch_table_lineage(table)
        mapper = self._metric_view_semantic_model_mapper
        # Registered before mapping, so lineage that reads this view (notebooks,
        # Genie, other tables) points at its logical datasets even when mapping
        # fails and the previous run's datasets are kept.
        mapper.register_logical_datasets(table.ref, spec)
        try:
            # Built in full before yielding, so a failure part-way through a view
            # emits none of its entities.
            workunits = list(
                mapper.gen_workunits(
                    table,
                    spec,
                    context,
                    table_lineage_upstreams=table_lineage_upstreams,
                )
            )
        except Exception as e:
            self._skip_unmapped_metric_view(table, error=e)
            return False
        yield from workunits
        return True

    def _skip_unmapped_metric_view(
        self, table: Table, error: Optional[Exception]
    ) -> None:
        """Skip a metric view that cannot be emitted as a semantic model.

        ``error`` is the mapping failure, or None when the view's YAML could not
        be read: the load warning already says the view was skipped.
        """
        mapper = self._metric_view_semantic_model_mapper
        assert mapper is not None
        self.report.num_metric_views_semantic_model_failed += 1
        if error is not None:
            self.report.warning(
                title="Metric view could not be mapped to a semantic model",
                message=_METRIC_VIEW_SKIPPED,
                context=table.ref.qualified_table_name,
                exc=error,
            )
        kept = self._carry_forward_checkpoint_urns(mapper.view_urn_matcher(table.ref))
        mapper.settle_unmapped_view(table.ref, kept)

    def _schema_browse_path(self, schema: Schema) -> List[BrowsePathEntryClass]:
        entries: List[BrowsePathEntryClass] = []
        if self.platform_instance_name:
            instance_urn = make_dataplatform_instance_urn(
                self.platform, self.platform_instance_name
            )
            entries.append(BrowsePathEntryClass(id=instance_urn, urn=instance_urn))
        container_urns: List[str] = []
        if self.config.include_metastore and schema.catalog.metastore:
            container_urns.append(
                self.gen_metastore_key(schema.catalog.metastore).as_urn()
            )
        container_urns.append(self.gen_catalog_key(schema.catalog).as_urn())
        container_urns.append(self.gen_schema_key(schema).as_urn())
        entries.extend(BrowsePathEntryClass(id=urn, urn=urn) for urn in container_urns)
        return entries

    def _unreadable_metric_view_consequence(self) -> LiteralString:
        if self._metric_view_semantic_model_mapper is not None:
            return _METRIC_VIEW_SKIPPED
        return (
            "The metric view is emitted as a `Metric View` dataset without what "
            "its YAML declares: no metric view properties and no lineage to its "
            "source tables."
        )

    def _load_metric_view_spec(self, table: Table) -> Optional[MetricViewSpec]:
        if not table.view_definition:
            self.report.num_metric_views_yaml_shape_invalid += 1
            self.report.warning(
                message="Metric view has no YAML body: view_definition is empty. "
                + self._unreadable_metric_view_consequence(),
                context=table.ref.qualified_table_name,
            )
            return None
        try:
            spec = _safe_load_metric_view_yaml(table.view_definition)
        except (yaml.YAMLError, RecursionError, UnicodeDecodeError) as e:
            self.report.num_metric_views_yaml_parse_failures += 1
            self.report.warning(
                message="Metric view YAML failed to parse. "
                + self._unreadable_metric_view_consequence(),
                context=table.ref.qualified_table_name,
                exc=e,
            )
            return None
        if not isinstance(spec, dict):
            self.report.num_metric_views_yaml_shape_invalid += 1
            self.report.warning(
                message="Metric view YAML is not a mapping. "
                + self._unreadable_metric_view_consequence(),
                context=f"{table.ref.qualified_table_name}: top-level type is "
                f"{type(spec).__name__!r}, expected dict",
            )
            return None
        merge = merge_column_metadata(spec, table)
        if merge.invalid_columns:
            self.report.num_metric_view_columns_metadata_invalid += len(
                merge.invalid_columns
            )
            self.report.warning(
                title="Metric view column metadata could not be read",
                message="Unity Catalog keeps a metric view field's comment, display "
                "name, synonyms and format on its column. For these columns that "
                "metadata is not valid JSON, so the fields only carry what the YAML "
                "declares.",
                context=f"{table.ref.qualified_table_name}: {merge.invalid_columns}",
            )
        parsed = parse_metric_view_spec(merge.spec, self.report)
        self._report_skipped_metric_view_entries(table, parsed)
        return parsed

    def _report_skipped_metric_view_entries(
        self, table: Table, spec: MetricViewSpec
    ) -> None:
        if not (
            spec.unnamed_entries
            or spec.duplicate_field_names
            or spec.duplicate_measure_names
        ):
            return
        self.report.num_metric_view_entries_without_name += spec.unnamed_entries
        self.report.num_metric_view_duplicate_field_names += len(
            spec.duplicate_field_names
        )
        self.report.num_metric_view_duplicate_measure_names += len(
            spec.duplicate_measure_names
        )
        issues: List[str] = []
        if spec.unnamed_entries:
            issues.append(f"{spec.unnamed_entries} entries without a name")
        if spec.duplicate_field_names:
            issues.append(f"repeated field names {spec.duplicate_field_names!r}")
        if spec.duplicate_measure_names:
            issues.append(f"repeated measure names {spec.duplicate_measure_names!r}")
        self.report.warning(
            title="Metric view entries skipped",
            message="Some field or measure entries in the metric view's YAML have no "
            "name, or repeat the name of an earlier field or measure, so they were "
            "left out. Where a name repeats, the first definition is kept.",
            context=f"{table.ref.qualified_table_name}: {'; '.join(issues)}",
        )

    def _extract_metric_view_lineage(
        self,
        table: Table,
        metric_view_spec: Optional[MetricViewSpec] = None,
    ) -> Optional[UpstreamLineageClass]:
        if metric_view_spec is None:
            metric_view_spec = self._load_metric_view_spec(table)
        if metric_view_spec is None:
            return None

        source_names: List[str] = []
        if metric_view_spec.source is not None:
            source_names.append(metric_view_spec.source)
        source_names.extend(
            join.raw_source
            for join in metric_view_spec.joins
            if join.raw_source is not None
        )

        if metric_view_spec.shape_issues:
            self.report.num_metric_views_yaml_shape_invalid += 1
            self.report.warning(
                message="Metric view YAML has unexpected shape. "
                "Affected entries are skipped; remaining YAML continues to be processed.",
                context=f"{table.ref.qualified_table_name}: "
                f"{'; '.join(metric_view_spec.shape_issues)}",
            )

        default_catalog = table.ref.catalog
        default_metastore = table.ref.metastore
        upstreams: List[UpstreamClass] = []
        unparseable: List[str] = []
        for raw in source_names:
            ref = _parse_metric_view_source(
                raw,
                default_catalog=default_catalog,
                default_metastore=default_metastore,
            )
            if ref is None:
                unparseable.append(raw)
                continue
            upstreams.append(
                self._create_upstream_class(
                    self.gen_dataset_urn(ref),
                    DatasetLineageTypeClass.TRANSFORMED,
                    None,
                )
            )

        if unparseable and upstreams:
            # All-rejected case is reported below via num_metric_views_no_parseable_sources.
            self.report.num_metric_view_unparseable_sources += len(unparseable)
            self.report.warning(
                message="Metric view source(s) skipped: need 2-part (schema.table) or 3-part "
                "(catalog.schema.table) identifiers; 1-part names and SQL "
                "subqueries are not supported by the YAML lineage path",
                context=f"{table.ref.qualified_table_name}: unparseable sources="
                f"{unparseable!r}",
            )

        if not upstreams:
            if source_names:
                self.report.num_metric_views_no_parseable_sources += 1
                self.report.warning(
                    message="Metric view has no parseable upstream sources. "
                    "Lineage extraction needs 2-part (schema.table) or 3-part "
                    "(catalog.schema.table) identifiers; 1-part names and SQL "
                    "subqueries fall back to the REST table-lineage API.",
                    context=f"{table.ref.qualified_table_name}: sources={source_names!r}",
                )
            return None

        fine_grained: Optional[List[FineGrainedLineage]] = None
        if self.config.include_column_lineage:
            fine_grained = (
                self._extract_metric_view_column_lineage(table, metric_view_spec)
                or None
            )
        return UpstreamLineageClass(
            upstreams=upstreams,
            fineGrainedLineages=fine_grained,
        )

    def _extract_metric_view_column_lineage(
        self, table: Table, spec: MetricViewSpec
    ) -> List[FineGrainedLineage]:
        default_catalog = table.ref.catalog
        default_metastore = table.ref.metastore
        alias_map: Dict[str, TableReference] = {}
        if spec.source is not None:
            source_ref = _parse_metric_view_source(
                spec.source,
                default_catalog=default_catalog,
                default_metastore=default_metastore,
            )
            if source_ref is not None:
                alias_map[SOURCE_KEY] = source_ref

        joins_skipped = spec.skipped_joins
        for join in spec.joins:
            if join.raw_source is None:
                continue
            ref = _parse_metric_view_source(
                join.raw_source,
                default_catalog=default_catalog,
                default_metastore=default_metastore,
            )
            if ref is None:
                joins_skipped += 1
                continue
            alias_map[join.key] = ref

        if joins_skipped:
            self.report.num_metric_view_joins_skipped += joins_skipped
            self.report.warning(
                message="Metric view joins skipped due to malformed shape or unparseable "
                "source. Column lineage for join-qualified columns will be absent.",
                context=f"{table.ref.qualified_table_name}: {joins_skipped} join "
                "entry/entries skipped",
            )

        downstream_urn = self.gen_dataset_urn(table.ref)
        fine: List[FineGrainedLineage] = []
        unresolved_qualifiers: Set[str] = set()
        # Unnamed entries are already counted when the spec is loaded.
        skipped_entries = 0
        for entries in (spec.dimensions, spec.measures):
            for entry in entries:
                col_name: str = entry["name"]
                expr = entry.get("expr")
                if not isinstance(expr, str):
                    skipped_entries += 1
                    continue
                upstream_cols, unresolved = self._parse_metric_view_expr(
                    expr,
                    alias_map,
                    context=f"{table.ref.qualified_table_name}:{col_name}",
                )
                unresolved_qualifiers.update(unresolved)
                if not upstream_cols:
                    continue
                upstream_urns = [
                    make_schema_field_urn(self.gen_dataset_urn(ref), upc)
                    for (ref, upc) in upstream_cols
                ]
                fine.append(
                    FineGrainedLineage(
                        upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                        upstreams=upstream_urns,
                        downstreamType=FineGrainedLineageDownstreamType.FIELD,
                        downstreams=[make_schema_field_urn(downstream_urn, col_name)],
                    )
                )

        if skipped_entries:
            self.report.num_metric_view_skipped_dim_measure_entries += skipped_entries
            self.report.warning(
                message="Metric view dimension/measure entries skipped due to malformed shape "
                "(non-mapping entry, missing or non-string name/expr). Column "
                "lineage for affected columns will be absent.",
                context=f"{table.ref.qualified_table_name}: {skipped_entries} "
                "dimension/measure entry/entries skipped",
            )

        if unresolved_qualifiers:
            self.report.num_metric_view_unresolved_qualifiers += len(
                unresolved_qualifiers
            )
            self.report.warning(
                message="Metric view expression references unknown qualifier not found in "
                "source/joins. Lineage rows for affected columns were skipped.",
                context=f"{table.ref.qualified_table_name}: qualifiers="
                f"{sorted(unresolved_qualifiers)!r}",
            )

        fine.extend(self._extract_intra_mv_measure_lineage(spec, downstream_urn, table))
        return fine

    def _extract_intra_mv_measure_lineage(
        self,
        spec: MetricViewSpec,
        downstream_urn: str,
        table: Table,
    ) -> List[FineGrainedLineage]:
        """Emit intra-dataset lineage for MEASURE(name) composable measure references."""
        # Maps lowercase name → original-case name so emitted URNs match the field path.
        known_measures: Dict[str, str] = {
            entry["name"].lower(): entry["name"] for entry in spec.measures
        }

        fine: List[FineGrainedLineage] = []
        unresolved_refs: Set[str] = set()
        for entry in spec.measures:
            col_name: str = entry["name"]
            expr = entry.get("expr")
            if not isinstance(expr, str):
                continue
            downstream_field = make_schema_field_urn(downstream_urn, col_name)
            for match in _MEASURE_REF_RE.finditer(expr):
                ref_name = match.group(1)
                canonical = known_measures.get(ref_name.lower())
                if canonical is not None:
                    fine.append(
                        FineGrainedLineage(
                            upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                            upstreams=[
                                make_schema_field_urn(downstream_urn, canonical)
                            ],
                            downstreamType=FineGrainedLineageDownstreamType.FIELD,
                            downstreams=[downstream_field],
                        )
                    )
                else:
                    unresolved_refs.add(ref_name)

        if unresolved_refs:
            self.report.num_metric_view_unresolved_measure_refs += len(unresolved_refs)
            self.report.warning(
                title="Unresolved MEASURE() reference in metric view",
                message=(
                    "A MEASURE() reference does not match any measure defined in "
                    "the same metric view. Intra-view lineage for affected fields "
                    "was skipped."
                ),
                context=(
                    f"{table.ref.qualified_table_name}: refs="
                    f"{sorted(unresolved_refs)!r}"
                ),
            )
        return fine

    def _parse_metric_view_expr(
        self,
        expr: str,
        alias_map: Dict[str, TableReference],
        context: str = "",
    ) -> Tuple[List[Tuple[TableReference, str]], Set[str]]:
        # MEASURE(name) refers to a peer measure, not a source column — strip so sqlglot can't extract the inner name.
        expr = _MEASURE_REF_RE.sub("0", expr)
        try:
            # sqlglot internals can leak AttributeError/TypeError on malformed ASTs.
            tree = sqlglot.parse_one(expr, dialect="databricks")
        except (
            sqlglot.errors.SqlglotError,
            RecursionError,
            ValueError,
            AttributeError,
            TypeError,
        ) as e:
            self.report.num_metric_views_expr_parse_failures += 1
            self.report.warning(
                message="Metric view expression failed to parse",
                context=f"{context}: expr={expr!r}",
                exc=e,
            )
            return [], set()
        if tree is None:
            self.report.num_metric_view_expr_empty_tree += 1
            return [], set()

        result: List[Tuple[TableReference, str]] = []
        unresolved: Set[str] = set()
        seen: Set[Tuple[str, str]] = set()
        for col in tree.find_all(sqlglot_exp.Column):
            qualifier = col.table.lower() if col.table else ""
            ref = alias_map.get(qualifier)
            if ref is None:
                # "<source>" sentinel surfaces unqualified columns when top `source`
                # was unparseable; without it they would be silently dropped.
                unresolved.add(qualifier or "<source>")
                continue
            col_name = col.name
            key = (str(ref), col_name)
            if key in seen:
                continue
            seen.add(key)
            result.append((ref, col_name))
        return result, unresolved

    def get_or_create_from_unity_tag(
        self,
        unity_tag: UnityCatalogTag,
        platform_instance: Optional[str],
        managed_by_datahub: bool = False,
    ) -> UnityCatalogTagPlatformResource:
        """
        Optimized helper to get or create a Unity Catalog tag platform resource.
        This eliminates the duplicate search by skipping the from_tag method which was
        doing a redundant search before get_from_datahub.
        """
        # Create the platform resource ID directly without the from_tag search
        platform_resource_id = UnityCatalogTagPlatformResourceId(
            tag_key=unity_tag.key.raw_text,
            tag_value=unity_tag.value.raw_text if unity_tag.value is not None else None,
            platform_instance=platform_instance,
            exists_in_unity_catalog=True,  # We got it from Unity Catalog
            persisted=False,
        )

        # Use the repository's get_entity_from_datahub method which handles
        # searching and caching internally - this is the ONLY search we need
        if self.platform_resource_repository is None:
            raise ValueError("Platform resource repository not initialized")
        return self.platform_resource_repository.get_entity_from_datahub(
            platform_resource_id,
            managed_by_datahub,
        )

    def gen_platform_resources(
        self, tags: List[UnityCatalogTag]
    ) -> Iterable[MetadataWorkUnit]:
        if self.ctx.graph and self.platform_resource_repository:
            for tag in tags:
                try:
                    # Use optimized helper method that combines ID creation and entity retrieval
                    unity_catalog_tag = self.get_or_create_from_unity_tag(
                        tag,
                        self.platform_instance_name,
                        managed_by_datahub=False,
                    )
                    logger.debug(
                        f"Retrieved/created platform resource for tag {tag.key.raw_text}"
                    )
                    if (
                        tag.to_datahub_tag_urn().urn()
                        not in unity_catalog_tag.datahub_linked_resources().urns
                    ):
                        unity_catalog_tag.datahub_linked_resources().add(
                            tag.to_datahub_tag_urn().urn()
                        )
                        platform_resource = unity_catalog_tag.as_platform_resource()
                        for mcp in platform_resource.to_mcps():
                            yield MetadataWorkUnit(
                                id=f"platform_resource-{platform_resource.id}",
                                mcp=mcp,
                            )
                except Exception as e:
                    logger.exception(
                        f"Error processing platform resource for tag {tag}"
                    )
                    self.report.warning(
                        message="Error processing platform resource for tag",
                        context=str(tag),
                        title="Error processing platform resource for tag",
                        exc=e,
                        log=False,
                    )
                    continue

    def _create_schema_metadata_aspect(
        self,
        table: Table,
        metric_view_spec: Optional[MetricViewSpec] = None,
    ) -> Tuple[SchemaMetadataClass, Iterable[MetadataWorkUnit]]:
        # Collect primary-key column names and FK constraints from the API when
        # enabled. `tables.get()` is required because `tables.list()` does not
        # return table_constraints. Partition index values (used for
        # `isPartitioningKey`) come from `tables.list()` — no extra API call needed.
        primary_key_columns: Optional[Set[str]] = None
        datahub_foreign_keys: Optional[List[ForeignKeyConstraintClass]] = None

        # Fetch PK/FK constraints if requested
        if self.config.include_table_constraints:
            primary_key_columns = set()
            raw_constraints = self.unity_catalog_api_proxy.get_table_constraints(table)
            for constraint in raw_constraints:
                if constraint.primary_key_constraint:
                    primary_key_columns.update(
                        constraint.primary_key_constraint.child_columns or []
                    )

            fk_raw = [
                c.foreign_key_constraint
                for c in raw_constraints
                if c.foreign_key_constraint
            ]
            if fk_raw:
                dataset_urn = self.gen_dataset_urn(table.ref)
                datahub_foreign_keys = []
                for fk in fk_raw:
                    if not fk.name:
                        logger.warning(
                            f"FK constraint on {table.ref} has no name — skipping"
                        )
                        continue
                    if not fk.parent_columns or not fk.child_columns:
                        logger.warning(
                            f"FK constraint '{fk.name}' on {table.ref} has empty "
                            f"column list — skipping"
                        )
                        continue
                    parent_parts = (fk.parent_table or "").split(".")
                    if len(parent_parts) != 3:
                        logger.warning(
                            f"Unexpected parent_table format in FK constraint "
                            f"'{fk.name}': {fk.parent_table!r} — skipping"
                        )
                        continue
                    parent_ref = TableReference(
                        metastore=table.ref.metastore,
                        catalog=parent_parts[0],
                        schema=parent_parts[1],
                        table=parent_parts[2],
                    )
                    foreign_dataset_urn = self.gen_dataset_urn(parent_ref)
                    datahub_foreign_keys.append(
                        ForeignKeyConstraintClass(
                            name=fk.name,
                            foreignDataset=foreign_dataset_urn,
                            foreignFields=[
                                make_schema_field_urn(foreign_dataset_urn, col)
                                for col in fk.parent_columns
                            ],
                            sourceFields=[
                                make_schema_field_urn(dataset_urn, col)
                                for col in fk.child_columns
                            ],
                        )
                    )

        schema_fields: List[SchemaFieldClass] = []
        unique_tags: Set[UnityCatalogTag] = set()
        dim_measure_tags, dim_measure_descriptions = (
            self._build_metric_view_column_overrides(table, metric_view_spec)
        )
        for column in table.columns:
            tag_urns: Optional[List[TagUrn]] = None
            if self.config.include_tags:
                column_tags = self._get_column_tags(
                    table.ref.catalog, table.ref.schema, table.ref.table, column.name
                )
                unique_tags.update(column_tags)
                tag_urns = [tag.to_datahub_tag_urn() for tag in column_tags]
            extra_tags = dim_measure_tags.get(column.name.lower())
            description_override = dim_measure_descriptions.get(column.name.lower())
            schema_fields.extend(
                self._create_schema_field(
                    column,
                    tag_urns,
                    extra_tags=extra_tags,
                    description_override=description_override,
                    primary_key_columns=primary_key_columns,
                    include_partition_keys=self.config.include_partition_keys,
                )
            )

        # Foreign (Lakehouse Federation) catalog tables often have no columns from
        # Unity Catalog (UC syncs a foreign table's schema lazily). Backfill them
        # from the already-ingested external source dataset via the graph.
        if not schema_fields:
            try:
                backfilled = self._resolve_external_schema_fields(table)
            except Exception as e:
                # Backfill is supplemental — an error must never drop the table's
                # schema aspect. Degrade to the (empty) Unity Catalog columns.
                self.report.num_federation_columns_backfill_failed += 1
                self.report.warning(
                    title="Failed to backfill foreign-catalog columns",
                    message=(
                        "Column backfill from the external source raised; the "
                        "foreign-catalog table keeps its Unity Catalog columns."
                    ),
                    context=table.id,
                    exc=e,
                )
                backfilled = None
            if backfilled:
                schema_fields = backfilled

        platform_resources = self.gen_platform_resources(list(unique_tags))
        return (
            SchemaMetadataClass(
                schemaName=table.id,
                platform=make_data_platform_urn(self.platform),
                fields=schema_fields,
                hash="",
                version=0,
                platformSchema=MySqlDDLClass(tableSchema=""),
                primaryKeys=(
                    sorted(primary_key_columns)
                    if primary_key_columns is not None
                    else None
                ),
                foreignKeys=datahub_foreign_keys if datahub_foreign_keys else None,
            ),
            platform_resources,
        )

    def _build_metric_view_column_overrides(
        self, table: Table, metric_view_spec: Optional[MetricViewSpec]
    ) -> Tuple[Dict[str, List[TagUrn]], Dict[str, str]]:
        """Return (tag_map, desc_map) keyed by lowercase field name."""
        if not (
            table.is_metric_view
            and self.config.include_metric_views
            and metric_view_spec is not None
        ):
            return {}, {}
        tag_map: Dict[str, List[TagUrn]] = {}
        desc_map: Dict[str, str] = {}
        for entries, base_tag, is_measure in (
            (metric_view_spec.dimensions, "Dimension", False),
            (metric_view_spec.measures, "Measure", True),
        ):
            for entry in entries:
                key_lower = entry["name"].lower()
                tags: List[TagUrn] = [TagUrn(base_tag)]
                window = entry.get("window")
                if is_measure and isinstance(window, list) and window:
                    tags.append(TagUrn("Window Measure"))
                tag_map[key_lower] = tags

                # v1.1 uses "comment"; fall back to "description" for older YAML.
                raw_desc = entry.get("comment") or entry.get("description")
                if isinstance(raw_desc, str) and raw_desc.strip():
                    desc_map[key_lower] = raw_desc
        return tag_map, desc_map

    @staticmethod
    def _create_schema_field(
        column: Column,
        tags: Optional[List[TagUrn]],
        extra_tags: Optional[List[TagUrn]] = None,
        description_override: Optional[str] = None,
        primary_key_columns: Optional[AbstractSet[str]] = None,
        include_partition_keys: bool = False,
    ) -> List[SchemaFieldClass]:
        _COMPLEX_TYPE = re.compile("^(struct|array)")
        attribution = MetadataAttribution(
            source="urn:li:dataPlatform:unity-catalog",
            actor="urn:li:corpuser:datahub",
            time=int(time.time() * 1000),
        )
        description = description_override if description_override else column.comment

        if _COMPLEX_TYPE.match(column.type_text.lower()):
            fields = get_schema_fields_for_hive_column(
                column.name, column.type_text.lower(), description=description
            )
            if column.type_json:
                comment_map = {
                    k.lower(): v
                    for k, v in get_column_descriptions_from_type_json(
                        column.type_json, column_name=column.name
                    ).items()
                }
                for field in fields:
                    if not field.description:
                        simple_path = get_simple_field_path_from_v2_field_path(
                            field.fieldPath
                        ).lower()
                        if simple_path in comment_map:
                            field.description = comment_map[simple_path]
            # Complex types: tag the root field only; children carry no semantics.
            if fields and extra_tags:
                fields[0].globalTags = GlobalTags(
                    tags=[
                        TagAssociation(tag=t.urn(), attribution=attribution)
                        for t in extra_tags
                    ]
                )
            return fields

        tag_associations: List[TagAssociation] = []
        if tags is not None:
            tag_associations.extend(
                TagAssociation(tag=tag.urn(), attribution=attribution) for tag in tags
            )
        if extra_tags:
            tag_associations.extend(
                TagAssociation(tag=t.urn(), attribution=attribution) for t in extra_tags
            )
        global_tags = GlobalTags(tags=tag_associations) if tag_associations else None

        return [
            SchemaFieldClass(
                fieldPath=column.name,
                type=SchemaFieldDataTypeClass(
                    type=DATA_TYPE_REGISTRY.get(column.type_name, NullTypeClass)()
                ),
                nativeDataType=column.type_text,
                nullable=column.nullable,
                description=description,
                globalTags=global_tags,
                isPartOfKey=(
                    True
                    if primary_key_columns is not None
                    and column.name in primary_key_columns
                    else None
                ),
                isPartitioningKey=(
                    True
                    if include_partition_keys and column.partition_index is not None
                    else None
                ),
            )
        ]

    def get_view_lineage(self) -> Iterable[MetadataWorkUnit]:
        if not (
            self.config.include_hive_metastore
            and self.config.include_table_lineage
            and self.sql_parsing_aggregator
        ):
            return

        for mcp in self.sql_parsing_aggregator.gen_metadata():
            yield mcp.as_workunit()

    def close(self):
        self._deferred_lineage.close()
        if self.hive_metastore_proxy:
            self.hive_metastore_proxy.close()
        if self.sql_parsing_aggregator:
            self.sql_parsing_aggregator.close()
        if self.sql_parser_schema_resolver:
            self.sql_parser_schema_resolver.close()
        if self.view_lineage_schema_resolver:
            self.view_lineage_schema_resolver.close()
        if self._schema_resolver_provider:
            self._schema_resolver_provider.close()

        super().close()

    def gen_siblings_workunit(
        self,
        dataset_urn: str,
        source_dataset_urn: str,
    ) -> Iterable[MetadataWorkUnit]:
        """
        Generate sibling workunit for both unity-catalog dataset and its connector source dataset
        """
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=Siblings(primary=False, siblings=[source_dataset_urn]),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=source_dataset_urn,
            aspect=Siblings(primary=True, siblings=[dataset_urn]),
        ).as_workunit(is_primary_source=False)

    def gen_lineage_workunit(
        self,
        dataset_urn: str,
        source_dataset_urn: str,
        lineage_type: Union[str, DatasetLineageType] = DatasetLineageType.VIEW,
        fine_grained_lineages: Optional[List[FineGrainedLineage]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        """
        Generate dataset to source connector lineage workunit
        """
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=UpstreamLineage(
                upstreams=[Upstream(dataset=source_dataset_urn, type=lineage_type)],
                fineGrainedLineages=fine_grained_lineages,
            ),
        ).as_workunit()
