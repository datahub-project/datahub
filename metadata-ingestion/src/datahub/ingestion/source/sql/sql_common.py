import contextlib
import datetime
import logging
import traceback
from dataclasses import dataclass, field
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
    Union,
    cast,
)

import sqlalchemy.dialects.postgresql.base
from sqlalchemy import create_engine, inspect, log as sqlalchemy_log
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.engine.row import Row
from sqlalchemy.exc import NoSuchTableError, ProgrammingError
from sqlalchemy.pool import Pool, QueuePool
from sqlalchemy.sql import sqltypes as types
from sqlalchemy.types import TypeDecorator, TypeEngine
from typing_extensions import deprecated

from datahub.configuration.common import AllowDenyPattern
from datahub.emitter.mce_builder import (
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
    make_schema_field_urn,
    make_tag_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import DatabaseKey, SchemaKey
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import capability
from datahub.ingestion.api.source import (
    CapabilityReport,
    SourceCapability,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.source_protocols import MetadataWorkUnitIterable
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.connection_registry.claims import claim_connections_and_report
from datahub.ingestion.glossary.classification_mixin import (
    SAMPLE_SIZE_MULTIPLIER,
    ClassificationHandler,
)
from datahub.ingestion.source.common.data_reader import DataReader
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    DatasetSubTypes,
    FlowContainerSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.sql.sql_config import (
    BasicSQLAlchemyConfig,
    SQLCommonConfig,
)
from datahub.ingestion.source.sql.sql_connection_claims import (
    FingerprintQuery,
    build_sql_connection_claims,
    read_fingerprint,
)
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.ingestion.source.sql.sql_utils import (
    add_table_to_schema_container,
    downgrade_schema_from_v2,
    gen_database_container,
    gen_database_key,
    gen_schema_container,
    gen_schema_key,
    get_domain_wu,
    schema_requires_v2,
)
from datahub.ingestion.source.sql.sqlalchemy_data_reader import (
    SqlAlchemyTableDataReader,
)
from datahub.ingestion.source.sql.stored_procedures.base import (
    generate_procedure_container_workunits,
    generate_procedure_workunits,
)
from datahub.ingestion.source.sql.stored_procedures.models import BaseProcedure
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    BooleanTypeClass,
    BytesTypeClass,
    DataPlatformInstanceClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    DateTypeClass,
    EnumTypeClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    ForeignKeyConstraintClass,
    GlobalTagsClass,
    MySqlDDLClass,
    NullTypeClass,
    NumberTypeClass,
    RecordTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StatusClass,
    StringTypeClass,
    SubTypesClass,
    TagAssociationClass,
    TimeTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator
from datahub.telemetry import telemetry
from datahub.utilities.deprecation import deprecation_message, warn_deprecated_once
from datahub.utilities.registries.domain_registry import DomainRegistry
from datahub.utilities.sqlalchemy_type_converter import (
    get_native_data_type_for_sqlalchemy_type,
)
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path

if TYPE_CHECKING:
    from datahub.ingestion.source.profiling.common import (
        ProfilerRequest,
    )
    from datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler import (
        SQLAlchemyProfiler,
    )

logger: logging.Logger = logging.getLogger(__name__)


@deprecated(
    (
        "SqlWorkUnit is deprecated and will be removed no earlier than June 2027. "
        "Use MetadataWorkUnit instead."
    ),
    category=None,
)
class SqlWorkUnit(MetadataWorkUnit):
    # Hidden from type checkers so they keep checking MetadataWorkUnit's typed constructors.
    if not TYPE_CHECKING:

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            warn_deprecated_once(deprecation_message(SqlWorkUnit))
            super().__init__(*args, **kwargs)


_field_type_mapping: Dict[Type[TypeEngine], Type] = {
    # Note: to add dialect-specific types to this mapping, use the `register_custom_type` function.
    types.Integer: NumberTypeClass,
    types.Numeric: NumberTypeClass,
    types.Boolean: BooleanTypeClass,
    types.Enum: EnumTypeClass,
    types._Binary: BytesTypeClass,
    types.LargeBinary: BytesTypeClass,
    types.PickleType: BytesTypeClass,
    types.ARRAY: ArrayTypeClass,
    types.String: StringTypeClass,
    types.Date: DateTypeClass,
    types.DATE: DateTypeClass,
    types.Time: TimeTypeClass,
    types.DateTime: TimeTypeClass,
    types.DATETIME: TimeTypeClass,
    types.TIMESTAMP: TimeTypeClass,
    types.JSON: RecordTypeClass,
    # Because the postgresql dialect is used internally by many other dialects,
    # we add some postgres types here. This is ok to do because the postgresql
    # dialect is built-in to sqlalchemy.
    sqlalchemy.dialects.postgresql.base.BYTEA: BytesTypeClass,
    sqlalchemy.dialects.postgresql.base.DOUBLE_PRECISION: NumberTypeClass,
    sqlalchemy.dialects.postgresql.base.INET: StringTypeClass,
    sqlalchemy.dialects.postgresql.base.MACADDR: StringTypeClass,
    sqlalchemy.dialects.postgresql.base.MONEY: NumberTypeClass,
    sqlalchemy.dialects.postgresql.base.OID: StringTypeClass,
    sqlalchemy.dialects.postgresql.base.REGCLASS: BytesTypeClass,
    sqlalchemy.dialects.postgresql.base.TIMESTAMP: TimeTypeClass,
    sqlalchemy.dialects.postgresql.base.TIME: TimeTypeClass,
    sqlalchemy.dialects.postgresql.base.INTERVAL: TimeTypeClass,
    sqlalchemy.dialects.postgresql.base.BIT: BytesTypeClass,
    sqlalchemy.dialects.postgresql.base.UUID: StringTypeClass,
    sqlalchemy.dialects.postgresql.base.TSVECTOR: BytesTypeClass,
    sqlalchemy.dialects.postgresql.base.ENUM: EnumTypeClass,
    # When SQLAlchemy is unable to map a type into its internal hierarchy, it
    # assigns the NullType by default. We want to carry this warning through.
    types.NullType: NullTypeClass,
}
_known_unknown_field_types: Set[Type[TypeEngine]] = {
    types.Interval,
    types.CLOB,
}


def register_custom_type(tp: Type[TypeEngine], output: Optional[Type] = None) -> None:
    if output:
        _field_type_mapping[tp] = output
    else:
        _known_unknown_field_types.add(tp)


class _CustomSQLAlchemyDummyType(TypeDecorator):
    impl = types.LargeBinary


def make_sqlalchemy_type(name: str) -> Type[TypeEngine]:
    # This usage of type() dynamically constructs a class.
    # See https://stackoverflow.com/a/15247202/5004662 and
    # https://docs.python.org/3/library/functions.html#type.
    sqlalchemy_type: Type[TypeEngine] = type(
        name,
        (_CustomSQLAlchemyDummyType,),
        {
            "__repr__": lambda self: f"{name}()",
        },
    )
    return sqlalchemy_type


def get_column_type(
    sql_report: SQLSourceReport, dataset_name: str, column_type: Any
) -> SchemaFieldDataTypeClass:
    """
    Maps SQLAlchemy types (https://docs.sqlalchemy.org/en/20/core/type_basics.html) to corresponding schema types
    """

    TypeClass: Optional[Type] = None
    for sql_type in _field_type_mapping:
        if isinstance(column_type, sql_type):
            TypeClass = _field_type_mapping[sql_type]
            break
    if TypeClass is None:
        for sql_type in _known_unknown_field_types:
            if isinstance(column_type, sql_type):
                TypeClass = NullTypeClass
                break

    if TypeClass is None:
        sql_report.info(
            title="Unable to map column types to DataHub types",
            message="Got an unexpected column type. The column's parsed field type will not be populated.",
            context=f"{dataset_name} - {column_type!r}",
            log=False,
        )
        TypeClass = NullTypeClass

    return SchemaFieldDataTypeClass(type=TypeClass())


def get_schema_metadata(
    sql_report: SQLSourceReport,
    dataset_name: str,
    platform: str,
    columns: Sequence[Mapping[str, Any]],
    pk_constraints: Optional[Mapping[str, Any]] = None,
    foreign_keys: Optional[List[ForeignKeyConstraintClass]] = None,
    canonical_schema: Optional[List[SchemaFieldClass]] = None,
    simplify_nested_field_paths: bool = False,
) -> SchemaMetadataClass:
    if (
        simplify_nested_field_paths
        and canonical_schema is not None
        and not schema_requires_v2(canonical_schema)
    ):
        canonical_schema = downgrade_schema_from_v2(canonical_schema)

    schema_metadata = SchemaMetadataClass(
        schemaName=dataset_name,
        platform=make_data_platform_urn(platform),
        version=0,
        hash="",
        platformSchema=MySqlDDLClass(tableSchema=""),
        fields=canonical_schema or [],
    )
    if foreign_keys is not None and foreign_keys != []:
        schema_metadata.foreignKeys = foreign_keys

    return schema_metadata


# config flags to emit telemetry for
config_options_to_report = [
    "include_views",
    "include_tables",
]


def _pool_accepts_sizing_options(url: str, options: Dict[str, Any]) -> bool:
    """Whether the engine's pool will accept QueuePool sizing options.

    `max_overflow` is a QueuePool-only parameter. Any other pool -- NullPool,
    StaticPool, SingletonThreadPool (in-memory SQLite, Teradata's default) --
    makes `create_engine()` raise `TypeError: Invalid argument(s) 'max_overflow'`.

    An explicit `poolclass` in the engine options wins over the dialect default,
    since that is the pool `create_engine()` will actually build.

    If the dialect cannot be resolved, for example because its driver is not
    installed in this environment, assume it pools. That preserves the previous
    behaviour for every dialect this check cannot positively rule out.
    """
    explicit = options.get("poolclass")
    if explicit is not None:
        return isinstance(explicit, type) and issubclass(explicit, QueuePool)
    try:
        parsed_url = make_url(url)
        # get_pool_class is declared on DefaultDialect rather than on the
        # Dialect interface that get_dialect() is typed as returning, so
        # resolve it defensively.
        get_pool_class = getattr(parsed_url.get_dialect(), "get_pool_class", None)
        if get_pool_class is None:
            return True
        pool_class = get_pool_class(parsed_url)
    except Exception:
        logger.debug(
            "Could not resolve the pool class for this connection; "
            "assuming QueuePool sizing options are supported.",
            exc_info=True,
        )
        return True
    return issubclass(pool_class, QueuePool)


@dataclass
class ProfileMetadata:
    """
    A class to hold information about the table for profile enrichment
    """

    dataset_name_to_storage_bytes: Dict[str, int] = field(default_factory=dict)


@capability(
    SourceCapability.SCHEMA_METADATA,
    "Enabled by default",
    supported=True,
)
@capability(
    SourceCapability.CONTAINERS,
    "Enabled by default",
    supported=True,
    subtype_modifier=[
        SourceCapabilityModifier.DATABASE,
        SourceCapabilityModifier.SCHEMA,
    ],
)
@capability(
    SourceCapability.DESCRIPTIONS,
    "Enabled by default",
    supported=True,
)
@capability(
    SourceCapability.DOMAINS,
    "Enabled by default",
    supported=True,
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default to get lineage for views via `include_view_lineage`",
    subtype_modifier=[SourceCapabilityModifier.VIEW],
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default to get lineage for views via `include_view_column_lineage`",
    subtype_modifier=[SourceCapabilityModifier.VIEW],
)
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
@capability(
    SourceCapability.DELETION_DETECTION, "Enabled by default via stateful ingestion"
)
class SQLAlchemySource(StatefulIngestionSourceBase, TestableSource):
    """A Base class for all SQL Sources that use SQLAlchemy to extend"""

    # Pool class to default `poolclass` to when profiling is enabled. Sources whose
    # dialect defaults to a pool that cannot serve parallel connections (for
    # example Teradata's SingletonThreadPool) set this to QueuePool. It is a
    # default: a `poolclass` in the user's options still wins.
    _profiling_pool_class: ClassVar[Optional[Type[Pool]]] = None

    def __init__(self, config: SQLCommonConfig, ctx: PipelineContext, platform: str):
        super().__init__(config, ctx)
        self.config: SQLCommonConfig = config
        self.platform = platform
        self.report: SQLSourceReport = SQLSourceReport()
        # Connections that dropped and could not be re-opened (see
        # recover_lost_connection), and the object most recently started on the
        # inspector's connection, which is the one a drop is reported against.
        self._unreachable_sql_connections: Set[Connection] = set()
        self._sql_object_in_progress: Optional[str] = None
        self.profile_metadata_info: ProfileMetadata = ProfileMetadata()

        self.classification_handler = ClassificationHandler(self.config, self.report)
        config_report = {
            config_option: config.model_dump().get(config_option)
            for config_option in config_options_to_report
        }

        config_report = {
            **config_report,
            "profiling_enabled": config.is_profiling_enabled(),
            "platform": platform,
        }

        telemetry.telemetry_instance.ping(
            "sql_config",
            config_report,
        )

        if config.is_profiling_enabled():
            telemetry.telemetry_instance.ping(
                "sql_profiling_config",
                config.profiling.config_for_telemetry(),
            )

        self.domain_registry: Optional[DomainRegistry] = None
        if self.config.domain:
            self.domain_registry = DomainRegistry(
                cached_domains=[k for k in self.config.domain], graph=self.ctx.graph
            )

        self.views_failed_parsing: Set[str] = set()

        self.discovered_datasets: Set[str] = set()
        self.aggregator = self._create_aggregator()
        self.report.sql_aggregator = self.aggregator.report

    def _add_default_options(self, sql_config: SQLCommonConfig) -> None:
        """Add default SQLAlchemy options.

        Can be overridden by subclasses to add additional defaults. To make
        profiling default to a particular pool, set `_profiling_pool_class`
        on the subclass rather than overriding this method.
        """
        if not sql_config.is_profiling_enabled():
            return
        if self._profiling_pool_class is not None:
            sql_config.options.setdefault("poolclass", self._profiling_pool_class)
        # Extra default SQLAlchemy option for better connection pooling and threading.
        # https://docs.sqlalchemy.org/en/20/core/pooling.html#sqlalchemy.pool.QueuePool.params.max_overflow
        if _pool_accepts_sizing_options(
            sql_config.get_sql_alchemy_url(), sql_config.options
        ):
            sql_config.options.setdefault(
                "max_overflow", sql_config.profiling.max_workers
            )

    @classmethod
    def test_connection(cls, config_dict: dict) -> TestConnectionReport:
        test_report = TestConnectionReport()
        try:
            if config_dict.get("stateful_ingestion", {}).get("enabled", False):
                # Connection test should only care about config for connecting to the source
                # Ingestion-only details like whether stateful_ingestion is enabled are irrelevant
                # And specifically, stateful_ingestion requires a connection to DataHub
                # which should not be required to test a connection
                config_dict = {
                    **config_dict,
                    "stateful_ingestion": {"enabled": False},
                }
            source = cast(
                SQLAlchemySource,
                cls.create(config_dict, PipelineContext(run_id="test_connection")),
            )
            list(source.get_inspectors())
            test_report.basic_connectivity = CapabilityReport(capable=True)
        except Exception as e:
            test_report.basic_connectivity = CapabilityReport(
                capable=False, failure_reason=str(e)
            )
        return test_report

    def error(self, log: logging.Logger, key: str, reason: str) -> None:
        self.report.failure(
            message=reason[:100],
            context=key,
        )
        log.error(f"{key} => {reason}\n{traceback.format_exc()}")

    def get_inspectors(self) -> Iterable[Inspector]:
        # This method can be overridden in the case that you want to dynamically
        # run on multiple databases.

        url = self.config.get_sql_alchemy_url()
        logger.debug(f"sql_alchemy_url={url}")
        engine = create_engine(url, **self.config.options)
        try:
            with engine.connect() as conn:
                inspector = inspect(conn)
                yield inspector
        finally:
            # Close the pooled connections now; otherwise they stay open against the
            # database until the engine is garbage-collected.
            engine.dispose()

    def get_db_name(self, inspector: Inspector) -> str:
        engine = inspector.engine

        if engine and hasattr(engine, "url") and hasattr(engine.url, "database"):
            if engine.url.database is None:
                return ""
            return str(engine.url.database).strip('"')
        else:
            raise Exception("Unable to get database name from Sqlalchemy inspector")

    def get_schema_names(self, inspector):
        return inspector.get_schema_names()

    def get_allowed_schemas(self, inspector: Inspector, db_name: str) -> Iterable[str]:
        # this function returns the schema names which are filtered by schema_pattern.
        for schema in self.get_schema_names(inspector):
            if not self.config.schema_pattern.allowed(schema):
                self.report.report_dropped(f"{schema}.*")
                continue
            else:
                self.add_information_for_schema(inspector, schema)
                yield schema

    def gen_database_containers(
        self,
        database: str,
        extra_properties: Optional[Dict[str, Any]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        database_container_key = gen_database_key(
            database,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

        yield from gen_database_container(
            database=database,
            database_container_key=database_container_key,
            sub_types=[DatasetContainerSubTypes.DATABASE],
            domain_registry=self.domain_registry,
            domain_config=self.config.domain,
            extra_properties=extra_properties,
        )

    def gen_schema_containers(
        self,
        schema: str,
        database: str,
        extra_properties: Optional[Dict[str, Any]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        database_container_key = gen_database_key(
            database,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

        schema_container_key = gen_schema_key(
            db_name=database,
            schema=schema,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

        yield from gen_schema_container(
            database=database,
            schema=schema,
            schema_container_key=schema_container_key,
            database_container_key=database_container_key,
            sub_types=[DatasetContainerSubTypes.SCHEMA],
            domain_registry=self.domain_registry,
            domain_config=self.config.domain,
            extra_properties=extra_properties,
        )

    def add_table_to_schema_container(
        self,
        dataset_urn: str,
        db_name: str,
        schema: str,
    ) -> Iterable[MetadataWorkUnit]:
        schema_container_key = gen_schema_key(
            db_name=db_name,
            schema=schema,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

        yield from add_table_to_schema_container(
            dataset_urn=dataset_urn,
            parent_container_key=schema_container_key,
        )

    def get_database_level_workunits(
        self,
        inspector: Inspector,
        database: str,
    ) -> Iterable[MetadataWorkUnit]:
        yield from self.gen_database_containers(database=database)

    def get_schema_level_workunits(
        self,
        inspector: Inspector,
        schema: str,
        database: str,
    ) -> Iterable[MetadataWorkUnit]:
        yield from self.gen_schema_containers(schema=schema, database=database)

        context = f"{database}.{schema}"
        if self.config.include_tables:
            if self.recover_lost_connection(inspector, context=context):
                yield from self.loop_tables(inspector, schema, self.config)

        if self.config.include_views:
            if self.recover_lost_connection(inspector, context=context):
                yield from self.loop_views(inspector, schema, self.config)

        if getattr(self.config, "include_stored_procedures", False):
            if not self.recover_lost_connection(inspector, context=context):
                return
            try:
                yield from self.loop_stored_procedures(inspector, schema, self.config)
            except NotImplementedError as e:
                self.report.warning(
                    title="Stored procedures not supported",
                    message="The current SQL dialect does not support stored procedures.",
                    context=context,
                    exc=e,
                )
            except Exception as e:
                self.report.failure(
                    title="Failed to list stored procedures for schema",
                    message="An error occurred while listing procedures for the schema.",
                    context=context,
                    exc=e,
                )

    def get_connection_claim_scope(self) -> Optional[str]:
        """The database this recipe is limited to, so it claims that database instead of
        the whole server. It must be the first segment of the dataset names emitted.
        None, the default, claims the whole server."""
        return None

    def get_connection_fingerprint_query(self) -> Optional[FingerprintQuery]:
        """A query for the server's own identity, recorded on the claim. None, the
        default, records no fingerprint."""
        return None

    def _read_connection_fingerprints(self, inspector: Inspector) -> List[str]:
        query = self.get_connection_fingerprint_query()
        if query is None:
            return []
        try:
            return [read_fingerprint(inspector.engine, query)]
        except Exception as e:
            logger.info(f"Could not read the {query.kind} fingerprint: {e}")
            self.report.platform_instance_claims.fingerprint_unavailable = (
                f"Could not read {query.kind}, so the claim has no fingerprint. "
                f"{query.hint} Error: {e}"
            )
            return []

    def _claim_platform_instance_connections(
        self, inspector: Optional[Inspector] = None
    ) -> None:
        config = self.config
        if (
            not isinstance(config, BasicSQLAlchemyConfig)
            or not config.claim_platform_instance_connections
        ):
            return
        try:
            # Without a DataHub connection nothing is claimed, so the server is not
            # queried for its identity either.
            fingerprints = (
                self._read_connection_fingerprints(inspector)
                if inspector is not None and self.ctx.graph is not None
                else []
            )
            claims = build_sql_connection_claims(
                config,
                self.platform,
                self.get_connection_claim_scope(),
                fingerprints,
            )
        except Exception as e:
            # A claim is never worth failing ingestion for.
            self.report.platform_instance_claims.claims_failed.append(str(e))
            return
        claim_connections_and_report(
            source_report=self.report,
            claims_report=self.report.platform_instance_claims,
            graph=self.ctx.graph,
            claims=claims,
            pipeline_name=self.ctx.pipeline_name,
            platform_name=self.platform,
        )

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        sql_config = self.config
        if logger.isEnabledFor(logging.DEBUG):
            # If debug logging is enabled, we also want to echo each SQL query issued.
            sql_config.options.setdefault("echo", True)
            # Patch to avoid duplicate logging
            # Known issue with sqlalchemy https://stackoverflow.com/questions/60804288/pycharm-duplicated-log-for-sqlalchemy-echo-true
            sqlalchemy_log._add_default_handler = lambda x: None  # type: ignore

        self._add_default_options(sql_config)

        claimed = False
        for inspector in self.get_inspectors():
            if not claimed:
                # Once per run: every inspector reaches the same server.
                claimed = True
                self._claim_platform_instance_connections(inspector)
            self._sql_object_in_progress = None
            db_name = self.get_db_name(inspector)
            yield from self.get_database_level_workunits(
                inspector=inspector,
                database=db_name,
            )

            for schema in self.get_allowed_schemas(inspector, db_name):
                self.add_information_for_schema(inspector, schema)

                yield from self.get_schema_level_workunits(
                    inspector=inspector,
                    schema=schema,
                    database=db_name,
                )

            # A drop while reading this database's last object, whose error was
            # handled inside its processing, would otherwise only ever be a
            # warning, and stale-entity removal would delete that object.
            self.recover_lost_connection(
                inspector, context=db_name, rest_of_database_skipped=False
            )

        # Generate workunit for aggregated SQL parsing results
        yield from self._generate_aggregator_workunits()

    def is_profiling_enabled_internal(self) -> bool:
        return self.config.is_profiling_enabled()

    def get_profiling_internal(
        self,
    ) -> MetadataWorkUnitIterable:
        sql_config = self.config
        for inspector in self.get_inspectors():
            # As in get_workunits_internal: a drop on this database's first read must
            # not be reported against the last object of the previous database.
            self._sql_object_in_progress = None
            profiler = None
            profile_requests: List["ProfilerRequest"] = []
            profiler = self.get_profiler_instance(inspector)
            try:
                self.add_profile_metadata(inspector)
            except Exception as e:
                self.warn(
                    logger,
                    "profile_metadata",
                    f"Failed to get enrichment data for profile {e}",
                )
            db_name = self.get_db_name(inspector)
            for schema in self.get_allowed_schemas(inspector, db_name):
                if profiler:
                    profile_requests += list(
                        self.loop_profiler_requests(inspector, schema, sql_config)
                    )
            if profiler and profile_requests:
                yield from self.loop_profiler(
                    profile_requests, profiler, platform=self.platform
                )

    def _create_aggregator(self) -> SqlParsingAggregator:
        """Construct the SqlParsingAggregator used for lineage extraction.

        Subclasses may override to enable query-history processing or usage
        stats. All upstreamLineage MCPs MUST flow through this single
        aggregator; spinning up a second aggregator alongside it causes
        duplicate emits that SET-overwrite v0 with a partial payload.

        Called from ``__init__`` before the subclass ``__init__`` body runs, so
        overrides may only read attributes set by this point: ``self.config``,
        ``self.platform`` and ``self.ctx``.
        """
        return SqlParsingAggregator(
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
            graph=self.ctx.graph,
            generate_lineage=self.include_lineage,
            generate_usage_statistics=False,
            generate_operations=False,
            eager_graph_load=False,
        )

    def _generate_aggregator_workunits(self) -> Iterable[MetadataWorkUnit]:
        """Generate work units from SQL parsing aggregator. Can be overridden by subclasses."""
        # gen_metadata() runs the deferred SQL parsing, schema resolution and
        # (with eager_graph_load=False) lazy graph lookups, any of which can raise.
        # This is the single funnel for all lineage/usage, so a failure here must
        # be reported rather than aborting the run after tables/views were emitted.
        try:
            for mcp in self.aggregator.gen_metadata():
                yield mcp.as_workunit()
        except Exception as e:
            self.report.failure(
                title="Failed to generate lineage/usage from SQL parsing",
                message="Could not emit aggregated SQL parsing results. "
                "Other ingested metadata is unaffected.",
                exc=e,
            )

    def get_identifier(
        self, *, schema: str, entity: str, inspector: Inspector, **kwargs: Any
    ) -> str:
        # Many SQLAlchemy dialects have three-level hierarchies. This method, which
        # subclasses can override, enables them to modify the identifiers as needed.
        if hasattr(self.config, "get_identifier"):
            # This path is deprecated and will eventually be removed.
            return self.config.get_identifier(schema=schema, table=entity)  # type: ignore
        else:
            return f"{schema}.{entity}"

    def get_foreign_key_metadata(
        self,
        dataset_urn: str,
        schema: str,
        fk_dict: Mapping[str, Any],
        inspector: Inspector,
    ) -> ForeignKeyConstraintClass:
        referred_schema: Optional[str] = fk_dict.get("referred_schema")

        if not referred_schema:
            referred_schema = schema

        referred_dataset_name = self.get_identifier(
            schema=referred_schema,
            entity=fk_dict["referred_table"],
            inspector=inspector,
        )

        source_fields = [
            make_schema_field_urn(dataset_urn, f)
            for f in fk_dict["constrained_columns"]
        ]
        foreign_dataset = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            name=referred_dataset_name,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )
        foreign_fields = [
            make_schema_field_urn(foreign_dataset, f)
            for f in fk_dict["referred_columns"]
        ]

        return ForeignKeyConstraintClass(
            fk_dict["name"], foreign_fields, source_fields, foreign_dataset
        )

    def make_data_reader(self, inspector: Inspector) -> Optional[DataReader]:
        """
        Subclasses can override this with source-specific data reader
        if source provides clause to pick random sample instead of current
        limit-based sample
        """
        if (
            self.classification_handler
            and self.classification_handler.is_classification_enabled()
        ):
            return SqlAlchemyTableDataReader.create(inspector)

        return None

    def recover_lost_connection(
        self,
        inspector: Inspector,
        context: str,
        rest_of_database_skipped: bool = True,
    ) -> bool:
        """Re-open the inspector's connection if the database dropped it.

        Under SQLAlchemy 2.0 every statement runs inside a transaction the
        connection begins on its own. When the database or the network drops the
        connection (a restart, an idle-session or firewall timeout, Oracle's
        ORA-03113), SQLAlchemy invalidates it, and every later statement fails with
        "Can't reconnect until invalid transaction is rolled back" until rollback()
        is called. Without this, one drop fails every remaining table, view and
        procedure in the run. Rolling back and reconnecting lets the run carry on,
        as it did under SQLAlchemy 1.4.

        Call it before reading each object, with ``context`` naming that object,
        and again from the object's error handler. A drop is reported against the
        object that was being read when it happened, as a failure rather than a
        warning: that object still exists, and a warning alone would let
        stale-entity removal delete it.

        Returns False when the connection could not be re-opened; later calls for
        the same connection then return False at once, so callers skip the rest of
        the database instead of waiting out a connect timeout per object. Pass
        ``rest_of_database_skipped=False`` when nothing is left to read, so the
        failure doesn't claim anything was skipped.
        """
        connection = getattr(inspector, "bind", None)
        if not isinstance(connection, Connection):
            return True
        if connection in self._unreachable_sql_connections:
            return False
        lost_object = self._sql_object_in_progress or context
        self._sql_object_in_progress = context
        if not connection.invalidated:
            return True
        try:
            connection.rollback()
            # rollback() does not reconnect; reading .connection does.
            _ = connection.connection
        except Exception as e:
            self._unreachable_sql_connections.add(connection)
            message = (
                "The database connection dropped while this was being read and "
                "could not be re-opened."
            )
            if rest_of_database_skipped:
                message += (
                    " The rest of this database was skipped, so it is missing or "
                    "incomplete in this run."
                )
            self.report.failure(
                title="Database connection lost",
                message=message,
                context=lost_object,
                exc=e,
            )
            return False
        self.report.failure(
            title="Database connection lost",
            message="The database connection dropped while this was being read, so "
            "it is missing or incomplete in this run. The connection was re-opened "
            "and the rest of the run carried on.",
            context=lost_object,
        )
        return True

    def report_skipped_after_connection_loss(self) -> None:
        """Count an object skipped because recover_lost_connection gave up."""
        self.report.objects_skipped_after_connection_loss += 1

    def loop_tables(
        self,
        inspector: Inspector,
        schema: str,
        sql_config: SQLCommonConfig,
    ) -> Iterable[MetadataWorkUnit]:
        tables_seen: Set[str] = set()
        data_reader = self.make_data_reader(inspector)
        with data_reader or contextlib.nullcontext():
            try:
                for table in self._get_table_names(inspector, schema):
                    dataset_name = self.get_identifier(
                        schema=schema, entity=table, inspector=inspector
                    )

                    if dataset_name not in tables_seen:
                        tables_seen.add(dataset_name)
                    else:
                        logger.debug(
                            f"{dataset_name} has already been seen, skipping..."
                        )
                        continue

                    self.report.report_entity_scanned(dataset_name, ent_type="table")
                    logger.debug(f"Scanning table: {dataset_name}")
                    if not sql_config.table_pattern.allowed(dataset_name):
                        logger.debug(f"Dropped table by table_pattern: {dataset_name}")
                        self.report.report_dropped(dataset_name)
                        continue

                    if not self.recover_lost_connection(
                        inspector, context=dataset_name
                    ):
                        self.report_skipped_after_connection_loss()
                        continue
                    try:
                        yield from self._process_table(
                            dataset_name,
                            inspector,
                            schema,
                            table,
                            sql_config,
                            data_reader,
                        )
                    except Exception as e:
                        self.report.warning(
                            "Error processing table",
                            context=f"{schema}.{table}",
                            exc=e,
                        )
                        self.recover_lost_connection(inspector, context=dataset_name)
            except Exception as e:
                self.report.failure(
                    "Error processing tables",
                    context=schema,
                    exc=e,
                )

    def add_information_for_schema(self, inspector: Inspector, schema: str) -> None:
        pass

    def get_extra_tags(
        self, inspector: Inspector, schema: str, table: str
    ) -> Optional[Dict[str, List[str]]]:
        return None

    def get_partitions(
        self, inspector: Inspector, schema: str, table: str
    ) -> Optional[List[str]]:
        return None

    def _process_table(
        self,
        dataset_name: str,
        inspector: Inspector,
        schema: str,
        table: str,
        sql_config: SQLCommonConfig,
        data_reader: Optional[DataReader],
    ) -> Iterable[MetadataWorkUnit]:
        columns = self._get_columns(dataset_name, inspector, schema, table)
        dataset_urn = make_dataset_urn_with_platform_instance(
            self.platform,
            dataset_name,
            self.config.platform_instance,
            self.config.env,
        )
        description, properties, location_urn = self.get_table_properties(
            inspector, schema, table
        )

        dataset_properties = DatasetPropertiesClass(
            name=table,
            description=description,
            customProperties=properties,
        )

        extra_tags = self.get_extra_tags(inspector, schema, table)
        pk_constraints: Mapping[str, Any] = inspector.get_pk_constraint(table, schema)
        partitions: Optional[List[str]] = self.get_partitions(inspector, schema, table)
        foreign_keys = self._get_foreign_keys(dataset_urn, inspector, schema, table)
        schema_fields = self.get_schema_fields(
            dataset_name,
            columns,
            inspector,
            pk_constraints,
            tags=extra_tags,
            partition_keys=partitions,
        )

        if self.config.include_table_location_lineage and location_urn:
            self.aggregator.add_known_lineage_mapping(
                upstream_urn=location_urn,
                downstream_urn=dataset_urn,
                lineage_type=DatasetLineageTypeClass.COPY,
            )
            external_upstream_table = UpstreamClass(
                dataset=location_urn,
                type=DatasetLineageTypeClass.COPY,
            )

            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=UpstreamLineageClass(
                    upstreams=[external_upstream_table],
                    fineGrainedLineages=self.get_fine_grained_lineages(
                        dataset_urn=dataset_urn,
                        upstream_dataset_urn=location_urn,
                        schema_fields=schema_fields,
                    ),
                ),
            ).as_workunit()

        schema_metadata = get_schema_metadata(
            self.report,
            dataset_name,
            self.platform,
            columns,
            pk_constraints,
            foreign_keys,
            schema_fields,
        )
        self._classify(dataset_name, schema, table, data_reader, schema_metadata)

        if self._save_schema_to_resolver():
            self.aggregator.register_schema(dataset_urn, schema_metadata)
            self.discovered_datasets.add(dataset_name)
        db_name = self.get_db_name(inspector)

        yield from self.add_table_to_schema_container(
            dataset_urn=dataset_urn, db_name=db_name, schema=schema
        )
        for mcp in MetadataChangeProposalWrapper.construct_many(
            dataset_urn,
            [StatusClass(removed=False), dataset_properties, schema_metadata],
        ):
            yield mcp.as_workunit()
        dpi_aspect = self.get_dataplatform_instance_aspect(dataset_urn=dataset_urn)
        if dpi_aspect:
            yield dpi_aspect
        yield MetadataWorkUnit(
            id=f"{dataset_name}-subtypes",
            mcp=MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=SubTypesClass(typeNames=[DatasetSubTypes.TABLE]),
            ),
        )

        if self.config.include_table_location_lineage and location_urn:
            self.aggregator.add_known_lineage_mapping(
                upstream_urn=location_urn,
                downstream_urn=dataset_urn,
                lineage_type=DatasetLineageTypeClass.COPY,
            )

        if self.config.domain:
            assert self.domain_registry
            yield from get_domain_wu(
                dataset_name=dataset_name,
                entity_urn=dataset_urn,
                domain_config=sql_config.domain,
                domain_registry=self.domain_registry,
            )

    def _classify(
        self,
        dataset_name: str,
        schema: str,
        table: str,
        data_reader: Optional[DataReader],
        schema_metadata: SchemaMetadataClass,
    ) -> None:
        try:
            if (
                self.classification_handler.is_classification_enabled_for_table(
                    dataset_name
                )
                and data_reader
                and schema_metadata.fields
            ):
                self.classification_handler.classify_schema_fields(
                    dataset_name,
                    schema_metadata,
                    partial(
                        data_reader.get_sample_data_for_table,
                        [schema, table],
                        int(
                            self.config.classification.sample_size
                            * SAMPLE_SIZE_MULTIPLIER
                        ),
                    ),
                )
        except Exception as e:
            logger.debug(
                f"Failed to classify table columns for {dataset_name} due to error -> {e}",
                exc_info=e,
            )
            self.report.warning(
                message="Failed to classify table columns",
                context=dataset_name,
                log=False,
            )

    def get_database_properties(
        self, inspector: Inspector, database: str
    ) -> Optional[Dict[str, str]]:
        return None

    def get_schema_properties(
        self, inspector: Inspector, database: str, schema: str
    ) -> Optional[Dict[str, str]]:
        return None

    def get_table_properties(
        self, inspector: Inspector, schema: str, table: str
    ) -> Tuple[Optional[str], Dict[str, str], Optional[str]]:
        description: Optional[str] = None
        properties: Dict[str, str] = {}

        # The location cannot be fetched generically, but subclasses may override
        # this method and provide a location.
        location: Optional[str] = None

        try:
            # SQLAlchemy stubs are incomplete and missing this method.
            # PR: https://github.com/dropbox/sqlalchemy-stubs/pull/223.
            table_info: dict = inspector.get_table_comment(table, schema)  # type: ignore
        except NotImplementedError:
            return description, properties, location
        except ProgrammingError as pe:
            # Snowflake needs schema names quoted when fetching table comments.
            logger.debug(
                "Encountered ProgrammingError (%s). Retrying with quoted schema name for schema %s and table %s",
                pe,
                schema,
                table,
            )
            table_info: dict = inspector.get_table_comment(table, f'"{schema}"')  # type: ignore

        description = table_info.get("text")
        if isinstance(description, Row):
            # Handling for value type tuple which is coming for dialect 'db2+ibm_db'
            description = table_info["text"][0]

        # The "properties" field is a non-standard addition to SQLAlchemy's interface.
        properties = table_info.get("properties", {})
        return description, properties, location

    def get_dataplatform_instance_aspect(
        self, dataset_urn: str
    ) -> Optional[MetadataWorkUnit]:
        # If we are a platform instance based source, emit the instance aspect
        if self.config.platform_instance:
            return MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=DataPlatformInstanceClass(
                    platform=make_data_platform_urn(self.platform),
                    instance=make_dataplatform_instance_urn(
                        self.platform, self.config.platform_instance
                    ),
                ),
            ).as_workunit()
        else:
            return None

    def _get_columns(
        self, dataset_name: str, inspector: Inspector, schema: str, table: str
    ) -> Sequence[Mapping[str, Any]]:
        columns: Sequence[Mapping[str, Any]] = []
        try:
            columns = inspector.get_columns(table, schema)
            if len(columns) == 0:
                self.warn(logger, dataset_name, "missing column information")
        except Exception as e:
            logger.error(traceback.format_exc())
            self.warn(
                logger,
                dataset_name,
                f"unable to get column information due to an error -> {e}",
            )
        return columns

    def _get_foreign_keys(
        self, dataset_urn: str, inspector: Inspector, schema: str, table: str
    ) -> List[ForeignKeyConstraintClass]:
        try:
            foreign_keys = [
                self.get_foreign_key_metadata(dataset_urn, schema, fk_rec, inspector)
                for fk_rec in inspector.get_foreign_keys(table, schema)
            ]
        except KeyError:
            # certain databases like MySQL cause issues due to lower-case/upper-case irregularities
            logger.debug(
                f"{dataset_urn}: failure in foreign key extraction... skipping"
            )
            foreign_keys = []
        return foreign_keys

    def get_fine_grained_lineages(
        self,
        dataset_urn: str,
        upstream_dataset_urn: str,
        schema_fields: List[SchemaFieldClass],
    ) -> Optional[List[FineGrainedLineageClass]]:
        fine_grained_lineages: List[FineGrainedLineageClass] = []

        for schema_field in schema_fields:
            try:
                field_path_v1 = get_simple_field_path_from_v2_field_path(
                    schema_field.fieldPath
                )
                fine_grained_lineages.append(
                    FineGrainedLineageClass(
                        downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
                        downstreams=[make_schema_field_urn(dataset_urn, field_path_v1)],
                        upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                        upstreams=[
                            make_schema_field_urn(
                                upstream_dataset_urn,
                                get_simple_field_path_from_v2_field_path(
                                    schema_field.fieldPath
                                ),
                            )
                        ],
                    )
                )
            except Exception as e:
                logger.warning(
                    f"Error processing field path for {dataset_urn}: {str(e)}"
                )
                continue

        return fine_grained_lineages if fine_grained_lineages else None

    def get_schema_fields(
        self,
        dataset_name: str,
        columns: Sequence[Mapping[str, Any]],
        inspector: Inspector,
        pk_constraints: Optional[Mapping[str, Any]] = None,
        partition_keys: Optional[List[str]] = None,
        tags: Optional[Dict[str, List[str]]] = None,
    ) -> List[SchemaFieldClass]:
        canonical_schema = []
        for column in columns:
            column_tags: Optional[List[str]] = None
            if tags:
                column_tags = tags.get(column["name"], [])
            fields = self.get_schema_fields_for_column(
                dataset_name,
                column,
                inspector,
                pk_constraints,
                tags=column_tags,
                partition_keys=partition_keys,
            )
            canonical_schema.extend(fields)
        return canonical_schema

    def get_schema_fields_for_column(
        self,
        dataset_name: str,
        column: Mapping[str, Any],
        inspector: Inspector,
        pk_constraints: Optional[Mapping[str, Any]] = None,
        partition_keys: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
    ) -> List[SchemaFieldClass]:
        gtc: Optional[GlobalTagsClass] = None
        if tags:
            tags_str = [make_tag_urn(t) for t in tags]
            tags_tac = [TagAssociationClass(t) for t in tags_str]
            gtc = GlobalTagsClass(tags_tac)
        full_type = column.get("full_type")
        field = SchemaFieldClass(
            fieldPath=column["name"],
            type=get_column_type(self.report, dataset_name, column["type"]),
            nativeDataType=(
                full_type
                if full_type is not None
                else get_native_data_type_for_sqlalchemy_type(
                    column["type"],
                    inspector=inspector,
                )
            ),
            description=column.get("comment"),
            nullable=column["nullable"],
            recursive=False,
            globalTags=gtc,
        )
        if (
            pk_constraints is not None
            and isinstance(pk_constraints, dict)  # some dialects (hive) return list
            and column["name"] in pk_constraints.get("constrained_columns", [])
        ):
            field.isPartOfKey = True

        if partition_keys is not None and column["name"] in partition_keys:
            field.isPartitioningKey = True

        return [field]

    def loop_views(
        self,
        inspector: Inspector,
        schema: str,
        sql_config: SQLCommonConfig,
    ) -> Iterable[MetadataWorkUnit]:
        try:
            for view in self._get_view_names(inspector, schema):
                dataset_name = self.get_identifier(
                    schema=schema, entity=view, inspector=inspector
                )
                self.report.report_entity_scanned(dataset_name, ent_type="view")
                logger.debug(f"Scanning view: {dataset_name}")

                if not sql_config.view_pattern.allowed(dataset_name):
                    logger.debug(f"Dropped view by view_pattern: {dataset_name}")
                    self.report.report_dropped(dataset_name)
                    continue

                if not self.recover_lost_connection(inspector, context=dataset_name):
                    self.report_skipped_after_connection_loss()
                    continue
                try:
                    yield from self._process_view(
                        dataset_name=dataset_name,
                        inspector=inspector,
                        schema=schema,
                        view=view,
                        sql_config=sql_config,
                    )
                except Exception as e:
                    self.report.warning(
                        "Error processing view",
                        context=f"{schema}.{view}",
                        exc=e,
                    )
                    self.recover_lost_connection(inspector, context=dataset_name)
        except Exception as e:
            self.report.failure(
                "Error processing views",
                context=schema,
                exc=e,
            )

    def _get_table_names(self, inspector: Inspector, schema: str) -> List[str]:
        """Names of the tables loop_tables ingests and loop_profiler_requests
        profiles. Override to drop table-like objects the dialect lists but the
        source should skip (e.g. partitions of a partitioned table)."""
        return inspector.get_table_names(schema)

    def _get_view_names(self, inspector: Inspector, schema: str) -> List[str]:
        """Names of the views loop_views ingests. Override to add view-like
        objects the dialect lists separately (e.g. materialized views)."""
        return inspector.get_view_names(schema)

    def _get_view_definition(self, inspector: Inspector, schema: str, view: str) -> str:
        try:
            view_definition = inspector.get_view_definition(view, schema)
            # Some dialects return a TextClause instead of a raw string, so we need to convert them to a string.
            return str(view_definition) if view_definition else ""
        except NotImplementedError:
            return ""
        except NoSuchTableError:
            # SA 2.0 dialects (e.g. Oracle, Postgres) raise this when the
            # catalog has no view text, where 1.4 returned None. The view was
            # already enumerated and its columns reflected, so keep 1.4's
            # behaviour of emitting it without a definition instead of letting
            # loop_views drop it as "Error processing view".
            logger.debug(
                f"No view definition available for {schema}.{view}", exc_info=True
            )
            return ""

    def get_view_default_db_schema(
        self, _inspector: Inspector, dataset_identifier: str
    ) -> Tuple[Optional[str], Optional[str]]:
        # Most systems will resolve unqualified names in view definitions to the
        # same database and schema that the view itself lives in. However, some
        # systems (like IBM Db2), use different implicit databases/schemas that
        # must be looked up, so this function exists as an override point for subclasses.
        # TODO: database/schema should be passed directly, instead of being serialized
        # into a dataset identifier string and then parsed back out.
        return self.get_db_schema(dataset_identifier)

    def _add_view_to_aggregator(
        self,
        view_urn: str,
        view_definition: str,
        default_db: Optional[str],
        default_schema: Optional[str],
    ) -> None:
        """Add a view definition to the aggregator for lineage processing.

        Override this method in subclasses to customize how view lineage is registered.
        """
        self.aggregator.add_view_definition(
            view_urn=view_urn,
            view_definition=view_definition,
            default_db=default_db,
            default_schema=default_schema,
        )

    def _process_view(
        self,
        dataset_name: str,
        inspector: Inspector,
        schema: str,
        view: str,
        sql_config: SQLCommonConfig,
    ) -> Iterable[MetadataWorkUnit]:
        dataset_urn = make_dataset_urn_with_platform_instance(
            self.platform,
            dataset_name,
            self.config.platform_instance,
            self.config.env,
        )

        try:
            columns = inspector.get_columns(view, schema)
        except KeyError:
            # For certain types of views, we are unable to fetch the list of columns.
            self.report.warning(
                message="Unable to get schema for a view",
                context=f"{dataset_name}",
            )
            schema_metadata = None
            # The view is still emitted as a real dataset below. Record it as
            # discovered even without a schema so query-history consumers (e.g.
            # usage temp-table detection) don't treat it as a phantom/temp table.
            if self._save_schema_to_resolver():
                self.discovered_datasets.add(dataset_name)
        else:
            schema_fields = self.get_schema_fields(dataset_name, columns, inspector)
            schema_metadata = get_schema_metadata(
                self.report,
                dataset_name,
                self.platform,
                columns,
                canonical_schema=schema_fields,
            )
            if self._save_schema_to_resolver():
                self.aggregator.register_schema(dataset_urn, schema_metadata)
                self.discovered_datasets.add(dataset_name)

        description, properties, _ = self.get_table_properties(inspector, schema, view)
        properties["is_view"] = "True"

        view_definition = self._get_view_definition(inspector, schema, view)
        properties["view_definition"] = view_definition
        if view_definition and self.config.include_view_lineage:
            default_db = None
            default_schema = None
            try:
                default_db, default_schema = self.get_view_default_db_schema(
                    inspector, dataset_name
                )
            except Exception as e:
                self.report.warning(
                    "Failed to get default db and schema names for view",
                    context=dataset_name,
                    exc=e,
                )

            self._add_view_to_aggregator(
                view_urn=dataset_urn,
                view_definition=view_definition,
                default_db=default_db,
                default_schema=default_schema,
            )

        db_name = self.get_db_name(inspector)
        yield from self.add_table_to_schema_container(
            dataset_urn=dataset_urn,
            db_name=db_name,
            schema=schema,
        )

        dataset_properties = DatasetPropertiesClass(
            name=view,
            description=description,
            customProperties=properties,
        )
        for mcp in MetadataChangeProposalWrapper.construct_many(
            dataset_urn,
            [StatusClass(removed=False), dataset_properties, schema_metadata],
        ):
            yield mcp.as_workunit()
        dpi_aspect = self.get_dataplatform_instance_aspect(dataset_urn=dataset_urn)
        if dpi_aspect:
            yield dpi_aspect
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=SubTypesClass(typeNames=[DatasetSubTypes.VIEW]),
        ).as_workunit()

        view_properties_aspect = ViewPropertiesClass(
            materialized=False, viewLanguage="SQL", viewLogic=view_definition
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=view_properties_aspect,
        ).as_workunit()

        if self.config.domain and self.domain_registry:
            yield from get_domain_wu(
                dataset_name=dataset_name,
                entity_urn=dataset_urn,
                domain_config=sql_config.domain,
                domain_registry=self.domain_registry,
            )

    def _save_schema_to_resolver(self):
        return self.config.include_view_lineage or (
            hasattr(self.config, "include_lineage") and self.config.include_lineage
        )

    @property
    def include_lineage(self):
        return self.config.include_view_lineage

    def get_db_schema(self, dataset_identifier: str) -> Tuple[Optional[str], str]:
        database, schema, _view = dataset_identifier.split(".", 2)
        return database, schema

    def get_profiler_instance(self, inspector: Inspector) -> "SQLAlchemyProfiler":
        from datahub.ingestion.source.sqlalchemy_profiler.sqlalchemy_profiler import (
            SQLAlchemyProfiler,
        )

        logger.info(
            f"Using SQLAlchemyProfiler for profiling (platform: {self.platform})"
        )
        return SQLAlchemyProfiler(
            conn=inspector.bind,
            report=self.report,
            config=self.config.profiling,
            platform=self.platform,
            env=self.config.env,
        )

    def get_profile_args(self) -> Dict:
        """Passed down to the profiler"""
        return {}

    # Override if needed
    def generate_partition_profiler_query(
        self, schema: str, table: str, partition_datetime: Optional[datetime.datetime]
    ) -> Tuple[Optional[str], Optional[str]]:
        return None, None

    def is_table_partitioned(
        self, database: Optional[str], schema: str, table: str
    ) -> Optional[bool]:
        return None

    # Override if needed
    def generate_profile_candidates(
        self,
        inspector: Inspector,
        threshold_time: Optional[datetime.datetime],
        schema: str,
    ) -> Optional[List[str]]:
        raise NotImplementedError()

    # Override if you want to do additional checks
    def is_dataset_eligible_for_profiling(
        self,
        dataset_name: str,
        schema: str,
        inspector: Inspector,
        profile_candidates: Optional[List[str]],
    ) -> bool:
        if not (
            self.config.table_pattern.allowed(dataset_name)
            and self.config.profile_pattern.allowed(dataset_name)
        ):
            self.report.profiling_skipped_table_profile_pattern[schema] += 1
            return False

        if profile_candidates is not None and dataset_name not in profile_candidates:
            self.report.profiling_skipped_other[schema] += 1
            return False

        return True

    def loop_profiler_requests(
        self,
        inspector: Inspector,
        schema: str,
        sql_config: SQLCommonConfig,
    ) -> Iterable["ProfilerRequest"]:
        from datahub.ingestion.source.profiling.common import (
            ProfilerRequest,
        )

        if not self.recover_lost_connection(
            inspector, context=f"{self.get_db_name(inspector)}.{schema}"
        ):
            return
        tables_seen: Set[str] = set()
        profile_candidates = None  # Default value if profile candidates not available.
        if (
            sql_config.profiling.profile_if_updated_since_days is not None
            or sql_config.profiling.profile_table_size_limit is not None
            or sql_config.profiling.profile_table_row_limit is not None
        ):
            try:
                threshold_time: Optional[datetime.datetime] = None
                if sql_config.profiling.profile_if_updated_since_days is not None:
                    threshold_time = datetime.datetime.now(
                        datetime.timezone.utc
                    ) - datetime.timedelta(
                        sql_config.profiling.profile_if_updated_since_days
                    )
                profile_candidates = self.generate_profile_candidates(
                    inspector, threshold_time, schema
                )
            except NotImplementedError:
                logger.debug("Source does not support generating profile candidates.")

        for table in self._get_table_names(inspector, schema):
            dataset_name = self.get_identifier(
                schema=schema, entity=table, inspector=inspector
            )
            if not self.is_dataset_eligible_for_profiling(
                dataset_name, schema, inspector, profile_candidates
            ):
                self.report.num_tables_not_eligible_profiling[schema] += 1
                if self.config.profiling.report_dropped_profiles:
                    self.report.report_dropped(f"profile of {dataset_name}")
                continue

            if dataset_name not in tables_seen:
                tables_seen.add(dataset_name)
            else:
                logger.debug(f"{dataset_name} has already been seen, skipping...")
                continue

            (partition, custom_sql) = self.generate_partition_profiler_query(
                schema, table, self.config.profiling.partition_datetime
            )

            if partition is None and self.is_table_partitioned(
                database=None, schema=schema, table=table
            ):
                self.warn(
                    logger,
                    dataset_name,
                    "profile skipped as partitioned table is empty or partition id was invalid",
                )
                continue

            if (
                partition is not None
                and not self.config.profiling.partition_profiling_enabled
            ):
                logger.debug(
                    f"{dataset_name} and partition {partition} is skipped because profiling.partition_profiling_enabled property is disabled"
                )
                continue

            self.report.report_entity_profiled(dataset_name)
            logger.debug(
                f"Preparing profiling request for {schema}, {table}, {partition}"
            )
            yield ProfilerRequest(
                pretty_name=dataset_name,
                batch_kwargs=self.prepare_profiler_args(
                    inspector=inspector,
                    schema=schema,
                    table=table,
                    partition=partition,
                    custom_sql=custom_sql,
                ),
            )

    def add_profile_metadata(self, inspector: Inspector) -> None:
        """
        Method to add profile metadata in a sub-class that can be used to enrich profile metadata.
        This is meant to change self.profile_metadata_info in the sub-class.
        """
        pass

    def loop_profiler(
        self,
        profile_requests: List["ProfilerRequest"],
        profiler: "SQLAlchemyProfiler",
        platform: Optional[str] = None,
    ) -> Iterable[MetadataWorkUnit]:
        for request, profile in profiler.generate_profiles(
            profile_requests,
            self.config.profiling.max_workers,
            platform=platform,
            profiler_args=self.get_profile_args(),
        ):
            if profile is None:
                continue
            dataset_name = request.pretty_name
            if (
                dataset_name in self.profile_metadata_info.dataset_name_to_storage_bytes
                and profile.sizeInBytes is None
            ):
                profile.sizeInBytes = (
                    self.profile_metadata_info.dataset_name_to_storage_bytes[
                        dataset_name
                    ]
                )
            dataset_urn = make_dataset_urn_with_platform_instance(
                self.platform,
                dataset_name,
                self.config.platform_instance,
                self.config.env,
            )
            yield MetadataChangeProposalWrapper(
                entityUrn=dataset_urn,
                aspect=profile,
            ).as_workunit()

    def prepare_profiler_args(
        self,
        inspector: Inspector,
        schema: str,
        table: str,
        partition: Optional[str],
        custom_sql: Optional[str] = None,
    ) -> dict:
        return dict(
            schema=schema, table=table, partition=partition, custom_sql=custom_sql
        )

    def get_schema_resolver(self) -> SchemaResolver:
        return self.aggregator._schema_resolver

    def get_report(self):
        return self.report

    def loop_stored_procedures(
        self,
        inspector: Inspector,
        schema: str,
        config: Union[SQLCommonConfig, Type[SQLCommonConfig]],
    ) -> Iterable[MetadataWorkUnit]:
        """
        Loop schema data for get stored procedures as dataJob-s.
        """
        db_name = self.get_db_name(inspector)

        procedures = self.fetch_procedures_for_schema(inspector, schema, db_name)
        if procedures:
            yield from self._process_procedures(procedures, db_name, schema)

    def fetch_procedures_for_schema(
        self, inspector: Inspector, schema: str, db_name: str
    ) -> List[BaseProcedure]:
        try:
            raw_procedures = list(
                self.get_procedures_for_schema(inspector, schema, db_name)
            )
            procedures: List[BaseProcedure] = []
            for procedure in raw_procedures:
                procedure_qualified_name = self.get_identifier(
                    schema=schema,
                    entity=procedure.name,
                    inspector=inspector,
                )

                procedure_pattern = getattr(
                    self.config, "procedure_pattern", AllowDenyPattern.allow_all()
                )
                if not procedure_pattern.allowed(procedure_qualified_name):
                    self.report.report_dropped(procedure_qualified_name)
                else:
                    procedures.append(procedure)
            return procedures
        except NotImplementedError:
            raise
        except Exception as e:
            self.report.warning(
                title="Failed to get procedures for schema",
                message="An error occurred while fetching procedures for the schema.",
                context=f"{db_name}.{schema}",
                exc=e,
            )
            return []

    def get_procedures_for_schema(
        self, inspector: Inspector, schema: str, db_name: str
    ) -> Iterable[BaseProcedure]:
        raise NotImplementedError(
            "Subclasses must implement the 'get_procedures_for_schema' method."
        )

    def _get_procedure_database_key(self, db_name: str) -> DatabaseKey:
        return gen_database_key(
            database=db_name,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _get_procedure_schema_key(
        self, db_name: str, schema: str
    ) -> Optional[SchemaKey]:
        """Schema container key for stored procedures, or None when the source
        has no schema layer.

        Two-tier sources (MySQL, MariaDB, Hive, Clickhouse, Teradata, …) pass
        ``db_name == schema`` here; including a SchemaKey in that case would
        produce flow names like ``test_db.test_db.stored_procedures``. Those
        sources override this hook to return None and let the flow name fall
        back to ``{database}.stored_procedures``.
        """
        return gen_schema_key(
            db_name=db_name,
            schema=schema,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _process_procedures(
        self,
        procedures: List[BaseProcedure],
        db_name: str,
        schema: str,
    ) -> Iterable[MetadataWorkUnit]:
        if procedures:
            database_key = self._get_procedure_database_key(db_name)
            schema_key = self._get_procedure_schema_key(db_name, schema)

            # Create a single stored_procedures container for all procedures and functions
            # Individual procedures/functions will have their own subtype (FUNCTION or STORED_PROCEDURE)
            yield from generate_procedure_container_workunits(
                database_key=database_key,
                schema_key=schema_key,
                subtype=FlowContainerSubTypes.PROCEDURE_CONTAINER,
            )

        # Build procedure registry for resolving procedure-to-procedure lineage
        # Maps "schema.procedure_name" -> full identifier (with hash if overloaded)
        # This registry includes ALL procedures/functions regardless of subtype
        procedure_registry: Dict[str, str] = {}
        for proc in procedures:
            registry_key = f"{schema.lower()}.{proc.name.lower()}"
            procedure_registry[registry_key] = proc.get_procedure_identifier()

        for procedure in procedures:
            yield from self._process_procedure(
                procedure, schema, db_name, procedure_registry
            )

    def _process_procedure(
        self,
        procedure: BaseProcedure,
        schema: str,
        db_name: str,
        procedure_registry: Optional[Dict[str, str]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        """
        Process a single stored procedure.

        Override this method in subclasses to add source-specific logic like
        procedure-to-procedure lineage from system metadata.

        Args:
            procedure: Stored procedure metadata
            schema: Schema name containing the procedure
            db_name: Database name
            procedure_registry: Map of "schema.procedure_name" -> full DataJob identifier
                               (with hash suffix if overloaded). Used for resolving
                               procedure-to-procedure lineage dependencies.
        """
        try:
            yield from generate_procedure_workunits(
                procedure=procedure,
                database_key=self._get_procedure_database_key(db_name),
                schema_key=self._get_procedure_schema_key(db_name, schema),
                schema_resolver=self.get_schema_resolver(),
            )
        except Exception as e:
            self.report.warning(
                title="Failed to emit stored procedure",
                message="An error occurred while emitting stored procedure",
                context=procedure.name,
                exc=e,
            )
