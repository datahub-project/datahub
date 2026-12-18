import datetime
import json
import logging
import re
import typing
from dataclasses import dataclass, field
from functools import cached_property
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Literal,
    Mapping,
    Optional,
    Tuple,
    Union,
    cast,
)

import pydantic
from pyathena.common import BaseCursor
from pyathena.connection import Connection as AthenaConnection
from pyathena.model import AthenaTableMetadata
from pyathena.sqlalchemy.rest import AthenaRestDialect
from pydantic import model_validator
from sqlalchemy import create_engine, exc, inspect, text, types
from sqlalchemy.engine import Connection, reflection
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.types import TypeEngine
from sqlalchemy_bigquery import STRUCT

from datahub.configuration.common import HiddenFromDocs
from datahub.configuration.validate_field_rename import pydantic_renamed_field
from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.emitter.mcp_builder import ContainerKey, DatabaseKey
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import StructuredLogLevel
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.connection_registry.claims import (
    ConnectionClaim,
    claim_platform_instance_connections,
)
from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryProducerConfigMixin,
)
from datahub.ingestion.source.aws.s3_util import make_s3_urn
from datahub.ingestion.source.common.subtypes import (
    DatasetContainerSubTypes,
    SourceCapabilityModifier,
)
from datahub.ingestion.source.profiling.config import ProfilingConfig
from datahub.ingestion.source.sql.athena_connection_claims import (
    build_athena_claims,
    read_athena_account,
)
from datahub.ingestion.source.sql.athena_properties_extractor import (
    AthenaPropertiesExtractor,
)
from datahub.ingestion.source.sql.sql_common import (
    SQLAlchemySource,
    register_custom_type,
)
from datahub.ingestion.source.sql.sql_config import (
    ProbeEngineSettings,
    SQLCommonConfig,
)
from datahub.ingestion.source.sql.sql_report import SQLSourceReport
from datahub.ingestion.source.sql.sql_utils import (
    add_table_to_schema_container,
    gen_database_container,
    gen_database_key,
)
from datahub.ingestion.source.sql.sqlalchemy_uri import make_sqlalchemy_uri
from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaField
from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    MapTypeClass,
    RecordTypeClass,
)
from datahub.utilities.hive_schema_to_avro import get_avro_schema_for_hive_column
from datahub.utilities.sqlalchemy_type_converter import (
    MapType,
    get_schema_fields_for_sqlalchemy_column,
)
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path

try:
    from typing_extensions import override
except ImportError:
    _F = typing.TypeVar("_F", bound=typing.Callable[..., typing.Any])

    def override(f: _F, /) -> _F:
        return f


if TYPE_CHECKING:
    from datahub.ingestion.agent.sql_passthrough import QueryBudget

logger = logging.getLogger(__name__)

# Precompiled regex for SQL identifier validation
# Athena identifiers can only contain lowercase letters, numbers, underscore, and period (for complex types)
# Note: Athena automatically converts uppercase to lowercase, but we're being strict for security
_IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z0-9_.]+$")

# Athena exposes S3 Tables catalogs as `s3tablescatalog/<bucket>`. They're
# always Iceberg, invisible to ListDataCatalogs, and namespaced under the
# catalog name in DataHub.
_S3_TABLES_CATALOG_PREFIX = "s3tablescatalog/"


def _is_s3_tables_catalog(catalog_name: str) -> bool:
    return catalog_name.startswith(_S3_TABLES_CATALOG_PREFIX)


assert STRUCT, "required type modules are not available"
register_custom_type(STRUCT, RecordTypeClass)
register_custom_type(MapType, MapTypeClass)


class AthenaProfilingConfig(ProfilingConfig):
    # Overriding default value for partition_profiling
    partition_profiling_enabled: bool = pydantic.Field(
        default=False,
        description="Enable partition profiling. This will profile the latest partition of the table.",
    )


class CustomAthenaRestDialect(AthenaRestDialect):
    """Custom definition of the Athena dialect.

    Custom implementation that allows to extend/modify the behavior of the SQLalchemy
    dialect that is used by PyAthena (which is the library that is used by DataHub
    to extract metadata from Athena).
    This dialect can then be used by the inspector (see get_inspectors()).

    """

    # regex to identify complex types in DDL strings which are embedded in `<>`.
    _complex_type_pattern = re.compile(r"(<.+>)")

    # PyAthena's base implementation omits "ICEBERG", which is the TableType for S3 Tables.
    _ALLOWED_TABLE_TYPES = frozenset(
        ["EXTERNAL_TABLE", "MANAGED_TABLE", "EXTERNAL", "ICEBERG"]
    )

    # Populated by AthenaSource.get_inspectors so the boto3 fallback below can
    # surface failures through the ingestion UI. None when the dialect runs
    # outside an AthenaSource (e.g. ad-hoc SQLAlchemy use).
    _report: Optional[SQLSourceReport] = None

    @typing.no_type_check
    def get_table_names(self, connection, schema=None, **kw):
        tables = self._get_tables(connection, schema, **kw)
        table_names = [
            t.name for t in tables if t.table_type in self._ALLOWED_TABLE_TYPES
        ]

        # S3 Tables catalogs are invisible to ListDataCatalogs, so PyAthena's
        # internal path can return nothing.  Fall back to the boto3 client directly.
        if not table_names:
            raw_connection = self._raw_connection(connection)
            catalog = raw_connection.catalog_name
            if catalog and _is_s3_tables_catalog(catalog):
                schema_name = schema if schema else raw_connection.schema_name
                try:
                    table_names = self._list_tables_via_boto3(
                        raw_connection=raw_connection,
                        catalog=catalog,
                        schema_name=schema_name,
                    )
                except Exception as e:
                    # Without surfacing this, missing IAM permissions, expired
                    # credentials, etc. look identical to a legitimately empty
                    # schema.
                    logger.exception(
                        "boto3 fallback for S3 Tables catalog %s/%s failed",
                        catalog,
                        schema_name,
                    )
                    if self._report is not None:
                        self._report.warning(
                            message="Failed to list S3 Tables via boto3 fallback. "
                            "Tables in this schema will be missing from the "
                            "DataHub catalog.",
                            context=f"catalog={catalog}, schema={schema_name}",
                            exc=e,
                        )
                    table_names = []

        return table_names

    @typing.no_type_check
    def _list_tables_via_boto3(
        self,
        raw_connection: Any,
        catalog: str,
        schema_name: str,
    ) -> List[str]:
        boto3_client = raw_connection.client
        paginator = boto3_client.get_paginator("list_table_metadata")
        return [
            t["Name"]
            for page in paginator.paginate(
                CatalogName=catalog, DatabaseName=schema_name
            )
            for t in page.get("TableMetadataList", [])
        ]

    @typing.no_type_check
    @reflection.cache
    def get_view_definition(self, connection, view_name, schema=None, **kw):
        # This method was backported from PyAthena v3.0.7 to allow to retrieve the view definition
        # from Athena. This is required until we support sqlalchemy > 2.0
        # https://github.com/laughingman7743/PyAthena/blob/509dd37d0fd15ad603993482cc47b8549b82facd/pyathena/sqlalchemy/base.py#L1118
        raw_connection = self._raw_connection(connection)
        schema = schema if schema else raw_connection.schema_name  # type: ignore
        query = f"""SHOW CREATE VIEW "{schema}"."{view_name}";"""
        try:
            res = connection.scalars(text(query))
        except exc.OperationalError as e:
            raise exc.NoSuchTableError(f"{schema}.{view_name}") from e
        else:
            return "\n".join([r for r in res])

    @typing.no_type_check
    def _get_column_type(self, type_: Union[str, Dict[str, Any]]) -> TypeEngine:
        """Derives the data type of the Athena column.

        This method is overwritten to extend the behavior of PyAthena.
        Pyathena is not capable of detecting complex data types, e.g.,
        arrays, maps, or, structs (as of version 2.25.2).
        The custom implementation extends the functionality by the above-mentioned data types.
        """

        # Originally, this method only handles `type_` as a string
        # With the workaround used below to parse DDL strings for structs,
        # `type` might also be a dictionary
        if isinstance(type_, str):
            match = self._pattern_column_type.match(type_)
            if match:
                type_name = match.group(1).lower()
                type_meta_information = match.group(2)
            else:
                type_name = type_.lower()
                type_meta_information = None
        elif isinstance(type_, dict):
            # this occurs only when a type parsed as part of a STRUCT is passed
            # in such case type_ is a dictionary whose type can be retrieved from the attribute
            type_name = type_.get("type", None)
            type_meta_information = None
        else:
            raise RuntimeError(f"Unsupported type definition: {type_}")

        args = []

        if type_name in ["array", "list"]:
            detected_col_type = types.ARRAY

            # here we need to account again for two options how `type_` is passed to this method
            # first, the simple array definition as a DDL string (something like array<string>)
            # this is always the case when the array is not part of a complex data type (mainly STRUCT)
            # second, the array definition can also be passed in form of dictionary
            # this is the case when the array is part of a complex data type
            if isinstance(type_, str):
                # retrieve the raw name of the data type as a string
                array_type_raw = self._complex_type_pattern.findall(type_)[0][
                    1:-1
                ]  # array type without enclosing <>
                # convert the string name of the data type into a SQLalchemy type (expected return)
                array_type = self._get_column_type(array_type_raw)
            elif isinstance(type_, dict):
                # retrieve the data type of the array items and
                # transform it into a SQLalchemy type
                array_type = self._get_column_type(type_["items"])
            else:
                raise RuntimeError(f"Unsupported array definition: {type_}")

            if isinstance(array_type, types.ARRAY):
                # SQLAlchemy refuses ARRAY(ARRAY(...)) ("Do not nest ARRAY
                # types"); an array of arrays is one ARRAY with one more
                # dimension, e.g. array<array<string>> -> ARRAY(String, dimensions=2)
                return types.ARRAY(
                    array_type.item_type,
                    dimensions=(array_type.dimensions or 1) + 1,
                )

            args = [array_type]

        elif type_name in ["struct", "record", "row"]:
            # STRUCT and ROW are not part of the SQLalchemy types selection
            # but is provided by another official SQLalchemy library and
            # compatible with the other SQLalchemy types
            detected_col_type = STRUCT

            if isinstance(type_, dict):
                # in case a struct as part of another struct is passed
                # it is provided in form of a dictionary and
                # can simply be used for the further processing
                struct_type = type_
            else:
                # this is the case when the type definition of the struct is passed as a DDL string
                # therefore, it is required to parse the DDL string
                # here a method provided in another Datahub source is used so that the parsing
                # doesn't need to be implemented twice
                # `get_avro_schema_for_hive_column` accepts a DDL description as column type and
                # returns the parsed data types in form of a dictionary
                schema = get_avro_schema_for_hive_column(
                    hive_column_name=type_name, hive_column_type=type_
                )

                # the actual type description needs to be extracted
                struct_type = schema["fields"][0]["type"]

            # A STRUCT consist of multiple attributes which are expected to be passed as
            # a list of tuples consisting of name data type pairs. e.g., `('age', Integer())`
            # See the reference:
            # https://github.com/googleapis/python-bigquery-sqlalchemy/blob/main/sqlalchemy_bigquery/_struct.py#L53
            #
            # To extract all of them, we simply iterate over all detected fields and
            # convert them to SQLalchemy types
            struct_args = []
            for struct_field in struct_type["fields"]:
                struct_args.append(
                    (
                        struct_field["name"],
                        (
                            self._get_column_type(
                                struct_field["type"]["native_data_type"]
                            )
                            if struct_field["type"]["type"] not in ["record", "array"]
                            else self._get_column_type(struct_field["type"])
                        ),
                    )
                )

            args = struct_args

        elif type_name in ["map"]:
            # Instead of SQLalchemy's TupleType the custom MapType is used here
            # which is just a simple wrapper around TupleType
            detected_col_type = MapType

            # the type definition for maps looks like the following: key_type:val_type (e.g., string:string)
            key_type_raw, value_type_raw = type_meta_information.split(",", 1)

            # convert both type names to actual SQLalchemy types
            args = [
                self._get_column_type(key_type_raw),
                self._get_column_type(value_type_raw),
            ]
        # by using get_avro_schema_for_hive_column() for parsing STRUCTs the data type `long`
        # can also be returned, so we need to extend the handling here as well
        elif type_name in ["bigint", "long"]:
            detected_col_type = types.BIGINT
        elif type_name in ["decimal"]:
            detected_col_type = types.DECIMAL
            precision, scale = type_meta_information.split(",")
            args = [int(precision), int(scale)]
        elif type_name.endswith("dtype"):
            # Pandas nullable dtypes (e.g. Int64Dtype, UInt32Dtype) can leak through the
            # profiling pipeline when column types are reflected from Athena result sets.
            base = type_name[:-5]
            if base in ("int8", "int16", "int32", "uint8", "uint16", "uint32"):
                detected_col_type = types.INTEGER
            elif base in ("int64", "uint64"):
                detected_col_type = types.BIGINT
            elif base in ("float32", "float64"):
                detected_col_type = types.FLOAT
            elif base == "boolean":
                detected_col_type = types.BOOLEAN
            elif base in ("string", "object"):
                detected_col_type = types.String
            else:
                return super()._get_column_type(type_name)
        else:
            return super()._get_column_type(type_name)
        return detected_col_type(*args)


def _custom_dialect_for(engine: Any) -> CustomAthenaRestDialect:
    # The swapped-in dialect needs the engine's DBAPI: SQLAlchemy wraps driver
    # errors through it, and without one a refused SHOW CREATE VIEW (Athena
    # refuses it for views it did not create) raised InvalidRequestError, so
    # get_view_definition's NoSuchTableError fallback never ran and the view
    # was dropped.
    return CustomAthenaRestDialect(dbapi=engine.dialect.dbapi)


class AthenaProbeReadFailed(Exception):
    """The dialect could not read something and would have returned it as empty.

    Not a ValueError: nothing is wrong with the caller's arguments, the source
    could not be read, which is the exit code that says so.
    """


class _ProbeReportRaisesInsteadOfWarning:
    """The report substitute the probe hands CustomAthenaRestDialect.

    Signature matches the SQLSourceReport.warning call the dialect makes. An
    ingestion run records the warning and emits what it could; a probe has
    nowhere to record it and no partial answer worth giving, so it raises.
    """

    def warning(
        self,
        message: str,
        context: Optional[str] = None,
        title: Optional[str] = None,
        exc: Optional[BaseException] = None,
        log: bool = True,
        log_category: Optional[object] = None,
    ) -> None:
        detail = f"{message} ({context})" if context else message
        raise AthenaProbeReadFailed(detail) from exc


class AthenaConfig(SQLCommonConfig, PlatformInstanceRegistryProducerConfigMixin):
    scheme: HiddenFromDocs[str] = "awsathena+rest"
    username: Optional[str] = pydantic.Field(
        default=None,
        description="Username credential. If not specified, detected with boto3 rules. See https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html",
    )
    password: Optional[pydantic.SecretStr] = pydantic.Field(
        default=None, description="Same detection scheme as username"
    )
    database: Optional[str] = pydantic.Field(
        default=None,
        description="The athena database to ingest from. If not set it will be autodetected",
    )
    aws_region: str = pydantic.Field(
        description="Aws region where your Athena database is located"
    )
    aws_role_arn: Optional[str] = pydantic.Field(
        default=None,
        description="AWS Role arn for Pyathena to assume in its connection",
    )
    aws_role_assumption_duration: int = pydantic.Field(
        default=3600,
        description="Duration to assume the AWS Role for. Maximum of 43200 (12 hours)",
    )
    s3_staging_dir: Optional[str] = pydantic.Field(
        default=None,
        deprecated=True,
        description="[deprecated in favor of `query_result_location`] S3 query location",
    )
    work_group: str = pydantic.Field(
        description="The name of your Amazon Athena Workgroups"
    )
    catalog_name: str = pydantic.Field(
        default="awsdatacatalog",
        description=(
            "Athena Catalog Name. When set to an S3 Tables catalog "
            "(i.e. a value starting with `s3tablescatalog/`), the catalog name is "
            "automatically used as `platform_instance` if not explicitly set, so "
            "datasets and containers are namespaced under the catalog in DataHub."
        ),
        min_length=1,
    )

    glue_platform_instance: Optional[str] = pydantic.Field(
        default=None,
        description="Platform instance of the upstream Glue datasets that Athena "
        "lineage points to. Set this if your Glue connector is configured with a "
        "non-default platform_instance; leave unset otherwise.",
    )

    iceberg_platform_instance: Optional[str] = pydantic.Field(
        default=None,
        description="Platform instance of the upstream Iceberg datasets that Athena "
        "lineage points to. Set this if your Iceberg connector is configured with a "
        "non-default platform_instance; leave unset otherwise. For S3 Tables catalogs "
        "this defaults to the catalog name so the Athena dataset URN and its upstream "
        "Iceberg URN stitch correctly.",
    )

    @model_validator(mode="after")
    def _derive_defaults_from_s3_catalog(self) -> "AthenaConfig":
        # S3 Tables datasets are emitted under platform_instance=catalog_name;
        # the upstream Iceberg URN must use the same namespace or lineage won't
        # stitch.
        if _is_s3_tables_catalog(self.catalog_name):
            if self.platform_instance is None:
                self.platform_instance = self.catalog_name
            if self.iceberg_platform_instance is None:
                self.iceberg_platform_instance = self.catalog_name
        return self

    query_result_location: str = pydantic.Field(
        description="S3 path to the [query result bucket](https://docs.aws.amazon.com/athena/latest/ug/querying.html#query-results-specify-location) which should be used by AWS Athena to store results of the"
        "queries executed by DataHub."
    )

    extract_partitions: bool = pydantic.Field(
        default=True,
        description="Extract partitions for tables. Partition extraction needs to run a query (`select * from table$partitions`) on the table. Disable this if you don't want to grant select permission.",
    )

    extract_partitions_using_create_statements: bool = pydantic.Field(
        default=False,
        description="Extract partitions using the `SHOW CREATE TABLE` statement instead of querying the table's partitions directly. This needs to be enabled to extract Iceberg partitions. If extraction fails it falls back to the default partition extraction. This is experimental.",
    )

    _s3_staging_dir_population = pydantic_renamed_field(
        old_name="s3_staging_dir",
        new_name="query_result_location",
        print_warning=True,
    )

    emit_schema_fieldpaths_as_v1: bool = pydantic.Field(
        default=False,
        description="Convert simple field paths to DataHub field path v1 format. Simple column paths are those that do not contain any nested fields.",
    )

    profiling: AthenaProfilingConfig = AthenaProfilingConfig()

    def get_sql_alchemy_url(self):
        return make_sqlalchemy_uri(
            self.scheme,
            self.username or "",
            self.password.get_secret_value() if self.password else None,
            f"athena.{self.aws_region}.amazonaws.com:443",
            self.database,
            uri_opts={
                # as an URI option `s3_staging_dir` is still used due to PyAthena
                "s3_staging_dir": self.query_result_location,
                "work_group": self.work_group,
                "catalog_name": self.catalog_name,
                "role_arn": self.aws_role_arn,
                "duration_seconds": str(self.aws_role_assumption_duration),
            },
        )

    def probe_engine_settings(self, budget: "QueryBudget") -> ProbeEngineSettings:
        return (
            super()
            .probe_engine_settings(budget)
            .followed_by(self._use_ingestions_dialect)
        )

    def _use_ingestions_dialect(self, engine: Any) -> None:
        # Same substitution get_inspectors() makes, and for the same reason: the
        # stock PyAthena dialect omits ICEBERG from get_table_names (so S3 Tables
        # go missing) and does not unpack the complex types Athena reports as DDL
        # strings. A probe on the stock dialect would answer differently from the
        # ingestion it exists to predict.
        dialect = _custom_dialect_for(engine)
        # A report has to be wired, and it has to be one that raises. Leaving it
        # None looks harmless because every use is guarded -- but the guarded use
        # is the S3 Tables fallback's failure path, which logs, warns and returns
        # an empty list. Its own comment says why that matters: missing IAM
        # permissions and expired credentials then look identical to an empty
        # schema. Reporting "no tables" when the truth is "could not read" is the
        # single confusion this interface exists to prevent, and a probe has no
        # ingestion report to carry the gap into, so here the warning is the
        # failure.
        dialect._report = _ProbeReportRaisesInsteadOfWarning()  # type: ignore[assignment]
        engine.dialect = dialect


@dataclass
class Partitionitem:
    partitions: List[str] = field(default_factory=list)
    max_partition: Optional[Dict[str, str]] = None


@platform_name("Athena")
@support_status(SupportStatus.GA)
@config_class(AthenaConfig)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.DOMAINS, "Supported via the `domain` config field")
@capability(
    SourceCapability.DATA_PROFILING,
    "Optionally enabled via configuration. Profiling uses sql queries on whole table which can be expensive operation.",
    subtype_modifier=[SourceCapabilityModifier.TABLE],
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Supported via upstream lineage to Glue, Iceberg, or S3 entities depending on catalog type",
    subtype_modifier=[
        SourceCapabilityModifier.VIEW,
        SourceCapabilityModifier.TABLE,
    ],
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Supported via upstream lineage to Glue, Iceberg, or S3 entities depending on catalog type",
    subtype_modifier=[
        SourceCapabilityModifier.VIEW,
        SourceCapabilityModifier.TABLE,
    ],
)
@capability(SourceCapability.DESCRIPTIONS, "Enabled by default")
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class AthenaSource(SQLAlchemySource):
    """
    This plugin supports extracting the following metadata from Athena
    - Tables, schemas etc.
    - Upstream lineage to Glue entities (Glue catalog), Iceberg entities, or S3 locations.
    - Profiling when enabled.
    """

    config: AthenaConfig
    report: SQLSourceReport

    def __init__(self, config: AthenaConfig, ctx: PipelineContext) -> None:
        super().__init__(config, ctx, "athena")
        self.cursor: Optional[BaseCursor] = None

        self.table_partition_cache: Dict[str, Dict[str, Partitionitem]] = {}

    @classmethod
    def create(
        cls, config_dict: Dict[str, Any], ctx: PipelineContext
    ) -> "AthenaSource":
        config = AthenaConfig.model_validate(config_dict)
        return cls(config, ctx)

    # overwrite this method to allow to specify the usage of a custom dialect
    def get_inspectors(self) -> Iterable[Inspector]:
        url = self.config.get_sql_alchemy_url()
        logger.debug("sql_alchemy_url=%s", url)
        engine = create_engine(url, **self.config.options)

        # set custom dialect to be used by the inspector
        dialect = _custom_dialect_for(engine)
        # Wire up the report so S3 Tables fallback errors surface via report.warning.
        dialect._report = self.report
        engine.dialect = dialect
        with engine.connect() as conn:
            inspector = inspect(conn)
            yield inspector

    @staticmethod
    def _athena_connection(
        inspector: Optional[Inspector],
    ) -> Optional[AthenaConnection]:
        """The PyAthena connection the inspector reads through, which carries the region
        and credentials the queries actually use, recipe options included."""
        if inspector is None or not isinstance(inspector.bind, Connection):
            return None
        dbapi_connection = inspector.bind.connection.dbapi_connection
        return (
            dbapi_connection if isinstance(dbapi_connection, AthenaConnection) else None
        )

    def _claim_region(self, connection: Optional[AthenaConnection]) -> str:
        # options.connect_args.region_name overrides aws_region for the queries, so the
        # claim follows the connection.
        if connection is not None:
            region = connection.region_name or connection.session.region_name
            if region:
                return region
        return self.config.aws_region

    def _claim_catalog(self, connection: Optional[AthenaConnection]) -> str:
        # options.connect_args.catalog_name overrides catalog_name the same way.
        catalog = getattr(connection, "catalog_name", None)
        return (
            catalog
            if isinstance(catalog, str) and catalog
            else self.config.catalog_name
        )

    def _read_account_id(
        self, connection: Optional[AthenaConnection], region: str
    ) -> Optional[str]:
        """The caller's account through the session PyAthena opened, so the claim names
        the account the tables are read from, whichever setting chose the role. None
        without an open Athena connection."""
        if connection is None:
            return None
        sts = connection.session.client("sts", region_name=region)
        return sts.get_caller_identity().get("Account")

    def _claim_platform_instance_connections(
        self, inspector: Optional[Inspector] = None
    ) -> None:
        # AthenaConfig is not a BasicSQLAlchemyConfig: the base step would skip it, and
        # its host_port alone (the region endpoint) does not name the account.
        def build_claims() -> List[ConnectionClaim]:
            connection = self._athena_connection(inspector)
            region = self._claim_region(connection)
            return build_athena_claims(
                region=region,
                account=read_athena_account(
                    lambda: self._read_account_id(connection, region),
                    self.config.aws_role_arn,
                ),
                platform_instance=self.config.platform_instance,
                env=self.config.env,
                # Either catalog rules a claim out: the recipe's S3 Tables catalog has
                # already made itself the default platform_instance, even when
                # connect_args points the queries at another catalog.
                s3_tables_catalog=_is_s3_tables_catalog(self.config.catalog_name)
                or _is_s3_tables_catalog(self._claim_catalog(connection)),
                report=self.report.platform_instance_claims,
            )

        claim_platform_instance_connections(
            self.ctx,
            self.report,
            build_claims,
            "Athena",
            enabled=self.config.claim_platform_instance_connections,
        )

    @cached_property
    def _catalog_type(
        self,
    ) -> Optional[Literal["GLUE", "LAMBDA", "HIVE", "FEDERATED"]]:
        """Catalog Type from ListDataCatalogs, or None on lookup failure."""
        if self.cursor is None:
            raise RuntimeError(
                "Cursor not initialized; call get_table_properties first"
            )
        catalog_name = self.config.catalog_name
        try:
            client = self.cursor.connection.client
            paginator = client.get_paginator("list_data_catalogs")
            target = catalog_name.lower()
            for page in paginator.paginate():
                for catalog in page.get("DataCatalogsSummary", []):
                    if catalog.get("CatalogName", "").lower() == target:
                        return catalog.get("Type")
            logger.debug(
                "Catalog %s not found in ListDataCatalogs response", catalog_name
            )
        except Exception as e:
            logger.exception(
                "Failed to determine Athena catalog type for %s", catalog_name
            )
            self.report.warning(
                message="Failed to determine catalog type",
                context=f"catalog={catalog_name}",
                exc=e,
            )
        return None

    @cached_property
    def is_glue_catalog(self) -> Optional[bool]:
        """True if Glue, False if not, None if undetermined (callers should skip Glue/Iceberg URN emission)."""
        if self._catalog_type is not None:
            return self._catalog_type == "GLUE"
        if self.config.catalog_name.lower() == "awsdatacatalog":
            return True
        self.report.warning(
            message="Could not determine catalog type via the Athena API and "
            "catalog name is not AwsDataCatalog. Skipping upstream lineage to "
            "Glue/Iceberg entities for tables in this catalog.",
            context=f"catalog={self.config.catalog_name}",
        )
        return None

    def get_db_schema(self, dataset_identifier: str) -> Tuple[Optional[str], str]:
        schema, _view = dataset_identifier.split(".", 1)
        return None, schema

    def _get_upstream_location(
        self,
        schema: str,
        table: str,
        metadata: AthenaTableMetadata,
    ) -> Optional[str]:
        # Every table in an S3 Tables catalog is Iceberg. The `s3://` location reported
        # by Athena is internal storage, not a meaningful upstream — emit an Iceberg URN
        # directly so lineage stitches to whatever Iceberg-side ingestion is configured.
        if _is_s3_tables_catalog(self.config.catalog_name):
            return make_dataset_urn_with_platform_instance(
                platform="iceberg",
                name=f"{schema}.{table}",
                platform_instance=self.config.iceberg_platform_instance,
                env=self.config.env,
            )
        if self.is_glue_catalog is None:
            return None
        if self.is_glue_catalog:
            return make_dataset_urn_with_platform_instance(
                platform="glue",
                name=f"{schema}.{table}",
                platform_instance=self.config.glue_platform_instance,
                env=self.config.env,
            )
        parameters = metadata.parameters or {}
        if parameters.get("table_type", "").upper() == "ICEBERG":
            return make_dataset_urn_with_platform_instance(
                platform="iceberg",
                name=f"{schema}.{table}",
                platform_instance=self.config.iceberg_platform_instance,
                env=self.config.env,
            )
        s3_location = parameters.get("location")
        if s3_location is None:
            return None
        if s3_location.startswith("s3://"):
            return make_s3_urn(s3_location, self.config.env)
        self.report.warning(
            message="Skipping upstream lineage: only s3:// URLs are supported for non-Glue/non-Iceberg locations",
            context=f"table={schema}.{table}, location={s3_location}",
        )
        return None

    def get_table_properties(
        self, inspector: Inspector, schema: str, table: str
    ) -> Tuple[Optional[str], Dict[str, str], Optional[str]]:
        if not self.cursor:
            self.cursor = cast(BaseCursor, inspector.engine.raw_connection().cursor())

        metadata: AthenaTableMetadata = self.cursor.get_table_metadata(
            table_name=table, schema_name=schema
        )
        description = metadata.comment
        custom_properties: Dict[str, str] = {}
        custom_properties["partition_keys"] = json.dumps(
            [
                {
                    "name": partition.name,
                    "type": partition.type,
                    "comment": partition.comment if partition.comment else "",
                }
                for partition in metadata.partition_keys
            ]
        )
        for key, value in (metadata.parameters or {}).items():
            custom_properties[key] = value if value else ""

        custom_properties["create_time"] = (
            str(metadata.create_time) if metadata.create_time else ""
        )
        custom_properties["last_access_time"] = (
            str(metadata.last_access_time) if metadata.last_access_time else ""
        )
        custom_properties["table_type"] = (
            metadata.table_type if metadata.table_type else ""
        )

        location = self._get_upstream_location(schema, table, metadata)
        return description, custom_properties, location

    def gen_database_containers(
        self,
        database: str,
        extra_properties: Optional[Dict[str, Any]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        # In Athena the schema is the database and database is not existing
        return []

    def gen_schema_containers(
        self,
        schema: str,
        database: str,
        extra_properties: Optional[Dict[str, Any]] = None,
    ) -> Iterable[MetadataWorkUnit]:
        database_container_key = self.get_database_container_key(
            db_name=database, schema=schema
        )

        yield from gen_database_container(
            database=database_container_key.database,
            database_container_key=database_container_key,
            sub_types=[DatasetContainerSubTypes.DATABASE],
            domain_registry=self.domain_registry,
            domain_config=self.config.domain,
            extra_properties=extra_properties,
        )

    def get_database_container_key(self, db_name: str, schema: str) -> DatabaseKey:
        # Because our overridden get_allowed_schemas method returns db_name as the schema name,
        # the db_name and schema here will be the same. Hence, we just ignore the schema parameter.
        # Based on community feedback, db_name only available if it is explicitly specified in the connection string.
        # If it is not available then we should use schema as db_name

        if not db_name:
            db_name = schema

        return gen_database_key(
            db_name,
            platform=self.platform,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def add_table_to_schema_container(
        self,
        dataset_urn: str,
        db_name: str,
        schema: str,
        schema_container_key: Optional[ContainerKey] = None,
    ) -> Iterable[MetadataWorkUnit]:
        yield from add_table_to_schema_container(
            dataset_urn=dataset_urn,
            parent_container_key=self.get_database_container_key(db_name, schema),
        )

    # It seems like database/schema filter in the connection string does not work and this to work around that
    @override
    def get_schema_names(self, inspector: Inspector) -> List[str]:
        athena_config = typing.cast(AthenaConfig, self.config)
        schemas = inspector.get_schema_names()
        if athena_config.database:
            return [schema for schema in schemas if schema == athena_config.database]
        return schemas

    @classmethod
    def _sanitize_identifier(cls, identifier: str) -> str:
        """Sanitize SQL identifiers to prevent injection attacks.

        Args:
            identifier: The SQL identifier to sanitize

        Returns:
            Sanitized identifier safe for SQL queries

        Raises:
            ValueError: If identifier contains unsafe characters
        """
        if not identifier:
            raise ValueError("Identifier cannot be empty")

        # Allow only alphanumeric characters, underscores, and periods for identifiers
        # This matches Athena's identifier naming rules
        if not _IDENTIFIER_PATTERN.match(identifier):
            raise ValueError(
                f"Identifier '{identifier}' contains unsafe characters. Only alphanumeric characters, underscores, and periods are allowed."
            )

        return identifier

    @classmethod
    def _casted_partition_key(cls, key: str) -> str:
        # We need to cast the partition keys to a VARCHAR, since otherwise
        # Athena may throw an error during concatenation / comparison.
        sanitized_key = cls._sanitize_identifier(key)
        return f"CAST({sanitized_key} as VARCHAR)"

    @classmethod
    def _build_max_partition_query(
        cls, schema: str, table: str, partitions: List[str]
    ) -> str:
        """Build SQL query to find the row with maximum partition values.

        Args:
            schema: Database schema name
            table: Table name
            partitions: List of partition column names

        Returns:
            SQL query string to find the maximum partition

        Raises:
            ValueError: If any identifier contains unsafe characters
        """
        # Sanitize all identifiers to prevent SQL injection
        sanitized_schema = cls._sanitize_identifier(schema)
        sanitized_table = cls._sanitize_identifier(table)
        sanitized_partitions = [
            cls._sanitize_identifier(partition) for partition in partitions
        ]

        casted_keys = [cls._casted_partition_key(key) for key in partitions]
        if len(casted_keys) == 1:
            part_concat = casted_keys[0]
        else:
            separator = "CAST('-' AS VARCHAR)"
            part_concat = f"CONCAT({f', {separator}, '.join(casted_keys)})"

        return f'select {",".join(sanitized_partitions)} from "{sanitized_schema}"."{sanitized_table}$partitions" where {part_concat} = (select max({part_concat}) from "{sanitized_schema}"."{sanitized_table}$partitions")'

    @override
    def get_partitions(
        self, inspector: Inspector, schema: str, table: str
    ) -> Optional[List[str]]:
        if not self.config.extract_partitions:
            return None

        if not self.cursor:
            return None

        if self.config.extract_partitions_using_create_statements:
            try:
                partitions = self._get_partitions_create_table(schema, table)
            except Exception as e:
                logger.warning(
                    f"Failed to get partitions from create table statement for {schema}.{table} because of {e}. Falling back to SQLAlchemy.",
                    exc_info=True,
                )

                # If we can't get create table statement, we fall back to SQLAlchemy
                partitions = self._get_partitions_sqlalchemy(schema, table)
        else:
            partitions = self._get_partitions_sqlalchemy(schema, table)

        if not partitions:
            return []

        if (
            not self.config.profiling.enabled
            or not self.config.profiling.partition_profiling_enabled
        ):
            return partitions

        with self.report.report_exc(
            message="Failed to extract partition details",
            context=f"{schema}.{table}",
            level=StructuredLogLevel.WARN,
        ):
            max_partition_query = self._build_max_partition_query(
                schema, table, partitions
            )
            ret = self.cursor.execute(max_partition_query)
            max_partition: Dict[str, str] = {}
            if ret:
                max_partitons = list(ret)
                for idx, row in enumerate([row[0] for row in ret.description]):
                    max_partition[row] = max_partitons[0][idx]
            if self.table_partition_cache.get(schema) is None:
                self.table_partition_cache[schema] = {}
            self.table_partition_cache[schema][table] = Partitionitem(
                partitions=partitions,
                max_partition=max_partition,
            )

        return partitions

    def _get_partitions_create_table(self, schema: str, table: str) -> List[str]:
        assert self.cursor
        try:
            res = self.cursor.execute(f"SHOW CREATE TABLE `{schema}`.`{table}`")
        except Exception as e:
            # Athena does not support SHOW CREATE TABLE for views
            # and will throw an error. We need to handle this case
            # and caller needs to fallback to sqlalchemy's get partitions call.
            logger.debug(
                f"Failed to get table properties for {schema}.{table}: {e}",
                exc_info=True,
            )
            raise e
        rows = res.fetchall()

        # Concatenate all rows into a single string with newlines
        create_table_statement = "\n".join(row[0] for row in rows)

        try:
            athena_table_info = AthenaPropertiesExtractor.get_table_properties(
                create_table_statement
            )
        except Exception as e:
            logger.debug(
                f"Failed to parse table properties for {schema}.{table}: {e} and statement: {create_table_statement}",
                exc_info=True,
            )
            raise e

        partitions = []
        if (
            athena_table_info.partition_info
            and athena_table_info.partition_info.simple_columns
        ):
            partitions = [
                ci.name for ci in athena_table_info.partition_info.simple_columns
            ]
        return partitions

    def _get_partitions_sqlalchemy(self, schema: str, table: str) -> List[str]:
        assert self.cursor
        metadata: AthenaTableMetadata = self.cursor.get_table_metadata(
            table_name=table, schema_name=schema
        )
        partitions = []
        for key in metadata.partition_keys:
            if key.name:
                partitions.append(key.name)
        return partitions

    # Overwrite to modify the creation of schema fields
    def get_schema_fields_for_column(
        self,
        dataset_name: str,
        column: Mapping[str, Any],
        inspector: Inspector,
        pk_constraints: Optional[Mapping[str, Any]] = None,
        partition_keys: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
    ) -> List[SchemaField]:
        fields = get_schema_fields_for_sqlalchemy_column(
            column_name=column["name"],
            column_type=column["type"],
            inspector=inspector,
            description=column.get("comment"),
            nullable=column.get("nullable", True),
            is_part_of_key=bool(
                pk_constraints is not None
                and isinstance(pk_constraints, dict)
                and column["name"] in pk_constraints.get("constrained_columns", [])
            ),
            is_partitioning_key=bool(
                partition_keys is not None and column["name"] in partition_keys
            ),
        )

        # Keeping it as individual check to make it more explicit and easier to understand
        if not self.config.emit_schema_fieldpaths_as_v1:
            return fields

        if isinstance(
            fields[0].type.type, (RecordTypeClass, MapTypeClass, ArrayTypeClass)
        ):
            return fields
        else:
            fields[0].fieldPath = get_simple_field_path_from_v2_field_path(
                fields[0].fieldPath
            )
        return fields

    def generate_partition_profiler_query(
        self, schema: str, table: str, partition_datetime: Optional[datetime.datetime]
    ) -> Tuple[Optional[str], Optional[str]]:
        if not self.config.profiling.partition_profiling_enabled:
            return None, None

        partition: Optional[Partitionitem] = self.table_partition_cache.get(
            schema, {}
        ).get(table, None)

        if partition and partition.max_partition:
            try:
                # Sanitize identifiers to prevent SQL injection
                sanitized_schema = self._sanitize_identifier(schema)
                sanitized_table = self._sanitize_identifier(table)

                max_partition_filters = []
                for key, value in partition.max_partition.items():
                    # Sanitize partition key and properly escape the value
                    sanitized_key = self._sanitize_identifier(key)
                    # Escape single quotes in the value to prevent injection
                    escaped_value = value.replace("'", "''") if value else ""
                    max_partition_filters.append(
                        f"{self._casted_partition_key(sanitized_key)} = '{escaped_value}'"
                    )
                max_partition = str(partition.max_partition)
                return (
                    max_partition,
                    f'SELECT * FROM "{sanitized_schema}"."{sanitized_table}" WHERE {" AND ".join(max_partition_filters)}',
                )
            except ValueError as e:
                # If sanitization fails due to malicious identifiers,
                # return None to disable partition profiling for this table
                # rather than crashing the entire ingestion
                logger.warning(
                    f"Failed to generate partition profiler query for {schema}.{table} due to unsafe identifiers: {e}. "
                    f"Partition profiling disabled for this table."
                )
                return None, None
        return None, None

    def close(self):
        if self.cursor:
            self.cursor.close()
        super().close()
