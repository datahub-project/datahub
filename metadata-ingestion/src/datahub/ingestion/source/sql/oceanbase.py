import logging
import re
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple

from pydantic import model_validator
from pydantic.fields import Field
from sqlalchemy import text
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy.exc import SQLAlchemyError

from datahub.configuration.common import HiddenFromDocs
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.source.aws.aws_common import AwsConnectionConfig
from datahub.ingestion.source.common.subtypes import SourceCapabilityModifier
from datahub.ingestion.source.sql.mysql import (
    MySQLAuthMode,
    MySQLConfig,
    MySQLSource,
    MySQLUsageSource,
)
from datahub.ingestion.source.usage.usage_common import BaseUsageConfig

logger = logging.getLogger(__name__)

OCEANBASE_DEFAULT_PORT = 2881

# Databases every MySQL-mode tenant carries for the engine's own use. `oceanbase`
# alone holds hundreds of internal tables and views, which the MySQL dialect would
# otherwise ingest as ordinary datasets because `database_pattern` allows all.
_SYSTEM_DATABASES = (
    "information_schema",
    "mysql",
    "oceanbase",
    "performance_schema",
    "sys",
)
_SYSTEM_DATABASE_DENY_PATTERNS = tuple(f"^{name}$" for name in _SYSTEM_DATABASES)

# One row per partition (or subpartition) in information_schema.PARTITIONS, so
# aggregate to one row per table. Unpartitioned tables have a NULL PARTITION_NAME.
_PARTITIONS_QUERY = """
SELECT
    TABLE_NAME,
    PARTITION_METHOD,
    PARTITION_EXPRESSION,
    SUBPARTITION_METHOD,
    SUBPARTITION_EXPRESSION,
    COUNT(DISTINCT PARTITION_NAME) AS PARTITION_COUNT,
    COUNT(SUBPARTITION_NAME) AS SUBPARTITION_COUNT
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = :schema
  AND PARTITION_NAME IS NOT NULL
GROUP BY
    TABLE_NAME,
    PARTITION_METHOD,
    PARTITION_EXPRESSION,
    SUBPARTITION_METHOD,
    SUBPARTITION_EXPRESSION
"""

PARTITIONS_READ_FAILED_TITLE = "Failed to read partition information"
PARTITIONS_READ_FAILED_MESSAGE = (
    "Could not read information_schema.PARTITIONS for this database. Partition "
    "properties and partition key flags were skipped; everything else was ingested."
)

# Partition expressions mix quoted identifiers, function names, literals and
# operators. OceanBase writes column names in backticks; bare names are also
# accepted. A bare word followed by `(` is a function call, not a column, and one
# glued to a digit is the tail of a number (`1e5`), not a column.
_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'")
_IDENTIFIER_RE = re.compile(
    r"`((?:[^`]|``)+)`|(?<![\w$])([A-Za-z_][\w$]*)(?![\w$]|\s*\()"
)


@dataclass(frozen=True)
class _PartitionScheme:
    method: str
    expression: Optional[str]
    subpartition_method: Optional[str]
    subpartition_expression: Optional[str]
    partition_count: int
    subpartition_count: int

    def as_properties(self) -> Dict[str, str]:
        properties = {
            "partition_method": self.method,
            "partition_count": str(self.partition_count),
        }
        if self.expression:
            properties["partition_expression"] = self.expression
        if self.subpartition_method:
            properties["subpartition_method"] = self.subpartition_method
            # Total across all partitions, not MySQL's per-partition SUBPARTITIONS n.
            properties["total_subpartition_count"] = str(self.subpartition_count)
        if self.subpartition_expression:
            properties["subpartition_expression"] = self.subpartition_expression
        return properties


def _partition_key_columns(
    expressions: Iterable[Optional[str]], column_names: Iterable[str]
) -> List[str]:
    """Columns referenced by the partition expressions, in table column order.

    Matched case-insensitively against the table's real columns, so a function
    name or keyword that happens to share a word with no column is dropped.
    """
    referenced = set()
    for expression in expressions:
        if not expression:
            continue
        for quoted, bare in _IDENTIFIER_RE.findall(
            _STRING_LITERAL_RE.sub("", expression)
        ):
            referenced.add((quoted.replace("``", "`") if quoted else bare).lower())
    return [name for name in column_names if name.lower() in referenced]


class OceanBaseConfig(MySQLConfig):
    host_port: str = Field(
        default=f"localhost:{OCEANBASE_DEFAULT_PORT}",
        description=(
            f"OceanBase host and port. Default port is {OCEANBASE_DEFAULT_PORT}, the "
            "observer's SQL port; OBProxy listens on 2883 by default. Connections "
            "through OBProxy name the tenant in `username`, as "
            "`user@tenant#cluster`."
        ),
    )

    auth_mode: HiddenFromDocs[MySQLAuthMode] = Field(
        default=MySQLAuthMode.PASSWORD,
        description="OceanBase uses standard username/password authentication.",
    )
    aws_config: HiddenFromDocs[AwsConnectionConfig] = Field(
        default_factory=AwsConnectionConfig,
        description="Not applicable for OceanBase.",
    )

    # OceanBase has neither performance_schema nor mysql.general_log, which are the
    # only two query-history sources the MySQL usage path can read.
    include_usage_statistics: HiddenFromDocs[bool] = Field(
        default=False,
        description="Query history is not available from OceanBase.",
    )
    usage_source: HiddenFromDocs[MySQLUsageSource] = Field(
        default=MySQLUsageSource.PERFORMANCE_SCHEMA,
        description="Not applicable for OceanBase.",
    )
    usage: HiddenFromDocs[BaseUsageConfig] = Field(
        default_factory=BaseUsageConfig,
        description="Not applicable for OceanBase.",
    )
    email_domain: HiddenFromDocs[Optional[str]] = Field(
        default=None,
        description="Not applicable for OceanBase.",
    )

    @model_validator(mode="after")
    def validate_oceanbase_settings(self) -> "OceanBaseConfig":
        if self.auth_mode != MySQLAuthMode.PASSWORD:
            raise ValueError("OceanBase only supports password authentication.")
        if self.include_usage_statistics:
            raise ValueError(
                "OceanBase does not expose performance_schema or mysql.general_log, "
                "so include_usage_statistics is not supported."
            )
        if self.database and self.database.lower() in _SYSTEM_DATABASES:
            raise ValueError(
                f"'{self.database}' is an OceanBase system database and is never "
                "ingested. Set `database` to a user database, or omit it."
            )
        # Always applied, whatever the recipe sets: a user-supplied pattern would
        # otherwise replace the default and let the system databases back in.
        self.database_pattern = self.database_pattern.with_deny(
            *_SYSTEM_DATABASE_DENY_PATTERNS
        )
        return self


@platform_name("OceanBase", id="oceanbase")
@config_class(OceanBaseConfig)
@support_status(SupportStatus.ALPHA)
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
@capability(SourceCapability.DOMAINS, "Supported via the `domain` config field")
@capability(SourceCapability.DATA_PROFILING, "Optionally enabled via configuration")
@capability(
    SourceCapability.USAGE_STATS,
    "OceanBase has no `performance_schema` or `mysql.general_log` to read query history from",
    supported=False,
)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Enabled by default for views via `include_view_lineage`",
    subtype_modifier=[SourceCapabilityModifier.VIEW],
)
@capability(
    SourceCapability.LINEAGE_FINE,
    "Enabled by default for views via `include_view_column_lineage`",
    subtype_modifier=[SourceCapabilityModifier.VIEW],
)
@capability(
    SourceCapability.PROBE,
    "Check what a recipe would ingest before running it, with `datahub recipe probe`",
)
class OceanBaseSource(MySQLSource):
    """
    This plugin extracts the following from OceanBase (MySQL mode):

    Metadata for databases and tables
    Column types, primary keys and comments associated with each table
    Partition schemes, as table properties and partition key flags on columns
    View definitions and view lineage
    Table, row, and column statistics via optional SQL profiling
    """

    config: OceanBaseConfig

    def __init__(self, config: OceanBaseConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        # Only the database being processed is held, so memory stays bounded by
        # one database's partitioned tables however many are ingested.
        self._partition_schemes_database: Optional[str] = None
        self._partition_schemes: Dict[str, _PartitionScheme] = {}

    @classmethod
    def create(
        cls, config_dict: Dict[str, Any], ctx: PipelineContext
    ) -> "OceanBaseSource":
        config = OceanBaseConfig.model_validate(config_dict)
        return cls(config, ctx)

    def get_platform(self) -> str:
        return "oceanbase"

    def add_information_for_schema(self, inspector: Inspector, schema: str) -> None:
        super().add_information_for_schema(inspector, schema)
        # The base calls this twice per schema, once while filtering and once
        # before processing it.
        if self._partition_schemes_database == schema:
            return
        self._partition_schemes_database = schema
        self._partition_schemes = self._fetch_partition_schemes(inspector, schema)

    def _fetch_partition_schemes(
        self, inspector: Inspector, schema: str
    ) -> Dict[str, _PartitionScheme]:
        schemes: Dict[str, _PartitionScheme] = {}
        try:
            with inspector.engine.connect() as conn:
                rows = list(conn.execute(text(_PARTITIONS_QUERY), {"schema": schema}))
        except SQLAlchemyError as e:
            # Partition data is optional enrichment; the tables themselves are still
            # ingested, so this is a warning and not a failure.
            self.report.warning(
                title=PARTITIONS_READ_FAILED_TITLE,
                message=PARTITIONS_READ_FAILED_MESSAGE,
                context=schema,
                exc=e,
            )
            return schemes

        # Unpacked positionally: the label case of aggregate columns differs
        # between MySQL-compatible servers.
        for row in rows:
            (
                table,
                method,
                expression,
                subpartition_method,
                subpartition_expression,
                partition_count,
                subpartition_count,
            ) = tuple(row)
            schemes[table] = _PartitionScheme(
                method=method,
                expression=expression,
                subpartition_method=subpartition_method,
                subpartition_expression=subpartition_expression,
                partition_count=int(partition_count),
                subpartition_count=int(subpartition_count),
            )
        return schemes

    def _partition_scheme(self, schema: str, table: str) -> Optional[_PartitionScheme]:
        if self._partition_schemes_database != schema:
            return None
        return self._partition_schemes.get(table)

    def get_partitions(
        self, inspector: Inspector, schema: str, table: str
    ) -> Optional[List[str]]:
        scheme = self._partition_scheme(schema, table)
        if scheme is None:
            return None
        column_names = [
            column["name"] for column in inspector.get_columns(table, schema)
        ]
        return _partition_key_columns(
            (scheme.expression, scheme.subpartition_expression), column_names
        )

    def get_table_properties(
        self, inspector: Inspector, schema: str, table: str
    ) -> Tuple[Optional[str], Dict[str, str], Optional[str]]:
        description, properties, location = super().get_table_properties(
            inspector, schema, table
        )
        scheme = self._partition_scheme(schema, table)
        if scheme is not None:
            properties = {**properties, **scheme.as_properties()}
        return description, properties, location
