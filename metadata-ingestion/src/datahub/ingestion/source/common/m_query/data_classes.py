from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional

from datahub.configuration.env_vars import get_trace_powerbi_mquery_parser
from datahub.ingestion.source.common.m_query.config import DataPlatformPair
from datahub.sql_parsing.sqlglot_lineage import ColumnLineageInfo

TRACE_POWERBI_MQUERY_PARSER: bool = get_trace_powerbi_mquery_parser()


@dataclass(frozen=True)
class ColumnRename:
    source_name: str
    renamed_name: str


@dataclass
class ColumnRenameStep:
    renames: List[ColumnRename] = field(default_factory=list)


@dataclass
class IdentifierAccessor:
    """
    statement
        public_order_date = Source{[Schema="public",Item="order_date"]}[Data]
    will be converted to IdentifierAccessor instance
    where:

        "Source" is identifier

        "[Schema="public",Item="order_date"]" is "items" in ItemSelector. Data of items varies as per DataSource

        "public_order_date" is in "next" of ItemSelector. The "next" will be None if this identifier is leaf i.e., table

    """

    identifier: str
    items: Dict[str, Any]
    next: Optional["IdentifierAccessor"]


@dataclass
class DataAccessFunctionDetail:
    # arg_list (an InvokeExpression subtree) and node_map (the full NodeIdMap)
    # are both large parse-tree structures. They are kept out of repr because
    # this object is logged at debug level and embedded in warning contexts on
    # nearly every table; rendering the whole tree produced multi-GB logs and
    # heavy transient/retained memory. See repr=False below.
    arg_list: dict = field(repr=False)  # InvokeExpression node dict from NodeIdMap
    data_access_function_name: (
        str  # matches FunctionName.value (e.g. "Snowflake.Databases")
    )
    identifier_accessor: Optional[IdentifierAccessor]
    node_map: Dict[int, dict] = field(repr=False)  # full NodeIdMap for ast_utils
    parameters: Dict[str, str] = field(default_factory=dict)
    column_rename_steps: List[ColumnRenameStep] = field(default_factory=list)


@dataclass
class ReferencedTable:
    warehouse: str
    catalog: Optional[str]
    database: str
    schema: str
    table: str


@dataclass
class DataPlatformTable:
    data_platform_pair: DataPlatformPair
    urn: str
    # Set when the mapper swapped an mssql edge for the OneLake table behind
    # a Fabric SQL analytics endpoint; such an edge is kept even when
    # dataset_type_mapping was narrowed, like DirectLake lineage, so a
    # narrowed mapping never turns an existing edge into none.
    from_fabric_endpoint: bool = False


@dataclass(frozen=True)
class DataflowReference:
    """A ``PowerPlatform.Dataflows`` / ``PowerBI.Dataflows`` navigation to one
    entity of a dataflow. The mapper turns it into an edge only when that
    dataflow was ingested in the same run, since the entity's URN cannot be
    verified from the reference alone."""

    workspace_id: Optional[str]
    dataflow_id: str
    entity: str


@dataclass(frozen=True)
class FabricSqlEndpointReference:
    """A ``Sql.Database`` navigation whose server is a Fabric SQL analytics
    endpoint host. ``database`` is what the query named: the endpoint id (as
    DirectLake's shared expression does) or the item's display name (as Power
    BI Desktop writes it). Only the mapper, which knows the workspace's
    Fabric items, can turn it into the OneLake table it reads; until then the
    lineage carries the table under the generic MSSQL platform at
    ``mssql_urn``."""

    server: str
    database: str
    schema_name: Optional[str]
    table_name: str
    mssql_urn: str


@dataclass
class Lineage:
    upstreams: List[DataPlatformTable]
    column_lineage: List[ColumnLineageInfo]
    # Table navigation copies Power BI field names onto both sides of an edge, so
    # renames are applied afterwards by mapping the upstream side back. Native SQL
    # lineage applies renames to the query's output names inside parse_custom_sql.
    downstream_names_are_powerbi_fields: bool = True
    dataflow_references: List[DataflowReference] = field(default_factory=list)
    fabric_endpoint_references: List[FabricSqlEndpointReference] = field(
        default_factory=list
    )

    @staticmethod
    def empty() -> "Lineage":
        return Lineage(upstreams=[], column_lineage=[])


class FunctionName(Enum):
    NATIVE_QUERY = "Value.NativeQuery"
    POSTGRESQL_DATA_ACCESS = "PostgreSQL.Database"
    ORACLE_DATA_ACCESS = "Oracle.Database"
    SNOWFLAKE_DATA_ACCESS = "Snowflake.Databases"
    MSSQL_DATA_ACCESS = "Sql.Database"
    MSSQL_MULTI_DATABASE_DATA_ACCESS = "Sql.Databases"
    DATABRICK_DATA_ACCESS = "Databricks.Catalogs"
    GOOGLE_BIGQUERY_DATA_ACCESS = "GoogleBigQuery.Database"
    AMAZON_ATHENA_DATA_ACCESS = "AmazonAthena.Databases"
    AMAZON_REDSHIFT_DATA_ACCESS = "AmazonRedshift.Database"
    DATABRICK_MULTI_CLOUD_DATA_ACCESS = "DatabricksMultiCloud.Catalogs"
    MYSQL_DATA_ACCESS = "MySQL.Database"
    ODBC_DATA_ACCESS = "Odbc.DataSource"
    ODBC_QUERY = "Odbc.Query"
    STARBURST_AAD_DATA_ACCESS = "StarburstAad.Contents"
    STARBURST_PRESTO_DATA_ACCESS = "StarburstPresto.Contents"
    POWERPLATFORM_DATAFLOWS = "PowerPlatform.Dataflows"
    POWERBI_DATAFLOWS = "PowerBI.Dataflows"
