import copy
import html
import json
import logging
import re
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Dict, List, Optional, Protocol, Tuple, Type, Union

from pydantic import BaseModel
from pydantic.fields import Field
from tableauserverclient import Server

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import ConfigModel
from datahub.ingestion.connection_registry.address_grammar import (
    ORACLE_THIN_PREFIX,
    UnreadableAddress,
    colon_port,
    is_ipv6,
    read_authority,
    server_address,
)
from datahub.ingestion.connection_registry.resolver import (
    UNRESOLVED,
    PlatformInstanceResolver,
    Resolution,
)
from datahub.ingestion.source.tableau import tableau_constant as c
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    DatasetLineageType,
    FineGrainedLineage,
    FineGrainedLineageDownstreamType,
    FineGrainedLineageUpstreamType,
    Upstream,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    ArrayTypeClass,
    BooleanTypeClass,
    DateTypeClass,
    NullTypeClass,
    NumberTypeClass,
    SchemaField,
    SchemaFieldDataType,
    StringTypeClass,
    TimeTypeClass,
)
from datahub.metadata.schema_classes import (
    BytesTypeClass,
    GlobalTagsClass,
    TagAssociationClass,
    UpstreamClass,
)
from datahub.sql_parsing.sqlglot_lineage import ColumnLineageInfo, SqlParsingResult
from datahub.utilities.ordered_set import OrderedSet
from datahub.utilities.str_enum import StrEnum

logger = logging.getLogger(__name__)


class DatasourceType(StrEnum):
    """Enum for Tableau datasource types used in Virtual Connection processing."""

    EMBEDDED = "embedded"
    PUBLISHED = "published"


class LineageResult(BaseModel):
    """Result of lineage processing with upstream tables and fine-grained lineage."""

    upstream_tables: List[Upstream]
    fine_grained_lineages: List[FineGrainedLineage]

    class Config:
        arbitrary_types_allowed = True


class TableauLineageOverrides(ConfigModel):
    platform_override_map: Optional[Dict[str, str]] = Field(
        default=None,
        description="A holder for platform -> platform mappings to generate correct dataset urns",
    )
    database_override_map: Optional[Dict[str, str]] = Field(
        default=None,
        description="A holder for database -> database mappings to generate correct dataset urns",
    )


class MetadataQueryException(Exception):
    pass


workbook_graphql_query = """
    {
      id
      name
      luid
      uri
      projectName
      owner {
        username
        email
      }
      description
      uri
      createdAt
      updatedAt
      tags {
          name
      }
      sheets {
        id
      }
      dashboards {
        id
      }
      embeddedDatasources {
        id
      }
    }
"""

sheet_graphql_query = """
{
    id
    name
    path
    luid
    createdAt
    updatedAt
    tags {
        name
    }
    containedInDashboards {
        name
        path
    }
    workbook {
        id
        name
        projectName
        luid
        owner {
          username
          email
        }
    }
    datasourceFields {
        __typename
        id
        name
        description
        __INHERITED_DESCRIPTION__
        datasource {
        id
        name
        }
        ... on ColumnField {
        dataCategory
        role
        dataType
        aggregation
        }
        ... on CalculatedField {
        role
        dataType
        aggregation
        formula
        }
        ... on GroupField {
        role
        dataType
        }
        ... on DatasourceField {
        remoteField {
            __typename
            id
            name
            description
            folderName
            ... on ColumnField {
            dataCategory
            role
            dataType
            aggregation
            }
            ... on CalculatedField {
            role
            dataType
            aggregation
            formula
            }
            ... on GroupField {
            role
            dataType
            }
        }
        }
    }
}
"""

dashboard_graphql_query = """
{
    id
    name
    path
    luid
    createdAt
    updatedAt
    sheets {
        id
        name
    }
    tags {
        name
    }
    workbook {
        id
        name
        projectName
        luid
        owner {
          username
          email
        }
    }
}
"""

embedded_datasource_graphql_query = """
{
    __typename
    id
    name
    hasExtracts
    extractLastRefreshTime
    extractLastIncrementalUpdateTime
    extractLastUpdateTime
    downstreamSheets {
        name
        id
    }
    upstreamTables {
        id
        name
        database {
            name
            id
        }
        schema
        fullName
        connectionType
        description
        columnsConnection {
            totalCount
        }
    }
    fields {
        __typename
        id
        name
        description
        __INHERITED_DESCRIPTION__
        isHidden
        folderName
        upstreamColumns {
            name
            table {
                __typename
                id
                name
                ... on VirtualConnectionTable {
                    virtualConnection {
                        id
                        name
                        luid
                        projectName
                    }
                }
            }
        }
        ... on ColumnField {
            dataCategory
            role
            dataType
            defaultFormat
            aggregation
        }
        ... on CalculatedField {
            role
            dataType
            defaultFormat
            aggregation
            formula
        }
        ... on GroupField {
            role
            dataType
        }
    }
    upstreamDatasources {
        id
        name
    }
    workbook {
        id
        name
        projectName
        luid
        owner {
          username
          email
        }
    }
}
"""

custom_sql_graphql_query = """
{
      id
      name
      query
      columns {
        id
        name
        remoteType
        description
        referencedByFields {
          datasource {
            __typename
            id
            name
            upstreamTables {
              id
              name
              database {
                name
                id
              }
              schema
              fullName
              connectionType
            }
            ... on PublishedDatasource {
              projectName
              luid
            }
            ... on EmbeddedDatasource {
              workbook {
                id
                name
                projectName
                luid
              }
            }
          }
        }
      }
      tables {
        id
        name
        database {
          name
          id
        }
        schema
        fullName
        connectionType
        description
        columnsConnection {
            totalCount
        }
      }
      connectionType
      database{
        name
        id
        connectionType
      }
}
"""


datasource_upstream_fields_graphql_query = """
{
    id
    upstreamFields {
        name
        datasource {
            id
        }
    }
    upstreamColumns {
        name
        table {
            __typename
            id
        }
    }
}
"""

published_datasource_graphql_query = """
{
    __typename
    id
    name
    luid
    hasExtracts
    extractLastRefreshTime
    extractLastIncrementalUpdateTime
    extractLastUpdateTime
    upstreamTables {
      id
      name
      database {
        name
        id
      }
      schema
      fullName
      connectionType
      description
      columnsConnection {
            totalCount
        }
    }
    fields {
        __typename
        id
        name
        description
        __INHERITED_DESCRIPTION__
        isHidden
        folderName
        upstreamColumns {
            name
            table {
                __typename
                id
                name
                ... on VirtualConnectionTable {
                    virtualConnection {
                        id
                        name
                        luid
                        projectName
                    }
                }
            }
        }
        ... on ColumnField {
            dataCategory
            role
            dataType
            defaultFormat
            aggregation
            }
        ... on CalculatedField {
            role
            dataType
            defaultFormat
            aggregation
            formula
            }
        ... on GroupField {
            role
            dataType
            }
    }
    owner {
      username
      email
    }
    description
    uri
    projectName
    tags {
        name
    }
}
"""

database_tables_graphql_query = """
{
    id
    name
    fullName
    schema
    isEmbedded
    database {
        name
        id
        connectionType
    }
    columns {
        id
        name
        remoteType
        description
    }
}
"""

database_servers_graphql_query = """
{
    name
    id
    connectionType
    extendedConnectionType
    hostName
    port
}
"""

virtual_connection_graphql_query = """
{
    id
    name
    luid
    projectName
    description
    tables {
        id
        name
        columns {
            id
            name
            remoteType
            description
        }
    }
}
"""

# https://referencesource.microsoft.com/#system.data/System/Data/OleDb/OLEDB_Enum.cs,364
FIELD_TYPE_MAPPING: Dict[str, Type] = {
    "INTEGER": NumberTypeClass,
    "REAL": NumberTypeClass,
    "STRING": StringTypeClass,
    "DATETIME": TimeTypeClass,
    "DATE": DateTypeClass,
    "TUPLE": ArrayTypeClass,
    "SPATIAL": NullTypeClass,
    "BOOLEAN": BooleanTypeClass,
    "TABLE": ArrayTypeClass,
    "UNKNOWN": NullTypeClass,
    "EMPTY": NullTypeClass,
    "NULL": NullTypeClass,
    "I2": NumberTypeClass,
    "I4": NumberTypeClass,
    "R4": NumberTypeClass,
    "R8": NumberTypeClass,
    "CY": NumberTypeClass,
    "BSTR": StringTypeClass,
    "IDISPATCH": NullTypeClass,
    "ERROR": NullTypeClass,
    "BOOL": BooleanTypeClass,
    "VARIANT": NullTypeClass,
    "IUNKNOWN": NullTypeClass,
    "DECIMAL": NumberTypeClass,
    "UI1": NumberTypeClass,
    "ARRAY": ArrayTypeClass,
    "BYREF": StringTypeClass,
    "I1": NumberTypeClass,
    "UI2": NumberTypeClass,
    "UI4": NumberTypeClass,
    "I8": NumberTypeClass,
    "UI8": NumberTypeClass,
    "GUID": StringTypeClass,
    "VECTOR": ArrayTypeClass,
    "FILETIME": TimeTypeClass,
    "RESERVED": NullTypeClass,
    "BYTES": BytesTypeClass,
    "STR": StringTypeClass,
    "WSTR": StringTypeClass,
    "NUMERIC": NumberTypeClass,
    "UDT": StringTypeClass,
    "DBDATE": DateTypeClass,
    "DBTIME": TimeTypeClass,
    "DBTIMESTAMP": TimeTypeClass,
    "HCHAPTER": NullTypeClass,
    "PROPVARIANT": NullTypeClass,
    "VARNUMERIC": NumberTypeClass,
    "WDC_INT": NumberTypeClass,
    "WDC_FLOAT": NumberTypeClass,
    "WDC_STRING": StringTypeClass,
    "WDC_DATETIME": TimeTypeClass,
    "WDC_BOOL": BooleanTypeClass,
    "WDC_DATE": DateTypeClass,
    "WDC_GEOMETRY": NullTypeClass,
}


def get_tags_from_params(params: Optional[List[str]] = None) -> GlobalTagsClass:
    params = params or []
    tags = [
        TagAssociationClass(tag=builder.make_tag_urn(tag.upper()))
        for tag in params
        if tag
    ]
    return GlobalTagsClass(tags=tags)


# Placeholder in the field selections of the datasource and sheet queries.
# descriptionInherited needs Tableau Server 2021.2+, so it is only requested
# when ingest_inherited_field_descriptions is enabled.
INHERITED_DESCRIPTION_PLACEHOLDER = "__INHERITED_DESCRIPTION__"


def with_inherited_field_descriptions(query: str, enabled: bool) -> str:
    return query.replace(
        INHERITED_DESCRIPTION_PLACEHOLDER,
        "descriptionInherited { value }" if enabled else "",
    )


def get_field_description(field: dict) -> str:
    """The field's own description, else the one Tableau inherits from upstream."""
    if field.get("description"):
        return field["description"]
    for inherited in field.get("descriptionInherited") or []:
        if inherited and inherited.get("value"):
            return inherited["value"]
    return ""


def tableau_field_to_schema_field(field, ingest_tags):
    # The check here makes sure that even if 'dataType' key exists in the 'field' dictionary but has value None,
    # it will be set as "UNKNOWN" (nativeDataType field can not be None in the SchemaField).
    # Hence, field.get("dataType", "UNKNOWN") is not enough
    nativeDataType = field.get("dataType")
    if nativeDataType is None:
        nativeDataType = "UNKNOWN"
    TypeClass = FIELD_TYPE_MAPPING.get(nativeDataType, NullTypeClass)

    schema_field = SchemaField(
        fieldPath=field["name"],
        type=SchemaFieldDataType(type=TypeClass()),
        description=make_description_from_params(
            get_field_description(field), field.get("formula")
        ),
        nativeDataType=nativeDataType,
        globalTags=(
            get_tags_from_params(
                [
                    field.get("role", ""),
                    field.get("__typename", ""),
                    field.get("aggregation", ""),
                ]
            )
            if ingest_tags
            else None
        ),
    )

    return schema_field


@lru_cache(128)
def get_platform(connection_type: str) -> str:
    # connection_type taken from
    # https://help.tableau.com/current/api/rest_api/en-us/REST/rest_api_concepts_connectiontype.htm
    #  datahub platform mapping is found here
    # https://github.com/datahub-project/datahub/blob/master/metadata-service/configuration/src/main/resources/bootstrap_mcps/data-platforms.yaml

    if connection_type in ("textscan", "textclean", "excel-direct", "excel", "csv"):
        platform = "external"
    elif connection_type in (
        "hadoophive",
        "hive",
        "hortonworkshadoophive",
        "maprhadoophive",
        "awshadoophive",
    ):
        platform = "hive"
    elif connection_type in ("mysql_odbc", "mysql"):
        platform = "mysql"
    elif connection_type in ("webdata-direct:oracle-eloqua", "oracle"):
        platform = "oracle"
    elif connection_type in ("tbio", "teradata"):
        platform = "teradata"
    elif connection_type in ("sqlserver",):
        platform = "mssql"
    elif connection_type in ("athena",):
        platform = "athena"
    elif connection_type in ("googlebigquery",):
        platform = "bigquery"
    elif connection_type.endswith("_jdbc"):
        # e.g. convert trino_jdbc -> trino
        platform = connection_type[: -len("_jdbc")]
    else:
        platform = connection_type
    return platform


# Platforms where Tableau's `database` names the same container as the schema, so the
# dataset identifier is `schema.table`.
_TWO_TIER_DB_STRIP_PLATFORMS = ("athena", "hive", "mysql", "teradata")

# Two-tier (database.table) platforms; everything else is three-tier. Decides how many
# trailing segments a dataset identifier keeps when trimming over-qualified names.
#
# Superset by construction: stripping yields a 2-part name from GraphQL, so SQL-parsed
# names must trim to 2 as well or the two lineage paths disagree on the same table.
# clickhouse is trimmed without being stripped (as it has been since #11230) — trimming
# alone gets it to 2 parts, and keeping the database means a schemaless upstream still
# resolves to `db.table` rather than a bare table name.
_TWO_TIER_PLATFORMS = (*_TWO_TIER_DB_STRIP_PLATFORMS, "clickhouse")


def _dataset_name_max_parts(platform: str) -> int:
    return 2 if platform in _TWO_TIER_PLATFORMS else 3


@lru_cache(128)
def get_fully_qualified_table_name(
    platform: str,
    upstream_db: str,
    schema: str,
    table_name: str,
) -> str:
    if platform == "athena":
        upstream_db = ""
    database_name = f"{upstream_db}." if upstream_db else ""
    final_name = table_name.replace("[", "").replace("]", "")

    schema_name = f"{schema}." if schema else ""

    fully_qualified_table_name = f"{database_name}{schema_name}{final_name}"

    # do some final adjustments on the fully qualified table name to help them line up with source systems:
    # lowercase it
    fully_qualified_table_name = fully_qualified_table_name.lower()
    # strip double quotes, escaped double quotes and backticks
    fully_qualified_table_name = (
        fully_qualified_table_name.replace('\\"', "")
        .replace('"', "")
        .replace("\\", "")
        .replace("`", "")
    )

    # Trim over-qualified names to the platform's tier depth: two-tier systems keep the
    # final 2 tokens, others the final 3.
    fully_qualified_table_name = ".".join(
        fully_qualified_table_name.split(".")[-_dataset_name_max_parts(platform) :]
    )

    return fully_qualified_table_name


@dataclass
class TableauUpstreamReference:
    database: Optional[str]
    database_id: Optional[str]
    schema: Optional[str]
    table: str

    connection_type: str

    @classmethod
    def create(
        cls, d: Dict, default_schema_map: Optional[Dict[str, str]] = None
    ) -> "TableauUpstreamReference":
        if d is None:
            raise ValueError("TableauUpstreamReference.create: d is None")

        # Values directly from `table` object from Tableau
        database_dict = (
            d.get(c.DATABASE) or {}
        )  # this sometimes is None, so we need the `or {}`
        database = t_database = database_dict.get(c.NAME)
        database_id = database_dict.get(c.ID)
        schema = t_schema = d.get(c.SCHEMA)
        table = t_table = d.get(c.NAME) or ""
        t_full_name = d.get(c.FULL_NAME)
        t_connection_type = d[c.CONNECTION_TYPE]  # required to generate urn
        t_id = d[c.ID]

        parsed_full_name = cls.parse_full_name(t_full_name)
        if parsed_full_name and len(parsed_full_name) == 3:
            database, schema, table = parsed_full_name
        elif parsed_full_name and len(parsed_full_name) == 2:
            schema, table = parsed_full_name
        else:
            logger.debug(
                f"Upstream urn generation ({t_id}):"
                f"  Did not parse full name {t_full_name}: unexpected number of values",
            )

        if not schema and default_schema_map and database in default_schema_map:
            schema = default_schema_map[database]

        if database != t_database:
            logger.debug(
                f"Upstream urn generation ({t_id}):"
                f" replacing database {t_database} with {database} from full name {t_full_name}"
            )
        if schema != t_schema:
            logger.debug(
                f"Upstream urn generation ({t_id}):"
                f" replacing schema {t_schema} with {schema} from full name {t_full_name}"
            )
        if table != t_table:
            logger.debug(
                f"Upstream urn generation ({t_id}):"
                f" replacing table {t_table} with {table} from full name {t_full_name}"
            )

        # TODO: See if we can remove this -- made for redshift
        if (
            schema
            and t_table
            and t_full_name
            and t_table == t_full_name
            and schema in t_table
        ):
            logger.debug(
                f"Omitting schema for upstream table {t_id}, schema included in table name"
            )
            schema = ""

        return cls(
            database=database,
            database_id=database_id,
            schema=schema,
            table=table,
            connection_type=t_connection_type,
        )

    @staticmethod
    def parse_full_name(full_name: Optional[str]) -> Optional[List[str]]:
        # fullName is observed to be in formats:
        #  [database].[schema].[table]
        #  [schema].[table]
        #  [table]
        #  table
        #  schema

        # TODO: Validate the startswith check. Currently required for our integration tests
        if full_name is None:
            return None

        return full_name.replace("[", "").replace("]", "").split(".")

    def make_dataset_urn(
        self,
        env: str,
        platform_instance_map: Optional[Dict[str, str]],
        lineage_overrides: Optional[TableauLineageOverrides] = None,
        database_hostname_to_platform_instance_map: Optional[Dict[str, str]] = None,
        database_server_hostname_map: Optional[Dict[str, str]] = None,
        database_id_to_platform_instance_map: Optional[Dict[str, str]] = None,
        platform_instance_resolver: Optional[PlatformInstanceResolver] = None,
        env_is_default: bool = False,
        database_server_address_map: Optional[Dict[str, str]] = None,
    ) -> str:
        info = get_overridden_info(
            connection_type=self.connection_type,
            upstream_db=self.database,
            upstream_db_id=self.database_id,
            lineage_overrides=lineage_overrides,
            platform_instance_map=platform_instance_map,
            database_hostname_to_platform_instance_map=database_hostname_to_platform_instance_map,
            database_server_hostname_map=database_server_hostname_map,
            database_id_to_platform_instance_map=database_id_to_platform_instance_map,
            platform_instance_resolver=platform_instance_resolver,
            database_server_address_map=database_server_address_map,
        )

        # Name the table in the overridden platform's shape, not the source's, so it
        # matches what the target platform's own ingestion emits.
        table_name = get_fully_qualified_table_name(
            info.platform,
            info.upstream_db or "",
            self.schema,
            self.table,
        )

        return builder.make_dataset_urn_with_platform_instance(
            info.platform,
            table_name,
            info.platform_instance,
            info.claim.env_or(env, env_is_default),
        )


def split_server_address(
    server: Optional[str], as_written: bool = False
) -> Tuple[Optional[str], Optional[int]]:
    """The host and port of a database server as Tableau reports it: a URL, a JDBC
    URL, a host, ``host:port``, ``[ipv6]:port`` or a bare IPv6 literal, with or without
    user info and trailing path, query or ``;`` properties. The server is read by the
    registry's own reader, so a lookup builds the key the producer claimed.

    A URL's or Oracle thin URL's host is lowercased, as on the Metadata API path; any
    other host keeps its case, so both paths match the recipe's
    ``database_hostname_to_platform_instance_map`` keys the same way. Raises
    ``ValueError`` (``UnreadableAddress``) for an address that cannot be read."""
    servers = _split_server_list(server, as_written)
    if len(servers) > 1:
        # A host list names a cluster, not one server this can split into host and port.
        raise UnreadableAddress("a host list in a server address")
    return servers[0] if servers else (None, None)


def _split_server_list(
    server: Optional[str], as_written: bool = False
) -> List[Tuple[Optional[str], Optional[int]]]:
    """The host and port of each server an address names: one, or several for a host
    list such as a PostgreSQL JDBC failover URL. Empty for an empty address.
    ``as_written`` keeps the case of a URL's host."""
    server = (server or "").strip()
    if not server:
        return []
    # Tableau reports a SQL Server on a port other than the default as host,port. The
    # platform is not known here, but no other server is named by a number alone.
    authority = colon_port(read_authority(server))
    body = server[len("jdbc:") :] if server.lower().startswith("jdbc:") else server
    lowercase = not as_written and (
        "://" in server or body.lower().startswith(ORACLE_THIN_PREFIX)
    )
    return [_split_authority(part, lowercase) for part in authority.split(",")]


def _split_authority(
    authority: str, lowercase: bool
) -> Tuple[Optional[str], Optional[int]]:
    """One server's host and port from its authority."""
    port_text: Optional[str] = None
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            raise UnreadableAddress("unclosed IPv6 bracket in a server address")
        host, after = authority[1:end], authority[end + 1 :]
        port_text = after[1:] if after.startswith(":") else None
    elif authority.count(":") > 1:
        # A bare IPv6 literal: its colons are not a port separator. Anything else
        # with several colons (host:port:SID) has no host this can name.
        if not is_ipv6(authority):
            raise UnreadableAddress("several colons in an address that is not IPv6")
        host = authority
    elif ":" in authority:
        host, port_text = authority.rsplit(":", 1)
    else:
        host = authority
    if port_text and not re.fullmatch("-?[0-9]+", port_text):
        # Not a port (svc_user:hunter2): the part before it need not be a host either.
        raise UnreadableAddress("a port that is not a number in a server address")
    if lowercase:
        host = host.lower()
    return host or None, _positive_port(port_text)


def _positive_port(port: Optional[Union[int, str]]) -> Optional[int]:
    """A port, or None when there is none. Tableau reports a missing port as -1."""
    try:
        value = int(port) if port is not None and port != "" else None
    except ValueError:
        return None
    return value if value is not None and value > 0 else None


def _readable_host_and_port(
    server: str, as_written: bool
) -> Tuple[Optional[str], Optional[int]]:
    """``split_server_address``, with no host for an address that cannot be read."""
    try:
        return split_server_address(server, as_written)
    except ValueError:
        return None, None


def database_server_address(
    server: Optional[str], port: Optional[Union[int, str]] = None
) -> Optional[str]:
    """``host:port`` for a registry lookup, or ``host:port,host:port`` for a host
    list. ``port`` is used only for a host that carries none. An IPv6 host is always
    bracketed: the registry key reads a bare one as host and port. Never log or report
    it: some addresses cannot be told from credentials
    (``svc_user:1234;user=x@db.example.com`` has the shape of a server with a user
    property)."""
    # A host list stays a list: the registry resolves it through the servers in it,
    # as it does a Kafka bootstrap list.
    addresses = [
        server_address(host, own_port if own_port is not None else port)
        if host
        else None
        for host, own_port in _split_server_list(server)
    ]
    if len(addresses) <= 1:
        return addresses[0] if addresses else None
    readable = [address for address in addresses if address is not None]
    if len(readable) < len(addresses):
        raise UnreadableAddress("a host list with an empty entry")
    return ",".join(readable)


@dataclass(frozen=True)
class OverriddenInfo:
    """Where an upstream table lives once the recipe's overrides and the platform
    instance registry are applied."""

    upstream_db: Optional[str]
    platform_instance: Optional[str]
    platform: str
    # The platform before platform_override_map.
    original_platform: str
    # The registry claim the instance came from; UNRESOLVED when the recipe's own
    # config decided it. Take the env through ``claim.env_or``.
    claim: Resolution = UNRESOLVED


class OverriddenInfoFn(Protocol):
    # A Protocol rather than a Callable alias so callers can (and must) pass the
    # trailing run of same-typed Optional[Dict[str, str]] maps by keyword.
    def __call__(
        self,
        connection_type: str,
        upstream_db: Optional[str],
        upstream_db_id: Optional[str],
        platform_instance_map: Optional[Dict[str, str]],
        lineage_overrides: Optional[TableauLineageOverrides] = None,
        database_hostname_to_platform_instance_map: Optional[Dict[str, str]] = None,
        database_server_hostname_map: Optional[Dict[str, str]] = None,
        database_id_to_platform_instance_map: Optional[Dict[str, str]] = None,
        platform_instance_resolver: Optional[PlatformInstanceResolver] = None,
        database_server_address_map: Optional[Dict[str, str]] = None,
        connection_address: Optional[str] = None,
        connection_hostname: Optional[str] = None,
        connection_label: Optional[str] = None,
    ) -> OverriddenInfo: ...


def _recipe_hostname_keys(
    upstream_db_id: Optional[str],
    connection_address: Optional[str],
    database_server_address_map: Optional[Dict[str, str]],
    database_server_hostname_map: Optional[Dict[str, str]],
    connection_hostname: Optional[str] = None,
) -> List[str]:
    """The keys a recipe's ``database_hostname_to_platform_instance_map`` may use for
    the server, most specific first. A key may be host:port or the bare host, and the
    Metadata API may report the port in hostName or as its own field. Every spelling of
    host:port comes before any bare host: the port tells servers apart, the case of a
    host does not. Without a Tableau database id, the connection's own address names the
    server.

    A SQL Server named instance reads as ``host\\instance``, the registry's key for it.
    Its physical host comes last, for the recipe only: recipes written before the
    registry key the server by host name alone."""
    servers: List[str] = []
    if upstream_db_id is not None:
        for server_map in (database_server_address_map, database_server_hostname_map):
            server = server_map.get(upstream_db_id) if server_map is not None else None
            if server is not None:
                servers.append(server)
    else:
        # The connection's own address, then its host name as the hostname map would
        # hold it for table lineage; the address is None when it cannot be read.
        servers.extend(
            server
            for server in (connection_address, connection_hostname)
            if server is not None
        )
    # The registry needs one spelling of a host, but a recipe key only has to match what
    # its author sees in Tableau, so a JDBC host is tried lowercased and as written.
    readings = [
        (server, *_readable_host_and_port(server, as_written))
        for server in servers
        for as_written in (False, True)
    ]
    # Tableau may report the port in its own field, which only the address carries.
    reported_port = next((port for _, _, port in readings if port is not None), None)
    with_port: List[str] = []
    bare: List[str] = []
    physical_hosts: List[str] = []
    for server, host, own_port in readings:
        if host is None:
            with_port.append(server)
            continue
        # A portless IPv6 key may be written bracketed, as the address itself is.
        hosts = [host, f"[{host}]"] if ":" in host else [host]
        if server not in hosts:
            with_port.append(server)
        port = own_port if own_port is not None else reported_port
        address = server_address(host, port) if port is not None else None
        if address is not None:
            with_port.append(address)
        bare.extend(hosts)
        if "\\" in host:
            physical_hosts.append(host.split("\\", 1)[0])
    return list(dict.fromkeys(with_port + bare + physical_hosts))


def get_overridden_info(
    connection_type: str,
    upstream_db: Optional[str],
    upstream_db_id: Optional[str],
    platform_instance_map: Optional[Dict[str, str]],
    lineage_overrides: Optional[TableauLineageOverrides] = None,
    database_hostname_to_platform_instance_map: Optional[Dict[str, str]] = None,
    database_server_hostname_map: Optional[Dict[str, str]] = None,
    database_id_to_platform_instance_map: Optional[Dict[str, str]] = None,
    platform_instance_resolver: Optional[PlatformInstanceResolver] = None,
    database_server_address_map: Optional[Dict[str, str]] = None,
    connection_address: Optional[str] = None,
    connection_hostname: Optional[str] = None,
    connection_label: Optional[str] = None,
) -> OverriddenInfo:
    """``database_server_hostname_map`` holds host names, the keys of the recipe's
    ``database_hostname_to_platform_instance_map``. Without ``upstream_db_id`` the
    host in ``connection_address`` is looked up there instead, then
    ``connection_hostname``, the connection's host as the hostname map would hold it.

    The registry is keyed on the server's address, port included, so it is looked up
    with ``connection_address`` when the caller has one, else the server's entry in
    ``database_server_address_map``.

    ``connection_label`` names the connection in the registry report, which never
    shows its address; by default it is the Tableau database id."""
    claim = UNRESOLVED
    original_platform = platform = get_platform(connection_type)
    if (
        lineage_overrides is not None
        and lineage_overrides.platform_override_map is not None
        and original_platform in lineage_overrides.platform_override_map
    ):
        platform = lineage_overrides.platform_override_map[original_platform]

    if (
        lineage_overrides is not None
        and lineage_overrides.database_override_map is not None
        and upstream_db is not None
        and upstream_db in lineage_overrides.database_override_map
    ):
        upstream_db = lineage_overrides.database_override_map[upstream_db]

    platform_instance = (
        platform_instance_map.get(original_platform) if platform_instance_map else None
    )
    hostnames = _recipe_hostname_keys(
        upstream_db_id,
        connection_address,
        database_server_address_map,
        database_server_hostname_map,
        connection_hostname,
    )
    if database_hostname_to_platform_instance_map is not None:
        for hostname in hostnames:
            if hostname in database_hostname_to_platform_instance_map:
                platform_instance = database_hostname_to_platform_instance_map[hostname]
                break

    # Applied after hostname so it wins: one id is one connection, whereas a hostname
    # can be shared (e.g. Athena workgroups behind a regional endpoint).
    if (
        database_id_to_platform_instance_map is not None
        and upstream_db_id is not None
        and upstream_db_id in database_id_to_platform_instance_map
    ):
        platform_instance = database_id_to_platform_instance_map[upstream_db_id]

    # Last rung: the instance the upstream platform's own connector claimed for this
    # server. It only fills a gap; an instance configured above wins unless the recipe
    # sets registry_overrides_config.
    address = connection_address
    if address is None and upstream_db_id is not None:
        # A caller without the address map still resolves, at the default port. A
        # server missing from the map has an address that could not be read, so its
        # host name, which can then be a piece of the user info, is not looked up.
        servers = (
            database_server_hostname_map
            if database_server_address_map is None
            else database_server_address_map
        )
        if servers is not None:
            address = servers.get(upstream_db_id)
    if platform_instance_resolver is not None and address is not None:
        resolution = platform_instance_resolver.resolve(
            platform=platform,
            connection=address,
            configured_instance=platform_instance,
            label=connection_label
            or (
                f"Tableau database {upstream_db_id}"
                if upstream_db_id is not None
                else f"a {platform} connection"
            ),
        )
        if resolution.resolved:
            platform_instance = resolution.instance
            if resolution.from_registry:
                claim = resolution

    # Either side being two-tier leaves nothing for the database segment: a two-tier
    # target has no slot for one, and a two-tier source has no catalog to fill one.
    if (
        platform in _TWO_TIER_DB_STRIP_PLATFORMS
        or original_platform in _TWO_TIER_DB_STRIP_PLATFORMS
    ):
        upstream_db = None

    return OverriddenInfo(
        upstream_db=upstream_db,
        platform_instance=platform_instance,
        platform=platform,
        original_platform=original_platform,
        claim=claim,
    )


def make_description_from_params(description, formula):
    """
    Generate column description
    """
    final_description = ""
    if description:
        final_description += f"{description}\n\n"
    if formula:
        final_description += f"formula: {formula}"
    return final_description


_DATASET_URN_NAME_RE = re.compile(
    r"^urn:li:dataset:\(urn:li:dataPlatform:[^,]+,(?P<name>.+),[^,)]+\)$"
)

_DATASET_URN_RE = re.compile(
    r"^urn:li:dataset:\(urn:li:dataPlatform:(?P<platform>[^,]+),(?P<name>.+),(?P<env>[^,)]+)\)$"
)


def _normalize_parsed_upstream_urn(
    dataset_urn: str, platform_instance: Optional[str]
) -> str:
    """Trim extra leading name segments that SQL parsing keeps but a DataHub dataset
    URN does not.

    The SQL parser preserves every component of an over-qualified reference -- most
    importantly a SQL Server four-part name ``[linked_server].db.schema.table`` -- but a
    DataHub dataset is identified by ``database.schema.table`` (or ``database.table`` for
    two-tier platforms). This mirrors ``get_fully_qualified_table_name``'s last-2/last-3
    truncation, which the GraphQL ``fullName`` path already applies; here we apply it to
    the parsed-SQL path (custom SQL and Initial SQL) so the two agree.

    Instance-aware: ``platform_instance`` is prepended to the URN name, so it is peeled
    off before counting/trimming the table-name segments and restored afterwards --
    otherwise the instance itself would be trimmed away.
    """
    match = _DATASET_URN_RE.match(dataset_urn)
    if not match:
        return dataset_urn
    platform = match.group("platform")
    name = match.group("name")
    env = match.group("env")

    prefix = ""
    core = name
    if platform_instance:
        # The instance segment is lower-cased in the URN name and may itself contain
        # dots, so match it as a case-insensitive string prefix rather than by token.
        instance_prefix = f"{platform_instance.lower()}."
        if name.lower().startswith(instance_prefix):
            prefix = name[: len(instance_prefix)]
            core = name[len(instance_prefix) :]

    tokens = core.split(".")
    max_parts = _dataset_name_max_parts(platform)
    if len(tokens) <= max_parts:
        return dataset_urn
    core = ".".join(tokens[-max_parts:])
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{prefix}{core},{env})"


def _is_temp_table_upstream(dataset_urn: str) -> bool:
    """Whether a parsed upstream URN refers to a SQL Server #/## temp table.

    Per-statement SQL parsing (used for both custom SQL and Initial SQL) treats a
    ``SELECT ... INTO #tmp`` / ``FROM #tmp`` reference as a regular table, yielding a
    URN for a session-local pseudo-table that is not a real dataset. Identify it by a
    ``#``-prefixed table-name component and drop it, mirroring how SQLServerSource /
    SqlQueriesSource filter temp tables. (Custom SQL is a single SELECT and never
    produces temp tables, so this is a no-op there.)
    """
    match = _DATASET_URN_NAME_RE.match(dataset_urn)
    if not match:
        return False
    return match.group("name").split(".")[-1].startswith("#")


def make_upstream_class(
    parsed_result: Optional[SqlParsingResult],
    platform_instance: Optional[str] = None,
) -> List[UpstreamClass]:
    upstream_tables: List[UpstreamClass] = []

    if parsed_result is None:
        return upstream_tables

    for dataset_urn in parsed_result.in_tables:
        # Drop over-qualified leading segments (e.g. a SQL Server linked-server prefix)
        # so the upstream URN matches DataHub's database.schema.table convention, the
        # same as the GraphQL fullName path.
        dataset_urn = _normalize_parsed_upstream_urn(dataset_urn, platform_instance)
        if _is_temp_table_upstream(dataset_urn):
            continue
        upstream_tables.append(
            UpstreamClass(type=DatasetLineageType.TRANSFORMED, dataset=dataset_urn)
        )
    return upstream_tables


def make_fine_grained_lineage_class(
    parsed_result: Optional[SqlParsingResult],
    dataset_urn: str,
    out_columns: List[Dict[Any, Any]],
) -> List[FineGrainedLineage]:
    # 1) fine grained lineage links are case sensitive
    # 2) parsed out columns are always lower cased
    # 3) corresponding Custom SQL output columns can be in any case lower/upper/mix
    #
    # we need a map between 2 and 3 that will be used during building column level linage links (see below)
    #
    # The Metadata API can return columns with an explicit null name, so filter them out
    # rather than relying on a .get() default.
    out_columns_map = {
        col[c.NAME].lower(): col[c.NAME] for col in out_columns if col.get(c.NAME)
    }

    fine_grained_lineages: List[FineGrainedLineage] = []

    if parsed_result is None:
        return fine_grained_lineages

    cll: List[ColumnLineageInfo] = (
        parsed_result.column_lineage if parsed_result.column_lineage is not None else []
    )

    for cll_info in cll:
        downstream = (
            [
                builder.make_schema_field_urn(
                    dataset_urn,
                    out_columns_map.get(
                        cll_info.downstream.column.lower(),
                        cll_info.downstream.column,
                    ),
                )
            ]
            if cll_info.downstream is not None and cll_info.downstream.column
            else []
        )
        upstreams = cll_info.upstream_schema_field_urns()

        fine_grained_lineages.append(
            FineGrainedLineage(
                downstreamType=FineGrainedLineageDownstreamType.FIELD,
                downstreams=downstream,
                upstreamType=FineGrainedLineageUpstreamType.FIELD_SET,
                upstreams=upstreams,
            )
        )

    return fine_grained_lineages


def get_unique_custom_sql(custom_sql_list: List[dict]) -> List[dict]:
    unique_custom_sql = []
    for custom_sql in custom_sql_list:
        unique_csql = {
            "id": custom_sql.get("id"),
            "name": custom_sql.get("name"),
            # We assume that this is unsupported custom sql if "actual tables that this query references"
            # are missing from api result.
            "isUnsupportedCustomSql": not custom_sql.get("tables"),
            "query": custom_sql.get("query"),
            "connectionType": custom_sql.get("connectionType"),
            "columns": custom_sql.get("columns"),
            "tables": custom_sql.get("tables"),
            "database": custom_sql.get("database"),
        }
        datasource_for_csql = []
        for column in custom_sql.get("columns", []):
            for field in column.get("referencedByFields", []):
                datasource = field.get("datasource")
                if datasource not in datasource_for_csql and datasource is not None:
                    datasource_for_csql.append(datasource)

        unique_csql["datasources"] = datasource_for_csql
        unique_custom_sql.append(unique_csql)
    return unique_custom_sql


def clean_query(query: str) -> str:
    """
    Clean special chars in query
    """
    query = query.replace("<<", "<").replace(">>", ">").replace("\n\n", "\n")
    query = html.unescape(query)
    return query


def make_filter(filter_dict: dict) -> str:
    filter = ""
    for key, value in filter_dict.items():
        if filter:
            filter += ", "
        filter += f"{key}: {json.dumps(value)}"
    return filter


def query_metadata_cursor_based_pagination(
    server: Server,
    main_query: str,
    connection_name: str,
    first: int,
    after: Optional[str],
    qry_filter: str = "",
) -> dict:
    query = f"""
        query GetItems(
          $first: Int,
          $after: String
        ) {{
            {connection_name} (  first: $first, after: $after, filter:{{ {qry_filter} }})
            {{
                nodes {main_query}
                pageInfo {{
                    hasNextPage
                    endCursor
                }}
            }}
    }}"""  # {{ is to escape { character of f-string

    result = server.metadata.query(
        query=query,
        variables={
            "first": first,
            "after": after,
        },
    )

    return result


def get_filter_pages(query_filter: dict, page_size: int) -> List[dict]:
    filter_pages = [query_filter]
    # If this is primary id filter, so we can use divide this query list into
    # multiple requests each with smaller filter list (of order page_size).
    # It is observed in the past that if a list of primary ids grows beyond
    # a few ten thousand, then tableau server responds with empty response
    # causing below error:
    # tableauserverclient.server.endpoint.exceptions.NonXMLResponseError: b''

    # in practice, we only do pagination if len(query_filter.keys()) == 1
    if len(query_filter.keys()) != 1:
        return filter_pages

    current_key = (list(query_filter.keys()))[0]

    if (
        current_key in [c.ID_WITH_IN, c.PROJECT_NAME_WITH_IN]
        and query_filter.get(current_key)
        and isinstance(query_filter[current_key], list)
    ):
        ids = query_filter[current_key]
        filter_pages = [
            {
                current_key: ids[
                    start : (
                        start + page_size if start + page_size < len(ids) else len(ids)
                    )
                ]
            }
            for start in range(0, len(ids), page_size)
        ]

    return filter_pages


def optimize_query_filter(query_filter: dict) -> dict:
    """
    Duplicates in the filter cause duplicates in the result,
    leading to entities/aspects being emitted multiple times unnecessarily
    """
    optimized_query = copy.deepcopy(query_filter)

    if query_filter.get(c.ID_WITH_IN):
        optimized_query[c.ID_WITH_IN] = list(OrderedSet(query_filter[c.ID_WITH_IN]))
    if query_filter.get(c.PROJECT_NAME_WITH_IN):
        optimized_query[c.PROJECT_NAME_WITH_IN] = list(
            OrderedSet(query_filter[c.PROJECT_NAME_WITH_IN])
        )
    return optimized_query


# Translation table for removing special characters (created once, reused)
# Characters to remove: [ ] " ` ' \" \
_CLEAN_TABLE_NAME_TRANSLATION = str.maketrans("", "", '[]"`\'\\"\\')


def clean_table_name(name: str) -> str:
    """Clean table name by removing brackets, quotes, and other special characters"""
    if not name:
        return name

    # Use translate() for efficient character removal in a single pass
    return name.translate(_CLEAN_TABLE_NAME_TRANSLATION).strip()


def is_table_name_field(field_name: str, field_type: str = "") -> bool:
    """
    Determine if a field is actually a table name reference rather than a column field.

    Common patterns:
    - "TABLE_NAME (SCHEMA.TABLE_NAME)"
    - Field name matches table name exactly
    - Field has no proper column mapping

    Args:
        field_name: The field name to check
        field_type: The field type (optional)

    Returns:
        True if this appears to be a table name field, False otherwise
    """
    if not field_name:
        return False

    # Pattern for "TABLE_NAME (SCHEMA.TABLE_NAME)" format
    # Allow alphanumeric characters, underscores, and numbers in table/schema names
    table_pattern = (
        r"^([A-Z0-9_]+)\s*\([A-Z0-9_]+\.[A-Z0-9_]+\)(\s*\([^)]+\))*(\s*\(\d+\))?$"
    )

    if re.match(table_pattern, field_name):
        return True

    # Additional checks for other table-like patterns
    # If field name is all uppercase and contains schema-like patterns
    if field_name.isupper() and ("." in field_name or "_" in field_name):
        # Check if it looks like a fully qualified table name
        parts = field_name.split(".")
        if len(parts) >= 2 and all(part.replace("_", "").isalnum() for part in parts):
            return True

    return False
