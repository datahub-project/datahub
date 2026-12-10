import copy
import html
import ipaddress
import json
import logging
import re
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Dict, List, Optional, Protocol, Tuple, Type, Union
from urllib.parse import urlsplit

from pydantic import BaseModel
from pydantic.fields import Field
from tableauserverclient import Server

import datahub.emitter.mce_builder as builder
from datahub.configuration.common import ConfigModel
from datahub.ingestion.connection_registry.namespace import (
    AUTHORITY_END,
    ORACLE_THIN_PREFIX,
    oracle_thin_authority,
    unexplained_at,
    userinfo_end,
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


def split_server_address(server: Optional[str]) -> Tuple[Optional[str], Optional[int]]:
    """The host and port of a database server as Tableau reports it: a URL, a host,
    ``host:port``, ``[ipv6]:port``, a bare IPv6 literal or an Oracle thin URL, with or
    without ``user:password@`` and trailing path, query or ``;`` properties.

    A URL's host is lowercased, as on the Metadata API path; any other host keeps its
    case, so both paths match the recipe's ``database_hostname_to_platform_instance_map``
    keys the same way. Raises ``ValueError`` for an address that cannot be read, such
    as an unclosed ``[``, an ``@`` left after the userinfo, where the part taken for
    the host could be a piece of a password, or a URL whose ``@`` comes after a ``/``,
    where urlparse and the userinfo rule name different hosts.
    """
    server = (server or "").strip()
    if not server:
        return None, None
    body = server[len("jdbc:") :] if server.lower().startswith("jdbc:") else server
    if body.lower().startswith(ORACLE_THIN_PREFIX):
        # An Oracle thin URL has no :// before its address, and an @ always
        # precedes the host, so it is read as the registry reads it.
        authority = oracle_thin_authority(body[len(ORACLE_THIN_PREFIX) :])
        if not authority:
            raise ValueError("no single host in an Oracle thin server address")
        thin_host, _, thin_port = authority.partition(":")
        return thin_host.lower(), _positive_port(thin_port)
    is_url = "://" in server
    sql_server = is_url and body.lower().startswith(_SEMICOLON_PROPERTY_SCHEMES)
    if sql_server:
        authority = _sql_server_authority(body)
    else:
        rest = server.split("://", 1)[1] if is_url else server
        # The userinfo ends at the last @ before any query or properties, as for a
        # registry key: an unencoded password often contains /.
        cut = userinfo_end(rest)
        rest = rest[cut:]
        boundary = AUTHORITY_END.search(rest)
        authority, tail = (
            (rest[: boundary.start()], rest[boundary.start() :])
            if boundary
            else (rest, "")
        )
        if unexplained_at(tail, stripped=cut > 0):
            # The messages leave the address out: it can carry credentials.
            raise ValueError("ambiguous userinfo in a server address")
    port_text: Optional[str] = None
    if authority.startswith("["):
        end = authority.find("]")
        if end == -1:
            raise ValueError("unclosed IPv6 bracket in a server address")
        host, after = authority[1:end], authority[end + 1 :]
        port_text = after[1:] if after.startswith(":") else None
    elif authority.count(":") > 1:
        # A bare IPv6 literal: its colons are not a port separator. Anything else
        # with several colons (host:port:SID) has no host this can name.
        if not _is_ipv6(authority):
            raise ValueError("several colons in a server address that is not IPv6")
        host = authority
    elif ":" in authority:
        host, port_text = authority.rsplit(":", 1)
    else:
        host = authority
    if not sql_server and "@" in body:
        # urlparse and the user-info rule must name the same host. An @ after a / is
        # part of an unencoded password (admin:pa/ss@host) or of the path
        # (host/tenant@archive); one after a ; is part of a password or of a
        # property. Nothing tells them apart, so neither reading is used. An address
        # without a scheme is read as a URL's authority; its ; properties
        # (host:port;user=me@corp.com) are left out, as nothing else reads them.
        second = (
            _urlsplit_hostname(body)
            if is_url
            else _urlsplit_hostname("//" + server.split(";", 1)[0])
        )
        if second not in (None, host.lower()):
            raise ValueError("user info and host cannot be told apart")
    if is_url:
        host = host.lower()
    return host or None, _positive_port(port_text)


# JDBC URLs whose properties follow the host after a ;, where user=me@corp.com is
# ordinary and urlparse misreads the host.
_SEMICOLON_PROPERTY_SCHEMES = ("sqlserver:", "jtds:")
# A property value may be braced to hold a ;, as in password={a;b}; a } inside the
# braces is written }}.
_PROPERTY = r";[^;={}]+=(?:\{(?:[^}]|\}\})*\}|[^;{}]*)"
_SQL_SERVER_TAIL = re.compile(rf"(?:{_PROPERTY})*;?")
_PROPERTY_PAIR = re.compile(r";([^;={}]+)=(\{(?:[^}]|\}\})*\}|[^;{}]*)")


def _sql_server_authority(body: str) -> str:
    """The server of a SQL Server JDBC URL, as Microsoft's grammar writes it:
    ``sqlserver://[serverName[\\instanceName][:portNumber]][;property=value]...``,
    and jTDS's ``jtds:sqlserver://server[:port][/database][;property=value]...``.
    Neither has user info, so an @ before the properties is malformed, and anything
    after the server must be ;key=value properties (an @ in a value, as in
    user=me@corp.com or serverSpn=MSSQLSvc/host@REALM, is ordinary). An empty server
    is read from the serverName and portNumber properties."""
    rest = body.split("://", 1)[1]
    jtds = body.lower().startswith("jtds:")
    end = re.search("[;/]" if jtds else ";", rest)
    authority, tail = (rest[: end.start()], rest[end.start() :]) if end else (rest, "")
    if re.search(r"[@?#/\s]", authority):
        # The grammar has no user info, query or fragment, and a server name holds
        # none of these.
        raise ValueError("malformed server in a SQL Server address")
    if not (_JTDS_TAIL if jtds else _SQL_SERVER_TAIL).fullmatch(tail):
        # Such as user:1234;password: the part taken for host and port can be
        # credentials.
        raise ValueError("malformed properties in a SQL Server address")
    properties = {
        key.strip().lower(): _unbrace(value)
        for key, value in _PROPERTY_PAIR.findall(tail)
    }
    if not authority:
        authority = properties.get("servername") or properties.get("server") or ""
        if not authority:
            raise ValueError("no server in a SQL Server address")
    # The driver connects to the instance and port the properties name when the server
    # leaves them out, so they are folded into the form the registry keys a named
    # instance by: host\instance:port.
    if _is_ipv6(authority):
        if properties.get("instancename") or properties.get("instance"):
            raise ValueError("named instance on an IPv6 server")
        authority = f"[{authority}]"
    match = _SQL_SERVER_NAME.fullmatch(authority)
    if not match:
        raise ValueError("malformed server in a SQL Server address")
    # Microsoft's driver names the instance instanceName, jTDS names it instance.
    instance = (
        match["instance"]
        or properties.get("instancename")
        or properties.get("instance")
    )
    port = match["port"] or properties.get("portnumber") or properties.get("port")
    if instance and match["host"].startswith("["):
        # An IPv6 server with a named instance has no key; dropping the instance would
        # name another server.
        raise ValueError("named instance on an IPv6 server")
    authority = (
        match["host"]
        + (f"\\{instance}" if instance else "")
        + (f":{port}" if port else "")
    )
    if re.search(r"[@?#/\s;{}]", authority):
        raise ValueError("malformed server in a SQL Server address")
    return authority


_SQL_SERVER_NAME = re.compile(
    r"(?P<host>\[[^\]]*\]|[^:\\\[\]]+)(?:\\(?P<instance>[^:\\]+))?(?::(?P<port>\d+))?"
)


def _unbrace(value: str) -> str:
    """A property value as the driver reads it: braces taken off, }} read as }."""
    if value.startswith("{") and value.endswith("}"):
        return value[1:-1].replace("}}", "}")
    return value


_JTDS_TAIL = re.compile(rf"(?:/[^;/?#@]*)?(?:{_PROPERTY})*;?")


def _is_ipv6(text: str) -> bool:
    try:
        ipaddress.IPv6Address(text.split("%", 1)[0])
    except ValueError:
        return False
    return True


def _positive_port(port: Optional[Union[int, str]]) -> Optional[int]:
    """A port, or None when there is none. Tableau reports a missing port as -1."""
    try:
        value = int(port) if port is not None and port != "" else None
    except ValueError:
        return None
    return value if value is not None and value > 0 else None


def _host_of(server: str) -> Optional[str]:
    """The host of a server address, or None when it cannot be read."""
    try:
        return split_server_address(server)[0]
    except ValueError:
        return None


def _urlsplit_hostname(body: str) -> Optional[str]:
    """urlsplit's host, or None when urlsplit cannot read the URL at all (an unbalanced
    "[" in a password): there is then no second reading to disagree with."""
    try:
        return urlsplit(body).hostname
    except ValueError:
        return None


class UnshownAddress(str):
    """A server address that is looked up in the registry but never logged or
    reported. ``svc_user:1234;user=x@db.example.com`` and
    ``dbhost:1433;user=me@corp.com`` have one shape: a user name and password before a
    property, or a server with a user property. No reading tells them apart, so the
    second still resolves and neither is shown."""


def _every_at_ends_the_user_info(server: str) -> bool:
    """Whether the only @ in ``server``, if any, is the one that ends its user info.
    Without an @ the text holds no user info by any grammar: a driver would connect to
    what it names."""
    server = server.strip()
    ats = server.count("@")
    if ats != 1:
        return ats == 0
    body = server[len("jdbc:") :] if server.lower().startswith("jdbc:") else server
    if body.lower().startswith(ORACLE_THIN_PREFIX):
        # The @ always precedes an Oracle thin URL's host.
        return True
    rest = server.split("://", 1)[1] if "://" in server else server
    cut = userinfo_end(rest)
    # Whitespace or = before the @ is no URL user info: a keyword string such as
    # host=db.example.com user=svc password=pa@ss puts the @ in a value.
    return cut > 0 and not re.search(r"[\s=]", rest[: cut - 1])


def database_server_address(
    server: Optional[str], port: Optional[Union[int, str]] = None
) -> Optional[str]:
    """``host:port`` for a registry lookup. ``port`` is used only when ``server``
    carries none. An IPv6 host is always bracketed: the registry key reads a bare one
    as host and port. An ``UnshownAddress`` when ``server`` has an @ that may belong
    to user info."""
    host, own_port = split_server_address(server)
    if host is None:
        return None
    if ":" in host:
        host = f"[{host}]"
    final_port = own_port if own_port is not None else _positive_port(port)
    address = host if final_port is None else f"{host}:{final_port}"
    if server and not _every_at_ends_the_user_info(server):
        return UnshownAddress(address)
    return address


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
    Metadata API may report the port in hostName or as its own field, so the server's
    host:port comes first and each address is followed by its host. Without a Tableau
    database id, the connection's own address names the server."""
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
    hostnames: List[str] = []
    for server in servers:
        host = _host_of(server)
        # A portless IPv6 key may be written bracketed, as the address itself is.
        bracketed = f"[{host}]" if host is not None and ":" in host else None
        for hostname in (server, host, bracketed):
            if hostname is not None and hostname not in hostnames:
                hostnames.append(hostname)
    return hostnames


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
) -> OverriddenInfo:
    """``database_server_hostname_map`` holds host names, the keys of the recipe's
    ``database_hostname_to_platform_instance_map``. Without ``upstream_db_id`` the
    host in ``connection_address`` is looked up there instead, then
    ``connection_hostname``, the connection's host as the hostname map would hold it.

    The registry is keyed on the server's address, port included, so it is looked up
    with ``connection_address`` when the caller has one, else the server's entry in
    ``database_server_address_map``."""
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
            shown=not isinstance(address, UnshownAddress),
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
