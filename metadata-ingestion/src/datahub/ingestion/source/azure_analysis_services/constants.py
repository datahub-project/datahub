import re
from dataclasses import dataclass
from enum import IntEnum
from typing import Dict, Final, Pattern

# XMLA / SOAP protocol

XMLA_NAMESPACE = "urn:schemas-microsoft-com:xml-analysis"
SOAP_ENVELOPE_NAMESPACE = "http://schemas.xmlsoap.org/soap/envelope/"

SOAP_ACTION_EXECUTE = "urn:schemas-microsoft-com:xml-analysis:Execute"
SOAP_ACTION_DISCOVER = "urn:schemas-microsoft-com:xml-analysis:Discover"

# Request headers. ``x-ms-xmlaserver`` names the logical AS server the gateway
# should route to; the negotiation-flags header is required by the webapi/xmla
# gateway to accept a raw SOAP client (observed empirically — undocumented).
HEADER_SOAP_ACTION = "SOAPAction"
HEADER_CONTENT_TYPE = "Content-Type"
HEADER_AUTHORIZATION = "Authorization"
HEADER_XMLA_SERVER = "x-ms-xmlaserver"
HEADER_XMLA_NEGOTIATION_FLAGS = "x-ms-xmlacaps-negotiation-flags"
HEADER_USER_AGENT = "User-Agent"

CONTENT_TYPE_XML = "text/xml; charset=utf-8"
XMLA_NEGOTIATION_FLAGS = "1,0,0,0,0"
USER_AGENT = "DataHub-AAS-Ingestion/XmlaClient"
BEARER_PREFIX = "Bearer "
HTTPS_PREFIX = "https://"

# Property names inside the XMLA <PropertyList>.
PROPERTY_CATALOG = "Catalog"
PROPERTY_FORMAT = "Format"
PROPERTY_CONTENT = "Content"
FORMAT_TABULAR = "Tabular"

# Request-body templates
# Kept as named templates rather than inline f-strings so the SOAP/XMLA wire
# format lives in one place (and out of the transport code).

XML_ELEMENT_TEMPLATE = "<{tag}>{value}</{tag}>"
PROPERTY_LIST_TEMPLATE = (
    "<Properties><PropertyList>{properties}</PropertyList></Properties>"
)
SOAP_ENVELOPE_TEMPLATE = (
    '<soap:Envelope xmlns:soap="{namespace}">'
    "<soap:Body>{body}</soap:Body></soap:Envelope>"
)
EXECUTE_REQUEST_TEMPLATE = (
    '<Execute xmlns="{namespace}">'
    "<Command><Statement>{statement}</Statement></Command>"
    "{properties}</Execute>"
)
DISCOVER_METADATA_REQUEST_TEMPLATE = (
    '<Discover xmlns="{namespace}">'
    "<RequestType>{request_type}</RequestType>"
    "<Restrictions><RestrictionList>"
    "<{database_id_tag}>{database_id}</{database_id_tag}>"
    "<{expansion_tag}>{expansion}</{expansion_tag}>"
    "</RestrictionList></Restrictions>"
    "{properties}</Discover>"
)

# Response element / rowset key names
# Rowset elements are namespace-qualified and matched on their local name.

ELEMENT_ROOT = "root"
ELEMENT_ROW = "row"
ELEMENT_FAULT = "Fault"
ELEMENT_FAULT_STRING = "faultstring"
ELEMENT_FAULT_DESCRIPTION = "Description"
# XMLA reports an error inside a 200 response as an empty <Exception/> beside
# <Messages><Error Description="..."/></Messages>, possibly after some rows.
ELEMENT_XMLA_EXCEPTION = "Exception"
ELEMENT_XMLA_ERROR = "Error"
ELEMENT_METADATA = "METADATA"
ELEMENT_METADATA_ALT = "Metadata"

ROW_KEY_CATALOG_NAME = "CATALOG_NAME"
ROW_KEY_DATABASE_ID = "DATABASE_ID"
ROW_KEY_NAME = "Name"

# A rootless but fault-free 200 response is ambiguous (gateway HTML, redirect,
# empty <return/>); this many characters of the body are surfaced in the
# warning so operators can tell "no models" from "parse failed".
ROOTLESS_SNIPPET_LEN = 200

# Endpoints

ASAZURE_CLUSTER_RESOLVE_URL = "https://{region}.{suffix}/webapi/clusterResolve"
ASAZURE_XMLA_URL = "https://{fqdn}/webapi/xmla"
ASAZURE_DEFAULT_SCOPE = "https://{region}.{suffix}/.default"
ASAZURE_SERVER_NAME_KEY = "serverName"
ASAZURE_CLUSTER_FQDN_KEY = "clusterFQDN"
POWERBI_XMLA_URL = "https://{host}/v1.0/{tenant}/{workspace}"

# Azure AD authority host (azure.identity.AzureAuthorityHosts.AZURE_PUBLIC_CLOUD).
AUTHORITY_PUBLIC = "login.microsoftonline.com"

# Azure Analysis Services host suffix -> authority host. Only the public cloud
# is listed: other clouds cannot be tested here, and the Power BI connector
# likewise supports only commercial and GCC.
ASAZURE_CLOUDS: Dict[str, str] = {
    "asazure.windows.net": AUTHORITY_PUBLIC,
}


@dataclass(frozen=True)
class PowerBiCloud:
    scope: str
    authority: str


# Power BI XMLA host -> token scope and authority. Mirrors the environments
# the Power BI connector supports (powerbi/rest_api_wrapper/data_resolver.py):
# commercial and GCC, which signs in through the public authority.
POWERBI_CLOUDS: Dict[str, PowerBiCloud] = {
    "api.powerbi.com": PowerBiCloud(
        scope="https://analysis.windows.net/powerbi/api/.default",
        authority=AUTHORITY_PUBLIC,
    ),
    "api.powerbigov.us": PowerBiCloud(
        scope="https://analysis.usgovcloudapi.net/powerbi/api/.default",
        authority=AUTHORITY_PUBLIC,
    ),
}

SERVER_FORMAT_HINT = (
    "server must be an 'asazure://<region>.asazure.windows.net/<server>' or "
    "'powerbi://api.powerbi.com/v1.0/<myorg|tenant>/<workspace>' "
    "(api.powerbigov.us for Power BI GCC) endpoint"
)

# XMLA calls are read-only queries, so retrying them is safe. Throttling and
# gateway errors are transient; auth failures and 404s are not retried.
HTTP_RETRY_TOTAL = 3
HTTP_RETRY_BACKOFF_FACTOR = 1.0
HTTP_RETRY_STATUS_CODES = (429, 500, 502, 503, 504)

# DMV / rowset queries
# Tabular metadata DMVs, queried with SELECT * and mapped to models by column name.

DMV_MODEL = "$SYSTEM.TMSCHEMA_MODEL"
DMV_TABLES = "$SYSTEM.TMSCHEMA_TABLES"
DMV_COLUMNS = "$SYSTEM.TMSCHEMA_COLUMNS"
DMV_MEASURES = "$SYSTEM.TMSCHEMA_MEASURES"
DMV_PARTITIONS = "$SYSTEM.TMSCHEMA_PARTITIONS"
DMV_RELATIONSHIPS = "$SYSTEM.TMSCHEMA_RELATIONSHIPS"
DMV_ROLES = "$SYSTEM.TMSCHEMA_ROLES"
DMV_DATA_SOURCES = "$SYSTEM.TMSCHEMA_DATA_SOURCES"
DMV_CALC_DEPENDENCY = "$SYSTEM.DISCOVER_CALC_DEPENDENCY"
DMV_CATALOGS = "$SYSTEM.DBSCHEMA_CATALOGS"

SELECT_ALL_TEMPLATE = "SELECT * FROM {dmv}"

# DISCOVER_XML_METADATA returns the full TMSL/TMDL model definition. It is a
# restricted rowset, so it is queried via a Discover DBSCHEMA request with an
# ObjectExpansion restriction rather than as a plain DMV SELECT.
DISCOVER_XML_METADATA_REQUEST_TYPE = "DISCOVER_XML_METADATA"
OBJECT_EXPANSION_RESTRICTION = "ObjectExpansion"
OBJECT_EXPANSION_EXPAND_FULL = "ExpandFull"
DATABASE_ID_RESTRICTION = "DatabaseID"


class TomDataType(IntEnum):
    # TMSCHEMA_COLUMNS.ExplicitDataType / InferredDataType (Tabular Object Model
    # DataType enumeration). Regular and calculated columns report a concrete
    # ExplicitDataType (e.g. a DAX calculated column reports DOUBLE=8); it is the
    # calculated-table columns (TMSCHEMA_COLUMNS.Type=4) that report AUTOMATIC in
    # ExplicitDataType and carry their real type in InferredDataType, which is the
    # case resolved_data_type falls through for.
    AUTOMATIC = 1
    STRING = 2
    INT64 = 6
    DOUBLE = 8
    DATETIME = 9
    DECIMAL = 10
    BOOLEAN = 11


class ColumnType(IntEnum):
    # TMSCHEMA_COLUMNS.Type.
    DATA = 1
    CALCULATED = 2
    ROW_NUMBER = 3


# AS auto-generates an internal row-number column per table, surfaced in
# DISCOVER_CALC_DEPENDENCY as "RowNumber-<GUID>". It is never emitted as a schema
# field, so dependencies referencing it must not become lineage edges.
ROW_NUMBER_COLUMN_PREFIX = "RowNumber-"


class PartitionType(IntEnum):
    # TMSCHEMA_PARTITIONS.Type is the TOM PartitionSourceType enum. Verified
    # against a live Azure Analysis Services server: an M partition reports 4, a
    # DAX calculated-table partition reports 2. Query (1) is a legacy partition
    # whose definition is native SQL against a provider data source.
    QUERY = 1
    CALCULATED = 2
    M = 4


class RelationshipEndCardinality(IntEnum):
    # TMSCHEMA_RELATIONSHIPS.FromCardinality / ToCardinality (TOM
    # RelationshipEndCardinality).
    NONE = 0
    ONE = 1
    MANY = 2


# Native-type labels

NATIVE_TYPE_MEASURE = "measure"
NATIVE_TYPE_CALCULATED_COLUMN = "calculated_column"

# View / schema metadata

VIEW_LANGUAGE_M = "M"
VIEW_LANGUAGE_SQL = "SQL"
VIEW_LANGUAGE_DAX = "DAX"
VIEW_LANGUAGE_TMSL = "TMSL"
# Fallback field name for an unnamed query partition when multiple partitions are
# wrapped into a single M record literal for the stored view definition.
PARTITION_FIELD_NAME_PREFIX = "Partition"
# customProperties keys.
PROP_CATALOG = "catalog"
PROP_CULTURE = "culture"
PROP_IS_HIDDEN = "is_hidden"
PROP_ROLE_PREFIX = "role."
PROP_MEASURE_COUNT = "measure_count"
PROP_TABLE_COUNT = "table_count"

# Platform

# Final so the literal type is preserved: these seed the config's platform
# Literal["azure-analysis-services", "powerbi"] default.
PLATFORM_AAS: Final = "azure-analysis-services"
PLATFORM_POWERBI: Final = "powerbi"

# Precompiled regex
# ``asazure://westeurope.asazure.windows.net/myserver`` or the https form; the
# region drives the token scope and cluster-resolve call, the trailing segment
# is the logical server name. The region is a DNS label only: anything looser
# (``2130706433:80#.asazure...``) lets the bearer token go to another host.
ASAZURE_ENDPOINT_RE: Pattern[str] = re.compile(
    r"^(?:asazure|https)://(?P<region>[a-z0-9-]+)\."
    r"(?P<suffix>"
    + "|".join(re.escape(suffix) for suffix in ASAZURE_CLOUDS)
    + r")/(?P<server>[^/?#\s]+)$",
    re.IGNORECASE,
)

# ``powerbi://api.powerbi.com/v1.0/myorg/<workspace>``. A guest user names the
# home tenant (domain or id) in place of ``myorg``.
POWERBI_ENDPOINT_RE: Pattern[str] = re.compile(
    r"^powerbi://(?P<host>"
    + "|".join(re.escape(host) for host in POWERBI_CLOUDS)
    + r")/v1\.0/(?P<tenant>[a-z0-9][a-z0-9.-]*)/(?P<workspace>[^/?#]+)$",
    re.IGNORECASE,
)

# A cluster FQDN returned by clusterResolve: DNS labels only, so no port,
# userinfo or path can ride along.
HOSTNAME_RE: Pattern[str] = re.compile(r"^[a-z0-9-]+(?:\.[a-z0-9-]+)+$", re.IGNORECASE)

REDACTED = "********"

# Report titles and messages. The variable part of an entry goes in context=,
# so entries dedupe on these.

TITLE_SSL_DISABLED = "SSL verification disabled"
MESSAGE_SSL_DISABLED = (
    "verify_ssl is False; XMLA responses are not certificate-verified. "
    "Only use this against trusted endpoints."
)
TITLE_DMV_QUERY_FAILED = "DMV query failed"
MESSAGE_DMV_QUERY_FAILED = (
    "Could not read a metadata view; related metadata is skipped."
)
TITLE_MALFORMED_DMV_ROW = "Malformed DMV row"
MESSAGE_MALFORMED_DMV_ROW = "Skipped a metadata row that failed validation."
MESSAGE_REQUIRED_DMV_ROWS_MALFORMED = (
    "A required metadata view returned rows that failed validation"
)
TITLE_DATA_SOURCE_INCOMPLETE = "Data source is missing a catalog or schema"
MESSAGE_DATA_SOURCE_INCOMPLETE = (
    "A Databricks or Trino data source connection string did not include both "
    "Catalog and Schema, so a bare table name in its SQL partitions cannot be "
    "fully qualified."
)
TITLE_UNRESOLVABLE_RELATIONSHIP = "Unresolvable relationship"
MESSAGE_UNRESOLVABLE_RELATIONSHIP = (
    "A relationship referenced a table/column that was not found."
)
TITLE_MODEL_DEFINITION_UNAVAILABLE = "Model definition unavailable"
MESSAGE_MODEL_DEFINITION_UNAVAILABLE = "Could not retrieve the TMSL model definition."
TITLE_MODEL_DISCOVERY_FAILED = "Model discovery failed"
MESSAGE_MODEL_DISCOVERY_FAILED = "Could not list tabular models on the server."
TITLE_MODEL_EXTRACTION_FAILED = "Model extraction failed"
MESSAGE_MODEL_EXTRACTION_FAILED = (
    "Skipped a tabular model whose required metadata could not be read."
)
TITLE_EMPTY_MODEL = "Tabular model has no tables"
MESSAGE_EMPTY_MODEL = (
    "The model has no tables; only its containers and cube dataset are emitted."
)
TITLE_SEMANTIC_MODEL_OWNED_BY_POWERBI = "Semantic model left to the Power BI connector"
MESSAGE_SEMANTIC_MODEL_OWNED_BY_POWERBI = (
    "emit_semantic_model, including its ingest_hidden_metrics options, is ignored "
    "with platform 'powerbi': the Power BI connector owns the semantic models, "
    "metrics and table memberships of Power BI datasets, and hidden measures stay "
    "off the cube. Enable emit_semantic_model_entities on the Power BI connector "
    "instead."
)
TITLE_TABLE_MAPPING_FAILED = "Table mapping failed"
MESSAGE_TABLE_MAPPING_FAILED = "Skipped a table that could not be mapped to metadata."
TITLE_SQL_PARTITION_NO_PLATFORM = "SQL partition has no known source platform"
MESSAGE_SQL_PARTITION_NO_PLATFORM = (
    "A partition holds native SQL, but its data source's platform could not be "
    "determined from the connection string. Map a DSN with dsn_to_platform_name."
)
TITLE_SQL_PARTITION_PARSE_FAILED = "SQL partition lineage not resolved"
MESSAGE_SQL_PARTITION_PARSE_FAILED = (
    "The SQL parser found no upstream table in a native SQL partition."
)
MESSAGE_SQL_PARTITION_LINEAGE_ERROR = (
    "Lineage extraction failed for a native SQL partition."
)
