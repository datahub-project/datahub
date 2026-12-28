from typing import Dict, Tuple, Type

from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    BooleanTypeClass,
    BytesTypeClass,
    CalendarIntervalClass,
    DateTypeClass,
    EnumTypeClass,
    MapTypeClass,
    NumberTypeClass,
    OwnershipTypeClass,
    RecordTypeClass,
    StringTypeClass,
    TimeTypeClass,
)

# ODCS team `role` value -> DataHub OwnershipType. Anything not listed here
# falls back to TECHNICAL_OWNER.
OWNER_ROLE_MAP: Dict[str, str] = {
    "owner": OwnershipTypeClass.TECHNICAL_OWNER,
    "dataOwner": OwnershipTypeClass.TECHNICAL_OWNER,
    "data_owner": OwnershipTypeClass.TECHNICAL_OWNER,
    "technical_owner": OwnershipTypeClass.TECHNICAL_OWNER,
    "technicalOwner": OwnershipTypeClass.TECHNICAL_OWNER,
    "business_owner": OwnershipTypeClass.BUSINESS_OWNER,
    "businessOwner": OwnershipTypeClass.BUSINESS_OWNER,
    "steward": OwnershipTypeClass.DATA_STEWARD,
    "data_steward": OwnershipTypeClass.DATA_STEWARD,
    "dataSteward": OwnershipTypeClass.DATA_STEWARD,
}

# ODCS library metric vocabulary, spec-exact. v3.1 names the library key
# `metric` (with `rule` as a deprecated alias); v3.0.x used `rule`. These are
# the only library rules either spec version defines — anything else falls
# through to a CustomAssertion so intent is preserved, never guessed.
METRIC_NULL_VALUES = "nullValues"  # v3.1, property-level
METRIC_MISSING_VALUES = "missingValues"  # v3.1, property-level
METRIC_INVALID_VALUES = "invalidValues"  # v3.1, property-level
METRIC_DUPLICATE_VALUES = "duplicateValues"  # v3.1, property- or schema-level
METRIC_ROW_COUNT = "rowCount"  # v3.0 + v3.1, schema-level
METRIC_DUPLICATE_COUNT = "duplicateCount"  # v3.0 name for duplicateValues
METRIC_VALID_VALUES = "validValues"  # v3.0 name for invalidValues

# Actor recorded on aspects this source authors (deprecation, link stamps).
ODCS_ACTOR = "urn:li:corpuser:datahub"

# ODCS v3.2 vocabulary.
SERVER_TYPE_ICEBERG = "iceberg"
PLATFORM_GLUE = "glue"
SEMANTIC_TYPE_MEASURE = "measure"  # RFC 0034: an aggregate, not a column
SYNONYM_STATUS_DEPRECATED = "deprecated"  # RFC 0041: a former name

# ODCS contract `status` values with their own handling; `proposed` and
# `draft` map to a pending contract.
CONTRACT_STATUS_PROPOSED = "proposed"
CONTRACT_STATUS_DRAFT = "draft"
CONTRACT_STATUS_ACTIVE = "active"
CONTRACT_STATUS_DEPRECATED = "deprecated"
CONTRACT_STATUS_RETIRED = "retired"
# A deprecated contract is still in force until it is retired.
CONTRACT_STATUSES_IN_FORCE = frozenset(
    (CONTRACT_STATUS_ACTIVE, CONTRACT_STATUS_DEPRECATED)
)

# DataHub's built-in lifecycle stages that ODCS contract statuses map to. An
# `active` contract, or one with any other status, has no stage.
LIFECYCLE_STAGE_DRAFT = "urn:li:lifecycleStageType:DRAFT"
LIFECYCLE_STAGE_IN_REVIEW = "urn:li:lifecycleStageType:IN_REVIEW"
LIFECYCLE_STAGE_DEPRECATED = "urn:li:lifecycleStageType:DEPRECATED"
LIFECYCLE_STAGE_ARCHIVED = "urn:li:lifecycleStageType:ARCHIVED"
CONTRACT_LIFECYCLE_STAGES = {
    CONTRACT_STATUS_PROPOSED: LIFECYCLE_STAGE_IN_REVIEW,
    CONTRACT_STATUS_DRAFT: LIFECYCLE_STAGE_DRAFT,
    CONTRACT_STATUS_DEPRECATED: LIFECYCLE_STAGE_DEPRECATED,
    CONTRACT_STATUS_RETIRED: LIFECYCLE_STAGE_ARCHIVED,
}
# RFC 0050 variable reference: `${VAR}` / `${VAR:-default}`.
VARIABLE_MARKER = "${"

# SLA (`slaProperties[]`) vocabulary. `latency` is the one SLA property with a
# native DataHub counterpart: a freshness assertion.
SLA_PROPERTY_LATENCY = "latency"
SLA_PROPERTY_RETENTION = "retention"
# ODCS SLA units -> DataHub calendar interval. Bare `m` (minute or month?) is
# deliberately absent: an ambiguous unit yields no assertion.
_DAY_UNITS = ("d", "day", "days")
_WEEK_UNITS = ("w", "wk", "week", "weeks")
_MONTH_UNITS = ("mo", "month", "months")
_YEAR_UNITS = ("y", "yr", "yrs", "year", "years")

SLA_UNIT_TO_CALENDAR_INTERVAL: Dict[str, str] = {
    **dict.fromkeys(("min", "mins", "minute", "minutes"), CalendarIntervalClass.MINUTE),
    **dict.fromkeys(("h", "hr", "hrs", "hour", "hours"), CalendarIntervalClass.HOUR),
    **dict.fromkeys(_DAY_UNITS, CalendarIntervalClass.DAY),
    **dict.fromkeys(_WEEK_UNITS, CalendarIntervalClass.WEEK),
    **dict.fromkeys(_MONTH_UNITS, CalendarIntervalClass.MONTH),
    **dict.fromkeys(_YEAR_UNITS, CalendarIntervalClass.YEAR),
}

# Retention SLA units -> days. A month is a twelfth of a year, so 12 months
# is 365 days and 13 months 395. Units shorter than a day are not mapped.
RETENTION_UNIT_DAYS: Dict[str, float] = {
    **dict.fromkeys(_DAY_UNITS, 1),
    **dict.fromkeys(_WEEK_UNITS, 7),
    **dict.fromkeys(_MONTH_UNITS, 365 / 12),
    **dict.fromkeys(_YEAR_UNITS, 365),
}

# A property's business definition names a glossary term; its classification
# names the term `classification:<value>` (see odcs_mapper.business_term_urn).
AUTHDEF_TYPE_BUSINESS_DEFINITION = "businessDefinition"
CLASSIFICATION_TERM_PREFIX = "classification:"

UNIT_ROWS = "rows"
UNIT_PERCENT = "percent"

RULE_TYPE_LIBRARY = "library"
RULE_TYPE_TEXT = "text"
RULE_TYPE_SQL = "sql"
RULE_TYPE_CUSTOM = "custom"

# ODCS provenance customProperty keys. Hoisted so a typo produces a reference
# error rather than a silently divergent property key no test would catch.
PROP_ID = "odcs.id"
PROP_SCHEMA_NAME = "odcs.schemaName"
PROP_QUALITY_RULE_COUNT = "odcs.qualityRuleCount"
PROP_VERSION = "odcs.version"
PROP_API_VERSION = "odcs.apiVersion"
PROP_STATUS = "odcs.status"
PROP_PHYSICAL_NAME = "odcs.physicalName"
PROP_SOURCE_FILE = "odcs.sourceFile"
PROP_DOMAIN = "odcs.domain"
PROP_DATA_PRODUCT = "odcs.dataProduct"
PROP_TENANT = "odcs.tenant"
PROP_SCOPE = "odcs.scope"
PROP_ASSERTION = "odcs.assertion"
PROP_RULE = "odcs.rule"
PROP_RULE_ID = "odcs.rule.id"
PROP_RULE_NAME = "odcs.rule.name"
PROP_RULE_METRIC = "odcs.rule.metric"
PROP_RULE_UNIT = "odcs.rule.unit"
PROP_RULE_ARGUMENTS = "odcs.rule.arguments"
PROP_RULE_DIMENSION = "odcs.rule.dimension"
PROP_RULE_SEVERITY = "odcs.rule.severity"
PROP_RULE_BUSINESS_IMPACT = "odcs.rule.businessImpact"
PROP_RULE_TYPE = "odcs.rule.type"
PROP_SLA_ELEMENT = "odcs.sla.element"
PROP_SLA_DRIVER = "odcs.sla.driver"

# Rule/assertion scope: where in the contract the item originates.
SCOPE_SCHEMA = "schema"
SCOPE_PROPERTY = "property"

# Marker value written to PROP_ASSERTION for schema-compliance assertions.
ASSERTION_SCHEMA_COMPLIANCE = "schema-compliance"
# Marker value written to PROP_ASSERTION for SLA latency (freshness) assertions.
ASSERTION_SLA_LATENCY = "sla-latency"

# ODCS `logicalType` (and a few common `physicalType` spellings) -> the DataHub
# SchemaFieldDataType union member. ODCS logical/physical types are free-form
# strings, so this is a best-effort mapping; unmapped types fall back to
# NullType and are surfaced via SchemaBuildResult.unmapped_types rather than
# silently swallowed (a silent NullType hides real type information).
LOGICAL_TYPE_MAP: Dict[str, Type] = {
    "string": StringTypeClass,
    "text": StringTypeClass,
    "varchar": StringTypeClass,
    "char": StringTypeClass,
    "uuid": StringTypeClass,
    "integer": NumberTypeClass,
    "int": NumberTypeClass,
    "bigint": NumberTypeClass,
    "smallint": NumberTypeClass,
    "long": NumberTypeClass,
    "number": NumberTypeClass,
    "numeric": NumberTypeClass,
    "decimal": NumberTypeClass,
    "double": NumberTypeClass,
    "float": NumberTypeClass,
    "boolean": BooleanTypeClass,
    "bool": BooleanTypeClass,
    "date": DateTypeClass,
    "timestamp": TimeTypeClass,
    "timestamp_tz": TimeTypeClass,
    "timestamp_ntz": TimeTypeClass,
    "datetime": TimeTypeClass,
    "time": TimeTypeClass,
    "object": RecordTypeClass,
    "record": RecordTypeClass,
    "struct": RecordTypeClass,
    "json": RecordTypeClass,
    "variant": RecordTypeClass,
    "array": ArrayTypeClass,
    "list": ArrayTypeClass,
    # v3.2 (RFC 0042): embeddings. Dimensions/elementType stay in
    # logicalTypeOptions, which is not mapped.
    "vector": ArrayTypeClass,
    "map": MapTypeClass,
    "bytes": BytesTypeClass,
    "binary": BytesTypeClass,
    "enum": EnumTypeClass,
}

# DataHub platform id -> the contract server fields (in order) that compose a
# fully-qualified physical name. `schema_` is the pydantic-safe name of the
# ODCS `schema` server field. Platforms absent here (e.g. oracle, whose ODCS
# server entry carries only host/port/serviceName) cannot be composed — a
# dotted physicalName or an explicit override is needed.
PLATFORM_NAME_PARTS: Dict[str, Tuple[str, ...]] = {
    "postgres": ("database", "schema_"),
    # AlloyDB contracts declare a `postgres` server; a server override moves
    # them onto the alloydb platform, which names tables the same way.
    "alloydb": ("database", "schema_"),
    "redshift": ("database", "schema_"),
    "mssql": ("database", "schema_"),
    "snowflake": ("database", "schema_"),
    "trino": ("catalog", "schema_"),
    "databricks": ("catalog", "schema_"),
    "bigquery": ("project", "dataset"),
    "mysql": ("database",),
    "glue": ("database",),
    "iceberg": ("namespace",),
}
