import dataclasses
import json
from typing import Any, Dict, List, Mapping, Optional

from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaField
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path

SPARK_DATASOURCE_PREFIX = "spark.sql.sources."
SPARK_SCHEMA_PROPERTY = f"{SPARK_DATASOURCE_PREFIX}schema"

# Spark stores char/varchar columns as "string" and keeps the declared type here
# (CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY).
_CHAR_VARCHAR_METADATA_KEY = "__CHAR_VARCHAR_TYPE_STRING"

# Spark's JSON type names that differ from the Hive ones.
_SPARK_TO_HIVE_PRIMITIVES = {
    "byte": "tinyint",
    "short": "smallint",
    "integer": "int",
    "long": "bigint",
    # A Hive timestamp has no time zone either.
    "timestamp_ntz": "timestamp",
}


@dataclasses.dataclass
class SparkField:
    nullable: bool
    comment: Optional[str]


@dataclasses.dataclass
class SparkColumn:
    name: str
    hive_type: str
    # The column and its nested struct members, by dotted path.
    fields: Dict[str, SparkField]

    def apply_to(self, schema_fields: List[SchemaField]) -> None:
        """Set the nullability and comments that a Hive type string cannot carry."""
        for schema_field in schema_fields:
            spark_field = self.fields.get(
                get_simple_field_path_from_v2_field_path(schema_field.fieldPath)
            )
            if spark_field is not None:
                schema_field.nullable = spark_field.nullable
                schema_field.description = (
                    schema_field.description or spark_field.comment
                )


def is_spark_placeholder(data_columns: List[Dict[str, Any]]) -> bool:
    """Whether the non-partition columns say nothing about the real schema.

    Spark writes a single `col array<string>` column when it cannot store a table's
    schema in Hive's format (HiveExternalCatalog.EMPTY_DATA_SCHEMA). Any other columns
    are real, and win over the schema property because Hive can change them without
    updating it.
    """
    return not data_columns or [
        (c["col_name"], c["col_type"]) for c in data_columns
    ] == [("col", "array<string>")]


def read_spark_columns(properties: Mapping[str, str]) -> List[SparkColumn]:
    """Parse the schema that Spark stored in the table properties.

    Raises an exception when the schema is missing, incomplete, malformed or empty.
    """
    schema_json = properties.get(SPARK_SCHEMA_PROPERTY)
    if schema_json is None:
        num_parts = properties.get(f"{SPARK_SCHEMA_PROPERTY}.numParts")
        if num_parts is None:
            raise ValueError(f"Table property {SPARK_SCHEMA_PROPERTY} is not set")
        schema_json = ""
        for i in range(int(num_parts)):
            part = properties.get(f"{SPARK_SCHEMA_PROPERTY}.part.{i}")
            if part is None:
                raise ValueError(f"Part {i} of {num_parts} of the schema is missing")
            schema_json += part

    columns: List[SparkColumn] = []
    for field in json.loads(schema_json)["fields"]:
        # Hive's own columns are lowercase, and column lineage parsed from view SQL only
        # matches lowercase names.
        name = field["name"].lower()
        fields: Dict[str, SparkField] = {}
        hive_type = _parse_field(field, name, fields)
        columns.append(SparkColumn(name, hive_type, fields))
    if not columns:
        # Delta Lake stores an empty schema by default, and the real one only with
        # spark.databricks.delta.catalog.update.enabled.
        raise ValueError("The stored schema has no fields")
    return columns


def _parse_field(
    field: Dict[str, Any], path: str, fields: Dict[str, SparkField]
) -> str:
    """Record a field and its nested members in `fields` and return its Hive type."""
    metadata = field.get("metadata") or {}
    comment = metadata.get("comment")
    fields[path] = SparkField(
        nullable=bool(field.get("nullable", True)),
        comment=comment if isinstance(comment, str) else None,
    )
    hive_type = _parse_type(field["type"], path, fields)
    return metadata.get(_CHAR_VARCHAR_METADATA_KEY) or hive_type


def _parse_type(spark_type: Any, path: str, fields: Dict[str, SparkField]) -> str:
    if isinstance(spark_type, str):
        return _SPARK_TO_HIVE_PRIMITIVES.get(spark_type, spark_type)

    kind = spark_type["type"]
    if kind == "struct":
        members = [
            f"{f['name']}:" + _parse_field(f, f"{path}.{f['name']}", fields)
            for f in spark_type["fields"]
        ]
        return f"struct<{','.join(members)}>"
    if kind == "array":
        return f"array<{_parse_type(spark_type['elementType'], path, fields)}>"
    if kind == "map":
        # Map keys get no schema fields, so their members are not recorded.
        key_type = _parse_type(spark_type["keyType"], path, {})
        return f"map<{key_type},{_parse_type(spark_type['valueType'], path, fields)}>"
    if kind == "udt":
        return _parse_type(spark_type["sqlType"], path, fields)
    raise ValueError(f"Unknown Spark type {kind}")
