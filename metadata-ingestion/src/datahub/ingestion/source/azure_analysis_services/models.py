from typing import Dict, List, Optional, Set, Union

from pydantic import BaseModel, ConfigDict, Field

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.metadata.schema_classes import (
    BooleanTypeClass,
    DateTypeClass,
    NullTypeClass,
    NumberTypeClass,
    StringTypeClass,
)

DataHubFieldType = Union[
    BooleanTypeClass, DateTypeClass, NullTypeClass, NumberTypeClass, StringTypeClass
]

_UNKNOWN_TYPE_NAME = "Unknown"


def tom_data_type_to_datahub(data_type: Optional[int]) -> DataHubFieldType:
    # Maps a Tabular Object Model DataType enumeration value to the DataHub
    # schema-field type. Unknown/blank types fall back to NullType so the field
    # still emits rather than being dropped.
    if data_type == constants.TomDataType.STRING:
        return StringTypeClass()
    if data_type in (
        constants.TomDataType.INT64,
        constants.TomDataType.DOUBLE,
        constants.TomDataType.DECIMAL,
    ):
        return NumberTypeClass()
    if data_type == constants.TomDataType.BOOLEAN:
        return BooleanTypeClass()
    if data_type == constants.TomDataType.DATETIME:
        return DateTypeClass()
    return NullTypeClass()


TOM_DATA_TYPE_NAMES: Dict[int, str] = {
    constants.TomDataType.STRING: "String",
    constants.TomDataType.INT64: "Int64",
    constants.TomDataType.DOUBLE: "Double",
    constants.TomDataType.DECIMAL: "Decimal",
    constants.TomDataType.BOOLEAN: "Boolean",
    constants.TomDataType.DATETIME: "DateTime",
}


def _strip_leading_sql_comments(query: str) -> str:
    text = query.lstrip()
    while text.startswith("--") or text.startswith("/*"):
        if text.startswith("--"):
            newline = text.find("\n")
            text = "" if newline < 0 else text[newline + 1 :]
        else:
            end = text.find("*/")
            text = "" if end < 0 else text[end + 2 :]
        text = text.lstrip()
    return text


def is_bare_sql(query: str) -> bool:
    # Partition QueryDefinition is either an M expression (``let ...``) or the
    # SQL text of a query partition. A leading ``--`` comment is still SQL.
    head = _strip_leading_sql_comments(query).lower()
    if head.startswith(("let ", "let\n", "let\r")):
        return False
    return head.startswith(("select", "with ", "with\n", "with\r"))


class AasRow(BaseModel):
    # DMV rowsets return columns by their TMSCHEMA property name. populate_by_name
    # lets us address them by alias; extra='ignore' tolerates engine-version
    # columns we do not model.
    model_config = ConfigDict(populate_by_name=True, extra="ignore")


class AasModelRow(AasRow):
    name: str = Field(alias="Name")
    description: Optional[str] = Field(default=None, alias="Description")
    culture: Optional[str] = Field(default=None, alias="Culture")


class AasTableRow(AasRow):
    id: int = Field(alias="ID")
    name: str = Field(alias="Name")
    description: Optional[str] = Field(default=None, alias="Description")
    is_hidden: bool = Field(default=False, alias="IsHidden")


class AasColumnRow(AasRow):
    id: int = Field(alias="ID")
    table_id: int = Field(alias="TableID")
    explicit_name: Optional[str] = Field(default=None, alias="ExplicitName")
    inferred_name: Optional[str] = Field(default=None, alias="InferredName")
    explicit_data_type: Optional[int] = Field(default=None, alias="ExplicitDataType")
    inferred_data_type: Optional[int] = Field(default=None, alias="InferredDataType")
    column_type: Optional[int] = Field(default=None, alias="Type")
    source_column: Optional[str] = Field(default=None, alias="SourceColumn")
    expression: Optional[str] = Field(default=None, alias="Expression")
    description: Optional[str] = Field(default=None, alias="Description")
    is_hidden: bool = Field(default=False, alias="IsHidden")
    display_folder: Optional[str] = Field(default=None, alias="DisplayFolder")

    @property
    def resolved_name(self) -> Optional[str]:
        return self.explicit_name or self.inferred_name

    @property
    def resolved_data_type(self) -> Optional[int]:
        # ExplicitDataType is authoritative for regular and calculated columns,
        # but calculated-table columns report Automatic (1) there and carry the
        # real type in InferredDataType, so fall through to inferred in that case.
        if (
            self.explicit_data_type is not None
            and self.explicit_data_type != constants.TomDataType.AUTOMATIC
        ):
            return self.explicit_data_type
        return self.inferred_data_type


class AasMeasureRow(AasRow):
    table_id: int = Field(alias="TableID")
    name: str = Field(alias="Name")
    expression: Optional[str] = Field(default=None, alias="Expression")
    description: Optional[str] = Field(default=None, alias="Description")
    format_string: Optional[str] = Field(default=None, alias="FormatString")
    display_folder: Optional[str] = Field(default=None, alias="DisplayFolder")
    is_hidden: bool = Field(default=False, alias="IsHidden")


class AasPartitionRow(AasRow):
    table_id: int = Field(alias="TableID")
    name: Optional[str] = Field(default=None, alias="Name")
    query_definition: Optional[str] = Field(default=None, alias="QueryDefinition")
    partition_type: Optional[int] = Field(default=None, alias="Type")
    data_source_id: Optional[int] = Field(default=None, alias="DataSourceID")


class AasRelationshipRow(AasRow):
    id: int = Field(alias="ID")
    is_active: bool = Field(default=True, alias="IsActive")
    from_table_id: int = Field(alias="FromTableID")
    from_column_id: int = Field(alias="FromColumnID")
    from_cardinality: Optional[int] = Field(default=None, alias="FromCardinality")
    to_table_id: int = Field(alias="ToTableID")
    to_column_id: int = Field(alias="ToColumnID")
    to_cardinality: Optional[int] = Field(default=None, alias="ToCardinality")


class AasRoleRow(AasRow):
    name: str = Field(alias="Name")
    description: Optional[str] = Field(default=None, alias="Description")
    model_permission: Optional[int] = Field(default=None, alias="ModelPermission")


class AasDataSourceRow(AasRow):
    id: int = Field(alias="ID")
    name: str = Field(alias="Name")
    connection_string: Optional[str] = Field(default=None, alias="ConnectionString")


class AasCalcDependencyRow(AasRow):
    # DISCOVER_CALC_DEPENDENCY exposes intra-model dependencies: which measure /
    # calculated column / calculated table references which other object.
    object_type: Optional[str] = Field(default=None, alias="OBJECT_TYPE")
    table: Optional[str] = Field(default=None, alias="TABLE")
    object_name: Optional[str] = Field(default=None, alias="OBJECT")
    referenced_object_type: Optional[str] = Field(
        default=None, alias="REFERENCED_OBJECT_TYPE"
    )
    referenced_table: Optional[str] = Field(default=None, alias="REFERENCED_TABLE")
    referenced_object: Optional[str] = Field(default=None, alias="REFERENCED_OBJECT")


# Resolved domain models
# Assembled from the raw rows with foreign keys resolved. The column/table
# shapes intentionally satisfy the shared M-Query engine protocols
# (MQueryColumn / MQueryTable) so lineage can be driven without an adapter.


class AasColumn(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    # None when the engine reported no data type; surfaces as the "Unknown"
    # native type rather than being coerced to a real TOM code.
    data_type: Optional[int] = None
    datahub_data_type: DataHubFieldType
    is_calculated: bool = False
    expression: Optional[str] = None
    description: Optional[str] = None
    is_hidden: bool = False
    display_folder: Optional[str] = None
    # The column's name in the partition query output (TMSCHEMA_COLUMNS
    # SourceColumn); only kept for data columns.
    source_column: Optional[str] = None

    # Aliases required by the shared M-Query engine's MQueryColumn protocol.
    @property
    def dataType(self) -> str:
        if self.data_type is None:
            return _UNKNOWN_TYPE_NAME
        return TOM_DATA_TYPE_NAMES.get(self.data_type, _UNKNOWN_TYPE_NAME)

    @property
    def datahubDataType(self) -> DataHubFieldType:
        return self.datahub_data_type


class AasMeasure(BaseModel):
    name: str
    expression: Optional[str] = None
    description: Optional[str] = None
    format_string: Optional[str] = None
    display_folder: Optional[str] = None
    is_hidden: bool = False


class AasDataSource(BaseModel):
    id: int
    name: str
    # What the provider connection string points at. The string itself is not
    # retained; it can contain a secret.
    platform: Optional[str] = None
    server: Optional[str] = None
    database: Optional[str] = None
    schema_name: Optional[str] = None


class AasPartition(BaseModel):
    name: Optional[str] = None
    query_definition: Optional[str] = None
    partition_type: Optional[int] = None
    data_source_id: Optional[int] = None
    # The partition's provider data source, attached for native SQL partitions.
    data_source: Optional[AasDataSource] = None

    @property
    def is_sql(self) -> bool:
        # A legacy Query partition holds native SQL rather than M. Some engines
        # leave the type blank, so the text is checked as a fallback.
        if self.partition_type == constants.PartitionType.QUERY:
            return True
        if self.partition_type is not None or not self.query_definition:
            return False
        return is_bare_sql(self.query_definition)


class AasTable(BaseModel):
    name: str
    description: Optional[str] = None
    is_hidden: bool = False
    is_calculated: bool = False
    columns: List[AasColumn] = Field(default_factory=list)
    measures: List[AasMeasure] = Field(default_factory=list)
    partitions: List[AasPartition] = Field(default_factory=list)

    # ``full_name`` and ``expression`` satisfy the MQueryTable protocol.
    @property
    def full_name(self) -> str:
        return self.name

    @property
    def expression(self) -> Optional[str]:
        # The M/Power Query expression the shared engine parses for lineage.
        # A table's first query partition carries it; calculated tables have
        # a DAX expression instead, which the engine correctly ignores.
        for partition in self.partitions:
            if partition.query_definition:
                return partition.query_definition
        return None


class AasRelationship(BaseModel):
    from_table: str
    from_column: str
    to_table: str
    to_column: str
    is_active: bool = True
    # Tabular relationships default to many-to-one when the DMV omits these.
    from_cardinality: int = constants.RelationshipEndCardinality.MANY
    to_cardinality: int = constants.RelationshipEndCardinality.ONE


class AasRole(BaseModel):
    name: str
    description: Optional[str] = None
    model_permission: Optional[int] = None


class AasCalcDependency(BaseModel):
    # A resolved intra-model dependency edge: one object (measure / calculated
    # column / calculated table) referencing another. Assembled from the raw
    # DISCOVER_CALC_DEPENDENCY row once the object/reference pair is complete.
    object_type: str
    table: str
    object_name: str
    referenced_object_type: str
    referenced_table: str
    referenced_object: str


class AasTabularModel(BaseModel):
    catalog: str
    name: str
    description: Optional[str] = None
    culture: Optional[str] = None
    tables: List[AasTable] = Field(default_factory=list)
    relationships: List[AasRelationship] = Field(default_factory=list)
    roles: List[AasRole] = Field(default_factory=list)
    data_sources: List[AasDataSource] = Field(default_factory=list)
    calc_dependencies: List[AasCalcDependency] = Field(default_factory=list)
    # Full TMSL/TMDL model definition (DISCOVER_XML_METADATA), attached to the
    # semantic model's native definition when extraction is enabled.
    definition: Optional[str] = None
    # Optional reads (DMV names, or DISCOVER_XML_METADATA) that failed or
    # dropped rows. The mapper leaves out the aspects each one feeds, so a
    # partial read never overwrites what an earlier complete run wrote.
    incomplete_reads: Set[str] = Field(default_factory=set)


class AasCatalog(BaseModel):
    name: str
    # DISCOVER_XML_METADATA is restricted by DatabaseID, which differs from the
    # name on Power BI (a GUID) and after a database is renamed.
    database_id: str
