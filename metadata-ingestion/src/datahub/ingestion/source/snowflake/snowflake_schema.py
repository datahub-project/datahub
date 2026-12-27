import json
import logging
from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import lru_cache
from typing import (
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    MutableMapping,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    TypeGuard,
    TypeVar,
)

import snowflake.connector.errors as snowflake_connector_errors
import sqlglot
from sqlglot.tokens import Token, TokenType

from datahub.configuration.env_vars import get_snowflake_schema_parallelism
from datahub.ingestion.api.report import SupportsAsObj
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.snowflake.constants import (
    SemanticViewColumnSubtype,
    SnowflakeObjectDomain,
    SnowflakeShowKind,
)
from datahub.ingestion.source.snowflake.snowflake_connection import (
    SnowflakeConnection,
    SnowflakePermissionError,
)
from datahub.ingestion.source.snowflake.snowflake_query import (
    SHOW_COMMAND_MAX_PAGE_SIZE,
    SHOW_STREAM_MAX_PAGE_SIZE,
    SnowflakeQuery,
)
from datahub.ingestion.source.snowflake.snowflake_report import SnowflakeV2Report
from datahub.ingestion.source.snowflake.snowflake_utils import snowflake_identity_key
from datahub.ingestion.source.sql.sql_generic import BaseColumn, BaseTable, BaseView
from datahub.ingestion.source.sql.stored_procedures.models import BaseProcedure
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.prefix_batch_builder import PrefixGroup, build_prefix_batches
from datahub.utilities.serialized_lru_cache import serialized_lru_cache
from datahub.utilities.str_enum import StrEnum


class SnowflakeStageType(StrEnum):
    INTERNAL = "INTERNAL"
    EXTERNAL = "EXTERNAL"


class SnowflakeTaskState(StrEnum):
    STARTED = "STARTED"
    SUSPENDED = "SUSPENDED"


logger: logging.Logger = logging.getLogger(__name__)


def _needs_definition(table: "SnowflakeTable") -> TypeGuard["SnowflakeDynamicTable"]:
    """Whether a table is a dynamic table still awaiting its SHOW-derived definition.

    Used both to choose which schemas the per-schema fallback visits and to decide which
    tables the results are applied to - the two must agree, or the fallback either queries
    schemas it has no use for or skips schemas it needed.
    """
    return isinstance(table, SnowflakeDynamicTable) and table.definition is None


def _needs_interactive_show_definition(
    table: "SnowflakeTable",
) -> TypeGuard["SnowflakeInteractiveTable"]:
    return isinstance(table, SnowflakeInteractiveTable) and table.definition is None


def _dict_has_interactive_table(
    tables: Dict[str, List["SnowflakeTable"]],
) -> bool:
    return any(
        isinstance(table, SnowflakeInteractiveTable)
        for table_list in tables.values()
        for table in table_list
    )


def _list_has_interactive_table(tables: List["SnowflakeTable"]) -> bool:
    return any(isinstance(table, SnowflakeInteractiveTable) for table in tables)


# Row type produced by a database-wide SHOW mapper (a view, stream or dynamic table).
_ShowRowT = TypeVar("_ShowRowT")
_ShowTableRowT = TypeVar("_ShowTableRowT", bound="SnowflakeTable")

SCHEMA_PARALLELISM = get_snowflake_schema_parallelism()

# JSON structure characters that never appear in a Snowflake column identifier,
# even a quoted one. Their presence means a parsed "key" is actually a serialized
# JSON object (e.g. a range/ASOF relationship key), not a column name.
_JSON_STRUCTURE_CHARS = frozenset('{}"')


def _is_plain_identifier(value: str) -> bool:
    """True when value is a non-empty column name, not a serialized JSON object."""
    return bool(value) and not any(ch in _JSON_STRUCTURE_CHARS for ch in value)


# CREATE SEMANTIC VIEW is not part of sqlglot's grammar (parse_one raises, and
# lenient mode returns an opaque Command with no tables), so the DDL fallback parser
# below tokenizes the statement and walks the TABLES ( ... ) clause structurally. We
# still rely on sqlglot's tokenizer for the error-prone parts - quoted identifiers,
# doubled-quote escapes, string literals and nested parens - which a regex gets wrong.
_SEMANTIC_VIEW_TABLES_KEYWORD = "TABLES"
_SNOWFLAKE_DIALECT = sqlglot.Dialect.get_or_raise("snowflake")


@lru_cache(maxsize=4096)
def _parse_simple_column_reference(
    expression: str,
) -> Optional[Tuple[Optional[str], str]]:
    try:
        expressions = _SNOWFLAKE_DIALECT.parse(expression)
    except sqlglot.errors.SqlglotError:
        return None
    if len(expressions) != 1:
        return None
    column = expressions[0]
    if (
        not isinstance(column, sqlglot.exp.Column)
        or not isinstance(column.this, sqlglot.exp.Identifier)
        or column.db
        or column.catalog
    ):
        return None
    qualifier = column.args.get("table")
    if qualifier is not None and not isinstance(qualifier, sqlglot.exp.Identifier):
        return None
    return (
        _SNOWFLAKE_DIALECT.normalize_identifier(qualifier).name
        if qualifier is not None
        else None,
        _SNOWFLAKE_DIALECT.normalize_identifier(column.this).name,
    )


@dataclass
class SnowflakePK:
    name: str
    column_names: List[str]


@dataclass
class SnowflakeFK:
    name: str
    column_names: List[str]
    referred_database: str
    referred_schema: str
    referred_table: str
    referred_column_names: List[str]


@dataclass
class SnowflakeTableIdentifier:
    """Identifier for a Snowflake table, view, or semantic view."""

    database: str
    schema: str
    table: str

    def __str__(self) -> str:
        return f"{self.database}.{self.schema}.{self.table}"

    @classmethod
    def from_tuple(
        cls, table_tuple: Tuple[str, str, str]
    ) -> "SnowflakeTableIdentifier":
        """Create identifier from (database, schema, table) tuple."""
        return cls(database=table_tuple[0], schema=table_tuple[1], table=table_tuple[2])

    def as_tuple(self) -> Tuple[str, str, str]:
        """Convert to (database, schema, table) tuple for backward compatibility."""
        return (self.database, self.schema, self.table)


@dataclass
class SnowflakeTag:
    database: str
    schema: str
    name: str
    value: str
    inherited_from: Optional[SnowflakeObjectDomain] = None

    @property
    def is_inherited(self) -> bool:
        return self.inherited_from is not None

    def as_inherited(self, level: SnowflakeObjectDomain) -> "SnowflakeTag":
        """Return a copy marked as inherited from a parent object *level*."""
        return replace(self, inherited_from=level)

    def tag_display_name(self) -> str:
        return f"{self.name}: {self.value}"

    def tag_identifier(self) -> str:
        return f"{self._id_prefix_as_str()}:{self.value}"

    def _id_prefix_as_str(self) -> str:
        return f"{self.database}.{self.schema}.{self.name}"

    def structured_property_identifier(self) -> str:
        return f"snowflake.{self.database}.{self.schema}.{self.name}"


@dataclass
class SemanticViewColumnMetadata:
    """Metadata for a single occurrence of a semantic view column (dimension/fact/metric)."""

    name: str
    data_type: str
    comment: Optional[str]
    subtype: SemanticViewColumnSubtype
    table_name: Optional[str]
    synonyms: List[str]
    expression: Optional[str]
    # Whether two spellings are the same column, decided once at extraction --
    # the only place that knows preserve_column_case. Consumers read this rather
    # than folding `name` themselves; every casing bug in this module began with
    # a consumer deriving it again and getting it wrong. `name` remains the
    # stored spelling, and is what gets emitted.
    identity_key: str


@dataclass
class SnowflakeSemanticViewRelationship:
    """A single relationship (join) between two logical tables in a semantic view,
    as reported by INFORMATION_SCHEMA.SEMANTIC_RELATIONSHIPS."""

    name: Optional[str]
    from_table: str
    from_columns: List[str]
    to_table: str
    to_columns: List[str]


@dataclass
class SemanticViewColumnCollection:
    """Collection of column metadata for a semantic view, organized by column name."""

    # Groups a column's occurrences across the view's logical tables. Folded so
    # that a case-only pair lands in one bucket, which is what makes the default
    # path collapse them exactly as it always has; _group_occurrences_by_case
    # splits the bucket again when preserve_column_case asks for it.
    columns: Dict[str, List[SemanticViewColumnMetadata]] = field(default_factory=dict)

    def add_column(self, metadata: SemanticViewColumnMetadata) -> None:
        """Add a column metadata occurrence."""
        col_name_upper = metadata.name.upper()
        if col_name_upper not in self.columns:
            self.columns[col_name_upper] = []
        self.columns[col_name_upper].append(metadata)


@dataclass
class SnowflakeColumn(BaseColumn):
    character_maximum_length: Optional[int]
    numeric_precision: Optional[int]
    numeric_scale: Optional[int]
    expression: Optional[str] = None  # SQL expression for derived columns

    def get_precise_native_type(self):
        precise_native_type = self.data_type
        # https://docs.snowflake.com/en/sql-reference/data-types-numeric.html
        if (
            self.data_type in ("NUMBER", "NUMERIC", "DECIMAL")
            and self.numeric_precision is not None
            and self.numeric_scale is not None
        ):
            precise_native_type = (
                f"NUMBER({self.numeric_precision},{self.numeric_scale})"
            )
        # https://docs.snowflake.com/en/sql-reference/data-types-text.html
        elif (
            self.data_type in ("TEXT", "STRING", "VARCHAR")
            and self.character_maximum_length is not None
        ):
            precise_native_type = f"VARCHAR({self.character_maximum_length})"
        return precise_native_type


@dataclass
class SnowflakeTable(BaseTable):
    type: Optional[str] = None
    clustering_key: Optional[str] = None
    pk: Optional[SnowflakePK] = None
    columns: List[SnowflakeColumn] = field(default_factory=list)
    foreign_keys: List[SnowflakeFK] = field(default_factory=list)
    tags: Optional[List[SnowflakeTag]] = None
    column_tags: Dict[str, List[SnowflakeTag]] = field(default_factory=dict)
    is_dynamic: bool = False
    is_iceberg: bool = False
    is_hybrid: bool = False
    retention_time: Optional[int] = None  # number of days

    def get_subtype(self) -> DatasetSubTypes:
        return DatasetSubTypes.TABLE


class SnowflakeDynamicTableInput(NamedTuple):
    name: str
    kind: str


@dataclass
class SnowflakeDynamicTable(SnowflakeTable):
    definition: Optional[str] = (
        None  # SQL query that defines the dynamic table's content
    )
    target_lag: Optional[str] = None  # Refresh frequency (e.g., "1 HOUR", "30 MINUTES")
    # Fully-qualified upstream entries from DYNAMIC_TABLE_GRAPH_HISTORY().INPUTS.
    upstream_tables: List[SnowflakeDynamicTableInput] = field(default_factory=list)

    def get_subtype(self) -> DatasetSubTypes:
        return DatasetSubTypes.DYNAMIC_TABLE


@dataclass
class SnowflakeInteractiveTable(SnowflakeTable):
    definition: Optional[str] = None
    target_lag: Optional[str] = None

    def get_subtype(self) -> DatasetSubTypes:
        return DatasetSubTypes.INTERACTIVE_TABLE


def _table_class_for_information_schema_row(
    row: Dict[str, Any],
) -> type[SnowflakeTable]:
    if row.get("TABLE_TYPE") == "INTERACTIVE TABLE":
        return SnowflakeInteractiveTable
    is_dynamic = row.get("IS_DYNAMIC", "NO").upper() == "YES"
    return SnowflakeDynamicTable if is_dynamic else SnowflakeTable


@dataclass
class SnowflakeView(BaseView):
    materialized: bool = False
    columns: List[SnowflakeColumn] = field(default_factory=list)
    tags: Optional[List[SnowflakeTag]] = None
    column_tags: Dict[str, List[SnowflakeTag]] = field(default_factory=dict)
    is_secure: bool = False
    last_refreshed: Optional[datetime] = None

    def get_subtype(self) -> DatasetSubTypes:
        return DatasetSubTypes.VIEW


@dataclass
class SnowflakeSemanticView(BaseView):
    """Represents a Snowflake Semantic View with dimensions, facts, and metrics."""

    columns: List[SnowflakeColumn] = field(default_factory=list)
    tags: Optional[List[SnowflakeTag]] = None
    column_tags: Dict[str, List[SnowflakeTag]] = field(default_factory=dict)
    # Base tables that this semantic view is built on (for lineage)
    base_tables: List[SnowflakeTableIdentifier] = field(default_factory=list)
    # Column subtypes mapping: column_name -> "DIMENSION" | "FACT" | "METRIC"
    column_subtypes: Dict[str, str] = field(default_factory=dict)
    # Column to logical table mappings: column_name -> [list of logical table names]
    # Used for column-level lineage generation
    column_table_mappings: Dict[str, List[str]] = field(default_factory=dict)
    # Column synonyms: column_name -> [list of alternative names]
    column_synonyms: Dict[str, List[str]] = field(default_factory=dict)
    # Primary key columns: Set of column names that are part of the primary key.
    # Flat union across logical tables, consumed by the legacy dataset-mode path.
    primary_key_columns: set = field(default_factory=set)
    # Primary keys keyed by logical table (its stored name) -> set of PK column
    # names, which are uppercased -- the join columns they are compared against
    # are folded the same way.
    # The semanticModel mapper needs per-table PKs so isPartOfKey and relationship
    # cardinality don't leak across same-named columns on different logical tables.
    primary_key_columns_by_table: Dict[str, Set[str]] = field(default_factory=dict)
    # Declared unique keys keyed by logical table (its stored name) -> list of column-sets
    # (each set is one complete unique key). Snowflake infers a one-to-one
    # relationship when the join columns are a unique key, not only the primary key.
    unique_key_column_sets_by_table: Dict[str, List[Set[str]]] = field(
        default_factory=dict
    )
    # Table-level synonyms: logical_table_name -> [list of alternative names]
    # These are alternative names for logical tables within the semantic view
    table_synonyms: Dict[str, List[str]] = field(default_factory=dict)
    # Logical to physical table mapping: logical_table_name -> (db, schema, table)
    # Used for column-level lineage generation
    logical_to_physical_table: Dict[str, Tuple[str, str, str]] = field(
        default_factory=dict
    )
    # Pre-computed upstream dataset URNs for column lineage generation
    resolved_upstream_urns: List[str] = field(default_factory=list)
    # Raw column occurrences grouped per column, preserving each occurrence's own
    # expression/comment/synonyms/subtype for the semanticModel mapper. Only
    # populated when emit_semantic_model_entities is enabled (see
    # _process_column_occurrences); the legacy path never reads it.
    # The key is a label, not data: _process_column_occurrences sets it to
    # occurrences[0].name, so it carries nothing the group does not already hold.
    # Nothing reads it -- every consumer goes through the occurrences' own `name`
    # -- which is what keeps a mis-keyed group (a hand-built test fixture, say)
    # from resolving differently than the same group would in production.
    column_occurrences: Dict[str, List["SemanticViewColumnMetadata"]] = field(
        default_factory=dict
    )
    # Stored spellings of columns that differ only by case, folded name -> spellings.
    # Recorded here because `columns` cannot carry it: with preserve_column_case off
    # the pair is merged into one SnowflakeColumn before anything downstream sees it,
    # so the one case an operator most needs told about is the one that leaves no
    # trace. Populated in both modes, unlike column_occurrences.
    column_case_collisions: Dict[str, Set[str]] = field(default_factory=dict)
    # Join relationships between logical tables, from INFORMATION_SCHEMA.SEMANTIC_RELATIONSHIPS.
    # Only populated when emit_semantic_model_entities is enabled (see
    # _populate_semantic_view_relationships); consumed only by the semanticModel mapper.
    relationships: List["SnowflakeSemanticViewRelationship"] = field(
        default_factory=list
    )

    def get_subtype(self) -> DatasetSubTypes:
        return DatasetSubTypes.SEMANTIC_VIEW

    def dimension_name_for_join_key(
        self, join_key: str, logical_table: Optional[str] = None
    ) -> str:
        """The dimension name a relationship's join key refers to.

        A join key names the base table column; a logical dataset's fields are
        named after the dimension over it. Snowflake reports the two with
        different casing -- `DIMENSIONS(chi."fkcol" AS "FkCol")` gives dimension
        `fkcol` and foreign_keys `["FkCol"]` -- so the key as-is can anchor on a
        path the dataset never declares. If no name matches, a unique dimension
        that directly references the base column on the same logical table
        supplies the field name.
        """
        for occurrence in self.occurrences_for(join_key):
            if logical_table is not None and (
                not occurrence.table_name or occurrence.table_name != logical_table
            ):
                continue
            return occurrence.name
        if not logical_table:
            return join_key

        match: Optional[str] = None
        for occurrences in self.column_occurrences.values():
            for occurrence in occurrences:
                if (
                    occurrence.table_name != logical_table
                    or occurrence.subtype != SemanticViewColumnSubtype.DIMENSION
                    or not occurrence.expression
                ):
                    continue
                reference = _parse_simple_column_reference(occurrence.expression)
                if reference in ((None, join_key), (logical_table, join_key)):
                    if match is not None:
                        return join_key
                    match = occurrence.name
        return match if match is not None else join_key

    def occurrences_for(self, column_name: str) -> List["SemanticViewColumnMetadata"]:
        """Occurrences for a column reference, matched case-insensitively.

        Matched on each group's own stored name rather than its dict key: the two
        are equal by construction, and reading the name means a group that was
        filed under some other label still resolves the same way.

        Callers may hold either spelling -- Snowflake reports the same column
        differently across its metadata views, and unquoted DDL folds references
        up.

        Ordered, not filtered: the exact spelling's occurrences come first, then
        the other case variants.

        Folding without ordering loses a same-table pair -- callers disambiguate
        by logical table, which cannot separate siblings on the same one, so
        asking for "COL" got "col"'s expression. Returning only the exact match
        loses the opposite case -- when the variant lives on another logical
        table, the caller scoping by table finds nothing and falls through to the
        raw reference. Ordering is what satisfies both.
        """
        target = column_name.upper()
        exact: List["SemanticViewColumnMetadata"] = []
        folded: List["SemanticViewColumnMetadata"] = []
        for occurrences in self.column_occurrences.values():
            stored_name = occurrences[0].name
            if stored_name == column_name:
                exact.extend(occurrences)
            elif stored_name.upper() == target:
                folded.extend(occurrences)
        return [*exact, *folded]


@dataclass
class UserQueryCount:
    """User query count for usage statistics."""

    user_name: str
    query_count: int


@dataclass
class SemanticViewUsageRecord:
    """Aggregated usage statistics for a semantic view within a time bucket."""

    semantic_view_name: str
    bucket_start_time: datetime
    total_queries: int
    unique_users: int
    direct_sql_queries: int
    cortex_analyst_queries: int
    avg_execution_time_ms: float
    total_rows_produced: int
    user_counts: List[UserQueryCount] = field(default_factory=list)
    top_sql_queries: List[str] = field(default_factory=list)


@dataclass
class SemanticViewQuery:
    """Individual query against a semantic view."""

    query_id: str
    query_text: str
    semantic_view_name: str
    user_name: str
    role_name: str
    warehouse_name: str
    start_time: datetime
    total_elapsed_time: int
    rows_produced: int
    query_source: str  # 'DIRECT_SQL' or 'CORTEX_ANALYST'


@dataclass
class SemanticViewProfileCounts:
    """Profile counts for a semantic view (dimensions, facts, metrics)."""

    semantic_view_catalog: str
    semantic_view_schema: str
    semantic_view_name: str
    dimension_count: int
    fact_count: int
    metric_count: int
    table_count: int
    total_column_count: int


@dataclass
class SnowflakeSchema:
    name: str
    created: Optional[datetime]
    last_altered: Optional[datetime]
    comment: Optional[str]
    tables: List[str] = field(default_factory=list)
    views: List[str] = field(default_factory=list)
    semantic_views: List[str] = field(default_factory=list)
    streams: List[str] = field(default_factory=list)
    tags: Optional[List[SnowflakeTag]] = None


@dataclass
class SnowflakeDatabase:
    name: str
    created: Optional[datetime]
    comment: Optional[str]
    last_altered: Optional[datetime] = None
    schemas: List[SnowflakeSchema] = field(default_factory=list)
    tags: Optional[List[SnowflakeTag]] = None


@dataclass
class SnowflakeStream:
    name: str
    created: datetime
    owner: str
    source_type: str
    type: str
    stale: str
    mode: str
    invalid_reason: str
    owner_role_type: str
    database_name: str
    schema_name: str
    table_name: str
    comment: Optional[str]
    columns: List[SnowflakeColumn] = field(default_factory=list)
    stale_after: Optional[datetime] = None
    base_tables: Optional[str] = None
    tags: Optional[List[SnowflakeTag]] = None
    column_tags: Dict[str, List[SnowflakeTag]] = field(default_factory=dict)
    last_altered: Optional[datetime] = None

    def get_subtype(self) -> DatasetSubTypes:
        return DatasetSubTypes.SNOWFLAKE_STREAM


@dataclass
class SnowflakeMarketplaceListing:
    """Represents an available internal marketplace listing from SHOW AVAILABLE LISTINGS"""

    name: str  # listing name
    listing_global_name: str
    title: str  # display name
    category: Optional[str]
    description: Optional[str]
    created_on: Optional[datetime]
    organization_profile_name: str  # Organization providing the listing


@dataclass
class SnowflakeShare:
    """Represents a Snowflake share"""

    name: str
    kind: str  # INBOUND or OUTBOUND
    database_name: Optional[str]  # Database provided by the share
    owner: Optional[str]
    comment: Optional[str]
    listing_global_name: Optional[str]  # For shares from marketplace listings


@dataclass
class SnowflakeMarketplacePurchase:
    """Represents a database created from an internal marketplace listing"""

    database_name: str
    purchase_date: datetime
    owner: str
    comment: Optional[str]


@dataclass
class SnowflakeProviderShare:
    """Represents an OUTBOUND share for provider mode marketplace tracking"""

    share_name: str
    source_database: str
    listing_global_name: Optional[str]  # Links to marketplace listing
    created_on: Optional[datetime]
    owner: Optional[str]
    comment: Optional[str]


@dataclass
class SnowflakeStreamlitApp:
    """
    Represents a Snowflake Streamlit application.
    Streamlit apps in Snowflake are interactive data applications built with Python
    that are deployed and hosted within Snowflake. These apps are ingested as
    dashboard entities in DataHub to provide visibility into data applications
    alongside traditional dashboards and reports.
    Attributes:
        name: The Snowflake object name of the Streamlit app
        created: Timestamp when the app was created
        owner: The owner role of the app
        database_name: The database containing the app
        schema_name: The schema containing the app
        title: Human-readable title of the app (displayed in Snowflake UI)
        comment: Optional description/comment for the app
        url_id: Unique identifier used in the Snowflake app URL
        owner_role_type: Type of the owner (typically "ROLE")
    """

    name: str
    created: datetime
    owner: str
    database_name: str
    schema_name: str
    title: Optional[str]
    comment: Optional[str]
    url_id: str
    owner_role_type: str


@dataclass
class SnowflakeStage:
    name: str
    created: datetime
    owner: str
    database_name: str
    schema_name: str
    comment: Optional[str]
    stage_type: SnowflakeStageType
    url: Optional[str] = None  # For external stages only
    cloud: Optional[str] = None
    region: Optional[str] = None
    storage_integration: Optional[str] = None
    owner_role_type: str = "ROLE"


@dataclass
class SnowflakeTask:
    name: str
    created: datetime
    owner: str
    database_name: str
    schema_name: str
    definition: str  # SQL body
    state: SnowflakeTaskState
    owner_role_type: str
    comment: Optional[str] = None
    warehouse: Optional[str] = None
    schedule: Optional[str] = None
    predecessors: List[str] = field(default_factory=list)
    condition: Optional[str] = None  # WHEN clause
    allow_overlapping_execution: bool = False


@dataclass
class SnowflakePipe:
    name: str
    created: datetime
    owner: str
    database_name: str
    schema_name: str
    definition: str  # COPY INTO statement
    comment: Optional[str] = None
    auto_ingest: bool = False
    notification_channel: Optional[str] = None
    owner_role_type: str = "ROLE"


class _SnowflakeTagCache:
    def __init__(self) -> None:
        # self._database_tags[<database_name>] = list of tags applied to database
        self._database_tags: Dict[str, List[SnowflakeTag]] = defaultdict(list)

        # self._schema_tags[<database_name>][<schema_name>] = list of tags applied to schema
        self._schema_tags: Dict[str, Dict[str, List[SnowflakeTag]]] = defaultdict(
            lambda: defaultdict(list)
        )

        # self._table_tags[<database_name>][<schema_name>][<table_name>] = list of tags applied to table
        self._table_tags: Dict[str, Dict[str, Dict[str, List[SnowflakeTag]]]] = (
            defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
        )

        # self._column_tags[<database_name>][<schema_name>][<table_name>][<column_name>] = list of tags applied to column
        self._column_tags: Dict[
            str, Dict[str, Dict[str, Dict[str, List[SnowflakeTag]]]]
        ] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
        )

    def add_database_tag(self, db_name: str, tag: SnowflakeTag) -> None:
        self._database_tags[db_name].append(tag)

    def get_database_tags(self, db_name: str) -> List[SnowflakeTag]:
        return self._database_tags.get(db_name, [])

    def add_schema_tag(self, schema_name: str, db_name: str, tag: SnowflakeTag) -> None:
        self._schema_tags[db_name][schema_name].append(tag)

    def get_schema_tags(self, schema_name: str, db_name: str) -> List[SnowflakeTag]:
        return self._schema_tags.get(db_name, {}).get(schema_name, [])

    def add_table_tag(
        self, table_name: str, schema_name: str, db_name: str, tag: SnowflakeTag
    ) -> None:
        self._table_tags[db_name][schema_name][table_name].append(tag)

    def get_table_tags(
        self, table_name: str, schema_name: str, db_name: str
    ) -> List[SnowflakeTag]:
        return (
            self._table_tags.get(db_name, {}).get(schema_name, {}).get(table_name, [])
        )

    def add_column_tag(
        self,
        column_name: str,
        table_name: str,
        schema_name: str,
        db_name: str,
        tag: SnowflakeTag,
    ) -> None:
        self._column_tags[db_name][schema_name][table_name][column_name].append(tag)

    def get_column_tags_for_table(
        self, table_name: str, schema_name: str, db_name: str
    ) -> Dict[str, List[SnowflakeTag]]:
        return (
            self._column_tags.get(db_name, {}).get(schema_name, {}).get(table_name, {})
        )

    # --- Inheritance-aware methods ---
    # These emulate Snowflake's tag inheritance: a tag set on a database is
    # inherited by its schemas, tables, and columns.  A more-specific
    # assignment (e.g. directly on the table) overrides the inherited value.

    @staticmethod
    def _deduplicate_tags(tags: List[SnowflakeTag]) -> List[SnowflakeTag]:
        """Deduplicate tags by (database, schema, name), preferring direct over inherited."""
        best: Dict[tuple, SnowflakeTag] = {}
        for tag in tags:
            key = (tag.database, tag.schema, tag.name)
            existing = best.get(key)
            if existing is None or (existing.is_inherited and not tag.is_inherited):
                best[key] = tag
        return list(best.values())

    @staticmethod
    def _mark_inherited(
        tags: List[SnowflakeTag], level: SnowflakeObjectDomain
    ) -> List[SnowflakeTag]:
        return [t.as_inherited(level) for t in tags]

    def get_schema_tags_with_inheritance(
        self, schema_name: str, db_name: str
    ) -> List[SnowflakeTag]:
        direct = self.get_schema_tags(schema_name, db_name)
        inherited = self._mark_inherited(
            self.get_database_tags(db_name), SnowflakeObjectDomain.DATABASE
        )
        return self._deduplicate_tags(direct + inherited)

    def get_table_tags_with_inheritance(
        self, table_name: str, schema_name: str, db_name: str
    ) -> List[SnowflakeTag]:
        direct = self.get_table_tags(table_name, schema_name, db_name)
        schema_inherited = self._mark_inherited(
            self.get_schema_tags(schema_name, db_name),
            SnowflakeObjectDomain.SCHEMA,
        )
        db_inherited = self._mark_inherited(
            self.get_database_tags(db_name), SnowflakeObjectDomain.DATABASE
        )
        return self._deduplicate_tags(direct + schema_inherited + db_inherited)

    def get_column_tags_for_table_with_inheritance(
        self,
        table_name: str,
        schema_name: str,
        db_name: str,
        column_names: Optional[List[str]] = None,
    ) -> Dict[str, List[SnowflakeTag]]:
        """Return column tags with inheritance from table, schema, and database levels.

        Args:
            column_names: All column names in the table. When provided,
                inherited parent tags are applied to every column, not just
                those with direct column tags.
        """
        direct_column_tags = self.get_column_tags_for_table(
            table_name, schema_name, db_name
        )

        # Tags inherited by every column in this table
        parent_tags = (
            self._mark_inherited(
                self.get_table_tags(table_name, schema_name, db_name),
                SnowflakeObjectDomain.TABLE,
            )
            + self._mark_inherited(
                self.get_schema_tags(schema_name, db_name),
                SnowflakeObjectDomain.SCHEMA,
            )
            + self._mark_inherited(
                self.get_database_tags(db_name),
                SnowflakeObjectDomain.DATABASE,
            )
        )

        if not parent_tags:
            return dict(direct_column_tags)

        # Apply parent tags to all known columns, merging with direct tags
        all_columns = (
            column_names
            if column_names is not None
            else list(direct_column_tags.keys())
        )
        result: Dict[str, List[SnowflakeTag]] = {}
        for col_name in all_columns:
            col_tags = list(direct_column_tags.get(col_name, []))
            result[col_name] = self._deduplicate_tags(col_tags + parent_tags)
        return result


class SnowflakeDataDictionary(SupportsAsObj):
    def __init__(
        self,
        connection: SnowflakeConnection,
        report: SnowflakeV2Report,
        fetch_views_from_information_schema: bool = False,
        emit_semantic_model_entities: bool = False,
        include_technical_schema: bool = True,
        preserve_column_case: bool = False,
    ) -> None:
        self.connection = connection
        self.report = report
        self._fetch_views_from_information_schema = fetch_views_from_information_schema
        # Gate the extra SEMANTIC_RELATIONSHIPS query behind the flag; only the
        # new-mode mapper consumes relationships, so the legacy path's cost is unchanged.
        self._emit_semantic_model_entities = emit_semantic_model_entities
        # Semantic-view columns/relationships feed only the emitted schema (legacy
        # dataset schema or new-mode logical datasets), which requires technical
        # schema. Skip those extra per-database queries when it is disabled.
        self._include_technical_schema = include_technical_schema
        # Semantic-view columns are deduplicated by uppercase name, which merges
        # columns differing only by case. Preserving casing means keeping them
        # apart, so the grouping has to follow the same setting.
        self._preserve_column_case = preserve_column_case

    def as_obj(self) -> Dict[str, Any]:
        # TODO: Move this into a proper report type that gets computed.

        # Reports how many times we reset in-memory `functools.lru_cache` caches of data,
        # which occurs when we occur a different database / schema.
        # Should not be more than the number of databases / schemas scanned.
        # Maps (function name) -> (stat_name) -> (stat_value)
        lru_cache_functions: List[Callable] = [
            self.get_tables_for_database,
            self.get_views_for_database,
            self.get_semantic_views_for_database,
            self.get_columns_for_schema,
            self.get_streams_for_database,
            self.get_pk_constraints_for_schema,
            self.get_fk_constraints_for_schema,
        ]

        report: Dict[str, Any] = {
            "fetch_views_from_information_schema": self._fetch_views_from_information_schema,
        }
        for func in lru_cache_functions:
            report[func.__name__] = func.cache_info()._asdict()  # type: ignore
        return report

    def show_databases(self) -> List[SnowflakeDatabase]:
        databases: List[SnowflakeDatabase] = []

        cur = self.connection.query(
            SnowflakeQuery.show_databases(),
        )

        for database in cur:
            snowflake_db = SnowflakeDatabase(
                name=database["name"],
                created=database["created_on"],
                comment=database["comment"],
            )
            databases.append(snowflake_db)

        return databases

    def get_databases(
        self, db_name: str, database_filter: str = ""
    ) -> List[SnowflakeDatabase]:
        databases: List[SnowflakeDatabase] = []

        cur = self.connection.query(
            SnowflakeQuery.get_databases(db_name, database_filter),
        )

        for database in cur:
            snowflake_db = SnowflakeDatabase(
                name=database["DATABASE_NAME"],
                created=database["CREATED"],
                last_altered=database["LAST_ALTERED"],
                comment=database["COMMENT"],
            )
            databases.append(snowflake_db)

        return databases

    def get_schemas_for_database(
        self, db_name: str, schema_filter: str = ""
    ) -> List[SnowflakeSchema]:
        snowflake_schemas = []

        cur = self.connection.query(
            SnowflakeQuery.schemas_for_database(db_name, schema_filter),
        )

        for schema in cur:
            snowflake_schema = SnowflakeSchema(
                name=schema["SCHEMA_NAME"],
                created=schema["CREATED"],
                last_altered=schema["LAST_ALTERED"],
                comment=schema["COMMENT"],
            )
            snowflake_schemas.append(snowflake_schema)
        return snowflake_schemas

    @serialized_lru_cache(maxsize=1)
    def get_secure_view_definitions(self) -> Dict[str, Dict[str, Dict[str, str]]]:
        secure_view_definitions: Dict[str, Dict[str, Dict[str, str]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict())
        )
        cur = self.connection.query(SnowflakeQuery.get_secure_view_definitions())
        for view in cur:
            db_name = view["TABLE_CATALOG"]
            schema_name = view["TABLE_SCHEMA"]
            view_name = view["TABLE_NAME"]
            secure_view_definitions[db_name][schema_name][view_name] = view[
                "VIEW_DEFINITION"
            ]

        return secure_view_definitions

    def get_all_tags(self) -> List[SnowflakeTag]:
        cur = self.connection.query(
            SnowflakeQuery.get_all_tags(),
        )

        tags = [
            SnowflakeTag(
                database=tag["TAG_DATABASE"],
                schema=tag["TAG_SCHEMA"],
                name=tag["TAG_NAME"],
                value="",
            )
            for tag in cur
        ]

        return tags

    @serialized_lru_cache(maxsize=1)
    def get_tables_for_database(
        self,
        db_name: str,
        table_types: FrozenSet[str],
        table_filter: str = "",
        exclude_dynamic_tables: bool = False,
    ) -> Optional[Dict[str, List[SnowflakeTable]]]:
        tables: Dict[str, List[SnowflakeTable]] = {}
        try:
            cur = self.connection.query(
                SnowflakeQuery.tables_for_database(
                    db_name,
                    table_types=table_types,
                    table_filter=table_filter,
                    exclude_dynamic_tables=exclude_dynamic_tables,
                ),
            )
        except Exception as e:
            # Debug, not a warning: "returned too much data" is this path's normal
            # signal to page per schema, so reporting it would alarm on a lossless run.
            # The cost is that a genuine fault here is also quiet.
            logger.debug(
                f"Failed to get all tables for database - {db_name}", exc_info=e
            )
            return None

        for table in cur:
            if table["TABLE_SCHEMA"] not in tables:
                tables[table["TABLE_SCHEMA"]] = []

            is_dynamic = table.get("IS_DYNAMIC", "NO").upper() == "YES"
            table_cls = _table_class_for_information_schema_row(table)

            tables[table["TABLE_SCHEMA"]].append(
                table_cls(
                    name=table["TABLE_NAME"],
                    type=table["TABLE_TYPE"],
                    created=table["CREATED"],
                    last_altered=table["LAST_ALTERED"],
                    size_in_bytes=table["BYTES"],
                    rows_count=table["ROW_COUNT"],
                    comment=table["COMMENT"],
                    clustering_key=table["CLUSTERING_KEY"],
                    is_dynamic=is_dynamic,
                    is_iceberg=table.get("IS_ICEBERG", "NO").upper() == "YES",
                    is_hybrid=table.get("IS_HYBRID", "NO").upper() == "YES",
                    retention_time=table.get("RETENTION_TIME"),
                )
            )

        # Populate dynamic table definitions only if dynamic tables are not excluded
        if not exclude_dynamic_tables:
            self.populate_dynamic_table_definitions(tables, db_name)
        if _dict_has_interactive_table(tables):
            self.populate_interactive_table_definitions(tables, db_name)

        return tables

    def get_tables_for_schema(
        self,
        schema_name: str,
        db_name: str,
        table_types: Set[str],
        table_filter: str = "",
        exclude_dynamic_tables: bool = False,
    ) -> List[SnowflakeTable]:
        tables: List[SnowflakeTable] = []

        cur = self.connection.query(
            SnowflakeQuery.tables_for_schema(
                schema_name,
                db_name,
                table_types=table_types,
                table_filter=table_filter,
                exclude_dynamic_tables=exclude_dynamic_tables,
            ),
        )

        for table in cur:
            is_dynamic = table.get("IS_DYNAMIC", "NO").upper() == "YES"
            table_cls = _table_class_for_information_schema_row(table)

            tables.append(
                table_cls(
                    name=table["TABLE_NAME"],
                    type=table["TABLE_TYPE"],
                    created=table["CREATED"],
                    last_altered=table["LAST_ALTERED"],
                    size_in_bytes=table["BYTES"],
                    rows_count=table["ROW_COUNT"],
                    comment=table["COMMENT"],
                    clustering_key=table["CLUSTERING_KEY"],
                    is_dynamic=is_dynamic,
                    is_iceberg=table.get("IS_ICEBERG", "NO").upper() == "YES",
                    is_hybrid=table.get("IS_HYBRID", "NO").upper() == "YES",
                    retention_time=table.get("RETENTION_TIME"),
                )
            )

        # Populate dynamic table definitions for just this schema (only if dynamic tables are not excluded)
        if not exclude_dynamic_tables:
            schema_tables = {schema_name: tables}
            self.populate_dynamic_table_definitions(schema_tables, db_name)
        if _list_has_interactive_table(tables):
            self.populate_interactive_table_definitions({schema_name: tables}, db_name)

        return tables

    @serialized_lru_cache(maxsize=1)
    def get_views_for_database(
        self, db_name: str, view_filter: str = ""
    ) -> Optional[Dict[str, List[SnowflakeView]]]:
        if self._fetch_views_from_information_schema:
            return self._get_views_for_database_using_information_schema(
                db_name, view_filter
            )
        else:
            return self._get_views_for_database_using_show(db_name)

    def _probe_database_wide_show(
        self,
        *,
        object_kind: SnowflakeShowKind,
        db_name: str,
        page_limit: int,
        mapper: Callable[[Dict[str, Any]], _ShowRowT],
    ) -> Optional[Dict[str, List[_ShowRowT]]]:
        """Run one database-wide SHOW and group the rows by schema, or answer None.

        None means "this result is unusable, page per schema instead", for either reason: a
        full page (the statement cannot be continued - see
        SnowflakeQuery.show_objects_for_database) or a failure. An empty mapping means the
        database genuinely holds none.

        Failures are caught here rather than per caller so all three object kinds share one
        policy, and because serialized_lru_cache does not cache exceptions - an uncaught one
        would re-run this query once per schema. The mapping runs inside the same try for
        that second reason: a row that breaks the mapper would otherwise escape the cached
        caller and re-issue this whole page-sized query per schema.

        A permission error is the exception, and propagates: see the handler.
        """
        try:
            rows = list(
                self.connection.query(
                    SnowflakeQuery.show_objects_for_database(
                        object_kind, db_name, limit=page_limit
                    )
                )
            )

            # Check the page size before mapping: on a full page every mapped object is
            # discarded, and for dynamic tables each one parses JSON.
            if len(rows) >= page_limit:
                logger.info(
                    f"Database-wide 'SHOW {object_kind}' for {db_name} filled its "
                    f"{page_limit}-row page; falling back to per-schema queries, which "
                    "paginate reliably."
                )
                return None

            grouped: Dict[str, List[_ShowRowT]] = {}
            for row in rows:
                grouped.setdefault(row["schema_name"], []).append(mapper(row))

            return grouped
        except SnowflakePermissionError:
            # Not a size problem, so the per-schema fallback cannot help: it would be denied
            # too, once per schema. Propagate instead, so the caller reports it as a
            # permission error with actionable guidance - the classification the callers
            # already implement, and which swallowing this downgraded to a generic warning.
            raise
        except Exception as e:
            self.report.warning(
                message="Database-wide SHOW failed; retrying per schema",
                context=f"{object_kind} in {db_name}",
                exc=e,
            )
            return None

    def _get_views_for_database_using_show(
        self, db_name: str
    ) -> Optional[Dict[str, List[SnowflakeView]]]:
        # SHOW is the default path for views because information_schema.views only exposes a
        # definition to the view's owner:
        # https://community.snowflake.com/s/article/Is-it-possible-to-see-the-view-definition-in-information-schema-views-from-a-non-owner-role
        page_limit = SHOW_COMMAND_MAX_PAGE_SIZE

        views = self._probe_database_wide_show(
            object_kind=SnowflakeShowKind.VIEWS,
            db_name=db_name,
            page_limit=page_limit,
            mapper=self._map_show_view,
        )
        if views is None:
            return None
        self.populate_materialized_view_refresh_times(views, db_name)

        # Because this is in a cached function, this will only log once per database.
        view_counts = {schema_name: len(views[schema_name]) for schema_name in views}
        logger.info(
            f"Finished fetching views in {db_name}; counts by schema {view_counts}"
        )
        return views

    def get_views_for_schema(
        self, *, db_name: str, schema_name: str, view_filter: str = ""
    ) -> List[SnowflakeView]:
        """Fetch one schema's views, for when the database-wide fetch cannot return a
        complete result. Mirrors the strategy chosen by get_views_for_database."""
        if self._fetch_views_from_information_schema:
            return self.get_views_for_schema_using_information_schema(
                db_name=db_name, schema_name=schema_name, view_filter=view_filter
            )
        return self.get_views_for_schema_using_show(
            db_name=db_name, schema_name=schema_name
        )

    def _iter_show_rows_for_schema(
        self,
        *,
        object_kind: SnowflakeShowKind,
        db_name: str,
        schema_name: str,
        page_limit: int,
    ) -> Iterable[Dict[str, Any]]:
        """Yield rows of a schema-scoped SHOW, paging by object name.

        Paging is exact here because a schema's output is ordered by name alone, which is
        what the cursor matches on (see SnowflakeQuery.show_objects_for_schema).

        Snowflake does not honour that cursor for every object class - for INFORMATION_SCHEMA
        views it is ignored and every page repeats the first - so termination is decided by
        whether a full page yielded a name not already seen. Deliberately not by comparing
        markers: that re-derives Snowflake's collation in Python and could call a working
        cursor stalled on mixed-case identifiers. A short result plus a failure beats a hang.
        """
        context = f"{db_name}.{schema_name}"
        seen_names: Set[str] = set()
        marker: Optional[str] = None
        while True:
            rows_in_page = 0
            new_in_page = 0
            last_name: Optional[str] = None
            query = SnowflakeQuery.show_objects_for_schema(
                object_kind, db_name, schema_name, limit=page_limit, marker=marker
            )
            try:
                page = list(self.connection.query(query))
            except SnowflakePermissionError:
                # As in _probe_database_wide_show: a denial is reported by the caller as a
                # permission error, which names the missing grant. Reporting it here as an
                # incomplete listing would be true but far less actionable.
                raise
            except Exception as e:
                # Rows already yielded stand - a later page failing does not invalidate an
                # earlier one - but the caller cannot tell a truncated schema from a small
                # one, so the count has to be reported. Handled here so views, streams and
                # dynamic tables share one policy.
                #
                # failure, not warning: this returns a knowingly incomplete object list, and
                # stale-entity removal only skips soft-deletion when the source reported a
                # failure (stale_entity_removal_handler: `if self.report.failures`). A warning
                # would let the schema's missing objects be soft-deleted as if they were gone
                # from Snowflake - and the fail-safe threshold (75% by default) is far too
                # coarse to catch one schema out of hundreds.
                self.report.failure(
                    message="Paginated 'SHOW' failed for schema; "
                    "results may be incomplete",
                    context=f"SHOW {object_kind} in {context} (kept {len(seen_names)})",
                    exc=e,
                )
                return

            for row in page:
                rows_in_page += 1
                last_name = row["name"]
                if last_name in seen_names:
                    continue
                seen_names.add(last_name)
                new_in_page += 1
                yield row

            if rows_in_page < page_limit or last_name is None:
                return

            if new_in_page == 0:
                # Same incompleteness, same severity as the failed-page case above: a cursor
                # Snowflake ignores leaves objects unlisted, so soft-deletion must not run.
                self.report.failure(
                    message="Paginated 'SHOW' stopped early because Snowflake did not "
                    "honour the pagination cursor; some objects may be missing.",
                    context=f"SHOW {object_kind} in {context} after {marker}",
                )
                return

            logger.info(
                f"Fetching next page of {object_kind.lower()} for {context} - "
                f"after {last_name}"
            )
            marker = last_name

    def get_views_for_schema_using_show(
        self, *, db_name: str, schema_name: str
    ) -> List[SnowflakeView]:
        views = [
            self._map_show_view(row)
            for row in self._iter_show_rows_for_schema(
                object_kind=SnowflakeShowKind.VIEWS,
                db_name=db_name,
                schema_name=schema_name,
                page_limit=SHOW_COMMAND_MAX_PAGE_SIZE,
            )
        ]
        self.populate_materialized_view_refresh_times({schema_name: views}, db_name)
        return views

    def _map_show_view(self, row: Dict[str, Any]) -> SnowflakeView:
        return SnowflakeView(
            name=row["name"],
            created=row["created_on"],
            comment=row["comment"],
            view_definition=row["text"],
            last_altered=row["created_on"],  # TODO: This is not correct.
            materialized=(row.get("is_materialized", "false").lower() == "true"),
            is_secure=(row.get("is_secure", "false").lower() == "true"),
        )

    @serialized_lru_cache(maxsize=1)
    def get_materialized_view_refresh_times(
        self, db_name: str
    ) -> Dict[Tuple[str, str], datetime]:
        """Newest base-table change held by each materialized view, keyed by (schema, name),
        for views whose data changed after they were created."""
        refresh_times: Dict[Tuple[str, str], datetime] = {}
        try:
            rows = list(
                self.connection.query(
                    SnowflakeQuery.show_materialized_views_for_database(db_name)
                )
            )
            if len(rows) >= SHOW_COMMAND_MAX_PAGE_SIZE:
                self.report.warning(
                    message="SHOW MATERIALIZED VIEWS returned its row limit; "
                    "materialized views past it keep their creation time",
                    context=db_name,
                )
            for row in rows:
                # The base-table DML that a refresh or compaction processed, not when it ran.
                changes = [
                    t
                    for t in (row.get("refreshed_on"), row.get("compacted_on"))
                    if t is not None
                ]
                newest = max(changes) if changes else None
                if newest is not None and newest > row["created_on"]:
                    refresh_times[(row["schema_name"], row["name"])] = newest
        except Exception as e:
            self.report.warning(
                message="Failed to get materialized view refresh times; "
                "materialized views keep their creation time",
                context=db_name,
                exc=e,
            )
            return {}
        return refresh_times

    def populate_materialized_view_refresh_times(
        self, views: Dict[str, List[SnowflakeView]], db_name: str
    ) -> None:
        # Guarded whole: an error escaping here would cost the schema its view list, which
        # stale-entity removal reads as deletions.
        try:
            # Only output emitted with technical schema reads these times.
            if not self._include_technical_schema:
                return
            if not any(view.materialized for vs in views.values() for view in vs):
                return
            refresh_times = self.get_materialized_view_refresh_times(db_name)
            for schema_name, view_list in views.items():
                for view in view_list:
                    refreshed = refresh_times.get((schema_name, view.name))
                    # The lookup may predate this listing; skip views replaced since.
                    if (
                        refreshed is not None
                        and view.materialized
                        and view.created is not None
                        and refreshed > view.created
                    ):
                        view.last_altered = refreshed
                        view.last_refreshed = refreshed
        except Exception as e:
            self.report.warning(
                message="Failed to apply materialized view refresh times",
                context=db_name,
                exc=e,
            )

    def _map_view(self, db_name: str, row: Dict[str, Any]) -> Tuple[str, SnowflakeView]:
        schema_name = row["VIEW_SCHEMA"]
        view_definition = row.get("VIEW_DEFINITION")
        fragment_view_definition = (
            view_definition[:50].strip() if view_definition else None
        )
        logger.info(
            f"Mapping view {db_name}.{schema_name}.{row['VIEW_NAME']} with view definition: {fragment_view_definition}..."
        )

        return schema_name, SnowflakeView(
            name=row["VIEW_NAME"],
            created=row["CREATED"],
            comment=row["COMMENT"],
            view_definition=view_definition,
            last_altered=row["LAST_ALTERED"],
            is_secure=(row.get("IS_SECURE", "false").lower() == "true"),
            # information_schema.views does not list materialized views.
            materialized=False,
        )

    def _maybe_populate_empty_view_definitions(
        self,
        db_name: str,
        schema_name: str,
        views_with_empty_definition: List[SnowflakeView],
    ) -> List[SnowflakeView]:
        if not views_with_empty_definition:
            return []

        # Max view names per prefix group; bounds the rows returned by
        # each SHOW VIEWS LIKE 'prefix%' query.
        _SHOW_VIEWS_MAX_BATCH_SIZE = 1000
        # One prefix per batch: we issue one SHOW VIEWS query per group.
        _SHOW_VIEWS_MAX_GROUPS_IN_BATCH = 1

        view_names = [view.name for view in views_with_empty_definition]
        # build_prefix_batches packs multiple PrefixGroups per batch; we issue one
        # SHOW VIEWS query per prefix, so flatten and iterate over every group.
        prefix_groups = [
            group
            for batch in build_prefix_batches(
                view_names,
                max_batch_size=_SHOW_VIEWS_MAX_BATCH_SIZE,
                max_groups_in_batch=_SHOW_VIEWS_MAX_GROUPS_IN_BATCH,
            )
            for group in batch
        ]

        view_map: Dict[str, SnowflakeView] = {
            view.name: view for view in views_with_empty_definition
        }
        views_found_count = 0

        logger.info(
            f"Fetching definitions for {len(view_map)} views in {db_name}.{schema_name} "
            f"using batched 'SHOW VIEWS ... LIKE ...' queries. Found {len(prefix_groups)} batch(es)."
        )

        for batch_index, prefix_group in enumerate(prefix_groups):
            query = f'SHOW VIEWS LIKE \'{prefix_group.prefix}%\' IN SCHEMA "{db_name}"."{schema_name}"'
            logger.info(
                f"Processing batch {batch_index + 1}/{len(prefix_groups)}: {query}"
            )

            try:
                cur = self.connection.query(query)
                for row in cur:
                    view_name = row["name"]
                    if view_name in view_map:
                        view_definition = row.get("text")
                        if view_definition:  # Ensure definition is not None or empty
                            view_map[view_name].view_definition = view_definition
                            views_found_count += 1
                            logger.debug(
                                f"Fetched view definition for {db_name}.{schema_name}.{view_name}"
                            )
                            # If all targeted views are found, we could theoretically break early,
                            # but SHOW VIEWS doesn't guarantee order, so we must process all results.
                        else:
                            logger.warning(
                                f"'text' field missing or empty in SHOW VIEWS result for {db_name}.{schema_name}.{view_name}"
                            )

            except Exception as e:
                logger.error(
                    f"Failed to execute query for batch {batch_index + 1} ('{query}') for {db_name}.{schema_name} or process its results.",
                    exc_info=e,
                )
                # Returning the original list; some views might still be missing definitions.
                # This also means subsequent batches for this schema (in this call) are skipped.
                return views_with_empty_definition

        logger.info(
            f"Finished processing 'SHOW VIEWS' batches for {db_name}.{schema_name}. "
            f"Fetched definitions for {views_found_count} out of {len(view_map)} targeted views."
        )

        if views_found_count < len(view_map):
            missing_count = len(view_map) - views_found_count
            logger.warning(
                f"Could not fetch definitions for {missing_count} views in {db_name}.{schema_name} after processing all batches."
            )
        # The SnowflakeView objects in the original list were modified in place via view_map
        return views_with_empty_definition

    def _get_views_for_database_using_information_schema(
        self, db_name: str, view_filter: str = ""
    ) -> Optional[Dict[str, List[SnowflakeView]]]:
        try:
            cur = self.connection.query(
                SnowflakeQuery.get_views_for_database(db_name, view_filter),
            )
        except Exception as e:
            # Debug for the same reason as get_tables_for_database: "returned too much
            # data" is this path's normal overflow signal, not a fault.
            logger.debug(f"Failed to get all views for database {db_name}", exc_info=e)
            return None

        views: Dict[str, List[SnowflakeView]] = {}
        views_with_empty_definition: Dict[str, List[SnowflakeView]] = {}

        for row in cur:
            schema_name, view = self._map_view(db_name, row)
            if view.view_definition is None or view.view_definition == "":
                views_with_empty_definition.setdefault(schema_name, []).append(view)
            else:
                views.setdefault(schema_name, []).append(view)

        for schema_name, empty_views in views_with_empty_definition.items():
            updated_views = self._maybe_populate_empty_view_definitions(
                db_name, schema_name, empty_views
            )
            views.setdefault(schema_name, []).extend(updated_views)

        return views

    def get_views_for_schema_using_information_schema(
        self, *, schema_name: str, db_name: str, view_filter: str = ""
    ) -> List[SnowflakeView]:
        cur = self.connection.query(
            SnowflakeQuery.get_views_for_schema(
                db_name=db_name, schema_name=schema_name, view_filter=view_filter
            ),
        )

        views: List[SnowflakeView] = []
        views_with_empty_definition: List[SnowflakeView] = []

        for row in cur:
            schema_name, view = self._map_view(db_name, row)
            if view.view_definition is None or view.view_definition == "":
                views_with_empty_definition.append(view)
            else:
                views.append(view)

        if views_with_empty_definition:
            updated_empty_views = self._maybe_populate_empty_view_definitions(
                db_name, schema_name, views_with_empty_definition
            )
            views.extend(updated_empty_views)

        return views

    @serialized_lru_cache(maxsize=1)
    def get_semantic_views_for_database(
        self, db_name: str
    ) -> Optional[Dict[str, List[SnowflakeSemanticView]]]:
        """
        Fetch semantic views for a database using INFORMATION_SCHEMA.SEMANTIC_VIEWS.

        Uses the dedicated information_schema.semantic_views view which provides
        semantic view metadata. At realistic scale (dozens to hundreds of semantic views),
        this approach is reliable and simple.
        """
        try:
            cur = self.connection.query(
                SnowflakeQuery.get_semantic_views_for_database(db_name),
            )
        except Exception as e:
            logger.warning(
                f"Failed to get semantic views for database {db_name}: {e}",
                exc_info=True,
            )
            return None

        semantic_views: Dict[str, List[SnowflakeSemanticView]] = {}

        for row in cur:
            schema_name = row["SEMANTIC_VIEW_SCHEMA"]
            semantic_view = SnowflakeSemanticView(
                name=row["SEMANTIC_VIEW_NAME"],
                created=row["CREATED"],
                comment=row.get("COMMENT"),
                view_definition=None,
                last_altered=row["CREATED"],
            )
            semantic_views.setdefault(schema_name, []).append(semantic_view)

        # Log counts per schema (cached function, logs once per database)
        semantic_view_counts = {
            schema_name: len(semantic_views[schema_name])
            for schema_name in semantic_views
        }
        logger.info(
            f"Finished fetching semantic views in {db_name}; counts by schema {semantic_view_counts}"
        )

        # These populate the emitted schema (legacy dataset schema, or new-mode
        # logical datasets / relationships), which is only emitted when technical
        # schema is enabled. Query/usage extraction needs just the discovered view
        # names (already collected above), so skip these extra per-database queries
        # when technical schema is off - their output would be discarded.
        if self._include_technical_schema:
            self._populate_semantic_view_definitions(db_name, semantic_views)
            self._populate_semantic_view_base_tables(db_name, semantic_views)
            self._populate_semantic_view_columns(db_name, semantic_views)
            if self._emit_semantic_model_entities:
                self._populate_semantic_view_relationships(db_name, semantic_views)

        return semantic_views

    def _populate_semantic_view_definitions(
        self, db_name: str, semantic_views: Dict[str, List[SnowflakeSemanticView]]
    ) -> None:
        """Fetch and populate semantic view definitions using GET_DDL."""
        for schema_name, views in semantic_views.items():
            for semantic_view in views:
                try:
                    query = SnowflakeQuery.get_semantic_view_ddl(
                        db_name, schema_name, semantic_view.name
                    )
                    logger.debug(
                        f"Fetching DDL for semantic view {db_name}.{schema_name}.{semantic_view.name}"
                    )

                    cur = self.connection.query(query)
                    row = cur.fetchone()
                    if row:
                        ddl = row.get("DDL") or row.get("ddl")
                        if ddl:
                            semantic_view.view_definition = ddl
                        else:
                            logger.warning(
                                f"GET_DDL returned empty definition for semantic view {db_name}.{schema_name}.{semantic_view.name}"
                            )
                    else:
                        logger.warning(
                            f"GET_DDL returned no rows for semantic view {db_name}.{schema_name}.{semantic_view.name}"
                        )
                except Exception as e:
                    logger.debug(
                        f"Failed to fetch DDL for semantic view {db_name}.{schema_name}.{semantic_view.name}: {e}"
                    )
                    # Continue without definition - it's not critical

    def _parse_json_array(
        self, value: Optional[str], field_name: str, context: str
    ) -> List[str]:
        """
        Safely parse JSON array from Snowflake system views.

        Args:
            value: JSON string to parse (may be None)
            field_name: Name of the field being parsed (for logging)
            context: Context string for logging (e.g., "table_name in view_name")

        Returns:
            List of strings from JSON array, or empty list if parsing fails
        """
        if not value:
            return []
        try:
            parsed = json.loads(value) if isinstance(value, str) else value
            if isinstance(parsed, list):
                # Only accept simple types (str, int, float, bool)
                # Skip complex types (dict, list) to avoid useless stringified objects
                result = []
                for item in parsed:
                    if isinstance(item, (str, int, float, bool)):
                        result.append(str(item))
                    else:
                        logger.debug(
                            f"Skipping complex item in {field_name} ({context}): {type(item).__name__}"
                        )
                return result
            logger.warning(
                f"Expected list for {field_name} in {context}, got {type(parsed).__name__}: {parsed}"
            )
            return []
        except (json.JSONDecodeError, TypeError) as e:
            # Truncate large values to avoid logging sensitive/large data
            truncated_value = (
                f"{str(value)[:100]}..." if value and len(str(value)) > 100 else value
            )
            logger.warning(
                f"Failed to parse {field_name} as JSON in {context}. "
                f"Value: {truncated_value!r}. Error: {e}"
            )
            return []

    def _column_identity_key(self, column_name: str) -> str:
        """Internal identity of a column name, matching
        SnowflakeIdentifierBuilder.column_identity_key.

        The data dictionary has no identifier builder, so it calls the shared
        module-level fold directly."""
        return snowflake_identity_key(
            column_name, preserve_column_case=self._preserve_column_case
        )

    def _parse_unique_key_sets(self, value: Optional[str], context: str) -> List[set]:
        """Parse UNIQUE_KEYS into a list of column-name sets.

        Snowflake serializes a table's declared unique keys in
        INFORMATION_SCHEMA.SEMANTIC_TABLES as a JSON array of arrays - each inner
        array is one complete unique key (e.g. ``[["ORDER_ID","TRANSACTION_ID"]]``).
        """
        if not value:
            return []
        try:
            parsed = json.loads(value) if isinstance(value, str) else value
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning(f"Failed to parse UNIQUE_KEYS as JSON in {context}: {e}")
            return []
        if not isinstance(parsed, list):
            return []
        key_sets: List[set] = []
        for key in parsed:
            # Each element is one unique key (a list of columns); tolerate a flat
            # scalar defensively.
            columns = key if isinstance(key, list) else [key]
            col_set = {
                self._column_identity_key(str(c))
                for c in columns
                if isinstance(c, (str, int, float, bool))
            }
            if col_set:
                key_sets.append(col_set)
        return key_sets

    def _get_data_type_with_default(
        self, row: Dict, subtype: str, col_name: str, default: str
    ) -> str:
        """Get data type from row, logging debug message if defaulting."""
        data_type = row.get("DATA_TYPE")
        if not data_type:
            logger.debug(
                f"No DATA_TYPE for {subtype} column '{col_name}', defaulting to {default}"
            )
            return default
        return data_type

    def _populate_semantic_view_base_tables(
        self, db_name: str, semantic_views: Dict[str, List[SnowflakeSemanticView]]
    ) -> None:
        """Fetch and populate base table lineage for semantic views using INFORMATION_SCHEMA.SEMANTIC_TABLES."""
        try:
            query = SnowflakeQuery.get_semantic_tables_for_database(db_name)
            logger.debug(f"Fetching semantic tables for database {db_name}")

            # Build a map of semantic_view_name -> semantic_view object for quick lookup
            semantic_view_map: Dict[Tuple[str, str], SnowflakeSemanticView] = {}
            for schema_name, views in semantic_views.items():
                for semantic_view in views:
                    semantic_view_map[(schema_name, semantic_view.name)] = semantic_view

            cur = self.connection.query(query)
            row_count = 0
            for row in cur:
                row_count += 1
                schema_name = row["SEMANTIC_VIEW_SCHEMA"]
                view_name = row["SEMANTIC_VIEW_NAME"]
                logical_table_name = row["SEMANTIC_TABLE_NAME"]
                base_db = row["BASE_TABLE_CATALOG"]
                base_schema = row["BASE_TABLE_SCHEMA"]
                base_table = row["BASE_TABLE_NAME"]

                # Find the corresponding semantic view and add the base table
                semantic_view_obj = semantic_view_map.get((schema_name, view_name))
                if not semantic_view_obj:
                    continue

                base_table_id = SnowflakeTableIdentifier(
                    database=base_db, schema=base_schema, table=base_table
                )
                if base_table_id not in semantic_view_obj.base_tables:
                    semantic_view_obj.base_tables.append(base_table_id)

                # Keyed by the stored name. Every INFORMATION_SCHEMA view that
                # names a logical table reports this same spelling, so nothing
                # needs folding to make them match -- and folding loses a
                # case-only pair and mangles every mixed-case alias.
                logical_table = logical_table_name
                semantic_view_obj.logical_to_physical_table[logical_table] = (
                    base_table_id.as_tuple()
                )

                primary_keys_raw = row.get("PRIMARY_KEYS")
                primary_keys = self._parse_json_array(
                    primary_keys_raw, "PRIMARY_KEYS", f"{schema_name}.{view_name}"
                )
                if primary_keys:
                    pk_by_table = (
                        semantic_view_obj.primary_key_columns_by_table.setdefault(
                            logical_table, set()
                        )
                    )
                    for pk_col in primary_keys:
                        # Verified against Snowflake: PRIMARY_KEYS, FOREIGN_KEYS and
                        # REF_KEYS all report the column's stored spelling, and a
                        # quoted mixed-case column can only be referenced by it. So
                        # fold the way columns fold -- which is still uppercase when
                        # casing is not being preserved, leaving that path unchanged.
                        pk_col_key = self._column_identity_key(pk_col)
                        semantic_view_obj.primary_key_columns.add(pk_col_key)
                        pk_by_table.add(pk_col_key)

                unique_key_sets = self._parse_unique_key_sets(
                    row.get("UNIQUE_KEYS"),
                    f"{logical_table_name} in {schema_name}.{view_name}",
                )
                if unique_key_sets:
                    semantic_view_obj.unique_key_column_sets_by_table.setdefault(
                        logical_table, []
                    ).extend(unique_key_sets)

                synonyms_raw = row.get("SYNONYMS")
                synonyms = self._parse_json_array(
                    synonyms_raw,
                    "SYNONYMS",
                    f"{logical_table_name} in {schema_name}.{view_name}",
                )
                if synonyms and logical_table_name:
                    logical_table = logical_table_name
                    if logical_table not in semantic_view_obj.table_synonyms:
                        semantic_view_obj.table_synonyms[logical_table] = []
                    semantic_view_obj.table_synonyms[logical_table].extend(synonyms)

            logger.info(
                f"Populated base tables for {len(semantic_view_map)} semantic views "
                f"in database {db_name} ({row_count} table mappings)"
            )
        except Exception as e:
            logger.warning(
                f"Failed to fetch semantic tables for database {db_name}: {e}"
            )

        # Fallback: for any semantic view that received no rows from
        # INFORMATION_SCHEMA.SEMANTIC_TABLES (e.g. the ingestion role lacks REFERENCES
        # on cross-database base tables), parse the TABLES clause from the DDL directly.
        # The DDL is already fetched during ingestion and contains fully-qualified base
        # table names, so no additional Snowflake privileges are required.
        for views in semantic_views.values():
            for semantic_view in views:
                if not semantic_view.base_tables and isinstance(
                    semantic_view.view_definition, str
                ):
                    parsed = self._parse_base_tables_from_ddl(
                        semantic_view.view_definition
                    )
                    for logical_name, (db, schema, table) in parsed.items():
                        base_table_id = SnowflakeTableIdentifier(
                            database=db, schema=schema, table=table
                        )
                        semantic_view.base_tables.append(base_table_id)
                        semantic_view.logical_to_physical_table[logical_name] = (
                            base_table_id.as_tuple()
                        )
                    if parsed:
                        logger.debug(
                            f"Populated {len(parsed)} base tables for "
                            f"{semantic_view.name} from DDL fallback "
                            f"(INFORMATION_SCHEMA.SEMANTIC_TABLES returned no rows)"
                        )

    @staticmethod
    def _parse_base_tables_from_ddl(
        view_definition: str,
    ) -> Dict[str, Tuple[str, str, str]]:
        """
        Recover the logical-table -> physical-table mapping from a semantic
        view's GET_DDL, as a fallback when INFORMATION_SCHEMA.SEMANTIC_TABLES
        returns no rows (the ingestion role has USAGE but not REFERENCES on a
        cross-database base table).

        sqlglot has no grammar for CREATE SEMANTIC VIEW, so we tokenize the DDL
        and walk the ``TABLES ( ... )`` clause. Each entry is ``[ <alias> AS ]
        <db>.<schema>.<table>`` followed by optional clauses (PRIMARY KEY /
        UNIQUE / CONSTRAINT / WITH SYNONYMS / WITH TAG / COMMENT), e.g.
        ``orders AS DB.SCH.T PRIMARY KEY (id)`` or just ``DB.SCH.T COMMENT='x'``.

        Keyed by the logical alias (or table name when no alias is given),
        because per-column references (``column_table_mappings``, from
        SEMANTIC_DIMENSIONS/FACTS/METRICS.TABLE_NAME) use the alias, not the
        physical name. SQL-query logical tables (``alias AS (SELECT ...)``) have
        no single base table and are skipped.

        Returns {LOGICAL_NAME_UPPER: (database, schema, table)}.
        """
        result: Dict[str, Tuple[str, str, str]] = {}
        for alias, parts in SnowflakeDataDictionary._semantic_view_table_entries(
            view_definition
        ):
            # Only a fully-qualified name yields a cross-database URN; skip
            # partially-qualified names and SQL-query logical tables (empty parts).
            if len(parts) != 3:
                continue
            db, schema, table = (text for text, _quoted in parts)
            # Resolve the way Snowflake does: an unquoted alias folds up, a quoted
            # one is already the stored spelling. Falls back to the table name
            # when the entry has no alias, which Snowflake resolves the same way.
            name, quoted = alias if alias else parts[-1]
            logical_name = name if quoted else name.upper()
            result[logical_name] = (db, schema, table)
        return result

    @staticmethod
    def _semantic_view_table_entries(
        view_definition: str,
    ) -> List[Tuple[Optional[Tuple[str, bool]], List[Tuple[str, bool]]]]:
        """Tokenize the semantic-view DDL and return one ``(alias, name_parts)``
        pair per entry in the ``TABLES ( ... )`` clause. ``alias`` is the logical
        alias when the entry is ``alias AS <table>`` (else None); ``name_parts``
        are the dotted identifier components of the referenced table.

        Splitting is done on the token stream, so string comments, doubled-quote
        escapes and nested parens in PRIMARY KEY (...) / WITH SYNONYMS (...) /
        subqueries need no special handling."""
        try:
            tokens = _SNOWFLAKE_DIALECT.tokenize(view_definition)
        except Exception:
            return []

        # Locate the `TABLES (` that opens the base-table clause.
        block_start = None
        for idx in range(len(tokens) - 1):
            if (
                tokens[idx].token_type == TokenType.VAR
                and tokens[idx].text.upper() == _SEMANTIC_VIEW_TABLES_KEYWORD
                and tokens[idx + 1].token_type == TokenType.L_PAREN
            ):
                block_start = idx + 2
                break
        if block_start is None:
            return []

        # Split the clause into comma-separated entries, tracking paren depth so
        # commas inside PRIMARY KEY (...) / WITH SYNONYMS (...) / subqueries are not
        # mistaken for separators, and stopping at the paren that closes TABLES(
        # (before the RELATIONSHIPS/FACTS/DIMENSIONS/METRICS clauses).
        entries: List[List[Token]] = []
        current: List[Token] = []
        depth = 1
        for token in tokens[block_start:]:
            if token.token_type == TokenType.L_PAREN:
                depth += 1
            elif token.token_type == TokenType.R_PAREN:
                depth -= 1
                if depth == 0:
                    break
            if depth == 1 and token.token_type == TokenType.COMMA:
                entries.append(current)
                current = []
            else:
                current.append(token)
        if current:
            entries.append(current)

        return [
            SnowflakeDataDictionary._entry_alias_and_name(entry) for entry in entries
        ]

    @staticmethod
    def _entry_alias_and_name(
        entry_tokens: List[Token],
    ) -> Tuple[Optional[Tuple[str, bool]], List[Tuple[str, bool]]]:
        """Split one TABLES-clause entry into its optional alias and the dotted
        components of the referenced table: ``alias AS db.sch.tab`` -> (alias,
        [db, sch, tab]); ``db.sch.tab`` -> (None, [db, sch, tab])."""
        alias: Optional[Tuple[str, bool]] = None
        ref_tokens = entry_tokens
        # A top-level `AS` separates the alias from the table reference.
        depth = 0
        for idx, token in enumerate(entry_tokens):
            if token.token_type == TokenType.L_PAREN:
                depth += 1
            elif token.token_type == TokenType.R_PAREN:
                depth -= 1
            elif depth == 0 and token.token_type == TokenType.ALIAS:
                alias_parts = SnowflakeDataDictionary._leading_identifier(
                    entry_tokens[:idx]
                )
                alias = alias_parts[-1] if alias_parts else None
                ref_tokens = entry_tokens[idx + 1 :]
                break
        return alias, SnowflakeDataDictionary._leading_identifier(ref_tokens)

    @staticmethod
    def _leading_identifier(tokens: List[Token]) -> List[Tuple[str, bool]]:
        """Collect the leading ``a.b.c`` identifier from a token run, stopping at
        the first token that is not part of a dotted name (a keyword such as
        PRIMARY KEY / COMMENT, or an opening paren for a subquery).

        Returns ``(text, was_quoted)`` per part. The tokenizer strips the quotes
        but keeps the distinction in the token type, and the caller needs it:
        Snowflake folds an unquoted identifier to uppercase and leaves a quoted
        one alone, so dropping it here would make `"Orders"` and `Orders`
        indistinguishable."""
        parts: List[Tuple[str, bool]] = []
        want_identifier = True
        for token in tokens:
            if want_identifier:
                if token.token_type in (TokenType.VAR, TokenType.IDENTIFIER):
                    parts.append((token.text, token.token_type == TokenType.IDENTIFIER))
                    want_identifier = False
                else:
                    break
            elif token.token_type == TokenType.DOT:
                want_identifier = True
            else:
                break
        return parts

    def _fetch_semantic_columns(
        self,
        db_name: str,
        column_data: Dict[Tuple[str, str], SemanticViewColumnCollection],
        column_type: SemanticViewColumnSubtype,
        query_func: Callable[[str], str],
        default_data_type: str,
    ) -> int:
        """Fetch columns of a specific type for semantic views in a database."""
        rows = self.connection.query(query_func(db_name))
        count = 0
        type_label = column_type.value.lower()

        for row in rows:
            count += 1
            view_key = (row["SEMANTIC_VIEW_SCHEMA"], row["SEMANTIC_VIEW_NAME"])
            if view_key not in column_data:
                column_data[view_key] = SemanticViewColumnCollection()

            col_name = row["NAME"]
            synonyms = self._parse_json_array(
                row.get("SYNONYMS"), "SYNONYMS", f"{type_label} {col_name}"
            )

            metadata = SemanticViewColumnMetadata(
                name=col_name,
                identity_key=self._column_identity_key(col_name),
                data_type=self._get_data_type_with_default(
                    row, type_label.upper(), col_name, default_data_type
                ),
                comment=row.get("COMMENT"),
                subtype=column_type,
                table_name=row.get("TABLE_NAME"),
                synonyms=synonyms,
                expression=row.get("EXPRESSION"),
            )
            column_data[view_key].add_column(metadata)

        logger.debug(f"Fetched {count} {type_label}s for database {db_name}")
        return count

    def _deduplicate_synonyms(
        self, occurrences: List[SemanticViewColumnMetadata]
    ) -> List[str]:
        """
        Deduplicate and merge synonyms from multiple column occurrences.

        Returns a sorted list for deterministic output (order doesn't matter semantically).
        """
        # Collect all synonyms and deduplicate case-insensitively
        seen_upper = set()
        unique_synonyms = []
        for occ in occurrences:
            if occ.synonyms:
                for syn in occ.synonyms:
                    syn_upper = syn.upper()
                    if syn_upper not in seen_upper:
                        seen_upper.add(syn_upper)
                        unique_synonyms.append(syn)

        # Sort for deterministic output (synonyms have no inherent order)
        return sorted(unique_synonyms, key=str.lower)

    def _group_occurrences_by_case(
        self, occurrences: List[SemanticViewColumnMetadata]
    ) -> List[List[SemanticViewColumnMetadata]]:
        """Split a bucket of occurrences into the columns it actually represents.

        Occurrences arrive bucketed by uppercase name, so two columns differing
        only by case share a bucket and would be merged into one. They are
        distinct columns, so keep them apart when casing is being preserved.
        """
        if not self._preserve_column_case:
            return [occurrences]

        by_stored_name: Dict[str, List[SemanticViewColumnMetadata]] = {}
        for occurrence in occurrences:
            by_stored_name.setdefault(occurrence.name, []).append(occurrence)
        return list(by_stored_name.values())

    def _process_column_occurrences(
        self,
        semantic_view: SnowflakeSemanticView,
        occurrences: List[SemanticViewColumnMetadata],
        view_name: str,
        ordinal: int,
    ) -> None:
        """Process and deduplicate column occurrences for a semantic view.

        Per-column metadata is keyed by the column's stored name rather than an
        uppercased form, so a bucket split by case files each column separately
        and every consumer can look up with the name it already holds.
        """
        col_name = occurrences[0].name
        # Keyed by the stored name, always. An uppercased key is what lets two
        # columns differing only by case collide in the first place, and the key
        # is internal — the emitted field path is decided separately, so this
        # does not change what any deployment already has.
        column_key = col_name

        # Only the semanticModel mapper reads column_occurrences (to group fields
        # per logical dataset); gate it behind the same flag as
        # _populate_semantic_view_relationships so legacy dataset-mode ingestion
        # doesn't carry the extra per-column memory for data it never uses.
        if self._emit_semantic_model_entities:
            semantic_view.column_occurrences[column_key] = occurrences

        # Merge metadata from all occurrences
        data_type, merged_comment, merged_subtype = self._merge_column_metadata(
            occurrences, col_name, view_name
        )

        # Create deduplicated column
        semantic_view.columns.append(
            SnowflakeColumn(
                name=col_name,
                ordinal_position=ordinal,
                data_type=data_type,
                is_nullable=True,
                comment=merged_comment,
                character_maximum_length=None,
                numeric_precision=None,
                numeric_scale=None,
                expression=occurrences[0].expression,
            )
        )
        semantic_view.column_subtypes[column_key] = merged_subtype

        # Store table mappings for column-level lineage
        table_names: List[str] = [
            occ.table_name for occ in occurrences if occ.table_name
        ]
        if table_names:
            semantic_view.column_table_mappings[column_key] = table_names

        # Store merged synonyms
        unique_synonyms = self._deduplicate_synonyms(occurrences)
        if unique_synonyms:
            semantic_view.column_synonyms[column_key] = unique_synonyms

    def _merge_column_metadata(
        self,
        occurrences: List[SemanticViewColumnMetadata],
        col_name: str,
        view_name: str,
    ) -> Tuple[str, Optional[str], str]:
        """
        Merge metadata from multiple occurrences of the same column.

        Returns: (data_type, merged_comment, merged_subtype)
        """
        # Resolve type conflicts
        types = [occ.data_type for occ in occurrences]
        unique_types = set(types)
        if len(unique_types) > 1:
            logger.warning(
                f"Column '{col_name}' in {view_name} has conflicting types: "
                f"{unique_types}. Using '{types[0]}'."
            )
        data_type = types[0]

        # Merge descriptions
        comments = [occ.comment for occ in occurrences if occ.comment]
        unique_comments = set(comments)

        if len(unique_comments) == 0:
            merged_comment = None
        elif len(unique_comments) == 1:
            merged_comment = list(unique_comments)[0]
            if len(occurrences) > 1:
                # Add context about multiple occurrences
                merged_comment = f"{merged_comment}\n\n(Appears in {len(occurrences)} logical table(s))"
        else:
            # Different descriptions - show all with inline expressions
            comment_parts = []
            for occ in occurrences:
                comment = occ.comment or "(no description)"

                # For FACT and METRIC, include expression inline if available
                if (
                    occ.subtype
                    in (
                        SemanticViewColumnSubtype.FACT,
                        SemanticViewColumnSubtype.METRIC,
                    )
                    and occ.expression
                ):
                    comment_parts.append(
                        f"• {occ.subtype}: {comment} [Expression: {occ.expression}]"
                    )
                else:
                    comment_parts.append(f"• {occ.subtype}: {comment}")
            merged_comment = "\n".join(comment_parts)

        # Collect all subtypes (comma-separated for display)
        subtypes = [occ.subtype for occ in occurrences]
        unique_subtypes = sorted(set(subtypes))  # Deduplicate and sort
        merged_subtype = ",".join(unique_subtypes)

        # For single occurrence FACT/METRIC columns, append expression if available
        # (This handles the case where there's only one description)
        if len(unique_comments) <= 1 and any(
            subtype
            in (SemanticViewColumnSubtype.FACT, SemanticViewColumnSubtype.METRIC)
            for subtype in unique_subtypes
        ):
            expression = occurrences[0].expression
            if expression:
                if merged_comment:
                    merged_comment = f"{merged_comment}\n\n[Expression: {expression}]"
                else:
                    merged_comment = f"[Expression: {expression}]"

        return (data_type, merged_comment, merged_subtype)

    def _populate_semantic_view_columns(
        self, db_name: str, semantic_views: Dict[str, List[SnowflakeSemanticView]]
    ) -> None:
        """
        Fetch and populate columns (dimensions, facts, metrics) for semantic views
        using INFORMATION_SCHEMA system views.
        """
        try:
            # Build a map of (schema_name, semantic_view_name) -> semantic_view object for quick lookup
            semantic_view_map: Dict[Tuple[str, str], SnowflakeSemanticView] = {}
            for schema_name, views in semantic_views.items():
                for semantic_view in views:
                    semantic_view_map[(schema_name, semantic_view.name)] = semantic_view
                    semantic_view.columns = []
                    semantic_view.column_subtypes = {}

            logger.debug(f"Fetching semantic view columns for database {db_name}")

            # Step 1: Collect all column metadata with duplicates
            column_data: Dict[Tuple[str, str], SemanticViewColumnCollection] = {}

            dim_count = self._fetch_semantic_columns(
                db_name,
                column_data,
                SemanticViewColumnSubtype.DIMENSION,
                SnowflakeQuery.get_semantic_dimensions_for_database,
                "VARCHAR",
            )
            fact_count = self._fetch_semantic_columns(
                db_name,
                column_data,
                SemanticViewColumnSubtype.FACT,
                SnowflakeQuery.get_semantic_facts_for_database,
                "NUMBER",
            )
            metric_count = self._fetch_semantic_columns(
                db_name,
                column_data,
                SemanticViewColumnSubtype.METRIC,
                SnowflakeQuery.get_semantic_metrics_for_database,
                "NUMBER",
            )

            # Step 2: Deduplicate and merge metadata for each semantic view
            for view_key, column_collection in column_data.items():
                semantic_view = semantic_view_map.get(view_key)  # type: ignore[assignment]
                if not semantic_view:
                    # Column data exists but semantic view not found - possible data inconsistency
                    schema_name, view_name = view_key
                    column_count = len(column_collection.columns)
                    logger.warning(
                        f"Found {column_count} columns for semantic view {schema_name}.{view_name} "
                        f"but the view was not found in INFORMATION_SCHEMA.SEMANTIC_VIEWS. "
                        f"This may indicate a data inconsistency or permission issue."
                    )
                    continue

                ordinal = 1
                for occurrences in column_collection.columns.values():
                    # Record the raw spellings before the bucket is merged. Once
                    # _group_occurrences_by_case has returned a single group, the
                    # second spelling is gone and the collision is undetectable.
                    spellings = {occurrence.name for occurrence in occurrences}
                    if len(spellings) > 1:
                        semantic_view.column_case_collisions[
                            next(iter(spellings)).lower()
                        ] = spellings
                    for grouped in self._group_occurrences_by_case(occurrences):
                        self._process_column_occurrences(
                            semantic_view, grouped, view_key[1], ordinal
                        )
                        ordinal += 1

            logger.info(
                f"Populated columns for semantic views in database {db_name}. "
                f"Total: {dim_count} dimensions + {fact_count} facts + {metric_count} metrics"
            )

        except Exception as e:
            logger.warning(
                f"Failed to fetch semantic view columns for database {db_name}: {e}"
            )

    def _populate_semantic_view_relationships(
        self, db_name: str, semantic_views: Dict[str, List[SnowflakeSemanticView]]
    ) -> None:
        """Fetch and populate join relationships for semantic views using
        INFORMATION_SCHEMA.SEMANTIC_RELATIONSHIPS."""
        try:
            query = SnowflakeQuery.get_semantic_relationships_for_database(db_name)
            logger.debug(f"Fetching semantic relationships for database {db_name}")

            semantic_view_map: Dict[Tuple[str, str], SnowflakeSemanticView] = {}
            for schema_name, views in semantic_views.items():
                for semantic_view in views:
                    semantic_view_map[(schema_name, semantic_view.name)] = semantic_view

            cur = self.connection.query(query)
            row_count = 0
            for row in cur:
                row_count += 1
                schema_name = row["SEMANTIC_VIEW_SCHEMA"]
                view_name = row["SEMANTIC_VIEW_NAME"]
                semantic_view_obj = semantic_view_map.get((schema_name, view_name))
                if not semantic_view_obj:
                    continue

                relationship_name = row.get("NAME")
                from_table = row.get("TABLE_NAME")
                to_table = row.get("REF_TABLE_NAME")
                context = (
                    f"{schema_name}.{view_name}.{relationship_name or '<unnamed>'}"
                )

                if not from_table or not to_table:
                    self.report.warning(
                        title="Semantic view relationship missing table reference",
                        message="A relationship is missing its from/to logical table "
                        "name and was skipped.",
                        context=context,
                    )
                    continue

                from_columns = self._parse_json_array(
                    row.get("FOREIGN_KEYS"), "FOREIGN_KEYS", context
                )
                to_columns = self._parse_json_array(
                    row.get("REF_KEYS"), "REF_KEYS", context
                )
                # Range/ASOF joins report ref_keys as objects rather than a simple
                # column list. A native JSON object is dropped by _parse_json_array
                # (leaving the list empty), but a string-encoded object (e.g.
                # '{"column":"x","operator":">="}') survives as a bogus key. Reject
                # the relationship unless every key is a plain identifier, otherwise
                # we would emit lineage to a field that cannot exist.
                if (
                    not from_columns
                    or not to_columns
                    or not all(
                        _is_plain_identifier(k) for k in (*from_columns, *to_columns)
                    )
                ):
                    self.report.warning(
                        title="Semantic view relationship has non-standard or missing join keys",
                        message="A relationship's join keys could not be parsed as a "
                        "simple column list (e.g. a range or ASOF join) and was skipped.",
                        context=context,
                    )
                    continue

                semantic_view_obj.relationships.append(
                    SnowflakeSemanticViewRelationship(
                        name=relationship_name,
                        from_table=from_table,
                        from_columns=from_columns,
                        to_table=to_table,
                        to_columns=to_columns,
                    )
                )

            logger.info(
                f"Populated relationships for semantic views in database {db_name} "
                f"({row_count} relationship rows)"
            )
        except Exception as e:
            self.report.warning(
                title="Failed to fetch semantic view relationships",
                message="Could not query INFORMATION_SCHEMA.SEMANTIC_RELATIONSHIPS; "
                "join relationships will be missing for this database's semantic "
                "views. Ingestion continues without them.",
                context=db_name,
                exc=e,
            )

    def get_semantic_views_for_schema_using_information_schema(
        self, *, schema_name: str, db_name: str
    ) -> List[SnowflakeSemanticView]:
        cur = self.connection.query(
            SnowflakeQuery.get_semantic_views_for_schema(
                db_name=db_name, schema_name=schema_name
            ),
        )

        semantic_views: List[SnowflakeSemanticView] = []

        for row in cur:
            semantic_view = SnowflakeSemanticView(
                name=row["SEMANTIC_VIEW_NAME"],
                created=row["CREATED"],
                comment=row.get("COMMENT"),
                view_definition=None,
                last_altered=row["LAST_ALTERED"],
            )
            semantic_views.append(semantic_view)

        return semantic_views

    @serialized_lru_cache(maxsize=SCHEMA_PARALLELISM)
    def get_columns_for_schema(
        self,
        schema_name: str,
        db_name: str,
        # HACK: This key is excluded from the cache key.
        cache_exclude_all_objects: Iterable[str],
    ) -> MutableMapping[str, List[SnowflakeColumn]]:
        all_objects = list(cache_exclude_all_objects)

        columns: MutableMapping[str, List[SnowflakeColumn]] = {}
        if len(all_objects) > 10000:
            # For massive schemas, use a FileBackedDict to avoid memory issues.
            columns = FileBackedDict()

        # Single prefix table case (for streams)
        if len(all_objects) == 1:
            object_batches = [
                [PrefixGroup(prefix=all_objects[0], names=[], exact_match=True)]
            ]
        else:
            # Build batches for full schema scan
            # Max object names per batch; bounds the WHERE clause size of the
            # per-batch SELECT against information_schema.columns.
            _COLUMN_FETCH_MAX_BATCH_SIZE = 10000
            # Max prefix groups per batch; limits how many table_name LIKE
            # clauses are OR'd together in one query.
            _COLUMN_FETCH_MAX_GROUPS_IN_BATCH = 6

            object_batches = build_prefix_batches(
                all_objects,
                max_batch_size=_COLUMN_FETCH_MAX_BATCH_SIZE,
                max_groups_in_batch=_COLUMN_FETCH_MAX_GROUPS_IN_BATCH,
            )

        # Process batches
        for batch_index, object_batch in enumerate(object_batches):
            if batch_index > 0:
                logger.info(
                    f"Still fetching columns for {db_name}.{schema_name} - batch {batch_index + 1} of {len(object_batches)}"
                )
            query = SnowflakeQuery.columns_for_schema(
                schema_name, db_name, object_batch
            )

            cur = self.connection.query(query)

            for column in cur:
                if column["TABLE_NAME"] not in columns:
                    columns[column["TABLE_NAME"]] = []
                columns[column["TABLE_NAME"]].append(
                    SnowflakeColumn(
                        name=column["COLUMN_NAME"],
                        ordinal_position=column["ORDINAL_POSITION"],
                        is_nullable=column["IS_NULLABLE"] == "YES",
                        data_type=column["DATA_TYPE"],
                        comment=column["COMMENT"],
                        character_maximum_length=column["CHARACTER_MAXIMUM_LENGTH"],
                        numeric_precision=column["NUMERIC_PRECISION"],
                        numeric_scale=column["NUMERIC_SCALE"],
                    )
                )
        return columns

    @serialized_lru_cache(maxsize=SCHEMA_PARALLELISM)
    def get_pk_constraints_for_schema(
        self, schema_name: str, db_name: str
    ) -> Dict[str, SnowflakePK]:
        constraints: Dict[str, SnowflakePK] = {}
        cur = self.connection.query(
            SnowflakeQuery.show_primary_keys_for_schema(schema_name, db_name),
        )

        for row in cur:
            if row["table_name"] not in constraints:
                constraints[row["table_name"]] = SnowflakePK(
                    name=row["constraint_name"], column_names=[]
                )
            constraints[row["table_name"]].column_names.append(row["column_name"])
        return constraints

    @serialized_lru_cache(maxsize=SCHEMA_PARALLELISM)
    def get_fk_constraints_for_schema(
        self, schema_name: str, db_name: str
    ) -> Dict[str, List[SnowflakeFK]]:
        constraints: Dict[str, List[SnowflakeFK]] = {}
        fk_constraints_map: Dict[str, SnowflakeFK] = {}

        cur = self.connection.query(
            SnowflakeQuery.show_foreign_keys_for_schema(schema_name, db_name),
        )

        for row in cur:
            if row["fk_name"] not in constraints:
                fk_constraints_map[row["fk_name"]] = SnowflakeFK(
                    name=row["fk_name"],
                    column_names=[],
                    referred_database=row["pk_database_name"],
                    referred_schema=row["pk_schema_name"],
                    referred_table=row["pk_table_name"],
                    referred_column_names=[],
                )

            if row["fk_table_name"] not in constraints:
                constraints[row["fk_table_name"]] = []

            fk_constraints_map[row["fk_name"]].column_names.append(
                row["fk_column_name"]
            )
            fk_constraints_map[row["fk_name"]].referred_column_names.append(
                row["pk_column_name"]
            )
            constraints[row["fk_table_name"]].append(fk_constraints_map[row["fk_name"]])

        return constraints

    def get_tags_for_database_without_propagation(
        self,
        db_name: str,
    ) -> _SnowflakeTagCache:
        cur = self.connection.query(
            SnowflakeQuery.get_all_tags_in_database_without_propagation(db_name)
        )

        tags = _SnowflakeTagCache()

        for tag in cur:
            tag_db = tag["TAG_DATABASE"]
            tag_schema = tag["TAG_SCHEMA"]
            tag_name = tag["TAG_NAME"]
            tag_value = tag["TAG_VALUE"]
            if tag_db is None or tag_schema is None or tag_name is None:
                logger.warning(
                    f"Skipping tag with null definition fields: "
                    f"TAG_DATABASE={tag_db}, TAG_SCHEMA={tag_schema}, "
                    f"TAG_NAME={tag_name}"
                )
                continue

            snowflake_tag = SnowflakeTag(
                database=tag_db,
                schema=tag_schema,
                name=tag_name,
                value=tag_value or "",
            )

            # This is the name of the object, unless the object is a column, in which
            # case the name is in the `COLUMN_NAME` field.
            object_name = tag["OBJECT_NAME"]
            # This will be null if the object is a database or schema
            object_schema = tag["OBJECT_SCHEMA"]
            # This will be null if the object is a database
            object_database = tag["OBJECT_DATABASE"]

            raw_domain = tag["DOMAIN"]
            if raw_domain is None:
                logger.warning(
                    f"Skipping tag with null DOMAIN: "
                    f"tag={tag_name}, object_name={object_name}"
                )
                continue
            domain = raw_domain.lower()
            if domain == SnowflakeObjectDomain.DATABASE:
                tags.add_database_tag(object_name, snowflake_tag)
            elif domain == SnowflakeObjectDomain.SCHEMA:
                if object_database is None:
                    logger.warning(
                        f"Skipping schema tag with null OBJECT_DATABASE: "
                        f"tag={snowflake_tag.name}, object_name={object_name}"
                    )
                    continue
                tags.add_schema_tag(object_name, object_database, snowflake_tag)
            elif domain == SnowflakeObjectDomain.TABLE:  # including views
                if object_schema is None or object_database is None:
                    logger.warning(
                        f"Skipping table tag with null OBJECT_SCHEMA/OBJECT_DATABASE: "
                        f"tag={snowflake_tag.name}, object_name={object_name}"
                    )
                    continue
                tags.add_table_tag(
                    object_name, object_schema, object_database, snowflake_tag
                )
            elif domain == SnowflakeObjectDomain.COLUMN:
                column_name = tag["COLUMN_NAME"]
                if (
                    column_name is None
                    or object_schema is None
                    or object_database is None
                ):
                    logger.warning(
                        f"Skipping column tag with null fields: "
                        f"tag={snowflake_tag.name}, object_name={object_name}, "
                        f"column_name={column_name}"
                    )
                    continue
                tags.add_column_tag(
                    column_name,
                    object_name,
                    object_schema,
                    object_database,
                    snowflake_tag,
                )
            else:
                self.report.warning(
                    title="Unexpected tag domain encountered",
                    message="Tag has unrecognized domain and will be skipped",
                    context=f"tag={snowflake_tag.name}, domain={domain}, database={db_name}, object={object_name}",
                )
                continue

        return tags

    @serialized_lru_cache(maxsize=1)
    def get_streams_for_database(
        self, db_name: str
    ) -> Optional[Dict[str, List[SnowflakeStream]]]:
        page_limit = SHOW_STREAM_MAX_PAGE_SIZE

        return self._probe_database_wide_show(
            object_kind=SnowflakeShowKind.STREAMS,
            db_name=db_name,
            page_limit=page_limit,
            mapper=self._map_show_stream,
        )

    def get_streams_for_schema_using_show(
        self, *, db_name: str, schema_name: str
    ) -> List[SnowflakeStream]:
        return [
            self._map_show_stream(row)
            for row in self._iter_show_rows_for_schema(
                object_kind=SnowflakeShowKind.STREAMS,
                db_name=db_name,
                schema_name=schema_name,
                page_limit=SHOW_STREAM_MAX_PAGE_SIZE,
            )
        ]

    def _map_show_stream(self, row: Dict[str, Any]) -> SnowflakeStream:
        return SnowflakeStream(
            name=row["name"],
            created=row["created_on"],
            owner=row["owner"],
            comment=row["comment"],
            source_type=row["source_type"],
            type=row["type"],
            stale=row["stale"],
            mode=row["mode"],
            database_name=row["database_name"],
            schema_name=row["schema_name"],
            invalid_reason=row["invalid_reason"],
            owner_role_type=row["owner_role_type"],
            stale_after=row["stale_after"],
            table_name=row["table_name"],
            base_tables=row["base_tables"],
            last_altered=row["created_on"],
        )

    @serialized_lru_cache(maxsize=1)
    def get_procedures_for_database(
        self, db_name: str
    ) -> Dict[str, List[BaseProcedure]]:
        procedures: Dict[str, List[BaseProcedure]] = {}
        cur = self.connection.query(
            SnowflakeQuery.procedures_for_database(db_name),
        )

        for procedure in cur:
            if procedure["PROCEDURE_SCHEMA"] not in procedures:
                procedures[procedure["PROCEDURE_SCHEMA"]] = []

            procedures[procedure["PROCEDURE_SCHEMA"]].append(
                BaseProcedure(
                    name=procedure["PROCEDURE_NAME"],
                    language=procedure["PROCEDURE_LANGUAGE"],
                    argument_signature=procedure["ARGUMENT_SIGNATURE"],
                    return_type=procedure["PROCEDURE_RETURN_TYPE"],
                    procedure_definition=procedure["PROCEDURE_DEFINITION"],
                    created=procedure["CREATED"],
                    last_altered=procedure["LAST_ALTERED"],
                    comment=procedure["COMMENT"],
                    extra_properties=None,
                )
            )
        return procedures

    @serialized_lru_cache(maxsize=1)
    def get_streamlit_apps_for_database(
        self, db_name: str
    ) -> Dict[str, List[SnowflakeStreamlitApp]]:
        streamlit_apps: Dict[str, List[SnowflakeStreamlitApp]] = {}
        cur = self.connection.query(
            SnowflakeQuery.streamlit_apps_for_database(db_name),
        )

        for app in cur:
            schema_name = app["schema_name"]
            if schema_name not in streamlit_apps:
                streamlit_apps[schema_name] = []
            streamlit_apps[schema_name].append(
                SnowflakeStreamlitApp(
                    name=app["name"],
                    created=app["created_on"],
                    owner=app["owner"],
                    database_name=app["database_name"],
                    schema_name=app["schema_name"],
                    title=app["title"],
                    comment=app.get("comment"),
                    url_id=app["url_id"],
                    owner_role_type=app["owner_role_type"],
                )
            )

        return streamlit_apps

    @serialized_lru_cache(maxsize=1)
    def get_dynamic_table_graph_info(self, db_name: str) -> Dict[str, Dict[str, Any]]:
        """Get dynamic table dependency information from information schema."""
        dt_graph_info: Dict[str, Dict[str, Any]] = {}
        try:
            cur = self.connection.query(
                SnowflakeQuery.get_dynamic_table_graph_history(db_name)
            )
            for row in cur:
                # Keyed by the fully qualified name because that is how
                # _map_show_dynamic_table looks it up. Keying on the bare NAME silently
                # dropped every dynamic table's upstream lineage and its fallback target
                # lag - the lookup simply never hit.
                #
                # The database comes from the row, not from db_name: the underlying function
                # is account-scoped, so stamping the caller's database would let a same-named
                # schema.table in another database claim this one's key.
                dt_name = f"{row['DATABASE_NAME']}.{row['SCHEMA_NAME']}.{row['NAME']}"
                dt_graph_info[dt_name] = {
                    "inputs": row.get("INPUTS"),
                    "target_lag_type": row.get("TARGET_LAG_TYPE"),
                    "target_lag_sec": row.get("TARGET_LAG_SEC"),
                    "scheduling_state": row.get("SCHEDULING_STATE"),
                    "alter_trigger": row.get("ALTER_TRIGGER"),
                }
            logger.debug(
                f"Successfully retrieved graph info for {len(dt_graph_info)} dynamic tables in {db_name}"
            )
        except Exception as e:
            self.report.warning(
                message="Failed to get dynamic table graph history",
                context=db_name,
                exc=e,
            )

        return dt_graph_info

    @serialized_lru_cache(maxsize=1)
    def get_dynamic_tables_with_definitions(
        self, db_name: str
    ) -> Optional[Dict[str, List[SnowflakeDynamicTable]]]:
        """Get dynamic tables with their definitions using SHOW DYNAMIC TABLES."""
        page_limit = SHOW_COMMAND_MAX_PAGE_SIZE

        # Get graph/dependency information (pass db_name)
        dt_graph_info = self.get_dynamic_table_graph_info(db_name)

        # No try/except here: _probe_database_wide_show reports a failure and answers None,
        # which is the caller's signal to page per schema. Returning {} instead would read
        # as "this database genuinely has no dynamic tables" and silently drop every
        # definition.
        return self._probe_database_wide_show(
            object_kind=SnowflakeShowKind.DYNAMIC_TABLES,
            db_name=db_name,
            page_limit=page_limit,
            mapper=lambda row: self._map_show_dynamic_table(
                db_name, row, dt_graph_info
            ),
        )

    def get_dynamic_tables_for_schema_using_show(
        self, *, db_name: str, schema_name: str
    ) -> List[SnowflakeDynamicTable]:
        dt_graph_info = self.get_dynamic_table_graph_info(db_name)

        # No handler here: _iter_show_rows_for_schema reports a failure with the count it
        # kept, so all three object kinds degrade identically.
        return [
            self._map_show_dynamic_table(db_name, row, dt_graph_info)
            for row in self._iter_show_rows_for_schema(
                object_kind=SnowflakeShowKind.DYNAMIC_TABLES,
                db_name=db_name,
                schema_name=schema_name,
                page_limit=SHOW_COMMAND_MAX_PAGE_SIZE,
            )
        ]

    def _map_show_dynamic_table(
        self,
        db_name: str,
        row: Dict[str, Any],
        dt_graph_info: Dict[str, Dict[str, Any]],
    ) -> SnowflakeDynamicTable:
        dt_name = row["name"]
        schema_name = row["schema_name"]
        target_lag = row.get("target_lag")
        upstream_tables: List[SnowflakeDynamicTableInput] = []

        qualified_name = f"{db_name}.{schema_name}.{dt_name}"
        graph_info = dt_graph_info.get(qualified_name, {})
        if not graph_info:
            # Counted, not warned: on a database whose dynamic tables are all outside the
            # graph history's 7-day window this is expected and per-table noise would drown
            # the report. The count is what makes a total miss legible.
            self.report.num_dynamic_tables_missing_graph_info += 1
        else:
            if not target_lag:
                if graph_info.get("target_lag_type") and graph_info.get(
                    "target_lag_sec"
                ):
                    target_lag = f"{graph_info['target_lag_sec']} {graph_info['target_lag_type']}"
            raw_inputs = graph_info.get("inputs")
            if raw_inputs:
                # INPUTS is ARRAY of OBJECTs [{name, kind}, ...]; may be a JSON string.
                try:
                    if isinstance(raw_inputs, str):
                        raw_inputs = json.loads(raw_inputs)
                    # Coerce non-list JSON values (e.g. "null" -> None,
                    # single object -> dict) so the comprehension below
                    # doesn't crash the whole database scan.
                    if not isinstance(raw_inputs, list):
                        raw_inputs = []
                    upstream_tables = [
                        SnowflakeDynamicTableInput(
                            name=inp["name"],
                            # Snowflake may send an explicit "kind": null (which a get-default would
                            # not replace), so coerce with `or` to avoid a crash in _resolve_input_kind.
                            kind=inp.get("kind") or "Table",
                        )
                        for inp in raw_inputs
                        if isinstance(inp, dict) and inp.get("name")
                    ]
                except json.JSONDecodeError as e:
                    # Every upstream edge for this dynamic table is lost, so this belongs in
                    # the report rather than only in the log - the same reasoning as the
                    # fetch failures above.
                    self.report.warning(
                        message="Failed to parse dynamic table inputs; "
                        "upstream lineage will be missing",
                        context=f"{db_name}.{schema_name}.{dt_name}",
                        exc=e,
                    )

        return SnowflakeDynamicTable(
            name=dt_name,
            created=row["created_on"],
            last_altered=row.get("created_on"),
            size_in_bytes=row.get("bytes", 0),
            rows_count=row.get("rows", 0),
            comment=row.get("comment"),
            definition=row.get("text"),
            target_lag=target_lag,
            upstream_tables=upstream_tables,
            is_dynamic=True,
            type="DYNAMIC TABLE",
        )

    def _map_show_interactive_table(
        self, row: Dict[str, Any]
    ) -> SnowflakeInteractiveTable:
        return SnowflakeInteractiveTable(
            name=row["name"],
            created=row.get("created_on"),
            last_altered=row.get("created_on"),
            size_in_bytes=row.get("bytes", 0),
            rows_count=row.get("rows", 0),
            comment=row.get("comment"),
            # SHOW returns text='' (not NULL) to non-owner roles; None sends it to GET_DDL.
            definition=row.get("text") or None,
            target_lag=row.get("target_lag"),
            type="INTERACTIVE TABLE",
        )

    @serialized_lru_cache(maxsize=1)
    def get_interactive_tables_with_definitions(
        self, db_name: str
    ) -> Optional[Dict[str, List[SnowflakeInteractiveTable]]]:
        return self._probe_database_wide_show(
            object_kind=SnowflakeShowKind.INTERACTIVE_TABLES,
            db_name=db_name,
            page_limit=SHOW_COMMAND_MAX_PAGE_SIZE,
            mapper=self._map_show_interactive_table,
        )

    def get_interactive_tables_for_schema_using_show(
        self, *, db_name: str, schema_name: str
    ) -> List[SnowflakeInteractiveTable]:
        return [
            self._map_show_interactive_table(row)
            for row in self._iter_show_rows_for_schema(
                object_kind=SnowflakeShowKind.INTERACTIVE_TABLES,
                db_name=db_name,
                schema_name=schema_name,
                page_limit=SHOW_COMMAND_MAX_PAGE_SIZE,
            )
        ]

    def _populate_table_definitions_from_show(
        self,
        tables: Dict[str, List[SnowflakeTable]],
        db_name: str,
        *,
        get_database_wide: Callable[[str], Optional[Dict[str, List[_ShowTableRowT]]]],
        get_per_schema: Callable[[str, str], List[_ShowTableRowT]],
        needs_definition: Callable[[SnowflakeTable], bool],
        apply_show_row: Callable[[SnowflakeTable, _ShowTableRowT], None],
        count_missing_from_show: bool,
        failure_message: str,
    ) -> None:
        try:
            with_definitions = get_database_wide(db_name)

            if with_definitions is None:
                with_definitions = {
                    schema_name: get_per_schema(db_name, schema_name)
                    for schema_name, table_list in tables.items()
                    if any(needs_definition(table) for table in table_list)
                }

            for schema_name, table_list in tables.items():
                for table in table_list:
                    if not needs_definition(table):
                        continue
                    show_list = with_definitions.get(schema_name, [])
                    matched = False
                    for show_row in show_list:
                        if show_row.name == table.name:
                            apply_show_row(table, show_row)
                            matched = True
                            break
                    if count_missing_from_show and not matched:
                        self.report.num_interactive_tables_missing_from_show += 1
        except Exception as e:
            self.report.warning(
                message=failure_message,
                context=db_name,
                exc=e,
            )

    def populate_dynamic_table_definitions(
        self, tables: Dict[str, List[SnowflakeTable]], db_name: str
    ) -> None:
        """Populate dynamic table definitions for tables that are marked as dynamic."""

        def apply_show_row(table: SnowflakeTable, show_dt: SnowflakeTable) -> None:
            if not isinstance(table, SnowflakeDynamicTable) or not isinstance(
                show_dt, SnowflakeDynamicTable
            ):
                return
            table.definition = show_dt.definition
            table.target_lag = show_dt.target_lag
            table.upstream_tables = show_dt.upstream_tables

        self._populate_table_definitions_from_show(
            tables,
            db_name,
            get_database_wide=self.get_dynamic_tables_with_definitions,
            get_per_schema=lambda db, schema: (
                self.get_dynamic_tables_for_schema_using_show(
                    db_name=db, schema_name=schema
                )
            ),
            needs_definition=_needs_definition,
            apply_show_row=apply_show_row,
            count_missing_from_show=False,
            failure_message="Failed to populate dynamic table definitions",
        )

    def _fetch_interactive_table_ddl(
        self, db_name: str, schema_name: str, table: SnowflakeInteractiveTable
    ) -> None:
        context = f"{db_name}.{schema_name}.{table.name}"
        try:
            cur = self.connection.query(
                SnowflakeQuery.get_table_ddl(db_name, schema_name, table.name)
            )
            if hasattr(cur, "fetchone"):
                row = cur.fetchone()
            else:
                row = cur[0] if cur else None
            if row is None and cur:
                row = next(iter(cur), None)
            ddl: Optional[str] = None
            if row:
                ddl = row.get("DDL") or row.get("ddl")
            if ddl:
                table.definition = ddl
            else:
                self.report.warning(
                    message="GET_DDL returned no definition for interactive table",
                    context=context,
                )
                self.report.num_interactive_tables_failed_get_ddl += 1
        except SnowflakePermissionError as e:
            self.report.warning(
                message="Failed to fetch DDL for interactive table",
                context=context,
                exc=e,
            )
            self.report.num_interactive_tables_failed_get_ddl += 1
        except snowflake_connector_errors.Error as e:
            self.report.warning(
                message="Failed to fetch DDL for interactive table",
                context=context,
                exc=e,
            )
            self.report.num_interactive_tables_failed_get_ddl += 1

    def populate_interactive_table_definitions(
        self, tables: Dict[str, List[SnowflakeTable]], db_name: str
    ) -> None:
        """Populate interactive table definitions from SHOW, with GET_DDL for the rest."""

        def apply_show_row(table: SnowflakeTable, show_it: SnowflakeTable) -> None:
            if not isinstance(table, SnowflakeInteractiveTable) or not isinstance(
                show_it, SnowflakeInteractiveTable
            ):
                return
            table.definition = show_it.definition
            table.target_lag = show_it.target_lag

        self._populate_table_definitions_from_show(
            tables,
            db_name,
            get_database_wide=self.get_interactive_tables_with_definitions,
            get_per_schema=lambda db, schema: (
                self.get_interactive_tables_for_schema_using_show(
                    db_name=db, schema_name=schema
                )
            ),
            needs_definition=_needs_interactive_show_definition,
            apply_show_row=apply_show_row,
            count_missing_from_show=True,
            failure_message="Failed to populate interactive table definitions",
        )

        for schema_name, table_list in tables.items():
            for table in table_list:
                # GET_DDL of a static interactive table has only the column list, no AS SELECT,
                # so it cannot yield lineage; static upstreams come from the query log CTAS.
                if (
                    isinstance(table, SnowflakeInteractiveTable)
                    and table.definition is None
                    and (table.is_dynamic or table.target_lag)
                ):
                    self._fetch_interactive_table_ddl(db_name, schema_name, table)

    def get_stages_for_schema(
        self, db_name: str, schema_name: str
    ) -> List[SnowflakeStage]:
        stages: List[SnowflakeStage] = []
        try:
            cur = self.connection.query(
                SnowflakeQuery.show_stages_for_schema(schema_name, db_name)
            )
            for stage in cur:
                stages.append(
                    SnowflakeStage(
                        name=stage["name"],
                        created=stage["created_on"],
                        owner=stage.get("owner", ""),
                        database_name=stage.get("database_name", db_name),
                        schema_name=stage.get("schema_name", schema_name),
                        comment=stage.get("comment"),
                        stage_type=SnowflakeStageType(
                            (stage.get("type") or "INTERNAL").upper()
                        ),
                        url=stage.get("url") or None,
                        cloud=stage.get("cloud") or None,
                        region=stage.get("region") or None,
                        storage_integration=stage.get("storage_integration") or None,
                        owner_role_type=stage.get("owner_role_type", "ROLE"),
                    )
                )
        except Exception as e:
            self.report.warning(
                message="Failed to get stages for schema",
                context=f"{db_name}.{schema_name}",
                exc=e,
            )
        return stages

    def get_tasks_for_schema(
        self, db_name: str, schema_name: str
    ) -> List[SnowflakeTask]:
        tasks: List[SnowflakeTask] = []
        try:
            cur = self.connection.query(
                SnowflakeQuery.show_tasks_for_schema(schema_name, db_name)
            )
            for task in cur:
                predecessors_raw = task.get("predecessors", "[]")
                if isinstance(predecessors_raw, str):
                    try:
                        predecessors = json.loads(predecessors_raw)
                    except (ValueError, TypeError) as pred_err:
                        self.report.warning(
                            message="Failed to parse task predecessors",
                            context=f"{db_name}.{schema_name}.{task.get('name')}: raw={predecessors_raw!r}",
                            exc=pred_err,
                        )
                        predecessors = []
                else:
                    predecessors = predecessors_raw if predecessors_raw else []

                tasks.append(
                    SnowflakeTask(
                        name=task["name"],
                        created=task["created_on"],
                        owner=task.get("owner", ""),
                        database_name=task.get("database_name", db_name),
                        schema_name=task.get("schema_name", schema_name),
                        comment=task.get("comment"),
                        warehouse=task.get("warehouse") or None,
                        schedule=task.get("schedule") or None,
                        predecessors=predecessors,
                        state=SnowflakeTaskState(
                            (task.get("state") or "SUSPENDED").upper()
                        ),
                        definition=task.get("definition", ""),
                        condition=task.get("condition") or None,
                        allow_overlapping_execution=task.get(
                            "allow_overlapping_execution", False
                        )
                        == "true"
                        or task.get("allow_overlapping_execution", False) is True,
                        owner_role_type=task.get("owner_role_type", "ROLE"),
                    )
                )
        except Exception as e:
            self.report.warning(
                message="Failed to get tasks for schema",
                context=f"{db_name}.{schema_name}",
                exc=e,
            )
        return tasks

    def get_pipes_for_schema(
        self, db_name: str, schema_name: str
    ) -> List[SnowflakePipe]:
        pipes: List[SnowflakePipe] = []
        try:
            cur = self.connection.query(
                SnowflakeQuery.show_pipes_for_schema(schema_name, db_name)
            )
            for pipe in cur:
                pipes.append(
                    SnowflakePipe(
                        name=pipe["name"],
                        created=pipe["created_on"],
                        owner=pipe.get("owner", ""),
                        database_name=pipe.get("database_name", db_name),
                        schema_name=pipe.get("schema_name", schema_name),
                        comment=pipe.get("comment"),
                        definition=pipe.get("definition", ""),
                        auto_ingest=pipe.get("auto_ingest", "false") == "true"
                        or pipe.get("auto_ingest", False) is True,
                        notification_channel=pipe.get("notification_channel") or None,
                        owner_role_type=pipe.get("owner_role_type", "ROLE"),
                    )
                )
        except Exception as e:
            self.report.warning(
                message="Failed to get pipes for schema",
                context=f"{db_name}.{schema_name}",
                exc=e,
            )
        return pipes
