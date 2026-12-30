import contextlib
import logging
import pathlib
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Dict,
    Iterable,
    List,
    Literal,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
)

from typing_extensions import TypedDict

from datahub.configuration.common import GraphError
from datahub.configuration.env_vars import LookupVersion
from datahub.emitter.mce_builder import (
    DEFAULT_ENV,
    make_dataset_urn_with_platform_instance,
)
from datahub.ingestion.api.closeable import Closeable
from datahub.ingestion.api.report import Report
from datahub.ingestion.graph.filters import dataset_key_filters
from datahub.ingestion.source.bigquery_v2.bigquery_audit import BigqueryTableIdentifier

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    SchemaFieldClass,
    SchemaMetadataClass,
    StatusClass,
)
from datahub.metadata.urns import DataPlatformUrn
from datahub.sql_parsing._models import _TableName as _TableName
from datahub.sql_parsing.sql_parsing_common import PLATFORMS_WITH_CASE_SENSITIVE_TABLES
from datahub.utilities.file_backed_collections import ConnectionWrapper, FileBackedDict
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.stats_collections import TopKDict
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path
from datahub.utilities.urns.urn import lowercased_urn

logger = logging.getLogger(__name__)

# A lightweight table schema: column -> type mapping.
SchemaInfo = Dict[str, str]


# Errors a GMS lookup can raise that a resolver records as a failed lookup
# instead of failing the run.
# OSError covers timeouts, connection and HTTP errors; ValueError covers JSON errors.
GMS_LOOKUP_ERRORS = (OSError, ValueError, KeyError, GraphError, AssertionError)

_CASINGS_CACHE_SIZE = 10_000


CasingRule = Literal[
    "exact_casing_with_schema",
    "only_casing",
    "only_casing_with_schema",
    "lowercase_casing",
    "no_casing_chosen",
]


@dataclass
class SchemaResolverReport(Report):
    """Report class for tracking SchemaResolver cache performance."""

    num_schema_cache_hits: int = 0
    num_schema_cache_misses: int = 0
    # v1 batch fetches by URN that failed; their URNs stay cached without a schema.
    num_v1_fetch_failures: int = 0

    lookup_version: LookupVersion = "v1"
    # How each v2 answer was decided, by rule name (see `_AliasLookup._pick`).
    v2_rule_counts: TopKDict[CasingRule, int] = field(
        default_factory=lambda: TopKDict(int)
    )
    num_v2_searches: int = 0
    num_v2_search_failures: int = 0
    # Shadow mode only: v2 errors, which v1's answer survives.
    num_v2_errors: int = 0

    # The counters below count each table once, as the SQL spells it, on its first
    # lookup that completes in a resolver; a resolver rebuilt for the same tables
    # counts them again.
    # Shadow only: tables compared, and where v2's answer differs from v1's: one
    # found a schema and the other did not, or both did on different URNs. Two
    # answers without a schema are no difference, whatever their URNs. Samples read
    # "v1_urn -> v2_urn (rule)". A table whose v1 fetch or v2 search failed is not
    # compared but counted in num_v2_comparisons_skipped.
    num_v2_comparisons: int = 0
    num_v2_found_v1_missed: int = 0
    v2_found_v1_missed: LossyList[str] = field(default_factory=LossyList)
    num_v1_found_v2_missed: int = 0
    v1_found_v2_missed: LossyList[str] = field(default_factory=LossyList)
    num_v2_picked_other_dataset: int = 0
    v2_picked_other_dataset: LossyList[str] = field(default_factory=LossyList)
    num_v2_comparisons_skipped: int = 0
    # Shadow and v2: v2 picked a casing without a schema while another casing
    # had one, also after a failed search. Samples read "sql_urn -> v2_urn (rule)".
    num_v2_picked_schemaless_over_schema: int = 0
    v2_picked_schemaless_over_schema: LossyList[str] = field(default_factory=LossyList)


class GraphQLSchemaField(TypedDict):
    fieldPath: str
    nativeDataType: str


class GraphQLSchemaMetadata(TypedDict):
    fields: List[GraphQLSchemaField]


class SchemaResolverInterface(Protocol):
    @property
    def platform(self) -> str: ...

    # Declared as a settable attribute (not a read-only property like `platform`)
    # because implementers assign it in __init__; a Protocol property would
    # install a read-only descriptor and break those assignments.
    platform_instance: Optional[str]

    def includes_temp_tables(self) -> bool: ...

    def temp_tables_cache_version(self) -> Optional[Tuple[int, int]]:
        """Asked only when `includes_temp_tables()`: a value that changes whenever
        this resolver may answer differently, or None if lineage parsed with it must
        not be cached."""
        return None

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]: ...

    def __hash__(self) -> int:
        # Mainly to make lru_cache happy in methods that accept a schema resolver.
        return id(self)


class SchemaResolver(Closeable, SchemaResolverInterface):
    def __init__(
        self,
        *,
        platform: str,
        platform_instance: Optional[str] = None,
        env: str = DEFAULT_ENV,
        graph: Optional["DataHubGraph"] = None,
        _cache_filename: Optional[pathlib.Path] = None,
        report: Optional[SchemaResolverReport] = None,
        keep_platform_instance_case: bool = False,
        lookup_version: LookupVersion = "v1",
    ):
        """Build through `make_schema_resolver`, which decides `lookup_version` for the run."""
        # Also supports platform with an urn prefix.
        self._platform = DataPlatformUrn(platform).platform_name
        self.platform_instance = platform_instance
        self.env = env
        # For sources that emit URNs with the platform_instance as configured, so a
        # URN synthesized for an unknown table matches theirs. Off by default:
        # sources that lowercase whole URNs expect the instance lowercased too.
        self._keep_platform_instance_case = keep_platform_instance_case

        self.graph = graph
        self.report = report if report is not None else SchemaResolverReport()
        # Shadow only: URNs whose v1 fetch failed, so their tables stay uncompared.
        self._v1_failed_urns: Set[str] = set()

        # Init cache, potentially restoring from a previous run. Without a filename
        # the connection uses a temp directory, removed on close.
        self._conn = ConnectionWrapper(filename=_cache_filename)
        self._schema_cache: FileBackedDict[Optional[SchemaInfo]] = FileBackedDict(
            shared_connection=self._conn,
            extra_columns={"is_missing": lambda v: v is None},
        )
        # {urn: {simplified field path: original field path}}, only for fields whose
        # paths differ (v2 paths). SchemaInfo keys are simplified for the SQL parser,
        # but a schemaField URN must use the dataset's real field path to join.
        self._original_field_paths: FileBackedDict[Dict[str, str]] = FileBackedDict(
            shared_connection=self._conn, tablename="original_field_paths"
        )

        self._lookup_version = lookup_version
        # A v1 resolver leaves a report shared with v2 resolvers as they set it.
        if self._lookup_version != "v1":
            self.report.lookup_version = self._lookup_version
        self._aliases = _AliasLookup(self) if self._lookup_version != "v1" else None
        self._registration_count = 0

    @property
    def platform(self) -> str:
        return self._platform

    @property
    def lookup_version(self) -> LookupVersion:
        return self._lookup_version

    def includes_temp_tables(self) -> bool:
        return False

    def get_urns(self) -> Set[str]:
        return {k for k, v in self._schema_cache.items() if v is not None}

    @property
    def closed(self) -> bool:
        """Whether the backing cache has been closed.

        A resolver can be shared with objects that did not create it and will
        not close it, so a borrower cannot infer this from its own state.
        """
        return self._schema_cache.closed

    def schema_count(self) -> int:
        return int(
            self._schema_cache.sql_query(
                f"SELECT COUNT(*) FROM {self._schema_cache.tablename} WHERE NOT is_missing"
            )[0][0]
        )

    def get_urn_for_table(
        self, table: _TableName, lower: bool = False, mixed: bool = False
    ) -> str:
        # TODO: Validate that this is the correct 2/3 layer hierarchy for the platform.

        table_name = ".".join(
            filter(None, [table.database, table.db_schema, table.table])
        )

        platform_instance = self.platform_instance

        if lower:
            table_name = table_name.lower()
            if not mixed:
                platform_instance = (
                    platform_instance.lower() if platform_instance else None
                )

        if self.platform == "bigquery":
            # Normalize shard numbers and other BigQuery weirdness.
            with contextlib.suppress(IndexError):
                table_name = BigqueryTableIdentifier.from_string_name(
                    table_name
                ).get_table_name()

        urn = make_dataset_urn_with_platform_instance(
            platform=self.platform,
            platform_instance=platform_instance,
            env=self.env,
            name=table_name,
        )
        return urn

    def get_urn_for_unresolved_table(self, table: _TableName) -> str:
        """The URN resolve_table returns for a table it has no schema for."""
        lower = self._prefers_urn_lower()
        return self.get_urn_for_table(
            table, lower=lower, mixed=lower and self._keep_platform_instance_case
        )

    def resolve_urn(self, urn: str) -> Tuple[str, Optional[SchemaInfo]]:
        schema_info = self._resolve_schema_info(urn)
        if schema_info:
            return urn, schema_info

        return urn, None

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        """Resolve a table to its URN and (best-effort) schema.

        Contract: the returned URN is **best-effort and always non-None** — on a
        cache/graph miss a *synthesized* URN is still returned. Callers deciding
        whether a table actually exists must test the ``SchemaInfo``, never
        ``urn is None``. ``SchemaInfo is None`` means no columns are known: in v1
        the table was not found in DataHub; in v2 it may also be a stored table
        without a schema.
        """
        if self._lookup_version == "v1":
            return self._resolve_table_v1(table)
        assert self._aliases is not None
        if self._lookup_version == "v2":
            return self._aliases.resolve_table(table)
        return self._resolve_table_shadow(self._aliases, table)

    def _resolve_table_shadow(
        self, aliases: "_AliasLookup", table: _TableName
    ) -> Tuple[str, Optional[SchemaInfo]]:
        """v1's answer; v2 runs alongside only to fill the report."""
        answer = self._resolve_table_v1(table)
        # Broad on purpose: the SQL parser turns an exception here into a parse
        # error, which would drop v1's lineage.
        try:
            aliases.resolve_table(table, v1_answer=answer)
        except Exception as e:
            self.report.num_v2_errors += 1
            logger.warning(
                f"SchemaResolver lookup v2 failed for {answer[0]} in shadow mode "
                f"({type(e).__name__}): {e}. Keeping v1's answer.",
                exc_info=self.report.num_v2_errors == 1,
            )
        return answer

    def _v1_candidate_urns(self, table: _TableName) -> List[str]:
        urn = self.get_urn_for_table(table)
        urn_lower = self.get_urn_for_table(table, lower=True)
        # Our treatment of platform instances when lowercasing urns
        # is inconsistent. In some places (e.g. Snowflake), we lowercase
        # the table names but not the platform instance. In other places
        # (e.g. Databricks), we lowercase everything because it happens
        # via the automatic lowercasing helper.
        # See https://github.com/datahub-project/datahub/pull/8928.
        # While we have this sort of inconsistency, we should also
        # check the mixed case urn, as a last resort.
        urn_mixed = self.get_urn_for_table(table, lower=True, mixed=True)

        urns_to_try = [urn]
        if urn_lower != urn:
            urns_to_try.append(urn_lower)
        if urn_mixed not in {urn, urn_lower}:
            urns_to_try.append(urn_mixed)
        return urns_to_try

    def _v1_fetch_failed(self, table: _TableName) -> bool:
        return any(
            urn in self._v1_failed_urns for urn in self._v1_candidate_urns(table)
        )

    def _resolve_table_v1(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        urns_to_try = self._v1_candidate_urns(table)
        for candidate_urn in urns_to_try:
            if candidate_urn in self._schema_cache:
                schema_info = self._schema_cache[candidate_urn]
                if schema_info is not None:
                    self._track_cache_hit()
                    return candidate_urn, schema_info

        if self.graph:
            # Skip URNs already in cache (None entries included) to avoid repeated API calls.
            urns_to_fetch = [u for u in urns_to_try if u not in self._schema_cache]

            if urns_to_fetch:
                try:
                    entity_results = self.graph.get_entities(
                        entity_name="dataset",
                        urns=urns_to_fetch,
                        aspects=[SchemaMetadataClass.ASPECT_NAME],
                        with_system_metadata=False,
                    )

                    for fetch_urn in urns_to_fetch:
                        schema_metadata: Optional[SchemaMetadataClass] = None

                        if fetch_urn in entity_results:
                            entity_aspects = entity_results[fetch_urn]
                            if SchemaMetadataClass.ASPECT_NAME in entity_aspects:
                                aspect_value, _ = entity_aspects[
                                    SchemaMetadataClass.ASPECT_NAME
                                ]
                                if isinstance(aspect_value, SchemaMetadataClass):
                                    schema_metadata = aspect_value

                        self.add_schema_metadata_from_fetch(fetch_urn, schema_metadata)

                except GMS_LOOKUP_ERRORS as e:
                    self.report.num_v1_fetch_failures += 1
                    if self._lookup_version == "shadow":
                        self._v1_failed_urns.update(urns_to_fetch)
                    logger.warning(
                        f"Batch schema fetch failed ({type(e).__name__}): {e}. "
                        f"Caching {len(urns_to_fetch)} URN(s) as None to avoid repeated lookups.",
                        exc_info=True,
                    )
                    for fetch_urn in urns_to_fetch:
                        self._save_to_cache(fetch_urn, None)

            for candidate_urn in urns_to_try:
                schema_info = self._schema_cache.get(candidate_urn)
                if schema_info is not None:
                    self._track_cache_hit()
                    return candidate_urn, schema_info

        logger.debug(
            f"Schema resolution failed for table {table}. Tried URNs: {urns_to_try}"
        )
        self._track_cache_miss()

        return self.get_urn_for_unresolved_table(table), None

    def register_urn(self, urn: str) -> None:
        """Record `urn` as stored in DataHub, with or without a schema: one of the
        casings v2 picks from."""
        if self._aliases is not None:
            self._aliases.register(urn)
        # Last, so that a parse on another thread cannot store an answer from before
        # this registration under the new count.
        self._registration_count += 1

    @property
    def registration_count(self) -> int:
        """Grows with every dataset registered or schema fetched by URN, which can change
        what a table resolves to. Schemas fetched by `resolve_table` itself don't count:
        they only record the answer it already gave."""
        return self._registration_count

    def resolve_table_parts(
        self,
        *,
        database: Optional[str],
        db_schema: Optional[str],
        table: str,
    ) -> Tuple[str, Optional[SchemaInfo]]:
        """Resolve catalog/schema/table parts to a URN without importing _TableName.

        Same contract as :meth:`resolve_table`: the URN is always non-None
        (synthesized on a miss); test the returned ``SchemaInfo`` (2nd element)
        to tell whether the table was actually found.
        """
        return self.resolve_table(
            _TableName(database=database, db_schema=db_schema, table=table)
        )

    def _prefers_urn_lower(self) -> bool:
        return self.platform not in PLATFORMS_WITH_CASE_SENSITIVE_TABLES

    def get_original_field_paths(self, urn: str) -> Dict[str, str]:
        """{simplified field path: original field path} for the fields of `urn`
        whose stored path differs from its simplified form (e.g. v2 paths). Fields
        absent from the result use the simplified path as-is."""
        return self._original_field_paths.get(urn) or {}

    def has_urn(self, urn: str) -> bool:
        return self._schema_cache.get(urn) is not None

    def _track_cache_hit(self) -> None:
        self.report.num_schema_cache_hits += 1

    def _track_cache_miss(self) -> None:
        self.report.num_schema_cache_misses += 1

    def _resolve_schema_info(self, urn: str) -> Optional[SchemaInfo]:
        if urn in self._schema_cache:
            return self._schema_cache[urn]

        # TODO: For bigquery partitioned tables, add the pseudo-column _PARTITIONTIME
        # or _PARTITIONDATE where appropriate.

        if self.graph:
            aspect, soft_deleted = self._fetch_schema_metadata(self.graph, urn)
            if aspect:
                schema_info, original_paths = _schema_info_and_original_paths(
                    aspect.fields, urn
                )
                if schema_info:
                    self._save_to_cache(urn, schema_info, original_paths)
                    # The casing search skips soft-deleted datasets, so v2 does too.
                    if not soft_deleted:
                        self.register_urn(urn)
                    else:
                        # Shadow mode answers with v1, which does use this schema.
                        self._registration_count += 1
                    return schema_info

        self._save_to_cache(urn, None)
        return None

    def _fetch_schema_metadata(
        self, graph: "DataHubGraph", urn: str
    ) -> Tuple[Optional[SchemaMetadataClass], bool]:
        """(schemaMetadata, soft-deleted) of `urn`. v1 does not need the status."""
        if self._aliases is None:
            return graph.get_aspect(urn, SchemaMetadataClass), False
        aspects = graph.get_entities(
            entity_name="dataset",
            urns=[urn],
            aspects=[SchemaMetadataClass.ASPECT_NAME, StatusClass.ASPECT_NAME],
        ).get(urn, {})
        schema_metadata, _ = aspects.get(SchemaMetadataClass.ASPECT_NAME, (None, None))
        status, _ = aspects.get(StatusClass.ASPECT_NAME, (None, None))
        return (
            schema_metadata
            if isinstance(schema_metadata, SchemaMetadataClass)
            else None,
            isinstance(status, StatusClass) and status.removed,
        )

    def add_schema_metadata(
        self, urn: str, schema_metadata: SchemaMetadataClass
    ) -> None:
        self._save_to_cache(
            urn, *_schema_info_and_original_paths(schema_metadata.fields, urn)
        )
        self.register_urn(urn)

    def add_schema_metadata_from_fetch(
        self, urn: str, schema_metadata: Optional[SchemaMetadataClass]
    ) -> None:
        # Always stores a result (including None) to prevent repeated API calls
        # for schemas not found in DataHub. Not a registration: v1's own lookup
        # stays out of the casings v2 picks from.
        if schema_metadata is not None:
            self._save_to_cache(
                urn, *_schema_info_and_original_paths(schema_metadata.fields, urn)
            )
        else:
            self._save_to_cache(urn, None)

    def add_raw_schema_info(self, urn: str, schema_info: SchemaInfo) -> None:
        self._save_to_cache(urn, schema_info)
        self.register_urn(urn)

    def add_graphql_schema_metadata(
        self, urn: str, schema_metadata: GraphQLSchemaMetadata
    ) -> None:
        self._save_to_cache(
            urn, *_graphql_schema_info_and_original_paths(schema_metadata, urn)
        )
        self.register_urn(urn)

    def with_temp_tables(
        self, temp_tables: Dict[str, Optional[List[SchemaFieldClass]]]
    ) -> SchemaResolverInterface:
        extra_schemas = {
            urn: (
                _convert_schema_field_list_to_info(fields)
                if fields is not None
                else None
            )
            for urn, fields in temp_tables.items()
        }

        return _SchemaResolverWithExtras(
            base_resolver=self, extra_schemas=extra_schemas
        )

    def _save_to_cache(
        self,
        urn: str,
        schema_info: Optional[SchemaInfo],
        original_field_paths: Optional[Dict[str, str]] = None,
    ) -> None:
        self._schema_cache[urn] = schema_info
        if original_field_paths:
            self._original_field_paths[urn] = original_field_paths
        else:
            # One DELETE, rather than a lookup followed by a DELETE.
            with contextlib.suppress(KeyError):
                del self._original_field_paths[urn]

    @classmethod
    def convert_graphql_schema_metadata_to_info(
        cls, schema: GraphQLSchemaMetadata
    ) -> SchemaInfo:
        return _graphql_schema_info_and_original_paths(schema)[0]

    def close(self) -> None:
        # Closes (and flushes) both dicts; a temp-directory connection is removed.
        self._conn.close()


class _TableCasings(TypedDict):
    """Every casing of one table found so far, keyed by its lowercased URN."""

    # Spellings registered in this run or returned by the GMS search, first-seen
    # first, without duplicates.
    urns: List[str]
    # GMS was asked for this table's casings. A failed search counts too, so it is
    # not repeated in the run.
    searched: bool
    # That search failed, so v2 decided on this run's registrations only.
    search_failed: bool
    # Spellings, as the SQL writes them, already counted in the per-table report
    # counters.
    counted: List[str]


class _AliasLookup:
    """v2: searches DataHub's dataset aliases once for every dataset stored under a
    table's lowercased URN, then picks one of those casings, or one registered in
    this run, by the casing rules (see `_pick`)."""

    def __init__(self, store: SchemaResolver) -> None:
        self._store = store
        self._table_casings: FileBackedDict[_TableCasings] = FileBackedDict(
            shared_connection=store._conn,
            tablename="table_casings",
            cache_max_size=_CASINGS_CACHE_SIZE,
        )
        # Shadow keeps the search's schemas here, out of v1's cache, so v1 answers
        # and fetches as it would with v2 off.
        self._shadow_schemas: Optional[FileBackedDict[Optional[SchemaInfo]]] = (
            FileBackedDict(shared_connection=store._conn, tablename="shadow_schemas")
            if store.lookup_version == "shadow"
            else None
        )

    def register(self, urn: str) -> None:
        key = lowercased_urn(urn)
        if key is not None:
            self._add_casings(key, [urn])

    def resolve_table(
        self,
        table: _TableName,
        v1_answer: Optional[Tuple[str, Optional[SchemaInfo]]] = None,
    ) -> Tuple[str, Optional[SchemaInfo]]:
        """With `v1_answer` (shadow), also reports where v2's answer differs."""
        exact = self._store.get_urn_for_table(table)
        key = lowercased_urn(exact)
        assert key is not None, exact
        casings = self._table_casings.get(key)
        # Once per key, and not when the exact spelling is registered with a
        # schema, since rule 1 picks it anyway. Before a search every casing was
        # registered in this run.
        if (
            self._store.graph is not None
            and not (casings is not None and casings["searched"])
            and not (
                casings is not None
                and exact in casings["urns"]
                and self._schema(exact) is not None
            )
        ):
            self._search(key)
        urn, schema, rule, passed_over_schema = self._pick(table, key, exact)
        report = self._store.report
        report.v2_rule_counts[rule] += 1
        casings = self._table_casings.get(key)
        if casings is None or exact not in casings["counted"]:
            self._add_casings(key, counted=[exact])
            if passed_over_schema:
                report.num_v2_picked_schemaless_over_schema += 1
                report.v2_picked_schemaless_over_schema.append(
                    f"{exact} -> {urn} ({rule})"
                )
            if v1_answer is not None:
                v1_urn, v1_schema = v1_answer
                # A failure on either side would show as a difference v2 did not make.
                if (casings is not None and casings["search_failed"]) or (
                    v1_schema is None and self._store._v1_fetch_failed(table)
                ):
                    report.num_v2_comparisons_skipped += 1
                else:
                    report.num_v2_comparisons += 1
                    self._report_difference(
                        v1_urn=v1_urn,
                        v1_schema=v1_schema,
                        urn=urn,
                        schema=schema,
                        rule=rule,
                    )
        return urn, schema

    def _report_difference(
        self,
        *,
        v1_urn: str,
        v1_schema: Optional[SchemaInfo],
        urn: str,
        schema: Optional[SchemaInfo],
        rule: CasingRule,
    ) -> None:
        report = self._store.report
        sample = f"{v1_urn} -> {urn} ({rule})"
        if v1_schema is None:
            if schema is not None:
                report.num_v2_found_v1_missed += 1
                report.v2_found_v1_missed.append(sample)
        elif schema is None:
            report.num_v1_found_v2_missed += 1
            report.v1_found_v2_missed.append(sample)
        elif urn != v1_urn:
            report.num_v2_picked_other_dataset += 1
            report.v2_picked_other_dataset.append(sample)

    def _pick(
        self, table: _TableName, key: str, exact: str
    ) -> Tuple[str, Optional[SchemaInfo], CasingRule, bool]:
        """(urn, schema, rule, passed over a schema) for one of the stored casings
        of `table`: those registered in this run and those GMS returned for `key`.
        The first rule that matches wins:

        1. exact: the spelling in the SQL, if it has a schema.
        2. only casing: the only stored casing, even without a schema. (*)
        3. only casing with schema: the only stored casing that has a schema. (*)
        4. lowercase: the lowercase spelling, one with a schema first. Without a
           schema only where (*) applies, as v1 would return it.
        5. none: the miss URN. A URN that points at nothing can be repaired later,
           a wrong real table cannot.

        (*) Not on platforms where another case is another table (BigQuery, DB2).

        A casing GMS returns counts as much as one this run registered, so a search
        hit can win over a registered casing.
        """
        store = self._store
        casings = self._table_casings.get(key)
        stored = casings["urns"] if casings is not None else []
        schemas = {urn: self._schema(urn) for urn in stored}
        with_schema = [urn for urn in stored if schemas[urn] is not None]
        case_insensitive = store._prefers_urn_lower()

        if schemas.get(exact) is not None:
            return exact, schemas[exact], "exact_casing_with_schema", False

        if case_insensitive and len(stored) == 1:
            return stored[0], schemas[stored[0]], "only_casing", False
        if case_insensitive and len(with_schema) == 1:
            only = with_schema[0]
            return only, schemas[only], "only_casing_with_schema", False

        # The recipe's instance spelling first (unlike v1), then the lowercased
        # instance, then `key`. v1 escapes a comma as `%2C`, `key` as `%2c`.
        lowercase_spellings = dict.fromkeys(
            (
                store.get_urn_for_table(table, lower=True, mixed=True),
                store.get_urn_for_table(table, lower=True),
                key,
            )
        )
        lowercase = [urn for urn in lowercase_spellings if urn in schemas]
        for urn in lowercase:
            if schemas[urn] is not None:
                return urn, schemas[urn], "lowercase_casing", False
        if case_insensitive and lowercase:
            return lowercase[0], None, "lowercase_casing", bool(with_schema)

        unresolved = store.get_urn_for_unresolved_table(table)
        return unresolved, None, "no_casing_chosen", False

    def _search(self, key: str) -> None:
        """Ask GMS once for every stored casing of `key`, with its schema."""
        store = self._store
        assert store.graph is not None
        store.report.num_v2_searches += 1
        try:
            results = list(
                store.graph._bulk_fetch_dataset_schemas(
                    extra_or_filters=dataset_key_filters(key)
                )
            )
        except GMS_LOOKUP_ERRORS as e:
            store.report.num_v2_search_failures += 1
            logger.warning(
                f"Casing search failed for {key} ({type(e).__name__}): {e}. "
                "Deciding on the casings registered in this run.",
                exc_info=store.report.num_v2_search_failures == 1,
            )
            self._add_casings(key, searched=True, search_failed=True)
            return

        for urn, schema_metadata in results:
            # A schema registered by this run, or fetched by URN, wins; a None
            # cached by a failed or empty fetch does not.
            if schema_metadata is None or store._schema_cache.get(urn) is not None:
                continue
            schema_info, original_paths = _graphql_schema_info_and_original_paths(
                schema_metadata, urn
            )
            if self._shadow_schemas is not None:
                self._shadow_schemas[urn] = schema_info
            else:
                store._save_to_cache(urn, schema_info, original_paths)
        self._add_casings(key, [urn for urn, _ in results], searched=True)

    def _add_casings(
        self,
        key: str,
        urns: Sequence[str] = (),
        searched: bool = False,
        search_failed: bool = False,
        counted: Sequence[str] = (),
    ) -> None:
        casings = self._table_casings.get(key) or _TableCasings(
            urns=[], searched=False, search_failed=False, counted=[]
        )
        merged = _TableCasings(
            urns=list(dict.fromkeys([*casings["urns"], *urns])),
            searched=searched or casings["searched"],
            search_failed=search_failed or casings["search_failed"],
            counted=list(dict.fromkeys([*casings["counted"], *counted])),
        )
        # Writing only on change keeps unchanged entries out of SQLite.
        if merged != casings:
            self._table_casings[key] = merged

    def _schema(self, urn: str) -> Optional[SchemaInfo]:
        schema_info = self._store._schema_cache.get(urn)
        if schema_info is None and self._shadow_schemas is not None:
            schema_info = self._shadow_schemas.get(urn)
        return schema_info


class _SchemaResolverWithExtras(SchemaResolverInterface):
    def __init__(
        self,
        base_resolver: SchemaResolver,
        extra_schemas: Dict[str, Optional[SchemaInfo]],
        cache_lineage: bool = False,
    ):
        """`cache_lineage` is for a resolver reused across queries. One built per query
        would never hit the cache, only fill it."""
        self._base_resolver = base_resolver
        self._extra_schemas = extra_schemas
        self._cache_lineage = cache_lineage
        self._extra_schemas_version = 0
        self.platform_instance = base_resolver.platform_instance

    @property
    def platform(self) -> str:
        return self._base_resolver.platform

    def includes_temp_tables(self) -> bool:
        return True

    def temp_tables_cache_version(self) -> Optional[Tuple[int, int]]:
        if not self._cache_lineage:
            return None
        return self._extra_schemas_version, self._base_resolver.registration_count

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        urn = self._base_resolver.get_urn_for_unresolved_table(table)
        if urn in self._extra_schemas:
            # Track cache hit for extra schemas
            self._base_resolver._track_cache_hit()
            return urn, self._extra_schemas[urn]
        return self._base_resolver.resolve_table(table)

    def add_temp_tables(
        self, temp_tables: Dict[str, Optional[List[SchemaFieldClass]]]
    ) -> None:
        changed = False
        for urn, fields in temp_tables.items():
            schema_info = (
                _convert_schema_field_list_to_info(fields)
                if fields is not None
                else None
            )
            if urn not in self._extra_schemas or not _same_schema(
                self._extra_schemas[urn], schema_info
            ):
                self._extra_schemas[urn] = schema_info
                changed = True
        # Re-running the statement that creates a temp table usually infers the same
        # schema, so cached lineage stays valid.
        if changed:
            self._extra_schemas_version += 1


def _same_schema(a: Optional[SchemaInfo], b: Optional[SchemaInfo]) -> bool:
    # Unlike dict equality, compares column order, which `SELECT *` lineage follows.
    if a is None or b is None:
        return a is b
    return list(a.items()) == list(b.items())


def _column_rank(field_path: str) -> Tuple[int, bool, str]:
    # Lower ranks first: fewest [type=...] segments (the column, not a union
    # member), then value fields before Kafka key fields, then lexicographic.
    return (field_path.count("[type="), "[key=True]" in field_path, field_path)


def _simple_to_original_paths(
    fields: Iterable[Tuple[str, str]],
    urn: Optional[str] = None,
) -> Tuple[SchemaInfo, Dict[str, str]]:
    """Build the SchemaInfo (simplified path -> native type) and the
    simplified -> original field path map in one pass over (fieldPath, native type).

    A union column simplifies to the same path as each of its members (e.g.
    `[type=union].u`, `[type=union].[type=int].u`, `[type=union].[type=string].u`
    all become `u`), and a Kafka key field can share its name with a value field.
    The candidate with the lowest `_column_rank` wins: fewest `[type=...]`
    segments (the union column itself), then a value field over a key field,
    then lexicographic order. This is a total order, so the result does not
    depend on field order, which sources that sort fields by fieldPath change. A
    plain (v1) path has no segments and so always wins, and is then dropped from
    the map because it needs no translation."""
    schema_info: SchemaInfo = {}
    candidates: Dict[str, str] = {}
    for field_path, native_type in fields:
        simple = get_simple_field_path_from_v2_field_path(field_path)
        # TODO: We can't generate lineage to columns nested within structs yet.
        if "." in simple:
            continue
        # The actual types are more of a "nice to have".
        schema_info[simple] = native_type or "str"
        current = candidates.get(simple)
        if current is None:
            candidates[simple] = field_path
            continue
        if current == field_path:
            continue
        winner = min(current, field_path, key=_column_rank)
        logger.debug(
            f"Field paths {current!r} and {field_path!r} of {urn} both simplify to "
            f"{simple!r}; using {winner!r}"
        )
        candidates[simple] = winner
    return schema_info, {k: v for k, v in candidates.items() if k != v}


def _schema_info_and_original_paths(
    schema_fields: Iterable[SchemaFieldClass], urn: Optional[str] = None
) -> Tuple[SchemaInfo, Dict[str, str]]:
    return _simple_to_original_paths(
        ((col.fieldPath, col.nativeDataType) for col in schema_fields), urn
    )


def _graphql_schema_info_and_original_paths(
    schema: GraphQLSchemaMetadata, urn: Optional[str] = None
) -> Tuple[SchemaInfo, Dict[str, str]]:
    return _simple_to_original_paths(
        ((field["fieldPath"], field["nativeDataType"]) for field in schema["fields"]),
        urn,
    )


def _convert_schema_field_list_to_info(
    schema_fields: List[SchemaFieldClass],
) -> SchemaInfo:
    return _schema_info_and_original_paths(schema_fields)[0]


@dataclass(frozen=True)
class ColumnMatch:
    """A resolved schema column, or the input unchanged when nothing settled it."""

    column: str
    ambiguous: bool = False


def match_column_to_schema(schema_info: SchemaInfo, column: str) -> ColumnMatch:
    """The schema column `column` names, mirroring ``_pick_match`` on the URN path.

    Exact wins, then a lone candidate, then the lowercase casing; a collision none of
    those settles is left alone rather than guessed at.
    """
    if column in schema_info:
        return ColumnMatch(column)
    candidates = [c for c in schema_info if c.lower() == column.lower()]
    if len(candidates) == 1:
        return ColumnMatch(candidates[0])
    for candidate in candidates:
        if candidate == candidate.lower():
            return ColumnMatch(candidate)
    return ColumnMatch(column, ambiguous=len(candidates) > 1)


def match_columns_to_schema(
    schema_info: SchemaInfo, input_columns: List[str]
) -> List[str]:
    """Reconcile `input_columns`, one output per input.

    An output is not necessarily a schema column: an unmatched one, and one the schema
    holds under several casings that nothing settles, are both echoed back unchanged.
    """
    return [match_column_to_schema(schema_info, c).column for c in input_columns]
