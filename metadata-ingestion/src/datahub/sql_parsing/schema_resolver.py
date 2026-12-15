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
    Set,
    Tuple,
)

from typing_extensions import TypedDict

from datahub.configuration.common import GraphError
from datahub.configuration.env_vars import get_schema_resolver_v2_mode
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
from datahub.metadata.schema_classes import SchemaFieldClass, SchemaMetadataClass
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
_GMS_LOOKUP_ERRORS = (OSError, ValueError, KeyError, GraphError, AssertionError)

# Keys whose casings a resolver keeps in memory before spilling to SQLite.
_CASINGS_CACHE_SIZE = 10_000

# "shadow": v2 runs alongside v1, and v1 answers.
SchemaResolverVersion = Literal["v1", "v2", "shadow"]

# The rule that decided a v2 answer, as named in the report.
CasingRule = Literal[
    "exact_casing_with_schema",
    "only_casing",
    "only_casing_with_schema",
    "lowercase_casing",
    "no_casing_chosen",
]


@dataclass(frozen=True)
class _CasingChoice:
    urn: str
    schema: Optional[SchemaInfo]
    rule: CasingRule
    # A stored casing without a schema, chosen while another casing has one.
    passed_over_schema: bool = False


@dataclass
class SchemaResolverReport(Report):
    """Report class for tracking SchemaResolver cache performance."""

    num_schema_cache_hits: int = 0
    num_schema_cache_misses: int = 0

    resolver_version: SchemaResolverVersion = "v1"
    # How each v2 answer was decided, by rule name (see `_choose_casing`).
    v2_rule_counts: TopKDict[CasingRule, int] = field(
        default_factory=lambda: TopKDict(int)
    )
    num_v2_searches: int = 0
    num_v2_search_failures: int = 0
    # Shadow mode only: v2 errors, which v1's answer survives.
    num_v2_errors: int = 0

    # Counted once per table as the SQL spells it, from its first lookup in a
    # resolver; a resolver rebuilt for the same tables counts them again.
    # A table under a key whose search failed is left out; a failed key is not
    # searched again in the run. Samples read "v1_urn -> v2_urn (rule)".
    # Shadow only: where v2's answer differs from v1's.
    num_v2_found_v1_missed: int = 0
    v2_found_v1_missed: LossyList[str] = field(default_factory=LossyList)
    num_v1_found_v2_missed: int = 0
    v1_found_v2_missed: LossyList[str] = field(default_factory=LossyList)
    num_v2_picked_other_dataset: int = 0
    v2_picked_other_dataset: LossyList[str] = field(default_factory=LossyList)
    # Shadow and v2: v2 picked a casing without a schema while another casing
    # had one.
    num_v2_picked_schemaless_over_schema: int = 0
    v2_picked_schemaless_over_schema: LossyList[str] = field(default_factory=LossyList)


class CasingEntry(TypedDict):
    """A table's casings, first-seen and without duplicates, and whether GMS was
    already asked for them (successfully or not; it is not asked again)."""

    urns: List[str]
    searched: bool


def schema_resolver_version(graph: Optional["DataHubGraph"]) -> SchemaResolverVersion:
    """The version a resolver for `graph` runs: the env var's, once the aliases
    backfill has succeeded on `graph`. Without a graph there is no marker to read,
    so the env var alone decides.

    An unreadable marker fails the run with v2 on, so a run never silently switches
    version; in shadow, where v1 answers either way, it runs v1 with a warning.
    """
    mode = get_schema_resolver_v2_mode()
    if mode == "false":
        return "v1"
    if graph is None:
        return "shadow" if mode == "shadow" else "v2"
    try:
        ready = graph.dataset_aliases_ready()
    except _GMS_LOOKUP_ERRORS as e:
        if mode == "shadow":
            logger.warning(
                "DATAHUB_SCHEMA_RESOLVER_V2 is shadow, but the dataset aliases "
                f"backfill marker could not be read from DataHub ({e}). Running v1 "
                "alone: this run has no v2 comparison.",
                exc_info=True,
            )
            return "v1"
        raise GraphError(
            "DATAHUB_SCHEMA_RESOLVER_V2 is set, but the dataset aliases backfill "
            f"marker could not be read from DataHub: {e}"
        ) from e
    if not ready:
        logger.warning(
            f"DATAHUB_SCHEMA_RESOLVER_V2 is {mode}, but the dataset-aliases-v1 "
            "backfill has not succeeded on this DataHub. Running SchemaResolver v1."
        )
        return "v1"
    return "shadow" if mode == "shadow" else "v2"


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
        version: Optional[SchemaResolverVersion] = None,
    ):
        """`version` lets a graph-less resolver follow the pipeline's graph; None
        decides from `graph` (see `schema_resolver_version`)."""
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

        # Decided once and never changed, so a table gets one answer for the run.
        self._version = schema_resolver_version(graph) if version is None else version
        # A v1 resolver leaves a report shared with v2 resolvers as they set it.
        if self._version != "v1":
            self.report.resolver_version = self._version
        # {lowercased_urn: CasingEntry}; only exists when v2 runs.
        self._casings: Optional[FileBackedDict[CasingEntry]] = (
            FileBackedDict(
                shared_connection=self._conn,
                tablename="casings",
                cache_max_size=_CASINGS_CACHE_SIZE,
            )
            if self._version != "v1"
            else None
        )
        # Shadow keeps the search's schemas here, out of v1's cache, so v1 answers
        # and fetches as it would with v2 off.
        self._shadow_schema_cache: Optional[FileBackedDict[Optional[SchemaInfo]]] = (
            FileBackedDict(shared_connection=self._conn, tablename="v2_schema_cache")
            if self._version == "shadow"
            else None
        )
        # Tables already counted in the report's per-table v2 counters.
        self._v2_reported: Optional[FileBackedDict[bool]] = (
            FileBackedDict(
                shared_connection=self._conn,
                tablename="v2_reported",
                cache_max_size=_CASINGS_CACHE_SIZE,
            )
            if self._version != "v1"
            else None
        )
        # Keys whose last search failed; their tables stay out of those counters.
        self._v2_failed_keys: Set[str] = set()

    @property
    def platform(self) -> str:
        return self._platform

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
        if self._version == "v1":
            return self._resolve_table_v1(table)
        if self._version == "shadow":
            return self._resolve_table_shadow(table)
        urn, schema_info, _, _ = self._resolve_table_v2(table)
        if schema_info is not None:
            self._track_cache_hit()
        else:
            self._track_cache_miss()
        return urn, schema_info

    def _resolve_table_shadow(
        self, table: _TableName
    ) -> Tuple[str, Optional[SchemaInfo]]:
        """v1's answer; v2 runs alongside only to fill the report."""
        v1_urn, v1_schema = self._resolve_table_v1(table)
        # Broad on purpose: the SQL parser turns an exception here into a parse
        # error, which would drop v1's lineage.
        try:
            v2_urn, _, rule, first_lookup = self._resolve_table_v2(table)
            if first_lookup:
                self._report_shadow_difference(v1_urn, v1_schema, v2_urn, rule)
        except Exception as e:
            logger.warning(
                f"SchemaResolver v2 failed for {v1_urn} in shadow mode "
                f"({type(e).__name__}): {e}. Keeping v1's answer.",
                exc_info=True,
            )
            self.report.num_v2_errors += 1
        return v1_urn, v1_schema

    def _report_shadow_difference(
        self,
        v1_urn: str,
        v1_schema: Optional[SchemaInfo],
        v2_urn: str,
        rule: CasingRule,
    ) -> None:
        sample = f"{v1_urn} -> {v2_urn} ({rule})"
        v2_found = rule != "no_casing_chosen"
        if v1_schema is None:
            if v2_found and v2_urn != v1_urn:
                self.report.num_v2_found_v1_missed += 1
                self.report.v2_found_v1_missed.append(sample)
        elif not v2_found:
            self.report.num_v1_found_v2_missed += 1
            self.report.v1_found_v2_missed.append(sample)
        elif v2_urn != v1_urn:
            self.report.num_v2_picked_other_dataset += 1
            self.report.v2_picked_other_dataset.append(sample)

    def _first_v2_lookup(self, exact: str) -> bool:
        """Whether `exact` is counted in the per-table counters for the first time;
        marks it counted."""
        assert self._v2_reported is not None
        if exact in self._v2_reported:
            return False
        self._v2_reported[exact] = True
        return True

    def _resolve_table_v1(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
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

                except _GMS_LOOKUP_ERRORS as e:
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
            f"Schema resolution failed for table {table}. Tried URNs: "
            f"primary={urn}, lower={urn_lower}, mixed={urn_mixed}"
        )
        self._track_cache_miss()

        return self.get_urn_for_unresolved_table(table), None

    def _resolve_table_v2(
        self, table: _TableName
    ) -> Tuple[str, Optional[SchemaInfo], CasingRule, bool]:
        """(urn, schema, deciding rule, first lookup of `table`), chosen by
        `_choose_casing`."""
        exact = self.get_urn_for_table(table)
        key = lowercased_urn(exact)
        assert key is not None, exact
        if self.graph is not None and self._needs_search(key, exact):
            if self._search_key(key):
                self._v2_failed_keys.discard(key)
            else:
                self._v2_failed_keys.add(key)
        choice = self._choose_casing(table, key, exact)
        self.report.v2_rule_counts[choice.rule] += 1
        # After a failed search v2 decides on this run's registrations only, so
        # the key's tables stay out of the counters unless a later search for it
        # succeeds (only MicroStrategy's eviction searches a key again).
        first_lookup = key not in self._v2_failed_keys and self._first_v2_lookup(exact)
        if first_lookup and choice.passed_over_schema:
            self.report.num_v2_picked_schemaless_over_schema += 1
            self.report.v2_picked_schemaless_over_schema.append(
                f"{exact} -> {choice.urn} ({choice.rule})"
            )
        return choice.urn, choice.schema, choice.rule, first_lookup

    def _needs_search(self, key: str, exact: str) -> bool:
        """Whether to ask GMS for the casings of `key`: once per key, and not when
        the exact spelling already has a schema, since rule 1 picks it anyway."""
        assert self._casings is not None
        entry = self._casings.get(key)
        if entry is None:
            return True
        if entry["searched"]:
            return False
        return not (exact in entry["urns"] and self._v2_schema(exact) is not None)

    def _choose_casing(self, table: _TableName, key: str, exact: str) -> _CasingChoice:
        """Pick one of the stored casings of `table`: those registered in this run
        and those GMS returned for `key`. The first rule that matches wins:

        1. exact: the spelling in the SQL, if it has a schema.
        2. only casing: the only stored casing, even without a schema. (*)
        3. only casing with schema: the only stored casing that has a schema. (*)
        4. lowercase: the lowercase spelling, one with a schema first. Without a
           schema only where (*) applies, as v1 would return it.
        5. none: the miss URN. A URN that points at nothing can be repaired later,
           a wrong real table cannot.

        (*) Not on platforms where another case is another table (BigQuery, DB2).
        """
        assert self._casings is not None
        entry = self._casings.get(key)
        stored = entry["urns"] if entry is not None else []
        schemas = {urn: self._v2_schema(urn) for urn in stored}
        with_schema = [urn for urn in stored if schemas[urn] is not None]
        case_insensitive = self._prefers_urn_lower()

        if schemas.get(exact) is not None:
            return _CasingChoice(exact, schemas[exact], "exact_casing_with_schema")

        if case_insensitive and len(stored) == 1:
            return _CasingChoice(stored[0], schemas[stored[0]], "only_casing")
        if case_insensitive and len(with_schema) == 1:
            only = with_schema[0]
            return _CasingChoice(only, schemas[only], "only_casing_with_schema")

        lowercase = [urn for urn in self._lowercase_urns(table, key) if urn in schemas]
        for urn in lowercase:
            if schemas[urn] is not None:
                return _CasingChoice(urn, schemas[urn], "lowercase_casing")
        if case_insensitive and lowercase:
            return _CasingChoice(
                lowercase[0],
                None,
                "lowercase_casing",
                passed_over_schema=bool(with_schema),
            )

        return _CasingChoice(
            self.get_urn_for_unresolved_table(table), None, "no_casing_chosen"
        )

    def _lowercase_urns(self, table: _TableName, key: str) -> List[str]:
        """The lowercase spellings of `table`, in the order rule 4 tries them: the
        recipe's instance spelling first (unlike v1), then the lowercased instance,
        then `key`. v1 escapes a comma as `%2C`, `key` as `%2c`."""
        return list(
            dict.fromkeys(
                (
                    self.get_urn_for_table(table, lower=True, mixed=True),
                    self.get_urn_for_table(table, lower=True),
                    key,
                )
            )
        )

    def _search_key(self, key: str) -> bool:
        """Ask GMS once for every stored casing of `key`, with its schema. False if
        the search failed."""
        assert self.graph is not None and self._casings is not None
        self.report.num_v2_searches += 1
        try:
            results = [
                (
                    urn,
                    _graphql_schema_info_and_original_paths(schema_metadata, urn)
                    if schema_metadata is not None
                    else (None, None),
                )
                for urn, schema_metadata in self.graph._bulk_fetch_dataset_schemas(
                    extra_or_filters=dataset_key_filters(key)
                )
            ]
        except _GMS_LOOKUP_ERRORS as e:
            logger.warning(
                f"Casing search failed for {key} ({type(e).__name__}): {e}. "
                "Deciding on the casings registered in this run.",
                exc_info=True,
            )
            self.report.num_v2_search_failures += 1
            self._merge_casings(key, [], searched=True)
            return False

        for urn, (schema_info, original_paths) in results:
            self._store_searched_schema(urn, schema_info, original_paths)
        self._merge_casings(key, [urn for urn, _ in results], searched=True)
        return True

    def _store_searched_schema(
        self,
        urn: str,
        schema_info: Optional[SchemaInfo],
        original_paths: Optional[Dict[str, str]],
    ) -> None:
        # A schema registered by this run, or fetched by URN, wins; a None
        # cached by a failed or empty fetch does not.
        if self._schema_cache.get(urn) is not None:
            return
        if self._shadow_schema_cache is not None:
            self._shadow_schema_cache[urn] = schema_info
        else:
            self._save_to_cache(urn, schema_info, original_paths)

    def _v2_schema(self, urn: str) -> Optional[SchemaInfo]:
        schema_info = self._schema_cache.get(urn)
        if schema_info is None and self._shadow_schema_cache is not None:
            schema_info = self._shadow_schema_cache.get(urn)
        return schema_info

    def _merge_casings(self, key: str, urns: List[str], searched: bool) -> None:
        assert self._casings is not None
        entry = self._casings.get(key)
        known = entry["urns"] if entry is not None else []
        merged = CasingEntry(
            urns=list(dict.fromkeys(known + urns)),
            searched=searched or (entry is not None and entry["searched"]),
        )
        # Writing only on change keeps unchanged entries out of SQLite.
        if merged != entry:
            self._casings[key] = merged

    def _add_casing(self, urn: str) -> None:
        """Record a registered URN as a casing of its table."""
        if self._casings is None:
            return
        key = lowercased_urn(urn)
        if key is not None:
            self._merge_casings(key, [urn], searched=False)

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
            aspect = self.graph.get_aspect(urn, SchemaMetadataClass)
            if aspect:
                schema_info, original_paths = _schema_info_and_original_paths(
                    aspect.fields, urn
                )
                if schema_info:
                    self._save_to_cache(urn, schema_info, original_paths)
                    return schema_info

        self._save_to_cache(urn, None)
        return None

    def add_schema_metadata(
        self, urn: str, schema_metadata: SchemaMetadataClass
    ) -> None:
        self.add_schema_metadata_from_fetch(urn, schema_metadata)
        self._add_casing(urn)

    def add_schema_metadata_from_fetch(
        self, urn: str, schema_metadata: Optional[SchemaMetadataClass]
    ) -> None:
        # Always stores a result (including None) to prevent repeated API calls
        # for schemas not found in DataHub. Not a casing: a fetch by URN also
        # returns soft-deleted datasets.
        if schema_metadata is not None:
            self._save_to_cache(
                urn, *_schema_info_and_original_paths(schema_metadata.fields, urn)
            )
        else:
            self._save_to_cache(urn, None)

    def add_raw_schema_info(self, urn: str, schema_info: SchemaInfo) -> None:
        self._save_to_cache(urn, schema_info)
        self._add_casing(urn)

    def add_graphql_schema_metadata(
        self, urn: str, schema_metadata: Optional[GraphQLSchemaMetadata]
    ) -> None:
        """Register `urn`; a None schema means stored in DataHub without one."""
        if schema_metadata is None:
            self._save_to_cache(urn, None)
        else:
            self._save_to_cache(
                urn,
                *_graphql_schema_info_and_original_paths(schema_metadata, urn),
            )
        self._add_casing(urn)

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


class _SchemaResolverWithExtras(SchemaResolverInterface):
    def __init__(
        self,
        base_resolver: SchemaResolver,
        extra_schemas: Dict[str, Optional[SchemaInfo]],
    ):
        self._base_resolver = base_resolver
        self._extra_schemas = extra_schemas
        self.platform_instance = base_resolver.platform_instance

    @property
    def platform(self) -> str:
        return self._base_resolver.platform

    def includes_temp_tables(self) -> bool:
        return True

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
        self._extra_schemas.update(
            {
                urn: (
                    _convert_schema_field_list_to_info(fields)
                    if fields is not None
                    else None
                )
                for urn, fields in temp_tables.items()
            }
        )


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


def match_columns_to_schema(
    schema_info: SchemaInfo, input_columns: List[str]
) -> List[str]:
    column_from_gms: List[str] = list(schema_info.keys())  # list() to silent lint

    gms_column_map: Dict[str, str] = {
        column.lower(): column for column in column_from_gms
    }

    output_columns: List[str] = [
        gms_column_map.get(column.lower(), column) for column in input_columns
    ]

    return output_columns
