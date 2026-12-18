"""How a SchemaResolver resolves a table, one lookup per version: UrnLookup (v1),
AliasLookup (v2) and ShadowLookup (v1 answers, v2 alongside). Internal to
SchemaResolver, which builds the one its version needs."""

import contextlib
import logging
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Protocol, Set, Tuple

from datahub.configuration.env_vars import SchemaResolverVersion
from datahub.ingestion.graph.filters import dataset_key_filters
from datahub.metadata.schema_classes import SchemaMetadataClass
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import (
    _CASINGS_CACHE_SIZE,
    _GMS_LOOKUP_ERRORS,
    CasingRule,
    SchemaInfo,
    SchemaResolver,
    _graphql_schema_info_and_original_paths,
)
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.urns.urn import lowercased_urn

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CasingAnswer:
    """How `AliasLookup` resolved a table."""

    urn: str
    schema: Optional[SchemaInfo]
    rule: CasingRule
    # The key's search failed, so only this run's registrations were considered.
    search_failed: bool
    # A stored casing without a schema, chosen while another casing has one.
    passed_over_schema: bool = False
    # The table's first answer that counts in the per-table report counters.
    newly_counted: bool = False


class TableLookup(Protocol):
    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]: ...

    def evict_failed_lookups(self) -> List[str]: ...


class UrnLookup:
    """v1: tries the URNs the SQL spelling gives (exact, lowercase, and lowercase
    with the platform instance as configured) and fetches each by URN."""

    def __init__(self, store: SchemaResolver) -> None:
        self._store = store
        # Fetched URNs whose batch fetch raised, cached as None meanwhile.
        self._failed_urns: Set[str] = set()

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        store = self._store
        urn = store.get_urn_for_table(table)
        urn_lower = store.get_urn_for_table(table, lower=True)
        # Our treatment of platform instances when lowercasing urns
        # is inconsistent. In some places (e.g. Snowflake), we lowercase
        # the table names but not the platform instance. In other places
        # (e.g. Databricks), we lowercase everything because it happens
        # via the automatic lowercasing helper.
        # See https://github.com/datahub-project/datahub/pull/8928.
        # While we have this sort of inconsistency, we should also
        # check the mixed case urn, as a last resort.
        urn_mixed = store.get_urn_for_table(table, lower=True, mixed=True)

        urns_to_try = [urn]
        if urn_lower != urn:
            urns_to_try.append(urn_lower)
        if urn_mixed not in {urn, urn_lower}:
            urns_to_try.append(urn_mixed)

        for candidate_urn in urns_to_try:
            if candidate_urn in store._schema_cache:
                schema_info = store._schema_cache[candidate_urn]
                if schema_info is not None:
                    store._track_cache_hit()
                    return candidate_urn, schema_info

        if store.graph:
            # Skip URNs already in cache (None entries included) to avoid repeated API calls.
            urns_to_fetch = [u for u in urns_to_try if u not in store._schema_cache]

            if urns_to_fetch:
                try:
                    entity_results = store.graph.get_entities(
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

                        store.add_schema_metadata_from_fetch(fetch_urn, schema_metadata)

                except _GMS_LOOKUP_ERRORS as e:
                    logger.warning(
                        f"Batch schema fetch failed ({type(e).__name__}): {e}. "
                        f"Caching {len(urns_to_fetch)} URN(s) as None to avoid repeated lookups.",
                        exc_info=True,
                    )
                    for fetch_urn in urns_to_fetch:
                        store._save_to_cache(fetch_urn, None)
                        self._failed_urns.add(fetch_urn)

            for candidate_urn in urns_to_try:
                schema_info = store._schema_cache.get(candidate_urn)
                if schema_info is not None:
                    store._track_cache_hit()
                    return candidate_urn, schema_info

        logger.debug(
            f"Schema resolution failed for table {table}. Tried URNs: "
            f"primary={urn}, lower={urn_lower}, mixed={urn_mixed}"
        )
        store._track_cache_miss()

        return store.get_urn_for_unresolved_table(table), None

    def evict_failed_lookups(self) -> List[str]:
        failed = sorted(self._failed_urns)
        self._failed_urns.clear()
        for urn in failed:
            with contextlib.suppress(KeyError):
                del self._store._schema_cache[urn]
        return failed


class AliasLookup:
    """v2: searches DataHub's dataset aliases once for every dataset stored under a
    table's lowercased URN, then picks one of those casings, or one registered in
    this run, by the casing rules (see `_pick`)."""

    def __init__(self, store: SchemaResolver, keep_schemas_private: bool = False):
        self._store = store
        self._report = store.report
        # {lowercased_urn: URNs GMS returned}; a failed search leaves an empty list,
        # so the key is not searched again until evicted.
        self._searched: FileBackedDict[List[str]] = FileBackedDict(
            shared_connection=store._conn,
            tablename="searched_casings",
            cache_max_size=_CASINGS_CACHE_SIZE,
        )
        self._failed_keys: Set[str] = set()
        # Tables, as the SQL spells them, already counted in the per-table counters.
        self._counted: FileBackedDict[bool] = FileBackedDict(
            shared_connection=store._conn,
            tablename="v2_counted",
            cache_max_size=_CASINGS_CACHE_SIZE,
        )
        # Answers without a schema under a failed key, for `evict_failed_lookups`.
        self._failed_answers: Set[str] = set()
        # Shadow keeps the search's schemas here, out of v1's cache, so v1 answers
        # and fetches as it would with v2 off.
        self._private_schemas: Optional[FileBackedDict[Optional[SchemaInfo]]] = (
            FileBackedDict(shared_connection=store._conn, tablename="v2_schema_cache")
            if keep_schemas_private
            else None
        )

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        answer = self.choose(table)
        return answer.urn, answer.schema

    def choose(self, table: _TableName) -> CasingAnswer:
        exact = self._store.get_urn_for_table(table)
        key = lowercased_urn(exact)
        assert key is not None, exact
        if self._store.graph is not None and self._needs_search(key, exact):
            self._search(key)
        urn, schema, rule, passed_over_schema = self._pick(table, key, exact)
        self._report.v2_rule_counts[rule] += 1
        search_failed = key in self._failed_keys
        if search_failed and schema is None:
            self._failed_answers.add(urn)
        # After a failed search v2 decides on this run's registrations only, so the
        # table waits to be counted until a search for its key succeeds.
        newly_counted = not search_failed and self._count_once(exact)
        if newly_counted and passed_over_schema:
            self._report.num_v2_picked_schemaless_over_schema += 1
            self._report.v2_picked_schemaless_over_schema.append(
                f"{exact} -> {urn} ({rule})"
            )
        return CasingAnswer(
            urn, schema, rule, search_failed, passed_over_schema, newly_counted
        )

    def _count_once(self, exact: str) -> bool:
        if exact in self._counted:
            return False
        self._counted[exact] = True
        return True

    def evict_failed_lookups(self) -> List[str]:
        for key in self._failed_keys:
            with contextlib.suppress(KeyError):
                del self._searched[key]
        self._failed_keys.clear()
        failed = sorted(self._failed_answers)
        self._failed_answers.clear()
        return failed

    def _needs_search(self, key: str, exact: str) -> bool:
        """Once per key, and not when the exact spelling is registered with a
        schema, since rule 1 picks it anyway."""
        if key in self._searched:
            return False
        return not (
            exact in self._store.registered_urns(key)
            and self._schema(exact) is not None
        )

    def _pick(
        self, table: _TableName, key: str, exact: str
    ) -> Tuple[str, Optional[SchemaInfo], CasingRule, bool]:
        """(urn, schema, rule, passed over a schema) for one of the stored casings of
        `table`; see the rules below.

        Pick one of the stored casings of `table`: those registered in this run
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
        stored = list(
            dict.fromkeys(
                [*self._store.registered_urns(key), *self._searched.get(key, [])]
            )
        )
        schemas = {urn: self._schema(urn) for urn in stored}
        with_schema = [urn for urn in stored if schemas[urn] is not None]
        case_insensitive = self._store._prefers_urn_lower()

        if schemas.get(exact) is not None:
            return exact, schemas[exact], "exact_casing_with_schema", False

        if case_insensitive and len(stored) == 1:
            return stored[0], schemas[stored[0]], "only_casing", False
        if case_insensitive and len(with_schema) == 1:
            only = with_schema[0]
            return only, schemas[only], "only_casing_with_schema", False

        lowercase = [urn for urn in self._lowercase_urns(table, key) if urn in schemas]
        for urn in lowercase:
            if schemas[urn] is not None:
                return urn, schemas[urn], "lowercase_casing", False
        if case_insensitive and lowercase:
            return lowercase[0], None, "lowercase_casing", bool(with_schema)

        return (
            self._store.get_urn_for_unresolved_table(table),
            None,
            "no_casing_chosen",
            False,
        )

    def _lowercase_urns(self, table: _TableName, key: str) -> List[str]:
        """The lowercase spellings of `table`, in the order rule 4 tries them: the
        recipe's instance spelling first (unlike v1), then the lowercased instance,
        then `key`. v1 escapes a comma as `%2C`, `key` as `%2c`."""
        return list(
            dict.fromkeys(
                (
                    self._store.get_urn_for_table(table, lower=True, mixed=True),
                    self._store.get_urn_for_table(table, lower=True),
                    key,
                )
            )
        )

    def _search(self, key: str) -> None:
        """Ask GMS once for every stored casing of `key`, with its schema."""
        graph = self._store.graph
        assert graph is not None
        self._report.num_v2_searches += 1
        try:
            results = list(
                graph._bulk_fetch_dataset_schemas(
                    extra_or_filters=dataset_key_filters(key)
                )
            )
        except _GMS_LOOKUP_ERRORS as e:
            logger.warning(
                f"Casing search failed for {key} ({type(e).__name__}): {e}. "
                "Deciding on the casings registered in this run.",
                exc_info=True,
            )
            self._report.num_v2_search_failures += 1
            self._searched[key] = []
            self._failed_keys.add(key)
            return

        for urn, schema_metadata in results:
            if schema_metadata is not None:
                self._keep_schema(
                    urn, *_graphql_schema_info_and_original_paths(schema_metadata, urn)
                )
        self._searched[key] = list(dict.fromkeys(urn for urn, _ in results))

    def _keep_schema(
        self, urn: str, schema_info: SchemaInfo, original_paths: Dict[str, str]
    ) -> None:
        # A schema registered by this run, or fetched by URN, wins; a None
        # cached by a failed or empty fetch does not.
        if self._store._schema_cache.get(urn) is not None:
            return
        if self._private_schemas is not None:
            self._private_schemas[urn] = schema_info
        else:
            self._store._save_to_cache(urn, schema_info, original_paths)

    def _schema(self, urn: str) -> Optional[SchemaInfo]:
        schema_info = self._store._schema_cache.get(urn)
        if schema_info is None and self._private_schemas is not None:
            schema_info = self._private_schemas.get(urn)
        return schema_info


class ShadowLookup:
    """Answers with `UrnLookup` and runs `AliasLookup` alongside, only to fill the
    report."""

    def __init__(self, store: SchemaResolver) -> None:
        self._report = store.report
        self._urns = UrnLookup(store)
        self._aliases = AliasLookup(store, keep_schemas_private=True)

    def resolve_table(self, table: _TableName) -> Tuple[str, Optional[SchemaInfo]]:
        answer = self._urns.resolve_table(table)
        # Broad on purpose: the SQL parser turns an exception here into a parse
        # error, which would drop v1's lineage.
        try:
            v2 = self._aliases.choose(table)
            if v2.newly_counted:
                self._report_difference(*answer, v2)
        except Exception as e:
            logger.warning(
                f"SchemaResolver v2 failed for {answer[0]} in shadow mode "
                f"({type(e).__name__}): {e}. Keeping v1's answer.",
                exc_info=True,
            )
            self._report.num_v2_errors += 1
        return answer

    def _report_difference(
        self, v1_urn: str, v1_schema: Optional[SchemaInfo], v2: CasingAnswer
    ) -> None:
        sample = f"{v1_urn} -> {v2.urn} ({v2.rule})"
        v2_found = v2.rule != "no_casing_chosen"
        if v1_schema is None:
            if v2_found and v2.urn != v1_urn:
                self._report.num_v2_found_v1_missed += 1
                self._report.v2_found_v1_missed.append(sample)
        elif not v2_found:
            self._report.num_v1_found_v2_missed += 1
            self._report.v1_found_v2_missed.append(sample)
        elif v2.urn != v1_urn:
            self._report.num_v2_picked_other_dataset += 1
            self._report.v2_picked_other_dataset.append(sample)

    def evict_failed_lookups(self) -> List[str]:
        # v1 answered, so its failures are the ones to report; v2's failed keys
        # are searched again too.
        self._aliases.evict_failed_lookups()
        return self._urns.evict_failed_lookups()


LOOKUPS: Dict[SchemaResolverVersion, Callable[[SchemaResolver], TableLookup]] = {
    "v1": UrnLookup,
    "v2": AliasLookup,
    "shadow": ShadowLookup,
}
