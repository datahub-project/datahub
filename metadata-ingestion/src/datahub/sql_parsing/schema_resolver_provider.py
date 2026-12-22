import functools
import logging
import weakref
from typing import TYPE_CHECKING, List, Optional, Type

from avro.errors import AvroException
from requests import HTTPError

from datahub.configuration.common import GraphError
from datahub.configuration.env_vars import (
    LookupVersion,
    get_configured_lookup_version,
)
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.ingestion.graph.filters import RawSearchFilterRule, SearchFilterRule
from datahub.sql_parsing.schema_resolver import (
    GMS_LOOKUP_ERRORS,
    SchemaResolver,
    SchemaResolverReport,
)
from datahub.utilities.perf_timer import PerfTimer
from datahub.utilities.urn_aliases.resolver import dataset_aliases_backfilled

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)


# Weak keys, so a closed graph is not kept alive.
_lookup_versions: "weakref.WeakKeyDictionary[DataHubGraph, LookupVersion]" = (
    weakref.WeakKeyDictionary()
)

_MARKER_READ_ERRORS = (*GMS_LOOKUP_ERRORS, AvroException)


def lookup_version_for(graph: Optional["DataHubGraph"]) -> LookupVersion:
    """The configured version, or v1 while the aliases backfill on `graph` has not succeeded.

    Without a graph nothing is searched, so the backfill does not apply. An unreadable
    marker raises under v2 and runs v1 under shadow; a token refused it (403) runs v1.
    Decided once per graph: a graph kept for a process's lifetime, such as
    `get_default_graph()`, keeps its first answer."""
    if graph is None:
        return get_configured_lookup_version()
    if graph not in _lookup_versions:
        _lookup_versions[graph] = _decide_lookup_version(graph)
    return _lookup_versions[graph]


def _decide_lookup_version(graph: "DataHubGraph") -> LookupVersion:
    configured_version = get_configured_lookup_version()
    if configured_version == "v1":
        return configured_version
    try:
        backfilled = dataset_aliases_backfilled(graph)
    except _MARKER_READ_ERRORS as e:
        # Ingestion needs no system privilege, so a token refused the marker is
        # treated like an unfinished backfill rather than failing the run.
        if (
            isinstance(e, HTTPError)
            and e.response is not None
            and e.response.status_code == 403
        ):
            logger.warning(
                "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2 is set, but this token may not read "
                "urn:li:dataHubUpgrade:dataset-aliases-v1 (403; reading it needs the "
                "Manage System Operations privilege). Running SchemaResolver lookup v1."
            )
            return "v1"
        if configured_version == "shadow":
            logger.warning(
                "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2 is shadow, but the dataset aliases "
                f"backfill marker could not be read from DataHub ({e}). Running v1 "
                "alone: this run has no v2 comparison.",
                exc_info=True,
            )
            return "v1"
        raise GraphError(
            "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2 is set, but the dataset aliases backfill "
            f"marker could not be read from DataHub: {e}. Check that DataHub is "
            "reachable and the token can read urn:li:dataHubUpgrade:dataset-aliases-v1, "
            "or unset DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2 to run v1."
        ) from e
    if not backfilled:
        logger.warning(
            "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2 is set, but the dataset-aliases-v1 backfill "
            "has not succeeded on this DataHub. Running SchemaResolver lookup v1."
        )
        return "v1"
    return configured_version


def make_schema_resolver(
    *,
    platform: str,
    graph: Optional["DataHubGraph"],
    platform_instance: Optional[str] = None,
    env: str = DEFAULT_ENV,
    report: Optional[SchemaResolverReport] = None,
    keep_platform_instance_case: bool = False,
    attach_graph: bool = True,
    resolver_cls: Type[SchemaResolver] = SchemaResolver,
) -> SchemaResolver:
    """A SchemaResolver on the version `lookup_version_for(graph)` decides.

    With `attach_graph=False` it never calls DataHub but still follows that version."""
    return resolver_cls(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        graph=graph if attach_graph else None,
        report=report,
        keep_platform_instance_case=keep_platform_instance_case,
        lookup_version=lookup_version_for(graph),
    )


@functools.lru_cache
def provide_schema_resolver(
    graph: "DataHubGraph",
    platform: str,
    platform_instance: Optional[str],
    env: str,
    batch_size: int = 100,
    name_starts_with: Optional[str] = None,
) -> SchemaResolver:
    """Return a bulk-initialized SchemaResolver, cached globally per (graph, platform, platform_instance, env, name_starts_with).

    Using a module-level cache ensures deduplication across all callers in the same
    process, even when different SchemaResolverProvider instances are created.

    `name_starts_with` narrows the bulk fetch to datasets whose fully-qualified name
    starts with the given prefix (e.g. a single database), so callers that only
    need a subset of a large platform don't load the whole platform.
    """
    return SchemaResolverProvider(graph=graph, batch_size=batch_size).get(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        name_starts_with=name_starts_with,
    )


class SchemaResolverProvider:
    """Creates and bulk-initializes SchemaResolver instances from DataHub.

    Separates SchemaResolver lifecycle management from DataHubGraph, which is
    responsible only for fetching raw schema data via _bulk_fetch_dataset_schemas().
    """

    def __init__(
        self,
        graph: "DataHubGraph",
        batch_size: int = 100,
        report: Optional[SchemaResolverReport] = None,
    ) -> None:
        self._graph = graph
        self._batch_size = batch_size
        self._report = report

    @functools.lru_cache
    def get(
        self,
        platform: str,
        platform_instance: Optional[str],
        env: str,
        name_starts_with: Optional[str] = None,
    ) -> SchemaResolver:
        """Return a bulk-initialized SchemaResolver, cached per (platform, platform_instance, env, name_starts_with).

        `name_starts_with` narrows the bulk fetch to datasets whose fully-qualified
        name starts with the given prefix (e.g. a single database), so a caller that
        needs only a subset of a large platform doesn't load the whole platform. A
        prefix is exact (unlike a free-text query, which over-matches shared prefixes).
        """
        resolver = make_schema_resolver(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
            graph=self._graph,
            attach_graph=False,
            report=self._report,
        )
        extra_filters: Optional[List[RawSearchFilterRule]] = (
            [
                SearchFilterRule(
                    field="id", condition="START_WITH", values=[name_starts_with]
                ).to_raw()
            ]
            if name_starts_with
            else None
        )
        scope = f", name_starts_with {name_starts_with}" if name_starts_with else ""
        logger.info(f"Fetching schemas for platform {platform}, env {env}{scope}")
        count = 0
        schemaless = 0
        with PerfTimer() as timer:
            for urn, schema_info in self._graph._bulk_fetch_dataset_schemas(
                platform=platform,
                platform_instance=platform_instance,
                env=env,
                extraFilters=extra_filters,
                batch_size=self._batch_size,
            ):
                try:
                    if schema_info is None:
                        resolver.register_urn(urn)
                        schemaless += 1
                    else:
                        resolver.add_graphql_schema_metadata(urn, schema_info)
                        count += 1
                        if count % 1000 == 0:
                            logger.debug(
                                f"Loaded {count} schema info in {timer.elapsed_seconds()} seconds"
                            )
                except Exception:
                    logger.warning(
                        f"Failed to add schema info for {urn}", exc_info=True
                    )
            without_schema = (
                f" and {schemaless} datasets without a schema" if schemaless else ""
            )
            logger.info(
                f"Finished loading {count} schema info{without_schema} in "
                f"{timer.elapsed_seconds()} seconds"
            )

        if count == 0:
            logger.warning(
                f"Bulk schema fetch returned no schemas for platform={platform}, "
                f"platform_instance={platform_instance}, env={env}. "
                "SQL lineage may be incomplete."
            )
        return resolver

    def close(self) -> None:
        self.get.cache_clear()
