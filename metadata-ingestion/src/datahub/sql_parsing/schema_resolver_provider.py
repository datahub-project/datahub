import functools
import logging
import weakref
from typing import TYPE_CHECKING, List, Optional, Type

from datahub.configuration.common import GraphError
from datahub.configuration.env_vars import get_schema_resolver_v2_mode
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.ingestion.graph.filters import RawSearchFilterRule, SearchFilterRule
from datahub.sql_parsing.schema_resolver import (
    _GMS_LOOKUP_ERRORS,
    SchemaResolver,
    SchemaResolverReport,
    SchemaResolverVersion,
)
from datahub.utilities.perf_timer import PerfTimer
from datahub.utilities.urn_aliases.resolver import dataset_aliases_backfilled

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)

# Graphs already warned that v2 is requested but the backfill has not succeeded.
_warned_not_backfilled: "weakref.WeakSet[DataHubGraph]" = weakref.WeakSet()
# What a graph's resolvers ran, and graphs whose marker read failed with v2 on, for
# the pipeline to report and to fail a run whose source caught the error.
_versions_used: "weakref.WeakKeyDictionary[DataHubGraph, SchemaResolverVersion]" = (
    weakref.WeakKeyDictionary()
)
_failed_marker_reads: "weakref.WeakSet[DataHubGraph]" = weakref.WeakSet()


def schema_resolver_version_used(
    graph: "DataHubGraph",
) -> Optional[SchemaResolverVersion]:
    """The version the factory last built a resolver with for `graph`; None if none."""
    return _versions_used.get(graph)


def schema_resolver_marker_read_failed(graph: "DataHubGraph") -> bool:
    """Whether a resolver for `graph` failed to start because v2 was on and the
    backfill marker could not be read."""
    return graph in _failed_marker_reads


def schema_resolver_version(graph: Optional["DataHubGraph"]) -> SchemaResolverVersion:
    """The version resolvers for `graph` run: DATAHUB_SCHEMA_RESOLVER_V2's, once the
    aliases backfill has succeeded on `graph`. Without a graph there is no marker to
    read and nothing to search, so v1.

    The marker is read only when v2 or shadow is requested, and kept for the run (see
    `dataset_aliases_backfilled`). With v2 on, an unreadable marker raises, so a run
    never silently switches version; in shadow, where v1 answers either way, it runs v1.
    """
    mode = get_schema_resolver_v2_mode()
    if mode == "false" or graph is None:
        return "v1"
    try:
        backfilled = dataset_aliases_backfilled(graph)
    except _GMS_LOOKUP_ERRORS as e:
        if mode == "shadow":
            logger.warning(
                "DATAHUB_SCHEMA_RESOLVER_V2 is shadow, but the dataset aliases "
                f"backfill marker could not be read from DataHub ({e}). Running v1 "
                "alone: this resolver has no v2 comparison.",
                exc_info=True,
            )
            return "v1"
        _failed_marker_reads.add(graph)
        raise GraphError(
            "DATAHUB_SCHEMA_RESOLVER_V2 is set, but the dataset aliases backfill "
            f"marker could not be read from DataHub: {e}"
        ) from e
    if not backfilled:
        if graph not in _warned_not_backfilled:
            _warned_not_backfilled.add(graph)
            logger.warning(
                f"DATAHUB_SCHEMA_RESOLVER_V2 is {mode}, but the dataset-aliases-v1 "
                "backfill has not succeeded on this DataHub. Running SchemaResolver v1."
            )
        return "v1"
    return "shadow" if mode == "shadow" else "v2"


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
    """A SchemaResolver running the version decided for `graph`.

    `attach_graph=False` builds a resolver that never calls DataHub but still follows
    the run's version: pass the pipeline's graph for the decision.
    """
    version = schema_resolver_version(graph)
    if graph is not None:
        _versions_used[graph] = version
    return resolver_cls(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        graph=graph if attach_graph else None,
        report=report,
        keep_platform_instance_case=keep_platform_instance_case,
        version=version,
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
    responsible only for fetching raw schema data via _bulk_fetch_schema_info_by_filter().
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
        with PerfTimer() as timer:
            # v2 also registers datasets without a schema, as casings.
            fetch = (
                self._graph._bulk_fetch_dataset_schemas
                if resolver.version != "v1"
                else self._graph._bulk_fetch_schema_info_by_filter
            )
            for urn, schema_info in fetch(
                platform=platform,
                platform_instance=platform_instance,
                env=env,
                extraFilters=extra_filters,
                batch_size=self._batch_size,
            ):
                try:
                    resolver.add_graphql_schema_metadata(urn, schema_info)
                    count += 1
                except Exception:
                    logger.warning(
                        f"Failed to add schema info for {urn}", exc_info=True
                    )

                if count > 0 and count % 1000 == 0:
                    logger.debug(
                        f"Loaded {count} schema info in {timer.elapsed_seconds()} seconds"
                    )
            logger.info(
                f"Finished loading {count} schema info in {timer.elapsed_seconds()} seconds"
            )

        if count == 0:
            logger.warning(
                f"Bulk schema fetch returned 0 results for platform={platform}, "
                f"platform_instance={platform_instance}, env={env}. "
                "Schema resolver will be empty — SQL lineage may be incomplete."
            )
        return resolver

    def close(self) -> None:
        self.get.cache_clear()
