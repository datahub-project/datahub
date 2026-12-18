import functools
import logging
from typing import TYPE_CHECKING, List, Optional, Type

from datahub.configuration.common import GraphError
from datahub.configuration.env_vars import (
    SchemaResolverVersion,
    get_configured_schema_resolver_version,
)
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.ingestion.graph.filters import RawSearchFilterRule, SearchFilterRule
from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
)
from datahub.metadata.urns import DataHubUpgradeUrn
from datahub.sql_parsing.schema_resolver import (
    _GMS_LOOKUP_ERRORS,
    SchemaResolver,
    SchemaResolverReport,
)
from datahub.utilities.perf_timer import PerfTimer

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)


# Written by GMS's BackfillDatasetAliases upgrade once every dataset has its alias.
_DATASET_ALIASES_BACKFILL_URN = str(DataHubUpgradeUrn("dataset-aliases-v1"))


@functools.lru_cache(maxsize=None)
def _dataset_aliases_backfilled(graph: "DataHubGraph") -> bool:
    """Read once per graph: a pipeline's graph lives for one run, so a run never
    switches version partway. A failed read raises and is not cached."""
    # No marker means the backfill never ran: get_aspect answers None on the 404.
    marker = graph.get_aspect(_DATASET_ALIASES_BACKFILL_URN, DataHubUpgradeResultClass)
    backfilled = (
        marker is not None and marker.state == DataHubUpgradeStateClass.SUCCEEDED
    )
    if not backfilled:
        logger.warning(
            "DATAHUB_SCHEMA_RESOLVER_V2 is set, but the dataset-aliases-v1 backfill "
            "has not succeeded on this DataHub. Running SchemaResolver v1."
        )
    return backfilled


def schema_resolver_version(graph: Optional["DataHubGraph"]) -> SchemaResolverVersion:
    """The version resolvers for `graph` run: the configured one, unless v2 needs the
    aliases backfill on `graph` and it has not succeeded.

    Without a graph nothing is searched, so the backfill does not matter: v2 decides
    on the run's own tables. With v2 on, an unreadable marker raises, so a run never
    silently switches version; in shadow, where v1 answers either way, it runs v1.
    """
    configured_version = get_configured_schema_resolver_version()
    if configured_version == "v1" or graph is None:
        return configured_version
    try:
        backfilled = _dataset_aliases_backfilled(graph)
    except _GMS_LOOKUP_ERRORS as e:
        if configured_version == "shadow":
            logger.warning(
                "DATAHUB_SCHEMA_RESOLVER_V2 is shadow, but the dataset aliases "
                f"backfill marker could not be read from DataHub ({e}). Running v1 "
                "alone: this resolver has no v2 comparison.",
                exc_info=True,
            )
            return "v1"
        raise GraphError(
            "DATAHUB_SCHEMA_RESOLVER_V2 is set, but the dataset aliases backfill "
            f"marker could not be read from DataHub: {e}"
        ) from e
    return configured_version if backfilled else "v1"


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
    return resolver_cls(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        graph=graph if attach_graph else None,
        report=report,
        keep_platform_instance_case=keep_platform_instance_case,
        version=schema_resolver_version(graph),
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
            # v2 also registers datasets without a schema, as casings, outside the
            # schema cache.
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
                    if schema_info is None:
                        resolver.register_urn(urn)
                    else:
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
