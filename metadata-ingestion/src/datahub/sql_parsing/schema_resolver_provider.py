import functools
import logging
from typing import TYPE_CHECKING, List, Optional

from datahub.ingestion.graph.filters import RawSearchFilterRule, SearchFilterRule
from datahub.sql_parsing.schema_resolver import (
    SchemaResolver,
    SchemaResolverReport,
    schema_resolver_version,
)
from datahub.utilities.perf_timer import PerfTimer

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)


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
        # v2 follows this provider's graph; its stored tables without a schema
        # are loaded too, as casings.
        version = schema_resolver_version(self._graph)
        resolver = SchemaResolver(
            platform=platform,
            platform_instance=platform_instance,
            env=env,
            graph=None,
            report=self._report,
            version=version,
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
                if version != "v1"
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
