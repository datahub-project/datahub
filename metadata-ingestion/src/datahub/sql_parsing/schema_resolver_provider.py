import functools
import logging
from typing import TYPE_CHECKING, List, Optional, Type

from datahub.configuration.env_vars import (
    LookupVersion,
    get_configured_lookup_version,
)
from datahub.emitter.mce_builder import DEFAULT_ENV
from datahub.ingestion.graph.filters import RawSearchFilterRule, SearchFilterRule
from datahub.sql_parsing.schema_resolver import SchemaResolver
from datahub.sql_parsing.schema_resolver_report import (
    SchemaResolverReport,
    record_schema_resolver_report,
)
from datahub.utilities.perf_timer import PerfTimer
from datahub.utilities.server_config_util import ServiceFeature

if TYPE_CHECKING:
    from datahub.ingestion.graph.client import DataHubGraph

logger = logging.getLogger(__name__)


def lookup_version_for(graph: Optional["DataHubGraph"]) -> LookupVersion:
    """The configured version, or v1 when `graph`'s GMS predates dataset aliases.

    Without a graph nothing is searched, so the GMS version does not apply."""
    configured_version = get_configured_lookup_version()
    if graph is None or configured_version == "v1":
        return configured_version
    server_config = graph.server_config
    try:
        has_aliases = server_config.supports_feature(ServiceFeature.DATASET_ALIASES)
    except ValueError:
        # A version that does not parse, such as a git-sha tag, cannot show aliases.
        has_aliases = False
    if has_aliases:
        return configured_version
    _warn_gms_without_dataset_aliases(server_config.service_version)
    return "v1"


@functools.lru_cache(maxsize=None)
def _warn_gms_without_dataset_aliases(gms_version: Optional[str]) -> None:
    logger.warning(
        "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2 is set, but DataHub reports version %s, not "
        "1.8.0 or later (DataHub Cloud 2.2.0), the first with dataset aliases. Running "
        "SchemaResolver lookup v1.",
        gms_version,
    )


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

    With `attach_graph=False` it never calls DataHub but still follows that version.
    Its report is recorded so that the run shows it."""
    resolver = resolver_cls(
        platform=platform,
        platform_instance=platform_instance,
        env=env,
        graph=graph if attach_graph else None,
        report=report,
        keep_platform_instance_case=keep_platform_instance_case,
        lookup_version=lookup_version_for(graph),
    )
    if graph is not None:
        record_schema_resolver_report(graph, resolver.report)
    return resolver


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
