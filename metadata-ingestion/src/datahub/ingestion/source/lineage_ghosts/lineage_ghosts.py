"""Lists the lineage destinations nobody ingested, and where each one was ingested instead.

A ghost is a dataset that lineage points at but no connector ingested: it is missing,
soft-deleted, or exists only because lineage created it. The lineage UI hides ghosts,
so nothing else lists them. Most come from a consumer that built the URN with a
different platform instance than the connector that ingested the table. For those, the
report names the ingested dataset and its instance.
"""

import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

from pydantic import Field

from datahub.configuration.common import AllowDenyPattern, ConfigModel
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import Source, SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.workunit_processors.auto_workunits_reporter import (
    AutoWorkunitsReporterProcessor,
)
from datahub.metadata.urns import DataPlatformInstanceUrn, DatasetUrn
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.stats_collections import TopKDict, int_top_k_dict

logger = logging.getLogger(__name__)

# A connector writes at least one of these for every dataset it ingests.
_INGESTED_ASPECTS = ("datasetProperties", "subTypes")
_CANDIDATES_PER_GHOST = 50


class LineageGhostsConfig(ConfigModel):
    platform_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern.allow_all(),
        description="Platforms of the lineage destinations to check, e.g. "
        "`allow: ['snowflake', 'postgres']`.",
    )
    include_data_jobs: bool = Field(
        default=True,
        description="Also check the input and output datasets of data jobs "
        "(Airflow tasks, Spark jobs and the like), not only dataset-to-dataset lineage.",
    )
    max_suggestions: int = Field(
        default=500,
        description="How many ghosts, most-referenced first, to look up an ingested "
        "dataset for. Each lookup is one search.",
    )
    batch_size: int = Field(
        default=500, description="Entities read per request while scanning."
    )


@dataclass
class LineageGhostsReport(SourceReport):
    datasets_scanned: int = 0
    data_jobs_scanned: int = 0
    lineage_edges_scanned: int = 0
    destinations_checked: int = 0
    ghosts_found: int = 0
    edges_to_ghosts: int = 0
    ghosts_by_platform: TopKDict[str, int] = field(default_factory=int_top_k_dict)
    ghosts_with_suggestion: int = 0
    suggestions: LossyList[str] = field(default_factory=LossyList)
    ghosts_without_suggestion: LossyList[str] = field(default_factory=LossyList)


@dataclass(frozen=True)
class GhostSuggestion:
    ghost: str
    edges: int
    ingested: str
    instance: Optional[str]


class LineageGhostsClient:
    """The few OpenAPI calls the report makes, kept apart so tests can stub them."""

    def __init__(self, graph: DataHubGraph, batch_size: int) -> None:
        self.graph = graph
        self.batch_size = batch_size
        self._base = f"{graph.config.server}/openapi/v3/entity"

    def scroll_aspect(
        self, entity: str, aspect: str
    ) -> Iterator[Tuple[str, Optional[Dict[str, Any]]]]:
        """Every entity of a type, with the value of one aspect or None."""
        scroll_id: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"aspects": aspect, "count": self.batch_size}
            if scroll_id:
                params["scrollId"] = scroll_id
            response = self.graph._session.get(f"{self._base}/{entity}", params=params)
            response.raise_for_status()
            body = response.json()
            for item in body.get("entities", []):
                yield item["urn"], (item.get(aspect) or {}).get("value")
            scroll_id = body.get("scrollId")
            if not scroll_id:
                return

    def batch_get(
        self, entity: str, urns: Sequence[str], aspects: Sequence[str]
    ) -> Dict[str, Dict[str, Dict[str, Any]]]:
        """urn -> aspect name -> value, for the aspects each entity has. Missing and
        soft-deleted entities come back without aspects."""
        found: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for start in range(0, len(urns), self.batch_size):
            chunk = urns[start : start + self.batch_size]
            response = self.graph._session.post(
                f"{self._base}/{entity}/batchGet",
                json=[{"urn": urn, **{a: {} for a in aspects}} for urn in chunk],
            )
            response.raise_for_status()
            for item in response.json():
                found[item["urn"]] = {
                    name: value["value"]
                    for name, value in item.items()
                    if name != "urn" and isinstance(value, dict) and "value" in value
                }
        return found

    def search_datasets(self, platform: str, env: str, query: str) -> List[str]:
        urns: List[str] = []
        for urn in self.graph.get_urns_by_filter(
            entity_types=["dataset"], platform=platform, env=env, query=query
        ):
            urns.append(urn)
            if len(urns) >= _CANDIDATES_PER_GHOST:
                break
        return urns


def is_ingested(aspects: Dict[str, Dict[str, Any]]) -> bool:
    if (aspects.get("status") or {}).get("removed"):
        return False
    return any(name in aspects for name in _INGESTED_ASPECTS)


def instance_prefix(ghost_name: str, candidate_name: str) -> Optional[Tuple[str, bool]]:
    """How the two names differ by one leading segment: (that segment, whether the
    ingested dataset is the one carrying it). None when they differ otherwise."""
    if candidate_name.endswith("." + ghost_name):
        return candidate_name[: -len(ghost_name) - 1], True
    if ghost_name.endswith("." + candidate_name):
        return ghost_name[: -len(candidate_name) - 1], False
    return None


@platform_name("DataHubLineageGhosts")
@config_class(LineageGhostsConfig)
@support_status(SupportStatus.BETA)
class LineageGhostsSource(Source):
    """Reports lineage that points at datasets nobody ingested. Emits no metadata."""

    def __init__(
        self,
        ctx: PipelineContext,
        config: LineageGhostsConfig,
        client: Optional[LineageGhostsClient] = None,
    ) -> None:
        super().__init__(ctx)
        self.config = config
        self.report = LineageGhostsReport()
        self.client = client or LineageGhostsClient(
            ctx.require_graph("The lineage ghosts report"), config.batch_size
        )

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "LineageGhostsSource":
        return cls(ctx, LineageGhostsConfig.model_validate(config_dict))

    def get_allowed_workunit_processors(self) -> List[Any]:
        # This source only reads, so it gets none of the status and browse-path processors.
        return [AutoWorkunitsReporterProcessor]

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        with self.report.new_stage("Scan lineage"):
            edges = self._count_edges()
        with self.report.new_stage("Find ghosts"):
            ghosts = self._find_ghosts(edges)
        with self.report.new_stage("Suggest instances"):
            self._suggest(ghosts)
        return []

    def _count_edges(self) -> Counter:
        """Lineage edges per destination dataset."""
        edges: Counter = Counter()
        for _, lineage in self.client.scroll_aspect("dataset", "upstreamLineage"):
            self.report.datasets_scanned += 1
            for upstream in (lineage or {}).get("upstreams", []):
                self._count(edges, upstream.get("dataset"))
        if self.config.include_data_jobs:
            for _, io in self.client.scroll_aspect("dataJob", "dataJobInputOutput"):
                self.report.data_jobs_scanned += 1
                for urn in _data_job_datasets(io or {}):
                    self._count(edges, urn)
        return edges

    def _count(self, edges: Counter, urn: Optional[str]) -> None:
        if not urn or not urn.startswith("urn:li:dataset:"):
            return
        self.report.lineage_edges_scanned += 1
        if self.config.platform_pattern.allowed(_platform_id(urn)):
            edges[urn] += 1

    def _find_ghosts(self, edges: Counter) -> List[Tuple[str, int]]:
        urns = list(edges)
        self.report.destinations_checked = len(urns)
        found = self.client.batch_get("dataset", urns, (*_INGESTED_ASPECTS, "status"))
        ghosts = [
            (urn, edges[urn]) for urn in urns if not is_ingested(found.get(urn, {}))
        ]
        ghosts.sort(key=lambda g: (-g[1], g[0]))
        for urn, count in ghosts:
            self.report.ghosts_found += 1
            self.report.edges_to_ghosts += count
            self.report.ghosts_by_platform[_platform_id(urn)] += 1
        return ghosts

    def _suggest(self, ghosts: List[Tuple[str, int]]) -> None:
        for urn, count in ghosts[: self.config.max_suggestions]:
            try:
                suggestion = self._suggest_one(urn, count)
            except Exception as e:
                self.report.warning(
                    title="Could not look up a ghost dataset",
                    message="The search for an ingested dataset with the same name failed.",
                    context=urn,
                    exc=e,
                )
                continue
            if suggestion is None:
                self.report.ghosts_without_suggestion.append(f"{count} edges -> {urn}")
                continue
            self.report.ghosts_with_suggestion += 1
            where = (
                f"instance {suggestion.instance}"
                if suggestion.instance
                else "no platform instance"
            )
            self.report.suggestions.append(
                f"{count} edges -> {urn}; ingested as {suggestion.ingested} ({where})"
            )

    def _suggest_one(self, urn: str, count: int) -> Optional[GhostSuggestion]:
        ghost = DatasetUrn.from_string(urn)
        candidates = self.client.search_datasets(
            _platform_id(urn), ghost.env, ghost.name.split(".")[-1]
        )
        candidates = [c for c in candidates if c != urn]
        if not candidates:
            return None
        found = self.client.batch_get(
            "dataset",
            candidates,
            (*_INGESTED_ASPECTS, "status", "dataPlatformInstance"),
        )
        for candidate in candidates:
            aspects = found.get(candidate, {})
            if not is_ingested(aspects):
                continue
            match = instance_prefix(ghost.name, DatasetUrn.from_string(candidate).name)
            if match is None:
                continue
            prefix, candidate_has_it = match
            instance = _instance_id(aspects.get("dataPlatformInstance"))
            # The extra segment must be the instance, not a database of the same name.
            if candidate_has_it and instance == prefix:
                return GhostSuggestion(urn, count, candidate, instance)
            if not candidate_has_it and instance is None:
                return GhostSuggestion(urn, count, candidate, None)
        return None

    def get_report(self) -> LineageGhostsReport:
        return self.report


def _platform_id(dataset_urn: str) -> str:
    return DatasetUrn.from_string(dataset_urn).get_data_platform_urn().platform_name


def _instance_id(aspect: Optional[Dict[str, Any]]) -> Optional[str]:
    if not aspect or not aspect.get("instance"):
        return None
    return DataPlatformInstanceUrn.from_string(aspect["instance"]).instance


def _data_job_datasets(io: Dict[str, Any]) -> Iterator[str]:
    for key in ("inputDatasetEdges", "outputDatasetEdges"):
        for edge in io.get(key, []):
            yield edge.get("destinationUrn")
    # Older emitters fill only the plain arrays; each dataset counts once per job.
    edge_urns = {
        edge.get("destinationUrn")
        for key in ("inputDatasetEdges", "outputDatasetEdges")
        for edge in io.get(key, [])
    }
    for key in ("inputDatasets", "outputDatasets"):
        for urn in io.get(key, []):
            if urn not in edge_urns:
                yield urn
