from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.lineage_ghosts.lineage_ghosts import (
    LineageGhostsClient,
    LineageGhostsConfig,
    LineageGhostsSource,
    instance_prefix,
)

Aspects = Dict[str, Dict[str, Any]]


def _urn(name: str, instance: Optional[str] = None, platform: str = "snowflake") -> str:
    return make_dataset_urn_with_platform_instance(
        platform, name, platform_instance=instance, env="PROD"
    )


def _ingested(instance: Optional[str] = None, platform: str = "snowflake") -> Aspects:
    aspects: Aspects = {"datasetProperties": {"name": "t"}}
    if instance:
        aspects["dataPlatformInstance"] = {
            "platform": f"urn:li:dataPlatform:{platform}",
            "instance": f"urn:li:dataPlatformInstance:(urn:li:dataPlatform:{platform},{instance})",
        }
    return aspects


class _FakeClient(LineageGhostsClient):
    def __init__(
        self,
        lineage: Dict[str, List[str]],
        stored: Dict[str, Aspects],
        jobs: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> None:
        self.lineage = lineage
        self.stored = stored
        self.jobs = jobs or {}

    def scroll_aspect(
        self, entity: str, aspect: str
    ) -> Iterator[Tuple[str, Optional[Dict[str, Any]]]]:
        if entity == "dataset":
            for urn, upstreams in self.lineage.items():
                yield urn, {"upstreams": [{"dataset": u} for u in upstreams]}
        else:
            yield from self.jobs.items()

    def batch_get(
        self, entity: str, urns: Sequence[str], aspects: Sequence[str]
    ) -> Dict[str, Aspects]:
        return {urn: self.stored[urn] for urn in urns if urn in self.stored}

    def search_datasets(self, platform: str, env: str, query: str) -> List[str]:
        return [
            urn
            for urn in self.stored
            if f"dataPlatform:{platform}," in urn and query in urn
        ]


def _run(client: _FakeClient, **config: Any) -> LineageGhostsSource:
    source = LineageGhostsSource(
        PipelineContext(run_id="t"),
        LineageGhostsConfig.model_validate(config),
        client=client,
    )
    assert list(source.get_workunits()) == []
    assert not source.report.warnings
    return source


def test_ghost_without_instance_is_matched_to_the_instance_that_ingested_it() -> None:
    real = _urn("db.s.orders", "prod_a")
    ghost = _urn("db.s.orders")
    client = _FakeClient(
        lineage={_urn("reports.r1"): [ghost], _urn("reports.r2"): [ghost, real]},
        stored={real: _ingested("prod_a")},
    )

    report = _run(client).report

    assert (report.ghosts_found, report.edges_to_ghosts) == (1, 2)
    assert report.ghosts_by_platform == {"snowflake": 1}
    assert list(report.suggestions) == [
        f"2 edges -> {ghost}; ingested as {real} (instance prod_a)"
    ]


def test_ghost_with_a_wrong_instance_is_matched_to_the_instance_free_dataset() -> None:
    real = _urn("db.s.orders")
    ghost = _urn("db.s.orders", "guessed")
    client = _FakeClient(lineage={_urn("r"): [ghost]}, stored={real: _ingested()})

    report = _run(client).report

    assert list(report.suggestions) == [
        f"1 edges -> {ghost}; ingested as {real} (no platform instance)"
    ]


def test_a_database_named_like_the_prefix_is_not_an_instance_match() -> None:
    # "prod_a.db.s.orders" exists, but prod_a is a database there, not the instance.
    other = _urn("prod_a.db.s.orders")
    ghost = _urn("db.s.orders")
    client = _FakeClient(lineage={_urn("r"): [ghost]}, stored={other: _ingested()})

    report = _run(client).report

    assert report.ghosts_with_suggestion == 0
    assert list(report.ghosts_without_suggestion) == [f"1 edges -> {ghost}"]


def test_soft_deleted_and_lineage_only_datasets_are_ghosts() -> None:
    removed = _urn("db.s.removed")
    lineage_only = _urn("db.s.lineage_only")
    real = _urn("db.s.real")
    client = _FakeClient(
        lineage={_urn("r"): [removed, lineage_only, real]},
        stored={
            removed: {**_ingested(), "status": {"removed": True}},
            lineage_only: {"status": {"removed": False}},
            real: _ingested(),
        },
    )

    report = _run(client).report

    assert (report.destinations_checked, report.ghosts_found) == (3, 2)


def test_data_job_edges_count_once_and_platform_pattern_filters() -> None:
    ghost = _urn("db.s.orders")
    pg_ghost = _urn("app.public.users", platform="postgres")
    client = _FakeClient(
        lineage={},
        stored={},
        jobs={
            "urn:li:dataJob:(urn:li:dataFlow:(airflow,dag,PROD),task)": {
                "inputDatasetEdges": [{"destinationUrn": ghost}],
                # Legacy arrays repeat the edges; they must not be counted twice.
                "inputDatasets": [ghost],
                "outputDatasets": [pg_ghost],
            }
        },
    )

    report = _run(client, platform_pattern={"allow": ["snowflake"]}).report

    assert report.data_jobs_scanned == 1
    assert (report.ghosts_found, report.edges_to_ghosts) == (1, 1)
    assert report.ghosts_by_platform == {"snowflake": 1}


def test_instance_prefix() -> None:
    assert instance_prefix("db.s.t", "prod_a.db.s.t") == ("prod_a", True)
    assert instance_prefix("guess.db.s.t", "db.s.t") == ("guess", False)
    assert instance_prefix("db.s.t", "db.other.t") is None
