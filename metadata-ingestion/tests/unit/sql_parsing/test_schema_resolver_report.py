"""The counters of every schema resolver built for a graph reach the run's report once."""

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Optional
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.report import Report
from datahub.ingestion.api.source import Source, SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.ingestion.run.pipeline import Pipeline
from datahub.sql_parsing.schema_resolver_provider import make_schema_resolver
from datahub.sql_parsing.schema_resolver_report import (
    SchemaResolverReport,
    collect_schema_resolver_report,
    record_schema_resolver_report,
)
from datahub.sql_parsing.sqlglot_lineage import create_lineage_sql_parsed_result
from datahub.utilities.server_config_util import RestServiceConfig

_ENV_VAR = "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2"


@pytest.fixture
def graph() -> DataHubGraph:
    with patch("datahub.emitter.rest_emitter.DataHubRestEmitter.test_connection"):
        graph = DataHubGraph(DatahubClientConfig(server="http://fake-domain.local"))
    graph._server_config = RestServiceConfig(
        raw_config={"versions": {"acryldata/datahub": {"version": "v1.8.0"}}}
    )
    return graph


class _SqlParsingSource(Source):
    """Parses SQL through the shared helper and reports nothing about it."""

    def __init__(self, ctx: PipelineContext):
        super().__init__(ctx)
        self.report = SourceReport()

    @classmethod
    def create(
        cls, config_dict: Dict[str, Any], ctx: PipelineContext
    ) -> "_SqlParsingSource":
        return cls(ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        create_lineage_sql_parsed_result(
            query="select id from db.s.orders",
            default_db=None,
            platform="snowflake",
            platform_instance=None,
            env="PROD",
            graph=self.ctx.graph,
        )
        return []

    def get_report(self) -> SourceReport:
        return self.report


@pytest.mark.parametrize(
    "mode, version, searches", [(None, "v1", 0), ("shadow", "shadow", 1)]
)
def test_run_report_shows_resolver_counters_of_a_source_that_does_not(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    graph: DataHubGraph,
    mode: Optional[str],
    version: str,
    searches: int,
) -> None:
    if mode is None:
        monkeypatch.delenv(_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(_ENV_VAR, mode)

    with (
        patch(
            "datahub.ingestion.run.pipeline.source_registry.get",
            return_value=_SqlParsingSource,
        ),
        patch.object(Pipeline, "_configure_reporting"),
        patch.object(graph, "get_entities", return_value={}),
        patch.object(graph, "_bulk_fetch_dataset_schemas", return_value=iter([])),
    ):
        pipeline = Pipeline.create(
            {"source": {"type": "fake"}, "sink": {"type": "blackhole"}}
        )
        pipeline.graph = pipeline.ctx.graph = graph
        pipeline.run()
        structured = pipeline._get_structured_report()["source"]["report"]
        # Cleared, so that the printed summary has to collect the block itself.
        pipeline.source.get_report().graph_schema_resolver = None
        pipeline.pretty_print_summary()
        # A later read must not mistake the first one's block for the source's own.
        structured_again = pipeline._get_structured_report()["source"]["report"]

    assert "graph_schema_resolver" in capsys.readouterr().out
    for report in (structured, structured_again):
        counters = report["graph_schema_resolver"]
        assert counters["lookup_version"] == version
        assert counters["num_schema_cache_misses"] == 1
        assert counters["num_v2_searches"] == searches


@dataclass
class _NestedReport(Report):
    schema_resolver: Optional[SchemaResolverReport] = None


@dataclass
class _SourceReportWithOwnBlocks(SourceReport):
    aggregator: _NestedReport = field(default_factory=_NestedReport)
    own_resolver: Optional[SchemaResolverReport] = None


def test_collect_leaves_out_what_the_source_report_already_shows(
    graph: DataHubGraph,
) -> None:
    def new_report() -> SchemaResolverReport:
        # A resolver that never calls DataHub is recorded too.
        return make_schema_resolver(
            platform="snowflake", graph=graph, attach_graph=False
        ).report

    source_report = _SourceReportWithOwnBlocks(
        aggregator=_NestedReport(new_report()),
        own_resolver=new_report(),
    )
    assert collect_schema_resolver_report(graph, shown_in=source_report) is None

    new_report().num_schema_cache_hits = 2
    collected = collect_schema_resolver_report(graph, shown_in=source_report)
    assert collected is not None
    assert collected.num_schema_cache_hits == 2


def test_collect_merges_counters_and_samples() -> None:
    graph = MagicMock()
    first = SchemaResolverReport(lookup_version="shadow", num_v2_searches=2)
    first.v2_rule_counts["only_casing"] = 1
    first.v2_found_v1_missed.extend(f"first_{i}" for i in range(12))
    second = SchemaResolverReport(lookup_version="shadow", num_v2_searches=3)
    second.v2_rule_counts["only_casing"] = 4
    second.v2_found_v1_missed.extend(f"second_{i}" for i in range(10))
    for report in (first, second, second):
        record_schema_resolver_report(graph, report)

    merged = collect_schema_resolver_report(graph)

    assert merged is not None
    assert merged.lookup_version == "shadow"
    assert merged.num_v2_searches == 5
    assert merged.v2_rule_counts == {"only_casing": 5}
    assert len(merged.v2_found_v1_missed) == 22
    assert merged.v2_found_v1_missed.sampled
    # Odds of drawing no sample of the second report: 1 in 184,756.
    assert any(s.startswith("second") for s in merged.v2_found_v1_missed)
    assert first.num_v2_searches == 2
