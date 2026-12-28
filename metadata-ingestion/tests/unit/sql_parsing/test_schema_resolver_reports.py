"""The run report shows the counters of each schema resolver built for its graph, by name."""

from typing import Any, Dict, Iterable, List, Optional
from unittest.mock import patch

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import Source, SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.ingestion.run.pipeline import Pipeline
from datahub.sql_parsing.schema_resolver import SchemaResolverReport
from datahub.sql_parsing.schema_resolver_provider import make_schema_resolver
from datahub.sql_parsing.schema_resolver_reports import (
    collect_schema_resolver_reports,
    printable_schema_resolver_reports,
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
    """Parses one query per configured platform and reports nothing about it."""

    def __init__(self, platforms: List[str], ctx: PipelineContext):
        super().__init__(ctx)
        self.platforms = platforms
        self.report = SourceReport()

    @classmethod
    def create(
        cls, config_dict: Dict[str, Any], ctx: PipelineContext
    ) -> "_SqlParsingSource":
        return cls(config_dict["platforms"], ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        for platform in self.platforms:
            create_lineage_sql_parsed_result(
                query="select id from db.s.orders",
                default_db=None,
                platform=platform,
                platform_instance=None,
                env="PROD",
                graph=self.ctx.graph,
            )
        return []

    def get_report(self) -> SourceReport:
        return self.report


def _run(graph: DataHubGraph, platforms: List[str]) -> Pipeline:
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
            {
                "source": {"type": "fake", "config": {"platforms": platforms}},
                "sink": {"type": "blackhole"},
            }
        )
        pipeline.graph = pipeline.ctx.graph = graph
        pipeline.run()
    return pipeline


_V1_COUNTERS = {
    "num_table_lookups": 1,
    "num_schema_cache_misses": 1,
    "lookup_version": "v1",
}
_SHADOW_COUNTERS = {
    "num_table_lookups": 1,
    "num_schema_cache_misses": 1,
    "lookup_version": "shadow",
    "v2_rule_counts": {"no_casing_chosen": 1},
    "num_v2_searches": 1,
    "num_v2_comparisons": 1,
}


_V2_COUNTERS = {
    "num_table_lookups": 1,
    "lookup_version": "v2",
    "v2_rule_counts": {"no_casing_chosen": 1},
    "num_v2_searches": 1,
}


@pytest.mark.parametrize(
    "mode, counters",
    [(None, _V1_COUNTERS), ("shadow", _SHADOW_COUNTERS), ("true", _V2_COUNTERS)],
)
def test_run_report_shows_every_counter_of_each_resolver(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    graph: DataHubGraph,
    mode: Optional[str],
    counters: Dict[str, object],
) -> None:
    if mode is None:
        monkeypatch.delenv(_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(_ENV_VAR, mode)

    pipeline = _run(graph, ["snowflake", "redshift"])
    structured = pipeline._get_structured_report()["source"]["report"]
    # Cleared, so that the printed summary has to collect the reports itself.
    pipeline.source.get_report().schema_resolvers = None
    pipeline.pretty_print_summary()

    all_counters = {**SchemaResolverReport().as_obj(), **counters}
    assert structured["schema_resolvers"] == {
        "snowflake (PROD)": all_counters,
        "redshift (PROD)": all_counters,
    }
    assert "'redshift (PROD)': {" in capsys.readouterr().out


def test_run_report_of_a_source_that_parses_no_sql_has_no_resolvers(
    graph: DataHubGraph,
) -> None:
    pipeline = _run(graph, [])

    report = pipeline._get_structured_report()["source"]["report"]
    assert "schema_resolvers" not in report


def _new_report(
    graph: DataHubGraph, platform: str, report: Optional[SchemaResolverReport] = None
) -> SchemaResolverReport:
    # attach_graph=False: a resolver that never calls DataHub is recorded too.
    return make_schema_resolver(
        platform=platform,
        platform_instance="my_instance",
        graph=graph,
        attach_graph=False,
        report=report,
    ).report


def test_most_table_lookups_come_first_up_to_the_limit(graph: DataHubGraph) -> None:
    for i in range(13):
        _new_report(graph, f"platform{i}").num_table_lookups = i

    names = [f"platform{i}, my_instance (PROD)" for i in reversed(range(13))]
    assert list(collect_schema_resolver_reports(graph)) == names

    printable = printable_schema_resolver_reports(graph)
    assert list(printable) == [*names[:10], "not shown"]
    assert printable["not shown"] == "3 more"


def test_resolvers_with_the_same_name_are_numbered(graph: DataHubGraph) -> None:
    first, second = _new_report(graph, "snowflake"), _new_report(graph, "snowflake")

    reports = collect_schema_resolver_reports(graph)

    assert reports["snowflake, my_instance (PROD)"] is first
    assert reports["snowflake, my_instance (PROD) #2"] is second


def test_resolvers_that_share_a_report_are_shown_once(graph: DataHubGraph) -> None:
    shared = SchemaResolverReport()
    for platform in ("snowflake", "redshift", "snowflake"):
        _new_report(graph, platform, shared)

    assert list(collect_schema_resolver_reports(graph)) == [
        "snowflake, my_instance (PROD) + redshift, my_instance (PROD)"
    ]
