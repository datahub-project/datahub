"""The run report shows the counters of each schema resolver built for its graph, by name."""

from pathlib import Path
from typing import Optional
from unittest.mock import patch

import pytest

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


@pytest.fixture
def pipeline(graph: DataHubGraph, tmp_path: Path) -> Pipeline:
    pipeline = Pipeline.create(
        {
            "source": {"type": "file", "config": {"path": str(tmp_path)}},
            "sink": {"type": "blackhole"},
        },
        report_to=None,
    )
    pipeline.graph = graph
    pipeline.run()
    return pipeline


@pytest.mark.parametrize(
    "mode, version", [("false", "v1"), ("shadow", "shadow"), ("true", "v2")]
)
def test_run_report_shows_every_counter_of_each_resolver(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    graph: DataHubGraph,
    pipeline: Pipeline,
    mode: str,
    version: str,
) -> None:
    monkeypatch.setenv(_ENV_VAR, mode)
    monkeypatch.setattr(graph, "get_entities", lambda **_: {})
    monkeypatch.setattr(graph, "_bulk_fetch_dataset_schemas", lambda **_: iter([]))
    for platform in ("snowflake", "redshift"):
        create_lineage_sql_parsed_result(
            query="select id from db.s.orders",
            default_db=None,
            platform=platform,
            platform_instance=None,
            env="PROD",
            graph=graph,
        )

    # Printed first, so that the summary has to collect the reports itself.
    pipeline.pretty_print_summary()
    assert "'redshift (PROD)': {" in capsys.readouterr().out
    pipeline.source.get_report().schema_resolvers = None

    listed = pipeline._get_structured_report()["source"]["report"]["schema_resolvers"]
    assert list(listed) == ["snowflake (PROD)", "redshift (PROD)"]
    for counters in listed.values():
        assert counters.keys() == SchemaResolverReport().as_obj().keys()
        assert counters["num_table_lookups"] == 1
        assert counters["lookup_version"] == version


def test_run_report_without_resolvers_has_no_list(pipeline: Pipeline) -> None:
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
