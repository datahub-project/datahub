import pathlib
from typing import Any, Dict, Iterator, List, Optional
from unittest.mock import MagicMock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.sink.file import write_metadata_file
from datahub.ingestion.source.redash import RedashConfig, RedashSource
from datahub.metadata.schema_classes import (
    ChartInfoClass,
    DashboardInfoClass,
    DataPlatformInstanceClass,
)
from datahub.testing import mce_helpers

RESOURCES = pathlib.Path(__file__).parent
CONNECT_URI = "http://localhost:5000"
UPDATED_AT = "2021-08-13T19:14:15.288Z"

DASHBOARD_LIST = [
    {"id": 1, "name": "Sales", "slug": "sales", "is_draft": False},
    {"id": 2, "name": "Ops", "slug": "ops", "is_draft": False},
    {"id": 3, "name": "Draft dashboard", "slug": "draft", "is_draft": True},
]
DASHBOARDS: Dict[int, Dict[str, Any]] = {
    1: {
        "id": 1,
        "name": "Sales",
        "slug": "sales",
        "updated_at": UPDATED_AT,
        "changed_by": {"username": "alice"},
        "widgets": [
            {
                "text": "Sales overview",
                "options": {"position": {"col": 0, "row": 0}},
            },
            {"visualization": {"id": 10}},
            {"visualization": {"id": 11}},
        ],
    },
    2: {
        "id": 2,
        "name": "Ops",
        "slug": "ops",
        "updated_at": UPDATED_AT,
        "widgets": [{"visualization": {"id": 12}}],
    },
}
QUERY_LIST = [
    {"id": 4, "name": "Orders", "is_draft": False},
    {"id": 5, "name": "Draft query", "is_draft": True},
    {"id": 6, "name": "Cached results", "is_draft": False},
]
QUERIES: Dict[int, Dict[str, Any]] = {
    4: {
        "id": 4,
        "name": "Orders",
        "data_source_id": 1,
        "query": "SELECT order_id, amount FROM orders",
        "visualizations": [
            {
                "id": 10,
                "name": "Chart",
                "type": "CHART",
                "options": {"globalSeriesType": "pie"},
                "updated_at": UPDATED_AT,
            },
            {
                "id": 11,
                "name": "Sankey",
                "type": "SANKEY",
                "description": "Unmapped visualization type",
                "updated_at": UPDATED_AT,
            },
        ],
    },
    6: {
        "id": 6,
        "name": "Cached results",
        "data_source_id": 2,
        "query": "SELECT 1",
        "visualizations": [
            {"id": 12, "name": "Table", "type": "TABLE", "updated_at": UPDATED_AT}
        ],
    },
}
DATA_SOURCES: Dict[int, Dict[str, Any]] = {
    1: {"id": 1, "type": "pg", "syntax": "sql", "options": {"dbname": "analytics"}},
    # A "results" source without a name has no database, so its charts get no inputs.
    2: {"id": 2, "type": "results", "syntax": "sql"},
}


def _response(payload: Any) -> MagicMock:
    resp = MagicMock(status_code=200)
    resp.json.return_value = payload
    return resp


def _page(items: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {"count": len(items), "results": items}


def _mock_client() -> MagicMock:
    # Dashboards are processed in list order (parallelism=1): the first reads the Redash
    # version (>= 10, URL by id), the second fails to and falls back to < 10 (URL by slug).
    status_responses: Iterator[MagicMock] = iter(
        [
            _response({"version": "10.1.0"}),
            MagicMock(json=MagicMock(side_effect=ValueError)),
        ]
    )

    def get(url: str) -> MagicMock:
        if url == f"{CONNECT_URI}/api":
            return _response({})
        if url == "status.json":
            return next(status_responses)
        prefix, _, item_id = url.rpartition("/")
        if prefix == "api/dashboards":
            return _response(DASHBOARDS[int(item_id)])
        if prefix == "/api/queries":
            return _response(QUERIES[int(item_id)])
        if prefix == "/api/data_sources":
            return _response(DATA_SOURCES[int(item_id)])
        raise AssertionError(f"unexpected Redash call {url}")

    client = MagicMock()
    client._get.side_effect = get
    client.dashboards.side_effect = lambda *args, **kwargs: _page(DASHBOARD_LIST)
    client.queries.side_effect = lambda *args, **kwargs: _page(QUERY_LIST)
    return client


@pytest.mark.parametrize(
    "parse_table_names_from_sql, platform_instance, golden",
    [
        (False, None, "redash_golden.json"),
        (True, None, "redash_parse_sql_golden.json"),
        (False, "my_redash", "redash_platform_instance_golden.json"),
    ],
)
def test_redash_golden(
    pytestconfig: pytest.Config,
    tmp_path: pathlib.Path,
    parse_table_names_from_sql: bool,
    platform_instance: Optional[str],
    golden: str,
) -> None:
    source = RedashSource(
        ctx=PipelineContext(run_id="redash-golden-test"),
        config=RedashConfig(
            connect_uri=CONNECT_URI,
            parse_table_names_from_sql=parse_table_names_from_sql,
            platform_instance=platform_instance,
            parallelism=1,
        ),
    )
    source.client = _mock_client()

    workunits = list(source.get_workunits())

    assert not source.get_report().failures
    assert list(source.report.filtered) == ["Draft query", "Draft dashboard"]
    output_path = tmp_path / golden
    write_metadata_file(output_path, [wu.metadata for wu in workunits])
    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=output_path,
        golden_path=RESOURCES / golden,
        fail_on_output_mces=True,
    )


@pytest.mark.parametrize(
    "platform_instance, expected_prefix, expected_instance_urn",
    [
        (None, "", None),
        ("", "", None),
        (
            "my_redash",
            "my_redash.",
            "urn:li:dataPlatformInstance:(urn:li:dataPlatform:redash,my_redash)",
        ),
    ],
)
def test_redash_platform_instance(
    platform_instance: Optional[str],
    expected_prefix: str,
    expected_instance_urn: Optional[str],
) -> None:
    source = RedashSource(
        ctx=PipelineContext(run_id="redash-platform-instance-test"),
        config=RedashConfig(
            connect_uri=CONNECT_URI,
            platform_instance=platform_instance,
            parallelism=1,
        ),
    )
    source.client = _mock_client()

    workunits = list(source.get_workunits())
    assert not source.get_report().failures

    dashboard_infos: Dict[str, DashboardInfoClass] = {}
    chart_infos: Dict[str, ChartInfoClass] = {}
    dpi_aspects: Dict[str, DataPlatformInstanceClass] = {}

    for wu in workunits:
        if not isinstance(wu.metadata, MetadataChangeProposalWrapper):
            continue
        assert wu.metadata.entityUrn is not None
        if isinstance(wu.metadata.aspect, DashboardInfoClass):
            dashboard_infos[wu.metadata.entityUrn] = wu.metadata.aspect
        elif isinstance(wu.metadata.aspect, ChartInfoClass):
            chart_infos[wu.metadata.entityUrn] = wu.metadata.aspect
        elif isinstance(wu.metadata.aspect, DataPlatformInstanceClass):
            dpi_aspects[wu.metadata.entityUrn] = wu.metadata.aspect

    expected_dashboards = {
        f"urn:li:dashboard:(redash,{expected_prefix}1)",
        f"urn:li:dashboard:(redash,{expected_prefix}2)",
    }
    expected_charts = {
        f"urn:li:chart:(redash,{expected_prefix}10)",
        f"urn:li:chart:(redash,{expected_prefix}11)",
        f"urn:li:chart:(redash,{expected_prefix}12)",
    }

    assert set(dashboard_infos) == expected_dashboards
    assert set(chart_infos) == expected_charts
    assert set(dpi_aspects) == expected_dashboards | expected_charts

    assert dashboard_infos[f"urn:li:dashboard:(redash,{expected_prefix}1)"].charts == [
        f"urn:li:chart:(redash,{expected_prefix}10)",
        f"urn:li:chart:(redash,{expected_prefix}11)",
    ]
    assert chart_infos[f"urn:li:chart:(redash,{expected_prefix}10)"].inputs == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,analytics,PROD)"
    ]

    for dpi in dpi_aspects.values():
        assert dpi.platform == "urn:li:dataPlatform:redash"
        assert dpi.instance == expected_instance_urn
