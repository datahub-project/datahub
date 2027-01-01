import json
from typing import Dict, List, Optional
from urllib.parse import parse_qs, urlparse

import requests_mock as rm

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.cube.config import CubeSourceConfig, CubeSourceReport
from datahub.ingestion.source.cube.cube import CubeSource
from datahub.ingestion.source.cube.cube_api import CubeAPIClient
from datahub.ingestion.source.cube.cube_lineage import CubeLineageBuilder
from datahub.ingestion.source.cube.models import (
    CloudDataSource,
    CubeColumnReference,
    CubeEntity,
    CubeMember,
)
from datahub.metadata.schema_classes import UpstreamLineageClass

_API_URL = "https://demo.cubecloud.dev/cubejs-api"

_DATA_SOURCES = [
    CloudDataSource(name="default", type="snowflake", database="main_db"),
    CloudDataSource(name="sales", type="snowflake", database="sales_db"),
    CloudDataSource(name="bigquery_src", type="bigquery", database="proj"),
    CloudDataSource(name="replica", type="snowflake"),
    CloudDataSource(name="legacy", type="some_new_db"),
]


def _config(**overrides: object) -> CubeSourceConfig:
    base: Dict[str, object] = {"api_url": _API_URL, "api_token": "t"}
    base.update(overrides)
    return CubeSourceConfig.model_validate(base)


def _cube(name: str, data_source: Optional[str]) -> CubeEntity:
    return CubeEntity(
        name=name,
        table_references=[
            CubeColumnReference(
                data_source=data_source, schema_name="public", table=name
            )
        ],
    )


def _upstreams(lineage: Optional[UpstreamLineageClass]) -> List[str]:
    assert lineage is not None
    return [u.dataset for u in lineage.upstreams]


def test_reference_data_source_selects_its_warehouse() -> None:
    config = _config(
        warehouse_platform_instance="main_acct",
        data_source_warehouses={"sales": {"platform_instance": "sales_acct"}},
    )
    builder = CubeLineageBuilder(
        config=config,
        ctx=PipelineContext(run_id="test"),
        warehouse_platform="snowflake",
        warehouse_database="main_db",
        report=CubeSourceReport(),
        data_sources=_DATA_SOURCES,
    )

    assert _upstreams(builder.build(_cube("orders", "default"))) == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,main_acct.main_db.public.orders,PROD)"
    ]
    assert _upstreams(builder.build(_cube("leads", "sales"))) == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,sales_acct.sales_db.public.leads,PROD)"
    ]
    assert _upstreams(builder.build(_cube("events", "bigquery_src"))) == [
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,proj.public.events,PROD)"
    ]
    # Same platform as the default and no entry: keeps the default's instance
    # and, with no database of its own, the default's database.
    assert _upstreams(builder.build(_cube("visits", "replica"))) == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,main_acct.main_db.public.visits,PROD)"
    ]
    assert dict(builder.report.cubes_per_data_source) == {
        "default": 1,
        "sales": 1,
        "bigquery_src": 1,
        "replica": 1,
    }


def test_default_override_applies_without_data_source_list() -> None:
    builder = CubeLineageBuilder(
        config=_config(data_source_warehouses={"default": {"platform_instance": "x"}}),
        ctx=PipelineContext(run_id="test"),
        warehouse_platform="postgres",
        warehouse_database="analytics",
        report=CubeSourceReport(),
    )

    assert _upstreams(builder.build(_cube("orders", None))) == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,x.analytics.public.orders,PROD)"
    ]


def test_same_type_data_source_keeps_aliased_default_platform() -> None:
    # warehouse_platform names the default's warehouse differently from the
    # type mapping (glue for athena): another source of the same type must
    # keep that platform and instance, not switch to the mapped one.
    builder = CubeLineageBuilder(
        config=_config(warehouse_platform_instance="prod"),
        ctx=PipelineContext(run_id="test"),
        warehouse_platform="glue",
        warehouse_database="db",
        report=CubeSourceReport(),
        data_sources=[
            CloudDataSource(name="default", type="athena"),
            CloudDataSource(name="athena2", type="athena"),
        ],
    )

    assert _upstreams(builder.build(_cube("orders", "athena2"))) == [
        "urn:li:dataset:(urn:li:dataPlatform:glue,prod.db.public.orders,PROD)"
    ]
    assert not builder.report.warnings


def test_same_type_data_source_follows_default_override() -> None:
    # The alias and instance set for `default` through data_source_warehouses
    # must carry to another data source of the same type.
    builder = CubeLineageBuilder(
        config=_config(
            data_source_warehouses={
                "default": {"platform": "glue", "platform_instance": "prod"}
            }
        ),
        ctx=PipelineContext(run_id="test"),
        warehouse_platform="athena",
        warehouse_database="db",
        report=CubeSourceReport(),
        data_sources=[
            CloudDataSource(name="default", type="athena"),
            CloudDataSource(name="athena2", type="athena"),
        ],
    )

    for data_source in ("default", "athena2"):
        assert _upstreams(builder.build(_cube("orders", data_source))) == [
            "urn:li:dataset:(urn:li:dataPlatform:glue,prod.db.public.orders,PROD)"
        ]


def test_sql_api_data_source_read_from_nested_or_list_response() -> None:
    client = CubeAPIClient(_config(), CubeSourceReport())
    member = CubeMember(name="count", is_measure=True)
    with rm.Mocker() as m:
        m.get(
            f"{_API_URL}/v1/sql",
            [
                {"json": {"sql": {"sql": ["SELECT 1", []], "dataSource": "sales"}}},
                {"json": [{"sql": {"sql": ["SELECT 1", []]}, "dataSource": "other"}]},
            ],
        )
        assert client.get_query_data_source("orders", member) == "sales"
        assert client.get_query_data_source("orders", member) == "other"


def test_unmapped_data_source_uses_default_warehouse_and_warns_once() -> None:
    builder = CubeLineageBuilder(
        config=_config(),
        ctx=PipelineContext(run_id="test"),
        warehouse_platform="snowflake",
        warehouse_database="main_db",
        report=CubeSourceReport(),
        data_sources=_DATA_SOURCES,
    )

    for name in ("a", "b"):
        assert _upstreams(builder.build(_cube(name, "legacy"))) == [
            f"urn:li:dataset:(urn:li:dataPlatform:snowflake,main_db.public.{name},PROD)"
        ]
    titles = [w.title for w in builder.report.warnings]
    assert titles == ["No warehouse platform for Cube data source"]


def _mock_deployment(
    m: rm.Mocker, data_sources: List[Dict[str, str]], sql_data_sources: Dict[str, str]
) -> None:
    cubes: List[Dict[str, object]] = [
        {
            "name": name,
            "type": "cube",
            "sql": f"SELECT * FROM public.{name}",
            "measures": [{"name": f"{name}.count", "type": "number"}],
            "public": name != "secret",
        }
        for name in ("orders", "events", "broken", "secret")
    ]
    m.get(f"{_API_URL}/v1/meta", json={"cubes": cubes})
    m.get(f"{_API_URL}/v1/data-sources", json={"data": {"data_sources": data_sources}})

    def sql_response(request: rm.request._RequestObjectProxy, context: object) -> Dict:
        query = json.loads(parse_qs(urlparse(request.url).query)["query"][0])
        cube = query["measures"][0].split(".")[0]
        if cube not in sql_data_sources:
            context.status_code = 400  # type: ignore[attr-defined]
            return {"error": "compile error"}
        return {"sql": {"sql": ["SELECT 1", []]}, "dataSource": sql_data_sources[cube]}

    m.get(f"{_API_URL}/v1/sql", json=sql_response)


def _lineage_by_cube(source: CubeSource) -> Dict[str, List[str]]:
    out: Dict[str, List[str]] = {}
    for wu in source.get_workunits_internal():
        aspect = wu.metadata.aspect  # type: ignore[union-attr]
        if isinstance(aspect, UpstreamLineageClass):
            urn = str(wu.metadata.entityUrn)  # type: ignore[union-attr]
            out[urn.split(",")[1]] = [u.dataset for u in aspect.upstreams]
    return out


def test_cube_data_source_resolved_via_sql_api() -> None:
    source = CubeSource(
        _config(deployment_type="CLOUD", use_metadata_api=False, include_hidden=True),
        PipelineContext(run_id="test"),
    )
    with rm.Mocker() as m:
        _mock_deployment(
            m,
            data_sources=[
                {"name": "default", "type": "postgres", "database": "analytics"},
                {"name": "bigquery_src", "type": "bigquery", "database": "proj"},
            ],
            sql_data_sources={"orders": "default", "events": "bigquery_src"},
        )
        lineage = _lineage_by_cube(source)
        sql_requests = [r for r in m.request_history if r.path.endswith("/v1/sql")]

    assert lineage["orders"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,analytics.public.orders,PROD)"
    ]
    assert lineage["events"] == [
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,proj.public.events,PROD)"
    ]
    # A failed lookup falls back to the default warehouse.
    assert lineage["broken"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,analytics.public.broken,PROD)"
    ]
    # The private cube is not looked up: Cube would refuse the query.
    assert len(sql_requests) == 3
    assert source.report.data_source_lookups_skipped_private == 1
    assert source.report.data_source_resolution_failures == 1
    assert [w.title for w in source.report.warnings] == [
        "Could not resolve Cube data sources"
    ]
    assert dict(source.report.cubes_per_data_source) == {
        "default": 3,
        "bigquery_src": 1,
    }


def test_explicit_warehouse_platform_still_resolves_data_sources() -> None:
    # warehouse_platform set and no data_source_warehouses: the data source list
    # must still be fetched, or cubes on other sources get the default platform.
    source = CubeSource(
        _config(
            deployment_type="CLOUD",
            use_metadata_api=False,
            include_hidden=True,
            warehouse_platform="postgres",
            warehouse_database="analytics",
        ),
        PipelineContext(run_id="test"),
    )
    with rm.Mocker() as m:
        _mock_deployment(
            m,
            data_sources=[
                {"name": "default", "type": "postgres", "database": "analytics"},
                {"name": "bigquery_src", "type": "bigquery", "database": "proj"},
            ],
            sql_data_sources={"orders": "default", "events": "bigquery_src"},
        )
        lineage = _lineage_by_cube(source)

    assert source.config.warehouse_platform == "postgres"
    assert lineage["orders"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,analytics.public.orders,PROD)"
    ]
    assert lineage["events"] == [
        "urn:li:dataset:(urn:li:dataPlatform:bigquery,proj.public.events,PROD)"
    ]


def test_resolve_data_sources_disabled_skips_data_source_list() -> None:
    source = CubeSource(
        _config(
            deployment_type="CLOUD",
            use_metadata_api=False,
            warehouse_platform="postgres",
            resolve_data_sources=False,
        ),
        PipelineContext(run_id="test"),
    )
    with rm.Mocker() as m:
        _mock_deployment(
            m,
            data_sources=[
                {"name": "default", "type": "postgres"},
                {"name": "bigquery_src", "type": "bigquery"},
            ],
            sql_data_sources={"events": "bigquery_src"},
        )
        lineage = _lineage_by_cube(source)
        paths = [r.path for r in m.request_history]

    assert not [p for p in paths if p.endswith(("/v1/data-sources", "/v1/sql"))]
    assert lineage["events"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,public.events,PROD)"
    ]


def test_data_source_list_failure_is_quiet_with_explicit_platform() -> None:
    source = CubeSource(
        _config(
            deployment_type="CLOUD",
            use_metadata_api=False,
            warehouse_platform="postgres",
        ),
        PipelineContext(run_id="test"),
    )
    with rm.Mocker() as m:
        _mock_deployment(m, data_sources=[], sql_data_sources={})
        m.get(f"{_API_URL}/v1/data-sources", status_code=403)
        lineage = _lineage_by_cube(source)

    assert lineage["orders"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,public.orders,PROD)"
    ]
    assert not source.report.warnings


def test_single_data_source_makes_no_sql_requests() -> None:
    source = CubeSource(
        _config(deployment_type="CLOUD", use_metadata_api=False),
        PipelineContext(run_id="test"),
    )
    with rm.Mocker() as m:
        _mock_deployment(
            m,
            data_sources=[{"name": "default", "type": "postgres"}],
            sql_data_sources={},
        )
        lineage = _lineage_by_cube(source)
        assert not [r for r in m.request_history if r.path.endswith("/v1/sql")]

    assert lineage["events"] == [
        "urn:li:dataset:(urn:li:dataPlatform:postgres,public.events,PROD)"
    ]
    assert source.report.data_source_resolution_failures == 0


def test_unknown_data_source_without_list_warns_once() -> None:
    # No data source list (it could not be fetched): a cube naming another
    # data source still gets the default warehouse, but no longer silently.
    builder = CubeLineageBuilder(
        config=_config(),
        ctx=PipelineContext(run_id="test"),
        warehouse_platform="snowflake",
        warehouse_database="main_db",
        report=CubeSourceReport(),
    )

    assert _upstreams(builder.build(_cube("orders", "default"))) == [
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,main_db.public.orders,PROD)"
    ]
    assert not builder.report.warnings
    for name in ("a", "b"):
        assert _upstreams(builder.build(_cube(name, "bigquery_src"))) == [
            f"urn:li:dataset:(urn:li:dataPlatform:snowflake,main_db.public.{name},PROD)"
        ]
    assert [w.title for w in builder.report.warnings] == [
        "Unknown warehouse for Cube data source"
    ]
