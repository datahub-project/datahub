import os
import pathlib
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional

import pytest
import requests
import yaml

from datahub.configuration.config_loader import EnvResolver
from datahub.ingestion.run.pipeline import Pipeline, PipelineInitError
from datahub.ingestion.source.sql_queries import (
    SqlQueriesSource,
    SqlQueriesSourceReport,
)
from datahub.testing import mce_helpers
from tests.test_helpers import fs_helpers
from tests.test_helpers.docker_helpers import wait_for_port

# Ignore dynamic timestamp fields that change on every test run
IGNORE_PATHS = [
    # Ignore auditStamp timestamps in upstreamLineage aspects
    r"root\[\d+\]\['aspect'\]\['json'\]\['upstreams'\]\[\d+\]\['auditStamp'\]\['time'\]",
    # Ignore auditStamp timestamps in patch lineage format
    r"root\[\d+\]\['aspect'\]\[\d+\]\['value'\]\['auditStamp'\]\['time'\]",
]


def check_mockserver_health(port: int) -> bool:
    """Custom health check for MockServer using /health endpoint."""
    try:
        response = requests.get(f"http://localhost:{port}/health", timeout=2)
        return response.status_code == 200
    except Exception:
        return False


@pytest.fixture(scope="module", autouse=True)
def docker_datahub_service(docker_compose_runner, pytestconfig, request):
    """Start Docker mock DataHub service for all tests."""

    test_resources_dir = pytestconfig.rootpath / "tests/integration/sql_queries"

    with docker_compose_runner(
        test_resources_dir / "docker-compose.yml", "datahub-mock", cleanup=True
    ) as docker_services:
        # The compose file exposes MockServer's port ephemerally, so a leaked
        # container from a prior run can never hold onto the port a fresh run
        # needs. Recipe ymls in this directory pick it up via ${SQL_QUERIES_MOCK_PORT}.
        mock_port = docker_services.port_for("datahub-mock", 8080)
        mp = pytest.MonkeyPatch()
        mp.setenv("SQL_QUERIES_MOCK_PORT", str(mock_port))
        request.addfinalizer(mp.undo)

        wait_for_port(
            docker_services,
            container_name="datahub-mock",
            container_port=8080,
            timeout=60,
            checker=lambda: check_mockserver_health(mock_port),
        )
        yield docker_services


@pytest.mark.parametrize(
    "recipe_file,golden_file",
    [
        ("input/basic.yml", "golden/basic.json"),
        (
            "input/basic-with-schema-resolver.yml",
            "golden/basic-with-schema-resolver.json",
        ),
        (
            "input/session-temp-tables.yml",
            "golden/session-temp-tables.json",
        ),
        (
            "input/query-deduplication.yml",
            "golden/query-deduplication.json",
        ),
        (
            "input/explicit-lineage.yml",
            "golden/explicit-lineage.json",
        ),
        (
            "input/hex-origin.yml",
            "golden/hex-origin.json",
        ),
        (
            "input/patch-lineage.yml",
            "golden/patch-lineage.json",
        ),
        (
            "input/lazy-schema-loading.yml",
            "golden/lazy-schema-loading.json",
        ),
        (
            "input/temp-table-patterns.yml",
            "golden/temp-table-patterns.json",
        ),
    ],
)
def test_sql_queries_ingestion(tmp_path, pytestconfig, recipe_file, golden_file):
    """Test SQL queries ingestion with different recipes and golden files."""
    _run_recipe(pytestconfig, recipe_file, golden_file)


def _run_recipe(
    pytestconfig: pytest.Config, recipe_file: str, golden_file: Optional[str]
) -> Pipeline:
    test_resources_dir: pathlib.Path = (
        pytestconfig.rootpath / "tests/integration/sql_queries"
    )

    # Pipeline.create() doesn't expand ${VAR} placeholders the way the CLI's
    # load_config_file() does, so resolve them here to pick up the ephemeral
    # mock server port.
    with open(test_resources_dir / recipe_file) as f:
        recipe = EnvResolver(environ=os.environ).resolve(yaml.safe_load(f))

    # Run with isolated filesystem so relative paths work
    with fs_helpers.isolated_filesystem(test_resources_dir):
        try:
            pipeline = Pipeline.create(recipe)
            pipeline.run()
            pipeline.raise_from_status()
            if golden_file is not None:
                mce_helpers.check_golden_file(
                    pytestconfig,
                    output_path="./output.json",
                    golden_path=golden_file,
                    ignore_paths=IGNORE_PATHS,
                )
        finally:
            if os.path.exists("./output.json"):
                os.remove("./output.json")
    return pipeline


# --- SchemaResolver lookup v2 --------------------------------------------------------
# Each test adds its own expectations to the running MockServer: what GMS stores
# for the casing search, the batch get and the dataset aliases backfill marker.

_SEARCH_REQUEST = {
    "method": "POST",
    "path": "/api/graphql",
    "body": {"type": "STRING", "string": "lowercasedUrn", "subString": True},
}
_BATCH_GET_REQUEST = {"method": "POST", "path": "/openapi/v3/entity/dataset/batchGet"}
_MARKER_REQUEST = {"method": "GET", "path": "/aspects/.*dataset-aliases-v1.*"}


def _v2_urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_schema.{name},PROD)"


# Stored datasets and their columns; None means stored without a schema.
_V2_STORED: Dict[str, Optional[List[str]]] = {
    "ORDERS": ["ORDER_ID", "AMOUNT"],  # SQL says `Orders`: v1 misses it
    "order_totals": ["order_id", "amount"],
    "Customers": ["CUSTOMER_ID"],  # with CUSTOMERS, a tie: both versions miss
    "CUSTOMERS": ["CUSTOMER_ID"],
    "Events": None,  # schemaless, still the only casing
}
# Every table in the queries, each searched once by v2: nothing is registered.
_V2_KEYS = [
    "order_totals",
    "orders",
    "customer_copy",
    "customers",
    "event_copy",
    "events",
]


def _v2_json(body: Any) -> Dict[str, Any]:
    return {
        "statusCode": 200,
        "headers": {"Content-Type": ["application/json"]},
        "body": body,
    }


def _v2_batch_get_entity(name: str, columns: List[str]) -> Dict[str, Any]:
    return {
        "urn": _v2_urn(name),
        "schemaMetadata": {
            "value": {
                "schemaName": name,
                "platform": "urn:li:dataPlatform:snowflake",
                "version": 0,
                "hash": "",
                "platformSchema": {
                    "com.linkedin.schema.OtherSchema": {"rawSchema": ""}
                },
                "fields": [
                    {
                        "fieldPath": column,
                        "nativeDataType": "NUMBER",
                        "type": {"type": {"com.linkedin.schema.NumberType": {}}},
                    }
                    for column in columns
                ],
            }
        },
    }


def _v2_search_results(names: List[str]) -> Dict[str, Any]:
    results = []
    for name in names:
        columns = _V2_STORED[name]
        schema = (
            None
            if columns is None
            else {
                "fields": [
                    {"fieldPath": column, "nativeDataType": "NUMBER"}
                    for column in columns
                ]
            }
        )
        results.append({"entity": {"urn": _v2_urn(name), "schemaMetadata": schema}})
    return {
        "data": {
            "scrollAcrossEntities": {"nextScrollId": None, "searchResults": results}
        }
    }


def _v2_marker_response(marker: str) -> Dict[str, Any]:
    if marker == "unreadable":
        return {"statusCode": 500, "body": "boom"}
    if marker == "absent":
        return {"statusCode": 404}
    state = {"succeeded": "SUCCEEDED", "in_progress": "IN_PROGRESS"}[marker]
    return _v2_json(
        {
            "aspect": {
                "com.linkedin.upgrade.DataHubUpgradeResult": {
                    "timestampMs": 0,
                    "state": state,
                }
            }
        }
    )


@dataclass
class _GmsCalls:
    batch_gets: int
    searches: int
    marker_reads: int


class _MockGms:
    def __init__(self, port: str) -> None:
        self.base = f"http://localhost:{port}/mockserver"
        self._ids: List[str] = []

    def _put(self, path: str, body: Any) -> requests.Response:
        response = requests.put(f"{self.base}/{path}", json=body, timeout=10)
        response.raise_for_status()
        return response

    def store(self, marker: str) -> None:
        key_searches = [
            {
                "id": f"v2-search-{key}",
                "priority": 20,
                "httpRequest": {
                    "method": "POST",
                    "path": "/api/graphql",
                    "body": {
                        "type": "STRING",
                        "string": f'"{_v2_urn(key)}"',
                        "subString": True,
                    },
                },
                "httpResponse": _v2_json(
                    _v2_search_results(
                        [name for name in _V2_STORED if name.lower() == key]
                    )
                ),
            }
            for key in _V2_KEYS
        ]
        expectations: List[Dict[str, Any]] = [
            *key_searches,
            {
                "id": "v2-search-fallback",
                "priority": 10,
                "httpRequest": _SEARCH_REQUEST,
                "httpResponse": _v2_json(_v2_search_results([])),
            },
            {
                "id": "v2-batch-get",
                "priority": 10,
                "httpRequest": _BATCH_GET_REQUEST,
                "httpResponse": _v2_json(
                    [
                        _v2_batch_get_entity(name, columns)
                        for name, columns in _V2_STORED.items()
                        if columns is not None
                    ]
                ),
            },
            {
                "id": "v2-marker",
                "priority": 10,
                "httpRequest": _MARKER_REQUEST,
                "httpResponse": _v2_marker_response(marker),
            },
        ]
        self._put("expectation", expectations)
        self._ids = [expectation["id"] for expectation in expectations]
        self._put("clear?type=LOG", {})

    def clear(self) -> None:
        for expectation_id in self._ids:
            self._put("clear?type=EXPECTATIONS", {"id": expectation_id})

    def _count(self, request: Dict[str, Any]) -> int:
        response = self._put("retrieve?type=REQUESTS&format=JSON", request)
        return len(response.json())

    def calls(self) -> _GmsCalls:
        return _GmsCalls(
            batch_gets=self._count(_BATCH_GET_REQUEST),
            searches=self._count(_SEARCH_REQUEST),
            marker_reads=self._count(_MARKER_REQUEST),
        )


@pytest.fixture
def mock_gms() -> Iterator[_MockGms]:
    gms = _MockGms(os.environ["SQL_QUERIES_MOCK_PORT"])
    yield gms
    gms.clear()


def _run_v2_recipe(
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    golden_file: Optional[str],
) -> Pipeline:
    monkeypatch.setenv("DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2", mode)
    return _run_recipe(pytestconfig, "input/schema-resolver-lookup-v2.yml", golden_file)


_V1_GOLDEN = "golden/schema-resolver-lookup-v2-off.json"
_V2_GOLDEN = "golden/schema-resolver-lookup-v2-on.json"


@pytest.mark.parametrize(
    "mode, marker, golden_file, version",
    [
        ("false", "succeeded", _V1_GOLDEN, "v1"),
        ("true", "succeeded", _V2_GOLDEN, "v2"),
        # A 404 marker reads as absent; the unit tests cover the other states.
        ("true", "absent", _V1_GOLDEN, "v1"),
        ("shadow", "succeeded", _V1_GOLDEN, "shadow"),
    ],
)
def test_schema_resolver_lookup_v2_lineage(
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    mock_gms: _MockGms,
    mode: str,
    marker: str,
    golden_file: str,
    version: str,
) -> None:
    """The marker decides v1 or v2 when the flag is on; shadow emits v1's lineage."""
    mock_gms.store(marker)
    pipeline = _run_v2_recipe(pytestconfig, monkeypatch, mode, golden_file)
    # The pipeline and the source share one graph, so the marker is read once.
    assert mock_gms.calls().marker_reads == (0 if mode == "false" else 1)
    report = pipeline.source.get_report()
    assert isinstance(report, SqlQueriesSourceReport)
    assert report.schema_resolver_report is not None
    assert report.schema_resolver_report.lookup_version == version


def test_schema_resolver_lookup_v2_unreadable_marker_fails_the_run(
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    mock_gms: _MockGms,
) -> None:
    mock_gms.store("unreadable")
    with pytest.raises(PipelineInitError) as error:
        _run_v2_recipe(pytestconfig, monkeypatch, "true", golden_file=None)
    assert "DATAHUB_SCHEMA_RESOLVER_LOOKUP_V2" in repr(error.value.__cause__)
    assert mock_gms.calls().searches == 0


def test_schema_resolver_lookup_v2_unreadable_marker_in_shadow_runs_v1(
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    mock_gms: _MockGms,
) -> None:
    mock_gms.store("unreadable")
    _run_v2_recipe(pytestconfig, monkeypatch, "shadow", _V1_GOLDEN)
    assert mock_gms.calls().searches == 0


def test_schema_resolver_lookup_v2_shadow_gms_calls(
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    mock_gms: _MockGms,
) -> None:
    """Shadow adds one search per key and one marker read to v1's calls."""
    mock_gms.store("succeeded")
    _run_v2_recipe(pytestconfig, monkeypatch, "false", golden_file=None)
    off = mock_gms.calls()

    mock_gms.store("succeeded")
    pipeline = _run_v2_recipe(pytestconfig, monkeypatch, "shadow", golden_file=None)
    shadow = mock_gms.calls()

    assert off == _GmsCalls(batch_gets=off.batch_gets, searches=0, marker_reads=0)
    assert off.batch_gets > 0
    assert shadow == _GmsCalls(
        batch_gets=off.batch_gets, searches=len(_V2_KEYS), marker_reads=1
    )
    assert isinstance(pipeline.source, SqlQueriesSource)
    report = pipeline.source.report.schema_resolver_report
    assert report is not None
    assert report.num_v2_searches == shadow.searches
