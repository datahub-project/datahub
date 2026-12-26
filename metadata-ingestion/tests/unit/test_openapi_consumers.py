import json
import pathlib
import time
from typing import Any, Dict, List, Optional

import pytest
import yaml
from pydantic import ValidationError

from datahub.configuration.git import GitInfo
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.openapi_consumers import (
    ApiCatalog,
    OpenApiConsumersSource,
    find_calls,
)
from datahub.metadata.schema_classes import (
    ApplicationLineageClass,
    ApplicationPropertiesClass,
)

SPEC: Dict[str, Any] = {
    "openapi": "3.0.0",
    "paths": {
        "/": {"get": {}},
        "/api/v1/orders": {"get": {}, "post": {}},
        "/api/v1/orders/{orderId}": {"get": {}, "delete": {}},
        "/api/v1/carts/{id}/items": {"put": {}},
        "/api/v1/stores": {"get": {}},
    },
}
KOTLIN = """
const val V1 = "v1"
interface OrderService {
    @GET("/api/$V1/orders")
    suspend fun list(): Orders
    @POST(value = "/api/${V1}/orders")
    suspend fun create(@Body order: Order): Order
    // @DELETE("/api/v1/orders/{id}")
    @PUT("/api/v1/carts/{cartId}/items")
    suspend fun put(@Path("cartId") id: Int)
}
"""
SWIFT = r"""
enum OrderAPI {
    var path: String {
        switch self {
        case .stores: return "/api/v1/stores"
        case .order(let id): return "/api/v1/orders/\(id.uuidString())"
        }
    }
}
"""
TYPESCRIPT = """
/* fetch("/api/v1/carts/1/items") */
const url = `${process.env.BASE}/v1/orders/${order.id}?lang=${lang}`
export const remove = () => request(url, "DELETE")
export const all = () => client.get<Order[]>('https://shop.example.com/api/v1/orders')
export const add = () => fetch("/api/v1/orders", { method: "POST" })
"""


def _write(root: pathlib.Path, files: Dict[str, str]) -> None:
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


@pytest.fixture
def spec_file(tmp_path: pathlib.Path) -> str:
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(SPEC))
    return str(path)


def _source(spec: str, **config: Any) -> OpenApiConsumersSource:
    return OpenApiConsumersSource.create(
        {"application": "shop", "apis": [{"name": "orders", "spec": spec}], **config},
        PipelineContext(run_id="test"),
    )


def _run(source: OpenApiConsumersSource) -> List[MetadataChangeProposalWrapper]:
    mcps = [wu.metadata for wu in source.get_workunits_internal()]
    assert all(isinstance(m, MetadataChangeProposalWrapper) for m in mcps)
    return mcps  # type: ignore[return-value]


def _edges(source: OpenApiConsumersSource) -> Dict[str, Optional[str]]:
    (mcp,) = [m for m in _run(source) if isinstance(m.aspect, ApplicationLineageClass)]
    assert mcp.entityUrn == "urn:li:application:shop"
    assert isinstance(mcp.aspect, ApplicationLineageClass)
    return {
        e.destinationUrn.replace("urn:li:api:orders/", ""): (e.properties or {}).get(
            "location"
        )
        for e in mcp.aspect.inputEdges or []
    }


@pytest.mark.parametrize(
    "name, code, expected",
    [
        pytest.param(
            "Api.kt",
            KOTLIN,
            {
                "GET/api/v1/orders": "Api.kt:4",
                "POST/api/v1/orders": "Api.kt:6",
                "PUT/api/v1/carts/{id}/items": "Api.kt:9",
            },
            id="kotlin",
        ),
        pytest.param(
            "Api.swift", SWIFT, {"GET/api/v1/stores": "Api.swift:5"}, id="swift"
        ),
        pytest.param(
            "api.ts",
            TYPESCRIPT,
            {
                "DELETE/api/v1/orders/{orderId}": "api.ts:3",
                "GET/api/v1/orders": "api.ts:5",
                "POST/api/v1/orders": "api.ts:6",
            },
            id="typescript",
        ),
    ],
)
def test_finds_calls(
    tmp_path: pathlib.Path,
    spec_file: str,
    name: str,
    code: str,
    expected: Dict[str, str],
) -> None:
    _write(tmp_path / "app", {name: code})
    assert _edges(_source(spec_file, path=tmp_path / "app")) == expected


def test_unknown_method_is_reported_and_not_guessed(
    tmp_path: pathlib.Path, spec_file: str
) -> None:
    _write(tmp_path / "app", {"Api.swift": SWIFT})
    source = _source(spec_file, path=tmp_path / "app")
    _run(source)

    assert list(source.report.calls_with_unknown_method) == [
        "/api/v1/orders/{orderId} at Api.swift:6"
    ]


def test_skips_tests_links_and_large_files(
    tmp_path: pathlib.Path, spec_file: str
) -> None:
    call = 'fetch("/api/v1/stores")'
    _write(
        tmp_path / "app",
        {
            "src/a.ts": call,
            "src/a.test.ts": call,
            "node_modules/lib/a.ts": call,
            "src/large.ts": call + " " * 200,
            "src/a.md": call,
        },
    )
    _write(tmp_path, {"outside.ts": call})
    (tmp_path / "app/src/link.ts").symlink_to(tmp_path / "outside.ts")
    source = _source(spec_file, path=tmp_path / "app", max_file_size_bytes=100)

    assert _edges(source) == {"GET/api/v1/stores": "src/a.ts:1"}
    assert source.report.files_scanned == 1
    assert list(source.report.files_too_large) == ["src/large.ts"]


def test_base_path_and_paths_shared_by_services(tmp_path: pathlib.Path) -> None:
    v2 = {"swagger": "2.0", "basePath": "/shop", "paths": {"/items": {"get": {}}}}
    other = {"openapi": "3.0.0", "paths": {"/items": {"get": {}}, "/pay": {"post": {}}}}
    _write(
        tmp_path,
        {
            "v2.yaml": yaml.safe_dump(v2),
            "other.yaml": yaml.safe_dump(other),
            "app/a.ts": 'get("/shop/items"); get("/items"); post("/pay")',
        },
    )
    source = _source(
        "",
        path=tmp_path / "app",
        apis=[
            {"name": "v2", "spec": str(tmp_path / "v2.yaml")},
            {"name": "other", "spec": str(tmp_path / "other.yaml")},
        ],
    )

    assert set(_edges(source)) == {
        "urn:li:api:v2/GET/items",
        "urn:li:api:other/POST/pay",
    }


def test_application_properties_only_when_named(
    tmp_path: pathlib.Path, spec_file: str
) -> None:
    _write(tmp_path / "app", {"Api.kt": KOTLIN})
    app = tmp_path / "app"

    unnamed = [m.aspect for m in _run(_source(spec_file, path=app))]
    assert not any(isinstance(a, ApplicationPropertiesClass) for a in unnamed)
    named = _run(_source(spec_file, path=app, application_name="Shop"))[0].aspect
    assert isinstance(named, ApplicationPropertiesClass)
    assert named.name == "Shop"


def test_emits_nothing_without_complete_input(
    tmp_path: pathlib.Path, spec_file: str
) -> None:
    _write(tmp_path / "app", {"a.ts": "const a = 1"})

    no_calls = _source(spec_file, path=tmp_path / "app")
    assert _run(no_calls) == []
    assert [w.title for w in no_calls.report.warnings] == ["No API Calls Found"]
    no_spec = _source(str(tmp_path / "missing.json"), path=tmp_path / "app")
    assert _run(no_spec) == []
    assert [f.title for f in no_spec.report.failures] == ["Failed to Load OpenAPI Spec"]
    no_code = _source(spec_file, path=tmp_path / "missing")
    assert _run(no_code) == []
    assert [f.title for f in no_code.report.failures] == ["Source Code Not Found"]


def test_git_checkout(
    tmp_path: pathlib.Path, spec_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write(tmp_path / "checkout", {"app/Api.kt": KOTLIN})
    _write(tmp_path / "secret", {"Api.kt": KOTLIN})
    monkeypatch.setattr(
        GitInfo, "clone", lambda self, tmp_path_=None, **_: tmp_path / "checkout"
    )
    git_info = {"repo": "acme/shop"}

    assert _edges(_source(spec_file, git_info=git_info, path="app"))
    outside = _source(spec_file, git_info=git_info, path="../secret")
    assert _run(outside) == []
    assert [f.title for f in outside.report.failures] == ["Source Code Not Found"]


def test_requires_source_code_location(spec_file: str) -> None:
    with pytest.raises(ValidationError):
        _source(spec_file)


@pytest.mark.parametrize(
    "unit", ['"\\"', '"\\(', "/*a", "`${", "'\\'", '"\\((', "@GET(", "const a "]
)
def test_adversarial_code_is_scanned_in_linear_time(unit: str) -> None:
    catalog = ApiCatalog()
    catalog.add_spec("orders", SPEC)
    code = unit * (400_000 // len(unit))
    started = time.monotonic()
    assert list(find_calls(code, catalog, {})) == []
    assert time.monotonic() - started < 10
