import json
from typing import Any, Dict, Iterator, List, Tuple
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
import time_machine
from atlassian.errors import ApiNotFoundError, ApiPermissionError
from requests import HTTPError, Response

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import CapabilityReport
from datahub.ingestion.source.confluence.config import ConfluenceSourceConfig
from datahub.ingestion.source.confluence.connection import run_connection_test
from datahub.ingestion.source.confluence.source import ConfluenceSource
from datahub.ingestion.source.state.checkpoint import Checkpoint
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.metadata.schema_classes import StatusClass
from tests.unit.conftest import (
    aspects_by_urn,
    aspects_of_type,
    log_contexts,
    log_titles,
)
from tests.unit.ingestion.source.confluence.conftest import (
    cloud_config_dict,
    datacenter_config_dict,
    make_page,
    make_source,
    stub_chunking,
)

_CREATED = "2024-03-15T10:00:00.000Z"
_UPDATED = "2025-06-20T12:00:00.000Z"
_SPACE = {"id": "99", "key": "TEAM", "name": "TEAM Space", "status": "current"}
_FOLDER = {"id": "20", "title": "Folder", "type": "folder"}
_BODY = '<p>Owner <ac:link><ri:user ri:account-id="acct-1"/></ac:link>.</p>'
_USER = {"accountId": "acct-1", "displayName": "Alex Doe"}


def _v2_page(page_id: str, **extra: Any) -> Dict[str, Any]:
    return {
        "id": page_id,
        "status": "current",
        "title": f"Page {page_id}",
        "spaceId": "99",
        "parentId": None,
        "parentType": None,
        "authorId": "acct-1",
        "body": {"storage": {"representation": "storage", "value": _BODY}},
        "createdAt": _CREATED,
        "version": {"number": 2, "createdAt": _UPDATED, "authorId": "acct-1"},
        "_links": {"webui": f"/spaces/TEAM/pages/{page_id}/Page"},
        **extra,
    }


def _v1_page(page_id: str, **extra: Any) -> Dict[str, Any]:
    return make_page(
        page_id,
        body=_BODY,
        history={"createdDate": _CREATED, "createdBy": _USER},
        version={"when": _UPDATED, "number": 2, "by": _USER},
        **extra,
    )


def _batch(results: List[dict], next_link: str = "") -> dict:
    return {"results": results, "_links": {"next": next_link} if next_link else {}}


class _CloudApi:
    def __init__(self) -> None:
        self.routes: Dict[Tuple[str, str], List[Tuple[dict, Any]]] = {}
        self.removed_calls: List[str] = []

    def add(self, path: str, payload: Any, method: str = "GET", **params: Any) -> None:
        self.routes.setdefault((method, f"/wiki/{path}"), []).append((params, payload))

    def request(
        self, method: str, url: str, data: Any = None, **kwargs: Any
    ) -> Response:
        parsed = urlsplit(url)
        assert parsed.netloc == "test.atlassian.net"
        response = Response()
        response.url = url
        if parsed.path.startswith("/wiki/rest/api/"):
            self.removed_calls.append(parsed.path)
            response.status_code = 410
            return response
        routes = self.routes.get((method, parsed.path))
        assert routes, (method, url)
        params, payload = routes.pop(0)
        if method == "POST":
            assert json.loads(data) == params
        else:
            assert parse_qs(parsed.query) == {
                key: [value] for key, value in params.items()
            }
        if isinstance(payload, Exception):
            raise payload
        status, body = payload if isinstance(payload, tuple) else (200, payload)
        response.status_code = status
        response.headers["Content-Type"] = "application/json"
        response._content = json.dumps(body).encode()
        return response

    def source(self, **overrides: Any) -> ConfluenceSource:
        source = ConfluenceSource(
            ConfluenceSourceConfig.model_validate(cloud_config_dict(**overrides)),
            PipelineContext(run_id="test-run"),
        )
        stub_chunking(source)
        return source


@pytest.fixture
def cloud(monkeypatch: pytest.MonkeyPatch) -> Iterator[_CloudApi]:
    server = _CloudApi()
    monkeypatch.setattr("requests.Session.request", server.request)
    yield server
    assert not server.removed_calls
    assert all(not routes for routes in server.routes.values()), server.routes


def test_cloud_space_and_page_cursors(cloud: _CloudApi) -> None:
    cloud.add(
        "api/v2/spaces",
        _batch([_SPACE], "/wiki/api/v2/spaces?cursor=a%2Bb"),
        limit="100",
    )
    cloud.add(
        "api/v2/spaces",
        _batch([{"id": "98", "key": "ARCHIVE", "status": "archived"}]),
        limit="99",
        cursor="a+b",
    )
    cloud.add(
        "api/v2/spaces/99/pages",
        _batch([_v2_page("10")], "/wiki/api/v2/spaces/99/pages?cursor=p%2F2"),
        limit="100",
        **{"body-format": "storage"},
    )
    cloud.add(
        "api/v2/spaces/99/pages",
        _batch([_v2_page("11", parentId="10", parentType="page", status="archived")]),
        limit="99",
        cursor="p/2",
        **{"body-format": "storage"},
    )
    cloud.add(
        "api/v2/spaces/98/pages",
        _batch([_v2_page("12", spaceId="98", status="archived")]),
        limit="100",
        **{"body-format": "storage"},
    )
    source = cloud.source(max_spaces=100, max_pages_per_space=100)
    pages = list(source.crawler.iter_pages())
    assert [p.id for p in pages] == ["10", "11", "12"]
    assert pages[1].parent_id == "10"
    assert pages[1].space.name == "TEAM Space"
    assert pages[2].space.key == "ARCHIVE"
    assert not source.report.failures


def test_cloud_space_listing_skips_malformed_page_and_keeps_reading(
    cloud: _CloudApi,
) -> None:
    cloud.add("api/v2/spaces", _batch([_SPACE]), limit="1", keys="TEAM")
    path = "api/v2/spaces/99/pages"
    cloud.add(
        path,
        _batch(
            [_v2_page("11"), {"id": "10"}, _v2_page("12")], f"/wiki/{path}?cursor=next"
        ),
        limit="100",
        **{"body-format": "storage"},
    )
    cloud.add(
        path,
        _batch([_v2_page("13")]),
        limit="98",
        cursor="next",
        **{"body-format": "storage"},
    )
    source = cloud.source(spaces={"allow": ["TEAM"]}, max_pages_per_space=100)
    assert [page.id for page in source.crawler.iter_pages()] == ["11", "12", "13"]
    assert log_titles(source.report.failures) == {"Skipped malformed page"}
    assert log_contexts(source.report.failures) == {"10"}


@time_machine.travel("2026-01-01T00:00:00Z", tick=False)
def test_cloud_recursive_folder_tree_matches_v1(cloud: _CloudApi) -> None:
    cloud.add("api/v2/pages/10", _v2_page("10"), **{"body-format": "storage"})
    cloud.add("api/v2/spaces/99", _SPACE)
    cloud.add("api/v2/pages/10/direct-children", _batch([_FOLDER]))
    cloud.add(
        "api/v2/folders/20/direct-children",
        _batch(
            [{"id": "30", "type": "page"}],
            "/wiki/api/v2/folders/20/direct-children?cursor=next",
        ),
    )
    cloud.add(
        "api/v2/folders/20/direct-children",
        _batch([{"id": "30", "type": "page", "status": "archived"}]),
        cursor="next",
    )
    cloud.add(
        "api/v2/spaces/99/pages",
        _batch(
            [
                _v2_page("30", parentId="20", parentType="folder", status="archived"),
                _v2_page("31", parentId="20", parentType="folder", status="archived"),
                _v2_page("32", parentId="99", parentType="page", status="archived"),
            ]
        ),
        limit="100",
        status="archived",
    )
    cloud.add(
        "api/v2/pages",
        _batch(
            [
                _v2_page("30", parentId="20", parentType="folder", status="archived"),
                _v2_page("31", parentId="20", parentType="folder", status="archived"),
            ]
        ),
        id="30,31",
        limit="2",
        **{"body-format": "storage"},
    )
    cloud.add("api/v2/pages/30/direct-children", _batch([]))
    cloud.add("api/v2/pages/31/direct-children", _batch([]))
    cloud.add(
        "api/v2/users-bulk", _batch([_USER]), method="POST", accountIds=["acct-1"]
    )

    options = {"pages": {"allow": ["10"]}, "recursive": True}
    v2 = cloud.source(**options)
    v2_aspects = aspects_by_urn(v2.get_workunits_internal())

    api = MagicMock()
    api.get_page_by_id.return_value = _v1_page("10")
    ancestors = [{"id": "10", "title": "Page 10", "type": "page"}, _FOLDER]
    api.get_page_child_by_type.side_effect = [
        [_v1_page("30", ancestors=ancestors), _v1_page("31", ancestors=ancestors)],
        [],
        [],
    ]
    api.get_user_details_by_accountid.return_value = _USER
    v1 = make_source(
        ConfluenceSourceConfig.model_validate(datacenter_config_dict(**options)), api
    )
    assert set(v2_aspects) == {
        v2.documents.page_urn(page_id) for page_id in ("10", "20", "30", "31")
    }
    assert v2_aspects == aspects_by_urn(v1.get_workunits_internal())
    assert v2.report.mentions_resolved == v1.report.mentions_resolved == 3
    assert v2.report.folders_ingested == 1
    assert not v2.report.failures


@pytest.mark.parametrize(
    ("kind", "via_folder"),
    [
        ("whiteboard", False),
        ("whiteboard", True),
        ("database", False),
        ("embed", False),
    ],
)
def test_cloud_recursive_crawl_through_non_page_content(
    cloud: _CloudApi, kind: str, via_folder: bool
) -> None:
    node = {"id": "21", "type": kind, "title": "Intermediate content"}
    cloud.add("api/v2/pages/10", _v2_page("10"), **{"body-format": "storage"})
    cloud.add("api/v2/spaces/99", _SPACE)
    cloud.add(
        "api/v2/pages/10/direct-children", _batch([_FOLDER if via_folder else node])
    )
    if via_folder:
        cloud.add("api/v2/folders/20/direct-children", _batch([node]))
    cloud.add("api/v2/spaces/99/pages", _batch([]), limit="100", status="archived")
    cloud.add(
        f"api/v2/{kind}s/21/direct-children", _batch([{"id": "30", "type": "page"}])
    )
    cloud.add(
        "api/v2/pages",
        _batch([_v2_page("30", parentId="21", parentType=kind)]),
        id="30",
        limit="1",
        **{"body-format": "storage"},
    )
    cloud.add("api/v2/pages/30/direct-children", _batch([]))
    cloud.add(
        "api/v2/users-bulk", _batch([_USER]), method="POST", accountIds=["acct-1"]
    )
    source = cloud.source(pages={"allow": ["10"]}, recursive=True)
    documents = aspects_by_urn(source.get_workunits_internal())
    assert set(documents) == {
        source.documents.page_urn(page_id)
        for page_id in (["10", "20", "30"] if via_folder else ["10", "30"])
    }
    assert not source.report.failures
    assert not source.report.warnings


def test_cloud_non_page_child_listing_failure_is_reported(cloud: _CloudApi) -> None:
    cloud.add("api/v2/pages/10", _v2_page("10"), **{"body-format": "storage"})
    cloud.add("api/v2/spaces/99", _SPACE)
    cloud.add("api/v2/spaces/99/pages", _batch([]), limit="100", status="archived")
    cloud.add(
        "api/v2/pages/10/direct-children", _batch([{"id": "21", "type": "whiteboard"}])
    )
    cloud.add(
        "api/v2/whiteboards/21/direct-children", (403, {"message": "Listing denied"})
    )
    source = cloud.source(pages={"allow": ["10"]}, recursive=True)
    assert [page.id for page in source.crawler.iter_pages()] == ["10"]
    assert log_titles(source.report.failures) == {"Failed to list child pages"}


def test_cloud_unknown_child_type_is_reported(cloud: _CloudApi) -> None:
    cloud.add(
        "api/v2/pages/10/direct-children", _batch([{"id": "21", "type": "other"}])
    )
    source = cloud.source()
    assert list(source.client.iter_child_pages("10")) == []
    assert log_titles(source.report.warnings) == {"Unknown Confluence child type"}
    assert log_contexts(source.report.warnings) == {"other (21)"}


def test_cloud_bulk_child_read_skips_malformed_pages(cloud: _CloudApi) -> None:
    cloud.add(
        "api/v2/pages/10/direct-children",
        _batch([{"id": page_id, "type": "page"} for page_id in ("30", "31", "32")]),
    )
    cloud.add(
        "api/v2/pages",
        _batch([_v2_page("32"), {"id": "31"}, {}, _v2_page("30")]),
        id="30,31,32",
        limit="3",
        **{"body-format": "storage"},
    )
    cloud.add("api/v2/spaces/99", _SPACE)
    source = cloud.source()
    assert [page.id for page in source.client.iter_child_pages("10")] == ["30", "32"]
    assert log_titles(source.report.failures) == {"Skipped malformed page"}
    assert log_contexts(source.report.failures) == {"None", "31"}


def test_cloud_page_by_id_resolves_uncached_ancestors_and_view(
    cloud: _CloudApi,
) -> None:
    cloud.add(
        "api/v2/pages/30",
        _v2_page("30", parentId="20", parentType="folder"),
        **{"body-format": "storage"},
    )
    cloud.add("api/v2/folders/20", {**_FOLDER, "parentId": "10", "parentType": "page"})
    cloud.add("api/v2/pages", _batch([_v2_page("10")]), id="10", limit="1")
    cloud.add("api/v2/spaces/99", _SPACE)
    cloud.add(
        "api/v2/pages/30",
        {"body": {"view": {"value": "<p>Rendered</p>"}}},
        **{"body-format": "view"},
    )
    cloud.add(
        "rest/jiraanywhere/1.0/servers",
        [{"id": "jira", "url": "https://jira.example.com"}],
    )
    source = cloud.source()
    page = source.client.get_page("30")
    assert page is not None
    assert [node.id for node in page.ancestors] == ["10", "20"]
    assert page.storage == _BODY
    assert source.client.get_page_view("30") == "<p>Rendered</p>"
    assert source.client.list_jira_servers().servers[0].id == "jira"


@pytest.mark.parametrize("status", [403, 404])
def test_cloud_inaccessible_seed_blocks_stale_removal(
    cloud: _CloudApi, status: int
) -> None:
    missing = (status, {"message": "Page unavailable"})
    cloud.add("api/v2/pages/30", missing, **{"body-format": "storage"})
    cloud.add("api/v2/pages/31", _v2_page("31"), **{"body-format": "storage"})
    cloud.add("api/v2/spaces/99", _SPACE)
    cloud.add(
        "api/v2/users-bulk", _batch([_USER]), method="POST", accountIds=["acct-1"]
    )
    source = cloud.source(pages={"allow": ["30", "31"]}, recursive=False)
    source.config.stateful_ingestion = StatefulStaleMetadataRemovalConfig(
        fail_safe_threshold=100
    )
    job_id = StaleEntityRemovalHandler.compute_job_id(source.platform)
    previous_urns = [
        source.documents.page_urn(page_id) for page_id in ("30", "32", "31")
    ]
    source.state_provider.last_checkpoints[job_id] = Checkpoint(
        job_id,
        "test-pipeline",
        "previous-run",
        GenericCheckpointState(urns=previous_urns),
    )
    with (
        patch.object(source.ctx, "pipeline_name", "test-pipeline"),
        patch.object(
            source.state_provider, "is_stateful_ingestion_configured", return_value=True
        ),
    ):
        workunits = list(source.get_workunits())
    assert {wu.get_urn() for wu in workunits} == {previous_urns[-1]}
    assert log_contexts(source.report.failures) == {"30"}
    assert "Skipping stateful ingestion / stale entity removal" in log_titles(
        source.report.warnings
    )
    assert not source.report.soft_deleted_stale_entities


def test_cloud_unreadable_folders_block_stale_removal(cloud: _CloudApi) -> None:
    job_id = StaleEntityRemovalHandler.compute_job_id("confluence")
    sources: List[ConfluenceSource] = []
    for folder_error in (None, (403, {"message": "Folder unavailable"})):
        cloud.add("api/v2/spaces", _batch([_SPACE]), limit="1", keys="TEAM")
        cloud.add(
            "api/v2/spaces/99/pages",
            _batch(
                [
                    _v2_page("30", parentId="20", parentType="folder"),
                    _v2_page("31", parentId="21", parentType="folder"),
                ]
            ),
            limit="100",
            **{"body-format": "storage"},
        )
        for folder_id in ("20", "21"):
            cloud.add(
                f"api/v2/folders/{folder_id}",
                folder_error or {**_FOLDER, "id": folder_id},
            )
        cloud.add(
            "api/v2/users-bulk", _batch([_USER]), method="POST", accountIds=["acct-1"]
        )
        source = cloud.source(spaces={"allow": ["TEAM"]}, max_pages_per_space=100)
        source.config.stateful_ingestion = StatefulStaleMetadataRemovalConfig(
            fail_safe_threshold=100
        )
        source.state_provider.last_checkpoints[job_id] = (
            sources[0].state_provider.cur_checkpoints[job_id] if sources else None
        )
        with (
            patch.object(source.ctx, "pipeline_name", "test-pipeline"),
            patch.object(
                source.state_provider,
                "is_stateful_ingestion_configured",
                return_value=True,
            ),
        ):
            workunits = list(source.get_workunits())
        expected_ids = (
            ("20", "21", "30", "31") if folder_error is None else ("30", "31")
        )
        assert {wu.get_urn() for wu in workunits} == {
            source.documents.page_urn(page_id) for page_id in expected_ids
        }
        assert not any(
            status.removed for status in aspects_of_type(workunits, StatusClass)
        )
        if folder_error is None:
            assert not source.report.failures
            assert source.state_provider.cur_checkpoints[job_id] is not None
        sources.append(source)

    assert log_titles(source.report.failures) == {
        "Could not read Confluence ancestor folder"
    }
    assert len(source.report.failures) == 1
    assert log_contexts(source.report.failures) == {"20", "21"}
    assert "Skipping stateful ingestion / stale entity removal" in log_titles(
        source.report.warnings
    )


def test_cloud_missing_seed_connection_probe(cloud: _CloudApi) -> None:
    cloud.add("api/v2/spaces", _batch([_SPACE]), limit="1")
    cloud.add("api/v2/pages/30", (404, {"message": "Not found"}))
    report = run_connection_test(
        cloud_config_dict(pages={"allow": ["30"]}),
        lambda _: CapabilityReport(capable=True),
    )
    assert report.basic_connectivity and report.basic_connectivity.capable
    assert report.capability_report is not None
    assert not report.capability_report["Space/Page Access"].capable


@pytest.mark.parametrize(
    "folder_error",
    [
        (404, {"message": "Folder unavailable"}),
        ApiNotFoundError("Folder unavailable"),
        ApiPermissionError("Folder unavailable"),
    ],
)
def test_cloud_unreadable_ancestors_keep_pages_with_readable_ancestry(
    cloud: _CloudApi, folder_error: Any
) -> None:
    cloud.add("api/v2/spaces", _batch([_SPACE]), limit="1", keys="TEAM")
    path = "api/v2/spaces/99/pages"
    cloud.add(
        path,
        _batch(
            [
                _v2_page("11", parentId="10", parentType="page"),
                _v2_page("30", parentId="20", parentType="folder"),
                _v2_page("31", parentId="30", parentType="page"),
            ],
            f"/wiki/{path}?cursor=next",
        ),
        limit="100",
        **{"body-format": "storage"},
    )
    cloud.add("api/v2/pages", _batch([]), id="10", limit="1")
    cloud.add("api/v2/folders/20", folder_error)
    cloud.add(
        path,
        _batch([_v2_page("12", parentId="10", parentType="page")]),
        limit="97",
        cursor="next",
        **{"body-format": "storage"},
    )
    source = cloud.source(spaces={"allow": ["TEAM"]}, max_pages_per_space=100)
    pages = list(source.crawler.iter_pages())
    assert {page.id: [node.id for node in page.ancestors] for page in pages} == {
        "11": [],
        "30": [],
        "31": ["30"],
        "12": [],
    }
    assert log_titles(source.report.failures) == {
        "Could not read Confluence ancestor folder"
    }
    assert log_contexts(source.report.failures) == {"20"}
    assert log_titles(source.report.warnings) == {"Could not read Confluence ancestor"}
    assert sorted(
        context for entry in source.report.warnings for context in entry.context
    ) == ["10"]


def test_cloud_child_listing_without_cached_space(cloud: _CloudApi) -> None:
    cloud.add("api/v2/pages/10/direct-children", _batch([]))
    assert list(cloud.source().client.iter_child_pages("10")) == []


@pytest.mark.parametrize("status", [401, 410, 429, 500, 503])
@pytest.mark.parametrize("parent_type", ["page", "folder"])
def test_cloud_ancestor_request_propagates_nonlocal_errors(
    cloud: _CloudApi, status: int, parent_type: str
) -> None:
    cloud.add(
        "api/v2/pages/30",
        _v2_page("30", parentId="20", parentType=parent_type),
        **{"body-format": "storage"},
    )
    error = (status, {"message": "Request failed"})
    if parent_type == "page":
        cloud.add("api/v2/pages", error, id="20", limit="1")
    else:
        cloud.add("api/v2/folders/20", error)
    source = cloud.source()
    with pytest.raises(HTTPError) as exc:
        source.client.get_page("30")
    assert exc.value.response is not None
    assert exc.value.response.status_code == status
    assert not source.report.warnings


@pytest.mark.parametrize(
    ("cap", "next_response", "partial"),
    [
        (1, _batch([_v2_page("11")]), True),
        (1, _batch([]), False),
        (2, (503, {"errors": [{"message": "Unavailable"}]}), True),
    ],
)
def test_cloud_partial_space_listing_blocks_stale_removal(
    cloud: _CloudApi, cap: int, next_response: Any, partial: bool
) -> None:
    cloud.add("api/v2/spaces", _batch([_SPACE]), limit="1", keys="TEAM")
    path = "api/v2/spaces/99/pages"
    cloud.add(
        path,
        _batch([_v2_page("10")], f"/wiki/{path}?cursor=next"),
        limit=str(cap),
        **{"body-format": "storage"},
    )
    cloud.add(
        path,
        next_response,
        limit="1",
        cursor="next",
        **({"body-format": "storage"} if cap == 2 else {}),
    )
    source = cloud.source(spaces={"allow": ["TEAM"]}, max_pages_per_space=cap)
    assert [p.id for p in source.crawler.iter_pages()] == ["10"]
    assert bool(source.report.failures) is partial
