"""Stale entity removal across runs when part of Confluence cannot be listed: the
pages ingested from that part before are kept, and the rest of the run still
soft-deletes what is gone."""

import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from unittest.mock import MagicMock, patch

import requests
from atlassian.errors import ApiError

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.confluence.source import ConfluenceSource
from tests.unit.conftest import log_contexts
from tests.unit.ingestion.source.confluence.conftest import (
    CONFLUENCE_CLIENT,
    cloud_config_dict,
    make_page,
    stub_chunking,
)

Tree = Dict[str, List[Dict[str, Any]]]


def _run(
    tmp_path: Path,
    run_id: str,
    client: MagicMock,
    **source_config: Any,
) -> ConfluenceSource:
    pipeline_config = {
        "pipeline_name": "confluence-stale-keeps",
        "run_id": run_id,
        "source": {
            "type": "confluence",
            "config": cloud_config_dict(
                cloud=True,
                stateful_ingestion={
                    "enabled": True,
                    "remove_stale_metadata": True,
                    "state_provider": {
                        "type": "file",
                        "config": {"filename": str(tmp_path / "state.json")},
                    },
                },
                **source_config,
            ),
        },
        "sink": {
            "type": "file",
            "config": {"filename": str(tmp_path / f"{run_id}.json")},
        },
    }
    with patch(CONFLUENCE_CLIENT, return_value=client):
        pipeline = Pipeline.create(pipeline_config)
    source = pipeline.source
    assert isinstance(source, ConfluenceSource)
    stub_chunking(source)
    pipeline.run()
    return source


def _not_found() -> ApiError:
    response = requests.Response()
    response.status_code = 404
    return ApiError("no content", reason=requests.HTTPError(response=response))


def _spaces_client(
    spaces: Dict[str, List[str]], failing: Optional[Set[str]] = None
) -> MagicMock:
    def list_pages(space: str, start: int, limit: int, **_: Any) -> Dict[str, Any]:
        if space in (failing or set()):
            raise Exception("listing timed out")
        ids = spaces[space]
        more = start + limit < len(ids)
        return {
            "results": [
                make_page(pid, space_key=space) for pid in ids[start : start + limit]
            ],
            "_links": {"next": "/next"} if more else {},
        }

    def get_page(page_id: str, **_: Any) -> Dict[str, Any]:
        if not any(page_id in ids for ids in spaces.values()):
            raise _not_found()
        return make_page(page_id)

    client = MagicMock()
    client.get_all_pages_from_space.side_effect = list_pages
    client.get_page_by_id.side_effect = get_page
    return client


def _tree_client(tree: Tree, failing: Optional[Set[str]] = None) -> MagicMock:
    def children(page_id: str, **_: Any) -> List[Dict[str, Any]]:
        if page_id in (failing or set()):
            raise Exception("children endpoint 500")
        return tree.get(page_id, [])

    def get_page(page_id: str, **_: Any) -> Dict[str, Any]:
        listed = {"1"} | {page["id"] for pages in tree.values() for page in pages}
        if page_id not in listed:
            raise _not_found()
        return make_page(page_id)

    client = MagicMock()
    client.get_page_by_id.side_effect = get_page
    client.get_page_child_by_type.side_effect = children
    return client


def _soft_deleted(source: ConfluenceSource) -> Set[str]:
    return set(source.report.soft_deleted_stale_entities)


def _urns(source: ConfluenceSource, *page_ids: str) -> Set[str]:
    return {source.documents.page_urn(page_id) for page_id in page_ids}


def test_failed_space_listing_keeps_its_pages_run_after_run(tmp_path: Path) -> None:
    spaces = {"AAA": ["11", "12"], "BBB": ["21", "22", "23"]}
    config = {"spaces": {"allow": ["AAA", "BBB"]}}
    run1 = _run(tmp_path, "run-1", _spaces_client(spaces), **config)
    assert not run1.report.failures

    spaces["BBB"] = ["21", "22"]
    run2 = _run(tmp_path, "run-2", _spaces_client(spaces, {"AAA"}), **config)

    assert not run2.report.failures
    assert "AAA" in log_contexts(run2.report.warnings)
    assert run2.report.stale_removal_kept_entities == 2
    assert _soft_deleted(run2) == _urns(run2, "23")

    run3 = _run(tmp_path, "run-3", _spaces_client(spaces, {"AAA"}), **config)

    assert not run3.report.failures
    assert run3.report.stale_removal_kept_entities == 2
    assert _soft_deleted(run3) == set()

    # Once the space lists again, a page deleted from it while it was failing
    # is soft-deleted.
    spaces["AAA"] = ["11"]
    run4 = _run(tmp_path, "run-4", _spaces_client(spaces), **config)

    assert not run4.report.failures
    assert _soft_deleted(run4) == _urns(run4, "12")


def test_failed_space_without_a_record_fails_the_run(tmp_path: Path) -> None:
    spaces = {"AAA": ["11"], "BBB": ["21"], "CCC": ["31"]}
    _run(tmp_path, "run-1", _spaces_client(spaces), spaces={"allow": ["AAA", "BBB"]})

    run2 = _run(
        tmp_path,
        "run-2",
        _spaces_client(spaces, {"CCC"}),
        spaces={"allow": ["AAA", "BBB", "CCC"]},
    )

    assert "CCC" in log_contexts(run2.report.failures)
    assert _soft_deleted(run2) == set()


def test_space_cut_short_keeps_its_pages_not_reached(tmp_path: Path) -> None:
    spaces = {"AAA": ["11", "12", "13"]}
    run1 = _run(tmp_path, "run-1", _spaces_client(spaces), spaces={"allow": ["AAA"]})
    assert not run1.report.failures

    run2 = _run(
        tmp_path,
        "run-2",
        _spaces_client(spaces),
        spaces={"allow": ["AAA"]},
        max_pages_per_space=2,
    )

    assert not run2.report.failures
    assert run2.report.stale_removal_kept_entities == 1
    assert _soft_deleted(run2) == set()


def test_failed_child_listing_keeps_only_that_subtree(tmp_path: Path) -> None:
    tree: Tree = {
        "1": [
            make_page("2", ancestors=[{"id": "1"}]),
            make_page("4", ancestors=[{"id": "1"}]),
        ],
        "2": [make_page("3", ancestors=[{"id": "1"}, {"id": "2"}])],
        "4": [make_page("5", ancestors=[{"id": "1"}, {"id": "4"}])],
    }
    config = {"pages": {"allow": ["1"]}}
    run1 = _run(tmp_path, "run-1", _tree_client(tree), **config)
    assert not run1.report.failures

    tree["2"] = []
    run2 = _run(tmp_path, "run-2", _tree_client(tree, {"4"}), **config)

    assert not run2.report.failures
    assert "4" in log_contexts(run2.report.warnings)
    assert run2.report.stale_removal_kept_entities == 1
    assert _soft_deleted(run2) == _urns(run2, "3")


def test_failed_seed_fetch_keeps_the_seed_and_its_subtree(tmp_path: Path) -> None:
    tree: Tree = {"1": [make_page("2", ancestors=[{"id": "1"}])]}
    config = {"pages": {"allow": ["1", "9"]}}
    client = _tree_client(tree)
    client.get_page_by_id.side_effect = lambda page_id, **_: make_page(page_id)
    _run(tmp_path, "run-1", client, **config)

    def get_page(page_id: str, **_: Any) -> Dict[str, Any]:
        if page_id == "1":
            raise Exception("403")
        return make_page(page_id)

    client = _tree_client(tree)
    client.get_page_by_id.side_effect = get_page
    run2 = _run(tmp_path, "run-2", client, **config)

    assert not run2.report.failures
    assert "1" in log_contexts(run2.report.warnings)
    assert run2.report.stale_removal_kept_entities == 2
    assert _soft_deleted(run2) == set()


def test_malformed_page_keeps_what_was_ingested_for_it(tmp_path: Path) -> None:
    spaces = {"AAA": ["11", "12"]}
    config = {"spaces": {"allow": ["AAA"]}}
    _run(tmp_path, "run-1", _spaces_client(spaces), **config)

    client = _spaces_client(spaces)
    malformed = make_page("12", space_key="AAA", title={"not": "a string"})
    client.get_all_pages_from_space.side_effect = lambda **_: {
        "results": [make_page("11", space_key="AAA"), malformed],
        "_links": {},
    }
    run2 = _run(tmp_path, "run-2", client, **config)

    assert not run2.report.failures
    assert "12" in log_contexts(run2.report.warnings)
    assert run2.report.stale_removal_kept_entities == 1
    assert _soft_deleted(run2) == set()


def _page_lookup(existing: Set[str]) -> Any:
    def get_page(page_id: str, **_: Any) -> Dict[str, Any]:
        if page_id not in existing:
            raise _not_found()
        return make_page(page_id)

    return get_page


def test_page_moved_into_a_failed_space_is_kept(tmp_path: Path) -> None:
    spaces = {"AAA": ["11", "12", "13"], "BBB": ["21"]}
    config = {"spaces": {"allow": ["AAA", "BBB"]}}
    _run(tmp_path, "run-1", _spaces_client(spaces), **config)

    # 12 moved to BBB, which fails to list; 13 was deleted.
    spaces["AAA"] = ["11"]
    client = _spaces_client(spaces, {"BBB"})
    client.get_page_by_id.side_effect = _page_lookup({"11", "12", "21"})
    run2 = _run(tmp_path, "run-2", client, **config)

    assert not run2.report.failures
    assert _soft_deleted(run2) == _urns(run2, "13")
    assert run2.report.moved_pages_rechecked == 2
    assert run2.report.moved_pages_kept == 1

    # Still failing: the moved page is kept again.
    run3 = _run(tmp_path, "run-3", client, **config)

    assert not run3.report.failures
    assert _soft_deleted(run3) == set()


def test_moved_pages_past_the_recheck_limit_are_kept_unchecked(
    tmp_path: Path,
) -> None:
    spaces = {"AAA": ["11", "12"], "BBB": ["21"]}
    config = {"spaces": {"allow": ["AAA", "BBB"]}}
    _run(tmp_path, "run-1", _spaces_client(spaces), **config)

    spaces["AAA"] = ["11"]
    client = _spaces_client(spaces, {"BBB"})
    with patch(
        "datahub.ingestion.source.confluence.crawler.MOVED_PAGE_RECHECK_LIMIT", 0
    ):
        run2 = _run(tmp_path, "run-2", client, **config)

    client.get_page_by_id.assert_not_called()
    assert run2.report.moved_pages_over_limit == 1
    assert _soft_deleted(run2) == set()


def test_page_moved_under_a_page_whose_children_failed_is_kept(
    tmp_path: Path,
) -> None:
    tree: Tree = {
        "1": [
            make_page("2", ancestors=[{"id": "1"}]),
            make_page("4", ancestors=[{"id": "1"}]),
        ],
        "2": [make_page("3", ancestors=[{"id": "1"}, {"id": "2"}])],
    }
    config = {"pages": {"allow": ["1"]}}
    _run(tmp_path, "run-1", _tree_client(tree), **config)

    # 3 moved under 4, whose children fail to list.
    tree["2"] = []
    client = _tree_client(tree, {"4"})
    client.get_page_by_id.side_effect = _page_lookup({"1", "2", "3", "4"})
    run2 = _run(tmp_path, "run-2", client, **config)

    assert not run2.report.failures
    assert _soft_deleted(run2) == set()


def _page_record_entries(state_file: Path) -> List[Dict[str, Any]]:
    return [
        entry
        for entry in json.loads(state_file.read_text())
        if "confluence_page_spaces" in entry["entityUrn"]
    ]


def test_page_record_from_another_run_is_not_trusted(tmp_path: Path) -> None:
    spaces = {"AAA": ["11"], "BBB": ["21"]}
    config = {"spaces": {"allow": ["AAA", "BBB"]}}
    state_file = tmp_path / "state.json"
    _run(tmp_path, "run-1", _spaces_client(spaces), **config)
    run1_record = _page_record_entries(state_file)
    assert run1_record

    _run(tmp_path, "run-2", _spaces_client(spaces), **config)
    # Put back the record of run 1 next to the stale-removal state of run 2.
    entries = [
        entry
        for entry in json.loads(state_file.read_text())
        if "confluence_page_spaces" not in entry["entityUrn"]
    ]
    state_file.write_text(json.dumps(entries + run1_record))

    run3 = _run(tmp_path, "run-3", _spaces_client(spaces, {"AAA"}), **config)

    assert "AAA" in log_contexts(run3.report.failures)
    assert _soft_deleted(run3) == set()


def test_unreadable_page_record_fails_the_run(tmp_path: Path) -> None:
    spaces = {"AAA": ["11"], "BBB": ["21"]}
    config = {"spaces": {"allow": ["AAA", "BBB"]}}
    state_file = tmp_path / "state.json"
    _run(tmp_path, "run-1", _spaces_client(spaces), **config)
    entries = json.loads(state_file.read_text())
    for entry in entries:
        if "confluence_page_spaces" in entry["entityUrn"]:
            entry["aspect"]["json"]["state"]["serde"] = "unknown-serde"
    state_file.write_text(json.dumps(entries))

    run2 = _run(tmp_path, "run-2", _spaces_client(spaces, {"AAA"}), **config)

    assert "AAA" in log_contexts(run2.report.failures)
    assert _soft_deleted(run2) == set()


def test_page_record_over_the_size_limit_is_reported(tmp_path: Path) -> None:
    source = _run(
        tmp_path,
        "run-1",
        _spaces_client({"AAA": ["11"]}),
        spaces={"allow": ["AAA"]},
    )
    assert not source.page_state.is_too_large()

    with patch.object(type(source.page_state), "is_too_large", return_value=True):
        run2 = _run(
            tmp_path,
            "run-2",
            _spaces_client({"AAA": ["11"]}),
            spaces={"allow": ["AAA"]},
        )

    assert any("too large" in str(warning.title) for warning in run2.report.warnings)
