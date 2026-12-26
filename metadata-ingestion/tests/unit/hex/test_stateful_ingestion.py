from pathlib import Path
from typing import Dict, Set
from unittest.mock import patch

import pytest
from requests_mock import Mocker

from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.hex.hex import HexSource
from tests.test_helpers.state_helpers import run_and_get_pipeline


@pytest.mark.parametrize(
    "archive_options, listing_status, expected_stale_projects",
    [
        pytest.param({}, 200, {"archived", "deleted"}, id="default"),
        pytest.param(
            {"include_archived": True}, 200, {"deleted"}, id="include-archived"
        ),
        pytest.param({"include_archived": True}, 403, set(), id="listing-denied"),
    ],
)
def test_hex_archive_scope_with_stale_removal(
    tmp_path: Path,
    requests_mock: Mocker,
    mock_datahub_graph: DataHubGraph,
    archive_options: Dict[str, bool],
    listing_status: int,
    expected_stale_projects: Set[str],
) -> None:
    base_url = "https://hex.example.invalid/api/v1"
    project_url = f"{base_url}/projects"
    active = {"id": "active", "title": "Active project", "type": "PROJECT"}
    archived = {"id": "archived", "title": "Archived project", "type": "PROJECT"}
    deleted = {"id": "deleted", "title": "Deleted project", "type": "PROJECT"}
    requests_mock.get(project_url, json={"values": [active, archived, deleted]})
    requests_mock.post(f"{project_url}/export", json={"content": "cells: []"})
    requests_mock.get(f"{base_url}/cells", json={"values": []})

    def pipeline_config(run_id: str, options: Dict[str, bool]) -> Dict[str, object]:
        return {
            "run_id": run_id,
            "pipeline_name": "hex-stale-removal-test",
            "source": {
                "type": "hex",
                "config": {
                    "workspace_name": "test-workspace",
                    "workspace_id": "test-workspace-id",
                    "base_url": base_url,
                    "token": "test-token",
                    "include_lineage": False,
                    "include_run_history": False,
                    "stateful_ingestion": {
                        "enabled": True,
                        "remove_stale_metadata": True,
                        "fail_safe_threshold": 100,
                        "state_provider": {
                            "type": "datahub",
                            "config": {
                                "datahub_api": {
                                    "server": "http://datahub.example.invalid"
                                }
                            },
                        },
                    },
                    **options,
                },
            },
            "sink": {
                "type": "file",
                "config": {"filename": str(tmp_path / f"{run_id}.json")},
            },
        }

    with patch(
        "datahub.ingestion.source.state_provider.datahub_ingestion_checkpointing_provider.DataHubGraph",
        return_value=mock_datahub_graph,
    ):
        run_and_get_pipeline(pipeline_config("before-archive", {}))

        requests_mock.get(project_url, json={"values": [active]})
        requests_mock.get(
            f"{project_url}?includeArchived=true",
            status_code=listing_status,
            json={
                "values": [
                    active,
                    {**archived, "archivedAt": "2026-01-02T00:00:00Z"},
                ],
            },
        )
        pipeline = Pipeline.create(pipeline_config("after-archive", archive_options))
        pipeline.run()

    assert isinstance(pipeline.source, HexSource)
    report = pipeline.source.get_report()
    if listing_status == 403:
        assert [failure.title for failure in report.failures] == [
            "Listing Projects and Components API request error"
        ]
    else:
        assert not report.failures
    assert set(report.soft_deleted_stale_entities) == {
        f"urn:li:dashboard:(hex,{project_id})" for project_id in expected_stale_projects
    }
