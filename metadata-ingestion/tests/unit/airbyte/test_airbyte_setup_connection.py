from pathlib import Path
from typing import Dict, List, Optional

import pytest
import requests
import requests_mock

from tests.integration.airbyte import airbyte_test_setup  # type: ignore[import-untyped]
from tests.integration.airbyte.airbyte_test_setup import (  # type: ignore[import-untyped]
    _create_mysql_connection,
)

API_URL = "http://localhost:8000/api/v1"
AUTH = ("user", "password")
WORKSPACE_ID = "workspace-1"
SOURCE_ID = "source-1"
DEST_ID = "dest-1"


@pytest.fixture(autouse=True)
def _no_discovery_or_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        airbyte_test_setup, "_discover_schema", lambda *args: {"streams": []}
    )
    monkeypatch.setattr(airbyte_test_setup.time, "sleep", lambda seconds: None)


def _create(mocker: requests_mock.Mocker) -> Dict[str, Optional[str]]:
    created_ids: Dict[str, Optional[str]] = {}
    _create_mysql_connection(
        API_URL, AUTH, WORKSPACE_ID, SOURCE_ID, DEST_ID, created_ids
    )
    return created_ids


def _connection(connection_id: str, source_id: str = SOURCE_ID) -> Dict[str, str]:
    return {
        "connectionId": connection_id,
        "sourceId": source_id,
        "destinationId": DEST_ID,
    }


def test_create_that_times_out_but_completed_is_found_not_duplicated() -> None:
    # Airbyte can finish creating the connection after the client gives up waiting.
    with requests_mock.Mocker() as mocker:
        create = mocker.post(
            f"{API_URL}/connections/create", exc=requests.exceptions.ReadTimeout
        )
        mocker.post(
            f"{API_URL}/connections/list",
            json={
                "connections": [
                    _connection("other", "other-source"),
                    _connection("c-1"),
                ]
            },
        )
        created_ids = _create(mocker)

    assert created_ids["mysql_to_pg_connection_id"] == "c-1"
    assert create.call_count == 1


def test_create_that_times_out_and_did_not_complete_is_retried() -> None:
    with requests_mock.Mocker() as mocker:
        create = mocker.post(
            f"{API_URL}/connections/create",
            [
                {"exc": requests.exceptions.ReadTimeout},
                {"json": {"connectionId": "c-2"}, "status_code": 200},
            ],
        )
        mocker.post(f"{API_URL}/connections/list", json={"connections": []})
        created_ids = _create(mocker)

    assert created_ids["mysql_to_pg_connection_id"] == "c-2"
    assert create.call_count == 2


def test_create_that_keeps_failing_leaves_no_connection() -> None:
    with requests_mock.Mocker() as mocker:
        create = mocker.post(f"{API_URL}/connections/create", status_code=500)
        mocker.post(f"{API_URL}/connections/list", json={"connections": []})
        created_ids = _create(mocker)

    assert "mysql_to_pg_connection_id" not in created_ids
    assert create.call_count == 3


def test_setup_without_a_connection_fails_instead_of_running_the_tests(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(
        airbyte_test_setup, "try_direct_api_setup", lambda: WORKSPACE_ID
    )
    monkeypatch.setattr(
        airbyte_test_setup, "update_airbyte_database_id", lambda *args: None
    )
    monkeypatch.setattr(
        airbyte_test_setup,
        "create_airbyte_test_setup",
        lambda workspace_id: {
            "mysql_source_id": SOURCE_ID,
            "postgres_dest_id": DEST_ID,
        },
    )

    with pytest.raises(RuntimeError, match="connection"):
        airbyte_test_setup.setup_airbyte_connections(tmp_path)


def test_create_that_completes_during_the_retry_wait_is_not_duplicated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listed: List[Dict[str, str]] = []
    # The timed-out create lands while the setup waits to retry.
    monkeypatch.setattr(
        airbyte_test_setup.time,
        "sleep",
        lambda seconds: listed.append(_connection("c-late")),
    )
    with requests_mock.Mocker() as mocker:
        create = mocker.post(
            f"{API_URL}/connections/create", exc=requests.exceptions.ReadTimeout
        )
        mocker.post(
            f"{API_URL}/connections/list",
            json=lambda request, context: {"connections": list(listed)},
        )
        created_ids = _create(mocker)

    assert created_ids["mysql_to_pg_connection_id"] == "c-late"
    assert create.call_count == 1


@pytest.mark.parametrize("status_code", [400, 422])
def test_create_rejected_as_invalid_is_not_retried(status_code: int) -> None:
    with requests_mock.Mocker() as mocker:
        create = mocker.post(f"{API_URL}/connections/create", status_code=status_code)
        mocker.post(f"{API_URL}/connections/list", json={"connections": []})
        created_ids = _create(mocker)

    assert "mysql_to_pg_connection_id" not in created_ids
    assert create.call_count == 1


@pytest.mark.parametrize("status_code", [408, 429])
def test_create_throttled_or_timed_out_is_retried(status_code: int) -> None:
    with requests_mock.Mocker() as mocker:
        create = mocker.post(
            f"{API_URL}/connections/create",
            [
                {"status_code": status_code},
                {"json": {"connectionId": "c-3"}, "status_code": 200},
            ],
        )
        mocker.post(f"{API_URL}/connections/list", json={"connections": []})
        created_ids = _create(mocker)

    assert created_ids["mysql_to_pg_connection_id"] == "c-3"
    assert create.call_count == 2


def test_create_conflict_reuses_the_existing_connection() -> None:
    with requests_mock.Mocker() as mocker:
        create = mocker.post(f"{API_URL}/connections/create", status_code=409)
        mocker.post(
            f"{API_URL}/connections/list",
            json={"connections": [_connection("c-existing")]},
        )
        created_ids = _create(mocker)

    assert created_ids["mysql_to_pg_connection_id"] == "c-existing"
    assert create.call_count == 1


def test_workspace_wait_returns_once_onboarding_has_taken_effect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: List[float] = []
    lookups = iter([None, None, "workspace-1"])
    monkeypatch.setattr(airbyte_test_setup.time, "sleep", sleeps.append)
    monkeypatch.setattr(
        airbyte_test_setup, "try_direct_api_setup", lambda: next(lookups)
    )

    assert airbyte_test_setup.wait_for_workspace(timeout_seconds=60, poll_seconds=5)
    assert sleeps == [5, 5]


def test_workspace_wait_gives_up_at_the_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = iter(range(0, 1000, 30))
    monkeypatch.setattr(airbyte_test_setup.time, "time", lambda: next(clock))
    monkeypatch.setattr(airbyte_test_setup, "try_direct_api_setup", lambda: None)

    assert not airbyte_test_setup.wait_for_workspace(timeout_seconds=60)
