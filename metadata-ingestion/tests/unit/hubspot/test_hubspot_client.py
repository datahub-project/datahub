from typing import Dict, List

import pytest
import requests_mock
from pydantic import JsonValue
from requests_mock.request import _RequestObjectProxy
from requests_mock.response import _Context

from datahub.ingestion.source.hubspot import client as client_module
from datahub.ingestion.source.hubspot.client import (
    HubSpotApiError,
    HubSpotAuthError,
    HubSpotClient,
    HubSpotRateLimitError,
)
from datahub.ingestion.source.hubspot.config import HubSpotSourceConfig

BASE_URL = "https://api.example.com"
USERS_URL = f"{BASE_URL}/settings/users/2026-09"
TOKEN_URL = f"{BASE_URL}/oauth/2026-09/token"

ResponseList = List[Dict[str, JsonValue]]

OAUTH: Dict[str, JsonValue] = {
    "client_id": "client-id",
    "client_secret": "client-secret",
    "refresh_token": "refresh-token",
}


def make_client(**overrides: JsonValue) -> HubSpotClient:
    config: Dict[str, JsonValue] = {
        "access_token": "token",
        "base_url": BASE_URL,
        "max_retries": 2,
    }
    config.update(overrides)
    return HubSpotClient(HubSpotSourceConfig.model_validate(config))


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module.time, "sleep", lambda _: None)


def user(user_id: str) -> Dict[str, JsonValue]:
    return {"id": user_id, "email": f"user{user_id}@example.com"}


def test_cursor_pagination_reads_every_page() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(
            USERS_URL,
            [
                {"json": {"results": [user("1")], "paging": {"next": {"after": "a"}}}},
                {"json": {"results": [user("2")]}},
            ],
        )
        users = make_client().get_users()
    assert [u.id for u in users] == ["1", "2"]
    assert mocker.request_history[1].qs["after"] == ["a"]


def test_cursor_that_does_not_advance_fails_the_listing() -> None:
    page = {"results": [user("1")], "paging": {"next": {"after": "a"}}}
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, json=page)
        with pytest.raises(HubSpotApiError):
            make_client().get_users()


def test_cursor_cycle_fails_the_listing() -> None:
    pages: ResponseList = [
        {"json": {"results": [user("1")], "paging": {"next": {"after": "a"}}}},
        {"json": {"results": [user("2")], "paging": {"next": {"after": "b"}}}},
        {"json": {"results": [user("3")], "paging": {"next": {"after": "a"}}}},
    ]
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, pages)
        with pytest.raises(HubSpotApiError):
            make_client().get_users()
    assert mocker.call_count == 3


def test_non_json_body_is_an_api_error() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, text="<html>maintenance</html>")
        with pytest.raises(HubSpotApiError):
            make_client().get_users()


def test_access_token_whitespace_is_not_sent() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, json={"results": []})
        make_client(access_token="token\n").get_users()
    assert mocker.request_history[0].headers["Authorization"] == "Bearer token"


def test_short_lived_oauth_token_is_reused() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.post(TOKEN_URL, json={"access_token": "short", "expires_in": 120})
        mocker.get(USERS_URL, json={"results": []})
        client = make_client(access_token=None, oauth=OAUTH)
        client.get_users()
        client.get_users()
        token_requests = [
            request for request in mocker.request_history if request.url == TOKEN_URL
        ]
    # A lifetime shorter than the refresh buffer must not refresh before every call.
    assert len(token_requests) == 1


def test_ten_second_rate_limit_is_retried() -> None:
    responses: ResponseList = [
        {"status_code": 429, "json": {"policyName": "TEN_SECONDLY_ROLLING"}},
        {"json": {"results": [user("1")]}},
    ]
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, responses)
        client = make_client()
        assert [u.id for u in client.get_users()] == ["1"]
    assert client.request_count == 2


def test_daily_rate_limit_fails_without_retrying() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, status_code=429, json={"policyName": "DAILY"})
        with pytest.raises(HubSpotRateLimitError):
            make_client().get_users()
        assert mocker.call_count == 1


def test_rate_limit_retries_are_bounded() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, status_code=429, json={})
        with pytest.raises(HubSpotRateLimitError):
            make_client(max_retries=2).get_users()
        assert mocker.call_count == 3


def test_oauth_token_is_refreshed_once_after_a_401() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.post(
            TOKEN_URL,
            [
                {"json": {"access_token": "first", "expires_in": 1800}},
                {"json": {"access_token": "second", "expires_in": 1800}},
            ],
        )
        mocker.get(
            USERS_URL,
            [{"status_code": 401, "json": {}}, {"json": {"results": [user("1")]}}],
        )
        client = make_client(access_token=None, oauth=OAUTH)
        assert [u.id for u in client.get_users()] == ["1"]
        authorizations = [
            request.headers["Authorization"]
            for request in mocker.request_history
            if request.url.startswith(USERS_URL)
        ]
    assert authorizations == ["Bearer first", "Bearer second"]


def test_401_with_a_static_token_is_an_auth_error() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, status_code=401, json={"message": "expired"})
        with pytest.raises(HubSpotAuthError):
            make_client().get_users()


def test_missing_scopes_are_named_in_the_error() -> None:
    body = {"message": "denied", "context": {"requiredGranularScopes": ["forms"]}}
    with requests_mock.Mocker() as mocker:
        mocker.get(USERS_URL, status_code=403, json=body)
        with pytest.raises(HubSpotApiError) as error:
            make_client().get_users()
    assert error.value.status_code == 403
    assert "forms" in str(error.value)


LISTS_SEARCH_URL = f"{BASE_URL}/crm/lists/2026-09/search"
LISTS_URL = f"{BASE_URL}/crm/lists/2026-09"
WORKFLOWS_URL = f"{BASE_URL}/automation/v4/2027-03-beta/flows"
WORKFLOWS_BATCH_URL = f"{BASE_URL}/automation/v4/2027-03-beta/flows/batch/read"


def hubspot_list(list_id: str) -> Dict[str, JsonValue]:
    return {"listId": list_id, "name": f"List {list_id}", "objectTypeId": "0-1"}


def batch_lists(request: _RequestObjectProxy, context: _Context) -> JsonValue:
    return {"lists": [hubspot_list(list_id) for list_id in request.qs["listids"]]}


def test_list_search_pages_by_offset() -> None:
    pages: ResponseList = [
        {"json": {"lists": [{"listId": 1}], "hasMore": True, "offset": 1}},
        {"json": {"lists": [{"listId": 2}], "hasMore": True}},
        {"json": {"lists": [{"listId": 3}], "hasMore": False}},
    ]
    with requests_mock.Mocker() as mocker:
        mocker.post(LISTS_SEARCH_URL, pages)
        mocker.get(LISTS_URL, json=batch_lists)
        lists = list(make_client().get_lists())
        offsets = [
            request.json()["offset"]
            for request in mocker.request_history
            if request.method == "POST"
        ]
    assert [item.list_id for item in lists] == ["1", "2", "3"]
    assert offsets == [0, 1, 2]


def test_list_search_offset_that_does_not_advance_fails() -> None:
    page = {"lists": [], "hasMore": True, "offset": 0}
    with requests_mock.Mocker() as mocker:
        mocker.post(LISTS_SEARCH_URL, json=page)
        with pytest.raises(HubSpotApiError):
            list(make_client().get_lists())


def test_list_batch_missing_an_id_fails_the_listing() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.post(
            LISTS_SEARCH_URL,
            json={"lists": [{"listId": 1}, {"listId": 2}], "hasMore": False},
        )
        mocker.get(LISTS_URL, json={"lists": [hubspot_list("1")]})
        with pytest.raises(HubSpotApiError):
            list(make_client().get_lists())


def workflow_batch(request: _RequestObjectProxy, context: _Context) -> JsonValue:
    return {"results": [{"id": item["flowId"]} for item in request.json()["inputs"]]}


def test_workflows_are_read_in_batches_of_flow_ids() -> None:
    summaries = [{"id": str(index)} for index in range(101)]
    with requests_mock.Mocker() as mocker:
        mocker.get(WORKFLOWS_URL, json={"results": summaries})
        mocker.post(WORKFLOWS_BATCH_URL, json=workflow_batch)
        workflows = list(make_client().get_workflows())
        bodies = [
            request.json()
            for request in mocker.request_history
            if request.method == "POST"
        ]
    assert len(workflows) == 101
    assert [len(body["inputs"]) for body in bodies] == [100, 1]
    assert bodies[0]["inputs"][0] == {"flowId": "0", "type": "FLOW_ID"}


@pytest.mark.parametrize(
    "batch",
    [{"results": [], "numErrors": 0}, {"results": [{"id": "1"}], "numErrors": 1}],
    ids=["missing-id", "reported-errors"],
)
def test_incomplete_workflow_batch_fails_the_listing(
    batch: Dict[str, JsonValue],
) -> None:
    with requests_mock.Mocker() as mocker:
        mocker.get(WORKFLOWS_URL, json={"results": [{"id": "1"}]})
        mocker.post(WORKFLOWS_BATCH_URL, status_code=207, json=batch)
        with pytest.raises(HubSpotApiError):
            list(make_client().get_workflows())


def test_second_401_after_refresh_is_an_auth_error() -> None:
    with requests_mock.Mocker() as mocker:
        mocker.post(TOKEN_URL, json={"access_token": "token", "expires_in": 1800})
        mocker.get(USERS_URL, status_code=401, json={})
        with pytest.raises(HubSpotAuthError):
            make_client(access_token=None, oauth=OAUTH).get_users()
        user_calls = [r for r in mocker.request_history if r.url.startswith(USERS_URL)]
    assert len(user_calls) == 2


@pytest.mark.parametrize(
    "status_code, error",
    [(400, HubSpotAuthError), (429, HubSpotRateLimitError), (503, HubSpotApiError)],
)
def test_token_refresh_failures_are_classified(status_code: int, error: type) -> None:
    with requests_mock.Mocker() as mocker:
        mocker.post(TOKEN_URL, status_code=status_code, json={})
        with pytest.raises(error) as raised:
            make_client(access_token=None, oauth=OAUTH, max_retries=0).get_users()
    assert type(raised.value) is error
