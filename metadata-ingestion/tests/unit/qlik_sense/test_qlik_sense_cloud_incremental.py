from typing import Dict, Iterator, List, Optional
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.source.qlik_sense.config import QlikSourceConfig
from datahub.ingestion.source.qlik_sense.constants import CHANGE_CHECK_ENGINE_IDENTITY
from datahub.ingestion.source.qlik_sense.data_classes import App, UnchangedApp
from datahub.ingestion.source.qlik_sense.qlik_api import QlikAPI
from datahub.ingestion.source.qlik_sense.websocket_connection import (
    WebsocketConnection,
)

ITEM: Dict[str, object] = {
    "id": "item-1",
    "name": "Sales",
    "resourceType": "app",
    "resourceId": "app-1",
    "spaceId": "space-1",
    "ownerId": "user-1",
    "resourceUpdatedAt": "2024-01-09T18:05:36Z",
    "resourceReloadEndTime": "2024-01-09T18:00:00Z",
    "resourceAttributes": {
        "modifiedDate": "2024-01-09T18:05:36.000Z",
        "lastReloadTime": "2024-01-09T18:00:00.000Z",
    },
}
SHEET_META: Dict[str, object] = {
    "title": "Overview",
    "modifiedDate": "2024-01-09T18:05:36.000Z",
    "privileges": ["read", "update"],
}
SHEET: Dict[str, object] = {
    "qInfo": {"qId": "sheet-1", "qType": "sheet"},
    "qMeta": SHEET_META,
}


class _Engine:
    def __init__(self, objects: List[Dict[str, object]]) -> None:
        self.objects = objects
        self.requests: List[Dict[str, object]] = []
        self.identities: List[object] = []
        self.fails = False

    def connection(self, *args: object, **kwargs: object) -> MagicMock:
        self.identities.append(kwargs.get("identity"))
        if self.fails:
            raise OSError("engine unreachable")
        websocket = MagicMock()
        websocket.websocket_send_request.side_effect = self.reply
        return websocket

    def reply(self, method: str, params: Optional[Dict] = None) -> Dict:
        self.requests.append({"method": method, "params": params})
        if method == "OpenDoc":
            return {"qReturn": {"qHandle": 1}}
        assert method == "GetObjects"
        return {"qList": self.objects}


@pytest.fixture
def engine() -> Iterator[_Engine]:
    fake = _Engine([SHEET])
    with (
        patch("datahub.ingestion.source.qlik_sense.qlik_api.requests.Session"),
        patch(
            "datahub.ingestion.source.qlik_sense.qlik_api.WebsocketConnection.for_cloud",
            side_effect=fake.connection,
        ),
    ):
        yield fake


def _api() -> QlikAPI:
    return QlikAPI(
        QlikSourceConfig.model_validate(
            {"tenant_hostname": "tenant.example.com", "api_key": "key"}
        )
    )


def _app() -> App:
    return App.model_validate(
        {
            "id": "app-1",
            "qTitle": "Sales",
            "qUsage": "ANALYTICS",
            "ownerId": "user-1",
            "createdDate": "2024-01-09T18:05:36.000Z",
            "modifiedDate": "2024-01-09T18:05:36.000Z",
            "spaceId": "space-1",
        }
    )


def _fingerprint(api: QlikAPI, item: Dict[str, object]) -> Optional[str]:
    return api._app_fingerprint("app-1", item)


def test_unchanged_cloud_app_is_only_opened_without_its_data(engine: _Engine) -> None:
    api = _api()

    with patch.object(api, "_get_app") as get_app:
        item = api._load_item(dict(ITEM), is_unchanged=lambda app_id, _: True)

    assert item == UnchangedApp(id="app-1", fingerprint=_fingerprint(api, ITEM))
    get_app.assert_not_called()
    assert engine.requests[0] == {
        "method": "OpenDoc",
        "params": {"qDocName": "app-1", "qNoData": True},
    }


def test_changed_cloud_app_is_read_with_its_fingerprint(engine: _Engine) -> None:
    api = _api()

    with patch.object(api, "_get_app", return_value=_app()):
        app = api._load_item(dict(ITEM), is_unchanged=lambda app_id, _: False)

    assert isinstance(app, App)
    assert app.fingerprint == _fingerprint(api, ITEM)


@pytest.mark.parametrize(
    "item, objects",
    [
        ({**ITEM, "resourceReloadEndTime": "2024-01-10T18:00:00Z"}, [SHEET]),
        (
            {**ITEM, "resourceAttributes": {"modifiedDate": "2024-01-10"}},
            [SHEET],
        ),
        (ITEM, [{**SHEET, "qMeta": {"modifiedDate": "2024-01-10T09:00:00.000Z"}}]),
        (ITEM, [SHEET, {"qInfo": {"qId": "measure-1", "qType": "measure"}}]),
        (ITEM, []),
    ],
)
def test_cloud_fingerprint_changes_with_the_app(
    engine: _Engine, item: Dict[str, object], objects: List[Dict[str, object]]
) -> None:
    api = _api()
    before = _fingerprint(api, ITEM)

    engine.objects = objects

    assert _fingerprint(api, item) != before


def test_cloud_fingerprint_ignores_the_api_users_privileges(engine: _Engine) -> None:
    api = _api()
    before = _fingerprint(api, ITEM)

    engine.objects = [{**SHEET, "qMeta": {**SHEET_META, "privileges": ["read"]}}]

    assert _fingerprint(api, ITEM) == before


def test_cloud_app_is_read_when_the_change_check_fails(engine: _Engine) -> None:
    api = _api()
    engine.fails = True

    with patch.object(api, "_get_app", return_value=_app()) as get_app:
        app = api._load_item(dict(ITEM), is_unchanged=lambda app_id, _: True)

    get_app.assert_called_once()
    assert isinstance(app, App)
    assert app.fingerprint is None
    assert len(api.change_check_failures) == 1


def test_change_check_opens_the_app_in_its_own_engine_session(
    engine: _Engine,
) -> None:
    api = _api()

    api._app_change_inputs("app-1", dict(ITEM))
    api._open_engine("app-1")

    # Opened without data in the session the full read uses, the app could not
    # then be opened with its data.
    assert engine.identities == [CHANGE_CHECK_ENGINE_IDENTITY, None]


@patch("datahub.ingestion.source.qlik_sense.websocket_connection.create_connection")
def test_engine_identity_names_its_own_cloud_session(mock_connect: MagicMock) -> None:
    WebsocketConnection.for_cloud("tenant.example.com", "key", "app-1")
    WebsocketConnection.for_cloud(
        "tenant.example.com", "key", "app-1", identity=CHANGE_CHECK_ENGINE_IDENTITY
    )

    assert [call.args[0] for call in mock_connect.call_args_list] == [
        "wss://tenant.example.com/app/app-1",
        f"wss://tenant.example.com/app/app-1/identity/{CHANGE_CHECK_ENGINE_IDENTITY}",
    ]
