from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock

import pytest
from azure.core.exceptions import HttpResponseError, ServiceRequestError
from azure.monitor.query import LogsQueryStatus

from datahub.ingestion.source.abs.config import DataLakeSourceConfig
from datahub.ingestion.source.azure.abs_log_analytics import (
    AbsLogAnalyticsLookup,
    LastWriteRow,
    last_writer_query,
    object_keys,
)
from datahub.ingestion.source.azure.abs_log_analytics_constants import (
    LOOKUP_BATCH_SIZE,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    StoredObject,
)
from datahub.ingestion.source.data_lake_common.unstructured.modified_by import (
    ModifiedByLookupError,
)

BASE = "https://acct.blob.core.windows.net/raw/"
_TIME = datetime(2026, 12, 9, 13, 41, tzinfo=timezone.utc)
_COLUMNS = [
    "ObjectKey",
    "TimeGenerated",
    "RequesterUpn",
    "RequesterAppId",
    "RequesterObjectId",
    "AuthenticationType",
]


@pytest.mark.parametrize(
    "row, actor, actor_urn",
    [
        (
            {"requester_upn": "ann@example.com", "requester_app_id": "cli-app"},
            "ann@example.com",
            "urn:li:corpuser:ann@example.com",
        ),
        (
            {"requester_app_id": "app-id", "authentication_type": "OAuth"},
            "app-id",
            None,
        ),
        ({"requester_object_id": "mi-object-id"}, "mi-object-id", None),
        ({"authentication_type": "AccountKey"}, "AccountKey", None),
        ({"authentication_type": "SAS"}, "SAS", None),
    ],
)
def test_writer_identity(
    row: Dict[str, str], actor: str, actor_urn: Optional[str]
) -> None:
    writer = LastWriteRow(
        object_key="/a/c/k", time_generated=_TIME, **row
    ).modified_by()

    assert writer is not None
    assert (writer.actor, writer.actor_urn) == (actor, actor_urn)


def test_a_row_without_any_identity_gives_no_writer() -> None:
    assert LastWriteRow(object_key="/a/c/k").modified_by() is None


@pytest.mark.parametrize(
    "key, keys",
    [
        ("docs/a.pdf", ["/acct/raw/docs/a.pdf"]),
        ("docs/a b.pdf", ["/acct/raw/docs/a b.pdf", "/acct/raw/docs/a%20b.pdf"]),
        ("why?/a#1.pdf", ["/acct/raw/why?/a#1.pdf", "/acct/raw/why%3F/a%231.pdf"]),
    ],
)
def test_object_keys(key: str, keys: List[str]) -> None:
    obj = StoredObject(uri=BASE + key, key=key, size=1)

    assert object_keys(obj) == keys


def test_query_parameters_are_json_literals() -> None:
    query = last_writer_query('acct"; drop', ['/acct/raw/"x".pdf'])

    assert 'let account = "acct\\"; drop";' in query
    assert 'dynamic(["/acct/raw/\\"x\\".pdf"])' in query


def _response(rows: List[List[Any]], status: str = LogsQueryStatus.SUCCESS) -> Any:
    table = MagicMock(columns=_COLUMNS, rows=rows)
    return MagicMock(status=status, tables=[table], partial_error="timeout")


def _lookup(client: MagicMock) -> AbsLogAnalyticsLookup:
    lookup = AbsLogAnalyticsLookup(MagicMock(), "workspace", lookback_days=7)
    lookup.client = client
    return lookup


def _objects(count: int) -> List[StoredObject]:
    return [
        StoredObject(uri=f"{BASE}docs/{i}.pdf", key=f"docs/{i}.pdf", size=1)
        for i in range(count)
    ]


def test_lookup_maps_rows_back_to_files_in_batches() -> None:
    client = MagicMock()
    client.query_workspace.return_value = _response(
        [["/acct/raw/docs/0.pdf", _TIME, "ann@example.com", None, None, "OAuth"]]
    )

    writers = _lookup(client).lookup(_objects(LOOKUP_BATCH_SIZE + 1))

    assert client.query_workspace.call_count == 2
    assert writers[f"{BASE}docs/0.pdf"].actor == "ann@example.com"
    assert len(writers) == 1


@pytest.mark.parametrize(
    "failure",
    [
        {"side_effect": HttpResponseError(message="Forbidden")},
        {"side_effect": ServiceRequestError(message="connection reset")},
        {"return_value": _response([], status=LogsQueryStatus.PARTIAL)},
    ],
)
def test_unreadable_logs_raise_a_lookup_error(failure: Dict[str, Any]) -> None:
    client = MagicMock()
    client.query_workspace.configure_mock(**failure)

    with pytest.raises(ModifiedByLookupError):
        _lookup(client).lookup(_objects(1))


def _abs_config(**overrides: Any) -> Dict[str, Any]:
    return {
        "path_specs": [{"include": BASE, "unstructured": {"enabled": True}}],
        "azure_config": {"account_name": "acct", "container_name": "raw"},
        **overrides,
    }


@pytest.mark.parametrize(
    "azure_auth, last_modified_by",
    [
        ({"account_key": "key"}, {"enabled": True, "workspace_id": "ws"}),
        ({"token_authentication": "default"}, {"enabled": True}),
        (
            {"token_authentication": "default"},
            {"enabled": True, "workspace_id": "ws", "lookback_days": 0},
        ),
    ],
)
def test_invalid_last_modified_by_config(
    azure_auth: Dict[str, str], last_modified_by: Dict[str, Any]
) -> None:
    config = _abs_config(last_modified_by=last_modified_by)
    config["azure_config"].update(azure_auth)

    with pytest.raises(ValueError):
        DataLakeSourceConfig.model_validate(config)


@pytest.mark.parametrize(
    "azure_auth",
    [
        {"token_authentication": "managed_identity"},
        {"client_id": "id", "client_secret": "secret", "tenant_id": "tenant"},
    ],
)
def test_valid_last_modified_by_config(azure_auth: Dict[str, str]) -> None:
    config = _abs_config(last_modified_by={"enabled": True, "workspace_id": "ws"})
    config["azure_config"].update(azure_auth)

    assert DataLakeSourceConfig.model_validate(config).last_modified_by.enabled
