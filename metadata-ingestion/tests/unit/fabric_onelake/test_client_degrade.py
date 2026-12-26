"""The two table listers degrade to empty on some statuses; a caller that asks
must be told, because empty is otherwise indistinguishable from 'no tables'."""

import logging
from typing import List, Tuple
from unittest.mock import patch

import pytest
import requests

from datahub.ingestion.source.fabric.onelake.client import (
    IncompleteCatalogListing,
    OneLakeClient,
)
from tests.unit.fabric_common.conftest import fabric_response, specced_auth_helper


def test_warehouse_404_is_reported_to_the_caller(
    onelake_client: OneLakeClient,
) -> None:
    client = onelake_client
    seen: List[str] = []

    with patch.object(client._session, "request", return_value=fabric_response(404)):
        tables = list(client.list_warehouse_tables("ws", "wh", on_degraded=seen.append))

    assert tables == []
    assert len(seen) == 1 and "404" in seen[0]


def test_schemas_enabled_lakehouse_403_is_reported_to_the_caller(
    onelake_client: OneLakeClient,
) -> None:
    client = onelake_client
    seen: List[str] = []

    # GET lakehouse properties says schemas are enabled, then the OneLake
    # Delta API (called through session.get) refuses.
    with (
        patch.object(
            client._session,
            "request",
            return_value=fabric_response(
                200, b'{"properties": {"defaultSchema": "dbo"}}'
            ),
        ),
        patch.object(
            client._session,
            "get",
            return_value=fabric_response(
                403, b'{"error": "placeholder-token in body"}'
            ),
        ),
    ):
        tables = list(client.list_lakehouse_tables("ws", "lh", on_degraded=seen.append))

    assert tables == []
    assert len(seen) == 1 and "403" in seen[0]
    # The response body can echo request details; the message carries the
    # status and operation only.
    assert "placeholder-token" not in seen[0]


def test_ingestion_callers_still_get_a_silent_empty_result(
    onelake_client: OneLakeClient,
) -> None:
    client = onelake_client

    with patch.object(client._session, "request", return_value=fabric_response(404)):
        assert list(client.list_warehouse_tables("ws", "wh")) == []


_SENTINEL = "planted-sentinel-token"


def _lakehouse_delta_api_failing(
    status: int, failing_call: int
) -> Tuple[OneLakeClient, List[requests.Response]]:
    """A schemas-enabled lakehouse whose Delta API call number `failing_call`
    (0 = list schemas, 1 = list tables) returns `status` with the sentinel."""
    client = OneLakeClient(auth_helper=specced_auth_helper())
    responses = [
        fabric_response(200, b'{"schemas": [{"name": "dbo"}]}'),
        fabric_response(200, b'{"tables": []}'),
    ]
    responses[failing_call] = fabric_response(
        status, ('{"error": "' + _SENTINEL + '"}').encode()
    )
    return client, responses


def test_delta_api_error_bodies_never_reach_the_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    # 403 on schemas (raised as an incomplete listing), 500 on schemas and on
    # tables (the HTTP error is re-raised).
    for status, failing_call, expected in (
        (403, 0, IncompleteCatalogListing),
        (500, 0, requests.HTTPError),
        (500, 1, requests.HTTPError),
    ):
        client, responses = _lakehouse_delta_api_failing(status, failing_call)
        with (
            patch.object(
                client._session,
                "request",
                return_value=fabric_response(
                    200, b'{"properties": {"defaultSchema": "dbo"}}'
                ),
            ),
            patch.object(client._session, "get", side_effect=responses),
        ):
            with pytest.raises(expected):
                list(client.list_lakehouse_tables("ws", "lh"))
    assert caplog.records
    assert _SENTINEL not in caplog.text


@pytest.mark.parametrize("status", [403, 404])
def test_refused_schema_is_skipped_and_later_schemas_still_listed(status: int) -> None:
    # A schema shortcut to an unreadable or deleted target fails its table
    # listing; the schemas listed after it must still be read.
    client = OneLakeClient(auth_helper=specced_auth_helper())
    degraded: List[str] = []
    refused: List[Tuple[str, int]] = []
    responses = [
        fabric_response(
            200,
            {"schemas": [{"name": "gold"}, {"name": "shortcut"}, {"name": "silver"}]},
        ),
        fabric_response(200, {"tables": [{"name": "orders"}]}),
        fabric_response(status, ('{"error": "' + _SENTINEL + '"}').encode()),
        fabric_response(200, {"tables": [{"name": "customers"}]}),
    ]
    with (
        patch.object(
            client._session,
            "request",
            return_value=fabric_response(
                200, b'{"properties": {"defaultSchema": "dbo"}}'
            ),
        ),
        patch.object(client._session, "get", side_effect=responses),
    ):
        tables = list(
            client.list_lakehouse_tables(
                "ws",
                "lh",
                on_degraded=degraded.append,
                on_schema_refused=lambda name, code: refused.append((name, code)),
            )
        )

    assert [(t.schema_name, t.name) for t in tables] == [
        ("gold", "orders"),
        ("silver", "customers"),
    ]
    assert refused == [("shortcut", status)]
    # The listing is not empty, so the whole-lakehouse degrade is not signalled.
    assert degraded == []
    # A skip the caller asked for is not an API error.
    assert client.report.error_count == 0


@pytest.mark.parametrize(
    "status, with_callback",
    [(401, True), (403, False)],
    ids=["auth_error_is_not_confined_to_a_schema", "no_callback_means_no_skip"],
)
def test_schema_listing_error_that_is_not_skipped_aborts_the_lakehouse(
    status: int, with_callback: bool
) -> None:
    client = OneLakeClient(auth_helper=specced_auth_helper())
    refused: List[Tuple[str, int]] = []
    responses = [
        fabric_response(
            200,
            {"schemas": [{"name": "gold"}, {"name": "shortcut"}, {"name": "silver"}]},
        ),
        fabric_response(200, {"tables": [{"name": "orders"}]}),
        fabric_response(status, b'{"error": "denied"}'),
        fabric_response(200, {"tables": [{"name": "customers"}]}),
    ]
    with (
        patch.object(
            client._session,
            "request",
            return_value=fabric_response(
                200, b'{"properties": {"defaultSchema": "dbo"}}'
            ),
        ),
        patch.object(client._session, "get", side_effect=responses) as get,
        pytest.raises(IncompleteCatalogListing),
    ):
        list(
            client.list_lakehouse_tables(
                "ws",
                "lh",
                on_schema_refused=(
                    (lambda name, code: refused.append((name, code)))
                    if with_callback
                    else None
                ),
            )
        )

    assert refused == []
    # The schemas after the failing one are not read.
    assert get.call_count == 3
    assert client.report.error_count == 1
