from unittest.mock import MagicMock

import pytest
import requests
import urllib3
from requests.adapters import HTTPAdapter

from datahub_core_mcp_tools.client_retries import (
    NO_REPLAY_RETRIES,
    use_no_replay_retries,
)


def test_retry_after_is_honored_only_on_429() -> None:
    # A 503 or 413 with Retry-After may have run on GMS, so it is never replayed.
    assert NO_REPLAY_RETRIES.is_retry("POST", 429, has_retry_after=True)
    assert not NO_REPLAY_RETRIES.is_retry("POST", 503, has_retry_after=True)
    assert not NO_REPLAY_RETRIES.is_retry("POST", 413, has_retry_after=True)


def test_the_sdk_adapter_keeps_its_settings() -> None:
    session = requests.Session()
    sdk_adapter = HTTPAdapter(pool_connections=7, pool_maxsize=9)
    session.mount("https://", sdk_adapter)
    client = MagicMock()
    client._graph._session = session

    use_no_replay_retries(client)

    assert session.adapters["https://"] is sdk_adapter
    assert sdk_adapter.max_retries is NO_REPLAY_RETRIES
    assert sdk_adapter._pool_maxsize == 9


def test_a_refused_connection_is_retried_but_a_read_failure_never_is() -> None:
    connect_error = urllib3.exceptions.NewConnectionError(None, "refused")  # type: ignore[arg-type]
    retried = NO_REPLAY_RETRIES.increment(
        method="POST", url="/api/graphql", error=connect_error
    )
    assert retried.connect == 1  # one of its two connect retries used

    read_error = urllib3.exceptions.ReadTimeoutError(None, "/api/graphql", "timed out")  # type: ignore[arg-type]
    with pytest.raises(urllib3.exceptions.MaxRetryError):
        NO_REPLAY_RETRIES.increment(method="POST", url="/api/graphql", error=read_error)
