"""Retries for DataHub clients that never replay a request GMS may have run.

The SDK's defaults retry every method, including POST, on 5xx responses and read
timeouts, with exponential backoff. GraphQL mutations are POSTs, so a retry
could apply a write twice. Clients that serve MCP tools instead retry only what
GMS never ran: refused connections and 429s.
"""

from datahub.emitter.rest_emitter import _KeepAliveHTTPAdapter
from datahub.sdk.main_client import DataHubClient
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class _ThrottleOnlyRetry(Retry):
    """Honors Retry-After only on 429.

    urllib3 also retries a 413 or 503 that carries Retry-After, whatever the
    method; GMS may have run that request, so it is never replayed.
    """

    def is_retry(
        self, method: str, status_code: int, has_retry_after: bool = False
    ) -> bool:
        return super().is_retry(
            method, status_code, has_retry_after and status_code == 429
        )


NO_REPLAY_RETRIES = _ThrottleOnlyRetry(
    total=2,
    connect=2,  # the request never reached GMS
    read=0,  # it may have: never replay
    status=2,
    status_forcelist=[429],  # GMS refused it before running it
    other=0,
    allowed_methods=None,  # any method: only safe failures are retried at all
    backoff_factor=0.5,
    respect_retry_after_header=True,
    raise_on_status=False,
)


def use_no_replay_retries(client: DataHubClient) -> None:
    """Make ``client`` retry only requests GMS never ran (see NO_REPLAY_RETRIES)."""
    # The SDK exposes no setting for which failures to retry, so swap the retry
    # policy on the adapters it mounted, keeping their pool sizes, TCP keepalive
    # and reconnect handling.
    session = client._graph.session
    for prefix in ("http://", "https://"):
        adapter = session.adapters.get(prefix)
        if isinstance(adapter, HTTPAdapter):
            adapter.max_retries = NO_REPLAY_RETRIES
            if isinstance(adapter, _KeepAliveHTTPAdapter):
                # Its send() resends the request once after an SSLError, outside
                # the retry policy, and the error can arrive after GMS ran it.
                adapter.send = super(_KeepAliveHTTPAdapter, adapter).send  # type: ignore[method-assign]
        else:
            session.mount(prefix, HTTPAdapter(max_retries=NO_REPLAY_RETRIES))
