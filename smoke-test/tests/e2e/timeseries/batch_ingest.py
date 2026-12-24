from typing import Dict, List, Tuple
from urllib.parse import quote

import requests as _requests

from utilities.consistency_utils import wait_for_writes_to_sync


def encode_urn(urn: str) -> str:
    return quote(urn, safe="")


# ---------------------------------------------------------------------------
# Batch ingest helper
# All requests are fired using raw HTTP (bypassing TestSessionWrapper's per-call
# Kafka lag wait), then one wait_for_writes_to_sync() is called at the end.
# ---------------------------------------------------------------------------


def post_batch(
    gms_url: str,
    token: str,
    items: List[Tuple[str, Dict]],
) -> None:
    """Fire all POSTs in one burst, incurring a single Kafka lag wait for the batch."""
    auth_header = {"Authorization": f"Bearer {token}"}
    params = {"createIfNotExists": "false", "async": "false"}
    for url, payload in items:
        resp = _requests.post(url, params=params, json=payload, headers=auth_header)
        assert resp.status_code in (200, 201, 202), (
            f"Ingest failed {url}: {resp.status_code} {resp.text}"
        )
    wait_for_writes_to_sync()
