from types import SimpleNamespace
from typing import List
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.slack.slack import SlackSource, SlackSourceConfig
from datahub.utilities import ratelimiter as ratelimiter_module


def _channels_page(channel_id: str, next_cursor: str) -> SimpleNamespace:
    return SimpleNamespace(
        data={
            "ok": True,
            "channels": [{"id": channel_id, "name": channel_id, "num_members": 5}],
            "response_metadata": {"next_cursor": next_cursor},
        }
    )


def test_public_channel_listing_finishes_at_one_request_a_minute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    sleep_calls: List[float] = []

    def sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        # Fail instead of hanging if a request waits on a slot that never frees.
        assert len(sleep_calls) < 5
        clock[0] += seconds

    monkeypatch.setattr(
        ratelimiter_module,
        "time",
        SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep),
    )
    source = SlackSource(
        PipelineContext(run_id="slack-rate-limit"),
        SlackSourceConfig(bot_token="xoxb-placeholder", api_requests_per_min=1),
    )
    source.workspace_base_url = "https://example.slack.com"
    client = MagicMock()
    client.conversations_list.side_effect = [
        _channels_page("C1", "page-2"),
        _channels_page("C2", "page-3"),
        _channels_page("C3", ""),
    ]

    with patch.object(SlackSource, "get_slack_client", return_value=client):
        urns = {wu.get_urn() for wu in source.get_public_channels()}

    assert urns == {
        f"urn:li:dataset:(urn:li:dataPlatform:slack,{c},PROD)"
        for c in ("C1", "C2", "C3")
    }
    # One request a minute: the second and third pages each wait one minute.
    assert sleep_calls == [60, 60]
    assert [c.kwargs["cursor"] for c in client.conversations_list.call_args_list] == [
        None,
        "page-2",
        "page-3",
    ]
