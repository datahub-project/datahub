from contextlib import ExitStack
from typing import Iterator, List

import pytest
from google.api_core.retry import retry_base, retry_unary

from datahub.ingestion.source.vertexai import vertexai_utils
from tests.integration.vertexai.mock_vertexai import run_read_patches


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> List[float]:
    """Records the quota waits instead of sleeping them."""
    recorded: List[float] = []
    monkeypatch.setattr(vertexai_utils, "_sleep", recorded.append)
    return recorded


class _InstantClock:
    """Stands in for `time` inside google-api-core's retry: a sleep moves the
    clock instead of waiting, so a retry budget runs out without real delay."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.now += secs


@pytest.fixture(autouse=True)
def instant_retry_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = _InstantClock()
    monkeypatch.setattr(retry_unary, "time", clock)
    monkeypatch.setattr(retry_base, "time", clock)


@pytest.fixture(autouse=True)
def run_reads_served_by_mocks() -> Iterator[None]:
    """Most tests set a mock run's reads on the mock; test_vertexai_call_discipline
    overrides this fixture to exercise the real GAPIC reads."""
    with ExitStack() as stack:
        for run_patch in run_read_patches():
            stack.enter_context(run_patch)
        yield
