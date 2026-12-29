from contextlib import ExitStack
from typing import Iterator, List

import pytest
from google.api_core import retry as api_retry

from datahub.ingestion.source.vertexai import vertexai_utils
from datahub.ingestion.source.vertexai.vertexai_state import VertexAIStateHandler
from tests.integration.vertexai.mock_vertexai import run_read_patches


@pytest.fixture(autouse=True)
def switch_available(monkeypatch: pytest.MonkeyPatch) -> None:
    """The tests cover what `skip_unchanged_runs` does once it is available."""
    monkeypatch.setattr(VertexAIStateHandler, "AVAILABLE", True)


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> List[float]:
    """Records the quota waits instead of sleeping them."""
    recorded: List[float] = []
    monkeypatch.setattr(vertexai_utils, "_sleep", recorded.append)
    return recorded


# Taken before any test swaps it, so the swaps keep its predicate under test.
_PRODUCTION_RETRY = vertexai_utils.DEFAULT_VERTEX_RETRY


def _retry_without_sleeps(deadline: float) -> api_retry.Retry:
    # `with_deadline`, as older google-api-core versions have no `with_timeout`.
    return _PRODUCTION_RETRY.with_delay(
        initial=0.0, maximum=0.0, multiplier=1.0
    ).with_deadline(deadline)


@pytest.fixture(autouse=True)
def instant_retry_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    # A long deadline costs nothing without sleeps, and a busy test run cannot
    # reach it between a failure and its retry.
    monkeypatch.setattr(
        vertexai_utils, "DEFAULT_VERTEX_RETRY", _retry_without_sleeps(deadline=30.0)
    )


@pytest.fixture
def retries_run_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """For a call that fails on every attempt: its retries end at once."""
    monkeypatch.setattr(
        vertexai_utils, "DEFAULT_VERTEX_RETRY", _retry_without_sleeps(deadline=0.05)
    )


@pytest.fixture(autouse=True)
def run_reads_served_by_mocks() -> Iterator[None]:
    """Most tests set a mock run's reads on the mock; test_vertexai_call_discipline
    overrides this fixture to exercise the real GAPIC reads."""
    with ExitStack() as stack:
        for run_patch in run_read_patches():
            stack.enter_context(run_patch)
        yield
