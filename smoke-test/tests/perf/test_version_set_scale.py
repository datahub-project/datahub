"""
Local-only performance check: what re-sending a version costs as a classic version
set grows.

Never runs in CI: tests/perf is outside the smoke run's testpaths (pyproject.toml),
and the module skips unless DATAHUB_RUN_PERF=1. Run against a local stack:

    cd smoke-test && DATAHUB_RUN_PERF=1 pytest tests/perf -m perf -s

It logs the median time of a synchronous re-send of the latest version, after a
warm-up, for sets of 100 and 1,000 versions, and for the slow case: a latest version
behind 300 soft-deleted (hidden) versions, where both the latest and the newest hidden
version are re-sent. The only assertions are that each set still names the expected
latest version; the numbers are for reading, not for pass/fail.
"""

from __future__ import annotations

import logging
import os
import statistics
import time
from typing import Dict, Iterator, List

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    StatusClass,
    VersioningSchemeClass,
    VersionPropertiesClass,
    VersionSetPropertiesClass,
    VersionTagClass,
)
from datahub.metadata.urns import VersionSetUrn
from tests.e2e.utils import unique_suffix
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = [
    pytest.mark.perf,
    pytest.mark.domain(Domain.CATALOG),
    pytest.mark.skipif(
        os.environ.get("DATAHUB_RUN_PERF") != "1",
        reason="local-only performance check; set DATAHUB_RUN_PERF=1 to run",
    ),
]

WARM_UP = 3
SAMPLES = 15
BATCH = 200


@pytest.fixture(scope="module")
def graph() -> Iterator[DataHubGraph]:
    # The e2e fixtures live in tests/e2e/conftest.py, which pytest does not load for
    # tests/perf; build the same client from its helpers.
    from tests.e2e.conftest import build_auth_session, build_graph_client

    session = build_auth_session()
    try:
        yield build_graph_client(session)
    finally:
        session.destroy()


class _Set:
    def __init__(self, label: str, size: int) -> None:
        suffix = unique_suffix()
        self.urn = VersionSetUrn(f"perf-{label}-{suffix}", "dataset").urn()
        self.members = [
            f"urn:li:dataset:(urn:li:dataPlatform:hive,perf_{label}_{suffix}_{i},PROD)"
            for i in range(size)
        ]

    def version(self, i: int) -> MetadataChangeProposalWrapper:
        return MetadataChangeProposalWrapper(
            entityUrn=self.members[i],
            aspect=VersionPropertiesClass(
                versionSet=self.urn,
                version=VersionTagClass(versionTag=f"v{i}"),
                sortId=str(i).zfill(6),
                versioningScheme=VersioningSchemeClass.LEXICOGRAPHIC_STRING,
            ),
        )


def _emit_batches(
    graph: DataHubGraph, mcps: List[MetadataChangeProposalWrapper]
) -> None:
    for start in range(0, len(mcps), BATCH):
        graph.emit_mcps(mcps[start : start + BATCH])
    wait_for_writes_to_sync()


def _build(graph: DataHubGraph, label: str, size: int, hidden_newest: int = 0) -> _Set:
    vs = _Set(label, size)
    _emit_batches(graph, [vs.version(i) for i in range(size)])
    if hidden_newest:
        _emit_batches(
            graph,
            [
                MetadataChangeProposalWrapper(
                    entityUrn=vs.members[i], aspect=StatusClass(removed=True)
                )
                for i in range(size - hidden_newest, size)
            ],
        )
    return vs


def _cleanup(graph: DataHubGraph, vs: _Set) -> None:
    for urn in [vs.urn, *vs.members]:
        try:
            graph.hard_delete_entity(urn)
        except Exception as exc:
            logger.warning("Cleanup failed for %s: %s", urn, exc)


def _median_resend_ms(graph: DataHubGraph, vs: _Set, i: int) -> float:
    mcp = vs.version(i)
    for _ in range(WARM_UP):
        graph.emit_mcp(mcp)
    samples = []
    for _ in range(SAMPLES):
        start = time.perf_counter()
        graph.emit_mcp(mcp)
        samples.append((time.perf_counter() - start) * 1000)
    return statistics.median(samples)


def _latest(graph: DataHubGraph, vs: _Set) -> str:
    vsp = graph.get_aspect(vs.urn, VersionSetPropertiesClass)
    assert vsp is not None
    return vsp.latest


def test_resend_cost_by_set_size(graph: DataHubGraph) -> None:
    results: Dict[int, float] = {}
    for size in (100, 1000):
        vs = _build(graph, f"size{size}", size)
        try:
            results[size] = _median_resend_ms(graph, vs, size - 1)
            assert _latest(graph, vs) == vs.members[-1]
        finally:
            _cleanup(graph, vs)
    logger.info(
        "Median re-send of the latest: 100 versions %.1f ms, 1,000 versions %.1f ms "
        "(ratio %.2f)",
        results[100],
        results[1000],
        results[1000] / results[100],
    )


def test_resend_cost_behind_hidden_versions(graph: DataHubGraph) -> None:
    hidden = 300
    vs = _build(graph, "hidden", hidden + 1, hidden_newest=hidden)
    try:
        assert _latest(graph, vs) == vs.members[0]
        latest_ms = _median_resend_ms(graph, vs, 0)
        hidden_ms = _median_resend_ms(graph, vs, hidden)
        assert _latest(graph, vs) == vs.members[0]
    finally:
        _cleanup(graph, vs)
    logger.info(
        "Latest behind %d hidden versions: median re-send of the latest %.1f ms, "
        "of the newest hidden version %.1f ms",
        hidden,
        latest_ms,
        hidden_ms,
    )
