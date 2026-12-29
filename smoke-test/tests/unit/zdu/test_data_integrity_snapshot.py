"""Unit tests for DataIntegritySnapshotPhase."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from tests.zdu.framework.context import TestContext
from tests.zdu.framework.phases.data_integrity_snapshot import (
    DataIntegritySnapshotPhase,
)
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.PLATFORM)

_GAP = "urn:li:dashboard:(test,zdu-gap-0)"
_DUAL = "urn:li:dashboard:(test,zdu-dual-0)"


def _run(
    versions: dict[str, list[int]], *, converge_timeout_s: float
) -> dict[str, int | None]:
    """Run the phase; each URN's reads return its versions in order, then the last."""
    es = MagicMock()
    es.count_matching_urn.return_value = 1
    mysql = MagicMock()
    mysql.get_schema_version.side_effect = lambda urn, _aspect: (
        versions[urn].pop(0) if len(versions[urn]) > 1 else versions[urn][0]
    )
    ctx = TestContext()
    ctx.gap_urns = [_GAP]
    ctx.dual_write_urns = [_DUAL]

    result = DataIntegritySnapshotPhase(
        es=es,
        mysql=mysql,
        converge_timeout_s=converge_timeout_s,
        poll_interval_s=0,
    ).run(ctx)

    assert result.status == "passed"
    assert ctx.data_integrity_snapshot is not None
    return ctx.data_integrity_snapshot.embed_schema_versions


def test_waits_for_queued_sweep_writes() -> None:
    assert _run({_GAP: [1, 1, 4], _DUAL: [4]}, converge_timeout_s=30) == {
        _GAP: 4,
        _DUAL: 4,
    }


def test_records_rows_that_never_reach_the_target() -> None:
    assert _run({_GAP: [1], _DUAL: [4]}, converge_timeout_s=0) == {_GAP: 1, _DUAL: 4}
