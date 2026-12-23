"""Phase 5 — InjectTrafficPrePhase.

Fires N writes via the running OLD GMS in the gap window between Phase 4
(alias swap) and Phase 6 (rolling restart). Each write becomes a "T0–T1
gap entity" that lands in the OLD physical index only — Phase 8 catch-up
(future plan) is responsible for backfilling these into the NEW index.

The phase records the gap URN list into ``TestContext.gap_urns`` so
downstream phases can verify backfill behaviour.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime

from .base import Phase, PhaseResult
from ..context import TestContext
from ..datahub_client import DataHubClient
from ..es_client import ElasticsearchClient
from ..mysql_client import MySQLClient
from ..traffic_checks import check_dashboard_writes

log = logging.getLogger(__name__)

_DEFAULT_N_GAP_WRITES = 10
_DEFAULT_ASPECT = "embed"
_DEFAULT_GAP_PAYLOAD = {
    "renderUrl": "http://zdu-gap.example.com/embed",
}


class InjectTrafficPrePhase(Phase):
    name = "inject_traffic_pre"

    def __init__(
        self,
        datahub: DataHubClient,
        mysql: MySQLClient,
        es: ElasticsearchClient,
        n_gap_writes: int = _DEFAULT_N_GAP_WRITES,
        aspect_name: str = _DEFAULT_ASPECT,
    ) -> None:
        self._datahub = datahub
        self._mysql = mysql
        self._es = es
        self._n_gap_writes = n_gap_writes
        self._aspect_name = aspect_name

    def run(self, ctx: TestContext) -> PhaseResult:
        start = datetime.utcnow()
        t0 = time.monotonic()

        urns = [
            f"urn:li:dashboard:(test,zdu-gap-{i})" for i in range(self._n_gap_writes)
        ]
        ingested: list[str] = []

        for urn in urns:
            try:
                self._datahub.ingest_mcp(
                    urn,
                    self._aspect_name,
                    dict(_DEFAULT_GAP_PAYLOAD),
                    system_metadata={},
                )
            except Exception as exc:
                log.exception("InjectTrafficPre: ingest failed for %s", urn)
                # Record the partial list of successfully-ingested URNs so
                # downstream phases can reason about what made it through.
                ctx.gap_urns = list(ingested)
                return PhaseResult(
                    phase_name=self.name,
                    status="failed",
                    started_at=start,
                    duration_s=time.monotonic() - t0,
                    error=f"ingest failed for {urn}: {exc}",
                    details={"gap_urns": list(ingested)},
                )
            ingested.append(urn)

        for urn in urns:
            row = self._mysql.get_aspect_raw(urn, self._aspect_name)
            if row is None:
                # Record the full ingested list so Phase 8 (future) sees what
                # actually made it through ingest, even if MySQL was incomplete.
                ctx.gap_urns = list(ingested)
                return PhaseResult(
                    phase_name=self.name,
                    status="failed",
                    started_at=start,
                    duration_s=time.monotonic() - t0,
                    error=f"{urn}: missing from MySQL after ingest",
                    details={"gap_urns": list(ingested)},
                )

        index_warnings = self._check_index_distinction(ctx, urns)

        ctx.gap_urns = urns
        log.info(
            "InjectTrafficPre complete — %d gap URNs written; %d index-distinction warnings",
            len(urns),
            len(index_warnings),
        )
        return PhaseResult(
            phase_name=self.name,
            status="passed",
            started_at=start,
            duration_s=time.monotonic() - t0,
            details={
                "gap_urns": urns,
                "index_distinction_warnings": index_warnings,
            },
        )

    def _check_index_distinction(self, ctx: TestContext, urns: list[str]) -> list[str]:
        """Verify each URN appears in OLD index and not in NEW.

        Returns warning strings. Empty list = clean. Doesn't fail the phase —
        these checks rely on a real Phase 1 reindex having run, which may
        not be the case in dev workflows.
        """
        return check_dashboard_writes(ctx, urns, self._es, log, dual=False)
