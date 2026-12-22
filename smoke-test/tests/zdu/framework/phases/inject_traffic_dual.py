"""Phase 7 — InjectTrafficDualPhase.

Fires N writes via the running NEW GMS (post-rolling-restart) during the
dual-write window. Each write should appear in BOTH the OLD physical
index (rollback safety net) and the NEW physical index (primary).

The phase records the dual-write URN list into
``TestContext.dual_write_urns`` so Phase 8 (UpgradeNonBlockingPhase) and
Phase 10 (Validation) can verify dual-write disable behaviour.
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

_DEFAULT_N_DUAL_WRITES = 10
_DEFAULT_ASPECT = "embed"
_DEFAULT_DUAL_PAYLOAD = {
    "renderUrl": "http://zdu-dual.example.com/embed",
}


class InjectTrafficDualPhase(Phase):
    name = "inject_traffic_dual"

    def __init__(
        self,
        datahub: DataHubClient,
        mysql: MySQLClient,
        es: ElasticsearchClient,
        n_dual_writes: int = _DEFAULT_N_DUAL_WRITES,
        aspect_name: str = _DEFAULT_ASPECT,
    ) -> None:
        self._datahub = datahub
        self._mysql = mysql
        self._es = es
        self._n_dual_writes = n_dual_writes
        self._aspect_name = aspect_name

    def run(self, ctx: TestContext) -> PhaseResult:
        start = datetime.utcnow()
        t0 = time.monotonic()

        urns = [
            f"urn:li:dashboard:(test,zdu-dual-{i})" for i in range(self._n_dual_writes)
        ]
        ingested: list[str] = []

        for urn in urns:
            try:
                self._datahub.ingest_mcp(
                    urn,
                    self._aspect_name,
                    dict(_DEFAULT_DUAL_PAYLOAD),
                    system_metadata={},
                )
            except Exception as exc:
                log.exception("InjectTrafficDual: ingest failed for %s", urn)
                # Record the partial list of successfully-ingested URNs.
                ctx.dual_write_urns = list(ingested)
                return PhaseResult(
                    phase_name=self.name,
                    status="failed",
                    started_at=start,
                    duration_s=time.monotonic() - t0,
                    error=f"ingest failed for {urn}: {exc}",
                    details={"dual_write_urns": list(ingested)},
                )
            ingested.append(urn)

        for urn in urns:
            row = self._mysql.get_aspect_raw(urn, self._aspect_name)
            if row is None:
                # Record the full ingested list — all ingests succeeded
                # before MySQL came up missing this row.
                ctx.dual_write_urns = list(ingested)
                return PhaseResult(
                    phase_name=self.name,
                    status="failed",
                    started_at=start,
                    duration_s=time.monotonic() - t0,
                    error=f"{urn}: missing from MySQL after ingest",
                    details={"dual_write_urns": list(ingested)},
                )

        warnings = self._check_dual_write_fanout(ctx, urns)

        ctx.dual_write_urns = urns
        log.info(
            "InjectTrafficDual complete — %d dual-write URNs written; %d warnings",
            len(urns),
            len(warnings),
        )
        return PhaseResult(
            phase_name=self.name,
            status="passed",
            started_at=start,
            duration_s=time.monotonic() - t0,
            details={
                "dual_write_urns": urns,
                "dual_write_warnings": warnings,
            },
        )

    def _check_dual_write_fanout(self, ctx: TestContext, urns: list[str]) -> list[str]:
        """Verify each URN appears in BOTH OLD and NEW physical indices.

        Best-effort — relies on a real Phase 1 reindex having run. Returns
        warning strings; doesn't fail the phase.
        """
        return check_dashboard_writes(ctx, urns, self._es, log, dual=True)
