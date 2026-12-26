"""Phase — DataIntegritySnapshotPhase.

Runs AFTER ``upgrade_nonblocking`` and BEFORE ``validation``. Queries ES for
every gap and dual-write URN to verify they're searchable post-Phase-10.
Captures presence in the entity index alias and aspect counts in the
``system_metadata_service_v1`` index.

Used by Suite D's data-integrity validators (TC-201, TC-204). The original
Suite D scenarios target production catch-up mechanics (dual_write_start_times,
catch_up_windows) — those are blocked on dev because the upstream
``BuildIndicesIncrementalStep`` doesn't persist ``oldBackingIndexName`` in
MySQL state. The data-integrity reframe asserts the OUTCOME (every URN
written across the rolling-restart + catch-up window is preserved in ES)
without depending on the specific production code path.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime

from .base import Phase, PhaseResult
from ..constants import ENTITY_INDEX_PATTERN
from ..context import DataIntegritySnapshot, TestContext
from ..es_client import ElasticsearchClient
from ..mysql_client import MySQLClient

log = logging.getLogger(__name__)

_DEFAULT_ENTITY_INDEX_ALIAS = ENTITY_INDEX_PATTERN
_SYSTEM_METADATA_INDEX = "system_metadata_service_v1"
# Aspect we drive the migration on; every gap/dual URN writes this aspect.
_EMBED_ASPECT = "embed"
_DEFAULT_TARGET_SCHEMA_VERSION = 4
_DEFAULT_CONVERGE_TIMEOUT_S = 60.0
_DEFAULT_POLL_INTERVAL_S = 0.5


class DataIntegritySnapshotPhase(Phase):
    name = "data_integrity_snapshot"

    def __init__(
        self,
        es: ElasticsearchClient,
        mysql: MySQLClient | None = None,
        entity_index_alias: str = _DEFAULT_ENTITY_INDEX_ALIAS,
        systemmetadata_index: str = _SYSTEM_METADATA_INDEX,
        target_schema_version: int = _DEFAULT_TARGET_SCHEMA_VERSION,
        converge_timeout_s: float = _DEFAULT_CONVERGE_TIMEOUT_S,
        poll_interval_s: float = _DEFAULT_POLL_INTERVAL_S,
    ) -> None:
        self._es = es
        self._mysql = mysql
        self._entity_index_alias = entity_index_alias
        self._systemmetadata_index = systemmetadata_index
        self._target_schema_version = target_schema_version
        self._converge_timeout_s = converge_timeout_s
        self._poll_interval_s = poll_interval_s

    def run(self, ctx: TestContext) -> PhaseResult:
        start = datetime.utcnow()
        t0 = time.monotonic()
        urns = list(ctx.gap_urns) + list(ctx.dual_write_urns)
        if not urns:
            return PhaseResult(
                phase_name=self.name,
                status="skipped",
                started_at=start,
                duration_s=0.0,
                details={"reason": "no gap_urns or dual_write_urns to validate"},
            )

        if self._mysql is not None:
            self._wait_for_sweep_writes(self._mysql, urns)

        snap = DataIntegritySnapshot(entity_index_alias=self._entity_index_alias)
        for urn in urns:
            try:
                entity_hits = self._es.count_matching_urn(self._entity_index_alias, urn)
                snap.entity_index_presence[urn] = entity_hits > 0
            except Exception as exc:
                log.warning(
                    "[data-integrity] entity-index query failed for %s: %s", urn, exc
                )
                snap.entity_index_presence[urn] = False
            try:
                snap.systemmetadata_counts[urn] = self._es.count_matching_urn(
                    self._systemmetadata_index, urn
                )
            except Exception as exc:
                log.warning(
                    "[data-integrity] systemMetadata query failed for %s: %s", urn, exc
                )
                snap.systemmetadata_counts[urn] = 0
            if self._mysql is not None:
                try:
                    snap.embed_schema_versions[urn] = self._mysql.get_schema_version(
                        urn, _EMBED_ASPECT
                    )
                except Exception as exc:
                    log.warning(
                        "[data-integrity] MySQL schemaVersion query failed for %s: %s",
                        urn,
                        exc,
                    )
                    snap.embed_schema_versions[urn] = None

        ctx.data_integrity_snapshot = snap
        n_entity_present = sum(1 for v in snap.entity_index_presence.values() if v)
        n_sysmeta_present = sum(1 for v in snap.systemmetadata_counts.values() if v > 0)
        duration = time.monotonic() - t0
        log.info(
            "Data integrity snapshot: %d/%d URNs in %s, %d/%d URNs in %s (%d aspect "
            "entries total)",
            n_entity_present,
            len(urns),
            self._entity_index_alias,
            n_sysmeta_present,
            len(urns),
            self._systemmetadata_index,
            sum(snap.systemmetadata_counts.values()),
        )
        return PhaseResult(
            phase_name=self.name,
            status="passed",
            started_at=start,
            duration_s=duration,
            details={
                "urns_checked": len(urns),
                "entity_index_alias": self._entity_index_alias,
                "entity_index_present": n_entity_present,
                "systemmetadata_index_present": n_sysmeta_present,
                "systemmetadata_total_aspects": sum(
                    snap.systemmetadata_counts.values()
                ),
                "embed_schema_versions_captured": len(snap.embed_schema_versions),
            },
        )

    def _wait_for_sweep_writes(self, mysql: MySQLClient, urns: list[str]) -> None:
        """Wait until every URN's embed row is at the target schemaVersion.

        The sweep ingests asynchronously, so its "Sweep complete" log line means
        the writes are queued, not that they are in MySQL. On timeout the
        snapshot is taken anyway and TC-401 reports the rows left behind.
        """
        deadline = time.monotonic() + self._converge_timeout_s
        pending = urns
        while True:
            pending = [u for u in pending if not self._at_target(mysql, u)]
            if not pending:
                return
            if time.monotonic() >= deadline:
                log.warning(
                    "[data-integrity] %d/%d URNs not at schemaVersion=%d after %.0fs: %s",
                    len(pending),
                    len(urns),
                    self._target_schema_version,
                    self._converge_timeout_s,
                    pending,
                )
                return
            time.sleep(self._poll_interval_s)

    def _at_target(self, mysql: MySQLClient, urn: str) -> bool:
        try:
            version = mysql.get_schema_version(urn, _EMBED_ASPECT)
        except Exception as exc:
            log.warning(
                "[data-integrity] MySQL schemaVersion query failed for %s: %s", urn, exc
            )
            return False
        return version == self._target_schema_version
