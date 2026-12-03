"""Phase -1 — PreflightPhase.

Fail-fast checks for common setup mistakes BEFORE Phase 0 spends 5+ minutes
building images against a stack that can't actually receive writes:

1. GMS reachable on ``config.gms_url`` (otherwise: "stack not running").
2. ``config.gms_token`` non-empty (otherwise: "run datahub init").
3. ``DATAHUB_LOCAL_COMMON_ENV``, if set, names an existing file that does
   not turn the authz bypass back on. The bypass itself comes from the ZDU job
   layer (``ZDU_ENV_JOB_DIR``), which the runner always selects; the ad-hoc
   file layers on top of it, so a stale value (e.g. the removed
   ``zdu-test.env``) fails compose and a ``*=true`` re-enables auth (seed phase
   then hits HTTP 403 against ``PrivilegeConstraintsValidator``).

Each failure prints a one-line remediation that the developer can copy-paste.
Skippable via ``ZDU_SKIP_PHASES=preflight`` for users who know better.
"""

from __future__ import annotations

import logging
import os
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

from .base import ConfiguredPhase, PhaseResult
from ..config import ZDUTestConfig
from ..constants import ZDU_ENV_JOB_DIR
from ..context import TestContext

log = logging.getLogger(__name__)

# The ZDU job layer sets these to false to bypass master HEAD's auth +
# privilege validators; an ad-hoc file must not flip them back.
_BYPASS_KEYS: tuple[str, ...] = (
    "AUTH_POLICIES_ENABLED",
    "REST_API_AUTHORIZATION_ENABLED",
    # Bypasses bearer-token auth — required because clean_build's MySQL wipe
    # invalidates stateful PERSONAL tokens and master HEAD's createAccessToken
    # regression prevents minting new ones.
    "METADATA_SERVICE_AUTH_ENABLED",
)


class PreflightPhase(ConfiguredPhase):
    name = "preflight"

    def __init__(self, project_dir: str) -> None:
        self._project_dir = project_dir

    def run(self, ctx: TestContext, config: ZDUTestConfig) -> PhaseResult:
        start = datetime.utcnow()
        t0 = time.monotonic()
        failures: list[str] = []

        # When SetupOldStackPhase will nuke + redeploy, the stack may be
        # currently down — that's exactly the case the nuke is here to fix.
        # Skip the reachability check so preflight doesn't block recovery.
        if not config.clean_build:
            if msg := self._check_gms_reachable(config.gms_url):
                failures.append(msg)

        # Same logic for the token — refresh_token regenerates it after
        # redeploy, so missing/stale token at preflight time is fine.
        if not config.refresh_token:
            if msg := self._check_token_set(config.gms_token):
                failures.append(msg)

        if msg := self._check_authz_bypass_env():
            failures.append(msg)

        duration_s = time.monotonic() - t0
        if failures:
            log.error("[preflight] %d check(s) failed:", len(failures))
            for f in failures:
                log.error("[preflight]   • %s", f)
            return PhaseResult(
                phase_name=self.name,
                status="failed",
                started_at=start,
                duration_s=duration_s,
                error="\n".join(failures),
                details={"failed_checks": len(failures)},
            )
        log.info("[preflight] all checks passed")
        return PhaseResult(
            phase_name=self.name,
            status="passed",
            started_at=start,
            duration_s=duration_s,
            details={"checks": 3},
        )

    def _check_gms_reachable(self, gms_url: str) -> str | None:
        try:
            with urllib.request.urlopen(f"{gms_url}/health", timeout=5) as resp:
                if resp.status == 200:
                    return None
                return (
                    f"GMS at {gms_url}/health returned HTTP {resp.status} — "
                    f"expected 200. Restart the stack with "
                    f"`scripts/dev/datahub-dev.sh start`."
                )
        except urllib.error.URLError as e:
            return (
                f"GMS at {gms_url}/health is not reachable ({e.reason}) — "
                f"start the stack first: `scripts/dev/datahub-dev.sh start`"
            )

    def _check_token_set(self, gms_token: str | None) -> str | None:
        if not gms_token:
            return (
                "No GMS bearer token found. Run "
                "`datahub init --username datahub --password datahub` to "
                "issue a personal access token (writes ~/.datahubenv, which "
                "the framework reads automatically). DATAHUB_GMS_TOKEN env "
                "var is honored if set but no longer required."
            )
        return None

    def _check_authz_bypass_env(self) -> str | None:
        env_file = os.environ.get("DATAHUB_LOCAL_COMMON_ENV")
        if not env_file or env_file == "empty.env":
            return None
        file_path = Path(self._project_dir) / env_file
        if not file_path.is_file():
            return (
                f"DATAHUB_LOCAL_COMMON_ENV={env_file} but no such file at "
                f"{file_path}. The ZDU authz bypass is now applied "
                f"automatically from {ZDU_ENV_JOB_DIR}/all.env; unset "
                f"DATAHUB_LOCAL_COMMON_ENV."
            )
        overridden = []
        for line in file_path.read_text().splitlines():
            key, sep, value = line.strip().partition("=")
            # A bare `KEY` line (no `=`) also overrides: compose unsets it.
            if key in _BYPASS_KEYS and (not sep or value.strip() != "false"):
                overridden.append(line.strip())
        if overridden:
            return (
                f"{file_path} (DATAHUB_LOCAL_COMMON_ENV) overrides the ZDU "
                f"authz bypass: {overridden}. Remove those keys."
            )
        return None
