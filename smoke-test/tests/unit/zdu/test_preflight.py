"""Unit tests for PreflightPhase (G1/G2/G3 — setup-time failure surfacing)."""

from __future__ import annotations

import urllib.error
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from tests.zdu.framework.config import ZDUTestConfig
from tests.zdu.framework.context import TestContext
from tests.zdu.framework.phases.preflight import PreflightPhase
from utilities.domains import Domain

pytestmark = pytest.mark.domain(Domain.PLATFORM)


@pytest.fixture
def phase(tmp_path: Path) -> PreflightPhase:
    return PreflightPhase(project_dir=str(tmp_path))


def _ok_urlopen() -> MagicMock:
    resp = MagicMock()
    resp.status = 200
    cm = MagicMock()
    cm.__enter__ = MagicMock(return_value=resp)
    cm.__exit__ = MagicMock(return_value=False)
    return cm


@pytest.fixture(autouse=True)
def _no_adhoc_env(monkeypatch) -> None:
    monkeypatch.delenv("DATAHUB_LOCAL_COMMON_ENV", raising=False)


class TestAllChecksPass:
    def test_passes_when_stack_up_token_set_and_env_correct(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        cfg = ZDUTestConfig(
            gms_token="test-token", clean_build=False, refresh_token=False
        )
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            return_value=_ok_urlopen(),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "passed"


class TestGmsUnreachable:
    def test_fails_when_health_endpoint_unreachable(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        cfg = ZDUTestConfig(
            gms_token="test-token", clean_build=False, refresh_token=False
        )
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            side_effect=urllib.error.URLError("Connection refused"),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "failed"
        assert "datahub-dev.sh start" in (result.error or "")


class TestTokenMissing:
    def test_fails_when_token_none(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        cfg = ZDUTestConfig(gms_token=None, clean_build=False, refresh_token=False)
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            return_value=_ok_urlopen(),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "failed"
        assert "DATAHUB_GMS_TOKEN" in (result.error or "")
        assert "datahub init" in (result.error or "")

    def test_fails_when_token_empty_string(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        cfg = ZDUTestConfig(gms_token="", clean_build=False, refresh_token=False)
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            return_value=_ok_urlopen(),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "failed"
        assert "DATAHUB_GMS_TOKEN" in (result.error or "")


def _run_with_adhoc(phase: PreflightPhase) -> str | None:
    cfg = ZDUTestConfig(gms_token="test-token", clean_build=False, refresh_token=False)
    with patch(
        "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
        return_value=_ok_urlopen(),
    ):
        result = phase.run(TestContext(), cfg)
    return result.error if result.status == "failed" else None


class TestAdHocEnvFile:
    def test_passes_when_unset_or_empty_env(
        self, phase: PreflightPhase, monkeypatch
    ) -> None:
        assert _run_with_adhoc(phase) is None
        monkeypatch.setenv("DATAHUB_LOCAL_COMMON_ENV", "empty.env")
        assert _run_with_adhoc(phase) is None

    def test_fails_when_file_missing(self, phase: PreflightPhase, monkeypatch) -> None:
        # e.g. the removed docker/profiles/zdu-test.env still named by a shell.
        monkeypatch.setenv("DATAHUB_LOCAL_COMMON_ENV", "zdu-test.env")
        assert "no such file" in (_run_with_adhoc(phase) or "")

    def test_passes_when_file_keeps_bypass(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        (tmp_path / "extra.env").write_text(
            "SOME_OTHER_KEY=true\nAUTH_POLICIES_ENABLED=false\n"
        )
        monkeypatch.setenv("DATAHUB_LOCAL_COMMON_ENV", "extra.env")
        assert _run_with_adhoc(phase) is None

    def test_fails_when_file_reenables_auth(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        (tmp_path / "bad.env").write_text("METADATA_SERVICE_AUTH_ENABLED=true\n")
        monkeypatch.setenv("DATAHUB_LOCAL_COMMON_ENV", "bad.env")
        assert "METADATA_SERVICE_AUTH_ENABLED" in (_run_with_adhoc(phase) or "")

    def test_fails_when_file_has_bare_bypass_key(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        # A bare key unsets the variable, dropping the job layer's false.
        (tmp_path / "bare.env").write_text("AUTH_POLICIES_ENABLED\n")
        monkeypatch.setenv("DATAHUB_LOCAL_COMMON_ENV", "bare.env")
        assert "AUTH_POLICIES_ENABLED" in (_run_with_adhoc(phase) or "")


class TestMultipleFailuresReportedTogether:
    def test_all_failures_collected_in_single_run(
        self, phase: PreflightPhase, monkeypatch
    ) -> None:
        # Everything broken at once. With clean_build=False + refresh_token=False
        # we force ALL checks to fire (the default-on flags skip GMS-reachable
        # and token-set so SetupOldStackPhase can fix them; here we test the
        # "user has explicitly opted out of both" path).
        monkeypatch.setenv("DATAHUB_LOCAL_COMMON_ENV", "zdu-test.env")
        cfg = ZDUTestConfig(gms_token=None, clean_build=False, refresh_token=False)
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            side_effect=urllib.error.URLError("Connection refused"),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "failed"
        # All three remediation messages should be present.
        err = result.error or ""
        assert "datahub-dev.sh start" in err
        assert "DATAHUB_GMS_TOKEN" in err
        assert "DATAHUB_LOCAL_COMMON_ENV" in err
        assert result.details.get("failed_checks") == 3


class TestConditionalSkipping:
    """G19c-v2 — when SetupOldStackPhase's clean_build / refresh_token defaults
    are on, preflight skips the GMS-reachable + token-set checks so the
    setup phase can recover from a fully-down stack or missing token.
    """

    def test_gms_check_skipped_when_clean_build_on(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        # clean_build=True (default) → GMS-reachable check should NOT fire.
        cfg = ZDUTestConfig(
            gms_token="test-token", clean_build=True, refresh_token=False
        )
        ctx = TestContext()
        # urlopen patched to raise — if the check ran, preflight would fail.
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            side_effect=urllib.error.URLError("Connection refused"),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "passed", result.error

    def test_token_check_skipped_when_refresh_on(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        # refresh_token=True (default) → token-set check should NOT fire.
        cfg = ZDUTestConfig(gms_token=None, clean_build=False, refresh_token=True)
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            return_value=_ok_urlopen(),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "passed", result.error

    def test_both_defaults_on_only_authz_env_checked(
        self, phase: PreflightPhase, tmp_path: Path, monkeypatch
    ) -> None:
        # New default: both clean_build and refresh_token are ON. Preflight
        # reduces to just the ad-hoc env-file check. With nothing else set
        # up (down stack, no token), preflight should still pass.
        cfg = ZDUTestConfig()  # all defaults
        ctx = TestContext()
        with patch(
            "tests.zdu.framework.phases.preflight.urllib.request.urlopen",
            side_effect=urllib.error.URLError("Connection refused"),
        ):
            result = phase.run(ctx, cfg)
        assert result.status == "passed", result.error
