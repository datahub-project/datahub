"""Fixtures shared by every entity versioning smoke test.

Classic version sets must behave the same with entity snapshotting on and off
(see test_version_set_latest_invariant.py for the flag-off run). The fixtures
here only record which mode a run used; they never skip a test.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper

logger = logging.getLogger(__name__)


@pytest.fixture(scope="session", autouse=True)
def versioning_flags(auth_session: TestSessionWrapper) -> Dict[str, Optional[bool]]:
    """The server's versioning feature flags, logged once per session."""
    flags: Dict[str, Any] = {}
    try:
        body = sh.graphql(
            auth_session,
            "{ appConfig { featureFlags { entityVersioningEnabled "
            "entitySnapshottingEnabled } } }",
        )
        flags = ((body.get("data") or {}).get("appConfig") or {}).get(
            "featureFlags"
        ) or {}
    except Exception:
        logger.warning("Could not read the versioning feature flags", exc_info=True)
    result = {
        "entityVersioningEnabled": flags.get("entityVersioningEnabled"),
        "entitySnapshottingEnabled": flags.get("entitySnapshottingEnabled"),
    }
    logger.info(
        "Entity versioning smoke run: entityVersioningEnabled=%s "
        "entitySnapshottingEnabled=%s",
        result["entityVersioningEnabled"],
        result["entitySnapshottingEnabled"],
    )
    return result


@pytest.fixture(autouse=True)
def record_snapshotting_mode(
    versioning_flags: Dict[str, Optional[bool]], record_property: Any
) -> None:
    """Put the snapshotting flag on every test's JUnit result."""
    record_property(
        "entity_snapshotting_enabled", versioning_flags["entitySnapshottingEnabled"]
    )
