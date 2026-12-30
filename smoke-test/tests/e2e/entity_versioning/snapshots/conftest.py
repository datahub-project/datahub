"""Fixtures shared by the version snapshot smoke tests."""

from __future__ import annotations

import logging
from typing import Callable, Iterator, List, Tuple

import pytest

from tests.e2e.entity_versioning.snapshots import snapshot_helpers as sh
from tests.e2e.utils import TestSessionWrapper

logger = logging.getLogger(__name__)


@pytest.fixture(scope="module", autouse=True)
def require_snapshotting(auth_session: TestSessionWrapper) -> None:
    if not sh.snapshotting_enabled(auth_session):
        pytest.skip("entitySnapshotting feature flag is off")


@pytest.fixture
def live_entities(
    auth_session: TestSessionWrapper,
) -> Iterator[Callable[[str, str], str]]:
    """Register entities for cleanup; each is purged with its version set at teardown."""
    created: List[Tuple[str, str]] = []

    def register(entity_type: str, urn: str) -> str:
        created.append((entity_type, urn))
        return urn

    yield register
    for entity_type, urn in reversed(created):
        sh.purge(auth_session, entity_type, urn)


@pytest.fixture
def orders(
    auth_session: TestSessionWrapper, live_entities: Callable[[str, str], str]
) -> str:
    """A live dataset with a schema, owner, tag, deprecation and an upstream."""
    upstream = live_entities("dataset", sh.dataset_urn("upstream_src"))
    upstream_response = sh.upsert(
        auth_session,
        "dataset",
        upstream,
        {"datasetProperties": {"description": "upstream"}},
    )
    assert upstream_response.status_code == 200, upstream_response.text
    urn = live_entities("dataset", sh.dataset_urn("orders"))
    response = sh.upsert(
        auth_session,
        "dataset",
        urn,
        {
            "datasetProperties": {
                **sh.dataset_names(urn),
                "description": "orders v1",
                "customProperties": {"note": urn},
            },
            "schemaMetadata": sh.schema_aspect(),
            "ownership": {
                "owners": [{"owner": "urn:li:corpuser:datahub", "type": "DATAOWNER"}]
            },
            "globalTags": {"tags": [{"tag": "urn:li:tag:gold"}]},
            "upstreamLineage": {
                "upstreams": [{"dataset": upstream, "type": "TRANSFORMED"}]
            },
            "deprecation": {
                "deprecated": False,
                "note": "",
                "actor": "urn:li:corpuser:datahub",
            },
        },
    )
    assert response.status_code == 200, response.text
    return urn
