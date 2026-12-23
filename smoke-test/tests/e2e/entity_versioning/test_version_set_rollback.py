"""
Smoke tests: rolling back an ingestion run leaves a version set with one latest version.

Writes made while deciding the latest version keep the run id of the write that caused
them. Rolling back a run therefore restores older rows, which can bring back an old
"latest" flag (a middle run), an old set pointer, or an old lifecycle stage. After a
rollback restores such a row, the server re-checks the set with the same rule used for
every version write, so the set ends with exactly one latest version.

Covered scenarios:
  - Runs A, B, C add v1, v2, v3; rolling back B keeps v3 the only latest
  - v4 published by run D, everything re-sent by run E; rolling back D puts v4 back in
    draft and v3 becomes latest again
  - Runs A, B add v1, v2; rolling back B removes v2 and v1 is latest again
  - Run A writes v2's status, run B changes it and links v2; rolling back B leaves v2
    unversioned (the re-send for the restored status doesn't bring back B's link)
"""

from __future__ import annotations

import json
import logging
import uuid
from typing import List, Optional

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    GlossaryTermInfoClass,
    StatusClass,
    SystemMetadataClass,
    VersioningSchemeClass,
    VersionPropertiesClass,
    VersionSetPropertiesClass,
    VersionTagClass,
)
from datahub.metadata.urns import VersionSetUrn
from tests.e2e.utils import with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = [pytest.mark.domain(Domain.CATALOG), pytest.mark.classic_versioning]

GLOSSARY_TERM_ENTITY_TYPE = "glossaryTerm"
DRAFT_URN = "urn:li:lifecycleStageType:DRAFT"


def _emit(graph_client: DataHubGraph, urn: str, aspect, run_id: str) -> None:
    graph_client.emit(
        MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=aspect,
            systemMetadata=SystemMetadataClass(runId=run_id),
        )
    )


def _sort_id(i: int) -> str:
    """Generated-scheme sortId for version i: 8 upper-case letters, ordered by i."""
    return "AAAAAAA" + chr(ord("A") + i)


def _version(version_set_urn: str, sort_id: str, tag: str) -> VersionPropertiesClass:
    return VersionPropertiesClass(
        versionSet=version_set_urn,
        version=VersionTagClass(versionTag=tag),
        sortId=sort_id,
        versioningScheme=VersioningSchemeClass.ALPHANUMERIC_GENERATED_BY_DATAHUB,
    )


def _get_is_latest(graph_client: DataHubGraph, urn: str) -> Optional[bool]:
    props = graph_client.get_aspect(urn, VersionPropertiesClass)
    return props.isLatest if props is not None else None


def _get_vsp_latest(graph_client: DataHubGraph, version_set_urn: str) -> Optional[str]:
    vsp = graph_client.get_aspect(version_set_urn, VersionSetPropertiesClass)
    return vsp.latest if vsp is not None else None


def _search_default(graph_client: DataHubGraph, name: str) -> List[str]:
    """Default glossary term search: non-latest versions and hidden stages excluded."""
    result = graph_client.execute_graphql(
        """
        query SearchTerms($input: SearchInput!) {
            search(input: $input) {
                searchResults { entity { urn } }
            }
        }
        """,
        variables={
            "input": {
                "type": "GLOSSARY_TERM",
                "query": name,
                "count": 50,
                "searchFlags": {"skipCache": True},
            }
        },
    )
    return [r["entity"]["urn"] for r in result["search"]["searchResults"]]


def _rollback(auth_session, run_id: str) -> None:
    response = auth_session.post(
        f"{auth_session.gms_url()}/runs?action=rollback",
        data=json.dumps({"runId": run_id, "dryRun": False, "hardDelete": True}),
    )
    response.raise_for_status()
    wait_for_writes_to_sync()


class TestVersionSetRollback:
    @pytest.fixture(autouse=True)
    def setup_and_teardown(self, graph_client: DataHubGraph, auth_session):
        self.graph_client = graph_client
        self.auth_session = auth_session
        self.suffix = uuid.uuid4().hex[:8]
        self.vs_urn = VersionSetUrn(
            f"smoke-rollback-{self.suffix}", GLOSSARY_TERM_ENTITY_TYPE
        ).urn()
        self.names = {i: f"SmokeRollbackV{i}{self.suffix}" for i in range(1, 5)}
        self.urns = {i: f"urn:li:glossaryTerm:{n}" for i, n in self.names.items()}

        yield

        for urn in [*self.urns.values(), self.vs_urn]:
            try:
                graph_client.hard_delete_entity(urn)
            except Exception as exc:
                logger.warning("Cleanup failed for %s: %s", urn, exc)

    def _run(self, run_id: str) -> str:
        return f"smoke-rollback-{self.suffix}-{run_id}"

    def _add_version(self, i: int, run_id: str, stage: Optional[str] = None) -> None:
        """Adds version i (sortId `_sort_id(i)`) in one run; a stage is written before the version."""
        _emit(
            self.graph_client,
            self.urns[i],
            GlossaryTermInfoClass(
                definition=f"Rollback smoke test v{i}",
                name=self.names[i],
                termSource="INTERNAL",
            ),
            run_id,
        )
        if stage is not None:
            _emit(
                self.graph_client,
                self.urns[i],
                StatusClass(removed=False, lifecycleStage=stage),
                run_id,
            )
        _emit(
            self.graph_client,
            self.urns[i],
            _version(self.vs_urn, _sort_id(i), f"v{i}"),
            run_id,
        )
        wait_for_writes_to_sync()

    def test_rolling_back_a_middle_run_keeps_one_latest(self):
        """Runs A, B, C add v1, v2, v3. Rolling back B must not bring back v1 as latest."""
        self._add_version(1, self._run("A"))
        self._add_version(2, self._run("B"))
        self._add_version(3, self._run("C"))

        @with_test_retry(max_attempts=12)
        def _v3_latest():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[3]
            assert _get_is_latest(self.graph_client, self.urns[3]) is True
            assert _get_is_latest(self.graph_client, self.urns[1]) is False

        _v3_latest()

        _rollback(self.auth_session, self._run("B"))

        @with_test_retry(max_attempts=12)
        def _still_one_latest():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[3], (
                "rolling back a run whose version is not latest must not move the pointer"
            )
            assert _get_is_latest(self.graph_client, self.urns[3]) is True
            assert _get_is_latest(self.graph_client, self.urns[1]) is False, (
                "v1's restored 'latest' flag must be corrected"
            )
            assert self.urns[1] not in _search_default(self.graph_client, self.names[1])
            assert self.urns[3] in _search_default(self.graph_client, self.names[3])

        _still_one_latest()

    def test_rolling_back_a_publish_run_restores_previous_latest(self):
        """v3 published, v4 draft. Run D publishes v4, run E re-sends both. Roll back D."""
        self._add_version(3, self._run("setup"))
        self._add_version(4, self._run("setup"), stage=DRAFT_URN)

        @with_test_retry(max_attempts=12)
        def _v3_latest():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[3]
            assert _get_is_latest(self.graph_client, self.urns[3]) is True

        _v3_latest()

        _emit(
            self.graph_client,
            self.urns[4],
            StatusClass(removed=False, lifecycleStage=None),
            self._run("D"),
        )
        wait_for_writes_to_sync()

        @with_test_retry(max_attempts=12)
        def _v4_latest():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[4]
            assert _get_is_latest(self.graph_client, self.urns[4]) is True
            assert _get_is_latest(self.graph_client, self.urns[3]) is False

        _v4_latest()

        self.graph_client.emit_mcps(
            [
                MetadataChangeProposalWrapper(
                    entityUrn=self.urns[i],
                    aspect=_version(self.vs_urn, _sort_id(i), f"v{i}"),
                    systemMetadata=SystemMetadataClass(runId=self._run("E")),
                )
                for i in (3, 4)
            ]
        )
        wait_for_writes_to_sync()

        _rollback(self.auth_session, self._run("D"))

        @with_test_retry(max_attempts=12)
        def _v3_latest_again():
            status = self.graph_client.get_aspect(self.urns[4], StatusClass)
            assert status is not None and status.lifecycleStage == DRAFT_URN
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[3]
            assert _get_is_latest(self.graph_client, self.urns[3]) is True
            assert _get_is_latest(self.graph_client, self.urns[4]) is False
            assert self.urns[3] in _search_default(self.graph_client, self.names[3])

        _v3_latest_again()

    def test_rolling_back_the_latest_run_restores_the_previous_latest(self):
        """Runs A, B add v1, v2. Rolling back B removes v2 and v1 is latest again."""
        self._add_version(1, self._run("A"))
        self._add_version(2, self._run("B"))

        @with_test_retry(max_attempts=12)
        def _v2_latest():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[2]

        _v2_latest()

        _rollback(self.auth_session, self._run("B"))

        @with_test_retry(max_attempts=12)
        def _v1_latest_again():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[1]
            assert _get_is_latest(self.graph_client, self.urns[1]) is True
            assert (
                self.graph_client.get_aspect(self.urns[2], VersionPropertiesClass)
                is None
            )

        _v1_latest_again()

    def test_rolling_back_a_link_does_not_bring_it_back(self):
        """Run A writes v2 in draft; run B publishes and links it. Roll back B.

        Rollback restores v2's status (A's draft) before it removes B's versionProperties.
        The re-send queued for the restored status must not write B's link back.
        """
        self._add_version(1, self._run("setup"))
        _emit(
            self.graph_client,
            self.urns[2],
            GlossaryTermInfoClass(
                definition="Rollback smoke test v2",
                name=self.names[2],
                termSource="INTERNAL",
            ),
            self._run("A"),
        )
        _emit(
            self.graph_client,
            self.urns[2],
            StatusClass(removed=False, lifecycleStage=DRAFT_URN),
            self._run("A"),
        )
        wait_for_writes_to_sync()
        _emit(
            self.graph_client,
            self.urns[2],
            StatusClass(removed=False, lifecycleStage=None),
            self._run("B"),
        )
        _emit(
            self.graph_client,
            self.urns[2],
            _version(self.vs_urn, _sort_id(2), "v2"),
            self._run("B"),
        )
        wait_for_writes_to_sync()

        @with_test_retry(max_attempts=12)
        def _v2_latest():
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[2]

        _v2_latest()

        _rollback(self.auth_session, self._run("B"))

        @with_test_retry(max_attempts=12)
        def _v2_unlinked():
            assert (
                self.graph_client.get_aspect(self.urns[2], VersionPropertiesClass)
                is None
            ), "the re-send must not bring back the rolled-back link"
            assert _get_vsp_latest(self.graph_client, self.vs_urn) == self.urns[1]
            assert _get_is_latest(self.graph_client, self.urns[1]) is True

        _v2_unlinked()
