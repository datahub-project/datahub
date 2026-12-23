"""
Smoke tests for GlossaryTerm versioning (KPI versioning scenario).

Demonstrates that GlossaryTerm entities support the same VersionSet / VersionProperties
mechanism as Datasets:
  - Two glossary terms represent v1 and v2 of a KPI definition
  - Ingesting VersionProperties links them to a shared VersionSet
  - The side-effect layer promotes the later version to isLatest=True
  - Both URNs remain independently resolvable (point-in-time retrieval)
"""

import logging
import os
from typing import List, Optional

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    GlossaryTermInfoClass,
    StatusClass,
    VersioningSchemeClass,
    VersionPropertiesClass,
    VersionSetPropertiesClass,
    VersionTagClass,
)
from datahub.metadata.urns import VersionSetUrn
from tests.e2e.utils import (
    TestSessionWrapper,
    execute_graphql,
    unique_suffix,
    with_test_retry,
)
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = [pytest.mark.domain(Domain.CATALOG), pytest.mark.classic_versioning]

# URNs for the KPI versioning scenario
GLOSSARY_TERM_ENTITY_TYPE = "glossaryTerm"
VERSION_SET_URN = VersionSetUrn("kpi-revenue", GLOSSARY_TERM_ENTITY_TYPE).urn()
TERM_V1_URN = "urn:li:glossaryTerm:SmokeTestKpiRevenue"
TERM_V2_URN = "urn:li:glossaryTerm:SmokeTestKpiRevenue_v2"

_V1_DEFINITION = "Revenue = sum of all closed-won deals in the period"
_V2_DEFINITION = "Revenue = sum of all closed-won deals excluding internal accounts"


@pytest.fixture(scope="function", autouse=True)
def ingest_cleanup_data(graph_client: DataHubGraph):
    """Create v1 glossary term before each test and clean up all created entities after.

    Set DATAHUB_SKIP_CLEANUP=true to leave entities in place after the test run
    (useful for inspecting results in the UI).
    """
    skip_cleanup = os.environ.get("DATAHUB_SKIP_CLEANUP", "").lower() in (
        "1",
        "true",
        "yes",
    )
    try:
        # Seed v1 term with initial formula definition and version properties
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=TERM_V1_URN,
                aspect=GlossaryTermInfoClass(
                    definition=_V1_DEFINITION,
                    name="KpiRevenue",
                    termSource="INTERNAL",
                ),
            )
        )
        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=TERM_V1_URN,
                aspect=VersionPropertiesClass(
                    versionSet=VERSION_SET_URN,
                    version=VersionTagClass(versionTag="v1"),
                    sortId="AAAAAAAA",
                    versioningScheme=VersioningSchemeClass.ALPHANUMERIC_GENERATED_BY_DATAHUB,
                ),
            )
        )
        wait_for_writes_to_sync()
        yield
    finally:
        if skip_cleanup:
            logger.info(
                "DATAHUB_SKIP_CLEANUP=true — leaving entities in place:\n"
                "  v1: %s\n  v2: %s\n  versionSet: %s",
                TERM_V1_URN,
                TERM_V2_URN,
                VERSION_SET_URN,
            )
        else:
            graph_client.hard_delete_entity(TERM_V1_URN)
            graph_client.hard_delete_entity(TERM_V2_URN)
            graph_client.hard_delete_entity(VERSION_SET_URN)


def _emit_v2(graph_client: DataHubGraph) -> None:
    """Helper: publish v2 term with updated formula and version properties."""
    graph_client.emit(
        MetadataChangeProposalWrapper(
            entityUrn=TERM_V2_URN,
            aspect=GlossaryTermInfoClass(
                definition=_V2_DEFINITION,
                name="KpiRevenue_v2",
                termSource="INTERNAL",
            ),
        )
    )
    graph_client.emit(
        MetadataChangeProposalWrapper(
            entityUrn=TERM_V2_URN,
            aspect=VersionPropertiesClass(
                versionSet=VERSION_SET_URN,
                version=VersionTagClass(versionTag="v2"),
                sortId="AAAAAAAB",
                versioningScheme=VersioningSchemeClass.ALPHANUMERIC_GENERATED_BY_DATAHUB,
            ),
        )
    )
    wait_for_writes_to_sync()


@pytest.mark.p0
def test_glossary_term_v1_is_initial_latest(graph_client: DataHubGraph):
    """After ingesting v1, it should be the latest in the version set."""
    version_props = graph_client.get_aspect(TERM_V1_URN, VersionPropertiesClass)
    assert version_props is not None, "v1 should have VersionProperties"
    assert version_props.isLatest, (
        "v1 should be isLatest=True when it is the only version"
    )
    assert version_props.versionSet == VERSION_SET_URN

    version_set_props = graph_client.get_aspect(
        VERSION_SET_URN, VersionSetPropertiesClass
    )
    assert version_set_props is not None, (
        "VersionSet should have been created automatically"
    )
    assert version_set_props.latest == TERM_V1_URN


def test_glossary_term_point_in_time_retrieval(graph_client: DataHubGraph):
    """v1 GlossaryTermInfo should remain independently accessible after adding v2."""
    _emit_v2(graph_client)

    # v1 definition is unchanged (point-in-time retrieval)
    v1_info = graph_client.get_aspect(TERM_V1_URN, GlossaryTermInfoClass)
    assert v1_info is not None
    assert "internal accounts" not in v1_info.definition, (
        "v1 definition should not include v2 changes"
    )
    assert "closed-won deals in the period" in v1_info.definition

    # v2 has the new formula
    v2_info = graph_client.get_aspect(TERM_V2_URN, GlossaryTermInfoClass)
    assert v2_info is not None
    assert "internal accounts" in v2_info.definition


def test_glossary_term_version_promotion(graph_client: DataHubGraph):
    """Adding v2 should make it isLatest and demote v1."""
    _emit_v2(graph_client)

    v1_props = graph_client.get_aspect(TERM_V1_URN, VersionPropertiesClass)
    assert v1_props is not None
    assert not v1_props.isLatest, (
        "v1 should be demoted to isLatest=False after v2 is added"
    )

    v2_props = graph_client.get_aspect(TERM_V2_URN, VersionPropertiesClass)
    assert v2_props is not None
    assert v2_props.isLatest, "v2 should be isLatest=True"
    assert v2_props.versionSet == VERSION_SET_URN

    version_set_props = graph_client.get_aspect(
        VERSION_SET_URN, VersionSetPropertiesClass
    )
    assert version_set_props is not None
    assert version_set_props.latest == TERM_V2_URN, (
        "VersionSet.latest should point to v2"
    )


def test_glossary_term_version_history_via_graphql(graph_client: DataHubGraph):
    """Both versions should be discoverable through the VersionSet versionsSearch query."""
    _emit_v2(graph_client)

    # Search indexing can lag the writes above, so poll rather than assert once.
    @with_test_retry(max_attempts=12)
    def _assert_both_versions_found():
        result = graph_client.execute_graphql(
            """
            query getVersionHistory($urn: String!) {
              versionSet(urn: $urn) {
                versionsSearch(input: {query: "*", count: 10, searchFlags: {skipCache: true}}) {
                  searchResults {
                    entity {
                      urn
                    }
                  }
                }
              }
            }
            """,
            variables={"urn": VERSION_SET_URN},
        )
        search_results = result["versionSet"]["versionsSearch"]["searchResults"]
        found_urns = {r["entity"]["urn"] for r in search_results}
        assert TERM_V1_URN in found_urns, "v1 should appear in version history"
        assert TERM_V2_URN in found_urns, "v2 should appear in version history"

    _assert_both_versions_found()


# ── Unlink and link keep every version of the set in order ───────────────────

DRAFT = "urn:li:lifecycleStageType:DRAFT"

_CREATE_TERM = """
    mutation CreateTerm($input: CreateGlossaryEntityInput!) { createGlossaryTerm(input: $input) }
"""
_CREATE_VERSION = """
    mutation CreateVersion($input: CreateGlossaryTermVersionInput!) {
        createGlossaryTermVersion(input: $input) { urn }
    }
"""
_SET_STAGE = """
    mutation SetStage($urn: String!, $lifecycleStageUrn: String) {
        setLifecycleStage(urn: $urn, lifecycleStageUrn: $lifecycleStageUrn)
    }
"""
_DELETE_TERM = """
    mutation DeleteTerm($urn: String!) { deleteGlossaryEntity(urn: $urn) }
"""
_VERSIONS_WITH_HIDDEN = """
    query Versions($urn: String!) {
        versionSet(urn: $urn) {
            versionsSearch(input: {query: "*", count: 20,
                searchFlags: {skipCache: true, includeHiddenLifecycleStages: true}}) {
                searchResults { entity { urn } }
            }
        }
    }
"""


def _new_version(auth_session, previous_urn: str, new_id: str, tag: str) -> str:
    """createGlossaryTermVersion: the new version starts as a draft. Returns the set."""
    return execute_graphql(
        auth_session,
        _CREATE_VERSION,
        {
            "input": {
                "previousTermUrn": previous_urn,
                "id": new_id,
                "name": new_id,
                "version": tag,
            }
        },
    )["data"]["createGlossaryTermVersion"]["urn"]


def _set_stage(auth_session, urn: str, stage: Optional[str]) -> None:
    execute_graphql(auth_session, _SET_STAGE, {"urn": urn, "lifecycleStageUrn": stage})


def _cleanup(graph_client: DataHubGraph, urns: List[str]) -> None:
    for urn in urns:
        try:
            graph_client.hard_delete_entity(urn)
        except Exception as exc:
            logger.warning("Cleanup failed for %s: %s", urn, exc)


def test_unlink_latest_keeps_set_with_hidden_member(
    auth_session: TestSessionWrapper, graph_client: DataHubGraph
):
    """
    v1 and v2 published (v2 latest), v3 a new draft; v1 archived into a hidden stage.
    Deleting v2 leaves only hidden versions: the set stays, latest is v3 (the highest
    remaining) and is not flagged latest, and v1 and v3 are still its versions.
    """
    suffix = unique_suffix()
    v1 = f"urn:li:glossaryTerm:smoketest_unlink_{suffix}"
    v2_id, v3_id = f"smoketest_unlink_{suffix}_v2", f"smoketest_unlink_{suffix}_v3"
    v2, v3 = f"urn:li:glossaryTerm:{v2_id}", f"urn:li:glossaryTerm:{v3_id}"
    created = [v3, v2, v1]
    try:
        execute_graphql(
            auth_session,
            _CREATE_TERM,
            {"input": {"id": f"smoketest_unlink_{suffix}", "name": f"Unlink {suffix}"}},
        )
        version_set = _new_version(auth_session, v1, v2_id, "v2")
        created.append(version_set)
        _set_stage(auth_session, v2, None)

        @with_test_retry(max_attempts=12)
        def _v2_latest():
            vsp = graph_client.get_aspect(version_set, VersionSetPropertiesClass)
            assert vsp is not None and vsp.latest == v2

        _v2_latest()
        _new_version(auth_session, v2, v3_id, "v3")
        _set_stage(auth_session, v1, DRAFT)
        wait_for_writes_to_sync()

        execute_graphql(auth_session, _DELETE_TERM, {"urn": v2})
        wait_for_writes_to_sync()

        @with_test_retry(max_attempts=12)
        def _set_kept_with_hidden_latest():
            vsp = graph_client.get_aspect(version_set, VersionSetPropertiesClass)
            assert vsp is not None, "the set must survive while v1 and v3 remain"
            assert vsp.latest == v3, vsp.latest
            v3_props = graph_client.get_aspect(v3, VersionPropertiesClass)
            assert v3_props is not None and not v3_props.isLatest, v3_props
            result = graph_client.execute_graphql(
                _VERSIONS_WITH_HIDDEN, variables={"urn": version_set}
            )
            found = {
                r["entity"]["urn"]
                for r in result["versionSet"]["versionsSearch"]["searchResults"]
            }
            assert {v1, v3} <= found, found

        _set_kept_with_hidden_latest()
    finally:
        _cleanup(graph_client, created)


def test_new_version_after_soft_deleting_latest_sorts_above_it(
    auth_session: TestSessionWrapper, graph_client: DataHubGraph
):
    """
    v1, v2, v3. Soft-delete v3 (v2 becomes latest), create and publish v4: v4 sorts
    above v3, so restoring v3 leaves v4 latest.
    """
    suffix = unique_suffix()
    version_set = VersionSetUrn(
        f"smoke-sortid-{suffix}", GLOSSARY_TERM_ENTITY_TYPE
    ).urn()
    urns = [f"urn:li:glossaryTerm:smoketest_sortid_{suffix}_v{i}" for i in (1, 2, 3)]
    v4_id = f"smoketest_sortid_{suffix}_v4"
    v4 = f"urn:li:glossaryTerm:{v4_id}"
    created = [v4, *urns, version_set]
    try:
        for i, urn in enumerate(urns):
            graph_client.emit(
                MetadataChangeProposalWrapper(
                    entityUrn=urn,
                    aspect=GlossaryTermInfoClass(
                        definition=f"v{i + 1}",
                        name=urn.split(":")[-1],
                        termSource="INTERNAL",
                    ),
                )
            )
            graph_client.emit(
                MetadataChangeProposalWrapper(
                    entityUrn=urn,
                    aspect=VersionPropertiesClass(
                        versionSet=version_set,
                        version=VersionTagClass(versionTag=f"v{i + 1}"),
                        sortId=f"AAAAAAA{'ABC'[i]}",
                        versioningScheme=VersioningSchemeClass.ALPHANUMERIC_GENERATED_BY_DATAHUB,
                    ),
                )
            )
            wait_for_writes_to_sync()
        v1, v2, v3 = urns

        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=v3, aspect=StatusClass(removed=True)
            )
        )
        wait_for_writes_to_sync()

        @with_test_retry(max_attempts=12)
        def _v2_latest():
            vsp = graph_client.get_aspect(version_set, VersionSetPropertiesClass)
            assert vsp is not None and vsp.latest == v2

        _v2_latest()

        _new_version(auth_session, v2, v4_id, "v4")
        _set_stage(auth_session, v4, None)
        wait_for_writes_to_sync()

        v3_props = graph_client.get_aspect(v3, VersionPropertiesClass)
        v4_props = graph_client.get_aspect(v4, VersionPropertiesClass)
        assert v3_props is not None and v4_props is not None
        assert v4_props.sortId > v3_props.sortId, (v4_props.sortId, v3_props.sortId)

        graph_client.emit(
            MetadataChangeProposalWrapper(
                entityUrn=v3, aspect=StatusClass(removed=False)
            )
        )
        wait_for_writes_to_sync()

        @with_test_retry(max_attempts=12)
        def _v4_stays_latest():
            vsp = graph_client.get_aspect(version_set, VersionSetPropertiesClass)
            assert vsp is not None and vsp.latest == v4, vsp
            v4_now = graph_client.get_aspect(v4, VersionPropertiesClass)
            assert v4_now is not None and v4_now.isLatest is True

        _v4_stays_latest()
    finally:
        _cleanup(graph_client, created)
