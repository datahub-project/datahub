import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DatasetKeyClass,
    StatusClass,
    VersionPropertiesClass,
    VersionSetPropertiesClass,
)
from datahub.metadata.urns import DatasetUrn, VersionSetUrn
from tests.e2e.utils import unique_suffix, with_test_retry
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

pytestmark = [pytest.mark.domain(Domain.CATALOG), pytest.mark.classic_versioning]


@pytest.fixture(scope="function")
def versioning(graph_client: DataHubGraph):
    """
    A version set and three datasets unique to the test, so no test depends on
    another's cleanup. Unlinked and deleted afterwards.
    """
    suffix = unique_suffix()
    version_set = VersionSetUrn(
        f"smoke-versioning-{suffix}", DatasetUrn.ENTITY_TYPE
    ).urn()
    entity_urn_objs = [
        DatasetUrn("snowflake", f"versioning_{suffix}_{i}") for i in range(3)
    ]
    entity_urns = [urn.urn() for urn in entity_urn_objs]
    try:
        for urn in entity_urn_objs:
            graph_client.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=urn.urn(),
                    aspect=DatasetKeyClass(
                        platform=urn.platform, name=urn.name, origin=urn.env
                    ),
                )
            )
        yield version_set, entity_urns
    finally:
        for i in [2, 1, 0]:
            graph_client.unlink_asset_from_version_set(entity_urns[i])
        wait_for_writes_to_sync(mae_only=True)
        for urn in [*entity_urns, version_set]:
            try:
                graph_client.hard_delete_entity(urn)
            except Exception:
                pass


def test_link_unlink_version(graph_client: DataHubGraph, versioning):
    version_set, entity_urns = versioning
    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None
    version_set_urn = graph_client.link_asset_to_version_set(
        entity_urns[0], version_set, "v0"
    )
    assert version_set_urn == version_set
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[0])
    assert unlinked_version_set == version_set
    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None


def test_link_unlink_three_versions(graph_client, versioning):
    version_set, entity_urns = versioning
    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None
    for i, entity_urn in enumerate(entity_urns):
        version_set_urn = graph_client.link_asset_to_version_set(
            entity_urn, version_set, f"v{i}"
        )
        assert version_set_urn == version_set
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[2]
    )
    assert graph_client.get_aspect(entity_urns[2], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[2])
    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[1]
    )
    assert graph_client.get_aspect(entity_urns[1], VersionPropertiesClass).isLatest


def test_link_unlink_three_versions_unlink_all(graph_client, versioning):
    version_set, entity_urns = versioning
    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None
    for i, entity_urn in enumerate(entity_urns):
        version_set_urn = graph_client.link_asset_to_version_set(
            entity_urn, version_set, f"v{i}"
        )
        assert version_set_urn == version_set

    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[2]
    )
    assert graph_client.get_aspect(entity_urns[2], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[2])
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[1]
    )
    assert graph_client.get_aspect(entity_urns[1], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[1])
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)

    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[0]
    )
    assert graph_client.get_aspect(entity_urns[0], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[0])

    assert unlinked_version_set == version_set

    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None


def test_link_unlink_three_versions_unlink_middle_and_latest(graph_client, versioning):
    version_set, entity_urns = versioning
    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None
    for i, entity_urn in enumerate(entity_urns):
        version_set_urn = graph_client.link_asset_to_version_set(
            entity_urn, version_set, f"v{i}"
        )
        assert version_set_urn == version_set
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[2]
    )
    assert graph_client.get_aspect(entity_urns[2], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[1])
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[2]
    )
    assert graph_client.get_aspect(entity_urns[2], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[2])

    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[0]
    )
    assert graph_client.get_aspect(entity_urns[0], VersionPropertiesClass).isLatest


def test_link_unlink_three_versions_unlink_and_relink(graph_client, versioning):
    version_set, entity_urns = versioning
    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None
    for i, entity_urn in enumerate(entity_urns):
        version_set_urn = graph_client.link_asset_to_version_set(
            entity_urn, version_set, f"v{i}"
        )
        assert version_set_urn == version_set
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[2]
    )
    assert graph_client.get_aspect(entity_urns[2], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[2])
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)
    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[1]
    )
    assert graph_client.get_aspect(entity_urns[1], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[1])
    # We should not need to wait here, but we do
    wait_for_writes_to_sync(mae_only=True)

    assert unlinked_version_set == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[0]
    )
    assert graph_client.get_aspect(entity_urns[0], VersionPropertiesClass).isLatest

    unlinked_version_set = graph_client.unlink_asset_from_version_set(entity_urns[0])

    assert unlinked_version_set == version_set

    assert graph_client.get_aspect(version_set, VersionSetPropertiesClass) is None

    for i, entity_urn in enumerate(entity_urns):
        version_set_urn = graph_client.link_asset_to_version_set(
            entity_urn, version_set, f"v{i}"
        )
        assert version_set_urn == version_set

    assert (
        graph_client.get_aspect(version_set, VersionSetPropertiesClass).latest
        == entity_urns[2]
    )
    assert graph_client.get_aspect(entity_urns[2], VersionPropertiesClass).isLatest


def test_link_after_latest_hard_deleted(graph_client: DataHubGraph):
    """
    Three linked versions; the latest is hard-deleted, and a new version is linked
    right away, before any repair of the set lands. The link succeeds and the new
    version becomes latest.
    """
    suffix = unique_suffix()
    version_set = VersionSetUrn(f"smoke-link-{suffix}", DatasetUrn.ENTITY_TYPE).urn()
    urns = [DatasetUrn("snowflake", f"link_{suffix}_{i}").urn() for i in range(4)]
    try:
        for i, urn in enumerate(urns[:3]):
            graph_client.emit_mcp(
                MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=StatusClass(removed=False)
                )
            )
            assert (
                graph_client.link_asset_to_version_set(urn, version_set, f"v{i}")
                == version_set
            )
            wait_for_writes_to_sync()
        graph_client.hard_delete_entity(urns[2])

        graph_client.emit_mcp(
            MetadataChangeProposalWrapper(
                entityUrn=urns[3], aspect=StatusClass(removed=False)
            )
        )
        assert graph_client.link_asset_to_version_set(urns[3], version_set, "v3") == (
            version_set
        )
        wait_for_writes_to_sync()

        @with_test_retry(max_attempts=12)
        def _new_version_latest():
            vsp = graph_client.get_aspect(version_set, VersionSetPropertiesClass)
            assert vsp is not None and vsp.latest == urns[3], vsp
            props = graph_client.get_aspect(urns[3], VersionPropertiesClass)
            assert props is not None and props.isLatest is True, props

        _new_version_latest()
    finally:
        for urn in [*urns, version_set]:
            try:
                graph_client.hard_delete_entity(urn)
            except Exception:
                pass
