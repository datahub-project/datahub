import logging
from pathlib import Path
from typing import List

import pytest
from click.testing import Result

from datahub.api.entities.domain.domain import find_domain_urns
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import DomainPropertiesClass
from datahub.specific.domain import DomainPatchBuilder
from tests.e2e.utils import delete_urn, run_datahub_cmd, unique_suffix, with_test_retry
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = [pytest.mark.domain(Domain.CATALOG), pytest.mark.p0]


def _domain_cmd(auth_session, args: List[str]) -> Result:
    result = run_datahub_cmd(
        ["domain", *args],
        env={
            "DATAHUB_GMS_URL": auth_session.gms_url(),
            "DATAHUB_GMS_TOKEN": auth_session.gms_token(),
        },
    )
    assert result.exit_code == 0, result.output
    return result


@with_test_retry()
def _upsert_once_searchable(auth_session, yaml_file: Path) -> None:
    # The parent is resolved by display name through search, so retry until it
    # is indexed. A failed resolution writes nothing.
    _domain_cmd(auth_session, ["upsert", "-f", str(yaml_file)])


@with_test_retry()
def _assert_children(
    graph_client: DataHubGraph, parent_urn: str, children: List[str]
) -> None:
    # delete reads the children from search; wait for the index to match.
    assert find_domain_urns(graph_client, parent_domain_urn=parent_urn) == children


@with_test_retry()
def _assert_properties(
    graph_client: DataHubGraph,
    urn: str,
    description: str,
    parent: object,
) -> None:
    properties = graph_client.get_aspect(urn, DomainPropertiesClass)
    assert properties is not None
    assert (properties.description, properties.parentDomain) == (description, parent)


def test_domain_hierarchy_from_yaml(
    auth_session, graph_client: DataHubGraph, tmp_path: Path
) -> None:
    suffix = unique_suffix()
    parent_urn = f"urn:li:domain:smoke-parent-{suffix}"
    child_urn = f"urn:li:domain:smoke-child-{suffix}"
    parent_file = tmp_path / "parent.yaml"
    parent_file.write_text(
        f"id: smoke-parent-{suffix}\ndisplay_name: Smoke Parent {suffix}\n"
    )
    child_file = tmp_path / "child.yaml"
    child_file.write_text(
        f"id: smoke-child-{suffix}\n"
        f"display_name: Smoke Child {suffix}\n"
        "description: created\n"
        # Resolved through search, by display name.
        f"parent_domain: Smoke Parent {suffix}\n"
    )
    try:
        _domain_cmd(auth_session, ["upsert", "-f", str(parent_file)])
        _upsert_once_searchable(auth_session, child_file)
        _assert_properties(graph_client, child_urn, "created", parent_urn)

        child_file.write_text(f"id: smoke-child-{suffix}\ndescription: upserted\n")
        _domain_cmd(auth_session, ["upsert", "-f", str(child_file)])
        _assert_properties(graph_client, child_urn, "upserted", parent_urn)

        # The domainProperties patch template this change adds to GMS.
        graph_client.emit_mcps(
            list(DomainPatchBuilder(child_urn).set_description("patched").build())
        )
        _assert_properties(graph_client, child_urn, "patched", parent_urn)

        _domain_cmd(auth_session, ["set_parent", "--urn", child_urn])
        _assert_properties(graph_client, child_urn, "patched", None)
        _domain_cmd(
            auth_session, ["set_parent", "--urn", child_urn, "--parent", parent_urn]
        )
        _assert_properties(graph_client, child_urn, "patched", parent_urn)

        _assert_children(graph_client, parent_urn, [child_urn])
        # A parent with a child is refused.
        refused = run_datahub_cmd(
            ["domain", "delete", "--urn", parent_urn],
            env={
                "DATAHUB_GMS_URL": auth_session.gms_url(),
                "DATAHUB_GMS_TOKEN": auth_session.gms_token(),
            },
        )
        assert refused.exit_code != 0
        assert "child domains" in refused.output

        _domain_cmd(auth_session, ["delete", "--urn", child_urn])
        _assert_children(graph_client, parent_urn, [])
        _domain_cmd(auth_session, ["delete", "--urn", parent_urn])
        assert not graph_client.exists(child_urn)
        assert not graph_client.exists(parent_urn)
    finally:
        for urn in (child_urn, parent_urn):
            try:
                delete_urn(graph_client, urn)
            except Exception:
                logger.warning("cleanup failed for %s", urn, exc_info=True)
