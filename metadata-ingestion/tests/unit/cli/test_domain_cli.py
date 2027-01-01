import json
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional
from unittest.mock import MagicMock, call, patch

import pytest
from click.testing import CliRunner, Result

from datahub.cli.specific.domain_cli import domain
from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.serialization_helper import pre_json_transform
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    AuditStampClass,
    ChangeTypeClass,
    DomainPropertiesClass,
    OwnershipTypeClass,
)


@pytest.fixture
def graph() -> Iterator[MagicMock]:
    # spec makes Domain.emit treat the mock as a DataHubGraph.
    graph = MagicMock(spec=DataHubGraph)
    graph.exists.return_value = True
    graph.get_aspect.return_value = None
    graph.get_urns_by_filter.return_value = []

    # The versioned read serves whatever a test stubs on get_aspect.
    def get_entity_raw(urn: str, aspects: List[str]) -> Dict[str, Any]:
        properties = graph.get_aspect(urn, DomainPropertiesClass)
        if properties is None:
            return {"aspects": {}}
        return {
            "aspects": {
                "domainProperties": {
                    "value": pre_json_transform(properties.to_obj()),
                    "version": 3,
                }
            }
        }

    graph.get_entity_raw.side_effect = get_entity_raw
    graph.get_aspect_with_version.side_effect = lambda urn, aspect_type: (
        DataHubGraph.get_aspect_with_version(graph, urn, aspect_type)
    )
    with (
        patch("datahub.cli.specific.domain_cli.get_default_graph") as get_default_graph,
        patch("datahub.upgrade.upgrade.check_upgrade_post"),
    ):
        get_default_graph.return_value.__enter__.return_value = graph
        yield graph


def _invoke(args: List[str]) -> Result:
    return CliRunner().invoke(domain, args)


def _emitted(graph: MagicMock) -> list:
    return [c.args[0] for c in graph.emit.call_args_list]


def _patch_ops(graph: MagicMock, aspect_name: str) -> List[dict]:
    ops: List[dict] = []
    for mcp in _emitted(graph):
        if mcp.aspectName == aspect_name and mcp.changeType == ChangeTypeClass.PATCH:
            payload = json.loads(mcp.aspect.value)
            # Array aspects such as ownership use the GenericJsonPatch envelope.
            ops.extend(payload["patch"] if isinstance(payload, dict) else payload)
    return ops


def _written_properties(graph: MagicMock) -> List[DomainPropertiesClass]:
    # Full aspect writes only: patches of domainProperties need a newer server.
    assert not _patch_ops(graph, "domainProperties")
    return [
        mcp.aspect
        for mcp in _emitted(graph)
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and isinstance(mcp.aspect, DomainPropertiesClass)
    ]


def _hierarchy(
    parents: Dict[str, str],
) -> Callable[..., Optional[DomainPropertiesClass]]:
    def get_aspect(urn: str, aspect_type: type) -> Optional[DomainPropertiesClass]:
        return DomainPropertiesClass(name=urn, parentDomain=parents.get(urn))

    return get_aspect


@pytest.fixture
def write_yaml(tmp_path: Path) -> Callable[[str], str]:
    def write(text: str) -> str:
        yaml_file = tmp_path / "domain.yaml"
        yaml_file.write_text(text)
        return str(yaml_file)

    return write


def test_upsert_exits_non_zero_when_emit_fails(
    graph: MagicMock, write_yaml: Callable[[str], str]
) -> None:
    graph.emit.side_effect = RuntimeError("GMS rejected the write")

    result = _invoke(["upsert", "-f", write_yaml("id: marketing\ndescription: d\n")])

    assert result.exit_code != 0
    assert "GMS rejected the write" in result.output


def test_upsert_creates_missing_domain_with_full_aspect(
    graph: MagicMock, write_yaml: Callable[[str], str]
) -> None:
    graph.exists.return_value = False

    result = _invoke(
        ["upsert", "-f", write_yaml("id: marketing\ndisplay_name: Marketing\n")]
    )

    assert result.exit_code == 0, result.output
    assert [
        mcp.aspect.name
        for mcp in _emitted(graph)
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and isinstance(mcp.aspect, DomainPropertiesClass)
    ] == ["Marketing"]


def test_upsert_merges_into_an_existing_domain(
    graph: MagicMock, write_yaml: Callable[[str], str]
) -> None:
    created = AuditStampClass(time=1, actor="urn:li:corpuser:admin")
    graph.get_aspect.return_value = DomainPropertiesClass(
        name="Marketing",
        description="Old",
        parentDomain="urn:li:domain:root",
        created=created,
        customProperties={"team": "growth"},
    )

    result = _invoke(["upsert", "-f", write_yaml("id: marketing\ndescription: New\n")])

    assert result.exit_code == 0, result.output
    assert _written_properties(graph) == [
        DomainPropertiesClass(
            name="Marketing",
            description="New",
            parentDomain="urn:li:domain:root",
            created=created,
            customProperties={"team": "growth"},
        )
    ]


@pytest.mark.parametrize(
    "yaml_text, expected_name",
    [
        ("id: marketing\ndisplay_name: Marketing\n", "Marketing"),
        ("id: marketing\n", "Old"),
    ],
)
def test_update_keeps_name_created_and_custom_properties(
    graph: MagicMock,
    write_yaml: Callable[[str], str],
    yaml_text: str,
    expected_name: str,
) -> None:
    created = AuditStampClass(time=1, actor="urn:li:corpuser:admin")
    graph.get_aspect.return_value = DomainPropertiesClass(
        name="Old", created=created, customProperties={"team": "growth"}
    )

    result = _invoke(["update", "-f", write_yaml(yaml_text)])

    assert result.exit_code == 0, result.output
    properties = _emitted(graph)[0].aspect
    assert properties.name == expected_name
    assert properties.created == created
    assert properties.customProperties == {"team": "growth"}


@pytest.mark.parametrize(
    "yaml_text", ["id: marketing\ndisplay_name: Growth\n", "id: marketing\n"]
)
def test_update_rejects_a_top_level_name_already_in_use(
    graph: MagicMock, write_yaml: Callable[[str], str], yaml_text: str
) -> None:
    # Without a display_name, update keeps the existing name "Growth".
    graph.get_aspect.return_value = DomainPropertiesClass(name="Growth")
    graph.get_urns_by_filter.return_value = ["urn:li:domain:growth"]

    result = _invoke(["update", "-f", write_yaml(yaml_text)])

    assert result.exit_code != 0
    assert "already exists at the top level" in result.output
    graph.emit.assert_not_called()


def test_upsert_rejects_parent_cycle(
    graph: MagicMock, write_yaml: Callable[[str], str]
) -> None:
    graph.get_aspect.side_effect = _hierarchy(
        {"urn:li:domain:child": "urn:li:domain:marketing"}
    )

    result = _invoke(
        [
            "upsert",
            "-f",
            write_yaml("id: marketing\nparent_domain: urn:li:domain:child\n"),
        ]
    )

    assert result.exit_code != 0
    assert "descendants" in result.output
    graph.emit.assert_not_called()


def test_get_exits_non_zero_for_missing_domain(graph: MagicMock) -> None:
    graph.exists.return_value = False

    result = _invoke(["get", "--urn", "marketing"])

    assert result.exit_code != 0
    assert "does not exist" in result.output


def test_get_prints_domain_and_writes_yaml(graph: MagicMock, tmp_path: Path) -> None:
    def get_aspect(urn: str, aspect_type: type) -> Optional[DomainPropertiesClass]:
        if aspect_type is DomainPropertiesClass:
            return DomainPropertiesClass(
                name="Marketing", description="Owns brand assets."
            )
        return None

    graph.get_aspect.side_effect = get_aspect
    out_file = tmp_path / "out.yaml"

    result = _invoke(["get", "--urn", "marketing", "--to-file", str(out_file)])

    assert result.exit_code == 0, result.output
    assert '"display_name": "Marketing"' in result.output
    assert '"description": "Owns brand assets."' in result.output
    written = out_file.read_text()
    assert "display_name: Marketing" in written
    assert "description: Owns brand assets." in written


def test_delete_hard_deletes_then_removes_references(graph: MagicMock) -> None:
    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code == 0, result.output
    assert graph.method_calls[-2:] == [
        call.delete_entity("urn:li:domain:marketing", hard=True),
        call.delete_references_to_urn("urn:li:domain:marketing"),
    ]


def test_delete_refuses_a_domain_with_child_domains(graph: MagicMock) -> None:
    # Removing references would strip parentDomain from the children.
    graph.get_urns_by_filter.return_value = ["urn:li:domain:campaigns"]

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code != 0
    assert "urn:li:domain:campaigns" in result.output
    graph.delete_entity.assert_not_called()
    graph.delete_references_to_urn.assert_not_called()


def test_delete_from_file_only_needs_the_id(
    graph: MagicMock, write_yaml: Callable[[str], str]
) -> None:
    # The parent no longer resolving must not block deleting the child.
    result = _invoke(
        ["delete", "-f", write_yaml("id: campaigns\nparent_domain: Gone\n")]
    )

    assert result.exit_code == 0, result.output
    graph.delete_entity.assert_called_once_with("urn:li:domain:campaigns", hard=True)


def test_delete_ignores_a_self_parent(graph: MagicMock) -> None:
    # A legacy domain whose parentDomain is itself is not blocked by itself.
    graph.get_urns_by_filter.return_value = ["urn:li:domain:marketing"]

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code == 0, result.output
    graph.delete_entity.assert_called_once_with("urn:li:domain:marketing", hard=True)


def test_delete_aborts_for_missing_domain(graph: MagicMock) -> None:
    graph.exists.return_value = False
    graph.delete_references_to_urn.return_value = (0, [])

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code != 0
    graph.delete_entity.assert_not_called()
    graph.delete_references_to_urn.assert_called_once_with(
        "urn:li:domain:marketing", dry_run=True
    )


def test_delete_retry_removes_references_left_by_a_failed_cleanup(
    graph: MagicMock,
) -> None:
    graph.exists.return_value = False
    graph.delete_references_to_urn.return_value = (2, [])

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code == 0, result.output
    graph.delete_entity.assert_not_called()
    assert graph.delete_references_to_urn.call_args_list == [
        call("urn:li:domain:marketing", dry_run=True),
        call("urn:li:domain:marketing"),
    ]


def test_delete_retry_refuses_while_child_domains_remain(graph: MagicMock) -> None:
    # The children's parentDomain is a reference too: stripping it would make
    # them top-level even though the parent is already gone.
    graph.exists.return_value = False
    graph.delete_references_to_urn.return_value = (2, [])
    graph.get_urns_by_filter.return_value = ["urn:li:domain:campaigns"]

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code != 0
    assert "urn:li:domain:campaigns" in result.output
    graph.delete_references_to_urn.assert_called_once_with(
        "urn:li:domain:marketing", dry_run=True
    )


# What _send_restli_request raises: a generic message, the response body in info.
_RESTLI_ERROR = OperationalError(
    "Unable to get metadata from DataHub",
    {"status": 500, "message": "server said no"},
)


def test_delete_fails_when_reference_cleanup_fails(graph: MagicMock) -> None:
    graph.delete_references_to_urn.side_effect = _RESTLI_ERROR

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code != 0
    assert isinstance(result.exception, SystemExit)
    # The server's reason from the response body, not only the generic text.
    assert "server said no" in result.output
    assert "'status'" not in result.output
    graph.delete_entity.assert_called_once_with("urn:li:domain:marketing", hard=True)


def test_delete_retry_fails_cleanly_when_the_reference_check_fails(
    graph: MagicMock,
) -> None:
    graph.exists.return_value = False
    graph.delete_references_to_urn.side_effect = _RESTLI_ERROR

    result = _invoke(["delete", "--urn", "marketing"])

    assert result.exit_code != 0
    assert isinstance(result.exception, SystemExit)
    assert "server said no" in result.output


def test_delete_requires_urn_or_file(graph: MagicMock) -> None:
    result = _invoke(["delete"])

    assert result.exit_code != 0
    graph.delete_entity.assert_not_called()


@pytest.mark.parametrize(
    "missing_urn", ["urn:li:domain:marketing", "urn:li:domain:root"]
)
def test_set_parent_aborts_when_domain_or_parent_is_missing(
    graph: MagicMock, missing_urn: str
) -> None:
    graph.exists.side_effect = lambda urn: urn != missing_urn

    result = _invoke(["set_parent", "--urn", "marketing", "--parent", "root"])

    assert result.exit_code != 0
    graph.emit.assert_not_called()


def test_set_parent_rejects_moving_under_a_descendant(graph: MagicMock) -> None:
    # root <- child <- grandchild
    graph.get_aspect.side_effect = _hierarchy(
        {
            "urn:li:domain:child": "urn:li:domain:root",
            "urn:li:domain:grandchild": "urn:li:domain:child",
        }
    )

    result = _invoke(["set_parent", "--urn", "root", "--parent", "grandchild"])

    assert result.exit_code != 0
    assert "descendants" in result.output
    graph.emit.assert_not_called()


def test_set_parent_moves_under_an_unrelated_domain(graph: MagicMock) -> None:
    graph.get_aspect.side_effect = _hierarchy(
        {"urn:li:domain:sales": "urn:li:domain:root"}
    )

    result = _invoke(["set_parent", "--urn", "marketing", "--parent", "sales"])

    assert result.exit_code == 0, result.output
    assert [p.parentDomain for p in _written_properties(graph)] == [
        "urn:li:domain:sales"
    ]


def test_set_parent_rejects_a_name_already_used_under_the_new_parent(
    graph: MagicMock,
) -> None:
    def get_aspect(urn: str, aspect_type: type) -> DomainPropertiesClass:
        if urn == "urn:li:domain:emea-marketing":
            return DomainPropertiesClass(
                name="Marketing", parentDomain="urn:li:domain:sales"
            )
        return DomainPropertiesClass(name="Marketing" if "marketing" in urn else urn)

    graph.get_aspect.side_effect = get_aspect
    graph.get_urns_by_filter.return_value = [
        "urn:li:domain:marketing",
        "urn:li:domain:emea-marketing",
    ]

    result = _invoke(["set_parent", "--urn", "marketing", "--parent", "sales"])

    assert result.exit_code != 0
    assert "already exists under urn:li:domain:sales" in result.output
    graph.emit.assert_not_called()


def test_set_parent_without_parent_makes_domain_top_level(graph: MagicMock) -> None:
    graph.get_aspect.return_value = DomainPropertiesClass(
        name="Marketing", parentDomain="urn:li:domain:root"
    )

    result = _invoke(["set_parent", "--urn", "marketing"])

    assert result.exit_code == 0, result.output
    assert _written_properties(graph) == [
        DomainPropertiesClass(name="Marketing", parentDomain=None)
    ]


def test_clearing_absent_parent_emits_nothing(graph: MagicMock) -> None:
    graph.get_aspect.return_value = DomainPropertiesClass(name="Marketing")

    result = _invoke(["set_parent", "--urn", "marketing"])

    assert result.exit_code == 0, result.output
    graph.emit.assert_not_called()


def test_set_description_is_conditional_on_the_version_read(graph: MagicMock) -> None:
    graph.get_aspect.return_value = DomainPropertiesClass(name="Marketing")

    result = _invoke(["set_description", "--urn", "marketing", "--description", "d"])

    assert result.exit_code == 0, result.output
    [mcp] = _emitted(graph)
    assert mcp.headers == {"If-Version-Match": "3"}


def test_set_parent_fails_when_the_domain_changed_since_it_was_read(
    graph: MagicMock,
) -> None:
    graph.get_aspect.return_value = DomainPropertiesClass(
        name="Marketing", parentDomain="urn:li:domain:root"
    )
    graph.emit.side_effect = OperationalError(
        "Expected version 3, actual version 4", {"status": 412}
    )

    result = _invoke(["set_parent", "--urn", "marketing"])

    assert result.exit_code != 0
    assert "changed since it was read" in result.output


def test_upsert_checks_the_name_under_the_requested_parent_not_the_stored_one(
    graph: MagicMock, write_yaml: Callable[[str], str]
) -> None:
    # from_yaml validates the URN parent, so emit must still check the name under it.
    def get_aspect(urn: str, aspect_type: type) -> DomainPropertiesClass:
        if urn == "urn:li:domain:marketing":
            return DomainPropertiesClass(
                name="Marketing", parentDomain="urn:li:domain:root"
            )
        if urn == "urn:li:domain:emea-marketing":
            return DomainPropertiesClass(
                name="Marketing", parentDomain="urn:li:domain:sales"
            )
        return DomainPropertiesClass(name=urn)

    graph.get_aspect.side_effect = get_aspect
    graph.get_urns_by_filter.return_value = [
        "urn:li:domain:marketing",
        "urn:li:domain:emea-marketing",
    ]

    result = _invoke(
        [
            "upsert",
            "-f",
            write_yaml("id: marketing\nparent_domain: urn:li:domain:sales\n"),
        ]
    )

    assert result.exit_code != 0
    assert "already exists under urn:li:domain:sales" in result.output
    graph.emit.assert_not_called()


def test_set_description_reports_a_rejected_write_without_the_retry_hint(
    graph: MagicMock,
) -> None:
    graph.get_aspect.return_value = DomainPropertiesClass(name="Marketing")
    graph.emit.side_effect = OperationalError(
        "Unauthorized to perform this action", {"status": 403}
    )

    result = _invoke(["set_description", "--urn", "marketing", "--description", "d"])

    assert result.exit_code != 0
    assert "Unauthorized" in result.output
    assert "changed since it was read" not in result.output
    assert "status" not in result.output


def test_set_description_from_markdown_file(graph: MagicMock, tmp_path: Path) -> None:
    graph.get_aspect.return_value = DomainPropertiesClass(
        name="Marketing", customProperties={"team": "growth"}
    )
    md_file = tmp_path / "description.md"
    md_file.write_text("# Marketing\nOwns brand assets.")

    result = _invoke(
        ["set_description", "--urn", "marketing", "--md-file", str(md_file)]
    )

    assert result.exit_code == 0, result.output
    assert _written_properties(graph) == [
        DomainPropertiesClass(
            name="Marketing",
            description="# Marketing\nOwns brand assets.",
            customProperties={"team": "growth"},
        )
    ]


def test_add_and_remove_owner(graph: MagicMock) -> None:
    result = _invoke(
        [
            "add_owner",
            "--urn",
            "marketing",
            "--owner",
            "jdoe",
            "--owner-type",
            OwnershipTypeClass.BUSINESS_OWNER,
        ]
    )
    assert result.exit_code == 0, result.output
    [added] = _patch_ops(graph, "ownership")
    assert added["op"] == "add"
    assert added["value"]["owner"] == "urn:li:corpuser:jdoe"
    assert added["value"]["type"] == OwnershipTypeClass.BUSINESS_OWNER

    graph.emit.reset_mock()
    result = _invoke(["remove_owner", "--urn", "marketing", "urn:li:corpuser:jdoe"])
    assert result.exit_code == 0, result.output
    assert [(op["op"], op["path"]) for op in _patch_ops(graph, "ownership")] == [
        ("remove", "/owners/urn:li:corpuser:jdoe")
    ]
