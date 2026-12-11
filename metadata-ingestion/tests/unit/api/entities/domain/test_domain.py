import json
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest

from datahub.api.entities.dataproduct.dataproduct import Ownership
from datahub.api.entities.domain.domain import Domain, find_domain_urns
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (
    AuditStampClass,
    ChangeTypeClass,
    DomainPropertiesClass,
    InstitutionalMemoryClass,
    InstitutionalMemoryMetadataClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
)
from datahub.specific.domain import DomainPatchBuilder
from tests.test_helpers.graph_helpers import MockDataHubGraphWithSearch


@pytest.fixture
def base_mock_graph() -> MockDataHubGraphWithSearch:
    return MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:12345": {
                "domainProperties": DomainPropertiesClass(
                    name="Marketing", description="Marketing Domain"
                )
            }
        }
    )


@pytest.fixture
def hierarchy_graph() -> MockDataHubGraphWithSearch:
    # root <- child <- grandchild
    return MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:root": {
                "domainProperties": DomainPropertiesClass(name="Root")
            },
            "urn:li:domain:child": {
                "domainProperties": DomainPropertiesClass(
                    name="Child", parentDomain="urn:li:domain:root"
                )
            },
            "urn:li:domain:grandchild": {
                "domainProperties": DomainPropertiesClass(
                    name="Grandchild", parentDomain="urn:li:domain:child"
                )
            },
        }
    )


@pytest.fixture
def test_resources_dir(pytestconfig: pytest.Config) -> Path:
    return pytestconfig.rootpath / "tests/unit/api/entities/domain"


def _write_yaml(tmp_path: Path, text: str) -> Path:
    yaml_file = tmp_path / "domain.yaml"
    yaml_file.write_text(text)
    return yaml_file


def _aspects(mcps: List[Any]) -> Dict[str, Any]:
    return {
        mcp.aspectName: mcp.aspect
        for mcp in mcps
        if isinstance(mcp, MetadataChangeProposalWrapper) and mcp.aspectName
    }


def _patch_ops(mcps: List[Any], aspect_name: str = "domainProperties") -> List[dict]:
    ops: List[dict] = []
    for mcp in mcps:
        if mcp.aspectName == aspect_name and mcp.changeType == ChangeTypeClass.PATCH:
            ops.extend(json.loads(mcp.aspect.value))
    return ops


def test_snapshot_emits_properties_owners_and_links(test_resources_dir: Path) -> None:
    domain = Domain.from_yaml(test_resources_dir / "domain.yaml")

    emitted = _aspects(list(domain.generate_mcp(upsert=False)))

    # GMS rejects aspects the domain entity doesn't declare in entity-registry.yml.
    assert set(emitted) == {"domainProperties", "ownership", "institutionalMemory"}
    properties = emitted["domainProperties"]
    assert properties.name == "Marketing"
    assert properties.description and "brand" in properties.description
    assert properties.parentDomain is None
    assert {o.owner: o.type for o in emitted["ownership"].owners} == {
        "urn:li:corpuser:jdoe": OwnershipTypeClass.BUSINESS_OWNER,
        "urn:li:corpuser:asmith": OwnershipTypeClass.TECHNICAL_OWNER,
    }
    assert [
        (e.url, e.description) for e in emitted["institutionalMemory"].elements
    ] == [("https://wiki.example.com/marketing", "Marketing runbook")]


def test_snapshot_name_falls_back_to_id() -> None:
    # name is required in the PDL, so a domain created without display_name
    # still needs one.
    emitted = _aspects(list(Domain(id="marketing").generate_mcp(upsert=False)))
    assert emitted["domainProperties"].name == "marketing"


def test_full_replace_to_a_graph_keeps_created_and_custom_properties() -> None:
    created = AuditStampClass(time=1, actor="urn:li:corpuser:admin")
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:marketing": {
                "domainProperties": DomainPropertiesClass(
                    name="Marketing",
                    description="Old",
                    created=created,
                    customProperties={"team": "growth"},
                )
            }
        }
    )
    # A round trip through from_datahub must not wipe what the model can't hold.
    domain = Domain.from_datahub(graph, "urn:li:domain:marketing")
    domain.description = "New"

    domain.emit(graph, upsert=False)

    properties = _aspects(graph.emitted)["domainProperties"]
    assert properties.name == "Marketing"
    assert properties.description == "New"
    assert properties.created == created
    assert properties.customProperties == {"team": "growth"}


def test_upsert_of_a_missing_domain_writes_the_full_aspect() -> None:
    # A patch alone would create domainProperties without the required name.
    graph = MockDataHubGraphWithSearch(entity_graph={})

    Domain(id="marketing", description="Brand").emit(graph, upsert=True)

    assert all(isinstance(mcp, MetadataChangeProposalWrapper) for mcp in graph.emitted)
    properties = _aspects(graph.emitted)["domainProperties"]
    assert (properties.name, properties.description) == ("marketing", "Brand")


def test_upsert_patches_name_description_and_parent() -> None:
    domain = Domain(
        id="campaigns",
        display_name="Campaigns",
        description="Campaign assets",
        parent_domain="urn:li:domain:12345",
    )

    ops = _patch_ops(list(domain.generate_mcp(upsert=True)))

    assert {"op": "add", "path": "/name", "value": "Campaigns"} in ops
    assert {"op": "add", "path": "/description", "value": "Campaign assets"} in ops
    assert {
        "op": "add",
        "path": "/parentDomain",
        "value": "urn:li:domain:12345",
    } in ops


def test_upsert_of_a_stored_domain_writes_the_merged_aspect() -> None:
    # A full write, not a patch, so servers without the patch template accept it.
    created = AuditStampClass(time=1, actor="urn:li:corpuser:admin")
    existing = DomainPropertiesClass(
        name="Marketing",
        description="Old",
        parentDomain="urn:li:domain:root",
        created=created,
        customProperties={"team": "growth"},
    )
    domain = Domain(id="urn:li:domain:marketing", description="New description")

    mcps = list(domain.generate_mcp(upsert=True, existing=existing))

    assert not _patch_ops(mcps)
    assert _aspects(mcps)["domainProperties"] == DomainPropertiesClass(
        name="Marketing",
        description="New description",
        parentDomain="urn:li:domain:root",
        created=created,
        customProperties={"team": "growth"},
    )


def test_upsert_patch_without_display_name_is_rejected() -> None:
    # Without the stored aspect, a patch could create a domain with no name.
    with pytest.raises(ValueError, match="display_name"):
        list(Domain(id="marketing", description="d").generate_mcp(upsert=True))


def test_resolves_parent_by_name(
    test_resources_dir: Path, base_mock_graph: MockDataHubGraphWithSearch
) -> None:
    domain = Domain.from_yaml(test_resources_dir / "domain_child.yaml", base_mock_graph)

    emitted = _aspects(list(domain.generate_mcp(upsert=False)))
    assert emitted["domainProperties"].parentDomain == "urn:li:domain:12345"


def test_parent_id_wins_over_another_domains_display_name(tmp_path: Path) -> None:
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:sales": {
                "domainProperties": DomainPropertiesClass(name="Sales")
            },
            "urn:li:domain:other": {
                "domainProperties": DomainPropertiesClass(name="sales")
            },
        }
    )
    yaml_file = _write_yaml(tmp_path, "id: child\nparent_domain: sales\n")

    assert (
        Domain.from_yaml(yaml_file, graph).resolved_parent_domain_urn
        == "urn:li:domain:sales"
    )


def test_resolves_parent_name_with_four_hyphens(tmp_path: Path) -> None:
    # DomainRegistry passes these through unresolved, which would write a bare
    # name into the URN-typed parentDomain.
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:abc": {
                "domainProperties": DomainPropertiesClass(name="eu-west-1-sales-ops")
            }
        }
    )
    yaml_file = _write_yaml(tmp_path, "id: child\nparent_domain: eu-west-1-sales-ops\n")

    assert (
        Domain.from_yaml(yaml_file, graph).resolved_parent_domain_urn
        == "urn:li:domain:abc"
    )


@pytest.mark.parametrize(
    "parent_domain, error",
    [
        ("Missing", "not found"),
        ("Analytics", "several domains"),
        ("urn:li:domain:missing", "does not exist"),
    ],
)
def test_from_yaml_rejects_unusable_parent(
    tmp_path: Path, parent_domain: str, error: str
) -> None:
    # Names only need to be unique among siblings.
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:a1": {
                "domainProperties": DomainPropertiesClass(name="Analytics")
            },
            "urn:li:domain:a2": {
                "domainProperties": DomainPropertiesClass(name="Analytics")
            },
        }
    )
    yaml_file = _write_yaml(tmp_path, f"id: child\nparent_domain: {parent_domain}\n")

    with pytest.raises(ValueError, match=error):
        Domain.from_yaml(yaml_file, graph).emit(graph, upsert=True)
    assert graph.emitted == []


@pytest.mark.parametrize(
    "parent_domain", ["urn:li:domain:grandchild", "Grandchild", "urn:li:domain:root"]
)
def test_emit_rejects_nesting_under_a_descendant(
    tmp_path: Path, hierarchy_graph: MockDataHubGraphWithSearch, parent_domain: str
) -> None:
    yaml_file = _write_yaml(tmp_path, f"id: root\nparent_domain: {parent_domain}\n")

    with pytest.raises(ValueError, match="descendants"):
        Domain.from_yaml(yaml_file, hierarchy_graph).emit(hierarchy_graph, upsert=True)
    assert hierarchy_graph.emitted == []


def test_cycle_check_stops_on_a_cycle_already_in_the_hierarchy(tmp_path: Path) -> None:
    # a <-> b is already stored; nesting c under a must not loop forever.
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:a": {
                "domainProperties": DomainPropertiesClass(
                    name="A", parentDomain="urn:li:domain:b"
                )
            },
            "urn:li:domain:b": {
                "domainProperties": DomainPropertiesClass(
                    name="B", parentDomain="urn:li:domain:a"
                )
            },
        }
    )
    yaml_file = _write_yaml(tmp_path, "id: c\nparent_domain: urn:li:domain:a\n")

    Domain.from_yaml(yaml_file, graph).emit(graph, upsert=True)

    assert _aspects(graph.emitted)["domainProperties"].parentDomain == (
        "urn:li:domain:a"
    )


def test_find_child_domains_uses_the_gms_parent_criteria(
    hierarchy_graph: MockDataHubGraphWithSearch,
) -> None:
    with patch.object(
        hierarchy_graph,
        "get_urns_by_filter",
        wraps=hierarchy_graph.get_urns_by_filter,
    ) as get_urns_by_filter:
        children = find_domain_urns(
            hierarchy_graph, parent_domain_urn="urn:li:domain:root"
        )

    assert children == ["urn:li:domain:child"]
    # parentDomain is an analyzed URN field; an exact match on it can miss
    # children, so mirror GMS DomainUtils.buildParentDomainCriteria.
    assert get_urns_by_filter.call_args.kwargs["extraFilters"] == [
        {"field": "hasParentDomain", "condition": "EQUAL", "values": ["true"]},
        {
            "field": "parentDomain.keyword",
            "condition": "EQUAL",
            "values": ["urn:li:domain:root"],
        },
    ]


def test_emit_to_a_graph_checks_the_parent(
    hierarchy_graph: MockDataHubGraphWithSearch,
) -> None:
    domain = Domain(id="root", parent_domain="urn:li:domain:grandchild")

    with pytest.raises(ValueError, match="descendants"):
        domain.emit(hierarchy_graph, upsert=True)
    assert hierarchy_graph.emitted == []


def test_parent_name_ignores_near_matches_from_search(tmp_path: Path) -> None:
    # EQUAL on the analyzed name field can also return "Sales Ops" for "Sales".
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:sales": {
                "domainProperties": DomainPropertiesClass(name="Sales")
            },
            "urn:li:domain:sales-ops": {
                "domainProperties": DomainPropertiesClass(name="Sales Ops")
            },
        }
    )
    yaml_file = _write_yaml(tmp_path, "id: child\nparent_domain: Sales\n")

    with patch.object(
        graph,
        "get_urns_by_filter",
        return_value=["urn:li:domain:sales-ops", "urn:li:domain:sales"],
    ):
        domain = Domain.from_yaml(yaml_file, graph)

    assert domain.resolved_parent_domain_urn == "urn:li:domain:sales"


@pytest.mark.parametrize(
    "domain, upsert",
    [
        # Same name under the same parent.
        (
            Domain(id="new", display_name="Child", parent_domain="urn:li:domain:root"),
            True,
        ),
        # Top-level domains are siblings too.
        (Domain(id="new", display_name="Root"), False),
        # Without a display_name the name falls back to the id.
        (Domain(id="Root"), False),
        # A full replace without a parent moves the domain to the top level.
        (Domain(id="grandchild", display_name="Root"), False),
    ],
)
def test_emit_rejects_a_sibling_with_the_same_name(
    hierarchy_graph: MockDataHubGraphWithSearch, domain: Domain, upsert: bool
) -> None:
    with pytest.raises(ValueError, match="already exists"):
        domain.emit(hierarchy_graph, upsert=upsert)
    assert hierarchy_graph.emitted == []


@pytest.mark.parametrize(
    "domain, upsert",
    [
        # Re-applying a domain's own name is not a conflict.
        (
            Domain(
                id="child", display_name="Child", parent_domain="urn:li:domain:root"
            ),
            True,
        ),
        # The same name under a different parent is allowed.
        (Domain(id="new", display_name="Child"), False),
        # An upsert without a parent keeps the existing one.
        (Domain(id="grandchild", display_name="Root"), True),
    ],
)
def test_emit_allows_a_name_unique_under_its_parent(
    hierarchy_graph: MockDataHubGraphWithSearch, domain: Domain, upsert: bool
) -> None:
    domain.emit(hierarchy_graph, upsert=upsert)
    assert hierarchy_graph.emitted


def test_generate_mcp_rejects_self_parent_without_graph() -> None:
    domain = Domain(id="marketing", parent_domain="urn:li:domain:marketing")
    with pytest.raises(ValueError, match="own parent"):
        list(domain.generate_mcp(upsert=False))


def test_parent_by_name_requires_graph(test_resources_dir: Path) -> None:
    with pytest.raises(ValueError, match="no DataHubGraph"):
        Domain.from_yaml(test_resources_dir / "domain_child.yaml")


def test_generate_mcp_rejects_unresolved_parent_name() -> None:
    # Emitting parentDomain=None instead would silently make it top-level.
    domain = Domain(id="x", display_name="X", parent_domain="Marketing")
    with pytest.raises(ValueError, match="not resolved"):
        list(domain.generate_mcp(upsert=False))


def test_round_trip_through_datahub_and_yaml(
    test_resources_dir: Path, tmp_path: Path
) -> None:
    graph = MockDataHubGraphWithSearch()
    for mcp in Domain.from_yaml(test_resources_dir / "domain.yaml").generate_mcp(
        upsert=False
    ):
        assert mcp.entityUrn and mcp.aspectName
        graph.entity_graph.setdefault(mcp.entityUrn, {})[mcp.aspectName] = mcp.aspect

    reloaded = Domain.from_datahub(graph, id="urn:li:domain:marketing")
    assert reloaded.display_name == "Marketing"
    assert reloaded.owners == [
        Ownership(id="urn:li:corpuser:jdoe", type=OwnershipTypeClass.BUSINESS_OWNER),
        "urn:li:corpuser:asmith",
    ]
    assert reloaded.institutional_memory is not None

    # `domain get --to-file` followed by `domain upsert -f` targets the same URN.
    reloaded.to_yaml(tmp_path / "out.yaml")
    mcps = list(Domain.from_yaml(tmp_path / "out.yaml").generate_mcp(upsert=False))
    assert {mcp.entityUrn for mcp in mcps} == {"urn:li:domain:marketing"}
    assert _aspects(mcps)["domainProperties"].name == "Marketing"


def test_from_datahub_translates_custom_ownership_type() -> None:
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:abc": {
                "domainProperties": DomainPropertiesClass(name="ABC"),
                "ownership": OwnershipClass(
                    owners=[
                        OwnerClass(
                            owner="urn:li:corpuser:steward",
                            type=OwnershipTypeClass.CUSTOM,
                            typeUrn="urn:li:ownershipType:dataSteward",
                        )
                    ]
                ),
            }
        }
    )
    domain = Domain.from_datahub(graph, id="urn:li:domain:abc")
    assert domain.owners == [
        Ownership(id="urn:li:corpuser:steward", type="urn:li:ownershipType:dataSteward")
    ]


def test_from_datahub_keeps_custom_ownership_without_type_urn() -> None:
    graph = MockDataHubGraphWithSearch(
        entity_graph={
            "urn:li:domain:abc": {
                "domainProperties": DomainPropertiesClass(name="ABC"),
                "ownership": OwnershipClass(
                    owners=[
                        OwnerClass(
                            owner="urn:li:corpuser:steward",
                            type=OwnershipTypeClass.CUSTOM,
                        )
                    ]
                ),
            }
        }
    )
    domain = Domain.from_datahub(graph, id="urn:li:domain:abc")
    owners = _aspects(list(domain.generate_mcp(upsert=False)))["ownership"].owners
    assert [(o.type, o.typeUrn) for o in owners] == [(OwnershipTypeClass.CUSTOM, None)]


@pytest.mark.parametrize(
    "domain_fields, existing",
    [
        ({"display_name": "X"}, None),
        ({}, DomainPropertiesClass(name="X")),
    ],
    ids=["patch", "merged-write"],
)
@pytest.mark.parametrize("upsert", [True, False])
def test_empty_owners_and_links_clear_them(
    domain_fields: Dict[str, str],
    existing: Optional[DomainPropertiesClass],
    upsert: bool,
) -> None:
    emitted = _aspects(
        list(
            Domain.model_validate(
                {
                    "id": "x",
                    "owners": [],
                    "institutional_memory": {"elements": []},
                    **domain_fields,
                }
            ).generate_mcp(upsert=upsert, existing=existing)
        )
    )
    assert emitted["ownership"].owners == []
    assert emitted["institutionalMemory"].elements == []

    omitted = _aspects(
        list(
            Domain.model_validate({"id": "x", **domain_fields}).generate_mcp(
                upsert=upsert, existing=existing
            )
        )
    )
    assert "ownership" not in omitted
    assert "institutionalMemory" not in omitted


def test_emit_to_a_graph_writes_properties_conditionally(
    base_mock_graph: MockDataHubGraphWithSearch,
) -> None:
    Domain(id="12345", description="Changed").emit(base_mock_graph, upsert=True)
    Domain(id="new", display_name="New").emit(base_mock_graph, upsert=True)

    headers = [
        mcp.headers
        for mcp in base_mock_graph.emitted
        if isinstance(mcp, MetadataChangeProposalWrapper)
        and mcp.aspectName == "domainProperties"
    ]
    # The stored version for an existing domain; "-1" asserts a new one is absent.
    assert headers == [{"If-Version-Match": "1"}, {"If-Version-Match": "-1"}]


def test_parent_checked_by_from_yaml_is_not_walked_again_on_emit(
    tmp_path: Path, hierarchy_graph: MockDataHubGraphWithSearch
) -> None:
    yaml_file = _write_yaml(tmp_path, "id: other\nparent_domain: urn:li:domain:child\n")

    with patch("datahub.api.entities.domain.domain.validate_parent_domain") as validate:
        Domain.from_yaml(yaml_file, hierarchy_graph).emit(hierarchy_graph, upsert=True)

    assert validate.call_count == 1


def test_links_already_stored_keep_their_create_stamp() -> None:
    stored = AuditStampClass(time=1, actor="urn:li:corpuser:admin")
    domain = Domain.model_validate(
        {
            "id": "x",
            "institutional_memory": {
                "elements": [
                    {"url": "https://wiki/a", "description": "A"},
                    {"url": "https://wiki/b", "description": "B"},
                ]
            },
        }
    )

    links = _aspects(
        list(
            domain.generate_mcp(
                upsert=False,
                existing_links=InstitutionalMemoryClass(
                    elements=[
                        InstitutionalMemoryMetadataClass(
                            url="https://wiki/a", description="old", createStamp=stored
                        )
                    ]
                ),
            )
        )
    )["institutionalMemory"].elements

    assert links[0].createStamp == stored
    assert links[1].createStamp != stored


def test_from_datahub_raises_when_no_properties() -> None:
    graph = MockDataHubGraphWithSearch(entity_graph={"urn:li:domain:ghost": {}})
    with pytest.raises(ValueError, match="domainProperties"):
        Domain.from_datahub(graph, id="urn:li:domain:ghost")


def test_patch_builder_parent_domain_ops() -> None:
    set_ops = _patch_ops(
        DomainPatchBuilder("urn:li:domain:x")
        .set_parent_domain("urn:li:domain:parent")
        .build()
    )
    assert set_ops == [
        {"op": "add", "path": "/parentDomain", "value": "urn:li:domain:parent"}
    ]

    remove_ops = _patch_ops(
        DomainPatchBuilder("urn:li:domain:x").remove_parent_domain().build()
    )
    assert [(op["op"], op["path"]) for op in remove_ops] == [
        ("remove", "/parentDomain")
    ]

    with pytest.raises(ValueError, match="remove_parent_domain"):
        DomainPatchBuilder("urn:li:domain:x").set_parent_domain("")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"id": ""},
        {"id": "urn:li:not-a-real-thing"},
        {"id": "urn:li:corpuser:jdoe"},
        {"id": "x", "parent_domain": "urn:li:glossaryTerm:Revenue"},
        {"id": "x", "parent_domain": "urn:li:domain"},
        {"id": "x", "owners": [{"id": "jdoe", "type": "urn:li:"}]},
        {"id": "x", "owners": [{"id": "jdoe", "type": "not-a-real-type"}]},
    ],
)
def test_rejects_invalid_ids_parents_and_owner_types(kwargs: Dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        Domain.model_validate(kwargs)
