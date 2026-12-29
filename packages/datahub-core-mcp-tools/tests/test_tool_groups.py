import dataclasses
from typing import Iterable, Optional

import pytest
from fastmcp import Client, FastMCP

from datahub_core_mcp_tools.mcp_instructions import (
    CLIENT_INSTRUCTIONS_CAP_CHARS,
    INTRO,
    MEMORY_INSTRUCTION,
    InstructionSize,
    build_instructions,
)
from datahub_core_mcp_tools.mcp_server import register_tools
from datahub_core_mcp_tools.tool_groups import (
    TOOL_REF_TYPE_GROUP,
    TOOL_REF_TYPE_TOOL,
    ToolRef,
    default_group_ids,
    groups_for_tags,
    is_tool_selected,
    opt_in_group_ids,
    resolve_tool_refs,
)


@dataclasses.dataclass
class _Tool:
    name: str
    tags: Optional[Iterable[str]]


AVAILABLE = [
    _Tool("search", {"search"}),
    _Tool("get_lineage", {"search"}),
    _Tool("add_tags", {"mutation"}),
    _Tool("remove_tags", {"mutation"}),
    _Tool("get_me", {"user"}),
    _Tool("validate_recipe", {"ingestion"}),
]


def group(group_id: str, enabled: bool = True) -> ToolRef:
    return ToolRef(TOOL_REF_TYPE_GROUP, group_id, enabled)


def tool(name: str, enabled: bool = True) -> ToolRef:
    return ToolRef(TOOL_REF_TYPE_TOOL, name, enabled)


def test_groups_for_tags() -> None:
    assert groups_for_tags({"search"}) == ["read_metadata"]
    assert groups_for_tags({"read_only"}) == ["read_metadata"]
    assert groups_for_tags({"mutation"}) == ["write_metadata"]
    assert groups_for_tags({"ingestion"}) == ["ingestion"]
    assert groups_for_tags({"user"}) == []


@pytest.mark.parametrize(
    ("refs", "expected"),
    [
        (None, None),
        ([], None),
        ([group("read_metadata")], {"search", "get_lineage"}),
        ([group("read_metadata"), tool("get_lineage", False)], {"search"}),
        (
            [group("write_metadata"), tool("search")],
            {"add_tags", "remove_tags", "search"},
        ),
        ([group("read_metadata"), group("read_metadata", False)], set()),
        ([group("no_such_group")], set()),
    ],
)
def test_resolve_tool_refs(
    refs: Optional[list[ToolRef]], expected: Optional[set]
) -> None:
    resolved = resolve_tool_refs(refs, AVAILABLE)

    assert resolved == (None if expected is None else frozenset(expected))


METADATA = {"search", "get_lineage", "add_tags", "remove_tags", "get_me"}
EVERY_TOOL = {*METADATA, "validate_recipe"}

# A selection that names groups serves only those, on either deployment.
_GROUP_SELECTIONS = [
    ([group("read_metadata"), group("write_metadata")], METADATA),
    ([group("ingestion")], {"validate_recipe", "get_me"}),
    ([tool("validate_recipe")], {"validate_recipe", "get_me"}),
    ([group("ingestion"), tool("validate_recipe", False)], {"get_me"}),
]


@pytest.mark.parametrize(
    ("refs", "served"),
    [(None, EVERY_TOOL), ([], EVERY_TOOL), *_GROUP_SELECTIONS],
)
def test_core_serves_every_group_by_default(
    refs: Optional[list[ToolRef]], served: set[str]
) -> None:
    selected = {t.name for t in AVAILABLE if is_tool_selected(t, refs, is_oss=True)}

    assert selected == served


@pytest.mark.parametrize(
    ("refs", "served"),
    # "All tools" never includes an opt-in group.
    [(None, METADATA), ([], METADATA), *_GROUP_SELECTIONS],
)
def test_cloud_serves_opt_in_groups_only_when_selected(
    refs: Optional[list[ToolRef]], served: set[str]
) -> None:
    selected = {t.name for t in AVAILABLE if is_tool_selected(t, refs, is_oss=False)}

    assert selected == served


def test_only_cloud_has_opt_in_groups() -> None:
    assert opt_in_group_ids(is_oss=True) == []
    assert opt_in_group_ids(is_oss=False) == ["ingestion"]
    assert "ingestion" in default_group_ids(is_oss=True)
    assert "ingestion" not in default_group_ids(is_oss=False)


READ_TOOLS = {
    "search",
    "get_lineage",
    "get_dataset_queries",
    "get_dataset_usage_history",
    "get_aspect_history",
    "get_entities",
    "list_schema_fields",
    "get_lineage_paths_between",
    "search_documents",
    "grep_documents",
    "grep_entities",
    "list_lifecycle_stages",
    "get_glossary_term_versions",
    "compare_glossary_term_versions",
}
WRITE_TOOLS = {
    "create_tag",
    "add_tags",
    "remove_tags",
    "add_terms",
    "remove_terms",
    "create_glossary_term",
    "create_glossary_term_version",
    "add_related_terms",
    "create_domain",
    "set_domains",
    "remove_domains",
    "move_domain",
    "create_data_product",
    "add_assets_to_data_product",
    "remove_assets_from_data_product",
    "add_owners",
    "remove_owners",
    "update_description",
    "add_structured_properties",
    "remove_structured_properties",
    "set_lifecycle_stage",
    "save_document",
    "update_document",
}
INGESTION_TOOLS = {
    "list_connector_types",
    "get_recipe_schema",
    "validate_recipe",
    "list_ingestion_sources",
    "create_ingestion_source",
    "update_ingestion_source",
    "run_ingestion",
    "list_ingestion_runs",
    "list_ingestion_run_entities",
    "rollback_ingestion_run",
}


@pytest.mark.parametrize(
    ("is_oss", "groups", "expected"),
    [
        (True, None, {"get_me", *READ_TOOLS, *WRITE_TOOLS, *INGESTION_TOOLS}),
        # Cloud's default server must not gain the ingestion tools.
        (False, None, {"get_me", *READ_TOOLS, *WRITE_TOOLS}),
        (False, ["ingestion"], {"get_me", *INGESTION_TOOLS}),
        (True, [], {"get_me"}),
        (True, ["write_metadata"], {"get_me", *WRITE_TOOLS}),
        (True, ["read_metadata"], {"get_me", *READ_TOOLS}),
        (True, ["ingestion"], {"get_me", *INGESTION_TOOLS}),
    ],
)
async def test_register_tools_by_group_always_keeps_system_tools(
    is_oss: bool, groups: Optional[list[str]], expected: set[str]
) -> None:
    mcp = FastMCP("t")

    registered = register_tools(mcp, is_oss=is_oss, groups=groups)

    async with Client(mcp) as client:
        assert (
            {t.name for t in await client.list_tools()} == set(registered) == expected
        )


def test_instruction_sizes() -> None:
    served = ["search", "get_entities", "get_me"]

    assert build_instructions(InstructionSize.NONE, served) is None
    assert build_instructions(InstructionSize.SMALL, served) == (
        f"{INTRO}\n\n{MEMORY_INSTRUCTION}"
    )

    large = build_instructions(InstructionSize.LARGE, served)
    assert large is not None and large.startswith(INTRO)
    assert "`search`, then `get_entities`" in large
    assert "empty search" in large
    assert len(large) < 2048


def test_alternative_tools_are_offered_as_choices() -> None:
    large = build_instructions(
        InstructionSize.LARGE, ["update_description", "add_tags", "add_owners"]
    )

    assert large is not None
    assert "`update_description`, `add_tags`, or `add_owners`" in large
    assert "then `add_tags`" not in large


def test_large_instructions_name_only_served_tools() -> None:
    large = build_instructions(InstructionSize.LARGE, ["get_me"])

    assert large is not None
    assert "`get_me`" in large
    for absent in ("search", "get_lineage", "add_tags", "empty search"):
        assert absent not in large


def test_lineage_route_adds_the_path_tool_only_when_served() -> None:
    both = build_instructions(
        InstructionSize.LARGE, ["get_lineage", "get_lineage_paths_between"]
    )
    only_lineage = build_instructions(InstructionSize.LARGE, ["get_lineage"])

    assert both is not None and only_lineage is not None
    assert (
        "- What depends on X, where X comes from, or whether A feeds B: "
        "`get_lineage`, then `get_lineage_paths_between` for A to B." in both
    )
    assert "get_lineage_paths_between" not in only_lineage
    assert "whether A feeds B: `get_lineage`." in only_lineage


@pytest.mark.parametrize(
    "served, carries_line",
    [
        (["search"], True),
        (["get_entities"], True),
        (["get_me", "get_lineage"], False),
    ],
)
def test_memory_line_needs_a_catalog_read_tool(
    served: list[str], carries_line: bool
) -> None:
    for size in (InstructionSize.SMALL, InstructionSize.LARGE):
        text = build_instructions(size, served)
        assert text is not None
        assert (MEMORY_INSTRUCTION in text) is carries_line
    assert MEMORY_INSTRUCTION not in (
        build_instructions(InstructionSize.NONE, served, "Be brief.") or ""
    )


def test_memory_line_follows_custom_text_and_drops_out_when_it_cannot_fit() -> None:
    served = ["search"]
    short = build_instructions(InstructionSize.SMALL, served, "A")
    assert short is not None and short.endswith(f"\n\nA\n\n{MEMORY_INSTRUCTION}")

    room = CLIENT_INSTRUCTIONS_CAP_CHARS - len(short)
    # Fits under the cut without the memory line but not with it.
    custom = "A" * (1 + room + 1)
    text = build_instructions(InstructionSize.SMALL, served, custom)
    assert text == f"{INTRO}\n\n{custom}"
    assert len(text) <= CLIENT_INSTRUCTIONS_CAP_CHARS


def test_the_largest_default_surface_stays_under_the_client_cut() -> None:
    from datahub_core_mcp_tools.mcp_instructions import _ROUTES

    served = {step.tool for route in _ROUTES for step in route.steps} | {"search"}
    text = build_instructions(InstructionSize.LARGE, sorted(served))

    assert text is not None and MEMORY_INSTRUCTION in text
    assert len(text) <= CLIENT_INSTRUCTIONS_CAP_CHARS


def test_custom_instructions_come_last() -> None:
    assert build_instructions(InstructionSize.NONE, [], "  Be brief.  ") == "Be brief."
    small = build_instructions(InstructionSize.SMALL, [], "Be brief.")
    assert small == f"{INTRO}\n\nBe brief."


async def test_ingestion_kill_switch_beats_the_groups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("INGESTION_TOOLS_ENABLED", "false")

    named = register_tools(FastMCP("t"), is_oss=True, groups=["ingestion"])
    by_default = register_tools(FastMCP("t"), is_oss=True)

    assert named == ["get_me"]
    assert not set(by_default) & INGESTION_TOOLS


async def test_the_writes_switch_removes_the_ingestion_groups_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TOOLS_IS_MUTATION_ENABLED", "false")
    mcp = FastMCP("t")

    registered = register_tools(mcp, is_oss=True)

    async with Client(mcp) as client:
        tools = await client.list_tools()
    assert set(registered) == {
        "get_me",
        *READ_TOOLS,
        "list_connector_types",
        "get_recipe_schema",
        "validate_recipe",
        "list_ingestion_sources",
        "list_ingestion_runs",
        "list_ingestion_run_entities",
    }
    assert all(t.annotations.read_only_hint for t in tools)


def test_domain_note_needs_both_get_entities_and_search():
    # The note follows the membersHint only get_entities returns, with a search.
    both = build_instructions(InstructionSize.LARGE, {"search", "get_entities"})
    no_get = build_instructions(InstructionSize.LARGE, {"search"})
    no_search = build_instructions(InstructionSize.LARGE, {"get_entities"})

    assert both is not None and "membersHint" in both
    assert no_get is not None and "membersHint" not in no_get
    assert no_search is not None and "membersHint" not in no_search
