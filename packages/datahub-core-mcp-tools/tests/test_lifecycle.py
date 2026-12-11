"""list_lifecycle_stages and set_lifecycle_stage."""

from typing import Iterator, cast
from unittest.mock import MagicMock

import pytest
from datahub.configuration.common import GraphError
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from datahub_core_mcp_tools.gms_server_info import GmsServerInfo
from datahub_core_mcp_tools.gql_compiler import compile_gql
from datahub_core_mcp_tools.graphql_helpers import (
    load_gql_document,
    with_datahub_client,
)
from datahub_core_mcp_tools.mcp_server import register_tools
from datahub_core_mcp_tools.read_backend import (
    JsonObject,
    ReadBackend,
    ReadBackendBinding,
)
from datahub_core_mcp_tools.tool_context import ToolContext
from datahub_core_mcp_tools.tool_groups import groups_for_tags
from datahub_core_mcp_tools.tools.lifecycle import (
    _to_graphql_entity_type,
    list_lifecycle_stages,
    set_lifecycle_stage,
)
from datahub_core_mcp_tools.version_filter import is_tool_available
from datahub_core_mcp_tools.version_requirements import get_version_requirement

ENTITY_URN = "urn:li:glossaryTerm:Revenue"
STAGE_URN = "urn:li:lifecycleStageType:DRAFT"

STAGES: list[dict] = [
    {
        "urn": "urn:li:lifecycleStageType:DRAFT",
        "name": "Draft",
        "description": "Entity is in draft state.",
        "entityTypes": ["glossaryTerm"],
        "userAssignable": True,
        "hideInSearch": True,
        "allowedPreviousStages": None,
    },
    {
        "urn": "urn:li:lifecycleStageType:PUBLISHED",
        "name": "Published",
        "description": "Entity is live.",
        "entityTypes": None,
        "userAssignable": True,
        "hideInSearch": False,
        "allowedPreviousStages": ["urn:li:lifecycleStageType:DRAFT"],
    },
]


@pytest.fixture
def graph() -> Iterator[MagicMock]:
    client = MagicMock()
    client._graph.exists.return_value = True
    with with_datahub_client(client):
        yield client._graph


@pytest.mark.parametrize(
    ("entity_type", "expected"),
    [
        ("glossaryTerm", "GLOSSARY_TERM"),
        ("GLOSSARY_TERM", "GLOSSARY_TERM"),
        ("document", "DOCUMENT"),
        ("DOCUMENT", "DOCUMENT"),
        ("aiAgent", "AI_AGENT"),
        ("mlModel", "MLMODEL"),
        ("mlModelGroup", "MLMODEL_GROUP"),
        ("dataHubView", "DATAHUB_VIEW"),
        ("corpuser", "CORP_USER"),
        ("MLMODEL", "MLMODEL"),
        ("erModelRelationship", "ER_MODEL_RELATIONSHIP"),
    ],
)
def test_to_graphql_entity_type(entity_type: str, expected: str) -> None:
    assert _to_graphql_entity_type(entity_type) == expected


# --- list_lifecycle_stages ---


def test_list_lifecycle_stages(graph: MagicMock) -> None:
    graph.execute_graphql.return_value = {"listLifecycleStages": STAGES}

    result = list_lifecycle_stages("glossaryTerm")

    assert [s["urn"] for s in result] == [s["urn"] for s in STAGES]
    assert result[0]["userAssignable"] is True
    assert result[0]["hideInSearch"] is True
    assert result[1]["allowedPreviousStages"] == ["urn:li:lifecycleStageType:DRAFT"]
    # null (any previous stage) and [] (unreachable) are kept apart.
    assert result[0]["allowedPreviousStages"] is None
    call = graph.execute_graphql.call_args.kwargs
    assert call["operation_name"] == "listLifecycleStages"
    assert call["variables"] == {"entityType": "GLOSSARY_TERM"}


def test_list_lifecycle_stages_accepts_graphql_enum(graph: MagicMock) -> None:
    unreachable = {**STAGES[1], "allowedPreviousStages": []}
    graph.execute_graphql.return_value = {"listLifecycleStages": [unreachable]}

    assert list_lifecycle_stages("DOCUMENT") == [unreachable]
    assert graph.execute_graphql.call_args.kwargs["variables"] == {
        "entityType": "DOCUMENT"
    }


def test_an_older_gms_without_the_listing_is_a_tool_error() -> None:
    # Compiled for GMS 1.8.0, the query keeps only __typename.
    client = MagicMock()
    client._graph.execute_graphql.return_value = {"__typename": "Query"}
    context = ToolContext([GmsServerInfo(version="v1.8.0", server_env="core")])

    with with_datahub_client(client, context):
        with pytest.raises(ToolError, match="1.9.0"):
            list_lifecycle_stages("glossaryTerm")

    sent = client._graph.execute_graphql.call_args.kwargs["query"]
    # The operation keeps its name; the field itself is compiled out.
    assert "listLifecycleStages(" not in sent


def test_a_blank_entity_type_is_a_tool_error(graph: MagicMock) -> None:
    with pytest.raises(ToolError, match="entity_type"):
        list_lifecycle_stages("  ")

    graph.execute_graphql.assert_not_called()


class _Stages:
    """A ReadBackend serving lifecycle stages; records the types asked for."""

    def __init__(self) -> None:
        self.asked: list[str] = []

    def lifecycle_stages(self, entity_type: str) -> list[JsonObject] | None:
        self.asked.append(entity_type)
        return cast(list[JsonObject], STAGES[1:])


def test_list_reads_through_a_bound_read_backend() -> None:
    backend = _Stages()
    client = MagicMock()
    context = ToolContext([ReadBackendBinding(cast(ReadBackend, backend))])

    with with_datahub_client(client, tool_context=context):
        result = list_lifecycle_stages("document")

    assert [s["name"] for s in result] == ["Published"]
    assert backend.asked == ["DOCUMENT"]
    client._graph.execute_graphql.assert_not_called()


@pytest.mark.parametrize(("version", "kept"), [("v1.8.0", False), ("v1.9.0", True)])
def test_the_listing_is_compiled_out_before_1_9_0(version: str, kept: bool) -> None:
    compiled = compile_gql(
        load_gql_document("lifecycle.gql"),
        GmsServerInfo(version=version, server_env="core"),
    )

    assert ("userAssignable" in compiled.query) is kept
    assert ("entityType" in compiled.dropped_variables) is not kept


# --- set_lifecycle_stage ---


def _write(graph: MagicMock) -> dict:
    """The one mutation the tool sent."""
    assert graph.execute_graphql.call_count == 1
    return graph.execute_graphql.call_args.kwargs


def test_set_lifecycle_stage(graph: MagicMock) -> None:
    graph.execute_graphql.return_value = {"setLifecycleStage": True}

    result = set_lifecycle_stage(ENTITY_URN, stage_urn=STAGE_URN)

    assert result == {"success": True, "urn": ENTITY_URN, "lifecycleStage": STAGE_URN}
    call = _write(graph)
    assert call["operation_name"] == "setLifecycleStage"
    assert call["variables"] == {"urn": ENTITY_URN, "lifecycleStageUrn": STAGE_URN}
    graph.exists.assert_called_once_with(ENTITY_URN)


@pytest.mark.parametrize("stage_urn", [None, "", "  "])
def test_set_lifecycle_stage_clear(graph: MagicMock, stage_urn: str | None) -> None:
    graph.execute_graphql.return_value = {"setLifecycleStage": True}

    result = set_lifecycle_stage(ENTITY_URN, stage_urn=stage_urn)

    assert result["lifecycleStage"] is None
    assert _write(graph)["variables"]["lifecycleStageUrn"] is None


@pytest.mark.parametrize(
    ("entity_urn", "stage_urn", "error"),
    [
        ("Revenue", STAGE_URN, "search"),
        (ENTITY_URN, "Draft", "lifecycle stage URN"),
        (ENTITY_URN, "urn:li:tag:Draft", "list_lifecycle_stages"),
    ],
)
def test_invalid_arguments_write_nothing(
    graph: MagicMock, entity_urn: str, stage_urn: str, error: str
) -> None:
    with pytest.raises(ToolError, match=error):
        set_lifecycle_stage(entity_urn, stage_urn=stage_urn)

    graph.execute_graphql.assert_not_called()


def test_an_entity_that_does_not_exist_is_not_created(graph: MagicMock) -> None:
    graph.exists.return_value = False

    with pytest.raises(ToolError, match="not found"):
        set_lifecycle_stage(ENTITY_URN, stage_urn=STAGE_URN)

    graph.execute_graphql.assert_not_called()


def test_a_column_is_refused(graph: MagicMock) -> None:
    # Its dataset exists, but GMS would create a schemaField entity to hold the stage.
    column = (
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD),col_a)"
    )

    with pytest.raises(ToolError, match="not columns"):
        set_lifecycle_stage(column, stage_urn=STAGE_URN)

    graph.execute_graphql.assert_not_called()


def test_a_write_gms_did_not_apply_is_an_error(graph: MagicMock) -> None:
    graph.execute_graphql.return_value = {"setLifecycleStage": False}

    with pytest.raises(ToolError, match="did not apply"):
        set_lifecycle_stage(ENTITY_URN, stage_urn=STAGE_URN)


def test_a_refused_move_reports_gms_reason_once(graph: MagicMock) -> None:
    graph.execute_graphql.side_effect = GraphError(
        [
            {
                "message": "Moving from no stage to lifecycle stage "
                "'urn:li:lifecycleStageType:PUBLISHED' is not allowed.",
                "extensions": {"code": 400, "type": "BAD_REQUEST"},
            }
        ]
    )

    with pytest.raises(
        ToolError, match="DataHub rejected setLifecycleStage: Moving from no stage"
    ):
        set_lifecycle_stage(ENTITY_URN, stage_urn="urn:li:lifecycleStageType:PUBLISHED")

    assert graph.execute_graphql.call_count == 1


# --- Registration and version gates ---


async def test_registered_as_a_read_tool_and_a_write_tool() -> None:
    mcp = FastMCP("t")
    register_tools(mcp, is_oss=True)

    async with Client(mcp) as client:
        tools = {t.name: t for t in await client.list_tools()}

    listing, setter = tools["list_lifecycle_stages"], tools["set_lifecycle_stage"]
    assert listing.annotations.read_only_hint is True
    assert groups_for_tags(listing.meta["fastmcp"]["tags"]) == ["read_metadata"]
    assert setter.annotations.read_only_hint is False
    assert setter.annotations.destructive_hint is True
    assert setter.annotations.idempotent_hint is True
    assert groups_for_tags(setter.meta["fastmcp"]["tags"]) == ["write_metadata"]


@pytest.mark.parametrize(
    ("version", "server_env", "available"),
    [
        ("v1.9.0", "core", True),
        ("v1.9.0rc5", "core", True),
        ("v1.8.0", "core", False),
        ("v2.3.0-cloud", "cloud", True),
        ("v2.2.3-cloud", "cloud", False),
        ("v0.3.16", "cloud", False),
    ],
)
def test_served_from_the_release_with_authorized_lifecycle_writes(
    version: str, server_env: str, available: bool
) -> None:
    info = GmsServerInfo(version=version, server_env=server_env)
    for tool in (list_lifecycle_stages, set_lifecycle_stage):
        assert is_tool_available(get_version_requirement(tool), info) is available
