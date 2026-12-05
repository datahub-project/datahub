"""Validate the agent tools' GraphQL documents against the OSS schema in this repo.

execute_graphql strips #[CLOUD] lines for OSS servers, sends the #[NEWER_GMS] lines
first and, on a schema error, retries with them commented out. Against the current
OSS schema both must validate, so OSS servers get the full query on the first try
and never lose tagged fields (such as Document's) to the fallback.
"""

from functools import cache
from pathlib import Path

import pytest
from graphql import GraphQLSchema, build_schema, parse, validate

from datahub_agent_context.mcp_tools import base

GQL_DIR = Path(base.__file__).parent / "gql"
OSS_SCHEMA_DIR = (
    Path(__file__).resolve().parents[4]
    / "datahub-graphql-core"
    / "src"
    / "main"
    / "resources"
)
GQL_FILES = sorted(path.name for path in GQL_DIR.glob("*.gql"))


@cache
def _oss_schema() -> GraphQLSchema:
    if not OSS_SCHEMA_DIR.is_dir():
        pytest.skip(f"OSS GraphQL schema not found at {OSS_SCHEMA_DIR}")
    sdl = "\n".join(
        path.read_text() for path in sorted(OSS_SCHEMA_DIR.rglob("*.graphql"))
    )
    # GMS (graphql-java) accepts this schema; graphql-core's schema checks are
    # stricter and are not what is under test.
    return build_schema(sdl, assume_valid=True)


def _errors(document: str) -> list[str]:
    return [error.message for error in validate(_oss_schema(), parse(document))]


def test_gql_files_found() -> None:
    assert "entity_details.gql" in GQL_FILES
    assert "document_semantic_search.gql" in GQL_FILES


@pytest.mark.parametrize("gql_file", GQL_FILES)
def test_full_query_validates_against_oss_schema(gql_file: str) -> None:
    """What an OSS server gets on the first try: no CLOUD fields, NEWER_GMS on."""
    src = base._disable_cloud_fields((GQL_DIR / gql_file).read_text())
    assert _errors(base._enable_newer_gms_fields(src)) == []


@pytest.mark.parametrize("gql_file", GQL_FILES)
def test_fallback_query_validates_against_oss_schema(gql_file: str) -> None:
    src = base._disable_cloud_fields((GQL_DIR / gql_file).read_text())
    assert _errors(base._disable_newer_gms_fields(src)) == []
