"""Shared helpers for the entity versioning and lifecycle smoke tests (not a test module)."""

from __future__ import annotations

from typing import Dict, List, Optional

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    StatusClass,
    VersionPropertiesClass,
    VersionSetPropertiesClass,
)


def set_stage(graph_client: DataHubGraph, urn: str, stage_urn: Optional[str]) -> None:
    """Emit a Status aspect to set (or clear) the lifecycleStage."""
    graph_client.emit(
        MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=StatusClass(removed=False, lifecycleStage=stage_urn),
        )
    )


def get_is_latest(graph_client: DataHubGraph, urn: str) -> Optional[bool]:
    """The entity's versionProperties.isLatest, or None when it has no version."""
    props = graph_client.get_aspect(urn, VersionPropertiesClass)
    return props.isLatest if props is not None else None


def get_version_set_properties(
    graph_client: DataHubGraph, version_set_urn: str
) -> Optional[VersionSetPropertiesClass]:
    """The version set's versionSetProperties aspect, or None when the set has none."""
    return graph_client.get_aspect(version_set_urn, VersionSetPropertiesClass)


def get_vsp_latest(graph_client: DataHubGraph, version_set_urn: str) -> Optional[str]:
    """The version set's versionSetProperties.latest, or None when the set has none."""
    vsp = get_version_set_properties(graph_client, version_set_urn)
    return vsp.latest if vsp is not None else None


def search_glossary_terms(
    graph_client: DataHubGraph, name: str, include_hidden_stages: bool = False
) -> List[str]:
    """URNs of a GLOSSARY_TERM search for name.

    The default search excludes non-latest versions and hidden lifecycle stages.
    include_hidden_stages keeps old versions hidden but asks for hidden lifecycle stages.
    """
    search_flags: Dict[str, bool] = {"skipCache": True}
    if include_hidden_stages:
        search_flags["filterNonLatestVersions"] = True
        search_flags["includeHiddenLifecycleStages"] = True
    result = graph_client.execute_graphql(
        """
        query SearchTerms($input: SearchInput!) {
            search(input: $input) {
                total
                searchResults { entity { urn } }
            }
        }
        """,
        variables={
            "input": {
                "type": "GLOSSARY_TERM",
                "query": name,
                "count": 50,
                "searchFlags": search_flags,
            }
        },
    )
    return [r["entity"]["urn"] for r in result["search"]["searchResults"]]
