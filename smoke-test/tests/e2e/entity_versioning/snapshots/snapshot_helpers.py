"""Shared helpers for the version snapshot smoke tests (not a test module)."""

from __future__ import annotations

import logging
import urllib.parse
from typing import Any, Dict, Iterable, List, Optional, Tuple

from tests.e2e.utils import TestSessionWrapper, unique_suffix

logger = logging.getLogger(__name__)

STRING_COLUMNS = ("id", "amount")

# Snapshots created per live URN, so purge can remove them one by one where the
# version set delete endpoint is not available.
_created_snapshots: Dict[str, List[str]] = {}


def record_snapshot(live_urn: str, snapshot_urn: str) -> None:
    snapshots = _created_snapshots.setdefault(live_urn, [])
    if snapshot_urn not in snapshots:
        snapshots.append(snapshot_urn)


def quote(urn: str) -> str:
    return urllib.parse.quote(urn, safe="")


def dataset_urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:snowflake,snap_{unique_suffix()}.{name},PROD)"


def dataset_names(urn: str) -> Dict[str, str]:
    """The name and qualifiedName a connector would send for this dataset."""
    qualified_name = urn.split(",")[1]
    return {
        "name": qualified_name.rsplit(".", 1)[-1],
        "qualifiedName": qualified_name,
    }


def schema_aspect(fields: Iterable[str] = STRING_COLUMNS) -> Dict[str, Any]:
    return {
        "schemaName": "s",
        "platform": "urn:li:dataPlatform:snowflake",
        "version": 0,
        "hash": "",
        "platformSchema": {"com.linkedin.schema.MySqlDDL": {"tableSchema": ""}},
        "fields": [
            {
                "fieldPath": f,
                "nativeDataType": "varchar",
                "type": {"type": {"com.linkedin.schema.StringType": {}}},
            }
            for f in fields
        ],
    }


def json_of(response: Any) -> Any:
    try:
        return response.json()
    except ValueError:
        return {"text": response.text[:500]}


def upsert(
    session: TestSessionWrapper,
    entity_type: str,
    urn: str,
    aspects: Dict[str, Any],
):
    """Synchronous OpenAPI v3 upsert; returns the raw response."""
    body: Dict[str, Any] = {"urn": urn}
    for name, value in aspects.items():
        body[name] = {"value": value}
    return session.raw_post(
        f"{session.gms_url()}/openapi/v3/entity/{entity_type}"
        "?async=false&systemMetadata=true",
        json=[body],
    )


def get_entity(
    session: TestSessionWrapper,
    entity_type: str,
    urn: str,
    system_metadata: bool = False,
    aspects: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    url = (
        f"{session.gms_url()}/openapi/v3/entity/{entity_type}/{quote(urn)}"
        f"?systemMetadata={str(system_metadata).lower()}"
    )
    if aspects:
        url += "".join(f"&aspects={a}" for a in aspects)
    response = session.get(url)
    return response.json() if response.status_code == 200 else None


def aspect_value(entity: Optional[Dict[str, Any]], aspect: str) -> Dict[str, Any]:
    return ((entity or {}).get(aspect) or {}).get("value") or {}


def key_row_markers(
    session: TestSessionWrapper, entity_type: str, urn: str, key_aspect: str
) -> Dict[str, Any]:
    entity = get_entity(
        session, entity_type, urn, system_metadata=True, aspects=[key_aspect]
    )
    return (
        ((entity or {}).get(key_aspect) or {})
        .get("systemMetadata", {})
        .get("properties", {})
    )


def create_snapshot(
    session: TestSessionWrapper,
    urn: str,
    version: Optional[str] = None,
    sort_id: Optional[str] = None,
    expected_latest: Optional[str] = None,
    if_unmodified_since: Optional[int] = None,
) -> Tuple[int, Dict[str, Any]]:
    body: Dict[str, Any] = {}
    if version is not None:
        body["version"] = version
        body["sortId"] = sort_id
    if expected_latest is not None:
        body["expectedLatest"] = expected_latest
    if if_unmodified_since is not None:
        body["ifUnmodifiedSince"] = if_unmodified_since
    response = session.raw_post(
        f"{session.gms_url()}/openapi/v3/entity/versioning/snapshot/{quote(urn)}",
        json=body,
    )
    result = json_of(response)
    if response.status_code == 200 and isinstance(result, dict) and result.get("urn"):
        record_snapshot(urn, result["urn"])
    return response.status_code, result


def snapshot_ok(session: TestSessionWrapper, urn: str, **kwargs: Any) -> Dict[str, Any]:
    code, body = create_snapshot(session, urn, **kwargs)
    assert code == 200, (code, body)
    return body


def resolve(
    session: TestSessionWrapper, urn: str, version: str
) -> Tuple[int, Optional[str], Any]:
    response = session.get(
        f"{session.gms_url()}/openapi/v3/entity/versioning/resolve/{quote(urn)}"
        f"?version={urllib.parse.quote(version)}"
    )
    return (
        response.status_code,
        response.headers.get("X-DataHub-Version"),
        (json_of(response)),
    )


def batch_resolve(session: TestSessionWrapper, items: List[Dict[str, Any]]):
    response = session.raw_post(
        f"{session.gms_url()}/openapi/v3/entity/versioning/resolve", json=items
    )
    return response.status_code, json_of(response)


def list_all_current(session: TestSessionWrapper, entity_type: str) -> List[str]:
    """The live URNs of every page of listCurrentVersions."""
    urns: List[str] = []
    scroll_id: Optional[str] = None
    while True:
        url = (
            f"{session.gms_url()}/openapi/v3/entity/versioning/current/{entity_type}"
            "?count=1000"
        )
        if scroll_id:
            url += f"&scrollId={urllib.parse.quote(scroll_id)}"
        response = session.get(url)
        assert response.status_code == 200, response.text
        page = response.json()
        urns += [r["urn"] for r in page["results"]]
        # A page can be empty after access filtering while later pages still hold results.
        scroll_id = page.get("nextScrollId")
        if not scroll_id:
            return urns


def delete_set(session: TestSessionWrapper, set_urn: str, delete_head: bool = False):
    response = session.delete(
        f"{session.gms_url()}/openapi/v3/entity/versioning/versionSet/{quote(set_urn)}"
        f"?deleteHead={str(delete_head).lower()}"
    )
    return response.status_code, json_of(response)


def hard_delete(session: TestSessionWrapper, entity_type: str, urn: str):
    response = session.delete(
        f"{session.gms_url()}/openapi/v3/entity/{entity_type}/{quote(urn)}"
    )
    return response.status_code, response.text[:500]


def graphql(
    session: TestSessionWrapper,
    query: str,
    variables: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Run a GraphQL operation and return the whole body (data and errors)."""
    response = session.raw_post(
        f"{session.gms_url()}/api/graphql",
        json={"query": query, "variables": variables or {}},
    )
    return json_of(response)


def _delete_checked(session: TestSessionWrapper, entity_type: str, urn: str) -> None:
    code, text = hard_delete(session, entity_type, urn)
    if code >= 300 and code != 404:
        logger.warning("Cleanup delete of %s returned %s: %s", urn, code, text)


def _column_copies(session: TestSessionWrapper, snapshot_urn: str) -> List[str]:
    entity = get_entity(session, "dataset", snapshot_urn, aspects=["schemaMetadata"])
    fields = aspect_value(entity, "schemaMetadata").get("fields") or []
    return [f"urn:li:schemaField:({snapshot_urn},{f['fieldPath']})" for f in fields]


def purge(session: TestSessionWrapper, entity_type: str, urn: str) -> None:
    """Remove an entity and, if it has one, its version set with every snapshot.

    Uses the version set delete endpoint when the server has it. Otherwise
    hard-deletes the column copies and snapshots this module created, then the
    version set and the live entity.
    """
    try:
        entity = get_entity(session, entity_type, urn, aspects=["versionProperties"])
        version_set = aspect_value(entity, "versionProperties").get("versionSet")
        snapshots = _created_snapshots.pop(urn, [])
        if version_set:
            code, body = delete_set(session, version_set, delete_head=True)
            if code < 300:
                return
            if code not in (404, 405):
                logger.warning(
                    "Deleting version set %s returned %s: %s", version_set, code, body
                )
        for snapshot in snapshots:
            if entity_type == "dataset":
                for column in _column_copies(session, snapshot):
                    _delete_checked(session, "schemaField", column)
            _delete_checked(session, entity_type, snapshot)
        if version_set:
            _delete_checked(session, "versionSet", version_set)
        _delete_checked(session, entity_type, urn)
    except Exception:
        logger.warning("Cleanup of %s failed", urn, exc_info=True)


def snapshotting_enabled(session: TestSessionWrapper) -> bool:
    """True when entity versioning and snapshotting are both on in appConfig."""
    body = graphql(
        session,
        "{ appConfig { featureFlags { entityVersioningEnabled "
        "entitySnapshottingEnabled } } }",
    )
    flags = ((body.get("data") or {}).get("appConfig") or {}).get("featureFlags") or {}
    return bool(
        flags.get("entityVersioningEnabled") and flags.get("entitySnapshottingEnabled")
    )
