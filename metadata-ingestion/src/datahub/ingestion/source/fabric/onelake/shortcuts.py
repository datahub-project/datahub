"""Lakehouse table shortcuts from the Fabric OneLake Shortcuts API.

Reference: https://learn.microsoft.com/en-us/rest/api/fabric/core/onelake-shortcuts/list-shortcuts
"""

import dataclasses
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from datahub.ingestion.source.fabric.onelake.constants import FABRIC_SQL_DEFAULT_SCHEMA

SHORTCUT_TAG = "shortcut"

# Custom property keys set on shortcut tables.
ORIGIN_NAME_PROPERTY = "shortcut_origin_name"
ORIGIN_PATH_PROPERTY = "shortcut_origin_path"
ORIGIN_WORKSPACE_ID_PROPERTY = "shortcut_origin_workspace_id"
ORIGIN_WORKSPACE_NAME_PROPERTY = "shortcut_origin_workspace_name"
ORIGIN_ITEM_ID_PROPERTY = "shortcut_origin_item_id"
ORIGIN_ITEM_NAME_PROPERTY = "shortcut_origin_item_name"

# Table shortcuts live under the lakehouse Tables folder. Files shortcuts are not tables.
_TABLES_ROOT = "tables"


@dataclass
class LakehouseTableShortcut:
    """A lakehouse table that is a shortcut.

    `schema_name` and `table_name` identify the table inside this lakehouse.
    `origin_name` is the original table name at the shortcut target and
    `origin_path` is the target location (OneLake path, or external
    location plus subpath). The `upstream_*` fields are set only when the
    target is another OneLake table.
    """

    schema_name: str
    table_name: str
    origin_name: str
    origin_path: str
    upstream_workspace_id: Optional[str] = None
    upstream_item_id: Optional[str] = None
    upstream_schema_name: Optional[str] = None
    upstream_table_name: Optional[str] = None

    def lookup_key(self) -> tuple[str, str]:
        return (self.schema_name.lower(), self.table_name.lower())


@dataclass
class LakehouseSchemaShortcut:
    """A schema of a schemas-enabled lakehouse that is a shortcut.

    Every table under the local schema `schema_name` is the table of the same
    name under the shortcut target. `origin_path` is the target location. The
    `upstream_*` fields are set only when the target is a OneLake schema folder.
    """

    schema_name: str
    origin_path: str
    upstream_workspace_id: Optional[str] = None
    upstream_item_id: Optional[str] = None
    upstream_schema_name: Optional[str] = None

    def table_shortcut(self, table_name: str) -> LakehouseTableShortcut:
        has_upstream = self.upstream_schema_name is not None
        return LakehouseTableShortcut(
            schema_name=self.schema_name,
            table_name=table_name,
            origin_name=table_name,
            origin_path=_join_path(self.origin_path, table_name),
            upstream_workspace_id=self.upstream_workspace_id,
            upstream_item_id=self.upstream_item_id,
            upstream_schema_name=self.upstream_schema_name,
            upstream_table_name=table_name if has_upstream else None,
        )


@dataclass
class LakehouseShortcuts:
    """The table and schema shortcuts of one lakehouse."""

    tables: Dict[Tuple[str, str], LakehouseTableShortcut] = dataclasses.field(
        default_factory=dict
    )
    schemas: Dict[str, LakehouseSchemaShortcut] = dataclasses.field(
        default_factory=dict
    )

    def add(self, raw: dict) -> None:
        table = parse_table_shortcut(raw)
        if table is not None:
            self.tables[table.lookup_key()] = table
        schema = parse_schema_shortcut(raw)
        if schema is not None:
            self.schemas[schema.schema_name.lower()] = schema

    def lookup(
        self, schema_name: str, table_name: str
    ) -> Optional[LakehouseTableShortcut]:
        table = self.tables.get((schema_name.lower(), table_name.lower()))
        if table is not None:
            return table
        schema = self.schemas.get(schema_name.lower())
        return schema.table_shortcut(table_name) if schema is not None else None


@dataclass
class _Origin:
    name: str
    path: str
    workspace_id: Optional[str] = None
    item_id: Optional[str] = None
    schema_name: Optional[str] = None
    table_name: Optional[str] = None


def _segments(path: str) -> list[str]:
    return [part for part in path.strip("/").split("/") if part]


def _last_segment(path: str) -> str:
    parts = _segments(path)
    return parts[-1] if parts else ""


def _join_path(*parts: str) -> str:
    return "/".join(part.strip("/") for part in parts if part and part.strip("/"))


def parse_table_shortcut(raw: dict) -> Optional[LakehouseTableShortcut]:
    """Return a table shortcut, or None when the shortcut is not a lakehouse table.

    A table shortcut's `path` is the parent folder under `Tables` and `name` is
    the table name. Fabric only uses `Tables` (schemas disabled, schema `dbo`)
    or `Tables/<schema>` (one schema folder). Deeper paths are not table shortcuts.
    """
    name = str(raw.get("name") or "").strip()
    local = _local_table(str(raw.get("path") or ""), name)
    if local is None:
        return None
    schema_name, table_name = local
    target = raw.get("target")
    origin = _parse_origin(target) if isinstance(target, dict) else _Origin("", "")
    return LakehouseTableShortcut(
        schema_name=schema_name,
        table_name=table_name,
        origin_name=origin.name,
        origin_path=origin.path,
        upstream_workspace_id=origin.workspace_id,
        upstream_item_id=origin.item_id,
        upstream_schema_name=origin.schema_name,
        upstream_table_name=origin.table_name,
    )


def parse_schema_shortcut(raw: dict) -> Optional[LakehouseSchemaShortcut]:
    """Return a schema shortcut, or None when the shortcut cannot be one.

    In a schemas-enabled lakehouse every table lives in `Tables/<schema>`, so a
    shortcut directly under `Tables` is a schema: its `name` is the local schema
    and its OneLake target is `Tables/<schema>` of another lakehouse. The API
    payload looks the same as a schemas-disabled table shortcut, and is parsed
    both ways: a schemas-disabled lakehouse has no tables in a schema of that
    name, so the schema reading never matches there.
    """
    name = str(raw.get("name") or "").strip()
    parts = _segments(str(raw.get("path") or ""))
    if not name or len(parts) != 1 or parts[0].lower() != _TABLES_ROOT:
        return None
    target = raw.get("target")
    if not isinstance(target, dict):
        return None
    origin = _parse_origin(target)
    if not origin.path:
        return None
    upstream_schema = _onelake_target_schema(origin)
    return LakehouseSchemaShortcut(
        schema_name=name,
        origin_path=origin.path,
        upstream_workspace_id=origin.workspace_id if upstream_schema else None,
        upstream_item_id=origin.item_id if upstream_schema else None,
        upstream_schema_name=upstream_schema,
    )


def _onelake_target_schema(origin: _Origin) -> Optional[str]:
    """The schema of a OneLake `Tables/<schema>` target, or None."""
    if not origin.workspace_id or not origin.item_id:
        return None
    parts = _segments(origin.path)
    if len(parts) != 2 or parts[0].lower() != _TABLES_ROOT:
        return None
    return parts[1]


def _local_table(path: str, name: str) -> Optional[tuple[str, str]]:
    if not name:
        return None
    parts = _segments(path)
    if not parts or parts[0].lower() != _TABLES_ROOT:
        return None
    folders = parts[1:]
    # Fabric table shortcuts are only `Tables` or `Tables/<schema>`.
    # `Tables/schema/subdir` is not a table parent, so the last segment must
    # not be treated as the schema name.
    if len(folders) > 1:
        return None
    schema_name = folders[0] if folders else FABRIC_SQL_DEFAULT_SCHEMA
    return schema_name, name


def _parse_origin(target: dict) -> _Origin:
    target_type = str(target.get("type") or "")
    if target_type == "OneLake":
        one_lake = target.get("oneLake") or {}
        if not isinstance(one_lake, dict):
            return _Origin(name="", path="")
        path = str(one_lake.get("path") or "")
        workspace_id = str(one_lake.get("workspaceId") or "") or None
        item_id = str(one_lake.get("itemId") or "") or None
        located = _onelake_target_table(path)
        if located is None:
            return _Origin(
                name=_last_segment(path),
                path=path,
                workspace_id=workspace_id,
                item_id=item_id,
            )
        schema_name, table_name = located
        return _Origin(
            name=table_name,
            path=path,
            workspace_id=workspace_id,
            item_id=item_id,
            # Lineage needs both ids to build the upstream URN.
            schema_name=schema_name if workspace_id and item_id else None,
            table_name=table_name if workspace_id and item_id else None,
        )

    if target_type == "Dataverse":
        dataverse = target.get("dataverse") or {}
        if not isinstance(dataverse, dict):
            return _Origin(name="", path="")
        table_name = str(dataverse.get("tableName") or "")
        return _Origin(
            name=table_name,
            path=_join_path(
                str(dataverse.get("environmentDomain") or ""),
                str(dataverse.get("deltaLakeFolder") or ""),
                table_name,
            ),
        )

    for key in (
        "adlsGen2",
        "amazonS3",
        "s3Compatible",
        "googleCloudStorage",
        "azureBlobStorage",
    ):
        body = target.get(key)
        if isinstance(body, dict):
            subpath = str(body.get("subpath") or "")
            return _Origin(
                name=_last_segment(subpath),
                path=_join_path(str(body.get("location") or ""), subpath),
            )
    return _Origin(name="", path="")


def matching_column_pairs(
    downstream_fields: list[str], upstream_fields: list[str]
) -> list[tuple[str, str]]:
    """Pair shortcut columns to origin columns that share a name.

    Comparison is case-insensitive. Each side keeps the field path stored on
    its dataset, so the lineage URN matches schema metadata.
    """
    upstream_by_name: dict[str, str] = {}
    for field in upstream_fields:
        upstream_by_name.setdefault(field.lower(), field)
    return [
        (field, upstream_by_name[field.lower()])
        for field in downstream_fields
        if field.lower() in upstream_by_name
    ]


def _onelake_target_table(path: str) -> Optional[tuple[str, str]]:
    """Parse `Tables/<table>` or `Tables/<schema>/<table>` from a OneLake target path."""
    parts = _segments(path)
    if not parts or parts[0].lower() != _TABLES_ROOT:
        return None
    rest = parts[1:]
    if not rest:
        return None
    if len(rest) == 1:
        return FABRIC_SQL_DEFAULT_SCHEMA, rest[0]
    # Like _local_table, at most one schema folder: `Tables/a/b/c` is not a table.
    if len(rest) > 2:
        return None
    return rest[0], rest[1]
