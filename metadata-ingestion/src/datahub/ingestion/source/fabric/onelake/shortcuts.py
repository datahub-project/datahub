from typing import Dict, List, Optional, Tuple

from pydantic import BaseModel, Field

from datahub.ingestion.source.fabric.onelake.constants import FABRIC_SQL_DEFAULT_SCHEMA

SHORTCUT_TAG = "shortcut"

ORIGIN_NAME_PROPERTY = "shortcut_origin_name"
ORIGIN_PATH_PROPERTY = "shortcut_origin_path"
ORIGIN_WORKSPACE_ID_PROPERTY = "shortcut_origin_workspace_id"
ORIGIN_WORKSPACE_NAME_PROPERTY = "shortcut_origin_workspace_name"
ORIGIN_ITEM_ID_PROPERTY = "shortcut_origin_item_id"
ORIGIN_ITEM_NAME_PROPERTY = "shortcut_origin_item_name"

# Only shortcuts under the lakehouse Tables folder are tables; Files shortcuts are not.
_TABLES_ROOT = "tables"
_ONELAKE_TARGET_TYPE = "OneLake"
_DATAVERSE_TARGET_TYPE = "Dataverse"
_EXTERNAL_TARGET_KEYS = (
    "adlsGen2",
    "amazonS3",
    "s3Compatible",
    "googleCloudStorage",
    "azureBlobStorage",
)


class LakehouseTableShortcut(BaseModel):
    schema_name: str
    table_name: str
    origin_name: str
    origin_path: str
    # Set only when the target is another OneLake table.
    upstream_workspace_id: Optional[str] = None
    upstream_item_id: Optional[str] = None
    upstream_schema_name: Optional[str] = None
    upstream_table_name: Optional[str] = None

    def lookup_key(self) -> Tuple[str, str]:
        return (self.schema_name.lower(), self.table_name.lower())


class LakehouseSchemaShortcut(BaseModel):
    schema_name: str
    origin_path: str
    # Set only for OneLake targets; the schema only for a `Tables` or
    # `Tables/<schema>` target.
    upstream_workspace_id: Optional[str] = None
    upstream_item_id: Optional[str] = None
    upstream_schema_name: Optional[str] = None

    def table_shortcut(self, table_name: str) -> LakehouseTableShortcut:
        # An unparsed target names no origin, as for a table shortcut.
        target_path = self.origin_path.rstrip("/")
        return LakehouseTableShortcut(
            schema_name=self.schema_name,
            table_name=table_name,
            origin_name=table_name if target_path else "",
            origin_path=f"{target_path}/{table_name}" if target_path else "",
            upstream_workspace_id=self.upstream_workspace_id,
            upstream_item_id=self.upstream_item_id,
            upstream_schema_name=self.upstream_schema_name,
            upstream_table_name=table_name if self.upstream_schema_name else None,
        )


class LakehouseShortcuts(BaseModel):
    tables: Dict[Tuple[str, str], LakehouseTableShortcut] = Field(default_factory=dict)
    # A shortcut directly under `Tables` is a dbo table in a schemas-disabled
    # lakehouse and a whole schema in a schemas-enabled one; the payloads look
    # the same. Both readings are kept because the setting is only certain once
    # the table listing has run (it can fall back after a failed detection).
    root_tables: Dict[Tuple[str, str], LakehouseTableShortcut] = Field(
        default_factory=dict
    )
    schemas: Dict[str, LakehouseSchemaShortcut] = Field(default_factory=dict)

    def add(self, raw: dict) -> None:
        if _is_tables_root(str(raw.get("path") or "")):
            _add_table(self.root_tables, raw)
            self._add_schema(raw)
        else:
            _add_table(self.tables, raw)

    def _add_schema(self, raw: dict) -> None:
        schema = parse_schema_shortcut(raw)
        if schema is not None:
            self.schemas[schema.schema_name.lower()] = schema

    def lookup(
        self, schema_name: str, table_name: str, *, schemas_enabled: bool
    ) -> Optional[LakehouseTableShortcut]:
        key = (schema_name.lower(), table_name.lower())
        table = self.tables.get(key)
        if table is not None:
            return table
        if not schemas_enabled:
            return self.root_tables.get(key)
        schema = self.schemas.get(schema_name.lower())
        return schema.table_shortcut(table_name) if schema is not None else None

    def counts(self) -> Tuple[int, int]:
        return len(self.tables), len(self.root_tables)


def _add_table(into: Dict[Tuple[str, str], LakehouseTableShortcut], raw: dict) -> None:
    table = parse_table_shortcut(raw)
    if table is not None:
        into[table.lookup_key()] = table


class _Origin(BaseModel):
    name: str = ""
    path: str = ""
    workspace_id: Optional[str] = None
    item_id: Optional[str] = None
    schema_name: Optional[str] = None
    table_name: Optional[str] = None


def parse_table_shortcut(raw: dict) -> Optional[LakehouseTableShortcut]:
    local = _local_table(str(raw.get("path") or ""), _shortcut_name(raw))
    if local is None:
        return None
    schema_name, table_name = local
    origin = _target_origin(raw)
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
    name = _shortcut_name(raw)
    if not name or not _is_tables_root(str(raw.get("path") or "")):
        return None
    # An unparseable target still marks the schema as a shortcut, like a table
    # shortcut with no origin: the tables keep the tag and skip lineage.
    origin = _target_origin(raw)
    return LakehouseSchemaShortcut(
        schema_name=name,
        origin_path=origin.path,
        upstream_workspace_id=origin.workspace_id,
        upstream_item_id=origin.item_id,
        upstream_schema_name=_onelake_target_schema(origin),
    )


def matching_column_pairs(
    downstream_fields: List[str], upstream_fields: List[str]
) -> List[Tuple[str, str]]:
    # Each side keeps the field path stored on its own dataset, so the lineage
    # URNs match schema metadata.
    upstream_by_name: Dict[str, str] = {}
    for upstream_field in upstream_fields:
        upstream_by_name.setdefault(upstream_field.lower(), upstream_field)
    return [
        (downstream_field, upstream_by_name[downstream_field.lower()])
        for downstream_field in downstream_fields
        if downstream_field.lower() in upstream_by_name
    ]


def _shortcut_name(raw: dict) -> str:
    return str(raw.get("name") or "").strip()


def _target_origin(raw: dict) -> _Origin:
    target = raw.get("target")
    return _parse_origin(target) if isinstance(target, dict) else _Origin()


def _segments(path: str) -> List[str]:
    return [part for part in path.strip("/").split("/") if part]


def _last_segment(path: str) -> str:
    parts = _segments(path)
    return parts[-1] if parts else ""


def _join_path(*parts: str) -> str:
    return "/".join(part.strip("/") for part in parts if part and part.strip("/"))


def _under_tables(path: str) -> Optional[List[str]]:
    parts = _segments(path)
    if not parts or parts[0].lower() != _TABLES_ROOT:
        return None
    return parts[1:]


def _is_tables_root(path: str) -> bool:
    return _under_tables(path) == []


def _local_table(path: str, name: str) -> Optional[Tuple[str, str]]:
    folders = _under_tables(path)
    # Fabric places table shortcuts only in `Tables` or `Tables/<schema>`; a
    # deeper folder is not a table parent.
    if not name or folders is None or len(folders) > 1:
        return None
    return (folders[0] if folders else FABRIC_SQL_DEFAULT_SCHEMA), name


def _onelake_target_table(path: str) -> Optional[Tuple[str, str]]:
    rest = _under_tables(path)
    if not rest or len(rest) > 2:
        return None
    if len(rest) == 1:
        return FABRIC_SQL_DEFAULT_SCHEMA, rest[0]
    return rest[0], rest[1]


def _onelake_target_schema(origin: _Origin) -> Optional[str]:
    if not origin.workspace_id or not origin.item_id:
        return None
    rest = _under_tables(origin.path)
    if rest is None or len(rest) > 1:
        return None
    # A shortcut to the whole Tables folder of a schemas-disabled lakehouse
    # targets its dbo tables.
    return rest[0] if rest else FABRIC_SQL_DEFAULT_SCHEMA


def _parse_origin(target: dict) -> _Origin:
    target_type = str(target.get("type") or "")
    if target_type == _ONELAKE_TARGET_TYPE:
        return _onelake_origin(target.get("oneLake"))
    if target_type == _DATAVERSE_TARGET_TYPE:
        return _dataverse_origin(target.get("dataverse"))
    for key in _EXTERNAL_TARGET_KEYS:
        body = target.get(key)
        if isinstance(body, dict):
            return _external_origin(body)
    return _Origin()


def _onelake_origin(one_lake: object) -> _Origin:
    if not isinstance(one_lake, dict):
        return _Origin()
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
    # Lineage needs both ids to build the upstream URN.
    has_ids = bool(workspace_id and item_id)
    return _Origin(
        name=table_name,
        path=path,
        workspace_id=workspace_id,
        item_id=item_id,
        schema_name=schema_name if has_ids else None,
        table_name=table_name if has_ids else None,
    )


def _dataverse_origin(dataverse: object) -> _Origin:
    if not isinstance(dataverse, dict):
        return _Origin()
    table_name = str(dataverse.get("tableName") or "")
    return _Origin(
        name=table_name,
        path=_join_path(
            str(dataverse.get("environmentDomain") or ""),
            str(dataverse.get("deltaLakeFolder") or ""),
            table_name,
        ),
    )


def _external_origin(body: dict) -> _Origin:
    subpath = str(body.get("subpath") or "")
    return _Origin(
        name=_last_segment(subpath),
        path=_join_path(str(body.get("location") or ""), subpath),
    )
