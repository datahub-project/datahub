import json
import logging
import re
from typing import Dict, List, Optional, Union

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from datahub.ingestion.source.cube.constants import (
    CUBE_REFERENCE_TYPE_UPSTREAM,
    ENTITY_TYPE_VIEW,
)

logger = logging.getLogger(__name__)


def _short_member_name(name: str) -> str:
    # Core reports members as "orders.count"; Cloud reports them as "count".
    # Normalise to the unqualified form so field paths are stable across both.
    return name.split(".")[-1]


def _clean_core_sql(sql: Optional[str]) -> Optional[str]:
    # Cube's /v1/meta returns a cube's `sql` as a backtick-wrapped template
    # string (e.g. "`SELECT * FROM public.orders`"). Strip the wrapping
    # backticks so the SQL can be parsed for lineage.
    if not sql:
        return sql
    stripped = sql.strip()
    if len(stripped) >= 2 and stripped.startswith("`") and stripped.endswith("`"):
        stripped = stripped[1:-1]
    return stripped


_BARE_SQL_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _extract_sql_column(sql: Optional[str]) -> Optional[str]:
    # A member's `sql:` is often a bare column name (e.g. "user_id" for a
    # dimension named "userId" -- common in JS/TS Cube schemas), which Cube's
    # own join SQL ("{CUBE}.user_id") references, not the member name. A
    # complex expression (function calls, concatenation, a table-qualified
    # reference) can't be safely matched against a plain join column, so only
    # a bare identifier is captured.
    cleaned = _clean_core_sql(sql)
    if not cleaned:
        return None
    stripped = cleaned.strip()
    return stripped if _BARE_SQL_COLUMN_RE.match(stripped) else None


def _is_hidden(public: Optional[bool], is_visible: Optional[bool]) -> bool:
    # Cube exposes both the modern `public` flag and the legacy `isVisible`
    # flag; either being explicitly false marks the cube/member as hidden.
    return public is False or is_visible is False


def _names_from(items: List[object]) -> List[str]:
    # Pre-aggregations/folder members may be reported either as bare strings or
    # as objects carrying a `name`; normalise both to a list of names.
    names: List[str] = []
    for item in items or []:
        if isinstance(item, str):
            names.append(item)
        elif isinstance(item, dict) and item.get("name"):
            names.append(str(item["name"]))
    return names


# Core REST API (/v1/meta) raw models


class RawJoin(BaseModel):
    model_config = ConfigDict(extra="allow")

    # /v1/meta keys the joined cube by "name", the Metadata API by "cube".
    name: str = Field(validation_alias=AliasChoices("name", "cube"))
    relationship: Optional[str] = None
    sql: Optional[str] = None


class RawHierarchy(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    name: str
    title: Optional[str] = None
    levels: List[str] = Field(default_factory=list)


class RawFolder(BaseModel):
    model_config = ConfigDict(extra="allow")

    name: str
    members: List[object] = Field(default_factory=list)


class CoreMember(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    name: str
    title: Optional[str] = None
    short_title: Optional[str] = Field(default=None, alias="shortTitle")
    description: Optional[str] = None
    type: Optional[str] = None
    agg_type: Optional[str] = Field(default=None, alias="aggType")
    primary_key: Optional[bool] = Field(default=None, alias="primaryKey")
    # For view members, the underlying cube member this aliases (e.g.
    # "base_orders.count"); used to derive view -> cube column lineage.
    alias_member: Optional[str] = Field(default=None, alias="aliasMember")
    # The member's own SQL expression (e.g. "user_id" for a dimension named
    # "userId"); Cube join SQL like "{CUBE}.user_id" references this, not the
    # JS-identifier member name. See _extract_sql_column.
    sql: Optional[str] = None
    meta: Optional[Dict[str, object]] = None
    public: Optional[bool] = None
    is_visible: Optional[bool] = Field(default=None, alias="isVisible")
    format: Optional[str] = None
    drill_members: List[str] = Field(default_factory=list, alias="drillMembers")
    cumulative: Optional[bool] = None
    cumulative_total: Optional[bool] = Field(default=None, alias="cumulativeTotal")


class CoreCube(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    type: str = "cube"
    sql: Optional[str] = None
    meta: Optional[Dict[str, object]] = None
    connected_component: Optional[int] = Field(default=None, alias="connectedComponent")
    public: Optional[bool] = None
    is_visible: Optional[bool] = Field(default=None, alias="isVisible")
    file_name: Optional[str] = Field(default=None, alias="fileName")
    measures: List[CoreMember] = Field(default_factory=list)
    dimensions: List[CoreMember] = Field(default_factory=list)
    segments: List[CoreMember] = Field(default_factory=list)
    joins: List[RawJoin] = Field(default_factory=list)
    hierarchies: List[RawHierarchy] = Field(default_factory=list)
    folders: List[RawFolder] = Field(default_factory=list)
    nested_folders: List[RawFolder] = Field(default_factory=list, alias="nestedFolders")
    pre_aggregations: List[object] = Field(
        default_factory=list, alias="preAggregations"
    )


class CoreMetaResponse(BaseModel):
    cubes: List[CoreCube] = Field(default_factory=list)


# Cloud Metadata API raw models


class CloudColumnRef(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    data_source: Optional[str] = None
    schema_name: Optional[str] = Field(default=None, alias="schema")
    table: Optional[str] = None
    column: Optional[str] = None


class CloudTableRef(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    data_source: Optional[str] = None
    schema_name: Optional[str] = Field(default=None, alias="schema")
    table: str


class CloudMemberReference(BaseModel):
    """An upstream member a member is derived from, e.g. cube "orders" and
    member "count". Fields are optional so one malformed entry is skipped and
    reported rather than failing the whole Metadata API page."""

    model_config = ConfigDict(extra="allow")

    cube: Optional[str] = None
    member: Optional[str] = None

    @property
    def qualified_name(self) -> Optional[str]:
        # Lineage resolves "cube.member"; a bare member can't be resolved.
        return f"{self.cube}.{self.member}" if self.cube and self.member else None


class CloudCubeReference(BaseModel):
    """A relationship to another cube. Cube documents ``type`` as currently
    always "upstream"; any other type is not lineage and is skipped."""

    model_config = ConfigDict(extra="allow")

    type: Optional[str] = None
    cube: Optional[str] = None

    @property
    def upstream_cube(self) -> Optional[str]:
        if self.type not in (None, CUBE_REFERENCE_TYPE_UPSTREAM):
            return None
        return self.cube or None


class CloudMember(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    type: Optional[str] = None
    agg_type: Optional[str] = Field(default=None, alias="aggType")
    is_primary_key: bool = False
    column_references: List[CloudColumnRef] = Field(default_factory=list)
    member_references: List[CloudMemberReference] = Field(default_factory=list)
    meta: Optional[Dict[str, object]] = None
    public: Optional[bool] = None
    is_visible: Optional[bool] = Field(default=None, alias="isVisible")
    format: Optional[str] = None
    drill_members: List[str] = Field(default_factory=list, alias="drillMembers")
    cumulative: Optional[bool] = None
    cumulative_total: Optional[bool] = Field(default=None, alias="cumulativeTotal")


class CloudEntity(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    type: str
    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    table_references: List[CloudTableRef] = Field(default_factory=list)
    cube_references: List[CloudCubeReference] = Field(default_factory=list)
    measures: List[CloudMember] = Field(default_factory=list)
    dimensions: List[CloudMember] = Field(default_factory=list)
    public: Optional[bool] = None
    is_visible: Optional[bool] = Field(default=None, alias="isVisible")
    file_name: Optional[str] = Field(default=None, alias="fileName")
    joins: List[RawJoin] = Field(default_factory=list)
    hierarchies: List[RawHierarchy] = Field(default_factory=list)
    folders: List[RawFolder] = Field(default_factory=list)
    nested_folders: List[RawFolder] = Field(default_factory=list, alias="nestedFolders")
    pre_aggregations: List[object] = Field(
        default_factory=list, alias="preAggregations"
    )

    def unusable_reference_count(self) -> int:
        """References that can't become lineage: a member reference without
        both cube and member, or a cube reference that isn't an upstream cube."""
        members = self.measures + self.dimensions
        return sum(
            1
            for member in members
            for ref in member.member_references
            if ref.qualified_name is None
        ) + sum(1 for ref in self.cube_references if ref.upstream_cube is None)


class CloudPagination(BaseModel):
    offset: int = 0
    limit: int = 0
    total: int = 0


class CloudEntitiesResponse(BaseModel):
    # Entities are validated individually in cube_api, so one the connector
    # can't parse is skipped instead of failing the whole page.
    data: List[object] = Field(default_factory=list)
    pagination: Optional[CloudPagination] = None


class CloudDataSource(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    name: str
    type: Optional[str] = None
    database: Optional[str] = None
    schema_name: Optional[str] = Field(default=None, alias="schema")


class CloudDataSourcesPayload(BaseModel):
    data_sources: List[CloudDataSource] = Field(default_factory=list)


class CloudDataSourcesResponse(BaseModel):
    data: CloudDataSourcesPayload = Field(default_factory=CloudDataSourcesPayload)


class SqlQueryResult(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    data_source: Optional[str] = Field(default=None, alias="dataSource")


class SqlResponse(BaseModel):
    """A /v1/sql response. Cube sets dataSource at the top level and, by
    spreading the compiled query, usually inside `sql` too."""

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    data_source: Optional[str] = Field(default=None, alias="dataSource")
    sql: Optional[SqlQueryResult] = None

    @property
    def resolved_data_source(self) -> Optional[str]:
        if self.data_source:
            return self.data_source
        return self.sql.data_source if self.sql is not None else None


# Cloud Platform API raw models (reports -> charts, workbooks -> dashboards)


class CloudResourceOwner(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: Optional[int] = None
    email: Optional[str] = None


class CloudPageInfo(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    end_cursor: Optional[str] = Field(default=None, alias="endCursor")
    has_next_page: bool = Field(default=False, alias="hasNextPage")


class CloudReport(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    id: int
    public_id: Optional[str] = Field(default=None, alias="publicId")
    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    json_query: Optional[str] = Field(default=None, alias="jsonQuery")
    sql_query: Optional[str] = Field(default=None, alias="sqlQuery")
    workbook_id: Optional[int] = Field(default=None, alias="workbookId")
    folder_id: Optional[int] = Field(default=None, alias="folderId")
    user: Optional[CloudResourceOwner] = None
    created_at: Optional[str] = Field(default=None, alias="createdAt")
    updated_at: Optional[str] = Field(default=None, alias="updatedAt")
    meta: Optional[Dict[str, object]] = None


class CloudReportsResponse(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    items: List[CloudReport] = Field(default_factory=list)
    page_info: Optional[CloudPageInfo] = Field(default=None, alias="pageInfo")


class CloudReportSnapshot(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    report_id: int = Field(alias="reportId")


class CloudDashboardConfig(BaseModel):
    model_config = ConfigDict(extra="allow")

    title: Optional[str] = None
    description: Optional[str] = None


class CloudPublishedDashboard(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    report_snapshots: List[CloudReportSnapshot] = Field(
        default_factory=list, alias="reportSnapshots"
    )


class CloudWorkbook(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    id: int
    name: str
    user: Optional[CloudResourceOwner] = None
    created_at: Optional[str] = Field(default=None, alias="createdAt")
    updated_at: Optional[str] = Field(default=None, alias="updatedAt")
    dashboard_published: Optional[CloudDashboardConfig] = Field(
        default=None, alias="dashboardPublished"
    )
    published_dashboard: Optional[CloudPublishedDashboard] = Field(
        default=None, alias="publishedDashboard"
    )
    meta: Optional[Dict[str, object]] = None


class CloudWorkbooksResponse(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")

    items: List[CloudWorkbook] = Field(default_factory=list)
    page_info: Optional[CloudPageInfo] = Field(default=None, alias="pageInfo")


# Normalised domain models


class CubeTableReference(BaseModel):
    # A cube's upstream warehouse table (no column component).
    # The Cube data source the table lives in, when the API reports it.
    data_source: Optional[str] = None
    schema_name: Optional[str] = None
    table: str

    def table_name(self, database: Optional[str] = None) -> str:
        parts = [p for p in (database, self.schema_name, self.table) if p]
        return ".".join(parts)


class CubeColumnReference(CubeTableReference):
    # A member's upstream warehouse column: a table reference plus the column.
    column: Optional[str] = None


class ResolvedWarehouseTable(BaseModel):
    # Result of reconciling a Cube warehouse reference against GMS: the table
    # URN to use and, when found, its column -> type map for casing snapping.
    urn: str
    schema_info: Optional[Dict[str, str]] = None


class CubeJoin(BaseModel):
    name: str
    relationship: Optional[str] = None
    sql: Optional[str] = None


class CubeHierarchy(BaseModel):
    name: str
    levels: List[str] = Field(default_factory=list)


class CubeFolder(BaseModel):
    name: str
    members: List[str] = Field(default_factory=list)


class CubeMember(BaseModel):
    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    data_type: Optional[str] = None
    agg_type: Optional[str] = None
    is_measure: bool
    is_primary_key: bool = False
    is_temporal: bool = False
    is_hidden: bool = False
    format: Optional[str] = None
    drill_members: List[str] = Field(default_factory=list)
    cumulative: bool = False
    column_references: List[CubeColumnReference] = Field(default_factory=list)
    member_references: List[str] = Field(default_factory=list)
    meta: Dict[str, object] = Field(default_factory=dict)
    # The member's own bare SQL column, when its `sql:` expression is one
    # (e.g. "user_id" for a dimension named "userId"). None for a member with
    # no such expression, or one too complex to be a plain column reference.
    sql_column: Optional[str] = None

    def source_cube_name(self) -> Optional[str]:
        # View members carry aliasMember / member_references like "orders.count".
        for ref in self.member_references:
            cube_name, sep, _rest = ref.partition(".")
            if sep and cube_name:
                return cube_name
        return None


def _normalise_member(
    raw: Union[CoreMember, CloudMember],
    *,
    is_measure: bool,
    title: Optional[str],
    is_primary_key: bool,
    member_references: List[str],
    column_references: List[CubeColumnReference],
) -> CubeMember:
    # Shared normalisation for the fields Core and Cloud raw members express
    # identically; source-specific bits (title fallback, primary-key flag,
    # member/column references) are passed in by the caller.
    return CubeMember(
        name=_short_member_name(raw.name),
        title=title,
        description=raw.description,
        data_type=raw.type,
        agg_type=raw.agg_type if is_measure else None,
        is_measure=is_measure,
        is_primary_key=is_primary_key,
        is_temporal=raw.type == "time",
        is_hidden=_is_hidden(raw.public, raw.is_visible),
        format=raw.format,
        drill_members=[_short_member_name(d) for d in raw.drill_members]
        if is_measure
        else [],
        cumulative=bool(raw.cumulative or raw.cumulative_total),
        meta=raw.meta or {},
        member_references=member_references,
        column_references=column_references,
        sql_column=_extract_sql_column(getattr(raw, "sql", None)),
    )


def _build_joins(raw: List[RawJoin]) -> List[CubeJoin]:
    return [CubeJoin(name=j.name, relationship=j.relationship, sql=j.sql) for j in raw]


def _build_hierarchies(raw: List[RawHierarchy]) -> List[CubeHierarchy]:
    return [
        CubeHierarchy(name=h.name, levels=[_short_member_name(x) for x in h.levels])
        for h in raw
    ]


def _build_folders(
    folders: List[RawFolder], nested: List[RawFolder]
) -> List[CubeFolder]:
    return [
        CubeFolder(
            name=f.name,
            members=[_short_member_name(n) for n in _names_from(f.members)],
        )
        for f in [*folders, *nested]
    ]


class CubeEntity(BaseModel):
    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    is_view: bool = False
    is_hidden: bool = False
    file_name: Optional[str] = None
    measures: List[CubeMember] = Field(default_factory=list)
    dimensions: List[CubeMember] = Field(default_factory=list)
    segment_names: List[str] = Field(default_factory=list)
    table_references: List[CubeTableReference] = Field(default_factory=list)
    cube_references: List[str] = Field(default_factory=list)
    joins: List[CubeJoin] = Field(default_factory=list)
    hierarchies: List[CubeHierarchy] = Field(default_factory=list)
    folders: List[CubeFolder] = Field(default_factory=list)
    pre_aggregation_names: List[str] = Field(default_factory=list)
    sql: Optional[str] = None
    meta: Dict[str, object] = Field(default_factory=dict)

    @property
    def members(self) -> List[CubeMember]:
        return [*self.measures, *self.dimensions]

    def visible_members(self, include_hidden: bool) -> List[CubeMember]:
        if include_hidden:
            return self.members
        return [m for m in self.members if not m.is_hidden]

    def referenced_cube_names(self) -> List[str]:
        # Cloud Metadata API lists included cubes explicitly; Core views only
        # expose them via aliasMember on each member.
        if self.cube_references:
            return list(dict.fromkeys(self.cube_references))
        names: List[str] = []
        for member in self.members:
            cube_name = member.source_cube_name()
            if cube_name:
                names.append(cube_name)
        return list(dict.fromkeys(names))

    def includes_yaml(self) -> Optional[str]:
        includes = [ref for member in self.members for ref in member.member_references]
        if not includes:
            return None
        return "includes:\n" + "\n".join(f"  - {ref}" for ref in includes)

    @classmethod
    def from_core_cube(cls, cube: CoreCube) -> "CubeEntity":
        measures = [
            _normalise_member(
                m,
                is_measure=True,
                title=m.title or m.short_title,
                is_primary_key=False,
                member_references=[m.alias_member] if m.alias_member else [],
                column_references=[],
            )
            for m in cube.measures
        ]
        dimensions = [
            _normalise_member(
                m,
                is_measure=False,
                title=m.title or m.short_title,
                is_primary_key=bool(m.primary_key),
                member_references=[m.alias_member] if m.alias_member else [],
                column_references=[],
            )
            for m in cube.dimensions
        ]
        return cls(
            name=cube.name,
            title=cube.title,
            description=cube.description,
            is_view=cube.type == ENTITY_TYPE_VIEW,
            is_hidden=_is_hidden(cube.public, cube.is_visible),
            file_name=cube.file_name,
            measures=measures,
            dimensions=dimensions,
            segment_names=[_short_member_name(s.name) for s in cube.segments],
            joins=_build_joins(cube.joins),
            hierarchies=_build_hierarchies(cube.hierarchies),
            folders=_build_folders(cube.folders, cube.nested_folders),
            pre_aggregation_names=_names_from(cube.pre_aggregations),
            sql=_clean_core_sql(cube.sql),
            meta=cube.meta or {},
        )

    @classmethod
    def from_cloud_entity(cls, entity: CloudEntity) -> "CubeEntity":
        def _convert(member: CloudMember, is_measure: bool) -> CubeMember:
            return _normalise_member(
                member,
                is_measure=is_measure,
                title=member.title,
                is_primary_key=member.is_primary_key,
                member_references=[
                    ref.qualified_name
                    for ref in member.member_references
                    if ref.qualified_name
                ],
                column_references=[
                    CubeColumnReference(
                        data_source=ref.data_source,
                        schema_name=ref.schema_name,
                        table=ref.table,
                        column=ref.column,
                    )
                    for ref in member.column_references
                    if ref.table
                ],
            )

        return cls(
            name=entity.name,
            title=entity.title,
            description=entity.description,
            is_view=entity.type == ENTITY_TYPE_VIEW,
            is_hidden=_is_hidden(entity.public, entity.is_visible),
            file_name=entity.file_name,
            measures=[_convert(m, True) for m in entity.measures],
            dimensions=[_convert(d, False) for d in entity.dimensions],
            table_references=[
                CubeTableReference(
                    data_source=ref.data_source,
                    schema_name=ref.schema_name,
                    table=ref.table,
                )
                for ref in entity.table_references
            ],
            cube_references=[
                ref.upstream_cube for ref in entity.cube_references if ref.upstream_cube
            ],
            joins=_build_joins(entity.joins),
            hierarchies=_build_hierarchies(entity.hierarchies),
            folders=_build_folders(entity.folders, entity.nested_folders),
            pre_aggregation_names=_names_from(entity.pre_aggregations),
        )


def _overlay_lineage(
    base: CubeEntity, lineage: CubeEntity, *, include_private: bool
) -> None:
    # The Metadata API carries warehouse/column lineage that /v1/meta lacks;
    # copy it onto the structural base without clobbering existing values.
    # Copy the lists rather than aliasing them, so base and the (discarded)
    # lineage entity never share mutable list objects.
    if lineage.table_references:
        base.table_references = list(lineage.table_references)
    if lineage.cube_references:
        base.cube_references = list(lineage.cube_references)

    lineage_members = {m.name: m for m in lineage.members}
    for member in base.members:
        source = lineage_members.get(member.name)
        if source is None:
            continue
        if source.column_references:
            member.column_references = list(source.column_references)
        # Prefer the Metadata API's references, but keep /v1/meta's aliasMember
        # (view->cube) references when the Metadata API has none.
        if source.member_references:
            member.member_references = list(source.member_references)

    if not include_private:
        return
    # /v1/meta omits private (public: false) members, which the Metadata API
    # returns with include_private. Keep them: they are hidden members, so they
    # are emitted only with include_hidden, which include_private requires.
    # The lineage entity is discarded, so moving its member objects is safe.
    base_names = {m.name for m in base.members}
    base.measures.extend(m for m in lineage.measures if m.name not in base_names)
    base.dimensions.extend(m for m in lineage.dimensions if m.name not in base_names)


def _entities_from_query_members(
    json_query: Optional[str], report_name: str = ""
) -> List[str]:
    # A report's jsonQuery references members as "<cube/view>.<member>"; the
    # prefix identifies the cube/view the chart reads from. Collect the distinct
    # prefixes across measures, dimensions, segments, time dimensions and filters.
    if not json_query:
        return []
    try:
        query = json.loads(json_query)
    except (ValueError, TypeError) as e:
        logger.debug(
            f"Could not parse jsonQuery for Cube report '{report_name}': {e}. "
            "This report's chart will have no input lineage."
        )
        return []
    if not isinstance(query, dict):
        logger.debug(
            f"jsonQuery for Cube report '{report_name}' was not a JSON object "
            f"(got {type(query).__name__}); this report's chart will have no "
            "input lineage."
        )
        return []

    members: List[str] = []
    for key in ("measures", "dimensions", "segments"):
        members.extend(m for m in (query.get(key) or []) if isinstance(m, str))
    for time_dim in query.get("timeDimensions") or []:
        if isinstance(time_dim, dict) and isinstance(time_dim.get("dimension"), str):
            members.append(time_dim["dimension"])
    for filter_ in query.get("filters") or []:
        if isinstance(filter_, dict) and isinstance(filter_.get("member"), str):
            members.append(filter_["member"])

    entities = [m.split(".")[0] for m in members if "." in m]
    return list(dict.fromkeys(entities))


class CubeReport(BaseModel):
    id: int
    public_id: Optional[str] = None
    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    referenced_entities: List[str] = Field(default_factory=list)
    owner_email: Optional[str] = None
    workbook_id: Optional[int] = None
    updated_at: Optional[str] = None
    sql_query: Optional[str] = None

    @classmethod
    def from_cloud(cls, report: CloudReport) -> "CubeReport":
        return cls(
            id=report.id,
            public_id=report.public_id,
            name=report.name,
            title=report.title,
            description=report.description,
            referenced_entities=_entities_from_query_members(
                report.json_query, report_name=report.name
            ),
            owner_email=report.user.email if report.user else None,
            workbook_id=report.workbook_id,
            updated_at=report.updated_at,
            sql_query=report.sql_query,
        )


class CubeWorkbook(BaseModel):
    id: int
    name: str
    title: Optional[str] = None
    description: Optional[str] = None
    owner_email: Optional[str] = None
    report_ids: List[int] = Field(default_factory=list)
    updated_at: Optional[str] = None

    @classmethod
    def from_cloud(cls, workbook: CloudWorkbook) -> "CubeWorkbook":
        config = workbook.dashboard_published
        report_ids: List[int] = []
        if workbook.published_dashboard:
            report_ids = [
                snapshot.report_id
                for snapshot in workbook.published_dashboard.report_snapshots
            ]
        return cls(
            id=workbook.id,
            name=workbook.name,
            title=config.title if config else None,
            description=config.description if config else None,
            owner_email=workbook.user.email if workbook.user else None,
            report_ids=list(dict.fromkeys(report_ids)),
            updated_at=workbook.updated_at,
        )


def merge_entities(
    core_entities: List[CubeEntity],
    cloud_entities: List[CubeEntity],
    *,
    include_private: bool = False,
) -> List[CubeEntity]:
    # /v1/meta provides the structural/presentation metadata (folders,
    # hierarchies, joins, formats, visibility); the Metadata API provides
    # lineage. Merge by entity name so a Cloud ingestion gets both.
    cloud_by_name = {entity.name: entity for entity in cloud_entities}
    merged: List[CubeEntity] = []
    for entity in core_entities:
        lineage = cloud_by_name.get(entity.name)
        if lineage is not None:
            _overlay_lineage(entity, lineage, include_private=include_private)
        merged.append(entity)

    # Surface entities the Metadata API returns but /v1/meta omits (e.g. cubes
    # marked public: false, which /v1/meta excludes).
    core_names = {entity.name for entity in core_entities}
    merged.extend(entity for entity in cloud_entities if entity.name not in core_names)
    return merged
