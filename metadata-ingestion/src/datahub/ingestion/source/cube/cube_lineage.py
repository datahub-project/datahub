import dataclasses
import logging
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.cube.config import CubeSourceConfig, CubeSourceReport
from datahub.ingestion.source.cube.constants import (
    CUBE_PLATFORM,
    DATA_SOURCE_TYPE_TO_PLATFORM,
    DEFAULT_DATA_SOURCE,
)
from datahub.ingestion.source.cube.models import (
    CloudDataSource,
    CubeEntity,
    CubeMember,
    CubeTableReference,
    ResolvedWarehouseTable,
)
from datahub.metadata.schema_classes import (
    DatasetLineageTypeClass,
    FineGrainedLineageClass,
    FineGrainedLineageDownstreamTypeClass,
    FineGrainedLineageUpstreamTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)
from datahub.metadata.urns import SchemaFieldUrn
from datahub.sql_parsing._models import _TableName
from datahub.sql_parsing.schema_resolver import (
    SchemaInfo,
    SchemaResolver,
    match_columns_to_schema,
)
from datahub.sql_parsing.sqlglot_lineage import (
    create_and_cache_schema_resolver,
    create_lineage_sql_parsed_result,
)

logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class WarehouseTarget:
    # The warehouse one Cube data source reads from; field names match
    # CubeDataSourceWarehouseConfig so overrides apply with dataclasses.replace.
    platform: Optional[str]
    platform_instance: Optional[str]
    env: str
    database: Optional[str]
    convert_lineage_urns_to_lowercase: bool


class CubeLineageBuilder:
    def __init__(
        self,
        config: CubeSourceConfig,
        ctx: PipelineContext,
        warehouse_platform: Optional[str],
        warehouse_database: Optional[str],
        report: CubeSourceReport,
        data_sources: Sequence[CloudDataSource] = (),
        primary_data_source: str = DEFAULT_DATA_SOURCE,
        data_source_resolver: Optional[Callable[[CubeEntity], Optional[str]]] = None,
    ):
        self.config = config
        self.ctx = ctx
        self.report = report
        self._default_target = WarehouseTarget(
            platform=warehouse_platform,
            platform_instance=config.warehouse_platform_instance,
            env=config.warehouse_env,
            database=warehouse_database,
            convert_lineage_urns_to_lowercase=config.convert_lineage_urns_to_lowercase,
        )
        self._data_sources = {ds.name: ds for ds in data_sources}
        self._primary_data_source = primary_data_source
        self._primary_type_platform = self._mapped_platform(
            self._data_sources.get(primary_data_source)
        )
        self._data_source_resolver = data_source_resolver
        self._targets: Dict[str, WarehouseTarget] = {}
        self._sql_tables_cache: Dict[str, List[str]] = {}
        self._schema_resolvers: Dict[WarehouseTarget, Optional[SchemaResolver]] = {}
        self._table_resolution: Dict[
            Tuple[WarehouseTarget, str], ResolvedWarehouseTable
        ] = {}

    def _report_sql_failure(self, entity_name: str, detail: str) -> None:
        self.report.sql_parsing_failures += 1
        self.report.warning(
            title="Cube SQL lineage parsing failed",
            message="Could not derive warehouse lineage from a cube's SQL.",
            context=f"{entity_name}: {detail}",
        )

    def _cube_urn(self, cube_name: str) -> str:
        return make_dataset_urn_with_platform_instance(
            platform=CUBE_PLATFORM,
            name=cube_name,
            platform_instance=self.config.platform_instance,
            env=self.config.env,
        )

    def _target(self, data_source: Optional[str]) -> WarehouseTarget:
        if not self.config.resolve_data_sources:
            return self._default_target
        # A cube with no known data source is on the primary one, so an
        # override for it applies there too.
        data_source = data_source or self._primary_data_source
        if data_source not in self._targets:
            self._targets[data_source] = self._build_target(data_source)
        return self._targets[data_source]

    def _build_target(self, data_source: str) -> WarehouseTarget:
        override = self.config.data_source_warehouses.get(data_source)
        if data_source == self._primary_data_source:
            base = self._default_target
        else:
            # The primary data source's settings, including its override.
            primary = self._target(self._primary_data_source)
            ds = self._data_sources.get(data_source)
            platform = self._mapped_platform(ds)
            if platform is not None and platform == self._primary_type_platform:
                # Same warehouse type as the primary data source: use its
                # platform, which may be an alias (e.g. glue for athena), so
                # their URNs match.
                platform = primary.platform
            if platform is None and not (override and override.platform):
                # Without a data source list (Core, or the list could not be
                # fetched) an unconfigured data source keeps the primary's
                # settings, which may be the wrong warehouse.
                if not self._data_sources and override is None:
                    self.report.warning(
                        title="Unknown warehouse for Cube data source",
                        message=(
                            "Cubes name this data source, but Cube's data source "
                            "list was not available, so their lineage uses the "
                            "default data source's warehouse settings. If it is "
                            "a different warehouse, set its `platform` under "
                            "`data_source_warehouses`."
                        ),
                        context=data_source,
                    )
                    return primary
                self.report.warning(
                    title="No warehouse platform for Cube data source",
                    message=(
                        "Lineage of cubes on this data source uses the default data "
                        "source's warehouse settings. Set its `platform` under "
                        "`data_source_warehouses` to fix it."
                    ),
                    context=f"{data_source}: {ds.type if ds else 'unknown type'}",
                )
                return primary
            platform = override.platform if override and override.platform else platform
            database = ds.database if ds is not None else None
            if platform == primary.platform:
                # Same platform as the primary: keep its instance, env and
                # casing so upgrading does not silently move existing URNs.
                base = dataclasses.replace(
                    primary, database=database or primary.database
                )
            else:
                base = dataclasses.replace(
                    self._default_target,
                    platform=platform,
                    platform_instance=None,
                    database=database,
                )
        if override is None:
            return base
        return dataclasses.replace(base, **override.model_dump(exclude_none=True))

    @staticmethod
    def _mapped_platform(ds: Optional[CloudDataSource]) -> Optional[str]:
        if ds is None or not ds.type:
            return None
        return DATA_SOURCE_TYPE_TO_PLATFORM.get(ds.type.lower())

    def _entity_data_source(self, entity: CubeEntity) -> Optional[str]:
        # The Metadata API names the data source on each reference; otherwise
        # ask Cube, which only makes sense for a cube with warehouse lineage.
        if not self.config.resolve_data_sources:
            return None
        refs: List[CubeTableReference] = [
            *entity.table_references,
            *(ref for member in entity.members for ref in member.column_references),
        ]
        for ref in refs:
            if ref.data_source:
                return ref.data_source
        if self._data_source_resolver is None or entity.is_view:
            return None
        if not (refs or entity.sql):
            return None
        return self._data_source_resolver(entity)

    def _warehouse_urn(self, table_name: str, target: WarehouseTarget) -> str:
        assert target.platform is not None
        if target.convert_lineage_urns_to_lowercase:
            table_name = table_name.lower()
        return make_dataset_urn_with_platform_instance(
            platform=target.platform,
            name=table_name,
            platform_instance=target.platform_instance,
            env=target.env,
        )

    @staticmethod
    def _warehouse_column(column: str, target: WarehouseTarget) -> str:
        return column.lower() if target.convert_lineage_urns_to_lowercase else column

    def _get_resolver(self, target: WarehouseTarget) -> Optional[SchemaResolver]:
        # None without a graph: there is no ingested schema to reconcile against.
        if target not in self._schema_resolvers:
            self._schema_resolvers[target] = None
            if self.ctx.graph is not None and target.platform:
                try:
                    self._schema_resolvers[target] = create_and_cache_schema_resolver(
                        platform=target.platform,
                        env=target.env,
                        graph=self.ctx.graph,
                        platform_instance=target.platform_instance,
                    )
                except Exception as e:
                    # Mark ready regardless: retrying this on every entity
                    # would just repeat the same failure. Reported once, here,
                    # rather than surfacing as a "Failed to emit Cube entity"
                    # on whichever entity happens to trigger it first.
                    self.report.warning(
                        title="Could not initialize schema-aware lineage resolution",
                        message=(
                            "Column casing and warehouse-table resolution will "
                            "fall back to configured defaults for this run."
                        ),
                        exc=e,
                    )
        return self._schema_resolvers[target]

    def _resolve_table(
        self, ref: CubeTableReference, data_source: Optional[str]
    ) -> Optional[ResolvedWarehouseTable]:
        # Snap the table URN and column casing to the warehouse's ingested
        # schema so Cube's identifiers (e.g. Snowflake upper, Postgres lower)
        # don't dangle. Falls back to configured lowercasing when unresolved.
        target = self._target(ref.data_source or data_source)
        if not target.platform:
            return None
        table_name = ref.table_name(target.database)
        cache_key = (target, table_name)
        if cache_key in self._table_resolution:
            return self._table_resolution[cache_key]

        resolver = self._get_resolver(target)
        if resolver is not None:
            urn, schema_info = resolver.resolve_table(
                _TableName(
                    database=target.database,
                    db_schema=ref.schema_name,
                    table=ref.table,
                )
            )
            # Trust the resolver's URN only when it found a schema.
            if schema_info is None:
                urn = self._warehouse_urn(table_name, target)
            resolved = ResolvedWarehouseTable(urn=urn, schema_info=schema_info)
        else:
            resolved = ResolvedWarehouseTable(
                urn=self._warehouse_urn(table_name, target)
            )

        self._table_resolution[cache_key] = resolved
        return resolved

    def build(self, entity: CubeEntity) -> Optional[UpstreamLineageClass]:
        if not self.config.include_lineage:
            return None

        downstream_urn = self._cube_urn(entity.name)
        upstream_urns: List[str] = []
        fine_grained: List[FineGrainedLineageClass] = []

        data_source = self._entity_data_source(entity)
        if self.config.resolve_data_sources and not entity.is_view:
            self.report.cubes_per_data_source[
                data_source or self._primary_data_source
            ] += 1

        # Each helper returns its own contributions; build() is the single place
        # that aggregates and dedupes them.
        upstream_urns.extend(self._warehouse_table_urns(entity, data_source))
        wh_urns, wh_fine = self._warehouse_column_lineage(
            entity, downstream_urn, data_source
        )
        cube_urns, cube_fine = self._cube_reference_lineage(entity, downstream_urn)
        upstream_urns.extend(wh_urns)
        upstream_urns.extend(cube_urns)
        fine_grained.extend(wh_fine)
        fine_grained.extend(cube_fine)

        deduped = list(dict.fromkeys(upstream_urns))
        if not deduped and not fine_grained:
            return None

        return UpstreamLineageClass(
            upstreams=[
                UpstreamClass(dataset=urn, type=DatasetLineageTypeClass.TRANSFORMED)
                for urn in deduped
            ],
            fineGrainedLineages=fine_grained or None,
        )

    def _warehouse_table_urns(
        self, entity: CubeEntity, data_source: Optional[str]
    ) -> List[str]:
        # Resolves the cube's upstream warehouse tables: directly from the Cloud
        # Metadata API references, or by parsing the Core cube SQL.
        if entity.table_references:
            resolved = [
                self._resolve_table(ref, data_source) for ref in entity.table_references
            ]
            return [table.urn for table in resolved if table is not None]
        target = self._target(data_source)
        if target.platform and entity.sql and self.config.parse_sql_for_lineage:
            return self._parse_sql_tables(entity, target)
        return []

    def _warehouse_column_lineage(
        self, entity: CubeEntity, downstream_urn: str, data_source: Optional[str]
    ) -> Tuple[List[str], List[FineGrainedLineageClass]]:
        upstream_urns: List[str] = []
        fine_grained: List[FineGrainedLineageClass] = []
        if not self.config.include_column_lineage:
            return upstream_urns, fine_grained
        members = entity.visible_members(self.config.include_hidden)

        # Cube Core's /v1/meta gives no per-member column references. As a
        # fallback, match member names to the columns of the cube's single
        # upstream table (Cube's convention: a member's name is its column);
        # members without a matching column (e.g. aggregate measures) are
        # skipped. Cloud carries explicit references, so this only runs when none
        # are present.
        has_explicit_refs = any(m.column_references for m in members)
        base = (
            None
            if has_explicit_refs
            else self._single_warehouse_schema(entity, data_source)
        )

        for member in members:
            urns, fields = self._member_column_fields(member, base, data_source)
            upstream_urns.extend(urns)
            if fields:
                fine_grained.append(self._field_lineage(downstream_urn, member, fields))
        return upstream_urns, fine_grained

    def _member_column_fields(
        self,
        member: CubeMember,
        base: Optional[ResolvedWarehouseTable],
        data_source: Optional[str],
    ) -> Tuple[List[str], List[str]]:
        # Returns (upstream table urns, upstream schema-field urns) for one member.
        urns: List[str] = []
        fields: List[str] = []
        if member.column_references:
            for ref in member.column_references:
                if not ref.column:
                    continue
                resolved = self._resolve_table(ref, data_source)
                if resolved is None:
                    continue
                if resolved.schema_info:
                    (resolved_column,) = match_columns_to_schema(
                        resolved.schema_info, [ref.column]
                    )
                else:
                    target = self._target(ref.data_source or data_source)
                    resolved_column = self._warehouse_column(ref.column, target)
                urns.append(resolved.urn)
                fields.append(SchemaFieldUrn(resolved.urn, resolved_column).urn())
        elif base is not None and base.schema_info is not None:
            column = self._match_member_to_column(base.schema_info, member.name)
            if column is not None:
                urns.append(base.urn)
                fields.append(SchemaFieldUrn(base.urn, column).urn())
        return urns, fields

    def _single_warehouse_schema(
        self, entity: CubeEntity, data_source: Optional[str]
    ) -> Optional[ResolvedWarehouseTable]:
        # The cube's single upstream warehouse table, only when its schema is
        # known in DataHub. Used to name-match Core members to columns.
        urns = self._warehouse_table_urns(entity, data_source)
        if len(urns) != 1:
            return None
        resolver = self._get_resolver(self._target(data_source))
        if resolver is None:
            return None
        _, schema_info = resolver.resolve_urn(urns[0])
        if not schema_info:
            return None
        return ResolvedWarehouseTable(urn=urns[0], schema_info=schema_info)

    @staticmethod
    def _match_member_to_column(
        schema_info: SchemaInfo, member_name: str
    ) -> Optional[str]:
        by_lower = {column.lower(): column for column in schema_info}
        return by_lower.get(member_name.lower())

    def _cube_reference_lineage(
        self, entity: CubeEntity, downstream_urn: str
    ) -> Tuple[List[str], List[FineGrainedLineageClass]]:
        upstream_urns: List[str] = [
            self._cube_urn(cube_name) for cube_name in entity.cube_references
        ]
        fine_grained: List[FineGrainedLineageClass] = []
        if not self.config.include_column_lineage:
            return upstream_urns, fine_grained

        for member in entity.visible_members(self.config.include_hidden):
            upstream_fields: List[str] = []
            for ref in member.member_references:
                cube_name, _, member_name = ref.partition(".")
                if not member_name:
                    continue
                cube_urn = self._cube_urn(cube_name)
                upstream_urns.append(cube_urn)
                upstream_fields.append(SchemaFieldUrn(cube_urn, member_name).urn())
            if upstream_fields:
                fine_grained.append(
                    self._field_lineage(downstream_urn, member, upstream_fields)
                )
        return upstream_urns, fine_grained

    def _parse_sql_tables(
        self, entity: CubeEntity, target: WarehouseTarget
    ) -> List[str]:
        # Cube Core only: parse the cube SQL to recover upstream warehouse tables.
        if entity.name in self._sql_tables_cache:
            return self._sql_tables_cache[entity.name]
        assert target.platform is not None and entity.sql is not None

        # The warehouse platform drives the sqlglot dialect (via the canonical
        # get_dialect_str mapping) rather than a generic dialect, so dialect
        # quirks (e.g. mssql->tsql, athena->trino) are handled correctly.
        tables: List[str] = []
        try:
            result = create_lineage_sql_parsed_result(
                query=entity.sql,
                default_db=target.database,
                platform=target.platform,
                platform_instance=target.platform_instance,
                env=target.env,
                graph=self.ctx.graph,
                schema_aware=self.ctx.graph is not None,
                generate_column_lineage=False,
            )
            if result.debug_info.error:
                self._report_sql_failure(entity.name, str(result.debug_info.error))
            tables = list(result.in_tables)
        except Exception as e:
            self._report_sql_failure(entity.name, str(e))

        self._sql_tables_cache[entity.name] = tables
        return tables

    @staticmethod
    def _field_lineage(
        downstream_urn: str, member: CubeMember, upstream_fields: List[str]
    ) -> FineGrainedLineageClass:
        return FineGrainedLineageClass(
            upstreamType=FineGrainedLineageUpstreamTypeClass.FIELD_SET,
            downstreamType=FineGrainedLineageDownstreamTypeClass.FIELD,
            upstreams=upstream_fields,
            downstreams=[SchemaFieldUrn(downstream_urn, member.name).urn()],
        )
