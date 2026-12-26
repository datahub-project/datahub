from typing import Iterable, List, Optional

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.ingestion.source.hubspot.constants import (
    HUBDB_ROW_ID_COLUMN,
    PLATFORM,
    UI_HUBDB_TABLE_URL,
    HubDbColumnType,
    HubSpotFolder,
)
from datahub.ingestion.source.hubspot.context import HubSpotRunContext
from datahub.ingestion.source.hubspot.models import (
    HubDbColumn,
    HubDbCustomProperties,
    HubDbIndex,
    HubDbTable,
)
from datahub.ingestion.source.hubspot.schema import (
    build_hubdb_field,
    build_schema_metadata,
)
from datahub.ingestion.source.hubspot.utils import record_count_profile
from datahub.metadata.schema_classes import (
    DatasetProfileClass,
    ForeignKeyConstraintClass,
)
from datahub.sdk.dataset import Dataset


class HubDbExtractor:
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        yield from self.ctx.folder_container(HubSpotFolder.HUBDB).as_workunits()
        ctx = self.ctx
        tables = list(ctx.client.get_hubdb_tables())
        index = HubDbIndex.build(tables)
        for table in tables:
            ctx.report.num_hubdb_tables_scanned += 1
            if table.deleted:
                ctx.report.num_hubdb_tables_deleted += 1
                continue
            if not ctx.config.hubdb_table_pattern.allowed(table.name):
                ctx.report.report_hubdb_table_filtered(table.name)
                continue
            yield from self._table_dataset(table, index).as_workunits()

    def _foreign_key(
        self, urn: str, column: HubDbColumn, index: HubDbIndex
    ) -> Optional[ForeignKeyConstraintClass]:
        ctx = self.ctx
        if column.type != HubDbColumnType.FOREIGN_ID or column.foreign_table_id is None:
            return None
        foreign_table = index.names_by_id.get(column.foreign_table_id)
        if foreign_table is None or not ctx.config.hubdb_table_pattern.allowed(
            foreign_table
        ):
            return None
        foreign_urn = ctx.urns.hubdb_table(foreign_table)
        foreign_column = (
            index.column_names_by_table_id.get(column.foreign_table_id, {}).get(
                column.foreign_column_id
            )
            if column.foreign_column_id
            else None
        )
        return ForeignKeyConstraintClass(
            name=column.name,
            foreignDataset=foreign_urn,
            sourceFields=[ctx.urns.field(urn, column.name)],
            foreignFields=[
                ctx.urns.field(foreign_urn, foreign_column or HUBDB_ROW_ID_COLUMN)
            ],
        )

    def _table_dataset(self, table: HubDbTable, index: HubDbIndex) -> Dataset:
        ctx = self.ctx
        name = ctx.urns.hubdb_name(table.name)
        urn = ctx.urns.dataset(name)
        columns = [column for column in table.columns if not column.deleted]
        foreign_keys = [
            foreign_key
            for foreign_key in (
                self._foreign_key(urn, column, index) for column in columns
            )
            if foreign_key is not None
        ]
        extra_aspects: List[DatasetProfileClass] = []
        if ctx.config.profiling.enabled and table.row_count is not None:
            extra_aspects.append(record_count_profile(table.row_count, len(columns)))
        creator = table.created_by
        return Dataset(
            parent_container=self.ctx.folder(HubSpotFolder.HUBDB),
            platform=PLATFORM,
            name=name,
            platform_instance=ctx.config.platform_instance,
            env=ctx.config.env,
            display_name=table.label or table.name,
            external_url=ctx.ui_url(UI_HUBDB_TABLE_URL, table_id=table.id),
            custom_properties=HubDbCustomProperties(
                table_id=table.id,
                published=table.published,
                use_for_pages=table.use_for_pages,
                allow_public_api_access=table.allow_public_api_access,
            ).as_dict(),
            created=table.created_at,
            last_modified=table.updated_at,
            subtype=DatasetSubTypes.HUBSPOT_HUBDB_TABLE,
            # The table payload carries the creator's email when HubSpot has it.
            owners=ctx.owners(
                [creator.id] if creator and not creator.email else [],
                [creator.email] if creator else [],
            ),
            schema=build_schema_metadata(
                name, [build_hubdb_field(column) for column in columns], foreign_keys
            ),
            extra_aspects=extra_aspects,
        )
