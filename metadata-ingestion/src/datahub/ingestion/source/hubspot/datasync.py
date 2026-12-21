from typing import Dict, Iterable, List, Optional, Set, Tuple

from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.hubspot.client import HubSpotAuthError
from datahub.ingestion.source.hubspot.config import HubSpotDataSyncAccountConfig
from datahub.ingestion.source.hubspot.constants import (
    CONTEXT_DATA_SYNC_ACCOUNT,
    CONTEXT_DATA_SYNC_CONNECTION,
    DATA_SYNC_ACCOUNT_NOT_MAPPED,
    DATA_SYNC_CONNECTION_NOT_READ,
    DATA_SYNC_DIRECTION_UNKNOWN,
    DATA_SYNC_MAPPING_ENABLED,
    TRANSFORM_DATA_SYNC,
    DataSyncDirection,
    ReportSeverity,
)
from datahub.ingestion.source.hubspot.context import FAMILY_ERRORS, HubSpotRunContext
from datahub.ingestion.source.hubspot.models import (
    DataSyncAccount,
    DataSyncConnection,
    DataSyncFieldMapping,
    ObjectState,
)
from datahub.ingestion.source.hubspot.utils import data_sync_account_key, field_lineage
from datahub.metadata.schema_classes import (
    DatasetLineageTypeClass,
    FineGrainedLineageClass,
    UpstreamClass,
)
from datahub.specific.dataset import DatasetPatchBuilder


class DataSyncExtractor:
    # Runs before objects are emitted: lineage into HubSpot lands on the objects as
    # their upstreams. Lineage out of HubSpot is patched onto the app's datasets, which
    # another source owns, so their stored lineage is kept and stale-entity removal
    # never sees them.
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx
        self._upstreams: Dict[str, Dict[str, UpstreamClass]] = {}
        self._fine_grained: Dict[str, List[FineGrainedLineageClass]] = {}
        self._downstreams: Dict[str, DatasetPatchBuilder] = {}
        self._unmapped_accounts: Set[str] = set()
        self._platforms = {
            data_sync_account_key(key): platform
            for key, platform in ctx.config.data_sync_accounts.items()
        }
        # False once a connection's field mappings could not be read, so the objects
        # keep their stored lineage instead of losing that connection's edges.
        self.complete = True

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        ctx = self.ctx
        accounts = {
            account.id: account for account in ctx.client.get_data_sync_accounts()
        }
        for connection in ctx.client.get_data_sync_connections():
            ctx.report.num_data_sync_connections_scanned += 1
            self._read_connection(connection, accounts.get(connection.account_id))

        # Applied only once every connection is read: an object's upstream lineage
        # replaces the stored one, so a partial set would drop edges.
        if self.complete:
            for type_id, upstreams in self._upstreams.items():
                state = ctx.objects_by_type_id[type_id]
                state.upstreams.extend(upstreams.values())
                state.fine_grained.extend(self._fine_grained.get(type_id, []))
        for patch in self._downstreams.values():
            for mcp in patch.build():
                yield MetadataWorkUnit(
                    id=MetadataWorkUnit.generate_workunit_id(mcp),
                    mcp_raw=mcp,
                    is_primary_source=False,
                )

    def _read_connection(
        self, connection: DataSyncConnection, account: Optional[DataSyncAccount]
    ) -> None:
        ctx = self.ctx
        # Connections of objects this run does not emit are skipped before the account
        # is looked up, so a filtered object never warns about its account.
        state = ctx.object_state(connection.object_type_id)
        if state is None or not connection.remote_object_type:
            ctx.report.num_data_sync_connections_skipped += 1
            return
        direction = self._direction(connection)
        platform = self._account_platform(connection.account_id, account)
        if platform is None or direction is None:
            ctx.report.num_data_sync_connections_skipped += 1
            return
        mappings = self._field_mappings(connection)
        if mappings is None:
            ctx.report.num_data_sync_connections_skipped += 1
            return

        object_urn = ctx.object_urn(state)
        remote_urn = make_dataset_urn_with_platform_instance(
            platform=platform.platform,
            name=connection.remote_object_type,
            platform_instance=platform.platform_instance,
            env=platform.env or ctx.config.env,
        )
        inbound, outbound = self._field_lineage(
            state, object_urn, remote_urn, mappings, direction
        )

        type_id = state.object_type.object_type_id
        if direction.into_hubspot():
            self._upstreams.setdefault(type_id, {})[remote_urn] = UpstreamClass(
                dataset=remote_urn, type=DatasetLineageTypeClass.COPY
            )
            self._fine_grained.setdefault(type_id, []).extend(inbound)
        if direction.out_of_hubspot():
            patch = self._downstreams.setdefault(
                remote_urn, DatasetPatchBuilder(remote_urn)
            )
            patch.add_upstream_lineage(
                UpstreamClass(dataset=object_urn, type=DatasetLineageTypeClass.COPY)
            )
            for lineage in outbound:
                patch.add_fine_grained_lineage(lineage)

    def _field_mappings(
        self, connection: DataSyncConnection
    ) -> Optional[List[DataSyncFieldMapping]]:
        try:
            return list(self.ctx.client.get_data_sync_field_mappings(connection.id))
        except HubSpotAuthError:
            raise
        except FAMILY_ERRORS as e:
            self.complete = False
            self.ctx.report_entry(
                DATA_SYNC_CONNECTION_NOT_READ,
                ReportSeverity.FAILURE,
                e,
                CONTEXT_DATA_SYNC_CONNECTION.format(connection_id=connection.id),
            )
            return None

    def _direction(self, connection: DataSyncConnection) -> Optional[DataSyncDirection]:
        direction = sync_direction(connection.direction)
        if direction is None:
            self.ctx.report.warning(
                title=DATA_SYNC_DIRECTION_UNKNOWN.title,
                message=DATA_SYNC_DIRECTION_UNKNOWN.message,
                context=CONTEXT_DATA_SYNC_CONNECTION.format(
                    connection_id=connection.id
                ),
            )
        return direction

    def _field_lineage(
        self,
        state: ObjectState,
        object_urn: str,
        remote_urn: str,
        mappings: List[DataSyncFieldMapping],
        direction: DataSyncDirection,
    ) -> Tuple[List[FineGrainedLineageClass], List[FineGrainedLineageClass]]:
        ctx = self.ctx
        inbound: List[FineGrainedLineageClass] = []
        outbound: List[FineGrainedLineageClass] = []
        names = state.field_names()
        for mapping in mappings:
            ctx.report.num_data_sync_field_mappings_scanned += 1
            property_name = mapping.hubspot_field.crm_property
            remote_field = mapping.remote_field.upstream_field_id
            field_direction = field_mapping_direction(mapping, direction)
            if (
                property_name not in names
                or remote_field is None
                or field_direction is None
            ):
                ctx.report.num_data_sync_field_mappings_skipped += 1
                continue
            property_field = ctx.urns.field(object_urn, property_name)
            remote = ctx.urns.field(remote_urn, remote_field)
            if field_direction.into_hubspot():
                inbound.append(
                    field_lineage(
                        [remote],
                        [property_field],
                        transform_operation=TRANSFORM_DATA_SYNC,
                    )
                )
            if field_direction.out_of_hubspot():
                outbound.append(
                    field_lineage(
                        [property_field],
                        [remote],
                        transform_operation=TRANSFORM_DATA_SYNC,
                    )
                )
        return inbound, outbound

    def _account_platform(
        self, account_id: str, account: Optional[DataSyncAccount]
    ) -> Optional[HubSpotDataSyncAccountConfig]:
        identifier = account.account_identifier if account else None
        platform = self._platforms.get(data_sync_account_key(account_id)) or (
            self._platforms.get(data_sync_account_key(identifier))
            if identifier
            else None
        )
        if platform is None and account_id not in self._unmapped_accounts:
            self._unmapped_accounts.add(account_id)
            self.ctx.report.num_data_sync_accounts_unmapped += 1
            self.ctx.report.warning(
                title=DATA_SYNC_ACCOUNT_NOT_MAPPED.title,
                message=DATA_SYNC_ACCOUNT_NOT_MAPPED.message,
                context=CONTEXT_DATA_SYNC_ACCOUNT.format(
                    account_id=account_id, account=identifier
                ),
            )
        return platform


def sync_direction(value: Optional[str]) -> Optional[DataSyncDirection]:
    try:
        return DataSyncDirection(value.upper()) if value else None
    except ValueError:
        return None


def field_mapping_direction(
    mapping: DataSyncFieldMapping, connection: DataSyncDirection
) -> Optional[DataSyncDirection]:
    # A field syncs only as far as its connection does: a two-way field on a one-way
    # connection moves data in the connection's direction alone.
    if mapping.status and mapping.status.upper() != DATA_SYNC_MAPPING_ENABLED:
        return None
    field = sync_direction(mapping.direction) if mapping.direction else connection
    if field is None:
        return None
    if field == connection or connection == DataSyncDirection.TWO_WAY:
        return field
    if field == DataSyncDirection.TWO_WAY:
        return connection
    return None
