import json
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence
from urllib.parse import quote

from azure.core.credentials import TokenCredential
from azure.core.exceptions import AzureError, HttpResponseError
from azure.monitor.query import LogsQueryClient, LogsQueryStatus
from pydantic import BaseModel

from datahub.emitter.mce_builder import make_user_urn
from datahub.ingestion.source.azure.abs_blob_location import parse_blob_location
from datahub.ingestion.source.azure.abs_log_analytics_constants import (
    LAST_WRITER_QUERY,
    LOOKUP_BATCH_SIZE,
    WRITE_OPERATIONS,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    ModifiedBy,
    StoredObject,
)
from datahub.ingestion.source.data_lake_common.unstructured.modified_by import (
    ModifiedByLookupError,
)


class LastWriteRow(BaseModel):
    object_key: str
    time_generated: Optional[datetime] = None
    requester_upn: Optional[str] = None
    requester_app_id: Optional[str] = None
    requester_object_id: Optional[str] = None
    authentication_type: Optional[str] = None

    def modified_by(self) -> Optional[ModifiedBy]:
        modified_at = self.time_generated
        if modified_at is not None and modified_at.tzinfo is None:
            modified_at = modified_at.replace(tzinfo=timezone.utc)
        if self.requester_upn:
            return ModifiedBy(
                actor=self.requester_upn,
                actor_urn=make_user_urn(self.requester_upn),
                modified_at=modified_at,
            )
        # A service principal or managed identity, or no identity at all (account
        # key, SAS): name what wrote it without inventing a DataHub user.
        actor = (
            self.requester_app_id
            or self.requester_object_id
            or self.authentication_type
        )
        return ModifiedBy(actor=actor, modified_at=modified_at) if actor else None


def object_keys(obj: StoredObject) -> List[str]:
    """The ObjectKey forms StorageBlobLogs may record for a file: the stored blob
    name and its URL-encoded form. Built from the blob name rather than parsed
    out of the URI, so names with `?` or `#` keep them."""
    location = parse_blob_location(obj.uri)
    prefix = f"/{location.account}/{location.container}/"
    plain = prefix + obj.key
    encoded = prefix + quote(obj.key)
    return [plain] if plain == encoded else [plain, encoded]


def last_writer_query(account: str, keys: Sequence[str]) -> str:
    return LAST_WRITER_QUERY.format(
        account=json.dumps(account),
        operations=json.dumps(sorted(WRITE_OPERATIONS)),
        keys=json.dumps(list(keys)),
    )


class AbsLogAnalyticsLookup:
    """Who last wrote each file, from the StorageBlobLogs table that a storage
    account's diagnostic settings send to a Log Analytics workspace."""

    def __init__(
        self,
        credential: TokenCredential,
        workspace_id: str,
        lookback_days: int,
    ) -> None:
        self.client = LogsQueryClient(credential)
        self.workspace_id = workspace_id
        self.lookback = timedelta(days=lookback_days)

    def _query(self, account: str, keys: Sequence[str]) -> List[LastWriteRow]:
        try:
            response = self.client.query_workspace(
                self.workspace_id,
                last_writer_query(account, keys),
                timespan=self.lookback,
            )
        except HttpResponseError as e:
            raise ModifiedByLookupError(
                f"Log Analytics workspace {self.workspace_id} could not be "
                f"queried: {e.message}"
            ) from e
        except AzureError as e:
            # Transport and sign-in failures: no answer at all from the workspace.
            raise ModifiedByLookupError(
                f"Log Analytics workspace {self.workspace_id} could not be "
                f"reached: {type(e).__name__}"
            ) from e
        if response.status != LogsQueryStatus.SUCCESS:
            # A partial answer would leave some files without a writer for no
            # stated reason, so it is reported instead.
            raise ModifiedByLookupError(
                f"Log Analytics returned a partial result: {response.partial_error}"
            )
        rows: List[LastWriteRow] = []
        for table in response.tables:
            for row in table.rows:
                record = dict(zip(table.columns, row, strict=True))
                rows.append(
                    LastWriteRow(
                        object_key=record["ObjectKey"],
                        time_generated=record.get("TimeGenerated"),
                        requester_upn=record.get("RequesterUpn") or None,
                        requester_app_id=record.get("RequesterAppId") or None,
                        requester_object_id=record.get("RequesterObjectId") or None,
                        authentication_type=record.get("AuthenticationType") or None,
                    )
                )
        return rows

    def lookup(self, objects: Sequence[StoredObject]) -> Dict[str, ModifiedBy]:
        uri_by_key: Dict[str, str] = {}
        for obj in objects:
            for key in object_keys(obj):
                uri_by_key[key] = obj.uri
        if not uri_by_key:
            return {}
        account = parse_blob_location(objects[0].uri).account
        keys = list(uri_by_key)
        writers: Dict[str, ModifiedBy] = {}
        for start in range(0, len(keys), LOOKUP_BATCH_SIZE):
            for row in self._query(account, keys[start : start + LOOKUP_BATCH_SIZE]):
                writer = row.modified_by()
                uri = uri_by_key.get(row.object_key)
                if writer is None or uri is None:
                    continue
                known = writers.get(uri)
                if known is None or (
                    writer.modified_at
                    and known.modified_at
                    and writer.modified_at > known.modified_at
                ):
                    writers[uri] = writer
        return writers
