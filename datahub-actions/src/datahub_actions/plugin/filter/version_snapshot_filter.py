# Copyright 2021 Acryl Data, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from typing import Optional

from datahub.metadata.schema_classes import MetadataChangeLogClass, SystemMetadataClass
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.filter.filter import Filter
from datahub_actions.pipeline.pipeline_context import PipelineContext

# systemMetadata.properties key that the server sets to a version snapshot's own urn.
VERSION_SNAPSHOT_MARKER = "versionSnapshot"


def _marks_urn(system_metadata: Optional[SystemMetadataClass], urn: str) -> bool:
    if system_metadata is None or not system_metadata.properties:
        return False
    return system_metadata.properties.get(VERSION_SNAPSHOT_MARKER) == urn


def is_version_snapshot_mcl(mcl: MetadataChangeLogClass) -> bool:
    """True when the change log is a write to, or a delete of, a version snapshot.

    Only a marker naming the event's own urn counts: side effects can copy the
    marker onto writes to other entities. A hard delete carries the marker only on
    previousSystemMetadata.
    """
    urn = mcl.entityUrn
    if not urn:
        return False
    return _marks_urn(mcl.systemMetadata, urn) or _marks_urn(
        mcl.previousSystemMetadata, urn
    )


class VersionSnapshotFilter(Filter):
    """Drops change logs of version snapshots, which are frozen copies of a live entity.

    Every pipeline gets this filter unless it sets `include_version_snapshots: true`.
    The server produces no entity change events for snapshots, so only change logs
    need checking.
    """

    @classmethod
    def create(cls, config: dict, ctx: PipelineContext) -> "Filter":
        return cls()

    def matches(self, event: EventEnvelope) -> bool:
        is_snapshot_change_log = isinstance(
            event.event, MetadataChangeLogClass
        ) and is_version_snapshot_mcl(event.event)
        return not is_snapshot_change_log
