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

from datahub.ingestion.graph.entity_versioning import is_version_snapshot_marker
from datahub.metadata.schema_classes import MetadataChangeLogClass, SystemMetadataClass
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.filter.filter import Filter
from datahub_actions.pipeline.pipeline_context import PipelineContext


def _marks(system_metadata: SystemMetadataClass | None, urn: str | None) -> bool:
    properties = system_metadata.properties if system_metadata else None
    return is_version_snapshot_marker(properties, urn)


def _is_version_snapshot_mcl(mcl: MetadataChangeLogClass) -> bool:
    """True when the change log is a write to, or a delete of, a version snapshot.

    A hard delete carries the marker only on previousSystemMetadata.
    """
    return _marks(mcl.systemMetadata, mcl.entityUrn) or _marks(
        mcl.previousSystemMetadata, mcl.entityUrn
    )


class VersionSnapshotFilter(Filter):
    """Drops change logs of version snapshots, which are frozen copies of a live entity.

    Built in, not a plugin: every pipeline gets this filter unless its action's
    `applies_to_version_snapshots` returns True.
    The server produces no entity change events for snapshots, so only change logs
    need checking.
    """

    @classmethod
    def create(cls, config: dict, ctx: PipelineContext) -> "Filter":
        return cls()

    def matches(self, event: EventEnvelope) -> bool:
        is_snapshot_change_log = isinstance(
            event.event, MetadataChangeLogClass
        ) and _is_version_snapshot_mcl(event.event)
        return not is_snapshot_change_log
