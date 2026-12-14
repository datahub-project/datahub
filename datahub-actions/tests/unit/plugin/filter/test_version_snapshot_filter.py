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

from typing import Dict, Optional

from datahub.metadata.schema_classes import MetadataChangeLogClass, SystemMetadataClass
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.event.event_registry import MetadataChangeLogEvent
from datahub_actions.plugin.filter.version_snapshot_filter import VersionSnapshotFilter
from tests.unit.test_helpers import entity_change_event_env

_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~v1,PROD)"
_OTHER_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)"


def _system_metadata(properties: Optional[Dict[str, str]]) -> SystemMetadataClass:
    return SystemMetadataClass(properties=properties)


def _mcl_env(
    system_metadata: Optional[SystemMetadataClass] = None,
    previous_system_metadata: Optional[SystemMetadataClass] = None,
) -> EventEnvelope:
    mcl = MetadataChangeLogClass(
        entityType="dataset",
        entityUrn=_URN,
        changeType="UPSERT",
        aspectName="status",
        systemMetadata=system_metadata,
        previousSystemMetadata=previous_system_metadata,
    )
    return EventEnvelope(
        "MetadataChangeLogEvent_v1", MetadataChangeLogEvent.from_class(mcl), {}
    )


def _passes(env: EventEnvelope) -> bool:
    return VersionSnapshotFilter().matches(env)


def test_drops_change_log_marked_with_its_own_urn() -> None:
    assert not _passes(_mcl_env(_system_metadata({"versionSnapshot": _URN})))


def test_drops_snapshot_delete_marked_only_on_previous_system_metadata() -> None:
    assert not _passes(
        _mcl_env(
            _system_metadata(None),
            previous_system_metadata=_system_metadata({"versionSnapshot": _URN}),
        )
    )


def test_passes_unmarked_change_log() -> None:
    assert _passes(_mcl_env())
    assert _passes(_mcl_env(_system_metadata({"other": "x"})))


def test_passes_marker_naming_another_urn() -> None:
    # Side effects copy a snapshot's system metadata onto writes to the live entity.
    assert _passes(
        _mcl_env(
            _system_metadata({"versionSnapshot": _OTHER_URN}),
            previous_system_metadata=_system_metadata({"versionSnapshot": _OTHER_URN}),
        )
    )


def test_passes_events_that_are_not_change_logs() -> None:
    assert _passes(entity_change_event_env)
