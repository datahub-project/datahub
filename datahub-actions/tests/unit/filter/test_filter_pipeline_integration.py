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

"""Integration tests for the pipeline filter layer."""

import warnings
from unittest.mock import ANY, MagicMock

from datahub.metadata.schema_classes import MetadataChangeLogClass, SystemMetadataClass
from datahub_actions.event.event_envelope import EventEnvelope
from datahub_actions.event.event_registry import MetadataChangeLogEvent
from datahub_actions.filter.version_snapshot_filter import VersionSnapshotFilter
from datahub_actions.pipeline.pipeline import Pipeline
from datahub_actions.plugin.filter.event_type_filter import EventTypeFilter
from datahub_actions.plugin.transform.filter.filter_transformer import FilterTransformer
from tests.unit.test_helpers import TestAction

# ── helpers ───────────────────────────────────────────────────────────────────


def _base_opts() -> dict:
    return {
        "retry_count": 0,
        "failure_mode": "CONTINUE",
        "failed_events_dir": "/tmp/datahub/test",
    }


# ── set_filters is always called ─────────────────────────────────────────────


def test_only_the_snapshot_filter_when_no_filters_configured():
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = Pipeline.create(config)
    # set_filters no-op on TestEventSource; only the default snapshot filter is present
    assert [type(f) for f in pipeline.filters] == [VersionSnapshotFilter]


def test_filters_list_populated_from_config():
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "filters": [
            {
                "type": "event_type",
                "config": {"filter": {"MetadataChangeLogEvent_v1": {}}},
            }
        ],
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = Pipeline.create(config)
    assert [type(f) for f in pipeline.filters] == [
        EventTypeFilter,
        VersionSnapshotFilter,
    ]


# ── filters run before transformers ──────────────────────────────────────────


def test_filter_blocks_event_transformer_not_called():
    """An event filtered out must never reach the transformer."""

    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "filters": [
            {
                "type": "event_type",
                # Only MCL events pass; source emits MCL + ECE + TestEvent
                "config": {"filter": {"MetadataChangeLogEvent_v1": {}}},
            }
        ],
        "transform": [{"type": "test_transformer"}],
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = Pipeline.create(config)
    pipeline.run()

    # Source emits 3 events: 1 MCL, 1 ECE, 1 TestEvent.
    # Only MCL passes the filter.
    assert pipeline.action.total_event_count == 1  # type: ignore

    # The filter processed all 3 events; 2 were filtered.
    f = pipeline.filters[0]
    filter_stats = pipeline.stats().get_filter_stats(f)
    assert filter_stats.processed_count == 3
    assert filter_stats.filtered_count == 2
    assert filter_stats.exception_count == 0


def test_filter_passes_all_when_no_spec():
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "filters": [
            {
                "type": "event_type",
                "config": {
                    "filter": {
                        "MetadataChangeLogEvent_v1": {},
                        "EntityChangeLogEvent_v1": {},
                        "TestEvent": {},
                    }
                },
            }
        ],
        "transform": [{"type": "test_transformer"}],
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = Pipeline.create(config)
    pipeline.run()
    assert pipeline.action.total_event_count == 3  # type: ignore
    assert pipeline.stats().failed_event_count == 0


# ── deprecated filter section ─────────────────────────────────────────────────


def test_deprecated_filter_section_emits_warning():
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "filter": {"event_type": "MetadataChangeLogEvent_v1"},
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        pipeline = Pipeline.create(config)
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)
    # Legacy filter becomes the first transformer.
    assert len(pipeline.transforms) >= 1
    assert isinstance(pipeline.transforms[0], FilterTransformer)


# ── version snapshots are dropped unless the action applies to them ──────────

_SNAPSHOT_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~v1,PROD)"


def _snapshot_change_log_env() -> EventEnvelope:
    mcl = MetadataChangeLogClass(
        entityType="dataset",
        entityUrn=_SNAPSHOT_URN,
        changeType="UPSERT",
        aspectName="status",
        systemMetadata=SystemMetadataClass(
            properties={"versionSnapshot": _SNAPSHOT_URN}
        ),
    )
    return EventEnvelope(
        "MetadataChangeLogEvent_v1", MetadataChangeLogEvent.from_class(mcl), {}
    )


def _run_with_one_snapshot_event(config: dict) -> Pipeline:
    pipeline = Pipeline.create(config)
    pipeline.source.events = lambda: [_snapshot_change_log_env()]  # type: ignore[method-assign]
    pipeline.run()
    return pipeline


def test_snapshot_change_log_is_acked_but_not_delivered_by_default():
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = _run_with_one_snapshot_event(config)

    assert pipeline.action.total_event_count == 0  # type: ignore
    assert pipeline.source.ack_count == 1  # type: ignore
    snapshot_filter_stats = pipeline.stats().get_filter_stats(pipeline.filters[0])
    assert snapshot_filter_stats.filtered_count == 1


def test_action_that_applies_to_snapshots_receives_their_change_logs(monkeypatch):
    monkeypatch.setattr(TestAction, "applies_to_version_snapshots", lambda self: True)
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = _run_with_one_snapshot_event(config)

    assert pipeline.filters == []
    assert pipeline.action.total_event_count == 1  # type: ignore


def test_action_can_hold_back_the_commit_of_a_dropped_event():
    # A batching action must not let a dropped event commit past events still in its batch.
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = Pipeline.create(config)
    pipeline.source.events = lambda: [_snapshot_change_log_env()]  # type: ignore[method-assign]
    pipeline.source.ack = MagicMock()  # type: ignore[method-assign]
    pipeline.action.on_skipped_event = MagicMock(return_value=False)  # type: ignore[method-assign]

    pipeline.run()

    pipeline.action.on_skipped_event.assert_called_once()
    pipeline.source.ack.assert_called_once_with(ANY, False)


def test_event_a_transformer_drops_goes_to_on_skipped_event():
    config = {
        "name": "test-pipeline",
        "source": {"type": "test_source"},
        "action": {"type": "test_action"},
        "options": _base_opts(),
    }
    pipeline = Pipeline.create(config)
    pipeline.transforms = [MagicMock(transform=MagicMock(return_value=None))]
    pipeline.source.ack = MagicMock()  # type: ignore[method-assign]
    pipeline.action.on_skipped_event = MagicMock(return_value=False)  # type: ignore[method-assign]

    pipeline.run()

    assert (
        pipeline.action.on_skipped_event.call_count == 3
    )  # every event the source emits
    assert pipeline.action.total_event_count == 0  # type: ignore
