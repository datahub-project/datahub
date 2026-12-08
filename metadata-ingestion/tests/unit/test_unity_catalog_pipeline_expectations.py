from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Callable, Dict, List, Optional, Set, Tuple, cast

import pytest

from datahub.emitter.mce_builder import make_dataset_urn, make_ts_millis
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.unity.assertion import (
    EXPECTATION_ASSERTION_TYPE,
    make_expectation_assertion_urn,
)
from datahub.ingestion.source.unity.config import (
    UnityCatalogPipelineExpectationsConfig,
)
from datahub.ingestion.source.unity.pipeline_expectations import (
    UnityCatalogPipelineExpectationsExtractor,
)
from datahub.ingestion.source.unity.proxy_types import TableReference
from datahub.ingestion.source.unity.report import UnityCatalogReport
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionResultSeverityClass,
    AssertionResultTypeClass,
    AssertionRunEventClass,
    DataPlatformInstanceClass,
    DatasetAssertionScopeClass,
)

CATALOG = "cat"
SCHEMA = "sch"
TS = "2026-09-11T00:00:00.000Z"
TS_MILLIS = make_ts_millis(datetime(2026, 9, 11, tzinfo=timezone.utc))


def _dataset_urn(ref: TableReference) -> str:
    # Mirror production gen_dataset_urn, which builds the name from str(ref) so the
    # metastore is part of the URN when include_metastore is enabled.
    return make_dataset_urn("databricks", str(ref), "PROD")


def _expectation(
    name: str, dataset: str, passed: int, failed: int, action: str = "ALLOW"
) -> Dict[str, object]:
    return {
        "name": name,
        "dataset": dataset,
        "passed_records": passed,
        "failed_records": failed,
        "action": action,
    }


def _event(
    update_id: str,
    expectations: List[Dict[str, object]],
    timestamp: str = TS,
    event_type: str = "flow_progress",
) -> Dict[str, object]:
    return {
        "event_type": event_type,
        "timestamp": timestamp,
        "origin": {"update_id": update_id},
        "details": {"flow_progress": {"data_quality": {"expectations": expectations}}},
    }


def _update_event(
    update_id: str, event_type: str, timestamp: str, state: Optional[str] = None
) -> Dict[str, object]:
    event: Dict[str, object] = {
        "event_type": event_type,
        "timestamp": timestamp,
        "origin": {"update_id": update_id},
    }
    if state is not None:
        event["details"] = {"update_progress": {"state": state}}
    return event


def _complete(
    events: List[Dict[str, object]], state: str = "COMPLETED"
) -> List[Dict[str, object]]:
    # Adds each update's terminal update_progress event (stamped at its latest event)
    # and its create_update event (stamped at its earliest), ordered newest first as
    # the event log returns them.
    times: Dict[str, List[str]] = {}
    ranked: List[Tuple[str, int, Dict[str, object]]] = []
    for event in events:
        timestamp = str(event.get("timestamp"))
        ranked.append((timestamp, 1, event))
        origin = event.get("origin")
        if isinstance(origin, dict) and "update_id" in origin:
            times.setdefault(str(origin["update_id"]), []).append(timestamp)
    for uid, stamps in times.items():
        ranked.append(
            (max(stamps), 0, _update_event(uid, "update_progress", max(stamps), state))
        )
        ranked.append(
            (min(stamps), 2, _update_event(uid, "create_update", min(stamps)))
        )
    # Newest first; at the same time the terminal event precedes and the start follows.
    ranked.sort(key=lambda item: item[1])
    ranked.sort(key=lambda item: item[0], reverse=True)
    return [event for _, _, event in ranked]


class _FakeProxy:
    def __init__(
        self,
        events: Optional[List[Dict[str, object]]] = None,
        target: Optional[tuple] = (CATALOG, SCHEMA),
        pipeline_name: str = "my_pipeline",
        list_error: Optional[Exception] = None,
        events_error: Optional[Exception] = None,
        target_error: Optional[Exception] = None,
    ) -> None:
        self._events = events or []
        self._target = target
        self._pipeline = SimpleNamespace(pipeline_id="pid-1", name=pipeline_name)
        self._list_error = list_error
        self._events_error = events_error
        self._target_error = target_error

    def list_pipelines(self) -> List[object]:
        if self._list_error is not None:
            raise self._list_error
        return [self._pipeline]

    def get_pipeline_target(self, pipeline_id: str) -> Optional[tuple]:
        if self._target_error is not None:
            raise self._target_error
        return self._target

    def get_pipeline_events(self, pipeline_id: str) -> List[Dict[str, object]]:
        if self._events_error is not None:
            raise self._events_error
        return self._events


def _extractor(
    proxy: _FakeProxy,
    config: Optional[UnityCatalogPipelineExpectationsConfig] = None,
    metastore: Optional[str] = None,
    resolve_ingested_ref: Optional[
        Callable[[TableReference], Optional[TableReference]]
    ] = None,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    platform_instance: Optional[str] = None,
) -> UnityCatalogPipelineExpectationsExtractor:
    return UnityCatalogPipelineExpectationsExtractor(
        config=config or UnityCatalogPipelineExpectationsConfig(enabled=True),
        report=UnityCatalogReport(),
        proxy=cast(object, proxy),  # type: ignore[arg-type]
        dataset_urn_builder=_dataset_urn,
        metastore=metastore,
        resolve_ingested_ref=resolve_ingested_ref,
        start_time=start_time,
        end_time=end_time,
        platform_instance=platform_instance,
    )


def _entity_urn(workunits: List[MetadataWorkUnit]) -> str:
    info = next(
        wu.metadata.aspect
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, AssertionInfoClass)
    )
    assert isinstance(info, AssertionInfoClass)
    assert info.customAssertion is not None
    assert info.customAssertion.entity is not None
    return info.customAssertion.entity


def _aspect_names(workunits: List[MetadataWorkUnit]) -> List[str]:
    names = []
    for wu in workunits:
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        assert wu.metadata.aspectName is not None
        names.append(wu.metadata.aspectName)
    return names


def _run_events(workunits: List[MetadataWorkUnit]) -> List[AssertionRunEventClass]:
    events = []
    for wu in workunits:
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        if isinstance(wu.metadata.aspect, AssertionRunEventClass):
            events.append(wu.metadata.aspect)
    return events


def _result_types(workunits: List[MetadataWorkUnit]) -> Set[str]:
    types: Set[str] = set()
    for event in _run_events(workunits):
        assert event.result is not None
        types.add(str(event.result.type))
    return types


def test_emits_assertion_and_run_event_per_expectation() -> None:
    events = [
        _event(
            "u1",
            [
                _expectation("valid_id", "orders", passed=100, failed=0),
                _expectation("non_null_amount", "orders", passed=90, failed=10),
            ],
        )
    ]
    extractor = _extractor(_FakeProxy(events=_complete(events)))
    wus = list(extractor.get_workunits())

    names = _aspect_names(wus)
    assert names.count("assertionInfo") == 2
    assert names.count("assertionRunEvent") == 2
    # valid_id passes (0 failed), non_null_amount fails (10 failed).
    assert _result_types(wus) == {
        AssertionResultTypeClass.SUCCESS,
        AssertionResultTypeClass.FAILURE,
    }
    report = extractor.report
    assert report.num_pipelines_scanned == 1
    assert report.num_pipeline_expectations_found == 2
    assert report.num_expectation_assertions_emitted == 2
    assert report.num_expectation_run_events_emitted == 2


def test_info_mcp_is_dataset_row_scope_and_resolves_dataset_urn() -> None:
    events = [_event("u1", [_expectation("valid_id", "orders", 100, 0)])]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    info = next(
        wu.metadata.aspect
        for wu in wus
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, AssertionInfoClass)
    )
    assert isinstance(info, AssertionInfoClass)
    assert info.customAssertion is not None
    assert info.customAssertion.scope == DatasetAssertionScopeClass.DATASET_ROWS
    expected_urn = _dataset_urn(
        TableReference(metastore=None, catalog=CATALOG, schema=SCHEMA, table="orders")
    )
    assert info.customAssertion.entity == expected_urn


def _info(workunits: List[MetadataWorkUnit]) -> AssertionInfoClass:
    info = next(
        wu.metadata.aspect
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, AssertionInfoClass)
    )
    assert isinstance(info, AssertionInfoClass)
    return info


def test_expectation_name_and_action_surface_in_assertion() -> None:
    events = [_event("u1", [_expectation("valid_id", "orders", 100, 5, action="DROP")])]
    info = _info(list(_extractor(_FakeProxy(events=_complete(events))).get_workunits()))
    # The list renders the name from `description`, so it must carry the expectation.
    assert info.description is not None and "valid_id" in info.description
    assert info.customAssertion is not None
    assert info.customAssertion.type == EXPECTATION_ASSERTION_TYPE
    assert info.customProperties.get("action") == "DROP"


@pytest.mark.parametrize(
    "action,failed,expected_severity",
    [
        ("FAIL", 5, AssertionResultSeverityClass.HIGH),
        ("DROP", 5, AssertionResultSeverityClass.HIGH),
        ("ALLOW", 5, AssertionResultSeverityClass.LOW),
        ("FAIL", 0, None),
    ],
)
def test_failure_severity_reflects_action(
    action: str, failed: int, expected_severity: Optional[str]
) -> None:
    events = [_event("u1", [_expectation("chk", "orders", 10, failed, action=action)])]
    run_events = _run_events(
        list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    )
    assert len(run_events) == 1
    assert run_events[0].result is not None
    assert run_events[0].result.severity == expected_severity


def test_fully_qualified_dataset_is_not_reprefixed() -> None:
    # Lakeflow reports the dataset as catalog.schema.table on UC pipelines; the
    # extractor must parse it, not prepend the pipeline target again.
    events = [
        _event("u1", [_expectation("valid_id", "other_cat.other_sch.orders", 100, 0)])
    ]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    info = next(
        wu.metadata.aspect
        for wu in wus
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, AssertionInfoClass)
    )
    assert isinstance(info, AssertionInfoClass)
    assert info.customAssertion is not None
    expected_urn = _dataset_urn(
        TableReference(
            metastore=None, catalog="other_cat", schema="other_sch", table="orders"
        )
    )
    assert info.customAssertion.entity == expected_urn


def test_schema_qualified_dataset_uses_pipeline_catalog() -> None:
    # A schema.table name keeps the pipeline target catalog.
    events = [_event("u1", [_expectation("valid_id", "analytics.orders", 100, 0)])]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    expected = _dataset_urn(
        TableReference(
            metastore=None, catalog=CATALOG, schema="analytics", table="orders"
        )
    )
    assert _entity_urn(wus) == expected


def test_quoted_dot_identifier_is_split_on_unquoted_dots() -> None:
    # A backtick-quoted part containing a dot must not be split inside the quotes.
    events = [
        _event(
            "u1", [_expectation("valid_id", "other_cat.`sch.dotted`.orders", 100, 0)]
        )
    ]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    expected = _dataset_urn(
        TableReference(
            metastore=None, catalog="other_cat", schema="sch.dotted", table="orders"
        )
    )
    assert _entity_urn(wus) == expected


def test_metastore_is_included_in_entity_urn() -> None:
    # With include_metastore on, the assertion must target the metastore-qualified URN.
    events = [_event("u1", [_expectation("valid_id", "orders", 100, 0)])]
    wus = list(
        _extractor(
            _FakeProxy(events=_complete(events)), metastore="ms-1"
        ).get_workunits()
    )
    expected = _dataset_urn(
        TableReference(metastore="ms-1", catalog=CATALOG, schema=SCHEMA, table="orders")
    )
    assert _entity_urn(wus) == expected


def test_disallowed_dataset_is_skipped() -> None:
    # Expectations on a dataset the connector's filters excluded must not produce an
    # assertion (no orphan on an entity that was never ingested).
    events = [
        _event(
            "u1",
            [
                _expectation("valid_id", "orders", 100, 0),
                _expectation("chk", "staging_tmp", 5, 0),
            ],
        )
    ]
    extractor = _extractor(
        _FakeProxy(events=_complete(events)),
        resolve_ingested_ref=lambda ref: None if ref.table == "staging_tmp" else ref,
    )
    wus = list(extractor.get_workunits())
    names = _aspect_names(wus)
    assert names.count("assertionInfo") == 1
    assert _entity_urn(wus) == _dataset_urn(
        TableReference(metastore=None, catalog=CATALOG, schema=SCHEMA, table="orders")
    )
    assert extractor.report.num_pipeline_expectation_datasets_filtered == 1
    assert extractor.report.num_expectation_assertions_emitted == 1


def test_urn_uses_canonical_ingested_ref_casing() -> None:
    # Lakeflow can report a different case than the Unity Catalog API. The URN must be
    # built from the canonical ingested ref, not the event-log casing, so it resolves
    # to the dataset the connector actually published.
    events = [_event("u1", [_expectation("valid_id", "Orders", 100, 0)])]
    canonical = TableReference(
        metastore=None, catalog=CATALOG, schema=SCHEMA, table="orders"
    )
    extractor = _extractor(
        _FakeProxy(events=_complete(events)),
        resolve_ingested_ref=lambda ref: canonical,
    )
    wus = list(extractor.get_workunits())
    assert _entity_urn(wus) == _dataset_urn(canonical)


def test_pipeline_target_error_is_reported_and_skips() -> None:
    # A target lookup failure for one pipeline must be reported, not abort extraction.
    proxy = _FakeProxy(target_error=RuntimeError("permission denied"))
    extractor = _extractor(proxy)
    assert list(extractor.get_workunits()) == []
    assert extractor.report.num_pipelines_scanned == 1
    assert any("target" in w.message.lower() for w in extractor.report.warnings)


def test_malformed_events_do_not_crash_and_only_valid_emitted() -> None:
    # flow_progress events without a data_quality block (pipelines with no
    # expectations) and events without details must be skipped gracefully.
    events: List[Dict[str, object]] = [
        {
            "event_type": "flow_progress",
            "timestamp": TS,
            "origin": {"update_id": "u1"},
            "details": {"flow_progress": {"cluster": {"id": "c"}}},
        },
        {"event_type": "flow_progress", "timestamp": TS, "origin": {"update_id": "u1"}},
        {"event_type": "update_progress", "timestamp": TS},
        _event("u1", [_expectation("valid_id", "orders", 5, 0)]),
    ]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    names = _aspect_names(wus)
    assert names.count("assertionInfo") == 1
    assert names.count("assertionRunEvent") == 1
    assert _result_types(wus) == {AssertionResultTypeClass.SUCCESS}


def test_each_windowed_update_emits_its_own_run_event() -> None:
    # Updates within the window are no longer collapsed to the newest one: each emits a
    # run keyed on its update id, so an update between two ingestions is not dropped.
    # The same expectation across both updates stays a single assertion with two runs.
    events = [
        _event("u2", [_expectation("valid_id", "orders", 200, 0)]),
        _event("u1", [_expectation("valid_id", "orders", 100, 5)]),
    ]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    run_events = _run_events(wus)
    assert {e.runId for e in run_events} == {"u1", "u2"}
    assert len(run_events) == 2
    assert _aspect_names(wus).count("assertionInfo") == 1


def test_updates_outside_the_time_window_are_excluded() -> None:
    # Only updates whose events fall in [start_time, end_time] are considered: a newer
    # event is skipped and the first event older than start_time stops paging.
    events = [
        _event(
            "u3",
            [_expectation("chk", "orders", 1, 0)],
            timestamp="2026-09-20T00:00:00.000Z",
        ),
        _event(
            "u2",
            [_expectation("chk", "orders", 2, 0)],
            timestamp="2026-09-11T00:00:00.000Z",
        ),
        _event(
            "u1",
            [_expectation("chk", "orders", 3, 0)],
            timestamp="2026-09-01T00:00:00.000Z",
        ),
    ]
    extractor = _extractor(
        _FakeProxy(events=_complete(events)),
        start_time=datetime(2026, 9, 10, tzinfo=timezone.utc),
        end_time=datetime(2026, 9, 15, tzinfo=timezone.utc),
    )
    run_events = _run_events(list(extractor.get_workunits()))
    assert {e.runId for e in run_events} == {"u2"}


def test_continuous_update_straddling_window_start_is_skipped() -> None:
    # A continuous pipeline keeps one update_id for its whole lifetime, so its events
    # straddle the window start. The in-window slice is only a partial sum of that
    # long-running update; publishing it keyed on the stable update_id could overwrite
    # an earlier failure with a false pass (the in-window slice here has 0 failures
    # while the earlier, pre-window slice failed). The update must be dropped, not
    # scored.
    events = [
        _update_event("u1", "update_progress", "2026-09-13T00:00:00.000Z", "COMPLETED"),
        _event(
            "u1",
            [_expectation("chk", "orders", 5, 0)],
            timestamp="2026-09-12T00:00:00.000Z",
        ),
        _event(
            "u1",
            [_expectation("chk", "orders", 100, 10)],
            timestamp="2026-09-08T00:00:00.000Z",
        ),
        _update_event("u1", "create_update", "2026-09-07T00:00:00.000Z"),
    ]
    extractor = _extractor(
        _FakeProxy(events=events),
        start_time=datetime(2026, 9, 10, tzinfo=timezone.utc),
        end_time=datetime(2026, 9, 15, tzinfo=timezone.utc),
    )
    wus = list(extractor.get_workunits())
    assert _run_events(wus) == []
    assert _aspect_names(wus).count("assertionInfo") == 0
    assert extractor.report.num_pipeline_partial_updates_skipped == 1
    assert [i.title for i in extractor.report.infos] == ["Pipeline updates not scored"]


def test_update_without_counts_emits_no_false_pass() -> None:
    # Databricks can abort an update (e.g. an expect_or_fail violation) and report the
    # expectation with no failed_records. That is not a zero-failure pass, so it must
    # produce neither an assertion nor a run event.
    events = [
        _event("u1", [{"name": "chk", "dataset": "orders", "passed_records": 5}]),
    ]
    extractor = _extractor(_FakeProxy(events=_complete(events)))
    wus = list(extractor.get_workunits())
    assert _run_events(wus) == []
    assert _aspect_names(wus).count("assertionInfo") == 0
    assert extractor.report.num_pipeline_expectations_without_counts == 1
    assert extractor.report.num_expectation_assertions_emitted == 0


def test_sums_records_across_flow_progress_events_in_update() -> None:
    # A single update emits per-micro-batch snapshots that must be summed.
    events = [
        _event("u1", [_expectation("non_null_amount", "orders", 3, 0)]),
        _event("u1", [_expectation("non_null_amount", "orders", 4, 1)]),
    ]
    wus = list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    run_events = _run_events(wus)
    assert len(run_events) == 1
    assert run_events[0].result is not None
    # 1 failed record total -> FAILURE, actualAggValue == failed_records.
    assert run_events[0].result.type == AssertionResultTypeClass.FAILURE
    assert run_events[0].result.actualAggValue == 1.0
    assert run_events[0].timestampMillis == TS_MILLIS


def test_pipeline_without_uc_target_is_skipped() -> None:
    extractor = _extractor(_FakeProxy(events=[], target=None))
    assert list(extractor.get_workunits()) == []
    assert list(extractor.report.pipelines_without_uc_target) == ["my_pipeline"]


def test_event_read_error_is_reported() -> None:
    proxy = _FakeProxy(events_error=RuntimeError("permission denied"))
    extractor = _extractor(proxy)
    assert list(extractor.get_workunits()) == []
    assert extractor.report.num_pipeline_event_errors == 1


def test_list_pipelines_error_is_reported() -> None:
    proxy = _FakeProxy(list_error=RuntimeError("boom"))
    extractor = _extractor(proxy)
    assert list(extractor.get_workunits()) == []
    assert extractor.report.num_pipelines_scanned == 0


def test_pipeline_pattern_filters_pipelines() -> None:
    config = UnityCatalogPipelineExpectationsConfig(enabled=True)
    config.pipeline_pattern.deny.append("my_pipeline")
    events = [_event("u1", [_expectation("valid_id", "orders", 100, 0)])]
    extractor = _extractor(_FakeProxy(events=_complete(events)), config)
    assert list(extractor.get_workunits()) == []
    assert extractor.report.num_pipelines_scanned == 0


def test_assertion_urn_is_deterministic_and_namespaced() -> None:
    dataset_urn = _dataset_urn(
        TableReference(metastore=None, catalog=CATALOG, schema=SCHEMA, table="orders")
    )
    other = make_dataset_urn("databricks", "cat.sch.other", "PROD")
    assert make_expectation_assertion_urn(
        dataset_urn, "pid-1", "valid_id"
    ) == make_expectation_assertion_urn(dataset_urn, "pid-1", "valid_id")
    assert make_expectation_assertion_urn(
        dataset_urn, "pid-1", "valid_id"
    ) != make_expectation_assertion_urn(dataset_urn, "pid-1", "other_check")
    assert make_expectation_assertion_urn(
        dataset_urn, "pid-1", "valid_id"
    ) != make_expectation_assertion_urn(dataset_urn, "pid-2", "valid_id")
    assert make_expectation_assertion_urn(
        dataset_urn, "pid-1", "valid_id"
    ) != make_expectation_assertion_urn(other, "pid-1", "valid_id")


def _run_window_extractor(
    events: List[Dict[str, object]],
) -> UnityCatalogPipelineExpectationsExtractor:
    return _extractor(
        _FakeProxy(events=events),
        start_time=datetime(2026, 9, 10, tzinfo=timezone.utc),
        end_time=datetime(2026, 9, 15, tzinfo=timezone.utc),
    )


def test_update_still_running_at_end_time_is_not_scored() -> None:
    # Its terminal event lies after end_time, so the in-window batches are a partial
    # count: scoring them could publish a pass that later batches contradict.
    events = [
        _update_event("u1", "update_progress", "2026-09-16T00:00:00.000Z", "FAILED"),
        _event(
            "u1",
            [_expectation("chk", "orders", 5, 0)],
            timestamp="2026-09-14T00:00:00.000Z",
        ),
        _update_event("u1", "create_update", "2026-09-13T00:00:00.000Z"),
    ]
    extractor = _run_window_extractor(events)
    assert _run_events(list(extractor.get_workunits())) == []
    assert extractor.report.num_pipeline_partial_updates_skipped == 1


def test_update_without_terminal_event_is_not_scored() -> None:
    # A continuous pipeline's update never finishes inside a window.
    events = [
        _event("u1", [_expectation("chk", "orders", 5, 0)]),
        _update_event("u1", "create_update", TS),
    ]
    extractor = _extractor(_FakeProxy(events=events))
    assert _run_events(list(extractor.get_workunits())) == []
    assert extractor.report.num_pipeline_partial_updates_skipped == 1


@pytest.mark.parametrize("state", ["FAILED", "CANCELED"])
def test_failed_update_publishes_recorded_failures_only(state: str) -> None:
    # The update stopped early, so a zero count is not a pass, but failures it did
    # record are real. The second expectation mixes a counted batch with an
    # uncounted one, as an expect_or_fail abort can.
    events = [
        _event(
            "u1",
            [
                _expectation("violated", "orders", 3, 2),
                {"name": "aborted", "dataset": "orders", "passed_records": 4},
            ],
        ),
        _event(
            "u1",
            [
                _expectation("violated", "orders", 3, 0),
                _expectation("aborted", "orders", 5, 0),
            ],
        ),
    ]
    extractor = _extractor(_FakeProxy(events=_complete(events, state=state)))
    run_events = _run_events(list(extractor.get_workunits()))
    assert len(run_events) == 1
    assert run_events[0].result is not None
    assert run_events[0].result.type == AssertionResultTypeClass.FAILURE
    assert run_events[0].result.actualAggValue == 2.0
    assert extractor.report.num_pipeline_expectations_inconclusive == 1


def test_unparseable_count_is_not_read_as_a_pass() -> None:
    events = [
        _event(
            "u1",
            [
                {
                    "name": "chk",
                    "dataset": "orders",
                    "passed_records": 5,
                    "failed_records": "1.5",
                }
            ],
        )
    ]
    extractor = _extractor(_FakeProxy(events=_complete(events)))
    assert _run_events(list(extractor.get_workunits())) == []
    assert extractor.report.num_pipeline_expectation_counts_unparseable == 1


def test_whole_number_counts_in_other_forms_are_read() -> None:
    events = [
        _event(
            "u1",
            [
                {
                    "name": "chk",
                    "dataset": "orders",
                    "passed_records": "5",
                    "failed_records": "1.0",
                }
            ],
        )
    ]
    run_events = _run_events(
        list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    )
    assert len(run_events) == 1
    assert run_events[0].result is not None
    assert run_events[0].result.actualAggValue == 1.0
    assert run_events[0].result.nativeResults == {
        "failed_records": "1",
        "passed_records": "5",
        "update_state": "COMPLETED",
    }


def test_missing_passed_count_is_left_out_of_native_results() -> None:
    events = [
        _event("u1", [{"name": "chk", "dataset": "orders", "failed_records": 0}]),
    ]
    run_events = _run_events(
        list(_extractor(_FakeProxy(events=_complete(events))).get_workunits())
    )
    assert run_events[0].result is not None
    assert run_events[0].result.nativeResults == {
        "failed_records": "0",
        "update_state": "COMPLETED",
    }


@pytest.mark.parametrize(
    "timestamp",
    [
        "2026-09-11T00:00:00.1Z",
        "2026-09-11T00:00:00.1000Z",
        "2026-09-11T00:00:00.100+0000",
        "2026-09-11T01:00:00.100+01:00",
    ],
)
def test_timestamps_with_any_precision_or_offset_are_read(timestamp: str) -> None:
    # fromisoformat before Python 3.11 rejects these; an unread time would bypass the
    # window and stamp the run with the wrong time.
    events = [
        _update_event("u1", "update_progress", timestamp, "COMPLETED"),
        _event("u1", [_expectation("chk", "orders", 1, 0)], timestamp=timestamp),
        _update_event("u1", "create_update", timestamp),
    ]
    extractor = _extractor(_FakeProxy(events=events))
    run_events = _run_events(list(extractor.get_workunits()))
    assert [e.timestampMillis for e in run_events] == [TS_MILLIS + 100]
    assert extractor.report.num_pipeline_event_timestamps_unparseable == 0


def test_run_is_stamped_with_the_update_end_so_reingestion_rewrites_it() -> None:
    # assertionRunEvent is keyed on its timestamp, so the run must carry the update's
    # terminal time, not that of its latest micro-batch.
    events = [
        _update_event("u1", "update_progress", "2026-09-12T00:00:00.000Z", "COMPLETED"),
        _event(
            "u1",
            [_expectation("chk", "orders", 1, 0)],
            timestamp="2026-09-11T12:00:00.000Z",
        ),
        _update_event("u1", "create_update", "2026-09-11T00:00:00.000Z"),
    ]
    run_events = _run_events(list(_run_window_extractor(events).get_workunits()))
    assert [e.timestampMillis for e in run_events] == [
        make_ts_millis(datetime(2026, 9, 12, tzinfo=timezone.utc))
    ]


def test_unparseable_event_leaves_its_update_unscored() -> None:
    # A micro-batch that cannot be read may hold the failures, so the update is skipped.
    events: List[Dict[str, object]] = [
        {
            "event_type": "flow_progress",
            "timestamp": TS,
            "origin": {"update_id": "u1"},
            "details": {"flow_progress": {"data_quality": {"expectations": "bad"}}},
        },
        _event("u1", [_expectation("chk", "orders", 1, 0)]),
    ]
    extractor = _extractor(_FakeProxy(events=_complete(events)))
    assert _run_events(list(extractor.get_workunits())) == []
    assert extractor.report.num_pipeline_events_unparseable == 1
    assert extractor.report.num_pipeline_updates_unparseable == 1


def test_workunits_are_not_primary_and_carry_platform_instance() -> None:
    events = [_event("u1", [_expectation("chk", "orders", 1, 0)])]
    wus = list(
        _extractor(
            _FakeProxy(events=_complete(events)), platform_instance="my_workspace"
        ).get_workunits()
    )
    assert _aspect_names(wus) == [
        "assertionInfo",
        "dataPlatformInstance",
        "assertionRunEvent",
    ]
    assert all(not wu.is_primary_source for wu in wus)
    instance = wus[1].metadata
    assert isinstance(instance, MetadataChangeProposalWrapper)
    assert isinstance(instance.aspect, DataPlatformInstanceClass)
    assert instance.aspect.instance == (
        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:databricks,my_workspace)"
    )
