from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Optional, Sequence, cast

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.unity.assertion import (
    COMMIT_FRESHNESS_CHECK,
    DAILY_ROW_COUNT_CHECK,
    DATA_QUALITY_MONITORING_ASSERTION_TYPE,
    TOTAL_ROW_COUNT_CHECK,
    CheckRun,
    build_assertion_info_mcp,
    build_assertion_run_event_mcp,
    make_dq_assertion_urn,
    map_status_to_result_type,
)
from datahub.ingestion.source.unity.config import UnityCatalogDataQualityConfig
from datahub.ingestion.source.unity.data_quality import (
    RESULTS_TABLE,
    UnityCatalogDataQualityExtractor,
)
from datahub.ingestion.source.unity.proxy_types import TableReference
from datahub.ingestion.source.unity.report import UnityCatalogReport
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionResultTypeClass,
    AssertionRunEventClass,
    AssertionStdOperatorClass,
    DataPlatformInstanceClass,
    DatasetAssertionScopeClass,
)

FROZEN_END = datetime(2026, 9, 12, tzinfo=timezone.utc)
SCAN_TIME = datetime(2026, 9, 11, 6, tzinfo=timezone.utc)


def _ref() -> TableReference:
    return TableReference(metastore=None, catalog="cat", schema="sch", table="tbl")


def _dataset_urn(ref: TableReference) -> str:
    return make_dataset_urn("databricks", ref.qualified_table_name, "PROD")


def _tables(table_id: str = "table-uuid") -> Dict[str, TableReference]:
    return {table_id: _ref()}


class _FakeRow:
    def __init__(self, data: Dict[str, object]) -> None:
        self._data = data

    def asDict(self) -> Dict[str, object]:
        return self._data


class _FakeProxy:
    def __init__(
        self,
        rows: Optional[List[Dict[str, object]]] = None,
        query_error: Optional[Exception] = None,
    ) -> None:
        self._rows = rows or []
        self._query_error = query_error
        self.queries: List[str] = []
        self.params: List[Sequence[Any]] = []

    def stream_sql_query_or_raise(
        self, query: str, params: Sequence[Any] = ()
    ) -> Iterator[_FakeRow]:
        self.queries.append(query)
        self.params.append(params)
        return self._stream()

    def _stream(self) -> Iterator[_FakeRow]:
        # Like the real generator, the error surfaces on first iteration.
        if self._query_error is not None:
            raise self._query_error
        for r in self._rows:
            yield _FakeRow(r)


def _extractor(proxy: _FakeProxy) -> UnityCatalogDataQualityExtractor:
    return UnityCatalogDataQualityExtractor(
        config=UnityCatalogDataQualityConfig(enabled=True),
        report=UnityCatalogReport(),
        proxy=proxy,  # type: ignore[arg-type]
        dataset_urn_builder=_dataset_urn,
        end_time=FROZEN_END,
        platform_instance="my_instance",
    )


def _scan_row(
    *,
    table_id: str = "table-uuid",
    event_time: object = SCAN_TIME,
    commit_freshness_status: Optional[str] = "Healthy",
    daily_row_count_status: Optional[str] = "Unhealthy",
    total_row_count_status: Optional[str] = "Healthy",
    commit_freshness_error_code: Optional[str] = None,
) -> Dict[str, object]:
    return {
        "table_id": table_id,
        "event_time": event_time,
        "commit_freshness_status": commit_freshness_status,
        "commit_freshness_error_code": commit_freshness_error_code,
        "commit_freshness_last_value": datetime(2026, 9, 11, 5, tzinfo=timezone.utc),
        "commit_freshness_predicted_value": datetime(
            2026, 9, 11, 5, 30, tzinfo=timezone.utc
        ),
        "daily_row_count_status": daily_row_count_status,
        "daily_row_count_error_code": None,
        "daily_row_count_last_value": 500,
        "daily_row_count_min_predicted_value": 10,
        "daily_row_count_max_predicted_value": 1000,
        "total_row_count_status": total_row_count_status,
        "total_row_count_error_code": None,
        "total_row_count_last_value": 12000,
        "total_row_count_min_predicted_value": 11000,
        "total_row_count_max_predicted_value": 13000,
    }


def test_status_mapping_uses_databricks_verdict() -> None:
    assert (
        map_status_to_result_type("Healthy", None) == AssertionResultTypeClass.SUCCESS
    )
    assert (
        map_status_to_result_type("Unhealthy", None) == AssertionResultTypeClass.FAILURE
    )
    assert map_status_to_result_type("Error", None) == AssertionResultTypeClass.ERROR
    # Any error_code means the check did not evaluate cleanly, whatever the status.
    assert (
        map_status_to_result_type("Training", "FAILED_TO_FIT_MODEL")
        == AssertionResultTypeClass.ERROR
    )
    assert (
        map_status_to_result_type("Healthy", "SOME_NEW_ERROR")
        == AssertionResultTypeClass.ERROR
    )
    # Not a pass/fail verdict -> no run event.
    assert map_status_to_result_type("Training", None) is None
    assert map_status_to_result_type("Unknown", None) is None
    assert map_status_to_result_type(None, None) is None


def test_assertion_urn_is_per_dataset_and_per_check() -> None:
    dataset_urn = _dataset_urn(_ref())
    other = make_dataset_urn("databricks", "cat.sch.other", "PROD")
    freshness = make_dq_assertion_urn(dataset_urn, COMMIT_FRESHNESS_CHECK.key)
    assert freshness == make_dq_assertion_urn(dataset_urn, COMMIT_FRESHNESS_CHECK.key)
    assert freshness != make_dq_assertion_urn(dataset_urn, DAILY_ROW_COUNT_CHECK.key)
    # Different dataset URNs (so different workspaces) cannot collide.
    assert freshness != make_dq_assertion_urn(other, COMMIT_FRESHNESS_CHECK.key)


def test_build_info_mcp_is_native_and_fixed_title() -> None:
    dataset_urn = _dataset_urn(_ref())
    urn = make_dq_assertion_urn(dataset_urn, DAILY_ROW_COUNT_CHECK.key)
    info = build_assertion_info_mcp(DAILY_ROW_COUNT_CHECK, urn, dataset_urn).aspect
    assert isinstance(info, AssertionInfoClass)
    assert info.description == DAILY_ROW_COUNT_CHECK.title
    assert info.source is not None and info.source.type == "EXTERNAL"
    ca = info.customAssertion
    assert ca is not None
    assert ca.type == DATA_QUALITY_MONITORING_ASSERTION_TYPE
    assert ca.entity == dataset_urn
    assert ca.operator == AssertionStdOperatorClass._NATIVE_
    assert ca.nativeType == "daily_row_count"
    assert ca.scope == DatasetAssertionScopeClass.DATASET_ROWS
    # Predicted bounds change per scan, so they must not be on the definition.
    assert ca.parameters is None


def test_build_run_event_row_count_vs_freshness_shape() -> None:
    dataset_urn = _dataset_urn(_ref())
    urn = "urn:li:assertion:x"
    row_count = build_assertion_run_event_mcp(
        CheckRun(
            result_type=AssertionResultTypeClass.FAILURE,
            timestamp_millis=1,
            run_id="1",
            actual_agg_value=500.0,
            native_results={"min_predicted_value": "10", "max_predicted_value": "1000"},
        ),
        urn,
        dataset_urn,
    ).aspect
    assert isinstance(row_count, AssertionRunEventClass)
    assert row_count.result is not None
    assert row_count.result.actualAggValue == 500.0
    assert row_count.result.nativeResults == {
        "min_predicted_value": "10",
        "max_predicted_value": "1000",
    }

    freshness = build_assertion_run_event_mcp(
        CheckRun(
            result_type=AssertionResultTypeClass.SUCCESS,
            timestamp_millis=1,
            run_id="1",
            actual_agg_value=None,
            native_results={"last_value": "t0", "predicted_value": "t1"},
        ),
        urn,
        dataset_urn,
    ).aspect
    assert isinstance(freshness, AssertionRunEventClass)
    assert freshness.result is not None
    # Freshness values are timestamps -> nativeResults, never actualAggValue.
    assert freshness.result.actualAggValue is None
    assert "predicted_value" in (freshness.result.nativeResults or {})


def _by_assertion(
    workunits: List[MetadataWorkUnit],
) -> Dict[str, Dict[str, object]]:
    """Group emitted aspects by assertion URN -> {info, runs:[...]}"""
    grouped: Dict[str, Dict[str, object]] = {}
    for wu in workunits:
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        urn = wu.metadata.entityUrn
        assert urn is not None
        entry = grouped.setdefault(urn, {"info": None, "runs": []})
        aspect = wu.metadata.aspect
        if isinstance(aspect, AssertionInfoClass):
            entry["info"] = aspect
        elif isinstance(aspect, AssertionRunEventClass):
            cast(List[AssertionRunEventClass], entry["runs"]).append(aspect)
    return grouped


def test_extractor_emits_three_checks_with_real_verdicts() -> None:
    proxy = _FakeProxy(rows=[_scan_row()])
    extractor = _extractor(proxy)
    wus = list(extractor.get_workunits(_tables()))
    grouped = _by_assertion(wus)

    dataset_urn = _dataset_urn(_ref())
    expected = [
        (COMMIT_FRESHNESS_CHECK, AssertionResultTypeClass.SUCCESS),
        (DAILY_ROW_COUNT_CHECK, AssertionResultTypeClass.FAILURE),
        (TOTAL_ROW_COUNT_CHECK, AssertionResultTypeClass.SUCCESS),
    ]
    for spec, result_type in expected:
        urn = make_dq_assertion_urn(dataset_urn, spec.key)
        entry = grouped[urn]
        assert entry["info"] is not None
        runs = cast(List[AssertionRunEventClass], entry["runs"])
        assert len(runs) == 1
        assert runs[0].result is not None
        assert runs[0].result.type == result_type

    report = extractor.report
    assert report.num_quality_scan_rows_read == 1
    assert report.num_quality_assertions_emitted == 3
    assert report.num_quality_run_events_emitted == 3


def test_extractor_skips_training_and_unknown() -> None:
    proxy = _FakeProxy(
        rows=[
            _scan_row(
                commit_freshness_status="Training",
                daily_row_count_status="Unknown",
                total_row_count_status="Healthy",
            )
        ]
    )
    extractor = _extractor(proxy)
    wus = list(extractor.get_workunits(_tables()))
    grouped = _by_assertion(wus)
    # Only the total_row_count check produced a verdict.
    assert len(grouped) == 1
    assert extractor.report.num_quality_run_events_emitted == 1
    assert extractor.report.num_quality_checks_skipped == 2


def test_extractor_definition_emitted_once_across_scans() -> None:
    rows = [
        _scan_row(),
        _scan_row(event_time=datetime(2026, 9, 11, 18, tzinfo=timezone.utc)),
    ]
    extractor = _extractor(_FakeProxy(rows=rows))
    wus = list(extractor.get_workunits(_tables()))

    info_count = 0
    run_ids = []
    for wu in wus:
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        aspect = wu.metadata.aspect
        if isinstance(aspect, AssertionInfoClass):
            info_count += 1
        elif isinstance(aspect, AssertionRunEventClass):
            run_ids.append(aspect.runId)

    # 3 definitions total (not 6), 6 run events (3 checks x 2 scans).
    assert info_count == 3
    assert extractor.report.num_quality_run_events_emitted == 6
    # Each scan has its own run id (table id plus event_time), so the two scans
    # append distinct runs rather than overwriting.
    assert len(set(run_ids)) == 2
    assert all(run_id.startswith("table-uuid-") for run_id in run_ids)


def test_extractor_skips_rows_for_unknown_table() -> None:
    proxy = _FakeProxy(rows=[_scan_row(table_id="not-ingested")])
    extractor = _extractor(proxy)
    assert list(extractor.get_workunits(_tables())) == []
    assert extractor.report.num_quality_scan_rows_read == 0


def _run_event_timestamps(extractor: UnityCatalogDataQualityExtractor) -> List[int]:
    return [
        wu.metadata.aspect.timestampMillis
        for wu in extractor.get_workunits(_tables())
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, AssertionRunEventClass)
    ]


@pytest.mark.timezone("XXX-5:30")
def test_extractor_naive_event_time_is_interpreted_as_utc() -> None:
    # The SQL connector can return a naive datetime denoting UTC; the extractor must
    # anchor it to UTC rather than letting .timestamp() read it in the local zone.
    # The non-UTC marker makes the old naive-.timestamp() behavior diverge from the
    # UTC expectation, so this test actually guards the regression in CI.
    naive = datetime(2026, 9, 11, 6, 0, 0)
    timestamps = _run_event_timestamps(
        _extractor(_FakeProxy(rows=[_scan_row(event_time=naive)]))
    )
    expected_millis = int(naive.replace(tzinfo=timezone.utc).timestamp() * 1000)
    assert timestamps
    assert all(ts == expected_millis for ts in timestamps)


def test_extractor_skips_row_with_unreadable_event_time() -> None:
    # A run stamped with "now" would collapse several rows into one run event and
    # could hide the real latest verdict, so the row is skipped and reported.
    extractor = _extractor(
        _FakeProxy(rows=[_scan_row(event_time="not-a-timestamp"), _scan_row()])
    )
    timestamps = _run_event_timestamps(extractor)
    assert timestamps == [int(SCAN_TIME.timestamp() * 1000)] * 3
    assert extractor.report.num_quality_rows_failed == 1
    assert any(
        w.title == "Skipped data quality result with an unreadable event_time"
        for w in extractor.report.warnings
    )


def test_extractor_no_tables_skips_query() -> None:
    proxy = _FakeProxy(rows=[_scan_row()])
    extractor = _extractor(proxy)
    assert list(extractor.get_workunits({})) == []
    assert proxy.queries == []


def test_extractor_reports_query_failure() -> None:
    proxy = _FakeProxy(query_error=RuntimeError("connection reset"))
    extractor = _extractor(proxy)
    assert list(extractor.get_workunits(_tables())) == []
    assert extractor.report.num_quality_query_failures == 1
    assert [w.title for w in extractor.report.warnings] == [
        "Failed to read data quality monitoring results"
    ]


def test_query_filters_on_window_only_with_bound_parameters() -> None:
    proxy = _FakeProxy(rows=[])
    extractor = _extractor(proxy)
    list(extractor.get_workunits(_tables()))
    query = proxy.queries[0]
    assert RESULTS_TABLE in query
    # Table ids are matched in Python, so the statement does not grow with the
    # number of ingested tables.
    assert "table-uuid" not in query
    assert "event_time >= ? AND event_time <= ?" in query
    assert list(proxy.params[0]) == [
        datetime(2026, 9, 5, tzinfo=timezone.utc),
        FROZEN_END,
    ]
    # The whole statement, so the assumed results-table schema is explicit: the
    # per-check structs are top-level columns (freshness, completeness), as documented
    # at https://docs.databricks.com/aws/en/admin/system-tables/data-quality-monitoring.
    # Only the three per-check statuses are selected; the group rollups
    # (freshness.status, completeness.status) and the table-level status are
    # deliberately excluded so the same failure is not counted twice.
    assert query == (
        "SELECT table_id,\n"
        "       event_time,\n"
        "       freshness.commit_freshness.status AS commit_freshness_status,\n"
        "       freshness.commit_freshness.error_code AS commit_freshness_error_code,\n"
        "       freshness.commit_freshness.last_value AS commit_freshness_last_value,\n"
        "       freshness.commit_freshness.predicted_value AS commit_freshness_predicted_value,\n"
        "       completeness.daily_row_count.status AS daily_row_count_status,\n"
        "       completeness.daily_row_count.error_code AS daily_row_count_error_code,\n"
        "       completeness.daily_row_count.last_value AS daily_row_count_last_value,\n"
        "       completeness.daily_row_count.min_predicted_value AS daily_row_count_min_predicted_value,\n"
        "       completeness.daily_row_count.max_predicted_value AS daily_row_count_max_predicted_value,\n"
        "       completeness.total_row_count.status AS total_row_count_status,\n"
        "       completeness.total_row_count.error_code AS total_row_count_error_code,\n"
        "       completeness.total_row_count.last_value AS total_row_count_last_value,\n"
        "       completeness.total_row_count.min_predicted_value AS total_row_count_min_predicted_value,\n"
        "       completeness.total_row_count.max_predicted_value AS total_row_count_max_predicted_value\n"
        "FROM system.data_quality_monitoring.table_results\n"
        "WHERE event_time >= ? AND event_time <= ?\n"
        # Oldest first, so the latest verdict is the last run event emitted.
        "ORDER BY event_time\n"
    )


def test_extractor_reports_when_no_results_match() -> None:
    extractor = _extractor(_FakeProxy(rows=[_scan_row(table_id="not-ingested")]))
    assert list(extractor.get_workunits(_tables())) == []
    assert [i.title for i in extractor.report.infos] == [
        "No data quality results found"
    ]


def test_extractor_reports_unrecognised_status() -> None:
    extractor = _extractor(
        _FakeProxy(rows=[_scan_row(commit_freshness_status="Degraded")])
    )
    grouped = _by_assertion(list(extractor.get_workunits(_tables())))
    assert len(grouped) == 2
    assert extractor.report.num_quality_checks_unrecognised_status == 1
    assert extractor.report.num_quality_checks_skipped == 0
    assert any(
        w.title == "Unrecognised data quality status" for w in extractor.report.warnings
    )


def test_extractor_failed_to_fit_model_is_error_with_code() -> None:
    extractor = _extractor(
        _FakeProxy(
            rows=[
                _scan_row(
                    commit_freshness_status="Healthy",
                    commit_freshness_error_code="FAILED_TO_FIT_MODEL",
                )
            ]
        )
    )
    grouped = _by_assertion(list(extractor.get_workunits(_tables())))
    urn = make_dq_assertion_urn(_dataset_urn(_ref()), COMMIT_FRESHNESS_CHECK.key)
    runs = cast(List[AssertionRunEventClass], grouped[urn]["runs"])
    assert runs[0].result is not None
    assert runs[0].result.type == AssertionResultTypeClass.ERROR
    assert (runs[0].result.nativeResults or {})["error_code"] == "FAILED_TO_FIT_MODEL"


def test_extractor_keeps_verdict_for_non_numeric_last_value() -> None:
    row = _scan_row(daily_row_count_status="Healthy")
    row["daily_row_count_last_value"] = "n/a"
    grouped = _by_assertion(
        list(_extractor(_FakeProxy(rows=[row])).get_workunits(_tables()))
    )
    urn = make_dq_assertion_urn(_dataset_urn(_ref()), DAILY_ROW_COUNT_CHECK.key)
    result = cast(List[AssertionRunEventClass], grouped[urn]["runs"])[0].result
    assert result is not None
    assert result.type == AssertionResultTypeClass.SUCCESS
    assert result.actualAggValue is None
    assert (result.nativeResults or {})["last_value"] == "n/a"


def test_extractor_isolates_a_failing_row() -> None:
    bad = TableReference(metastore=None, catalog="cat", schema="sch", table="bad")

    def urn_builder(ref: TableReference) -> str:
        if ref.table == "bad":
            raise ValueError("cannot build urn")
        return _dataset_urn(ref)

    extractor = UnityCatalogDataQualityExtractor(
        config=UnityCatalogDataQualityConfig(enabled=True),
        report=UnityCatalogReport(),
        proxy=_FakeProxy(  # type: ignore[arg-type]
            rows=[_scan_row(table_id="bad-id"), _scan_row()]
        ),
        dataset_urn_builder=urn_builder,
        end_time=FROZEN_END,
    )
    grouped = _by_assertion(
        list(extractor.get_workunits({"bad-id": bad, "table-uuid": _ref()}))
    )
    assert len(grouped) == 3
    assert extractor.report.num_quality_rows_failed == 1
    assert any(
        w.title == "Failed to process a data quality result"
        for w in extractor.report.warnings
    )


def test_extractor_workunits_are_not_primary_and_carry_platform_instance() -> None:
    wus = list(_extractor(_FakeProxy(rows=[_scan_row()])).get_workunits(_tables()))
    # Not primary-source, so stateful ingestion does not soft-delete an assertion a
    # later run has no scans for.
    assert wus and all(not wu.is_primary_source for wu in wus)
    instances = [
        wu.metadata.aspect
        for wu in wus
        if isinstance(wu.metadata, MetadataChangeProposalWrapper)
        and isinstance(wu.metadata.aspect, DataPlatformInstanceClass)
    ]
    assert len(instances) == 3
    assert instances[0].platform == "urn:li:dataPlatform:databricks"
    assert instances[0].instance == (
        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:databricks,my_instance)"
    )
