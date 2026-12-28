import time
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import patch

import pytest

from datahub.ingestion.source.bigquery_v2.bigquery_config import (
    BigQueryProfilingConfig,
    BigQueryV2Config,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import BigQueryV2Report
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    RANGE_PARTITION_NAME,
    BigqueryTable,
    PartitionInfo,
)
from datahub.ingestion.source.bigquery_v2.profiling.partition_discovery.discovery import (
    PartitionDiscovery,
)
from datahub.ingestion.source.bigquery_v2.profiling.partition_discovery.external_ddl import (
    parse_external_table_ddl,
)
from datahub.ingestion.source.bigquery_v2.profiling.partition_discovery.info_schema import (
    InfoSchemaQueries,
)
from datahub.ingestion.source.bigquery_v2.profiling.partition_discovery.types import (
    PartitionValue,
)
from datahub.ingestion.source.bigquery_v2.profiling.profiler import BigqueryProfiler
from datahub.ingestion.source.bigquery_v2.profiling.security import (
    validate_and_filter_expressions,
)
from datahub.ingestion.source.profiling.config import ProfilingConfig
from tests.unit.bigquery.conftest import make_profiling_config, make_table


def make_partition_info(type_: str, field: str, fields: List[str]) -> SimpleNamespace:
    # The tests only read type/field/fields/columns/require_partition_filter off
    # partition_info, so a lightweight SimpleNamespace stands in for PartitionInfo.
    return SimpleNamespace(
        type=type_,
        field=field,
        fields=fields,
        columns=None,
        require_partition_filter=True,
    )


def test_partition_discovery_strategic_dates():
    discovery = PartitionDiscovery(make_profiling_config())
    dates = discovery._get_strategic_candidate_dates()

    assert len(dates) == 2
    assert dates[0][0] >= dates[1][0]
    descriptions = [d for _, d in dates]
    assert any("today" in d.lower() for d in descriptions)
    assert any("yesterday" in d.lower() for d in descriptions)


def test_partition_filters_from_max_partition_id():
    """max_partition_id on the table object is the cheapest discovery path (no queries needed).

    Verifies that a valid YYYYMMDD max_partition_id is converted directly to a DATE filter,
    and that sentinel values (__NULL__, __UNPARTITIONED__) are treated as "no partition info".
    """
    discovery = PartitionDiscovery(make_profiling_config())

    filters = discovery._get_partition_filters_from_max_partition_id(
        make_table(max_partition_id="20241115"),
        required_columns=["event_date"],
        column_types={"event_date": "DATE"},
    )
    assert filters is not None and len(filters) == 1
    assert "2024-11-15" in filters[0]

    # A DATETIME/TIMESTAMP partition column holds every instant in the day, so the same
    # YYYYMMDD id must become a half-open day range, not an equality to the day boundary
    # (which would exclude all rows after midnight).
    dt_filters = discovery._get_partition_filters_from_max_partition_id(
        make_table(max_partition_id="20241115"),
        required_columns=["event_ts"],
        column_types={"event_ts": "DATETIME"},
    )
    assert dt_filters == [
        "`event_ts` >= '2024-11-15 00:00:00' AND `event_ts` < '2024-11-16 00:00:00'"
    ]

    for sentinel in ("__NULL__", "__UNPARTITIONED__", "__STREAMING_UNPARTITIONED__"):
        assert (
            discovery._get_partition_filters_from_max_partition_id(
                make_table(max_partition_id=sentinel),
                required_columns=["event_date"],
                column_types={"event_date": "DATE"},
            )
            is None
        ), f"Expected None for sentinel {sentinel!r}"


def test_max_partition_id_skipped_for_range_partition():
    """table.max_partition_id is a MAX() over the STRING partition_id column, so for a
    RANGE partition it is a lexicographic max ("9000" > "19000"). The zero-scan fast path
    must be skipped for RANGE tables so the floor is resolved numerically downstream.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    table = make_table(max_partition_id="9000")
    table.partition_info = make_partition_info("RANGE", "bucket_id", ["bucket_id"])  # type: ignore[assignment]

    assert (
        discovery._get_partition_filters_from_max_partition_id(
            table,
            required_columns=["bucket_id"],
            column_types={"bucket_id": "INT64"},
        )
        is None
    )


def test_max_partition_id_skipped_when_partition_info_absent():
    """Without partition_info the partition type is unknown, so a bare-integer
    max_partition_id could be an INT64 RANGE bucket floor rather than a partition value.
    Interpreting it would build an equality on the floor and profile only that bucket, so
    the zero-scan fast path must be skipped and the value resolved by query discovery.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    table = make_table(max_partition_id="9000")
    table.partition_info = None  # type: ignore[assignment]

    assert (
        discovery._get_partition_filters_from_max_partition_id(
            table,
            required_columns=["bucket_id"],
            column_types={"bucket_id": "INT64"},
        )
        is None
    )


def test_max_partition_id_fills_type_from_partition_info_columns():
    """When INFORMATION_SCHEMA.COLUMNS could not supply a partition column's type, fall
    back to the type the schema extractor recorded on partition_info.columns so a
    TIMESTAMP id widens to a half-open range instead of a midnight equality.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    table = make_table(max_partition_id="20241115")
    table.partition_info = SimpleNamespace(  # type: ignore[assignment]
        type="DAY",
        field="event_ts",
        fields=["event_ts"],
        columns=[SimpleNamespace(data_type="TIMESTAMP")],
        require_partition_filter=True,
    )

    # column_types is empty (COLUMNS lookup failed); the type comes from partition_info.
    filters = discovery._get_partition_filters_from_max_partition_id(
        table,
        required_columns=["event_ts"],
        column_types={},
    )
    assert filters == [
        "`event_ts` >= TIMESTAMP('2024-11-15 00:00:00') "
        "AND `event_ts` < TIMESTAMP('2024-11-16 00:00:00')"
    ]


def test_ingestion_time_pseudo_columns_collapse_to_partitiontime():
    """An ingestion-time partitioned table's require-filter error lists every pseudo-column
    alias for its single partition; they must collapse to one canonical column so the
    single-column discovery paths still apply.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    error = (
        "Cannot query over table 'p.d.t' without a filter over column(s) "
        "'_PARTITION_LOAD_TIME', '_PARTITIONDATE', '_PARTITIONTIME' that can be used "
        "for partition elimination"
    )
    result = discovery._extract_partition_info_from_error(error)
    assert result.required_columns == ["_PARTITIONTIME"]

    # A genuine composite key that merely includes a date column is left intact.
    composite = (
        "Cannot query over table 'p.d.t' without a filter over column(s) "
        "'event_date', 'region' that can be used for partition elimination"
    )
    assert discovery._extract_partition_info_from_error(composite).required_columns == [
        "event_date",
        "region",
    ]


def test_probe_uses_partition_fetch_job_config():
    """The require-filter probe must carry the partition-fetch timeout so it cannot run
    unbounded on a non-require-filter table (where the probe scans until the LIMIT).
    """
    discovery = PartitionDiscovery(make_profiling_config())

    captured: List[Any] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        captured.append(job_config)
        return []

    discovery._probe_required_partition_columns(
        make_table(name="t"), "my-project", "ds", execute, "partition detection"
    )

    assert captured and captured[0].job_timeout_ms is not None


def test_sampling_projects_only_partition_columns():
    """Sampling reads only the partition columns, so the sample query must project exactly
    those columns rather than `SELECT *`, which would scan every column of a wide table.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    captured: List[str] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        captured.append(query)
        return []

    discovery._get_partitions_with_sampling(
        make_table(name="t"),
        "my-project",
        "ds",
        execute,
        known_columns=["event_date"],
        known_column_types={"event_date": "DATE"},
    )

    # The known columns are reused, so the only query is the sample itself.
    assert not any("INFORMATION_SCHEMA" in q for q in captured)
    assert captured, "expected a sample query to be issued"
    sample_query = captured[0]
    assert "SELECT *" not in sample_query
    assert "`event_date`" in sample_query


def test_column_types_resolved_once_when_passed_down():
    """_find_real_partition_values must reuse the caller's resolved columns and types all
    the way down, including the sampling last resort, rather than re-querying
    INFORMATION_SCHEMA.COLUMNS, which previously ran several times per table.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    queries_sent: List[str] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        queries_sent.append(query)
        return []

    discovery._find_real_partition_values(
        make_table(name="t"),
        "my-project",
        "ds",
        ["region_id"],
        execute,
        column_types={"region_id": "INT64"},
    )

    assert queries_sent, "expected discovery to query the table"
    assert not any("INFORMATION_SCHEMA.COLUMNS" in q for q in queries_sent)


def test_max_partition_id_used_before_information_schema():
    """When max_partition_id is present it should short-circuit INFORMATION_SCHEMA queries."""
    discovery = PartitionDiscovery(make_profiling_config())

    query_calls: list = []

    def tracking_execute(query: str, job_config: Any, context: str) -> list:
        query_calls.append(query)
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            return [SimpleNamespace(column_name="run_date", data_type="DATE")]
        return []

    table = make_table(max_partition_id="20241201")
    table.partition_info = make_partition_info("DAY", "run_date", ["run_date"])  # type: ignore[assignment]

    filters = discovery.get_required_partition_filters(
        table, "test-project-123456", "ds", tracking_execute
    )

    assert filters is not None and len(filters) == 1
    assert "2024-12-01" in filters[0]
    assert not any("INFORMATION_SCHEMA.PARTITIONS" in q for q in query_calls)


def test_partition_detection_via_query_error():
    """When the INFORMATION_SCHEMA.COLUMNS lookup is unavailable and the table has
    require_partition_filter, BigQuery raises an error whose text names the required
    columns.  The profiler falls back to a probe query, extracts those column names from
    the error message, and continues discovery.

    Real BigQuery error format: "filter over column(s) 'event_date'"  (column in quotes).
    """
    discovery = PartitionDiscovery(make_profiling_config())

    bq_error = (
        "Error 400: Cannot query over table 'my-project.ds.t' without a filter "
        "that can be used for partition elimination. "
        "Required filter over column(s) 'event_date'."
    )

    def execute(query: str, job_config: Any, context: str) -> list:
        # A successful-but-empty COLUMNS result is authoritative ("unpartitioned"), so the
        # probe is only reached when the COLUMNS lookup itself fails.
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            raise Exception("COLUMNS unavailable")
        if "INFORMATION_SCHEMA" in query:
            return []
        # The require-filter probe is `SELECT 1 FROM ... LIMIT` (not COUNT(*), and not
        # the verify query which selects `exists_check`); it raises the partition-filter
        # error whose text names the required columns.
        if "SELECT 1 FROM" in query and "exists_check" not in query:
            raise Exception(bq_error)
        if "GROUP BY" in query:
            return [SimpleNamespace(val=date(2024, 11, 20), record_count=5000)]
        return []

    filters = discovery.get_required_partition_filters(
        make_table(name="t"), "my-project", "ds", execute
    )

    assert filters is not None and len(filters) > 0
    assert "event_date" in " ".join(filters)


def test_unpartitioned_table_returns_empty_list():
    """An unpartitioned table's INFORMATION_SCHEMA.COLUMNS lookup succeeds and returns no
    partitioning columns. That authoritative-empty result means genuinely unpartitioned,
    so get_required_partition_filters returns [] (empty, not None).
    """
    discovery = PartitionDiscovery(make_profiling_config())

    # Return a real (empty) result shape: no partitioning-column rows. Earlier this mock
    # returned an object lacking `column_name`, so the COLUMNS read raised AttributeError
    # and the test only passed via the swallowed-error fallback, never exercising the
    # authoritative-empty path it documents.
    def execute(query: str, job_config: Any, context: str) -> list:
        # An authoritative (successful) COLUMNS lookup with no partition columns means the
        # table is genuinely unpartitioned; the probe is skipped and [] is returned.
        if "INFORMATION_SCHEMA" in query:
            return []
        return [SimpleNamespace(cnt=42)]

    filters = discovery.get_required_partition_filters(
        make_table(name="unpartitioned"), "test-project-123456", "ds", execute
    )
    assert filters == []


def test_require_filter_table_skipped_when_only_is_not_null_fallback():
    """A require-filter table whose only reachable fallback is an unpruned IS NOT NULL
    must be skipped (None), not profiled: IS NOT NULL satisfies BigQuery's filter check
    but full-scans every partition, which is exactly the inaccurate whole-table profile
    the require-filter skip exists to prevent.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    partition_err = (
        "Cannot query over table 'my-project.ds.t' without a filter. "
        "Required filter over column(s) 'event_date'."
    )

    def execute(query: str, job_config: Any, context: str) -> list:
        # COLUMNS lookup fails, so the probe runs and its error both names the column and
        # proves the table enforces require_partition_filter; every value query then fails,
        # so the only fallback is IS NOT NULL. The probe is `SELECT 1 FROM ... LIMIT`.
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            raise Exception("COLUMNS unavailable")
        if "INFORMATION_SCHEMA" in query:
            return []
        if "SELECT 1 FROM" in query and "exists_check" not in query:
            raise Exception(partition_err)
        return []

    filters = discovery.get_required_partition_filters(
        make_table(name="t"), "my-project", "ds", execute
    )

    assert filters is None


def test_non_require_filter_table_keeps_is_not_null_fallback():
    """A table that does NOT require a partition filter still gets the IS NOT NULL
    last-resort fallback so profiling can proceed, rather than being skipped. Only
    require-filter tables are skipped on an all-unpruned fallback; external tables keep
    the documented full-scan warning instead.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        # Authoritative COLUMNS lookup names the partition column without requiring a
        # filter, so no probe runs; every value query then fails, exercising the
        # IS NOT NULL last-resort fallback on a non-require-filter table.
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            return [SimpleNamespace(column_name="event_date", data_type="")]
        return []

    filters = discovery.get_required_partition_filters(
        make_table(name="t"), "my-project", "ds", execute
    )

    assert filters is not None and len(filters) == 1
    assert "event_date" in filters[0]
    assert "IS NOT NULL" in filters[0]


def test_non_date_table_samples_once_in_find_real_values():
    """_find_real_partition_values owns the sampling pass for non-date columns too. It
    used to return None for them and rely on the orchestrator to sample, which then
    double-sampled on any falsy return. Now sampling happens once inside
    _find_real_partition_values: a non-date table whose only partition value comes from
    sampling still resolves, and _get_partitions_with_sampling is invoked exactly once.
    """
    sample_calls = 0

    class CountingSamplingDiscovery(PartitionDiscovery):
        def _get_partitions_with_sampling(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            nonlocal sample_calls
            sample_calls += 1
            return ["`region` = 'us'"]

    discovery = CountingSamplingDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        # Authoritative COLUMNS lookup names a non-date partition column; direct value
        # queries return nothing, so discovery falls through to the sampling pass.
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            return [SimpleNamespace(column_name="region", data_type="STRING")]
        return []

    table = make_table(name="t")
    table.partition_info = make_partition_info("DAY", "region", ["region"])  # type: ignore[assignment]

    filters = discovery.get_required_partition_filters(
        table, "my-project", "ds", execute
    )

    assert filters == ["`region` = 'us'"]
    assert sample_calls == 1


def test_non_date_partition_columns_find_most_frequent_value():
    """For tables partitioned by a non-date INT64 or STRING column (region_id, feed, etc.)
    get_required_partition_filters should return a concrete equality filter rather than
    a useless IS NOT NULL placeholder.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            return [SimpleNamespace(column_name="region_id", data_type="INT64")]
        if "INFORMATION_SCHEMA.PARTITIONS" in query:
            return []
        if "GROUP BY" in query and "region_id" in query:
            return [SimpleNamespace(val=42, record_count=9000)]
        return []

    table = make_table(name="region_partitioned")
    table.partition_info = make_partition_info("RANGE", "region_id", ["region_id"])  # type: ignore[assignment]

    filters = discovery.get_required_partition_filters(
        table, "my-project", "ds", execute
    )

    assert filters is not None and len(filters) == 1
    assert "IS NOT NULL" not in filters[0]
    assert "region_id" in filters[0]
    assert "42" in filters[0]


def test_max_partition_id_infers_pseudo_column_type_for_hourly_range():
    """max_partition_id on an ingestion-time HOUR table partitions on _PARTITIONTIME, which
    is absent from INFORMATION_SCHEMA.COLUMNS (empty column_types). The zero-scan fast path
    must infer the TIMESTAMP pseudo-type so the id widens to a half-open hour range instead
    of a date-truncated point equality.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="ingestion_hourly", max_partition_id="2024011513")
    table.partition_info = make_partition_info(  # type: ignore[assignment]
        "HOUR", "_PARTITIONTIME", ["_PARTITIONTIME"]
    )

    filters = discovery._get_partition_filters_from_max_partition_id(
        table, ["_PARTITIONTIME"], {}
    )

    assert filters == [
        "`_PARTITIONTIME` >= TIMESTAMP('2024-01-15 13:00:00') "
        "AND `_PARTITIONTIME` < TIMESTAMP('2024-01-15 14:00:00')"
    ]


def test_date_named_string_column_reaches_strategic_dates():
    """A STRING/INT64 column with a date-like *name* (event_date) must still reach the
    strategic-date fallback after direct discovery fails — that path builds a typed
    equality and is the only pruning fallback on require-filter / Hive-style tables. The
    old gate skipped it whenever the type was known.
    """

    class StrategicOnlyDiscovery(PartitionDiscovery):
        def _get_partition_column_types(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, str]:
            return {"event_date": "STRING"}

        def _get_partition_info_from_table_query(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, PartitionValue]:
            return {}

        def _test_date_candidate(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return ["`event_date` = '2025-01-15'"]

        def _get_partitions_with_sampling(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return None

    discovery = StrategicOnlyDiscovery(make_profiling_config())
    table = make_table(name="hive_style")

    def execute(query: str, job_config: Any, context: str) -> list:
        return []

    filters = discovery._find_real_partition_values(
        table, "test-project-123456", "ds", ["event_date"], execute
    )

    assert filters == ["`event_date` = '2025-01-15'"]


def test_non_date_only_table_applies_configured_fallback():
    """A table whose only partition columns are non-date (e.g. region) still has its
    configured fallback_partition_values applied when direct discovery fails. Without a
    configured value there is no way to pin a partition, so the table returns None (skip)
    rather than an unpruned full scan.
    """

    class NonDateDiscovery(PartitionDiscovery):
        def _get_partition_column_types(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, str]:
            return {"region": "STRING"}

        def _get_partition_info_from_table_query(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, PartitionValue]:
            return {}

        def _get_partitions_with_sampling(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return None

    table = make_table(name="region_tbl")

    configured = NonDateDiscovery(
        make_profiling_config(fallback_partition_values={"region": "emea"})
    )
    filters = configured._find_real_partition_values(
        table, "test-project-123456", "ds", ["region"], lambda *a, **k: []
    )
    assert filters == ["`region` = 'emea'"]

    # No configured fallback: a non-date-only table can't pin a partition, so skip it.
    unconfigured = NonDateDiscovery(make_profiling_config())
    assert (
        unconfigured._find_real_partition_values(
            table, "test-project-123456", "ds", ["region"], lambda *a, **k: []
        )
        is None
    )


def test_strategic_candidates_prefer_latest_over_completion_order():
    # Both today and yesterday have data, but the yesterday probe finishes first. The
    # results must be consumed in candidate preference order (today first), so today
    # wins. Completion-order (as_completed) selection would wrongly return yesterday.
    class OrderingDiscovery(PartitionDiscovery):
        def _get_partition_column_types(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, str]:
            return {"event_date": "DATE"}

        def _get_partition_info_from_table_query(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, PartitionValue]:
            return {}

        def _test_date_candidate(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            description = args[4]
            if description == "today":
                # Make today deliberately finish *after* yesterday.
                time.sleep(0.1)
                return ["`event_date` = '2025-01-16'"]
            return ["`event_date` = '2025-01-15'"]

        def _get_partitions_with_sampling(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return None

    discovery = OrderingDiscovery(make_profiling_config())
    table = make_table(name="date_tbl")

    filters = discovery._find_real_partition_values(
        table, "test-project-123456", "ds", ["event_date"], lambda *a, **k: []
    )

    assert filters == ["`event_date` = '2025-01-16'"]


def test_compound_partition_date_plus_string():
    """A compound partition (DATE + STRING) should yield one filter per column.
    The date filter is a real date value; the string filter is the most-common value
    found in the data scoped to that date.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            return [
                SimpleNamespace(column_name="event_date", data_type="DATE"),
                SimpleNamespace(column_name="feed", data_type="STRING"),
            ]
        if "INFORMATION_SCHEMA.PARTITIONS" in query:
            return []
        if "GROUP BY" in query and "event_date" in query and "feed" not in query:
            return [SimpleNamespace(val=date(2024, 11, 20), record_count=5000)]
        if "GROUP BY" in query and "feed" in query:
            return [SimpleNamespace(val="pp_tse", record_count=3000)]
        if "SELECT 1" in query:
            return [SimpleNamespace(cnt=1)]
        return []

    table = make_table(name="compound_partitioned")
    table.partition_info = make_partition_info(  # type: ignore[assignment]
        "DAY", "event_date", ["event_date", "feed"]
    )

    filters = discovery.get_required_partition_filters(
        table, "my-project", "ds", execute
    )

    assert filters is not None and len(filters) == 2
    filter_str = " ".join(filters)
    assert "2024-11-20" in filter_str
    assert "pp_tse" in filter_str


def test_compound_partition_non_date_query_failure_still_returns_date_filter():
    """When the non-date column query fails during compound partition discovery, the
    date filter should still be returned so profiling can proceed (with a less
    targeted scan for the string column rather than crashing entirely).
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        if "INFORMATION_SCHEMA.COLUMNS" in query:
            return [
                SimpleNamespace(column_name="event_date", data_type="DATE"),
                SimpleNamespace(column_name="feed", data_type="STRING"),
            ]
        if "INFORMATION_SCHEMA.PARTITIONS" in query:
            return []
        if "GROUP BY" in query and "event_date" in query and "feed" not in query:
            return [SimpleNamespace(val=date(2024, 11, 20), record_count=5000)]
        if "GROUP BY" in query and "feed" in query:
            raise RuntimeError("Simulated BigQuery error for non-date column")
        if "SELECT 1" in query:
            return [SimpleNamespace(cnt=1)]
        return []

    table = make_table(name="compound_partitioned_partial_failure")
    table.partition_info = make_partition_info(  # type: ignore[assignment]
        "DAY", "event_date", ["event_date", "feed"]
    )

    filters = discovery.get_required_partition_filters(
        table, "my-project", "ds", execute
    )

    # Should not crash; date filter must be present even if feed filter couldn't be built
    assert filters is not None
    assert any("event_date" in f or "2024-11-20" in f for f in filters)


def test_partition_filter_validation_rejects_injection():
    """Partition filters that contain SQL injection patterns must be rejected by
    validate_and_filter_expressions before they reach the custom_sql.
    """
    dangerous = [
        "`date` = '2024-01-01'; DROP TABLE users",
        "`col` = val /*comment*/",
        "1=1 UNION SELECT * FROM secrets",
    ]
    safe = ["`event_date` = '2024-11-20'", "`region_id` = 42"]

    result = validate_and_filter_expressions(dangerous + safe, "test")

    for expr in dangerous:
        assert expr not in result
    for expr in safe:
        assert expr in result


def test_information_schema_partitions_path():
    """Verify the INFORMATION_SCHEMA.PARTITIONS path: the most recent non-empty partition
    ID is picked and converted to a filter, without scanning actual table data.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        if "INFORMATION_SCHEMA.COLUMNS" in query and "is_partitioning_column" in query:
            return [SimpleNamespace(column_name="event_date", data_type="DATE")]
        if "INFORMATION_SCHEMA.PARTITIONS" in query:
            return [
                SimpleNamespace(partition_id="20241120", total_rows=10000),
                SimpleNamespace(partition_id="20241119", total_rows=8000),
            ]
        if "SELECT 1" in query:
            return [SimpleNamespace(cnt=1)]
        return []

    table = make_table(name="t")
    table.partition_info = make_partition_info("DAY", "event_date", ["event_date"])  # type: ignore[assignment]

    filters = discovery.get_required_partition_filters(
        table, "my-project", "ds", execute
    )

    assert filters is not None and len(filters) > 0
    assert "2024-11-20" in " ".join(filters)


def test_schema_fallback_preserves_ordinal_column_order():
    """The INFORMATION_SCHEMA.COLUMNS fallback must return partition columns in
    ordinal_position order (as the query yields them), not sorted alphabetically — a
    composite key is positional and reordering would bind values to the wrong columns.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    # Rows arrive in ordinal_position order (region, then event_date). Alphabetical
    # sorting would swap them to (event_date, region).
    def execute(query: str, job_config: Any, context: str) -> list:
        return [
            SimpleNamespace(column_name="region"),
            SimpleNamespace(column_name="event_date"),
        ]

    columns, authoritative = discovery._get_partition_columns_from_schema(
        make_table(name="composite"), "test-project-123456", "ds", execute
    )

    assert authoritative is True
    assert columns == ["region", "event_date"]


def test_partition_columns_from_table_info_preserves_order_and_dedups():
    """Composite partition columns are positional, so declared order must be preserved
    (not sorted) and duplicates collapsed.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(
        partition_info=PartitionInfo(fields=("region", "event_date", "region"))
    )

    columns = discovery._get_partition_columns_from_table_info(table)

    assert columns == ["region", "event_date"]


def test_inconclusive_detection_skips_partitioned_table():
    """When the COLUMNS lookup fails and the probe errors, the partition state is unknown.
    The table must be skipped (None), not treated as unpartitioned ([]).
    """

    def execute(query: str, job_config: Any, context: str) -> list:
        raise RuntimeError("INFORMATION_SCHEMA unavailable")

    class ProbeErrorDiscovery(PartitionDiscovery):
        def _probe_required_partition_columns(
            self, *args: Any, **kwargs: Any
        ) -> Tuple[List[str], Optional[str]]:
            return [], "query timed out"

    discovery = ProbeErrorDiscovery(make_profiling_config())

    filters = discovery.get_required_partition_filters(
        make_table(name="unknown_state"), "test-project-123456", "ds", execute
    )

    assert filters is None


def test_probe_recovered_require_filter_table_skipped_when_values_unavailable():
    """Partition columns recovered from the require-filter probe prove the table enforces
    require_partition_filter, even though partition_info is absent on this path. If no
    partition values can then be discovered, the table must be skipped (None), not
    profiled with an unfiltered query that BigQuery would reject.
    """

    class ProbeRequireFilterDiscovery(PartitionDiscovery):
        def _get_partition_columns_from_schema(
            self, *args: Any, **kwargs: Any
        ) -> Tuple[List[str], bool]:
            return [], False  # COLUMNS lookup failed -> the probe runs

        def _probe_required_partition_columns(
            self, *args: Any, **kwargs: Any
        ) -> Tuple[List[str], Optional[str]]:
            return ["event_date"], "requires filter over column(s) event_date"

        def _get_partition_column_types(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, str]:
            return {"event_date": "DATE"}

        def _get_partition_filters_from_information_schema(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return None

        def _find_real_partition_values(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return None

        def _get_partitions_with_sampling(
            self, *args: Any, **kwargs: Any
        ) -> Optional[List[str]]:
            return None

    discovery = ProbeRequireFilterDiscovery(make_profiling_config())

    filters = discovery.get_required_partition_filters(
        make_table(name="probe_require_filter"),  # no partition_info / max_partition_id
        "test-project-123456",
        "ds",
        lambda q, j, c: [],
    )

    assert filters is None


def test_authoritative_empty_columns_skips_probe():
    """A successful, empty COLUMNS result is definitive (unpartitioned), so the probe
    fallback must not run and the table is profiled unfiltered ([]).
    """

    def execute(query: str, job_config: Any, context: str) -> list:
        return []

    class ProbeGuardDiscovery(PartitionDiscovery):
        def _probe_required_partition_columns(
            self, *args: Any, **kwargs: Any
        ) -> Tuple[List[str], Optional[str]]:
            raise AssertionError(
                "probe must not run after an authoritative COLUMNS result"
            )

    discovery = ProbeGuardDiscovery(make_profiling_config())

    filters = discovery.get_required_partition_filters(
        make_table(name="authoritative_unpartitioned"),
        "test-project-123456",
        "ds",
        execute,
    )

    assert filters == []


def test_date_components_without_year_marked_incomplete():
    """A month/day component without a year can't pin a single partition, so the
    hierarchy must be flagged incomplete (not silently dropped as a complete empty set).
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        raise AssertionError("no query should run when year is absent")

    result = discovery._process_date_components_hierarchically(
        {"year": None, "month": "month", "day": None},
        "`p`.`d`.`t`",
        execute,
        {},
        {},
    )

    assert result.filters == []
    assert result.incomplete is True


def test_value_filter_ranges_for_temporal_columns():
    """A discovered MAX value on a DATETIME/TIMESTAMP column must produce a half-open
    range covering its whole partition unit, not an equality to a single instant. This
    is the shared range logic that _test_date_candidate's strategic path also delegates
    to, so the exact-bounds assertions here guard both discovery paths.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(partition_info=PartitionInfo(fields=("ts",), type="DAY"))

    ts_filter = discovery._value_filter(
        table, "ts", datetime(2025, 1, 15, 23, 59, 58), "TIMESTAMP"
    )
    assert ts_filter == (
        "`ts` >= TIMESTAMP('2025-01-15 00:00:00') "
        "AND `ts` < TIMESTAMP('2025-01-16 00:00:00')"
    )

    # A DATE column floors to the day and bounds the next day exclusively.
    date_filter = discovery._value_filter(
        table, "d", datetime(2025, 1, 15, 12, 0, 0), "DATE"
    )
    assert date_filter == "`d` >= '2025-01-15' AND `d` < '2025-01-16'"

    # A non-temporal column keeps a plain equality.
    region_filter = discovery._value_filter(table, "region", "emea", "STRING")
    assert region_filter == "`region` = 'emea'"


def test_ingestion_time_partition_datetime_override_applies():
    """_PARTITIONTIME is absent from INFORMATION_SCHEMA.COLUMNS, so column_types is empty;
    the configured partition_datetime must still apply by inferring the pseudo-column type.
    """
    discovery = PartitionDiscovery(
        make_profiling_config(partition_datetime=datetime(2025, 1, 15))
    )
    table = make_table(
        partition_info=PartitionInfo(fields=("_PARTITIONTIME",), type="DAY")
    )

    filters = discovery._get_partition_datetime_override_filters(
        table, ["_PARTITIONTIME"], {}
    )

    assert filters is not None
    assert len(filters) == 1
    assert "_PARTITIONTIME" in filters[0]
    assert ">=" in filters[0]


def test_first_complete_row_requires_coexisting_tuple():
    """A composite partition filter must come from a single co-occurring row, not the
    first non-null value of each column picked across different rows (which could
    fabricate a tuple that never exists together)."""
    rows: List[Any] = [
        SimpleNamespace(a=1, b=None),
        SimpleNamespace(a=None, b=2),
    ]
    # No single row has both columns populated -> no safe composite tuple.
    assert PartitionDiscovery._first_complete_row(["a", "b"], rows) is None

    rows_with_complete = rows + [SimpleNamespace(a=3, b=4)]
    assert PartitionDiscovery._first_complete_row(["a", "b"], rows_with_complete) == {
        "a": 3,
        "b": 4,
    }


def test_direct_discovery_timestamp_value_yields_range():
    """A TIMESTAMP value discovered from the latest row must widen to a half-open range
    covering the whole day, not an equality to the single instant."""
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="ts_partitioned")
    table.partition_info = make_partition_info("DAY", "ts", ["ts"])  # type: ignore[assignment]

    filters = discovery._filters_from_partition_values(
        table,
        {"ts": datetime(2024, 11, 20, 15, 30, 0)},
        {"ts": "TIMESTAMP"},
    )

    assert len(filters) == 1
    assert ">=" in filters[0] and "<" in filters[0]
    assert "2024-11-20" in filters[0] and "2024-11-21" in filters[0]


def test_profiler_staleness_check():
    config = make_profiling_config(skip_stale_tables=True, staleness_threshold_days=30)
    profiler = BigqueryProfiler(config, BigQueryV2Report())

    now = datetime.now(timezone.utc)
    fresh = BigqueryTable(
        name="fresh",
        comment="",
        rows_count=1000,
        size_in_bytes=1_000_000,
        last_altered=now - timedelta(hours=1),
        created=now - timedelta(days=1),
    )
    assert profiler._should_skip_profiling_due_to_staleness(fresh) is False

    stale = BigqueryTable(
        name="stale",
        comment="",
        rows_count=1000,
        size_in_bytes=1_000_000,
        last_altered=now - timedelta(days=60),
        created=now - timedelta(days=90),
    )
    assert profiler._should_skip_profiling_due_to_staleness(stale) is True


def test_batch_kwargs_sampling_threshold():
    """Unpartitioned sampling threshold: at/below sample_size the table is profiled in
    full (no custom_sql). Above sample_size the profiler still emits no inline
    TABLESAMPLE — the downstream profiler adapter samples the source table once, and an
    inline TABLESAMPLE would double-sample. The partition path never samples (see
    test_batch_kwargs_sampling_with_partition_filter).
    """
    config = make_profiling_config(
        use_sampling=True, sample_size=1000, profiling_row_limit=10000
    )
    profiler = BigqueryProfiler(config, BigQueryV2Report())

    with patch.object(
        profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=[],
    ):
        small = profiler.get_batch_kwargs(
            make_table(rows_count=500), "test_dataset", "test-project-123456"
        )
        assert "custom_sql" not in small

        large = profiler.get_batch_kwargs(
            make_table(rows_count=50_000), "test_dataset", "test-project-123456"
        )
        assert "TABLESAMPLE" not in large.get("custom_sql", "")
        assert large["row_count"] == 50_000


def test_batch_kwargs_rejects_invalid_identifier():
    # Identifiers are validated when they go into generated SQL, here the
    # partition-filtered SELECT.
    config = make_profiling_config()
    profiler = BigqueryProfiler(config, BigQueryV2Report())

    with patch.object(
        profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=["`date_col` = '2023-12-25'"],
    ):
        profiler.get_batch_kwargs(
            make_table(), "valid_dataset", "valid-project-123"
        )  # no raise

        with pytest.raises(ValueError, match="Invalid dataset identifier"):
            profiler.get_batch_kwargs(
                make_table(), "invalid`dataset", "valid-project-123"
            )


def test_batch_kwargs_partition_spec_classification():
    """A single-partition scan carries the partition key (PARTITION); an unpartitioned
    table and a window-widened scan do not (QUERY/FULL_TABLE), so the reported
    partitionSpec matches the data actually scanned."""
    # Windowing off, single partition column -> the scan is exactly one partition, so
    # the partition key is set.
    config = make_profiling_config(partition_datetime_window_days=None)
    profiler = BigqueryProfiler(config, BigQueryV2Report())
    with patch.object(
        profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=["`date` = '2023-12-25'"],
    ):
        partitioned = profiler.get_batch_kwargs(
            make_table(rows_count=1000, max_partition_id="20231225"),
            "test_dataset",
            "test-project-123456",
        )
        assert partitioned.get("partition") == "20231225"

    # No partition filters and no partition id -> unpartitioned; no partition key.
    with patch.object(
        profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=[],
    ):
        unpartitioned = profiler.get_batch_kwargs(
            make_table(rows_count=500),
            "test_dataset",
            "test-project-123456",
        )
        assert "partition" not in unpartitioned

    # A partition id exists but discovery produced no usable filter, so the profile is
    # a full-table/sample/limit scan. Labeling it with the partition id would
    # misdescribe the data, so the key must be omitted.
    with patch.object(
        profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=[],
    ):
        empty_predicate = profiler.get_batch_kwargs(
            make_table(rows_count=1000, max_partition_id="20231225"),
            "test_dataset",
            "test-project-123456",
        )
        assert "partition" not in empty_predicate

    # Windowing on (default) widens the scan to a range, so labeling it with the single
    # anchor partition id would misdescribe the data — the key must be omitted.
    windowed_config = make_profiling_config(partition_datetime_window_days=30)
    windowed_profiler = BigqueryProfiler(windowed_config, BigQueryV2Report())
    with patch.object(
        windowed_profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=["`date` = '2023-12-25'"],
    ):
        windowed = windowed_profiler.get_batch_kwargs(
            make_table(rows_count=1000, max_partition_id="20231225"),
            "test_dataset",
            "test-project-123456",
        )
        assert "partition" not in windowed


def test_predicate_scans_single_partition_ignores_operators_in_literals():
    """A range operator (or BETWEEN) that only appears inside a quoted STRING/Hive
    partition value must not be mistaken for a range predicate, so an exact equality
    scan keeps its single-partition label."""
    single = BigqueryProfiler._predicate_scans_single_partition
    # Equalities whose literal contains a comparison operator / BETWEEN are still one
    # partition each.
    assert single("`country` = 'a>b'")
    assert single("`region` = 'x<y'")
    assert single("`label` = 'BETWEEN us and them'")
    # Genuine generated ranges span several partitions.
    assert not single("`date` >= '2025-01-01' AND `date` < '2026-01-01'")
    assert not single("`ts` BETWEEN '2025-01-01' AND '2025-02-01'")
    # A same-day (zero-width) range still scans exactly one partition.
    assert single("`date` >= '2025-01-01' AND `date` <= '2025-01-01'")


def test_batch_kwargs_safety_limit_for_large_unsampled_table():
    """Without sampling enabled or an explicit row limit, a table with >1M rows should
    get a 100k safety LIMIT in the custom_sql to avoid accidentally full-scanning it.
    """
    config = make_profiling_config(use_sampling=False, profiling_row_limit=0)
    profiler = BigqueryProfiler(config, BigQueryV2Report())

    with patch.object(
        profiler.partition_discovery, "get_required_partition_filters", return_value=[]
    ):
        kwargs = profiler.get_batch_kwargs(
            make_table(name="big_table", rows_count=2_000_000),
            "ds",
            "test-project-123456",
        )

    assert "LIMIT 100000" in kwargs["custom_sql"]
    assert "TABLESAMPLE" not in kwargs["custom_sql"]


def test_batch_kwargs_sampling_with_partition_filter():
    """With a partition filter the custom_sql must apply the WHERE but must NOT emit
    TABLESAMPLE, even when sampling is enabled. BigQuery samples whole-table blocks before
    the WHERE and sizes the percentage from the whole-table row count, so a small target
    partition of a large table could come back empty; the downstream profiler samples the
    materialized partition instead.
    """
    config = make_profiling_config(use_sampling=True, sample_size=5000)
    profiler = BigqueryProfiler(config, BigQueryV2Report())

    with patch.object(
        profiler.partition_discovery,
        "get_required_partition_filters",
        return_value=["`event_date` = '2024-11-20'"],
    ):
        kwargs = profiler.get_batch_kwargs(
            make_table(name="events", rows_count=500_000), "ds", "test-project-123456"
        )

    assert "TABLESAMPLE" not in kwargs["custom_sql"]
    assert "WHERE" in kwargs["custom_sql"]
    assert "event_date" in kwargs["custom_sql"]


def test_external_table_deferred_in_get_workunits():
    """External tables must be routed to deferred partition discovery (wrapped in a
    DeferredExternalTable), not profiled synchronously in the main loop.
    """
    config = make_profiling_config(
        profile_external_tables=True, partition_profiling_enabled=True
    )
    profiler = BigqueryProfiler(config, BigQueryV2Report())
    table = make_table(name="ext_table", external=True)

    captured: dict = {}

    def fake_generate(profile_requests, deferred_external, **kwargs):
        captured["profile_requests"] = list(profile_requests)
        captured["deferred_external"] = list(deferred_external)
        return []

    with (
        patch.object(
            profiler.partition_discovery,
            "get_required_partition_filters",
            return_value=["`event_date` = '2024-11-20'"],
        ),
        patch.object(
            profiler,
            "generate_profile_workunits_with_deferred_partitions",
            side_effect=fake_generate,
        ),
    ):
        list(profiler.get_workunits("test-project-123456", {"ds": [table]}))

    assert captured["profile_requests"] == []
    assert len(captured["deferred_external"]) == 1
    deferred = captured["deferred_external"][0]
    assert deferred.bq_table is table
    assert deferred.db_name == "test-project-123456"
    assert deferred.schema_name == "ds"


def test_parse_external_table_ddl_classifies_partitioning():
    plain = parse_external_table_ddl(
        "CREATE EXTERNAL TABLE t (a INT64) OPTIONS (format='PARQUET', uris=['gs://b/*'])"
    )
    assert plain is not None and plain.confirms_unpartitioned(None)
    # Table metadata's source format overrides the DDL option.
    assert not plain.confirms_unpartitioned("ICEBERG")

    hive = parse_external_table_ddl(
        "CREATE OR REPLACE EXTERNAL TABLE t "
        "WITH PARTITION COLUMNS (dt DATE, `region` STRING, n INT64) "
        "OPTIONS (format='PARQUET', uris=['gs://b/*'])"
    )
    assert hive is not None and hive.declares_hive_partitioning
    assert list(hive.hive_partition_columns.items()) == [
        ("dt", "DATE"),
        ("region", "STRING"),
        ("n", "INT64"),
    ]

    # Plain CREATE TABLE and non-SQL text are never confirmed unpartitioned.
    for ddl in ["CREATE TABLE t (a INT64)", "NOT PARSEABLE DDL ((("]:
        parsed = parse_external_table_ddl(ddl)
        assert parsed is not None and not parsed.confirms_unpartitioned("PARQUET")
    assert parse_external_table_ddl("CREATE EXTERNAL TABLE t OPTIONS (x='open") is None


def test_external_table_undetermined_ddl_skips_not_full_scans():
    """An external table whose partition columns can't be resolved and whose DDL fails to
    parse (no hive-partitioning syntax) is undetermined, so discovery returns None (skip)
    rather than [] (which the profiler treats as confirmed-unpartitioned and full-scans).
    A cleanly-parsed DDL with no partitioning still returns [] (genuinely unpartitioned).
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        return []  # no INFORMATION_SCHEMA / sample rows

    undetermined = make_table(
        name="ext_bad_ddl", external=True, ddl="NOT PARSEABLE DDL ((("
    )
    assert (
        discovery._get_external_table_partition_filters(
            undetermined, "test-project-123456", "ds", execute
        )
        is None
    )

    unpartitioned = make_table(
        name="ext_plain",
        external=True,
        ddl="CREATE EXTERNAL TABLE ext_plain (a INT64, b STRING) "
        "OPTIONS (format='CSV', uris=['gs://bucket/*'])",
    )
    assert (
        discovery._get_external_table_partition_filters(
            unpartitioned, "test-project-123456", "ds", execute
        )
        == []
    )


def test_discover_preserves_info_schema_columns_when_type_lookup_and_ddl_empty():
    """INFORMATION_SCHEMA names the partition columns but the type lookup and the DDL
    fallback both come back empty. The columns must be kept with an unknown ("") type so
    the caller still treats the table as partitioned, rather than returning {} and
    full-scanning a known-partitioned table.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="typeless")

    def execute(query: str, job_config: Any, context: str) -> list:
        return []

    with (
        patch.object(
            discovery.info_schema,
            "get_partition_column_names",
            return_value=(["event_date"], True),
        ),
        patch.object(
            discovery.info_schema, "get_partition_column_types", return_value={}
        ),
    ):
        result = discovery._discover_partition_columns_with_types(
            table, "my-project", "ds", execute
        )

    assert result == {"event_date": ""}


def test_parse_external_table_ddl_ignores_markers_in_strings_and_comments():
    """Hive markers count only as real DDL, never inside a quoted value (URI, description
    with GoogleSQL backslash-escaped quotes) or a comment.
    """

    def declares(ddl: str) -> bool:
        parsed = parse_external_table_ddl(ddl)
        assert parsed is not None
        return parsed.declares_hive_partitioning

    assert not declares(
        "CREATE EXTERNAL TABLE t OPTIONS ("
        "uris = ['gs://bucket/hive_partitioning_mode=auto/*'], format='CSV')"
    )
    assert not declares(
        "CREATE EXTERNAL TABLE t (a STRING OPTIONS("
        'description="say \\"hi\\" WITH PARTITION COLUMNS")) '
        "OPTIONS (format='CSV') -- hive_partitioning_mode = 'AUTO'"
    )
    assert declares("CREATE EXTERNAL TABLE t OPTIONS (hive_partitioning_mode = 'AUTO')")
    assert declares(
        "CREATE EXTERNAL TABLE t OPTIONS (hive_partition_uri_prefix = r'gs://b')"
    )
    assert declares("CREATE EXTERNAL TABLE t WITH PARTITION COLUMNS")

    # A description with an escaped quote must not hide a real WITH PARTITION COLUMNS.
    escaped = parse_external_table_ddl(
        'CREATE EXTERNAL TABLE t (a STRING OPTIONS(description="a \\" b")) '
        "WITH PARTITION COLUMNS (dt DATE) OPTIONS (format='PARQUET')"
    )
    assert escaped is not None
    assert escaped.hive_partition_columns == {"dt": "DATE"}


def test_external_path_does_not_repeat_information_schema_queries():
    """The external path runs after INFORMATION_SCHEMA.COLUMNS (or its cache) and the
    probe already found nothing, so it must read the DDL rather than query COLUMNS again.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(
        name="ext_hive",
        external=True,
        ddl="CREATE EXTERNAL TABLE t WITH PARTITION COLUMNS (event_date DATE) "
        "OPTIONS (format='PARQUET', uris=['gs://bucket/*'])",
    )
    queries: List[str] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        queries.append(query)
        return []

    discovery._get_external_table_partition_filters(table, "my-project", "ds", execute)

    assert not any("INFORMATION_SCHEMA.COLUMNS" in q.upper() for q in queries)


def test_partition_discovery_cache_avoids_repeat_info_schema_queries():
    """The dataset-level partition metadata cache should be populated with a single
    INFORMATION_SCHEMA.COLUMNS query for the whole dataset, so per-table calls hit
    the cache and don't issue further queries.
    """
    profiler = BigqueryProfiler(make_profiling_config(), BigQueryV2Report())

    call_count = 0

    def execute(query: str, job_config: Any, context: str, *, location: str) -> list:
        nonlocal call_count
        assert location == "europe-west1"
        if "INFORMATION_SCHEMA.COLUMNS" in query and "is_partitioning_column" in query:
            call_count += 1
            return [
                SimpleNamespace(
                    table_name="table_a", column_name="event_date", data_type="DATE"
                ),
                SimpleNamespace(
                    table_name="table_b", column_name="run_date", data_type="DATE"
                ),
            ]
        return []

    with patch.object(profiler.query_executor, "execute_query_safely", new=execute):
        profiler._populate_partition_metadata_cache(
            "test-project-123456", "ds", "europe-west1"
        )
        profiler._populate_partition_metadata_cache(
            "test-project-123456", "ds", "europe-west1"
        )

    assert call_count == 1
    cache = profiler._partition_metadata_cache[("test-project-123456", "ds")]
    assert cache["table_a"]["partition_columns"] == ["event_date"]
    assert "table_b" in cache


def test_sampling_uses_known_columns_when_info_schema_unavailable():
    """When INFORMATION_SCHEMA.COLUMNS and DDL are both unavailable, sampling must still
    run using the partition columns the caller already resolved (from partition_info or
    the require-filter probe error), rather than bailing out.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="sampled")

    def execute(query: str, job_config: Any, context: str) -> list:
        # No INFORMATION_SCHEMA / DDL access; only the date-sample and verify queries work.
        if "INFORMATION_SCHEMA" in query or "DDL" in query:
            raise Exception("metadata unavailable")
        if "ORDER BY" in query:  # LATEST_BY_DATE_SAMPLE
            return [SimpleNamespace(event_date=date(2024, 11, 20))]
        if "SELECT 1" in query:  # _verify_partition_has_data
            return [SimpleNamespace(cnt=1)]
        return []

    filters = discovery._get_partitions_with_sampling(
        table,
        "my-project",
        "ds",
        execute,
        known_columns=["event_date"],
        known_column_types={"event_date": "DATE"},
    )

    assert filters is not None and len(filters) == 1
    assert "event_date" in filters[0]
    assert "2024-11-20" in filters[0]


def test_sampling_projects_ingestion_time_pseudo_column():
    """Ingestion-time partition columns (_PARTITIONTIME/_PARTITIONDATE) are omitted from
    SELECT *, so the sample query must project them explicitly; otherwise the sampled row
    never carries the value and sampling silently recovers nothing for ingestion-time
    tables (falling back to a yesterday guess instead of the real latest partition).
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="ingestion_time")
    seen_queries = []

    def execute(query: str, job_config: Any, context: str) -> list:
        seen_queries.append(query)
        if "INFORMATION_SCHEMA" in query or "DDL" in query:
            raise Exception("metadata unavailable")
        if "ORDER BY" in query:  # LATEST_BY_DATE_SAMPLE
            return [SimpleNamespace(_PARTITIONTIME=datetime(2024, 11, 20, 8, 0, 0))]
        if "SELECT 1" in query:  # _verify_partition_has_data
            return [SimpleNamespace(cnt=1)]
        return []

    filters = discovery._get_partitions_with_sampling(
        table,
        "my-project",
        "ds",
        execute,
        known_columns=["_PARTITIONTIME"],
        known_column_types={"_PARTITIONTIME": "TIMESTAMP"},
    )

    sample_query = next(q for q in seen_queries if "DESC" in q)  # LATEST_BY_DATE_SAMPLE
    assert "`_PARTITIONTIME`" in sample_query.split("FROM")[0], (
        "pseudo-column must be explicitly projected, not relied on via SELECT *"
    )
    # And the sampled value is actually consumed into a filter (not silently missed).
    assert filters is not None and len(filters) == 1
    assert "_PARTITIONTIME" in filters[0] and "2024-11-20" in filters[0]


def test_sampling_infers_temporal_type_for_untyped_datetime():
    """When INFORMATION_SCHEMA.COLUMNS and DDL are both unavailable the partition column
    type is unknown (""). A sampled DATETIME/TIMESTAMP value must still be widened to its
    partition's half-open range, not emitted as a single-instant equality that profiles
    only one row of the partition.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="untyped_ts")

    def execute(query: str, job_config: Any, context: str) -> list:
        if "INFORMATION_SCHEMA" in query or "DDL" in query:
            raise Exception("metadata unavailable")
        if "SELECT 1" in query:  # _verify_partition_has_data
            return [SimpleNamespace(cnt=1)]
        # date-sample / tablesample query returns a naive DATETIME value
        return [SimpleNamespace(event_ts=datetime(2024, 11, 20, 8, 30, 0))]

    filters = discovery._get_partitions_with_sampling(
        table,
        "my-project",
        "ds",
        execute,
        known_columns=["event_ts"],
        known_column_types={},  # unknown type — inference must come from the value
    )

    assert filters is not None and len(filters) == 1
    # A half-open range (>= .. AND < ..), not a single-instant equality.
    assert ">=" in filters[0] and "<" in filters[0]


def test_strategic_candidate_path_emits_half_open_range_for_timestamp():
    """The strategic-candidate discovery path (_test_date_candidate) must delegate a
    TIMESTAMP partition column to the same half-open range logic as direct discovery, so
    a candidate date yields a full-day range rather than an equality to a single instant.
    """

    class NoEnhanceDiscovery(PartitionDiscovery):
        def _verify_partition_has_data(self, *args: Any, **kwargs: Any) -> bool:
            return True

        def _enhance_partition_filters_with_actual_values(
            self,
            table: BigqueryTable,
            project: str,
            schema: str,
            required_columns: List[str],
            initial_filters: List[str],
            *args: Any,
            **kwargs: Any,
        ) -> Optional[List[str]]:
            # Isolate the candidate-filter construction from the co-occurrence enhancement.
            return initial_filters

    discovery = NoEnhanceDiscovery(make_profiling_config())
    table = make_table(partition_info=PartitionInfo(fields=("event_ts",), type="DAY"))

    def execute(query: str, job_config: Any, context: str) -> list:
        return []

    result = discovery._test_date_candidate(
        table,
        "test-project-123456",
        "ds",
        datetime(2025, 1, 15, 8, 30, 0, tzinfo=timezone.utc),
        "today",
        ["event_ts"],
        {"event_ts": "TIMESTAMP"},
        execute,
    )

    assert result == [
        "`event_ts` >= TIMESTAMP('2025-01-15 00:00:00+00:00') "
        "AND `event_ts` < TIMESTAMP('2025-01-16 00:00:00+00:00')"
    ]


def test_failed_columns_lookup_with_clean_probe_skips_table():
    """When the COLUMNS lookup fails but the fallback probe runs cleanly (no
    require_partition_filter error), the partition state is still unknown: a partitioned
    table with require_partition_filter=FALSE probes cleanly too. The table must be
    skipped (None), never treated as unpartitioned ([]) and full-scanned.
    """

    def execute(query: str, job_config: Any, context: str) -> list:
        raise RuntimeError("INFORMATION_SCHEMA unavailable")

    # Default _probe_required_partition_columns stub returns ([], None): a clean probe
    # that discovered no columns. That must not be read as "unpartitioned".
    discovery = PartitionDiscovery(make_profiling_config())

    filters = discovery.get_required_partition_filters(
        make_table(name="failed_columns_clean_probe"),
        "test-project-123456",
        "ds",
        execute,
    )

    assert filters is None


def test_probe_fallback_preserves_column_order():
    """When the COLUMNS lookup fails and the probe recovers columns from BigQuery's
    require-filter error, the coordinator must keep the error's column order — a composite
    partition key is positional, so sorting alphabetically would bind partition-id
    components to the wrong columns downstream.
    """
    seen_columns: List[List[str]] = []

    class OrderedProbeDiscovery(PartitionDiscovery):
        def _probe_required_partition_columns(
            self, *args: Any, **kwargs: Any
        ) -> Tuple[List[str], Optional[str]]:
            # BigQuery lists the columns in this order in the require-filter error;
            # alphabetical sorting would swap them to (event_date, region).
            return ["region", "event_date"], "requires filter over column(s)"

        def _get_partition_column_types(
            self,
            table: BigqueryTable,
            project: str,
            schema: str,
            partition_columns: List[str],
            *args: Any,
            **kwargs: Any,
        ) -> Dict[str, str]:
            seen_columns.append(list(partition_columns))
            return {}

    def execute(query: str, job_config: Any, context: str) -> list:
        raise RuntimeError("INFORMATION_SCHEMA unavailable")

    discovery = OrderedProbeDiscovery(make_profiling_config())
    discovery.get_required_partition_filters(
        make_table(name="composite_probe"), "test-project-123456", "ds", execute
    )

    assert seen_columns
    assert seen_columns[0] == ["region", "event_date"]


def test_ddl_columns_survive_type_lookup_failure():
    """A failed INFORMATION_SCHEMA type lookup must not drop the DDL-extracted partition
    columns: an empty dict is indistinguishable from an unpartitioned table and would
    trigger a full scan. The column is kept with an unknown ("") type instead.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        raise RuntimeError("INFORMATION_SCHEMA.COLUMNS unavailable")

    table = make_table(
        name="ddl_partitioned",
        ddl="CREATE TABLE ds.ddl_partitioned (event_date DATE) PARTITION BY event_date",
    )

    result = discovery.get_partition_columns_from_ddl(
        table, "test-project-123456", "ds", execute
    )

    assert result == {"event_date": ""}


def test_fallback_uses_range_for_temporal_column_not_full_scan():
    """When discovery falls back for a DATE/DATETIME/TIMESTAMP partition column, it must
    prune to a single recent partition with a granularity-aware half-open range rather than
    emit an IS NOT NULL full scan. Temporal columns are the most common partition type and
    the exact scan this feature exists to avoid; previously fallback_date was only applied
    to year/month/day component columns and real temporal columns silently got IS NOT NULL.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    filters = discovery._get_fallback_partition_filters(
        make_table(name="daily_events"),
        "test-project-123456",
        "ds",
        ["event_ts"],
        {"event_ts": "TIMESTAMP"},
    )

    # Pin the exact single-day bounds (not just "some range exists"): a regression that
    # widened the window (e.g. to 7 days or a year) would still contain ">=" and "<" but
    # would break the single-partition prune this test documents. Bounds are derived the
    # same way _get_fallback_partition_filters does: yesterday (UTC), floored to the day.
    lower_day = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    upper_day = lower_day + timedelta(days=1)
    assert filters == [
        f"`event_ts` >= TIMESTAMP('{lower_day} 00:00:00+00:00') "
        f"AND `event_ts` < TIMESTAMP('{upper_day} 00:00:00+00:00')"
    ]


def test_configured_iso_string_fallback_widens_temporal_partition():
    """A user-configured fallback_partition_values entry for a DATETIME/TIMESTAMP partition
    arrives as an ISO string. It must be normalized to a datetime and widened to the whole
    partition (half-open range), not emitted as a point equality that matches a single
    instant. A compact partition id (all-digit) must keep create_safe_filter's compact-id
    handling and must not be misread as a date.
    """
    discovery = PartitionDiscovery(
        make_profiling_config(fallback_partition_values={"event_ts": "2025-01-15"})
    )
    table = make_table(partition_info=PartitionInfo(fields=("event_ts",), type="DAY"))

    widened = discovery._create_fallback_filter_for_column(
        table, "event_ts", datetime(2025, 1, 15, tzinfo=timezone.utc), "TIMESTAMP"
    )
    # A date-only ISO string parses to a naive datetime, so the literal carries no offset;
    # the point is the half-open day range (not an equality to a single instant).
    assert widened == (
        "`event_ts` >= TIMESTAMP('2025-01-15 00:00:00') "
        "AND `event_ts` < TIMESTAMP('2025-01-16 00:00:00')"
    )

    # A compact partition id is all-digit (no ISO separators): it must not be parsed as a
    # date, so it stays on create_safe_filter's compact-id path (an equality), not widened.
    compact = discovery._parse_iso_temporal("20250115")
    assert compact is None

    # BigQuery DATETIME is timezone-naive: an offset-bearing string must not be widened
    # (the range builder would drop the offset and floor the wrong wall clock). It defers
    # to create_safe_filter, which rejects tz-bearing DATETIME, so the column falls back to
    # IS NOT NULL rather than a mis-floored range.
    naive_dt = discovery._value_filter(table, "dt", "2025-01-15T10:00:00", "DATETIME")
    assert ">=" in naive_dt and "<" in naive_dt
    # A tz-bearing DATETIME config value is not widened into a naive range; it defers to
    # create_safe_filter (which rejects it), so the column falls back to IS NOT NULL.
    discovery_tz = PartitionDiscovery(
        make_profiling_config(
            fallback_partition_values={"dt": "2025-01-15T10:00:00+05:00"}
        )
    )
    tz_result = discovery_tz._create_fallback_filter_for_column(
        make_table(), "dt", datetime(2025, 1, 15), "DATETIME"
    )
    assert "IS NOT NULL" in tz_result


def test_value_filter_widens_date_string_at_month_granularity():
    """A DATE partition column on a MONTH-granularity table holds whole-month partitions,
    so a configured DATE string must be widened to the month's half-open range rather than
    emitted as a single-day equality that matches only one day of the partition.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(partition_info=PartitionInfo(fields=("d",), type="MONTH"))

    result = discovery._value_filter(table, "d", "2025-01-15", "DATE")

    assert result == "`d` >= '2025-01-01' AND `d` < '2025-02-01'"


def test_partition_datetime_override_rejects_offset_bearing_datetime():
    """A configured partition_datetime carrying a UTC offset can't be expressed on a
    timezone-naive DATETIME column without silently dropping the offset (and flooring the
    wrong wall clock). The override must route through _value_filter's shared rejection so
    it is ignored with a warning instead of producing a mis-floored range.
    """
    report = BigQueryV2Report()
    offset_dt = datetime(2025, 1, 15, 10, 0, 0, tzinfo=timezone(timedelta(hours=5)))
    discovery = PartitionDiscovery(
        make_profiling_config(partition_datetime=offset_dt), report
    )

    filters = discovery._get_partition_datetime_override_filters(
        make_table(name="tz_override"), ["dt"], {"dt": "DATETIME"}
    )

    assert filters is None
    assert any(
        (w.title or "") == "partition_datetime not applied" for w in report.warnings
    )


def test_datetime_column_accepts_utc_aware_moment():
    """The offset-bearing DATETIME rejection must fire only for a *non-zero* offset. A
    UTC-aware moment (the internal fallback_date / strategic candidate dates are
    datetime.now(timezone.utc)-based) has a zero offset, so dropping it is a no-op: it
    must still widen to a range rather than degrade to a full scan.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(partition_info=PartitionInfo(fields=("dt",), type="DAY"))

    # Direct value: a UTC-aware datetime object widens like a naive one.
    direct = discovery._value_filter(
        table, "dt", datetime(2025, 1, 15, tzinfo=timezone.utc), "DATETIME"
    )
    assert direct == "`dt` >= '2025-01-15 00:00:00' AND `dt` < '2025-01-16 00:00:00'"

    # The fallback path passes a UTC-aware guessed date; it must prune to a range, not
    # fall through to IS NOT NULL.
    widened = discovery._create_fallback_filter_for_column(
        table, "dt", datetime(2025, 1, 15, tzinfo=timezone.utc), "DATETIME"
    )
    assert ">=" in widened and "<" in widened and "IS NOT NULL" not in widened


def test_fallback_date_component_unknown_type_scans_all():
    """A date-component column (e.g. `year`) with no known type can't be given a typed
    literal — an untyped `year = '2026'` string is rejected against an INT64 column — so
    the fallback must degrade to a full scan (IS NOT NULL) rather than emit that literal.
    """
    discovery = PartitionDiscovery(make_profiling_config())

    result = discovery._create_fallback_filter_for_column(
        make_table(name="component_no_type"), "year", datetime(2026, 3, 1), ""
    )

    assert result == "`year` IS NOT NULL"


def test_configured_int_fallback_infers_int64_for_untyped_column():
    """A user-configured integer fallback on a column with no known type must emit
    `col = 5` (INT64), not `col = '5'` — BigQuery rejects INT64 = STRING. Covers the
    fallback-filter builder path (_create_fallback_filter_for_column -> _value_filter).
    """
    discovery = PartitionDiscovery(
        make_profiling_config(fallback_partition_values={"shard": 5})
    )

    result = discovery._create_fallback_filter_for_column(
        make_table(name="int_fallback"), "shard", datetime(2026, 3, 1), ""
    )

    assert result == "`shard` = 5"


def test_process_non_date_columns_infers_int64_for_composite_constraint():
    """A discovered INT64 pick for one non-date column must constrain the next column as
    `col = 5`, not `col = '5'`: an untyped int would be quoted, BigQuery rejects
    INT64 = STRING, and later composite-key columns would end up unconstrained.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    queries: List[str] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        queries.append(query)
        if "shard" in context:
            return [SimpleNamespace(val=5, record_count=100)]
        return [SimpleNamespace(val="emea", record_count=50)]

    result_values: Dict[str, Any] = {}
    discovery._process_non_date_columns(
        ["shard", "region"],
        "`p`.`d`.`t`",
        [],
        {},  # empty type map — forces inference
        10,
        execute,
        make_table(),
        result_values,
    )

    region_query = next(q for q in queries if "region" in q)
    assert "`shard` = 5" in region_query
    assert "`shard` = '5'" not in region_query


def test_partition_column_types_backfills_pseudo_columns():
    """INFORMATION_SCHEMA.COLUMNS never lists the ingestion-time pseudo-columns, so
    get_partition_column_types must backfill their fixed BigQuery types
    (_PARTITIONTIME -> TIMESTAMP) rather than leaving the pseudo-column untyped, which
    would force a string point-equality instead of a typed half-open range downstream.
    """
    info_schema = InfoSchemaQueries()

    def execute(query: str, job_config: Any, context: str) -> list:
        return [SimpleNamespace(column_name="region", data_type="STRING")]

    types = info_schema.get_partition_column_types(
        make_table(name="ingestion_time"),
        "test-project-123456",
        "ds",
        ["region", "_PARTITIONTIME"],
        execute,
    )

    assert types == {"region": "STRING", "_PARTITIONTIME": "TIMESTAMP"}


def test_partition_column_types_keeps_pseudo_columns_on_lookup_failure():
    """The pseudo-column types are fixed and query-independent, so a failed
    INFORMATION_SCHEMA.COLUMNS lookup must still return them — only the real column's
    type is lost, not _PARTITIONTIME/_PARTITIONDATE.
    """
    info_schema = InfoSchemaQueries()

    def failing_execute(query: str, job_config: Any, context: str) -> list:
        raise RuntimeError("COLUMNS query timed out")

    types = info_schema.get_partition_column_types(
        make_table(name="ingestion_time"),
        "test-project-123456",
        "ds",
        ["region", "_PARTITIONTIME"],
        failing_execute,
    )

    assert types == {"_PARTITIONTIME": "TIMESTAMP"}


def test_range_partition_uses_max_bucket_not_most_recently_modified():
    """INFORMATION_SCHEMA.PARTITIONS is ordered by last-modified, not bucket value. For a
    RANGE partition the lower-bound scan `col >= floor` must anchor on the MAX bucket floor
    (nothing exists above it, so it can't over-select) rather than the most-recently
    modified mid-range bucket, whose `>=` would also pull in every higher bucket.
    """
    info = InfoSchemaQueries(report=None)
    table = make_table(
        name="ranged",
        partition_info=PartitionInfo(fields=("bucket",), type=RANGE_PARTITION_NAME),
    )

    def execute(query: str, job_config: Any, context: str) -> list:
        # The numeric-max query orders by SAFE_CAST(partition_id AS INT64) DESC and returns
        # the true top bucket (300). The modified-ordered fetch deliberately OMITS 300
        # (the rarely-modified top bucket that falls outside its LIMIT) so this test only
        # passes when the dedicated max-bucket query is actually used — the pre-fix
        # fallback of max-over-modified-rows would resolve 200, not 300.
        if "SAFE_CAST(partition_id AS INT64) DESC" in query:
            return [SimpleNamespace(partition_id="300")]
        return [
            SimpleNamespace(partition_id="100"),
            SimpleNamespace(partition_id="200"),
            SimpleNamespace(partition_id="150"),
        ]

    def verify(*args: Any, **kwargs: Any) -> bool:
        return True

    filters = info.get_partition_filters_from_information_schema(
        table,
        "test-project-123456",
        "ds",
        ["bucket"],
        execute,
        verify,
        {"bucket": "INT64"},
    )

    assert filters == ["`bucket` >= 300"]


def test_cache_empty_metadata_skips_per_table_schema_query():
    # A present-but-empty cached metadata entry is authoritative: the table is
    # unpartitioned. Discovery must return [] without falling back to the per-table
    # INFORMATION_SCHEMA.COLUMNS query (the redundant query the cache exists to avoid).
    class GuardDiscovery(PartitionDiscovery):
        def _get_partition_columns_from_schema(
            self, *args: Any, **kwargs: Any
        ) -> Tuple[List[str], bool]:
            raise AssertionError("per-table COLUMNS query should have been skipped")

    discovery = GuardDiscovery(make_profiling_config())
    table = make_table(name="plain")

    result = discovery.get_required_partition_filters(
        table,
        "test-project-123456",
        "ds",
        lambda *a, **k: [],
        cached_partition_metadata={"partition_columns": [], "column_types": {}},
    )

    assert result == []


def test_date_column_hour_granularity_degrades_to_day():
    """A DATE partition column cannot express an hour. If the table's partition granularity
    is HOUR, an hourly range would floor both bounds to the same YYYY-MM-DD and match zero
    rows; the filter must degrade to a full-day range (mirroring FilterBuilder's guard).
    """
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(
        partition_info=PartitionInfo(fields=("event_date",), type="HOUR")
    )

    result = discovery._value_filter(
        table, "event_date", datetime(2025, 1, 15, 10, 30), "DATE"
    )

    assert result == "`event_date` >= '2025-01-15' AND `event_date` < '2025-01-16'"


def test_guessed_fallback_date_emits_warning():
    """Narrowing a temporal partition to a guessed fallback date (yesterday) without
    verifying it holds rows can yield a zero-row profile for infrequently-loaded tables,
    so the fallback must warn operators to pin a known-populated partition.
    """
    report = BigQueryV2Report()
    discovery = PartitionDiscovery(make_profiling_config(), report)

    filters = discovery._get_fallback_partition_filters(
        make_table(name="weekly_events"),
        "test-project-123456",
        "ds",
        ["event_ts"],
        {"event_ts": "TIMESTAMP"},
    )

    # The column is still pruned to a range (not a full scan)...
    assert filters and ">=" in filters[0] and "<" in filters[0]
    # ...but the guess is surfaced so operators know the profile may be empty.
    assert any("guessed a fallback date" in (w.title or "") for w in report.warnings)


def test_unresolved_date_column_keeps_is_not_null_placeholder():
    """In a composite key, a date column that the date path could not resolve to a concrete
    value must keep its IS NOT NULL placeholder (so a require_partition_filter table still
    gets a predicate for it) and be reported as unresolved, rather than being dropped.
    """
    report = BigQueryV2Report()

    class TypedDiscovery(PartitionDiscovery):
        def _get_partition_column_types(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, str]:
            return {"event_date": "DATE", "other_date": "DATE"}

    discovery = TypedDiscovery(make_profiling_config(), report)

    def execute(query: str, job_config: Any, context: str) -> list:
        return []

    result = discovery._enhance_partition_filters_with_actual_values(
        make_table(name="composite_dates"),
        "test-project-123456",
        "ds",
        ["event_date", "other_date"],
        # event_date resolved; other_date only had the IS NOT NULL placeholder.
        ["`event_date` = '2025-01-15'", "`other_date` IS NOT NULL"],
        execute,
    )

    assert result is not None
    assert "`event_date` = '2025-01-15'" in result
    assert "`other_date` IS NOT NULL" in result
    assert any("fell back to full scan" in (w.title or "") for w in report.warnings)


def test_enhance_infers_int64_for_untyped_discovered_component():
    """A year/month/day component with no known type enters _enhance as an IS NOT NULL
    placeholder and is resolved here by discovering its actual value. The discovered INT64
    must be emitted as `month = 12`, not `month = '12'` (BigQuery rejects INT64 = STRING) —
    the same inference _find_max_component_within_constraint applies.
    """

    class TypedDiscovery(PartitionDiscovery):
        def _get_partition_column_types(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, str]:
            return {"event_date": "DATE"}  # month has no known type

    discovery = TypedDiscovery(make_profiling_config())

    def execute(query: str, job_config: Any, context: str) -> list:
        if context == "discover values for month":
            return [SimpleNamespace(col_value=12, row_count=100)]
        return []

    result = discovery._enhance_partition_filters_with_actual_values(
        make_table(name="date_components"),
        "test-project-123456",
        "ds",
        ["event_date", "month"],
        ["`event_date` = '2025-01-15'", "`month` IS NOT NULL"],
        execute,
    )

    assert result is not None
    assert "`month` = 12" in result
    assert "`month` = '12'" not in result


def test_partition_fetch_job_config_applies_timeout_and_byte_cap():
    """partition_fetch_timeout must actually reach the fetch jobs (as job_timeout_ms), and
    partition_fetch_max_bytes_billed must cap bytes billed only when configured.
    """
    capped = PartitionDiscovery(
        make_profiling_config(
            partition_fetch_timeout=45, partition_fetch_max_bytes_billed=1024
        )
    )
    job_config = capped._partition_fetch_job_config()
    # The BigQuery client round-trips job_timeout_ms as a string; compare numerically.
    assert int(job_config.job_timeout_ms) == 45000
    assert int(job_config.maximum_bytes_billed) == 1024

    uncapped = PartitionDiscovery(make_profiling_config(partition_fetch_timeout=10))
    job_config = uncapped._partition_fetch_job_config()
    assert int(job_config.job_timeout_ms) == 10000
    assert job_config.maximum_bytes_billed is None


def test_profiling_field_accepts_profiling_config_instance():
    """A caller may build the config in code and pass a ProfilingConfig instance for
    `profiling`. Retyping the field to the BigQueryProfilingConfig subclass must not break
    that: the before-validator coerces the instance to a dict so re-validation succeeds.
    """
    config = BigQueryV2Config.parse_obj(
        {
            "project_id": "test-project-123456",
            "profiling": ProfilingConfig(enabled=True, profile_table_level_only=True),
        }
    )

    assert isinstance(config.profiling, BigQueryProfilingConfig)
    assert config.profiling.enabled is True
    assert config.profiling.profile_table_level_only is True


def test_infer_component_type_uses_int64_only_for_genuine_int():
    """A discovered value with an unknown column type is typed from its Python type: a
    genuine int is INT64 (so `col = 5`, not `col = '5'`), while a Hive-style string stays
    unknown/quoted. bool is not INT64. A known type is passed through untouched.
    """
    infer = PartitionDiscovery._infer_component_type
    assert infer("", 5) == "INT64"
    assert infer(None, 5) == "INT64"
    assert infer("", "12") == ""  # Hive-style string component stays quoted
    assert infer("", True) == ""  # bool is not an INT64 column
    assert infer("STRING", 5) == "STRING"  # known type wins
    # A discovered temporal value is typed so _value_filter can widen it to a range:
    # tz-aware datetime -> TIMESTAMP (BigQuery reads TIMESTAMP back as UTC), naive
    # datetime -> DATETIME, plain date -> DATE.
    assert infer("", datetime(2024, 11, 20, 8, tzinfo=timezone.utc)) == "TIMESTAMP"
    assert infer("", datetime(2024, 11, 20, 8)) == "DATETIME"
    assert infer("", date(2024, 11, 20)) == "DATE"
    assert infer("DATE", datetime(2024, 11, 20, 8)) == "DATE"  # known type wins


def test_filters_from_partition_values_infers_int64_for_untyped_int():
    """A discovered integer component with no entry in the type map must emit `col = 5`
    (INT64), not `col = '5'` (BigQuery rejects INT64 = STRING). A string value stays
    quoted.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    filters = discovery._filters_from_partition_values(
        make_table(),
        {"month": 5, "region": "emea"},
        {},  # empty type map — forces inference
    )
    assert "`month` = 5" in filters
    assert "`region` = 'emea'" in filters


def test_find_max_component_orders_numerically_for_string_components():
    """Unpadded Hive-style string components ('1'..'12') must be ordered numerically so the
    max month is '12', not lexicographic '9'. The generated query casts to INT64 in ORDER
    BY while the discovered value stays a quoted string.
    """
    discovery = PartitionDiscovery(make_profiling_config())
    captured: Dict[str, str] = {}

    def execute(query: str, job_config: Any, context: str) -> list:
        captured["query"] = query
        return [SimpleNamespace(val="12")]

    result_values: Dict[str, Any] = {}
    filters = discovery._find_max_component_within_constraint(
        "month",
        "`p`.`d`.`t`",
        ["`year` = '2024'"],
        execute,
        result_values,
        {},  # unknown component type
        "year=2024",
    )

    assert "SAFE_CAST(`month` AS INT64) DESC" in captured["query"]
    assert filters == ["`month` = '12'"]
    assert result_values["month"] == "12"


def test_test_date_candidate_untyped_component_scans_column():
    """An untyped date component (e.g. `month` with no known type) must fall back to
    IS NOT NULL rather than an unquoted/quoted-mismatch literal, matching the fallback
    path (create_safe_filter would emit month = '03', rejected on an INT64 column). A
    candidate that pins nothing else is no candidate: it prunes nothing, and its
    existence check would pass on any populated table and win with a full scan.
    """

    class LiveProbe(PartitionDiscovery):
        def _verify_partition_has_data(self, *args: Any, **kwargs: Any) -> bool:
            return True

        def _enhance_partition_filters_with_actual_values(
            self,
            table: BigqueryTable,
            project: str,
            schema: str,
            required_columns: List[str],
            initial_filters: List[str],
            *args: Any,
            **kwargs: Any,
        ) -> Optional[List[str]]:
            return initial_filters

    discovery = LiveProbe(make_profiling_config())
    when = datetime(2024, 3, 9, tzinfo=timezone.utc)
    pinned = discovery._test_date_candidate(
        make_table(),
        "test-project-123456",
        "ds",
        when,
        "strategic candidate",
        ["event_date", "month"],
        {"event_date": "DATE"},  # month has no known type
        lambda q, j, c: [],
    )
    assert pinned is not None and "`month` IS NOT NULL" in pinned
    assert any("event_date" in f for f in pinned)

    unpinned = discovery._test_date_candidate(
        make_table(),
        "test-project-123456",
        "ds",
        when,
        "strategic candidate",
        ["year", "month"],
        {},  # nothing typed: every column degrades to IS NOT NULL
        lambda q, j, c: [],
    )
    assert unpinned is None


def test_verify_partition_has_data_bounds_probe_with_fetch_config():
    """The existence-check probe scans the whole table filtered only by the candidate
    predicates, so it must carry partition_fetch_timeout / partition_fetch_max_bytes_billed
    like every other fetch — a bare QueryJobConfig would let a broad filter blow past the
    guardrails.
    """
    discovery = PartitionDiscovery(
        make_profiling_config(
            partition_fetch_timeout=30, partition_fetch_max_bytes_billed=2048
        )
    )
    captured: Dict[str, Any] = {}

    def execute(query: str, job_config: Any, context: str) -> list:
        captured["job_config"] = job_config
        return [SimpleNamespace(n=1)]

    ok = discovery._verify_partition_has_data(
        make_table(),
        "test-project-123456",
        "ds",
        ["`event_date` = '2025-01-15'"],
        execute,
    )

    assert ok is True
    assert int(captured["job_config"].job_timeout_ms) == 30000
    assert int(captured["job_config"].maximum_bytes_billed) == 2048


def test_sampling_probe_bounds_job_config():
    """LATEST_BY_DATE_SAMPLE does an ORDER BY date DESC that scans+sorts the whole table
    before LIMIT, and this sampling path is the last resort after earlier discovery has
    already timed out. It must honour the fetch timeout / byte cap rather than run
    unbounded.
    """
    discovery = PartitionDiscovery(
        make_profiling_config(
            partition_fetch_timeout=25, partition_fetch_max_bytes_billed=4096
        )
    )
    captured: Dict[str, Any] = {}

    def execute(query: str, job_config: Any, context: str) -> list:
        if context == "partition sampling":
            captured["job_config"] = job_config
            return [SimpleNamespace(event_date="2025-01-15")]
        if context == "partition verification":
            return [SimpleNamespace(n=1)]
        return []  # INFORMATION_SCHEMA / DDL lookups find nothing

    result = discovery._get_partitions_with_sampling(
        make_table(name="sampled"),
        "test-project-123456",
        "ds",
        execute,
        known_columns=["event_date"],
        known_column_types={"event_date": "DATE"},
    )

    assert result is not None
    assert int(captured["job_config"].job_timeout_ms) == 25000
    assert int(captured["job_config"].maximum_bytes_billed) == 4096


def test_test_date_candidate_int_fallback_infers_int64():
    """When a strategic-candidate column isn't a date component but has a configured
    integer fallback, the emitted filter must be `col = 5` (INT64), not `col = '5'`
    (rejected on an INT64 column).
    """

    class LiveProbe(PartitionDiscovery):
        def _verify_partition_has_data(self, *args: Any, **kwargs: Any) -> bool:
            return True

        def _enhance_partition_filters_with_actual_values(
            self,
            table: BigqueryTable,
            project: str,
            schema: str,
            required_columns: List[str],
            initial_filters: List[str],
            *args: Any,
            **kwargs: Any,
        ) -> Optional[List[str]]:
            return initial_filters

    discovery = LiveProbe(make_profiling_config(fallback_partition_values={"shard": 5}))
    result = discovery._test_date_candidate(
        make_table(),
        "test-project-123456",
        "ds",
        datetime(2024, 3, 9, tzinfo=timezone.utc),
        "strategic candidate",
        ["shard"],
        {},  # empty type map — shard has no known type
        lambda q, j, c: [],
    )
    assert result == ["`shard` = 5"]


def test_max_partition_id_needs_a_resolved_type_even_with_partition_info():
    # An untyped id would become a midnight equality on a TIMESTAMP column or an
    # uncastable literal, so the zero-scan path must defer to query-based discovery.
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(max_partition_id="20241115")
    table.partition_info = make_partition_info("DAY", "event_ts", ["event_ts"])  # type: ignore[assignment]

    assert (
        discovery._get_partition_filters_from_max_partition_id(table, ["event_ts"], {})
        is None
    )


def test_external_table_unpruned_fallback_is_skipped():
    # The orchestrator skips an external table with no usable values (the scan is
    # unbounded), so an all-IS NOT NULL fallback must not full-scan it instead.
    discovery = PartitionDiscovery(make_profiling_config())

    filters = discovery._get_fallback_partition_filters(
        make_table(name="ext", external=True),
        "test-project-123456",
        "ds",
        ["region"],
        {"region": "STRING"},
    )

    assert filters == []


def test_strategic_value_lookup_runs_only_for_the_winning_candidate():
    looked_up: List[List[str]] = []

    class CountingDiscovery(PartitionDiscovery):
        def _get_partition_info_from_table_query(
            self, *args: Any, **kwargs: Any
        ) -> Dict[str, PartitionValue]:
            return {}

        def _verify_partition_has_data(self, *args: Any, **kwargs: Any) -> bool:
            return True

        def _enhance_partition_filters_with_actual_values(
            self,
            table: BigqueryTable,
            project: str,
            schema: str,
            required_columns: List[str],
            initial_filters: List[str],
            *args: Any,
            **kwargs: Any,
        ) -> Optional[List[str]]:
            looked_up.append(initial_filters)
            return initial_filters

    discovery = CountingDiscovery(make_profiling_config())

    filters = discovery._find_real_partition_values(
        make_table(name="date_tbl"),
        "test-project-123456",
        "ds",
        ["event_date"],
        lambda *a, **k: [],
        column_types={"event_date": "DATE"},
    )

    assert filters is not None
    assert looked_up == [filters]


def test_tablesample_is_skipped_on_a_require_filter_table():
    # BigQuery rejects a query without a partition predicate on these tables, and
    # TABLESAMPLE has none, so on a non-date (RANGE) partition it could only fail.
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="t")
    table.partition_info = make_partition_info("RANGE", "region_id", ["region_id"])  # type: ignore[assignment]
    sent: List[str] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        sent.append(query)
        return []

    assert (
        discovery._get_partitions_with_sampling(
            table,
            "test-project-123456",
            "ds",
            execute,
            known_columns=["region_id"],
            known_column_types={"region_id": "INT64"},
        )
        is None
    )
    assert sent == []


def test_date_sample_still_runs_on_a_require_filter_table():
    # The date sample filters `WHERE <date col> IS NOT NULL`, a predicate on the
    # partitioning column, so BigQuery accepts it on a require-filter table.
    discovery = PartitionDiscovery(make_profiling_config())
    table = make_table(name="t")
    table.partition_info = make_partition_info("DAY", "event_date", ["event_date"])  # type: ignore[assignment]
    sent: List[str] = []

    def execute(query: str, job_config: Any, context: str) -> list:
        sent.append(query)
        return []

    discovery._get_partitions_with_sampling(
        table,
        "test-project-123456",
        "ds",
        execute,
        known_columns=["event_date"],
        known_column_types={"event_date": "DATE"},
    )

    assert len(sent) == 1
    assert "`event_date` IS NOT NULL" in sent[0]
    assert "TABLESAMPLE" not in sent[0]
