from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Set

from datahub.emitter.mce_builder import make_ts_millis
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.unity.assertion import (
    COMMIT_FRESHNESS_CHECK,
    DAILY_ROW_COUNT_CHECK,
    TOTAL_ROW_COUNT_CHECK,
    CheckRun,
    CheckSpec,
    build_assertion_info_mcp,
    build_assertion_run_event_mcp,
    build_data_platform_instance_mcp,
    is_non_verdict_status,
    make_dq_assertion_urn,
    map_status_to_result_type,
)
from datahub.ingestion.source.unity.config import UnityCatalogDataQualityConfig
from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy
from datahub.ingestion.source.unity.proxy_types import TableReference
from datahub.ingestion.source.unity.report import UnityCatalogReport

# Databricks anomaly-detection writes one row per scan per table to this metastore-wide
# system table, with a real verdict (status) per check. We read those verdicts rather
# than deriving our own from raw profile metrics. The per-check results are top-level
# STRUCT columns (freshness, completeness); schema:
# https://docs.databricks.com/aws/en/admin/system-tables/data-quality-monitoring
RESULTS_TABLE = "system.data_quality_monitoring.table_results"

# Filtered on the time window only: the results table holds rows just for tables with
# anomaly detection enabled, so matching table_id against the ingested tables in Python
# keeps the statement small however many tables were ingested. Ordered by scan time so
# each assertion's run events arrive oldest first and the latest verdict lands last.
_QUERY_TEMPLATE = """\
SELECT {columns}
FROM {table}
WHERE event_time >= ? AND event_time <= ?
ORDER BY event_time
"""


def _as_utc(dt: datetime) -> datetime:
    # The SQL connector may hand back naive datetimes that denote UTC; attach the zone
    # so .timestamp() does not reinterpret them in the local timezone.
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_iso(value: object) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


@dataclass(frozen=True)
class _CheckColumns:
    # Row-count checks report last_value as the aggregate and the predicted min/max
    # band on nativeResults; the freshness check's values are timestamps, so they all
    # go on nativeResults instead of actualAggValue.

    spec: CheckSpec
    struct_path: str
    is_row_count: bool

    def select_columns(self) -> List[str]:
        prefix = self.spec.native_type
        path = self.struct_path
        columns = [
            f"{path}.status AS {prefix}_status",
            f"{path}.error_code AS {prefix}_error_code",
            f"{path}.last_value AS {prefix}_last_value",
        ]
        if self.is_row_count:
            columns.append(
                f"{path}.min_predicted_value AS {prefix}_min_predicted_value"
            )
            columns.append(
                f"{path}.max_predicted_value AS {prefix}_max_predicted_value"
            )
        else:
            columns.append(f"{path}.predicted_value AS {prefix}_predicted_value")
        return columns

    def status(self, record: Dict[str, object]) -> Optional[str]:
        value = record.get(f"{self.spec.native_type}_status")
        return str(value) if value is not None else None

    def error_code(self, record: Dict[str, object]) -> Optional[str]:
        value = record.get(f"{self.spec.native_type}_error_code")
        return str(value) if value is not None else None

    def build_run(
        self,
        record: Dict[str, object],
        table_id: str,
        timestamp_millis: int,
        result_type: str,
    ) -> CheckRun:
        prefix = self.spec.native_type
        error_code = self.error_code(record)
        native: Dict[str, str] = {}
        if error_code is not None:
            native["error_code"] = error_code

        last_value = record.get(f"{prefix}_last_value")
        actual_agg_value: Optional[float] = None
        if self.is_row_count:
            if last_value is not None:
                try:
                    actual_agg_value = float(str(last_value))
                except ValueError:
                    # Keep the raw value visible rather than dropping the verdict.
                    native["last_value"] = str(last_value)
            for suffix in ("min_predicted_value", "max_predicted_value"):
                value = record.get(f"{prefix}_{suffix}")
                if value is not None:
                    native[suffix] = str(value)
        else:
            if last_value is not None:
                native["last_value"] = _to_iso(last_value)
            predicted = record.get(f"{prefix}_predicted_value")
            if predicted is not None:
                native["predicted_value"] = _to_iso(predicted)

        return CheckRun(
            result_type=result_type,
            timestamp_millis=timestamp_millis,
            # Scoped to the table: tables scanned at the same instant are separate runs.
            run_id=f"{table_id}-{timestamp_millis}",
            actual_agg_value=actual_agg_value,
            native_results=native,
        )


_CHECKS: List[_CheckColumns] = [
    _CheckColumns(COMMIT_FRESHNESS_CHECK, "freshness.commit_freshness", False),
    _CheckColumns(DAILY_ROW_COUNT_CHECK, "completeness.daily_row_count", True),
    _CheckColumns(TOTAL_ROW_COUNT_CHECK, "completeness.total_row_count", True),
]


class UnityCatalogDataQualityExtractor:
    def __init__(
        self,
        config: UnityCatalogDataQualityConfig,
        report: UnityCatalogReport,
        proxy: UnityCatalogApiProxy,
        dataset_urn_builder: Callable[[TableReference], str],
        end_time: datetime,
        platform_instance: Optional[str] = None,
    ) -> None:
        self.config = config
        self.report = report
        self.proxy = proxy
        self.dataset_urn_builder = dataset_urn_builder
        self.end_time = end_time
        self.platform_instance = platform_instance
        # Assertion definitions are emitted once; run events are emitted per scan.
        # Bounded by the monitored tables, not the scans: at most three URNs per table
        # with anomaly detection enabled (a few hundred KB for ten thousand tables).
        self._emitted_assertion_urns: Set[str] = set()

    def get_workunits(
        self, tables_by_id: Mapping[str, TableReference]
    ) -> Iterable[MetadataWorkUnit]:
        """Emit assertions and run events for tables keyed by Unity Catalog table_id.

        Workunits are not primary-source: the assertions seen depend on which scans
        fall in the window, so stale-entity removal must not soft-delete the ones a
        later run does not see.
        """
        if not tables_by_id:
            return

        end = _as_utc(self.end_time)
        start = end - timedelta(days=self.config.max_window_days)
        rows = iter(
            self.proxy.stream_sql_query_or_raise(self._build_query(), (start, end))
        )
        rows_matched = 0
        while True:
            try:
                row = next(rows)
            except StopIteration:
                break
            except Exception as e:
                self.report.num_quality_query_failures += 1
                self.report.warning(
                    title="Failed to read data quality monitoring results",
                    message="Could not query the anomaly-detection results system "
                    "table. Possible causes include a missing SELECT grant on it "
                    "(account-admin only by default), a warehouse timeout, or a "
                    "connection error.",
                    context=RESULTS_TABLE,
                    exc=e,
                )
                return

            record = row.asDict()
            table_id = record.get("table_id")
            table_ref = (
                tables_by_id.get(str(table_id)) if table_id is not None else None
            )
            if table_ref is None:
                continue
            rows_matched += 1
            try:
                workunits = list(self._process_row(record, table_ref))
            except Exception as e:
                # One malformed row must not drop every other table's results.
                self.report.num_quality_rows_failed += 1
                self.report.warning(
                    title="Failed to process a data quality result",
                    message="Skipped one anomaly-detection result row that could not "
                    "be converted to assertions.",
                    context=f"table_id={table_id}",
                    exc=e,
                )
                continue
            yield from workunits

        if rows_matched == 0:
            self.report.info(
                title="No data quality results found",
                message="No anomaly-detection results matched the ingested tables. "
                "Anomaly detection may not be enabled on them, or no scan ran in "
                "the window.",
                context=(
                    f"{RESULTS_TABLE}, window {start.isoformat()} to "
                    f"{end.isoformat()}, {len(tables_by_id)} tables queried"
                ),
            )

    def _process_row(
        self, record: Dict[str, object], table_ref: TableReference
    ) -> Iterable[MetadataWorkUnit]:
        self.report.num_quality_scan_rows_read += 1
        timestamp_millis = self._to_millis(record.get("event_time"))
        if timestamp_millis is None:
            self.report.num_quality_rows_failed += 1
            self.report.warning(
                title="Skipped data quality result with an unreadable event_time",
                message="The scan time could not be read, so its verdicts are not "
                "published.",
                context=f"table_id={record.get('table_id')}, "
                f"event_time={record.get('event_time')!r}",
            )
            return
        dataset_urn = self.dataset_urn_builder(table_ref)

        for check in _CHECKS:
            status = check.status(record)
            result_type = map_status_to_result_type(status, check.error_code(record))
            if result_type is None:
                if is_non_verdict_status(status):
                    self.report.num_quality_checks_skipped += 1
                else:
                    self.report.num_quality_checks_unrecognised_status += 1
                    self.report.warning(
                        title="Unrecognised data quality status",
                        message="An anomaly-detection check reported a status this "
                        "connector does not map to a pass or fail; it was skipped.",
                        context=f"check={check.spec.key}, status={status}",
                        log=False,
                    )
                continue
            run = check.build_run(
                record, str(record.get("table_id")), timestamp_millis, result_type
            )

            assertion_urn = make_dq_assertion_urn(dataset_urn, check.spec.key)
            if assertion_urn not in self._emitted_assertion_urns:
                self._emitted_assertion_urns.add(assertion_urn)
                self.report.num_quality_assertions_emitted += 1
                yield build_assertion_info_mcp(
                    check.spec, assertion_urn, dataset_urn
                ).as_workunit(is_primary_source=False)
                yield build_data_platform_instance_mcp(
                    assertion_urn, self.platform_instance
                ).as_workunit(is_primary_source=False)

            self.report.num_quality_run_events_emitted += 1
            yield build_assertion_run_event_mcp(
                run, assertion_urn, dataset_urn
            ).as_workunit(is_primary_source=False)

    def _build_query(self) -> str:
        columns = ["table_id", "event_time"]
        for check in _CHECKS:
            columns.extend(check.select_columns())
        return _QUERY_TEMPLATE.format(
            columns=",\n       ".join(columns), table=RESULTS_TABLE
        )

    @staticmethod
    def _to_millis(event_time: object) -> Optional[int]:
        # event_time is a non-null TIMESTAMP, which the connector returns as a
        # datetime; anything else is unexpected and the caller skips the row rather
        # than guessing a time for it.
        if isinstance(event_time, datetime):
            return make_ts_millis(_as_utc(event_time))
        return None
