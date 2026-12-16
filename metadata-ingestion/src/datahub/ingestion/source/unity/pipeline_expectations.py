import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from datahub.emitter.mce_builder import make_ts_millis
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.unity.assertion import (
    PipelineExpectationAssertion,
    build_assertion_run_event_mcp,
    build_data_platform_instance_mcp,
    build_expectation_info_mcp,
    make_expectation_assertion_urn,
)
from datahub.ingestion.source.unity.config import (
    UnityCatalogPipelineExpectationsConfig,
)
from datahub.ingestion.source.unity.identifier_helper import (
    split_databricks_identifier,
)
from datahub.ingestion.source.unity.proxy import UnityCatalogApiProxy
from datahub.ingestion.source.unity.proxy_types import TableReference
from datahub.ingestion.source.unity.report import UnityCatalogReport

logger = logging.getLogger(__name__)

# Event-log schema:
# https://docs.databricks.com/aws/en/ldp/monitor-event-log-schema
_FLOW_PROGRESS = "flow_progress"
_UPDATE_PROGRESS = "update_progress"
_CREATE_UPDATE = "create_update"
# The first update_progress states of an update; with create_update they mark its start.
_START_STATES = frozenset({"QUEUED", "CREATED"})
_COMPLETED = "COMPLETED"
# The states Databricks' own event-log queries use for the end of an update.
_TERMINAL_STATES = frozenset({_COMPLETED, "FAILED", "CANCELED"})

# Timestamps come as e.g. 2026-09-11T00:00:00.123Z or 2026-09-11T00:00:00.123+0000,
# with any number of fractional digits. Parsed by hand: datetime.fromisoformat before
# Python 3.11 only takes 3 or 6 fractional digits and no "Z" or "+0000".
_TIMESTAMP_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?"
    r"(Z|[+-]\d{2}:?\d{2})?$"
)


def _parse_count(value: object) -> Optional[int]:
    # None for a value that is not a whole number; a bool is not a count.
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            try:
                number = float(value)
            except ValueError:
                return None
            return int(number) if number.is_integer() else None
    return None


class _ExpectationMetric(BaseModel):
    model_config = ConfigDict(extra="ignore", coerce_numbers_to_str=True)

    name: str = ""
    dataset: str = ""
    passed_records: Optional[int] = None
    failed_records: Optional[int] = None
    # Set when a count is present but not a whole number. Such an expectation's update
    # is not scored: reading the count as zero would be a false pass.
    counts_unparseable: bool = False
    action: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _parse_counts(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        parsed = dict(data)
        for key in ("passed_records", "failed_records"):
            raw = parsed.get(key)
            count = _parse_count(raw)
            if raw is not None and count is None:
                parsed["counts_unparseable"] = True
            parsed[key] = count
        return parsed


class _DataQuality(BaseModel):
    model_config = ConfigDict(extra="ignore")

    expectations: List[_ExpectationMetric] = []


class _FlowProgress(BaseModel):
    model_config = ConfigDict(extra="ignore")

    data_quality: Optional[_DataQuality] = None


class _UpdateProgress(BaseModel):
    model_config = ConfigDict(extra="ignore")

    state: Optional[str] = None


class _EventDetails(BaseModel):
    model_config = ConfigDict(extra="ignore")

    flow_progress: Optional[_FlowProgress] = None
    update_progress: Optional[_UpdateProgress] = None


class _EventOrigin(BaseModel):
    model_config = ConfigDict(extra="ignore", coerce_numbers_to_str=True)

    update_id: Optional[str] = None


class _PipelineEvent(BaseModel):
    model_config = ConfigDict(extra="ignore")

    event_type: Optional[str] = None
    timestamp: Optional[str] = None
    origin: _EventOrigin = _EventOrigin()
    details: _EventDetails = _EventDetails()

    @property
    def update_id(self) -> Optional[str]:
        return self.origin.update_id

    @property
    def expectations(self) -> List[_ExpectationMetric]:
        flow = self.details.flow_progress
        if flow is None or flow.data_quality is None:
            return []
        return flow.data_quality.expectations

    @property
    def update_state(self) -> Optional[str]:
        progress = self.details.update_progress
        if progress is None or progress.state is None:
            return None
        return progress.state.upper()


@dataclass
class _ExpectationTotals:
    # Databricks emits one flow_progress event per micro-batch; the official event-log
    # query sums passed/failed across a single update, so we do the same.
    passed: Optional[int] = None
    failed: Optional[int] = None
    counts_unparseable: bool = False
    action: Optional[str] = None

    def add(self, metric: _ExpectationMetric) -> None:
        if metric.counts_unparseable:
            self.counts_unparseable = True
        if metric.passed_records is not None:
            self.passed = (self.passed or 0) + metric.passed_records
        if metric.failed_records is not None:
            self.failed = (self.failed or 0) + metric.failed_records
        if metric.action is not None and self.action is None:
            self.action = metric.action


@dataclass
class _UpdateWindow:
    # One pipeline update as seen in the window. It is scored only when both its start
    # and its terminal event are in the window, so its counts cover the whole update.
    started: bool = False
    terminal_state: Optional[str] = None
    terminal_ts_millis: Optional[int] = None
    # An event of this update could not be parsed, so its counts may be incomplete.
    tainted: bool = False
    expectations: Dict[Tuple[str, str], _ExpectationTotals] = field(
        default_factory=dict
    )


class UnityCatalogPipelineExpectationsExtractor:
    def __init__(
        self,
        config: UnityCatalogPipelineExpectationsConfig,
        report: UnityCatalogReport,
        proxy: UnityCatalogApiProxy,
        dataset_urn_builder: Callable[[TableReference], str],
        metastore: Optional[str] = None,
        resolve_ingested_ref: Optional[
            Callable[[TableReference], Optional[TableReference]]
        ] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        platform_instance: Optional[str] = None,
    ) -> None:
        self.config = config
        self.report = report
        self.proxy = proxy
        self.dataset_urn_builder = dataset_urn_builder
        # Bound extraction to the same [start_time, end_time] window as usage and
        # lineage. Events are newest-first, so once one older than start_time is seen
        # paging stops. When unset (unit tests), the window is open.
        self.start_time_millis = make_ts_millis(start_time) if start_time else None
        self.end_time_millis = make_ts_millis(end_time) if end_time else None
        # Metastore id embedded in dataset URNs when `include_metastore` is on; the
        # assertion URN must resolve to the same dataset the connector published.
        self.metastore = metastore
        # Pipeline expectations are discovered from the event log independently of
        # table ingestion, so a pipeline can reference datasets the recipe excluded
        # (or intermediate pipeline views). The source resolves an event-log dataset
        # to the canonical ingested TableReference (or None if it was never
        # published), which both filters out excluded datasets and gives us the
        # catalog's exact casing for the URN, since Lakeflow can report a different case.
        self.resolve_ingested_ref = resolve_ingested_ref
        self.platform_instance = platform_instance

    def get_workunits(self) -> Iterable[MetadataWorkUnit]:
        """Emit assertions and run events for each pipeline's expectations.

        Work units are not primary-source: which assertions a run sees depends on
        which updates finished in the window, so stale-entity removal must not
        soft-delete the ones a later run does not see.
        """
        try:
            pipelines = self.proxy.list_pipelines()
        except Exception as e:
            self.report.warning(
                title="Failed to list pipelines",
                message="Could not enumerate Lakeflow pipelines for expectation "
                "assertion extraction.",
                exc=e,
            )
            return

        for pipeline in pipelines:
            pipeline_id = pipeline.pipeline_id
            name = pipeline.name or ""
            if not pipeline_id or not self.config.pipeline_pattern.allowed(name):
                continue
            self.report.num_pipelines_scanned += 1
            yield from self._process_pipeline(pipeline_id, name)

    def _process_pipeline(
        self, pipeline_id: str, name: str
    ) -> Iterable[MetadataWorkUnit]:
        try:
            target = self.proxy.get_pipeline_target(pipeline_id)
        except Exception as e:
            # Resolving the target reads the pipeline spec; a permission error,
            # deletion, or an older SDK without `spec.schema` must skip this
            # pipeline, not abort extraction for the rest.
            self.report.warning(
                title="Failed to read pipeline target",
                message="Could not resolve the pipeline's Unity Catalog target for "
                "expectation assertion extraction.",
                context=name or pipeline_id,
                exc=e,
            )
            return
        if target is None:
            self.report.pipelines_without_uc_target.append(name or pipeline_id)
            return
        catalog, schema = target

        try:
            # get_pipeline_events pages lazily; aggregation consumes only back to the
            # window start, so the try must wrap the iteration, not just the call.
            updates = self._aggregate_window(
                self.proxy.get_pipeline_events(pipeline_id)
            )
        except Exception as e:
            # The event log is owner-only over SQL, but the REST events endpoint only
            # needs pipeline read access; a failure here is usually a permission or
            # transient API error, so surface it rather than silently emitting nothing.
            self.report.num_pipeline_event_errors += 1
            self.report.warning(
                title="Failed to read pipeline events",
                message="Could not read the pipeline event log for expectation "
                "metrics.",
                context=name or pipeline_id,
                exc=e,
            )
            return

        scored = self._scored_updates(updates, name or pipeline_id)
        yield from self._emit_expectations(pipeline_id, catalog, schema, scored)

    def _aggregate_window(
        self, events: Iterable[Dict[str, object]]
    ) -> Dict[str, _UpdateWindow]:
        # Events come back newest-first. The first event older than start_time ends
        # iteration (and, because the proxy pages lazily, stops further REST calls);
        # events newer than end_time are skipped. An update whose start or end lies
        # outside the window is then left unscored by _scored_updates.
        updates: Dict[str, _UpdateWindow] = {}
        for raw in events:
            try:
                event = _PipelineEvent.model_validate(raw)
            except ValidationError:
                self.report.num_pipeline_events_unparseable += 1
                update_id = _raw_update_id(raw)
                if update_id is not None:
                    updates.setdefault(update_id, _UpdateWindow()).tainted = True
                continue

            ts_millis = _parse_ts_millis(event.timestamp)
            if ts_millis is None and event.timestamp is not None:
                self.report.num_pipeline_event_timestamps_unparseable += 1
            if (
                ts_millis is not None
                and self.start_time_millis is not None
                and ts_millis < self.start_time_millis
            ):
                break
            if (
                ts_millis is not None
                and self.end_time_millis is not None
                and ts_millis > self.end_time_millis
            ):
                continue
            update_id = event.update_id
            if update_id is None:
                continue
            update = updates.setdefault(update_id, _UpdateWindow())

            state = event.update_state
            if event.event_type == _CREATE_UPDATE or (
                event.event_type == _UPDATE_PROGRESS and state in _START_STATES
            ):
                update.started = True
            elif (
                event.event_type == _UPDATE_PROGRESS
                and state in _TERMINAL_STATES
                and update.terminal_state is None
            ):
                update.terminal_state = state
                update.terminal_ts_millis = ts_millis
            elif event.event_type == _FLOW_PROGRESS:
                for metric in event.expectations:
                    if not metric.dataset or not metric.name:
                        continue
                    update.expectations.setdefault(
                        (metric.dataset, metric.name), _ExpectationTotals()
                    ).add(metric)
        return updates

    def _scored_updates(
        self, updates: Dict[str, _UpdateWindow], pipeline: str
    ) -> List[Tuple[str, _UpdateWindow]]:
        scored: List[Tuple[str, _UpdateWindow]] = []
        unscored = 0
        for update_id, update in updates.items():
            if not update.expectations:
                continue
            if (
                not update.started
                or update.terminal_state is None
                or update.terminal_ts_millis is None
            ):
                # Still running at end_time, started before start_time, or a
                # continuous pipeline's long-lived update: its counts are partial.
                unscored += 1
                continue
            if update.tainted:
                self.report.num_pipeline_updates_unparseable += 1
                continue
            scored.append((update_id, update))
        if unscored:
            self.report.num_pipeline_partial_updates_skipped += unscored
            self.report.info(
                title="Pipeline updates not scored",
                message="Some pipeline updates with expectation metrics did not both "
                "start and finish inside the ingestion window, so their counts are "
                "partial and no run results were published for them. Continuous "
                "pipelines are not supported.",
                context=f"{pipeline}: {unscored} update(s)",
                log=False,
            )
        return scored

    def _emit_expectations(
        self,
        pipeline_id: str,
        catalog: str,
        schema: str,
        scored: List[Tuple[str, _UpdateWindow]],
    ) -> Iterable[MetadataWorkUnit]:
        # Regroup by expectation: one assertion carries the run of every scored update,
        # keyed on the update id and stamped with the update's terminal event, so
        # re-ingesting an overlapping window rewrites the same run events.
        by_expectation: Dict[
            Tuple[str, str], List[Tuple[str, _UpdateWindow, _ExpectationTotals]]
        ] = {}
        for update_id, update in scored:
            for key, totals in update.expectations.items():
                by_expectation.setdefault(key, []).append((update_id, update, totals))

        emitted_assertions: Set[str] = set()
        for (dataset_name, expectation), runs in by_expectation.items():
            self.report.num_pipeline_expectations_found += 1

            ref = _resolve_table_ref(dataset_name, catalog, schema, self.metastore)
            if self.resolve_ingested_ref is not None:
                # Build the URN from the ingested ref, not the event-log ref, so a
                # casing difference between Lakeflow and the Unity Catalog API can't
                # attach the assertion to a dataset that was never published.
                ingested_ref = self.resolve_ingested_ref(ref)
                if ingested_ref is None:
                    self.report.num_pipeline_expectation_datasets_filtered += 1
                    continue
                ref = ingested_ref

            dataset_urn = self.dataset_urn_builder(ref)
            assertion_urn = make_expectation_assertion_urn(
                dataset_urn, pipeline_id, expectation
            )

            for update_id, update, totals in runs:
                failed = self._verdict_count(update, totals)
                if failed is None:
                    continue
                assert update.terminal_ts_millis is not None
                native_results = {"failed_records": str(failed)}
                if totals.passed is not None:
                    native_results["passed_records"] = str(totals.passed)
                if update.terminal_state is not None:
                    native_results["update_state"] = update.terminal_state
                result = PipelineExpectationAssertion(
                    name=expectation,
                    pipeline_id=pipeline_id,
                    failed_records=failed,
                    passed_records=totals.passed,
                    action=totals.action,
                    timestamp_millis=update.terminal_ts_millis,
                    run_id=update_id,
                    native_results=native_results,
                )

                if assertion_urn not in emitted_assertions:
                    emitted_assertions.add(assertion_urn)
                    self.report.num_expectation_assertions_emitted += 1
                    yield build_expectation_info_mcp(
                        result, assertion_urn, dataset_urn
                    ).as_workunit(is_primary_source=False)
                    yield build_data_platform_instance_mcp(
                        assertion_urn, self.platform_instance
                    ).as_workunit(is_primary_source=False)

                self.report.num_expectation_run_events_emitted += 1
                yield build_assertion_run_event_mcp(
                    result.to_check_run(), assertion_urn, dataset_urn
                ).as_workunit(is_primary_source=False)

    def _verdict_count(
        self, update: _UpdateWindow, totals: _ExpectationTotals
    ) -> Optional[int]:
        # The failed-record count to publish, or None when the update gives no verdict.
        if totals.counts_unparseable:
            self.report.num_pipeline_expectation_counts_unparseable += 1
            return None
        if totals.failed is None:
            # A missing failed_records is not a zero-failure pass.
            self.report.num_pipeline_expectations_without_counts += 1
            return None
        if update.terminal_state != _COMPLETED and totals.failed == 0:
            # A failed or canceled update may have stopped before writing the batch
            # that violated the expectation (for example an expect_or_fail abort), so
            # zero failures is not a pass. Recorded failures are still real.
            self.report.num_pipeline_expectations_inconclusive += 1
            return None
        return totals.failed


def _resolve_table_ref(
    dataset_name: str, catalog: str, schema: str, metastore: Optional[str] = None
) -> TableReference:
    # Lakeflow reports the expectation's dataset fully-qualified (catalog.schema.table)
    # on Unity Catalog pipelines, but can report a bare or schema-qualified name on
    # older pipelines. Split on unquoted dots (identifiers may embed backtick-quoted
    # dots) and fall back to the pipeline target for any missing component; an
    # unbalanced-quote result degrades to treating the whole string as a table name.
    parts = split_databricks_identifier(dataset_name) or [dataset_name]
    if len(parts) >= 3:
        return TableReference(
            metastore=metastore, catalog=parts[-3], schema=parts[-2], table=parts[-1]
        )
    if len(parts) == 2:
        return TableReference(
            metastore=metastore, catalog=catalog, schema=parts[0], table=parts[1]
        )
    return TableReference(
        metastore=metastore, catalog=catalog, schema=schema, table=parts[0]
    )


def _raw_update_id(raw: object) -> Optional[str]:
    if isinstance(raw, dict):
        origin = raw.get("origin")
        if isinstance(origin, dict):
            update_id = origin.get("update_id")
            if update_id is not None:
                return str(update_id)
    return None


def _parse_ts_millis(value: Optional[str]) -> Optional[int]:
    if not value:
        return None
    match = _TIMESTAMP_RE.match(value.strip())
    if match is None:
        return None
    year, month, day, hour, minute, second, fraction, offset = match.groups()
    microseconds = int((fraction or "0")[:6].ljust(6, "0"))
    tz = timezone.utc
    if offset and offset != "Z":
        sign = -1 if offset[0] == "-" else 1
        digits = offset[1:].replace(":", "")
        tz = timezone(sign * timedelta(hours=int(digits[:2]), minutes=int(digits[2:])))
    try:
        parsed = datetime(
            int(year),
            int(month),
            int(day),
            int(hour),
            int(minute),
            int(second),
            microseconds,
            tzinfo=tz,
        )
    except ValueError:
        return None
    return make_ts_millis(parsed)
