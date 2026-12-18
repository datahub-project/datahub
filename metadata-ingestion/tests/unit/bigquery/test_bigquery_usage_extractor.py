"""BigQueryUsageExtractor: parsing audit-log entries into usage events,
storing them in BigQueryUsageState, and turning them into operation and usage
workunits."""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Collection, Optional, Sequence
from unittest.mock import MagicMock, create_autospec, patch

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.source.bigquery_v2.bigquery_audit import (
    AuditEvent,
    BigQueryTableRef,
    QueryEvent,
    ReadEvent,
)
from datahub.ingestion.source.bigquery_v2.bigquery_config import (
    BigQueryUsageConfig,
    BigQueryV2Config,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import BigQueryV2Report
from datahub.ingestion.source.bigquery_v2.common import BigQueryIdentifierBuilder
from datahub.ingestion.source.bigquery_v2.usage import (
    BigQueryUsageExtractor,
    BigQueryUsageState,
)
from datahub.ingestion.source.state.redundant_run_skip_handler import (
    RedundantUsageRunSkipHandler,
)
from datahub.metadata.schema_classes import OperationClass, OperationTypeClass
from datahub.sql_parsing.schema_resolver import SchemaResolver
from tests.unit.bigquery.conftest import (
    ACTOR,
    DATASET,
    PROJECT,
    FakeLogEntry,
    as_mock,
    bq_ref,
    exported_row,
    read_entry,
    read_metadata,
    table_ref,
    urn_for,
    v1_query_entry,
    v2_job_metadata,
    v2_query_entry,
)

START = datetime(2023, 1, 1, tzinfo=timezone.utc)
END = datetime(2023, 1, 2, tzinfo=timezone.utc)
IN_WINDOW = START + timedelta(hours=6)


def make_config(**usage: Any) -> BigQueryV2Config:
    return BigQueryV2Config(
        start_time=START,
        end_time=END,
        max_query_duration=timedelta(hours=1),
        table_pattern={"deny": [".*\\.denied_table"]},
        usage=BigQueryUsageConfig(**usage),
    )


def make_extractor(
    config: Optional[BigQueryV2Config] = None,
    redundant_run_skip_handler: Optional[RedundantUsageRunSkipHandler] = None,
) -> BigQueryUsageExtractor:
    config = config or make_config()
    report = BigQueryV2Report()
    return BigQueryUsageExtractor(
        config,
        report,
        schema_resolver=SchemaResolver(platform="bigquery"),
        identifiers=BigQueryIdentifierBuilder(config, report),
        redundant_run_skip_handler=redundant_run_skip_handler,
    )


def read_event(
    table: str,
    fields: Sequence[str] = ("id",),
    timestamp: datetime = IN_WINDOW,
    dataset: str = DATASET,
    reason: str = "JOB",
) -> ReadEvent:
    return ReadEvent(
        timestamp=timestamp,
        actor_email=ACTOR,
        resource=BigQueryTableRef.from_string_name(table_ref(table, dataset=dataset)),
        fieldsRead=list(fields),
        readReason=reason,
        jobName=f"projects/{PROJECT}/jobs/job_1",
        payload=None,
    )


def query_event(
    statement_type: str = "INSERT",
    destination: Optional[str] = "dest",
    referenced_tables: Sequence[str] = ("src",),
    job_name: Optional[str] = f"projects/{PROJECT}/jobs/job_1",
    query: str = "INSERT INTO dest SELECT * FROM src",
    query_on_view: bool = False,
) -> QueryEvent:
    return QueryEvent(
        timestamp=IN_WINDOW,
        actor_email=ACTOR,
        query=query,
        statementType=statement_type,
        project_id=PROJECT,
        job_name=job_name,
        destinationTable=bq_ref(destination) if destination else None,
        referencedTables=[bq_ref(t) for t in referenced_tables],
        start_time=IN_WINDOW,
        end_time=IN_WINDOW + timedelta(seconds=2),
        billed_bytes=4096,
        default_dataset=DATASET,
        numAffectedRows=12,
        query_on_view=query_on_view,
    )


class TestLogEntryParsing:
    def test_read_events_are_counted_and_filtered_by_table_pattern(self) -> None:
        extractor = make_extractor()

        allowed = extractor._parse_bigquery_log_entry(read_entry("t1", reason="JOB"))
        denied = extractor._parse_bigquery_log_entry(read_entry("denied_table"))

        assert allowed is not None and allowed.read_event is not None
        assert allowed.read_event.resource == bq_ref("t1")
        assert allowed.query_event is None
        assert denied is None
        assert extractor.report.num_read_events == 1
        assert extractor.report.num_filtered_read_events == 1
        assert extractor.report.read_reasons_stat["JOB"] == 1

    def test_query_entries_of_both_formats_and_unknown_entries(self) -> None:
        extractor = make_extractor()

        v1 = extractor._parse_bigquery_log_entry(v1_query_entry(destination="a"))
        v2 = extractor._parse_bigquery_log_entry(v2_query_entry(destination="b"))
        unknown = extractor._parse_bigquery_log_entry(FakeLogEntry(payload={"x": 1}))

        assert v1 is not None and v1.query_event is not None
        assert v1.query_event.destinationTable == bq_ref("a")
        assert v2 is not None and v2.query_event is not None
        assert v2.query_event.destinationTable == bq_ref("b")
        assert unknown is None
        assert extractor.report.num_query_events == 2

    def test_exported_audit_rows(self) -> None:
        extractor = make_extractor()

        read = extractor._parse_exported_bigquery_audit_metadata(
            exported_row(read_metadata(fields=["a"]), resource_name=table_ref("t1"))
        )
        query = extractor._parse_exported_bigquery_audit_metadata(
            exported_row(v2_job_metadata(destination="d"))
        )
        unknown = extractor._parse_exported_bigquery_audit_metadata(
            exported_row({"somethingElse": {}})
        )

        assert read is not None and read.read_event is not None
        assert read.read_event.fieldsRead == ["a"]
        assert query is not None and query.query_event is not None
        assert query.query_event.destinationTable == bq_ref("d")
        assert unknown is None


class TestAuditLogFetching:
    def test_entries_are_counted_and_fetched_with_padded_window(self) -> None:
        """Unparseable entries are reported but do not abort the project, and the
        query window is widened by max_query_duration so query and read events
        from the same job still join."""
        extractor = make_extractor()
        logging_client = MagicMock()
        broken = v1_query_entry(destination="a")
        del broken.payload["serviceData"]["jobCompletedEvent"]["job"]["jobStatistics"]
        logging_client.list_entries.return_value = [
            read_entry("t1"),
            FakeLogEntry(payload={"unrelated": True}),
            broken,
        ]

        with patch.object(
            BigQueryV2Config, "make_gcp_logging_client", return_value=logging_client
        ):
            events = list(extractor._get_parsed_bigquery_log_events(PROJECT))

        assert len(events) == 1 and events[0].read_event is not None
        assert extractor.report.num_usage_total_log_entries[PROJECT] == 3
        assert extractor.report.num_usage_parsed_log_entries[PROJECT] == 1
        assert "Unable to parse usage log entry" in {
            w.message for w in extractor.report.warnings
        }
        assert extractor.report.audit_start_time == START - timedelta(hours=1)
        assert extractor.report.audit_end_time == END + timedelta(hours=1)
        log_filter = logging_client.list_entries.call_args.kwargs["filter_"]
        assert "2022-12-31T23:00:00Z" in log_filter
        assert "2023-01-02T01:00:00Z" in log_filter

    def test_capability_probe_requests_a_single_entry(self) -> None:
        extractor = make_extractor()
        logging_client = MagicMock()
        logging_client.list_entries.return_value = [read_entry("t1")]

        with patch.object(
            BigQueryV2Config, "make_gcp_logging_client", return_value=logging_client
        ):
            extractor.test_capability(PROJECT)

        assert logging_client.list_entries.call_args.kwargs["max_results"] == 1

    def test_failed_project_is_reported_and_other_projects_continue(self) -> None:
        extractor = make_extractor()
        good_client = MagicMock()
        good_client.list_entries.return_value = [read_entry("t1")]

        def logging_client_for(project_id: str) -> MagicMock:
            if project_id == "broken-project":
                raise RuntimeError("logging api disabled")
            return good_client

        with patch.object(
            BigQueryV2Config, "make_gcp_logging_client", side_effect=logging_client_for
        ):
            events = list(extractor._get_usage_events(["broken-project", PROJECT]))

        assert len(events) == 1
        assert list(extractor.report.usage_failed_extraction) == ["broken-project"]
        assert set(extractor.report.usage_extraction_sec) == {"broken-project", PROJECT}


class TestStoreUsageEvent:
    def test_only_known_non_temporary_reads_inside_the_window_are_stored(
        self,
    ) -> None:
        """Reads outside the window, of tables that were not ingested, of
        temporary tables, and query events without a job name are dropped; the
        stored read also records one column access per field read."""
        config = make_config()
        extractor = make_extractor(config)
        table_refs: Collection[str] = {table_ref("t1")}

        with BigQueryUsageState(config) as state:
            stored = extractor._store_usage_event(
                AuditEvent(read_event=read_event("t1", fields=["a", "b"])),
                state,
                table_refs,
            )
            too_early = extractor._store_usage_event(
                AuditEvent(read_event=read_event("t1", timestamp=START - timedelta(1))),
                state,
                table_refs,
            )
            unknown = extractor._store_usage_event(
                AuditEvent(read_event=read_event("not_ingested")), state, table_refs
            )
            temporary = extractor._store_usage_event(
                AuditEvent(read_event=read_event("t1", dataset="_tmp_dataset")),
                state,
                {table_ref("t1"), table_ref("t1", dataset="_tmp_dataset")},
            )
            query_without_job = extractor._store_usage_event(
                AuditEvent(query_event=query_event(job_name=None)), state, table_refs
            )

            assert stored
            assert not too_early and not unknown and not temporary
            assert not query_without_job
            assert len(state.read_events) == 1
            assert len(state.column_accesses) == 2
        assert extractor.report.num_usage_resources_dropped == 1


class TestOperationWorkunits:
    def _operation(
        self, extractor: BigQueryUsageExtractor, event: AuditEvent
    ) -> Optional[OperationClass]:
        wu = extractor._create_operation_workunit(
            event, {table_ref("dest"), table_ref("t1")}
        )
        if wu is None:
            return None
        assert isinstance(wu.metadata, MetadataChangeProposalWrapper)
        assert isinstance(wu.metadata.aspect, OperationClass)
        assert wu.metadata.entityUrn == urn_for(
            "dest"
        ) or wu.metadata.entityUrn == urn_for("t1")
        return wu.metadata.aspect

    def test_insert_with_read_stats_carries_query_details(self) -> None:
        extractor = make_extractor(
            make_config(
                include_operational_stats=True, include_read_operational_stats=True
            )
        )

        operation = self._operation(extractor, AuditEvent(query_event=query_event()))

        assert operation is not None
        assert operation.operationType == OperationTypeClass.INSERT
        assert operation.customOperationType is None
        assert operation.actor == extractor.identifiers.gen_user_urn(ACTOR)
        assert operation.lastUpdatedTimestamp == int(IN_WINDOW.timestamp() * 1000)
        assert operation.affectedDatasets == [urn_for("src")]
        assert operation.numAffectedRows == 12
        assert operation.customProperties == {
            "millisecondsTaken": "2000",
            "sessionId": f"projects/{PROJECT}/jobs/job_1",
            "text": "INSERT INTO dest SELECT * FROM src",
            "bytesProcessed": "4096",
            "defaultDatabase": DATASET,
        }
        assert extractor.report.operation_types_stat["INSERT"] == 1

    def test_insert_without_read_stats_has_no_custom_properties(self) -> None:
        extractor = make_extractor(make_config(include_operational_stats=True))

        operation = self._operation(extractor, AuditEvent(query_event=query_event()))

        assert operation is not None
        assert operation.operationType == OperationTypeClass.INSERT
        assert not operation.customProperties
        assert operation.numAffectedRows is None

    def test_queryless_read_is_a_custom_read_only_when_read_stats_enabled(
        self,
    ) -> None:
        event = AuditEvent(read_event=read_event("t1", fields=["a", "b"]))

        with_reads = make_extractor(
            make_config(
                include_operational_stats=True, include_read_operational_stats=True
            )
        )
        operation = self._operation(with_reads, event)
        assert operation is not None
        assert operation.operationType == OperationTypeClass.CUSTOM
        assert operation.customOperationType == "CUSTOM_READ"
        assert operation.customProperties == {"readReason": "JOB", "fieldsRead": "a,b"}

        without_reads = make_extractor(make_config(include_operational_stats=True))
        assert self._operation(without_reads, event) is None

    def test_select_is_not_an_operation_unless_read_stats_enabled(self) -> None:
        event = AuditEvent(
            query_event=query_event(statement_type="SELECT", destination="dest")
        )

        without_reads = make_extractor(make_config(include_operational_stats=True))
        assert self._operation(without_reads, event) is None

        with_reads = make_extractor(
            make_config(
                include_operational_stats=True, include_read_operational_stats=True
            )
        )
        operation = self._operation(with_reads, event)
        assert operation is not None
        assert operation.operationType == OperationTypeClass.CUSTOM
        assert operation.customOperationType == "SELECT"

    def test_operations_on_unknown_or_denied_destinations_are_dropped(self) -> None:
        extractor = make_extractor(make_config(include_operational_stats=True))

        unknown = self._operation(
            extractor, AuditEvent(query_event=query_event(destination="not_ingested"))
        )
        denied = extractor._create_operation_workunit(
            AuditEvent(query_event=query_event(destination="denied_table")),
            {table_ref("denied_table")},
        )
        no_destination = self._operation(
            extractor, AuditEvent(query_event=query_event(destination=None))
        )

        assert unknown is None and denied is None and no_destination is None
        assert extractor.report.num_usage_operations_dropped == 2


class TestViewUsage:
    def test_read_events_are_generated_for_each_table_in_a_view_query(self) -> None:
        extractor = make_extractor()
        event = query_event(
            statement_type="SELECT",
            destination=None,
            query=f"SELECT a.id FROM `{PROJECT}.{DATASET}.v1` a JOIN `{PROJECT}.{DATASET}.t2` b ON a.id = b.id",
            query_on_view=True,
        )

        generated = list(extractor.generate_read_events_from_query(event))

        resources = {e.read_event.resource for e in generated if e.read_event}
        assert resources == {bq_ref("v1"), bq_ref("t2")}
        assert all(e.read_event and e.read_event.from_query for e in generated)
        assert extractor.report.num_view_query_events_failed_sql_parsing == 0

    def test_unparseable_view_query_yields_nothing_and_is_counted(self) -> None:
        extractor = make_extractor()
        event = query_event(
            statement_type="SELECT",
            destination=None,
            query="this is not sql",
            query_on_view=True,
        )

        assert list(extractor.generate_read_events_from_query(event)) == []
        assert extractor.report.num_view_query_events_failed_sql_parsing == 1


class TestFailureWarningsHoldNoEventData:
    SECRET_QUERY = "SELECT 'secret_literal' FROM src"

    def _assert_context(
        self,
        report: BigQueryV2Report,
        caplog: pytest.LogCaptureFixture,
        message: str,
        expected: str,
        exc_type: str,
    ) -> None:
        context = " ".join(
            c for w in report.warnings if w.message == message for c in w.context or []
        )
        assert expected in context
        assert not report.failures
        # The report names the exception type only; its text goes to DEBUG.
        assert context.endswith(f": {exc_type}")
        debug = [
            r.exc_info
            for r in caplog.records
            if r.levelno == logging.DEBUG and r.exc_info and r.getMessage() == message
        ]
        assert debug and debug[0]
        exc_text = str(debug[0][1])
        above_debug = [r for r in caplog.records if r.levelno > logging.DEBUG]
        assert not any(r.exc_info for r in above_debug)
        assert not any(exc_text in r.getMessage() for r in above_debug)
        dumped = str(report.as_obj())
        assert "secret_literal" not in dumped
        assert ACTOR not in dumped

    @pytest.mark.parametrize(
        "message",
        ["Unable to store usage event", "Unable to generate operation workunit"],
    )
    def test_audit_event_failures_name_the_job_only(
        self, message: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        extractor = make_extractor()
        event = AuditEvent(query_event=query_event(query=self.SECRET_QUERY))
        # Like a date parser's error, the exception text quotes event data.
        failing = ValueError(f"Unknown string format: {ACTOR}")
        workunit = MagicMock()

        with caplog.at_level(logging.DEBUG):
            if message == "Unable to store usage event":
                with patch.object(
                    extractor, "_store_usage_event", side_effect=[failing, 1]
                ) as store:
                    extractor._ingest_events([event, event], set(), MagicMock())
                # The event after the bad one is still stored.
                assert store.call_count == 2
            else:
                usage_state = MagicMock()
                usage_state.standalone_events.return_value = [event, event]
                with patch.object(
                    extractor,
                    "_create_operation_workunit",
                    side_effect=[failing, workunit],
                ):
                    workunits = list(
                        extractor._generate_operational_workunits(usage_state, set())
                    )
                assert workunits == [workunit]

        self._assert_context(
            extractor.report,
            caplog,
            message,
            f"projects/{PROJECT}/jobs/job_1",
            "ValueError",
        )

    def test_unparseable_log_entry_names_the_project_only(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        extractor = make_extractor()
        broken = v1_query_entry(query=self.SECRET_QUERY)
        del broken.payload["serviceData"]["jobCompletedEvent"]["job"]["jobStatistics"]
        logging_client = MagicMock()
        logging_client.list_entries.return_value = [broken, v1_query_entry()]

        with (
            caplog.at_level(logging.DEBUG),
            patch.object(
                BigQueryV2Config,
                "make_gcp_logging_client",
                return_value=logging_client,
            ),
        ):
            # The entry after the bad one is still parsed.
            assert len(list(extractor._get_parsed_bigquery_log_events(PROJECT))) == 1

        self._assert_context(
            extractor.report,
            caplog,
            "Unable to parse usage log entry",
            PROJECT,
            "KeyError",
        )

    def test_read_event_without_a_job_names_the_table(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        extractor = make_extractor()
        event = read_event("users", reason="TABLEDATA_LIST_REQUEST")
        event.jobName = None

        with (
            caplog.at_level(logging.DEBUG),
            patch.object(
                extractor, "_store_usage_event", side_effect=RuntimeError("boom")
            ),
        ):
            extractor._ingest_events([AuditEvent(read_event=event)], set(), MagicMock())

        self._assert_context(
            extractor.report,
            caplog,
            "Unable to store usage event",
            "read of projects/",
            "RuntimeError",
        )

    def test_entry_with_missing_keys_is_not_logged_in_full(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        extractor = make_extractor()
        entry = v1_query_entry(query=self.SECRET_QUERY)
        job_event = entry.payload["serviceData"]["jobCompletedEvent"]
        job_event["renamed_job"] = job_event.pop("job")
        entry.insert_id = "insert-1"  # type: ignore[attr-defined]

        with caplog.at_level(logging.WARNING):
            assert extractor._parse_bigquery_log_entry(entry) is None

        warnings = " ".join(r.getMessage() for r in caplog.records)
        assert "Unable to parse" in warnings
        assert "insert-1" in warnings
        assert "secret_literal" not in warnings
        assert ACTOR not in warnings


@pytest.mark.parametrize("skip", [True, False])
def test_redundant_run_handling(skip: bool) -> None:
    """A run the skip handler deems redundant fetches nothing and leaves the
    checkpoint untouched; otherwise the audit log is read and state updated."""
    handler = create_autospec(RedundantUsageRunSkipHandler, instance=True)
    handler.suggest_run_time_window.return_value = (START, END)
    handler.should_skip_this_run.return_value = skip
    extractor = make_extractor(redundant_run_skip_handler=handler)
    logging_client = MagicMock()
    logging_client.list_entries.return_value = []

    with patch.object(
        BigQueryV2Config, "make_gcp_logging_client", return_value=logging_client
    ):
        list(extractor.get_usage_workunits([PROJECT], [table_ref("t1")]))

    assert logging_client.list_entries.called is not skip
    assert as_mock(handler.update_state).called is not skip


class TestExportedAuditMetadata:
    def test_exported_rows_are_fetched_from_the_configured_datasets(self) -> None:
        config = BigQueryV2Config(
            start_time=START,
            end_time=END,
            max_query_duration=timedelta(hours=1),
            use_exported_bigquery_audit_metadata=True,
            bigquery_audit_metadata_datasets=["audit_project.audit_dataset"],
        )
        extractor = make_extractor(config)
        bq_client = MagicMock()
        bq_client.query.return_value = [
            exported_row(v2_job_metadata(destination="dest", referenced_tables=["src"]))
        ]

        with patch.object(
            BigQueryV2Config, "get_bigquery_client", return_value=bq_client
        ):
            events = list(extractor._get_usage_events([PROJECT]))

        assert len(events) == 1 and events[0].query_event is not None
        query_sql = bq_client.query.call_args.args[0]
        assert "audit_project.audit_dataset" in query_sql
        # With exported metadata the project list is irrelevant: counts are keyed on "*".
        assert extractor.report.num_usage_total_log_entries["*"] == 1


def test_query_text_hash_collisions_are_kept_apart() -> None:
    """Two distinct query texts with the same md5 must not share a usage key,
    otherwise one query's text would be reported for the other's usage."""
    config = make_config()
    extractor = make_extractor(config)
    collision_hash = "deadbeef"

    with BigQueryUsageState(config) as state:
        state.queries[collision_hash] = "a different query with the same hash"
        with patch("datahub.ingestion.source.bigquery_v2.usage.hashlib.md5") as md5:
            md5.return_value.hexdigest.return_value = collision_hash
            stored = extractor._store_usage_event(
                AuditEvent(query_event=query_event(query="SELECT 1")),
                state,
                {table_ref("dest"), table_ref("src")},
            )

        assert stored
        assert extractor.report.num_usage_query_hash_collisions == 1
        key = next(iter(state.query_events.values())).query
        assert key != collision_hash
        assert extractor.uuid_to_query[key] == "SELECT 1"


def test_empty_query_on_view_has_no_tables() -> None:
    assert make_extractor().get_tables_from_query("", default_project=PROJECT) == []


def test_parser_crash_on_view_query_yields_no_tables() -> None:
    """A crash inside the SQL parser is a parse failure like any other: the
    view read is skipped, not the whole usage run."""
    extractor = make_extractor()

    with patch(
        "datahub.ingestion.source.bigquery_v2.usage.sqlglot_lineage",
        side_effect=RuntimeError("parser crashed"),
    ):
        tables = extractor.get_tables_from_query("SELECT 1", default_project=PROJECT)

    assert tables == []
