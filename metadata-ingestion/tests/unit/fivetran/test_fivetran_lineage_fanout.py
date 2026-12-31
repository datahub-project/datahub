"""Regression tests for the Fivetran task-level lineage fan-out: each
connector emits one DataJob per source->destination pair (one inlet, one
outlet) instead of a single node connecting every source to every destination.
"""

import threading
from functools import partial
from typing import Dict, List
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.fivetran.config import (
    Constant,
    FivetranLogConfig,
    FivetranSourceConfig,
    FivetranSourceReport,
    PlatformDetail,
)
from datahub.ingestion.source.fivetran.data_classes import (
    ColumnLineage,
    Connector,
    TableLineage,
)
from datahub.ingestion.source.fivetran.fivetran import FivetranSource
from datahub.ingestion.source.fivetran.fivetran_log_db_reader import (
    COLUMN_LINEAGE_TRUNCATED_TITLE,
    TABLE_LINEAGE_TRUNCATED_TITLE,
)
from datahub.ingestion.source.fivetran.fivetran_log_rest_reader import (
    LINEAGE_FROM_DB_LOG,
    FivetranLogRestReader,
)
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    auto_stale_entity_removal,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.urns import DataFlowUrn, DatasetUrn
from tests.unit.fivetran.fivetran_log_duckdb import (
    LogConnector,
    create_log,
    log_db_reader,
    run_pipeline,
)

CONNECTOR_ID = "my_connector_id"
DESTINATION_ID = "test_destination"


@pytest.fixture
def source():
    config = FivetranSourceConfig(
        fivetran_log_config=FivetranLogConfig(
            destination_platform="snowflake",
            snowflake_destination_config={
                "host_port": "test.snowflakecomputing.com",
                "username": "u",
                "password": "p",
                "database": "dwh",
                "warehouse": "wh",
                "role": "r",
                "log_schema": "fivetran_log",
            },
        ),
        sources_to_platform_instance={
            CONNECTOR_ID: PlatformDetail(platform="mssql", database="src_db")
        },
        destination_to_platform_instance={
            DESTINATION_ID: PlatformDetail(platform="snowflake", database="dwh")
        },
    )
    ctx = PipelineContext(run_id="test_fanout")
    # event.listens_for is patched too: SA 2.0 registers a connect-listener on
    # the engine, which rejects the MagicMock the patched create_engine returns.
    with (
        patch("datahub.ingestion.source.fivetran.fivetran_log_db_reader.create_engine"),
        patch(
            "datahub.ingestion.source.fivetran.fivetran_log_db_reader.event.listens_for"
        ),
    ):
        src = FivetranSource(config, ctx)
        src.api_client = None
        src.log_reader.get_user_email = lambda *a, **k: None  # type: ignore[method-assign]
    return src


def _connector(num_tables: int) -> Connector:
    lineage = [
        TableLineage(
            source_table=f"dbo.table_{i:02d}",
            destination_table=f"dbo.table_{i:02d}",
            column_lineage=[ColumnLineage(source_column="id", destination_column="id")],
        )
        for i in range(num_tables)
    ]
    return Connector(
        connector_id=CONNECTOR_ID,
        connector_name=CONNECTOR_ID,
        connector_type="sql_server",
        paused=False,
        sync_frequency=1440,
        destination_id=DESTINATION_ID,
        user_id="",
        lineage=lineage,
        jobs=[],
    )


def _flow_urn(source: FivetranSource, connector: Connector) -> DataFlowUrn:
    return DataFlowUrn.create_from_ids(
        orchestrator=Constant.ORCHESTRATOR,
        flow_id=connector.connector_id,
        env=source.config.env,
        platform_instance=source.config.platform_instance,
    )


def _table_datajobs(source: FivetranSource, connector: Connector) -> list:
    source_details = source._resolve_source_details(connector)
    destination_details = source.resolve_destination_details(connector.destination_id)
    lineage_properties = source._compose_lineage_properties(
        source_details, destination_details
    )
    return list(
        source._generate_table_datajobs(
            connector,
            source_details,
            destination_details,
            lineage_properties,
            _flow_urn(source, connector),
            None,
        )
    )


def test_each_destination_has_exactly_one_upstream_source(source):
    """The core fix: every output table maps to exactly its own source, not
    to all sources in the connector."""
    num_tables = 5
    connector = _connector(num_tables)

    datajobs = _table_datajobs(source, connector)

    assert len(datajobs) == num_tables
    for datajob in datajobs:
        assert len(datajob.inlets) == 1
        assert len(datajob.outlets) == 1
        # table_03 must trace back only to table_03, not to every source.
        inlet_table = str(datajob.inlets[0]).split(",")[1]
        outlet_table = str(datajob.outlets[0]).split(",")[1]
        assert inlet_table.split(".")[-1] == outlet_table.split(".")[-1]


def test_no_single_datajob_fans_out_all_sources(source):
    """No DataJob (per-table or connector-level) should carry more than one
    inlet — that many-inlets-one-node shape is exactly what caused the
    fan-out."""
    connector = _connector(5)

    connector_job = source._generate_datajob_from_connector(
        connector, {}, _flow_urn(source, connector), None
    )
    # Connector-level job anchors run history only — no dataset I/O.
    assert connector_job.inlets == []
    assert connector_job.outlets == []

    for datajob in _table_datajobs(source, connector):
        assert len(datajob.inlets) <= 1
        assert len(datajob.outlets) == 1


def test_per_pair_column_lineage_is_scoped_to_its_pair(source):
    """Fine-grained lineage on each per-table job must connect only that
    pair's columns (source table X col -> destination table X col)."""
    connector = _connector(3)

    for datajob in _table_datajobs(source, connector):
        outlet_table = str(datajob.outlets[0]).split(",")[1].split(".")[-1]
        for fgl in datajob.fine_grained_lineages:
            for up in fgl.upstreams or []:
                assert outlet_table in up
            for down in fgl.downstreams or []:
                assert outlet_table in down


def test_datajob_names_are_unique_and_deterministic(source):
    """Per-pair DataJob URNs must be unique per pair and stable across runs."""
    connector = _connector(4)

    names_run_1 = [dj.name for dj in _table_datajobs(source, connector)]
    names_run_2 = [dj.name for dj in _table_datajobs(source, connector)]

    assert len(set(names_run_1)) == len(names_run_1)
    assert names_run_1 == names_run_2


def test_long_table_names_use_stable_hashed_datajob_id(source):
    """When the readable job id would exceed the URN length limit, the id
    falls back to a deterministic content hash that respects the cap."""
    long_table = "dbo." + "x" * 300
    lineage = TableLineage(
        source_table=long_table,
        destination_table=long_table,
        column_lineage=[],
    )
    connector = _connector(0)

    name_1 = source._table_datajob_name(connector, lineage)
    name_2 = source._table_datajob_name(connector, lineage)

    assert name_1 == name_2
    assert len(name_1) <= 200
    assert name_1.startswith(f"{CONNECTOR_ID}.")


def test_short_table_names_keep_readable_datajob_id(source):
    """Under the length cap, the readable name is used verbatim (not hashed)."""
    lineage = TableLineage(
        source_table="dbo.orders",
        destination_table="public.orders",
        column_lineage=[],
    )
    connector = _connector(0)

    name = source._table_datajob_name(connector, lineage)

    assert name == f"{CONNECTOR_ID}.dbo.orders_to_public.orders"


def test_duplicate_table_pairs_merge_into_one_datajob(source):
    """Repeated (source, destination) pairs collapse to one DataJob, and their
    column lineage is merged rather than dropped."""
    connector = _connector(0)
    connector.lineage = [
        TableLineage(
            source_table="dbo.orders",
            destination_table="dbo.orders",
            column_lineage=[ColumnLineage("id", "id")],
        ),
        TableLineage(
            source_table="dbo.orders",
            destination_table="dbo.orders",
            column_lineage=[ColumnLineage("amount", "amount")],
        ),
    ]

    datajobs = _table_datajobs(source, connector)

    assert len(datajobs) == 1
    assert source.report.num_duplicate_table_pairs_merged == 1
    # Both rows' columns survive on the single merged job.
    assert len(datajobs[0].fine_grained_lineages) == 2


def test_column_lineage_disabled_produces_no_fine_grained(source):
    """With column lineage disabled, per-table jobs carry table lineage only."""
    source.config.include_column_lineage = False
    connector = _connector(3)

    for datajob in _table_datajobs(source, connector):
        assert not datajob.fine_grained_lineages


def test_undetermined_destination_urn_skips_edges_with_one_warning(source):
    """When the destination URN can't be built (e.g. a path-style destination
    with no database), all pairs are skipped and exactly one dedup'd warning
    is emitted for the destination."""
    # Path-style platform with no database -> build_destination_urn raises.
    source.config.destination_to_platform_instance[DESTINATION_ID] = PlatformDetail(
        platform="s3"
    )
    connector = _connector(3)

    datajobs = _table_datajobs(source, connector)

    assert datajobs == []
    # Every skipped edge is counted, even though the warning is deduped to one.
    assert source.report.num_lineage_edges_skipped == 3
    warnings = [
        w
        for w in source.report._structured_logs.warnings
        if w.title == "Destination URN could not be constructed"
    ]
    assert len(warnings) == 1


def test_no_column_lineage_when_source_urn_unresolved(source):
    """A pair with column lineage but no resolvable input dataset URN yields no
    fine-grained edges (an FGL with empty upstreams would be malformed)."""
    lineage = TableLineage(
        source_table="dbo.orders",
        destination_table="dbo.orders",
        column_lineage=[ColumnLineage("id", "id")],
    )
    destination_details = source.resolve_destination_details(DESTINATION_ID)
    output_urn = source.build_destination_urn("dbo.orders", destination_details)

    fgls = source._build_fine_grained_lineages(
        lineage, input_dataset_urn=None, output_dataset_urn=output_urn
    )

    assert fgls == []


def test_empty_column_names_skipped_from_fine_grained_lineage(source):
    """Blank Fivetran column names build invalid schemaField URNs that GMS
    rejects with 422, failing the whole ingest batch (including table lineage).
    Skip those edges; keep padded names unchanged for URN fidelity."""
    lineage = TableLineage(
        source_table="dbo.orders",
        destination_table="dbo.orders",
        column_lineage=[
            ColumnLineage(source_column="", destination_column=""),
            ColumnLineage(source_column="  ", destination_column="id"),
            ColumnLineage(source_column="id", destination_column=""),
            ColumnLineage(source_column=None, destination_column="id"),  # type: ignore[arg-type]
            ColumnLineage(source_column=" id ", destination_column="id"),
            ColumnLineage(source_column="id", destination_column="id"),
            ColumnLineage(source_column="name", destination_column="name"),
        ],
    )
    input_urn = DatasetUrn.create_from_ids(
        platform_id="mssql",
        table_name="src_db.dbo.orders",
        env="PROD",
    )
    destination_details = source.resolve_destination_details(DESTINATION_ID)
    output_urn = source.build_destination_urn("dbo.orders", destination_details)

    fgls = source._build_fine_grained_lineages(lineage, input_urn, output_urn)

    assert source.report.num_column_lineage_edges_skipped_blank_name == 4
    warnings = [
        w
        for w in source.report._structured_logs.warnings
        if w.title == "Column lineage skipped due to blank column name"
    ]
    assert len(warnings) == 1
    assert len(fgls) == 3
    assert fgls[0].upstreams == [f"urn:li:schemaField:({input_urn}, id )"]
    assert fgls[0].downstreams == [f"urn:li:schemaField:({output_urn},id)"]
    assert fgls[1].upstreams == [f"urn:li:schemaField:({input_urn},id)"]
    assert fgls[1].downstreams == [f"urn:li:schemaField:({output_urn},id)"]
    assert fgls[2].upstreams == [f"urn:li:schemaField:({input_urn},name)"]
    assert fgls[2].downstreams == [f"urn:li:schemaField:({output_urn},name)"]


def test_stale_removal_processor_is_wired(source):
    """Per-pair DataJob URNs churn as table pairs are added/dropped, so stale
    removal must be active: the manual processor is registered and the
    framework's automatic one is excluded to avoid double processing."""
    assert AutoStaleEntityRemovalProcessor in source.get_excluded_workunit_processors()
    manual = [
        p
        for p in source.get_workunit_processors()
        if isinstance(p, partial) and p.func is auto_stale_entity_removal
    ]
    assert len(manual) == 1
    assert manual[0].args == (source.stale_entity_removal_handler,)


# Per-connector lineage limits, against a real log schema. Which rows the
# limits keep is intended (they bound warehouse cost and run time); what is
# tested is that truncation is reported, exactly.

WIDE_CONNECTOR = LogConnector(
    connection_id="wide_connection_id",
    connection_name="wide_connection",
    index=1,
    num_tables=60,
    columns_per_table=50,
)
NARROW_CONNECTOR = LogConnector(
    connection_id="narrow_connection_id",
    connection_name="narrow_connection",
    index=2,
    num_tables=15,
    columns_per_table=50,
)


def _warned_contexts(report: FivetranSourceReport, title: str) -> List[str]:
    """Contexts of the warnings with `title`; one per truncated connector."""
    return [c for w in report.warnings if w.title == title for c in w.context]


def _table_jobs_io(records: List[Dict], connector: LogConnector) -> List[Dict]:
    """`dataJobInputOutput` of the connector's per-table DataJobs (the
    connector-level job has no inputs)."""
    return [
        r
        for r in records
        if r.get("aspectName") == "dataJobInputOutput"
        and connector.connection_id in r["entityUrn"]
        and r["aspect"]["json"]["inputDatasets"]
    ]


def _fine_grained_count(jobs: List[Dict]) -> int:
    return sum(len(r["aspect"]["json"].get("fineGrainedLineages") or []) for r in jobs)


def test_column_lineage_limit_reports_each_truncated_connector(tmp_path):
    """With the default limits, a connector with 3000 column pairs keeps
    1000: one warning names it and the counter holds the 2000 dropped; a
    connector under the limit is not named."""
    connectors = [WIDE_CONNECTOR, NARROW_CONNECTOR]
    records, report = run_pipeline(
        create_log(connectors), tmp_path / "out.json", connectors
    )

    [context] = _warned_contexts(report, COLUMN_LINEAGE_TRUNCATED_TITLE)
    assert WIDE_CONNECTOR.connection_id in context
    assert report.num_column_lineage_entries_dropped_by_limit == 2000
    assert not _warned_contexts(report, TABLE_LINEAGE_TRUNCATED_TITLE)
    assert report.num_table_lineage_entries_dropped_by_limit == 0

    # Every table pair is still emitted; the warning is what tells the user
    # why 40 of the wide connector's 60 carry no column lineage.
    wide_jobs = _table_jobs_io(records, WIDE_CONNECTOR)
    assert len(wide_jobs) == 60
    assert _fine_grained_count(wide_jobs) == 1000
    # Only the column limit cut this connector, so only it is named.
    assert "max_table_lineage_per_connector" not in context


def test_column_warning_names_the_table_limit_when_both_limits_truncate(tmp_path):
    """Column pairs are emitted only for table pairs that survive the table
    limit: here the query keeps 1000 column pairs of tables 41-60 but only
    tables 51-60 survive, so 500 are emitted, and the column warning points
    at the table limit as well."""
    connectors = [WIDE_CONNECTOR]
    records, report = run_pipeline(
        create_log(connectors),
        tmp_path / "out.json",
        connectors,
        extra_config={"max_table_lineage_per_connector": 10},
    )

    [context] = _warned_contexts(report, COLUMN_LINEAGE_TRUNCATED_TITLE)
    assert WIDE_CONNECTOR.connection_id in context
    assert "max_table_lineage_per_connector" in context
    assert report.num_column_lineage_entries_dropped_by_limit == 2000
    assert _fine_grained_count(_table_jobs_io(records, WIDE_CONNECTOR)) == 500


def test_no_truncation_warning_when_connectors_fit_the_limits(tmp_path):
    connectors = [NARROW_CONNECTOR]
    _, report = run_pipeline(create_log(connectors), tmp_path / "out.json", connectors)

    assert not _warned_contexts(report, COLUMN_LINEAGE_TRUNCATED_TITLE)
    assert not _warned_contexts(report, TABLE_LINEAGE_TRUNCATED_TITLE)
    assert report.num_column_lineage_entries_dropped_by_limit == 0
    assert report.num_table_lineage_entries_dropped_by_limit == 0


def test_no_truncation_warning_when_a_connector_exactly_fills_the_limit(tmp_path):
    """Reaching the limit is not exceeding it: nothing is dropped."""
    connectors = [NARROW_CONNECTOR]
    records, report = run_pipeline(
        create_log(connectors),
        tmp_path / "out.json",
        connectors,
        extra_config={
            "max_table_lineage_per_connector": 15,
            "max_column_lineage_per_connector": 750,
        },
    )

    assert not _warned_contexts(report, COLUMN_LINEAGE_TRUNCATED_TITLE)
    assert not _warned_contexts(report, TABLE_LINEAGE_TRUNCATED_TITLE)
    assert report.num_column_lineage_entries_dropped_by_limit == 0
    assert report.num_table_lineage_entries_dropped_by_limit == 0
    jobs = _table_jobs_io(records, NARROW_CONNECTOR)
    assert len(jobs) == 15
    assert _fine_grained_count(jobs) == 750


def test_table_lineage_limit_reports_each_truncated_connector(tmp_path):
    connectors = [WIDE_CONNECTOR, NARROW_CONNECTOR]
    records, report = run_pipeline(
        create_log(connectors),
        tmp_path / "out.json",
        connectors,
        extra_config={"max_table_lineage_per_connector": 10},
    )

    contexts = _warned_contexts(report, TABLE_LINEAGE_TRUNCATED_TITLE)
    assert len(contexts) == 2
    assert {
        connector.connection_id
        for connector in connectors
        for context in contexts
        if connector.connection_id in context
    } == {WIDE_CONNECTOR.connection_id, NARROW_CONNECTOR.connection_id}
    # 50 of the wide connector's 60 pairs and 5 of the narrow one's 15.
    assert report.num_table_lineage_entries_dropped_by_limit == 55
    assert len(_table_jobs_io(records, WIDE_CONNECTOR)) == 10
    assert len(_table_jobs_io(records, NARROW_CONNECTOR)) == 10


def test_no_column_lineage_truncation_reported_when_column_lineage_is_off(tmp_path):
    """With include_column_lineage off no column lineage is read, so none is
    reported as dropped, however wide the connector."""
    connectors = [WIDE_CONNECTOR]
    records, report = run_pipeline(
        create_log(connectors),
        tmp_path / "out.json",
        connectors,
        extra_config={"include_column_lineage": False},
    )

    assert not _warned_contexts(report, COLUMN_LINEAGE_TRUNCATED_TITLE)
    assert report.num_column_lineage_entries_dropped_by_limit == 0
    assert _fine_grained_count(_table_jobs_io(records, WIDE_CONNECTOR)) == 0


@pytest.mark.parametrize(
    "title, limits, counter, dropped",
    [
        pytest.param(
            TABLE_LINEAGE_TRUNCATED_TITLE,
            {"max_table_lineage_per_connector": 10},
            "num_table_lineage_entries_dropped_by_limit",
            50,
            id="table",
        ),
        pytest.param(
            COLUMN_LINEAGE_TRUNCATED_TITLE,
            {"max_column_lineage_per_connector": 1000},
            "num_column_lineage_entries_dropped_by_limit",
            2000,
            id="column",
        ),
    ],
)
def test_limit_is_reported_when_rest_mode_reads_lineage_from_the_log(
    title, limits, counter, dropped
):
    """REST-primary hybrid mode reads lineage from the log too, and reports
    its truncation the same way, naming the connector as REST lists it."""
    report = FivetranSourceReport()
    report_lock = threading.Lock()
    reader_limits = {
        "max_table_lineage_per_connector": 120,
        "max_column_lineage_per_connector": 5000,
        **limits,
    }
    with log_db_reader(
        create_log([WIDE_CONNECTOR]), report, report_lock, **reader_limits
    ) as db_reader:
        rest_reader = FivetranLogRestReader(
            MagicMock(), report, db_lineage_reader=db_reader, report_lock=report_lock
        )
        fetched = rest_reader.fetch_lineage_with_source(
            WIDE_CONNECTOR.connection_id, WIDE_CONNECTOR.connection_name
        )

    assert fetched.source == LINEAGE_FROM_DB_LOG
    [context] = _warned_contexts(report, title)
    assert WIDE_CONNECTOR.connection_id in context
    assert WIDE_CONNECTOR.connection_name in context
    assert getattr(report, counter) == dropped
