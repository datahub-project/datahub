from typing import Any, Dict, Optional
from unittest.mock import MagicMock

import pytest

from datahub.emitter import mce_builder
from datahub.emitter.mce_builder import (
    make_dataset_urn_with_platform_instance,
    make_schema_field_urn,
)
from datahub.ingestion.source.bigquery_v2.bigquery_audit import BigqueryTableIdentifier
from datahub.ingestion.source.hex.lineage_builder import (
    HexLineageBuilder,
    LineageBuilderReport,
    SkippedCell,
    _qualify_table_name,
)
from datahub.ingestion.source.hex.model import HexConnection, SqlCell
from datahub.metadata.schema_classes import (
    DataHubUpgradeResultClass,
    DataHubUpgradeStateClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
)
from datahub.metadata.urns import SchemaFieldUrn
from datahub.utilities.urn_aliases.resolver import lowercased_urn

SNOWFLAKE_CONN = "conn-snowflake-1"
BIGQUERY_CONN = "conn-bq-1"
UNKNOWN_CONN = "conn-unknown-1"

# {connection_id → HexConnection}, pre-resolved by the caller
CONNECTIONS: Dict[str, HexConnection] = {
    SNOWFLAKE_CONN: HexConnection(name="Analytics", platform="snowflake"),
    BIGQUERY_CONN: HexConnection(name="BQ", platform="bigquery"),
}


@pytest.fixture(autouse=True)
def _pin_dataset_urn_case_global(monkeypatch):
    """Pin DATASET_URN_TO_LOWER to False so case-preservation assertions
    don't depend on DATAHUB_DATASET_URN_TO_LOWER in the env."""
    monkeypatch.setattr(mce_builder, "DATASET_URN_TO_LOWER", False)


@pytest.fixture(autouse=True)
def _pin_bigquery_shard_suffix(monkeypatch):
    """Defend against a known pollution vector for BigQuery shard normalization.

    ``BigQueryIdentifierBuilder.__init__`` in ``bigquery_v2/common.py`` mutates the
    class attribute ``BigqueryTableIdentifier._BQ_SHARDED_TABLE_SUFFIX`` to ``""``
    when ``enable_legacy_sharded_table_support=True`` and never restores it. Under
    CI-wide random test ordering that leak flips shard folding off for every
    subsequent test in the same worker, so our
    ``test_build_from_queried_tables_bigquery_normalizes_date_shard`` assertion
    ends up comparing against ``proj.dataset.events`` instead of the expected
    ``proj.dataset.events_yyyymmdd``. Pin the suffix per-test to make Hex tests
    hermetic regardless of collection order."""
    monkeypatch.setattr(
        BigqueryTableIdentifier, "_BQ_SHARDED_TABLE_SUFFIX", "_yyyymmdd"
    )


def _empty_graph() -> MagicMock:
    """A graph that finds nothing — truthy so the unresolved counter gates on,
    but every resolver probe still misses."""
    graph = MagicMock()
    graph.get_entities.return_value = {}
    return graph


def _builder(
    connections: Optional[Dict[str, HexConnection]] = None,
    env: str = "PROD",
    report: Optional[LineageBuilderReport] = None,
    project_id: str = "proj-1",
    graph: Optional[Any] = None,
) -> HexLineageBuilder:
    return HexLineageBuilder(
        connections=connections if connections is not None else CONNECTIONS,
        env=env,
        report=report if report is not None else LineageBuilderReport(),
        project_id=project_id,
        graph=graph,
    )


def _cell(sql: str, conn_id: str = SNOWFLAKE_CONN, label: str = "q") -> SqlCell:
    return SqlCell(
        cell_id="cell-1",
        cell_label=label,
        sql_source=sql,
        data_connection_id=conn_id,
    )


# ------------------------------------------------------------------
# _lookup_connection
# ------------------------------------------------------------------


def test_lookup_connection_known_snowflake():
    b = _builder()
    connection, reason = b._lookup_connection(SNOWFLAKE_CONN)
    assert connection is not None
    assert connection.platform == "snowflake"
    assert connection.platform_instance is None
    assert reason is None


def test_lookup_connection_known_bigquery():
    b = _builder()
    connection, reason = b._lookup_connection(BIGQUERY_CONN)
    assert connection is not None
    assert connection.platform == "bigquery"
    assert reason is None


def test_lookup_connection_none_id():
    b = _builder()
    connection, reason = b._lookup_connection(None)
    assert connection is None
    assert reason == "missing_connection_id"


def test_lookup_connection_empty_string():
    b = _builder()
    connection, reason = b._lookup_connection("")
    assert connection is None
    assert reason == "missing_connection_id"


def test_lookup_connection_unresolved_connection_id():
    b = _builder()
    connection, reason = b._lookup_connection(UNKNOWN_CONN)
    assert connection is None
    assert reason == "unresolved_platform"


def test_lookup_connection_uses_per_connection_platform_instance():
    """The per-connection platform_instance flows into the upstream URN."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A", platform="snowflake", platform_instance="prod_snowflake"
            ),
        },
    )
    connection, _ = b._lookup_connection(SNOWFLAKE_CONN)
    assert connection is not None
    assert connection.platform_instance == "prod_snowflake"


def test_lookup_connection_no_platform_instance_emits_none():
    """When the connection has no platform_instance pinned, the upstream URN
    gets None — matches ADF / Mode / PowerBI behavior. Hex's own
    platform_instance is never used as a fallback for upstream URNs."""
    b = _builder(
        connections={SNOWFLAKE_CONN: HexConnection(name="A", platform="snowflake")},
    )
    connection, _ = b._lookup_connection(SNOWFLAKE_CONN)
    assert connection is not None
    assert connection.platform_instance is None


# ------------------------------------------------------------------
# build_from_queried_tables  (ENTERPRISE tier)
# ------------------------------------------------------------------


def test_build_from_queried_tables_basic():
    b = _builder()
    urns = b.build_from_queried_tables(
        [
            {
                "dataConnectionId": SNOWFLAKE_CONN,
                "tableName": "db.schema.orders",
            }
        ]
    )
    assert len(urns) == 1
    assert "snowflake" in urns[0]
    assert "db.schema.orders" in urns[0]
    assert b._report.upstream_datasets_found == 1
    assert b._report.projects_lineage_via_queried_tables == 1


def test_build_from_queried_tables_deduplication():
    b = _builder()
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema.t"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema.t"},
        ]
    )
    assert len(urns) == 1


def test_build_from_queried_tables_unknown_connection_skipped():
    report = LineageBuilderReport()
    b = _builder(report=report)
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": UNKNOWN_CONN, "tableName": "db.schema.t"}]
    )
    assert urns == []
    assert len(report.skipped_cells) == 1
    assert report.skipped_cells[0].reason == "unresolved_platform"


def test_build_from_queried_tables_empty_table_name_skipped():
    b = _builder()
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": ""}]
    )
    assert urns == []


def test_build_from_queried_tables_unknown_dialect_skipped():
    """A connection_platform_map entry naming a platform sqlglot has no dialect
    for (db2, vertica, synapse, greenplum, impala, netezza, cockroachdb) must
    be recorded as skipped rather than aborting the whole ingestion run."""
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={"conn-db2": HexConnection(name="D", platform="db2")},
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": "conn-db2", "tableName": "orders"}]
    )
    assert urns == []
    assert len(report.skipped_cells) == 1
    assert report.skipped_cells[0].reason == "unparseable_table_name"


def test_build_from_queried_tables_unparseable_table_name_skipped():
    """A malformed tableName (trailing dot, empty part, etc.) is recorded as
    skipped instead of raising through the pipeline."""
    report = LineageBuilderReport()
    b = _builder(report=report)
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema."}]
    )
    assert urns == []
    assert len(report.skipped_cells) == 1
    assert report.skipped_cells[0].reason == "unparseable_table_name"


def test_build_from_queried_tables_unmapped_dialect_warn_once_per_run():
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={"conn-db2": HexConnection(name="D", platform="db2")},
    )
    b.build_from_queried_tables(
        [{"dataConnectionId": "conn-db2", "tableName": "orders"}]
    )
    b.set_project_id("p2")
    b.build_from_queried_tables(
        [{"dataConnectionId": "conn-db2", "tableName": "customers"}]
    )
    unmapped = [
        w
        for w in report.warnings
        if w.title == "Hex queriedTables: unmapped platform dialect"
    ]
    assert len(unmapped) == 1
    assert len(list(unmapped[0].context)) == 1


def test_build_from_queried_tables_skip_captures_exception_detail():
    """Unmapped platform → one aggregate warning + per-row skips.
    Malformed tableName → per-row sqlglot exception captured in detail."""
    # Unmapped platform (db2): hoisted to a single per-connection warning
    # so a bad connection_platform_map entry doesn't flood the report.
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={"conn-db2": HexConnection(name="D", platform="db2")},
    )
    b.build_from_queried_tables(
        [
            {"dataConnectionId": "conn-db2", "tableName": "orders"},
            {"dataConnectionId": "conn-db2", "tableName": "customers"},
        ]
    )
    unmapped = [
        w
        for w in report.warnings
        if w.title == "Hex queriedTables: unmapped platform dialect"
    ]
    assert len(unmapped) == 1
    contexts = list(unmapped[0].context)
    assert any("db2" in c for c in contexts)
    # Per-row skips still record every affected row for triage.
    assert len(report.skipped_cells) == 2
    for skip in report.skipped_cells:
        assert skip.reason == "unparseable_table_name"
        assert skip.detail is not None
        assert "db2" in skip.detail

    # Malformed tableName: sqlglot exception captured verbatim, per row.
    report2 = LineageBuilderReport()
    b2 = _builder(report=report2)
    b2.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema."}]
    )
    assert len(report2.skipped_cells) == 1
    detail2 = report2.skipped_cells[0].detail
    assert detail2 is not None
    assert "ParseError" in detail2 or "TokenError" in detail2


def test_build_from_queried_tables_bad_entry_does_not_drop_neighbors():
    """A single bad entry must not sink the run — the good entries on either
    side of it still produce URNs."""
    b = _builder()
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema.good_one"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema."},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema.good_two"},
        ]
    )
    assert len(urns) == 2
    assert any("good_one" in u for u in urns)
    assert any("good_two" in u for u in urns)


def test_build_from_queried_tables_table_function_does_not_abort_run():
    """Snowflake table functions parse to an empty table name. URN construction
    used to raise InvalidUrnError past the sqlglot guard and abort the run
    when the connection had neither default_database nor default_schema."""
    report = LineageBuilderReport()
    b = _builder(report=report)
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "TABLE(FLATTEN(x))"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "count(*)"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "foo(bar)"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "good_table"},
        ]
    )
    assert len(urns) == 1
    assert "good_table" in urns[0]
    skipped = [s for s in report.skipped_cells if s.reason == "unparseable_table_name"]
    assert len(skipped) == 3


def test_build_from_queried_tables_four_part_name_preserved():
    """4-part names (``a.b.c.d``) must survive end-to-end. The shared
    ``_table_name_from_sqlglot_table`` helper packs the extra qualifier into
    the resolver's ``table`` slot as ``c.d``; a hand-rolled 3-slot mapping
    would drop the third component and point the URN at a different table."""
    b = _builder(
        connections={SNOWFLAKE_CONN: HexConnection(name="A", platform="snowflake")},
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "a.b.c.d"}]
    )
    assert len(urns) == 1
    assert ",a.b.c.d," in urns[0]


def test_build_from_queried_tables_mssql_preserves_temp_prefix():
    """MSSQL temp table prefixes (``#tmp``, ``##tmp``) are stripped by sqlglot
    during parsing; the shared helper restores them so the URN points at the
    same temp table the warehouse would emit."""
    b = _builder(
        connections={
            "conn-mssql": HexConnection(
                name="M",
                platform="mssql",
                default_database="db",
                default_schema="dbo",
            ),
        },
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": "conn-mssql", "tableName": "#tmp"}]
    )
    assert len(urns) == 1
    assert ",db.dbo.#tmp," in urns[0]


def test_qualify_table_name_already_three_parts_unchanged():
    assert (
        _qualify_table_name("db.schema.t", "DEFAULT_DB", "DEFAULT_SCHEMA")
        == "db.schema.t"
    )


def test_qualify_table_name_two_parts_gets_database_prefix():
    assert (
        _qualify_table_name("schema.t", "DEFAULT_DB", "DEFAULT_SCHEMA")
        == "DEFAULT_DB.schema.t"
    )


def test_qualify_table_name_one_part_gets_both_prefixes():
    assert (
        _qualify_table_name("t", "DEFAULT_DB", "DEFAULT_SCHEMA")
        == "DEFAULT_DB.DEFAULT_SCHEMA.t"
    )


def test_qualify_table_name_two_part_platform_prepends_only_schema():
    # MySQL/MariaDB/Clickhouse: default_database is None, default_schema slots in.
    assert _qualify_table_name("t", None, "DEFAULT_SCHEMA") == "DEFAULT_SCHEMA.t"
    assert _qualify_table_name("schema.t", None, "DEFAULT_SCHEMA") == "schema.t"


def test_qualify_table_name_no_defaults_returns_unchanged():
    assert _qualify_table_name("t", None, None) == "t"
    assert _qualify_table_name("schema.t", None, None) == "schema.t"


def test_build_from_queried_tables_pads_unqualified_name():
    """Hex returns just `orders` — connection defaults qualify it to db.schema.orders.
    Snowflake lowercases by default, so the padded db/schema are lowercased too."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A",
                platform="snowflake",
                default_database="ANALYTICS",
                default_schema="PUBLIC",
            ),
        },
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "orders"}]
    )
    assert len(urns) == 1
    assert "analytics.public.orders" in urns[0]


def test_build_from_queried_tables_pads_two_part_name():
    """Hex returns `schema.orders` — connection's default_database qualifies it.
    Snowflake lowercases by default, so the padded db/schema are lowercased too."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A",
                platform="snowflake",
                default_database="ANALYTICS",
                default_schema="PUBLIC",
            ),
        },
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "RAW.orders"}]
    )
    assert len(urns) == 1
    assert "analytics.raw.orders" in urns[0]


def test_build_from_queried_tables_three_part_name_not_padded():
    """Fully qualified names are passed through verbatim, even when defaults exist.
    Snowflake lowercases by default."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A",
                platform="snowflake",
                default_database="ANALYTICS",
                default_schema="PUBLIC",
            ),
        },
    )
    urns = b.build_from_queried_tables(
        [
            {
                "dataConnectionId": SNOWFLAKE_CONN,
                "tableName": "OTHER_DB.OTHER_SCHEMA.orders",
            }
        ]
    )
    assert len(urns) == 1
    assert "other_db.other_schema.orders" in urns[0]
    assert "analytics" not in urns[0]


def test_build_from_queried_tables_mixed_connections():
    b = _builder()
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "sf.db.t"},
            {"dataConnectionId": BIGQUERY_CONN, "tableName": "bq.db.t"},
            {"dataConnectionId": UNKNOWN_CONN, "tableName": "x.db.t"},
        ]
    )
    assert len(urns) == 2
    assert any("snowflake" in u for u in urns)
    assert any("bigquery" in u for u in urns)
    assert b._report.upstream_datasets_found == 2


# ------------------------------------------------------------------
# build_upstream_urns  (SQL parsing tier)
# ------------------------------------------------------------------


def test_build_upstream_urns_explicit_columns():
    b = _builder()
    sql = "SELECT order_id, customer_id FROM db.schema.orders"
    datasets, fields = b.build_upstream_urns([_cell(sql)])
    assert len(datasets) == 1
    assert "orders" in datasets[0]
    assert any("order_id" in f for f in fields)
    assert any("customer_id" in f for f in fields)
    assert b._report.sql_cells_attempted == 1
    assert b._report.sql_cells_succeeded == 1


def test_build_upstream_urns_join():
    b = _builder()
    sql = "SELECT a.id, b.name FROM db.s.customers a JOIN db.s.orders b ON a.id = b.customer_id"
    datasets, fields = b.build_upstream_urns([_cell(sql)])
    assert len(datasets) == 2
    assert b._report.upstream_datasets_found == 2


def test_build_upstream_urns_unknown_connection_skipped():
    report = LineageBuilderReport()
    b = _builder(report=report)
    sql = "SELECT id FROM db.s.t"
    datasets, fields = b.build_upstream_urns([_cell(sql, conn_id=UNKNOWN_CONN)])
    assert datasets == []
    assert fields == []
    assert report.sql_cells_skipped_unresolved_platform == 1
    assert len(report.skipped_cells) == 1
    assert report.skipped_cells[0].connection_id == UNKNOWN_CONN
    assert report.skipped_cells[0].reason == "unresolved_platform"


def test_build_upstream_urns_none_connection_skipped():
    report = LineageBuilderReport()
    b = _builder(report=report)
    cell = SqlCell(
        cell_id="c", cell_label=None, sql_source="SELECT 1", data_connection_id=None
    )
    datasets, _ = b.build_upstream_urns([cell])
    assert datasets == []
    assert report.sql_cells_skipped_unresolved_platform == 1
    assert report.skipped_cells[0].reason == "missing_connection_id"


def test_lookup_connection_user_override_bypasses_canonical_map():
    """User overrides should resolve to ANY platform name, not just those in
    CONNECTION_TYPE_TO_DATAHUB_PLATFORM. This test guards the M2 fix at the
    builder level: the builder must accept any pre-resolved platform string
    without re-translating it through the canonical map.
    """
    b = _builder(
        connections={
            **CONNECTIONS,
            "conn-vertica-1": HexConnection(name="Vertica Prod", platform="vertica"),
        },
    )
    connection, reason = b._lookup_connection("conn-vertica-1")
    assert connection is not None
    assert connection.platform == "vertica"
    assert reason is None


def test_build_upstream_urns_deduplication_across_cells():
    b = _builder()
    sql = "SELECT id FROM db.schema.t"
    datasets, _ = b.build_upstream_urns([_cell(sql), _cell(sql)])
    assert len(datasets) == 1
    assert b._report.upstream_datasets_found == 1


def test_build_upstream_urns_invalid_sql_counted_as_failure():
    report = LineageBuilderReport()
    b = _builder(report=report)
    cell = _cell("THIS IS NOT SQL AT ALL @@##$$")
    datasets, fields = b.build_upstream_urns([cell])
    # sqlglot is lenient so it may succeed with empty tables — what matters is no crash
    assert isinstance(datasets, list)
    assert isinstance(fields, list)
    assert report.sql_cells_attempted == 1


def test_build_upstream_urns_no_platform_instance_when_not_pinned():
    """No per-connection platform_instance → upstream URN has no instance
    prefix. Matches a warehouse ingested without a platform_instance
    (typical BigQuery setup)."""
    b = _builder()
    sql = "SELECT id FROM db.schema.orders"
    datasets, _ = b.build_upstream_urns([_cell(sql)])
    assert len(datasets) == 1
    # No platform_instance was pinned → URN should not contain one.
    # The dataset name part is the only segment between platform and env.
    assert ",db.schema.orders," in datasets[0]


def test_build_upstream_urns_uses_per_connection_platform_instance():
    """The fix in action: a connection pinned to `prod_snowflake` produces
    an upstream URN that matches the corresponding Snowflake ingestion."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A", platform="snowflake", platform_instance="prod_snowflake"
            ),
        },
    )
    datasets, _ = b.build_upstream_urns(
        [_cell("SELECT id FROM db.schema.orders", conn_id=SNOWFLAKE_CONN)]
    )
    assert len(datasets) == 1
    assert "prod_snowflake" in datasets[0]


def test_build_from_queried_tables_uses_connection_platform_instance():
    """End-to-end via the ENTERPRISE queriedTables path: upstream URNs
    reflect the connection's pinned platform_instance."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A", platform="snowflake", platform_instance="prod_snowflake"
            ),
        },
    )
    urns = b.build_from_queried_tables(
        [
            {
                "dataConnectionId": SNOWFLAKE_CONN,
                "tableName": "db.schema.orders",
            }
        ]
    )
    assert len(urns) == 1
    assert "prod_snowflake" in urns[0]


def test_build_upstream_urns_report_counters():
    report = LineageBuilderReport()
    b = _builder(report=report)
    good_sql = "SELECT id FROM db.schema.t1"
    bad_conn_sql = "SELECT id FROM db.schema.t2"
    b.build_upstream_urns(
        [
            _cell(good_sql, conn_id=SNOWFLAKE_CONN),
            _cell(bad_conn_sql, conn_id=UNKNOWN_CONN),
        ]
    )
    assert report.sql_cells_attempted == 2
    assert report.sql_cells_succeeded == 1
    assert report.sql_cells_skipped_unresolved_platform == 1
    assert report.projects_lineage_via_sql_parsing == 1


# ------------------------------------------------------------------
# SchemaResolver caching — same platform reuses same instance
# ------------------------------------------------------------------


def test_schema_resolver_cached_per_combination():
    """Resolver cache keyed by (platform, platform_instance) — same key reuses,
    different on either axis yields a new resolver."""
    b = _builder()
    r1 = b._get_resolver("snowflake", None)
    r2 = b._get_resolver("snowflake", None)
    r3 = b._get_resolver("bigquery", None)
    # Different platform_instance for the same platform → different resolver
    # (two same-platform connections with distinct instances must NOT share).
    r4 = b._get_resolver("snowflake", "prod_sf")
    assert r1 is r2
    assert r1 is not r3
    assert r1 is not r4


# ------------------------------------------------------------------
# Skipped cell recording
# ------------------------------------------------------------------


def test_skipped_cell_attributes():
    report = LineageBuilderReport()
    b = _builder(report=report, project_id="proj-xyz")
    b.build_upstream_urns([_cell("SELECT 1", conn_id=UNKNOWN_CONN, label="My Query")])
    assert len(report.skipped_cells) == 1
    s: SkippedCell = report.skipped_cells[0]
    assert s.project_id == "proj-xyz"
    assert s.connection_id == UNKNOWN_CONN
    assert s.cell_label == "My Query"
    assert s.reason == "unresolved_platform"


# ------------------------------------------------------------------
# build_validated_column_lineage  (ENTERPRISE cross-validation)
# ------------------------------------------------------------------


def _make_dataset_urn(
    table: str, platform: str = "snowflake", env: str = "PROD"
) -> str:
    from datahub.emitter.mce_builder import make_dataset_urn_with_platform_instance

    return make_dataset_urn_with_platform_instance(
        platform=platform, name=table, platform_instance=None, env=env
    )


def test_validated_cll_emits_when_table_matches():
    report = LineageBuilderReport()
    b = _builder(report=report)
    orders_urn = _make_dataset_urn("db.schema.orders")
    queried = [orders_urn]
    sql = "SELECT order_id, customer_id FROM db.schema.orders"
    fields = b.build_validated_column_lineage([_cell(sql)], queried)
    assert len(fields) > 0
    assert any("order_id" in f for f in fields)
    assert report.enterprise_column_fields_emitted > 0
    assert report.enterprise_cells_with_mismatch == 0
    # No mismatch → warning stays off.
    assert not any(w.title == "Column lineage dropped" for w in report.warnings)


def test_validated_cll_skips_when_table_not_in_queried():
    report = LineageBuilderReport()
    b = _builder(report=report, project_id="proj-ent")
    # queriedTables has no entry for the table SQL parsing finds
    queried = [_make_dataset_urn("db.schema.other_table")]
    sql = "SELECT order_id FROM db.schema.orders"
    fields = b.build_validated_column_lineage([_cell(sql)], queried)
    assert fields == []
    assert report.enterprise_cells_with_mismatch == 1
    assert report.enterprise_column_fields_skipped_mismatch > 0
    # Mismatch + empty result → warning fires, tagged with project_id.
    dropped = [w for w in report.warnings if w.title == "Column lineage dropped"]
    assert len(dropped) == 1
    assert "proj-ent" in dropped[0].context


def test_validated_cll_partial_match_emits_matched_columns_only():
    """Two tables in SQL: one in queriedTables, one not. Only matched columns emitted."""
    report = LineageBuilderReport()
    b = _builder(report=report)
    customers_urn = _make_dataset_urn("db.s.customers")
    # orders is NOT in queriedTables
    queried = [customers_urn]
    sql = "SELECT a.id, b.name FROM db.s.customers a JOIN db.s.orders b ON a.id = b.cid"
    fields = b.build_validated_column_lineage([_cell(sql)], queried)
    # columns from customers should be emitted; columns from orders should be skipped
    assert any("customers" in f for f in fields)
    assert not any("orders" in f for f in fields)
    assert report.enterprise_cells_with_mismatch == 1
    assert report.enterprise_column_fields_skipped_mismatch > 0
    assert report.enterprise_column_fields_emitted > 0
    # Partial match → validated_fields non-empty → warning gate suppresses.
    assert not any(w.title == "Column lineage dropped" for w in report.warnings)


def test_validated_cll_mismatch_sample_stored():
    report = LineageBuilderReport()
    b = _builder(report=report, project_id="proj-ent")
    queried = [_make_dataset_urn("db.schema.other")]
    sql = "SELECT id FROM db.schema.orders"
    b.build_validated_column_lineage([_cell(sql, label="Orders query")], queried)
    assert len(report.enterprise_sample_mismatched_cells) == 1
    sample = report.enterprise_sample_mismatched_cells[0]
    assert sample.project_id == "proj-ent"
    assert sample.cell_label == "Orders query"
    assert len(sample.unmatched_parsed_urns) > 0
    assert len(sample.sample_queried_urns) > 0


def test_validated_cll_sample_capped_at_max():
    report = LineageBuilderReport()
    b = _builder(report=report)
    queried = [_make_dataset_urn("db.schema.other")]
    # 10 different cells all mismatching — only 5 samples stored
    cells = [_cell(f"SELECT id FROM db.schema.t{i}", label=f"q{i}") for i in range(10)]
    b.build_validated_column_lineage(cells, queried)
    assert len(report.enterprise_sample_mismatched_cells) == 5


def test_validated_cll_deduplicates_fields_across_cells():
    report = LineageBuilderReport()
    b = _builder(report=report)
    orders_urn = _make_dataset_urn("db.schema.orders")
    queried = [orders_urn]
    sql = "SELECT order_id FROM db.schema.orders"
    # same SQL twice — same field should not be emitted twice
    fields = b.build_validated_column_lineage([_cell(sql), _cell(sql)], queried)
    assert len(fields) == len(set(fields))


def test_validated_cll_empty_sql_cells_returns_empty():
    """No cells parsed → no mismatch signal. This is the exact case that would
    otherwise trigger the "Column lineage dropped" warning spuriously; the
    saw_mismatch gate inside build_validated_column_lineage suppresses it."""
    report = LineageBuilderReport()
    b = _builder(report=report)
    fields = b.build_validated_column_lineage([], [_make_dataset_urn("db.s.t")])
    assert fields == []
    assert not any(w.title == "Column lineage dropped" for w in report.warnings)


def test_validated_cll_unknown_connection_skipped_silently():
    report = LineageBuilderReport()
    b = _builder(report=report)
    queried = [_make_dataset_urn("db.s.t")]
    fields = b.build_validated_column_lineage(
        [_cell("SELECT id FROM db.s.t", conn_id=UNKNOWN_CONN)], queried
    )
    assert fields == []
    assert report.enterprise_cells_with_mismatch == 0  # skipped before parsing
    # Unresolved connection is not a cross-tier disagreement → no warning.
    assert not any(w.title == "Column lineage dropped" for w in report.warnings)


# ------------------------------------------------------------------
# default_database / default_schema propagation to sqlglot
# ------------------------------------------------------------------


def test_default_db_and_schema_resolve_unqualified_table():
    """An unqualified `FROM orders` should resolve to a fully-qualified URN
    when the connection carries default_database / default_schema. Without
    these, sqlglot would emit a URN with only the bare table name."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A",
                platform="snowflake",
                default_database="ANALYTICS",
                default_schema="PUBLIC",
            ),
        },
    )
    datasets, _ = b.build_upstream_urns([_cell("SELECT id FROM orders")])
    assert len(datasets) == 1
    # Fully qualified by the connection's defaults.
    assert "analytics.public.orders" in datasets[0].lower()


def test_no_default_db_leaves_unqualified_table_bare():
    """Counter-example to test_default_db_and_schema_resolve_unqualified_table:
    when no defaults are set on the connection, an unqualified `FROM orders`
    must NOT acquire a warehouse/schema prefix. Guards against the inverse
    regression — empty-string defaults silently producing `..orders` URNs."""
    b = _builder(
        connections={SNOWFLAKE_CONN: HexConnection(name="A", platform="snowflake")},
    )
    datasets, _ = b.build_upstream_urns([_cell("SELECT id FROM orders")])
    assert len(datasets) == 1
    # URN format: urn:li:dataset:(...,<name>,<env>). The `,orders,` segment
    # asserts the name part is exactly `orders` with no leading qualifiers.
    assert ",orders," in datasets[0].lower()


def test_explicit_table_qualifier_overrides_defaults():
    """When the SQL already qualifies the table, the connection's defaults
    must NOT override it — otherwise cross-database queries would silently
    rewrite to the connection's default database."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A",
                platform="snowflake",
                default_database="ANALYTICS",
                default_schema="PUBLIC",
            ),
        },
    )
    datasets, _ = b.build_upstream_urns(
        [_cell("SELECT id FROM other_db.other_schema.orders")]
    )
    assert len(datasets) == 1
    assert "other_db.other_schema.orders" in datasets[0].lower()


def test_build_from_queried_tables_snowflake_lowercases_by_default():
    """Case-insensitive platforms (snowflake) are lowercased automatically —
    no config needed. This mirrors the SQL-cell path's SchemaResolver rule."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A", platform="snowflake", platform_instance="prod_sf"
            ),
        },
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "MY_DB.MY_SCHEMA.MY_TABLE"}]
    )
    expected = make_dataset_urn_with_platform_instance(
        platform="snowflake",
        name="my_db.my_schema.my_table",
        platform_instance="prod_sf",
        env="PROD",
    )
    assert urns == [expected]


def test_build_from_queried_tables_bigquery_preserves_case_by_default():
    """Case-sensitive platforms (bigquery) preserve author case automatically —
    no config needed. Guard against the mixed-platform bug: lowercasing for one
    Snowflake connection must not dangle a sibling BigQuery connection."""
    b = _builder(
        connections={
            BIGQUERY_CONN: HexConnection(name="BQ", platform="bigquery"),
        },
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": BIGQUERY_CONN, "tableName": "Proj.DataSet.Tbl"}]
    )
    expected = make_dataset_urn_with_platform_instance(
        platform="bigquery",
        name="Proj.DataSet.Tbl",
        platform_instance=None,
        env="PROD",
    )
    assert urns == [expected]


def test_build_from_queried_tables_bigquery_normalizes_date_shard():
    """BigQuery shard suffixes are normalized by the resolver — a queriedTables
    entry for ``proj.dataset.events_20240101`` resolves to the same URN as the
    partitioned table ``proj.dataset.events_yyyymmdd`` that the warehouse
    ingestion emits, so the lineage edge lands on the right dataset."""
    b = _builder(
        connections={BIGQUERY_CONN: HexConnection(name="BQ", platform="bigquery")},
    )
    urns = b.build_from_queried_tables(
        [
            {
                "dataConnectionId": BIGQUERY_CONN,
                "tableName": "proj.dataset.events_20240101",
            }
        ]
    )
    expected = make_dataset_urn_with_platform_instance(
        platform="bigquery",
        name="proj.dataset.events_yyyymmdd",
        platform_instance=None,
        env="PROD",
    )
    assert urns == [expected]


def test_build_from_queried_tables_bigquery_hyphenated_project_preserved():
    """BigQuery project IDs are hyphenated (`my-gcp-project`) — sqlglot's BQ
    dialect accepts them unquoted, so the row is not dropped as unparseable and
    the URN preserves the hyphens."""
    b = _builder(
        connections={BIGQUERY_CONN: HexConnection(name="BQ", platform="bigquery")},
    )
    urns = b.build_from_queried_tables(
        [
            {
                "dataConnectionId": BIGQUERY_CONN,
                "tableName": "my-gcp-project.analytics.orders",
            },
            {
                "dataConnectionId": BIGQUERY_CONN,
                "tableName": "my-corp-prod.warehouse.events_20240101",
            },
        ]
    )
    assert urns == [
        make_dataset_urn_with_platform_instance(
            platform="bigquery",
            name="my-gcp-project.analytics.orders",
            platform_instance=None,
            env="PROD",
        ),
        make_dataset_urn_with_platform_instance(
            platform="bigquery",
            name="my-corp-prod.warehouse.events_yyyymmdd",
            platform_instance=None,
            env="PROD",
        ),
    ]


def test_build_from_queried_tables_mssql_lowercases_by_default():
    """MSSQL is case-insensitive — the resolver lowercases the qualified name,
    matching a warehouse ingested with convert_urns_to_lowercase=true."""
    b = _builder(
        connections={
            "conn-mssql": HexConnection(name="M", platform="mssql"),
        },
    )
    urns = b.build_from_queried_tables(
        [{"dataConnectionId": "conn-mssql", "tableName": "MY_DB.dbo.MY_TABLE"}]
    )
    expected = make_dataset_urn_with_platform_instance(
        platform="mssql",
        name="my_db.dbo.my_table",
        platform_instance=None,
        env="PROD",
    )
    assert urns == [expected]


def test_build_from_queried_tables_dedup_collapses_case_variants():
    """The same table referenced with different casing collapses to a single
    URN on a case-insensitive platform (snowflake)."""
    b = _builder(
        connections={
            SNOWFLAKE_CONN: HexConnection(name="A", platform="snowflake"),
        },
    )
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "DB.SCHEMA.T"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.schema.t"},
        ]
    )
    expected = make_dataset_urn_with_platform_instance(
        platform="snowflake",
        name="db.schema.t",
        platform_instance=None,
        env="PROD",
    )
    assert urns == [expected]


def test_validated_cll_instanced_snowflake_matches_between_tiers():
    """Both tiers route through the same SchemaResolver, so an instanced
    Snowflake connection yields identical URNs from queriedTables and from
    SQL-cell parsing — column lineage matches without a hand-rolled key."""
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={
            SNOWFLAKE_CONN: HexConnection(
                name="A",
                platform="snowflake",
                platform_instance="Prod_SF",
            ),
        },
    )
    queried = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "DB.SCHEMA.ORDERS"}]
    )
    sql = "SELECT order_id FROM DB.SCHEMA.ORDERS"
    fields = b.build_validated_column_lineage([_cell(sql)], queried)
    assert len(fields) == 1
    assert SchemaFieldUrn.from_string(fields[0]).parent == queried[0]
    assert report.enterprise_column_fields_skipped_mismatch == 0


def test_validated_cll_snowflake_emits_on_case_match():
    """On snowflake both tiers route through the same SchemaResolver, so a
    parsed parent and a queriedTables URN for the same table are identical
    strings by construction. The plain set-membership test therefore matches,
    and the emitted SchemaField URN's parent is byte-equal to the queried URN
    — no rebuild step needed."""
    report = LineageBuilderReport()
    b = _builder(report=report)
    # queried URNs reflect what build_from_queried_tables would emit for
    # snowflake: the db.schema.table portion is lowercased.
    queried = [
        make_dataset_urn_with_platform_instance(
            platform="snowflake",
            name="db.schema.orders",
            platform_instance=None,
            env="PROD",
        )
    ]
    sql = "SELECT order_id, customer_id FROM DB.SCHEMA.ORDERS"
    fields = b.build_validated_column_lineage([_cell(sql)], queried)
    expected_parent = queried[0]
    expected = {
        make_schema_field_urn(expected_parent, "order_id"),
        make_schema_field_urn(expected_parent, "customer_id"),
    }
    assert set(fields) == expected
    # Each emitted field's parent equals the lowercased queried URN because
    # SchemaResolver produced the same URN string for the SQL-cell parent.
    for furn in fields:
        assert SchemaFieldUrn.from_string(furn).parent == expected_parent
    assert report.enterprise_column_fields_emitted == len(expected)
    assert report.enterprise_column_fields_skipped_mismatch == 0
    assert report.enterprise_cells_with_mismatch == 0


def test_validated_cll_mismatch_still_reported():
    """Case normalization helps, but a genuine table-not-in-queriedTables
    mismatch is still reported."""
    report = LineageBuilderReport()
    b = _builder(report=report, project_id="proj-mismatch")
    queried = [
        make_dataset_urn_with_platform_instance(
            platform="snowflake",
            name="other.db.schema.t",
            platform_instance=None,
            env="PROD",
        )
    ]
    sql = "SELECT id FROM DB.SCHEMA.ORDERS"
    fields = b.build_validated_column_lineage([_cell(sql)], queried)
    assert fields == []
    assert report.enterprise_column_fields_skipped_mismatch > 0
    assert report.enterprise_cells_with_mismatch == 1
    # Real cross-tier mismatch with empty result → warning fires.
    dropped = [w for w in report.warnings if w.title == "Column lineage dropped"]
    assert len(dropped) == 1
    assert "proj-mismatch" in dropped[0].context


def test_validated_cll_bigquery_matches_by_exact_urn_not_lowercase():
    """Case-sensitive connections (bigquery) match by exact URN, not the
    lowercase key — ``Proj.DataSet.Tbl`` and ``proj.dataset.tbl`` are
    different tables on BigQuery and must not collapse."""
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={BIGQUERY_CONN: HexConnection(name="BQ", platform="bigquery")},
    )
    queried = [
        make_dataset_urn_with_platform_instance(
            platform="bigquery",
            name="Proj.DataSet.Tbl",
            platform_instance=None,
            env="PROD",
        )
    ]
    # Same casing → matches.
    sql_match = "SELECT id FROM Proj.DataSet.Tbl"
    fields_match = b.build_validated_column_lineage(
        [_cell(sql_match, conn_id=BIGQUERY_CONN)], queried
    )
    assert len(fields_match) == 1
    assert SchemaFieldUrn.from_string(fields_match[0]).parent == queried[0]
    assert report.enterprise_column_fields_skipped_mismatch == 0

    # Different casing only → distinct table on BigQuery → mismatch, not stitched.
    report2 = LineageBuilderReport()
    b2 = _builder(
        report=report2,
        connections={BIGQUERY_CONN: HexConnection(name="BQ", platform="bigquery")},
    )
    sql_nomatch = "SELECT id FROM proj.dataset.tbl"
    fields_nomatch = b2.build_validated_column_lineage(
        [_cell(sql_nomatch, conn_id=BIGQUERY_CONN)], queried
    )
    assert fields_nomatch == []
    assert report2.enterprise_column_fields_skipped_mismatch > 0
    assert report2.enterprise_cells_with_mismatch == 1
    assert any(w.title == "Column lineage dropped" for w in report2.warnings)


# ------------------------------------------------------------------
# Resolver-hit tests: exercise the branch where the URN is already in
# DataHub. Seeded via ``add_raw_schema_info`` so we don't need a real
# graph client (same precedent as the platform_instance test above).
# ------------------------------------------------------------------


def test_build_from_queried_tables_snowflake_uppercase_urn_overrides_lowercase_default():
    """Snowflake defaults to ``convert_urns_to_lowercase=true`` but is not
    obligated to — a warehouse ingested with the flag off has uppercase URNs.
    When such a URN is already in DataHub, tier-1 must return the exact
    uppercase URN, not the lowercase platform default."""
    b = _builder()
    uppercase_urn = make_dataset_urn_with_platform_instance(
        platform="snowflake",
        name="DB.SCHEMA.ORDERS",
        platform_instance=None,
        env="PROD",
    )
    # Seed the resolver's cache to simulate the URN already existing in DataHub.
    r = b._get_resolver("snowflake", None)
    r.add_raw_schema_info(uppercase_urn, {"ORDER_ID": "NUMBER"})

    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "DB.SCHEMA.ORDERS"}]
    )
    assert urns == [uppercase_urn]


def test_build_from_queried_tables_mssql_case_preserved_urn_matched_by_resolver():
    """``normalize_identifiers`` folds the tableName before the resolver probes
    DataHub; the resolver still finds the case-preserved URN DataHub holds on
    case-insensitive platforms. Nothing is seeded: the lazy graph-backed resolver
    has to find that casing itself."""
    landed_urn = make_dataset_urn_with_platform_instance(
        platform="mssql",
        name="MyDb.dbo.Orders",
        platform_instance=None,
        env="PROD",
    )
    graph = MagicMock()
    graph.get_entities.side_effect = lambda entity_name, urns, **_: {
        urn: {
            SchemaMetadataClass.ASPECT_NAME: (
                SchemaMetadataClass(
                    schemaName="Orders",
                    platform="urn:li:dataPlatform:mssql",
                    version=0,
                    hash="",
                    platformSchema=OtherSchemaClass(rawSchema=""),
                    fields=[
                        SchemaFieldClass(
                            fieldPath="OrderId",
                            nativeDataType="int",
                            type=SchemaFieldDataTypeClass(type=NumberTypeClass()),
                        )
                    ],
                ),
                None,
            )
        }
        for urn in urns
        if urn == landed_urn
    }
    graph.get_aspect.return_value = DataHubUpgradeResultClass(
        timestampMs=0, state=DataHubUpgradeStateClass.SUCCEEDED
    )
    graph.get_dataset_urns_ignoring_case.side_effect = lambda key: (
        [landed_urn] if lowercased_urn(landed_urn) == key else []
    )
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={
            "conn-mssql": HexConnection(
                name="M",
                platform="mssql",
                default_database="MyDb",
                default_schema="dbo",
            ),
        },
        graph=graph,
    )

    urns = b.build_from_queried_tables(
        [{"dataConnectionId": "conn-mssql", "tableName": "Orders"}]
    )

    assert urns == [landed_urn]
    assert report.queried_tables_unresolved_in_datahub == 0


def test_build_from_queried_tables_unresolved_counter_stays_zero_without_graph():
    """Without datahub-api the resolver cannot probe DataHub, so every
    schema_info is None. The unresolved counter must stay at 0 — otherwise a
    supported coarse-lineage run looks like a widespread dangling-edge miss."""
    report = LineageBuilderReport()
    b = _builder(report=report)
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.a"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.b"},
        ]
    )
    assert len(urns) == 2
    assert report.queried_tables_unresolved_in_datahub == 0
    assert len(report.queried_tables_unresolved_sample) == 0


def test_build_from_queried_tables_unresolved_counter_and_sample_tracked():
    """With a graph attached, every resolver miss increments the counter and
    appends the (synthesized) URN to the sample so a dangling upstream edge
    is diagnosable."""
    report = LineageBuilderReport()
    b = _builder(report=report, graph=_empty_graph())
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.a"},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.b"},
        ]
    )
    assert len(urns) == 2
    assert report.queried_tables_unresolved_in_datahub == 2
    assert set(report.queried_tables_unresolved_sample) == set(urns)


def test_build_from_queried_tables_unresolved_counter_not_bumped_on_hit():
    """When the URN is present in DataHub, the unresolved counter must not
    fire — otherwise operators can't distinguish real misses."""
    report = LineageBuilderReport()
    b = _builder(report=report, graph=_empty_graph())
    hit_urn = make_dataset_urn_with_platform_instance(
        platform="snowflake", name="db.s.orders", platform_instance=None, env="PROD"
    )
    b._get_resolver("snowflake", None).add_raw_schema_info(hit_urn, {"id": "NUMBER"})

    urns = b.build_from_queried_tables(
        [{"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.orders"}]
    )
    assert urns == [hit_urn]
    assert report.queried_tables_unresolved_in_datahub == 0
    assert len(report.queried_tables_unresolved_sample) == 0


# ------------------------------------------------------------------
# Input validation: fetch_queried_tables returns unvalidated JSON, so
# malformed rows must be dropped rather than crashing the pipeline.
# ------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_row",
    [
        None,
        "oops",  # str where dict expected
        ["a", "b"],
        42,
    ],
    ids=["none", "str", "list", "int"],
)
def test_build_from_queried_tables_non_dict_row_dropped(bad_row):
    """Hex's API is external JSON — a non-dict row must not raise."""
    b = _builder()
    urns = b.build_from_queried_tables(
        [
            bad_row,  # type: ignore[list-item]
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.orders"},
        ]
    )
    # The good row still produces an upstream — bad row didn't sink the batch.
    assert len(urns) == 1
    assert "db.s.orders" in urns[0]


@pytest.mark.parametrize(
    "bad_table_name",
    [None, 123, ["a", "b"], {"x": 1}, ""],
    ids=["none", "int", "list", "dict", "empty"],
)
def test_build_from_queried_tables_bad_table_name_dropped(bad_table_name):
    """A non-string tableName is dropped silently — malformed API JSON."""
    b = _builder()
    urns = b.build_from_queried_tables(
        [
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": bad_table_name},
            {"dataConnectionId": SNOWFLAKE_CONN, "tableName": "db.s.good"},
        ]
    )
    assert len(urns) == 1
    assert "db.s.good" in urns[0]


def test_build_from_queried_tables_all_rows_skipped_does_not_bump_project_counter():
    """A fully-skipped response must not bump ``projects_lineage_via_queried_tables``
    — otherwise hex.py suppresses the SQL-cell fallback that would work."""
    report = LineageBuilderReport()
    b = _builder(
        report=report,
        connections={"conn-db2": HexConnection(name="D", platform="db2")},
    )
    urns = b.build_from_queried_tables(
        [
            None,  # type: ignore[list-item]
            {"dataConnectionId": "conn-db2", "tableName": "orders"},
        ]
    )
    assert urns == []
    assert report.projects_lineage_via_queried_tables == 0
