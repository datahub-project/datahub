"""The Fivetran Platform Connector log in an in-memory DuckDB, so the
connector's own SQL (written for Snowflake) runs for real instead of being
matched against canned rows. sqlglot transpiles it to DuckDB here; the reader
itself sends it to Snowflake as is and transpiles it only for BigQuery and
Databricks.

Columns follow https://fivetran.com/docs/logs/fivetran-platform/table-reference.
"""

import json
import pathlib
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import duckdb
import sqlglot

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.fivetran.config import (
    FivetranLogConfig,
    FivetranSourceReport,
)
from datahub.ingestion.source.fivetran.fivetran_log_db_reader import (
    FivetranLogDbReader,
)
from tests.test_helpers.sa2_engine_mock import wire_sa2_engine_mock

LOG_SCHEMA = "FIVETRAN_LOG"
DESTINATION_ID = "my_destination_id"
SOURCE_SCHEMA = "my_schema"
DESTINATION_SCHEMA = "my_dest_schema"
CREATED = "TIMESTAMP '2024-01-01 00:00:00'"

_DDL = [
    f'CREATE SCHEMA "{LOG_SCHEMA}"',
    f"""CREATE TABLE "{LOG_SCHEMA}"."connection" (
        connection_id VARCHAR, connecting_user_id VARCHAR, connector_type_id VARCHAR,
        group_id VARCHAR, destination_id VARCHAR, connection_name VARCHAR,
        signed_up TIMESTAMP, paused BOOLEAN, sync_frequency INTEGER,
        schedule VARCHAR, deployment_type VARCHAR, "config" VARCHAR,
        _fivetran_synced TIMESTAMP, _fivetran_deleted BOOLEAN)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."user" (
        id VARCHAR, given_name VARCHAR, family_name VARCHAR, email VARCHAR,
        email_disabled BOOLEAN, verified BOOLEAN, created_at TIMESTAMP, phone VARCHAR,
        _fivetran_synced TIMESTAMP, _fivetran_deleted BOOLEAN)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."source_schema" (
        id INTEGER, connection_id VARCHAR, name VARCHAR, created_at TIMESTAMP,
        deleted_from_source_at TIMESTAMP)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."source_table" (
        id BIGINT, connection_id VARCHAR, schema_id INTEGER, name VARCHAR,
        created_at TIMESTAMP, deleted_from_source_at TIMESTAMP, label VARCHAR)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."source_column" (
        id BIGINT, connection_id VARCHAR, table_id BIGINT, name VARCHAR, "type" VARCHAR,
        is_primary_key BOOLEAN, created_at TIMESTAMP, updated_at TIMESTAMP,
        deleted_from_source_at TIMESTAMP)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."destination_schema" (
        id INTEGER, destination_id VARCHAR, connection_id VARCHAR, name VARCHAR,
        created_at TIMESTAMP)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."destination_table" (
        id BIGINT, destination_id VARCHAR, schema_id INTEGER, connection_id VARCHAR,
        name VARCHAR, created_at TIMESTAMP)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."destination_column" (
        id BIGINT, destination_id VARCHAR, table_id BIGINT, connection_id VARCHAR,
        name VARCHAR, "type" VARCHAR, created_at TIMESTAMP, updated_at TIMESTAMP)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."table_lineage" (
        source_table_id BIGINT, destination_table_id BIGINT, created_at TIMESTAMP)""",
    f"""CREATE TABLE "{LOG_SCHEMA}"."column_lineage" (
        source_column_id BIGINT, destination_column_id BIGINT, created_at TIMESTAMP)""",
]


@dataclass(frozen=True)
class LogConnector:
    """One connector in the log: `num_tables` tables of `columns_per_table`
    columns each, every one with table and column lineage rows."""

    connection_id: str
    connection_name: str
    # Keeps table and column ids unique across connectors in one log.
    index: int
    num_tables: int
    columns_per_table: int

    def table_name(self, table: int) -> str:
        return f"table_{table:03d}"

    def source_table_id(self, table: int) -> int:
        return self.index * 10_000 + table

    def destination_table_id(self, table: int) -> int:
        return 1_000_000 + self.index * 10_000 + table

    def column_ids(self, table: int, column: int) -> Tuple[int, int]:
        base = self.index * 10_000_000 + table * 1000 + column
        return 100_000_000 + base, 500_000_000 + base


def lineage_created_at(table: int, column: int) -> str:
    """Distinct, increasing per (table, column): tables added later to a
    connector have newer lineage rows."""
    return f"{CREATED} + INTERVAL {table * 1000 + column} SECOND"


def create_log(
    connectors: List[LogConnector],
    tied_created_at: bool = False,
    reverse_insert_order: bool = False,
) -> duckdb.DuckDBPyConnection:
    """A log warehouse holding `connectors`. `tied_created_at` gives every
    lineage row the same timestamp; `reverse_insert_order` stores the rows
    the other way round, to show the result does not depend on it."""
    con = duckdb.connect()
    for statement in _DDL:
        con.execute(statement)
    con.execute(
        f"""INSERT INTO "{LOG_SCHEMA}"."user" VALUES
            ('user_a', 'A', 'User', 'a.user@example.com', FALSE, TRUE,
             {CREATED}, NULL, {CREATED}, FALSE)"""
    )
    for connector in connectors:
        _insert_connector(con, connector, tied_created_at, reverse_insert_order)
    return con


def _insert_connector(
    con: duckdb.DuckDBPyConnection,
    connector: LogConnector,
    tied_created_at: bool,
    reverse_insert_order: bool,
) -> None:
    cid = connector.connection_id
    source_schema_id = connector.index * 10 + 1
    destination_schema_id = connector.index * 10 + 2
    con.execute(
        f"""INSERT INTO "{LOG_SCHEMA}"."connection" VALUES
            ('{cid}', 'user_a', 'postgres', '{DESTINATION_ID}', '{DESTINATION_ID}',
             '{connector.connection_name}', {CREATED}, FALSE, 1440,
             NULL, NULL, NULL, {CREATED}, FALSE)"""
    )
    con.execute(
        f"""INSERT INTO "{LOG_SCHEMA}"."source_schema" VALUES
            ({source_schema_id}, '{cid}', '{SOURCE_SCHEMA}', {CREATED}, NULL)"""
    )
    con.execute(
        f"""INSERT INTO "{LOG_SCHEMA}"."destination_schema" VALUES
            ({destination_schema_id}, '{DESTINATION_ID}', '{cid}',
             '{DESTINATION_SCHEMA}', {CREATED})"""
    )

    rows: Dict[str, List[str]] = {
        "source_table": [],
        "destination_table": [],
        "table_lineage": [],
        "source_column": [],
        "destination_column": [],
        "column_lineage": [],
    }
    for t in range(1, connector.num_tables + 1):
        name = connector.table_name(t)
        src_tid, dst_tid = (
            connector.source_table_id(t),
            connector.destination_table_id(t),
        )
        rows["source_table"].append(
            f"({src_tid}, '{cid}', {source_schema_id}, '{name}', {CREATED}, NULL, NULL)"
        )
        rows["destination_table"].append(
            f"({dst_tid}, '{DESTINATION_ID}', {destination_schema_id}, '{cid}', "
            f"'{name}', {CREATED})"
        )
        table_created = CREATED if tied_created_at else lineage_created_at(t, 0)
        rows["table_lineage"].append(f"({src_tid}, {dst_tid}, {table_created})")
        for c in range(1, connector.columns_per_table + 1):
            src_cid, dst_cid = connector.column_ids(t, c)
            created = CREATED if tied_created_at else lineage_created_at(t, c)
            rows["source_column"].append(
                f"({src_cid}, '{cid}', {src_tid}, 'col_{c:03d}', 'TEXT', FALSE, "
                f"{created}, {created}, NULL)"
            )
            rows["destination_column"].append(
                f"({dst_cid}, '{DESTINATION_ID}', {dst_tid}, '{cid}', 'col_{c:03d}', "
                f"'TEXT', {created}, {created})"
            )
            rows["column_lineage"].append(f"({src_cid}, {dst_cid}, {created})")

    for table, values in rows.items():
        if reverse_insert_order:
            values = list(reversed(values))
        # One row per statement when reversing, so DuckDB's storage order
        # follows the insert order rather than one batch's internal order.
        batches = [[v] for v in values] if reverse_insert_order else [values]
        for batch in batches:
            if batch:
                con.execute(
                    f'INSERT INTO "{LOG_SCHEMA}"."{table}" VALUES ' + ", ".join(batch)
                )


def run_sql(
    con: duckdb.DuckDBPyConnection, query: str, via_dialect: Optional[str] = None
) -> List[Dict[str, Any]]:
    """Run one of the connector's Snowflake queries on DuckDB. With
    `via_dialect`, go through the SQL the reader would send to that
    warehouse first, so the dialect's transpilation is exercised too."""
    if via_dialect is not None:
        query = sqlglot.parse_one(query, dialect="snowflake").sql(dialect=via_dialect)
        read_dialect = via_dialect
    else:
        read_dialect = "snowflake"
    transpiled = sqlglot.parse_one(query, dialect=read_dialect).sql(dialect="duckdb")
    cursor = con.execute(transpiled)
    columns = [desc[0] for desc in cursor.description or []]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _query_handler(
    con: duckdb.DuckDBPyConnection,
) -> Callable[[str], List[Dict[str, Any]]]:
    def handler(query: str) -> List[Dict[str, Any]]:
        if query.startswith("use database"):
            return []
        if "ranked_syncs" in query:
            # Sync history is out of scope for these tests.
            return []
        return run_sql(con, query)

    return handler


SNOWFLAKE_DESTINATION_CONFIG: Dict[str, Any] = {
    "account_id": "testid",
    "warehouse": "test_wh",
    "username": "test",
    "password": "test@123",
    "database": "test_database",
    "role": "testrole",
    "log_schema": LOG_SCHEMA,
}


@contextmanager
def log_engine_on(con: duckdb.DuckDBPyConnection) -> Iterator[None]:
    """Every `FivetranLogDbReader` built inside this block queries `con`."""
    engine_mock = MagicMock()
    wire_sa2_engine_mock(engine_mock, _query_handler(con))
    with (
        patch(
            "datahub.ingestion.source.fivetran.fivetran_log_db_reader.create_engine",
            return_value=engine_mock,
        ),
        # SA 2.0 registers a connect-listener on the engine, which rejects a MagicMock.
        patch(
            "datahub.ingestion.source.fivetran.fivetran_log_db_reader.event.listens_for"
        ),
    ):
        yield


@contextmanager
def log_db_reader(
    con: duckdb.DuckDBPyConnection,
    report: FivetranSourceReport,
    report_lock: threading.Lock,
    max_table_lineage_per_connector: int,
    max_column_lineage_per_connector: int,
) -> Iterator[FivetranLogDbReader]:
    """A `FivetranLogDbReader` (Snowflake destination) reading `con`."""
    with log_engine_on(con):
        yield FivetranLogDbReader(
            FivetranLogConfig(
                destination_platform="snowflake",
                snowflake_destination_config=SNOWFLAKE_DESTINATION_CONFIG,
            ),
            report,
            max_table_lineage_per_connector=max_table_lineage_per_connector,
            max_column_lineage_per_connector=max_column_lineage_per_connector,
            report_lock=report_lock,
        )


def run_pipeline(
    con: duckdb.DuckDBPyConnection,
    output_path: pathlib.Path,
    connectors: List[LogConnector],
    extra_config: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], FivetranSourceReport]:
    """Ingest the log in `log_database` mode (Snowflake destination) to a
    file sink; returns the emitted records and the source report."""
    recipe = {
        "run_id": "fivetran-log-duckdb",
        "pipeline_name": "fivetran-log-duckdb",
        "source": {
            "type": "fivetran",
            "config": {
                "fivetran_log_config": {
                    "destination_platform": "snowflake",
                    "snowflake_destination_config": SNOWFLAKE_DESTINATION_CONFIG,
                },
                "sources_to_platform_instance": {
                    c.connection_id: {
                        "platform": "postgres",
                        "database": "my_db",
                        "env": "PROD",
                    }
                    for c in connectors
                },
                "destination_to_platform_instance": {
                    DESTINATION_ID: {
                        "platform": "snowflake",
                        "database": "my_dw",
                        "env": "PROD",
                    }
                },
                **(extra_config or {}),
            },
        },
        "sink": {"type": "file", "config": {"filename": str(output_path)}},
    }
    with log_engine_on(con):
        pipeline = Pipeline.create(recipe)
        pipeline.run()
        pipeline.raise_from_status()
    report = pipeline.source.get_report()
    assert isinstance(report, FivetranSourceReport)
    return json.loads(output_path.read_text()), report
