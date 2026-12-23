from typing import Any, Dict, List
from unittest.mock import MagicMock, patch

from sqlalchemy.exc import OperationalError

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql.mysql import MySQLConfig, MySQLSource
from tests.unit.conftest import log_contexts, log_titles


def _source(**overrides: object) -> MySQLSource:
    config = MySQLConfig(host_port="localhost:3306", **overrides)
    return MySQLSource(config, PipelineContext(run_id="mysql-conn-test"))


@patch("datahub.ingestion.source.sql.mysql.inspect")
@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_get_inspectors_disposes_every_engine(
    mock_create_engine: MagicMock, mock_inspect: MagicMock
) -> None:
    # Undisposed per-database engines leak one pooled connection each, exhausting
    # servers with a low max_user_connections limit. Every engine must be disposed.
    engines: list = []

    def _make_engine(*_args: object, **_kwargs: object) -> MagicMock:
        engine = MagicMock()
        engines.append(engine)
        return engine

    mock_create_engine.side_effect = _make_engine

    inspector = MagicMock()
    inspector.get_schema_names.return_value = ["db_one", "db_two"]
    mock_inspect.return_value = inspector

    source = _source()  # database unset -> enumerate all visible databases

    inspectors = list(source.get_inspectors())

    assert len(inspectors) == 2
    assert len(engines) == 3  # one discovery engine + one per database
    for engine in engines:
        engine.dispose.assert_called_once()


@patch("datahub.ingestion.source.sql.mysql.inspect")
@patch("datahub.ingestion.source.sql.mysql.create_engine")
def test_get_inspectors_skips_unreachable_database_and_reports_it(
    mock_create_engine: MagicMock, mock_inspect: MagicMock
) -> None:
    listed = ["my_db_a", "my_db_denied", "my_db_b"]
    engines: List[MagicMock] = []
    inspector_by_conn: Dict[int, MagicMock] = {}

    def _make_engine(url: str, **_kwargs: Any) -> MagicMock:
        database = url.rsplit("/", 1)[-1]
        engine = MagicMock()
        engines.append(engine)
        if database == "my_db_denied":
            engine.connect.side_effect = OperationalError(
                "connect", {}, Exception("access denied")
            )
            return engine
        # A real Connection returns itself from __enter__; a MagicMock does not.
        conn = engine.connect.return_value
        conn.__enter__.return_value = conn
        inspector = MagicMock(database=database)
        inspector.get_schema_names.return_value = listed
        inspector_by_conn[id(conn)] = inspector
        return engine

    mock_create_engine.side_effect = _make_engine
    mock_inspect.side_effect = lambda conn: inspector_by_conn[id(conn)]

    source = _source()

    # The database listed after the unreachable one is still ingested.
    assert [i.database for i in source.get_inspectors()] == ["my_db_a", "my_db_b"]

    # A failure, not a warning: only failures stop stale-entity removal from
    # soft-deleting the skipped database's previously ingested entities.
    failures = list(source.get_report().failures)
    assert log_titles(failures) == {"Failed to connect to database"}
    assert log_contexts(failures) == {"my_db_denied"}

    assert len(engines) == 4  # one discovery engine + one per database
    for engine in engines:
        engine.dispose.assert_called_once()
