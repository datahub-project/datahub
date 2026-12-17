from datetime import datetime, timezone

import pytest

import datahub.ingestion.source.usage.clickhouse_usage as clickhouse_usage
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.source.usage.clickhouse_usage import (
    ClickHouseUsageConfig,
    ClickHouseUsageSource,
)
from datahub.metadata.schema_classes import DatasetUsageStatisticsClass


class _FakeRow:
    def __init__(self, mapping: dict):
        self._mapping = mapping


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def __iter__(self):
        return iter(self._rows)

    def fetchall(self):
        return list(self._rows)


class _FakeConnection:
    def __init__(self, rows):
        self._rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def execute(self, *args, **kwargs):
        return _FakeResult(self._rows)


class _FakeEngine:
    def __init__(self, rows):
        self._rows = rows

    def connect(self):
        return _FakeConnection(self._rows)


def _make_config(end_time="2020-04-15T00:00:00Z"):
    return ClickHouseUsageConfig.model_validate(
        {
            "host_port": "localhost:8123",
            "email_domain": "example.com",
            "start_time": "2020-04-14T00:00:00Z",
            "end_time": end_time,
        }
    )


def _make_source(rows, monkeypatch, config=None):
    source = ClickHouseUsageSource(
        config=config or _make_config(),
        ctx=PipelineContext(run_id="test"),
    )
    monkeypatch.setattr(source, "_make_sql_engine", lambda: _FakeEngine(rows))
    return source


def test_observed_queries_mapping(monkeypatch):
    rows = [
        _FakeRow(
            {
                "query_id": "q1",
                "query": "SELECT col_a FROM my_db.events",
                "username": "  alice  ",
                "starttime": datetime(2020, 4, 14, 6, 0, 0),
                "endtime": datetime(2020, 4, 14, 6, 0, 1),
                "normalized_query_hash": 12345,
            }
        ),
        _FakeRow(
            {
                "query_id": "q2",
                "query": "",  # empty query is skipped
                "username": "bob",
                "starttime": datetime(2020, 4, 14, 6, 5, 0),
                "endtime": datetime(2020, 4, 14, 6, 5, 1),
                "normalized_query_hash": 0,
            }
        ),
        _FakeRow(
            {
                "query_id": "q3",
                "query": "SELECT col_b FROM my_db.events",
                "username": "carol@corp.example",  # already an email
                "starttime": datetime(2020, 4, 14, 6, 10, 0),
                "endtime": datetime(2020, 4, 14, 6, 10, 1),
                "normalized_query_hash": 67890,
            }
        ),
    ]
    source = _make_source(rows, monkeypatch)

    observed = list(source._get_observed_queries())

    assert [o.query for o in observed] == [
        "SELECT col_a FROM my_db.events",
        "SELECT col_b FROM my_db.events",
    ]
    # Username is stripped and the email_domain is appended when absent.
    assert str(observed[0].user) == "urn:li:corpuser:alice@example.com"
    # An address that already contains '@' is used verbatim.
    assert str(observed[1].user) == "urn:li:corpuser:carol@corp.example"
    # Naive system.query_log timestamps are tagged as UTC (not reinterpreted as
    # host-local time), so this holds regardless of the test machine's timezone.
    assert observed[0].timestamp == datetime(2020, 4, 14, 6, 0, 0, tzinfo=timezone.utc)
    # ClickHouse is 2-level; default_db must not be passed to the parser.
    assert observed[0].default_db is None
    assert observed[0].query_hash == "12345"


def test_usage_statistics_generated_via_aggregator(monkeypatch):
    rows = [
        _FakeRow(
            {
                "query_id": f"q{i}",
                "query": "SELECT col_a FROM my_db.events",
                "username": "alice",
                "starttime": datetime(2020, 4, 14, 6, 0, 0),
                "endtime": datetime(2020, 4, 14, 6, 0, 1),
                "normalized_query_hash": 12345,
            }
        )
        for i in range(3)
    ]
    source = _make_source(rows, monkeypatch)

    usage_aspects = [
        wu.metadata.aspect
        for wu in source.get_workunits_internal()
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetUsageStatisticsClass)
    ]

    assert usage_aspects, "expected DatasetUsageStatistics to be produced"
    total_query_count = sum(a.totalSqlQueries or 0 for a in usage_aspects)
    assert total_query_count == 3
    source.close()


def _query_log_row(query_id, query, username, starttime, query_hash):
    return _FakeRow(
        {
            "query_id": query_id,
            "query": query,
            "username": username,
            "starttime": starttime,
            "endtime": starttime,
            "normalized_query_hash": query_hash,
        }
    )


@pytest.fixture
def repeated_statement_rows():
    # Four executions of one statement (two users, two days) and one other statement.
    return [
        _query_log_row(
            "q1",
            "SELECT col_a FROM my_db.events WHERE id = 1",
            "alice",
            datetime(2020, 4, 14, 6, 0, 0),
            111,
        ),
        _query_log_row(
            "q2",
            "SELECT col_a FROM my_db.events WHERE id = 2",
            "alice",
            datetime(2020, 4, 14, 7, 0, 0),
            111,
        ),
        _query_log_row(
            "q3",
            "SELECT col_a FROM my_db.events WHERE id = 3",
            "bob",
            datetime(2020, 4, 14, 8, 0, 0),
            111,
        ),
        _query_log_row(
            "q4",
            "SELECT col_a FROM my_db.events WHERE id = 4",
            "alice",
            datetime(2020, 4, 15, 6, 0, 0),
            111,
        ),
        _query_log_row(
            "q5",
            "SELECT col_b FROM my_db.other WHERE id = 5",
            "alice",
            datetime(2020, 4, 14, 9, 0, 0),
            222,
        ),
    ]


def test_repeated_statement_is_observed_once_per_user_and_bucket(
    monkeypatch, repeated_statement_rows
):
    source = _make_source(
        repeated_statement_rows,
        monkeypatch,
        config=_make_config(end_time="2020-04-16T00:00:00Z"),
    )

    observed = list(source._get_observed_queries())

    repeated = [o for o in observed if o.query_hash == "111"]
    assert [(str(o.user), o.timestamp, o.usage_multiplier) for o in repeated] == [
        (
            "urn:li:corpuser:alice@example.com",
            datetime(2020, 4, 14, 7, 0, 0, tzinfo=timezone.utc),
            2,
        ),
        (
            "urn:li:corpuser:bob@example.com",
            datetime(2020, 4, 14, 8, 0, 0, tzinfo=timezone.utc),
            1,
        ),
        (
            "urn:li:corpuser:alice@example.com",
            datetime(2020, 4, 15, 6, 0, 0, tzinfo=timezone.utc),
            1,
        ),
    ]
    # One text for every split, so the parser cache answers all but the first.
    assert {o.query for o in repeated} == {
        "SELECT col_a FROM my_db.events WHERE id = 1"
    }
    other = [o for o in observed if o.query_hash == "222"]
    assert [(o.query, o.usage_multiplier) for o in other] == [
        ("SELECT col_b FROM my_db.other WHERE id = 5", 1)
    ]
    source.close()


def test_repeated_statement_keeps_usage_counts(monkeypatch, repeated_statement_rows):
    source = _make_source(
        repeated_statement_rows,
        monkeypatch,
        config=_make_config(end_time="2020-04-16T00:00:00Z"),
    )

    usage_by_day = {
        datetime.fromtimestamp(
            wu.metadata.aspect.timestampMillis / 1000, tz=timezone.utc
        ).date(): wu.metadata.aspect
        for wu in source.get_workunits_internal()
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetUsageStatisticsClass)
        and "my_db.events" in wu.metadata.entityUrn
    }

    first_day = usage_by_day[datetime(2020, 4, 14).date()]
    assert first_day.totalSqlQueries == 3
    assert {u.user: u.count for u in first_day.userCounts or []} == {
        "urn:li:corpuser:alice@example.com": 2,
        "urn:li:corpuser:bob@example.com": 1,
    }
    assert first_day.topSqlQueries == ["SELECT col_a FROM my_db.events WHERE id = 1"]
    assert usage_by_day[datetime(2020, 4, 15).date()].totalSqlQueries == 1
    source.close()


def test_statements_sharing_a_hash_keep_their_own_tables(monkeypatch):
    # normalizeQuery replaces string literals and identifiers with a long run of
    # digits, so each pair below shares a normalized_query_hash.
    rows = [
        _query_log_row(
            "q1",
            "SELECT col_a FROM my_db.events_20200413",
            "alice",
            datetime(2020, 4, 14, 6, 0, 0),
            111,
        ),
        _query_log_row(
            "q2",
            "SELECT col_a FROM my_db.events_20200414",
            "alice",
            datetime(2020, 4, 14, 7, 0, 0),
            111,
        ),
        _query_log_row(
            "q3",
            "SELECT dictGet('my_db.dict_a', 'col_b', toUInt64(1))",
            "alice",
            datetime(2020, 4, 14, 8, 0, 0),
            222,
        ),
        _query_log_row(
            "q4",
            "SELECT dictGet('my_db.dict_b', 'col_b', toUInt64(2))",
            "alice",
            datetime(2020, 4, 14, 9, 0, 0),
            222,
        ),
        _query_log_row(
            "q5",
            "SELECT col_a FROM events_20200413",
            "alice",
            datetime(2020, 4, 14, 10, 0, 0),
            333,
        ),
        _query_log_row(
            "q6",
            "SELECT col_a FROM events_20200414",
            "alice",
            datetime(2020, 4, 14, 11, 0, 0),
            333,
        ),
    ]
    source = _make_source(rows, monkeypatch)

    queries_by_dataset = {
        wu.metadata.entityUrn: wu.metadata.aspect.totalSqlQueries
        for wu in source.get_workunits_internal()
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetUsageStatisticsClass)
    }

    assert queries_by_dataset == {
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,my_db.events_20200413,PROD)": 1,
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,my_db.events_20200414,PROD)": 1,
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,my_db.dict_a,PROD)": 1,
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,my_db.dict_b,PROD)": 1,
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,events_20200413,PROD)": 1,
        "urn:li:dataset:(urn:li:dataPlatform:clickhouse,events_20200414,PROD)": 1,
    }
    source.close()


def test_observed_query_without_username_has_no_user(monkeypatch):
    rows = [
        _FakeRow(
            {
                "query_id": "q1",
                "query": "SELECT col_a FROM my_db.events",
                "username": None,
                "starttime": datetime(2020, 4, 14, 6, 0, 0),
                "endtime": datetime(2020, 4, 14, 6, 0, 1),
                "normalized_query_hash": 12345,
            }
        )
    ]
    source = _make_source(rows, monkeypatch)

    observed = list(source._get_observed_queries())

    assert len(observed) == 1
    # No username means no user URN is attributed to the query.
    assert observed[0].user is None
    source.close()


def test_is_allowed_table_default_allows_system():
    # By default the database_pattern allows everything, so is_allowed_table does not
    # filter the system database — system queries are excluded by the SQL NOT LIKE
    # clause when fetching, not here.
    config = _make_config()
    source = ClickHouseUsageSource(config=config, ctx=PipelineContext(run_id="test"))

    assert source._is_allowed_table("my_db.events")
    assert source._is_allowed_table("system.query_log")
    source.close()


def test_is_allowed_table_respects_patterns():
    config = ClickHouseUsageConfig.model_validate(
        {
            "host_port": "localhost:8123",
            "email_domain": "example.com",
            "database_pattern": {"deny": ["system"]},
        }
    )
    source = ClickHouseUsageSource(config=config, ctx=PipelineContext(run_id="test"))

    assert source._is_allowed_table("my_db.events")
    # An explicit database deny is what makes is_allowed_table reject system tables.
    assert not source._is_allowed_table("system.query_log")
    source.close()


def test_create_builds_source_from_config_dict():
    source = ClickHouseUsageSource.create(
        {
            "host_port": "localhost:8123",
            "email_domain": "example.com",
        },
        PipelineContext(run_id="test"),
    )

    assert isinstance(source, ClickHouseUsageSource)
    assert isinstance(source.get_report(), SourceReport)
    source.close()


def test_query_log_table_rejects_injection():
    # query_log_table is interpolated into the fetch SQL as an identifier, so a value
    # carrying SQL punctuation must be rejected rather than concatenated into the query.
    with pytest.raises(ValueError):
        ClickHouseUsageConfig.model_validate(
            {
                "host_port": "localhost:8123",
                "email_domain": "example.com",
                "query_log_table": "system.query_log; DROP TABLE users --",
            }
        )


def test_make_sql_engine_uses_config_url(monkeypatch):
    captured = {}

    def _fake_create_engine(url, **options):
        captured["url"] = url
        captured["options"] = options
        return "engine-sentinel"

    monkeypatch.setattr(clickhouse_usage, "create_engine", _fake_create_engine)

    source = ClickHouseUsageSource(
        config=_make_config(), ctx=PipelineContext(run_id="test")
    )

    assert source._make_sql_engine() == "engine-sentinel"
    # The engine is built from the config's SQLAlchemy URL.
    assert captured["url"] == source.config.get_sql_alchemy_url()
    source.close()
