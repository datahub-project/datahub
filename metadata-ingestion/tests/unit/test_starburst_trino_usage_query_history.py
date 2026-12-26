from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterator, List
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.usage.starburst_trino_usage import (
    TrinoUsageConfig,
    TrinoUsageSource,
)
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    DatasetUsageStatisticsClass,
    MetadataChangeProposalClass,
)
from datahub.metadata.urns import CorpUserUrn
from datahub.sql_parsing.sql_parsing_aggregator import ObservedQuery

BASE_CONFIG: Dict[str, Any] = {
    "host_port": "localhost:8080",
    "database": "my_catalog",
    "username": "user",
    "email_domain": "example.com",
    "audit_catalog": "my_audit",
    "audit_schema": "public",
    "start_time": "2024-01-01T00:00:00Z",
    "end_time": "2024-01-02T00:00:00Z",
}


SourceFactory = Callable[..., TrinoUsageSource]


@pytest.fixture
def make_source() -> Iterator[SourceFactory]:
    # Close every source so the aggregator's temp storage is released.
    sources: List[TrinoUsageSource] = []

    def _make(**overrides: Any) -> TrinoUsageSource:
        config = TrinoUsageConfig.model_validate({**BASE_CONFIG, **overrides})
        source = TrinoUsageSource(PipelineContext(run_id="test"), config)
        sources.append(source)
        return source

    yield _make
    for source in sources:
        source.close()


def _row(**overrides: Any) -> Dict[str, Any]:
    return {
        "query_id": "20240101_000000_00001_abcde",
        "query": "select * from my_catalog.my_schema.events",
        "usr": "alice",
        "catalog": "my_catalog",
        "schema": "my_schema",
        "query_type": "SELECT",
        "create_time": datetime(2024, 1, 1, 12, 0, 0),
        "end_time": datetime(2024, 1, 1, 12, 0, 1),
        **overrides,
    }


def _observed(
    source: TrinoUsageSource, rows: List[Dict[str, Any]]
) -> List[ObservedQuery]:
    with patch.object(TrinoUsageSource, "_get_query_history_rows", return_value=rows):
        return list(source._get_observed_queries())


def test_query_history_is_off_by_default(make_source: SourceFactory) -> None:
    source = make_source()

    assert not source.config.include_query_history
    assert source.aggregator is None
    with (
        patch.object(TrinoUsageSource, "_get_trino_history", return_value=None),
        patch.object(TrinoUsageSource, "_get_query_history_rows") as mock_rows,
    ):
        assert list(source.get_workunits_internal()) == []
    mock_rows.assert_not_called()


def test_query_history_sql_defaults(make_source: SourceFactory) -> None:
    source = make_source(include_query_history=True)

    sql = source._make_query_history_query()

    assert '"my_audit"."public".completed_queries' in sql
    assert "query_state = 'FINISHED'" in sql
    assert "query_type IN ('SELECT', 'INSERT', 'MERGE', 'UPDATE', 'DELETE')" in sql
    assert "end_time >= timestamp '2024-01-01 00:00:00.000000 UTC'" in sql
    assert "end_time < timestamp '2024-01-02 00:00:00.000000 UTC'" in sql
    assert "ORDER BY" not in sql
    assert "LIMIT" not in sql


def test_query_history_sql_overrides(make_source: SourceFactory) -> None:
    source = make_source(
        include_query_history=True,
        query_log_catalog="sepbackendservice",
        query_log_schema="query_logs",
        query_history_query_types=["insert", "MERGE"],
        max_query_history_rows=500,
    )

    sql = source._make_query_history_query()

    assert '"sepbackendservice"."query_logs".completed_queries' in sql
    assert "query_type IN ('INSERT', 'MERGE')" in sql
    # One row over the limit, to tell a truncated window from an exactly full one.
    assert sql.endswith("ORDER BY end_time DESC\nLIMIT 501")


@pytest.mark.parametrize(
    "overrides",
    [
        {"query_log_catalog": 'audit"; drop table x; --'},
        {"query_log_schema": "public.completed_queries --"},
        {"audit_catalog": "bad catalog"},
        {"query_log_catalog": "audit\n"},
        {"query_history_query_types": ["SELECT', 'x"]},
        {"query_history_query_types": []},
        {"max_query_history_rows": 0},
    ],
)
def test_query_history_config_rejects_invalid_values(overrides: Dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        TrinoUsageConfig.model_validate(
            {**BASE_CONFIG, "include_query_history": True, **overrides}
        )


def test_query_log_location_not_validated_when_disabled() -> None:
    # Existing recipes with unusual audit names keep working when the feature is off.
    config = TrinoUsageConfig.model_validate({**BASE_CONFIG, "audit_catalog": "a b"})

    assert config.audit_catalog == "a b"


def test_observed_query_mapping(make_source: SourceFactory) -> None:
    source = make_source(include_query_history=True)

    (observed,) = _observed(source, [_row(usr=" alice ")])

    assert observed.query == "select * from my_catalog.my_schema.events"
    # Same user URN as the usage path's datasetUsageStatistics.
    assert observed.user == CorpUserUrn("alice")
    assert observed.default_db == "my_catalog"
    assert observed.default_schema == "my_schema"
    assert observed.source_query_id == "20240101_000000_00001_abcde"
    # end_time, a naive UTC instant from the backend database.
    assert observed.timestamp == datetime(2024, 1, 1, 12, 0, 1, tzinfo=timezone.utc)


def test_observed_query_with_email_user_and_string_time(
    make_source: SourceFactory,
) -> None:
    source = make_source(include_query_history=True)

    (with_email,) = _observed(
        source,
        [
            _row(
                usr="bob@corp.example",
                catalog=None,
                schema=" ",
                end_time="2024-01-01 12:00:01.000000 UTC",
            )
        ],
    )

    assert with_email.user == CorpUserUrn("bob")
    assert with_email.default_db is None
    assert with_email.default_schema is None
    assert with_email.timestamp == datetime(2024, 1, 1, 12, 0, 1, tzinfo=timezone.utc)


def test_observed_queries_skip_empty_and_filtered_users(
    make_source: SourceFactory,
) -> None:
    source = make_source(
        include_query_history=True,
        user_email_pattern={"deny": ["svc_.*"]},
    )

    observed = _observed(
        source,
        [
            _row(query=None),
            _row(query="  "),
            _row(usr=None),
            _row(usr=" "),
            _row(usr="svc_etl"),
            _row(),
        ],
    )

    assert len(observed) == 1
    assert source.report.num_query_history_rows == 6
    assert source.report.num_query_history_rows_skipped_no_query == 2
    # Like the usage path, rows without a user are skipped, not made "unknown".
    assert source.report.num_query_history_rows_skipped_no_user == 2
    assert source.report.num_query_history_rows_skipped_user_filter == 1


def test_truncated_query_history_warns(make_source: SourceFactory) -> None:
    source = make_source(include_query_history=True, max_query_history_rows=2)

    # The SQL returns max + 1 rows when the window holds more than the limit.
    observed = _observed(source, [_row(), _row(), _row()])

    assert len(observed) == 2
    assert source.report.num_query_history_rows == 2
    assert [w.title for w in source.report.warnings] == ["Query history truncated"]


def test_untruncated_query_history_does_not_warn(make_source: SourceFactory) -> None:
    source = make_source(include_query_history=True, max_query_history_rows=2)

    # Exactly max rows in the window: nothing was cut off.
    observed = _observed(source, [_row(), _row()])

    assert len(observed) == 2
    assert not source.report.warnings


def test_allowed_table_defaults_to_database_catalog(make_source: SourceFactory) -> None:
    source = make_source(include_query_history=True, database="My_Catalog")

    assert source._is_allowed_query_history_table("my_catalog.my_schema.events")
    assert not source._is_allowed_query_history_table("other.my_schema.events")


def test_allowed_table_uses_catalog_pattern(make_source: SourceFactory) -> None:
    source = make_source(
        include_query_history=True,
        query_history_catalog_pattern={"allow": ["sales_.*"], "deny": ["sales_tmp"]},
    )

    assert source._is_allowed_query_history_table("sales_eu.my_schema.events")
    assert not source._is_allowed_query_history_table("sales_tmp.my_schema.events")
    assert not source._is_allowed_query_history_table("my_catalog.my_schema.events")


def _history_workunits(
    source: TrinoUsageSource, rows: List[Dict[str, Any]]
) -> List[MetadataWorkUnit]:
    with (
        patch.object(TrinoUsageSource, "_get_trino_history", return_value=None),
        patch.object(TrinoUsageSource, "_get_query_history_rows", return_value=rows),
    ):
        return list(source.get_workunits_internal())


def _lineage_mcps(
    workunits: List[MetadataWorkUnit],
) -> List[MetadataChangeProposalClass]:
    return [
        wu.metadata
        for wu in workunits
        if isinstance(wu.metadata, MetadataChangeProposalClass)
        and wu.metadata.aspectName == "upstreamLineage"
    ]


INSERT_ROW = _row(
    query="insert into my_catalog.my_schema.target select col_a from my_schema.events",
    query_type="INSERT",
)


def test_query_history_emits_lineage_patch_and_no_dataset_usage(
    make_source: SourceFactory,
) -> None:
    source = make_source(include_query_history=True)

    workunits = _history_workunits(source, [INSERT_ROW])

    target = (
        "urn:li:dataset:(urn:li:dataPlatform:trino,my_catalog.my_schema.target,PROD)"
    )
    # A patch, so the trino source's connector lineage on the same URN survives.
    assert [(mcp.entityUrn, mcp.changeType) for mcp in _lineage_mcps(workunits)] == [
        (target, ChangeTypeClass.PATCH)
    ]
    # Dataset usage comes only from the accessed_metadata usage path.
    assert not [
        wu for wu in workunits if wu.get_aspect_of_type(DatasetUsageStatisticsClass)
    ]


def test_query_history_keeps_platform_instance_case(make_source: SourceFactory) -> None:
    source = make_source(include_query_history=True, platform_instance="Prod")

    workunits = _history_workunits(source, [INSERT_ROW])

    # Matches the trino source and the usage path, which keep the instance's case.
    assert [mcp.entityUrn for mcp in _lineage_mcps(workunits)] == [
        "urn:li:dataset:(urn:li:dataPlatform:trino,Prod.my_catalog.my_schema.target,PROD)"
    ]
