from typing import List, Optional, Tuple
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql.oceanbase import (
    PARTITIONS_READ_FAILED_TITLE,
    OceanBaseConfig,
    OceanBaseSource,
    _partition_key_columns,
)

PartitionRow = Tuple[str, str, Optional[str], Optional[str], Optional[str], int, int]


def _source() -> OceanBaseSource:
    return OceanBaseSource(
        ctx=PipelineContext(run_id="oceanbase-source-test"),
        config=OceanBaseConfig(),
    )


def _inspector(rows: List[PartitionRow], columns: List[str]) -> MagicMock:
    inspector = MagicMock()
    connection = inspector.engine.connect.return_value.__enter__.return_value
    connection.execute.return_value = rows
    inspector.get_columns.return_value = [{"name": name} for name in columns]
    inspector.get_table_comment.return_value = {"text": "a table"}
    return inspector


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({"auth_mode": "AWS_IAM"}, "password authentication"),
        ({"include_usage_statistics": True}, "include_usage_statistics"),
        ({"database": "oceanbase"}, "system database"),
        ({"database": "Information_Schema"}, "system database"),
    ],
)
def test_oceanbase_config_rejects_unsupported_settings(
    overrides: dict, expected: str
) -> None:
    with pytest.raises(ValidationError, match=expected):
        OceanBaseConfig.model_validate(overrides)


def test_system_databases_are_denied_even_with_a_custom_database_pattern() -> None:
    config = OceanBaseConfig.model_validate(
        {"database_pattern": {"allow": ["app_.*", "oceanbase", "mysql"]}}
    )
    assert config.database_pattern.allowed("app_orders")
    for system_database in ("oceanbase", "mysql", "information_schema", "sys"):
        assert not config.database_pattern.allowed(system_database)


def test_system_database_deny_does_not_hide_lookalike_user_databases() -> None:
    config = OceanBaseConfig()
    assert config.database_pattern.allowed("oceanbase_metrics")
    assert config.database_pattern.allowed("my_mysql")


@pytest.mark.parametrize(
    "expressions,columns,expected",
    [
        # A function over a column: the function name is not a column.
        (["year(`ts`)"], ["id", "ts"], ["ts"]),
        # A column that shares its name with the function is not matched by the call.
        (["year(`ts`)"], ["year", "ts"], ["ts"]),
        # Multi-column KEY/COLUMNS partitioning, returned in table column order.
        (["`b`, `a`"], ["a", "b", "c"], ["a", "b"]),
        # Identifiers match the table's columns case-insensitively and keep its spelling.
        (["`Created_At`"], ["id", "created_at"], ["created_at"]),
        # Composite partitioning: both expressions contribute.
        (["`id`", "`d`"], ["id", "d", "other"], ["id", "d"]),
        # Bare, unquoted identifiers.
        (["id + 1"], ["id", "name"], ["id"]),
        # A word inside a string literal is not a column reference.
        (["concat(`a`, 'name')"], ["a", "name"], ["a"]),
        # The exponent of a numeric literal is not a column reference.
        (["`a` + 1e5"], ["a", "e5"], ["a"]),
        # No expression, or one naming no real column, flags nothing.
        ([None, ""], ["id"], []),
        (["`gone`"], ["id"], []),
    ],
)
def test_partition_key_columns(
    expressions: List[Optional[str]], columns: List[str], expected: List[str]
) -> None:
    assert _partition_key_columns(expressions, columns) == expected


def test_partition_scheme_becomes_properties_and_partition_keys() -> None:
    source = _source()
    inspector = _inspector(
        rows=[
            ("events", "RANGE", "`id`", "KEY", "`d`", 2, 4),
            ("hashed", "HASH", "year(`ts`)", None, None, 4, 0),
        ],
        columns=["id", "d", "ts"],
    )
    source.add_information_for_schema(inspector, "my_db")

    assert source.get_partitions(inspector, "my_db", "events") == ["id", "d"]
    _, properties, _ = source.get_table_properties(inspector, "my_db", "events")
    assert properties == {
        "partition_method": "RANGE",
        "partition_count": "2",
        "partition_expression": "`id`",
        "subpartition_method": "KEY",
        "total_subpartition_count": "4",
        "subpartition_expression": "`d`",
    }

    description, properties, _ = source.get_table_properties(
        inspector, "my_db", "hashed"
    )
    assert description == "a table"
    assert properties["partition_expression"] == "year(`ts`)"
    assert "subpartition_method" not in properties


def test_unpartitioned_table_gets_no_partition_data() -> None:
    source = _source()
    inspector = _inspector(rows=[], columns=["id"])
    source.add_information_for_schema(inspector, "my_db")

    assert source.get_partitions(inspector, "my_db", "plain") is None
    _, properties, _ = source.get_table_properties(inspector, "my_db", "plain")
    assert properties == {}


def test_partitions_are_read_once_per_schema_and_dropped_for_the_next() -> None:
    source = _source()
    first = _inspector(rows=[("t", "HASH", "`id`", None, None, 2, 0)], columns=["id"])
    source.add_information_for_schema(first, "db_one")
    source.add_information_for_schema(first, "db_one")
    assert first.engine.connect.call_count == 1

    second = _inspector(rows=[], columns=["id"])
    source.add_information_for_schema(second, "db_two")
    # db_one's table must not leak into db_two, even under the same name.
    assert source.get_partitions(second, "db_two", "t") is None


def test_partition_read_failure_warns_and_ingests_without_partitions() -> None:
    source = _source()
    inspector = _inspector(rows=[], columns=["id"])
    inspector.engine.connect.side_effect = OperationalError(
        "SELECT ...", {}, Exception("access denied")
    )

    source.add_information_for_schema(inspector, "my_db")
    source.add_information_for_schema(inspector, "my_db")

    assert [w.title for w in source.report.warnings] == [PARTITIONS_READ_FAILED_TITLE]
    assert not source.report.failures
    assert source.get_partitions(inspector, "my_db", "t") is None
