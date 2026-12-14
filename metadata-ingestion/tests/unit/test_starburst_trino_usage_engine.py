from datetime import datetime
from typing import Any, Dict, Iterator, List, Tuple
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.usage.starburst_trino_usage import (
    TrinoUsageConfig,
    TrinoUsageSource,
)

CONFIG: Dict[str, Any] = {
    "host_port": "localhost:8080",
    "database": "my_catalog",
    "username": "user",
    "email_domain": "example.com",
    "audit_catalog": "my_audit",
    "audit_schema": "public",
}

AUDIT_ROW: Dict[str, Any] = {
    "usr": " alice ",
    "query": "select col_a from my_catalog.my_schema.events",
    "catalog": None,
    "schema": None,
    "query_type": "SELECT",
    "accessed_metadata": "[]",
    "create_time": datetime(2024, 1, 1, 12, 0, 0),
    "end_time": datetime(2024, 1, 1, 12, 0, 1),
}


@pytest.fixture
def mock_engine() -> Iterator[Tuple[MagicMock, MagicMock]]:
    engine = MagicMock()
    conn = engine.connect.return_value.__enter__.return_value
    with patch.object(TrinoUsageSource, "_make_sql_engine", return_value=engine):
        yield engine, conn


def _source() -> TrinoUsageSource:
    return TrinoUsageSource(
        PipelineContext(run_id="test"), TrinoUsageConfig.model_validate(CONFIG)
    )


def _rows(*dicts: Dict[str, Any]) -> List[MagicMock]:
    rows = []
    for d in dicts:
        row = MagicMock()
        row._asdict.return_value = dict(d)
        rows.append(row)
    return rows


def test_usage_history_streams_rows_and_disposes_engine(
    mock_engine: Tuple[MagicMock, MagicMock],
) -> None:
    engine, conn = mock_engine
    result = conn.execution_options.return_value.execute.return_value
    result.__iter__.return_value = iter(_rows(AUDIT_ROW))

    events = _source()._get_trino_history()

    conn.execution_options.assert_called_once_with(stream_results=True)
    result.fetchall.assert_not_called()
    assert events == [{**AUDIT_ROW, "usr": "alice"}]
    engine.dispose.assert_called_once()


def test_usage_history_disposes_engine_on_query_error(
    mock_engine: Tuple[MagicMock, MagicMock],
) -> None:
    engine, conn = mock_engine
    conn.execution_options.return_value.execute.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError):
        _source()._get_trino_history()

    engine.dispose.assert_called_once()
