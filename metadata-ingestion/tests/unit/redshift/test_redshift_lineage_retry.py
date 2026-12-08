from datetime import datetime
from typing import Iterable, Iterator, List
from unittest.mock import MagicMock

import pytest
import redshift_connector

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.redshift import lineage
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.redshift.lineage import (
    LineageCollectorType,
    RedshiftSqlLineage,
)
from datahub.ingestion.source.redshift.redshift_schema import (
    LineageRow,
    RedshiftDataDictionary,
)
from datahub.ingestion.source.redshift.report import RedshiftReport

# As redshift_connector raises it when the cluster cannot give the query enough memory.
OUT_OF_MEMORY = redshift_connector.error.ProgrammingError(
    {
        "S": "ERROR",
        "C": "XX000",
        "M": "Insufficient memory to run query: consider increasing compute size "
        "or re-write the query (Out of Memory)",
    }
)

ROW = LineageRow(
    source_schema="public",
    source_table="base_table",
    target_schema="public",
    target_table="my_table",
    ddl=None,
    filename=None,
    timestamp=None,
    session_id=None,
)


def _extractor() -> RedshiftSqlLineage:
    config = RedshiftConfig(
        host_port="localhost:5439",
        database="dev",
        start_time=datetime(2024, 1, 1, 12, 0, 0).isoformat() + "Z",
        end_time=datetime(2024, 1, 10, 12, 0, 0).isoformat() + "Z",
    )
    return RedshiftSqlLineage(
        config, RedshiftReport(), PipelineContext(run_id="test"), config.database
    )


def _run(
    monkeypatch: pytest.MonkeyPatch, failures: List[Exception]
) -> "tuple[RedshiftSqlLineage, List[LineageRow], List[float]]":
    """Run one lineage collector whose query raises each of `failures` in turn,
    then returns ROW."""
    pending = iter(failures)

    def get_lineage_rows(conn: object, query: str) -> Iterable[LineageRow]:
        def rows() -> Iterator[LineageRow]:
            error = next(pending, None)
            if error is not None:
                raise error
            yield ROW

        return rows()

    sleeps: List[float] = []
    monkeypatch.setattr(
        RedshiftDataDictionary, "get_lineage_rows", staticmethod(get_lineage_rows)
    )
    monkeypatch.setattr(lineage.time, "sleep", sleeps.append)

    extractor = _extractor()
    processed: List[LineageRow] = []
    extractor._populate_lineage_agg(
        query="select 1",
        lineage_type=LineageCollectorType.QUERY_SCAN,
        processor=processed.append,
        connection=MagicMock(),
    )
    return extractor, processed, sleeps


def test_lineage_query_is_retried_when_the_cluster_runs_out_of_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    extractor, processed, sleeps = _run(monkeypatch, [OUT_OF_MEMORY])

    assert processed == [ROW]
    assert len(sleeps) == 1
    assert not extractor.report.warnings


def test_lineage_is_reported_missing_once_out_of_memory_retries_run_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    extractor, processed, sleeps = _run(monkeypatch, [OUT_OF_MEMORY] * 10)

    assert processed == []
    assert len(sleeps) == len(lineage._OUT_OF_MEMORY_RETRY_BACKOFF_SECONDS)
    assert [w.title for w in extractor.report.warnings] == [
        "Failed to extract some lineage"
    ]


def test_other_lineage_query_errors_are_not_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    denied = redshift_connector.error.ProgrammingError(
        {"S": "ERROR", "C": "42501", "M": "permission denied for relation stl_scan"}
    )
    extractor, processed, sleeps = _run(monkeypatch, [denied, denied])

    assert processed == []
    assert sleeps == []
    assert [w.title for w in extractor.report.warnings] == [
        "Failed to extract some lineage"
    ]
