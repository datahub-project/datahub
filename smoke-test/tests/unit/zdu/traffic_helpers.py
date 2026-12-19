from unittest.mock import MagicMock

import pytest

from tests.zdu.framework.context import IndexState, TestContext, UpgradeBlockingResult
from tests.zdu.framework.mysql_client import EbeanAspectV2Row


def ctx_with_distinct_indices() -> TestContext:
    return _index_context("dashboardindex_v2_old", "dashboardindex_v2_new")


def ctx_with_single_index() -> TestContext:
    return _index_context("dashboardindex_v2", "dashboardindex_v2")


def _index_context(old: str, new: str) -> TestContext:
    ctx = TestContext()
    ctx.upgrade_blocking = UpgradeBlockingResult(
        indices=[
            IndexState(
                alias="dashboardindex_v2",
                old_backing_index_name=old,
                next_index_name=new,
                source_doc_count=100,
                status="COMPLETED",
            )
        ]
    )
    return ctx


@pytest.fixture(name="datahub")
def traffic_datahub() -> MagicMock:
    return MagicMock()


@pytest.fixture(name="mysql")
def traffic_mysql() -> MagicMock:
    m = MagicMock()
    m.get_aspect_raw.return_value = _embed_row("placeholder")
    return m


def run_with_missing_third_row(phase, mysql: MagicMock):
    mysql.get_aspect_raw.side_effect = [_embed_row(f"urn-{i}") for i in range(2)] + [
        None
    ]
    ctx = ctx_with_distinct_indices()
    result = phase.run(ctx)
    assert result.status == "failed"
    return ctx, result


def _embed_row(urn: str) -> EbeanAspectV2Row:
    return EbeanAspectV2Row(
        urn=urn,
        aspect="embed",
        version=0,
        metadata="{}",
        systemmetadata="{}",
        createdon="2026-01-01 00:00:00",
        createdby="urn:li:corpuser:datahub",
    )


@pytest.fixture(name="es")
def traffic_es() -> MagicMock:
    m = MagicMock()
    m.get_doc.return_value = {"urn": "placeholder"}
    return m
