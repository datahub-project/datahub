from unittest.mock import MagicMock

import pytest

from tests.zdu.framework.context import IndexState, TestContext, UpgradeBlockingResult
from tests.zdu.framework.mysql_client import EbeanAspectV2Row


def ctx_with_distinct_indices() -> TestContext:
    ctx = TestContext()
    ctx.upgrade_blocking = UpgradeBlockingResult(
        indices=[
            IndexState(
                alias="dashboardindex_v2",
                old_backing_index_name="dashboardindex_v2_old",
                next_index_name="dashboardindex_v2_new",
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
    m.get_aspect_raw.return_value = EbeanAspectV2Row(
        urn="placeholder",
        aspect="embed",
        version=0,
        metadata="{}",
        systemmetadata="{}",
        createdon="2026-01-01 00:00:00",
        createdby="urn:li:corpuser:datahub",
    )
    return m


@pytest.fixture(name="es")
def traffic_es() -> MagicMock:
    m = MagicMock()
    m.get_doc.return_value = {"urn": "placeholder"}
    return m
