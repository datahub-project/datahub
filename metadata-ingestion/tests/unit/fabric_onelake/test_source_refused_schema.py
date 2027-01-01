from typing import Callable, Iterator, Optional
from unittest.mock import patch

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.source.fabric.onelake.models import FabricTable, RefusedSchema
from datahub.ingestion.source.fabric.onelake.source import PLATFORM, LakehouseKey
from datahub.sdk.dataset import Dataset
from tests.unit.fabric_onelake.conftest import LH_ID, WS, OneLakeSourceFactory


def _table_urn(schema: str, table: str) -> str:
    return make_dataset_urn(PLATFORM, f"{WS.id}.{LH_ID}.{schema}.{table}", "PROD")


@pytest.mark.parametrize(
    "status, title",
    [(403, "Lakehouse Schema Not Accessible"), (404, "Lakehouse Schema Not Found")],
)
def test_refused_schema_is_warned_and_only_its_urns_are_carried_forward(
    make_onelake_source: OneLakeSourceFactory, status: int, title: str
) -> None:
    source = make_onelake_source()

    def list_tables(
        workspace_id: str,
        lakehouse_id: str,
        *,
        on_schema_refused: Optional[Callable[[RefusedSchema], None]] = None,
        **_: object,
    ) -> Iterator[FabricTable]:
        assert on_schema_refused is not None
        on_schema_refused(RefusedSchema(schema_name="shortcut", status_code=status))
        yield FabricTable(
            name="orders", schema_name="gold", item_id=LH_ID, workspace_id=WS.id
        )

    source.client.list_lakehouse_tables.side_effect = list_tables  # type: ignore[attr-defined]

    with patch.object(source, "_preserve_item_urns_from_last_checkpoint") as preserve:
        emitted = list(
            source._process_item_tables(
                WS,
                LH_ID,
                "Lakehouse",
                LakehouseKey(workspace_id=WS.id, lakehouse_id=LH_ID),
                item_display_name="lh",
                schema_map={},
                emitted_schemas=set(),
                profile_targets=[],
            )
        )

    # The readable schema is still ingested.
    assert [str(e.urn) for e in emitted if isinstance(e, Dataset)] == [
        _table_urn("gold", "orders")
    ]
    # A warning, not a failure: a failure would stop stale-entity removal for
    # every workspace. Only the refused schema's earlier URNs are carried over.
    assert [w.title for w in source.report.warnings] == [title]
    assert list(source.report.failures) == []
    preserve.assert_called_once_with(WS.id, LH_ID, "Lakehouse", schema_name="shortcut")
    skipped = (
        source.report.schemas_not_found
        if status == 404
        else source.report.schemas_not_accessible
    )
    assert list(skipped) == [f"{WS.id}.{LH_ID}.shortcut"]


def test_refused_schema_denied_by_schema_pattern_is_not_reported(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    source = make_onelake_source(schema_pattern={"deny": ["shortcut"]})

    with patch.object(source, "_preserve_item_urns_from_last_checkpoint") as preserve:
        source._skip_refused_schema(
            WS.id, LH_ID, RefusedSchema(schema_name="shortcut", status_code=403)
        )

    preserve.assert_not_called()
    assert list(source.report.failures) == []
    assert list(source.report.warnings) == []
    assert list(source.report.schemas_not_accessible) == []
