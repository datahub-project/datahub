from typing import Callable, Iterator, Optional

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.source.fabric.onelake.models import FabricTable
from datahub.ingestion.source.fabric.onelake.source import (
    PLATFORM,
    LakehouseKey,
    LakehouseSchemaKey,
)
from datahub.sdk.dataset import Dataset
from tests.unit.fabric_onelake.conftest import LH_ID, WS, OneLakeSourceFactory


def _table_urn(schema: str, table: str) -> str:
    return make_dataset_urn(PLATFORM, f"{WS.id}.{LH_ID}.{schema}.{table}", "PROD")


def test_refused_schema_is_warned_and_only_that_schema_kept_from_stale_removal(
    make_onelake_source: OneLakeSourceFactory,
) -> None:
    source = make_onelake_source()

    def list_tables(
        workspace_id: str,
        lakehouse_id: str,
        *,
        on_schema_refused: Optional[Callable[[str], None]] = None,
        **_: object,
    ) -> Iterator[FabricTable]:
        assert on_schema_refused is not None
        on_schema_refused("shortcut")
        yield FabricTable(
            name="orders", schema_name="gold", item_id=LH_ID, workspace_id=WS.id
        )

    source.client.list_lakehouse_tables.side_effect = list_tables  # type: ignore[attr-defined]

    emitted = list(
        source._process_item_tables(
            WS,
            LH_ID,
            "Lakehouse",
            LakehouseKey(workspace_id=WS.id, lakehouse_id=LH_ID),
            item_display_name="lh",
            schema_map={},
            emitted_schemas=set(),
        )
    )

    # The readable schema is still ingested.
    assert [str(e.urn) for e in emitted if isinstance(e, Dataset)] == [
        _table_urn("gold", "orders")
    ]
    assert [w.title for w in source.report.warnings] == [
        "Lakehouse Schema Not Accessible"
    ]

    report = source.report
    assert report.is_kept_from_stale_removal(_table_urn("shortcut", "events"))
    assert report.is_kept_from_stale_removal(
        LakehouseSchemaKey(
            platform=PLATFORM,
            env="PROD",
            workspace_id=WS.id,
            lakehouse_id=LH_ID,
            schema_name="shortcut",
        ).as_urn()
    )
    # Tables of other schemas keep normal stale-entity removal.
    assert not report.is_kept_from_stale_removal(_table_urn("gold", "returns"))
    assert not report.is_kept_from_stale_removal(_table_urn("shortcutx", "events"))
