from typing import Optional

import pytest

from datahub.ingestion.source.hubspot.constants import DataSyncDirection
from datahub.ingestion.source.hubspot.datasync import field_mapping_direction
from datahub.ingestion.source.hubspot.models import (
    DataSyncFieldMapping,
    DataSyncHubSpotField,
    DataSyncRemoteField,
)
from datahub.ingestion.source.hubspot.utils import (
    data_sync_account_key,
    formula_property_names,
)


def mapping(
    direction: Optional[str], status: Optional[str] = "ENABLED"
) -> DataSyncFieldMapping:
    return DataSyncFieldMapping(
        hubspot_field=DataSyncHubSpotField(crm_property="amount"),
        remote_field=DataSyncRemoteField(upstream_field_id="Amount"),
        direction=direction,
        status=status,
    )


def test_formula_names_skip_string_literals_and_functions() -> None:
    names = formula_property_names(
        "if dealname = 'closedate' then amount elseif "
        'is_present(hs_tag) then "it\\"s" else 0 endif'
    )
    assert {"dealname", "amount", "hs_tag"} <= names
    assert "closedate" not in names
    assert "is_present" not in names


@pytest.mark.parametrize(
    "field, connection, expected",
    [
        (None, DataSyncDirection.INBOUND, DataSyncDirection.INBOUND),
        ("inbound", DataSyncDirection.TWO_WAY, DataSyncDirection.INBOUND),
        ("TWO_WAY", DataSyncDirection.OUTBOUND, DataSyncDirection.OUTBOUND),
        ("INBOUND", DataSyncDirection.TWO_WAY, DataSyncDirection.INBOUND),
        ("INBOUND", DataSyncDirection.OUTBOUND, None),
        ("SIDEWAYS", DataSyncDirection.TWO_WAY, None),
    ],
)
def test_field_syncs_no_further_than_its_connection(
    field: Optional[str],
    connection: DataSyncDirection,
    expected: Optional[DataSyncDirection],
) -> None:
    assert field_mapping_direction(mapping(field), connection) == expected


def test_disabled_field_mapping_has_no_direction() -> None:
    assert (
        field_mapping_direction(
            mapping("TWO_WAY", status="DISABLED"), DataSyncDirection.TWO_WAY
        )
        is None
    )


def test_account_keys_match_with_or_without_scheme_and_case() -> None:
    assert data_sync_account_key(
        "https://Example.my.salesforce.com/"
    ) == data_sync_account_key("example.my.salesforce.com")
    assert data_sync_account_key("12345") == "12345"
