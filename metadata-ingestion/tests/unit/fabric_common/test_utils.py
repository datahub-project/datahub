"""Unit tests for shared Fabric connector utilities."""

from datetime import datetime, timezone

import pytest

from datahub.ingestion.source.fabric.common.models import (
    FabricWorkspace,
    default_identity_user_principal_name,
    item_owner_user_principal_name,
)
from datahub.ingestion.source.fabric.common.utils import (
    build_workspace_container,
    owners_from_user_principal_name,
    parse_iso_datetime,
)
from datahub.metadata.urns import CorpUserUrn


def test_workspace_container_includes_external_url() -> None:
    workspace = FabricWorkspace(
        id="ws-123",
        name="Test Workspace",
        description="Test description",
    )

    container = next(
        iter(
            build_workspace_container(
                workspace=workspace,
                platform_instance="instance-1",
                env="PROD",
            )
        )
    )

    assert (
        container.external_url
        == f"https://app.fabric.microsoft.com/groups/{workspace.id}/list"
    )


@pytest.mark.parametrize(
    "iso_str",
    ["2024-03-01T10:20:30Z", "2024-03-01T10:20:30", "2024-03-01T11:20:30+01:00"],
)
def test_fabric_timestamps_parse_to_the_same_utc_instant(iso_str: str) -> None:
    """Fabric mixes a Z suffix, an explicit offset and no zone at all for the
    same instant; all must compare equal once parsed."""
    assert parse_iso_datetime(iso_str) == datetime(
        2024, 3, 1, 10, 20, 30, tzinfo=timezone.utc
    )


def test_default_identity_user_principal_name() -> None:
    item = {
        "defaultIdentity": {
            "id": "obj-1",
            "displayName": "Jane Doe",
            "type": "User",
            "userDetails": {"userPrincipalName": "jane.doe@contoso.com"},
        }
    }

    assert default_identity_user_principal_name(item) == "jane.doe@contoso.com"
    assert default_identity_user_principal_name({}) is None
    assert (
        default_identity_user_principal_name(
            {"defaultIdentity": {"type": "ServicePrincipal"}}
        )
        is None
    )
    assert (
        item_owner_user_principal_name(
            {
                "creatorPrincipal": {
                    "type": "User",
                    "userDetails": {"userPrincipalName": "owner@contoso.com"},
                }
            }
        )
        == "owner@contoso.com"
    )
    assert (
        item_owner_user_principal_name(
            {
                "defaultIdentity": {
                    "userDetails": {"userPrincipalName": "identity@contoso.com"}
                },
                "creatorPrincipal": {
                    "userDetails": {"userPrincipalName": "owner@contoso.com"}
                },
            }
        )
        == "identity@contoso.com"
    )
    assert owners_from_user_principal_name("jane.doe@contoso.com") == [
        (CorpUserUrn("jane.doe@contoso.com"), "TECHNICAL_OWNER")
    ]
    assert owners_from_user_principal_name(None) is None
    assert owners_from_user_principal_name(
        None,
        parent_user_principal_name="jane.doe@contoso.com",
        ownership_type="BUSINESS_OWNER",
        cascade=True,
    ) == [(CorpUserUrn("jane.doe@contoso.com"), "BUSINESS_OWNER")]
    assert owners_from_user_principal_name(
        "child@contoso.com",
        parent_user_principal_name="jane.doe@contoso.com",
        ownership_type="DATA_STEWARD",
        cascade=True,
    ) == [(CorpUserUrn("child@contoso.com"), "DATA_STEWARD")]
    assert (
        owners_from_user_principal_name(
            None,
            parent_user_principal_name="jane.doe@contoso.com",
            cascade=False,
        )
        is None
    )


@pytest.mark.parametrize(
    "iso_str", ["2024-03-01T10:20:30.1234567Z", "2024-03-01T10:20:30.1Z"]
)
def test_fabric_fractional_seconds_parse_at_any_precision(iso_str: str) -> None:
    parsed = parse_iso_datetime(iso_str)
    assert parsed.replace(microsecond=0) == datetime(
        2024, 3, 1, 10, 20, 30, tzinfo=timezone.utc
    )
    assert parsed.microsecond in (123456, 100000)
