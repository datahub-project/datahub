"""Unit tests for Fabric authentication helper.

Tests token acquisition and caching logic.
"""

import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from datahub.ingestion.source.azure.azure_auth import (
    AzureAuthenticationMethod,
    AzureCredentialConfig,
)
from datahub.ingestion.source.fabric.common.auth import FabricAuthHelper


@pytest.fixture
def helper() -> FabricAuthHelper:
    return FabricAuthHelper(
        AzureCredentialConfig(
            authentication_method=AzureAuthenticationMethod.SERVICE_PRINCIPAL,
            client_id="test-client",
            client_secret="test-secret",
            tenant_id="test-tenant",
        )
    )


class TestFabricAuthHelper:
    """Tests for FabricAuthHelper."""

    def test_get_credential_creates_token_credential(
        self, helper: FabricAuthHelper
    ) -> None:
        """get_credential should return a TokenCredential."""
        credential = helper.get_credential()
        assert credential is not None

    @patch("time.time")
    def test_token_caching(
        self, mock_time: MagicMock, helper: FabricAuthHelper
    ) -> None:
        """Token should be cached and reused if not expired."""
        mock_time.return_value = 1000.0

        # Mock token response
        mock_token_response = MagicMock()
        mock_token_response.token = "test-token-123"
        mock_token_response.expires_on = 2000.0  # Expires at time 2000

        mock_credential = MagicMock()
        mock_credential.get_token.return_value = mock_token_response
        with patch.object(helper, "get_credential", return_value=mock_credential):
            # First call should get token
            token1 = helper.get_bearer_token()
            assert token1 == "test-token-123"

            # Second call within validity period should use cached token
            mock_time.return_value = 1500.0  # Still valid (2000 - 300 = 1700)
            token2 = helper.get_bearer_token()
            assert token2 == "test-token-123"
            # Verify get_token was only called once
            assert mock_credential.get_token.call_count == 1

    @patch("time.time")
    def test_token_cache_is_per_scope(self, mock_time: MagicMock) -> None:
        """A Graph token must not replace the cached Fabric token."""
        mock_time.return_value = 1000.0

        config = AzureCredentialConfig(
            authentication_method=AzureAuthenticationMethod.SERVICE_PRINCIPAL,
            client_id="test-client",
            client_secret="test-secret",
            tenant_id="test-tenant",
        )
        helper = FabricAuthHelper(config)

        fabric_token = MagicMock()
        fabric_token.token = "fabric-token"
        fabric_token.expires_on = 2000.0
        graph_token = MagicMock()
        graph_token.token = "graph-token"
        graph_token.expires_on = 2000.0

        mock_credential = MagicMock()
        mock_credential.get_token.side_effect = [fabric_token, graph_token]
        with patch.object(helper, "get_credential", return_value=mock_credential):
            assert helper.get_bearer_token() == "fabric-token"
            assert (
                helper.get_bearer_token("https://graph.microsoft.com/.default")
                == "graph-token"
            )
            assert helper.get_bearer_token() == "fabric-token"
            assert mock_credential.get_token.call_count == 2

    @patch("time.time")
    def test_token_refresh_on_expiry(
        self, mock_time: MagicMock, helper: FabricAuthHelper
    ) -> None:
        """Token should be refreshed when expired."""
        mock_time.return_value = 1000.0

        # Mock token responses
        mock_token_response1 = MagicMock()
        mock_token_response1.token = "test-token-1"
        mock_token_response1.expires_on = 1500.0

        mock_token_response2 = MagicMock()
        mock_token_response2.token = "test-token-2"
        mock_token_response2.expires_on = 2500.0

        mock_credential = MagicMock()
        mock_credential.get_token.side_effect = [
            mock_token_response1,
            mock_token_response2,
        ]
        with patch.object(helper, "get_credential", return_value=mock_credential):
            # First call
            token1 = helper.get_bearer_token()
            assert token1 == "test-token-1"

            # Move time past expiry (1500 - 300 = 1200 buffer)
            mock_time.return_value = 1201.0
            token2 = helper.get_bearer_token()
            assert token2 == "test-token-2"
            # Verify get_token was called twice
            assert mock_credential.get_token.call_count == 2

    def test_get_authorization_header_format(self, helper: FabricAuthHelper) -> None:
        """Authorization header should have correct format."""

        mock_token_response = MagicMock()
        mock_token_response.token = "test-token-123"
        mock_token_response.expires_on = time.time() + 3600

        mock_credential = MagicMock()
        mock_credential.get_token.return_value = mock_token_response
        with patch.object(helper, "get_credential", return_value=mock_credential):
            header = helper.get_authorization_header()
            assert header == "Bearer test-token-123"
            assert header.startswith("Bearer ")


def test_datetime_expiry_is_honoured_for_cache_validity(
    helper: FabricAuthHelper,
) -> None:
    """Some credential types report expires_on as a datetime rather than a
    Unix timestamp; both must drive the same refresh decision."""
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(
        token="t1", expires_on=datetime.fromtimestamp(2000.0, tz=timezone.utc)
    )
    with (
        patch.object(helper, "get_credential", return_value=credential),
        patch("time.time", return_value=1000.0),
    ):
        assert helper.get_bearer_token() == "t1"
        assert helper.get_bearer_token() == "t1"
    credential.get_token.assert_called_once()


def test_token_without_expiry_is_reused_within_the_default_hour(
    helper: FabricAuthHelper,
) -> None:
    """A credential that reports no expiry must not force a token request
    on every Fabric call."""
    credential = MagicMock()
    credential.get_token.return_value = SimpleNamespace(token="t1")
    with (
        patch.object(helper, "get_credential", return_value=credential),
        patch("time.time", return_value=1000.0),
    ):
        helper.get_bearer_token()
        helper.get_bearer_token()
    credential.get_token.assert_called_once()


def test_token_acquisition_failure_propagates_and_caches_nothing(
    helper: FabricAuthHelper,
) -> None:
    """A failed acquisition must not leave a cached token behind that would
    stop the next call from retrying."""
    credential = MagicMock()
    credential.get_token.side_effect = RuntimeError("AADSTS700016")
    with patch.object(helper, "get_credential", return_value=credential):
        with pytest.raises(RuntimeError):
            helper.get_bearer_token()
        credential.get_token.side_effect = None
        credential.get_token.return_value = SimpleNamespace(
            token="t2", expires_on=10**10
        )
        assert helper.get_bearer_token() == "t2"
