import pytest
from pydantic import ValidationError

from datahub.ingestion.source.hubspot.config import HubSpotSourceConfig

OAUTH = {
    "client_id": "client-id",
    "client_secret": "client-secret",
    "refresh_token": "refresh-token",
}


def test_access_token_or_oauth_is_accepted() -> None:
    assert HubSpotSourceConfig.model_validate({"access_token": "token"}).oauth is None
    assert HubSpotSourceConfig.model_validate({"oauth": OAUTH}).access_token is None


@pytest.mark.parametrize(
    "config",
    [{}, {"access_token": "token", "oauth": OAUTH}],
    ids=["neither", "both"],
)
def test_exactly_one_auth_method_is_required(config: dict) -> None:
    with pytest.raises(ValidationError):
        HubSpotSourceConfig.model_validate(config)


def test_base_url_trailing_slash_is_stripped() -> None:
    config = HubSpotSourceConfig.model_validate(
        {"access_token": "token", "base_url": "https://api.example.com/"}
    )
    assert config.base_url == "https://api.example.com"


@pytest.mark.parametrize(
    "overrides",
    [
        {"base_url": "http://api.example.com"},
        {"request_timeout_sec": 0},
        {"requests_per_ten_seconds": 0},
        {"max_retries": -1},
    ],
    ids=["plain-http", "zero-timeout", "zero-rate", "negative-retries"],
)
def test_unsafe_or_unusable_settings_are_rejected(overrides: dict) -> None:
    with pytest.raises(ValidationError):
        HubSpotSourceConfig.model_validate({"access_token": "token", **overrides})


def test_credentials_pasted_with_whitespace_are_stripped() -> None:
    token_config = HubSpotSourceConfig.model_validate({"access_token": " token\n"})
    assert token_config.access_token is not None
    assert token_config.access_token.get_secret_value() == "token"

    oauth_config = HubSpotSourceConfig.model_validate(
        {
            "oauth": {
                "client_id": "client\n",
                "client_secret": "secret\n",
                "refresh_token": " refresh\n",
            }
        }
    )
    assert oauth_config.oauth is not None
    assert oauth_config.oauth.client_id == "client"
    assert oauth_config.oauth.client_secret.get_secret_value() == "secret"
    assert oauth_config.oauth.refresh_token.get_secret_value() == "refresh"


def test_numeric_data_sync_account_ids_are_accepted() -> None:
    # YAML reads an unquoted account id as an int.
    config = HubSpotSourceConfig.model_validate(
        {
            "access_token": "token",
            "data_sync_accounts": {12345: {"platform": "salesforce"}},
        }
    )
    assert list(config.data_sync_accounts) == ["12345"]


def test_data_sync_account_env_is_normalised_like_the_source_env() -> None:
    config = HubSpotSourceConfig.model_validate(
        {
            "access_token": "token",
            "data_sync_accounts": {"12345": {"platform": "salesforce", "env": "prod"}},
        }
    )
    assert config.data_sync_accounts["12345"].env == "PROD"
