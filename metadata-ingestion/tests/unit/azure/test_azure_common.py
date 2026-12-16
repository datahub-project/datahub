from typing import Dict, Optional

import pytest
from azure.identity import DefaultAzureCredential, ManagedIdentityCredential

from datahub.configuration.common import ConfigurationError
from datahub.ingestion.source.azure.azure_common import AzureConnectionConfig

_CONNECTION_STRING = (
    "DefaultEndpointsProtocol=http;AccountName=myaccount;AccountKey=ZmFrZS1rZXk=;"
    "BlobEndpoint=http://127.0.0.1:10000/myaccount;"
)


@pytest.fixture(params=["account_key", "connection_string"])
def config(request: pytest.FixtureRequest) -> AzureConnectionConfig:
    if request.param == "connection_string":
        return AzureConnectionConfig(
            account_name="myaccount",
            container_name="mycontainer",
            connection_string=_CONNECTION_STRING,
        )
    return AzureConnectionConfig(
        account_name="myaccount",
        container_name="mycontainer",
        account_key="fake-key",
    )


def test_blob_service_client_is_cached(config: AzureConnectionConfig) -> None:
    client = config.get_blob_service_client()
    assert config.get_blob_service_client() is client


def test_data_lake_service_client_is_cached(config: AzureConnectionConfig) -> None:
    client = config.get_data_lake_service_client()
    assert config.get_data_lake_service_client() is client


@pytest.mark.parametrize(
    "token_authentication, client_id, credential_type",
    [
        ("default", None, DefaultAzureCredential),
        ("managed_identity", None, ManagedIdentityCredential),
        (
            "managed_identity",
            "11111111-2222-3333-4444-555555555555",
            ManagedIdentityCredential,
        ),
    ],
)
def test_token_authentication_builds_an_entra_credential(
    token_authentication: str, client_id: Optional[str], credential_type: type
) -> None:
    config = AzureConnectionConfig(
        account_name="myaccount",
        container_name="mycontainer",
        token_authentication=token_authentication,
        managed_identity_client_id=client_id,
    )

    assert isinstance(config.get_credentials(), credential_type)


@pytest.mark.parametrize(
    "fields",
    [
        {"token_authentication": "default", "account_key": "fake-key"},
        {"token_authentication": "managed_identity", "sas_token": "sv=fake"},
        {"managed_identity_client_id": "id", "account_key": "fake-key"},
        {},
    ],
)
def test_credential_combinations_are_rejected(fields: Dict[str, str]) -> None:
    with pytest.raises(ConfigurationError):
        AzureConnectionConfig(
            account_name="myaccount", container_name="mycontainer", **fields
        )
