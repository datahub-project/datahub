import base64
from unittest.mock import patch

import pytest
from pydantic import SecretStr

from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.source.elastic_search_common import (
    ElasticsearchConnectionConfig,
)
from datahub.masking.secret_registry import SecretRegistry


def test_api_key_pair_is_stored_as_its_encoded_token():
    config = ElasticsearchConnectionConfig(api_key=["my-id", "my-secret"])
    assert isinstance(config.api_key, SecretStr)
    assert (
        config.api_key.get_secret_value()
        == base64.b64encode(b"my-id:my-secret").decode()
    )


def test_api_key_is_masked() -> None:
    for api_key in (["my-id", "my-secret"], "encoded-token"):
        config = ElasticsearchConnectionConfig(api_key=api_key)
        assert isinstance(config.api_key, SecretStr)
        token = config.api_key.get_secret_value()
        assert token not in repr(config)
        assert token not in str(config.model_dump_redacted())
        assert token in SecretRegistry.get_instance().get_all_secrets()
    # The raw key of a pair is what a quoted recipe would show, so it is masked too.
    assert "my-secret" in SecretRegistry.get_instance().get_all_secrets()


def test_http_auth_pairs_username_with_password():
    config = ElasticsearchConnectionConfig(username="u", password="p")
    assert config.http_auth == ("u", "p")


def test_http_auth_defaults_blank_password():
    assert ElasticsearchConnectionConfig(username="u").http_auth == ("u", "")


def test_host_validator_accepts_protocol_and_comma_separated():
    config = ElasticsearchConnectionConfig(
        host="https://a.internal:9200/,b.internal:9200"
    )
    assert config.host == "https://a.internal:9200/,b.internal:9200"


def test_host_validator_rejects_invalid_port():
    with pytest.raises(ValueError):
        ElasticsearchConnectionConfig(host="a.internal:not-a-port")


@pytest.mark.parametrize(
    "basic_auth",
    [{"username": "u", "password": "p"}, {"username": "u"}, {"password": "p"}],
)
def test_api_key_and_basic_auth_are_mutually_exclusive(basic_auth):
    with pytest.raises(ValueError, match="exactly one authentication method"):
        ElasticsearchConnectionConfig(api_key="token", **basic_auth)


def test_malformed_api_key_list_is_rejected():
    with pytest.raises(ValueError, match=r"\[id, api_key\]"):
        ElasticsearchConnectionConfig(api_key=["only-one"])


def test_aws_config_requires_tls_and_region():
    with pytest.raises(ValueError, match="aws_region"):
        ElasticsearchConnectionConfig(
            use_ssl=True, verify_certs=True, aws_config={"aws_profile": "p"}
        )
    with pytest.raises(ValueError, match="use_ssl"):
        ElasticsearchConnectionConfig(aws_config={"aws_region": "us-east-1"})


def test_get_client_forwards_connection_settings_and_extra_kwargs():
    config = ElasticsearchConnectionConfig(
        host="es.internal:9200", username="u", password="p", use_ssl=True
    )
    with patch(
        "datahub.ingestion.source.elastic_search_common.OpenSearch"
    ) as mock_opensearch:
        config.get_client(SourceReport(), timeout=30)

    args, kwargs = mock_opensearch.call_args
    assert args == (["es.internal:9200"],)
    assert kwargs["http_auth"] == ("u", "p")
    assert kwargs["use_ssl"] is True
    assert kwargs["timeout"] == 30
    # No api_key configured, so no Authorization header is injected.
    assert "headers" not in kwargs


def test_get_client_sends_encoded_api_key_unchanged_and_keeps_headers():
    config = ElasticsearchConnectionConfig(
        host="es.internal:9200", api_key="already-encoded"
    )
    with patch(
        "datahub.ingestion.source.elastic_search_common.OpenSearch"
    ) as mock_opensearch:
        config.get_client(SourceReport(), headers={"X-Opaque-Id": "datahub"})

    assert mock_opensearch.call_args.kwargs["headers"] == {
        "X-Opaque-Id": "datahub",
        "Authorization": "ApiKey already-encoded",
    }


def test_get_client_passes_comma_separated_hosts_as_a_list():
    config = ElasticsearchConnectionConfig(
        host="https://a.internal:9200,b.internal:9200"
    )
    with patch(
        "datahub.ingestion.source.elastic_search_common.OpenSearch"
    ) as mock_opensearch:
        config.get_client(SourceReport())

    assert mock_opensearch.call_args.args == (
        ["https://a.internal:9200", "b.internal:9200"],
    )
