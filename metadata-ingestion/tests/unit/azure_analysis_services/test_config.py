import pytest
from pydantic import ValidationError

from datahub.ingestion.source.azure_analysis_services import constants
from datahub.ingestion.source.azure_analysis_services.config import (
    AasAuthType,
    AzureAnalysisServicesConfig,
)
from datahub.ingestion.source.azure_analysis_services.endpoint import parse_endpoint

_ASAZURE = "asazure://westeurope.asazure.windows.net/myserver"
_POWERBI = "powerbi://api.powerbi.com/v1.0/myorg/salesws"


def _service_principal(**overrides):
    base = {
        "server": _ASAZURE,
        "auth_type": AasAuthType.SERVICE_PRINCIPAL,
        "tenant_id": "t",
        "client_id": "c",
        "client_secret": "s",
    }
    base.update(overrides)
    return base


def test_service_principal_requires_credentials():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            {"server": _ASAZURE, "auth_type": AasAuthType.SERVICE_PRINCIPAL}
        )


def test_service_principal_valid():
    config = AzureAnalysisServicesConfig.model_validate(_service_principal())
    assert config.platform == constants.PLATFORM_AAS
    assert config.client_id == "c"
    assert config.convert_urns_to_lowercase is False


def test_semantic_model_is_off_by_default():
    config = AzureAnalysisServicesConfig.model_validate(_service_principal())
    assert config.emit_semantic_model.enabled is False
    assert config.emit_semantic_model.ingest_hidden_metrics.enabled is False


def test_hidden_metrics_are_off_by_default():
    hidden = AzureAnalysisServicesConfig.model_validate(
        _service_principal()
    ).emit_semantic_model.ingest_hidden_metrics
    assert hidden.enabled is False
    assert hidden.tag_hidden_metrics is False
    assert hidden.hidden_metric_tag == "hidden_metric"


def test_disabled_hidden_metrics_accepts_tagging_options():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(
            emit_semantic_model={
                "ingest_hidden_metrics": {"enabled": False, "tag_hidden_metrics": True},
            },
        )
    )
    hidden = config.emit_semantic_model.ingest_hidden_metrics
    assert hidden.enabled is False
    assert hidden.tag_hidden_metrics is True


def test_tagging_hidden_metrics_requires_ingestion_and_a_name():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(
                emit_semantic_model={
                    "ingest_hidden_metrics": {
                        "enabled": True,
                        "tag_hidden_metrics": True,
                        "hidden_metric_tag": "  ",
                    },
                },
            )
        )

    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(
            emit_semantic_model={
                "enabled": True,
                "ingest_hidden_metrics": {
                    "enabled": True,
                    "tag_hidden_metrics": True,
                    "hidden_metric_tag": "Internal",
                },
            },
        )
    )
    hidden = config.emit_semantic_model.ingest_hidden_metrics
    assert config.emit_semantic_model.enabled is True
    assert hidden.enabled is True
    assert hidden.hidden_metric_tag == "Internal"


def test_convert_urns_to_lowercase_is_accepted():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(convert_urns_to_lowercase=True)
    )
    assert config.convert_urns_to_lowercase is True


def test_username_password_requires_fields():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            {
                "server": _ASAZURE,
                "auth_type": AasAuthType.USERNAME_PASSWORD,
                "client_id": "c",
            }
        )


def test_username_password_requires_tenant_id():
    with pytest.raises(ValidationError, match="tenant_id"):
        AzureAnalysisServicesConfig.model_validate(
            {
                "server": _ASAZURE,
                "auth_type": AasAuthType.USERNAME_PASSWORD,
                "client_id": "c",
                "username": "user@example.com",
                "password": "p",
            }
        )


def test_device_code_requires_client_id():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            {"server": _ASAZURE, "auth_type": AasAuthType.DEVICE_CODE}
        )


def test_interactive_requires_client_id():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            {"server": _ASAZURE, "auth_type": AasAuthType.INTERACTIVE}
        )


def test_valid_server_endpoints_accepted():
    for server in (_ASAZURE, _POWERBI):
        config = AzureAnalysisServicesConfig.model_validate(
            _service_principal(server=server)
        )
        assert config.server == server


def test_invalid_server_rejected():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(_service_principal(server="ftp://x"))


def test_mixed_case_scheme_normalized_to_lowercase():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(server="PowerBI://api.powerbi.com/v1.0/myorg/salesws")
    )
    assert config.server == "powerbi://api.powerbi.com/v1.0/myorg/salesws"


@pytest.mark.parametrize(
    "server",
    [
        f"{_ASAZURE}/extra",
        f"{_ASAZURE}?foo=bar",
    ],
)
def test_server_with_trailing_suffix_rejected(server):
    # fullmatch means a trailing path/query must be rejected, not silently
    # accepted by matching only the valid prefix.
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(_service_principal(server=server))


def test_platform_powerbi_with_powerbi_endpoint_ok():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(server=_POWERBI, platform=constants.PLATFORM_POWERBI)
    )
    assert config.platform == constants.PLATFORM_POWERBI


def test_platform_powerbi_with_asazure_endpoint_rejected():
    # powerbi URNs only merge against a Power BI Premium XMLA endpoint; pairing
    # the powerbi platform with an asazure endpoint is a misconfiguration.
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(server=_ASAZURE, platform=constants.PLATFORM_POWERBI)
        )


def test_unknown_platform_value_rejected():
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(platform="azure-analysis-service")
        )


def test_empty_secret_rejected():
    with pytest.raises(ValidationError, match="client_secret"):
        AzureAnalysisServicesConfig.model_validate(_service_principal(client_secret=""))


def test_case_insensitive_duplicate_server_keys_rejected():
    with pytest.raises(ValidationError, match="case-insensitive duplicate"):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(
                server_to_platform_instance={
                    "EDWPSFN": {"platform_instance": "a"},
                    "edwpsfn": {"platform_instance": "b"},
                }
            )
        )


def test_athena_override_unknown_platform_rejected():
    with pytest.raises(ValidationError, match="not a recognized DataHub platform"):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(
                athena_table_platform_override=[
                    {"database": "db", "table": "t", "platform": "mysqll"}
                ]
            )
        )


def test_dsn_to_database_schema_is_normalised():
    # The shared M-Query engine splits these values without re-checking them.
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(dsn_to_database_schema={"my_dsn": " db . sch "})
    )
    assert config.dsn_to_database_schema == {"my_dsn": "db.sch"}


@pytest.mark.parametrize("value", ["a.b.c", "db.", " "])
def test_dsn_to_database_schema_malformed_rejected(value):
    with pytest.raises(ValidationError, match="dsn_to_database_schema"):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(dsn_to_database_schema={"my_dsn": value})
        )


def test_dsn_keys_naming_same_dsn_with_different_values_rejected():
    with pytest.raises(ValidationError, match="same DSN"):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(
                dsn_to_platform_name={"My_DSN": "snowflake", "{my_dsn}": "postgres"}
            )
        )


@pytest.mark.parametrize(
    "server",
    [
        # A region that is not a DNS label once sent the token to 127.0.0.1.
        "asazure://2130706433:80#.asazure.windows.net/srv",
        "asazure://attacker.example/x.asazure.windows.net/srv",
        "asazure://westeurope.asazure.windows.net.attacker.example/srv",
        "powerbi://api.powerbi.com.attacker.example/v1.0/myorg/ws",
    ],
)
def test_server_pointing_outside_azure_rejected(server):
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(_service_principal(server=server))


@pytest.mark.parametrize(
    "server",
    [
        "powerbi://api.powerbigov.us/v1.0/myorg/salesws",
        "powerbi://api.powerbi.com/v1.0/contoso.onmicrosoft.com/salesws",
        "powerbi://api.powerbi.com/v1.0/11111111-1111-1111-1111-111111111111/salesws",
    ],
)
def test_gcc_and_tenant_qualified_servers_accepted(server):
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(server=server)
    )
    assert config.server == server


@pytest.mark.parametrize(
    "server",
    [
        "asazure://chinanorth.asazure.chinacloudapi.cn/myserver",
        "powerbi://api.powerbi.cn/v1.0/myorg/salesws",
    ],
)
def test_unsupported_cloud_rejected(server):
    # Only the clouds the Power BI connector supports are accepted; a host
    # outside them must never receive the bearer token.
    with pytest.raises(ValidationError):
        AzureAnalysisServicesConfig.model_validate(_service_principal(server=server))


def test_server_is_normalised():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(server=f"  {_POWERBI}/ ")
    )
    assert config.server == _POWERBI


def test_encoded_workspace_name_is_decoded():
    endpoint = parse_endpoint("powerbi://api.powerbi.com/v1.0/myorg/My%20Workspace")
    assert endpoint.server_name == "My Workspace"
    assert endpoint.xmla_url == "https://api.powerbi.com/v1.0/myorg/My%20Workspace"
    assert (
        parse_endpoint("powerbi://api.powerbi.com/v1.0/myorg/My Workspace").server_name
        == "My Workspace"
    )


@pytest.mark.parametrize("field", ["tenant_id", "client_id", "client_secret"])
def test_whitespace_only_credentials_rejected(field):
    with pytest.raises(ValidationError, match=field):
        AzureAnalysisServicesConfig.model_validate(_service_principal(**{field: "  "}))


def test_credential_identifiers_are_stripped():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(tenant_id=" t ", client_id=" c ")
    )
    assert (config.tenant_id, config.client_id) == ("t", "c")


def test_hidden_metric_tag_is_stripped():
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(
            emit_semantic_model={
                "enabled": True,
                "ingest_hidden_metrics": {
                    "enabled": True,
                    "tag_hidden_metrics": True,
                    "hidden_metric_tag": " Internal ",
                },
            },
        )
    )
    assert config.emit_semantic_model.ingest_hidden_metrics.hidden_metric_tag == (
        "Internal"
    )


def test_external_query_mapping_requires_lineage_flags():
    mapping = {
        "my-project.us.my-connection": {"platform": "postgres"},
    }
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(bigquery_external_query_connection_to_platform=mapping)
    )
    assert config.bigquery_external_query_connection_to_platform
    with pytest.raises(ValidationError, match="native_query_parsing"):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(
                bigquery_external_query_connection_to_platform=mapping,
                native_query_parsing=False,
            )
        )


def test_workspace_prefix_requires_powerbi_platform():
    with pytest.raises(ValidationError, match="include_workspace_name_in_dataset_urn"):
        AzureAnalysisServicesConfig.model_validate(
            _service_principal(
                server=_POWERBI, include_workspace_name_in_dataset_urn=True
            )
        )
    config = AzureAnalysisServicesConfig.model_validate(
        _service_principal(
            server=_POWERBI,
            platform=constants.PLATFORM_POWERBI,
            include_workspace_name_in_dataset_urn=True,
        )
    )
    assert config.include_workspace_name_in_dataset_urn is True


def test_shared_credential_needs_no_connector_auth_fields():
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": _ASAZURE,
            "credential": {"authentication_method": "managed_identity"},
        }
    )
    assert config.credential is not None
    assert config.client_id is None


@pytest.mark.parametrize(
    "extra",
    [{"client_id": "c"}, {"auth_type": AasAuthType.DEVICE_CODE}],
)
def test_shared_credential_rejects_connector_auth_fields(extra):
    with pytest.raises(ValidationError, match="credential cannot be combined"):
        AzureAnalysisServicesConfig.model_validate(
            {
                "server": _ASAZURE,
                "credential": {"authentication_method": "cli"},
                **extra,
            }
        )


def test_shared_credential_ignores_blank_and_default_auth_fields():
    # Recipe templates and the UI form write these keys even when unused.
    config = AzureAnalysisServicesConfig.model_validate(
        {
            "server": _ASAZURE,
            "credential": {"authentication_method": "managed_identity"},
            "auth_type": AasAuthType.SERVICE_PRINCIPAL,
            "tenant_id": None,
            "client_secret": "  ",
            "password": "",
        }
    )
    assert config.credential is not None
