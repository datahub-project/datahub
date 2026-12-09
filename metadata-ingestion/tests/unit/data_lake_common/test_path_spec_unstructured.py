from typing import Any, Dict, Type

import pytest

from datahub.configuration.common import ConfigModel
from datahub.ingestion.source.abs.config import DataLakeSourceConfig as AbsConfig
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.gcs.gcs_source import GCSSourceConfig
from datahub.ingestion.source.s3.config import DataLakeSourceConfig as S3Config

ABS_FOLDER = "https://acct.blob.core.windows.net/raw/filings/"


def _spec(include: str, **fields: Any) -> PathSpec:
    return PathSpec.model_validate(
        {"include": include, "unstructured": {"enabled": True}, **fields}
    )


@pytest.mark.parametrize(
    "include",
    [
        ABS_FOLDER,
        "https://acct.blob.core.windows.net/raw/filings/report.pdf",
        "s3://bucket/filings/*/",
        "gs://bucket/",
    ],
)
def test_folder_and_file_includes_are_accepted(include: str) -> None:
    assert _spec(include).unstructured.max_objects == 500


@pytest.mark.parametrize(
    "fields",
    [
        {"emit_folders_only": True},
        {"table_name": "x"},
        {"file_types": ["csv"]},
        {"default_extension": "csv"},
        {"extension_map": {"js": "json"}},
        {"tables_filter_pattern": {"deny": ["x"]}},
    ],
)
def test_table_fields_are_rejected(fields: Dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="not applicable when unstructured"):
        _spec(ABS_FOLDER, **fields)


def test_disabled_path_specs_validate_as_before() -> None:
    spec = PathSpec.model_validate(
        {"include": "s3://bucket/{table}/*.csv", "unstructured": {"enabled": False}}
    )
    assert spec.table_name == "{table}"


@pytest.mark.parametrize(
    "config_class, config",
    [
        (S3Config, {"path_specs": [{"include": "s3://bucket/filings/"}]}),
        (
            GCSSourceConfig,
            {
                "path_specs": [{"include": "gs://bucket/filings/"}],
                "auth_type": "workload_identity",
            },
        ),
    ],
)
def test_sources_reject_unstructured_until_wired(
    config_class: Type[ConfigModel], config: Dict[str, Any]
) -> None:
    for path_spec in config["path_specs"]:
        path_spec["unstructured"] = {"enabled": True}
    with pytest.raises(ValueError, match="not supported by this source yet"):
        config_class.model_validate(config)


@pytest.mark.parametrize(
    "include",
    [
        ABS_FOLDER,
        "abfss://raw@acct.dfs.core.windows.net/filings/*/",
        "abfss://raw@acct.dfs.core.windows.net/filings/report.pdf",
    ],
)
def test_abs_accepts_unstructured_path_specs_in_any_azure_form(include: str) -> None:
    config = AbsConfig.model_validate(
        {
            "path_specs": [{"include": include, "unstructured": {"enabled": True}}],
            "azure_config": {
                "account_name": "acct",
                "container_name": "raw",
                "token_authentication": "default",
            },
        }
    )
    assert config.platform == "abs"


def test_abs_table_path_specs_still_need_blob_https_uris() -> None:
    with pytest.raises(ValueError):
        AbsConfig.model_validate(
            {
                "platform": "abs",
                "path_specs": [
                    {"include": "abfss://raw@acct.dfs.core.windows.net/t/*.csv"}
                ],
                "azure_config": {
                    "account_name": "acct",
                    "container_name": "raw",
                    "account_key": "key",
                },
            }
        )


@pytest.mark.parametrize(
    "include",
    [
        "abfs://raw@acct.dfs.core.windows.net/filings/",
        "az://raw/filings/",
        "https://acct.dfs.core.windows.net/raw/filings/",
    ],
)
def test_abs_rejects_azure_forms_it_cannot_list(include: str) -> None:
    with pytest.raises(ValueError):
        AbsConfig.model_validate(
            {
                "path_specs": [{"include": include, "unstructured": {"enabled": True}}],
                "azure_config": {
                    "account_name": "acct",
                    "container_name": "raw",
                    "account_key": "key",
                },
            }
        )
