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


def test_folder_and_file_includes_are_accepted() -> None:
    assert _spec(ABS_FOLDER).unstructured.max_objects == 500
    # Any extension: the include check for tabular types does not apply.
    _spec("https://acct.blob.core.windows.net/raw/filings/report.pdf")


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
    with pytest.raises(ValueError):
        _spec(ABS_FOLDER, **fields)


def test_disabled_path_specs_validate_as_before() -> None:
    spec = PathSpec.model_validate(
        {"include": "s3://bucket/{table}/*.csv", "unstructured": {"enabled": False}}
    )
    assert spec.table_name == "{table}"


def test_abs_source_accepts_unstructured_path_specs() -> None:
    AbsConfig.model_validate(
        {
            "path_specs": [{"include": ABS_FOLDER, "unstructured": {"enabled": True}}],
            "azure_config": {
                "account_name": "acct",
                "container_name": "raw",
                "token_authentication": "default",
            },
        }
    )


@pytest.mark.parametrize(
    "config_class, include, extra",
    [
        (S3Config, "s3://bucket/filings/", {}),
        (
            GCSSourceConfig,
            "gs://bucket/filings/",
            {"auth_type": "workload_identity"},
        ),
    ],
)
def test_s3_and_gcs_reject_unstructured_path_specs(
    config_class: Type[ConfigModel], include: str, extra: Dict[str, Any]
) -> None:
    with pytest.raises(ValueError, match="not supported by this source yet"):
        config_class.model_validate(
            {
                "path_specs": [{"include": include, "unstructured": {"enabled": True}}],
                **extra,
            }
        )
