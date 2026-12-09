from typing import Any, Dict, Type

import pytest

from datahub.configuration.common import ConfigModel
from datahub.ingestion.source.abs.config import DataLakeSourceConfig as AbsConfig
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.gcs.gcs_source import (
    GCSSourceConfig,
    equivalent_s3_path_specs,
)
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
def test_s3_and_gcs_accept_unstructured_path_specs(
    config_class: Type[ConfigModel], include: str, extra: Dict[str, Any]
) -> None:
    config_class.model_validate(
        {
            "path_specs": [{"include": include, "unstructured": {"enabled": True}}],
            **extra,
        }
    )


def test_gcs_keeps_unstructured_when_rewriting_path_specs() -> None:
    spec = _spec("gs://bucket/filings/", unstructured={"enabled": True, "max_depth": 3})

    (s3_spec,) = equivalent_s3_path_specs([spec])

    assert s3_spec.include == "s3://bucket/filings/"
    assert s3_spec.unstructured.enabled and s3_spec.unstructured.max_depth == 3
