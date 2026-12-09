from typing import Any, Dict, Iterator, List, Optional

import boto3
import pytest
from moto import mock_aws

from datahub.ingestion.agent.filter_check import check_filters
from datahub.ingestion.agent.probe_methods import run_probe_method
from tests.test_helpers.object_store_probe_helpers import recording_s3_operations

AWS: Dict[str, object] = {
    "aws_access_key_id": "id",
    "aws_secret_access_key": "secret",
    "aws_region": "us-east-1",
}
KEYS = [
    "docs/filings/report.pdf",
    "docs/filings/.hidden.pdf",
    "docs/filings/2025/10-K.pdf",
    "docs/filings/a/b/too_deep.pdf",
    "docs/research/n1.pdf",
    "docs/research/n2.pdf",
    "docs/research/n3.pdf",
]


def _recipe(include: str, **unstructured: Any) -> Dict[str, object]:
    return {
        "path_specs": [
            {"include": include, "unstructured": {"enabled": True, **unstructured}}
        ],
        "aws_config": AWS,
    }


@pytest.fixture
def bucket() -> Iterator[None]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="lake")
        for key in KEYS:
            client.put_object(Bucket="lake", Key=key, Body=b"x")
        yield


def _datasets(recipe: Dict[str, object]) -> List[Dict[str, str]]:
    result = run_probe_method("s3", recipe, "datasets", {"limit": "100"})
    assert not result.failures
    assert isinstance(result.result, list)
    return result.result


@pytest.mark.parametrize(
    "include, unstructured, expected",
    [
        (
            "s3://lake/docs/*/",
            {"max_depth": 1},
            [
                "s3://lake/docs/filings/2025/10-K.pdf",
                "s3://lake/docs/filings/report.pdf",
                "s3://lake/docs/research/n1.pdf",
                "s3://lake/docs/research/n2.pdf",
                "s3://lake/docs/research/n3.pdf",
            ],
        ),
        (
            "s3://lake/docs/research/",
            {"max_objects": 2, "sampling": {"strategy": "first_n"}},
            ["s3://lake/docs/research/n1.pdf", "s3://lake/docs/research/n2.pdf"],
        ),
        (
            "s3://lake/docs/filings/report.pdf",
            {},
            ["s3://lake/docs/filings/report.pdf"],
        ),
        ("s3://lake/docs/*/report.pdf", {}, ["s3://lake/docs/filings/report.pdf"]),
        ("s3://lake/missing/", {}, []),
    ],
)
def test_datasets_lists_the_files_ingestion_catalogs(
    bucket: None, include: str, unstructured: Dict[str, Any], expected: List[str]
) -> None:
    rows = _datasets(_recipe(include, **unstructured))

    assert [row["name"] for row in rows] == expected


def test_sampled_folders_are_marked(bucket: None) -> None:
    rows = _datasets(_recipe("s3://lake/docs/research/", max_objects=2))

    assert {row["sampled"] for row in rows} == {"true"}
    assert {row["folder"] for row in rows} == {"s3://lake/docs/research/"}


def test_path_spec_folders_lists_the_matched_folders(bucket: None) -> None:
    result = run_probe_method(
        "s3", _recipe("s3://lake/docs/*/"), "path_spec_folders", {}
    )

    assert result.result == ["s3://lake/docs/filings", "s3://lake/docs/research"]


def test_the_preview_only_lists(bucket: None) -> None:
    with recording_s3_operations() as operations:
        _datasets(_recipe("s3://lake/docs/*/"))
        _datasets(_recipe("s3://lake/docs/filings/report.pdf"))

    assert set(operations) <= {"ListObjectsV2"}


@pytest.mark.parametrize(
    "name, kind, excluded_by",
    [
        ("s3://lake/docs/filings/report.pdf", "Table", None),
        ("s3://lake/docs/filings/a/b/too_deep.pdf", "Table", "unstructured.max_depth"),
        ("s3://lake/docs/filings/.hidden.pdf", "Table", "include_hidden_folders"),
        ("s3://lake/other/x.pdf", "Table", "path_specs"),
        ("s3://lake/docs/filings", "Folder", None),
        ("s3://lake/docs", "Folder", None),
        ("s3://lake/docs/filings/a/b", "Folder", "unstructured.max_depth"),
    ],
)
def test_filter_judges_unstructured_names(
    name: str, kind: str, excluded_by: Optional[str]
) -> None:
    result = check_filters(
        source_type="s3",
        config_dict=_recipe("s3://lake/docs/*/", max_depth=1),
        kind=kind,
        parent_path=[],
        names=[name],
    )

    (verdict,) = result.results
    assert verdict.included is (excluded_by is None)
    if excluded_by is not None:
        assert excluded_by in (verdict.excluded_by or "")
