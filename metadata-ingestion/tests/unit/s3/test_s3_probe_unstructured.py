from typing import Any, Dict, Iterator, List, Optional
from unittest import mock

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from datahub.ingestion.agent.filter_check import check_filters
from datahub.ingestion.agent.probe_methods import run_probe_method
from datahub.ingestion.agent.verdicts import ProbeConnectionError
from datahub.ingestion.source.aws.s3_object_lister import S3ObjectLister
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    StoreErrorKind,
)
from datahub.ingestion.source.data_lake_common.unstructured.verdict import (
    SAMPLING_WARNING,
)
from tests.test_helpers.object_store_probe_helpers import (
    client_error,
    recording_s3_operations,
)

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


_ARN_MESSAGE = "User: arn:aws:iam::123456789012:user/probe is not authorized"


def _raise_from(error: ClientError) -> StoreAccessError:
    try:
        raise StoreAccessError(
            StoreErrorKind.ACCESS_DENIED, "s3://lake/docs/", "raw"
        ) from error
    except StoreAccessError as wrapped:
        return wrapped


def test_a_denied_listing_is_a_scrubbed_failure(bucket: None) -> None:
    denied = _raise_from(client_error("AccessDenied", 403, message=_ARN_MESSAGE))
    with mock.patch.object(S3ObjectLister, "list_entries", side_effect=denied):
        result = run_probe_method(
            "s3", _recipe("s3://lake/docs/research/"), "datasets", {}
        )

    assert result.failures
    assert not any("123456789012" in f for f in result.failures)


def test_a_rejected_credential_is_a_connection_error(bucket: None) -> None:
    rejected = _raise_from(client_error("InvalidAccessKeyId", 403))
    with mock.patch.object(S3ObjectLister, "list_entries", side_effect=rejected):
        with pytest.raises(ProbeConnectionError):
            run_probe_method("s3", _recipe("s3://lake/docs/research/"), "datasets", {})


@pytest.mark.parametrize(
    "name, excluded_by",
    [
        ("s3://lake/docs/filings", None),
        ("s3://lake/docs/filings/2025", "path_specs"),
    ],
)
def test_a_one_file_include_only_includes_its_parent_folders(
    name: str, excluded_by: Optional[str]
) -> None:
    result = check_filters(
        source_type="s3",
        config_dict=_recipe("s3://lake/docs/*/report.pdf"),
        kind="Folder",
        parent_path=[],
        names=[name],
    )

    (verdict,) = result.results
    assert verdict.included is (excluded_by is None)


@pytest.mark.parametrize(
    "include, folder",
    [
        ("s3://lake/docs/.private/*/", "s3://lake/docs/.private"),
        ("s3://lake/.private/*/report.pdf", "s3://lake/.private"),
    ],
)
def test_hidden_parent_folders_are_excluded(include: str, folder: str) -> None:
    result = check_filters(
        source_type="s3",
        config_dict=_recipe(include),
        kind="Folder",
        parent_path=[],
        names=[folder],
    )

    (verdict,) = result.results
    assert not verdict.included
    assert "include_hidden_folders" in (verdict.excluded_by or "")


@pytest.mark.parametrize(
    "include, sampled",
    [
        ("s3://lake/docs/filings/", True),
        ("s3://lake/docs/filings/report.pdf", False),
        ("s3://lake/docs/*/report.pdf", False),
    ],
)
def test_only_files_in_listed_folders_warn_about_sampling(
    include: str, sampled: bool
) -> None:
    result = check_filters(
        source_type="s3",
        config_dict=_recipe(include),
        kind="Table",
        parent_path=[],
        names=["s3://lake/docs/filings/report.pdf"],
    )

    assert result.results[0].included
    assert any(SAMPLING_WARNING in w for w in result.warnings) is sampled


def test_preview_and_filter_read_excludes_like_ingestion(
    s3_client_brackets: None,
) -> None:
    recipe = _recipe("s3://brackets/docs/")
    recipe["path_specs"][0]["exclude"] = ["s3://brackets/docs/file[[]1].pdf"]  # type: ignore[index]

    rows = _datasets(recipe)
    verdicts = check_filters(
        source_type="s3",
        config_dict=recipe,
        kind="Table",
        parent_path=[],
        names=["s3://brackets/docs/file[1].pdf", "s3://brackets/docs/file1.pdf"],
    )

    assert [row["name"] for row in rows] == ["s3://brackets/docs/file1.pdf"]
    assert [v.included for v in verdicts.results] == [False, True]


@pytest.fixture
def s3_client_brackets() -> Iterator[None]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="brackets")
        for key in ("docs/file[1].pdf", "docs/file1.pdf"):
            client.put_object(Bucket="brackets", Key=key, Body=b"x")
        yield


LAKE_KEYS = ["finance/sales/part1.csv", "finance/sales/memo.docx", "finance/policy.pdf"]
LAKE_INCLUDE = "s3://lake2/finance/{table}/*.*"


@pytest.fixture
def lake() -> Iterator[None]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="lake2")
        for key in LAKE_KEYS:
            client.put_object(Bucket="lake2", Key=key, Body=b"a,b\n1,2\n")
        yield


def test_datasets_lists_tables_and_documents_of_one_spec(lake: None) -> None:
    rows = _datasets(_recipe(LAKE_INCLUDE))

    assert sorted(row["name"].rstrip("/") for row in rows) == [
        "s3://lake2/finance/policy.pdf",
        "s3://lake2/finance/sales",
        "s3://lake2/finance/sales/memo.docx",
    ]


@pytest.mark.parametrize(
    "name, kind, included",
    [
        ("s3://lake2/finance/sales", "Table", True),
        ("s3://lake2/finance/policy.pdf", "Table", True),
        ("s3://lake2/finance/sales/memo.docx", "Table", True),
        ("s3://lake2/finance/sales/part1.csv", "Table", False),
        ("s3://lake2/finance/sales", "Folder", True),
    ],
)
def test_filter_judges_tables_and_documents_of_one_spec(
    name: str, kind: str, included: bool
) -> None:
    result = check_filters(
        source_type="s3",
        config_dict=_recipe(LAKE_INCLUDE),
        kind=kind,
        parent_path=[],
        names=[name],
    )

    assert result.results[0].included is included
