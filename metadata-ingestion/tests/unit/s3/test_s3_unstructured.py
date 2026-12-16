from typing import Any, Dict, List, Type, TypeVar
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError
from mypy_boto3_s3 import S3Client

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws.s3_object_lister import S3ObjectLister
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    StoredFolder,
    StoredObject,
    StoreErrorKind,
)
from datahub.ingestion.source.s3.config import DataLakeSourceConfig
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DatasetPropertiesClass,
)
from tests.unit.s3.conftest import AWS_CONFIG, make_s3_source

pytestmark = pytest.mark.usefixtures("s3")

BUCKET = "docs"
A = TypeVar("A")


@pytest.fixture
def seeded(s3_client: S3Client) -> S3Client:
    s3_client.create_bucket(Bucket=BUCKET)
    s3_client.put_object(
        Bucket=BUCKET,
        Key="filings/report.pdf",
        Body=b"pdf",
        ContentType="application/pdf",
        ContentLanguage="en",
    )
    s3_client.put_object(Bucket=BUCKET, Key="filings/memo.docx", Body=b"doc")
    s3_client.put_object(Bucket=BUCKET, Key="filings/report (1).pdf", Body=b"x")
    s3_client.put_object(Bucket=BUCKET, Key="filings/Été,2025.PDF", Body=b"x")
    s3_client.put_object(Bucket=BUCKET, Key="filings/empty.txt", Body=b"")
    s3_client.put_object(Bucket=BUCKET, Key="filings/2025/", Body=b"")
    s3_client.put_object(Bucket=BUCKET, Key="filings/2025/10-K.pdf", Body=b"10k")
    s3_client.put_object(Bucket=BUCKET, Key="filings/a/b/too_deep.pdf", Body=b"x")
    s3_client.put_object(Bucket=BUCKET, Key="research/note.pdf", Body=b"x")
    return s3_client


def _objects(lister: S3ObjectLister, uri: str) -> Dict[str, StoredObject]:
    return {
        entry.key: entry
        for entry in lister.list_entries(uri)
        if isinstance(entry, StoredObject)
    }


def test_lister_maps_objects_and_folder_markers(seeded: S3Client) -> None:
    lister = S3ObjectLister(seeded)

    entries = list(lister.list_entries(f"s3://{BUCKET}/filings/"))
    report = _objects(lister, f"s3://{BUCKET}/filings/")["filings/report.pdf"]

    assert [e for e in entries if isinstance(e, StoredFolder)] == [
        StoredFolder(uri=f"s3://{BUCKET}/filings/2025/", key="filings/2025")
    ]
    assert report.size == 3 and report.etag
    # The listing has no content type; with_details reads it with HeadObject.
    assert report.content_type is None
    detailed = lister.with_details(report)
    assert (detailed.content_type, detailed.content_language) == (
        "application/pdf",
        "en",
    )
    assert detailed.version_id is None


def test_versioned_bucket_reports_version_ids(s3_client: S3Client) -> None:
    s3_client.create_bucket(Bucket="versioned")
    s3_client.put_bucket_versioning(
        Bucket="versioned", VersioningConfiguration={"Status": "Enabled"}
    )
    s3_client.put_object(Bucket="versioned", Key="a.pdf", Body=b"1")

    obj = S3ObjectLister(s3_client).get_object("s3://versioned/a.pdf")

    assert obj is not None and obj.version_id


@pytest.mark.parametrize(
    "scheme, uri, found",
    [
        ("gs://", f"gs://{BUCKET}/filings/report.pdf", True),
        ("s3://", f"s3://{BUCKET}/filings/report (1).pdf", True),
        ("s3://", f"s3://{BUCKET}/filings/missing.pdf", False),
        ("s3://", f"s3://{BUCKET}/filings/", False),
        ("s3://", f"s3://{BUCKET}/filings/2025/", False),
    ],
)
def test_get_object(seeded: S3Client, scheme: str, uri: str, found: bool) -> None:
    obj = S3ObjectLister(seeded, scheme=scheme).get_object(uri)

    assert (obj.uri if obj else None) == (uri if found else None)


def test_child_folders_keep_the_scheme(seeded: S3Client) -> None:
    lister = S3ObjectLister(seeded, scheme="gs://")

    assert sorted(lister.list_child_folders(f"gs://{BUCKET}/")) == [
        f"gs://{BUCKET}/filings/",
        f"gs://{BUCKET}/research/",
    ]


@pytest.mark.parametrize(
    "code, kind",
    [
        ("NoSuchBucket", StoreErrorKind.NOT_FOUND),
        ("AccessDenied", StoreErrorKind.ACCESS_DENIED),
        ("SlowDown", StoreErrorKind.OTHER),
    ],
)
def test_listing_errors_are_classified(code: str, kind: StoreErrorKind) -> None:
    client = MagicMock()
    client.get_paginator.return_value.paginate.side_effect = ClientError(
        {"Error": {"Code": code, "Message": code}}, "ListObjectsV2"
    )

    with pytest.raises(StoreAccessError) as raised:
        list(S3ObjectLister(client).list_entries("s3://bucket/x/"))

    assert raised.value.kind == kind


def _by_aspect(wus: List[MetadataWorkUnit], aspect_type: Type[A]) -> Dict[str, A]:
    found: Dict[str, A] = {}
    for wu in wus:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, aspect_type):
            found[wu.get_urn()] = aspect
    return found


def _ingest(path_spec: Dict[str, Any], **config: Any) -> tuple:
    source = make_s3_source(path_spec, aws_config=AWS_CONFIG, **config)
    wus = list(source.get_workunits_internal())
    return source, wus


def test_s3_source_catalogs_unstructured_files(seeded: S3Client) -> None:
    source, wus = _ingest(
        {
            "include": f"s3://{BUCKET}/*/",
            "exclude": [f"s3://{BUCKET}/research/**"],
            "unstructured": {"enabled": True, "max_depth": 1},
        }
    )

    datasets = _by_aspect(wus, DatasetPropertiesClass)
    assert sorted(p.name or "" for p in datasets.values()) == [
        "10-K.pdf",
        "empty.txt",
        "memo.docx",
        "report (1).pdf",
        "report.pdf",
        "Été,2025.PDF",
    ]
    report = next(p for p in datasets.values() if p.name == "report.pdf")
    assert report.customProperties["mime_type"] == "application/pdf"
    assert report.externalUrl is not None
    assert report.externalUrl.startswith("https://s3.console.aws.amazon.com/")
    folders = {
        p.name: p.customProperties
        for p in _by_aspect(wus, ContainerPropertiesClass).values()
        if "number_of_files" in p.customProperties
    }
    assert folders["filings"]["number_of_files"] == "6"
    assert folders["filings"]["files_beyond_max_depth"] == "1"
    # research/ matches the include but every file in it is excluded.
    assert "research" not in folders
    assert source.report.unstructured_paths_excluded == 1


def test_lowercase_urns(seeded: S3Client) -> None:
    _, wus = _ingest(
        {
            "include": f"s3://{BUCKET}/filings/2025/10-K.pdf",
            "unstructured": {"enabled": True},
        },
        convert_urns_to_lowercase=True,
    )

    (urn,) = _by_aspect(wus, DatasetPropertiesClass)
    assert "docs/filings/2025/10-k.pdf" in urn


def test_a_denied_detail_request_keeps_the_file(
    seeded: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    def denied(self: S3ObjectLister, uri: str) -> None:
        raise StoreAccessError(StoreErrorKind.ACCESS_DENIED, uri, "denied")

    monkeypatch.setattr(S3ObjectLister, "_head", denied)
    source, wus = _ingest(
        {"include": f"s3://{BUCKET}/research/", "unstructured": {"enabled": True}}
    )

    assert [p.name for p in _by_aspect(wus, DatasetPropertiesClass).values()] == [
        "note.pdf"
    ]
    assert [w.title for w in source.report.warnings] == [
        "Unstructured file details could not be read"
    ]


@pytest.mark.parametrize("include", ["file:///data/docs/", "/data/docs/"])
def test_local_paths_are_rejected(include: str) -> None:
    with pytest.raises(ValueError, match="Not an object store URI"):
        DataLakeSourceConfig.model_validate(
            {"path_specs": [{"include": include, "unstructured": {"enabled": True}}]}
        )


def test_unstructured_path_specs_cannot_span_accounts() -> None:
    # aws_accounts needs a bucket wildcard, which unstructured paths reject.
    with pytest.raises(ValueError):
        DataLakeSourceConfig.model_validate(
            {
                "path_specs": [
                    {"include": "s3://*/filings/", "unstructured": {"enabled": True}}
                ],
                "aws_accounts": [{"aws_role": "arn:aws:iam::111111111111:role/r"}],
            }
        )


def test_an_escaped_bracket_excludes_only_that_file(s3_client: S3Client) -> None:
    s3_client.create_bucket(Bucket="brackets")
    for key in ("docs/file[1].pdf", "docs/file1.pdf"):
        s3_client.put_object(Bucket="brackets", Key=key, Body=b"x")

    _, wus = _ingest(
        {
            "include": "s3://brackets/docs/",
            "exclude": ["s3://brackets/docs/file[[]1].pdf"],
            "unstructured": {"enabled": True},
        }
    )

    assert [p.name for p in _by_aspect(wus, DatasetPropertiesClass).values()] == [
        "file1.pdf"
    ]
