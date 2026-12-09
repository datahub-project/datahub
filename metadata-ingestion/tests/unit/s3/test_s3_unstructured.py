from typing import Dict, List

import pytest
from mypy_boto3_s3 import S3Client

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.aws.s3_object_lister import S3ObjectLister
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    StoreAccessError,
    StoredFolder,
    StoredObject,
    StoreErrorKind,
)
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DatasetPropertiesClass,
)
from tests.unit.s3.conftest import AWS_CONFIG, make_s3_source

pytestmark = pytest.mark.usefixtures("s3")

BUCKET = "docs"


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
    s3_client.put_object(Bucket=BUCKET, Key="filings/2025/", Body=b"")
    s3_client.put_object(Bucket=BUCKET, Key="filings/2025/10-K.pdf", Body=b"10k")
    s3_client.put_object(Bucket=BUCKET, Key="filings/a/b/too_deep.pdf", Body=b"x")
    s3_client.put_object(Bucket=BUCKET, Key="research/note.pdf", Body=b"x")
    return s3_client


def test_lister_maps_objects_and_folder_markers(seeded: S3Client) -> None:
    lister = S3ObjectLister(seeded)

    entries = list(lister.list_entries(f"s3://{BUCKET}/filings/"))
    folders = [entry for entry in entries if isinstance(entry, StoredFolder)]
    report = next(
        e
        for e in entries
        if isinstance(e, StoredObject) and e.key == "filings/report.pdf"
    )

    assert folders == [
        StoredFolder(uri=f"s3://{BUCKET}/filings/2025/", key="filings/2025")
    ]
    assert report.uri == f"s3://{BUCKET}/filings/report.pdf"
    assert report.size == 3 and report.etag
    # The listing has no content type; with_details adds it with a HEAD request.
    assert report.content_type is None
    detailed = lister.with_details(report)
    assert detailed.content_type == "application/pdf"
    assert detailed.content_language == "en"


def test_lister_child_folders_and_single_object(seeded: S3Client) -> None:
    lister = S3ObjectLister(seeded, scheme="gs://")

    assert sorted(lister.list_child_folders(f"s3://{BUCKET}/")) == [
        f"gs://{BUCKET}/filings/",
        f"gs://{BUCKET}/research/",
    ]
    obj = lister.get_object(f"gs://{BUCKET}/filings/report.pdf")
    assert obj is not None and obj.uri == f"gs://{BUCKET}/filings/report.pdf"
    assert lister.get_object(f"gs://{BUCKET}/filings/missing.pdf") is None


def test_lister_reports_a_missing_bucket(s3_client: S3Client) -> None:
    with pytest.raises(StoreAccessError) as raised:
        list(S3ObjectLister(s3_client).list_entries("s3://no-such-bucket/x/"))

    assert raised.value.kind == StoreErrorKind.NOT_FOUND


def _by_aspect(wus: List[MetadataWorkUnit], aspect_type: type) -> Dict[str, object]:
    return {
        wu.get_urn(): wu.metadata.aspect  # type: ignore[union-attr]
        for wu in wus
        if isinstance(getattr(wu.metadata, "aspect", None), aspect_type)
    }


def test_s3_source_catalogs_unstructured_files(seeded: S3Client) -> None:
    source = make_s3_source(
        {
            "include": f"s3://{BUCKET}/*/",
            "exclude": [f"s3://{BUCKET}/research/**"],
            "unstructured": {"enabled": True, "max_depth": 1},
        },
        aws_config=AWS_CONFIG,
    )

    wus = list(source.get_workunits_internal())

    datasets = _by_aspect(wus, DatasetPropertiesClass)
    assert sorted(urn.split(",")[1] for urn in datasets) == [
        "docs/filings/2025/10-K.pdf",
        "docs/filings/memo.docx",
        "docs/filings/report.pdf",
    ]
    report = next(p for p in datasets.values() if p.name == "report.pdf")  # type: ignore[attr-defined]
    assert report.customProperties["mime_type"] == "application/pdf"  # type: ignore[attr-defined]
    assert report.externalUrl.startswith("https://s3.console.aws.amazon.com/")  # type: ignore[attr-defined]
    folders = {
        p.name: p.customProperties  # type: ignore[attr-defined]
        for p in _by_aspect(wus, ContainerPropertiesClass).values()
    }
    assert folders["filings"]["number_of_files"] == "3"
    assert folders["filings"]["files_beyond_max_depth"] == "1"
    # research/ matches the include, but every file in it is excluded, so it is
    # reported as empty rather than cataloged.
    assert "research" not in folders
    assert source.report.unstructured_corpora_scanned == 2
    assert source.report.unstructured_paths_excluded == 1
