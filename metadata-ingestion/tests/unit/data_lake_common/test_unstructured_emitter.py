from datetime import datetime, timezone
from typing import Dict, List, Optional

import pytest

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
)
from datahub.ingestion.source.data_lake_common.unstructured.corpus import (
    CorpusScan,
    CorpusStats,
)
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.file_types import (
    ObjectType,
    classify_file,
)
from datahub.ingestion.source.data_lake_common.unstructured.objects import (
    StoredObject,
)
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DatasetPropertiesClass,
    SubTypesClass,
)


@pytest.mark.parametrize(
    "name, content_type, object_type, mime_type",
    [
        ("Report.PDF", None, ObjectType.DOCUMENT, "application/pdf"),
        ("deck.pptx", None, ObjectType.DOCUMENT, None),
        ("mail.msg", None, ObjectType.EMAIL, "application/vnd.ms-outlook"),
        ("call.m4a", None, ObjectType.AUDIO, "audio/mp4"),
        ("scan.tiff", "image/tiff", ObjectType.IMAGE, "image/tiff"),
        # A specific store content type wins; a generic one does not.
        ("data.bin", "application/x-custom", ObjectType.OTHER, "application/x-custom"),
        ("page.html", "application/octet-stream", ObjectType.WEB, "text/html"),
        ("noext", None, ObjectType.OTHER, None),
    ],
)
def test_classify_file(
    name: str,
    content_type: Optional[str],
    object_type: ObjectType,
    mime_type: Optional[str],
) -> None:
    file_type = classify_file(name, content_type)

    assert file_type.object_type == object_type
    if mime_type is not None or object_type == ObjectType.OTHER:
        assert file_type.mime_type == mime_type


def _aspects(wus: List[MetadataWorkUnit], aspect_type: type) -> Dict[str, object]:
    found = {}
    for wu in wus:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, aspect_type):
            found[wu.get_urn()] = aspect
    return found


def test_corpus_emits_stats_on_the_corpus_folder_and_file_datasets() -> None:
    creator = ContainerWUCreator(platform="s3", platform_instance=None, env="PROD")
    emitter = FileObjectEmitter(
        creator,
        make_dataset_urn=lambda uri: make_dataset_urn("s3", uri[len("s3://") :]),
        make_external_url=lambda uri: f"https://console.example/{uri}",
    )
    obj = StoredObject(
        uri="s3://bucket/filings/2025/10-K.pdf",
        key="filings/2025/10-K.pdf",
        size=1234,
        last_modified=datetime(2026, 2, 1, tzinfo=timezone.utc),
        created=datetime(2026, 1, 1, tzinfo=timezone.utc),
        etag='"abc"',
        content_language="en",
    )
    scan = CorpusScan(
        stats=CorpusStats(number_of_files=1, number_of_subfolders=1),
        selected=[obj],
        sampled=False,
    )

    wus = list(emitter.corpus_workunits("s3://bucket/filings/", scan))

    folders = {
        aspect.name: aspect
        for aspect in _aspects(wus, ContainerPropertiesClass).values()
        if isinstance(aspect, ContainerPropertiesClass)
    }
    assert set(folders) == {"bucket", "filings", "2025"}
    assert folders["filings"].customProperties["number_of_files"] == "1"
    assert "number_of_files" not in folders["2025"].customProperties

    urn = make_dataset_urn("s3", "bucket/filings/2025/10-K.pdf")
    properties = _aspects(wus, DatasetPropertiesClass)[urn]
    assert isinstance(properties, DatasetPropertiesClass)
    assert properties.name == "10-K.pdf"
    assert properties.qualifiedName == obj.uri
    assert properties.externalUrl == f"https://console.example/{obj.uri}"
    assert properties.created is not None and properties.lastModified is not None
    assert properties.customProperties == {
        "object_type": "Document",
        "source_uri": obj.uri,
        "size_in_bytes": "1234",
        "mime_type": "application/pdf",
        "version": '"abc"',
        "etag": '"abc"',
        "language": "en",
        "corpus_uri": "s3://bucket/filings/",
    }
    subtypes = _aspects(wus, SubTypesClass)[urn]
    assert isinstance(subtypes, SubTypesClass)
    assert subtypes.typeNames == ["File"]
    assert any(
        wu.get_urn() == urn and getattr(wu.metadata, "aspectName", None) == "container"
        for wu in wus
    )
