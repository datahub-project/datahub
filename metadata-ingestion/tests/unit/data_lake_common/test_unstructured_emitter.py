from datetime import datetime, timezone
from typing import Dict, List, Optional, Type, TypeVar

import pytest

from datahub.emitter.mce_builder import (
    make_dataset_urn,
    make_dataset_urn_with_platform_instance,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
)
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.file_types import (
    classify_file,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    CorpusStats,
    ObjectType,
    StoredObject,
)
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    SubTypesClass,
)
from datahub.utilities.urns.dataset_urn import DatasetUrn

A = TypeVar("A")


@pytest.mark.parametrize(
    "name, content_type, object_type, mime_type",
    [
        ("Report.PDF", None, ObjectType.DOCUMENT, "application/pdf"),
        ("deck.pptx", None, ObjectType.DOCUMENT, None),
        ("mail.msg", None, ObjectType.EMAIL, "application/vnd.ms-outlook"),
        ("call.m4a", None, ObjectType.AUDIO, "audio/mp4"),
        ("clip.MKV", None, ObjectType.VIDEO, "video/x-matroska"),
        ("bundle.tar.gz", None, ObjectType.ARCHIVE, "application/gzip"),
        ("scan.tiff", "image/tiff", ObjectType.IMAGE, "image/tiff"),
        ("data.bin", "application/x-custom", ObjectType.OTHER, "application/x-custom"),
        ("page.html", "application/octet-stream", ObjectType.WEB, "text/html"),
        ("page.html", " ", ObjectType.WEB, "text/html"),
        ("noext", None, ObjectType.OTHER, None),
        (".bashrc", None, ObjectType.OTHER, None),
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


def _aspects(wus: List[MetadataWorkUnit], aspect_type: Type[A]) -> Dict[str, A]:
    found: Dict[str, A] = {}
    for wu in wus:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, aspect_type):
            found[wu.get_urn()] = aspect
    return found


def _emitter(platform_instance: Optional[str] = None) -> FileObjectEmitter:
    return FileObjectEmitter(
        ContainerWUCreator(
            platform="s3", platform_instance=platform_instance, env="PROD"
        ),
        dataset_name=lambda uri: uri[len("s3://") :],
        external_url=lambda uri: f"https://console.example/{uri}",
    )


def _object(key: str) -> StoredObject:
    return StoredObject(
        uri=f"s3://bucket/{key}",
        key=key,
        size=1234,
        last_modified=datetime(2026, 2, 1, tzinfo=timezone.utc),
        created=datetime(2026, 1, 1, tzinfo=timezone.utc),
        etag='"abc"',
        content_language="en",
    )


def test_file_dataset_aspects() -> None:
    obj = _object("filings/2025/10-K.pdf")

    wus = list(_emitter().file_workunits(obj, "s3://bucket/filings/"))

    urn = make_dataset_urn("s3", "bucket/filings/2025/10-K.pdf")
    properties = _aspects(wus, DatasetPropertiesClass)[urn]
    assert properties.name == "10-K.pdf"
    assert properties.qualifiedName == obj.uri
    assert properties.externalUrl == f"https://console.example/{obj.uri}"
    assert properties.created is not None and properties.created.time == 1767225600000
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
    assert _aspects(wus, SubTypesClass)[urn].typeNames == ["File"]
    assert urn not in _aspects(wus, DataPlatformInstanceClass)


def test_platform_instance_is_emitted_when_set() -> None:
    wus = list(_emitter("prod-lake").file_workunits(_object("a.pdf"), None))

    urn = make_dataset_urn_with_platform_instance("s3", "bucket/a.pdf", "prod-lake")
    assert urn in _aspects(wus, DataPlatformInstanceClass)


@pytest.mark.parametrize(
    "key", ["reports/report (1).pdf", "reports/a,b.pdf", "reports/été 2025.pdf"]
)
def test_reserved_characters_give_a_parseable_urn(key: str) -> None:
    wus = list(_emitter().file_workunits(_object(key), None))

    (urn,) = _aspects(wus, DatasetPropertiesClass)
    assert DatasetUrn.from_string(urn).platform == "urn:li:dataPlatform:s3"


def _corpus_stats(wus: List[MetadataWorkUnit]) -> Dict[str, Dict[str, str]]:
    return {
        aspect.name: aspect.customProperties
        for aspect in _aspects(wus, ContainerPropertiesClass).values()
        if "number_of_files" in aspect.customProperties
    }


@pytest.mark.parametrize(
    "corpus_uri, name",
    [("s3://bucket/filings/", "filings"), ("s3://bucket/", "bucket")],
)
def test_corpus_stats_on_folder_or_bucket(corpus_uri: str, name: str) -> None:
    wus = list(_emitter().corpus_workunits(corpus_uri, CorpusStats(number_of_files=7)))

    stats = _corpus_stats(wus)
    assert list(stats) == [name]
    assert stats[name]["number_of_files"] == "7"
    envs = {
        aspect.env
        for aspect in _aspects(wus, ContainerPropertiesClass).values()
        if "number_of_files" in aspect.customProperties
    }
    assert envs == {"PROD"}


def test_corpus_stats_survive_a_folder_emitted_earlier() -> None:
    emitter = _emitter()
    # A nested corpus first emits the parent folder without statistics.
    list(emitter.file_workunits(_object("filings/2025/a.pdf"), None))

    wus = list(
        emitter.corpus_workunits("s3://bucket/filings/", CorpusStats(number_of_files=3))
    )

    assert _corpus_stats(wus)["filings"]["number_of_files"] == "3"


def test_corpus_stats_follow_the_container_env_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "datahub.emitter.mcp_builder._INCLUDE_ENV_IN_CONTAINER_PROPERTIES", False
    )

    wus = list(_emitter().corpus_workunits("s3://bucket/filings/", CorpusStats()))

    assert {
        aspect.env for aspect in _aspects(wus, ContainerPropertiesClass).values()
    } == {None}
