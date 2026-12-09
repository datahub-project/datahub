from datetime import datetime, timezone
from typing import Any, Dict, Optional
from unittest.mock import MagicMock

import pytest
from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
from azure.storage.blob import BlobPrefix, BlobProperties, ContentSettings

from datahub.ingestion.source.azure.abs_object_lister import AbsObjectLister
from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    StoredFolder,
    StoredObject,
    StoreErrorKind,
)

BASE = "https://acct.blob.core.windows.net/raw/"
_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _blob(
    name: str, metadata: Optional[Dict[str, str]] = None, **kwargs: Any
) -> BlobProperties:
    blob = BlobProperties()
    blob.name = name
    blob.size = kwargs.get("size", 3)
    blob.metadata = metadata or {}
    blob.last_modified = _TIME
    blob.creation_time = _TIME
    blob.etag = '"etag"'
    blob.content_settings = ContentSettings(
        content_type=kwargs.get("content_type"),
        content_language=kwargs.get("content_language"),
    )
    return blob


def _lister(container: MagicMock) -> AbsObjectLister:
    service = MagicMock()
    service.get_container_client.return_value = container
    return AbsObjectLister(service)


def test_list_entries_maps_blobs_and_hns_directories() -> None:
    container = MagicMock()
    container.list_blobs.return_value = [
        _blob("filings/2025", metadata={"hdi_isfolder": "true"}, size=0),
        _blob(
            "filings/2025/10-K.pdf",
            content_type="application/pdf",
            content_language="en",
        ),
    ]

    entries = list(_lister(container).list_entries(BASE + "filings/"))

    assert entries == [
        StoredFolder(uri=BASE + "filings/2025", key="filings/2025"),
        StoredObject(
            uri=BASE + "filings/2025/10-K.pdf",
            key="filings/2025/10-K.pdf",
            size=3,
            last_modified=_TIME,
            created=_TIME,
            etag='"etag"',
            content_type="application/pdf",
            content_language="en",
        ),
    ]
    assert container.list_blobs.call_args.kwargs["name_starts_with"] == "filings/"


def test_list_child_folders_returns_prefixes_only() -> None:
    container = MagicMock()
    folder = BlobPrefix(prefix="filings/2025/")
    folder.name = "filings/2025/"
    container.walk_blobs.return_value = [folder, _blob("filings/readme.md")]

    assert list(_lister(container).list_child_folders(BASE + "filings/")) == [
        BASE + "filings/2025/"
    ]


def test_get_object_returns_none_for_missing_blob() -> None:
    container = MagicMock()
    container.get_blob_client.return_value.get_blob_properties.side_effect = (
        ResourceNotFoundError("missing")
    )

    assert _lister(container).get_object(BASE + "filings/none.pdf") is None


@pytest.mark.parametrize(
    "error, kind",
    [
        (ResourceNotFoundError("no container"), StoreErrorKind.NOT_FOUND),
        (
            HttpResponseError(response=MagicMock(status_code=403)),
            StoreErrorKind.ACCESS_DENIED,
        ),
        (HttpResponseError(response=MagicMock(status_code=500)), StoreErrorKind.OTHER),
    ],
)
def test_listing_errors_are_classified(error: Exception, kind: StoreErrorKind) -> None:
    container = MagicMock()
    container.list_blobs.side_effect = error

    with pytest.raises(StoreAccessError) as raised:
        list(_lister(container).list_entries(BASE + "filings/"))

    assert raised.value.kind == kind
    assert raised.value.uri == BASE + "filings/"


@pytest.mark.parametrize(
    "folder_uri, prefix",
    [
        (BASE + "why?/", "why?/"),
        (BASE + "notes#1/", "notes#1/"),
        (BASE + "100%25 done/", "100%25 done/"),
    ],
)
def test_blob_names_are_taken_as_stored(folder_uri: str, prefix: str) -> None:
    container = MagicMock()
    container.list_blobs.return_value = [_blob(prefix + "a.pdf")]

    entries = list(_lister(container).list_entries(folder_uri))

    assert container.list_blobs.call_args.kwargs["name_starts_with"] == prefix
    assert [entry.uri for entry in entries] == [BASE + prefix + "a.pdf"]
