import threading
from typing import Dict, Iterator, List, Optional, Set

from datahub.ingestion.source.data_lake_common.unstructured.lister import (
    StoreAccessError,
)
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    ListedEntry,
    StoredObject,
    StoreErrorKind,
)


class FakeLister:
    """In-memory ObjectLister over s3://bucket/ keys."""

    def __init__(
        self,
        keys: List[str],
        denied_prefixes: Optional[Set[str]] = None,
        detail_failures: Optional[Set[str]] = None,
    ) -> None:
        self.objects: Dict[str, StoredObject] = {
            key: StoredObject(uri=f"s3://bucket/{key}", key=key, size=1) for key in keys
        }
        self.denied_prefixes = denied_prefixes or set()
        self.detail_failures = detail_failures or set()
        self.threads: Set[int] = set()
        self._lock = threading.Lock()

    def _key(self, uri: str) -> str:
        return uri[len("s3://bucket/") :]

    def _check(self, uri: str) -> None:
        with self._lock:
            self.threads.add(threading.get_ident())
        if any(self._key(uri).startswith(p) for p in self.denied_prefixes):
            raise StoreAccessError(StoreErrorKind.ACCESS_DENIED, uri, "denied")

    def list_entries(self, folder_uri: str) -> Iterator[ListedEntry]:
        self._check(folder_uri)
        prefix = self._key(folder_uri)
        for key in sorted(self.objects):
            if key.startswith(prefix):
                yield self.objects[key]

    def list_child_folders(self, folder_uri: str) -> Iterator[str]:
        self._check(folder_uri)
        prefix = self._key(folder_uri)
        children = {
            key[len(prefix) :].split("/", 1)[0]
            for key in self.objects
            if key.startswith(prefix) and "/" in key[len(prefix) :]
        }
        for child in sorted(children):
            yield f"{folder_uri}{child}/"

    def get_object(self, uri: str) -> Optional[StoredObject]:
        self._check(uri)
        return self.objects.get(self._key(uri))

    def with_details(self, obj: StoredObject) -> StoredObject:
        if obj.key in self.detail_failures:
            raise StoreAccessError(StoreErrorKind.ACCESS_DENIED, obj.uri, "denied")
        return obj.model_copy(update={"content_type": "application/pdf"})
