import threading
from typing import Any, Callable, Dict, Generic, List, Optional, TypeVar, Union

from datahub.ingestion.api.closeable import Closeable
from datahub.ingestion.source.microstrategy.constants import (
    MSTR_EVICTION_BATCH_DIVISOR,
    MSTR_MAX_EVICTION_BATCH,
)
from datahub.utilities.file_backed_collections import FileBackedDict
from datahub.utilities.sentinels import Unset, unset

_V = TypeVar("_V")


class SpillConnection(Closeable):
    """Groups a project's spill caches. Each cache spills to its own temporary
    SQLite file, so a reset throws away unwritten entries by closing that file
    instead of serializing them first; close() closes every open cache."""

    def __init__(self) -> None:
        # Shared with every cache in the group: FileBackedDict is not
        # thread-safe, and a close must not run while a cache is in use.
        self.lock = threading.RLock()
        self._stores: List[FileBackedDict[Any]] = []

    def register(self, store: FileBackedDict[Any]) -> None:
        with self.lock:
            self._stores.append(store)

    def release(self, store: FileBackedDict[Any]) -> None:
        with self.lock:
            # By identity: FileBackedDict compares as a Mapping, which reads
            # every entry and fails on a closed store.
            self._stores = [other for other in self._stores if other is not store]
            store.close()

    def close(self) -> None:
        with self.lock:
            stores, self._stores = self._stores, []
            for store in stores:
                store.close()


class _PendingLoad:
    def __init__(self) -> None:
        self.done = threading.Event()
        self.owner = threading.get_ident()


class SpillCache(Closeable, Generic[_V]):
    # Callers may share these caches across threads, and FileBackedDict is
    # not thread-safe, so every access holds the connection's lock. A loader
    # runs outside it; concurrent callers of the same key wait.
    def __init__(
        self,
        connection: SpillConnection,
        tablename: str,
        memory_entries: int,
        compress: bool = False,
    ) -> None:
        self._connection = connection
        self._tablename = tablename
        self._memory_entries = max(1, memory_entries)
        self._compress = compress
        self._lock = connection.lock
        self._store: Optional[FileBackedDict[_V]] = None
        self._loading: Dict[str, _PendingLoad] = {}
        self._closed = False

    def get(self, key: str) -> Union[_V, Unset]:
        with self._lock:
            return self._lookup(key)

    def __contains__(self, key: str) -> bool:
        return not isinstance(self.get(key), Unset)

    def put(self, key: str, value: _V) -> None:
        with self._lock:
            self._open()[key] = value

    def get_or_load(self, key: str, loader: Callable[[], _V]) -> _V:
        # A failed load caches nothing, so a waiter runs its own load.
        while True:
            with self._lock:
                value = self._lookup(key)
                if not isinstance(value, Unset):
                    return value
                pending = self._loading.get(key)
                if pending is None:
                    pending = _PendingLoad()
                    self._loading[key] = pending
                    break
                if pending.owner == threading.get_ident():
                    # Waiting on our own load would never wake.
                    raise RuntimeError(
                        f"Spill cache {self._tablename} loader re-entered key {key}"
                    )
            pending.done.wait()
        try:
            loaded = loader()
            with self._lock:
                # A reset or close during the load released the key; the value
                # must not land in the store opened after it.
                if self._loading.get(key) is pending:
                    self._open()[key] = loaded
            return loaded
        finally:
            with self._lock:
                if self._loading.get(key) is pending:
                    del self._loading[key]
            pending.done.set()

    def reset(self) -> None:
        with self._lock:
            self._closed = False
            self._release()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._release()

    def _release(self) -> None:
        loading, self._loading = self._loading, {}
        for pending in loading.values():
            pending.done.set()
        store, self._store = self._store, None
        if store is None or store.closed:
            return
        self._connection.release(store)

    def _live_store(self) -> Optional[FileBackedDict[_V]]:
        if self._closed:
            raise RuntimeError(f"Spill cache {self._tablename} is closed")
        # Closing the group closes every store opened in it.
        if self._store is not None and self._store.closed:
            self._store = None
        return self._store

    def _lookup(self, key: str) -> Union[_V, Unset]:
        store = self._live_store()
        if store is None:
            return unset
        try:
            return store[key]
        except KeyError:
            return unset

    def _open(self) -> FileBackedDict[_V]:
        store = self._live_store()
        if store is None:
            store = FileBackedDict(
                tablename=self._tablename,
                cache_max_size=self._memory_entries,
                cache_eviction_batch_size=max(
                    1,
                    min(
                        MSTR_MAX_EVICTION_BATCH,
                        self._memory_entries // MSTR_EVICTION_BATCH_DIVISOR,
                    ),
                ),
                should_compress_value=self._compress,
            )
            self._connection.register(store)
            self._store = store
        return store
