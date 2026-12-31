"""DataHub Lite on Lance tables, the storage format behind LanceDB.

The store is a directory, local or in an object store, holding three tables:

- ``aspects`` is the source of truth. Every transaction is one atomic commit.
- ``edges`` (the browse index) and ``chunks`` (the search index) are derived from
  it. Each records the ``aspects`` version it covers, so a writer that dies before
  updating them only leaves them behind; the next writer catches up.

Reads and writes pass through an in-memory SQLite database. That is what lets this
engine share the versioning, transaction and browse logic of the SQL engines.

This uses the ``lance`` library rather than ``lancedb``. LanceDB's own upsert retries
a conflicting commit against the new data, which silently overwrites a concurrent
writer. ``lance`` can refuse instead. ``lancedb.connect`` can open the same tables.
"""

import hashlib
import json
import logging
import pathlib
import random
import re
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypeVar,
    Union,
)

import lance
import pyarrow as pa
from lance.query import FullTextOperator, MatchQuery

from datahub.emitter.aspect import ASPECT_MAP
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.serialization_helper import post_json_transform
from datahub.ingestion.source.unstructured.embedding_providers.base import (
    EmbeddingProvider,
    EmbeddingTask,
)
from datahub.ingestion.source.unstructured.embedding_providers.factory import (
    create_embedding_provider,
)
from datahub.lite.lancedb_lite_config import LanceDBLiteConfig
from datahub.lite.lite_local import (
    AspectVersion,
    Browseable,
    LiteTransactionError,
    Searchable,
    SearchFlavor,
)
from datahub.lite.sql_backed_lite import SqlBackedLite
from datahub.metadata.schema_classes import (
    ChartInfoClass,
    ContainerClass,
    ContainerPropertiesClass,
    DashboardInfoClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    MetadataChangeEventClass,
    SubTypesClass,
    TagPropertiesClass,
    _Aspect,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

_ID_FIELD = pa.field(
    "id",
    pa.string(),
    nullable=False,
    # Without a declared key, concurrent inserts of the same id both succeed.
    metadata={"lance-schema:unenforced-primary-key": "true"},
)
_ASPECT_COLUMNS = [
    "urn",
    "aspect_name",
    "version",
    "metadata",
    "system_metadata",
    "createdon",
]
_ASPECTS_SCHEMA = pa.schema(
    [
        _ID_FIELD,
        ("urn", pa.string()),
        ("aspect_name", pa.string()),
        ("version", pa.int64()),
        ("metadata", pa.large_string()),
        ("system_metadata", pa.large_string()),
        ("createdon", pa.int64()),
    ]
)
_EDGES_SCHEMA = pa.schema(
    [(name, pa.string()) for name in ("src_id", "relnship", "dst_id", "dst_label")]
)

# Schema metadata keys on the derived tables.
_COVERS_VERSION = b"datahub.lite.aspects_version"
_EMBEDDING_MODEL = b"datahub.lite.embedding_model"
# Set to "true" when some chunks still need a vector.
_MISSING_VECTORS = b"datahub.lite.missing_vectors"

# The aspects that the browse hooks in SqlBackedLite look at.
_BROWSE_ASPECTS = [
    name
    for name, cls in ASPECT_MAP.items()
    if cls
    in (
        ChartInfoClass,
        ContainerClass,
        ContainerPropertiesClass,
        DashboardInfoClass,
        DataPlatformInstanceClass,
        DatasetPropertiesClass,
        SubTypesClass,
        TagPropertiesClass,
    )
]

_CHUNK_CHARS = 1600
_URN_BATCH = 500
# Smaller, because embedding is slow and an interrupted batch is lost.
_EMBEDDING_URN_BATCH = 100
_WRITE_ATTEMPTS = 10
_COMPACT_ABOVE_FRAGMENTS = 20
# Scanning every vector is exact, and fast enough, below this many rows.
_VECTOR_INDEX_ABOVE_ROWS = 10_000
# A search reads whole partitions, so small ones keep it from reading most of the
# index. With 5 bits per dimension the index ranks well enough on its own; fewer
# bits would need the full vectors to rank again, at one request for each.
_ROWS_PER_VECTOR_PARTITION = 1000
# The nearest vectors are spread over more partitions as the index grows, so read a
# share of them. Of 650 partitions, a tenth held 85% of the 10 nearest documents, and
# 20 held 72%. Reading all of them put the right document in the top 10 for only 8
# more of 300 questions, and is much slower from an object store. The maximum keeps
# an uncached search of any store to about 130 MB, at the price of missing more in
# stores of over 2 million chunks.
_MIN_VECTOR_PARTITIONS_READ = 20
_MAX_VECTOR_PARTITIONS_READ = 200
_VECTOR_PARTITIONS_READ_SHARE = 0.1
_VECTOR_INDEX_BITS = 5
# Every fifth result of a semantic search is the next best keyword hit.
_PLACES_PER_KEYWORD_HIT = 5
# Rows held in memory at a time when a query has to read every aspect.
_SCAN_ROWS = 1000
# Long enough that a reader which opened an older version can finish with it.
_KEEP_VERSIONS_FOR = timedelta(days=1)


class LiteConcurrentWriteError(LiteTransactionError):
    """Another writer changed the same aspects first. Nothing was written."""


def _is_conflict(error: OSError) -> bool:
    return bool(re.search("concurrent|conflict", str(error), re.IGNORECASE))


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _in(column: str, values: Iterable[str]) -> str:
    return f"{column} IN ({','.join(_quote(v) for v in values)})"


def _batched(values: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _split_text(text: str) -> List[str]:
    """Split on blank lines into chunks of about `_CHUNK_CHARS`."""
    chunks: List[str] = []
    current = ""
    for paragraph in re.split(r"\n\s*\n", text):
        for piece in _batched(paragraph.strip(), _CHUNK_CHARS):
            if current and len(current) + len(piece) > _CHUNK_CHARS:
                chunks.append(current)
                current = ""
            current += f"\n\n{piece}" if current else str(piece)
    return [*chunks, current] if current else chunks


def _vector_partitions(table: lance.LanceDataset) -> int:
    return max(1, table.count_rows() // _ROWS_PER_VECTOR_PARTITION)


def _display_name(aspects: Dict[str, dict]) -> Optional[str]:
    for aspect in aspects.values():
        for key in ("name", "displayName", "title"):
            if isinstance(aspect.get(key), str) and aspect[key]:
                return aspect[key]
    return None


def _aspect_text(aspect_name: str, aspect: dict) -> str:
    """The searchable prose in an aspect, or an empty string."""
    parts = [aspect.get(k) for k in ("qualifiedName", "description", "definition")]
    if aspect_name == "documentInfo":
        parts.append((aspect.get("contents") or {}).get("text"))
    for field in [
        *(aspect.get("fields") or []),
        *(aspect.get("editableSchemaFieldInfo") or []),
    ]:
        if isinstance(field, dict) and field.get("fieldPath"):
            # Drop the type annotations of v2 field paths: [version=2.0].[type=int].id
            path = re.sub(r"\[[^\]]*\]\.?", "", field["fieldPath"])
            parts.append(f"{path} {field.get('description') or ''}".strip())
    return "\n".join(p for p in parts if isinstance(p, str) and p)


class LanceDBLite(SqlBackedLite[LanceDBLiteConfig]):
    STRING_TYPE: ClassVar[str] = "TEXT"
    JSON_TYPE: ClassVar[str] = "TEXT"
    BIGINT_TYPE: ClassVar[str] = "INTEGER"
    # A commit is several object store round trips, and each one adds a file.
    write_batch_size: ClassVar[int] = 1000
    thread_safe: ClassVar[bool] = True

    def __init__(self, config: LanceDBLiteConfig) -> None:
        self.config = config
        self._transaction_active = False
        self._transaction_error: Optional[BaseException] = None
        # Rows to publish when the current transaction commits.
        self._dirty: Set[Tuple[str, str, int]] = set()
        # Urns whose live aspects the current transaction has already read.
        self._staged_urns: Set[str] = set()
        # Whether close() has new data to compact and index.
        self._changed = False
        # The aspects version the in-memory browse index covers. None: not loaded.
        self._edges_version: Optional[int] = None
        self._embedder: Optional[EmbeddingProvider] = (
            create_embedding_provider(config.embedding) if config.embedding else None
        )
        # The stage holds the rows of one operation at a time.
        self._lock = threading.RLock()
        # Lance keeps up to 7 GB by default.
        cache_bytes = config.cache_size_mb * 1024 * 1024
        self._session = lance.Session(
            index_cache_size_bytes=cache_bytes * 3 // 4,
            metadata_cache_size_bytes=cache_bytes // 4,
        )
        self._connect(pathlib.Path(config.file))
        self._init_db()
        # _place looks edges up by destination, once or more for every entity.
        self.sqlite_client.execute(
            "CREATE INDEX IF NOT EXISTS edge_dst_idx ON metadata_edge_v2 (dst_id)"
        )

    @classmethod
    def create(cls, config_dict: dict) -> "LanceDBLite":
        return cls(LanceDBLiteConfig.model_validate(config_dict))

    def location(self) -> str:
        return self.config.file

    @property
    def read_only(self) -> bool:
        return self.config.read_only

    # --- Lance tables

    def _uri(self, table: str) -> str:
        return f"{self.config.file.rstrip('/')}/{table}.lance"

    def _open_table(self, table: str) -> Optional[lance.LanceDataset]:
        """Open the latest version, or return None if the table does not exist."""
        try:
            return lance.dataset(
                self._uri(table),
                storage_options=self.config.storage_options or None,
                session=self._session,
            )
        except (ValueError, FileNotFoundError) as e:
            # Only a missing table may look like an empty store. Anything else,
            # such as denied access, has to surface.
            if "not found" in str(e).lower():
                return None
            # Lance raises ValueError here even if the store cannot be reached, which
            # callers would take for a problem with a record.
            raise OSError(f"Cannot open {self._uri(table)}: {e}") from e

    def _create_table(
        self, table: str, data: pa.Table, mode: str = "create"
    ) -> lance.LanceDataset:
        return lance.write_dataset(
            data,
            self._uri(table),
            mode=mode,
            storage_options=self.config.storage_options or None,
            enable_stable_row_ids=True,
            session=self._session,
        )

    def _replace_table(self, table: str, data: pa.Table) -> lance.LanceDataset:
        self._changed = True
        try:
            return self._create_table(table, data)
        except OSError as e:
            if "already exists" not in str(e):
                raise
            return self._create_table(table, data, mode="overwrite")

    def _connect(self, fpath: pathlib.Path) -> None:
        if "://" not in self.config.file:
            if fpath.is_file():
                raise ValueError(
                    f"{fpath} is a file, but the lancedb engine stores its tables in a "
                    "directory. It may belong to another DataHub Lite engine; choose a "
                    "different path."
                )
            if not self.read_only:
                fpath.mkdir(parents=True, exist_ok=True)
        aspects = self._open_table("aspects")
        if aspects is None:
            if self.read_only:
                raise FileNotFoundError(f"No DataHub Lite instance at {fpath}")
            try:
                aspects = self._create_table("aspects", _ASPECTS_SCHEMA.empty_table())
            except OSError:
                # Another writer may have created it in the meantime.
                aspects = self._open_table("aspects")
                if aspects is None:
                    raise
        self._aspects: lance.LanceDataset = aspects
        # Autocommit mode: transactions are opened explicitly, by _begin.
        self.sqlite_client = sqlite3.connect(
            ":memory:", isolation_level=None, check_same_thread=False
        )

    # --- The in-memory stage

    def _execute(self, query: str, params: Sequence[Any] = ()) -> List[Tuple]:
        with self._record_transaction_errors():
            return self.sqlite_client.execute(query, params).fetchall()

    def _execute_one(self, query: str, params: Sequence[Any] = ()) -> Optional[Tuple]:
        with self._record_transaction_errors():
            return self.sqlite_client.execute(query, params).fetchone()

    @classmethod
    def _json_text(cls, column: str, path: str) -> str:
        return f"json_extract({column}, '{path}')"

    def _create_unique_index(
        self, index_name: str, table_name: str, columns: List[str]
    ) -> None:
        self.sqlite_client.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {index_name} ON {table_name} ({', '.join(columns)})"
        )

    def _stage(self, where: str) -> None:
        """Copy matching aspect rows into the stage, so that SQL can read them.

        Outside a transaction each call starts over from the latest version. Inside
        one, the version is pinned and rows the transaction has written win.
        """
        with self._record_transaction_errors():
            if not self._transaction_active:
                self._reset_stage()
            for batch in self._aspects.to_batches(
                columns=_ASPECT_COLUMNS, filter=where
            ):
                self._insert_into_stage(batch)

    def _insert_into_stage(self, batch: pa.RecordBatch) -> None:
        self.sqlite_client.executemany(
            "INSERT OR IGNORE INTO metadata_aspect_v2 VALUES (?, ?, ?, ?, ?, ?)",
            zip(*(column.to_pylist() for column in batch.columns), strict=True),
        )

    def _scan_live(self, read: Callable[[], Iterable[_T]]) -> Iterator[_T]:
        """Apply `read` to all live aspects, with only some in the stage at a time.

        `read` must treat every row on its own.
        """
        with self._lock:
            in_transaction = self._transaction_active
            if in_transaction:
                self._stage("version = 0")
                results = list(read())
        if in_transaction:
            yield from results
            return
        for batch in self._latest_aspects().to_batches(
            columns=_ASPECT_COLUMNS,
            filter="version = 0",
            batch_size=_SCAN_ROWS,
            batch_readahead=2,
        ):
            with self._lock:
                if self._transaction_active:
                    raise LiteTransactionError(
                        "Cannot continue a read that started before this transaction"
                    )
                self._clear_stage()
                self._insert_into_stage(batch)
                results = list(read())
            yield from results

    def _reset_stage(self) -> None:
        self._clear_stage()
        self._aspects = self._latest_aspects()

    def _clear_stage(self) -> None:
        self.sqlite_client.execute("DELETE FROM metadata_aspect_v2")
        self._staged_urns.clear()

    def _latest_aspects(self) -> lance.LanceDataset:
        aspects = self._open_table("aspects")
        if aspects is None:
            raise FileNotFoundError(
                f"The DataHub Lite instance at {self.location()} was removed"
            )
        return aspects

    def _stage_live(self, urns: Iterable[str]) -> None:
        missing = sorted(set(urns) - self._staged_urns)
        for batch in _batched(missing, _URN_BATCH):
            self._stage(f"version = 0 AND {_in('urn', batch)}")
        self._staged_urns.update(missing)

    # --- Transactions

    @contextmanager
    def transaction(self) -> Iterator[None]:
        with self._lock, super().transaction():
            yield

    def _begin(self) -> None:
        self._reset_stage()
        self.sqlite_client.execute("BEGIN")

    def _commit(self) -> None:
        if self._dirty:
            self._publish()
        if self.sqlite_client.in_transaction:
            self.sqlite_client.commit()

    def _rollback(self) -> None:
        self._dirty.clear()
        self._staged_urns.clear()
        if self.sqlite_client.in_transaction:
            self.sqlite_client.rollback()

    def _close_connection(self) -> None:
        self.sqlite_client.close()
        if self._embedder:
            self._embedder.close()

    def _publish(self) -> None:
        """Commit the transaction's rows to Lance, all or nothing."""
        columns = ", ".join(_ASPECT_COLUMNS)
        rows = []
        for key in sorted(self._dirty):
            row = self._execute_one(
                f"SELECT {columns} FROM metadata_aspect_v2 "
                "WHERE urn = ? AND aspect_name = ? AND version = ?",
                key,
            )
            if row is not None:
                rows.append(
                    {
                        "id": "|".join(map(str, key)),
                        **dict(zip(_ASPECT_COLUMNS, row, strict=True)),
                    }
                )
        try:
            (
                self._aspects.merge_insert("id")
                .when_matched_update_all()
                .when_not_matched_insert_all()
                # A retry would reapply these rows on top of the other writer's.
                .conflict_retries(0)
                .execute(pa.Table.from_pylist(rows, schema=_ASPECTS_SCHEMA))
            )
        except OSError as e:
            if _is_conflict(e):
                raise LiteConcurrentWriteError(
                    "Another writer changed the same aspects; nothing was written"
                ) from e
            raise
        self._changed = True
        self._dirty.clear()

    def write(
        self,
        record: Union[MetadataChangeEventClass, MetadataChangeProposalWrapper],
        *,
        if_version_match: Optional[int] = None,
    ) -> Dict[str, int]:
        write = super().write
        with self._lock:
            if self._transaction_active:
                # Only the caller can redo the rest of the transaction.
                return write(record, if_version_match=if_version_match)
            # Running the write again also rechecks if_version_match.
            return self._retry_conflicts(
                lambda: write(record, if_version_match=if_version_match)
            )

    @staticmethod
    def _retry_conflicts(write: Callable[[], _T]) -> _T:
        for attempt in range(1, _WRITE_ATTEMPTS):
            try:
                return write()
            except LiteConcurrentWriteError:
                time.sleep(random.uniform(0, 0.05 * 2**attempt))
        return write()

    def write_batch(
        self,
        records: Sequence[
            Union[MetadataChangeEventClass, MetadataChangeProposalWrapper]
        ],
    ) -> None:
        with self._lock:
            self._retry_conflicts(lambda: self._write_batch_once(records))

    def _write_batch_once(
        self,
        records: Sequence[
            Union[MetadataChangeEventClass, MetadataChangeProposalWrapper]
        ],
    ) -> None:
        with self.transaction():
            # One read for the whole batch instead of one per record.
            self._stage_live(
                urn
                for record in records
                if (
                    urn := record.entityUrn
                    if isinstance(record, MetadataChangeProposalWrapper)
                    else record.proposedSnapshot.urn
                )
            )
            for record in records:
                self.write(record)

    def _write_aspect(
        self,
        writeable: MetadataChangeProposalWrapper,
        *,
        if_version_match: Optional[int],
    ) -> int:
        assert writeable.entityUrn and writeable.aspectName
        self._stage_live([writeable.entityUrn])
        version = super()._write_aspect(writeable, if_version_match=if_version_match)
        for changed in (0, version):
            self._dirty.add((writeable.entityUrn, writeable.aspectName, changed))
        return version

    def post_update_hook(
        self, entity_urn: str, aspect_name: str, aspect: _Aspect
    ) -> None:
        """Reject an aspect that the browse index cannot represent.

        _sync_edges derives the edges later, but by then the aspect is stored and
        the caller can no longer be told, so try it now and discard the result.
        """
        with self._discarded_on_exit():
            super().post_update_hook(entity_urn, aspect_name, aspect)

    @contextmanager
    def _discarded_on_exit(self) -> Iterator[None]:
        """Undo every change that the block makes to the stage."""
        self.sqlite_client.execute("SAVEPOINT trial")
        try:
            yield
        finally:
            self.sqlite_client.execute("ROLLBACK TO trial")
            self.sqlite_client.execute("RELEASE trial")

    # --- Reads

    def get(
        self,
        id: str,
        aspects: Optional[List[str]],
        typed: bool = False,
        as_of: Optional[int] = None,
        details: Optional[bool] = False,
    ) -> Optional[Dict[str, Union[str, dict, _Aspect]]]:
        with self._lock:
            self._stage(f"urn = {_quote(id)}" + ("" if as_of else " AND version = 0"))
            return super().get(id, aspects, typed, as_of, details)

    def get_aspect(
        self, urn: str, aspect_name: str, version: Optional[int] = None
    ) -> Optional[AspectVersion]:
        with self._lock:
            self._stage(f"urn = {_quote(urn)} AND aspect_name = {_quote(aspect_name)}")
            return super().get_aspect(urn, aspect_name, version)

    def list_versions(self, urn: str, aspect_name: str) -> List[AspectVersion]:
        with self._lock:
            self._stage(f"urn = {_quote(urn)} AND aspect_name = {_quote(aspect_name)}")
            return super().list_versions(urn, aspect_name)

    def list_ids(self) -> Iterable[str]:
        with self._lock:
            if self._transaction_active:
                self._stage("version = 0")
                urns = list(super().list_ids())
            else:
                self._aspects = self._latest_aspects()
                urns = self._live_urns()
        yield from urns

    def get_all_entities(
        self, typed: bool = False
    ) -> Iterable[Dict[str, Union[dict, _Aspect]]]:
        # Needs all aspects of an entity together, so this holds the whole store.
        with self._lock:
            self._stage("version = 0")
            entities = super().get_all_entities(typed)
            first = next(iter(entities), None)
        if first is not None:
            yield first
            yield from entities

    def get_all_aspects(self) -> Iterable[MetadataChangeProposalWrapper]:
        yield from self._scan_live(super().get_all_aspects)

    def _live_urns(self, since: int = 0) -> List[str]:
        """Urns with an aspect written after the given version of the table."""
        where = "version = 0"
        if since:
            where += f" AND _row_last_updated_at_version > {since}"
        urns = self._aspects.to_table(columns=["urn"], filter=where)["urn"]
        return sorted(urns.unique().to_pylist())

    def _live_aspects(
        self, urns: Sequence[str], names: Optional[Sequence[str]] = None
    ) -> Dict[str, Dict[str, dict]]:
        where = f"version = 0 AND {_in('urn', urns)}"
        if names:
            where += f" AND {_in('aspect_name', names)}"
        result: Dict[str, Dict[str, dict]] = {urn: {} for urn in urns}
        for row in self._aspects.to_table(
            columns=["urn", "aspect_name", "metadata"], filter=where
        ).to_pylist():
            result[row["urn"]][row["aspect_name"]] = json.loads(row["metadata"])
        return {urn: dict(sorted(aspects.items())) for urn, aspects in result.items()}

    # --- Browse index

    def ls(self, path: str) -> List[Browseable]:
        with self._lock:
            if not self._transaction_active:
                self._sync_edges()
            return super().ls(path)

    @contextmanager
    def _local_transaction(self) -> Iterator[None]:
        """Make changes to the in-memory browse index atomic."""
        self.sqlite_client.execute("BEGIN")
        # Otherwise add_edge starts, and publishes, a transaction for every edge.
        self._transaction_active = True
        try:
            yield
            self.sqlite_client.commit()
        except BaseException:
            self.sqlite_client.rollback()
            raise
        finally:
            self._transaction_active = False
            self._transaction_error = None

    def _sync_edges(self, rebuild: bool = False) -> None:
        """Bring the browse index up to date with the latest aspects."""
        self._aspects = self._latest_aspects()
        target = self._aspects.version
        if self._edges_version is None or self._edges_version > target:
            # A lower version means that the store was destroyed and created again.
            self._load_edges()
        assert self._edges_version is not None
        since = 0 if rebuild else self._edges_version
        if since >= target:
            return
        changed = self._live_urns(since)
        with self._local_transaction():
            if since == 0:
                self._execute("DELETE FROM metadata_edge_v2")
            moved = self._derive_edges(changed)
            if moved and since:
                # Only a rebuild can tell which of the folders left behind by an
                # entity that moved are still in use.
                self._execute("DELETE FROM metadata_edge_v2")
                self._derive_edges(self._live_urns())
        if not self.read_only and (changed or rebuild):
            rows = self._execute("SELECT * FROM metadata_edge_v2")
            columns = list(zip(*rows, strict=True)) or [()] * len(_EDGES_SCHEMA)
            edges = pa.table(
                [pa.array(column, pa.string()) for column in columns],
                schema=_EDGES_SCHEMA.with_metadata({_COVERS_VERSION: str(target)}),
            )
            try:
                self._replace_table("edges", edges)
            except OSError as e:
                if not _is_conflict(e):
                    raise
                # Theirs records the version it covers, so anything it lacks is
                # added by whoever opens it next.
                logger.info("Another writer updated the browse index; kept theirs")
        self._edges_version = target

    def _load_edges(self) -> None:
        self._edges_version = 0
        table = self._open_table("edges")
        with self._local_transaction():
            self._execute("DELETE FROM metadata_edge_v2")
            if table is None:
                return
            for batch in table.to_batches():
                self.sqlite_client.executemany(
                    "INSERT INTO metadata_edge_v2 VALUES (?, ?, ?, ?)",
                    zip(*(column.to_pylist() for column in batch.columns), strict=True),
                )
        self._edges_version = int((table.schema.metadata or {})[_COVERS_VERSION])

    def _derive_edges(self, urns: List[str]) -> bool:
        """Add edges for the given entities. Returns whether any of them moved."""
        moved = False
        for batch in _batched(urns, _URN_BATCH):
            for urn, raw_aspects in self._live_aspects(batch, _BROWSE_ASPECTS).items():
                before = self._place(urn)
                self._execute(
                    "DELETE FROM metadata_edge_v2 WHERE relnship = 'child' AND dst_id = ? "
                    "OR relnship = 'name' AND src_id = ?",
                    [urn, urn],
                )
                self._add_edges(urn, raw_aspects)
                moved = moved or bool(before - self._place(urn))
        return moved

    def _add_edges(self, urn: str, raw_aspects: Dict[str, dict]) -> None:
        """Add the edges of one entity, or none if its metadata is malformed."""
        self.sqlite_client.execute("SAVEPOINT entity")
        try:
            aspects = {
                name: ASPECT_MAP[name].from_obj(post_json_transform(aspect))
                for name, aspect in raw_aspects.items()
            }
            for name, aspect in aspects.items():
                super().post_update_hook(urn, name, aspect)
            self.global_post_update_hook(urn, aspects)
        except (OSError, sqlite3.Error):
            raise
        except Exception as e:
            # One bad entity must not make the whole store impossible to browse,
            # or to close.
            logger.warning(
                f"Left {urn} out of the browse index: {type(e).__name__}: {e}"
            )
            self.sqlite_client.execute("ROLLBACK TO entity")
            self._transaction_error = None
        self.sqlite_client.execute("RELEASE entity")

    def _place(self, urn: str) -> Set[str]:
        """The folders that an entity is in, plus 'name' if it has a name."""
        return {
            row[0]
            for row in self._execute(
                "SELECT src_id FROM metadata_edge_v2 WHERE relnship = 'child' AND dst_id = ? "
                "UNION SELECT relnship FROM metadata_edge_v2 WHERE relnship = 'name' AND src_id = ?",
                [urn, urn],
            )
        }

    # --- Search index

    def search(
        self,
        query: str,
        flavor: SearchFlavor,
        aspects: Optional[List[str]] = None,
        snippet: bool = True,
    ) -> Iterable[Searchable]:
        with self._lock:
            use_index = (
                flavor == SearchFlavor.FREE_TEXT and not self._transaction_active
            )
            if use_index and not self.read_only:
                self._sync_chunks()
        if not use_index:
            # The search index has only committed data, so inside a transaction
            # fall back to matching names in the stage.
            def read() -> Iterable[Searchable]:
                return super(LanceDBLite, self).search(query, flavor, aspects, snippet)

            if re.search(r"\bselect\b", query, re.IGNORECASE):
                # A subquery can look at any row.
                with self._lock:
                    self._stage("version = 0")
                    results = list(read())
                yield from results
            else:
                yield from self._scan_live(read)
            return
        table = self._open_table("chunks")
        if table is None or not query.strip():
            return
        best: Dict[str, int] = {}
        for hit in self._rank(table, query.strip()):
            best.setdefault(hit["urn"], hit["_rowid"])
            if len(best) == self.config.search_limit:
                break
        if not best:
            return
        # Every row costs a request, so read the text only for the results.
        rows = table.to_table(
            columns=["aspect_name"] + ["text"] * snippet,
            filter=f"_rowid IN ({','.join(map(str, best.values()))})",
            with_row_id=True,
        ).to_pylist()
        details = {row["_rowid"]: row for row in rows}
        for urn, row_id in best.items():
            yield Searchable(
                id=urn,
                aspect=details[row_id]["aspect_name"],
                snippet=details[row_id].get("text"),
            )

    def _rank(self, table: lance.LanceDataset, query: str) -> Iterator[Dict[str, Any]]:
        if re.search(r"\s", query):
            yield from self._semantic_hits(table, query)
        else:
            # Most likely a name: a table, a column, part of an urn.
            hits = self._name_hits(table, query)
            hits += self._keyword_hits(table, query, FullTextOperator.AND)
            yield from hits or self._vector_hits(table, query)

    def _semantic_hits(
        self, table: lance.LanceDataset, query: str
    ) -> Iterator[Dict[str, Any]]:
        """Vector hits, with a keyword hit in every fifth place.

        Fusing the two ranks was worse than vectors alone. But there is always a
        nearest vector, so without places of their own keyword hits would never
        show, and a rare word in the query might not be matched.
        """
        # Each lookup is several rounds of requests, so do not wait for one to
        # start the other.
        with ThreadPoolExecutor(max_workers=1) as executor:
            keyword_lookup = executor.submit(
                self._keyword_hits, table, query, FullTextOperator.OR
            )
            vector_hits = iter(self._vector_hits(table, query))
            keyword_hits = iter(keyword_lookup.result())
        seen: Set[str] = set()

        def next_new(hits: Iterator[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
            return next((hit for hit in hits if hit["urn"] not in seen), None)

        while True:
            place = len(seen) + 1
            if place % _PLACES_PER_KEYWORD_HIT == 0:
                hit = next_new(keyword_hits) or next_new(vector_hits)
            else:
                hit = next_new(vector_hits) or next_new(keyword_hits)
            if hit is None:
                return
            seen.add(hit["urn"])
            yield hit

    @property
    def _hit_limit(self) -> int:
        # An entity can match with several chunks, so ask for more than the limit.
        return 4 * self.config.search_limit

    def _name_hits(self, table: lance.LanceDataset, name: str) -> List[Dict[str, Any]]:
        name = name.lower()
        contains = f"position = 0 AND contains(name_and_urn, {_quote(name)})"
        exact = f"{contains} AND starts_with(name_and_urn, {_quote(name + ' ')})"
        hits: List[Dict[str, Any]] = []
        for where in (exact, contains):
            matches = table.to_table(
                columns=["urn", "name"],
                filter=where,
                limit=self._hit_limit,
                with_row_id=True,
            ).to_pylist()
            hits += sorted(matches, key=lambda hit: len(hit["name"]))
        return hits

    def _keyword_hits(
        self, table: lance.LanceDataset, query: str, operator: FullTextOperator
    ) -> List[Dict[str, Any]]:
        return table.to_table(
            columns=["urn", "_score"],
            full_text_query=MatchQuery(query, "text", operator=operator),
            limit=self._hit_limit,
            with_row_id=True,
        ).to_pylist()

    def _vector_hits(
        self, table: lance.LanceDataset, query: str
    ) -> List[Dict[str, Any]]:
        if not self._has_vectors(table):
            return []
        vector = self._embed([query], EmbeddingTask.QUERY)
        if vector is None:
            return []
        partitions = round(_vector_partitions(table) * _VECTOR_PARTITIONS_READ_SHARE)
        partitions = max(partitions, _MIN_VECTOR_PARTITIONS_READ)
        return table.to_table(
            columns=["urn", "_distance"],
            nearest={
                "column": "vector",
                "q": vector[0],
                "k": self._hit_limit,
                "metric": "cosine",
                "nprobes": min(partitions, _MAX_VECTOR_PARTITIONS_READ),
            },
            with_row_id=True,
        ).to_pylist()

    def _has_vectors(self, table: lance.LanceDataset) -> bool:
        stored = (table.schema.metadata or {}).get(_EMBEDDING_MODEL, b"").decode()
        if self._embedder and stored != self._embedder.semantic_model_version:
            logger.warning(
                f"The search index was built with embedding model {stored or 'none'}, not "
                f"{self._embedder.semantic_model_version}. Using keyword search; run "
                "`datahub lite reindex` to rebuild it."
            )
            return False
        return self._embedder is not None

    def _embed(
        self, texts: List[str], task: EmbeddingTask
    ) -> Optional[List[List[float]]]:
        """Embed the texts, or log a warning and return None."""
        assert self._embedder
        try:
            return self._embedder.embed(texts, task=task).embeddings
        except Exception as e:
            logger.warning(
                f"Failed to embed {len(texts)} texts: {type(e).__name__}: {e}"
            )
            return None

    def _sync_chunks(self, rebuild: bool = False) -> None:
        """Bring the search index up to date with the latest aspects."""
        try:
            self._update_chunks(rebuild)
        except OSError as e:
            if not _is_conflict(e):
                raise
            logger.warning(
                "Another writer is updating the search index; left it to them"
            )

    def _update_chunks(self, rebuild: bool) -> None:
        self._aspects = self._latest_aspects()
        target = self._aspects.version
        table = self._open_table("chunks")
        metadata = (table.schema.metadata or {}) if table else {}
        model = self._embedder.semantic_model_version if self._embedder else ""
        if model and metadata.get(_EMBEDDING_MODEL, b"").decode() != model:
            table, metadata = None, {}
        since = int(metadata.get(_COVERS_VERSION, 0))
        if since > target:
            return
        # Without a model, this leaves the vectors of new text to the next writer
        # that has one.
        missing = metadata.get(_MISSING_VECTORS) == b"true"
        urns = (
            set(self._live_urns(0 if rebuild else since))
            if since < target or rebuild
            else set()
        )
        if table and missing and self._embedder:
            unembedded = table.to_table(columns=["urn"], filter="vector IS NULL")
            urns.update(unembedded["urn"].to_pylist())
        if since == target and not urns:
            return
        if table is None:
            if not urns:
                return
            table = self._replace_table(
                "chunks", self._chunks_schema(model).empty_table()
            )
            # Without an index, keyword search is case-sensitive and does not stem.
            # With one, that also works for rows the index does not cover yet.
            table.create_scalar_index("text", index_type="INVERTED")
        version, commits = table.version, 0
        is_empty = table.count_rows() == 0
        embed = self._embedder is not None
        missing = missing and not embed
        batch_size = _EMBEDDING_URN_BATCH if embed else _URN_BATCH
        for batch in _batched(sorted(urns), batch_size):
            made, complete = self._sync_chunk_batch(table, batch, embed, is_empty)
            commits += made
            if not complete:
                # Do not keep calling a model that fails or is out of quota.
                missing, embed = True, False
        if missing and self._embedder:
            logger.warning(
                "Some text could not be embedded, so semantic search can miss it. "
                "The next search or close on a writable store tries again."
            )
        self._record_coverage(table, target, missing)
        if table.version != version + commits + 1:
            # Another writer updated the index at the same time, maybe from older
            # aspects. Have the next sync check the same range again.
            self._record_coverage(table, since, missing=True)

    @staticmethod
    def _record_coverage(
        table: lance.LanceDataset, aspects_version: int, missing: bool
    ) -> None:
        table.update_schema_metadata(
            {
                _COVERS_VERSION.decode(): str(aspects_version),
                _MISSING_VECTORS.decode(): "true" if missing else "false",
            }
        )

    def _chunks_schema(self, model: str) -> pa.Schema:
        fields = [
            _ID_FIELD,
            ("urn", pa.string()),
            ("aspect_name", pa.string()),
            ("position", pa.int64()),
            ("name", pa.string()),
            ("name_and_urn", pa.string()),
            ("text", pa.large_string()),
            ("text_hash", pa.string()),
        ]
        if self._embedder:
            # The only way to learn the dimension of the vectors.
            probe = self._embed(["dimension"], EmbeddingTask.DOCUMENT)
            if probe is None:
                # Without a recorded model, the next sync rebuilds the index.
                model = ""
            else:
                fields.append(("vector", pa.list_(pa.float32(), len(probe[0]))))
        return pa.schema(fields, metadata={_EMBEDDING_MODEL: model})

    def _sync_chunk_batch(
        self,
        table: lance.LanceDataset,
        urns: Sequence[str],
        embed: bool,
        all_new: bool,
    ) -> Tuple[int, bool]:
        """Replace the chunks of the given entities.

        Returns the number of commits, and whether no chunk lacks a vector.
        """
        rows = [
            row
            for urn, aspects in self._live_aspects(urns).items()
            for row in self._chunk_entity(urn, aspects)
        ]
        has_vectors = "vector" in table.schema.names
        columns = ["id", "name", "text_hash"] + ["vector"] * has_vectors
        existing = (
            []
            if all_new
            else table.to_table(columns=columns, filter=_in("urn", urns)).to_pylist()
        )
        if has_vectors:
            # Embedding is by far the slowest part, so never repeat it.
            known = {r["text_hash"]: r["vector"] for r in existing if r["vector"]}
            dimension = table.schema.field("vector").type.list_size
            for row in rows:
                if len(row["vector"] or ()) != dimension:
                    row["vector"] = known.get(row["text_hash"])
        pending = [row for row in rows if has_vectors and row["vector"] is None]
        if embed and self.config.embedding:
            for part in _batched(pending, self.config.embedding.batch_size):
                vectors = self._embed([r["text"] for r in part], EmbeddingTask.DOCUMENT)
                if vectors is None:
                    break
                for row, vector in zip(part, vectors, strict=True):
                    row["vector"] = vector

        def fingerprint(row: dict) -> Tuple:
            return row["id"], row["name"], row["text_hash"], bool(row.get("vector"))

        unchanged = {fingerprint(row) for row in existing}
        changed = [row for row in rows if fingerprint(row) not in unchanged]
        obsolete = {row["id"] for row in existing} - {row["id"] for row in rows}
        commits = 0
        if changed:
            (
                table.merge_insert("id")
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute(pa.Table.from_pylist(changed, schema=table.schema))
            )
            commits += 1
        if obsolete:
            # when_not_matched_by_source_delete would do this in the same commit,
            # but it loads the whole table, vectors included, for every batch.
            table.delete(_in("id", sorted(obsolete)))
            commits += 1
        self._changed = self._changed or commits > 0
        return commits, all(row["vector"] is not None for row in pending)

    def _chunk_entity(self, urn: str, aspects: Dict[str, dict]) -> List[Dict[str, Any]]:
        name = _display_name(aspects) or urn
        chunks: List[Tuple[str, str, Optional[List[float]]]] = []
        semantic_content = self._semantic_content_chunks(aspects)
        for aspect_name, aspect in aspects.items():
            if aspect_name == "documentInfo" and semantic_content:
                continue
            for chunk in _split_text(_aspect_text(aspect_name, aspect)):
                chunks.append((aspect_name, chunk, None))
        chunks.extend(semantic_content)
        # With the name in every chunk, its words count in keyword search too.
        # Embedding models limit the input, and an urn as the name can be long.
        texts = [(a, f"{name[:200]}\n{chunk}", vector) for a, chunk, vector in chunks]
        rows: List[Dict[str, Any]] = []
        # Every entity gets at least one row, so that it can be found by name.
        for position, (aspect_name, text, vector) in enumerate(
            texts or [("urn", name, None)]
        ):
            rows.append(
                {
                    "id": f"{urn}|{position}",
                    "urn": urn,
                    "aspect_name": aspect_name,
                    "position": position,
                    "name": name,
                    "name_and_urn": f"{name} {urn}".lower(),
                    "text": text,
                    "text_hash": hashlib.sha256(text.encode()).hexdigest(),
                    "vector": vector,
                }
            )
        return rows

    def _semantic_content_chunks(
        self, aspects: Dict[str, dict]
    ) -> List[Tuple[str, str, Optional[List[float]]]]:
        """Chunks that DataHub has already embedded with the configured model."""
        if self._embedder:
            embeddings = aspects.get("semanticContent", {}).get("embeddings") or {}
            for data in embeddings.values():
                chunks = data.get("chunks") or []
                # The text is optional, but keyword search and snippets need it.
                if data.get(
                    "modelVersion"
                ) == self._embedder.semantic_model_version and all(
                    chunk.get("text") for chunk in chunks
                ):
                    return [
                        ("semanticContent", chunk["text"], chunk["vector"])
                        for chunk in chunks
                    ]
        return []

    # --- Maintenance

    def reindex(self) -> None:
        self._require_no_transaction("reindex")
        with self._lock:
            self._sync_edges(rebuild=True)
            self._sync_chunks(rebuild=True)
            # The CLI does not close the store after this, and a rebuilt table has
            # lost its indexes.
            self._optimize()

    def close(self) -> None:
        self._require_no_transaction("close")
        try:
            if not self.read_only:
                with self._lock:
                    self._sync_edges()
                    self._sync_chunks()
                    if self._changed:
                        self._optimize()
        finally:
            self._close_connection()

    def _optimize(self) -> None:
        """Index new rows and compact small files. Reads are correct without this."""
        self._changed = False
        indexes: Dict[str, Dict[str, Literal["BTREE", "NGRAM"]]] = {
            "aspects": {"id": "BTREE", "urn": "BTREE"},
            "edges": {},
            "chunks": {"urn": "BTREE", "name_and_urn": "NGRAM"},
        }
        for name, scalar_indexes in indexes.items():
            table = self._open_table(name)
            if table is None or table.count_rows() == 0:
                continue
            try:
                indexed = {f for i in table.describe_indices() for f in i.field_names}
                if "vector" in table.schema.names and "vector" not in indexed:
                    # Before compaction: reading vectors back from one large file
                    # takes several times the memory.
                    self._create_vector_index(table)
                if len(table.get_fragments()) > _COMPACT_ABOVE_FRAGMENTS:
                    table.optimize.compact_files()
                if indexed:
                    table.optimize.optimize_indices()
                for column, index_type in scalar_indexes.items():
                    if column not in indexed:
                        table.create_scalar_index(column, index_type=index_type)
                table.cleanup_old_versions(older_than=_KEEP_VERSIONS_FOR)
            except OSError as e:
                # Most likely another writer got in the way. The next close retries.
                self._changed = True
                logger.warning(f"Skipped optimizing the {name} table: {e}")

    @staticmethod
    def _create_vector_index(table: lance.LanceDataset) -> None:
        rows = table.count_rows()
        # The second count reads every vector, so do not start with it.
        if (
            rows > _VECTOR_INDEX_ABOVE_ROWS
            and table.count_rows("vector IS NOT NULL") > _VECTOR_INDEX_ABOVE_ROWS
        ):
            table.create_index(
                "vector",
                index_type="IVF_RQ",
                metric="cosine",
                num_partitions=_vector_partitions(table),
                num_bits=_VECTOR_INDEX_BITS,
            )

    def destroy(self) -> None:
        self._require_no_transaction("destroy")
        self._close_connection()
        for table in ("chunks", "edges", "aspects"):
            lance.LanceDataset.drop(
                self._uri(table),
                storage_options=self.config.storage_options or None,
                ignore_not_found=True,
            )
        if "://" not in self.config.file:
            try:
                # Fails, as it should, if anything else is in the directory.
                pathlib.Path(self.config.file).rmdir()
            except OSError as e:
                logger.info(f"Left {self.config.file} in place: {e}")
