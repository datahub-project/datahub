"""Tests for what only the lancedb engine does.

The behavior it shares with the other engines is in test_sql_backed_lite.py.
"""

import os
import pathlib
import signal
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Iterator, List, Optional
from unittest.mock import Mock

import lance
import pytest
from lance.query import FullTextOperator

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext, RecordEnvelope
from datahub.ingestion.sink.datahub_lite import DataHubLiteSink
from datahub.ingestion.source.unstructured.chunking_config import EmbeddingConfig
from datahub.ingestion.source.unstructured.embedding_providers.base import (
    EmbeddingResult,
    EmbeddingTask,
)
from datahub.lite import lancedb_lite
from datahub.lite.lancedb_lite import LanceDBLite, LiteConcurrentWriteError
from datahub.lite.lancedb_lite_config import LanceDBLiteConfig
from datahub.lite.lite_local import (
    LiteTransactionError,
    LiteVersionConflict,
    SearchFlavor,
)
from datahub.metadata.schema_classes import (
    ContainerClass,
    ContainerPropertiesClass,
    DataPlatformInstanceClass,
    DatasetPropertiesClass,
    DocumentInfoClass,
    EmbeddingChunkClass,
    EmbeddingModelDataClass,
    SemanticContentClass,
    StatusClass,
    SubTypesClass,
    _Aspect,
)
from datahub.utilities.urns.error import InvalidUrnError

EVENTS_URN = "urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events,PROD)"
DOCUMENT_URN = "urn:li:document:refunds"
MODEL = "hash-v1-256"

Open = Callable[..., LanceDBLite]


@pytest.fixture
def store(tmp_path: pathlib.Path) -> Iterator[Open]:
    """Opens instances of the same store. Closes the connections, not the stores."""
    opened: List[LanceDBLite] = []

    def open_store(semantic: bool = False, **config: object) -> LanceDBLite:
        embedding = (
            EmbeddingConfig(provider="classical", model=MODEL) if semantic else None
        )
        instance = LanceDBLite(
            LanceDBLiteConfig.model_validate(
                {"file": str(tmp_path / "store"), "embedding": embedding, **config}
            )
        )
        opened.append(instance)
        return instance

    yield open_store
    for instance in opened:
        instance._close_connection()


def _write(lite: LanceDBLite, urn: str, *aspects: _Aspect) -> None:
    for aspect in aspects:
        lite.write(MetadataChangeProposalWrapper(entityUrn=urn, aspect=aspect))


def _dataset(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.{name},PROD)"


def _document(title: str, text: str) -> DocumentInfoClass:
    return DocumentInfoClass.from_obj(
        {
            "title": title,
            "contents": {"text": text},
            "status": {"state": "PUBLISHED"},
            "created": {"time": 0, "actor": "urn:li:corpuser:example"},
            "lastModified": {"time": 0, "actor": "urn:li:corpuser:example"},
        }
    )


def _hits(lite: LanceDBLite, query: str) -> List[str]:
    return [hit.id for hit in lite.search(query, SearchFlavor.FREE_TEXT)]


def _table(lite: LanceDBLite, name: str) -> lance.LanceDataset:
    return lance.dataset(f"{lite.location()}/{name}.lance")


def _edges(lite: LanceDBLite) -> List[tuple]:
    return sorted(
        tuple(row.values()) for row in _table(lite, "edges").to_table().to_pylist()
    )


class CountingEmbedder:
    """Wraps a provider to record what it embeds, or to fail."""

    def __init__(self, lite: LanceDBLite) -> None:
        assert lite._embedder
        self.wrapped = lite._embedder
        self.semantic_model_version = self.wrapped.semantic_model_version
        self.documents: List[str] = []
        self.fail_on: Optional[str] = None
        lite._embedder = self  # type: ignore[assignment]

    def embed(self, texts: List[str], *, task: EmbeddingTask) -> EmbeddingResult:
        if self.fail_on and any(self.fail_on in text for text in texts):
            raise RuntimeError("Too many requests")
        if task == EmbeddingTask.DOCUMENT:
            self.documents.extend(t for t in texts if t != "dimension")
        return self.wrapped.embed(texts, task=task)

    def close(self) -> None:
        self.wrapped.close()


# --- Concurrent writers


def test_concurrent_writers_lose_no_updates(store: Open) -> None:
    """Both writers change the same aspect, starting from no store at all."""
    script = """
import sys
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.lite.lite_util import get_datahub_lite
from datahub.metadata.schema_classes import DatasetPropertiesClass
lite = get_datahub_lite({"type": "lancedb", "config": {"file": sys.argv[1]}})
print("ready", flush=True)
sys.stdin.readline()
for i in range(5):
    lite.write(MetadataChangeProposalWrapper(
        entityUrn=sys.argv[2], aspect=DatasetPropertiesClass(name=f"{sys.argv[3]}{i}")))
"""
    location = str(pathlib.Path(store().location()))
    writers = [
        subprocess.Popen(
            [sys.executable, "-c", script, location, EVENTS_URN, name],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        for name in ("a", "b")
    ]
    for writer in writers:
        assert writer.stdout and writer.stdout.readline() == "ready\n"
    with ThreadPoolExecutor() as pool:
        list(pool.map(lambda writer: writer.communicate("go\n", timeout=60), writers))
    assert [writer.returncode for writer in writers] == [0, 0]

    history = store().list_versions(EVENTS_URN, "datasetProperties")
    assert [v.version for v in history] == list(range(1, 11))
    names = [str(v.value.to_obj()["name"]) for v in history]
    assert sorted(names) == [f"{w}{i}" for w in "ab" for i in range(5)]
    assert [n for n in names if n[0] == "a"] == [f"a{i}" for i in range(5)]


def test_conditional_write_detects_a_write_that_lands_before_its_commit(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    lite, other = store(), store()
    _write(lite, EVENTS_URN, StatusClass(removed=False))
    publish = lite._publish

    def lose_the_race() -> None:
        monkeypatch.undo()
        _write(other, EVENTS_URN, StatusClass(removed=True))
        publish()

    monkeypatch.setattr(lite, "_publish", lose_the_race)
    with pytest.raises(LiteVersionConflict) as conflict:
        lite.write(
            MetadataChangeProposalWrapper(
                entityUrn=EVENTS_URN, aspect=StatusClass(removed=False)
            ),
            if_version_match=1,
        )
    assert conflict.value.current_version == 2


def test_transaction_that_lost_a_race_writes_nothing(store: Open) -> None:
    lite, other = store(), store()
    with pytest.raises(LiteConcurrentWriteError):
        with lite.transaction():
            _write(lite, EVENTS_URN, StatusClass(removed=False))
            _write(lite, _dataset("only_in_transaction"), StatusClass(removed=False))
            _write(other, EVENTS_URN, StatusClass(removed=True))
    assert list(lite.list_ids()) == [EVENTS_URN]
    assert lite.get(EVENTS_URN, ["status"]) == {
        "urn": EVENTS_URN,
        "status": {"removed": True},
    }


def test_reads_see_what_other_instances_wrote(store: Open) -> None:
    writer, reader = store(), store()
    assert reader.get(EVENTS_URN, None) is None
    _write(writer, EVENTS_URN, DatasetPropertiesClass(name="events"))
    assert reader.get(EVENTS_URN, None) is not None
    assert _hits(reader, "events") == [EVENTS_URN]


def test_interleaved_index_updates_do_not_leave_old_text(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A slow writer replaces newer text just before that is recorded as indexed."""
    slow, fast = store(), store()
    _write(slow, EVENTS_URN, DatasetPropertiesClass(name="old_name"))
    slow_read, fast_stored, slow_stored, fast_recorded = (
        threading.Event() for _ in range(4)
    )
    sync_batch, record = slow._sync_chunk_batch, fast._record_coverage

    def slow_sync_batch(*args: Any) -> Any:
        slow_read.set()
        assert fast_stored.wait(timeout=20)
        result = sync_batch(*args)
        slow_stored.set()
        assert fast_recorded.wait(timeout=20)
        return result

    def fast_record(*args: Any, **kwargs: Any) -> None:
        fast_stored.set()
        assert slow_stored.wait(timeout=20)
        record(*args, **kwargs)

    monkeypatch.setattr(slow, "_sync_chunk_batch", slow_sync_batch)
    monkeypatch.setattr(fast, "_record_coverage", fast_record)
    with ThreadPoolExecutor(max_workers=1) as pool:
        slow_sync = pool.submit(slow._sync_chunks)
        assert slow_read.wait(timeout=20)
        _write(fast, EVENTS_URN, DatasetPropertiesClass(name="new_name"))
        fast._sync_chunks()
        fast_recorded.set()
        slow_sync.result(timeout=20)

    reader = store()
    assert _hits(reader, "new_name") == [EVENTS_URN]
    assert _hits(reader, "old_name") == []


# --- Batches


def _sink(store: Open) -> DataHubLiteSink:
    return DataHubLiteSink.create(
        {"type": "lancedb", "config": {"file": store().location()}},
        PipelineContext(run_id="test"),
    )


def test_sink_commits_batches_and_acknowledges_after_the_commit(store: Open) -> None:
    sink = _sink(store)
    versions_before = _table(store(), "aspects").version
    callback = Mock()
    for i in range(20):
        sink.write_record_async(
            RecordEnvelope(
                MetadataChangeProposalWrapper(
                    entityUrn=_dataset(f"t{i}"), aspect=StatusClass(removed=False)
                ),
                metadata={},
            ),
            callback,
        )
    callback.on_success.assert_not_called()

    sink.flush()
    assert callback.on_success.call_count == 20
    assert sink.report.total_records_written == 20
    assert _table(store(), "aspects").version == versions_before + 1
    sink.close()


def test_sink_stores_the_rest_of_a_batch_when_one_record_fails(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    sink = _sink(store)
    assert isinstance(sink.datahub_lite, LanceDBLite)
    write_aspect = sink.datahub_lite._write_aspect
    bad_urn = _dataset("t3")

    def reject(
        writeable: MetadataChangeProposalWrapper, **kwargs: Optional[int]
    ) -> int:
        if writeable.entityUrn == bad_urn:
            raise ValueError("invalid record")
        return write_aspect(writeable, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(sink.datahub_lite, "_write_aspect", reject)
    callback = Mock()
    urns = [_dataset(f"t{i}") for i in range(8)]
    for urn in urns:
        sink.write_record_async(
            RecordEnvelope(
                MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=StatusClass(removed=False)
                ),
                metadata={},
            ),
            callback,
        )
    sink.close()
    assert callback.on_success.call_count == 7
    callback.on_failure.assert_called_once()
    assert len(sink.report.failures) == 1
    assert sorted(store().list_ids()) == sorted(set(urns) - {bad_urn})


def test_sink_does_not_split_a_batch_when_the_storage_fails(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    sink = _sink(store)
    publish = Mock(side_effect=OSError("store unavailable"))
    monkeypatch.setattr(sink.datahub_lite, "_publish", publish)
    callback = Mock()
    for i in range(8):
        sink.write_record_async(
            RecordEnvelope(
                MetadataChangeProposalWrapper(
                    entityUrn=_dataset(f"t{i}"), aspect=StatusClass(removed=False)
                ),
                metadata={},
            ),
            callback,
        )
    sink.flush()
    assert publish.call_count == 1
    assert callback.on_failure.call_count == 8
    callback.on_success.assert_not_called()


def test_an_unreachable_store_is_a_storage_failure(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    lite = store()
    # What Lance raises when it cannot connect to an object store.
    unreachable = ValueError("LanceError(IO): Generic S3 error: error sending request")
    monkeypatch.setattr(lance, "dataset", Mock(side_effect=unreachable))
    with pytest.raises(OSError):
        _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))


# --- Derived tables


def test_write_rejects_an_aspect_that_cannot_be_browsed(store: Open) -> None:
    lite = store()
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    with pytest.raises(InvalidUrnError):
        _write(lite, _dataset("bad"), DataPlatformInstanceClass(platform="mysql"))
    assert list(lite.list_ids()) == [EVENTS_URN]


def test_a_malformed_entity_is_only_left_out_of_the_browse_index(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    lite = store()
    bad_urn = _dataset("bad")
    with monkeypatch.context() as patch:
        # Stored by something that does not check, such as another version.
        patch.setattr(lite, "post_update_hook", Mock())
        _write(lite, bad_urn, DataPlatformInstanceClass(platform="mysql"))
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    lite.close()

    reader = store(read_only=True)
    folder = "/databases/mysql/instances/default/datasets"
    assert [b.name for b in reader.ls(folder)] == ["events"]
    assert _hits(reader, "bad") == [bad_urn]
    assert _hits(reader, "events") == [EVENTS_URN]


def test_close_survives_another_writer_replacing_the_browse_index(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    lite, other = store(), store()
    _write(lite, _dataset("before"), DatasetPropertiesClass(name="before"))
    lite._sync_edges()
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    write_dataset = lance.write_dataset

    def lose_the_race(data: Any, uri: str, **kwargs: Any) -> lance.LanceDataset:
        if kwargs["mode"] != "overwrite":
            return write_dataset(data, uri, **kwargs)
        monkeypatch.undo()
        opened = lance.dataset(uri)
        other._sync_edges()
        # Writing to an open dataset commits against the version it was opened at.
        kwargs.pop("session")
        return write_dataset(data, opened, **kwargs)

    monkeypatch.setattr(lance, "write_dataset", lose_the_race)
    lite.close()

    reader = store(read_only=True)
    assert _hits(reader, "events") == [EVENTS_URN]
    folder = "/databases/mysql/instances/default/datasets"
    assert sorted(b.name for b in reader.ls(folder)) == ["before", "events"]


def test_open_reader_browses_a_store_that_was_created_again(store: Open) -> None:
    lite = store()
    for name in ("a", "b", "c"):
        _write(lite, _dataset(name), DatasetPropertiesClass(name=name))
    lite.close()
    reader = store(read_only=True)
    folder = "/databases/mysql/instances/default/datasets"
    assert len(reader.ls(folder)) == 3

    store().destroy()
    _write(store(), EVENTS_URN, DatasetPropertiesClass(name="events"))
    assert [b.name for b in reader.ls(folder)] == ["events"]


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL is unavailable on Windows")
def test_reopening_after_a_crash_catches_up_the_indexes(store: Open) -> None:
    first = store()
    _write(first, _dataset("before"), DatasetPropertiesClass(name="before"))
    first.close()
    script = """
import os, signal, sys
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.lite.lite_util import get_datahub_lite
from datahub.metadata.schema_classes import DatasetPropertiesClass
lite = get_datahub_lite({"type": "lancedb", "config": {"file": sys.argv[1]}})
lite.write(MetadataChangeProposalWrapper(
    entityUrn=sys.argv[2], aspect=DatasetPropertiesClass(name="events")))
os.kill(os.getpid(), signal.SIGKILL)
"""
    child = subprocess.run(
        [sys.executable, "-c", script, first.location(), EVENTS_URN],
        capture_output=True,
        timeout=60,
    )
    assert child.returncode == -signal.SIGKILL, child.stderr.decode()

    reopened = store()
    assert _hits(reopened, "events") == [EVENTS_URN]
    folder = "/databases/mysql/instances/default/datasets"
    assert sorted(b.name for b in reopened.ls(folder)) == ["before", "events"]


def test_updated_browse_index_equals_a_rebuilt_one(store: Open) -> None:
    lite = store()
    containers = {name: f"urn:li:container:{name}" for name in ("a", "b")}
    for name, urn in containers.items():
        _write(
            lite, urn, ContainerPropertiesClass(name=name), SubTypesClass(["Schema"])
        )
    _write(
        lite,
        EVENTS_URN,
        DatasetPropertiesClass(name="events"),
        SubTypesClass(["Table"]),
        ContainerClass(containers["a"]),
    )
    _write(lite, _dataset("other"), DatasetPropertiesClass(name="other"))
    lite._sync_edges()

    changes: Dict[str, _Aspect] = {
        "move": ContainerClass(containers["b"]),
        "rename": DatasetPropertiesClass(name="renamed"),
        "remove the name": DatasetPropertiesClass(),
        "change the type": SubTypesClass(["View"]),
    }
    for change, aspect in changes.items():
        before = _edges(lite)
        _write(lite, EVENTS_URN, aspect)
        lite._sync_edges()
        updated = _edges(lite)
        assert updated != before, change
        lite.reindex()
        assert updated == _edges(lite), change


def test_index_update_reads_only_what_changed(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = store()
    for i in range(5):
        _write(first, _dataset(f"t{i}"), DatasetPropertiesClass(name=f"t{i}"))
    first.close()

    lite = store()
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    live_aspects = Mock(wraps=lite._live_aspects)
    monkeypatch.setattr(lite, "_live_aspects", live_aspects)
    lite._sync_edges()
    lite._sync_chunks()
    assert [call.args[0] for call in live_aspects.call_args_list] == [[EVENTS_URN]] * 2


# --- Search


def test_name_search_ranks_the_exact_name_first(store: Open) -> None:
    lite = store()
    for name in ("events_daily", "events", "raw_events"):
        _write(lite, _dataset(name), DatasetPropertiesClass(name=name))
    mentions = _dataset("orders")
    _write(
        lite,
        mentions,
        DatasetPropertiesClass(name="orders", description="From events."),
    )
    hits = _hits(lite, "EVENTS")
    assert hits[0] == EVENTS_URN
    assert hits[-1] == mentions
    assert len(hits) == 4
    # Part of a word, which a keyword index alone cannot find.
    assert _hits(lite, "nts_dai") == [_dataset("events_daily")]
    assert _hits(lite, "my_schema.events_daily") == [_dataset("events_daily")]


def test_exact_name_is_found_among_more_matches_than_the_limit(store: Open) -> None:
    lite = store(search_limit=1)
    # Matches through the urn, with a shorter name than the exact one.
    for i in range(10):
        _write(lite, _dataset(f"events_{i}"), DatasetPropertiesClass(name=f"e{i}"))
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    assert _hits(lite, "events") == [EVENTS_URN]


@pytest.mark.parametrize("semantic", [False, True])
def test_document_search(store: Open, semantic: bool) -> None:
    lite = store(semantic=semantic)
    _write(
        lite,
        DOCUMENT_URN,
        _document("Refund policy", "Customers get their money back within 14 days."),
    )
    _write(
        lite,
        "urn:li:document:oncall",
        _document("Oncall guide", "Page the secondary when the primary is away."),
    )
    # Before and after the indexes exist.
    for _ in range(2):
        hits = list(lite.search("money back for customers", SearchFlavor.FREE_TEXT))
        assert hits[0].id == DOCUMENT_URN
        assert hits[0].aspect == "documentInfo"
        assert hits[0].snippet and "within 14 days" in hits[0].snippet
        lite.close()
        lite = store(semantic=semantic)


def test_search_text_is_not_interpreted(store: Open) -> None:
    lite = store()
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="o'brien_events"))
    assert _hits(lite, "o'brien_events") == [EVENTS_URN]
    for query in ("' OR 1=1 --", '"unbalanced', "a AND (b", "   "):
        _hits(lite, query)


def test_unchanged_text_is_not_embedded_again(store: Open) -> None:
    lite = store(semantic=True)
    embedder = CountingEmbedder(lite)
    long_text = "\n\n".join(f"Paragraph {i}. " + "word " * 250 for i in range(4))
    _write(lite, DOCUMENT_URN, _document("Guide", long_text))
    lite._sync_chunks()
    assert len(embedder.documents) == 4

    _write(
        lite,
        DOCUMENT_URN,
        _document("Guide", long_text.replace("graph 2", "graph two")),
    )
    _write(lite, DOCUMENT_URN, StatusClass(removed=False))
    lite._sync_chunks()
    lite.reindex()
    assert len(embedder.documents) == 5
    assert "graph two" in embedder.documents[-1]


def test_vectors_that_datahub_already_computed_are_reused(store: Open) -> None:
    lite = store(semantic=True)
    embedder = CountingEmbedder(lite)

    def semantic_content(model: str) -> SemanticContentClass:
        chunk = EmbeddingChunkClass(position=0, vector=[1.0] * 256, text="One chunk")
        return SemanticContentClass(
            embeddings={
                "any_key": EmbeddingModelDataClass(
                    modelVersion=model, generatedAt=0, totalChunks=1, chunks=[chunk]
                )
            }
        )

    _write(lite, DOCUMENT_URN, _document("Refund policy", "The whole text"))
    _write(lite, DOCUMENT_URN, semantic_content(f"classical/{MODEL}"))
    lite._sync_chunks()
    assert embedder.documents == []
    [row] = _table(lite, "chunks").to_table().to_pylist()
    assert row["vector"] == [1.0] * 256
    table = lite._open_table("chunks")
    assert table
    for query in ("refund policy", "one chunk"):
        [hit] = lite._keyword_hits(table, query, FullTextOperator.AND)
        assert hit["urn"] == DOCUMENT_URN

    _write(lite, DOCUMENT_URN, semantic_content("another/model"))
    lite._sync_chunks()
    assert embedder.documents == ["Refund policy\nThe whole text"]


def test_failed_embedding_keeps_the_metadata_and_is_tried_again(
    store: Open, caplog: pytest.LogCaptureFixture
) -> None:
    lite = store(semantic=True)
    _write(lite, DOCUMENT_URN, _document("Refund policy", "Some text"))
    lite._sync_chunks()
    embedder = CountingEmbedder(lite)
    embedder.fail_on = "Oncall"
    oncall_urn = "urn:li:document:oncall"
    _write(lite, oncall_urn, _document("Oncall guide", "Page the secondary."))
    lite.close()
    assert "Too many requests" in caplog.text

    reader = store(semantic=True, read_only=True)
    assert reader.get(oncall_urn, None) is not None
    assert _hits(reader, "Oncall") == [oncall_urn]
    vectors = _table(lite, "chunks").to_table(filter="vector IS NULL")
    assert vectors["urn"].to_pylist() == [oncall_urn]

    store(semantic=True).close()
    assert _table(lite, "chunks").count_rows("vector IS NULL") == 0


def test_store_works_when_the_embedding_model_is_never_reachable(store: Open) -> None:
    lite = store(semantic=True)
    lite._embed = Mock(return_value=None)  # type: ignore[method-assign]
    _write(lite, DOCUMENT_URN, _document("Refund policy", "Some text"))
    assert _hits(lite, "some text about refunds") == [DOCUMENT_URN]
    lite.close()

    recovered = store(semantic=True)
    assert _hits(recovered, "some text about refunds") == [DOCUMENT_URN]
    assert _table(recovered, "chunks").count_rows("vector IS NOT NULL") == 1


def test_changing_the_model(store: Open, caplog: pytest.LogCaptureFixture) -> None:
    lite = store()
    _write(lite, DOCUMENT_URN, _document("Refund policy", "Some text"))
    lite.close()

    # A reader cannot rebuild the index, but still searches by keyword.
    reader = store(semantic=True, read_only=True)
    assert _hits(reader, "some text") == [DOCUMENT_URN]
    assert "built with embedding model none" in caplog.text

    writer = store(semantic=True)
    assert _hits(writer, "some text") == [DOCUMENT_URN]
    assert _table(writer, "chunks").count_rows("vector IS NOT NULL") == 1


def test_a_writer_without_the_model_keeps_the_vectors(store: Open) -> None:
    lite = store(semantic=True)
    _write(lite, DOCUMENT_URN, _document("Refund policy", "Some text"))
    lite.close()

    plain = store()
    oncall_urn = "urn:li:document:oncall"
    _write(plain, oncall_urn, _document("Oncall guide", "Page the secondary."))
    plain.close()
    chunks = _table(plain, "chunks")
    assert chunks.count_rows("vector IS NOT NULL") == 1
    assert chunks.count_rows("vector IS NULL") == 1

    lite = store(semantic=True)
    embedder = CountingEmbedder(lite)
    lite._sync_chunks()
    lite._sync_chunks()
    assert embedder.documents == ["Oncall guide\nPage the secondary."]


def test_a_single_word_can_match_by_meaning(store: Open) -> None:
    lite = store(semantic=True)
    _write(lite, DOCUMENT_URN, _document("Refund policy", "Some text"))
    # The test model compares letters, so a typo is close.
    assert _hits(lite, "refnud") == [DOCUMENT_URN]


def test_vector_index(store: Open, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lancedb_lite, "_VECTOR_INDEX_ABOVE_ROWS", 300)
    lite = store(semantic=True)
    lite.write_batch(
        [
            MetadataChangeProposalWrapper(
                entityUrn=f"urn:li:document:{i}",
                aspect=_document(f"Report {i}", f"Numbers for region {i * 7919}."),
            )
            for i in range(400)
        ]
    )
    _write(lite, DOCUMENT_URN, _document("Refund policy", "Customers get money back."))
    lite.close()
    indexed = {
        f for i in _table(lite, "chunks").describe_indices() for f in i.field_names
    }
    assert indexed == {"urn", "text", "name_and_urn", "vector"}

    reader = store(semantic=True, read_only=True)
    table = reader._open_table("chunks")
    assert table
    assert (
        reader._vector_hits(table, "money back for customers")[0]["urn"] == DOCUMENT_URN
    )


def test_vector_search_reads_a_share_of_a_large_index(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lancedb_lite, "_VECTOR_INDEX_ABOVE_ROWS", 300)
    monkeypatch.setattr(lancedb_lite, "_ROWS_PER_VECTOR_PARTITION", 10)
    monkeypatch.setattr(lancedb_lite, "_MIN_VECTOR_PARTITIONS_READ", 2)
    lite = store(semantic=True)
    lite.write_batch(
        [
            MetadataChangeProposalWrapper(
                entityUrn=f"urn:li:document:{i}",
                aspect=_document(f"Report {i}", f"Numbers for region {i * 7919}."),
            )
            for i in range(400)
        ]
    )
    lite.close()

    def share_found(share: float) -> float:
        monkeypatch.setattr(lancedb_lite, "_VECTOR_PARTITIONS_READ_SHARE", share)
        reader = store(semantic=True, read_only=True, search_limit=100)
        table = reader._open_table("chunks")
        assert table
        return len(reader._vector_hits(table, "numbers for a region")) / 400

    # The number of partitions is approximate, so these are too.
    assert share_found(0.0) < 0.2
    assert 0.3 < share_found(0.5) < 0.9
    monkeypatch.setattr(lancedb_lite, "_MAX_VECTOR_PARTITIONS_READ", 2)
    assert share_found(0.5) < 0.2


def test_reindex_builds_the_indexes_without_a_close(store: Open) -> None:
    lite = store()
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    lite.reindex()
    indexed = {
        f for i in _table(lite, "chunks").describe_indices() for f in i.field_names
    }
    assert indexed == {"urn", "text", "name_and_urn"}


def test_every_fifth_semantic_result_is_a_keyword_hit(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    lite = store(semantic=True, search_limit=10)
    for i in range(12):
        _write(lite, f"urn:li:document:{i}", _document(f"Report {i}", "Revenue."))
    rare = ["urn:li:document:quokka", "urn:li:document:quokkas"]
    _write(lite, rare[0], _document("Quokka", "Quokka quokka."))
    _write(lite, rare[1], _document("Other", "A quokka, among many other things."))
    lite._sync_chunks()
    vector_hits = lite._vector_hits
    monkeypatch.setattr(
        lite,
        "_vector_hits",
        lambda *args: [h for h in vector_hits(*args) if h["urn"] not in rare],
    )
    table = lite._open_table("chunks")
    assert table
    nearest = [h["urn"] for h in lite._vector_hits(table, "a quokka")]
    assert len(nearest) == 12
    assert _hits(lite, "a quokka") == [*nearest[:4], rare[0], *nearest[4:8], rare[1]]
    # Without a keyword hit, vectors fill every place.
    nearest = [h["urn"] for h in lite._vector_hits(table, "zzz yyy")]
    assert _hits(lite, "zzz yyy") == nearest[:10]
    # And without vectors, keyword hits do.
    monkeypatch.setattr(lite, "_vector_hits", lambda *args: [])
    assert _hits(lite, "a quokka") == rare


def test_semantic_search_does_both_lookups_at_the_same_time(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    lite = store(semantic=True)
    _write(lite, DOCUMENT_URN, _document("Refunds", "Money back for customers."))
    lite._sync_chunks()
    # Each lookup waits here until the other has started too.
    both_started = threading.Barrier(2, timeout=10)
    for name in ("_vector_hits", "_keyword_hits"):

        def lookup(*args: Any, original: Any = getattr(lite, name)) -> Any:
            both_started.wait()
            return original(*args)

        monkeypatch.setattr(lite, name, lookup)
    assert _hits(lite, "money back") == [DOCUMENT_URN]


# --- Reads that share an instance, or cover the whole store


def test_threads_can_share_an_instance(store: Open) -> None:
    lite = store()
    urns = [_dataset(f"table_{i}") for i in range(40)]
    lite.write_batch(
        [
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=DatasetPropertiesClass(name=urn)
            )
            for urn in urns
        ]
    )

    def name_of(urn: str) -> object:
        entity = lite.get(urn, None)
        assert entity
        return entity["datasetProperties"]["name"]  # type: ignore[call-overload,index]

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(name_of, urns * 5)) == urns * 5


def test_a_thread_does_not_join_the_transaction_of_another(store: Open) -> None:
    lite = store()
    with ThreadPoolExecutor(1) as pool:
        with pytest.raises(RuntimeError, match="undo"), lite.transaction():
            other = pool.submit(_write, lite, EVENTS_URN, StatusClass(removed=False))
            _write(lite, DOCUMENT_URN, StatusClass(removed=False))
            raise RuntimeError("undo")
        other.result()
    assert list(lite.list_ids()) == [EVENTS_URN]


def test_exact_search_and_export_read_the_store_in_parts(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lancedb_lite, "_SCAN_ROWS", 3)
    lite = store()
    urns = [_dataset(f"table_{i}") for i in range(10)]
    for urn in urns:
        _write(lite, urn, DatasetPropertiesClass(name=urn), StatusClass(removed=False))
    _write(lite, urns[0], StatusClass(removed=True))

    def exact(query: str) -> List[str]:
        return sorted(hit.id for hit in lite.search(query, SearchFlavor.EXACT))

    assert exact("metadata ->> '$.name' IS NOT NULL") == urns
    # The two aspects that this compares are in different parts of the store.
    removed = "SELECT urn FROM metadata_aspect_v2 WHERE metadata ->> '$.removed'"
    assert exact(f"aspect_name = 'datasetProperties' AND urn IN ({removed})") == [
        urns[0]
    ]

    exported = [(mcp.entityUrn, mcp.aspectName) for mcp in lite.get_all_aspects()]
    assert sorted(exported) == sorted(
        (urn, name) for urn in urns for name in ("datasetProperties", "status")
    )


def test_other_calls_during_an_export(
    store: Open, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lancedb_lite, "_SCAN_ROWS", 2)
    lite = store()
    urns = [_dataset(f"table_{i}") for i in range(6)]
    for urn in urns:
        _write(lite, urn, StatusClass(removed=False))
    exported = []
    for mcp in lite.get_all_aspects():
        exported.append(mcp.entityUrn)
        assert mcp.entityUrn and lite.get(mcp.entityUrn, None)
        _write(lite, mcp.entityUrn, SubTypesClass(["Table"]))
    # Neither skips anything nor picks up what was written in the meantime.
    assert sorted(exported) == urns  # type: ignore[type-var]

    export = iter(lite.get_all_aspects())
    next(export)
    with lite.transaction(), pytest.raises(LiteTransactionError):
        list(export)


def test_text_that_became_shorter_leaves_no_old_chunks(store: Open) -> None:
    lite = store()
    paragraph = "Invoices are archived every month. " * 40
    _write(lite, DOCUMENT_URN, _document("Guide", f"{paragraph}\n\n{paragraph} zebra"))
    assert _hits(lite, "zebra") == [DOCUMENT_URN]
    _write(lite, DOCUMENT_URN, _document("Guide", "Short."))
    assert _hits(lite, "zebra") == []
    assert _table(lite, "chunks").count_rows() == 1


# --- Files


def test_destroy_keeps_files_that_are_not_ours(store: Open) -> None:
    lite = store()
    keep = pathlib.Path(lite.location()) / "notes.txt"
    keep.write_text("mine")
    lite.destroy()
    assert os.listdir(lite.location()) == ["notes.txt"]


def test_refuses_the_file_of_another_engine(tmp_path: pathlib.Path) -> None:
    file = tmp_path / "datahub.db"
    file.write_bytes(b"SQLite format 3\x00")
    with pytest.raises(ValueError):
        LanceDBLite(LanceDBLiteConfig(file=str(file)))
    assert file.read_bytes() == b"SQLite format 3\x00"


def test_read_only_does_not_create_a_store(store: Open, tmp_path: pathlib.Path) -> None:
    with pytest.raises(FileNotFoundError):
        store(read_only=True)
    assert list(tmp_path.iterdir()) == []


def test_read_only_writes_nothing(store: Open) -> None:
    lite = store()
    _write(lite, EVENTS_URN, DatasetPropertiesClass(name="events"))
    lite.close()
    versions = [_table(lite, t).version for t in ("aspects", "edges", "chunks")]

    reader = store(read_only=True)
    assert _hits(reader, "events") == [EVENTS_URN]
    assert reader.ls("/")
    reader.close()
    assert versions == [_table(lite, t).version for t in ("aspects", "edges", "chunks")]
