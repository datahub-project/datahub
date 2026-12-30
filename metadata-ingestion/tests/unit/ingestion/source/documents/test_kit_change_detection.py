from typing import Dict, List, Optional

import pytest

from datahub.ingestion.source.documents.kit.change_detection import (
    DocumentChangeDetectionReport,
    StoredDocument,
    UnchangedDocumentTracker,
    check_unchanged,
    compute_ingest_fingerprint,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DocumentContentsClass,
    DocumentInfoClass,
    DocumentStateClass,
    DocumentStatusClass,
)

URN = "urn:li:document:example.1"
OTHER_URN = "urn:li:document:example.2"
PROPERTIES = {"revision": "7", "fingerprint": "abc", "path": "Root/Docs"}


def stored(properties: Dict[str, str], removed: bool = False) -> StoredDocument:
    stamp = AuditStampClass(time=0, actor="urn:li:corpuser:datahub")
    return StoredDocument(
        info=DocumentInfoClass(
            title="Runbook",
            status=DocumentStatusClass(state=DocumentStateClass.PUBLISHED),
            contents=DocumentContentsClass(text="body"),
            created=stamp,
            lastModified=stamp,
            customProperties=properties,
        ),
        removed=removed,
    )


def unchanged(
    document: Optional[StoredDocument],
    title: str = "Runbook",
    expected: Optional[Dict[str, str]] = None,
) -> bool:
    return check_unchanged(
        document,
        title=title,
        revision_property="revision",
        expected_properties=PROPERTIES if expected is None else expected,
    ).unchanged


def test_unchanged_ignores_stored_properties_the_source_does_not_compare() -> None:
    assert unchanged(stored({**PROPERTIES, "content_hash": "xyz"}))


@pytest.mark.parametrize("name", sorted(PROPERTIES))
def test_any_differing_property_counts_as_changed(name: str) -> None:
    assert not unchanged(stored({**PROPERTIES, name: "different"}))


def test_new_or_renamed_documents_count_as_changed() -> None:
    assert not unchanged(None)
    assert not unchanged(stored(PROPERTIES), title="Renamed")


def test_blank_revision_never_matches_even_when_both_sides_are_blank() -> None:
    blank = {**PROPERTIES, "revision": ""}
    assert not unchanged(stored(blank), expected=blank)


def test_fingerprint_does_not_depend_on_key_order() -> None:
    first = compute_ingest_fingerprint({"mode": "NATIVE", "limit": 1})
    assert first == compute_ingest_fingerprint({"limit": 1, "mode": "NATIVE"})
    assert first != compute_ingest_fingerprint({"limit": 2, "mode": "NATIVE"})


def test_idle_run_emits_one_presence_write_and_marks_every_document() -> None:
    present: List[str] = []
    tracker = UnchangedDocumentTracker(DocumentChangeDetectionReport(), present.append)

    assert list(tracker.record(URN, soft_deleted=False)) == []
    assert list(tracker.record(OTHER_URN, soft_deleted=False)) == []

    assert present == [URN, OTHER_URN]
    assert [wu.get_urn() for wu in tracker.presence_if_idle()] == [URN]


def test_no_presence_write_when_nothing_was_seen_or_something_was_emitted() -> None:
    report = DocumentChangeDetectionReport()
    tracker = UnchangedDocumentTracker(report, lambda urn: None)
    assert list(tracker.presence_if_idle()) == []

    restored = list(tracker.record(URN, soft_deleted=True))
    assert [wu.get_urn() for wu in restored] == [URN]
    assert report.documents_resurrected == 1
    report.report_workunit(restored[0])
    assert list(tracker.presence_if_idle()) == []
