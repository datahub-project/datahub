import hashlib
import json
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    DocumentInfoClass,
    OwnershipClass,
    StatusClass,
)

DOCUMENT_ENTITY_TYPE = "document"
STORED_ASPECTS = [
    DocumentInfoClass.ASPECT_NAME,
    StatusClass.ASPECT_NAME,
    OwnershipClass.ASPECT_NAME,
]
FINGERPRINT_LENGTH = 16


@dataclass
class DocumentChangeDetectionReport(SourceReport):
    # Stored documents that could not be read back from DataHub, so they were
    # ingested again instead of being checked for changes.
    change_detection_lookup_failures: int = 0
    change_detection_batch_reads: int = 0
    # Batched reads that failed and were retried one document at a time.
    change_detection_batch_fallbacks: int = 0
    documents_resurrected: int = 0


@dataclass
class StoredDocument:
    """What DataHub holds for a document from an earlier run."""

    info: Optional[DocumentInfoClass]
    removed: bool
    # Owners this connector added earlier, identified by their attribution source.
    connector_owners: List[str] = field(default_factory=list)


@dataclass
class UnchangedCheck:
    unchanged: bool
    soft_deleted: bool


def compute_ingest_fingerprint(settings: Mapping[str, object]) -> str:
    """Hash of everything besides the source document that shapes the output.

    Stored on each document; a mismatch forces it to be ingested again, so config
    changes take effect without manual intervention. Renaming a key changes the hash,
    which re-ingests and re-embeds every document of every deployment once.
    """
    payload = json.dumps(settings, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:FINGERPRINT_LENGTH]


def check_unchanged(
    stored: Optional[StoredDocument],
    title: str,
    revision_property: str,
    expected_properties: Mapping[str, str],
) -> UnchangedCheck:
    """Compare a source item with its stored document.

    `expected_properties` are the custom properties an ingest of the item would write:
    the source revision (under `revision_property`), the ingest fingerprint, and
    whatever else can change without a new revision, such as the folder path. An item
    without a revision always counts as changed, so storing a blank revision after a
    failed embedding makes the next run retry it.
    """
    if (
        stored is None
        or stored.info is None
        or not expected_properties.get(revision_property)
    ):
        return UnchangedCheck(unchanged=False, soft_deleted=False)
    stored_properties = stored.info.customProperties
    unchanged = stored.info.title == title and all(
        stored_properties.get(name) == value
        for name, value in expected_properties.items()
    )
    return UnchangedCheck(unchanged=unchanged, soft_deleted=stored.removed)


def load_stored_documents(
    graph: Optional[DataHubGraph],
    urns: Sequence[str],
    owner_attribution_source: str,
    report: DocumentChangeDetectionReport,
) -> Dict[str, StoredDocument]:
    """Read back what DataHub holds for a page of documents, keyed by URN.

    Reads go to the entity store rather than search: a document soft-deleted by the
    previous run may not be indexed as removed yet, and missing that would leave a
    restored document deleted. Documents DataHub has never seen are absent from the
    result.
    """
    if graph is None or not urns:
        return {}
    try:
        entities = graph.get_entities(
            DOCUMENT_ENTITY_TYPE, list(urns), aspects=STORED_ASPECTS
        )
    except Exception as e:
        report.change_detection_batch_fallbacks += 1
        report.warning(
            title="Batched change detection lookup failed",
            message="Stored documents were read from DataHub one at a time "
            "instead, which is slower.",
            context=f"documents={len(urns)}",
            exc=e,
        )
        return _load_individually(graph, urns, owner_attribution_source, report)
    report.change_detection_batch_reads += 1
    return {
        urn: _to_stored_document(
            {name: value for name, (value, _) in aspects.items()},
            owner_attribution_source,
        )
        for urn, aspects in entities.items()
    }


def _load_individually(
    graph: DataHubGraph,
    urns: Sequence[str],
    owner_attribution_source: str,
    report: DocumentChangeDetectionReport,
) -> Dict[str, StoredDocument]:
    stored: Dict[str, StoredDocument] = {}
    for urn in urns:
        try:
            aspects = graph.get_entity_semityped(urn, aspects=STORED_ASPECTS)
        except Exception as e:
            report.change_detection_lookup_failures += 1
            report.warning(
                title="Change detection lookup failed",
                message="The stored document could not be read from DataHub, so it was "
                "ingested again instead of being checked for changes.",
                context=f"urn={urn}",
                exc=e,
            )
            continue
        stored[urn] = _to_stored_document(aspects, owner_attribution_source)
    return stored


def _to_stored_document(
    aspects: Mapping[str, object], owner_attribution_source: str
) -> StoredDocument:
    info = aspects.get(DocumentInfoClass.ASPECT_NAME)
    status = aspects.get(StatusClass.ASPECT_NAME)
    ownership = aspects.get(OwnershipClass.ASPECT_NAME)
    connector_owners: List[str] = []
    if isinstance(ownership, OwnershipClass):
        connector_owners = [
            owner.owner
            for owner in ownership.owners
            if owner.attribution is not None
            and owner.attribution.source == owner_attribution_source
        ]
    return StoredDocument(
        info=info
        if isinstance(info, DocumentInfoClass) and info.customProperties
        else None,
        removed=isinstance(status, StatusClass) and status.removed,
        connector_owners=connector_owners,
    )


class UnchangedDocumentTracker:
    """Keeps documents that are skipped as unchanged from being soft-deleted.

    `mark_present` records a URN in this run's stale-removal state.
    """

    def __init__(
        self,
        report: DocumentChangeDetectionReport,
        mark_present: Callable[[str], None],
    ):
        self._report = report
        self._mark_present = mark_present
        self._unchanged_urn: Optional[str] = None

    def record(self, urn: str, soft_deleted: bool) -> Iterable[MetadataWorkUnit]:
        """Register an unchanged document, restoring it if it was soft-deleted."""
        self._mark_present(urn)
        if self._unchanged_urn is None:
            self._unchanged_urn = urn
        if soft_deleted:
            self._report.documents_resurrected += 1
            yield _not_removed(urn)

    def presence_if_idle(self) -> Iterable[MetadataWorkUnit]:
        """Emit one no-op status write when every item was skipped as unchanged.

        Stale-entity removal treats a run that produced no workunits as a failed
        discovery and keeps the previous state, so a quiet run would never remove
        documents deleted from the source. Re-asserting that one present item is not
        removed changes nothing in DataHub, and a run that discovers nothing still
        produces nothing, so that fail-safe keeps working.
        """
        if self._report.events_produced == 0 and self._unchanged_urn is not None:
            yield _not_removed(self._unchanged_urn)


def _not_removed(urn: str) -> MetadataWorkUnit:
    return MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=StatusClass(removed=False)
    ).as_workunit()
