import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import requests
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.rest import RestCatalog

from datahub.configuration.common import AllowDenyPattern
from datahub.ingestion.source.iceberg.iceberg_common import IcebergSourceReport

logger = logging.getLogger(__name__)

HTTP_GET = "GET"
LABELS_KEY_BYTES = b'"labels"'
# Iceberg REST "load table": GET /v1/{prefix}/namespaces/{namespace}/tables/{table}
LOAD_TABLE_PATH_RE = re.compile(r"/namespaces/[^/]+/tables/[^/]+/?$")

# Keys of the `labels` object of a LoadTableResult (apache/iceberg#15750). Only the
# spec's hyphenated keys are read; unknown keys are ignored so that later additions
# to the spec do not break ingestion.
LABELS_KEY = "labels"
OBJECT_LABELS_KEY = "object-labels"
FIELDS_KEY = "fields"
FIELD_ID_KEY = "field-id"
FIELD_LABELS_KEY = "labels"


@dataclass
class IcebergRestLabels:
    object_labels: Dict[str, str] = field(default_factory=dict)
    # Field ID -> labels. Several entries for the same field ID are merged.
    field_labels: Dict[int, Dict[str, str]] = field(default_factory=dict)
    # Where each entry that broke the spec was, for example `fields[1]`.
    invalid_entries: List[str] = field(default_factory=list)

    def table_tag_names(self, key_pattern: AllowDenyPattern) -> List[str]:
        return _tag_names(self.object_labels, key_pattern)

    def field_tag_names(self, key_pattern: AllowDenyPattern) -> Dict[int, List[str]]:
        result: Dict[int, List[str]] = {}
        for field_id, labels in self.field_labels.items():
            names = _tag_names(labels, key_pattern)
            if names:
                result[field_id] = names
        return result


def parse_labels(raw: Any) -> IcebergRestLabels:
    """Reads the `labels` object entry by entry, so one invalid entry only drops itself."""
    labels = IcebergRestLabels()
    if not isinstance(raw, dict):
        labels.invalid_entries.append(LABELS_KEY)
        return labels

    object_labels = raw.get(OBJECT_LABELS_KEY)
    if object_labels is not None:
        labels.object_labels = _parse_label_map(
            object_labels, OBJECT_LABELS_KEY, labels.invalid_entries
        )

    fields = raw.get(FIELDS_KEY)
    if fields is None:
        return labels
    if not isinstance(fields, list):
        labels.invalid_entries.append(FIELDS_KEY)
        return labels
    for index, entry in enumerate(fields):
        location = f"{FIELDS_KEY}[{index}]"
        field_id = entry.get(FIELD_ID_KEY) if isinstance(entry, dict) else None
        # bool is an int subclass, but `true` is not a field ID.
        if not isinstance(field_id, int) or isinstance(field_id, bool):
            labels.invalid_entries.append(location)
            continue
        labels.field_labels.setdefault(field_id, {}).update(
            _parse_label_map(
                entry.get(FIELD_LABELS_KEY),
                f"{location}.{FIELD_LABELS_KEY}",
                labels.invalid_entries,
            )
        )
    return labels


def _parse_label_map(raw: Any, location: str, invalid: List[str]) -> Dict[str, str]:
    if not isinstance(raw, dict):
        invalid.append(location)
        return {}
    result: Dict[str, str] = {}
    for key, value in raw.items():
        if isinstance(value, str):
            result[key] = value
        else:
            invalid.append(f"{location}.{key}")
    return result


def label_tag_name(key: str, value: str) -> str:
    return f"{key}:{value}" if value else key


def _tag_names(labels: Dict[str, str], key_pattern: AllowDenyPattern) -> List[str]:
    return sorted(
        {
            label_tag_name(key, value)
            for key, value in labels.items()
            if key_pattern.allowed(key)
        }
    )


class LoadTableLabelsCapture:
    """Keeps the `labels` of the last load-table response a REST catalog received.

    The pinned pyiceberg (0.11) parses the LoadTableResult into a model that drops
    `labels`, so we read them from the HTTP response through a requests hook. A capture
    belongs to one catalog, and each processing thread has its own catalog, so
    `reset()` -> `load_table()` -> `take()` returns the labels of that table.
    """

    def __init__(self, report: IcebergSourceReport) -> None:
        self._report = report
        self._labels: Optional[IcebergRestLabels] = None

    def reset(self) -> None:
        self._labels = None

    def take(self) -> Optional[IcebergRestLabels]:
        labels, self._labels = self._labels, None
        return labels

    def on_response(
        self, response: requests.Response, *args: Any, **kwargs: Any
    ) -> None:
        # Never raise from a requests hook: it would fail the table load itself.
        # Report only the URL path, so a query string never reaches the report.
        path = ""
        try:
            request = response.request
            if request is None or request.method != HTTP_GET or not response.ok:
                return
            path = urlparse(response.url).path
            if not LOAD_TABLE_PATH_RE.search(path):
                return
            # Cheap check before parsing the (possibly large) table metadata twice.
            if LABELS_KEY_BYTES not in response.content:
                return
            body = json.loads(response.content)
            raw_labels = body.get(LABELS_KEY) if isinstance(body, dict) else None
            if raw_labels is None:
                return
            labels = parse_labels(raw_labels)
            if labels.invalid_entries:
                self._report.warning(
                    title="Invalid catalog labels",
                    message="The REST catalog returned label entries that do not match the Iceberg REST spec. Those entries are skipped; the table's other labels are ingested.",
                    context=f"{path}: {', '.join(labels.invalid_entries)}",
                )
            self._labels = labels
        except ValueError as e:
            self._report.warning(
                title="Unreadable catalog response",
                message="The REST catalog's load-table response is not valid JSON, so its labels were not read.",
                context=path,
                exc=e,
            )
        except Exception as e:
            self._report.warning(
                title="Failed to read catalog labels",
                message="Could not read labels from the REST catalog response. The table is ingested without them.",
                context=path,
                exc=e,
            )


def attach_labels_capture(
    catalog: Catalog, report: IcebergSourceReport
) -> Optional[LoadTableLabelsCapture]:
    if not isinstance(catalog, RestCatalog):
        return None
    # TODO: read `Table.labels` instead once a pyiceberg release includes
    # apache/iceberg-python#4321, and drop this hook.
    session = getattr(catalog, "_session", None)
    if not isinstance(session, requests.Session):
        report.warning(
            title="Catalog labels unavailable",
            message="This pyiceberg version does not expose the REST catalog's HTTP session, so catalog labels are not ingested.",
        )
        return None
    capture = LoadTableLabelsCapture(report)
    session.hooks["response"].append(capture.on_response)
    return capture
