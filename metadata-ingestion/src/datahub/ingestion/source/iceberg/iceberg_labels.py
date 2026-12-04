import logging
import re
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import requests
from pydantic import BaseModel, Field, ValidationError
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.rest import RestCatalog

from datahub.configuration.common import AllowDenyPattern
from datahub.emitter.mce_builder import make_tag_urn
from datahub.ingestion.source.iceberg.iceberg_common import IcebergSourceReport
from datahub.metadata.schema_classes import GlobalTagsClass, TagAssociationClass

logger = logging.getLogger(__name__)

HTTP_GET = "GET"
LABELS_KEY_BYTES = b'"labels"'
# Iceberg REST "load table": GET /v1/{prefix}/namespaces/{namespace}/tables/{table}
LOAD_TABLE_PATH_RE = re.compile(r"/namespaces/[^/]+/tables/[^/]+/?$")


# Wire models: only the spec's hyphenated keys are accepted. Unknown keys are
# ignored so that later additions to the spec do not break ingestion.
class IcebergRestFieldLabels(BaseModel):
    field_id: int = Field(alias="field-id")
    labels: Dict[str, str]


class IcebergRestLabels(BaseModel):
    """The `labels` object of an Iceberg REST LoadTableResult (apache/iceberg#15750)."""

    object_labels: Optional[Dict[str, str]] = Field(default=None, alias="object-labels")
    fields: Optional[List[IcebergRestFieldLabels]] = None

    def table_tag_names(self, key_pattern: AllowDenyPattern) -> List[str]:
        return _tag_names(self.object_labels or {}, key_pattern)

    def field_tag_names(self, key_pattern: AllowDenyPattern) -> Dict[int, List[str]]:
        merged: Dict[int, Dict[str, str]] = {}
        for field_labels in self.fields or []:
            merged.setdefault(field_labels.field_id, {}).update(field_labels.labels)
        result: Dict[int, List[str]] = {}
        for field_id, labels in merged.items():
            names = _tag_names(labels, key_pattern)
            if names:
                result[field_id] = names
        return result


class _LoadTableResultLabels(BaseModel):
    # Only the labels are read; the rest of the LoadTableResult is left to pyiceberg.
    labels: Optional[IcebergRestLabels] = None


def label_tag_name(key: str, value: str) -> str:
    # Same `key:value` convention the Unity Catalog source uses for its tags.
    return f"{key}:{value}" if value else key


def _tag_names(labels: Dict[str, str], key_pattern: AllowDenyPattern) -> List[str]:
    return sorted(
        {
            label_tag_name(key, value)
            for key, value in labels.items()
            if key_pattern.allowed(key)
        }
    )


def global_tags_from_names(tag_names: List[str]) -> Optional[GlobalTagsClass]:
    if not tag_names:
        return None
    return GlobalTagsClass(
        tags=[TagAssociationClass(tag=make_tag_urn(name)) for name in tag_names]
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
            self._labels = _LoadTableResultLabels.model_validate_json(
                response.content
            ).labels
        except ValidationError as e:
            self._report.warning(
                title="Invalid catalog labels",
                message="The REST catalog returned labels that do not match the Iceberg REST spec. The table is ingested without them.",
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
    capture = LoadTableLabelsCapture(report)
    catalog._session.hooks["response"].append(capture.on_response)
    return capture
