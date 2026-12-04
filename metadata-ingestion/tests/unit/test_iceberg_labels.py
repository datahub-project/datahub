from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional

import pytest
import requests_mock

from datahub.configuration.common import AllowDenyPattern
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.iceberg.iceberg import IcebergSource
from datahub.ingestion.source.iceberg.iceberg_common import (
    IcebergSourceConfig,
    IcebergSourceReport,
)
from datahub.metadata.schema_classes import GlobalTagsClass, SchemaMetadataClass

REST_URI = "http://iceberg-rest.test"
LOAD_TABLE_URL = f"{REST_URI}/v1/namespaces/my_db/tables/events"

TABLE_METADATA: Dict[str, Any] = {
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://warehouse/my_db/events",
    "last-sequence-number": 0,
    "last-updated-ms": 1700000000000,
    "last-column-id": 3,
    "current-schema-id": 0,
    "schemas": [
        {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "col_a", "required": False, "type": "string"},
                {
                    "id": 2,
                    "name": "col_b",
                    "required": False,
                    "type": {
                        "type": "struct",
                        "fields": [
                            {
                                "id": 3,
                                "name": "inner",
                                "required": False,
                                "type": "long",
                            }
                        ],
                    },
                },
            ],
        }
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 999,
    "default-sort-order-id": 0,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "properties": {},
    "snapshots": [],
    "snapshot-log": [],
    "metadata-log": [],
}

LABELS: Dict[str, Any] = {
    "object-labels": {"classification": "confidential", "certified": ""},
    "fields": [
        {"field-id": 1, "labels": {"pii": "email"}},
        {"field-id": 3, "labels": {"cost_center": "finance"}},
        # A second entry for the same field is merged, not dropped.
        {"field-id": 1, "labels": {"masking": "hash"}},
    ],
}


@pytest.fixture
def rest_catalog() -> Iterator[requests_mock.Mocker]:
    with requests_mock.Mocker() as m:
        m.get(f"{REST_URI}/v1/config", json={"defaults": {}, "overrides": {}})
        m.get(f"{REST_URI}/v1/namespaces", json={"namespaces": [["my_db"]]})
        m.get(
            f"{REST_URI}/v1/namespaces/my_db",
            json={"namespace": ["my_db"], "properties": {}},
        )
        m.get(
            f"{REST_URI}/v1/namespaces/my_db/tables",
            json={"identifiers": [{"namespace": ["my_db"], "name": "events"}]},
        )
        yield m


def _mock_load_table(m: requests_mock.Mocker, labels: Optional[Any]) -> None:
    response: Dict[str, Any] = {
        "metadata-location": "s3://warehouse/my_db/events/metadata/00000.metadata.json",
        "metadata": TABLE_METADATA,
        "config": {},
    }
    if labels is not None:
        response["labels"] = labels
    m.get(LOAD_TABLE_URL, json=response)


@dataclass
class IngestionRun:
    report: IcebergSourceReport
    workunits: List[MetadataWorkUnit]

    def table_tags(self) -> Optional[List[str]]:
        for wu in self.workunits:
            aspect = wu.get_aspect_of_type(GlobalTagsClass)
            if aspect:
                return [t.tag for t in aspect.tags]
        return None

    def field_tags(self) -> Dict[str, List[str]]:
        for wu in self.workunits:
            schema = wu.get_aspect_of_type(SchemaMetadataClass)
            if schema:
                return {
                    f.fieldPath.split(".")[-1]: [t.tag for t in f.globalTags.tags]
                    for f in schema.fields
                    if f.globalTags
                }
        raise AssertionError("no schemaMetadata emitted")


def _run(**config: Any) -> IngestionRun:
    source = IcebergSource(
        ctx=PipelineContext(run_id="iceberg-labels-test"),
        config=IcebergSourceConfig(
            catalog={"test": {"type": "rest", "uri": REST_URI}}, **config
        ),
    )
    workunits = list(source.get_workunits_internal())
    return IngestionRun(report=source.report, workunits=workunits)


def test_labels_become_table_and_column_tags(
    rest_catalog: requests_mock.Mocker,
) -> None:
    _mock_load_table(rest_catalog, LABELS)

    run = _run()

    assert run.table_tags() == [
        "urn:li:tag:certified",
        "urn:li:tag:classification:confidential",
    ]
    assert run.field_tags() == {
        "col_a": ["urn:li:tag:masking:hash", "urn:li:tag:pii:email"],
        "inner": ["urn:li:tag:cost_center:finance"],
    }
    assert run.report.tables_with_catalog_labels == 1


def test_label_pattern_filters_keys(rest_catalog: requests_mock.Mocker) -> None:
    _mock_load_table(rest_catalog, LABELS)

    run = _run(
        catalog_label_pattern=AllowDenyPattern(deny=["certified", "cost_center"])
    )

    assert run.table_tags() == ["urn:li:tag:classification:confidential"]
    assert run.field_tags() == {
        "col_a": ["urn:li:tag:masking:hash", "urn:li:tag:pii:email"]
    }


@pytest.mark.parametrize(
    "labels, config",
    [
        pytest.param(LABELS, {"extract_catalog_labels": False}, id="disabled"),
        pytest.param(None, {}, id="no_labels_in_response"),
    ],
)
def test_no_tags_without_labels(
    rest_catalog: requests_mock.Mocker, labels: Optional[Any], config: Dict[str, Any]
) -> None:
    _mock_load_table(rest_catalog, labels)

    run = _run(**config)

    assert run.table_tags() is None
    assert run.field_tags() == {}
    assert run.report.tables_with_catalog_labels == 0


@pytest.mark.parametrize(
    "labels",
    [
        pytest.param({"fields": [{"labels": {"pii": "email"}}]}, id="missing_field_id"),
        pytest.param(
            {"fields": [{"field_id": 1, "labels": {"pii": "email"}}]},
            id="snake_case_key",
        ),
    ],
)
def test_invalid_labels_are_reported_and_table_still_ingested(
    rest_catalog: requests_mock.Mocker, labels: Dict[str, Any]
) -> None:
    _mock_load_table(rest_catalog, labels)

    run = _run()

    assert run.table_tags() is None
    assert run.field_tags() == {}
    assert run.report.tables_scanned == 1
    assert [w.title for w in run.report.warnings] == ["Invalid catalog labels"]
    assert not run.report.failures
