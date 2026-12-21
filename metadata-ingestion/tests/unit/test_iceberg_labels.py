import json
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional

import pytest
import requests_mock

from datahub.configuration.common import AllowDenyPattern
from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.iceberg.iceberg import IcebergSource
from datahub.ingestion.source.iceberg.iceberg_common import (
    IcebergSourceConfig,
    IcebergSourceReport,
)
from datahub.metadata.schema_classes import GlobalTagsClass, SchemaMetadataClass

REST_URI = "http://iceberg-rest.test"
NAMESPACE = "my_db"
TABLE = "events"

TABLE_METADATA: Dict[str, Any] = {
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://warehouse/my_db/events",
    "last-sequence-number": 0,
    "last-updated-ms": 1700000000000,
    "last-column-id": 5,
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
                {
                    "id": 4,
                    "name": "col_c",
                    "required": False,
                    "type": {
                        "type": "list",
                        "element-id": 5,
                        "element": "string",
                        "element-required": False,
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


def _dataset_urn(table: str) -> str:
    return make_dataset_urn("iceberg", f"{NAMESPACE}.{table}")


def _mock_catalog(m: requests_mock.Mocker, tables: Dict[str, Optional[Any]]) -> None:
    """Mocks a REST catalog whose load-table responses carry the given labels."""
    m.get(f"{REST_URI}/v1/config", json={"defaults": {}, "overrides": {}})
    m.get(f"{REST_URI}/v1/namespaces", json={"namespaces": [[NAMESPACE]]})
    m.get(
        f"{REST_URI}/v1/namespaces/{NAMESPACE}",
        json={"namespace": [NAMESPACE], "properties": {}},
    )
    m.get(
        f"{REST_URI}/v1/namespaces/{NAMESPACE}/tables",
        json={"identifiers": [{"namespace": [NAMESPACE], "name": t} for t in tables]},
    )
    for table, labels in tables.items():
        response: Dict[str, Any] = {
            "metadata-location": f"s3://warehouse/{NAMESPACE}/{table}/metadata/00000.metadata.json",
            "metadata": TABLE_METADATA,
            "config": {},
        }
        if labels is not None:
            response["labels"] = labels
        m.get(f"{REST_URI}/v1/namespaces/{NAMESPACE}/tables/{table}", json=response)


@pytest.fixture
def rest_mock() -> Iterator[requests_mock.Mocker]:
    with requests_mock.Mocker() as m:
        yield m


@dataclass
class IngestionRun:
    report: IcebergSourceReport
    workunits: List[MetadataWorkUnit]

    def table_tags(self, table: str = TABLE) -> Optional[List[str]]:
        urn = _dataset_urn(table)
        for wu in self.workunits:
            aspect = wu.get_aspect_of_type(GlobalTagsClass)
            if aspect and wu.get_urn() == urn:
                return [t.tag for t in aspect.tags]
        return None

    def schema(self, table: str = TABLE) -> SchemaMetadataClass:
        urn = _dataset_urn(table)
        for wu in self.workunits:
            schema = wu.get_aspect_of_type(SchemaMetadataClass)
            if schema and wu.get_urn() == urn:
                return schema
        raise AssertionError(f"no schemaMetadata emitted for {urn}")

    def field_tags(self, table: str = TABLE) -> Dict[str, List[str]]:
        return {
            f.fieldPath.split(".")[-1]: [t.tag for t in f.globalTags.tags]
            for f in self.schema(table).fields
            if f.globalTags
        }


def _run(use_default_label_setting: bool = False, **config: Any) -> IngestionRun:
    if not use_default_label_setting:
        config.setdefault("extract_catalog_labels", True)
    source = IcebergSource(
        ctx=PipelineContext(run_id="iceberg-labels-test"),
        config=IcebergSourceConfig(
            catalog={"test": {"type": "rest", "uri": REST_URI}}, **config
        ),
    )
    workunits = list(source.get_workunits_internal())
    return IngestionRun(report=source.report, workunits=workunits)


def test_labels_become_table_and_column_tags(rest_mock: requests_mock.Mocker) -> None:
    _mock_catalog(rest_mock, {TABLE: LABELS})

    run = _run()

    assert run.table_tags() == [
        "urn:li:tag:certified",
        "urn:li:tag:classification:confidential",
    ]
    assert run.field_tags() == {
        "col_a": ["urn:li:tag:masking:hash", "urn:li:tag:pii:email"],
        "inner": ["urn:li:tag:cost_center:finance"],
    }
    # The property that carries column tags through schema_util is not exposed.
    for schema_field in run.schema().fields:
        assert "catalog-label-tags" not in json.loads(schema_field.jsonProps or "{}")
    assert run.report.tables_with_catalog_labels == 1
    assert run.report.catalog_labels_unmatched_field_ids == 0
    assert not run.report.warnings


@pytest.mark.parametrize("processing_threads", [1, 2])
def test_labels_stay_with_their_table(
    rest_mock: requests_mock.Mocker, processing_threads: int
) -> None:
    # Labelled and unlabelled tables alternate, so labels left over from the
    # previous load on a thread would end up on the wrong table.
    _mock_catalog(
        rest_mock,
        {
            "t1": {"object-labels": {"owner": "t1"}},
            "t2": None,
            "t3": {
                "object-labels": {"owner": "t3"},
                "fields": [{"field-id": 2, "labels": {"struct_label": "t3"}}],
            },
            "t4": None,
            "t5": {"object-labels": {"owner": "t5"}},
            "t6": None,
        },
    )

    run = _run(processing_threads=processing_threads)

    assert {t: run.table_tags(t) for t in ["t1", "t2", "t3", "t4", "t5", "t6"]} == {
        "t1": ["urn:li:tag:owner:t1"],
        "t2": None,
        "t3": ["urn:li:tag:owner:t3"],
        "t4": None,
        "t5": ["urn:li:tag:owner:t5"],
        "t6": None,
    }
    assert {t: run.field_tags(t) for t in ["t1", "t2", "t3", "t4"]} == {
        "t1": {},
        "t2": {},
        "t3": {"col_b": ["urn:li:tag:struct_label:t3"]},
        "t4": {},
    }
    assert run.report.tables_with_catalog_labels == 3


def test_label_pattern_filters_keys(rest_mock: requests_mock.Mocker) -> None:
    _mock_catalog(rest_mock, {TABLE: LABELS})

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
        pytest.param({}, {}, id="empty_labels"),
        pytest.param(
            LABELS,
            {"catalog_label_pattern": AllowDenyPattern(deny=[".*"])},
            id="all_keys_denied",
        ),
    ],
)
def test_no_tags_without_labels(
    rest_mock: requests_mock.Mocker, labels: Optional[Any], config: Dict[str, Any]
) -> None:
    _mock_catalog(rest_mock, {TABLE: labels})

    run = _run(**config)

    assert run.table_tags() is None
    assert run.field_tags() == {}
    assert run.report.tables_with_catalog_labels == 0


def test_labels_are_off_by_default(rest_mock: requests_mock.Mocker) -> None:
    _mock_catalog(rest_mock, {TABLE: LABELS})

    run = _run(use_default_label_setting=True)

    assert run.table_tags() is None
    assert run.field_tags() == {}


def test_invalid_entries_are_skipped_and_reported(
    rest_mock: requests_mock.Mocker,
) -> None:
    _mock_catalog(
        rest_mock,
        {
            TABLE: {
                "object-labels": {"classification": "confidential", "bad": None},
                "fields": [
                    {"labels": {"pii": "email"}},
                    {"field_id": 3, "labels": {"cost_center": "finance"}},
                    {"field-id": 1, "labels": {"masking": "hash", "bad": 1}},
                ],
            }
        },
    )

    run = _run()

    assert run.table_tags() == ["urn:li:tag:classification:confidential"]
    assert run.field_tags() == {"col_a": ["urn:li:tag:masking:hash"]}
    assert run.report.tables_scanned == 1
    assert [w.title for w in run.report.warnings] == ["Invalid catalog labels"]
    assert not run.report.failures


def test_labels_on_unvisited_fields_are_counted(
    rest_mock: requests_mock.Mocker,
) -> None:
    # Field 5 is the element of the list column col_c; 99 is not in the schema.
    _mock_catalog(
        rest_mock,
        {
            TABLE: {
                "fields": [
                    {"field-id": 4, "labels": {"pii": "list"}},
                    {"field-id": 5, "labels": {"pii": "element"}},
                    {"field-id": 99, "labels": {"pii": "stale"}},
                ]
            }
        },
    )

    run = _run()

    assert run.field_tags() == {"col_c": ["urn:li:tag:pii:list"]}
    assert run.report.catalog_labels_unmatched_field_ids == 2
