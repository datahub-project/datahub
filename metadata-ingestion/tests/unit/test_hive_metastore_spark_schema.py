import json
from typing import Any, Dict, Iterable, List, Optional, Tuple
from unittest.mock import MagicMock, patch

import pytest

from datahub.emitter.mce_builder import make_dataset_urn, make_schema_field_urn
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql.hive.hive_data_fetcher import HiveDataFetcher
from datahub.ingestion.source.sql.hive.hive_metastore_source import (
    HiveMetastore,
    HiveMetastoreSource,
)
from datahub.metadata.schema_classes import (
    SchemaMetadataClass,
    TimeTypeClass,
    UpstreamLineageClass,
)
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path
from tests.unit.hive_test_utils import create_thrift_fetcher_for_test

TABLE_URN = make_dataset_urn("hive", "my_db.events")
VIEW_URN = make_dataset_urn("hive", "my_db.events_view")
SCHEMA_PROPERTY = "spark.sql.sources.schema"
WARNING_TITLE = "Spark table schema not usable"

# What Spark writes to the metastore columns when it cannot store the real ones.
PLACEHOLDER = ("col", "array<string>", "from deserializer")


def _spark_field(
    name: str, type_: Any, nullable: bool = True, comment: Optional[str] = None
) -> Dict[str, Any]:
    return {
        "name": name,
        "type": type_,
        "nullable": nullable,
        "metadata": {"comment": comment} if comment else {},
    }


def _struct(*fields: Dict[str, Any]) -> Dict[str, Any]:
    return {"type": "struct", "fields": list(fields)}


SPARK_SCHEMA = json.dumps(
    _struct(
        _spark_field("eventId", "long", nullable=False, comment="event key"),
        _spark_field("small", "short"),
        # The partition column comes first to show that it is not order dependent.
        _spark_field("dt", "date", nullable=False),
        _spark_field("amount", "decimal(10,2)"),
        _spark_field(
            "payload",
            _struct(
                _spark_field("a", "integer", nullable=False, comment="member"),
                _spark_field("b", _struct(_spark_field("c", "string"))),
            ),
            comment="the payload",
        ),
        _spark_field(
            "items",
            {
                "type": "array",
                "containsNull": True,
                "elementType": _struct(
                    _spark_field("sku", "string", nullable=False, comment="item sku")
                ),
            },
        ),
        _spark_field(
            "attrs",
            {
                "type": "map",
                "keyType": "string",
                "valueType": "long",
                "valueContainsNull": True,
            },
        ),
        {
            "name": "code",
            "type": "string",
            "nullable": True,
            "metadata": {"__CHAR_VARCHAR_TYPE_STRING": "varchar(10)"},
        },
    )
)


def _split(schema: str, parts: int) -> Dict[str, str]:
    size = -(-len(schema) // parts)
    return {
        f"{SCHEMA_PROPERTY}.numParts": str(parts),
        **{
            f"{SCHEMA_PROPERTY}.part.{i}": schema[i * size : (i + 1) * size]
            for i in range(parts)
        },
    }


class _StubFetcher:
    def __init__(
        self,
        columns: List[Tuple[str, str, str]],
        partitions: List[Tuple[str, str, str]],
        properties: Dict[str, str],
    ) -> None:
        self._columns = columns
        self._partitions = partitions
        self._properties = properties

    def fetch_table_rows(self) -> Iterable[Dict[str, Any]]:
        for is_partition, columns in enumerate((self._columns, self._partitions)):
            for order, (name, type_, comment) in enumerate(columns):
                yield {
                    "schema_name": "my_db",
                    "table_name": "events",
                    "table_type": "EXTERNAL_TABLE",
                    "create_date": "2024-01-01",
                    "col_name": name,
                    "col_sort_order": order,
                    "col_description": comment,
                    "col_type": type_,
                    "is_partition_col": is_partition,
                    "table_location": "s3://bucket/warehouse/events",
                }

    def fetch_view_rows(self) -> Iterable[Dict[str, Any]]:
        yield {
            "schema_name": "my_db",
            "table_name": "events_view",
            "table_type": "VIRTUAL_VIEW",
            "view_expanded_text": "SELECT `events`.`eventid` AS `id` FROM `my_db`.`events`",
            "description": None,
            "create_date": "2024-01-02",
            "col_name": "id",
            "col_sort_order": 0,
            "col_description": None,
            "col_type": "bigint",
        }

    def fetch_schema_rows(self) -> Iterable[Dict[str, Any]]:
        return [{"schema": "my_db"}]

    def fetch_table_properties_rows(self) -> Iterable[Dict[str, Any]]:
        for key, value in self._properties.items():
            yield {
                "schema_name": "my_db",
                "table_name": "events",
                "PARAM_KEY": key,
                "PARAM_VALUE": value,
            }

    def close(self) -> None:
        pass


def _run(
    fetcher: HiveDataFetcher, **extra_config: Any
) -> Tuple[HiveMetastoreSource, Dict[Tuple[str, str], Any]]:
    config = HiveMetastore.model_validate(
        {
            "host_port": "localhost:3306",
            **extra_config,
        }
    )
    with patch("datahub.ingestion.source.sql.hive.hive_sql_fetcher.SQLAlchemyClient"):
        source = HiveMetastoreSource(config, PipelineContext(run_id="hms-spark"))
    source._fetcher = fetcher
    aspects: Dict[Tuple[str, str], Any] = {}
    for wu in source.get_workunits():
        for aspect_type in (SchemaMetadataClass, UpstreamLineageClass):
            aspect = wu.get_aspect_of_type(aspect_type)
            if aspect is not None:
                aspects[(wu.get_urn(), aspect_type.ASPECT_NAME)] = aspect
    assert not source.report.failures
    return source, aspects


def _fields(aspects: Dict[Tuple[str, str], Any]) -> List[Tuple[Any, ...]]:
    schema = aspects[(TABLE_URN, "schemaMetadata")]
    return [
        (
            get_simple_field_path_from_v2_field_path(f.fieldPath),
            f.nativeDataType,
            f.nullable,
            f.description or None,
            bool(f.isPartitioningKey),
        )
        for f in schema.fields
    ]


@pytest.mark.parametrize(
    "properties",
    [{SCHEMA_PROPERTY: SPARK_SCHEMA}, _split(SPARK_SCHEMA, 3)],
    ids=["single", "split"],
)
@pytest.mark.parametrize("columns", [[PLACEHOLDER], []], ids=["placeholder", "empty"])
def test_spark_schema_replaces_placeholder(
    columns: List[Tuple[str, str, str]], properties: Dict[str, str]
) -> None:
    source, aspects = _run(
        _StubFetcher(columns, [("dt", "date", "partition day")], properties)
    )

    assert _fields(aspects) == [
        ("eventid", "bigint", False, "event key", False),
        ("small", "smallint", True, None, False),
        ("amount", "decimal(10,2)", True, None, False),
        ("payload", "struct<a:int,b:struct<c:string>>", True, "the payload", False),
        ("payload.a", "int", False, "member", False),
        ("payload.b", "struct<c:string>", True, None, False),
        ("payload.b.c", "string", True, None, False),
        ("items", "array<struct<sku:string>>", True, None, False),
        ("items.sku", "string", False, "item sku", False),
        ("attrs", "map<string,bigint>", True, None, False),
        ("code", "varchar(10)", True, None, False),
        ("dt", "date", False, "partition day", True),
    ]
    assert not source.report.warnings


def test_timestamp_ntz_is_a_timestamp() -> None:
    schema = json.dumps(_struct(_spark_field("seen", "timestamp_ntz")))
    _, aspects = _run(_StubFetcher([PLACEHOLDER], [], {SCHEMA_PROPERTY: schema}))

    [field] = aspects[(TABLE_URN, "schemaMetadata")].fields
    assert isinstance(field.type.type, TimeTypeClass)
    assert field.nativeDataType == "timestamp"


def test_stale_spark_schema_does_not_override_metastore_columns() -> None:
    source, aspects = _run(
        _StubFetcher(
            [("id", "bigint", "key"), ("added_in_hive", "string", "")],
            [],
            {SCHEMA_PROPERTY: json.dumps(_struct(_spark_field("id", "integer")))},
        )
    )

    assert _fields(aspects) == [
        ("id", "bigint", True, "key", False),
        ("added_in_hive", "string", True, None, False),
    ]
    assert not source.report.warnings


@pytest.mark.parametrize(
    "properties",
    [
        {"spark.sql.sources.provider": "delta"},
        {SCHEMA_PROPERTY: SPARK_SCHEMA[:-5]},
        {SCHEMA_PROPERTY: json.dumps(_struct())},
        {SCHEMA_PROPERTY: json.dumps(_struct(_spark_field("a", {"type": "new"})))},
        {
            k: v
            for k, v in _split(SPARK_SCHEMA, 3).items()
            if k != f"{SCHEMA_PROPERTY}.part.1"
        },
    ],
    ids=["missing", "malformed", "no_fields", "unknown_type", "missing_part"],
)
def test_unusable_spark_schema_falls_back_with_warning(
    properties: Dict[str, str],
) -> None:
    source, aspects = _run(_StubFetcher([PLACEHOLDER], [], properties))

    assert _fields(aspects) == [("col", "array<string>", True, PLACEHOLDER[2], False)]
    assert [w.title for w in source.report.warnings] == [WARNING_TITLE]


def test_hive_table_that_looks_like_the_placeholder_is_not_reported() -> None:
    source, aspects = _run(_StubFetcher([("col", "array<string>", "")], [], {}))

    assert _fields(aspects) == [("col", "array<string>", True, None, False)]
    assert not source.report.warnings


def test_lineage_uses_spark_columns() -> None:
    _, aspects = _run(
        _StubFetcher([PLACEHOLDER], [], {SCHEMA_PROPERTY: SPARK_SCHEMA}),
        emit_storage_lineage=True,
    )

    fields = aspects[(TABLE_URN, "schemaMetadata")].fields
    view_lineage = aspects[(VIEW_URN, "upstreamLineage")].fineGrainedLineages
    assert [fgl.upstreams for fgl in view_lineage] == [
        [make_schema_field_urn(TABLE_URN, _fields(aspects)[0][0])]
    ]
    storage_lineage = aspects[(TABLE_URN, "upstreamLineage")].fineGrainedLineages
    assert [fgl.downstreams for fgl in storage_lineage] == [
        [make_schema_field_urn(TABLE_URN, f.fieldPath)] for f in fields
    ]


def test_spark_schema_over_thrift() -> None:
    def field(name: str, type_: str, comment: str) -> MagicMock:
        # `name` is reserved by the MagicMock constructor.
        mock = MagicMock(type=type_, comment=comment)
        mock.name = name
        return mock

    table = MagicMock(
        tableName="events",
        dbName="my_db",
        tableType="EXTERNAL_TABLE",
        createTime=0,
        partitionKeys=[field("dt", "date", "partition day")],
        parameters=_split(SPARK_SCHEMA, 3),
        viewExpandedText=None,
    )
    table.sd.location = "s3://bucket/warehouse/events"

    fetcher = create_thrift_fetcher_for_test("localhost")
    with patch(
        "datahub.ingestion.source.sql.hive.hive_thrift_fetcher.HiveMetastoreThriftClient.connect"
    ):
        client = fetcher._ensure_connected()
    client._client = MagicMock()
    client._client.get_all_databases.return_value = ["my_db"]
    client._client.get_all_tables.return_value = ["events"]
    client._client.get_table.return_value = table
    client._client.get_fields.return_value = [field(*PLACEHOLDER)]

    _, aspects = _run(fetcher, connection_type="thrift", host_port="localhost:9083")

    fields = _fields(aspects)
    assert fields[0] == ("eventid", "bigint", False, "event key", False)
    assert fields[-1] == ("dt", "date", False, "partition day", True)
    assert len(fields) == 12
