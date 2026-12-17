from typing import List, Optional, Tuple, Union
from unittest.mock import MagicMock

import pytest

from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
    SkippedPaths,
    add_partition_columns_to_schema,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.metadata.schema_classes import (
    NumberTypeClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    StringTypeClass,
)


class TestAddPartitionColumnsToSchema:
    def create_mock_path_spec(
        self, partition_result: Optional[List[Tuple[str, str]]] = None
    ) -> PathSpec:
        mock_path_spec = MagicMock(spec=PathSpec)
        mock_path_spec.get_partition_from_path.return_value = partition_result
        return mock_path_spec

    def create_schema_field(
        self,
        field_path: str,
        field_type: Union[StringTypeClass, NumberTypeClass] = StringTypeClass(),
    ) -> SchemaFieldClass:
        return SchemaFieldClass(
            fieldPath=field_path,
            nativeDataType="string",
            type=SchemaFieldDataTypeClass(field_type),
            nullable=False,
            recursive=False,
        )

    @pytest.mark.parametrize(
        "partition_keys,expected_field_paths",
        [
            # Simple partition
            ([("year", "2023")], ["year"]),
            # Multiple partitions
            ([("year", "2023"), ("month", "01")], ["year", "month"]),
            # Complex partition keys with underscores
            (
                [("partition_0", "value1"), ("partition_1", "value2")],
                ["partition_0", "partition_1"],
            ),
            # User's complex case
            (
                [("date", "2023-01-01"), ("region", "us-east"), ("category", "sales")],
                ["date", "region", "category"],
            ),
        ],
    )
    def test_add_partition_columns_basic(self, partition_keys, expected_field_paths):
        # Setup
        path_spec = self.create_mock_path_spec(partition_keys)
        fields = [
            self.create_schema_field("existing_field1"),
            self.create_schema_field("existing_field2"),
        ]
        original_field_count = len(fields)

        # Execute
        add_partition_columns_to_schema(path_spec, "/test/path", fields)

        # Assert
        assert len(fields) == original_field_count + len(expected_field_paths)

        # Check that partition fields were added correctly
        partition_fields = fields[original_field_count:]
        for i, expected_path in enumerate(expected_field_paths):
            field = partition_fields[i]
            assert field.fieldPath == expected_path
            assert field.isPartitioningKey is True
            assert field.nullable is False
            assert isinstance(field.type.type, StringTypeClass)
            assert field.nativeDataType == "string"

    @pytest.mark.parametrize(
        "existing_fields,expected_v2_format",
        [
            # v1 format only
            (["regular_field", "another_field"], False),
            # v2 format detected
            (["[version=2.0].[type=string].existing_field", "regular_field"], True),
            # Mixed with v2 present
            (["regular_field", "[version=2.0].[type=int].id", "another_field"], True),
            # Empty fields list
            ([], False),
        ],
    )
    def test_fieldpath_version_detection(self, existing_fields, expected_v2_format):
        path_spec = self.create_mock_path_spec([("year", "2023")])
        fields = [
            self.create_schema_field(field_path) for field_path in existing_fields
        ]
        original_field_count = len(fields)

        add_partition_columns_to_schema(path_spec, "/test/path", fields)

        if expected_v2_format:
            partition_field = fields[original_field_count]
            assert partition_field.fieldPath == "[version=2.0].[type=string].year"
        else:
            partition_field = fields[original_field_count]
            assert partition_field.fieldPath == "year"

    @pytest.mark.parametrize(
        "partition_result",
        [
            None,  # No partitions detected
            [],  # Empty partition list
        ],
    )
    def test_no_partitions_detected(self, partition_result):
        path_spec = self.create_mock_path_spec(partition_result)
        fields = [
            self.create_schema_field("existing_field1"),
            self.create_schema_field("existing_field2"),
        ]
        original_fields = fields.copy()

        add_partition_columns_to_schema(path_spec, "/test/path", fields)

        assert fields == original_fields

    def test_preserves_existing_fields(self):
        path_spec = self.create_mock_path_spec([("year", "2023")])
        original_field = self.create_schema_field("existing_field", NumberTypeClass())
        original_field.isPartitioningKey = False
        fields = [original_field]

        add_partition_columns_to_schema(path_spec, "/test/path", fields)

        assert fields[0] == original_field
        assert fields[0].fieldPath == "existing_field"
        assert isinstance(fields[0].type.type, NumberTypeClass)
        assert fields[0].isPartitioningKey is False

        assert len(fields) == 2
        assert fields[1].fieldPath == "year"
        assert fields[1].isPartitioningKey is True

    def test_empty_fields_list(self):
        path_spec = self.create_mock_path_spec([("year", "2023")])
        fields: List[SchemaFieldClass] = []

        add_partition_columns_to_schema(path_spec, "/test/path", fields)

        assert len(fields) == 1
        assert fields[0].fieldPath == "year"
        assert fields[0].isPartitioningKey is True

    def test_real_world_complex_partition_scenario(self):
        # This simulates the user's path spec:
        # /{partition_key[0]}={partition[0]}/{partition_key[1]}={partition[1]}/{partition_key[2]}={partition[2]}/
        partition_keys = [
            ("date", "2023-12-01"),
            ("region", "us-east"),
            ("category", "sales"),
        ]

        path_spec = self.create_mock_path_spec(partition_keys)
        fields = [
            self.create_schema_field("customer_id"),
            self.create_schema_field("amount"),
            self.create_schema_field("transaction_date"),
        ]
        original_field_count = len(fields)

        add_partition_columns_to_schema(
            path_spec,
            "https://odedmdatacataloggold.blob.core.windows.net/settler/transactions/partitioned/date=2023-12-01/region=us-east/category=sales/data.parquet",
            fields,
        )

        assert len(fields) == original_field_count + 3

        partition_fields = fields[original_field_count:]
        expected_partitions = ["date", "region", "category"]

        for i, expected_name in enumerate(expected_partitions):
            field = partition_fields[i]
            assert field.fieldPath == expected_name
            assert field.isPartitioningKey is True
            assert field.nullable is False
            assert isinstance(field.type.type, StringTypeClass)


@pytest.mark.parametrize(
    "platform_instance, prefix, urn, kept",
    [
        (
            None,
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/data/t1,PROD)",
            True,
        ),
        (
            None,
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/data,PROD)",
            True,
        ),
        # A sibling that only shares the prefix text is not under the skipped path.
        (
            None,
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/database/t1,PROD)",
            False,
        ),
        (
            None,
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:gcs,bkt/data/t1,PROD)",
            False,
        ),
        (
            "inst",
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,inst.bkt/data/t1,PROD)",
            True,
        ),
        (
            "inst",
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/data/t1,PROD)",
            False,
        ),
        # A table named above the skipped folder, e.g. `{table}/{dept}/`.
        (
            None,
            "bkt/data/t1/dept_a",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/data/t1,PROD)",
            True,
        ),
        (
            "inst",
            "bkt/data/t1/dept_a",
            "urn:li:dataset:(urn:li:dataPlatform:s3,inst.bkt/data/t1,PROD)",
            True,
        ),
        (
            None,
            "bkt/data/t1/dept_a",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/data/t10,PROD)",
            False,
        ),
        # Nothing was listed at all, so every dataset of the instance is kept.
        (None, "", "urn:li:dataset:(urn:li:dataPlatform:s3,other/t1,PROD)", True),
        (None, "bkt/data", "urn:li:container:0123456789abcdef", True),
        (None, "bkt/data", "urn:li:dashboard:(looker,dash_1)", False),
        # URN names percent-encode `(`, `)` and `,`.
        (
            None,
            "bkt/sales(eu)",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/sales%28eu%29/t1,PROD)",
            True,
        ),
        # The server or the recipe may have lowercased the URN.
        (
            None,
            "bkt/Sales",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/sales/t1,PROD)",
            True,
        ),
        (
            "Inst",
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,inst.bkt/data/t1,PROD)",
            True,
        ),
        # A malformed URN left in an old checkpoint is not kept, and does not raise.
        (
            None,
            "bkt/data",
            "urn:li:dataset:(urn:li:dataPlatform:s3,bkt/data,x/t1,PROD)",
            False,
        ),
    ],
)
def test_skipped_paths(
    platform_instance: Optional[str], prefix: str, urn: str, kept: bool
) -> None:
    skipped = SkippedPaths("s3", platform_instance, "PROD", lambda: frozenset())
    skipped.add(prefix)
    assert skipped(urn) is kept


def _s3_dataset(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:s3,{name},PROD)"


def test_skipped_paths_keep_what_any_skipped_prefix_covers() -> None:
    skipped = SkippedPaths("s3", None, "PROD", lambda: frozenset())
    for prefix in ["bkt/a", "bkt/b/t1/dept_x", "other"]:
        skipped.add(prefix)

    assert skipped(_s3_dataset("bkt/a/t1"))
    assert skipped(_s3_dataset("other"))
    # The table above a skipped `{dept}` folder.
    assert skipped(_s3_dataset("bkt/b/t1"))
    assert not skipped(_s3_dataset("bkt/b/t2"))
    assert not skipped(_s3_dataset("bkt/ab/t1"))


def _container(path: str, instance: Optional[str] = None) -> str:
    keys = ContainerWUCreator("s3", instance, "PROD")
    key = keys.gen_folder_key(path) if "/" in path else keys.gen_bucket_key(path)
    return key.as_urn()


@pytest.mark.parametrize(
    "platform, table_path, dataset_name",
    [
        ("s3", "s3://bkt/a/b/t.csv", "bkt/a/b/t.csv"),
        ("s3", "s3://bkt/t.csv", "bkt/t.csv"),
        ("gcs", "gs://bkt/a/t", "bkt/a/t"),
        (
            "abs",
            "https://acct.blob.core.windows.net/cont/a/b/t.csv",
            "cont/a/b/t.csv",
        ),
    ],
)
def test_container_keys_match_the_containers_emitted_for_a_dataset(
    platform: str, table_path: str, dataset_name: str
) -> None:
    # Stale removal rebuilds a dataset's containers from its name; they must be
    # the ones emitted for it.
    keys = ContainerWUCreator(platform, None, "PROD")
    emitted = {
        wu.get_urn()
        for wu in keys.create_container_hierarchy(table_path, "urn:li:dataset:x")
        if wu.get_urn().startswith("urn:li:container:")
    }
    folder = dataset_name.rsplit("/", 1)[0]

    assert emitted == {key.as_urn() for key in keys.container_keys(folder)}


def test_skipped_paths_keep_only_containers_that_hold_a_kept_dataset() -> None:
    previous = frozenset(
        {
            _s3_dataset("bkt/skipped/sub/t1"),
            _s3_dataset("bkt/gone/t2"),
            _s3_dataset("bkt/sales%28eu%29/t3"),
        }
    )
    skipped = SkippedPaths("s3", None, "PROD", lambda: previous)
    skipped.add("bkt/skipped")
    skipped.add("bkt/sales(eu)")

    # The folders a kept dataset sits in, up to its bucket.
    assert skipped(_container("bkt"))
    assert skipped(_container("bkt/skipped"))
    assert skipped(_container("bkt/skipped/sub"))
    assert skipped(_container("bkt/sales(eu)"))
    # Only datasets that are gone sat here, so stale removal may remove it.
    assert not skipped(_container("bkt/gone"))
    # No dataset of the last run names it, so where it sits is unknown.
    assert skipped("urn:li:container:0123456789abcdef")


def test_skipped_paths_keep_the_bucket_above_a_skipped_folder_without_datasets() -> (
    None
):
    # A folders-only path spec emits containers but no datasets, so nothing kept
    # under the skipped folder names the bucket. A dataset that is gone does, and
    # must not get the bucket removed above the folders kept under it.
    previous = frozenset({_s3_dataset("bkt/tables/t1")})
    skipped = SkippedPaths("s3", None, "PROD", lambda: previous)
    skipped.add("bkt/media")

    assert skipped(_container("bkt"))
    assert skipped(_container("bkt/media"))
    assert not skipped(_container("bkt/tables"))


def test_skipped_paths_place_containers_under_a_platform_instance() -> None:
    previous = frozenset(
        {_s3_dataset("inst.bkt/skipped/t1"), _s3_dataset("inst.bkt/gone/t2")}
    )
    skipped = SkippedPaths("s3", "inst", "PROD", lambda: previous)
    skipped.add("bkt/skipped")

    assert skipped(_container("bkt/skipped", "inst"))
    assert not skipped(_container("bkt/gone", "inst"))


def test_skipped_paths_rebuild_the_containers_when_a_prefix_is_added() -> None:
    previous = frozenset({_s3_dataset("bkt/a/t1"), _s3_dataset("bkt/b/t2")})
    skipped = SkippedPaths("s3", None, "PROD", lambda: previous)
    skipped.add("bkt/a")
    assert not skipped(_container("bkt/b"))

    skipped.add("bkt/b")
    assert skipped(_container("bkt/b"))
