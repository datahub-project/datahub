from typing import no_type_check
from unittest.mock import MagicMock

import pytest
from sqlalchemy import types
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy_bigquery import STRUCT

from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    MapTypeClass,
    NullTypeClass,
    NumberTypeClass,
    RecordTypeClass,
)
from datahub.utilities.sqlalchemy_type_converter import (
    MapType,
    get_schema_fields_for_sqlalchemy_column,
)


def test_get_avro_schema_for_sqlalchemy_column():
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test", column_type=types.INTEGER(), inspector=inspector_magic_mock
    )
    assert len(schema_fields) == 1
    assert schema_fields[0].fieldPath == "[version=2.0].[type=int].test"
    assert schema_fields[0].type.type == NumberTypeClass()
    assert schema_fields[0].nativeDataType == "INTEGER"
    assert schema_fields[0].nullable is True

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test",
        column_type=types.String(),
        nullable=False,
        inspector=inspector_magic_mock,
    )
    assert len(schema_fields) == 1
    assert schema_fields[0].fieldPath == "[version=2.0].[type=string].test"
    assert schema_fields[0].type.type == NumberTypeClass()
    assert schema_fields[0].nativeDataType == "VARCHAR"
    assert schema_fields[0].nullable is False


def test_get_avro_schema_for_sqlalchemy_array_column():
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test",
        column_type=types.ARRAY(types.FLOAT()),
        inspector=inspector_magic_mock,
    )
    assert len(schema_fields) == 1
    assert (
        schema_fields[0].fieldPath
        == "[version=2.0].[type=struct].[type=array].[type=float].test"
    )
    assert schema_fields[0].type.type == ArrayTypeClass(nestedType=["float"])
    assert schema_fields[0].nativeDataType == "array<FLOAT>"


def test_get_avro_schema_for_sqlalchemy_map_column():
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test",
        column_type=MapType(types.String(), types.BOOLEAN()),
        inspector=inspector_magic_mock,
    )
    assert len(schema_fields) == 1
    assert (
        schema_fields[0].fieldPath
        == "[version=2.0].[type=struct].[type=map].[type=boolean].test"
    )
    assert schema_fields[0].type.type == MapTypeClass(
        keyType="string", valueType="boolean"
    )
    assert schema_fields[0].nativeDataType == "MapType(String(), BOOLEAN())"
    assert schema_fields[0].jsonProps is None


def test_get_avro_schema_for_sqlalchemy_map_column_with_int_key():
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test",
        column_type=MapType(types.Integer(), types.String()),
        inspector=inspector_magic_mock,
    )
    assert len(schema_fields) == 1
    assert schema_fields[0].type.type == MapTypeClass(keyType="int", valueType="string")
    assert schema_fields[0].jsonProps is None


def test_get_avro_schema_for_sqlalchemy_struct_column() -> None:
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test",
        column_type=STRUCT(("test", types.INTEGER())),
        inspector=inspector_magic_mock,
    )
    assert len(schema_fields) == 2
    assert (
        schema_fields[0].fieldPath == "[version=2.0].[type=struct].[type=struct].test"
    )
    assert schema_fields[0].type.type == RecordTypeClass()
    assert schema_fields[0].nativeDataType == "STRUCT<test INT64>"

    assert (
        schema_fields[1].fieldPath
        == "[version=2.0].[type=struct].[type=struct].test.[type=int].test"
    )
    assert schema_fields[1].type.type == NumberTypeClass()
    assert schema_fields[1].nativeDataType == "INTEGER"


@no_type_check
def test_get_avro_schema_for_sqlalchemy_unknown_column():
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    schema_fields = get_schema_fields_for_sqlalchemy_column(
        "invalid", "test", inspector=inspector_magic_mock
    )
    assert len(schema_fields) == 1
    assert schema_fields[0].type.type == NullTypeClass()
    assert schema_fields[0].fieldPath == "[version=2.0].[type=null]"
    assert schema_fields[0].nativeDataType == "test"


def test_null_type_columns_get_unique_field_paths():
    # Regression: NullType must be in the fieldPath-suffixing list, otherwise
    # multiple unrecognised columns collapse to the same "[version=2.0].[type=null]"
    # path and DataHub merges them into one schema field.
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    fields_a = get_schema_fields_for_sqlalchemy_column(
        column_name="col_a",
        column_type=types.NullType(),
        inspector=inspector_magic_mock,
    )
    fields_b = get_schema_fields_for_sqlalchemy_column(
        column_name="col_b",
        column_type=types.NullType(),
        inspector=inspector_magic_mock,
    )

    assert fields_a[0].fieldPath == "[version=2.0].[type=null].col_a"
    assert fields_b[0].fieldPath == "[version=2.0].[type=null].col_b"
    assert fields_a[0].type.type == NullTypeClass()
    assert fields_b[0].type.type == NullTypeClass()


def test_primitive_lookup_prefers_most_specific_registered_type() -> None:
    inspector_magic_mock = MagicMock()
    inspector_magic_mock.dialect = DefaultDialect()

    def field_path(column_type: types.TypeEngine) -> str:
        return get_schema_fields_for_sqlalchemy_column(
            column_name="c", column_type=column_type, inspector=inspector_magic_mock
        )[0].fieldPath

    # BIGINT is also an Integer subclass; its own entry must win over Integer's.
    assert field_path(types.BIGINT()) == "[version=2.0].[type=long].c"
    assert field_path(types.SMALLINT()) == "[version=2.0].[type=int].c"
    # Subclasses of registered types resolve through their parent.
    assert field_path(types.DOUBLE()) == "[version=2.0].[type=float].c"
    assert field_path(types.Text()) == "[version=2.0].[type=string].c"


@pytest.mark.parametrize(
    "dimensions, expected_path, expected_native",
    [
        (
            2,
            "[version=2.0].[type=struct].[type=array].[type=array].[type=int].test",
            "array<array<INTEGER>>",
        ),
        (
            3,
            "[version=2.0].[type=struct].[type=array].[type=array].[type=array]"
            ".[type=int].test",
            "array<array<array<INTEGER>>>",
        ),
    ],
)
def test_multidimensional_array_emits_one_array_level_per_dimension(
    dimensions: int, expected_path: str, expected_native: str
) -> None:
    inspector = MagicMock()
    inspector.dialect = DefaultDialect()
    fields = get_schema_fields_for_sqlalchemy_column(
        column_name="test",
        column_type=types.ARRAY(types.INTEGER(), dimensions=dimensions),
        inspector=inspector,
    )
    assert [f.fieldPath for f in fields] == [expected_path]
    assert fields[0].nativeDataType == expected_native
    assert fields[0].type.type == ArrayTypeClass(nestedType=["array"])
