import builtins
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import List, Tuple
from unittest.mock import patch

import pytest
from google.protobuf.descriptor import FieldDescriptor

from datahub.ingestion.extractor import protobuf_util
from datahub.ingestion.extractor.protobuf_util import (
    _DESCRIPTOR_CACHE,
    ProtobufSchema,
    _from_protobuf_schema_to_descriptors,
    _is_repeated_field,
    _resolve_schema_path,
    protobuf_schema_to_mce_fields,
)
from datahub.metadata.schema_classes import ArrayTypeClass, SchemaFieldClass


def test_protobuf_schema_to_mce_fields_with_single_empty_message() -> None:
    schema: str = """
syntax = "proto3";

message Test1 {
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_1.proto", schema)
    )

    assert len(fields) == 0


def test_protobuf_schema_to_mce_fields_with_single_message_single_field_key_schema() -> (
    None
):
    schema: str = """
syntax = "proto3";

message Test2 {
    string field_1 = 1;
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_2.proto", schema), is_key_schema=True
    )
    assert len(fields) == 1
    assert (
        fields[0].fieldPath
        == "[version=2.0].[key=True].[type=Test2].[type=string].field_1"
    )
    assert fields[0].nativeDataType == "string"


def test_protobuf_schema_to_mce_fields_with_two_messages_enum() -> None:
    schema: str = """
syntax = "proto3";

message Test3 {
    string field_1 = 1;

    enum anEnum {
        first = 0;
        second = 1;
    }

    anEnum field_2 = 2;
}

message Test4 {
    int64 anInteger = 1;
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_3.proto", schema)
    )

    assert len(fields) == 5
    assert fields[0].fieldPath == "[version=2.0].[type=Test3].Test3"
    assert fields[1].fieldPath == "[version=2.0].[type=Test3].Test3.[type=enum].field_2"
    assert (
        fields[2].fieldPath == "[version=2.0].[type=Test3].Test3.[type=string].field_1"
    )
    assert fields[3].fieldPath == "[version=2.0].[type=Test4].Test4"
    assert (
        fields[4].fieldPath == "[version=2.0].[type=Test4].Test4.[type=long].anInteger"
    )


def test_protobuf_schema_to_mce_fields_nested():
    schema: str = """
syntax = "proto3";

message Test5 {
    Nested1 f1 = 1;
    message Nested1 {
        Nested2 f2 = 1;
        message Nested2 {
            Nested3 f3 = 1;
            message Nested3 {
                message Nested4 {}
                Nested4 f4 = 1;
            }
        }
    }
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_4.proto", schema)
    )

    assert len(fields) == 4
    assert fields[0].fieldPath == "[version=2.0].[type=Test5].[type=Test5_Nested1].f1"
    assert (
        fields[1].fieldPath
        == "[version=2.0].[type=Test5].[type=Test5_Nested1].f1.[type=Test5_Nested1_Nested2].f2"
    )
    assert (
        fields[2].fieldPath
        == "[version=2.0].[type=Test5].[type=Test5_Nested1].f1.[type=Test5_Nested1_Nested2].f2.[type=Test5_Nested1_Nested2_Nested3].f3"
    )
    assert (
        fields[3].fieldPath
        == "[version=2.0].[type=Test5].[type=Test5_Nested1].f1.[type=Test5_Nested1_Nested2].f2.[type=Test5_Nested1_Nested2_Nested3].f3.[type=Test5_Nested1_Nested2_Nested3_Nested4].f4"
    )
    assert fields[3].nativeDataType == "Test5.Nested1.Nested2.Nested3.Nested4"


def test_protobuf_schema_to_mce_fields_repeated() -> None:
    schema: str = """
syntax = "proto3";

message Test6 {
    repeated int64 aList = 1;
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_5.proto", schema)
    )

    assert len(fields) == 1
    assert (
        fields[0].fieldPath
        == "[version=2.0].[type=Test6].[type=array].[type=long].aList"
    )
    assert fields[0].nativeDataType == "int64"
    assert isinstance(fields[0].type.type, ArrayTypeClass)
    assert fields[0].type.type.nestedType is not None
    assert fields[0].type.type.nestedType[0] == "int64"


def test_is_repeated_field_across_protobuf_versions() -> None:
    # protobuf 6.x / 7.x: is_repeated present (label may be absent, as in 7.x).
    assert _is_repeated_field(SimpleNamespace(is_repeated=True)) is True
    assert _is_repeated_field(SimpleNamespace(is_repeated=False)) is False
    # protobuf 5.29.x: only label is present.
    assert (
        _is_repeated_field(SimpleNamespace(label=FieldDescriptor.LABEL_REPEATED))
        is True
    )
    assert (
        _is_repeated_field(SimpleNamespace(label=FieldDescriptor.LABEL_OPTIONAL))
        is False
    )
    # Non-field descriptors expose neither attribute.
    assert _is_repeated_field(SimpleNamespace()) is False


def test_protobuf_schema_to_mce_fields_nestd_repeated() -> None:
    schema: str = """
syntax = "proto3";

message Test7 {
    repeated Nested aList = 1;

    message Nested {
        string name = 1;
    }
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_6.proto", schema)
    )

    assert len(fields) == 2
    assert (
        fields[0].fieldPath
        == "[version=2.0].[type=Test7].[type=array].[type=Test7_Nested].aList"
    )
    assert (
        fields[1].fieldPath
        == "[version=2.0].[type=Test7].[type=array].[type=Test7_Nested].aList.[type=string].name"
    )
    assert fields[0].nativeDataType == "Test7.Nested"
    assert isinstance(fields[0].type.type, ArrayTypeClass)
    assert fields[0].type.type.nestedType is not None
    assert fields[0].type.type.nestedType[0] == "Test7.Nested"


# This is not how maps should be encoded but we need to find a good way of detecting
# maps in protobuf before we change it back
#
def test_protobuf_schema_to_mce_fields_map() -> None:
    schema: str = """
syntax = "proto3";

message Test8 {
    map<string, int64> map_1 = 1;
    map<string, Nested> map_2 = 2;

    message Nested {
        string aString = 1;
    }
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_7.proto", schema)
    )

    assert len(fields) == 7
    assert (
        fields[0].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map1Entry].map_1"
    )
    assert (
        fields[1].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map1Entry].map_1.[type=long].value"
    )
    assert (
        fields[2].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map1Entry].map_1.[type=string].key"
    )
    assert (
        fields[3].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map2Entry].map_2"
    )
    assert (
        fields[4].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map2Entry].map_2.[type=Test8_Nested].value"
    )
    assert (
        fields[5].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map2Entry].map_2.[type=Test8_Nested].value.[type=string].aString"
    )
    assert (
        fields[6].fieldPath
        == "[version=2.0].[type=Test8].[type=array].[type=Test8_Map2Entry].map_2.[type=string].key"
    )


def test_protobuf_schema_to_mce_fields_with_complex_schema() -> None:
    schema: str = """
syntax = "proto3";

message Test9 {
    string string_field_1  = 1;
    bool   boolean_field_1 = 2;
    int64  int64_field_1   = 3;

    EmptyNested emptyMsg = 4;

    // an empty message
    message EmptyNested {};

    oneof payload {
        string pl_1 = 5;
        int64  pl_2 = 6;
    }

    enum anEnum {
        idle = 0;
        spinning = 1;
    }
}

message Test10 {
    int64 an_int_64_field = 1;
}
"""
    fields: List[SchemaFieldClass] = protobuf_schema_to_mce_fields(
        ProtobufSchema("main_8.proto", schema)
    )

    assert len(fields) == 10
    assert fields[0].fieldPath == "[version=2.0].[type=Test10].Test10"
    assert (
        fields[1].fieldPath
        == "[version=2.0].[type=Test10].Test10.[type=long].an_int_64_field"
    )
    assert fields[2].fieldPath == "[version=2.0].[type=Test9].Test9"
    assert (
        fields[3].fieldPath
        == "[version=2.0].[type=Test9].Test9.[type=Test9_EmptyNested].emptyMsg"
    )
    assert (
        fields[4].fieldPath
        == "[version=2.0].[type=Test9].Test9.[type=bool].boolean_field_1"
    )
    assert (
        fields[5].fieldPath
        == "[version=2.0].[type=Test9].Test9.[type=long].int64_field_1"
    )
    assert (
        fields[6].fieldPath
        == "[version=2.0].[type=Test9].Test9.[type=string].string_field_1"
    )
    assert (
        fields[7].fieldPath == "[version=2.0].[type=Test9].Test9.[type=union].payload"
    )
    assert (
        fields[8].fieldPath
        == "[version=2.0].[type=Test9].Test9.[type=union].payload.[type=long].pl_2"
    )
    assert (
        fields[9].fieldPath
        == "[version=2.0].[type=Test9].Test9.[type=union].payload.[type=string].pl_1"
    )


def test_protobuf_schema_with_recursive_type() -> None:
    schema: str = """
syntax = "proto3";

message Test11 {
    string a_property = 1;
    Test11 recursive = 2;
}
"""
    # Cyclic schemas should return empty fields instead of raising exceptions
    # This follows DataHub's "log and continue" pattern for graceful degradation
    fields = protobuf_schema_to_mce_fields(ProtobufSchema("main_9.proto", schema))
    assert fields == []


def test_descriptor_cache_hit() -> None:
    _DESCRIPTOR_CACHE.clear()

    schema = """
syntax = "proto3";

message CacheTestMessage {
  string id = 1;
  int32 value = 2;
}
"""

    schema1 = ProtobufSchema("cache_test.proto", schema)
    schema2 = ProtobufSchema("cache_test.proto", schema)

    with patch("grpc.protos") as mock_protos:
        mock_descriptor = object()
        mock_protos.return_value.DESCRIPTOR = mock_descriptor

        result1 = _from_protobuf_schema_to_descriptors(schema1)
        assert result1 is mock_descriptor
        assert mock_protos.call_count == 1

        result2 = _from_protobuf_schema_to_descriptors(schema2)
        assert result2 is mock_descriptor
        assert mock_protos.call_count == 1


def test_descriptor_cache_different_schemas() -> None:
    _DESCRIPTOR_CACHE.clear()

    schema1_content = """
syntax = "proto3";

message Message1 {
  string field1 = 1;
}
"""

    schema2_content = """
syntax = "proto3";

message Message2 {
  int32 field2 = 1;
}
"""

    schema1 = ProtobufSchema("schema1.proto", schema1_content)
    schema2 = ProtobufSchema("schema2.proto", schema2_content)

    with patch("grpc.protos") as mock_protos:
        mock_descriptor1 = object()
        mock_descriptor2 = object()
        mock_protos.return_value.DESCRIPTOR = mock_descriptor1

        result1 = _from_protobuf_schema_to_descriptors(schema1)
        assert result1 is mock_descriptor1
        assert mock_protos.call_count == 1

        mock_protos.return_value.DESCRIPTOR = mock_descriptor2

        result2 = _from_protobuf_schema_to_descriptors(schema2)
        assert result2 is mock_descriptor2
        assert mock_protos.call_count == 2


def test_descriptor_cache_failed_compilation() -> None:
    _DESCRIPTOR_CACHE.clear()

    schema = """
syntax = "proto3";

message DuplicateMessage {
  string id = 1;
}
"""

    schema1 = ProtobufSchema("duplicate.proto", schema)
    schema2 = ProtobufSchema("duplicate.proto", schema)

    with patch("grpc.protos") as mock_protos:
        mock_protos.side_effect = Exception(
            "Couldn't build proto file into descriptor pool: duplicate symbol 'DuplicateMessage'"
        )

        result1 = _from_protobuf_schema_to_descriptors(schema1)
        assert result1 is None
        assert mock_protos.call_count == 1

        result2 = _from_protobuf_schema_to_descriptors(schema2)
        assert result2 is None
        assert mock_protos.call_count == 1


def test_descriptor_cache_with_imported_schemas() -> None:
    _DESCRIPTOR_CACHE.clear()

    main_schema_content = """
syntax = "proto3";

import "imported.proto";

message MainMessage {
  ImportedMessage field = 1;
}
"""

    imported_schema1_content = """
syntax = "proto3";

message ImportedMessage {
  string id = 1;
}
"""

    imported_schema2_content = """
syntax = "proto3";

message ImportedMessage {
  int32 id = 1;
}
"""

    main_schema = ProtobufSchema("main.proto", main_schema_content)
    imported1 = ProtobufSchema("imported.proto", imported_schema1_content)
    imported2 = ProtobufSchema("imported.proto", imported_schema2_content)

    with patch("grpc.protos") as mock_protos:
        mock_descriptor1 = object()
        mock_descriptor2 = object()
        mock_protos.return_value.DESCRIPTOR = mock_descriptor1

        result1 = _from_protobuf_schema_to_descriptors(main_schema, [imported1])
        assert result1 is mock_descriptor1
        assert mock_protos.call_count == 1

        mock_protos.return_value.DESCRIPTOR = mock_descriptor2

        result2 = _from_protobuf_schema_to_descriptors(main_schema, [imported2])
        assert result2 is mock_descriptor2
        assert mock_protos.call_count == 2


@pytest.mark.parametrize(
    "name",
    [
        "",
        ".",
        "a/..",
        "../escaped.proto",
        "a/../../escaped.proto",
        "/etc/escaped.proto",
        "C:\\escaped.proto",
        "C:/escaped.proto",
        "\\\\host\\share\\escaped.proto",
        "a\\..\\..\\escaped.proto",
        "bad\x00name.proto",
        "foo_pb2.py",
        "x.py",
        "com/acme/foo_pb2.py",
        "zz.pth",
        "sitecustomize.py",
        "foo.proto/",
        "foo_pb2/a.proto",
        "com/foo_pb2/a.proto",
    ],
)
def test_resolve_schema_path_rejects_unsafe_names(tmp_path: Path, name: str) -> None:
    assert _resolve_schema_path(str(tmp_path), name) is None


@pytest.mark.parametrize(
    "name",
    [
        "foo.proto",
        "com/acme/foo.proto",
        "google/type/date.proto",
        "a/../b.proto",
        "foo_pb2.proto",
        "a/x_pb2/../b.proto",
    ],
)
def test_resolve_schema_path_accepts_names_inside_dir(
    tmp_path: Path, name: str
) -> None:
    resolved = _resolve_schema_path(str(tmp_path), name)
    assert resolved is not None
    assert resolved.is_relative_to(tmp_path.resolve())


def test_resolve_schema_path_rejects_symlink_out_of_dir(tmp_path: Path) -> None:
    base = tmp_path / "base"
    outside = tmp_path / "outside"
    base.mkdir()
    outside.mkdir()
    (base / "link").symlink_to(outside, target_is_directory=True)
    assert _resolve_schema_path(str(base), "link/escaped.proto") is None


_MAIN_SCHEMA_WITH_UNSAFE_REF = """
syntax = "proto3";

message {message_name} {{
  string id = 1;
}}
"""


@pytest.mark.parametrize("use_absolute_name", [False, True])
def test_imported_schema_with_unsafe_name_is_not_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_absolute_name: bool
) -> None:
    _DESCRIPTOR_CACHE.clear()
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    # TemporaryDirectory() creates tmpdir as work_dir/<random>, so "../../x"
    # points to tmp_path/x.
    monkeypatch.setattr(tempfile, "tempdir", str(work_dir))
    target = tmp_path / "escaped.pth"
    ref_name = str(target) if use_absolute_name else "../../escaped.pth"

    suffix = int(use_absolute_name)
    message_name = f"UnsafeRefMessage{suffix}"
    main_schema = ProtobufSchema(
        f"unsafe_ref_main_{suffix}.proto",
        _MAIN_SCHEMA_WITH_UNSAFE_REF.format(message_name=message_name),
    )
    ref_schema = ProtobufSchema(ref_name, "import os\n")

    descriptor = _from_protobuf_schema_to_descriptors(main_schema, [ref_schema])

    assert not target.exists()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["work"]
    assert descriptor is not None
    assert list(descriptor.message_types_by_name) == [message_name]


@pytest.mark.parametrize(
    "ref_name", ["../../escaped.proto", "../../../escaped.proto", "ABSOLUTE"]
)
def test_annotations_do_not_write_an_imported_schema_with_an_unsafe_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ref_name: str
) -> None:
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    # TemporaryDirectory() creates tmpdir as work_dir/<random>, so an escape lands
    # in work_dir or tmp_path; both must stay as they were.
    monkeypatch.setattr(tempfile, "tempdir", str(work_dir))
    if ref_name == "ABSOLUTE":
        ref_name = str(tmp_path / "escaped.proto")
    message_name = f"UnsafeAnnotationRef{ref_name.count('/')}"
    main_schema = ProtobufSchema(
        f"{message_name}.proto",
        _MAIN_SCHEMA_WITH_UNSAFE_REF.format(message_name=message_name),
    )

    annotations = protobuf_util.get_protobuf_annotations(
        main_schema, [ProtobufSchema(ref_name, 'syntax = "proto3";\n')]
    )

    assert sorted(p.name for p in tmp_path.iterdir()) == ["work"]
    assert list(work_dir.iterdir()) == []
    assert annotations.main_message == message_name


def test_imported_schema_with_nested_name_compiles() -> None:
    _DESCRIPTOR_CACHE.clear()
    main_schema = ProtobufSchema(
        "nested_import_main.proto",
        """
syntax = "proto3";

import "com/acme/nested_import_dep.proto";

message NestedImportMain {
  com.acme.NestedImportDep dep = 1;
}
""",
    )
    dep_schema = ProtobufSchema(
        "com/acme/nested_import_dep.proto",
        """
syntax = "proto3";

package com.acme;

message NestedImportDep {
  string id = 1;
}
""",
    )

    fields = protobuf_schema_to_mce_fields(main_schema, [dep_schema])

    assert [f.fieldPath for f in fields] == [
        "[version=2.0].[type=NestedImportMain].[type=com_acme_NestedImportDep].dep",
        "[version=2.0].[type=NestedImportMain].[type=com_acme_NestedImportDep].dep.[type=string].id",
    ]


def _hyphen_schemas(
    dep_dir: str, main_name: str
) -> Tuple[ProtobufSchema, ProtobufSchema]:
    main_schema = ProtobufSchema(
        f"{main_name}.proto",
        f"""
syntax = "proto2";

import "{dep_dir}/dep.proto";

message {main_name} {{
  optional common.Dep dep = 1;
  optional Inner inner = 2;

  message Inner {{
    optional int32 count = 1;
  }}
}}
""",
    )
    dep_schema = ProtobufSchema(
        f"{dep_dir}/dep.proto",
        """
syntax = "proto2";

package common;

message Dep {
  optional string id = 1;
}
""",
    )
    return main_schema, dep_schema


def _hyphen_field_paths(main_name: str) -> List[str]:
    return sorted(
        [
            f"[version=2.0].[type={main_name}].[type=common_Dep].dep",
            f"[version=2.0].[type={main_name}].[type=common_Dep].dep.[type=string].id",
            f"[version=2.0].[type={main_name}].[type={main_name}_Inner].inner",
            f"[version=2.0].[type={main_name}].[type={main_name}_Inner].inner.[type=int].count",
        ]
    )


def test_imported_schema_with_hyphenated_path_compiles() -> None:
    # protoc names generated modules after the path with "-" turned into "_", so the
    # generated-module compile can't import a hyphenated reference.
    _DESCRIPTOR_CACHE.clear()
    main_schema, dep_schema = _hyphen_schemas("shared-protos/common", "HyphenMain")

    fields = protobuf_schema_to_mce_fields(main_schema, [dep_schema])

    assert sorted(f.fieldPath for f in fields) == _hyphen_field_paths("HyphenMain")


def test_topics_sharing_a_hyphenated_import_all_get_fields() -> None:
    _DESCRIPTOR_CACHE.clear()
    for main_name in ("SharedHyphenFirst", "SharedHyphenSecond"):
        main_schema, dep_schema = _hyphen_schemas("team-protos/shared", main_name)

        fields = protobuf_schema_to_mce_fields(main_schema, [dep_schema])

        assert sorted(f.fieldPath for f in fields) == _hyphen_field_paths(main_name)


def test_hyphenated_import_returns_no_fields_when_the_fallback_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    _DESCRIPTOR_CACHE.clear()
    main_schema, dep_schema = _hyphen_schemas("failing-protos/common", "FailingMain")

    with patch.object(
        protobuf_util,
        "_compile_with_source_info",
        side_effect=ValueError("protoc exited with 1"),
    ):
        fields = protobuf_schema_to_mce_fields(main_schema, [dep_schema])

    assert fields == []
    assert "after the generated-module import failed" in caplog.text


def test_imported_schema_with_non_proto_name_is_not_written() -> None:
    _DESCRIPTOR_CACHE.clear()
    marker = "_protobuf_util_pb2_shadow_marker"
    main_schema = ProtobufSchema(
        "pb2_shadow_main.proto",
        """
syntax = "proto3";

message Pb2ShadowMain {
  string id = 1;
}
""",
    )
    shadow_schema = ProtobufSchema(
        "pb2_shadow_main_pb2.py",
        f"import builtins\nbuiltins.{marker} = True\nDESCRIPTOR = None\n",
    )
    try:
        descriptor = _from_protobuf_schema_to_descriptors(main_schema, [shadow_schema])
        assert not getattr(builtins, marker, False)
        assert descriptor is not None
        assert list(descriptor.message_types_by_name) == ["Pb2ShadowMain"]
    finally:
        if hasattr(builtins, marker):
            delattr(builtins, marker)
        sys.modules.pop("pb2_shadow_main_pb2", None)


def test_invalid_main_schema_name_returns_none() -> None:
    _DESCRIPTOR_CACHE.clear()
    main_schema = ProtobufSchema(
        "../invalid_main.proto",
        'syntax = "proto3";\n\nmessage InvalidMain {\n  string id = 1;\n}\n',
    )
    with patch("datahub.ingestion.extractor.protobuf_util.grpc.protos") as mock_protos:
        assert _from_protobuf_schema_to_descriptors(main_schema, []) is None
        mock_protos.assert_not_called()


_SAME_NAME_MAIN = """
syntax = "proto3";

message {message_name} {{
  string id = 1;
}}
"""


@pytest.mark.parametrize("variant", ["same_name", "pb2_dir", "case"])
def test_reference_cannot_replace_or_shadow_main_schema(variant: str) -> None:
    _DESCRIPTOR_CACHE.clear()
    main_name = f"guard_main_{variant}.proto"
    message_name = f"GuardMain{variant.title().replace('_', '')}"
    main_schema = ProtobufSchema(
        main_name, _SAME_NAME_MAIN.format(message_name=message_name)
    )
    ref_name = {
        "same_name": main_name,
        "pb2_dir": f"guard_main_{variant}_pb2/a.proto",
        "case": f"GUARD_MAIN_{variant.upper()}.proto",
    }[variant]
    ref_schema = ProtobufSchema(
        ref_name, _SAME_NAME_MAIN.format(message_name=f"{message_name}Other")
    )
    try:
        descriptor = _from_protobuf_schema_to_descriptors(main_schema, [ref_schema])
        assert descriptor is not None
        assert list(descriptor.message_types_by_name) == [message_name]
    finally:
        sys.modules.pop(f"guard_main_{variant}_pb2", None)


def test_protobuf_annotations_compile_a_shared_schema_once() -> None:
    protobuf_util._compile_descriptor_set_bytes.cache_clear()
    content = 'syntax = "proto3";\npackage cached;\nmessage Event { string id = 1; }\n'
    with patch.object(
        protobuf_util.subprocess, "run", wraps=protobuf_util.subprocess.run
    ) as run:
        # The caller names the main file after the topic.
        first = protobuf_util.get_protobuf_annotations(
            ProtobufSchema("orders_v1-value.proto", content), []
        )
        second = protobuf_util.get_protobuf_annotations(
            ProtobufSchema("orders_v2-value.proto", content), []
        )

    assert run.call_count == 1
    assert first.main_message == second.main_message == "cached.Event"
