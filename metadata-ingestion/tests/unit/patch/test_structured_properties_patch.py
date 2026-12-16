import json
from typing import Any

import pytest

from datahub.emitter.mcp_builder import (
    StructuredPropertyWriteMode,
    add_structured_properties_to_entity_wu,
)
from datahub.emitter.mcp_patch_builder import UNIT_SEPARATOR
from datahub.metadata.schema_classes import (
    MetadataAttributionClass,
    StructuredPropertyValueAssignmentClass,
)
from datahub.metadata.urns import StructuredPropertyUrn
from datahub.specific.dataset import DatasetPatchBuilder

ENTITY_URN = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.table,PROD)"
PROP_A = StructuredPropertyUrn.from_string(
    "urn:li:structuredProperty:io.acryl.classification"
)
PROP_B = StructuredPropertyUrn.from_string(
    "urn:li:structuredProperty:io.acryl.retention"
)


def _parse_mcp_aspect(mcp_raw: Any) -> dict:  # type: ignore[return]
    return json.loads(mcp_raw.aspect.value)


def test_default_emits_upsert() -> None:
    """No write_mode → backward-compatible UPSERT (full-aspect replace)."""
    wus = list(
        add_structured_properties_to_entity_wu(ENTITY_URN, {PROP_A: "sensitive"})
    )
    assert wus
    for wu in wus:
        mcp = wu.get_metadata()["metadata"]
        assert mcp.changeType == "UPSERT"


def test_patch_mode_emits_patch() -> None:
    """Explicit PATCH opt-in must use changeType PATCH, never UPSERT."""
    wus = list(
        add_structured_properties_to_entity_wu(
            ENTITY_URN,
            {PROP_A: "sensitive"},
            write_mode=StructuredPropertyWriteMode.PATCH,
        )
    )
    assert wus
    for wu in wus:
        mcp = wu.get_metadata()["metadata"]
        assert mcp.changeType == "PATCH"


def test_patch_targets_only_specified_property() -> None:
    """The patch envelope must contain an op for the requested property only.

    Verifying this at the JSON Patch level proves cross-source persistence: if the
    backend receives a patch that only mentions PROP_A, a concurrently-stored PROP_B
    (set via UI or another pipeline) is untouched.
    """
    wus = list(
        add_structured_properties_to_entity_wu(
            ENTITY_URN,
            {PROP_A: "sensitive"},
            write_mode=StructuredPropertyWriteMode.PATCH,
        )
    )
    assert wus

    aspect_json = _parse_mcp_aspect(wus[0].get_metadata()["metadata"])
    patch_ops = aspect_json.get("patch", aspect_json)
    if isinstance(patch_ops, dict):
        patch_ops = patch_ops.get("patch", [])

    assert len(patch_ops) == 1, f"Expected exactly one patch op, got {len(patch_ops)}"

    path = patch_ops[0]["path"]
    assert PROP_A.urn() in path
    assert PROP_B.urn() not in path


def test_multiple_properties_emit_separate_ops() -> None:
    """Each property in the dict gets its own patch op (or workunit) — not a full replace."""
    wus = list(
        add_structured_properties_to_entity_wu(
            ENTITY_URN,
            {PROP_A: "sensitive", PROP_B: "7 years"},
            write_mode=StructuredPropertyWriteMode.PATCH,
        )
    )
    assert wus

    all_patch_ops = []
    for wu in wus:
        aspect_json = _parse_mcp_aspect(wu.get_metadata()["metadata"])
        ops = aspect_json.get("patch", aspect_json)
        if isinstance(ops, dict):
            ops = ops.get("patch", [])
        all_patch_ops.extend(ops)

    paths = [op["path"] for op in all_patch_ops]
    assert any(PROP_A.urn() in p for p in paths)
    assert any(PROP_B.urn() in p for p in paths)


@pytest.mark.parametrize(
    "value",
    ["string-value", "42", ""],
    ids=["string", "numeric-string", "empty"],
)
def test_patch_value_is_set(value: str) -> None:
    """The patch op for add must carry the supplied value."""
    wus = list(
        add_structured_properties_to_entity_wu(
            ENTITY_URN,
            {PROP_A: value},
            write_mode=StructuredPropertyWriteMode.PATCH,
        )
    )
    assert wus

    aspect_json = _parse_mcp_aspect(wus[0].get_metadata()["metadata"])
    ops = aspect_json.get("patch", aspect_json)
    if isinstance(ops, dict):
        ops = ops.get("patch", [])

    add_ops = [op for op in ops if op.get("op") == "add"]
    assert add_ops
    op_value = add_ops[0]["value"]
    assert op_value is not None


SOURCE = "urn:li:dataHubAction:test"


def _assignment(
    property_urn: str, values: list, source: str = ""
) -> StructuredPropertyValueAssignmentClass:
    return StructuredPropertyValueAssignmentClass(
        propertyUrn=property_urn,
        values=values,
        attribution=(
            MetadataAttributionClass(
                source=source, time=0, actor="urn:li:corpuser:__datahub_system"
            )
            if source
            else None
        ),
    )


def _payloads(builder: DatasetPatchBuilder) -> list:
    return [_parse_mcp_aspect(mcp) for mcp in builder.build()]


@pytest.mark.parametrize(
    "write",
    [
        lambda b: b.set_structured_property(str(PROP_A), "x"),
        lambda b: b.add_structured_property(str(PROP_A), "x"),
        lambda b: b.set_structured_property_manual(_assignment(str(PROP_A), ["x"])),
    ],
    ids=["set", "add", "set-manual"],
)
def test_writes_without_a_source_set_the_applied_values(write: Any) -> None:
    (payload,) = _payloads(write(DatasetPatchBuilder(ENTITY_URN)))
    assert payload["arrayPrimaryKeys"] == {"properties": ["propertyUrn"]}
    (op,) = payload["patch"]
    assert op["op"] == "add"
    assert op["path"] == f"/properties/{PROP_A}"
    assert op["value"]["values"] == [{"string": "x"}]


@pytest.mark.parametrize(
    "write",
    [
        lambda b: b.set_structured_property(
            str(PROP_A), "x", attribution_source=SOURCE
        ),
        lambda b: b.add_structured_property(
            str(PROP_A), "x", attribution_source=SOURCE
        ),
        lambda b: b.set_structured_property_manual(
            _assignment(str(PROP_A), ["x"], SOURCE)
        ),
        lambda b: b.add_structured_property_manual(
            _assignment(str(PROP_A), ["x"], SOURCE)
        ),
    ],
    ids=["set", "add", "set-manual", "add-manual"],
)
def test_writes_with_a_source_set_that_sources_values(write: Any) -> None:
    (payload,) = _payloads(write(DatasetPatchBuilder(ENTITY_URN)))
    assert payload["arrayPrimaryKeys"] == {
        "properties": ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]
    }
    (op,) = payload["patch"]
    assert op["op"] == "add"
    assert op["path"] == f"/properties/{PROP_A}/{SOURCE}"
    assert op["value"]["values"] == [{"string": "x"}]
    assert op["value"]["attribution"]["source"] == SOURCE
    assert op["value"]["attribution"]["actor"] == "urn:li:corpuser:__datahub_system"


def test_mixed_writes_and_removes_go_out_as_one_request_in_call_order() -> None:
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property_manual(_assignment(str(PROP_B), ["30d"]))
        .set_structured_property(str(PROP_A), "x")
        .remove_structured_property(str(PROP_A))
    )
    (payload,) = _payloads(builder)
    assert [(op["op"], op["path"]) for op in payload["patch"]] == [
        ("add", f"/properties/{PROP_B}"),
        ("add", f"/properties/{PROP_A}"),
        ("remove", f"/properties/{PROP_A}"),
    ]


def test_source_scoped_remove_is_keyed_on_the_source_and_sent_on_its_own() -> None:
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property(str(PROP_B), "30d")
        .remove_structured_property(str(PROP_A), attribution_source=SOURCE)
    )
    writes, source_remove = _payloads(builder)
    assert writes["arrayPrimaryKeys"] == {"properties": ["propertyUrn"]}
    assert [op["path"] for op in writes["patch"]] == [f"/properties/{PROP_B}"]
    assert source_remove == {
        "arrayPrimaryKeys": {
            "properties": ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]
        },
        "patch": [
            {"op": "remove", "path": f"/properties/{PROP_A}/{SOURCE}", "value": {}}
        ],
    }


def test_interleaved_source_scoped_operations_keep_call_order() -> None:
    """A plain set of a property after a source-scoped remove of it must be applied after
    the remove, so it goes in a later request."""
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property(str(PROP_B), "30d")
        .remove_structured_property(str(PROP_A), attribution_source=SOURCE)
        .set_structured_property_manual(_assignment(str(PROP_A), ["y"], SOURCE))
        .set_structured_property(str(PROP_A), "x")
    )
    assert [
        [(op["op"], op["path"]) for op in payload["patch"]]
        for payload in _payloads(builder)
    ] == [
        [("add", f"/properties/{PROP_B}")],
        [
            ("remove", f"/properties/{PROP_A}/{SOURCE}"),
            ("add", f"/properties/{PROP_A}/{SOURCE}"),
        ],
        [("add", f"/properties/{PROP_A}")],
    ]


def test_source_scoped_removes_among_writes_to_other_properties_stay_two_requests() -> (
    None
):
    """Patches on different properties commute, so however the calls alternate, the writes
    share one request and the source-scoped removes share another."""
    builder = DatasetPatchBuilder(ENTITY_URN)
    for i in range(10):
        builder.set_structured_property(f"urn:li:structuredProperty:written{i}", "x")
        builder.remove_structured_property(
            f"urn:li:structuredProperty:removed{i}", attribution_source=SOURCE
        )
    writes, removes = _payloads(builder)
    assert writes["arrayPrimaryKeys"] == {"properties": ["propertyUrn"]}
    assert [(op["op"], op["path"]) for op in writes["patch"]] == [
        ("add", f"/properties/urn:li:structuredProperty:written{i}") for i in range(10)
    ]
    assert removes["arrayPrimaryKeys"] == {
        "properties": ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]
    }
    assert [(op["op"], op["path"]) for op in removes["patch"]] == [
        ("remove", f"/properties/urn:li:structuredProperty:removed{i}/{SOURCE}")
        for i in range(10)
    ]
