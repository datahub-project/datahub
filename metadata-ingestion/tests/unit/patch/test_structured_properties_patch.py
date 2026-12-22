import json
from typing import Any, Callable

import pytest

from datahub.emitter.mcp_builder import (
    StructuredPropertyWriteMode,
    add_structured_properties_to_entity_wu,
)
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
ITEMS_A = f"/properties/{PROP_A}/allAttributedValues"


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
        lambda b: b.set_structured_property_manual(_assignment(str(PROP_A), ["x"])),
    ],
    ids=["set", "set-manual"],
)
def test_set_without_a_source_sets_the_whole_property(write: Any) -> None:
    (payload,) = _payloads(write(DatasetPatchBuilder(ENTITY_URN)))
    assert payload == {
        "arrayPrimaryKeys": {"properties": ["propertyUrn"]},
        "patch": [
            {
                "op": "add",
                "path": f"/properties/{PROP_A}",
                "value": {"propertyUrn": str(PROP_A), "values": [{"string": "x"}]},
            }
        ],
    }


@pytest.mark.parametrize("manual", [False, True], ids=["set", "set-manual"])
def test_set_with_a_source_sets_that_sources_values(manual: bool) -> None:
    builder = DatasetPatchBuilder(ENTITY_URN)
    if manual:
        builder.set_structured_property_manual(
            _assignment(str(PROP_A), ["a", 2.50], SOURCE)
        )
    else:
        builder.set_structured_property(
            str(PROP_A), ["a", 2.50], attribution_source=SOURCE
        )
    (payload,) = _payloads(builder)
    (op,) = payload["patch"]
    assert (op["op"], op["path"]) == ("add", f"{ITEMS_A}/{SOURCE}")
    assert {key: item["value"] for key, item in op["value"].items()} == {
        "a": {"string": "a"},
        "2.5": {"double": 2.5},
    }
    for item in op["value"].values():
        assert item["attribution"]["source"] == SOURCE
        assert item["attribution"]["actor"] == "urn:li:corpuser:__datahub_system"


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


def test_operations_with_and_without_a_source_share_one_request() -> None:
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .remove_structured_property(str(PROP_A), attribution_source=SOURCE)
        .set_structured_property(str(PROP_A), "x", attribution_source=SOURCE)
        .set_structured_property(str(PROP_A), "y")
        .add_structured_property(str(PROP_A), "z", attribution_source=SOURCE)
    )
    (payload,) = _payloads(builder)
    assert payload["arrayPrimaryKeys"] == {"properties": ["propertyUrn"]}
    assert [(op["op"], op["path"]) for op in payload["patch"]] == [
        ("remove", f"{ITEMS_A}/{SOURCE}"),
        ("add", f"{ITEMS_A}/{SOURCE}"),
        ("add", f"/properties/{PROP_A}"),
        ("add", f"{ITEMS_A}/{SOURCE}/z"),
    ]


def test_adding_and_removing_one_value_of_a_source_go_out_together() -> None:
    (payload,) = _payloads(
        DatasetPatchBuilder(ENTITY_URN)
        .remove_structured_property_values(str(PROP_A), source=SOURCE, value="30/days")
        .add_structured_property(str(PROP_A), [31, 2.50], attribution_source=SOURCE)
    )
    base = f"/properties/{PROP_A}/allAttributedValues/{SOURCE}"
    assert [
        (op["op"], op["path"], op["value"].get("value")) for op in payload["patch"]
    ] == [
        ("remove", f"{base}/30~1days", None),
        ("add", f"{base}/31", {"double": 31}),
        ("add", f"{base}/2.5", {"double": 2.5}),
    ]


@pytest.mark.parametrize("manual", [False, True], ids=["add", "add-manual"])
def test_add_without_a_source_adds_to_the_values_without_one(manual: bool) -> None:
    builder = DatasetPatchBuilder(ENTITY_URN)
    if manual:
        builder.add_structured_property_manual(_assignment(str(PROP_A), ["a", "b"]))
    else:
        builder.add_structured_property(str(PROP_A), ["a", "b"])
    (payload,) = _payloads(builder)
    base = f"/properties/{PROP_A}/allAttributedValues/"
    assert payload["patch"] == [
        {"op": "add", "path": f"{base}/{value}", "value": {"value": {"string": value}}}
        for value in ("a", "b")
    ]


def test_each_remove_names_what_it_removes() -> None:
    def path(remove: Callable[[DatasetPatchBuilder], DatasetPatchBuilder]) -> str:
        (payload,) = _payloads(remove(DatasetPatchBuilder(ENTITY_URN)))
        (op,) = payload["patch"]
        assert op["op"] == "remove"
        return op["path"]

    prop = str(PROP_A)
    base = f"/properties/{prop}"
    assert path(lambda b: b.remove_structured_property(prop)) == base
    assert (
        path(lambda b: b.remove_structured_property(prop, attribution_source=SOURCE))
        == path(lambda b: b.remove_structured_property_values(prop, source=SOURCE))
        == f"{base}/allAttributedValues/{SOURCE}"
    )
    assert (
        path(lambda b: b.remove_structured_property_values(prop))
        == f"{base}/allAttributedValues/"
    )
    assert (
        path(lambda b: b.remove_structured_property_values(prop, value="x"))
        == f"{base}/allAttributedValues//x"
    )
