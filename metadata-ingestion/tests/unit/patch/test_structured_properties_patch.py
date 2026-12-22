import json
from typing import Any, Callable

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
from datahub.utilities import server_config_util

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
        lambda b: b.set_structured_property(
            str(PROP_A), "x", attribution_source=SOURCE
        ),
        lambda b: b.set_structured_property_manual(_assignment(str(PROP_A), ["x"])),
        lambda b: b.set_structured_property_manual(
            _assignment(str(PROP_A), ["x"], SOURCE)
        ),
    ],
    ids=[
        "set",
        "set-attributed",
        "set-manual",
        "set-manual-attributed",
    ],
)
def test_sets_replace_the_entry_whoever_wrote_it(write: Any) -> None:
    """A server without per-source values allows one entry per property, so every set is keyed
    on the property urn alone: there it replaces the existing entry instead of appending a
    second one, which would be rejected together with the rest of the patch."""
    (payload,) = _payloads(write(DatasetPatchBuilder(ENTITY_URN)))
    # Without keys, servers apply the aspect's template, which keys on the property urn.
    assert payload["arrayPrimaryKeys"] in ({"properties": ["propertyUrn"]}, {})
    (op,) = payload["patch"]
    assert op["op"] == "add"
    assert op["path"] == f"/properties/{PROP_A}"
    assert op["value"]["values"] == [{"string": "x"}]


def test_manual_write_keeps_the_attribution_it_is_given() -> None:
    (payload,) = _payloads(
        DatasetPatchBuilder(ENTITY_URN).set_structured_property_manual(
            _assignment(str(PROP_A), ["x"], SOURCE)
        )
    )
    assert payload["patch"][0]["value"]["attribution"]["source"] == SOURCE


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


def test_interleaved_source_scoped_remove_keeps_call_order() -> None:
    """A set of a property after its source-scoped remove must be applied after it, or the
    remove would delete the value just written."""
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property(str(PROP_B), "30d")
        .remove_structured_property(str(PROP_A), attribution_source=SOURCE)
        .set_structured_property_manual(_assignment(str(PROP_A), ["x"], SOURCE))
    )
    assert [
        [(op["op"], op["path"]) for op in payload["patch"]]
        for payload in _payloads(builder)
    ] == [
        [("add", f"/properties/{PROP_B}")],
        [("remove", f"/properties/{PROP_A}/{SOURCE}")],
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


@pytest.mark.parametrize(
    "method", ["set_structured_property", "add_structured_property"]
)
def test_attribution_source_on_a_write_goes_in_the_value(method: str) -> None:
    builder = DatasetPatchBuilder(ENTITY_URN)
    getattr(builder, method)(str(PROP_A), "x", attribution_source=SOURCE)
    (payload,) = _payloads(builder)
    attribution = payload["patch"][0]["value"]["attribution"]
    assert attribution["source"] == SOURCE
    assert attribution["actor"] == "urn:li:corpuser:__datahub_system"


def test_writes_with_and_without_a_source_go_out_separately_in_call_order() -> None:
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .remove_structured_property(str(PROP_A))
        .set_structured_property(str(PROP_A), "x", attribution_source=SOURCE)
        .set_structured_property(str(PROP_A), "y")
    )
    assert [
        [(op["op"], "attribution" in op["value"]) for op in payload["patch"]]
        for payload in _payloads(builder)
    ] == [[("remove", False)], [("add", True)], [("add", False)]]


def test_adding_and_removing_one_value_of_a_source_go_out_together() -> None:
    (payload,) = _payloads(
        DatasetPatchBuilder(ENTITY_URN)
        .remove_structured_property_values(str(PROP_A), source=SOURCE, value="30/days")
        .add_structured_property(str(PROP_A), [31, 2.50], attribution_source=SOURCE)
    )
    assert payload["arrayPrimaryKeys"] == {}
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
        == f"{base}/{SOURCE}"
    )
    assert (
        path(lambda b: b.remove_structured_property_values(prop))
        == f"{base}/allAttributedValues/"
    )
    assert (
        path(lambda b: b.remove_structured_property_values(prop, value="x"))
        == f"{base}/allAttributedValues//x"
    )


@pytest.mark.parametrize(
    "config, set_path, remove_path",
    [
        pytest.param(
            {"structuredPropertyPerValueAttributionCapable": True},
            f"/properties/{PROP_A}/allAttributedValues/{SOURCE}",
            f"/properties/{PROP_A}/allAttributedValues/{SOURCE}",
            id="stores-sources",
        ),
        pytest.param(
            {"patchCapable": True},
            f"/properties/{PROP_A}",
            f"/properties/{PROP_A}/{SOURCE}",
            id="older-server",
        ),
        pytest.param(
            {},
            f"/properties/{PROP_A}",
            f"/properties/{PROP_A}/{SOURCE}",
            id="unknown-server",
        ),
    ],
)
def test_writes_of_a_source_address_its_values_when_the_server_stores_them(
    monkeypatch: pytest.MonkeyPatch, config: dict, set_path: str, remove_path: str
) -> None:
    monkeypatch.setitem(server_config_util.global_debug, "gms_config", config)
    prop = str(PROP_A)

    [[set_op]] = [
        p["patch"] if isinstance(p, dict) else p
        for p in _payloads(
            DatasetPatchBuilder(ENTITY_URN).set_structured_property(
                prop, ["x", 90], attribution_source=SOURCE
            )
        )
    ]
    [[remove_op]] = [
        p["patch"] if isinstance(p, dict) else p
        for p in _payloads(
            DatasetPatchBuilder(ENTITY_URN).remove_structured_property(
                prop, attribution_source=SOURCE
            )
        )
    ]

    assert (set_op["op"], set_op["path"]) == ("add", set_path)
    assert (remove_op["op"], remove_op["path"]) == ("remove", remove_path)
    if "allAttributedValues" in set_path:
        assert list(set_op["value"]) == ["x", "90"]
        assert set_op["value"]["90"]["value"] == {"double": 90}
        assert set_op["value"]["90"]["attribution"]["source"] == str(SOURCE)
    else:
        assert set_op["value"]["values"] == [{"string": "x"}, {"double": 90}]
