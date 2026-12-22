import json
from typing import Any, Dict, List
from unittest.mock import MagicMock, patch

import pytest

from datahub.emitter.rest_emitter import DataHubRestEmitter, ProposalOutcome
from datahub.metadata.schema_classes import MetadataChangeProposalClass
from datahub.specific.dataset import DatasetPatchBuilder
from datahub.utilities.server_config_util import RestServiceConfig

ENTITY_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events,PROD)"
PROP = "urn:li:structuredProperty:io.acryl.test"
SOURCE = "urn:li:dataHubAction:test"
PROPERTY_KEYS = {"properties": ["propertyUrn"]}
SOURCE_KEYS = {"properties": ["propertyUrn", "attribution\u241fsource"]}


def _emitter(supports_sources: bool) -> DataHubRestEmitter:
    emitter = DataHubRestEmitter("http://localhost:8080", openapi_ingestion=False)
    emitter._server_config = RestServiceConfig(
        raw_config={
            "noCode": "true",
            "versions": {"acryldata/datahub": {"version": "v1.10.0"}},
            **({"structuredPropertySourcesCapable": True} if supports_sources else {}),
        }
    )
    return emitter


def _sent(
    builder: DatasetPatchBuilder, supports_sources: bool = False, batch: bool = False
) -> List[Dict[str, Any]]:
    """The patches the server receives, in order, without the attributions' details."""
    emitter = _emitter(supports_sources)
    response = MagicMock(status_code=200, headers={})
    response.json.return_value = {"value": "success"}
    with patch.object(emitter, "_emit_generic", return_value=response) as send:
        if batch:
            emitter.emit_mcps(builder.build())
        else:
            for mcp in builder.build():
                emitter.emit_mcp(mcp)
    proposals: List[Dict[str, Any]] = []
    for call in send.call_args_list:
        body = json.loads(call.args[1])
        proposals += body["proposals"] if batch else [body["proposal"]]
    return [json.loads(p["aspect"]["value"]) for p in proposals]


def _set_op(*values: str, source: str = "") -> Dict[str, Any]:
    return {
        "path": f"/properties/{PROP}",
        "values": [{"string": v} for v in values],
        "source": source,
    }


def _written(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    assert payload["arrayPrimaryKeys"] == PROPERTY_KEYS
    assert all(op["op"] == "add" for op in payload["patch"])
    return [
        {
            "path": op["path"],
            "values": op["value"]["values"],
            "source": op["value"].get("attribution", {}).get("source", ""),
        }
        for op in payload["patch"]
    ]


@pytest.mark.parametrize("batch", [False, True], ids=["emit_mcp", "emit_mcps"])
def test_newer_server_gets_the_patch_as_built(batch: bool) -> None:
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property(PROP, ["a", "b"], attribution_source=SOURCE)
        .remove_structured_property_values(PROP, value="c")
    )
    (built,) = builder.build()
    assert built.aspect is not None
    assert _sent(builder, supports_sources=True, batch=batch) == [
        json.loads(built.aspect.value)
    ]


def test_older_server_gets_sets_and_adds_that_replace_the_property() -> None:
    def written(builder: DatasetPatchBuilder) -> List[Dict[str, Any]]:
        (payload,) = _sent(builder)
        return _written(payload)

    b = DatasetPatchBuilder
    assert written(
        b(ENTITY_URN).set_structured_property(
            PROP, ["a", "b"], attribution_source=SOURCE
        )
    ) == [_set_op("a", "b", source=SOURCE)]
    assert written(b(ENTITY_URN).add_structured_property(PROP, ["a", "b"])) == [
        _set_op("a", "b")
    ]
    assert written(
        b(ENTITY_URN)
        .set_structured_property(PROP, "a")
        .add_structured_property(PROP, ["a", "b"], attribution_source=SOURCE)
    ) == [_set_op("a", "b", source=SOURCE)]


@pytest.mark.parametrize("batch", [False, True], ids=["emit_mcp", "emit_mcps"])
def test_older_server_gets_a_source_remove_as_its_own_request_in_order(
    batch: bool,
) -> None:
    builder = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property(PROP, "a")
        .remove_structured_property(PROP, attribution_source=SOURCE)
        .remove_structured_property_values(PROP)
        .add_structured_property(PROP, "b")
    )
    first, removes, last = _sent(builder, batch=batch)
    assert _written(first) == [_set_op("a")]
    assert removes == {
        "arrayPrimaryKeys": SOURCE_KEYS,
        "patch": [
            {"op": "remove", "path": f"/properties/{PROP}/{SOURCE}", "value": {}},
            {"op": "remove", "path": f"/properties/{PROP}/", "value": {}},
        ],
    }
    assert _written(last) == [_set_op("b")]


def test_removing_one_value_fails_on_an_older_server() -> None:
    builder = DatasetPatchBuilder(ENTITY_URN).remove_structured_property_values(
        PROP, value="a"
    )
    with pytest.raises(ValueError, match="newer DataHub server"):
        _sent(builder)


def test_outcomes_line_up_with_the_proposals_given() -> None:
    """The sink matches outcomes to its records by position, however many were sent."""
    split = (
        DatasetPatchBuilder(ENTITY_URN)
        .set_structured_property(PROP, "a")
        .remove_structured_property(PROP, attribution_source=SOURCE)
        .build()
    )
    plain = DatasetPatchBuilder(ENTITY_URN).set_display_name("events").build()
    mcps: List[MetadataChangeProposalClass] = [*split, *plain]
    emitter = _emitter(supports_sources=False)
    response = MagicMock(status_code=200, headers={})
    response.json.return_value = {"value": "success"}
    with patch.object(emitter, "_emit_generic", return_value=response):
        result = emitter._emit_mcps_with_rejections(mcps)
    assert len(mcps) == 2
    assert result.outcomes == [ProposalOutcome.WRITTEN] * 2
