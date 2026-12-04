import json
from typing import Any, Dict, Iterable, List, Union

import pytest

from datahub.emitter.mcp_patch_builder import UNIT_SEPARATOR
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    MetadataChangeProposalClass,
)
from datahub.metadata.urns import ContainerUrn, DataPlatformUrn, GlossaryTermUrn, Urn
from datahub.specific.aspect_helpers.terms import HasTermsPatch

DATASET = "urn:li:dataset:(urn:li:dataPlatform:dremio,space.tbl,PROD)"
SOURCE = "urn:li:dataPlatform:dremio"
TERM_A = "urn:li:glossaryTerm:a"
TERM_B = "urn:li:glossaryTerm:b"


def _build(
    entity_urn: Union[str, Urn],
    term_urns: Iterable[Union[str, GlossaryTermUrn]],
    source: Union[str, Urn],
    **kwargs: Any,
) -> MetadataChangeProposalClass:
    (mcp,) = (
        HasTermsPatch(str(entity_urn))
        .set_terms_for_source(term_urns, source, **kwargs)
        .build()
    )
    return mcp


def _payload(mcp: MetadataChangeProposalClass) -> Dict[str, Any]:
    assert mcp.aspect is not None
    return json.loads(mcp.aspect.value)


def test_replaces_the_whole_group_for_the_source() -> None:
    mcp = _build(DATASET, [TERM_A, TERM_B], SOURCE)
    payload = _payload(mcp)

    assert mcp.changeType == ChangeTypeClass.PATCH
    assert mcp.aspectName == "glossaryTerms"
    assert payload["arrayPrimaryKeys"] == {
        "terms": [f"attribution{UNIT_SEPARATOR}source", "urn"]
    }
    add_ops = [op for op in payload["patch"] if op["op"] == "add"]
    assert add_ops == [
        {
            "op": "add",
            "path": f"/terms/{SOURCE}",
            "value": {
                term: {
                    "urn": term,
                    "attribution": {
                        "time": 0,
                        "actor": "urn:li:corpuser:datahub",
                        "source": SOURCE,
                        "sourceDetail": {},
                    },
                }
                for term in (TERM_A, TERM_B)
            },
        }
    ]


def test_removes_unattributed_copies_of_emitted_terms_first() -> None:
    payload = _payload(
        _build(DATASET, [TERM_A, TERM_B], SOURCE, remove_unattributed=True)
    )

    # Terms written by an earlier full-aspect UPSERT carry no attribution, so the
    # server keys them under an empty source. Removing them stops the same term
    # from showing twice once the source starts patching.
    assert [op["op"] for op in payload["patch"]] == ["remove", "remove", "add"]
    assert [op["path"] for op in payload["patch"][:2]] == [
        f"/terms//{TERM_A}",
        f"/terms//{TERM_B}",
    ]


def test_does_not_remove_unattributed_terms_by_default() -> None:
    payload = _payload(_build(DATASET, [TERM_A], SOURCE))

    assert [op["op"] for op in payload["patch"]] == ["add"]


def test_custom_attribution_fields() -> None:
    payload = _payload(
        _build(
            DATASET,
            [TERM_A],
            SOURCE,
            actor="urn:li:corpuser:ingestion",
            attribution_time=1700000000000,
            source_detail={"platform_instance": "prod"},
        )
    )

    attribution = payload["patch"][-1]["value"][TERM_A]["attribution"]
    assert attribution == {
        "time": 1700000000000,
        "actor": "urn:li:corpuser:ingestion",
        "source": SOURCE,
        "sourceDetail": {"platform_instance": "prod"},
    }


def test_empty_term_list_clears_the_source_group() -> None:
    payload = _payload(_build(DATASET, [], SOURCE))

    assert payload["patch"] == [{"op": "add", "path": f"/terms/{SOURCE}", "value": {}}]


def test_deduplicates_terms_keeping_first_seen_order() -> None:
    payload = _payload(
        _build(DATASET, [TERM_B, TERM_A, TERM_B], SOURCE, remove_unattributed=True)
    )

    assert list(payload["patch"][-1]["value"]) == [TERM_B, TERM_A]
    assert [op["path"] for op in payload["patch"] if op["op"] == "remove"] == [
        f"/terms//{TERM_B}",
        f"/terms//{TERM_A}",
    ]


@pytest.mark.parametrize(
    "terms, source",
    [
        (["urn:li:tag:a"], SOURCE),
        (["urn:li:glossaryTerm:"], SOURCE),
        ([TERM_A], "dremio"),
        ([TERM_A], "urn:li:foo"),
    ],
)
def test_rejects_invalid_urns(terms: List[str], source: str) -> None:
    with pytest.raises(ValueError):
        _build(DATASET, terms, source)


def test_rejects_an_actor_that_is_not_a_urn() -> None:
    with pytest.raises(ValueError):
        _build(DATASET, [TERM_A], SOURCE, actor="datahub")


def test_accepts_urn_objects() -> None:
    mcp = _build(
        ContainerUrn("0123456789abcdef"),
        [GlossaryTermUrn("a")],
        DataPlatformUrn("dremio"),
    )

    assert mcp.entityType == "container"
    assert _payload(mcp)["patch"][-1]["path"] == f"/terms/{SOURCE}"


def test_payload_matches_the_server_side_test_fixture() -> None:
    # GenericPatchTemplateTest.SOURCE_SCOPED_TERMS_PATCH applies this payload on
    # the server. Keep the two in sync.
    payload = _payload(
        _build(DATASET, [TERM_A, TERM_B], SOURCE, remove_unattributed=True)
    )

    def item(term: str) -> Dict[str, Any]:
        return {
            "urn": term,
            "attribution": {
                "time": 0,
                "actor": "urn:li:corpuser:datahub",
                "source": SOURCE,
                "sourceDetail": {},
            },
        }

    assert payload == {
        "arrayPrimaryKeys": {"terms": [f"attribution{UNIT_SEPARATOR}source", "urn"]},
        "patch": [
            {"op": "remove", "path": f"/terms//{TERM_A}", "value": {}},
            {"op": "remove", "path": f"/terms//{TERM_B}", "value": {}},
            {
                "op": "add",
                "path": f"/terms/{SOURCE}",
                "value": {TERM_A: item(TERM_A), TERM_B: item(TERM_B)},
            },
        ],
    }
