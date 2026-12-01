import json
from typing import Any, Dict, List

import pytest

from datahub.emitter.mcp_patch_builder import UNIT_SEPARATOR
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    MetadataChangeProposalClass,
)
from datahub.metadata.urns import ContainerUrn, DataPlatformUrn, GlossaryTermUrn
from datahub.specific.aspect_helpers.terms import make_source_scoped_terms_patch

DATASET = "urn:li:dataset:(urn:li:dataPlatform:dremio,space.tbl,PROD)"
SOURCE = "urn:li:dataPlatform:dremio"
TERM_A = "urn:li:glossaryTerm:a"
TERM_B = "urn:li:glossaryTerm:b"


def _payload(mcp: MetadataChangeProposalClass) -> Dict[str, Any]:
    assert mcp.aspect is not None
    return json.loads(mcp.aspect.value)


def test_replaces_the_whole_group_for_the_source() -> None:
    mcp = make_source_scoped_terms_patch(DATASET, [TERM_A, TERM_B], SOURCE)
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
        make_source_scoped_terms_patch(
            DATASET, [TERM_A, TERM_B], SOURCE, remove_unattributed=True
        )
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
    payload = _payload(make_source_scoped_terms_patch(DATASET, [TERM_A], SOURCE))

    assert [op["op"] for op in payload["patch"]] == ["add"]


def test_output_is_stable_across_runs() -> None:
    # A wall-clock attribution time would change the aspect on every run and
    # write a new version even when the terms did not change.
    first = make_source_scoped_terms_patch(DATASET, [TERM_A], SOURCE)
    second = make_source_scoped_terms_patch(DATASET, [TERM_A], SOURCE)

    assert first.aspect is not None and second.aspect is not None
    assert first.aspect.value == second.aspect.value


def test_custom_attribution_fields() -> None:
    payload = _payload(
        make_source_scoped_terms_patch(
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
    payload = _payload(make_source_scoped_terms_patch(DATASET, [], SOURCE))

    assert payload["patch"] == [{"op": "add", "path": f"/terms/{SOURCE}", "value": {}}]


def test_deduplicates_terms_keeping_first_seen_order() -> None:
    payload = _payload(
        make_source_scoped_terms_patch(
            DATASET, [TERM_B, TERM_A, TERM_B], SOURCE, remove_unattributed=True
        )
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
        make_source_scoped_terms_patch(DATASET, terms, source)


def test_accepts_urn_objects() -> None:
    mcp = make_source_scoped_terms_patch(
        ContainerUrn("0123456789abcdef"),
        [GlossaryTermUrn("a")],
        DataPlatformUrn("dremio"),
    )

    assert mcp.entityType == "container"
    assert _payload(mcp)["patch"][-1]["path"] == f"/terms/{SOURCE}"
