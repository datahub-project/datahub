"""Term transformers with sources that emit glossaryTerms as a PATCH.

A source that patches its own terms must not have them replaced by a transformer's
full glossaryTerms aspect at the end of the run.
"""

import json
from typing import Any, Dict, Iterable, List, Optional
from unittest import mock

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import EndOfStream, PipelineContext, RecordEnvelope
from datahub.ingestion.api.transform import Transformer
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.transformer.add_dataset_terms import SimpleAddDatasetTerms
from datahub.ingestion.transformer.tags_to_terms import TagsToTermMapper
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    DatasetPropertiesClass,
    GlobalTagsClass,
    GlossaryTermsClass,
    MetadataChangeProposalClass,
    TagAssociationClass,
)
from datahub.specific.aspect_helpers.terms import make_source_scoped_terms_patch

DATASET = "urn:li:dataset:(urn:li:dataPlatform:dremio,space.tbl,PROD)"
OTHER_DATASET = "urn:li:dataset:(urn:li:dataPlatform:dremio,space.other,PROD)"
DREMIO = "urn:li:dataPlatform:dremio"
TERM_SOURCE = "urn:li:glossaryTerm:finance"
TERM_ADDED = "urn:li:glossaryTerm:added"


def _run(transformer: Transformer, records: List[Any]) -> List[Any]:
    envelopes: Iterable[RecordEnvelope] = [
        RecordEnvelope(record, metadata={}) for record in [*records, EndOfStream()]
    ]
    return [
        envelope.record
        for envelope in transformer.transform(envelopes)
        if not isinstance(envelope.record, EndOfStream)
    ]


def _properties(urn: str = DATASET) -> MetadataChangeProposalWrapper:
    return MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=DatasetPropertiesClass(name="tbl")
    )


def _source_patch() -> MetadataChangeProposalClass:
    return make_source_scoped_terms_patch(DATASET, [TERM_SOURCE], DREMIO)


def _terms_writes(records: List[Any], urn: str = DATASET) -> List[Any]:
    return [
        r
        for r in records
        if r.entityUrn == urn and getattr(r, "aspectName", None) == "glossaryTerms"
    ]


def _patch_ops(mcp: MetadataChangeProposalClass) -> List[Dict[str, Any]]:
    assert mcp.aspect is not None
    return json.loads(mcp.aspect.value)["patch"]


def _simple_add(
    semantics: str = "OVERWRITE", graph: Optional[DataHubGraph] = None
) -> Transformer:
    ctx = PipelineContext(run_id="test", graph=graph)
    return SimpleAddDatasetTerms.create(
        {"term_urns": [TERM_ADDED], "semantics": semantics}, ctx
    )


def test_add_terms_adds_by_patch_when_source_patched_terms() -> None:
    source_patch = _source_patch()

    writes = _terms_writes(_run(_simple_add(), [_properties(), source_patch]))

    # The source's patch is passed on unchanged, and the transformer adds its own
    # term by patch instead of writing a full aspect that would replace it.
    assert writes[0] is source_patch
    assert len(writes) == 2
    added = writes[1]
    assert isinstance(added, MetadataChangeProposalClass)
    assert added.changeType == ChangeTypeClass.PATCH
    assert [(op["op"], op["path"]) for op in _patch_ops(added)] == [
        ("add", f"/terms/{TERM_ADDED}/")
    ]


def test_add_terms_still_writes_full_aspect_without_a_source_patch() -> None:
    writes = _terms_writes(_run(_simple_add(), [_properties()]))

    assert len(writes) == 1
    assert isinstance(writes[0], MetadataChangeProposalWrapper)
    assert isinstance(writes[0].aspect, GlossaryTermsClass)
    assert [t.urn for t in writes[0].aspect.terms] == [TERM_ADDED]


def test_patch_input_only_changes_the_patched_entity() -> None:
    records = _run(
        _simple_add(), [_properties(), _source_patch(), _properties(OTHER_DATASET)]
    )

    assert isinstance(
        _terms_writes(records, OTHER_DATASET)[0], MetadataChangeProposalWrapper
    )


def test_add_terms_patch_semantics_does_not_read_server_terms() -> None:
    graph = mock.MagicMock(spec=DataHubGraph)

    writes = _terms_writes(
        _run(_simple_add("PATCH", graph), [_properties(), _source_patch()])
    )

    # Re-adding terms read from the server could bring back a term the source
    # removed in this same run, if the read happens before the source's patch lands.
    graph.get_glossary_terms.assert_not_called()
    assert [op["path"] for op in _patch_ops(writes[1])] == [f"/terms/{TERM_ADDED}/"]


def test_tags_to_term_adds_by_patch_when_source_patched_terms() -> None:
    graph = mock.MagicMock(spec=DataHubGraph)
    graph.get_tags.return_value = GlobalTagsClass(
        tags=[TagAssociationClass(tag="urn:li:tag:pii")]
    )
    transformer = TagsToTermMapper.create(
        {"tags": ["pii"]}, PipelineContext(run_id="test", graph=graph)
    )

    writes = _terms_writes(_run(transformer, [_properties(), _source_patch()]))

    assert len(writes) == 2
    assert [op["path"] for op in _patch_ops(writes[1])] == [
        "/terms/urn:li:glossaryTerm:pii/"
    ]
    graph.remove_tag.assert_called_once_with(
        tag_urn="urn:li:tag:pii", resource_urn=DATASET
    )
