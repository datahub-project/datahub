"""Term transformers with sources that emit glossaryTerms as a PATCH.

A source that patches its own terms must not have them replaced by a transformer's
full glossaryTerms aspect at the end of the run.
"""

import json
import logging
from typing import Any, Dict, Iterable, List, Optional, Sequence, cast
from unittest import mock

import pytest

from datahub.emitter.mce_builder import Aspect
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import EndOfStream, PipelineContext, RecordEnvelope
from datahub.ingestion.api.transform import Transformer
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.transformer.add_dataset_terms import SimpleAddDatasetTerms
from datahub.ingestion.transformer.dataset_transformer import DatasetTermsTransformer
from datahub.ingestion.transformer.tags_to_terms import TagsToTermMapper
from datahub.metadata.schema_classes import (
    AuditStampClass,
    ChangeTypeClass,
    DatasetPropertiesClass,
    GenericAspectClass,
    GlobalTagsClass,
    GlossaryTermAssociationClass,
    GlossaryTermsClass,
    MetadataChangeProposalClass,
    SystemMetadataClass,
    TagAssociationClass,
)
from datahub.specific.aspect_helpers.terms import HasTermsPatch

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


def _source_patch(
    system_metadata: Optional[SystemMetadataClass] = None,
    urn: str = DATASET,
) -> MetadataChangeProposalClass:
    (mcp,) = (
        HasTermsPatch(urn)
        .set_terms_for_source([TERM_SOURCE], DREMIO, remove_unattributed=True)
        .build()
    )
    mcp.systemMetadata = system_metadata
    return mcp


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
    semantics: str = "OVERWRITE",
    graph: Optional[DataHubGraph] = None,
    term_urns: Sequence[str] = (TERM_ADDED,),
) -> Transformer:
    ctx = PipelineContext(run_id="test", graph=graph)
    return SimpleAddDatasetTerms.create(
        {"term_urns": list(term_urns), "semantics": semantics}, ctx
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

    (other_write,) = _terms_writes(records, OTHER_DATASET)
    assert isinstance(other_write, MetadataChangeProposalWrapper)


def test_add_terms_patch_semantics_does_not_read_server_terms() -> None:
    graph = mock.MagicMock(spec=DataHubGraph)

    writes = _terms_writes(
        _run(_simple_add("PATCH", graph), [_properties(), _source_patch()])
    )

    # Re-adding terms read from the server could bring back a term the source
    # removed in this same run, if the read happens before the source's patch lands.
    graph.get_glossary_terms.assert_not_called()
    assert len(writes) == 2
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


def test_patch_only_entity_gets_terms_by_patch() -> None:
    # A source may send nothing for an entity but its terms PATCH.
    writes = _terms_writes(_run(_simple_add(), [_source_patch()]))

    assert len(writes) == 2
    assert [op["path"] for op in _patch_ops(writes[1])] == [f"/terms/{TERM_ADDED}/"]


def test_keeps_the_runs_system_metadata() -> None:
    # Without it, `datahub ingest rollback` would not remove the added terms.
    run = SystemMetadataClass(runId="run-1", lastObserved=1)

    writes = _terms_writes(_run(_simple_add(), [_source_patch(run)]))

    assert writes[1].systemMetadata == run


def test_skips_terms_the_source_already_sets() -> None:
    writes = _terms_writes(
        _run(
            _simple_add(term_urns=[TERM_SOURCE, TERM_ADDED]),
            [_properties(), _source_patch()],
        )
    )

    # TERM_SOURCE is already set under the source's attribution; adding it
    # unattributed too would show it twice.
    assert [op["path"] for op in _patch_ops(writes[1])] == [f"/terms/{TERM_ADDED}/"]


def test_nothing_to_add_emits_only_the_source_patch() -> None:
    graph = mock.MagicMock(spec=DataHubGraph)
    graph.get_tags.return_value = GlobalTagsClass(
        tags=[TagAssociationClass(tag="urn:li:tag:other")]
    )
    transformer = TagsToTermMapper.create(
        {"tags": ["pii"]}, PipelineContext(run_id="test", graph=graph)
    )
    source_patch = _source_patch()

    writes = _terms_writes(_run(transformer, [_properties(), source_patch]))

    # No full aspect falls through either: it would replace the source's terms.
    assert writes == [source_patch]
    graph.remove_tag.assert_not_called()


def test_custom_subclass_of_the_base_keeps_working() -> None:
    class CustomTerms(DatasetTermsTransformer):
        @classmethod
        def create(cls, config_dict: dict, ctx: PipelineContext) -> "CustomTerms":
            return cls()

        def transform_aspect(
            self, entity_urn: str, aspect_name: str, aspect: Optional[Aspect]
        ) -> Optional[Aspect]:
            return cast(
                Aspect,
                GlossaryTermsClass(
                    terms=[GlossaryTermAssociationClass(urn=TERM_ADDED)],
                    auditStamp=AuditStampClass(time=0, actor="urn:li:corpuser:x"),
                ),
            )

    writes = _terms_writes(_run(CustomTerms(), [_properties(), _source_patch()]))

    # Unchanged behaviour: the source patch passes through, and the full aspect
    # is written at the end of the run.
    assert len(writes) == 2
    full = writes[1]
    assert isinstance(full, MetadataChangeProposalWrapper)
    assert isinstance(full.aspect, GlossaryTermsClass)
    assert [term.urn for term in full.aspect.terms] == [TERM_ADDED]


@pytest.mark.parametrize(
    "config, ignored",
    [
        ({"replace_existing": True}, "replace_existing"),
        ({"semantics": "OVERWRITE"}, "semantics: OVERWRITE"),
    ],
)
def test_warns_once_when_explicit_settings_are_ignored(
    config: Dict[str, Any], ignored: str, caplog: pytest.LogCaptureFixture
) -> None:
    transformer = SimpleAddDatasetTerms.create(
        {"term_urns": [TERM_ADDED], **config}, PipelineContext(run_id="test")
    )

    with caplog.at_level(logging.WARNING):
        _run(transformer, [_source_patch(), _source_patch(urn=OTHER_DATASET)])

    warnings = [r.getMessage() for r in caplog.records if ignored in r.getMessage()]
    assert len(warnings) == 1


def test_does_not_warn_with_default_settings(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING):
        _run(_simple_add(semantics="PATCH"), [_source_patch()])
        _run(
            SimpleAddDatasetTerms.create(
                {"term_urns": [TERM_ADDED]}, PipelineContext(run_id="test")
            ),
            [_source_patch()],
        )

    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_malformed_source_patch_does_not_fail_the_run() -> None:
    malformed = MetadataChangeProposalClass(
        entityType="dataset",
        entityUrn=DATASET,
        changeType=ChangeTypeClass.PATCH,
        aspectName="glossaryTerms",
        aspect=GenericAspectClass(
            value=json.dumps(["not-an-op"]).encode(),
            contentType="application/json-patch+json",
        ),
    )

    writes = _terms_writes(_run(_simple_add(), [malformed]))

    # The malformed patch is passed on for the sink to reject, and the
    # transformer still adds its own terms.
    assert writes[0] is malformed
    assert [op["path"] for op in _patch_ops(writes[1])] == [f"/terms/{TERM_ADDED}/"]


def test_tags_to_term_does_not_warn_about_replace_existing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    graph = mock.MagicMock(spec=DataHubGraph)
    graph.get_tags.return_value = GlobalTagsClass(tags=[])
    transformer = TagsToTermMapper.create(
        {"tags": ["pii"], "replace_existing": True},
        PipelineContext(run_id="test", graph=graph),
    )

    with caplog.at_level(logging.WARNING):
        _run(transformer, [_source_patch()])

    # tags_to_term never reads replace_existing, so it is not "skipped" here.
    assert not [r for r in caplog.records if "replace_existing" in r.getMessage()]
