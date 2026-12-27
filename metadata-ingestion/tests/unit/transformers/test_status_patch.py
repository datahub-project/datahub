"""Transformers must treat AutoStatusAspectProcessor's /removed patch like the plain
status aspect it stands for."""

import json
from typing import Iterable, List, Optional, Union
from unittest import mock

import pytest

import datahub.emitter.mce_builder as builder
import datahub.metadata.schema_classes as models
from datahub.emitter.mcp import (
    MetadataChangeProposalWrapper,
    validate_emitted_mcp,
)
from datahub.ingestion.api.common import EndOfStream, PipelineContext, RecordEnvelope
from datahub.ingestion.transformer.add_dataset_ownership import (
    SimpleAddDatasetOwnership,
)
from datahub.ingestion.transformer.base_transformer import BaseTransformer
from datahub.ingestion.transformer.dataset_transformer import DatasetStatusTransformer
from datahub.ingestion.transformer.mark_dataset_status import MarkDatasetStatus
from datahub.ingestion.workunit_processors.auto_status_aspect import (
    AutoStatusAspectProcessor,
)
from datahub.specific.status import StatusPatchBuilder
from datahub.utilities.urns.error import InvalidUrnError

_URN = builder.make_dataset_urn("hive", "db.t")
_STAGE = "urn:li:lifecycleStageType:CUSTOM"
_CTX = PipelineContext(run_id="run-1")

_Mcp = Union[MetadataChangeProposalWrapper, models.MetadataChangeProposalClass]


def _status() -> MetadataChangeProposalWrapper:
    return MetadataChangeProposalWrapper(
        entityUrn=_URN,
        aspect=models.StatusClass(removed=False),
        systemMetadata=models.SystemMetadataClass(runId="run-1"),
    )


def _properties() -> MetadataChangeProposalWrapper:
    return MetadataChangeProposalWrapper(
        entityUrn=_URN, aspect=models.DatasetPropertiesClass(name="t")
    )


def _ingest(
    source_mcps: Iterable[MetadataChangeProposalWrapper],
    transformers: List[BaseTransformer],
) -> List[_Mcp]:
    """What reaches the sink of a server that supports status patches."""
    with mock.patch(
        "datahub.ingestion.workunit_processors.auto_status_aspect._gms_supports_status_patch",
        return_value=True,
    ):
        workunits = list(
            AutoStatusAspectProcessor.create(mock.MagicMock()).process(
                mcp.as_workunit() for mcp in source_mcps
            )
        )
    envelopes: Iterable[RecordEnvelope] = [
        *(RecordEnvelope(wu.metadata, {"workunit_id": wu.id}) for wu in workunits),
        RecordEnvelope(EndOfStream(), {"workunit_id": "end-of-stream"}),
    ]
    for transformer in transformers:
        envelopes = transformer.transform(envelopes)
    return [e.record for e in envelopes if not isinstance(e.record, EndOfStream)]


def _of_aspect(mcps: List[_Mcp], aspect_name: str) -> List[_Mcp]:
    return [mcp for mcp in mcps if mcp.aspectName == aspect_name]


def _removed_by_patch(mcp: _Mcp) -> bool:
    assert isinstance(mcp, models.MetadataChangeProposalClass)
    assert mcp.changeType == models.ChangeTypeClass.PATCH and mcp.aspect
    [operation] = json.loads(mcp.aspect.value)
    assert operation["path"] == "/removed"
    return operation["value"]


@pytest.mark.parametrize("removed", [True, False])
@pytest.mark.parametrize(
    "source_mcps",
    [
        pytest.param([_status()], id="status_only"),
        pytest.param([_status(), _properties()], id="status_first"),
        pytest.param([_properties(), _status()], id="status_last"),
        pytest.param([_properties()], id="no_source_status"),
    ],
)
def test_mark_dataset_status_writes_its_value_once_as_a_patch(
    source_mcps: List[MetadataChangeProposalWrapper], removed: bool
) -> None:
    """A second write could reach the server out of order or replace the stage."""
    transformer = MarkDatasetStatus.create({"removed": removed}, _CTX)

    [status] = _of_aspect(_ingest(source_mcps, [transformer]), "status")

    assert _removed_by_patch(status) is removed


def test_status_patch_counts_as_seeing_the_dataset() -> None:
    owner = "urn:li:corpuser:jdoe"
    transformers: List[BaseTransformer] = [
        SimpleAddDatasetOwnership.create({"owner_urns": [owner]}, _CTX),
        MarkDatasetStatus.create({"removed": True}, _CTX),
    ]

    mcps = _ingest([_status()], transformers)

    [ownership] = _of_aspect(mcps, "ownership")
    assert isinstance(ownership.aspect, models.OwnershipClass)
    assert [o.owner for o in ownership.aspect.owners] == [owner]
    [status] = _of_aspect(mcps, "status")
    assert _removed_by_patch(status) is True
    assert status.systemMetadata and status.systemMetadata.runId == "run-1"


class _SetStage(DatasetStatusTransformer):
    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "_SetStage":
        return cls()

    def transform_aspect(
        self, entity_urn: str, aspect_name: str, aspect: Optional[builder.Aspect]
    ) -> Optional[builder.Aspect]:
        assert isinstance(aspect, models.StatusClass)
        aspect.lifecycleStage = _STAGE
        return aspect  # type: ignore[return-value]


def test_custom_transformer_can_set_a_stage() -> None:
    [status] = _of_aspect(_ingest([_status()], [_SetStage()]), "status")

    assert status.aspect == models.StatusClass(removed=False, lifecycleStage=_STAGE)


@pytest.mark.parametrize(
    "urn, payload",
    [
        pytest.param(
            _URN,
            json.dumps(
                [{"op": "add", "path": "/lifecycleStage", "value": _STAGE}]
            ).encode(),
            id="sets_another_field",
        ),
        pytest.param(_URN, b"not json", id="malformed_payload"),
        pytest.param(_URN, b"\xff", id="not_utf8"),
        pytest.param(
            "not-a-urn",
            b'[{"op": "add", "path": "/removed", "value": false}]',
            id="malformed_urn",
        ),
    ],
)
def test_other_status_patches_are_left_for_the_sink(urn: str, payload: bytes) -> None:
    patch = models.MetadataChangeProposalClass(
        entityType="dataset",
        entityUrn=urn,
        changeType=models.ChangeTypeClass.PATCH,
        aspectName="status",
        aspect=models.GenericAspectClass(
            value=payload, contentType="application/json-patch+json"
        ),
    )
    transformer = MarkDatasetStatus.create({"removed": True}, _CTX)

    [envelope] = transformer.transform([RecordEnvelope(patch, {})])

    assert envelope.record is patch


def test_soft_delete_patch_is_exempt_from_urn_validation() -> None:
    """Like the whole aspect, so an unreadable urn can still be soft-deleted."""
    unreadable_urn = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t)"
    [patch] = StatusPatchBuilder(unreadable_urn).set_removed(True).build()
    validate_emitted_mcp(patch)

    [restore] = StatusPatchBuilder(unreadable_urn).set_removed(False).build()
    with pytest.raises(InvalidUrnError):
        validate_emitted_mcp(restore)
