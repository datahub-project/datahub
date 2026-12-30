"""A plain removed=False must not clear a lifecycle stage that a user set in DataHub."""

import json
from typing import Any, Dict, Iterable, List, Optional
from unittest import mock

import pytest
from typing_extensions import Self

from datahub.configuration.common import ConfigModel
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext, RecordEnvelope
from datahub.ingestion.api.decorators import platform_name
from datahub.ingestion.api.sink import Sink, SinkReport, WriteCallback
from datahub.ingestion.api.source import Source, SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.workunit_processors.auto_status_aspect import (
    AutoStatusAspectProcessor,
    patch_plain_status,
)
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    DataContractPropertiesClass,
    DatasetPropertiesClass,
    MetadataChangeProposalClass,
    StatusClass,
    SystemMetadataClass,
    _Aspect,
)

_DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)"
_CONTRACT = "urn:li:dataContract:contract1"
_NOT_REMOVED_PATCH = [{"op": "add", "path": "/removed", "value": False}]


@platform_name("fake")
class _Source(Source):
    aspects: Dict[str, List[_Aspect]] = {}

    def __init__(self, ctx: PipelineContext) -> None:
        super().__init__(ctx)
        self.report = SourceReport()

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> Self:
        return cls(ctx)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        for urn, aspects in self.aspects.items():
            for mcp in MetadataChangeProposalWrapper.construct_many(urn, aspects):
                yield mcp.as_workunit()

    def get_report(self) -> SourceReport:
        return self.report


class _ReplicatingSource(_Source):
    def get_excluded_workunit_processors(self) -> list:
        return [AutoStatusAspectProcessor]


class _Sink(Sink[ConfigModel, SinkReport]):
    records: List[Any] = []

    def write_record_async(
        self, record_envelope: RecordEnvelope, write_callback: WriteCallback
    ) -> None:
        self.records.append(record_envelope.record)
        write_callback.on_success(record_envelope, {})

    def get_report(self) -> SinkReport:
        return self.report

    def close(self) -> None:
        pass


def _written_statuses(
    aspects: Dict[str, List[_Aspect]],
    source: type = _Source,
    transformers: Optional[List[dict]] = None,
    server_can_patch: bool = True,
) -> List[Any]:
    """The statuses that reach the sink: a patch's operations, or the whole aspect."""
    records: List[Any] = []
    with (
        mock.patch.object(_Source, "aspects", aspects),
        mock.patch.object(_Sink, "records", records),
        mock.patch(
            "datahub.ingestion.workunit_processors.auto_status_aspect._gms_supports_status_patch",
            return_value=server_can_patch,
        ),
    ):
        pipeline = Pipeline.create(
            {
                "source": {"type": f"{__name__}.{source.__name__}"},
                "transformers": transformers or [],
                "sink": {"type": f"{__name__}.{_Sink.__name__}"},
            }
        )
        pipeline.run()
        pipeline.raise_from_status()
    return [
        json.loads(r.aspect.value)
        if isinstance(r, MetadataChangeProposalClass) and r.aspect
        else r.aspect
        for r in records
        if r.aspectName == "status"
    ]


def test_source_status_is_written_as_a_patch() -> None:
    aspects: Dict[str, List[_Aspect]] = {_DATASET: [StatusClass(removed=False)]}

    assert _written_statuses(aspects) == [_NOT_REMOVED_PATCH]


@pytest.mark.parametrize(
    "source, server_can_patch",
    [
        pytest.param(_ReplicatingSource, True, id="source_skips_the_processor"),
        pytest.param(_Source, False, id="server_cannot_patch"),
    ],
)
def test_source_status_stays_whole(source: type, server_can_patch: bool) -> None:
    status = StatusClass(removed=False)

    written = _written_statuses(
        {_DATASET: [status]}, source=source, server_can_patch=server_can_patch
    )

    assert written == [status]


@pytest.mark.parametrize(
    "aspect, writes",
    [
        pytest.param(StatusClass(removed=False), 1, id="source_status"),
        # The processor's status, then the transformer's at the end of the stream.
        pytest.param(DatasetPropertiesClass(name="t"), 2, id="no_source_status"),
    ],
)
def test_transformer_status_is_written_as_a_patch(aspect: _Aspect, writes: int) -> None:
    written = _written_statuses(
        {_DATASET: [aspect]},
        transformers=[{"type": "mark_dataset_status", "config": {"removed": False}}],
    )

    assert written == [_NOT_REMOVED_PATCH] * writes


def test_transformers_see_the_status_a_source_wrote() -> None:
    """mark_dataset_status changes the source's status in place, so it is the only write."""
    written = _written_statuses(
        {_DATASET: [StatusClass(removed=False)]},
        transformers=[{"type": "mark_dataset_status", "config": {"removed": True}}],
    )

    assert written == [StatusClass(removed=True)]


def test_contract_status_is_whole_only_if_the_source_wrote_it() -> None:
    """ODCS clears a stage with a plain status, and writes none to keep it."""
    properties = DataContractPropertiesClass(entity=_DATASET)
    status = StatusClass(removed=False)

    assert _written_statuses({_CONTRACT: [properties, status]}) == [status]
    assert _written_statuses({_CONTRACT: [properties]}) == [_NOT_REMOVED_PATCH]


def test_patch_plain_status_keeps_the_rest_of_the_proposal() -> None:
    mcp = MetadataChangeProposalWrapper(
        entityUrn=_DATASET,
        aspect=StatusClass(removed=False),
        systemMetadata=SystemMetadataClass(runId="run-1"),
        headers={"key": "value"},
    )

    patch = patch_plain_status(mcp)

    assert isinstance(patch, MetadataChangeProposalClass)
    assert patch.changeType == ChangeTypeClass.PATCH
    assert patch.systemMetadata == mcp.systemMetadata
    assert patch.headers == mcp.headers


@pytest.mark.parametrize(
    "change_type, status",
    [
        pytest.param(ChangeTypeClass.CREATE, StatusClass(removed=False), id="create"),
        pytest.param(ChangeTypeClass.UPSERT, StatusClass(removed=True), id="removed"),
        pytest.param(
            ChangeTypeClass.UPSERT,
            StatusClass(
                removed=False, lifecycleStage="urn:li:lifecycleStageType:CUSTOM"
            ),
            id="sets_a_stage",
        ),
    ],
)
def test_patch_plain_status_leaves_other_writes(
    change_type: str, status: StatusClass
) -> None:
    mcp = MetadataChangeProposalWrapper(
        entityUrn=_DATASET, aspect=status, changeType=change_type
    )

    assert patch_plain_status(mcp) is mcp
