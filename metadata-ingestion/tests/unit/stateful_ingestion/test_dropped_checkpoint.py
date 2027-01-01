from typing import Iterable, List, cast
from unittest.mock import MagicMock

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.ingestion_job_checkpointing_provider_base import JobId
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.state.checkpoint import Checkpoint, CheckpointStateBase
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfig,
    StatefulIngestionConfigBase,
    StatefulIngestionReport,
    StatefulIngestionSourceBase,
)
from datahub.ingestion.source.state.usage_common_state import (
    BaseTimeWindowCheckpointState,
)

STALE_REMOVAL_JOB = JobId("stale_removal")
USAGE_JOB = JobId("usage")


class _Source(StatefulIngestionSourceBase):
    def __init__(
        self,
        config: StatefulIngestionConfigBase[StatefulIngestionConfig],
        ctx: PipelineContext,
    ) -> None:
        super().__init__(config, ctx)
        # Connectors replace the base report, so the warning has to follow it.
        self.report = StatefulIngestionReport()

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        return []

    def get_report(self) -> SourceReport:
        return self.report


def _closed_source(max_state_size: int) -> _Source:
    graph = MagicMock(spec=DataHubGraph)
    graph.get_config.return_value = {"statefulIngestionCapable": True}
    ctx = PipelineContext(run_id="run", pipeline_name="pipeline")
    ctx.graph = graph
    source = _Source(
        StatefulIngestionConfigBase[StatefulIngestionConfig](
            stateful_ingestion=StatefulIngestionConfig(
                enabled=True, max_checkpoint_state_size=max_state_size
            )
        ),
        ctx,
    )
    urns: List[str] = [f"urn:li:document:doc-{i * 7919}" for i in range(2000)]
    states = {
        STALE_REMOVAL_JOB: GenericCheckpointState(urns=urns),
        USAGE_JOB: BaseTimeWindowCheckpointState(
            begin_timestamp_millis=1, end_timestamp_millis=2
        ),
    }
    for job_id, state in states.items():
        source.state_provider.cur_checkpoints[job_id] = Checkpoint(
            job_name=job_id,
            pipeline_name="pipeline",
            run_id="run",
            state=cast(CheckpointStateBase, state),
        )
    source.close()
    return source


def _jobs_to_commit(source: _Source) -> List[JobId]:
    provider = source.state_provider.ingestion_checkpointing_state_provider
    assert provider is not None
    return list(provider.state_to_commit)


def test_oversized_checkpoint_is_reported_and_other_state_is_kept() -> None:
    source = _closed_source(max_state_size=1024)

    assert _jobs_to_commit(source) == [USAGE_JOB]
    warnings = list(source.get_report().warnings)
    assert len(warnings) == 1
    context = " ".join(warnings[0].context)
    assert STALE_REMOVAL_JOB in context
    assert "1024" in context
    # The metadata itself was ingested, so the run is not failed.
    assert not source.get_report().failures


def test_checkpoint_within_the_limit_is_not_reported() -> None:
    source = _closed_source(max_state_size=2**24)

    assert _jobs_to_commit(source) == [STALE_REMOVAL_JOB, USAGE_JOB]
    assert not source.get_report().warnings
