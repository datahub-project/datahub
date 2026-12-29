from dataclasses import dataclass
from typing import Iterable

from datahub.emitter.mce_builder import _set_aspect
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.incremental_lineage_helper import (
    convert_upstream_lineage_to_patch_mcp,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import (
    WorkunitProcessor,
    WorkunitProcessorContext,
    WorkunitProcessorReport,
)
from datahub.metadata.schema_classes import (
    MetadataChangeEventClass,
    UpstreamLineageClass,
)


@dataclass
class AutoIncrementalLineageProcessorReport(WorkunitProcessorReport):
    """Report for AutoIncrementalLineageProcessor metrics."""

    pass


class AutoIncrementalLineageProcessor(
    WorkunitProcessor[AutoIncrementalLineageProcessorReport]
):
    """Convert lineage aspects to incremental patches when incremental_lineage is enabled."""

    @classmethod
    def should_enable(cls, ctx: WorkunitProcessorContext) -> bool:
        return bool(getattr(ctx.source_config, "incremental_lineage", False))

    def process(self, stream: Iterable[MetadataWorkUnit]) -> Iterable[MetadataWorkUnit]:
        for wu in stream:
            urn = wu.get_urn()

            if isinstance(wu.metadata, MetadataChangeEventClass):
                lineage_aspect = wu.get_aspect_of_type(UpstreamLineageClass)
                _set_aspect(wu.metadata, None, UpstreamLineageClass)
                if len(wu.metadata.proposedSnapshot.aspects) > 0:
                    yield wu

                if lineage_aspect:
                    yield from self._convert(urn, lineage_aspect, wu)
            elif isinstance(wu.metadata, MetadataChangeProposalWrapper) and isinstance(
                wu.metadata.aspect, UpstreamLineageClass
            ):
                yield from self._convert(urn, wu.metadata.aspect, wu)
            else:
                yield wu

    def _convert(
        self, urn: str, aspect: UpstreamLineageClass, wu: MetadataWorkUnit
    ) -> Iterable[MetadataWorkUnit]:
        patch = convert_upstream_lineage_to_patch_mcp(
            urn, aspect, wu.metadata.systemMetadata
        )
        if patch.skipped:
            # The rest converted (or nothing did), so without this the
            # partial loss is log-only and the run looks clean.
            self.ctx.source_report.warning(
                title="Dropped part of a dataset's lineage",
                message=(
                    "Some column lineage could not be expressed as a patch "
                    "and was omitted."
                ),
                context=f"{urn}: {', '.join(patch.skipped)}",
            )
        if patch.mcp is not None:
            yield wu.as_workunit(patch.mcp)
