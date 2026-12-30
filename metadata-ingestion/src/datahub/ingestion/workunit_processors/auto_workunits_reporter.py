from dataclasses import dataclass
from itertools import islice
from typing import TYPE_CHECKING, Iterable, List, Tuple

from datahub.ingestion.api.report import EntityFilterReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import (
    WorkunitProcessor,
    WorkunitProcessorContext,
    WorkunitProcessorReport,
)
from datahub.utilities.lossy_collections import LossyList

if TYPE_CHECKING:
    from datahub.ingestion.api.source import SourceReport


def _extract_filtered_entities(
    report: "SourceReport", max_examples: int = 5
) -> Tuple[int, List[str]]:
    total = 0
    examples: List[str] = []

    filtered = getattr(report, "filtered", None)
    if isinstance(filtered, (LossyList, list, tuple, set)):
        total += len(filtered)
        examples.extend(str(item) for item in islice(filtered, max(0, max_examples)))

    try:
        report_fields = vars(report)
    except TypeError:
        return total, examples

    for value in report_fields.values():
        if isinstance(value, EntityFilterReport):
            total += len(value.dropped_entities)
            remaining = max(0, max_examples - len(examples))
            examples.extend(
                str(item) for item in islice(value.dropped_entities, remaining)
            )
    return total, examples


@dataclass
class AutoWorkunitsReporterProcessorReport(WorkunitProcessorReport):
    """Report for AutoWorkunitsReporterProcessor metrics."""

    pass


# TODO: move _source_report.report_workunit here and also move report metrics here to AutoWorkunitsReporterProcessorReport


class AutoWorkunitsReporterProcessor(
    WorkunitProcessor[AutoWorkunitsReporterProcessorReport]
):
    """Report each workunit to the source report for metrics tracking."""

    def __init__(self, ctx: WorkunitProcessorContext) -> None:
        super().__init__(ctx)
        self._source_report = ctx.source_report

    def process(self, stream: Iterable[MetadataWorkUnit]) -> Iterable[MetadataWorkUnit]:
        """
        Calls report.report_workunit() on each workunit.
        """
        for wu in stream:
            self._source_report.report_workunit(wu)
            yield wu

        if (
            self._source_report.event_not_produced_warn
            and self._source_report.events_produced == 0
        ):
            filtered_count, filtered_examples = _extract_filtered_entities(
                self._source_report
            )
            if filtered_count > 0:
                entity_label = "entity" if filtered_count == 1 else "entities"
                context = f"Filtered {filtered_count} {entity_label}"
                if filtered_examples:
                    context += f" (examples: {', '.join(filtered_examples)})"
                self._source_report.warning(
                    title="No metadata was produced by the source",
                    message="The source filtered out entities before producing metadata. Please check the allow/deny patterns in your recipe.",
                    context=context,
                )
            else:
                self._source_report.warning(
                    title="No metadata was produced by the source",
                    message="The source reported no filtered entities. Please check the source permissions, connection scope, and configuration.",
                )
