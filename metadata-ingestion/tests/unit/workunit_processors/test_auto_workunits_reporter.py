from dataclasses import dataclass
from typing import Type

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.report import EntityFilterReport
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.workunit_processor import WorkunitProcessorContext
from datahub.ingestion.source.mongodb import MongoDBSourceReport
from datahub.ingestion.workunit_processors.auto_workunits_reporter import (
    AutoWorkunitsReporterProcessor,
)
from datahub.metadata.schema_classes import StatusClass

_WARNING_TITLE = "No metadata was produced by the source"


@dataclass
class _EntityFilterSourceReport(SourceReport):
    collections: EntityFilterReport = EntityFilterReport.field(type="collection")


def _make_processor(report: SourceReport) -> AutoWorkunitsReporterProcessor:
    return AutoWorkunitsReporterProcessor.create(
        WorkunitProcessorContext(
            source_report=report,
            pipeline_context=PipelineContext(run_id="test"),
            source_config=None,
            platform=None,
        )
    )


def test_zero_events_with_filtered_entities_caps_examples() -> None:
    with MongoDBSourceReport() as report:
        names = [f"example_db.collection_{i}" for i in range(12)]
        for name in names:
            report.report_dropped(name)

        assert not list(_make_processor(report).process([]))

        assert len(report.warnings) == 1
        warning = report.warnings[0]
        assert warning.title == _WARNING_TITLE
        assert "allow/deny patterns" in warning.message
        assert list(warning.context) == [
            f"Filtered 12 entities (examples: {', '.join(list(report.filtered)[:5])})"
        ]


def test_zero_events_with_entity_filter_report() -> None:
    with _EntityFilterSourceReport() as report:
        report.collections.processed("example_db.included")
        report.collections.dropped("example_db.excluded")

        assert not list(_make_processor(report).process([]))

        assert len(report.warnings) == 1
        warning = report.warnings[0]
        assert warning.title == _WARNING_TITLE
        assert list(warning.context) == [
            "Filtered 1 entity (examples: example_db.excluded)"
        ]


@pytest.mark.parametrize("report_cls", [MongoDBSourceReport, SourceReport])
def test_zero_events_without_reported_filtered_entities(
    report_cls: Type[SourceReport],
) -> None:
    with report_cls() as report:
        assert not list(_make_processor(report).process([]))

        assert len(report.warnings) == 1
        warning = report.warnings[0]
        assert warning.title == _WARNING_TITLE
        assert "source reported no filtered entities" in warning.message
        assert "permissions" in warning.message
        assert "connection scope" in warning.message


def test_produced_events_do_not_warn() -> None:
    with SourceReport() as report:
        wu = MetadataChangeProposalWrapper(
            entityUrn="urn:li:dataset:(urn:li:dataPlatform:mongodb,example_db.collection,PROD)",
            aspect=StatusClass(removed=False),
        ).as_workunit()

        assert list(_make_processor(report).process([wu])) == [wu]
        assert report.events_produced == 1
        assert not report.warnings
