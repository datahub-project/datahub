import json
import re
import unittest
from typing import List, Optional
from unittest import mock

import pytest

import datahub.emitter.mce_builder as builder
import datahub.metadata.schema_classes as models
from datahub.emitter.mce_builder import make_dataset_urn, make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.incremental_lineage_helper import (
    convert_dashboard_info_to_patch_mcp,
)
from datahub.ingestion.api.source import SourceReport
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.sink.file import write_metadata_file
from datahub.ingestion.workunit_processors.auto_incremental_lineage import (
    AutoIncrementalLineageProcessor,
)
from datahub.testing import mce_helpers

platform = "platform"
system_metadata = models.SystemMetadataClass(lastObserved=1643871600000, runId="run-id")


def make_lineage_aspect(
    dataset_name: str,
    upstreams: List[str],
    timestamp: int = 0,
    columns: Optional[List[str]] = None,
    include_cll: bool = False,
) -> models.UpstreamLineageClass:
    """
    Generates dataset properties and upstream lineage aspects
    with simple column to column lineage between current dataset and all upstreams
    """
    if not columns:
        columns = []

    dataset_urn = make_dataset_urn(platform, dataset_name)
    return models.UpstreamLineageClass(
        upstreams=[
            models.UpstreamClass(
                dataset=upstream_urn,
                type=models.DatasetLineageTypeClass.TRANSFORMED,
                auditStamp=models.AuditStampClass(
                    time=timestamp, actor="urn:li:corpuser:unknown"
                ),
            )
            for upstream_urn in upstreams
        ],
        fineGrainedLineages=(
            [
                models.FineGrainedLineageClass(
                    upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                    downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
                    upstreams=[
                        make_schema_field_urn(upstream_urn, col)
                        for upstream_urn in upstreams
                    ],
                    downstreams=[make_schema_field_urn(dataset_urn, col)],
                )
                for col in columns
            ]
            if include_cll
            else None
        ),
    )


def base_table_lineage_aspect() -> models.UpstreamLineageClass:
    return make_lineage_aspect(
        "dataset1",
        upstreams=[
            make_dataset_urn(platform, name) for name in ["upstream1", "upstream2"]
        ],
    )


def base_cll_aspect(timestamp: int = 0) -> models.UpstreamLineageClass:
    return make_lineage_aspect(
        "dataset1",
        upstreams=[
            make_dataset_urn(platform, name) for name in ["upstream1", "upstream2"]
        ],
        timestamp=timestamp,
        columns=["col_a", "col_b", "col_c"],
        include_cll=True,
    )


def test_incremental_table_lineage(tmp_path, pytestconfig):
    test_resources_dir = pytestconfig.rootpath / "tests/unit/api/source_helpers"
    test_file = tmp_path / "incremental_table_lineage.json"
    golden_file = test_resources_dir / "incremental_table_lineage_golden.json"

    urn = make_dataset_urn(platform, "dataset1")
    aspect = base_table_lineage_aspect()

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed_wus = processor.process(
        [
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=aspect, systemMetadata=system_metadata
            ).as_workunit()
        ]
    )

    write_metadata_file(
        test_file,
        [wu.metadata for wu in processed_wus],
    )
    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig, output_path=test_file, golden_path=golden_file
    )


def test_incremental_table_lineage_empty_upstreams(tmp_path, pytestconfig):
    urn = make_dataset_urn(platform, "dataset1")
    aspect = make_lineage_aspect(
        "dataset1",
        upstreams=[],
    )

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed_wus = processor.process(
        [
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=aspect, systemMetadata=system_metadata
            ).as_workunit()
        ]
    )

    assert [wu.metadata for wu in processed_wus] == []


def test_incremental_lineage_fine_grained_only():
    urn = make_dataset_urn(platform, "dataset1")
    upstream_urn = make_dataset_urn(platform, "upstream1")
    aspect = models.UpstreamLineageClass(
        upstreams=[],
        fineGrainedLineages=[
            models.FineGrainedLineageClass(
                upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
                upstreams=[make_schema_field_urn(upstream_urn, "col_a")],
                downstreams=[make_schema_field_urn(urn, "col_a")],
            )
        ],
    )

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed_wus = list(
        processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=aspect, systemMetadata=system_metadata
                ).as_workunit()
            ]
        )
    )

    assert len(processed_wus) == 1
    mcp = processed_wus[0].metadata
    assert isinstance(mcp, models.MetadataChangeProposalClass)
    assert mcp.changeType == "PATCH"
    assert mcp.aspect is not None
    ops = json.loads(mcp.aspect.value)
    assert len(ops) == 1
    assert ops[0]["op"] == "add"
    assert ops[0]["path"] == (
        f"/fineGrainedLineages/NONE/{make_schema_field_urn(urn, 'col_a')}"
        f"/NONE/{make_schema_field_urn(upstream_urn, 'col_a')}"
    )


def test_incremental_lineage_fine_grained_only_mce():
    urn = make_dataset_urn(platform, "dataset1")
    upstream_urn = make_dataset_urn(platform, "upstream1")
    aspect = models.UpstreamLineageClass(
        upstreams=[],
        fineGrainedLineages=[
            models.FineGrainedLineageClass(
                upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
                upstreams=[make_schema_field_urn(upstream_urn, "col_a")],
                downstreams=[make_schema_field_urn(urn, "col_a")],
            )
        ],
    )
    mce = models.MetadataChangeEventClass(
        proposedSnapshot=models.DatasetSnapshotClass(urn=urn, aspects=[aspect]),
        systemMetadata=system_metadata,
    )

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed_wus = list(processor.process(auto_workunit([mce])))

    assert len(processed_wus) == 1
    mcp = processed_wus[0].metadata
    assert isinstance(mcp, models.MetadataChangeProposalClass)
    assert mcp.changeType == "PATCH"
    assert mcp.aspect is not None
    ops = json.loads(mcp.aspect.value)
    assert len(ops) == 1
    assert ops[0]["op"] == "add"
    assert ops[0]["path"] == (
        f"/fineGrainedLineages/NONE/{make_schema_field_urn(urn, 'col_a')}"
        f"/NONE/{make_schema_field_urn(upstream_urn, 'col_a')}"
    )


def test_incremental_lineage_fine_grained_no_upstream_columns():
    urn = make_dataset_urn(platform, "dataset1")
    aspect = models.UpstreamLineageClass(
        upstreams=[],
        fineGrainedLineages=[
            models.FineGrainedLineageClass(
                upstreamType=models.FineGrainedLineageUpstreamTypeClass.NONE,
                downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
                upstreams=[],
                downstreams=[make_schema_field_urn(urn, "col_a")],
            )
        ],
    )
    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed = list(
        processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=aspect, systemMetadata=system_metadata
                ).as_workunit()
            ]
        )
    )
    assert processed == []


def test_incremental_lineage_fine_grained_multiple_downstreams_skipped():
    urn = make_dataset_urn(platform, "dataset1")
    upstream_urn = make_dataset_urn(platform, "upstream1")
    aspect = models.UpstreamLineageClass(
        upstreams=[],
        fineGrainedLineages=[
            models.FineGrainedLineageClass(
                upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
                downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD_SET,
                upstreams=[make_schema_field_urn(upstream_urn, "col_a")],
                downstreams=[
                    make_schema_field_urn(urn, "col_a"),
                    make_schema_field_urn(urn, "col_b"),
                ],
            )
        ],
    )
    ctx = mock.MagicMock()
    ctx.source_report = SourceReport()
    processor = AutoIncrementalLineageProcessor(ctx)
    processed = list(
        processor.process(
            [
                MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=aspect, systemMetadata=system_metadata
                ).as_workunit()
            ]
        )
    )
    assert processed == []
    assert [w.title for w in ctx.source_report.warnings] == [
        "Dropped part of a dataset's lineage"
    ]


def test_incremental_column_lineage(tmp_path, pytestconfig):
    test_resources_dir = pytestconfig.rootpath / "tests/unit/api/source_helpers"
    test_file = tmp_path / "incremental_column_lineage.json"
    golden_file = test_resources_dir / "incremental_column_lineage_golden.json"

    urn = make_dataset_urn(platform, "dataset1")
    aspect = base_cll_aspect()

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed_wus = processor.process(
        [
            MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=aspect, systemMetadata=system_metadata
            ).as_workunit()
        ]
    )

    write_metadata_file(
        test_file,
        [wu.metadata for wu in processed_wus],
    )
    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig, output_path=test_file, golden_path=golden_file
    )


def test_incremental_lineage_pass_through(tmp_path, pytestconfig):
    test_resources_dir = pytestconfig.rootpath / "tests/unit/api/source_helpers"
    test_file = tmp_path / "test_incremental_lineage_pass_through.json"
    golden_file = test_resources_dir / "test_incremental_lineage_pass_through.json"

    urn = builder.make_dataset_urn("bigquery", "downstream")
    dataset_mce = builder.make_lineage_mce(
        [
            builder.make_dataset_urn("bigquery", "upstream1"),
            builder.make_dataset_urn("bigquery", "upstream2"),
        ],
        urn,
    )
    props = models.DatasetPropertiesClass(name="downstream")
    assert isinstance(dataset_mce.proposedSnapshot, models.DatasetSnapshotClass)
    dataset_mce.proposedSnapshot.aspects.append(props)

    ownership = MetadataChangeProposalWrapper(
        entityUrn=urn,
        aspect=models.OwnershipClass(owners=[]),
        systemMetadata=system_metadata,
    )

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    processed_wus = processor.process(auto_workunit([dataset_mce, ownership]))

    write_metadata_file(
        test_file,
        [wu.metadata for wu in processed_wus],
    )
    mce_helpers.check_golden_file(
        pytestconfig=pytestconfig, output_path=test_file, golden_path=golden_file
    )


class TestConvertDashboardInfoToPatch(unittest.TestCase):
    def setUp(self):
        self.urn = builder.make_dashboard_urn(
            platform="platform", name="test", platform_instance="instance"
        )
        self.system_metadata = models.SystemMetadataClass()
        self.aspect = models.DashboardInfoClass(
            title="Test Dashboard",
            description="This is a test dashboard",
            lastModified=models.ChangeAuditStampsClass(),
        )

    def _validate_dashboard_info_patch(
        self,
        result: Optional[models.MetadataChangeProposalClass],
        expected_aspect_value: bytes,
    ) -> None:
        assert result and isinstance(result, models.MetadataChangeProposalClass)
        mcp: models.MetadataChangeProposalClass = result
        assert (
            mcp.entityUrn == self.urn
            and mcp.entityType == "dashboard"
            and mcp.aspectName == "dashboardInfo"
            and mcp.changeType == "PATCH"
        )
        assert mcp.aspect and isinstance(mcp.aspect, models.GenericAspectClass)
        aspect: models.GenericAspectClass = mcp.aspect
        assert aspect.value == expected_aspect_value

    def test_convert_dashboard_info_to_patch_mcp_with_no_additional_values(self):
        result = convert_dashboard_info_to_patch_mcp(
            self.urn, self.aspect, self.system_metadata
        )
        self._validate_dashboard_info_patch(
            result=result,
            expected_aspect_value=b'[{"op": "add", "path": "/title", "value": "Test Dashboard"}, {"op": "add", "path": "/description", "value": "This is a test dashboard"}, {"op": "add", "path": "/lastModified", "value": {"created": {"time": 0, "actor": "urn:li:corpuser:unknown"}, "lastModified": {"time": 0, "actor": "urn:li:corpuser:unknown"}}}]',
        )

    def test_convert_dashboard_info_to_patch_mcp_with_custom_properties(self):
        self.aspect.customProperties = {
            "key1": "value1",
            "key2": "value2",
        }
        result = convert_dashboard_info_to_patch_mcp(
            self.urn, self.aspect, self.system_metadata
        )
        self._validate_dashboard_info_patch(
            result=result,
            expected_aspect_value=b'[{"op": "add", "path": "/customProperties/key1", "value": "value1"}, {"op": "add", "path": "/customProperties/key2", "value": "value2"}, {"op": "add", "path": "/title", "value": "Test Dashboard"}, {"op": "add", "path": "/description", "value": "This is a test dashboard"}, {"op": "add", "path": "/lastModified", "value": {"created": {"time": 0, "actor": "urn:li:corpuser:unknown"}, "lastModified": {"time": 0, "actor": "urn:li:corpuser:unknown"}}}]',
        )

    def test_convert_dashboard_info_to_patch_mcp_with_chart_edges(self):
        self.aspect.chartEdges = [
            models.EdgeClass(
                destinationUrn=builder.make_chart_urn(
                    platform="platform",
                    name="target-test",
                    platform_instance="instance",
                ),
            )
        ]
        result = convert_dashboard_info_to_patch_mcp(
            self.urn, self.aspect, self.system_metadata
        )
        self._validate_dashboard_info_patch(
            result,
            b'[{"op": "add", "path": "/chartEdges/urn:li:chart:(platform,instance.target-test)", "value": {"destinationUrn": "urn:li:chart:(platform,instance.target-test)"}}, {"op": "add", "path": "/title", "value": "Test Dashboard"}, {"op": "add", "path": "/description", "value": "This is a test dashboard"}, {"op": "add", "path": "/lastModified", "value": {"created": {"time": 0, "actor": "urn:li:corpuser:unknown"}, "lastModified": {"time": 0, "actor": "urn:li:corpuser:unknown"}}}]',
        )

    def test_convert_dashboard_info_to_patch_mcp_with_chart_edges_no_chart(self):
        self.aspect.chartEdges = [
            models.EdgeClass(
                destinationUrn=builder.make_dashboard_urn(
                    platform="platform",
                    name="target-test",
                    platform_instance="instance",
                ),
            )
        ]
        with pytest.raises(
            ValueError,
            match=re.escape(
                "add_chart_edge: urn:li:dashboard:(platform,instance.target-test) is not of type chart"
            ),
        ):
            convert_dashboard_info_to_patch_mcp(
                self.urn, self.aspect, self.system_metadata
            )

    def test_convert_dashboard_info_to_patch_mcp_with_dashboards(self):
        self.aspect.dashboards = [
            models.EdgeClass(
                destinationUrn=builder.make_dashboard_urn(
                    platform="platform",
                    name="target-test",
                    platform_instance="instance",
                ),
            )
        ]
        result = convert_dashboard_info_to_patch_mcp(
            self.urn, self.aspect, self.system_metadata
        )
        self._validate_dashboard_info_patch(
            result,
            b'[{"op": "add", "path": "/title", "value": "Test Dashboard"}, {"op": "add", "path": "/description", "value": "This is a test dashboard"}, {"op": "add", "path": "/dashboards/urn:li:dashboard:(platform,instance.target-test)", "value": {"destinationUrn": "urn:li:dashboard:(platform,instance.target-test)"}}, {"op": "add", "path": "/lastModified", "value": {"created": {"time": 0, "actor": "urn:li:corpuser:unknown"}, "lastModified": {"time": 0, "actor": "urn:li:corpuser:unknown"}}}]',
        )

    def test_convert_dashboard_info_to_patch_mcp_with_dashboards_no_dashboard(self):
        self.aspect.dashboards = [
            models.EdgeClass(
                destinationUrn=builder.make_chart_urn(
                    platform="platform",
                    name="target-test",
                    platform_instance="instance",
                ),
            )
        ]
        with pytest.raises(
            ValueError,
            match=re.escape(
                "add_dashboard: urn:li:chart:(platform,instance.target-test) is not of type dashboard"
            ),
        ):
            convert_dashboard_info_to_patch_mcp(
                self.urn, self.aspect, self.system_metadata
            )


def test_non_primary_lineage_keeps_flag_after_patch_conversion():
    """A non-primary lineage workunit must stay non-primary after conversion,
    or stale entity removal will claim the referenced entity for this source."""
    urn = make_dataset_urn(platform, "downstream")
    wu = MetadataChangeProposalWrapper(
        entityUrn=urn,
        aspect=make_lineage_aspect("downstream", ["upstream"]),
    ).as_workunit(is_primary_source=False)

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    result = list(processor.process([wu]))

    assert len(result) == 1
    assert result[0].is_primary_source is False


def test_non_primary_mce_lineage_keeps_flag_after_patch_conversion():
    urn = make_dataset_urn(platform, "downstream")
    mce = models.MetadataChangeEventClass(
        proposedSnapshot=models.DatasetSnapshotClass(
            urn=urn,
            aspects=[
                models.StatusClass(removed=False),
                make_lineage_aspect("downstream", ["upstream"]),
            ],
        ),
    )
    wu = MetadataWorkUnit(id="mce-test", mce=mce, is_primary_source=False)

    processor = AutoIncrementalLineageProcessor(mock.MagicMock())
    result = list(processor.process([wu]))

    # Remaining MCE plus the lineage patch; both keep the flag.
    assert len(result) == 2
    assert all(not result_wu.is_primary_source for result_wu in result)
