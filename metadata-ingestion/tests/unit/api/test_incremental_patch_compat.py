"""The pre-existing ``convert_*_to_patch`` helpers are public framework API.

Custom sources outside this repo may call them, so they keep their original
signatures and workunit return types (deprecated in favour of the new
``*_to_patch_mcp`` functions), and ``DataJobLineagePatch.workunits`` keeps
working for callers of the old datajob helper.
"""

import warnings

from datahub.ingestion.api.incremental_lineage_helper import (
    convert_chart_info_to_patch,
    convert_dashboard_info_to_patch,
    convert_datajob_input_output_to_patch,
    convert_upstream_lineage_to_patch,
)
from datahub.ingestion.api.incremental_ownership_helper import (
    convert_ownership_to_patch,
)
from datahub.ingestion.api.incremental_properties_helper import (
    convert_dataset_properties_to_patch,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.schema_classes import (
    ChangeAuditStampsClass,
    ChartInfoClass,
    DashboardInfoClass,
    DataJobInputOutputClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    MetadataChangeProposalClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)

DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"


def _deprecated_call(fn, *args):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = fn(*args)
    assert any(issubclass(w.category, DeprecationWarning) for w in caught), (
        f"{fn.__name__} should warn that it is deprecated"
    )
    return result


def test_old_helpers_still_return_workunits():
    lineage = UpstreamLineageClass(
        upstreams=[
            UpstreamClass(
                dataset="urn:li:dataset:(urn:li:dataPlatform:hive,db.up,PROD)",
                type=DatasetLineageTypeClass.TRANSFORMED,
            )
        ]
    )
    ownership = OwnershipClass(
        owners=[
            OwnerClass(owner="urn:li:corpuser:user1", type=OwnershipTypeClass.DATAOWNER)
        ]
    )
    cases = [
        (convert_upstream_lineage_to_patch, (DATASET_URN, lineage, None)),
        (convert_ownership_to_patch, (DATASET_URN, ownership, None)),
        (
            convert_dataset_properties_to_patch,
            (DATASET_URN, DatasetPropertiesClass(name="table"), None),
        ),
        (
            convert_chart_info_to_patch,
            (
                "urn:li:chart:(looker,chart1)",
                ChartInfoClass(
                    title="t", description="d", lastModified=ChangeAuditStampsClass()
                ),
                None,
            ),
        ),
        (
            convert_dashboard_info_to_patch,
            (
                "urn:li:dashboard:(looker,dash1)",
                DashboardInfoClass(
                    title="t", description="d", lastModified=ChangeAuditStampsClass()
                ),
                None,
            ),
        ),
    ]
    for fn, args in cases:
        result = _deprecated_call(fn, *args)
        assert isinstance(result, MetadataWorkUnit), fn.__name__
        assert isinstance(result.metadata, MetadataChangeProposalClass)
        assert result.is_primary_source is True
        assert result.treat_errors_as_warnings is False


def test_old_datajob_helper_still_returns_workunits():
    job_urn = "urn:li:dataJob:(urn:li:dataFlow:(mssql,f,PROD),j)"
    patch = _deprecated_call(
        convert_datajob_input_output_to_patch,
        job_urn,
        DataJobInputOutputClass(inputDatasets=[DATASET_URN], outputDatasets=[]),
        None,
    )
    assert patch.skipped == []
    assert len(patch.workunits) == 1
    assert isinstance(patch.workunits[0], MetadataWorkUnit)
    assert isinstance(patch.workunits[0].metadata, MetadataChangeProposalClass)

